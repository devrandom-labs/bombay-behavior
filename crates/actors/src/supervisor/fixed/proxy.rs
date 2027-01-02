//! Fixed-roster StableProxy birth, startup authorization, outcome correlation, and shutdown join.

use core::ops::ControlFlow;
use std::collections::VecDeque;

use behavior::{
    Behavior, BehaviorAddr, ChildCreationOutcome, ChildInputReason, ChildReport, CreateChild,
    CreationId, CreationKind, CreationSequence, CreationSettlement, Creations, CreationsSettled,
    EndpointAddress, EstablishedActor, EstablishedRecipient, ItemSettlement, SettledItem,
};

use crate::protocol::ChildCreationSettlement;
use crate::proxy::{
    InitialProxyProgress, InitialProxyReport, PendingProxyInput, ProxyOperationWitness,
    SettledInitialProxy, StableProxyCreation, proxy_creation_identity, resolve_proxy_creation,
};
use crate::proxy::{
    InitialWorkerOutcome, ProxyInputResult, ProxyOperation, ProxyOperationId, ProxyOutcome,
    StableProxy, WorkerStartResult,
};
use crate::supervisor::proxy_input_creation;
use crate::worker::{PreparedWorker, RoleName, WorkerPreparationExpectation};
use crate::{ChildStopped, ObserveChild, ReplyChannel};

use super::config::{MemberRole, RosterPosition};
use super::member::{LiveProxy, OnlineMember, OwnerTable, RosterOwner};
use super::protocol::{
    CapabilityResult, FixedSnapshot, MemberStatus, ProxyCreationFailure, UnavailablePhase,
};
use super::recovery::UnissuedReplacements;
use super::shutdown::{FixedProxyOwnership, FixedShutdown};
use super::{FixedSupervisorError, FixedSupervisorEvent};

pub(super) enum FixedRoster<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    New(Vec<PreparedWorker<Role, Worker>>),
    Deferred(Vec<Role>),
    CreatingInitialProxies(OwnerTable<Role, Worker>),
    PreparingInitialWorkers {
        expected: WorkerPreparationExpectation,
        owners: OwnerTable<Role, Worker>,
    },
    Operating(OwnerTable<Role, Worker>),
    ShuttingDown(FixedShutdown<Role, Worker>),
    Terminating {
        #[expect(dead_code, reason = "retained by the stopped supervisor")]
        owners: OwnerTable<Role, Worker>,
        #[expect(dead_code, reason = "retained by the stopped supervisor")]
        unissued: Option<UnissuedReplacements<Role, Worker>>,
    },
    Stopped,
}

impl<Role, Worker> FixedRoster<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn snapshot(&self) -> Option<FixedSnapshot<Worker::Protocol>> {
        let mut members = Vec::new();
        match self {
            Self::Operating(owners)
            | Self::CreatingInitialProxies(owners)
            | Self::PreparingInitialWorkers { owners, .. } => {
                for owner in owners.iter() {
                    owner.append_status(&mut members);
                }
            }
            Self::ShuttingDown(shutdown) => shutdown.append_status(&mut members),
            Self::New(_) | Self::Deferred(_) | Self::Terminating { .. } | Self::Stopped => {
                return None;
            }
        }
        members.sort_by_key(|(position, _)| *position);
        Some(FixedSnapshot {
            members: members.into_iter().map(|(_, status)| status).collect(),
        })
    }

    pub(super) fn capability(
        &self,
        role: Role,
    ) -> Result<CapabilityResult<Role, Worker::Protocol>, Role>
    where
        Role: Eq,
    {
        let current: Option<Result<EstablishedRecipient<Worker::Protocol>, UnavailablePhase>> =
            match self {
                Self::Operating(owners)
                | Self::CreatingInitialProxies(owners)
                | Self::PreparingInitialWorkers { owners, .. } => {
                    owners.iter().find_map(|owner| owner.capability(&role))
                }
                Self::ShuttingDown(shutdown) => shutdown.capability(&role),
                Self::New(_) | Self::Deferred(_) | Self::Terminating { .. } | Self::Stopped => {
                    return Err(role);
                }
            };
        Ok(match current {
            Some(Ok(proxy)) => CapabilityResult::Ready { role, proxy },
            Some(Err(phase)) => CapabilityResult::Unavailable { role, phase },
            None => CapabilityResult::UnknownRole { submitted: role },
        })
    }

    pub(super) fn live_proxy_role(&self, child: behavior::CreationId) -> Option<RoleName<Role>> {
        match self {
            Self::Operating(owners)
            | Self::CreatingInitialProxies(owners)
            | Self::PreparingInitialWorkers { owners, .. } => {
                let index = owners.index_of_creation(child)?;
                owners.get(index)?.live_proxy_role(child)
            }
            Self::ShuttingDown(shutdown) => shutdown.live_proxy_role(child),
            Self::New(_) | Self::Deferred(_) | Self::Terminating { .. } | Self::Stopped => None,
        }
    }

    pub(super) const fn new(members: Vec<PreparedWorker<Role, Worker>>) -> Self {
        Self::New(members)
    }

    pub(super) fn begin<PreparationStart, PreparationReturn, Replies>(
        self,
        creations: &mut CreationSequence,
    ) -> Result<
        (
            Self,
            Vec<ObserveChild<Worker::Protocol, behavior::ChildHead>>,
            Creations<CreateChild<BehaviorAddr<Worker>, StableProxy<Worker>>>,
        ),
        (
            Self,
            FixedSupervisorError<Role, Worker, PreparationStart, PreparationReturn, Replies>,
        ),
    >
    where
        Replies: ReplyChannel<BehaviorAddr<Worker>>,
    {
        let count = match &self {
            Self::New(members) => members.len(),
            Self::Deferred(roles) => roles.len(),
            _ => return Err((self, FixedSupervisorError::InitializationUnavailable)),
        };
        let ids: Option<Vec<_>> = (0..count).map(|_| creations.issue()).collect();
        let Some(ids) = ids else {
            let (roster, members) = match self {
                Self::New(members) => (Self::Stopped, members),
                roster => (roster, Vec::new()),
            };
            return Err((
                roster,
                FixedSupervisorError::ProxyCreationsExhausted { members },
            ));
        };
        let observations = ids.iter().copied().map(ObserveChild::new).collect();
        let mut proxies = Creations::empty();
        proxies.extend(
            ids.iter()
                .map(|creation| CreateChild::birth(*creation, StableProxy::new())),
        );
        let positions = (0..count).map(RosterPosition::new).zip(ids);
        let next = match self {
            Self::New(members) => Self::Operating(OwnerTable::from_vec(
                positions
                    .zip(members)
                    .map(|((position, creation), member)| {
                        RosterOwner::starting(ProxyStartingMember::CreatingProxy {
                            role: MemberRole::declared(position, member.role),
                            creation,
                            submission: Some(member.submission),
                            exit: None,
                        })
                    })
                    .collect(),
            )),
            Self::Deferred(roles) => Self::CreatingInitialProxies(OwnerTable::from_vec(
                positions
                    .zip(roles)
                    .map(|((position, creation), role)| {
                        RosterOwner::starting(ProxyStartingMember::CreatingProxy {
                            role: MemberRole::declared(position, role),
                            creation,
                            submission: None,
                            exit: None,
                        })
                    })
                    .collect(),
            )),
            roster => roster,
        };
        Ok((next, observations, proxies))
    }
}

pub(super) enum InitialProxyDecision<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Ready(
        OnlineMember<Role, Worker>,
        Option<ChildStopped<BehaviorAddr<Worker>>>,
    ),
    Failed {
        role: RoleName<Role>,
        report: ChildReport<ProxyOutcome<Worker>>,
    },
    InputRejected {
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker>>,
        operation: ProxyOperation<behavior::Here, Worker>,
        reason: ChildInputReason,
        early_report: Option<InitialProxyReport<Worker>>,
        prepared: Option<crate::worker::WorkerSubmission<Worker>>,
    },
}

impl<Role, Worker> FixedRoster<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn retain_initial_report(
        &mut self,
        report: ChildReport<ProxyOutcome<Worker>>,
    ) -> Result<(), ChildReport<ProxyOutcome<Worker>>> {
        if matches!(
            &report.report,
            ProxyOutcome::Initial {
                outcome: InitialWorkerOutcome::RetainedByProxy { .. }
            }
        ) {
            return Err(report);
        }
        let Self::Operating(members) = self else {
            return Err(report);
        };
        let Some(index) = members.index_of_creation(report.child) else {
            return Err(report);
        };
        let child = report.child;
        let at = report.at;
        members.try_modify_in_place(index, |mut member| {
            let pending = match &mut member {
                RosterOwner::Starting(ProxyStartingMember::Initial { pending, .. }) => {
                    Some(pending)
                }
                RosterOwner::Recovery(recovery) => recovery.initial_startup(child),
                _ => None,
            };
            match pending {
                Some(pending) => match pending.retain_report(report.report, at) {
                    Ok(()) => Ok((member, ())),
                    Err(outcome) => Err((member, ChildReport::new(child, outcome, at))),
                },
                None => Err((member, report)),
            }
        })
    }

    /// Accept the report a proxy still owed when it left the operating roster.
    pub(super) fn accept_retired_report(
        &mut self,
        report: ChildReport<ProxyOutcome<Worker>>,
    ) -> Result<(), ChildReport<ProxyOutcome<Worker>>> {
        let Self::Operating(members) = self else {
            return Err(report);
        };
        let Some(index) = members.index_of_creation(report.child) else {
            return Err(report);
        };
        let child = report.child;
        let at = report.at;
        members.try_modify_in_place(index, |member| match member {
            RosterOwner::Retired { proxy, ownership } => {
                match ownership.accept_outcome(report.report, at) {
                    Ok(ownership) => Ok((RosterOwner::Retired { proxy, ownership }, ())),
                    Err((ownership, outcome)) => Err((
                        RosterOwner::Retired { proxy, ownership },
                        ChildReport::new(child, outcome, at),
                    )),
                }
            }
            member => Err((member, report)),
        })
    }

    pub(super) fn take_initial_outcome(
        members: &mut OwnerTable<Role, Worker>,
    ) -> Option<InitialProxyDecision<Role, Worker>> {
        let (_, index) = members
            .iter()
            .enumerate()
            .filter_map(|(index, member)| match member {
                RosterOwner::Starting(ProxyStartingMember::Initial { role, pending, .. })
                    if matches!(pending.progress(), InitialProxyProgress::Settled) =>
                {
                    Some((role.position(), index))
                }
                _ => None,
            })
            .min_by_key(|(position, _)| *position)?;
        let RosterOwner::Starting(ProxyStartingMember::Initial {
            role,
            creation,
            proxy,
            pending,
            prepared,
        }) = members.remove_at(index)
        else {
            unreachable!("the selected slot holds a settled initial proxy")
        };
        match pending.take_settled() {
            Ok(SettledInitialProxy::Reported {
                report:
                    InitialProxyReport {
                        outcome,
                        at,
                        stopped,
                    },
                retained,
            }) => match outcome {
                InitialWorkerOutcome::Resolved {
                    result: WorkerStartResult::Ready { attempt },
                } => Some(InitialProxyDecision::Ready(
                    OnlineMember {
                        role,
                        creation,
                        proxy,
                        worker: attempt,
                    },
                    stopped.map(|(_, stopped)| stopped),
                )),
                outcome => {
                    let name = role.name();
                    members.push(RosterOwner::Starting(ProxyStartingMember::Initial {
                        role,
                        creation,
                        proxy,
                        pending: retained,
                        prepared,
                    }));
                    Some(InitialProxyDecision::Failed {
                        role: name,
                        report: ChildReport::new(creation, ProxyOutcome::Initial { outcome }, at),
                    })
                }
            },
            Ok(SettledInitialProxy::InputRejected {
                operation,
                reason,
                early_report,
            }) => Some(InitialProxyDecision::InputRejected {
                role,
                creation,
                proxy,
                operation,
                reason,
                early_report,
                prepared,
            }),
            Err(_) => unreachable!("InitialProxyProgress::Settled matched take_settled"),
        }
    }

    pub(super) fn begin_stop_after_initial_failure(
        self,
        child: CreationId,
    ) -> Result<(Self, ProxyOperation<behavior::Here, Worker>), Self> {
        let Self::Operating(mut members) = self else {
            return Err(self);
        };
        let Some(index) = members.index_of_creation(child) else {
            return Err(Self::Operating(members));
        };
        match members.try_modify_in_place(index, |member| match member {
            RosterOwner::Starting(ProxyStartingMember::Initial {
                role,
                creation,
                proxy,
                prepared,
                ..
            }) => {
                let (stopping, operation) =
                    ProxyStoppingMember::begin_with_prepared(role, creation, proxy, prepared);
                Ok((RosterOwner::Stopping(stopping), operation))
            }
            member => Err((member, ())),
        }) {
            Ok(operation) => Ok((Self::Operating(members), operation)),
            Err(()) => Err(Self::Operating(members)),
        }
    }
}

pub(super) enum ProxyStartingMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    CreatingProxy {
        role: MemberRole<Role>,
        creation: CreationId,
        submission: Option<crate::worker::WorkerSubmission<Worker>>,
        exit: Option<ChildStopped<BehaviorAddr<Worker>>>,
    },
    WaitingForAuthorization {
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker>>,
        submission: crate::worker::WorkerSubmission<Worker>,
    },
    Initial {
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker>>,
        pending: PendingProxyInput<Worker>,
        prepared: Option<crate::worker::WorkerSubmission<Worker>>,
    },
    InitialInputRejected {
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker>>,
        prepared: Option<crate::worker::WorkerSubmission<Worker>>,
    },
    ProxyBirthRejected {
        role: MemberRole<Role>,
        submission: crate::worker::WorkerSubmission<Worker>,
    },
    DormantProxy {
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker>>,
    },
}

enum BirthBatchPolicy {
    AllowPartial,
    RequireComplete,
}

enum ProxyInputAuthorization<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Issued {
        member: RosterOwner<Role, Worker>,
        operation: ProxyOperation<behavior::Here, Worker>,
    },
    Continue(RosterOwner<Role, Worker>),
    Wait(RosterOwner<Role, Worker>),
}

fn is_established<Worker>(
    settlement: &ChildCreationSettlement<BehaviorAddr<Worker>, StableProxy<Worker>>,
) -> bool
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    matches!(
        settlement,
        SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::Established(
            _
        )))
    )
}

/// Give each dormant proxy the worker prepared for its role, in declaration order.
///
/// A dormant proxy without a prepared worker begins its exact shutdown. A worker
/// whose role already lost its proxy stays in `prepared`.
pub(super) fn start_prepared_workers<Role, Worker>(
    owners: OwnerTable<Role, Worker>,
    prepared: &mut Vec<PreparedWorker<RoleName<Role>, Worker>>,
) -> (
    OwnerTable<Role, Worker>,
    Vec<ProxyOperation<behavior::Here, Worker>>,
)
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    let owners = owners.into_vec();
    let slot_count = owners
        .iter()
        .filter_map(|owner| owner.last_roster_position().map(RosterPosition::index))
        .max()
        .map_or(0, |max| {
            max.checked_add(1).expect("roster slot index fits in usize")
        });
    let mut expected: Vec<Option<RoleName<Role>>> = (0..slot_count).map(|_| None).collect();
    for owner in &owners {
        if let RosterOwner::Starting(ProxyStartingMember::DormantProxy { role, .. }) = owner {
            expected[role.position().index()] = Some(role.name());
        }
    }
    let mut matched: Vec<Option<PreparedWorker<RoleName<Role>, Worker>>> =
        (0..slot_count).map(|_| None).collect();
    for worker in core::mem::take(prepared) {
        let slot = worker.role.slot();
        if expected
            .get(slot)
            .and_then(Option::as_ref)
            .is_some_and(|name| worker.role.names_same_role(name))
            && matched[slot].is_none()
        {
            matched[slot] = Some(worker);
        } else {
            prepared.push(worker);
        }
    }
    let mut retirements = Vec::new();
    let owners = owners
        .into_iter()
        .map(|owner| {
            let RosterOwner::Starting(ProxyStartingMember::DormantProxy {
                role,
                creation,
                proxy,
            }) = owner
            else {
                return owner;
            };
            match matched[role.position().index()].take() {
                Some(PreparedWorker { submission, .. }) => {
                    RosterOwner::Starting(ProxyStartingMember::WaitingForAuthorization {
                        role,
                        creation,
                        proxy,
                        submission,
                    })
                }
                None => {
                    let (stopping, retirement) = ProxyStoppingMember::begin(role, creation, proxy);
                    retirements.push(retirement);
                    RosterOwner::Stopping(stopping)
                }
            }
        })
        .collect();
    (OwnerTable::from_vec(owners), retirements)
}

impl<Role, Worker> FixedRoster<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    /// Every proxy exit that arrived before its birth settled.
    ///
    /// Accepting the births releases them, so a caller reads them first and
    /// applies each one before the roster names a live proxy.
    pub(super) fn early_exits(&self) -> Vec<(RosterPosition, ChildStopped<BehaviorAddr<Worker>>)> {
        match self {
            Self::Operating(owners) | Self::CreatingInitialProxies(owners) => owners
                .iter()
                .filter_map(|owner| match owner {
                    RosterOwner::Starting(member) => {
                        member.early_exit().map(|exit| (member.position(), exit))
                    }
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        }
    }

    pub(super) fn accept_births<PreparationStart, PreparationReturn, Replies>(
        self,
        proxies: CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>,
    ) -> Result<
        (
            Self,
            Vec<(RosterPosition, ProxyCreationFailure<Role, Worker>)>,
        ),
        (
            Self,
            FixedSupervisorError<Role, Worker, PreparationStart, PreparationReturn, Replies>,
        ),
    >
    where
        Replies: ReplyChannel<BehaviorAddr<Worker>>,
    {
        let (members, phase, policy): (_, fn(OwnerTable<Role, Worker>) -> Self, _) = match self {
            Self::Operating(members) => (
                members.into_vec(),
                Self::Operating,
                BirthBatchPolicy::AllowPartial,
            ),
            Self::CreatingInitialProxies(members) => (
                members.into_vec(),
                Self::CreatingInitialProxies,
                BirthBatchPolicy::RequireComplete,
            ),
            roster => {
                let input = FixedSupervisorEvent::ProxyCreationsSettled(proxies);
                return Err((roster, FixedSupervisorError::InputRejected { input }));
            }
        };
        let settlements = match proxies.into_settlement() {
            CreationSettlement::Settled(settlements) => settlements,
            settlement => {
                let proxies = CreationsSettled::new(settlement);
                return Err((
                    phase(OwnerTable::from_vec(members)),
                    FixedSupervisorError::ProxyCreationRejected { proxies },
                ));
            }
        };
        if settlements.len() != members.len()
            || !settlements
                .iter()
                .zip(&members)
                .all(|(settlement, member)| {
                    let (creation, kind) = proxy_creation_identity(settlement);
                    kind == CreationKind::Birth && member.awaits_birth(creation)
                })
        {
            let input = FixedSupervisorEvent::ProxyCreationsSettled(CreationsSettled::new(
                CreationSettlement::Settled(settlements),
            ));
            return Err((
                phase(OwnerTable::from_vec(members)),
                FixedSupervisorError::InputRejected { input },
            ));
        }
        // Deferred preparation names every proxy of the roster, so one missing
        // proxy rejects the complete batch before any worker is requested.
        if matches!(policy, BirthBatchPolicy::RequireComplete)
            && settlements
                .iter()
                .any(|settlement| !is_established(settlement))
        {
            let proxies = CreationsSettled::new(CreationSettlement::Settled(settlements));
            return Err((
                phase(OwnerTable::from_vec(members)),
                FixedSupervisorError::ProxyCreationRejected { proxies },
            ));
        }
        let mut refused = Vec::new();
        let members = members
            .into_iter()
            .zip(settlements)
            .map(|(member, settlement)| match member {
                RosterOwner::Starting(member) => {
                    let position = member.position();
                    let (member, failure) = member.settle_birth(settlement);
                    if let Some(failure) = failure {
                        refused.push((position, failure));
                    }
                    RosterOwner::Starting(member)
                }
                member => member,
            })
            .collect();
        Ok((phase(OwnerTable::from_vec(members)), refused))
    }

    pub(super) fn authorize<PreparationStart, PreparationReturn, Replies>(
        self,
        maximum: usize,
    ) -> Result<
        (Self, Vec<ProxyOperation<behavior::Here, Worker>>),
        (
            Self,
            FixedSupervisorError<Role, Worker, PreparationStart, PreparationReturn, Replies>,
        ),
    >
    where
        Replies: ReplyChannel<BehaviorAddr<Worker>>,
    {
        match self {
            Self::Operating(members) => {
                let mut members = members.into_vec();
                members.sort_by_key(RosterOwner::first_roster_position);
                let occupied = members.iter().map(RosterOwner::authorization_count).sum();
                let mut available = match maximum.checked_sub(occupied) {
                    Some(available) => available,
                    None => {
                        let roster = Self::Operating(OwnerTable::from_vec(members));
                        return Err((
                            roster,
                            FixedSupervisorError::AuthorizationStateRejected { occupied, maximum },
                        ));
                    }
                };
                let mut remaining = VecDeque::from(members);
                let mut next = Vec::new();
                let mut operations = Vec::new();
                loop {
                    let member = match remaining.pop_front() {
                        Some(member) => member,
                        None => {
                            return Ok((Self::Operating(OwnerTable::from_vec(next)), operations));
                        }
                    };
                    match available {
                        0 => {
                            next.push(member);
                            next.extend(remaining);
                            return Ok((Self::Operating(OwnerTable::from_vec(next)), operations));
                        }
                        _ => match member.authorize() {
                            ProxyInputAuthorization::Issued { member, operation } => {
                                available = available
                                    .checked_sub(1)
                                    .expect("available capacity is positive");
                                operations.push(operation);
                                remaining.push_front(member);
                            }
                            ProxyInputAuthorization::Continue(member) => next.push(member),
                            ProxyInputAuthorization::Wait(member) => {
                                next.push(member);
                                next.extend(remaining);
                                return Ok((
                                    Self::Operating(OwnerTable::from_vec(next)),
                                    operations,
                                ));
                            }
                        },
                    }
                }
            }
            roster => Ok((roster, Vec::new())),
        }
    }

    pub(super) fn accept_operation<PreparationStart, PreparationReturn, Replies>(
        self,
        settlement: ProxyInputResult<behavior::Here, Worker>,
    ) -> Result<
        (Self, Option<RoleName<Role>>),
        (
            Self,
            FixedSupervisorError<Role, Worker, PreparationStart, PreparationReturn, Replies>,
        ),
    >
    where
        Replies: ReplyChannel<BehaviorAddr<Worker>>,
    {
        match self {
            Self::Operating(mut members) => {
                let child = proxy_input_creation(&settlement);
                let Some(index) = members.index_of_creation(child) else {
                    let input = FixedSupervisorEvent::ProxyInputSettled(settlement);
                    return Err((
                        Self::Operating(members),
                        FixedSupervisorError::InputRejected { input },
                    ));
                };
                match members
                    .try_modify_in_place(index, |member| member.accept_operation(settlement))
                {
                    Ok(retired) => Ok((Self::Operating(members), retired)),
                    Err(settlement) => {
                        let input = FixedSupervisorEvent::ProxyInputSettled(settlement);
                        Err((
                            Self::Operating(members),
                            FixedSupervisorError::InputRejected { input },
                        ))
                    }
                }
            }
            roster => {
                let input = FixedSupervisorEvent::ProxyInputSettled(settlement);
                Err((roster, FixedSupervisorError::InputRejected { input }))
            }
        }
    }
}

impl<Role, Worker> ProxyStartingMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn append_status(
        &self,
        members: &mut Vec<(RosterPosition, MemberStatus<Worker::Protocol>)>,
    ) {
        let (role, phase) = self.role_phase();
        members.push((role.position(), phase.status()));
    }

    pub(super) const fn owned_creation(&self) -> Option<CreationId> {
        match self {
            Self::CreatingProxy { creation, .. }
            | Self::WaitingForAuthorization { creation, .. }
            | Self::Initial { creation, .. }
            | Self::InitialInputRejected { creation, .. }
            | Self::DormantProxy { creation, .. } => Some(*creation),
            Self::ProxyBirthRejected { .. } => None,
        }
    }

    pub(super) fn role_phase(&self) -> (&MemberRole<Role>, UnavailablePhase) {
        let (role, phase) = match self {
            Self::CreatingProxy { role, .. } => (role, UnavailablePhase::CreatingProxy),
            Self::ProxyBirthRejected { role, .. } => (role, UnavailablePhase::Retired),
            Self::WaitingForAuthorization { role, .. } | Self::DormantProxy { role, .. } => {
                (role, UnavailablePhase::WaitingForStartup)
            }
            Self::Initial { role, .. } => (role, UnavailablePhase::AwaitingProxy),
            Self::InitialInputRejected { role, .. } => (role, UnavailablePhase::Stopping),
        };
        (role, phase)
    }

    pub(super) fn live_proxy_role(&self) -> Option<RoleName<Role>> {
        match self {
            Self::WaitingForAuthorization { role, .. }
            | Self::Initial { role, .. }
            | Self::InitialInputRejected { role, .. }
            | Self::DormantProxy { role, .. } => Some(role.name()),
            Self::CreatingProxy { .. } | Self::ProxyBirthRejected { .. } => None,
        }
    }

    /// Keep the exit of a proxy whose birth has not settled yet.
    fn retain_early_exit(
        &mut self,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    ) -> Option<ProxyExit<Role>> {
        let Self::CreatingProxy { creation, exit, .. } = self else {
            return None;
        };
        if *creation != stopped.child || exit.is_some() {
            return None;
        }
        *exit = Some(stopped);
        Some(ProxyExit::Retained)
    }

    const fn early_exit(&self) -> Option<ChildStopped<BehaviorAddr<Worker>>> {
        match self {
            Self::CreatingProxy { exit, .. } => *exit,
            Self::WaitingForAuthorization { .. }
            | Self::Initial { .. }
            | Self::InitialInputRejected { .. }
            | Self::ProxyBirthRejected { .. }
            | Self::DormantProxy { .. } => None,
        }
    }

    pub(super) fn live_proxy(&self) -> Option<LiveProxy<'_, Role, Worker>> {
        match self {
            Self::WaitingForAuthorization { role, proxy, .. }
            | Self::Initial { role, proxy, .. }
            | Self::DormantProxy { role, proxy, .. } => Some((role, proxy)),
            Self::CreatingProxy { .. }
            | Self::InitialInputRejected { .. }
            | Self::ProxyBirthRejected { .. } => None,
        }
    }

    pub(super) fn position(&self) -> RosterPosition {
        match self {
            Self::CreatingProxy { role, .. }
            | Self::WaitingForAuthorization { role, .. }
            | Self::Initial { role, .. }
            | Self::InitialInputRejected { role, .. }
            | Self::ProxyBirthRejected { role, .. }
            | Self::DormantProxy { role, .. } => role.position(),
        }
    }

    fn awaits_birth(&self, creation: CreationId) -> bool {
        match self {
            Self::CreatingProxy {
                creation: pending, ..
            } => *pending == creation,
            Self::WaitingForAuthorization { .. }
            | Self::Initial { .. }
            | Self::InitialInputRejected { .. }
            | Self::ProxyBirthRejected { .. }
            | Self::DormantProxy { .. } => false,
        }
    }

    fn settle_birth(
        self,
        settlement: ChildCreationSettlement<BehaviorAddr<Worker>, StableProxy<Worker>>,
    ) -> (Self, Option<ProxyCreationFailure<Role, Worker>>) {
        match (self, resolve_proxy_creation(settlement)) {
            (
                Self::CreatingProxy {
                    role,
                    creation,
                    submission: Some(submission),
                    exit: _,
                },
                StableProxyCreation::Committed(proxy),
            ) => (
                Self::WaitingForAuthorization {
                    role,
                    creation,
                    proxy,
                    submission,
                },
                None,
            ),
            (
                Self::CreatingProxy {
                    role,
                    creation: _,
                    submission: Some(submission),
                    exit: _,
                },
                StableProxyCreation::Rejected(settlement),
            ) => {
                let failure = ProxyCreationFailure::new(role.name(), settlement);
                (Self::ProxyBirthRejected { role, submission }, Some(failure))
            }
            (
                Self::CreatingProxy {
                    role,
                    creation,
                    submission: None,
                    exit: _,
                },
                StableProxyCreation::Committed(proxy),
            ) => (
                Self::DormantProxy {
                    role,
                    creation,
                    proxy,
                },
                None,
            ),
            (member, _) => (member, None),
        }
    }

    fn authorization_count(&self) -> usize {
        match self {
            Self::Initial { pending, .. } => usize::from(pending.awaits_return()),
            Self::CreatingProxy { .. }
            | Self::WaitingForAuthorization { .. }
            | Self::InitialInputRejected { .. }
            | Self::ProxyBirthRejected { .. }
            | Self::DormantProxy { .. } => 0,
        }
    }

    fn accept_operation(
        self,
        settlement: ProxyInputResult<behavior::Here, Worker>,
    ) -> Result<Self, (Self, ProxyInputResult<behavior::Here, Worker>)> {
        let mut member = self;
        if let Self::Initial { proxy, pending, .. } = &mut member {
            match pending.admit(settlement) {
                Ok(accepted) => {
                    if let Some(accepted) = accepted {
                        *proxy = accepted;
                    }
                    return Ok(member);
                }
                Err(settlement) => return Err((member, settlement)),
            }
        }
        Err((member, settlement))
    }

    fn authorize(self) -> ProxyInputAuthorization<Role, Worker> {
        match self {
            Self::WaitingForAuthorization {
                role,
                creation,
                proxy,
                submission,
            } => {
                let (witness, operation) = ProxyOperation::initial(creation, submission);
                ProxyInputAuthorization::Issued {
                    member: RosterOwner::Starting(Self::Initial {
                        role,
                        creation,
                        proxy,
                        pending: PendingProxyInput::new(witness),
                        prepared: None,
                    }),
                    operation,
                }
            }
            member @ (Self::CreatingProxy { .. } | Self::DormantProxy { .. }) => {
                ProxyInputAuthorization::Wait(RosterOwner::Starting(member))
            }
            member @ (Self::Initial { .. }
            | Self::InitialInputRejected { .. }
            | Self::ProxyBirthRejected { .. }) => {
                ProxyInputAuthorization::Continue(RosterOwner::Starting(member))
            }
        }
    }
}

impl<Role, Worker> RosterOwner<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn awaits_birth(&self, creation: CreationId) -> bool {
        match self {
            Self::Starting(member) => member.awaits_birth(creation),
            Self::Stopping(_)
            | Self::Online(_)
            | Self::Empty(_)
            | Self::AwaitingRecovery(_)
            | Self::Recovery(_)
            | Self::Unrecovered(_)
            | Self::Retired { .. } => false,
        }
    }

    pub(super) fn authorization_count(&self) -> usize {
        match self {
            Self::Starting(member) => member.authorization_count(),
            Self::Recovery(recovery) => recovery.authorization_count(),
            Self::Stopping(_)
            | Self::Online(_)
            | Self::Empty(_)
            | Self::AwaitingRecovery(_)
            | Self::Unrecovered(_)
            | Self::Retired { .. } => 0,
        }
    }

    fn accept_operation(
        self,
        settlement: ProxyInputResult<behavior::Here, Worker>,
    ) -> Result<(Self, Option<RoleName<Role>>), (Self, ProxyInputResult<behavior::Here, Worker>)>
    {
        match self {
            Self::Starting(member) => match member.accept_operation(settlement) {
                Ok(member) => Ok((Self::Starting(member), None)),
                Err((member, settlement)) => Err((Self::Starting(member), settlement)),
            },
            Self::Stopping(member) => match member.accept_operation(settlement) {
                Ok(ControlFlow::Continue(stopping)) => Ok((Self::Stopping(stopping), None)),
                Ok(ControlFlow::Break(retired)) => {
                    let role = retired.role_name();
                    Ok((Self::retired(retired), Some(role)))
                }
                Err((member, settlement)) => Err((Self::Stopping(member), settlement)),
            },
            Self::Unrecovered(member) => match member.accept_operation(settlement) {
                Ok(ControlFlow::Continue(member)) => Ok((Self::Unrecovered(member), None)),
                Ok(ControlFlow::Break(retired)) => {
                    let role = retired.role_name();
                    Ok((Self::retired(retired), Some(role)))
                }
                Err((member, settlement)) => Err((Self::Unrecovered(member), settlement)),
            },
            Self::Recovery(mut recovery) => match recovery.accept_initial_operation(settlement) {
                Ok(()) => Ok((Self::Recovery(recovery), None)),
                Err(settlement) => Err((Self::Recovery(recovery), settlement)),
            },
            Self::Retired { proxy, ownership } => match ownership.accept_input(settlement) {
                Ok(ownership) => Ok((Self::Retired { proxy, ownership }, None)),
                Err((ownership, settlement)) => {
                    Err((Self::Retired { proxy, ownership }, settlement))
                }
            },
            member @ (Self::Online(_) | Self::Empty(_) | Self::AwaitingRecovery(_)) => {
                Err((member, settlement))
            }
        }
    }

    fn authorize(self) -> ProxyInputAuthorization<Role, Worker> {
        match self {
            Self::Starting(member) => member.authorize(),
            Self::Recovery(recovery) => {
                let (recovery, operation) = recovery.authorize();
                match operation {
                    Some(operation) => ProxyInputAuthorization::Issued {
                        member: Self::Recovery(recovery),
                        operation,
                    },
                    None => ProxyInputAuthorization::Continue(Self::Recovery(recovery)),
                }
            }
            member @ Self::Stopping(_)
            | member @ Self::Online(_)
            | member @ Self::Empty(_)
            | member @ Self::AwaitingRecovery(_)
            | member @ Self::Unrecovered(_)
            | member @ Self::Retired { .. } => ProxyInputAuthorization::Continue(member),
        }
    }
}

enum ProxyShutdown<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Dispatched(ProxyOperationWitness),
    Accepted(ProxyOperationId),
    Rejected(ProxyInputResult<behavior::Here, Worker>),
}

/// What one exact proxy exit meant to the roster.
pub(super) enum ProxyExit<Role> {
    /// The exit still waits for the proxy's birth or shutdown settlement.
    Retained,
    /// The exit completed a retirement the supervisor requested.
    Retired(RoleName<Role>),
    /// A live proxy stopped although nobody asked it to.
    Unrequested(RoleName<Role>),
}

/// One live proxy and everything its roster member still owns.
pub(super) struct ProxyCustody<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) role: MemberRole<Role>,
    pub(super) creation: CreationId,
    pub(super) proxy: EstablishedActor<StableProxy<Worker>>,
    pub(super) ownership: FixedProxyOwnership<Worker>,
}

impl<Role, Worker> ProxyCustody<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    /// Retire a proxy that is already gone; it receives no shutdown request.
    ///
    /// Its member keeps settling the input the proxy left behind.
    fn retire(self, stopped: ChildStopped<BehaviorAddr<Worker>>) -> RosterOwner<Role, Worker> {
        RosterOwner::Retired {
            proxy: RetiredProxyMember::departed(self.role, stopped),
            ownership: self.ownership,
        }
    }
}

pub(super) struct RetiredProxyMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    role: MemberRole<Role>,
    stopped: ChildStopped<BehaviorAddr<Worker>>,
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "a rejected shutdown and its proxy remain owned until supervisor retirement"
        )
    )]
    rejected: Option<(
        EstablishedActor<StableProxy<Worker>>,
        ProxyInputResult<behavior::Here, Worker>,
    )>,
    #[expect(
        dead_code,
        reason = "a prepared replacement paired before retirement remains owned until supervisor retirement"
    )]
    prepared: Option<crate::worker::WorkerSubmission<Worker>>,
}

pub(super) struct ProxyStoppingMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    role: MemberRole<Role>,
    creation: CreationId,
    proxy: EstablishedActor<StableProxy<Worker>>,
    shutdown: ProxyShutdown<Worker>,
    stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
    prepared: Option<crate::worker::WorkerSubmission<Worker>>,
}

impl<Role, Worker> ProxyStoppingMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) const fn creation(&self) -> CreationId {
        self.creation
    }

    pub(super) fn live_proxy_role(&self) -> Option<RoleName<Role>> {
        self.stopped.is_none().then(|| self.role.name())
    }

    pub(super) fn position(&self) -> RosterPosition {
        self.role.position()
    }

    pub(super) fn role(&self) -> &Role {
        self.role.role()
    }

    pub(super) fn begin(
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker>>,
    ) -> (Self, ProxyOperation<behavior::Here, Worker>) {
        Self::begin_with_prepared(role, creation, proxy, None)
    }

    fn begin_with_prepared(
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker>>,
        prepared: Option<crate::worker::WorkerSubmission<Worker>>,
    ) -> (Self, ProxyOperation<behavior::Here, Worker>) {
        let (witness, operation) = ProxyOperation::shutdown(creation);
        (
            Self {
                role,
                creation,
                proxy,
                shutdown: ProxyShutdown::Dispatched(witness),
                stopped: None,
                prepared,
            },
            operation,
        )
    }

    pub(super) fn accept_operation(
        self,
        settlement: ProxyInputResult<behavior::Here, Worker>,
    ) -> Result<
        ControlFlow<RetiredProxyMember<Role, Worker>, Self>,
        (Self, ProxyInputResult<behavior::Here, Worker>),
    > {
        let Self {
            role,
            creation,
            proxy,
            shutdown,
            stopped,
            prepared,
        } = self;
        let ProxyShutdown::Dispatched(witness) = shutdown else {
            return Err((
                Self {
                    role,
                    creation,
                    proxy,
                    shutdown,
                    stopped,
                    prepared,
                },
                settlement,
            ));
        };
        match witness.admit(settlement) {
            Ok(SettledItem::Attempted(ItemSettlement::Accepted(receipt)))
                if receipt.creation() == creation =>
            {
                let (_, proxy, operation) = receipt.into_parts();
                Ok(Self {
                    role,
                    creation,
                    proxy,
                    shutdown: ProxyShutdown::Accepted(operation),
                    stopped,
                    prepared,
                }
                .finish())
            }
            Ok(input) => Ok(Self {
                role,
                creation,
                proxy,
                shutdown: ProxyShutdown::Rejected(input),
                stopped,
                prepared,
            }
            .finish()),
            Err((witness, settlement)) => Err((
                Self {
                    role,
                    creation,
                    proxy,
                    shutdown: ProxyShutdown::Dispatched(witness),
                    stopped,
                    prepared,
                },
                settlement,
            )),
        }
    }

    pub(super) fn accept_stop(
        self,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    ) -> Result<
        ControlFlow<RetiredProxyMember<Role, Worker>, Self>,
        (Self, ChildStopped<BehaviorAddr<Worker>>),
    > {
        let Self {
            role,
            creation,
            proxy,
            shutdown,
            stopped: current,
            prepared,
        } = self;
        match current {
            None => Ok(Self {
                role,
                creation,
                proxy,
                shutdown,
                stopped: Some(stopped),
                prepared,
            }
            .finish()),
            Some(current) => Err((
                Self {
                    role,
                    creation,
                    proxy,
                    shutdown,
                    stopped: Some(current),
                    prepared,
                },
                stopped,
            )),
        }
    }

    fn finish(self) -> ControlFlow<RetiredProxyMember<Role, Worker>, Self> {
        let Self {
            role,
            creation,
            proxy,
            shutdown,
            stopped,
            prepared,
        } = self;
        match (shutdown, stopped) {
            (ProxyShutdown::Accepted(_operation), Some(stopped)) => {
                ControlFlow::Break(RetiredProxyMember {
                    role,
                    stopped,
                    rejected: None,
                    prepared,
                })
            }
            (ProxyShutdown::Rejected(input), Some(stopped)) => {
                ControlFlow::Break(RetiredProxyMember {
                    role,
                    stopped,
                    rejected: Some((proxy, input)),
                    prepared,
                })
            }
            (shutdown, stopped) => ControlFlow::Continue(Self {
                role,
                creation,
                proxy,
                shutdown,
                stopped,
                prepared,
            }),
        }
    }
}

impl<Role, Worker> RetiredProxyMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    /// A proxy that stopped on its own.
    pub(super) const fn departed(
        role: MemberRole<Role>,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    ) -> Self {
        Self::departed_with_prepared(role, stopped, None)
    }

    /// A proxy that stopped on its own while retaining a prepared replacement.
    const fn departed_with_prepared(
        role: MemberRole<Role>,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
        prepared: Option<crate::worker::WorkerSubmission<Worker>>,
    ) -> Self {
        Self {
            role,
            stopped,
            rejected: None,
            prepared,
        }
    }

    pub(super) const fn creation(&self) -> CreationId {
        self.stopped.child
    }

    pub(super) fn role_name(&self) -> RoleName<Role> {
        self.role.name()
    }

    pub(super) fn position(&self) -> RosterPosition {
        self.role.position()
    }

    pub(super) fn role(&self) -> &Role {
        self.role.role()
    }

    pub(super) fn crashed(&self) -> bool {
        self.stopped.outcome.is_err()
    }
}

impl<Role, Worker> FixedRoster<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    /// Apply one exact proxy exit, or leave the roster unchanged.
    pub(super) fn accept_proxy_stop(
        &mut self,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    ) -> Option<ProxyExit<Role>> {
        let (Self::Operating(owners)
        | Self::CreatingInitialProxies(owners)
        | Self::PreparingInitialWorkers { owners, .. }) = self
        else {
            return None;
        };
        let index = owners.index_of_creation(stopped.child)?;
        let mut split_retired = None;
        let exit = owners.modify_in_place(index, |owner| match owner {
            RosterOwner::Starting(mut member) => match member.live_proxy_role() {
                None => {
                    let early = member.retain_early_exit(stopped);
                    (RosterOwner::Starting(member), early)
                }
                Some(role) => match member {
                    ProxyStartingMember::InitialInputRejected {
                        role: member_role,
                        prepared,
                        ..
                    } => (
                        RosterOwner::retired(RetiredProxyMember::departed_with_prepared(
                            member_role,
                            stopped,
                            prepared,
                        )),
                        Some(ProxyExit::Retired(role)),
                    ),
                    member => match RosterOwner::Starting(member).into_custody() {
                        Ok(custody) => {
                            (custody.retire(stopped), Some(ProxyExit::Unrequested(role)))
                        }
                        Err(owner) => (owner, None),
                    },
                },
            },
            RosterOwner::Stopping(member) => match member.live_proxy_role() {
                None => (RosterOwner::Stopping(member), None),
                Some(role) => match member.accept_stop(stopped) {
                    Ok(ControlFlow::Continue(member)) => {
                        (RosterOwner::Stopping(member), Some(ProxyExit::Retained))
                    }
                    Ok(ControlFlow::Break(retired)) => (
                        RosterOwner::retired(retired),
                        Some(ProxyExit::Retired(role)),
                    ),
                    Err((member, _)) => (RosterOwner::Stopping(member), None),
                },
            },
            RosterOwner::Unrecovered(member) => match member.live_proxy_role() {
                None => (RosterOwner::Unrecovered(member), None),
                Some(role) => match member.accept_stop(stopped) {
                    Ok(ControlFlow::Continue(member)) => {
                        (RosterOwner::Unrecovered(member), Some(ProxyExit::Retained))
                    }
                    Ok(ControlFlow::Break(retired)) => (
                        RosterOwner::retired(retired),
                        Some(ProxyExit::Retired(role)),
                    ),
                    Err((member, _)) => (RosterOwner::Unrecovered(member), None),
                },
            },
            RosterOwner::Recovery(mut recovery) => match recovery.live_proxy_role(stopped.child) {
                None => (RosterOwner::Recovery(recovery), None),
                Some(role) => {
                    let exit = recovery.release_participant(stopped.child).map(|custody| {
                        split_retired = Some(custody.retire(stopped));
                        ProxyExit::Unrequested(role)
                    });
                    (RosterOwner::Recovery(recovery), exit)
                }
            },
            owner => match owner.live_proxy_role(stopped.child) {
                None => (owner, None),
                Some(role) => match owner.into_custody() {
                    Ok(custody) => (custody.retire(stopped), Some(ProxyExit::Unrequested(role))),
                    Err(owner) => (owner, None),
                },
            },
        });
        if let Some(retired) = split_retired {
            owners.push(retired);
        }
        exit
    }
}

#[cfg(test)]
mod tests {
    use core::ops::ControlFlow;
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::Instant;

    use behavior::{
        ActiveTurn, Address, Behavior, BehaviorActed, CreationId, EndpointAddress,
        EstablishedActor, ItemSettlement, MessageProtocol, Never, NoBirths, NoSends, Protocol,
        SettledItem, User,
    };

    use crate::Exit;
    use crate::proxy::{ProxyInputReceipt, StableProxy};

    use super::super::config::{MemberRole, RosterPosition};
    use super::{ProxyStoppingMember, RetiredProxyMember};

    #[derive(Clone, Copy, Eq, PartialEq)]
    struct TestAddr;

    impl Address for TestAddr {
        type Nonce = u64;
    }

    #[derive(Clone, Copy)]
    struct TestEndpoint;

    struct TestInstalled<B: Behavior> {
        endpoint: TestEndpoint,
        control: mpsc::Sender<B::Event>,
        inbox: Arc<Mutex<mpsc::Receiver<B::Event>>>,
    }

    impl<B: Behavior> Clone for TestInstalled<B> {
        fn clone(&self) -> Self {
            Self {
                endpoint: self.endpoint,
                control: self.control.clone(),
                inbox: Arc::clone(&self.inbox),
            }
        }
    }

    impl<B: Behavior> TestInstalled<B> {
        fn new(endpoint: TestEndpoint) -> Self {
            let (control, inbox) = mpsc::channel();
            Self {
                endpoint,
                control,
                inbox: Arc::new(Mutex::new(inbox)),
            }
        }
    }

    impl EndpointAddress for TestAddr {
        type Established<P>
            = TestEndpoint
        where
            P: Protocol<Addr = Self>;

        type Installed<B>
            = TestInstalled<B>
        where
            B: Behavior<Protocol: Protocol<Addr = Self>>;

        fn recipient<B>(installed: &Self::Installed<B>) -> TestEndpoint
        where
            B: Behavior<Protocol: Protocol<Addr = Self>>,
        {
            installed.endpoint
        }

        fn address<P>(_: &TestEndpoint) -> Self
        where
            P: Protocol<Addr = Self>,
        {
            TestAddr
        }
    }

    struct Worker;

    impl Behavior for Worker {
        type Protocol = MessageProtocol<TestAddr, Never>;
        type Event = User<TestAddr, Never>;
        type Sends = NoSends;
        type Ph = Never;
        type Error = Never;
        type Birth = NoBirths;

        fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
            match event.message {}
        }
    }

    struct SearchRole;

    fn creation(id: u64) -> CreationId {
        let mut sequence = behavior::CreationSequence::new();
        (0..id)
            .map(|_| sequence.issue())
            .last()
            .flatten()
            .unwrap_or_else(|| panic!("test creation ID is issued"))
    }

    #[test]
    fn proxy_exit_before_shutdown_acceptance_closes_only_after_acceptance() {
        let creation = creation(17);
        let proxy =
            EstablishedActor::<StableProxy<Worker>>::issued(TestInstalled::new(TestEndpoint));
        let (stopping, shutdown) = ProxyStoppingMember::begin(
            MemberRole::declared(RosterPosition::new(0), SearchRole),
            creation,
            proxy,
        );
        let stopped = crate::ChildStopped::new(creation, Ok(Exit::Normal), Instant::now());
        let member = stopping
            .accept_stop(stopped)
            .unwrap_or_else(|_| panic!("the exact early exit is retained"));
        let stopping = match member {
            ControlFlow::Continue(stopping) => stopping,
            ControlFlow::Break(_) => {
                panic!("exit alone cannot retire before shutdown acceptance")
            }
        };

        let (creation, _, operation) = shutdown.into_parts();
        let accepted = SettledItem::Attempted(ItemSettlement::Accepted(ProxyInputReceipt::new(
            creation,
            EstablishedActor::<StableProxy<Worker>>::issued(TestInstalled::new(TestEndpoint)),
            operation,
        )));
        let member = stopping.accept_operation(accepted);

        match member {
            Ok(ControlFlow::Break(_)) => {}
            Ok(ControlFlow::Continue(_)) | Err(_) => {
                panic!("the exact acceptance closes the retained early exit")
            }
        }
    }

    #[test]
    fn shutdown_receipt_requires_the_retained_proxy_creation() {
        let exact_creation = creation(19);
        let exact_proxy =
            EstablishedActor::<StableProxy<Worker>>::issued(TestInstalled::new(TestEndpoint));
        let (exact_stopping, exact_shutdown) = ProxyStoppingMember::begin(
            MemberRole::declared(RosterPosition::new(0), SearchRole),
            exact_creation,
            exact_proxy,
        );
        let exact_stopped =
            crate::ChildStopped::new(exact_creation, Ok(Exit::Normal), Instant::now());
        let exact_stopping = match exact_stopping
            .accept_stop(exact_stopped)
            .unwrap_or_else(|_| panic!("the exact early exit is retained"))
        {
            ControlFlow::Continue(stopping) => stopping,
            ControlFlow::Break(_) => panic!("the shutdown receipt is still required"),
        };
        let (_, _, exact_operation) = exact_shutdown.into_parts();
        let exact_receipt =
            SettledItem::Attempted(ItemSettlement::Accepted(ProxyInputReceipt::new(
                exact_creation,
                EstablishedActor::<StableProxy<Worker>>::issued(TestInstalled::new(TestEndpoint)),
                exact_operation,
            )));
        match exact_stopping.accept_operation(exact_receipt) {
            Ok(ControlFlow::Break(RetiredProxyMember {
                rejected: None,
                stopped,
                ..
            })) => assert_eq!(stopped.child, exact_creation),
            Ok(ControlFlow::Continue(_)) | Ok(ControlFlow::Break(_)) | Err(_) => {
                panic!("the exact receipt commits shutdown without rejected custody")
            }
        }

        let retained_creation = creation(31);
        let foreign_creation = creation(32);
        let retained_proxy =
            EstablishedActor::<StableProxy<Worker>>::issued(TestInstalled::new(TestEndpoint));
        let (foreign_stopping, foreign_shutdown) = ProxyStoppingMember::begin(
            MemberRole::declared(RosterPosition::new(0), SearchRole),
            retained_creation,
            retained_proxy,
        );
        let retained_stop =
            crate::ChildStopped::new(retained_creation, Ok(Exit::Normal), Instant::now());
        let foreign_stopping = match foreign_stopping
            .accept_stop(retained_stop)
            .unwrap_or_else(|_| panic!("the retained proxy exit is exact"))
        {
            ControlFlow::Continue(stopping) => stopping,
            ControlFlow::Break(_) => panic!("the shutdown receipt is still required"),
        };
        let (_, _, foreign_operation) = foreign_shutdown.into_parts();
        let foreign_receipt =
            SettledItem::Attempted(ItemSettlement::Accepted(ProxyInputReceipt::new(
                foreign_creation,
                EstablishedActor::<StableProxy<Worker>>::issued(TestInstalled::new(TestEndpoint)),
                foreign_operation,
            )));
        match foreign_stopping.accept_operation(foreign_receipt) {
            Ok(ControlFlow::Break(RetiredProxyMember {
                rejected: Some((_, SettledItem::Attempted(ItemSettlement::Accepted(receipt)))),
                stopped,
                ..
            })) => {
                assert_eq!(receipt.creation(), foreign_creation);
                assert_eq!(stopped.child, retained_creation);
            }
            Ok(ControlFlow::Continue(_)) | Ok(ControlFlow::Break(_)) | Err(_) => {
                panic!("the foreign receipt remains complete in rejected custody")
            }
        }
    }

    #[test]
    fn rejected_shutdown_after_exit_retains_both_complete_inputs() {
        let creation = creation(23);
        let proxy =
            EstablishedActor::<StableProxy<Worker>>::issued(TestInstalled::new(TestEndpoint));
        let (stopping, shutdown) = ProxyStoppingMember::begin(
            MemberRole::declared(RosterPosition::new(0), SearchRole),
            creation,
            proxy,
        );
        let stopped = crate::ChildStopped::new(creation, Ok(Exit::Normal), Instant::now());
        let member = stopping
            .accept_stop(stopped)
            .unwrap_or_else(|_| panic!("the exact early exit is retained"));
        let stopping = match member {
            ControlFlow::Continue(stopping) => stopping,
            ControlFlow::Break(_) => {
                panic!("the shutdown result is still required")
            }
        };
        let member = stopping.accept_operation(SettledItem::Unattempted(shutdown));

        match member {
            Ok(ControlFlow::Break(RetiredProxyMember {
                rejected: Some((_, SettledItem::Unattempted(shutdown))),
                stopped,
                ..
            })) => {
                assert_eq!(shutdown.creation().get(), 23);
                assert_eq!(stopped.child.get(), 23);
            }
            Ok(ControlFlow::Continue(_)) | Ok(ControlFlow::Break(_)) | Err(_) => {
                panic!("rejected shutdown and early exit remain in one exact state")
            }
        }
    }

    #[test]
    fn proxy_exit_after_rejected_shutdown_retires_with_both_complete_inputs() {
        let creation = creation(29);
        let proxy =
            EstablishedActor::<StableProxy<Worker>>::issued(TestInstalled::new(TestEndpoint));
        let (stopping, shutdown) = ProxyStoppingMember::begin(
            MemberRole::declared(RosterPosition::new(0), SearchRole),
            creation,
            proxy,
        );
        let waiting = match stopping.accept_operation(SettledItem::Unattempted(shutdown)) {
            Ok(ControlFlow::Continue(waiting)) => waiting,
            Ok(ControlFlow::Break(_)) | Err(_) => {
                panic!("rejected shutdown alone cannot prove proxy retirement")
            }
        };
        let stopped = crate::ChildStopped::new(creation, Ok(Exit::Normal), Instant::now());
        let retired = waiting
            .accept_stop(stopped)
            .unwrap_or_else(|_| panic!("the exact proxy exit closes the join"));

        match retired {
            ControlFlow::Break(RetiredProxyMember {
                rejected: Some((_, SettledItem::Unattempted(shutdown))),
                stopped,
                ..
            }) => {
                assert_eq!(shutdown.creation().get(), 29);
                assert_eq!(stopped.child.get(), 29);
            }
            ControlFlow::Continue(_) | ControlFlow::Break(_) => {
                panic!("the retired result retains rejection and exact exit")
            }
        }
    }
}
