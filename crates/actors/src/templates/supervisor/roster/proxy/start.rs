//! Fixed-roster proxy birth, authorization, and owner-input settlement.

use core::ops::ControlFlow;
use std::collections::VecDeque;

use behavior::{
    Behavior, BehaviorAddr, ChildCreationOutcome, CreationId, CreationKind, CreationSettlement,
    CreationsSettled, EndpointAddress, EstablishedActor, ItemSettlement, SettledItem,
};

use crate::templates::proxy::PendingProxyInput;
use crate::templates::roster::RoleName;
use crate::worker::PreparedWorker;
use crate::{ChildStopped, ProxyInputResult, ProxyOperation, ReplyChannel, StableProxy};

use super::super::super::proxy_input_creation;
use super::super::diagnostic::ProxyCreationFailure;
use super::super::member::{LiveProxy, OwnerTable, RosterOwner};
use super::super::protocol::{MemberStatus, UnavailablePhase};
use super::super::role::{MemberRole, RosterPosition};
use super::super::{FixedSupervisorError, FixedSupervisorEvent};
use super::{
    FixedRoster, ProxyBirthResolution, ProxyCreationSettlement, ProxyExit, ProxyStoppingMember,
    proxy_settlement_identity, resolve_proxy_creation,
};

pub(in super::super) enum ProxyStartingMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    CreatingProxy {
        role: MemberRole<Role>,
        creation: CreationId,
        submission: Option<crate::WorkerSubmission<Worker>>,
        exit: Option<ChildStopped<BehaviorAddr<Worker>>>,
    },
    WaitingForAuthorization {
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker>>,
        submission: crate::WorkerSubmission<Worker>,
    },
    Initial {
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker>>,
        pending: PendingProxyInput<Worker>,
        prepared: Option<crate::WorkerSubmission<Worker>>,
    },
    InitialInputRejected {
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker>>,
        prepared: Option<crate::WorkerSubmission<Worker>>,
    },
    ProxyBirthRejected {
        role: MemberRole<Role>,
        submission: crate::WorkerSubmission<Worker>,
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

fn is_established<Worker>(settlement: &ProxyCreationSettlement<Worker>) -> bool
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
pub(in super::super) fn start_prepared_workers<Role, Worker>(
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
    pub(in super::super) fn early_exits(
        &self,
    ) -> Vec<(RosterPosition, ChildStopped<BehaviorAddr<Worker>>)> {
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

    pub(in super::super) fn accept_births<PreparationStart, PreparationReturn, Replies>(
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
                    let (creation, kind) = proxy_settlement_identity(settlement);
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

    pub(in super::super) fn authorize<PreparationStart, PreparationReturn, Replies>(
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

    pub(in super::super) fn accept_operation<PreparationStart, PreparationReturn, Replies>(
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
    pub(in super::super) fn append_status(
        &self,
        members: &mut Vec<(RosterPosition, MemberStatus<Worker::Protocol>)>,
    ) {
        let (role, phase) = self.role_phase();
        members.push((role.position(), phase.status()));
    }

    pub(in super::super) const fn owned_creation(&self) -> Option<CreationId> {
        match self {
            Self::CreatingProxy { creation, .. }
            | Self::WaitingForAuthorization { creation, .. }
            | Self::Initial { creation, .. }
            | Self::InitialInputRejected { creation, .. }
            | Self::DormantProxy { creation, .. } => Some(*creation),
            Self::ProxyBirthRejected { .. } => None,
        }
    }

    pub(in super::super) fn role_phase(&self) -> (&MemberRole<Role>, UnavailablePhase) {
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

    pub(in super::super) fn live_proxy_role(&self) -> Option<RoleName<Role>> {
        match self {
            Self::WaitingForAuthorization { role, .. }
            | Self::Initial { role, .. }
            | Self::InitialInputRejected { role, .. }
            | Self::DormantProxy { role, .. } => Some(role.name()),
            Self::CreatingProxy { .. } | Self::ProxyBirthRejected { .. } => None,
        }
    }

    /// Keep the exit of a proxy whose birth has not settled yet.
    pub(in super::super) fn retain_early_exit(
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

    pub(in super::super) const fn early_exit(&self) -> Option<ChildStopped<BehaviorAddr<Worker>>> {
        match self {
            Self::CreatingProxy { exit, .. } => *exit,
            Self::WaitingForAuthorization { .. }
            | Self::Initial { .. }
            | Self::InitialInputRejected { .. }
            | Self::ProxyBirthRejected { .. }
            | Self::DormantProxy { .. } => None,
        }
    }

    pub(in super::super) fn live_proxy(&self) -> Option<LiveProxy<'_, Role, Worker>> {
        match self {
            Self::WaitingForAuthorization { role, proxy, .. }
            | Self::Initial { role, proxy, .. }
            | Self::DormantProxy { role, proxy, .. } => Some((role, proxy)),
            Self::CreatingProxy { .. }
            | Self::InitialInputRejected { .. }
            | Self::ProxyBirthRejected { .. } => None,
        }
    }

    pub(in super::super) fn position(&self) -> RosterPosition {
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
        settlement: ProxyCreationSettlement<Worker>,
    ) -> (Self, Option<ProxyCreationFailure<Role, Worker>>) {
        match (self, resolve_proxy_creation(settlement)) {
            (
                Self::CreatingProxy {
                    role,
                    creation,
                    submission: Some(submission),
                    exit: _,
                },
                ProxyBirthResolution::Committed(proxy),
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
                ProxyBirthResolution::Rejected(settlement),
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
                ProxyBirthResolution::Committed(proxy),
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

    pub(in super::super) fn authorization_count(&self) -> usize {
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
