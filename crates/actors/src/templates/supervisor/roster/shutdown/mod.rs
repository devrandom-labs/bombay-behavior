//! Fixed-roster shutdown and retained member ownership.

mod member;

use core::ops::ControlFlow;

use behavior::{
    ActionItemResult, Behavior, BehaviorAddr, ChildReport, CreationId, CreationSettlement,
    CreationsSettled, EndpointAddress, EstablishedRecipient, ItemSettlement, SettledItem, Step,
};

use crate::templates::roster::RoleName;
use crate::templates::worker::WorkerPreparationExpectation;
use crate::worker::WorkerSource;
use crate::{
    ChildStopped, ProxyInputResult, ProxyOperation, ProxyOutcome, ScheduleAfter, StableProxy,
};

use super::member::RosterOwner;
use super::protocol::{MemberStatus, UnavailablePhase};
use super::proxy::{
    FixedRoster, ProxyCustody, ProxyStartingMember, ProxyStoppingMember, proxy_settlement_identity,
    resolve_proxy_creation,
};
use super::recovery::{
    PreparedParticipant, RecoveryBatch, RecoveryMember, RecoveryRetirement, RecoveryRosterOwner,
    RestartReleaseState, UnissuedReplacements,
};
use super::role::RosterPosition;
use super::{ActorDrainPolicy, RosterPreparation, StartupPlan};
use crate::templates::drain::ShutdownDeadline;
use crate::templates::schedule::ScheduleKey;
pub(super) use member::{FixedProxyOwnership, FixedShutdownMember};

pub(super) struct FixedShutdown<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    members: Vec<FixedShutdownMember<Role, Worker, Plan>>,
    unrouted_proxies: Option<CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker, Plan>>>,
    cancelled_recoveries: Vec<CancelledRecovery>,
    /// The one source request still outstanding when shutdown began.
    preparation: Option<WorkerPreparationExpectation>,
    deadline: ShutdownDeadline,
}

impl<Role, Worker, Plan> FixedShutdown<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn append_status(
        &self,
        members: &mut Vec<(RosterPosition, MemberStatus<Worker::Protocol>)>,
    ) {
        for member in &self.members {
            member.append_status(members);
        }
    }

    pub(super) fn capability(
        &self,
        expected: &Role,
    ) -> Option<Result<EstablishedRecipient<Worker::Protocol>, UnavailablePhase>>
    where
        Role: Eq,
    {
        self.members
            .iter()
            .find_map(|member| member.capability_phase(expected))
            .map(Err)
    }
}

pub(super) enum CancelledRecovery {
    Awaiting(ScheduleKey),
    Waiting(ScheduleKey),
    Returned {
        timer: Option<ScheduleKey>,
        input: ActionItemResult<ScheduleAfter>,
    },
    Elapsed,
}

impl CancelledRecovery {
    fn accept_schedule(
        self,
        input: ActionItemResult<ScheduleAfter>,
    ) -> Result<Self, (Self, ActionItemResult<ScheduleAfter>)> {
        let Self::Awaiting(timer) = self else {
            return Err((self, input));
        };
        match timer.admit_result(input) {
            Ok(input) => {
                let armed = matches!(
                    input,
                    behavior::SettledItem::Attempted(behavior::ItemSettlement::Accepted(_))
                );
                Ok(Self::Returned {
                    timer: armed.then_some(timer),
                    input,
                })
            }
            Err(input) => Err((Self::Awaiting(timer), input)),
        }
    }

    fn accept_elapsed(
        self,
        elapsed: crate::TimerElapsed,
    ) -> Result<Self, (Self, crate::TimerElapsed)> {
        match self {
            Self::Waiting(timer) => match timer.admit_elapsed(elapsed) {
                Ok(_elapsed) => Ok(Self::Elapsed),
                Err(elapsed) => Err((Self::Waiting(timer), elapsed)),
            },
            Self::Returned {
                timer: Some(timer),
                input,
            } => match timer.admit_elapsed(elapsed) {
                Ok(_elapsed) => Ok(Self::Returned { timer: None, input }),
                Err(elapsed) => Err((
                    Self::Returned {
                        timer: Some(timer),
                        input,
                    },
                    elapsed,
                )),
            },
            other => Err((other, elapsed)),
        }
    }
}

impl<Role, Worker, Plan> ProxyCustody<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    fn begin_shutdown(
        self,
    ) -> (
        FixedShutdownMember<Role, Worker, Plan>,
        ProxyOperation<behavior::Here, Worker, Plan>,
    ) {
        let (proxy, operation) = ProxyStoppingMember::begin(self.role, self.creation, self.proxy);
        (
            FixedShutdownMember::Proxy {
                proxy: ControlFlow::Continue(proxy),
                ownership: self.ownership,
            },
            operation,
        )
    }
}

impl<Role, Worker, Plan> RecoveryBatch<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    fn begin_shutdown(
        self,
    ) -> (
        impl Iterator<Item = ProxyCustody<Role, Worker, Plan>>,
        Option<CancelledRecovery>,
    ) {
        let cancelled = match self.release {
            RestartReleaseState::Scheduling { timer } => Some(CancelledRecovery::Awaiting(timer)),
            RestartReleaseState::Waiting { timer } => Some(CancelledRecovery::Waiting(timer)),
            RestartReleaseState::Ready => None,
        };
        (
            self.members.into_iter().map(RecoveryMember::into_custody),
            cancelled,
        )
    }
}

impl<Role, Worker, Plan> FixedShutdown<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn begin_with_unissued_replacements(
        owners: Vec<RosterOwner<Role, Worker, Plan>>,
        replacements: UnissuedReplacements<Role, Worker, Plan>,
        actor_drain: ActorDrainPolicy,
    ) -> (
        Self,
        Vec<(RosterPosition, ProxyOperation<behavior::Here, Worker, Plan>)>,
        Option<ScheduleAfter>,
    ) {
        let (mut shutdown, mut operations, schedule) = Self::begin(owners, None, actor_drain);
        let UnissuedReplacements { peers, trigger } = replacements;
        let unissued = peers
            .into_iter()
            .map(|PreparedParticipant { member, submission }| member.into_custody(Some(submission)))
            .chain(trigger);
        for custody in unissued {
            let (member, operation) = custody.begin_shutdown();
            operations.push((member.position(), operation));
            shutdown.members.push(member);
        }
        shutdown.members.sort_by_key(FixedShutdownMember::position);
        operations.sort_by_key(|(position, _)| *position);
        (shutdown, operations, schedule)
    }

    pub(super) fn live_proxy_role(&self, child: CreationId) -> Option<RoleName<Role>> {
        self.members
            .iter()
            .find_map(|member| member.live_proxy_role(child))
    }

    pub(super) fn begin(
        owners: Vec<RosterOwner<Role, Worker, Plan>>,
        mut preparation: Option<WorkerPreparationExpectation>,
        actor_drain: ActorDrainPolicy,
    ) -> (
        Self,
        Vec<(RosterPosition, ProxyOperation<behavior::Here, Worker, Plan>)>,
        Option<ScheduleAfter>,
    ) {
        let mut operations = Vec::new();
        let mut members = Vec::new();
        let mut live = Vec::new();
        let mut cancelled_recoveries = Vec::new();
        for owner in owners {
            match owner {
                RosterOwner::Recovery(RecoveryRosterOwner::Preparing(recovery)) => {
                    let (expected, participants) = recovery.into_shutdown();
                    preparation = Some(expected);
                    live.extend(participants);
                }
                RosterOwner::Recovery(RecoveryRosterOwner::Admitted(recovery)) => {
                    let (participants, cancelled) = recovery.begin_shutdown();
                    live.extend(participants);
                    cancelled_recoveries.extend(cancelled);
                }
                RosterOwner::Starting(ProxyStartingMember::CreatingProxy {
                    role,
                    witness,
                    operation,
                    exit,
                }) => members.push(FixedShutdownMember::AwaitingProxyBirth {
                    role,
                    creation: operation.creation(),
                    ownership: FixedProxyOwnership::InitialInputCancelled { witness, operation },
                    exit,
                }),
                RosterOwner::Starting(ProxyStartingMember::CreatingDormantProxy {
                    role,
                    creation,
                    exit,
                }) => members.push(FixedShutdownMember::AwaitingProxyBirth {
                    role,
                    creation,
                    ownership: FixedProxyOwnership::Unavailable,
                    exit,
                }),
                RosterOwner::Starting(ProxyStartingMember::ProxyBirthRejected {
                    role,
                    witness,
                    operation,
                    settlement,
                }) => members.push(FixedShutdownMember::AbsentProxy {
                    role,
                    ownership: FixedProxyOwnership::InitialInputCancelled { witness, operation },
                    settlement: Some(settlement),
                    exit: None,
                }),
                RosterOwner::Unrecovered(member) => members.push(member.into_shutdown()),
                RosterOwner::Stopping(proxy) => members.push(FixedShutdownMember::Proxy {
                    proxy: ControlFlow::Continue(proxy),
                    ownership: FixedProxyOwnership::Unavailable,
                }),
                RosterOwner::Retired { proxy, ownership } => {
                    members.push(FixedShutdownMember::Proxy {
                        proxy: ControlFlow::Break(proxy),
                        ownership,
                    })
                }
                owner @ (RosterOwner::Starting(
                    ProxyStartingMember::WaitingForAuthorization { .. }
                    | ProxyStartingMember::Initial { .. }
                    | ProxyStartingMember::DormantProxy { .. },
                )
                | RosterOwner::Online(_)
                | RosterOwner::Empty(_)
                | RosterOwner::AwaitingRecovery(_)) => match owner.into_custody() {
                    Ok(custody) => live.push(custody),
                    Err(_) => unreachable!("every independent member owns a live proxy"),
                },
            }
        }
        for custody in live {
            let (member, operation) = custody.begin_shutdown();
            operations.push((member.position(), operation));
            members.push(member);
        }
        members.sort_by_key(FixedShutdownMember::position);
        operations.sort_by_key(|(position, _)| *position);
        let (deadline, schedule) = ShutdownDeadline::begin(actor_drain);
        (
            Self {
                members,
                unrouted_proxies: None,
                cancelled_recoveries,
                preparation,
                deadline,
            },
            operations,
            schedule,
        )
    }

    pub(super) fn into_step(
        self,
        recovery: RecoveryRetirement,
    ) -> (Self, Step<behavior::Never, behavior::Stopped>) {
        match &self.deadline {
            ShutdownDeadline::NotScheduled(_) | ShutdownDeadline::Elapsed(_) => {
                (self, Step::Stop(behavior::Stopped))
            }
            ShutdownDeadline::Unlimited
            | ShutdownDeadline::Scheduling(_)
            | ShutdownDeadline::Waiting(_) => match self
                .cancelled_recoveries
                .iter()
                .find(|recovery| matches!(recovery, CancelledRecovery::Awaiting(_)))
            {
                Some(_) => (self, Step::Continue),
                None => match self.members.iter().find(|member| member.is_unresolved()) {
                    Some(_) => (self, Step::Continue),
                    None => match recovery {
                        RecoveryRetirement::Ready => (self, Step::Stop(behavior::Stopped)),
                        RecoveryRetirement::WaitingForWorkerSource => (self, Step::Continue),
                    },
                },
            },
        }
    }

    pub(super) fn accept_schedule(
        self,
        input: ActionItemResult<ScheduleAfter>,
    ) -> Result<Self, (Self, ActionItemResult<ScheduleAfter>)> {
        let Self {
            members,
            unrouted_proxies,
            cancelled_recoveries,
            preparation,
            mut deadline,
        } = self;
        let mut remaining_recoveries = cancelled_recoveries.into_iter();
        let mut cancelled_recoveries = Vec::with_capacity(remaining_recoveries.len());
        let mut input = input;
        while let Some(recovery) = remaining_recoveries.next() {
            match recovery.accept_schedule(input) {
                Ok(recovery) => {
                    cancelled_recoveries.push(recovery);
                    cancelled_recoveries.extend(remaining_recoveries);
                    return Ok(Self {
                        members,
                        unrouted_proxies,
                        cancelled_recoveries,
                        preparation,
                        deadline,
                    });
                }
                Err((recovery, returned)) => {
                    cancelled_recoveries.push(recovery);
                    input = returned;
                }
            }
        }
        match deadline.accept_schedule(input) {
            Ok(()) => Ok(Self {
                members,
                unrouted_proxies,
                cancelled_recoveries,
                preparation,
                deadline,
            }),
            Err(input) => Err((
                Self {
                    members,
                    unrouted_proxies,
                    cancelled_recoveries,
                    preparation,
                    deadline,
                },
                input,
            )),
        }
    }

    pub(super) fn accept_elapsed(
        self,
        elapsed: crate::TimerElapsed,
    ) -> Result<Self, (Self, crate::TimerElapsed)> {
        let Self {
            members,
            unrouted_proxies,
            cancelled_recoveries,
            preparation,
            mut deadline,
        } = self;
        let mut remaining_recoveries = cancelled_recoveries.into_iter();
        let mut cancelled_recoveries = Vec::with_capacity(remaining_recoveries.len());
        let mut elapsed = elapsed;
        while let Some(recovery) = remaining_recoveries.next() {
            match recovery.accept_elapsed(elapsed) {
                Ok(recovery) => {
                    cancelled_recoveries.push(recovery);
                    cancelled_recoveries.extend(remaining_recoveries);
                    return Ok(Self {
                        members,
                        unrouted_proxies,
                        cancelled_recoveries,
                        preparation,
                        deadline,
                    });
                }
                Err((recovery, returned)) => {
                    cancelled_recoveries.push(recovery);
                    elapsed = returned;
                }
            }
        }
        match deadline.accept_elapsed(elapsed) {
            Ok(()) => Ok(Self {
                members,
                unrouted_proxies,
                cancelled_recoveries,
                preparation,
                deadline,
            }),
            Err(elapsed) => Err((
                Self {
                    members,
                    unrouted_proxies,
                    cancelled_recoveries,
                    preparation,
                    deadline,
                },
                elapsed,
            )),
        }
    }

    pub(super) fn accept_preparation_start<Source>(
        mut self,
        result: ActionItemResult<RosterPreparation<Source, Role, Worker, Plan>>,
    ) -> Result<
        ControlFlow<
            (
                Self,
                ActionItemResult<RosterPreparation<Source, Role, Worker, Plan>>,
            ),
            Self,
        >,
        (
            Self,
            ActionItemResult<RosterPreparation<Source, Role, Worker, Plan>>,
        ),
    >
    where
        Source: WorkerSource<Role, Worker, Plan>,
        Role: Send + Sync,
        EstablishedRecipient<Worker::Protocol>: Send,
        Worker: Send,
    {
        let Some(expected) = self
            .preparation
            .take_if(|expected| expected.accepts_issued(&result))
        else {
            return Err((self, result));
        };
        match result {
            SettledItem::Attempted(ItemSettlement::Accepted(started)) => {
                match expected.accept_start(&started) {
                    Ok(expected) => {
                        self.preparation = Some(expected);
                        Ok(ControlFlow::Continue(self))
                    }
                    Err(expected) => {
                        self.preparation = Some(expected);
                        Err((
                            self,
                            SettledItem::Attempted(ItemSettlement::Accepted(started)),
                        ))
                    }
                }
            }
            result @ (SettledItem::Attempted(ItemSettlement::Corrupt { .. })
            | SettledItem::Unattempted(_)) => Ok(ControlFlow::Break((self, result))),
            SettledItem::Attempted(ItemSettlement::Rejected { reason, .. }) => match reason {},
            SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
                match prerequisite {}
            }
        }
    }

    pub(super) fn accept_preparation_return<Source>(
        mut self,
        returned: super::WorkerPreparation<Source, Role, Worker, Plan>,
    ) -> Result<
        (Self, super::WorkerPreparation<Source, Role, Worker, Plan>),
        (Self, super::WorkerPreparation<Source, Role, Worker, Plan>),
    >
    where
        Source: WorkerSource<Role, Worker, Plan>,
        Worker: Send,
    {
        match self
            .preparation
            .take_if(|expected| expected.accepts_return(&returned))
        {
            Some(_) => Ok((self, returned)),
            None => Err((self, returned)),
        }
    }

    pub(super) fn accept_births(
        self,
        proxies: CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker, Plan>>,
    ) -> Result<
        (Self, Vec<ProxyOperation<behavior::Here, Worker, Plan>>),
        (
            Self,
            CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker, Plan>>,
        ),
    > {
        let Self {
            members,
            unrouted_proxies,
            cancelled_recoveries,
            preparation,
            deadline,
        } = self;
        if unrouted_proxies.is_some() {
            return Err((
                Self {
                    members,
                    unrouted_proxies,
                    cancelled_recoveries,
                    preparation,
                    deadline,
                },
                proxies,
            ));
        }

        let settlement = proxies.into_settlement();
        match &settlement {
            CreationSettlement::Settled(settlements)
                if settlements.len() == members.len()
                    && settlements
                        .iter()
                        .zip(&members)
                        .all(|(settlement, member)| {
                            let (creation, kind) = proxy_settlement_identity(settlement);
                            member.awaits_creation(creation, kind)
                        }) => {}
            CreationSettlement::Rejected { creations, .. }
            | CreationSettlement::Corrupt { creations, .. }
                if creations.len() == members.len()
                    && creations.iter().zip(&members).all(|(creation, member)| {
                        member.awaits_creation(creation.id(), creation.kind())
                    }) => {}
            _ => {
                return Err((
                    Self {
                        members,
                        unrouted_proxies: None,
                        cancelled_recoveries,
                        preparation,
                        deadline,
                    },
                    CreationsSettled::new(settlement),
                ));
            }
        }

        let mut operations = Vec::new();
        let (members, unrouted_proxies) = match settlement {
            CreationSettlement::Settled(settlements) => {
                let members = members
                    .into_iter()
                    .zip(settlements)
                    .map(|(member, settlement)| {
                        let (member, shutdown) =
                            member.settle_birth(resolve_proxy_creation(settlement));
                        operations.extend(shutdown);
                        member
                    })
                    .collect();
                (members, None)
            }
            settlement @ (CreationSettlement::Rejected { .. }
            | CreationSettlement::Corrupt { .. }) => (
                members
                    .into_iter()
                    .map(FixedShutdownMember::abandon_birth)
                    .collect(),
                Some(CreationsSettled::new(settlement)),
            ),
        };
        Ok((
            Self {
                members,
                unrouted_proxies,
                cancelled_recoveries,
                preparation,
                deadline,
            },
            operations,
        ))
    }

    pub(super) fn accept_operation(
        self,
        settlement: ProxyInputResult<behavior::Here, Worker, Plan>,
    ) -> Result<Self, (Self, ProxyInputResult<behavior::Here, Worker, Plan>)> {
        let Self {
            members,
            unrouted_proxies,
            cancelled_recoveries,
            preparation,
            deadline,
        } = self;
        let mut remaining_members = members.into_iter();
        let mut members = Vec::with_capacity(remaining_members.len());
        let mut settlement = settlement;
        while let Some(member) = remaining_members.next() {
            match member.accept_operation(settlement) {
                Ok(member) => {
                    members.push(member);
                    members.extend(remaining_members);
                    return Ok(Self {
                        members,
                        unrouted_proxies,
                        cancelled_recoveries,
                        preparation,
                        deadline,
                    });
                }
                Err((member, returned)) => {
                    members.push(member);
                    settlement = returned;
                }
            }
        }
        Err((
            Self {
                members,
                unrouted_proxies,
                cancelled_recoveries,
                preparation,
                deadline,
            },
            settlement,
        ))
    }

    pub(super) fn accept_outcome(
        mut self,
        report: ChildReport<ProxyOutcome<Worker, Plan>>,
    ) -> Result<Self, (Self, ChildReport<ProxyOutcome<Worker, Plan>>)> {
        let declaration = match self
            .members
            .iter()
            .position(|member| member.owns_outcome_source(report.child))
        {
            Some(declaration) => declaration,
            None => return Err((self, report)),
        };
        let member = self.members.remove(declaration);
        match member.accept_outcome(report) {
            Ok(member) => {
                self.members.insert(declaration, member);
                Ok(self)
            }
            Err((member, report)) => {
                self.members.insert(declaration, member);
                Err((self, report))
            }
        }
    }

    pub(super) fn accept_stop(
        mut self,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    ) -> Result<Self, (Self, ChildStopped<BehaviorAddr<Worker>>)> {
        let declaration = match self
            .members
            .iter()
            .position(|member| member.accepts_stop(&stopped))
        {
            Some(declaration) => declaration,
            None => return Err((self, stopped)),
        };
        let member = self.members.remove(declaration);
        match member.accept_stop(stopped) {
            Ok(member) => {
                self.members.insert(declaration, member);
                Ok(self)
            }
            Err((member, stopped)) => {
                self.members.insert(declaration, member);
                Err((self, stopped))
            }
        }
    }
}

impl<Role, Worker, Plan> FixedRoster<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn begin_shutdown(
        self,
        actor_drain: ActorDrainPolicy,
    ) -> Result<
        (
            FixedShutdown<Role, Worker, Plan>,
            Vec<ProxyOperation<behavior::Here, Worker, Plan>>,
            Option<ScheduleAfter>,
        ),
        Self,
    > {
        let (members, preparation) = match self {
            Self::Operating(members) | Self::CreatingInitialProxies(members) => (members, None),
            Self::PreparingInitialWorkers { expected, owners } => (owners, Some(expected)),
            Self::ShuttingDown(shutdown) => return Ok((shutdown, Vec::new(), None)),
            roster => return Err(roster),
        };
        let (shutdown, operations, schedule) =
            FixedShutdown::begin(members, preparation, actor_drain);
        Ok((
            shutdown,
            operations
                .into_iter()
                .map(|(_, operation)| operation)
                .collect(),
            schedule,
        ))
    }
}
