//! Fixed-roster shutdown and retained member ownership.

mod member;

use core::ops::ControlFlow;
use std::collections::HashMap;

use behavior::{
    ActionItemResult, Behavior, BehaviorAddr, ChildReport, CreationId, CreationSettlement,
    CreationsSettled, EndpointAddress, EstablishedRecipient, Step,
};
use foldhash::fast::RandomState;

use crate::templates::roster::RoleName;
use crate::templates::worker::WorkerPreparationExpectation;
use crate::worker::WorkerSource;
use crate::{
    ChildStopped, ProxyInputResult, ProxyOperation, ProxyOutcome, ScheduleAfter, StableProxy,
    TimerId,
};

use super::super::proxy_input_creation;
use super::member::{OwnerTable, RosterOwner};
use super::protocol::{MemberStatus, UnavailablePhase};
use super::proxy::{
    FixedRoster, ProxyCustody, ProxyStartingMember, ProxyStoppingMember, proxy_settlement_identity,
    resolve_proxy_creation,
};
use super::recovery::{
    PreparationStartResolution, PreparedParticipant, RecoveryBatch, RecoveryMember,
    RecoveryRetirement, RecoveryRosterOwner, RestartReleaseState, UnissuedReplacements,
    resolve_preparation_start,
};
use super::role::RosterPosition;
use super::{ActorDrainPolicy, RosterPreparation};
use crate::templates::drain::ShutdownDeadline;
use crate::templates::schedule::ScheduleKey;
pub(super) use member::{FixedProxyOwnership, FixedShutdownMember};

pub(super) struct FixedShutdown<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    members: Vec<FixedShutdownMember<Role, Worker>>,
    by_creation: HashMap<CreationId, usize, RandomState>,
    unrouted_proxies: Option<CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>>,
    cancelled_recoveries: Vec<CancelledRecovery>,
    by_timer: HashMap<TimerId, usize, RandomState>,
    /// The one source request still outstanding when shutdown began.
    preparation: Option<WorkerPreparationExpectation>,
    deadline: ShutdownDeadline,
}

impl<Role, Worker> FixedShutdown<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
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
    const fn timer_id(&self) -> Option<TimerId> {
        match self {
            Self::Awaiting(timer) | Self::Waiting(timer) => Some(timer.id),
            Self::Returned {
                timer: Some(timer), ..
            } => Some(timer.id),
            Self::Returned { timer: None, .. } | Self::Elapsed => None,
        }
    }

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

impl<Role, Worker> ProxyCustody<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn begin_shutdown(
        self,
    ) -> (
        FixedShutdownMember<Role, Worker>,
        ProxyOperation<behavior::Here, Worker>,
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

impl<Role, Worker> RecoveryBatch<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn begin_shutdown(
        self,
    ) -> (
        impl Iterator<Item = ProxyCustody<Role, Worker>>,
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

impl<Role, Worker> FixedShutdown<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn begin_with_unissued_replacements(
        owners: OwnerTable<Role, Worker>,
        replacements: UnissuedReplacements<Role, Worker>,
        actor_drain: ActorDrainPolicy,
    ) -> (
        Self,
        Vec<(RosterPosition, ProxyOperation<behavior::Here, Worker>)>,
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
        shutdown.rebuild_creation_index();
        operations.sort_by_key(|(position, _)| *position);
        (shutdown, operations, schedule)
    }

    fn rebuild_creation_index(&mut self) {
        self.by_creation.clear();
        for (index, member) in self.members.iter().enumerate() {
            if let Some(creation) = member.creation_id() {
                self.by_creation.insert(creation, index);
            }
        }
    }

    pub(super) fn live_proxy_role(&self, child: CreationId) -> Option<RoleName<Role>> {
        let &index = self.by_creation.get(&child)?;
        self.members[index].live_proxy_role()
    }

    pub(super) fn begin(
        owners: OwnerTable<Role, Worker>,
        mut preparation: Option<WorkerPreparationExpectation>,
        actor_drain: ActorDrainPolicy,
    ) -> (
        Self,
        Vec<(RosterPosition, ProxyOperation<behavior::Here, Worker>)>,
        Option<ScheduleAfter>,
    ) {
        let mut operations = Vec::new();
        let mut members = Vec::new();
        let mut live = Vec::new();
        let mut cancelled_recoveries = Vec::new();
        for owner in owners.into_vec() {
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
                    creation,
                    submission,
                    exit,
                }) => members.push(FixedShutdownMember::AwaitingProxyBirth {
                    role,
                    creation,
                    ownership: match submission {
                        Some(submission) => FixedProxyOwnership::Prepared(submission),
                        None => FixedProxyOwnership::Unavailable,
                    },
                    exit,
                }),
                RosterOwner::Starting(ProxyStartingMember::ProxyBirthRejected {
                    role,
                    submission,
                }) => members.push(FixedShutdownMember::AbsentProxy {
                    role,
                    ownership: FixedProxyOwnership::Prepared(submission),
                    settlement: None,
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
                    | ProxyStartingMember::InitialInputRejected { .. }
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
        let by_timer = cancelled_recoveries
            .iter()
            .enumerate()
            .filter_map(|(index, recovery)| recovery.timer_id().map(|timer| (timer, index)))
            .collect();
        let (deadline, schedule) = ShutdownDeadline::begin(actor_drain);
        let mut shutdown = Self {
            members,
            by_creation: HashMap::default(),
            unrouted_proxies: None,
            cancelled_recoveries,
            by_timer,
            preparation,
            deadline,
        };
        shutdown.rebuild_creation_index();
        (shutdown, operations, schedule)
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
        mut self,
        input: ActionItemResult<ScheduleAfter>,
    ) -> Result<Self, (Self, ActionItemResult<ScheduleAfter>)> {
        let timer_id = ScheduleKey::result_id(&input);
        let input = match self.by_timer.get(&timer_id).copied() {
            Some(index) => {
                let current = self.cancelled_recoveries.swap_remove(index);
                match current.accept_schedule(input) {
                    Ok(next) => {
                        self.cancelled_recoveries.push(next);
                        let last = self
                            .cancelled_recoveries
                            .len()
                            .checked_sub(1)
                            .expect("pushed recovery is present");
                        self.cancelled_recoveries.swap(index, last);
                        return Ok(self);
                    }
                    Err((unchanged, returned)) => {
                        self.cancelled_recoveries.push(unchanged);
                        let last = self
                            .cancelled_recoveries
                            .len()
                            .checked_sub(1)
                            .expect("pushed recovery is present");
                        self.cancelled_recoveries.swap(index, last);
                        returned
                    }
                }
            }
            None => input,
        };
        match self.deadline.accept_schedule(input) {
            Ok(()) => Ok(self),
            Err(input) => Err((self, input)),
        }
    }

    pub(super) fn accept_elapsed(
        mut self,
        elapsed: crate::TimerElapsed,
    ) -> Result<Self, (Self, crate::TimerElapsed)> {
        let elapsed = match self.by_timer.get(&elapsed.id).copied() {
            Some(index) => {
                let current = self.cancelled_recoveries.swap_remove(index);
                match current.accept_elapsed(elapsed) {
                    Ok(next) => {
                        self.cancelled_recoveries.push(next);
                        let last = self
                            .cancelled_recoveries
                            .len()
                            .checked_sub(1)
                            .expect("pushed recovery is present");
                        self.cancelled_recoveries.swap(index, last);
                        return Ok(self);
                    }
                    Err((unchanged, returned)) => {
                        self.cancelled_recoveries.push(unchanged);
                        let last = self
                            .cancelled_recoveries
                            .len()
                            .checked_sub(1)
                            .expect("pushed recovery is present");
                        self.cancelled_recoveries.swap(index, last);
                        returned
                    }
                }
            }
            None => elapsed,
        };
        match self.deadline.accept_elapsed(elapsed) {
            Ok(()) => Ok(self),
            Err(elapsed) => Err((self, elapsed)),
        }
    }

    pub(super) fn accept_preparation_start<Source>(
        mut self,
        result: ActionItemResult<RosterPreparation<Source, Role, Worker>>,
    ) -> Result<
        ControlFlow<
            (
                Self,
                ActionItemResult<RosterPreparation<Source, Role, Worker>>,
            ),
            Self,
        >,
        (
            Self,
            ActionItemResult<RosterPreparation<Source, Role, Worker>>,
        ),
    >
    where
        Source: WorkerSource<Role, Worker>,
        Role: Send + Sync,
        EstablishedRecipient<Worker::Protocol>: Send,
        Worker: Send,
    {
        let Some(expected) = self.preparation.take() else {
            return Err((self, result));
        };
        match resolve_preparation_start(expected, result) {
            PreparationStartResolution::Started(expected) => {
                self.preparation = Some(expected);
                Ok(ControlFlow::Continue(self))
            }
            PreparationStartResolution::Unstarted { request, fault } => {
                let returned = match fault {
                    Some(fault) => {
                        behavior::SettledItem::Attempted(behavior::ItemSettlement::Corrupt {
                            item: request,
                            fault,
                        })
                    }
                    None => behavior::SettledItem::Unattempted(request),
                };
                Ok(ControlFlow::Break((self, returned)))
            }
            PreparationStartResolution::Unrelated { expected, input } => {
                self.preparation = Some(expected);
                Err((self, input))
            }
        }
    }

    pub(super) fn accept_preparation_return<Source>(
        mut self,
        returned: super::WorkerPreparation<Source, Role, Worker>,
    ) -> Result<
        (Self, super::WorkerPreparation<Source, Role, Worker>),
        (Self, super::WorkerPreparation<Source, Role, Worker>),
    >
    where
        Source: WorkerSource<Role, Worker>,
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
        proxies: CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>,
    ) -> Result<
        (Self, Vec<ProxyOperation<behavior::Here, Worker>>),
        (
            Self,
            CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>,
        ),
    > {
        let Self {
            members,
            by_creation,
            unrouted_proxies,
            cancelled_recoveries,
            by_timer,
            preparation,
            deadline,
        } = self;
        if unrouted_proxies.is_some() {
            return Err((
                Self {
                    members,
                    by_creation,
                    unrouted_proxies,
                    cancelled_recoveries,
                    by_timer,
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
                        by_creation,
                        unrouted_proxies: None,
                        cancelled_recoveries,
                        by_timer,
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
                by_creation,
                unrouted_proxies,
                cancelled_recoveries,
                by_timer,
                preparation,
                deadline,
            },
            operations,
        ))
    }

    fn update_member_in_place<E>(
        &mut self,
        index: usize,
        transition: impl FnOnce(
            FixedShutdownMember<Role, Worker>,
        ) -> Result<
            FixedShutdownMember<Role, Worker>,
            (FixedShutdownMember<Role, Worker>, E),
        >,
    ) -> Result<(), E> {
        let current = self.members.swap_remove(index);
        let (next, result) = match transition(current) {
            Ok(next) => (next, Ok(())),
            Err((unchanged, error)) => (unchanged, Err(error)),
        };
        self.members.push(next);
        let last = self
            .members
            .len()
            .checked_sub(1)
            .expect("pushed member is present");
        self.members.swap(index, last);
        result
    }

    pub(super) fn accept_operation(
        mut self,
        settlement: ProxyInputResult<behavior::Here, Worker>,
    ) -> Result<Self, (Self, ProxyInputResult<behavior::Here, Worker>)> {
        let child = proxy_input_creation(&settlement);
        let Some(&index) = self.by_creation.get(&child) else {
            return Err((self, settlement));
        };
        match self.update_member_in_place(index, |member| member.accept_operation(settlement)) {
            Ok(()) => Ok(self),
            Err(settlement) => Err((self, settlement)),
        }
    }

    pub(super) fn accept_outcome(
        mut self,
        report: ChildReport<ProxyOutcome<Worker>>,
    ) -> Result<Self, (Self, ChildReport<ProxyOutcome<Worker>>)> {
        let Some(&index) = self.by_creation.get(&report.child) else {
            return Err((self, report));
        };
        match self.update_member_in_place(index, |member| member.accept_outcome(report)) {
            Ok(()) => Ok(self),
            Err(report) => Err((self, report)),
        }
    }

    pub(super) fn accept_stop(
        mut self,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    ) -> Result<Self, (Self, ChildStopped<BehaviorAddr<Worker>>)> {
        let Some(&index) = self.by_creation.get(&stopped.child) else {
            return Err((self, stopped));
        };
        match self.update_member_in_place(index, |member| member.accept_stop(stopped)) {
            Ok(()) => Ok(self),
            Err(stopped) => Err((self, stopped)),
        }
    }
}

impl<Role, Worker> FixedRoster<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn begin_shutdown(
        self,
        actor_drain: ActorDrainPolicy,
    ) -> Result<
        (
            FixedShutdown<Role, Worker>,
            Vec<ProxyOperation<behavior::Here, Worker>>,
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
