//! Fixed-supervisor recovery policy, correlation sequences, stop admission, and worker-source custody.

use core::mem;
use core::num::NonZeroU64;
use std::collections::VecDeque;
use std::ops::ControlFlow;

use behavior::{
    ActionItemResult, Behavior, BehaviorAddr, ChildInputReason, ChildReport, CreationId,
    EndpointAddress, EstablishedActor, EstablishedRecipient, InterpreterFault, ItemSettlement,
    OwnedItem, SettledItem,
};

use crate::protocol::timer::ScheduleKey;
use crate::proxy::PendingProxyInput;
use crate::proxy::{
    ProxyInputResult, ProxyOperation, ProxyOperationId, ProxyOutcome, ReplacementOutcome,
    StableProxy,
};
use crate::supervisor::proxy_input_creation;
use crate::worker::WorkerAttempt;
use crate::worker::{
    PreparationTicket, PrepareWorkers, PreparedWorker, RecoveryRelease, RestartAdmission,
    RestartBudget, RoleName, StopKind, WorkerPreparationExpectation, WorkerPreparationOutcome,
    WorkerSource, admit_restart, stop_kind,
};
use crate::{
    ChildStopped, ScheduleAfter, ScheduleAfterRejection, TimerElapsed, TimerGeneration, TimerId,
};

use super::config::{MemberRole, RecoveryDenialReason, RosterPosition};
use super::member::{LiveProxy, OnlineMember, OwnerTable, RosterOwner};
use super::protocol::{
    MemberStatus, RecoveryDenied, RestartScheduleFailure, UnavailablePhase,
    WorkerPreparationFailure,
};
use super::proxy::{
    FixedRoster, ProxyCustody, ProxyStartingMember, ProxyStoppingMember, RetiredProxyMember,
    start_prepared_workers,
};
use super::shutdown::{FixedProxyOwnership, FixedShutdown, FixedShutdownMember};
use super::{
    DeferredRecovery, EstablishedRoster, Recovery, RecoveryDecision, RecoveryPolicy, RestartLimit,
    RestartRelease, RosterPreparation, Strategy,
};

#[derive(Clone, Copy)]
enum AutomaticEligibility {
    Permanent,
    Transient,
}

#[derive(Clone, Copy)]
struct RecoverySettings {
    eligibility: AutomaticEligibility,
    strategy: Strategy,
    limit: RestartLimit,
    release: RestartRelease,
}

pub(super) enum WorkerSourceCustody<Source, PreparationReturn> {
    Available(Source),
    PreparingWorkers,
    Retirement(PreparationReturn),
}

/// Exact source result retained after supervisor shutdown has closed recovery.
pub(super) enum WorkerPreparationRetirement<Source, Role, Worker>
where
    Source: WorkerSource<Role, Worker>,
    Role: Send + Sync,
    Worker: Behavior + Send,
    BehaviorAddr<Worker>: EndpointAddress,
    EstablishedRecipient<Worker::Protocol>: Send,
{
    Start(ActionItemResult<RosterPreparation<Source, Role, Worker>>),
    Returned(super::WorkerPreparation<Source, Role, Worker>),
}

struct AutomaticRecovery<Source, PreparationReturn> {
    settings: RecoverySettings,
    source: WorkerSourceCustody<Source, PreparationReturn>,
    budget: RestartBudget,
    correlations: RecoveryCorrelations,
}

enum SupervisorRecoveryState<Source, PreparationReturn> {
    Automatic(AutomaticRecovery<Source, PreparationReturn>),
    InitialOnly(WorkerSourceCustody<Source, PreparationReturn>),
    Temporary,
}

pub(super) struct SupervisorRecovery<Source, PreparationReturn> {
    state: SupervisorRecoveryState<Source, PreparationReturn>,
}

pub(super) enum RecoveryChoice<Source, PreparationReturn> {
    LeaveEmpty(SupervisorRecovery<Source, PreparationReturn>),
    SourceUnavailable {
        recovery: SupervisorRecovery<Source, PreparationReturn>,
        strategy: Strategy,
    },
    Prepare(RecoveryPreparation<Source>),
}

pub(super) struct RecoveryPreparation<Source> {
    settings: RecoverySettings,
    source: Source,
    budget: RestartBudget,
    correlations: RecoveryCorrelations,
}

pub(super) struct AwaitingWorkerSource {
    settings: RecoverySettings,
    budget: RestartBudget,
    correlations: RecoveryCorrelations,
}

pub(super) enum PreparationStartResolution<Request: OwnedItem> {
    Started(WorkerPreparationExpectation),
    Unstarted {
        request: Request,
        fault: Option<InterpreterFault>,
    },
    Unrelated {
        expected: WorkerPreparationExpectation,
        input: ActionItemResult<Request>,
    },
}

pub(super) fn resolve_preparation_start<Source, Role, Worker>(
    expected: WorkerPreparationExpectation,
    input: ActionItemResult<RosterPreparation<Source, Role, Worker>>,
) -> PreparationStartResolution<RosterPreparation<Source, Role, Worker>>
where
    Source: WorkerSource<Role, Worker>,
    Role: Send + Sync,
    Worker: Behavior + Send,
    BehaviorAddr<Worker>: EndpointAddress,
    EstablishedRecipient<Worker::Protocol>: Send,
{
    if !expected.accepts_issued(&input) {
        return PreparationStartResolution::Unrelated { expected, input };
    }
    match input {
        SettledItem::Attempted(ItemSettlement::Accepted(started)) => {
            match expected.accept_start(&started) {
                Ok(expected) => PreparationStartResolution::Started(expected),
                Err(expected) => PreparationStartResolution::Unrelated {
                    expected,
                    input: SettledItem::Attempted(ItemSettlement::Accepted(started)),
                },
            }
        }
        SettledItem::Attempted(ItemSettlement::Corrupt { item, fault }) => {
            PreparationStartResolution::Unstarted {
                request: item,
                fault: Some(fault),
            }
        }
        SettledItem::Unattempted(item) => PreparationStartResolution::Unstarted {
            request: item,
            fault: None,
        },
        SettledItem::Attempted(ItemSettlement::Rejected { reason, .. }) => match reason {},
        SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
            match prerequisite {}
        }
    }
}

pub(super) enum PreparationAcceptance<Role, Worker, Source>
where
    Source: WorkerSource<Role, Worker>,
    Worker: Behavior + Send,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Prepared {
        owners: OwnerTable<Role, Worker>,
        prepared: PreparedRecovery<Role, Worker>,
        source: Source,
    },
    Failed(FailedPreparation<Role, Worker, Source>),
}

pub(super) enum InitialPreparation<Role, Worker, Source>
where
    Source: WorkerSource<Role, Worker>,
    Worker: Behavior + Send,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Prepared {
        owners: OwnerTable<Role, Worker>,
        prepared: Vec<PreparedWorker<RoleName<Role>, Worker>>,
        source: Source,
    },
    Failed(FailedPreparation<Role, Worker, Source>),
}

pub(super) struct FailedPreparation<Role, Worker, Source>
where
    Source: WorkerSource<Role, Worker>,
    Worker: Behavior + Send,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    owners: OwnerTable<Role, Worker>,
    /// The stopped worker behind a recovery. Initial preparation has none, and
    /// neither has a recovery whose triggering proxy already stopped.
    trigger: Option<StoppedMember<Role, Worker>>,
    source: Source,
    diagnostic:
        WorkerPreparationFailure<Role, Worker, Source::WorkerRejection, Source::SourceRejection>,
}

pub(super) struct UnrecoveredMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    proxy: ProxyStoppingMember<Role, Worker>,
    ownership: FixedProxyOwnership<Worker>,
}

impl<Source, PreparationReturn> From<Recovery<Source>>
    for SupervisorRecovery<Source, PreparationReturn>
{
    fn from(recovery: Recovery<Source>) -> Self {
        match recovery.decision {
            RecoveryDecision::Permanent { source, policy } => {
                Self::automatic(AutomaticEligibility::Permanent, source, policy)
            }
            RecoveryDecision::Transient { source, policy } => {
                Self::automatic(AutomaticEligibility::Transient, source, policy)
            }
            RecoveryDecision::Temporary => Self::temporary(),
        }
    }
}

impl<Source, PreparationReturn> SupervisorRecovery<Source, PreparationReturn> {
    const fn automatic(
        eligibility: AutomaticEligibility,
        source: Source,
        RecoveryPolicy {
            strategy,
            limit,
            delay: release,
        }: RecoveryPolicy,
    ) -> Self {
        Self {
            state: SupervisorRecoveryState::Automatic(AutomaticRecovery {
                settings: RecoverySettings {
                    eligibility,
                    strategy,
                    limit,
                    release,
                },
                source: WorkerSourceCustody::Available(source),
                budget: RestartBudget::empty(),
                correlations: RecoveryCorrelations::new(),
            }),
        }
    }

    /// Recover through the one source that also prepares the initial roster.
    pub(super) fn deferred<Recurrent>(source: Source, recovery: Recovery<Recurrent>) -> Self
    where
        Recurrent: DeferredRecovery,
    {
        match recovery.decision {
            RecoveryDecision::Permanent { policy, .. } => {
                Self::automatic(AutomaticEligibility::Permanent, source, policy)
            }
            RecoveryDecision::Transient { policy, .. } => {
                Self::automatic(AutomaticEligibility::Transient, source, policy)
            }
            RecoveryDecision::Temporary => Self {
                state: SupervisorRecoveryState::InitialOnly(WorkerSourceCustody::Available(source)),
            },
        }
    }

    pub(super) fn take_initial_source(&mut self) -> Option<Source> {
        let custody = match &mut self.state {
            SupervisorRecoveryState::Automatic(recovery) => &mut recovery.source,
            SupervisorRecoveryState::InitialOnly(custody) => custody,
            SupervisorRecoveryState::Temporary => return None,
        };
        match mem::replace(custody, WorkerSourceCustody::PreparingWorkers) {
            WorkerSourceCustody::Available(source) => Some(source),
            retained => {
                *custody = retained;
                None
            }
        }
    }

    pub(super) fn hold_source(&mut self, custody: WorkerSourceCustody<Source, PreparationReturn>) {
        match &mut self.state {
            SupervisorRecoveryState::Automatic(recovery) => recovery.source = custody,
            SupervisorRecoveryState::InitialOnly(_) | SupervisorRecoveryState::Temporary => {
                self.state = SupervisorRecoveryState::InitialOnly(custody);
            }
        }
    }

    pub(super) const fn temporary() -> Self {
        Self {
            state: SupervisorRecoveryState::Temporary,
        }
    }

    pub(super) fn choose(self, stop: StopKind) -> RecoveryChoice<Source, PreparationReturn> {
        match self.state {
            state @ (SupervisorRecoveryState::InitialOnly(_)
            | SupervisorRecoveryState::Temporary) => RecoveryChoice::LeaveEmpty(Self { state }),
            SupervisorRecoveryState::Automatic(recovery)
                if matches!(
                    (recovery.settings.eligibility, stop),
                    (AutomaticEligibility::Transient, StopKind::Normal)
                ) =>
            {
                RecoveryChoice::LeaveEmpty(Self {
                    state: SupervisorRecoveryState::Automatic(recovery),
                })
            }
            SupervisorRecoveryState::Automatic(AutomaticRecovery {
                settings,
                source: WorkerSourceCustody::Available(source),
                budget,
                correlations,
            }) => RecoveryChoice::Prepare(RecoveryPreparation {
                settings,
                source,
                budget,
                correlations,
            }),
            SupervisorRecoveryState::Automatic(
                recovery @ AutomaticRecovery {
                    source: WorkerSourceCustody::PreparingWorkers,
                    ..
                },
            )
            | SupervisorRecoveryState::Automatic(
                recovery @ AutomaticRecovery {
                    source: WorkerSourceCustody::Retirement(_),
                    ..
                },
            ) => RecoveryChoice::SourceUnavailable {
                strategy: recovery.settings.strategy,
                recovery: Self {
                    state: SupervisorRecoveryState::Automatic(recovery),
                },
            },
        }
    }

    /// The strategy of a recovery that could prepare its workers now.
    pub(super) const fn available_strategy(&self) -> Option<Strategy> {
        match &self.state {
            SupervisorRecoveryState::Automatic(AutomaticRecovery {
                settings,
                source: WorkerSourceCustody::Available(_),
                ..
            }) => Some(settings.strategy),
            SupervisorRecoveryState::Automatic(_)
            | SupervisorRecoveryState::InitialOnly(_)
            | SupervisorRecoveryState::Temporary => None,
        }
    }

    pub(super) fn expect_source(self) -> Result<AwaitingWorkerSource, Self> {
        match self.state {
            SupervisorRecoveryState::Automatic(AutomaticRecovery {
                settings,
                source: WorkerSourceCustody::PreparingWorkers,
                budget,
                correlations,
            }) => Ok(AwaitingWorkerSource {
                settings,
                budget,
                correlations,
            }),
            state => Err(Self { state }),
        }
    }
}

impl<Role, Worker> FixedRoster<Role, Worker>
where
    Worker: Behavior + Send,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn accept_preparation_start<Source>(
        self,
        input: ActionItemResult<RosterPreparation<Source, Role, Worker>>,
    ) -> Result<
        ControlFlow<FailedPreparation<Role, Worker, Source>, Self>,
        (
            Self,
            ActionItemResult<RosterPreparation<Source, Role, Worker>>,
        ),
    >
    where
        Source: WorkerSource<Role, Worker>,
        Role: Send + Sync,
        EstablishedRecipient<Worker::Protocol>: Send,
    {
        let mut owners = match self {
            Self::Operating(owners) => owners,
            Self::PreparingInitialWorkers { expected, owners } => {
                return match resolve_preparation_start(expected, input) {
                    PreparationStartResolution::Started(expected) => {
                        Ok(ControlFlow::Continue(Self::PreparingInitialWorkers {
                            expected,
                            owners,
                        }))
                    }
                    PreparationStartResolution::Unstarted { request, fault } => {
                        Ok(ControlFlow::Break(FailedPreparation::unstarted(
                            owners, None, None, request, fault,
                        )))
                    }
                    PreparationStartResolution::Unrelated { expected, input } => {
                        Err((Self::PreparingInitialWorkers { expected, owners }, input))
                    }
                };
            }
            roster => return Err((roster, input)),
        };
        let Some(index) = owners.preparing_index() else {
            return Err((Self::Operating(owners), input));
        };
        let RosterOwner::Recovery(RecoveryRosterOwner::Preparing(recovery)) =
            owners.remove_at(index)
        else {
            unreachable!("preparing_index points to Preparing recovery")
        };
        let PreparingRecovery {
            expected,
            before_trigger,
            trigger_role,
            trigger,
            after_trigger,
        } = recovery;
        let ticket = expected.ticket();
        match resolve_preparation_start(expected, input) {
            PreparationStartResolution::Started(expected) => {
                owners.push(RosterOwner::Recovery(RecoveryRosterOwner::Preparing(
                    PreparingRecovery {
                        expected,
                        before_trigger,
                        trigger_role,
                        trigger,
                        after_trigger,
                    },
                )));
                Ok(ControlFlow::Continue(Self::Operating(owners)))
            }
            PreparationStartResolution::Unstarted { request, fault } => {
                let (restored_peers, trigger_role, stopped_trigger) = PreparingRecovery {
                    expected: WorkerPreparationExpectation::issued(ticket),
                    before_trigger,
                    trigger_role,
                    trigger,
                    after_trigger,
                }
                .restore_peers_after_preparation_failure();
                owners.extend(restored_peers);
                Ok(ControlFlow::Break(FailedPreparation::unstarted(
                    owners,
                    Some(trigger_role),
                    stopped_trigger,
                    request,
                    fault,
                )))
            }
            PreparationStartResolution::Unrelated { expected, input } => {
                owners.push(RosterOwner::Recovery(RecoveryRosterOwner::Preparing(
                    PreparingRecovery {
                        expected,
                        before_trigger,
                        trigger_role,
                        trigger,
                        after_trigger,
                    },
                )));
                Err((Self::Operating(owners), input))
            }
        }
    }

    pub(super) fn accept_preparation_return<Source>(
        self,
        returned: super::WorkerPreparation<Source, Role, Worker>,
    ) -> Result<
        PreparationAcceptance<Role, Worker, Source>,
        (Self, super::WorkerPreparation<Source, Role, Worker>),
    >
    where
        Source: WorkerSource<Role, Worker>,
        Role: Send + Sync,
    {
        let Self::Operating(mut owners) = self else {
            return Err((self, returned));
        };
        // The one affine source admits at most one preparing recovery, which
        // checks the exact return itself.
        let Some(index) = owners.preparing_index() else {
            return Err((Self::Operating(owners), returned));
        };
        let RosterOwner::Recovery(RecoveryRosterOwner::Preparing(recovery)) =
            owners.remove_at(index)
        else {
            unreachable!("preparing_index points to Preparing recovery")
        };
        match recovery.accept(returned) {
            RecoveryPreparationDecision::Prepared { recovery, source } => {
                Ok(PreparationAcceptance::Prepared {
                    owners,
                    prepared: recovery,
                    source,
                })
            }
            RecoveryPreparationDecision::Failed {
                restored_peers,
                stopped_trigger,
                source,
                diagnostic,
            } => {
                owners.extend(restored_peers);
                Ok(PreparationAcceptance::Failed(FailedPreparation {
                    owners,
                    trigger: stopped_trigger,
                    source,
                    diagnostic,
                }))
            }
            RecoveryPreparationDecision::Rejected {
                recovery,
                preparation,
            } => {
                owners.push(RosterOwner::Recovery(RecoveryRosterOwner::Preparing(
                    recovery,
                )));
                Err((Self::Operating(owners), preparation))
            }
        }
    }
}

fn preparation_rejection_failure<Role, Worker, WorkerRejection, SourceRejection>(
    trigger_override: Option<RoleName<Role>>,
    failed_role: RoleName<Role>,
    rejection: Result<
        (
            Vec<PreparedWorker<RoleName<Role>, Worker>>,
            WorkerRejection,
            Vec<RoleName<Role>>,
        ),
        (SourceRejection, Vec<RoleName<Role>>),
    >,
) -> WorkerPreparationFailure<Role, Worker, WorkerRejection, SourceRejection> {
    let trigger = trigger_override.unwrap_or_else(|| failed_role.clone());
    match rejection {
        Ok((prepared, reason, remaining)) => WorkerPreparationFailure::worker_rejected(
            trigger,
            prepared,
            failed_role,
            reason,
            remaining,
        ),
        Err((reason, remaining)) => WorkerPreparationFailure::source_rejected(
            trigger,
            reason,
            selected_roles(failed_role, remaining),
        ),
    }
}

/// Join the first complete source return with its dormant roster.
pub(super) fn accept_initial_preparation<Source, Role, Worker>(
    owners: OwnerTable<Role, Worker>,
    returned: super::WorkerPreparation<Source, Role, Worker>,
) -> InitialPreparation<Role, Worker, Source>
where
    Source: WorkerSource<Role, Worker>,
    Worker: Behavior + Send,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    let (source, diagnostic) = match returned.into_parts().1 {
        WorkerPreparationOutcome::Prepared { source, members } => {
            return InitialPreparation::Prepared {
                owners,
                prepared: members,
                source,
            };
        }
        WorkerPreparationOutcome::WorkerRejected {
            source,
            prepared,
            failed_role,
            reason,
            remaining,
        } => (
            source,
            preparation_rejection_failure(None, failed_role, Ok((prepared, reason, remaining))),
        ),
        WorkerPreparationOutcome::SourceRejected {
            source,
            failed_role,
            reason,
            remaining,
        } => (
            source,
            preparation_rejection_failure(None, failed_role, Err((reason, remaining))),
        ),
    };
    InitialPreparation::Failed(FailedPreparation {
        owners,
        trigger: None,
        source,
        diagnostic,
    })
}

fn selected_roles<Role>(
    first: RoleName<Role>,
    mut remaining: Vec<RoleName<Role>>,
) -> Vec<RoleName<Role>> {
    remaining.insert(0, first);
    remaining
}

impl<Role, Worker, Source> FailedPreparation<Role, Worker, Source>
where
    Source: WorkerSource<Role, Worker>,
    Worker: Behavior + Send,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn unstarted(
        owners: OwnerTable<Role, Worker>,
        trigger_role: Option<RoleName<Role>>,
        trigger: Option<StoppedMember<Role, Worker>>,
        request: RosterPreparation<Source, Role, Worker>,
        fault: Option<InterpreterFault>,
    ) -> Self {
        let (source, first, remaining) = request.into_parts();
        let role = trigger_role.unwrap_or_else(|| first.clone());
        let roles = selected_roles(first, remaining);
        Self {
            owners,
            trigger,
            source,
            diagnostic: match fault {
                Some(fault) => WorkerPreparationFailure::interpreter_fault(role, fault, roles),
                None => WorkerPreparationFailure::unattempted(role, roles),
            },
        }
    }

    fn into_owners(
        self,
    ) -> (
        OwnerTable<Role, Worker>,
        Source,
        WorkerPreparationFailure<Role, Worker, Source::WorkerRejection, Source::SourceRejection>,
    ) {
        let Self {
            mut owners,
            trigger,
            source,
            diagnostic,
        } = self;
        owners.extend(trigger.map(|member| RosterOwner::Empty(member.retain_stop())));
        (owners, source, diagnostic)
    }

    pub(super) fn terminate(
        self,
    ) -> (
        FixedRoster<Role, Worker>,
        Source,
        WorkerPreparationFailure<Role, Worker, Source::WorkerRejection, Source::SourceRejection>,
    ) {
        let (owners, source, diagnostic) = self.into_owners();
        (
            FixedRoster::Terminating {
                owners,
                unissued: None,
            },
            source,
            diagnostic,
        )
    }

    pub(super) fn stop_supervisor(
        self,
        actor_drain: super::ActorDrainPolicy,
    ) -> (
        FixedShutdown<Role, Worker>,
        Source,
        WorkerPreparationFailure<Role, Worker, Source::WorkerRejection, Source::SourceRejection>,
        Vec<ProxyOperation<behavior::Here, Worker>>,
        Option<ScheduleAfter>,
    ) {
        let (owners, source, diagnostic) = self.into_owners();
        let (shutdown, operations, schedule) = FixedShutdown::begin(owners, None, actor_drain);
        (
            shutdown,
            source,
            diagnostic,
            operations
                .into_iter()
                .map(|(_, operation)| operation)
                .collect(),
            schedule,
        )
    }

    pub(super) fn retire_member(
        self,
    ) -> (
        FixedRoster<Role, Worker>,
        Source,
        WorkerPreparationFailure<Role, Worker, Source::WorkerRejection, Source::SourceRejection>,
        Vec<ProxyOperation<behavior::Here, Worker>>,
    ) {
        let Self {
            mut owners,
            trigger,
            source,
            mut diagnostic,
        } = self;
        let (owners, retirements) = match trigger {
            Some(member) => {
                let (member, operation) = UnrecoveredMember::begin(member);
                owners.push(RosterOwner::Unrecovered(member));
                (owners, vec![operation])
            }
            None => start_prepared_workers(owners, &mut diagnostic.prepared),
        };
        (
            FixedRoster::Operating(owners),
            source,
            diagnostic,
            retirements,
        )
    }
}

impl<Role, Worker> UnrecoveredMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) const fn creation(&self) -> CreationId {
        self.proxy.creation()
    }

    pub(super) fn role(&self) -> &Role {
        self.proxy.role()
    }

    pub(super) fn live_proxy_role(&self) -> Option<RoleName<Role>> {
        self.proxy.live_proxy_role()
    }

    pub(super) fn position(&self) -> RosterPosition {
        self.proxy.position()
    }

    fn begin(
        member: StoppedMember<Role, Worker>,
    ) -> (Self, ProxyOperation<behavior::Here, Worker>) {
        let StoppedMember {
            role,
            creation,
            proxy,
            worker,
            stopped,
        } = member;
        let (proxy, operation) = ProxyStoppingMember::begin(role, creation, proxy);
        (
            Self {
                proxy,
                ownership: FixedProxyOwnership::WorkerStopped {
                    worker,
                    stopped: Some(stopped),
                    prepared: None,
                },
            },
            operation,
        )
    }

    pub(super) fn begin_replacement_failure(
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: behavior::EstablishedActor<StableProxy<Worker>>,
        worker: WorkerAttempt,
        stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
    ) -> (Self, ProxyOperation<behavior::Here, Worker>) {
        let ownership = match stopped {
            Some(stopped) => FixedProxyOwnership::WorkerStopped {
                worker,
                stopped: Some(stopped),
                prepared: None,
            },
            None => FixedProxyOwnership::Ready {
                worker,
                prepared: None,
            },
        };
        let (proxy, operation) = ProxyStoppingMember::begin(role, creation, proxy);
        (Self { proxy, ownership }, operation)
    }

    pub(super) fn begin_after_worker_stop_transfer(
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: behavior::EstablishedActor<StableProxy<Worker>>,
    ) -> (Self, ProxyOperation<behavior::Here, Worker>) {
        let (proxy, operation) = ProxyStoppingMember::begin(role, creation, proxy);
        (
            Self {
                proxy,
                ownership: FixedProxyOwnership::Unavailable,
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
        let Self { proxy, ownership } = self;
        match proxy.accept_operation(settlement) {
            Ok(ControlFlow::Continue(proxy)) => {
                Ok(ControlFlow::Continue(Self { proxy, ownership }))
            }
            Ok(ControlFlow::Break(retired)) => {
                drop(ownership);
                Ok(ControlFlow::Break(retired))
            }
            Err((proxy, settlement)) => Err((Self { proxy, ownership }, settlement)),
        }
    }

    pub(super) fn accept_stop(
        self,
        stopped_proxy: ChildStopped<BehaviorAddr<Worker>>,
    ) -> Result<
        ControlFlow<RetiredProxyMember<Role, Worker>, Self>,
        (Self, ChildStopped<BehaviorAddr<Worker>>),
    > {
        let Self { proxy, ownership } = self;
        match proxy.accept_stop(stopped_proxy) {
            Ok(ControlFlow::Continue(proxy)) => {
                Ok(ControlFlow::Continue(Self { proxy, ownership }))
            }
            Ok(ControlFlow::Break(retired)) => {
                drop(ownership);
                Ok(ControlFlow::Break(retired))
            }
            Err((proxy, stopped_proxy)) => Err((Self { proxy, ownership }, stopped_proxy)),
        }
    }

    pub(super) fn into_shutdown(self) -> FixedShutdownMember<Role, Worker> {
        FixedShutdownMember::Proxy {
            proxy: ControlFlow::Continue(self.proxy),
            ownership: self.ownership,
        }
    }
}

impl<Role, Worker> EmptyMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn into_custody(
        self,
        prepared: Option<crate::worker::WorkerSubmission<Worker>>,
    ) -> ProxyCustody<Role, Worker> {
        ProxyCustody {
            role: self.role,
            creation: self.creation,
            proxy: self.proxy,
            ownership: FixedProxyOwnership::WorkerStopped {
                worker: self.worker,
                stopped: self.stopped,
                prepared,
            },
        }
    }
}

impl AwaitingWorkerSource {
    pub(super) fn waiting<Source, PreparationReturn>(
        self,
    ) -> SupervisorRecovery<Source, PreparationReturn> {
        SupervisorRecovery {
            state: SupervisorRecoveryState::Automatic(AutomaticRecovery {
                settings: self.settings,
                source: WorkerSourceCustody::PreparingWorkers,
                budget: self.budget,
                correlations: self.correlations,
            }),
        }
    }
}

impl<Source> RecoveryPreparation<Source> {
    const fn strategy(&self) -> Strategy {
        self.settings.strategy
    }

    pub(super) fn restore<PreparationReturn>(
        self,
    ) -> SupervisorRecovery<Source, PreparationReturn> {
        SupervisorRecovery {
            state: SupervisorRecoveryState::Automatic(AutomaticRecovery {
                settings: self.settings,
                source: WorkerSourceCustody::Available(self.source),
                budget: self.budget,
                correlations: self.correlations,
            }),
        }
    }

    pub(super) fn begin<Role, Worker, PreparationReturn>(
        self,
        first: RoleName<Role>,
        remaining: Vec<RoleName<Role>>,
        established: EstablishedRoster<Role, Worker::Protocol>,
    ) -> (
        SupervisorRecovery<Source, PreparationReturn>,
        PreparationTicket,
        RosterPreparation<Source, Role, Worker>,
    )
    where
        Source: WorkerSource<Role, Worker>,
        Worker: Behavior + Send,
        BehaviorAddr<Worker>: EndpointAddress,
    {
        let (expected, request) =
            PrepareWorkers::with_context(self.source, first, remaining, established);
        (
            SupervisorRecovery {
                state: SupervisorRecoveryState::Automatic(AutomaticRecovery {
                    settings: self.settings,
                    source: WorkerSourceCustody::PreparingWorkers,
                    budget: self.budget,
                    correlations: self.correlations,
                }),
            },
            expected,
            request,
        )
    }
}

pub(super) enum RecoveryParticipant<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Stopped(StoppedMember<Role, Worker>),
    Initial {
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: behavior::EstablishedActor<StableProxy<Worker>>,
        pending: PendingProxyInput<Worker>,
    },
    Online(OnlineMember<Role, Worker>),
}

pub(super) struct PreparedParticipant<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) member: RecoveryParticipant<Role, Worker>,
    pub(super) submission: crate::worker::WorkerSubmission<Worker>,
}

impl<Role, Worker> RecoveryParticipant<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) const fn creation(&self) -> CreationId {
        match self {
            Self::Stopped(member) => member.creation,
            Self::Initial { creation, .. } => *creation,
            Self::Online(member) => member.creation,
        }
    }

    fn proxy(&self) -> LiveProxy<'_, Role, Worker> {
        match self {
            Self::Stopped(member) => (&member.role, &member.proxy),
            Self::Initial { role, proxy, .. } => (role, proxy),
            Self::Online(member) => (&member.role, &member.proxy),
        }
    }

    fn role(&self) -> &Role {
        match self {
            Self::Stopped(member) => member.role.role(),
            Self::Initial { role, .. } => role.role(),
            Self::Online(member) => member.role.role(),
        }
    }

    fn live_proxy_role(&self, child: CreationId) -> Option<RoleName<Role>> {
        match self {
            Self::Stopped(member) => member.live_proxy_role(child),
            Self::Initial { role, creation, .. } if *creation == child => Some(role.name()),
            Self::Online(member) if member.creation == child => Some(member.role.name()),
            Self::Initial { .. } | Self::Online(_) => None,
        }
    }

    fn select(owner: RosterOwner<Role, Worker>) -> Result<Self, RosterOwner<Role, Worker>> {
        match owner {
            RosterOwner::Starting(ProxyStartingMember::Initial {
                role,
                creation,
                proxy,
                pending,
                prepared: None,
            }) if !pending.rejected() => Ok(Self::Initial {
                role,
                creation,
                proxy,
                pending,
            }),
            RosterOwner::Online(member) => Ok(Self::Online(member)),
            RosterOwner::AwaitingRecovery(member) => Ok(Self::Stopped(member)),
            owner => Err(owner),
        }
    }

    fn name(&self) -> RoleName<Role> {
        match self {
            Self::Stopped(member) => member.role.name(),
            Self::Initial { role, .. } => role.name(),
            Self::Online(member) => member.role.name(),
        }
    }

    pub(super) fn position(&self) -> RosterPosition {
        match self {
            Self::Stopped(member) => member.role.position(),
            Self::Initial { role, .. } => role.position(),
            Self::Online(member) => member.role.position(),
        }
    }

    /// Record the exact stop of a peer that was online when it was selected.
    fn accept_worker_stop(
        self,
        report: ChildReport<crate::proxy::ProxyOutcome<Worker>>,
    ) -> Result<Self, (Self, ChildReport<crate::proxy::ProxyOutcome<Worker>>)> {
        match (self, report.report) {
            (
                Self::Online(OnlineMember {
                    role,
                    creation,
                    proxy,
                    worker,
                }),
                crate::proxy::ProxyOutcome::WorkerStopped {
                    worker: reported,
                    stopped,
                },
            ) if creation == report.child
                && worker == reported
                && stopped.child == worker.creation() =>
            {
                Ok(Self::Stopped(StoppedMember {
                    role,
                    creation,
                    proxy,
                    worker,
                    stopped,
                }))
            }
            (member, outcome) => Err((member, ChildReport::new(report.child, outcome, report.at))),
        }
    }

    fn startup_occupancy(&self) -> usize {
        match self {
            Self::Initial { pending, .. } => usize::from(pending.awaits_return()),
            Self::Stopped(_) | Self::Online(_) => 0,
        }
    }

    fn with_predecessor(self) -> Self {
        let Self::Initial {
            role,
            creation,
            proxy,
            mut pending,
        } = self
        else {
            return self;
        };
        match pending.take_readiness() {
            Some((worker, Some(stopped))) => Self::Stopped(StoppedMember {
                role,
                creation,
                proxy,
                worker,
                stopped,
            }),
            Some((worker, None)) => Self::Online(OnlineMember {
                role,
                creation,
                proxy,
                worker,
            }),
            None => Self::Initial {
                role,
                creation,
                proxy,
                pending,
            },
        }
    }

    pub(super) fn into_custody(
        self,
        prepared: Option<crate::worker::WorkerSubmission<Worker>>,
    ) -> ProxyCustody<Role, Worker> {
        match self {
            Self::Stopped(member) => member.retain_stop().into_custody(prepared),
            Self::Initial {
                role,
                creation,
                proxy,
                pending,
            } => ProxyCustody {
                role,
                creation,
                proxy,
                ownership: FixedProxyOwnership::Initial { pending, prepared },
            },
            Self::Online(member) => member.into_custody(prepared),
        }
    }

    /// Return the participant to the roster; a stopped one recovers later.
    pub(super) fn release(self) -> RosterOwner<Role, Worker> {
        self.release_with_prepared(None)
    }

    fn release_with_prepared(
        self,
        prepared: Option<crate::worker::WorkerSubmission<Worker>>,
    ) -> RosterOwner<Role, Worker> {
        match self {
            Self::Stopped(member) => RosterOwner::AwaitingRecovery(member),
            Self::Initial {
                role,
                creation,
                proxy,
                pending,
            } => RosterOwner::Starting(ProxyStartingMember::Initial {
                role,
                creation,
                proxy,
                pending,
                prepared,
            }),
            Self::Online(member) => RosterOwner::Online(member),
        }
    }

    const fn initial_failed(&self) -> bool {
        matches!(self, Self::Initial { pending, .. } if pending.failed())
    }

    fn prepared(
        self,
        submission: crate::worker::WorkerSubmission<Worker>,
    ) -> PreparedParticipant<Role, Worker> {
        PreparedParticipant {
            member: self,
            submission,
        }
    }
}

pub(super) struct PreparingRecovery<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    expected: WorkerPreparationExpectation,
    before_trigger: Vec<RecoveryParticipant<Role, Worker>>,
    trigger_role: RoleName<Role>,
    /// Absent once the triggering role lost its proxy.
    trigger: Option<StoppedMember<Role, Worker>>,
    after_trigger: Vec<RecoveryParticipant<Role, Worker>>,
}

pub(super) struct PreparedRecovery<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    before_trigger: Vec<PreparedParticipant<Role, Worker>>,
    trigger: StoppedMember<Role, Worker>,
    trigger_submission: crate::worker::WorkerSubmission<Worker>,
    after_trigger: Vec<PreparedParticipant<Role, Worker>>,
}

pub(super) struct RecoveryFailure<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    owners: OwnerTable<Role, Worker>,
    replacements: UnissuedReplacements<Role, Worker>,
}

pub(super) struct UnissuedReplacements<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) peers: Vec<PreparedParticipant<Role, Worker>>,
    /// Absent when the triggering role already lost its proxy.
    pub(super) trigger: Option<ProxyCustody<Role, Worker>>,
}

pub(super) enum RestartReleaseState {
    Ready,
    Scheduling { timer: ScheduleKey },
    Waiting { timer: ScheduleKey },
}

pub(super) enum RecoveryMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Waiting {
        member: RecoveryParticipant<Role, Worker>,
        submission: crate::worker::WorkerSubmission<Worker>,
    },
    Replacing {
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: behavior::EstablishedActor<StableProxy<Worker>>,
        replacement: WorkerReplacement<Worker>,
    },
}

pub(super) struct WorkerReplacement<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) previous: WorkerAttempt,
    pub(super) stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
    pub(super) response: ReplacementResponse<Worker>,
}

pub(super) enum ReplacementResponse<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    InputPending(crate::proxy::ProxyOperationWitness),
    EarlyOutcome {
        witness: crate::proxy::ProxyOperationWitness,
        outcome: ReplacementOutcome<Worker>,
    },
    OutcomePending(ProxyOperationId),
    OutcomeReturned(ReplacementOutcome<Worker>),
    InputRejected {
        operation: ProxyOperation<behavior::Here, Worker>,
        reason: ChildInputReason,
    },
}

pub(super) enum ReplacementCompletion<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Restarted {
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: behavior::EstablishedActor<StableProxy<Worker>>,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
        worker: WorkerAttempt,
        recovery: RecoveryTicket,
    },
    InputRejected {
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: behavior::EstablishedActor<StableProxy<Worker>>,
        previous: WorkerAttempt,
        stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
        operation: ProxyOperation<behavior::Here, Worker>,
        reason: ChildInputReason,
        recovery: RecoveryTicket,
    },
    ProxyFailed {
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: behavior::EstablishedActor<StableProxy<Worker>>,
        previous: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
        outcome: ReplacementOutcome<Worker>,
        recovery: RecoveryTicket,
    },
}

pub(super) struct RecoveryBatch<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) ticket: RecoveryTicket,
    pub(super) trigger: RoleName<Role>,
    pub(super) release: RestartReleaseState,
    pub(super) members: VecDeque<RecoveryMember<Role, Worker>>,
}

enum RecoveryScheduleAdmission<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Waiting(RecoveryBatch<Role, Worker>),
    Rejected {
        trigger: RoleName<Role>,
        replacements: UnissuedReplacements<Role, Worker>,
        request: ScheduleAfter,
        reason: ScheduleAfterRejection,
    },
    Unrelated {
        recovery: RecoveryBatch<Role, Worker>,
        input: ActionItemResult<ScheduleAfter>,
    },
}

pub(super) enum RestartScheduleAdmission<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Waiting(FixedRoster<Role, Worker>),
    Rejected(RejectedRestartSchedule<Role, Worker>),
    Unrelated {
        roster: FixedRoster<Role, Worker>,
        input: ActionItemResult<ScheduleAfter>,
    },
}

pub(super) struct RejectedRestartSchedule<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    failed: RecoveryFailure<Role, Worker>,
    trigger: RoleName<Role>,
    request: ScheduleAfter,
    reason: ScheduleAfterRejection,
}

pub(super) enum PreparedRecoveryDecision<Role, Worker, Source, PreparationReturn>
where
    Source: WorkerSource<Role, Worker>,
    Worker: Behavior + Send,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Admitted {
        roster: FixedRoster<Role, Worker>,
        recovery: SupervisorRecovery<Source, PreparationReturn>,
        schedule: Option<ScheduleAfter>,
    },
    Denied {
        failed: RecoveryFailure<Role, Worker>,
        recovery: SupervisorRecovery<Source, PreparationReturn>,
        diagnostic: RecoveryDenied<Role, Worker>,
    },
}

pub(super) enum RecoveryRosterOwner<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Preparing(PreparingRecovery<Role, Worker>),
    Admitted(RecoveryBatch<Role, Worker>),
}

impl<Role, Worker> PreparedParticipant<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn admit(self) -> RecoveryMember<Role, Worker> {
        RecoveryMember::Waiting {
            member: self.member,
            submission: self.submission,
        }
    }

    fn cancel(self) -> RosterOwner<Role, Worker> {
        let Self {
            member,
            submission: _,
        } = self;
        member.release()
    }
}

impl<Role, Worker> RecoveryFailure<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn terminate(self) -> FixedRoster<Role, Worker> {
        FixedRoster::Terminating {
            owners: self.owners,
            unissued: Some(self.replacements),
        }
    }

    pub(super) fn stop_supervisor(
        self,
        actor_drain: super::ActorDrainPolicy,
    ) -> (
        FixedShutdown<Role, Worker>,
        Vec<ProxyOperation<behavior::Here, Worker>>,
        Option<ScheduleAfter>,
    ) {
        let Self {
            owners,
            replacements,
        } = self;
        let (shutdown, operations, schedule) =
            FixedShutdown::begin_with_unissued_replacements(owners, replacements, actor_drain);
        (
            shutdown,
            operations
                .into_iter()
                .map(|(_, operation)| operation)
                .collect(),
            schedule,
        )
    }

    pub(super) fn retire_member(
        self,
    ) -> (
        FixedRoster<Role, Worker>,
        Option<ProxyOperation<behavior::Here, Worker>>,
    ) {
        let Self {
            mut owners,
            replacements: UnissuedReplacements { peers, trigger },
        } = self;
        owners.extend(peers.into_iter().map(PreparedParticipant::cancel));
        let operation = trigger.map(|trigger| {
            let ProxyCustody {
                role,
                creation,
                proxy,
                ownership,
            } = trigger;
            let (proxy, operation) = ProxyStoppingMember::begin(role, creation, proxy);
            owners.push(RosterOwner::Unrecovered(UnrecoveredMember {
                proxy,
                ownership,
            }));
            operation
        });
        (FixedRoster::Operating(owners), operation)
    }
}

impl<Role, Worker> RejectedRestartSchedule<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn into_parts(
        self,
    ) -> (RecoveryFailure<Role, Worker>, RestartScheduleFailure<Role>) {
        (
            self.failed,
            RestartScheduleFailure::new(self.trigger, self.request, self.reason),
        )
    }
}

impl<Role, Worker> PreparedRecovery<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn worker_count(&self) -> core::num::NonZeroUsize {
        let workers = self
            .before_trigger
            .len()
            .checked_add(1)
            .and_then(|count| count.checked_add(self.after_trigger.len()))
            .expect("owned prepared-worker collections fit in usize");
        core::num::NonZeroUsize::new(workers)
            .expect("a prepared recovery always owns its triggering worker")
    }

    fn admit(self, ticket: RecoveryTicket, timer: RecoveryTimer) -> RecoveryBatch<Role, Worker> {
        let release = match timer {
            RecoveryTimer::Immediate => RestartReleaseState::Ready,
            RecoveryTimer::Delayed(timer) => RestartReleaseState::Scheduling { timer },
        };
        let trigger = self.trigger.role.name();
        let mut members = self
            .before_trigger
            .into_iter()
            .map(PreparedParticipant::admit)
            .collect::<VecDeque<_>>();
        members.push_back(
            PreparedParticipant {
                member: RecoveryParticipant::Stopped(self.trigger),
                submission: self.trigger_submission,
            }
            .admit(),
        );
        members.extend(
            self.after_trigger
                .into_iter()
                .map(PreparedParticipant::admit),
        );
        RecoveryBatch {
            ticket,
            trigger,
            release,
            members,
        }
    }
}

impl<Role, Worker> RecoveryMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) const fn creation(&self) -> CreationId {
        match self {
            Self::Waiting { member, .. } => member.creation(),
            Self::Replacing { creation, .. } => *creation,
        }
    }

    fn proxy(&self) -> LiveProxy<'_, Role, Worker> {
        match self {
            Self::Waiting { member, .. } => member.proxy(),
            Self::Replacing { role, proxy, .. } => (role, proxy),
        }
    }

    fn role(&self) -> &Role {
        match self {
            Self::Waiting { member, .. } => member.role(),
            Self::Replacing { role, .. } => role.role(),
        }
    }

    fn live_proxy_role(&self, child: CreationId) -> Option<RoleName<Role>> {
        match self {
            Self::Waiting { member, .. } => member.live_proxy_role(child),
            Self::Replacing { role, creation, .. } if *creation == child => Some(role.name()),
            Self::Replacing { .. } => None,
        }
    }

    fn position(&self) -> RosterPosition {
        match self {
            Self::Waiting { member, .. } => member.position(),
            Self::Replacing { role, .. } => role.position(),
        }
    }

    fn conflict(&self) -> Option<PeerConflict> {
        match self {
            Self::Waiting { .. } => None,
            Self::Replacing { .. } => Some(PeerConflict::Replacing),
        }
    }

    fn authorization_count(&self) -> usize {
        match self {
            Self::Waiting { member, .. } => member.startup_occupancy(),
            Self::Replacing { replacement, .. } => match replacement.response {
                ReplacementResponse::InputPending(_) | ReplacementResponse::OutcomePending(_) => 1,
                ReplacementResponse::OutcomeReturned(_)
                | ReplacementResponse::EarlyOutcome { .. }
                | ReplacementResponse::InputRejected { .. } => 0,
            },
        }
    }

    fn authorize(self) -> (Self, Option<ProxyOperation<behavior::Here, Worker>>) {
        let Self::Waiting { member, submission } = self else {
            return (self, None);
        };
        match member.with_predecessor() {
            RecoveryParticipant::Stopped(StoppedMember {
                role,
                creation,
                proxy,
                worker,
                stopped,
            }) => {
                let (witness, operation) = ProxyOperation::replacement(creation, submission);
                (
                    Self::Replacing {
                        role,
                        creation,
                        proxy,
                        replacement: WorkerReplacement {
                            previous: worker,
                            stopped: Some(stopped),
                            response: ReplacementResponse::InputPending(witness),
                        },
                    },
                    Some(operation),
                )
            }
            RecoveryParticipant::Online(OnlineMember {
                role,
                creation,
                proxy,
                worker,
            }) => {
                let (witness, operation) = ProxyOperation::replacement(creation, submission);
                (
                    Self::Replacing {
                        role,
                        creation,
                        proxy,
                        replacement: WorkerReplacement {
                            previous: worker,
                            stopped: None,
                            response: ReplacementResponse::InputPending(witness),
                        },
                    },
                    Some(operation),
                )
            }
            member @ RecoveryParticipant::Initial { .. } => {
                (Self::Waiting { member, submission }, None)
            }
        }
    }

    pub(super) fn into_custody(self) -> ProxyCustody<Role, Worker> {
        match self {
            Self::Waiting { member, submission } => member.into_custody(Some(submission)),
            Self::Replacing {
                role,
                creation,
                proxy,
                replacement,
            } => ProxyCustody {
                role,
                creation,
                proxy,
                ownership: FixedProxyOwnership::Replacement(replacement),
            },
        }
    }

    fn into_prepared(self) -> Result<PreparedParticipant<Role, Worker>, Self> {
        match self {
            Self::Waiting { member, submission } => Ok(PreparedParticipant { member, submission }),
            member => Err(member),
        }
    }

    fn accept_replacement_operation(
        self,
        recovery: RecoveryTicket,
        settlement: ProxyInputResult<behavior::Here, Worker>,
    ) -> Result<
        ControlFlow<ReplacementCompletion<Role, Worker>, Self>,
        (Self, ProxyInputResult<behavior::Here, Worker>),
    > {
        match self {
            Self::Replacing {
                role,
                creation,
                proxy,
                replacement,
            } => match replacement.accept_operation(settlement) {
                Ok(replacement) => Ok(Self::replacement_progress(
                    role,
                    creation,
                    proxy,
                    replacement,
                    recovery,
                )),
                Err((replacement, settlement)) => Err((
                    Self::Replacing {
                        role,
                        creation,
                        proxy,
                        replacement,
                    },
                    settlement,
                )),
            },
            member => Err((member, settlement)),
        }
    }

    fn accept_recovery_report(
        self,
        recovery: RecoveryTicket,
        report: ChildReport<crate::proxy::ProxyOutcome<Worker>>,
    ) -> Result<
        ControlFlow<ReplacementCompletion<Role, Worker>, Self>,
        (Self, ChildReport<crate::proxy::ProxyOutcome<Worker>>),
    > {
        match (self, report.report) {
            (Self::Waiting { member, submission }, outcome) => {
                match member.accept_worker_stop(ChildReport::new(report.child, outcome, report.at))
                {
                    Ok(member) => Ok(ControlFlow::Continue(Self::Waiting { member, submission })),
                    Err((member, report)) => Err((Self::Waiting { member, submission }, report)),
                }
            }
            (
                Self::Replacing {
                    role,
                    creation,
                    proxy,
                    replacement,
                },
                crate::proxy::ProxyOutcome::Replacement { outcome },
            ) => match replacement.accept_outcome(outcome) {
                Ok(replacement) => Ok(Self::replacement_progress(
                    role,
                    creation,
                    proxy,
                    replacement,
                    recovery,
                )),
                Err((replacement, outcome)) => Err((
                    Self::Replacing {
                        role,
                        creation,
                        proxy,
                        replacement,
                    },
                    ChildReport::new(
                        report.child,
                        crate::proxy::ProxyOutcome::Replacement { outcome },
                        report.at,
                    ),
                )),
            },
            (
                Self::Replacing {
                    role,
                    creation,
                    proxy,
                    replacement,
                },
                crate::proxy::ProxyOutcome::WorkerStopped { worker, stopped },
            ) => match replacement.accept_worker_stop(worker, stopped) {
                Ok(replacement) => Ok(Self::replacement_progress(
                    role,
                    creation,
                    proxy,
                    replacement,
                    recovery,
                )),
                Err((replacement, worker, stopped)) => Err((
                    Self::Replacing {
                        role,
                        creation,
                        proxy,
                        replacement,
                    },
                    ChildReport::new(
                        report.child,
                        crate::proxy::ProxyOutcome::WorkerStopped { worker, stopped },
                        report.at,
                    ),
                )),
            },
            (member, outcome) => Err((member, ChildReport::new(report.child, outcome, report.at))),
        }
    }

    fn replacement_progress(
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: behavior::EstablishedActor<StableProxy<Worker>>,
        replacement: WorkerReplacement<Worker>,
        recovery: RecoveryTicket,
    ) -> ControlFlow<ReplacementCompletion<Role, Worker>, Self> {
        let WorkerReplacement {
            previous,
            stopped,
            response,
        } = replacement;
        match (stopped, response) {
            (
                Some(stopped),
                ReplacementResponse::OutcomeReturned(ReplacementOutcome::Resolved {
                    result: crate::proxy::WorkerStartResult::Ready { attempt: worker },
                    ..
                }),
            ) => ControlFlow::Break(ReplacementCompletion::Restarted {
                role,
                creation,
                proxy,
                stopped,
                worker,
                recovery,
            }),
            (Some(stopped), ReplacementResponse::OutcomeReturned(outcome)) => {
                ControlFlow::Break(ReplacementCompletion::ProxyFailed {
                    role,
                    creation,
                    proxy,
                    previous,
                    stopped,
                    outcome,
                    recovery,
                })
            }
            (stopped, ReplacementResponse::InputRejected { operation, reason }) => {
                ControlFlow::Break(ReplacementCompletion::InputRejected {
                    role,
                    creation,
                    proxy,
                    previous,
                    stopped,
                    operation,
                    reason,
                    recovery,
                })
            }
            (stopped, response) => ControlFlow::Continue(Self::Replacing {
                role,
                creation,
                proxy,
                replacement: WorkerReplacement {
                    previous,
                    stopped,
                    response,
                },
            }),
        }
    }
}

impl<Worker> WorkerReplacement<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn accept_operation(
        self,
        settlement: ProxyInputResult<behavior::Here, Worker>,
    ) -> Result<Self, (Self, ProxyInputResult<behavior::Here, Worker>)> {
        let Self {
            previous,
            stopped,
            response,
        } = self;
        let (witness, early_outcome) = match response {
            ReplacementResponse::InputPending(witness) => (witness, None),
            ReplacementResponse::EarlyOutcome { witness, outcome } => (witness, Some(outcome)),
            other => {
                return Err((
                    Self {
                        previous,
                        stopped,
                        response: other,
                    },
                    settlement,
                ));
            }
        };
        let restore = |witness, early_outcome| match early_outcome {
            Some(outcome) => ReplacementResponse::EarlyOutcome { witness, outcome },
            None => ReplacementResponse::InputPending(witness),
        };
        match settlement {
            SettledItem::Attempted(ItemSettlement::Accepted(receipt)) => {
                match witness.admit_receipt(receipt) {
                    Ok(receipt) => {
                        let (_, _, operation) = receipt.into_parts();
                        let next_response = match early_outcome {
                            Some(outcome) => {
                                drop(operation);
                                ReplacementResponse::OutcomeReturned(outcome)
                            }
                            None => ReplacementResponse::OutcomePending(operation),
                        };
                        Ok(Self {
                            previous,
                            stopped,
                            response: next_response,
                        })
                    }
                    Err((witness, receipt)) => Err((
                        Self {
                            previous,
                            stopped,
                            response: restore(witness, early_outcome),
                        },
                        SettledItem::Attempted(ItemSettlement::Accepted(receipt)),
                    )),
                }
            }
            SettledItem::Attempted(ItemSettlement::Rejected {
                item: operation,
                reason,
            }) => match witness.admit_rejection(operation, reason) {
                Ok((operation, reason)) => {
                    let next_response = match early_outcome {
                        Some(outcome) => ReplacementResponse::OutcomeReturned(outcome),
                        None => ReplacementResponse::InputRejected { operation, reason },
                    };
                    Ok(Self {
                        previous,
                        stopped,
                        response: next_response,
                    })
                }
                Err((witness, operation, reason)) => Err((
                    Self {
                        previous,
                        stopped,
                        response: restore(witness, early_outcome),
                    },
                    SettledItem::Attempted(ItemSettlement::Rejected {
                        item: operation,
                        reason,
                    }),
                )),
            },
            settlement @ (SettledItem::Attempted(
                ItemSettlement::Blocked { .. } | ItemSettlement::Corrupt { .. },
            )
            | SettledItem::Unattempted(_)) => Err((
                Self {
                    previous,
                    stopped,
                    response: restore(witness, early_outcome),
                },
                settlement,
            )),
        }
    }

    pub(super) fn accept_outcome(
        self,
        outcome: ReplacementOutcome<Worker>,
    ) -> Result<Self, (Self, ReplacementOutcome<Worker>)> {
        let Self {
            previous,
            stopped,
            response,
        } = self;
        match response {
            ReplacementResponse::OutcomePending(operation)
                if matches!(
                    &outcome,
                    ReplacementOutcome::WorkerAttemptsExhausted { replaces, .. }
                        | ReplacementOutcome::CancelledBeforeBirth { replaces, .. }
                        | ReplacementOutcome::RetainedByProxy { replaces, .. }
                        | ReplacementOutcome::Resolved { replaces, .. }
                        if replaces == &previous
                ) =>
            {
                drop(operation);
                Ok(Self {
                    previous,
                    stopped,
                    response: ReplacementResponse::OutcomeReturned(outcome),
                })
            }
            ReplacementResponse::InputPending(witness)
                if matches!(
                    &outcome,
                    ReplacementOutcome::WorkerAttemptsExhausted { replaces, .. }
                        | ReplacementOutcome::CancelledBeforeBirth { replaces, .. }
                        | ReplacementOutcome::RetainedByProxy { replaces, .. }
                        | ReplacementOutcome::Resolved { replaces, .. }
                        if replaces == &previous
                ) =>
            {
                Ok(Self {
                    previous,
                    stopped,
                    response: ReplacementResponse::EarlyOutcome { witness, outcome },
                })
            }
            other => Err((
                Self {
                    previous,
                    stopped,
                    response: other,
                },
                outcome,
            )),
        }
    }

    pub(super) fn accept_worker_stop(
        self,
        worker: WorkerAttempt,
        stopped_worker: ChildStopped<BehaviorAddr<Worker>>,
    ) -> Result<Self, (Self, WorkerAttempt, ChildStopped<BehaviorAddr<Worker>>)> {
        let Self {
            previous,
            stopped,
            response,
        } = self;
        match stopped {
            None if worker == previous && stopped_worker.child == previous.creation() => Ok(Self {
                previous,
                stopped: Some(stopped_worker),
                response,
            }),
            stopped => Err((
                Self {
                    previous,
                    stopped,
                    response,
                },
                worker,
                stopped_worker,
            )),
        }
    }
}

fn into_prepared_members<Role, Worker>(
    mut members: VecDeque<RecoveryMember<Role, Worker>>,
) -> Result<Vec<PreparedParticipant<Role, Worker>>, VecDeque<RecoveryMember<Role, Worker>>>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    let mut prepared = Vec::with_capacity(members.len());
    while let Some(member) = members.pop_front() {
        match member.into_prepared() {
            Ok(member) => prepared.push(member),
            Err(member) => {
                let mut restored = prepared
                    .into_iter()
                    .map(PreparedParticipant::admit)
                    .collect::<VecDeque<_>>();
                restored.push_back(member);
                restored.append(&mut members);
                return Err(restored);
            }
        }
    }
    Ok(prepared)
}

fn authorize_recovery_sequence<Role, Worker>(
    mut members: VecDeque<RecoveryMember<Role, Worker>>,
) -> (
    VecDeque<RecoveryMember<Role, Worker>>,
    Option<ProxyOperation<behavior::Here, Worker>>,
)
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    let mut examined = VecDeque::new();
    while let Some(member) = members.pop_front() {
        let (member, operation) = member.authorize();
        examined.push_back(member);
        match operation {
            Some(operation) => {
                examined.append(&mut members);
                return (examined, Some(operation));
            }
            None => {}
        }
    }
    (examined, None)
}

impl<Role, Worker> RecoveryBatch<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn authorization_count(&self) -> usize {
        self.members
            .iter()
            .map(RecoveryMember::authorization_count)
            .sum()
    }

    pub(super) const fn timer_id(&self) -> Option<TimerId> {
        match self.release {
            RestartReleaseState::Scheduling { timer } | RestartReleaseState::Waiting { timer } => {
                Some(timer.id())
            }
            RestartReleaseState::Ready => None,
        }
    }

    /// A restart timer outlives its last participant until Bombay settles it.
    fn is_finished(&self) -> bool {
        self.members.is_empty() && matches!(self.release, RestartReleaseState::Ready)
    }

    /// Why a selected participant cannot join a wider recovery.
    fn conflict(&self, strategy: Strategy, trigger: RosterPosition) -> Option<PeerConflict> {
        self.members
            .iter()
            .filter(|member| strategy.recovers_peer(trigger, member.position()))
            .filter_map(RecoveryMember::conflict)
            .max()
    }

    /// Release selected participants whose replacements were never issued.
    ///
    /// Their prepared workers are discarded: the wider recovery prepares and
    /// admits its own.
    fn take_unissued(
        &mut self,
        strategy: Strategy,
        trigger: RosterPosition,
    ) -> Vec<RecoveryParticipant<Role, Worker>> {
        let mut selected = Vec::new();
        for member in mem::take(&mut self.members) {
            match member {
                RecoveryMember::Waiting {
                    member,
                    submission: _,
                } if strategy.recovers_peer(trigger, member.position()) => selected.push(member),
                member => self.members.push_back(member),
            }
        }
        selected
    }

    fn authorize(self) -> (Self, Option<ProxyOperation<behavior::Here, Worker>>) {
        let Self {
            ticket,
            trigger,
            release,
            members,
        } = self;
        match release {
            release @ (RestartReleaseState::Scheduling { .. }
            | RestartReleaseState::Waiting { .. }) => (
                Self {
                    ticket,
                    trigger,
                    release,
                    members,
                },
                None,
            ),
            RestartReleaseState::Ready => {
                let (members, operation) = authorize_recovery_sequence(members);
                (
                    Self {
                        ticket,
                        trigger,
                        release: RestartReleaseState::Ready,
                        members,
                    },
                    operation,
                )
            }
        }
    }

    fn accept_replacement_operation(
        self,
        settlement: ProxyInputResult<behavior::Here, Worker>,
    ) -> Result<
        ControlFlow<(Self, ReplacementCompletion<Role, Worker>), Self>,
        (Self, ProxyInputResult<behavior::Here, Worker>),
    > {
        let Self {
            ticket,
            trigger,
            release,
            mut members,
        } = self;
        let target_child = proxy_input_creation(&settlement);
        let Some(index) = members
            .iter()
            .position(|member| member.creation() == target_child)
        else {
            return Err((
                Self {
                    ticket,
                    trigger,
                    release,
                    members,
                },
                settlement,
            ));
        };
        let member = members
            .remove(index)
            .expect("indexed recovery member is present");
        match member.accept_replacement_operation(ticket, settlement) {
            Ok(ControlFlow::Continue(member)) => {
                members.insert(index, member);
                Ok(ControlFlow::Continue(Self {
                    ticket,
                    trigger,
                    release,
                    members,
                }))
            }
            Ok(ControlFlow::Break(completed)) => Ok(ControlFlow::Break((
                Self {
                    ticket,
                    trigger,
                    release,
                    members,
                },
                completed,
            ))),
            Err((member, returned)) => {
                members.insert(index, member);
                Err((
                    Self {
                        ticket,
                        trigger,
                        release,
                        members,
                    },
                    returned,
                ))
            }
        }
    }

    fn accept_recovery_report(
        self,
        report: ChildReport<crate::proxy::ProxyOutcome<Worker>>,
    ) -> Result<
        ControlFlow<(Self, ReplacementCompletion<Role, Worker>), Self>,
        (Self, ChildReport<crate::proxy::ProxyOutcome<Worker>>),
    > {
        let Self {
            ticket,
            trigger,
            release,
            mut members,
        } = self;
        let Some(index) = members
            .iter()
            .position(|member| member.creation() == report.child)
        else {
            return Err((
                Self {
                    ticket,
                    trigger,
                    release,
                    members,
                },
                report,
            ));
        };
        let member = members
            .remove(index)
            .expect("indexed recovery member is present");
        match member.accept_recovery_report(ticket, report) {
            Ok(ControlFlow::Continue(member)) => {
                members.insert(index, member);
                Ok(ControlFlow::Continue(Self {
                    ticket,
                    trigger,
                    release,
                    members,
                }))
            }
            Ok(ControlFlow::Break(completed)) => Ok(ControlFlow::Break((
                Self {
                    ticket,
                    trigger,
                    release,
                    members,
                },
                completed,
            ))),
            Err((member, returned)) => {
                members.insert(index, member);
                Err((
                    Self {
                        ticket,
                        trigger,
                        release,
                        members,
                    },
                    returned,
                ))
            }
        }
    }

    fn accept_schedule(
        self,
        input: ActionItemResult<ScheduleAfter>,
    ) -> RecoveryScheduleAdmission<Role, Worker> {
        let Self {
            ticket,
            trigger,
            release,
            members,
        } = self;
        let RestartReleaseState::Scheduling { timer } = release else {
            return RecoveryScheduleAdmission::Unrelated {
                recovery: Self {
                    ticket,
                    trigger,
                    release,
                    members,
                },
                input,
            };
        };
        let Ok(input) = timer.admit_result(input) else {
            return RecoveryScheduleAdmission::Unrelated {
                recovery: Self {
                    ticket,
                    trigger,
                    release: RestartReleaseState::Scheduling { timer },
                    members,
                },
                input,
            };
        };
        match input {
            // Without participants, an unarmed timer leaves nothing to recover.
            SettledItem::Attempted(
                ItemSettlement::Rejected { .. } | ItemSettlement::Corrupt { .. },
            )
            | SettledItem::Unattempted(_)
                if members.is_empty() =>
            {
                RecoveryScheduleAdmission::Waiting(Self {
                    ticket,
                    trigger,
                    release: RestartReleaseState::Ready,
                    members,
                })
            }
            SettledItem::Attempted(ItemSettlement::Accepted(_)) => {
                RecoveryScheduleAdmission::Waiting(Self {
                    ticket,
                    trigger,
                    release: RestartReleaseState::Waiting { timer },
                    members,
                })
            }
            SettledItem::Attempted(ItemSettlement::Rejected { item, reason }) => {
                let mut peers = match into_prepared_members(members) {
                    Ok(peers) => peers,
                    Err(members) => {
                        return RecoveryScheduleAdmission::Unrelated {
                            recovery: Self {
                                ticket,
                                trigger,
                                release: RestartReleaseState::Scheduling { timer },
                                members,
                            },
                            input: SettledItem::Attempted(ItemSettlement::Rejected {
                                item,
                                reason,
                            }),
                        };
                    }
                };
                let declaration = peers
                    .binary_search_by_key(&trigger.slot(), |peer| peer.member.position().index())
                    .ok()
                    .filter(|&index| peers[index].member.name().names_same_role(&trigger));
                let custody = declaration.map(|declaration| {
                    let PreparedParticipant { member, submission } = peers.remove(declaration);
                    member.into_custody(Some(submission))
                });
                RecoveryScheduleAdmission::Rejected {
                    trigger,
                    replacements: UnissuedReplacements {
                        peers,
                        trigger: custody,
                    },
                    request: item,
                    reason,
                }
            }
            input => RecoveryScheduleAdmission::Unrelated {
                recovery: Self {
                    ticket,
                    trigger,
                    release: RestartReleaseState::Scheduling { timer },
                    members,
                },
                input,
            },
        }
    }

    fn accept_elapsed(self, elapsed: TimerElapsed) -> Result<Self, (Self, TimerElapsed)> {
        let Self {
            ticket,
            trigger,
            release,
            members,
        } = self;
        match release {
            RestartReleaseState::Waiting { timer } => match timer.admit_elapsed(elapsed) {
                Ok(_elapsed) => Ok(Self {
                    ticket,
                    trigger,
                    release: RestartReleaseState::Ready,
                    members,
                }),
                Err(elapsed) => Err((
                    Self {
                        ticket,
                        trigger,
                        release: RestartReleaseState::Waiting { timer },
                        members,
                    },
                    elapsed,
                )),
            },
            release => Err((
                Self {
                    ticket,
                    trigger,
                    release,
                    members,
                },
                elapsed,
            )),
        }
    }
}

impl<Role, Worker> RecoveryRosterOwner<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn for_each_creation(&self, mut visit: impl FnMut(CreationId)) {
        match self {
            Self::Preparing(recovery) => {
                for member in &recovery.before_trigger {
                    visit(member.creation());
                }
                if let Some(trigger) = &recovery.trigger {
                    visit(trigger.creation);
                }
                for member in &recovery.after_trigger {
                    visit(member.creation());
                }
            }
            Self::Admitted(recovery) => {
                for member in &recovery.members {
                    visit(member.creation());
                }
            }
        }
    }

    pub(super) const fn timer_id(&self) -> Option<TimerId> {
        match self {
            Self::Preparing(_) => None,
            Self::Admitted(recovery) => recovery.timer_id(),
        }
    }

    pub(super) fn needs_startup_sweep(&self) -> bool {
        match self {
            Self::Preparing(recovery) => recovery
                .before_trigger
                .iter()
                .chain(&recovery.after_trigger)
                .any(RecoveryParticipant::initial_failed),
            Self::Admitted(recovery) => {
                recovery.is_finished()
                    || recovery.members.iter().any(|member| {
                        matches!(member, RecoveryMember::Waiting { member, .. } if member.initial_failed())
                    })
            }
        }
    }

    pub(super) fn append_status(
        &self,
        members: &mut Vec<(RosterPosition, MemberStatus<Worker::Protocol>)>,
    ) {
        match self {
            Self::Preparing(recovery) => {
                members.extend(
                    recovery
                        .before_trigger
                        .iter()
                        .map(|member| (member.position(), UnavailablePhase::Recovering.status())),
                );
                members.extend(recovery.trigger.iter().map(|member| {
                    (
                        member.role.position(),
                        UnavailablePhase::Recovering.status(),
                    )
                }));
                members.extend(
                    recovery
                        .after_trigger
                        .iter()
                        .map(|member| (member.position(), UnavailablePhase::Recovering.status())),
                );
            }
            Self::Admitted(recovery) => members.extend(
                recovery
                    .members
                    .iter()
                    .map(|member| (member.position(), UnavailablePhase::Recovering.status())),
            ),
        }
    }

    pub(super) fn live_proxies(&self) -> Vec<LiveProxy<'_, Role, Worker>> {
        match self {
            Self::Preparing(recovery) => recovery
                .before_trigger
                .iter()
                .chain(&recovery.after_trigger)
                .map(RecoveryParticipant::proxy)
                .chain(
                    recovery
                        .trigger
                        .iter()
                        .map(|member| (&member.role, &member.proxy)),
                )
                .collect(),
            Self::Admitted(recovery) => {
                recovery.members.iter().map(RecoveryMember::proxy).collect()
            }
        }
    }

    pub(super) fn find_role(&self, expected: &Role) -> Option<&Role>
    where
        Role: Eq,
    {
        match self {
            Self::Preparing(recovery) => recovery
                .before_trigger
                .iter()
                .map(RecoveryParticipant::role)
                .chain(recovery.trigger.iter().map(|member| member.role.role()))
                .chain(recovery.after_trigger.iter().map(RecoveryParticipant::role))
                .find(|role| *role == expected),
            Self::Admitted(recovery) => recovery
                .members
                .iter()
                .map(RecoveryMember::role)
                .find(|role| *role == expected),
        }
    }

    pub(super) fn live_proxy_role(&self, child: CreationId) -> Option<RoleName<Role>> {
        match self {
            Self::Preparing(recovery) => recovery
                .before_trigger
                .iter()
                .find_map(|member| member.live_proxy_role(child))
                .or_else(|| recovery.trigger.as_ref()?.live_proxy_role(child))
                .or_else(|| {
                    recovery
                        .after_trigger
                        .iter()
                        .find_map(|member| member.live_proxy_role(child))
                }),
            Self::Admitted(recovery) => recovery
                .members
                .iter()
                .find_map(|member| member.live_proxy_role(child)),
        }
    }

    pub(super) fn first_roster_position(&self) -> Option<RosterPosition> {
        match self {
            Self::Preparing(recovery) => recovery
                .before_trigger
                .iter()
                .map(RecoveryParticipant::position)
                .chain(recovery.trigger.iter().map(|member| member.role.position()))
                .chain(
                    recovery
                        .after_trigger
                        .iter()
                        .map(RecoveryParticipant::position),
                )
                .min(),
            Self::Admitted(recovery) => recovery.members.iter().map(RecoveryMember::position).min(),
        }
    }

    pub(super) fn last_roster_position(&self) -> Option<RosterPosition> {
        match self {
            Self::Preparing(recovery) => recovery
                .before_trigger
                .iter()
                .map(RecoveryParticipant::position)
                .chain(recovery.trigger.iter().map(|member| member.role.position()))
                .chain(
                    recovery
                        .after_trigger
                        .iter()
                        .map(RecoveryParticipant::position),
                )
                .max(),
            Self::Admitted(recovery) => recovery.members.iter().map(RecoveryMember::position).max(),
        }
    }

    pub(super) fn authorization_count(&self) -> usize {
        match self {
            Self::Preparing(recovery) => recovery
                .before_trigger
                .iter()
                .chain(&recovery.after_trigger)
                .map(RecoveryParticipant::startup_occupancy)
                .sum(),
            Self::Admitted(recovery) => recovery.authorization_count(),
        }
    }

    pub(super) fn authorize(self) -> (Self, Option<ProxyOperation<behavior::Here, Worker>>) {
        match self {
            Self::Admitted(recovery) => {
                let (recovery, operation) = recovery.authorize();
                (Self::Admitted(recovery), operation)
            }
            recovery @ Self::Preparing(_) => (recovery, None),
        }
    }

    /// Remove the participant whose proxy is gone; the others keep recovering.
    pub(super) fn release_participant(
        &mut self,
        child: CreationId,
    ) -> Option<ProxyCustody<Role, Worker>> {
        match self {
            Self::Preparing(recovery) => recovery.release_participant(child),
            Self::Admitted(recovery) => {
                let position = recovery
                    .members
                    .iter()
                    .position(|member| member.live_proxy_role(child).is_some())?;
                let member = recovery.members.remove(position)?;
                Some(member.into_custody())
            }
        }
    }

    pub(super) fn return_failed_startups(
        &mut self,
        returned: &mut Vec<RosterOwner<Role, Worker>>,
    ) -> bool {
        match self {
            Self::Preparing(recovery) => {
                for peers in [&mut recovery.before_trigger, &mut recovery.after_trigger] {
                    for participant in core::mem::take(peers) {
                        if participant.initial_failed() {
                            returned.push(participant.release());
                        } else {
                            peers.push(participant);
                        }
                    }
                }
                true
            }
            Self::Admitted(recovery) => {
                for member in core::mem::take(&mut recovery.members) {
                    match member {
                        RecoveryMember::Waiting { member, submission }
                            if member.initial_failed() =>
                        {
                            returned.push(member.release_with_prepared(Some(submission)));
                        }
                        member => recovery.members.push_back(member),
                    }
                }
                !recovery.is_finished()
            }
        }
    }

    fn initial_participants(
        &mut self,
    ) -> impl Iterator<Item = &mut RecoveryParticipant<Role, Worker>> {
        let (preparing, admitted) = match self {
            Self::Preparing(preparing) => (Some(preparing), None),
            Self::Admitted(admitted) => (None, Some(admitted)),
        };
        preparing
            .into_iter()
            .flat_map(|preparing| {
                preparing
                    .before_trigger
                    .iter_mut()
                    .chain(&mut preparing.after_trigger)
            })
            .chain(admitted.into_iter().flat_map(|admitted| {
                admitted
                    .members
                    .iter_mut()
                    .filter_map(|member| match member {
                        RecoveryMember::Waiting { member, .. } => Some(member),
                        RecoveryMember::Replacing { .. } => None,
                    })
            }))
    }

    pub(super) fn initial_startup(
        &mut self,
        child: CreationId,
    ) -> Option<&mut PendingProxyInput<Worker>> {
        self.initial_participants().find_map(|member| match member {
            RecoveryParticipant::Initial {
                creation, pending, ..
            } if *creation == child => Some(pending),
            _ => None,
        })
    }

    pub(super) fn accept_initial_operation(
        &mut self,
        mut settlement: ProxyInputResult<behavior::Here, Worker>,
    ) -> Result<(), ProxyInputResult<behavior::Here, Worker>> {
        for member in self.initial_participants() {
            if let RecoveryParticipant::Initial { pending, proxy, .. } = member {
                match pending.admit(settlement) {
                    Ok(accepted) => {
                        if let Some(accepted) = accepted {
                            *proxy = accepted;
                        }
                        return Ok(());
                    }
                    Err(returned) => settlement = returned,
                }
            }
        }
        Err(settlement)
    }

    fn accept_elapsed(self, elapsed: TimerElapsed) -> Result<Self, (Self, TimerElapsed)> {
        match self {
            Self::Admitted(recovery) => match recovery.accept_elapsed(elapsed) {
                Ok(recovery) => Ok(Self::Admitted(recovery)),
                Err((recovery, elapsed)) => Err((Self::Admitted(recovery), elapsed)),
            },
            recovery @ Self::Preparing(_) => Err((recovery, elapsed)),
        }
    }
}

impl<Role, Worker> FixedRoster<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn accept_replacement_operation(
        self,
        settlement: ProxyInputResult<behavior::Here, Worker>,
    ) -> Result<
        ControlFlow<
            (
                OwnerTable<Role, Worker>,
                ReplacementCompletion<Role, Worker>,
            ),
            Self,
        >,
        (Self, ProxyInputResult<behavior::Here, Worker>),
    > {
        let Self::Operating(mut owners) = self else {
            return Err((self, settlement));
        };
        let child = proxy_input_creation(&settlement);
        let Some(index) = owners.index_of_creation(child) else {
            return Err((Self::Operating(owners), settlement));
        };
        if !matches!(
            owners.get(index),
            Some(RosterOwner::Recovery(RecoveryRosterOwner::Admitted(_)))
        ) {
            return Err((Self::Operating(owners), settlement));
        }
        let RosterOwner::Recovery(RecoveryRosterOwner::Admitted(recovery)) =
            owners.remove_at(index)
        else {
            unreachable!("indexed owner is Admitted recovery")
        };
        match recovery.accept_replacement_operation(settlement) {
            Ok(ControlFlow::Continue(recovery)) => {
                owners.push(RosterOwner::Recovery(RecoveryRosterOwner::Admitted(
                    recovery,
                )));
                Ok(ControlFlow::Continue(Self::Operating(owners)))
            }
            Ok(ControlFlow::Break((recovery, completed))) => {
                if !recovery.members.is_empty() {
                    owners.push(RosterOwner::Recovery(RecoveryRosterOwner::Admitted(
                        recovery,
                    )));
                }
                Ok(ControlFlow::Break((owners, completed)))
            }
            Err((recovery, returned)) => {
                owners.push(RosterOwner::Recovery(RecoveryRosterOwner::Admitted(
                    recovery,
                )));
                Err((Self::Operating(owners), returned))
            }
        }
    }

    pub(super) fn accept_recovery_report(
        self,
        report: ChildReport<crate::proxy::ProxyOutcome<Worker>>,
    ) -> Result<
        ControlFlow<
            (
                OwnerTable<Role, Worker>,
                ReplacementCompletion<Role, Worker>,
            ),
            Self,
        >,
        (Self, ChildReport<crate::proxy::ProxyOutcome<Worker>>),
    > {
        let Self::Operating(mut owners) = self else {
            return Err((self, report));
        };
        let Some(index) = owners.index_of_creation(report.child) else {
            return Err((Self::Operating(owners), report));
        };
        match owners.get(index) {
            Some(RosterOwner::Recovery(RecoveryRosterOwner::Preparing(_))) => {
                match owners.try_modify_in_place(index, |owner| {
                    let RosterOwner::Recovery(RecoveryRosterOwner::Preparing(mut recovery)) = owner
                    else {
                        unreachable!("indexed owner is Preparing recovery")
                    };
                    match recovery.accept_worker_stop(report) {
                        Ok(()) => Ok((
                            RosterOwner::Recovery(RecoveryRosterOwner::Preparing(recovery)),
                            (),
                        )),
                        Err(returned) => Err((
                            RosterOwner::Recovery(RecoveryRosterOwner::Preparing(recovery)),
                            returned,
                        )),
                    }
                }) {
                    Ok(()) => Ok(ControlFlow::Continue(Self::Operating(owners))),
                    Err(returned) => Err((Self::Operating(owners), returned)),
                }
            }
            Some(RosterOwner::Recovery(RecoveryRosterOwner::Admitted(_))) => {
                let RosterOwner::Recovery(RecoveryRosterOwner::Admitted(recovery)) =
                    owners.remove_at(index)
                else {
                    unreachable!("indexed owner is Admitted recovery")
                };
                match recovery.accept_recovery_report(report) {
                    Ok(ControlFlow::Continue(recovery)) => {
                        owners.push(RosterOwner::Recovery(RecoveryRosterOwner::Admitted(
                            recovery,
                        )));
                        Ok(ControlFlow::Continue(Self::Operating(owners)))
                    }
                    Ok(ControlFlow::Break((recovery, completed))) => {
                        if !recovery.members.is_empty() {
                            owners.push(RosterOwner::Recovery(RecoveryRosterOwner::Admitted(
                                recovery,
                            )));
                        }
                        Ok(ControlFlow::Break((owners, completed)))
                    }
                    Err((recovery, returned)) => {
                        owners.push(RosterOwner::Recovery(RecoveryRosterOwner::Admitted(
                            recovery,
                        )));
                        Err((Self::Operating(owners), returned))
                    }
                }
            }
            _ => Err((Self::Operating(owners), report)),
        }
    }

    pub(super) fn accept_restart_schedule(
        self,
        input: ActionItemResult<ScheduleAfter>,
    ) -> RestartScheduleAdmission<Role, Worker> {
        let Self::Operating(mut owners) = self else {
            return RestartScheduleAdmission::Unrelated {
                roster: self,
                input,
            };
        };
        let timer_id = ScheduleKey::result_id(&input);
        let Some(index) = owners.index_of_timer(timer_id) else {
            return RestartScheduleAdmission::Unrelated {
                roster: Self::Operating(owners),
                input,
            };
        };
        let RosterOwner::Recovery(RecoveryRosterOwner::Admitted(recovery)) =
            owners.remove_at(index)
        else {
            unreachable!("timer index tracks only Admitted recoveries")
        };
        match recovery.accept_schedule(input) {
            RecoveryScheduleAdmission::Waiting(recovery) => {
                owners.push(RosterOwner::Recovery(RecoveryRosterOwner::Admitted(
                    recovery,
                )));
                RestartScheduleAdmission::Waiting(Self::Operating(owners))
            }
            RecoveryScheduleAdmission::Rejected {
                trigger,
                replacements,
                request,
                reason,
            } => RestartScheduleAdmission::Rejected(RejectedRestartSchedule {
                failed: RecoveryFailure {
                    owners,
                    replacements,
                },
                trigger,
                request,
                reason,
            }),
            RecoveryScheduleAdmission::Unrelated {
                recovery,
                input: returned,
            } => {
                owners.push(RosterOwner::Recovery(RecoveryRosterOwner::Admitted(
                    recovery,
                )));
                RestartScheduleAdmission::Unrelated {
                    roster: Self::Operating(owners),
                    input: returned,
                }
            }
        }
    }

    pub(super) fn accept_restart_elapsed(
        self,
        elapsed: TimerElapsed,
    ) -> Result<Self, (Self, TimerElapsed)> {
        let Self::Operating(mut owners) = self else {
            return Err((self, elapsed));
        };
        let Some(index) = owners.index_of_timer(elapsed.id) else {
            return Err((Self::Operating(owners), elapsed));
        };
        match owners.try_modify_in_place(index, |owner| match owner {
            RosterOwner::Recovery(recovery) => match recovery.accept_elapsed(elapsed) {
                Ok(recovery) => Ok((RosterOwner::Recovery(recovery), ())),
                Err((recovery, returned)) => Err((RosterOwner::Recovery(recovery), returned)),
            },
            owner => Err((owner, elapsed)),
        }) {
            Ok(()) => Ok(Self::Operating(owners)),
            Err(returned) => Err((Self::Operating(owners), returned)),
        }
    }
}

enum RecoveryPreparationDecision<Role, Worker, Source>
where
    Source: WorkerSource<Role, Worker>,
    Worker: Behavior + Send,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Prepared {
        recovery: PreparedRecovery<Role, Worker>,
        source: Source,
    },
    Failed {
        restored_peers: Vec<RosterOwner<Role, Worker>>,
        stopped_trigger: Option<StoppedMember<Role, Worker>>,
        source: Source,
        diagnostic: WorkerPreparationFailure<
            Role,
            Worker,
            Source::WorkerRejection,
            Source::SourceRejection,
        >,
    },
    Rejected {
        recovery: PreparingRecovery<Role, Worker>,
        preparation: super::WorkerPreparation<Source, Role, Worker>,
    },
}

impl<Role, Worker> PreparingRecovery<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn begin<Source, PreparationReturn>(
        preparation: RecoveryPreparation<Source>,
        before_trigger: Vec<RecoveryParticipant<Role, Worker>>,
        trigger: StoppedMember<Role, Worker>,
        after_trigger: Vec<RecoveryParticipant<Role, Worker>>,
        established: EstablishedRoster<Role, Worker::Protocol>,
    ) -> (
        SupervisorRecovery<Source, PreparationReturn>,
        Self,
        RosterPreparation<Source, Role, Worker>,
    )
    where
        Source: WorkerSource<Role, Worker>,
        Role: Send + Sync,
        Worker: Send,
    {
        let (first, remaining) = Self::selected_names(&before_trigger, &trigger, &after_trigger);
        let (recovery, expected, request) = preparation.begin(first, remaining, established);
        (
            recovery,
            Self::selected(before_trigger, trigger, after_trigger, expected),
            request,
        )
    }

    fn selected(
        before_trigger: Vec<RecoveryParticipant<Role, Worker>>,
        trigger: StoppedMember<Role, Worker>,
        after_trigger: Vec<RecoveryParticipant<Role, Worker>>,
        expected: PreparationTicket,
    ) -> Self {
        Self {
            expected: WorkerPreparationExpectation::issued(expected),
            before_trigger,
            trigger_role: trigger.role.name(),
            trigger: Some(trigger),
            after_trigger,
        }
    }

    /// Record the exact stop of one selected peer while its replacement is prepared.
    fn accept_worker_stop(
        &mut self,
        report: ChildReport<crate::proxy::ProxyOutcome<Worker>>,
    ) -> Result<(), ChildReport<crate::proxy::ProxyOutcome<Worker>>> {
        for peers in [&mut self.before_trigger, &mut self.after_trigger] {
            if let Some(index) = peers
                .iter()
                .position(|peer| peer.creation() == report.child)
            {
                let peer = peers.swap_remove(index);
                let (next, result) = match peer.accept_worker_stop(report) {
                    Ok(stopped) => (stopped, Ok(())),
                    Err((peer, returned)) => (peer, Err(returned)),
                };
                peers.push(next);
                let last = peers.len().checked_sub(1).expect("pushed peer is present");
                peers.swap(index, last);
                return result;
            }
        }
        Err(report)
    }

    fn release_participant(&mut self, child: CreationId) -> Option<ProxyCustody<Role, Worker>> {
        for peers in [&mut self.before_trigger, &mut self.after_trigger] {
            if let Some(position) = peers
                .iter()
                .position(|peer| peer.live_proxy_role(child).is_some())
            {
                return Some(peers.remove(position).into_custody(None));
            }
        }
        self.trigger
            .take_if(|trigger| trigger.creation == child)
            .map(|trigger| trigger.retain_stop().into_custody(None))
    }

    fn selected_names(
        before_trigger: &[RecoveryParticipant<Role, Worker>],
        trigger: &StoppedMember<Role, Worker>,
        after_trigger: &[RecoveryParticipant<Role, Worker>],
    ) -> (RoleName<Role>, Vec<RoleName<Role>>) {
        match before_trigger.split_first() {
            Some((first, before)) => (
                first.name(),
                before
                    .iter()
                    .map(RecoveryParticipant::name)
                    .chain(core::iter::once(trigger.role.name()))
                    .chain(after_trigger.iter().map(RecoveryParticipant::name))
                    .collect(),
            ),
            None => (
                trigger.role.name(),
                after_trigger
                    .iter()
                    .map(RecoveryParticipant::name)
                    .collect(),
            ),
        }
    }

    pub(super) fn into_shutdown(
        self,
    ) -> (
        WorkerPreparationExpectation,
        impl Iterator<Item = ProxyCustody<Role, Worker>>,
    ) {
        let participants = self
            .before_trigger
            .into_iter()
            .chain(self.trigger.map(RecoveryParticipant::Stopped))
            .chain(self.after_trigger)
            .map(|participant| participant.into_custody(None));
        (self.expected, participants)
    }

    fn accept<Source>(
        self,
        preparation: super::WorkerPreparation<Source, Role, Worker>,
    ) -> RecoveryPreparationDecision<Role, Worker, Source>
    where
        Source: WorkerSource<Role, Worker>,
        Worker: Send,
    {
        if !self.expected.accepts_return(&preparation) {
            return RecoveryPreparationDecision::Rejected {
                recovery: self,
                preparation,
            };
        }
        let (_, outcome) = preparation.into_parts();
        match outcome {
            WorkerPreparationOutcome::Prepared {
                source,
                mut members,
            } => {
                let peers = self
                    .before_trigger
                    .iter()
                    .chain(&self.after_trigger)
                    .count();
                match (self.trigger, members.len().checked_sub(1)) {
                    (Some(trigger), Some(prepared_peers)) if prepared_peers == peers => {
                        let trigger_worker = members.remove(self.before_trigger.len());
                        let mut workers = members.into_iter();
                        let before_trigger = self
                            .before_trigger
                            .into_iter()
                            .zip(workers.by_ref())
                            .map(|(participant, worker)| participant.prepared(worker.submission))
                            .collect();
                        let after_trigger = self
                            .after_trigger
                            .into_iter()
                            .zip(workers)
                            .map(|(participant, worker)| participant.prepared(worker.submission))
                            .collect();
                        RecoveryPreparationDecision::Prepared {
                            recovery: PreparedRecovery {
                                before_trigger,
                                trigger,
                                trigger_submission: trigger_worker.submission,
                                after_trigger,
                            },
                            source,
                        }
                    }
                    // Admission never shrinks the selected roles, so one
                    // departed proxy refuses the recovery and returns every worker.
                    (trigger, _) => {
                        let (restored_peers, trigger_role, stopped_trigger) =
                            Self { trigger, ..self }.restore_peers_after_preparation_failure();
                        RecoveryPreparationDecision::Failed {
                            restored_peers,
                            stopped_trigger,
                            source,
                            diagnostic: WorkerPreparationFailure::proxy_stopped(
                                trigger_role,
                                members,
                            ),
                        }
                    }
                }
            }
            WorkerPreparationOutcome::WorkerRejected {
                source,
                prepared,
                failed_role,
                reason,
                remaining,
            } => {
                let (restored_peers, trigger_role, stopped_trigger) =
                    self.restore_peers_after_preparation_failure();
                RecoveryPreparationDecision::Failed {
                    restored_peers,
                    stopped_trigger,
                    source,
                    diagnostic: preparation_rejection_failure(
                        Some(trigger_role),
                        failed_role,
                        Ok((prepared, reason, remaining)),
                    ),
                }
            }
            WorkerPreparationOutcome::SourceRejected {
                source,
                failed_role,
                reason,
                remaining,
            } => {
                let (restored_peers, trigger_role, stopped_trigger) =
                    self.restore_peers_after_preparation_failure();
                RecoveryPreparationDecision::Failed {
                    restored_peers,
                    stopped_trigger,
                    source,
                    diagnostic: preparation_rejection_failure(
                        Some(trigger_role),
                        failed_role,
                        Err((reason, remaining)),
                    ),
                }
            }
        }
    }

    fn restore_peers_after_preparation_failure(
        self,
    ) -> (
        Vec<RosterOwner<Role, Worker>>,
        RoleName<Role>,
        Option<StoppedMember<Role, Worker>>,
    ) {
        let Self {
            expected: _,
            mut before_trigger,
            trigger_role,
            trigger,
            after_trigger,
        } = self;
        before_trigger.extend(after_trigger);
        let restored_peers = before_trigger
            .into_iter()
            .map(RecoveryParticipant::release)
            .collect();
        (restored_peers, trigger_role, trigger)
    }
}

impl AwaitingWorkerSource {
    pub(super) fn decide_prepared<Role, Worker, Source, PreparationReturn>(
        self,
        mut owners: OwnerTable<Role, Worker>,
        mut prepared: PreparedRecovery<Role, Worker>,
        source: Source,
    ) -> PreparedRecoveryDecision<Role, Worker, Source, PreparationReturn>
    where
        Source: WorkerSource<Role, Worker>,
        Role: Send + Sync,
        Worker: Behavior + Send,
        BehaviorAddr<Worker>: EndpointAddress,
        StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    {
        let Self {
            settings,
            budget,
            correlations,
        } = self;
        let replacements = prepared.worker_count();
        let recovery_ticket = match correlations.propose_recovery() {
            Ok(proposal) => proposal,
            Err(denial) => {
                let (failed, diagnostic) = deny_prepared_recovery(owners, prepared, denial.reason);
                return PreparedRecoveryDecision::Denied {
                    failed,
                    recovery: available_recovery(settings, source, budget, denial.unchanged),
                    diagnostic,
                };
            }
        };
        let observed_at = prepared.trigger.stopped.at;
        match admit_restart(
            prepared.trigger.role.recovery_count(),
            budget,
            settings.limit,
            settings.release,
            observed_at,
            replacements,
        ) {
            RestartAdmission::Proposed(proposal) => {
                match recovery_ticket.select_release(proposal.release()) {
                    Ok(proposed_correlations) => {
                        let AcceptedRecoveryCorrelations {
                            correlations,
                            recovery: ticket,
                            timer,
                            schedule,
                        } = proposed_correlations.accept();
                        let budget = proposal.accept();
                        let recovery = prepared.admit(ticket, timer);
                        owners.push(RosterOwner::Recovery(RecoveryRosterOwner::Admitted(
                            recovery,
                        )));
                        PreparedRecoveryDecision::Admitted {
                            roster: FixedRoster::Operating(owners),
                            recovery: available_recovery(settings, source, budget, correlations),
                            schedule,
                        }
                    }
                    Err(denial) => {
                        let budget = proposal.decline();
                        let (failed, diagnostic) =
                            deny_prepared_recovery(owners, prepared, denial.reason);
                        PreparedRecoveryDecision::Denied {
                            failed,
                            recovery: available_recovery(
                                settings,
                                source,
                                budget,
                                denial.unchanged,
                            ),
                            diagnostic,
                        }
                    }
                }
            }
            RestartAdmission::Denied { budget, reason } => {
                let correlations = recovery_ticket.decline();
                let reason = RecoveryDenialReason::from_restart_denial(reason);
                let (failed, diagnostic) = deny_prepared_recovery(owners, prepared, reason);
                PreparedRecoveryDecision::Denied {
                    failed,
                    recovery: available_recovery(settings, source, budget, correlations),
                    diagnostic,
                }
            }
        }
    }
}

fn deny_prepared_recovery<Role, Worker>(
    owners: OwnerTable<Role, Worker>,
    rejected: PreparedRecovery<Role, Worker>,
    reason: RecoveryDenialReason,
) -> (RecoveryFailure<Role, Worker>, RecoveryDenied<Role, Worker>)
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    let PreparedRecovery {
        mut before_trigger,
        trigger,
        trigger_submission,
        after_trigger,
    } = rejected;
    before_trigger.extend(after_trigger);
    let StoppedMember {
        role,
        creation,
        proxy,
        worker,
        stopped,
    } = trigger;
    let trigger = EmptyMember {
        role,
        creation,
        proxy,
        worker,
        stopped: None,
    };
    let role = trigger.role.name();
    (
        RecoveryFailure {
            owners,
            replacements: UnissuedReplacements {
                peers: before_trigger,
                trigger: Some(trigger.into_custody(Some(trigger_submission))),
            },
        },
        RecoveryDenied::new(role, stopped, reason),
    )
}

fn available_recovery<Source, PreparationReturn>(
    settings: RecoverySettings,
    source: Source,
    budget: RestartBudget,
    correlations: RecoveryCorrelations,
) -> SupervisorRecovery<Source, PreparationReturn> {
    SupervisorRecovery {
        state: SupervisorRecoveryState::Automatic(AutomaticRecovery {
            settings,
            source: WorkerSourceCustody::Available(source),
            budget,
            correlations,
        }),
    }
}

pub(super) enum RecoveryRetirement {
    Ready,
    WaitingForWorkerSource,
}

impl<Source, PreparationReturn> SupervisorRecovery<Source, PreparationReturn> {
    pub(super) fn retirement(&self) -> RecoveryRetirement {
        match &self.state {
            SupervisorRecoveryState::Automatic(AutomaticRecovery {
                source: WorkerSourceCustody::PreparingWorkers,
                ..
            })
            | SupervisorRecoveryState::InitialOnly(WorkerSourceCustody::PreparingWorkers) => {
                RecoveryRetirement::WaitingForWorkerSource
            }
            SupervisorRecoveryState::Automatic(AutomaticRecovery {
                source: WorkerSourceCustody::Available(_) | WorkerSourceCustody::Retirement(_),
                ..
            })
            | SupervisorRecoveryState::InitialOnly(
                WorkerSourceCustody::Available(_) | WorkerSourceCustody::Retirement(_),
            )
            | SupervisorRecoveryState::Temporary => RecoveryRetirement::Ready,
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
enum CorrelationSequence {
    Next(NonZeroU64),
    Exhausted,
}

#[derive(Debug, Eq, PartialEq)]
struct ProposedCorrelation {
    issued: NonZeroU64,
    successor: CorrelationSequence,
}

impl CorrelationSequence {
    const fn new() -> Self {
        Self::Next(NonZeroU64::MIN)
    }

    fn propose(self) -> Result<ProposedCorrelation, Self> {
        match self {
            Self::Next(issued) => Ok(ProposedCorrelation {
                issued,
                successor: match issued.get().checked_add(1).and_then(NonZeroU64::new) {
                    Some(next) => Self::Next(next),
                    None => Self::Exhausted,
                },
            }),
            Self::Exhausted => Err(self),
        }
    }
}

impl ProposedCorrelation {
    fn accept(self) -> (CorrelationSequence, NonZeroU64) {
        (self.successor, self.issued)
    }

    fn decline(self) -> CorrelationSequence {
        CorrelationSequence::Next(self.issued)
    }
}

#[derive(Debug, Eq, PartialEq)]
struct RecoveryCorrelations {
    recoveries: CorrelationSequence,
    timers: CorrelationSequence,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct RecoveryTicket(NonZeroU64);

impl RecoveryTicket {
    pub(super) const fn get(self) -> NonZeroU64 {
        self.0
    }

    #[cfg(test)]
    pub(super) const fn for_test(raw: NonZeroU64) -> Self {
        Self(raw)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RecoveryTimer {
    Immediate,
    Delayed(ScheduleKey),
}

struct RecoveryTicketProposal {
    recovery: ProposedCorrelation,
    timers: CorrelationSequence,
}

struct RecoveryCorrelationProposal {
    timing: RecoveryTimingProposal,
}

enum RecoveryTimingProposal {
    Immediate {
        recovery: ProposedCorrelation,
        timers: CorrelationSequence,
    },
    Delayed {
        recovery: ProposedCorrelation,
        timer: ProposedCorrelation,
        after: core::time::Duration,
    },
}

struct AcceptedRecoveryCorrelations {
    correlations: RecoveryCorrelations,
    recovery: RecoveryTicket,
    timer: RecoveryTimer,
    schedule: Option<ScheduleAfter>,
}

impl RecoveryCorrelationProposal {
    fn accept(self) -> AcceptedRecoveryCorrelations {
        match self.timing {
            RecoveryTimingProposal::Immediate { recovery, timers } => {
                let (recoveries, recovery) = recovery.accept();
                AcceptedRecoveryCorrelations {
                    correlations: RecoveryCorrelations { recoveries, timers },
                    recovery: RecoveryTicket(recovery),
                    timer: RecoveryTimer::Immediate,
                    schedule: None,
                }
            }
            RecoveryTimingProposal::Delayed {
                recovery,
                timer,
                after,
            } => {
                let (recoveries, recovery) = recovery.accept();
                let (timers, timer) = timer.accept();
                let timer = ScheduleKey::new(TimerId(timer.get()), TimerGeneration(0));
                AcceptedRecoveryCorrelations {
                    correlations: RecoveryCorrelations { recoveries, timers },
                    recovery: RecoveryTicket(recovery),
                    timer: RecoveryTimer::Delayed(timer),
                    schedule: Some(timer.after(after)),
                }
            }
        }
    }
}

struct RecoveryCorrelationDenial {
    unchanged: RecoveryCorrelations,
    reason: RecoveryDenialReason,
}

impl RecoveryCorrelations {
    const fn new() -> Self {
        Self {
            recoveries: CorrelationSequence::new(),
            timers: CorrelationSequence::new(),
        }
    }

    fn propose_recovery(self) -> Result<RecoveryTicketProposal, RecoveryCorrelationDenial> {
        let Self { recoveries, timers } = self;
        let recovery = match recoveries.propose() {
            Ok(recovery) => recovery,
            Err(recoveries) => {
                return Err(RecoveryCorrelationDenial {
                    unchanged: Self { recoveries, timers },
                    reason: RecoveryDenialReason::RecoveryTicketsExhausted,
                });
            }
        };
        Ok(RecoveryTicketProposal { recovery, timers })
    }
}

impl RecoveryTicketProposal {
    fn select_release(
        self,
        release: RecoveryRelease,
    ) -> Result<RecoveryCorrelationProposal, RecoveryCorrelationDenial> {
        let Self { recovery, timers } = self;
        match release {
            RecoveryRelease::Immediate => Ok(RecoveryCorrelationProposal {
                timing: RecoveryTimingProposal::Immediate { recovery, timers },
            }),
            RecoveryRelease::Delayed(after) => match timers.propose() {
                Ok(timer) => Ok(RecoveryCorrelationProposal {
                    timing: RecoveryTimingProposal::Delayed {
                        recovery,
                        timer,
                        after,
                    },
                }),
                Err(timers) => Err(RecoveryCorrelationDenial {
                    unchanged: Self { recovery, timers }.decline(),
                    reason: RecoveryDenialReason::RestartTimersExhausted,
                }),
            },
        }
    }

    fn decline(self) -> RecoveryCorrelations {
        RecoveryCorrelations {
            recoveries: self.recovery.decline(),
            timers: self.timers,
        }
    }
}

pub(super) struct StoppedMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) role: MemberRole<Role>,
    pub(super) creation: CreationId,
    pub(super) proxy: EstablishedActor<StableProxy<Worker>>,
    pub(super) worker: WorkerAttempt,
    pub(super) stopped: ChildStopped<BehaviorAddr<Worker>>,
}

pub(super) struct EmptyMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) role: MemberRole<Role>,
    pub(super) creation: CreationId,
    pub(super) proxy: EstablishedActor<StableProxy<Worker>>,
    pub(super) worker: WorkerAttempt,
    pub(super) stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
}

impl<Role, Worker> StoppedMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn live_proxy_role(&self, child: CreationId) -> Option<RoleName<Role>> {
        (self.creation == child).then(|| self.role.name())
    }

    fn into_empty(
        self,
    ) -> (
        EmptyMember<Role, Worker>,
        ChildStopped<BehaviorAddr<Worker>>,
    ) {
        let Self {
            role,
            creation,
            proxy,
            worker,
            stopped,
        } = self;
        (
            EmptyMember {
                role,
                creation,
                proxy,
                worker,
                stopped: None,
            },
            stopped,
        )
    }

    pub(super) fn retain_stop(self) -> EmptyMember<Role, Worker> {
        let (mut member, stopped) = self.into_empty();
        member.stopped = Some(stopped);
        member
    }
}

impl<Role, Worker> EmptyMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn position(&self) -> RosterPosition {
        self.role.position()
    }

    pub(super) fn role(&self) -> &Role {
        self.role.role()
    }
}

pub(super) struct AcceptedWorkerStop<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    owners: OwnerTable<Role, Worker>,
    member: StoppedMember<Role, Worker>,
}

pub(super) enum ReadinessPublication {
    Published,
    Pending,
}

pub(super) enum WorkerStopDecision<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Accepted(AcceptedWorkerStop<Role, Worker>),
    Rejected {
        roster: FixedRoster<Role, Worker>,
        report: ChildReport<ProxyOutcome<Worker>>,
    },
}

/// Why a peer selected by a coordinated recovery cannot join it.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum PeerConflict {
    /// Its worker is being started or replaced, which settles by itself.
    Replacing,
    /// Its role never recovers again.
    Unrecoverable,
}

impl<Role, Worker> RosterOwner<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn conflict(&self, strategy: Strategy, trigger: RosterPosition) -> Option<PeerConflict> {
        if let Self::Recovery(RecoveryRosterOwner::Admitted(recovery)) = self {
            return recovery.conflict(strategy, trigger);
        }
        self.last_roster_position()
            .filter(|peer| strategy.recovers_peer(trigger, *peer))?;
        match self {
            Self::Online(_) | Self::AwaitingRecovery(_) => None,
            Self::Starting(ProxyStartingMember::Initial { pending, .. }) if !pending.rejected() => {
                None
            }
            Self::Starting(ProxyStartingMember::WaitingForAuthorization { .. })
            | Self::Recovery(_) => Some(PeerConflict::Replacing),
            Self::Starting(_)
            | Self::Stopping(_)
            | Self::Empty(_)
            | Self::Unrecovered(_)
            | Self::Retired { .. } => Some(PeerConflict::Unrecoverable),
        }
    }
}

impl<Role, Worker> FixedRoster<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn accept_worker_stop(
        self,
        report: ChildReport<ProxyOutcome<Worker>>,
    ) -> WorkerStopDecision<Role, Worker> {
        let Self::Operating(mut owners) = self else {
            return WorkerStopDecision::Rejected {
                roster: self,
                report,
            };
        };
        let Some(index) = owners.index_of_creation(report.child) else {
            return WorkerStopDecision::Rejected {
                roster: Self::Operating(owners),
                report,
            };
        };
        if !matches!(owners.get(index), Some(RosterOwner::Online(member)) if member.creation == report.child)
        {
            return WorkerStopDecision::Rejected {
                roster: Self::Operating(owners),
                report,
            };
        }
        let RosterOwner::Online(OnlineMember {
            role,
            creation,
            proxy,
            worker,
        }) = owners.remove_at(index)
        else {
            unreachable!("the indexed owner is online")
        };
        let ProxyOutcome::WorkerStopped {
            worker: reported_worker,
            stopped,
        } = report.report
        else {
            owners.push(RosterOwner::Online(OnlineMember {
                role,
                creation,
                proxy,
                worker,
            }));
            return WorkerStopDecision::Rejected {
                roster: Self::Operating(owners),
                report,
            };
        };
        if reported_worker != worker || stopped.child != worker.creation() {
            owners.push(RosterOwner::Online(OnlineMember {
                role,
                creation,
                proxy,
                worker,
            }));
            return WorkerStopDecision::Rejected {
                roster: Self::Operating(owners),
                report: ChildReport::new(
                    report.child,
                    ProxyOutcome::WorkerStopped {
                        worker: reported_worker,
                        stopped,
                    },
                    report.at,
                ),
            };
        }
        WorkerStopDecision::Accepted(AcceptedWorkerStop::new(
            owners,
            OnlineMember {
                role,
                creation,
                proxy,
                worker,
            },
            stopped,
        ))
    }
}

/// The strongest conflict among the peers that a stop at `trigger` selects.
fn peer_conflict<Role, Worker>(
    owners: &OwnerTable<Role, Worker>,
    strategy: Strategy,
    trigger: RosterPosition,
) -> Option<PeerConflict>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    owners
        .iter()
        .filter_map(|owner| owner.conflict(strategy, trigger))
        .max()
}

impl<Role, Worker> FixedRoster<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    /// Take the next waiting stop whose selected peers can all recover with it.
    ///
    /// Independent recoveries start in stop order. Coordinated ones start with
    /// the first declared role, whose recovery selects the most peers.
    pub(super) fn take_waiting_stop(
        self,
        strategy: Strategy,
    ) -> Result<AcceptedWorkerStop<Role, Worker>, Self> {
        let Self::Operating(mut owners) = self else {
            return Err(self);
        };
        let next = owners
            .iter()
            .enumerate()
            .filter_map(|(declaration, owner)| match owner {
                RosterOwner::AwaitingRecovery(member) => Some((declaration, member)),
                _ => None,
            })
            .filter(|(_, member)| {
                peer_conflict(&owners, strategy, member.role.position())
                    != Some(PeerConflict::Replacing)
            })
            .map(|(declaration, member)| {
                let stopped_at = match strategy {
                    Strategy::OneForOne => Some(member.stopped.at),
                    Strategy::OneForAll | Strategy::RestForOne => None,
                };
                (stopped_at, member.role.position(), declaration)
            })
            .min();
        let Some((_, _, declaration)) = next else {
            return Err(Self::Operating(owners));
        };
        match owners.remove_at(declaration) {
            RosterOwner::AwaitingRecovery(member) => Ok(AcceptedWorkerStop { owners, member }),
            owner => {
                owners.push(owner);
                Err(Self::Operating(owners))
            }
        }
    }
}

impl<Role, Worker> AcceptedWorkerStop<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn new(
        owners: OwnerTable<Role, Worker>,
        OnlineMember {
            role,
            creation,
            proxy,
            worker,
        }: OnlineMember<Role, Worker>,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    ) -> Self {
        Self {
            owners,
            member: StoppedMember {
                role,
                creation,
                proxy,
                worker,
                stopped,
            },
        }
    }

    pub(super) fn kind(&self) -> StopKind {
        stop_kind(&self.member.stopped.outcome)
    }

    pub(super) fn discharge_stop(self) -> FixedRoster<Role, Worker> {
        let mut owners = self.owners;
        let (member, _) = self.member.into_empty();
        owners.push(RosterOwner::Empty(member));
        FixedRoster::Operating(owners)
    }

    pub(super) fn release_stop(
        self,
    ) -> (
        FixedRoster<Role, Worker>,
        RoleName<Role>,
        ChildStopped<BehaviorAddr<Worker>>,
    ) {
        let mut owners = self.owners;
        let (member, stopped) = self.member.into_empty();
        let role = member.role.name();
        owners.push(RosterOwner::Empty(member));
        (FixedRoster::Operating(owners), role, stopped)
    }

    /// Keep the complete stop until its recovery can start.
    pub(super) fn await_recovery(self) -> FixedRoster<Role, Worker> {
        let Self { mut owners, member } = self;
        owners.push(RosterOwner::AwaitingRecovery(member));
        FixedRoster::Operating(owners)
    }

    /// Return the exact stop; its role stays empty behind the live proxy.
    pub(super) fn reject(self) -> (FixedRoster<Role, Worker>, ChildReport<ProxyOutcome<Worker>>) {
        let Self { mut owners, member } = self;
        let (member, stopped) = member.into_empty();
        let report = stop_report(member.creation, member.worker.clone(), stopped);
        owners.push(RosterOwner::Empty(member));
        (FixedRoster::Operating(owners), report)
    }

    /// Prepare one recovery of this role and every peer its strategy selects.
    ///
    /// # Errors
    ///
    /// Returns the unchanged stop and preparation with the conflict of a
    /// selected peer that cannot join the recovery.
    pub(super) fn begin_recovery<Source, PreparationReturn>(
        self,
        preparation: RecoveryPreparation<Source>,
    ) -> Result<
        (
            SupervisorRecovery<Source, PreparationReturn>,
            FixedRoster<Role, Worker>,
            RosterPreparation<Source, Role, Worker>,
        ),
        (Self, RecoveryPreparation<Source>, PeerConflict),
    >
    where
        Role: Send + Sync,
        Worker: Send,
        Source: WorkerSource<Role, Worker>,
    {
        let strategy = preparation.strategy();
        let trigger = self.member.role.position();
        if let Some(conflict) = peer_conflict(&self.owners, strategy, trigger) {
            return Err((self, preparation, conflict));
        }
        let Self { owners, member } = self;
        let established = EstablishedRoster::from_live_proxies(
            owners
                .iter()
                .flat_map(RosterOwner::live_proxies)
                .chain([(&member.role, &member.proxy)]),
        );
        let mut owners = owners.into_vec();
        owners.sort_by_key(RosterOwner::last_roster_position);
        let mut unselected = Vec::with_capacity(owners.len());
        let mut peers = Vec::new();
        for owner in owners {
            match owner {
                RosterOwner::Recovery(RecoveryRosterOwner::Admitted(mut recovery)) => {
                    peers.extend(recovery.take_unissued(strategy, trigger));
                    if !recovery.is_finished() {
                        unselected.push(RosterOwner::Recovery(RecoveryRosterOwner::Admitted(
                            recovery,
                        )));
                    }
                }
                owner
                    if owner
                        .last_roster_position()
                        .is_some_and(|peer| strategy.recovers_peer(trigger, peer)) =>
                {
                    match RecoveryParticipant::select(owner) {
                        Ok(peer) => peers.push(peer),
                        Err(owner) => unselected.push(owner),
                    }
                }
                owner => unselected.push(owner),
            }
        }
        peers.sort_by_key(RecoveryParticipant::position);
        let (before_trigger, after_trigger) = peers
            .into_iter()
            .partition(|peer| peer.position() < trigger);
        let (recovery, selected, request) = PreparingRecovery::begin(
            preparation,
            before_trigger,
            member,
            after_trigger,
            established,
        );
        unselected.push(RosterOwner::Recovery(RecoveryRosterOwner::Preparing(
            selected,
        )));
        Ok((
            recovery,
            FixedRoster::Operating(OwnerTable::from_vec(unselected)),
            request,
        ))
    }
}

fn stop_report<Worker>(
    proxy: CreationId,
    worker: WorkerAttempt,
    stopped: ChildStopped<BehaviorAddr<Worker>>,
) -> ChildReport<ProxyOutcome<Worker>>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
{
    let at = stopped.at;
    ChildReport::new(proxy, ProxyOutcome::WorkerStopped { worker, stopped }, at)
}

#[cfg(test)]
mod tests {
    use core::num::NonZeroU64;
    use core::ops::ControlFlow;
    use std::collections::VecDeque;
    use std::time::Instant;

    use behavior::{CreationSequence, EstablishedActor, ItemSettlement, SettledItem};

    use crate::protocol::timer::ScheduleKey;
    use crate::proxy::PendingProxyInput;
    use crate::proxy::{ProxyOperation, StableProxy};
    use crate::supervisor::fixed::config::{MemberRole, RosterPosition};
    use crate::supervisor::fixed::member::{OnlineMember, OwnerTable, RosterOwner};
    use crate::supervisor::fixed::proxy::{FixedRoster, ProxyStartingMember};
    use crate::supervisor::fixed::test_worker::{StartupEndpoint, StartupWorker};
    use crate::worker::RoleName;
    use crate::worker::WorkerSource;
    use crate::worker::{PrepareWorkers, WorkerPreparationExpectation};
    use crate::worker::{WorkerAttempt, WorkerSubmission};
    use crate::{ChildStopped, Exit, TimerGeneration, TimerId, TimerScheduled};

    use super::{
        PreparingRecovery, RecoveryBatch, RecoveryMember, RecoveryParticipant, RecoveryRosterOwner,
        RecoveryScheduleAdmission, RecoveryTicket, ReplacementResponse, RestartReleaseState,
        StoppedMember, WorkerReplacement, WorkerSourceCustody,
    };

    struct Workshop;
    impl WorkerSource<&'static str, StartupWorker> for Workshop {
        type WorkerRejection = ();
        type SourceRejection = ();
    }
    struct CompletePreparationReturn;

    #[test]
    fn an_admitted_recovery_retires_with_its_last_participant() {
        let mut recovery = RecoveryRosterOwner::<&str, StartupWorker>::Admitted(RecoveryBatch {
            ticket: RecoveryTicket(NonZeroU64::MIN),
            trigger: RoleName::new("gateway"),
            release: RestartReleaseState::Ready,
            members: VecDeque::new(),
        });
        let mut returned = Vec::new();
        let retained = recovery.return_failed_startups(&mut returned);
        assert!(!retained);
        assert_eq!(returned.len(), 0);
        assert!(recovery.needs_startup_sweep());
    }

    #[test]
    fn recovery_participant_and_owner_queries_preserve_positions_sweeps_and_multi_member_batches() {
        let mut creations = CreationSequence::default();
        let c0 = creations.issue().expect("c0");
        let c1 = creations.issue().expect("c1");
        let c2 = creations.issue().expect("c2");
        let c99 = creations.issue().expect("c99");

        let proxy0 = EstablishedActor::<StableProxy<StartupWorker>>::issued(StartupEndpoint(10));
        let proxy1 = EstablishedActor::<StableProxy<StartupWorker>>::issued(StartupEndpoint(11));
        let proxy2 = EstablishedActor::<StableProxy<StartupWorker>>::issued(StartupEndpoint(12));

        let (witness0, op0) =
            ProxyOperation::<behavior::Here, _>::initial(c0, WorkerSubmission::new(StartupWorker));
        let pending_ok = PendingProxyInput::new(witness0);
        let selected_ok = RecoveryParticipant::select(
            RosterOwner::<&str, StartupWorker>::starting(ProxyStartingMember::Initial {
                role: MemberRole::declared(RosterPosition::new(0), "alpha"),
                creation: c0,
                proxy: proxy0.clone(),
                pending: pending_ok,
                prepared: None,
            }),
        );
        let Ok(initial_peer) = selected_ok else {
            panic!("unrejected initial proxy is selectable");
        };

        let (witness_rej, op_rej) =
            ProxyOperation::initial(c0, WorkerSubmission::new(StartupWorker));
        let mut pending_rej = PendingProxyInput::new(witness_rej);
        let Ok(None) = pending_rej.admit(SettledItem::Unattempted(op_rej)) else {
            panic!("rejects initial op");
        };
        drop(op0);
        let selected_rej = RecoveryParticipant::select(
            RosterOwner::<&str, StartupWorker>::starting(ProxyStartingMember::Initial {
                role: MemberRole::declared(RosterPosition::new(0), "alpha"),
                creation: c0,
                proxy: proxy0,
                pending: pending_rej,
                prepared: None,
            }),
        );
        assert!(selected_rej.is_err());

        let trigger = StoppedMember {
            role: MemberRole::declared(RosterPosition::new(1), "beta"),
            creation: c1,
            proxy: proxy1.clone(),
            worker: WorkerAttempt::issued(c1),
            stopped: ChildStopped::new(c1, Ok(Exit::Normal), Instant::now()),
        };
        let online_peer = RecoveryParticipant::Online(OnlineMember {
            role: MemberRole::declared(RosterPosition::new(2), "gamma"),
            creation: c2,
            proxy: proxy2.clone(),
            worker: WorkerAttempt::issued(c2),
        });

        let (ticket, _prep_req) =
            PrepareWorkers::with_context(Workshop, RoleName::new("beta"), Vec::new(), ());
        let preparing =
            RecoveryRosterOwner::<&'static str, StartupWorker>::Preparing(PreparingRecovery {
                expected: WorkerPreparationExpectation::issued(ticket),
                before_trigger: vec![initial_peer],
                trigger_role: RoleName::indexed(1, "beta"),
                trigger: Some(trigger),
                after_trigger: vec![online_peer],
            });
        assert!(!preparing.needs_startup_sweep());
        assert_eq!(
            preparing.first_roster_position(),
            Some(RosterPosition::new(0))
        );
        assert_eq!(
            preparing.last_roster_position(),
            Some(RosterPosition::new(2))
        );
        assert_eq!(
            preparing.live_proxy_role(c0).map(|r| *r.role()),
            Some("alpha")
        );
        assert_eq!(
            preparing.live_proxy_role(c1).map(|r| *r.role()),
            Some("beta")
        );
        assert_eq!(
            preparing.live_proxy_role(c2).map(|r| *r.role()),
            Some("gamma")
        );
        assert!(preparing.live_proxy_role(c99).is_none());

        // Schedule generation check on `RecoveryBatch::accept_schedule`:
        let key = ScheduleKey::new(TimerId(5), TimerGeneration(7));
        let batch = RecoveryBatch::<&str, StartupWorker> {
            ticket: RecoveryTicket(NonZeroU64::MIN),
            trigger: RoleName::indexed(1, "beta"),
            release: RestartReleaseState::Scheduling { timer: key },
            members: VecDeque::new(),
        };
        let wrong_gen = SettledItem::Attempted(ItemSettlement::Accepted(TimerScheduled {
            id: TimerId(5),
            generation: TimerGeneration(8),
        }));
        let RecoveryScheduleAdmission::Unrelated {
            recovery: batch, ..
        } = batch.accept_schedule(wrong_gen)
        else {
            panic!("wrong generation must be rejected as Unrelated");
        };
        let right_gen = SettledItem::Attempted(ItemSettlement::Accepted(TimerScheduled {
            id: TimerId(5),
            generation: TimerGeneration(7),
        }));
        let RecoveryScheduleAdmission::Waiting(waiting_batch) = batch.accept_schedule(right_gen)
        else {
            panic!("matching schedule key arms Waiting");
        };
        assert_eq!(waiting_batch.timer_id(), Some(TimerId(5)));

        // Multi-member `accept_replacement_operation` keeps remaining members when one breaks:
        let (rep_w1, rep_op1) =
            ProxyOperation::replacement(c1, WorkerSubmission::new(StartupWorker));
        let (rep_w2, _rep_op2) = ProxyOperation::<behavior::Here, _>::replacement(
            c2,
            WorkerSubmission::new(StartupWorker),
        );
        let multi = RecoveryRosterOwner::<&str, StartupWorker>::Admitted(RecoveryBatch {
            ticket: RecoveryTicket(NonZeroU64::MIN),
            trigger: RoleName::indexed(1, "beta"),
            release: RestartReleaseState::Ready,
            members: VecDeque::from([
                RecoveryMember::Replacing {
                    role: MemberRole::declared(RosterPosition::new(1), "beta"),
                    creation: c1,
                    proxy: proxy1,
                    replacement: WorkerReplacement {
                        previous: WorkerAttempt::issued(c1),
                        stopped: None,
                        response: ReplacementResponse::InputPending(rep_w1),
                    },
                },
                RecoveryMember::Replacing {
                    role: MemberRole::declared(RosterPosition::new(2), "gamma"),
                    creation: c2,
                    proxy: proxy2,
                    replacement: WorkerReplacement {
                        previous: WorkerAttempt::issued(c2),
                        stopped: None,
                        response: ReplacementResponse::InputPending(rep_w2),
                    },
                },
            ]),
        });
        assert!(!multi.needs_startup_sweep());
        let roster =
            FixedRoster::Operating(OwnerTable::from_vec(vec![RosterOwner::Recovery(multi)]));
        let Ok(ControlFlow::Break((remaining_owners, _completed))) = roster
            .accept_replacement_operation(SettledItem::Attempted(ItemSettlement::Rejected {
                item: rep_op1,
                reason: behavior::ChildInputReason::ClosedControlLane,
            }))
        else {
            panic!("rejected replacement operation breaks with InputRejected");
        };
        assert_eq!(remaining_owners.index_of_creation(c1), None);
        assert_eq!(remaining_owners.index_of_creation(c2), Some(0));
    }

    #[test]
    fn worker_source_has_exactly_one_current_custodian() {
        let available =
            WorkerSourceCustody::<Workshop, CompletePreparationReturn>::Available(Workshop);
        let preparing =
            WorkerSourceCustody::<Workshop, CompletePreparationReturn>::PreparingWorkers;
        let retirement = WorkerSourceCustody::<Workshop, CompletePreparationReturn>::Retirement(
            CompletePreparationReturn,
        );

        match available {
            WorkerSourceCustody::Available(source) => {
                let Workshop = source;
            }
            WorkerSourceCustody::PreparingWorkers | WorkerSourceCustody::Retirement(_) => {
                panic!("the supervisor owns the available worker source")
            }
        }
        match preparing {
            WorkerSourceCustody::PreparingWorkers => {}
            WorkerSourceCustody::Available(_) | WorkerSourceCustody::Retirement(_) => {
                panic!("the emitted preparation owns the worker source")
            }
        }
        match retirement {
            WorkerSourceCustody::Retirement(returned) => {
                let CompletePreparationReturn = returned;
            }
            WorkerSourceCustody::Available(_) | WorkerSourceCustody::PreparingWorkers => {
                panic!("the retiring supervisor owns the complete return")
            }
        }
    }

    const _: () = {
        #[expect(dead_code, reason = "compile-only exhaustive ownership contract")]
        fn recovery_ownership_is_current<Role, Worker>(
            owner: super::RecoveryRosterOwner<Role, Worker>,
        ) where
            Worker: behavior::Behavior,
            behavior::BehaviorAddr<Worker>: behavior::EndpointAddress,
            crate::proxy::StableProxy<Worker>: behavior::Behavior<Protocol = Worker::Protocol>,
        {
            match owner {
                super::RecoveryRosterOwner::Preparing(_)
                | super::RecoveryRosterOwner::Admitted(_) => {}
            }
        }
    };
}

#[cfg(test)]
mod correlation_tests {
    use core::num::NonZeroU64;
    use core::time::Duration;

    use super::{
        AcceptedRecoveryCorrelations, CorrelationSequence, RecoveryCorrelationDenial,
        RecoveryCorrelationProposal, RecoveryCorrelations, RecoveryTicket, RecoveryTimer,
    };
    use crate::protocol::timer::ScheduleKey;
    use crate::supervisor::fixed::config::RecoveryDenialReason;
    use crate::worker::RecoveryRelease;
    use crate::{TimerGeneration, TimerId};

    fn number(value: u64) -> NonZeroU64 {
        NonZeroU64::new(value).expect("test correlation is positive")
    }

    fn proposed(
        correlations: RecoveryCorrelations,
        release: RecoveryRelease,
    ) -> RecoveryCorrelationProposal {
        let Ok(recovery) = correlations.propose_recovery() else {
            panic!("test recovery ticket is proposed")
        };
        let Ok(proposal) = recovery.select_release(release) else {
            panic!("test timer is proposed")
        };
        proposal
    }

    #[test]
    fn recovery_ticket_can_be_declined_before_release_selection() {
        let Ok(proposal) = RecoveryCorrelations::new().propose_recovery() else {
            panic!("fresh recovery ticket is proposed")
        };
        assert_eq!(proposal.decline(), RecoveryCorrelations::new());
    }

    #[test]
    fn immediate_accepts_only_recovery_and_delayed_accepts_both() {
        let AcceptedRecoveryCorrelations {
            correlations,
            recovery: RecoveryTicket(immediate_recovery),
            timer: RecoveryTimer::Immediate,
            schedule: None,
        } = proposed(RecoveryCorrelations::new(), RecoveryRelease::Immediate).accept()
        else {
            panic!("immediate proposal owns no timer")
        };
        assert_eq!(immediate_recovery, number(1));
        assert_eq!(correlations.timers, CorrelationSequence::Next(number(1)));

        let AcceptedRecoveryCorrelations {
            correlations,
            recovery: RecoveryTicket(first_recovery),
            timer: RecoveryTimer::Delayed(first_timer),
            schedule: Some(first_schedule),
        } = proposed(
            correlations,
            RecoveryRelease::Delayed(Duration::from_secs(3)),
        )
        .accept()
        else {
            panic!("delayed proposal owns one timer")
        };
        let AcceptedRecoveryCorrelations {
            recovery: RecoveryTicket(second_recovery),
            timer: RecoveryTimer::Delayed(second_timer),
            ..
        } = proposed(
            correlations,
            RecoveryRelease::Delayed(Duration::from_secs(3)),
        )
        .accept()
        else {
            panic!("overlapping delayed proposal owns a distinct timer")
        };
        assert_ne!(first_recovery, second_recovery);
        assert_ne!(first_timer, second_timer);
        assert_eq!(first_schedule.id, first_timer.id());
        assert_eq!(first_schedule.generation, first_timer.generation());
        assert_eq!(
            first_timer,
            ScheduleKey::new(TimerId(1), TimerGeneration(0))
        );
    }

    #[test]
    fn maximum_recovery_is_issued_once_then_exhaustion_is_unchanged() {
        let correlations = RecoveryCorrelations {
            recoveries: CorrelationSequence::Next(number(u64::MAX)),
            timers: CorrelationSequence::new(),
        };
        let AcceptedRecoveryCorrelations { correlations, .. } =
            proposed(correlations, RecoveryRelease::Immediate).accept();
        let Err(RecoveryCorrelationDenial { unchanged, reason }) = correlations.propose_recovery()
        else {
            panic!("exhausted recovery sequence denies")
        };
        assert_eq!(reason, RecoveryDenialReason::RecoveryTicketsExhausted);
        assert_eq!(unchanged.recoveries, CorrelationSequence::Exhausted);
        assert_eq!(unchanged.timers, CorrelationSequence::Next(number(1)));
    }

    #[test]
    fn timer_exhaustion_declines_the_recovery_number() {
        let correlations = RecoveryCorrelations {
            recoveries: CorrelationSequence::new(),
            timers: CorrelationSequence::Next(number(u64::MAX)),
        };
        let AcceptedRecoveryCorrelations { correlations, .. } = proposed(
            correlations,
            RecoveryRelease::Delayed(Duration::from_secs(3)),
        )
        .accept();
        let Ok(recovery) = correlations.propose_recovery() else {
            panic!("next recovery ticket is proposed")
        };
        let Err(RecoveryCorrelationDenial { unchanged, reason }) =
            recovery.select_release(RecoveryRelease::Delayed(Duration::from_secs(3)))
        else {
            panic!("exhausted timer sequence denies")
        };
        assert_eq!(reason, RecoveryDenialReason::RestartTimersExhausted);
        assert_eq!(unchanged.recoveries, CorrelationSequence::Next(number(2)));
        assert_eq!(unchanged.timers, CorrelationSequence::Exhausted);
    }
}

#[cfg(test)]
mod compile_contract {
    use std::time::Instant;

    use behavior::{CreationSequence, EstablishedActor, SettledItem};

    use crate::ChildStopped;
    use crate::proxy::PendingProxyInput;
    use crate::proxy::{ProxyOperation, StableProxy};
    use crate::supervisor::fixed::config::{MemberRole, RosterPosition};
    use crate::supervisor::fixed::member::{OnlineMember, OwnerTable, RosterOwner};
    use crate::supervisor::fixed::proxy::ProxyStartingMember;
    use crate::supervisor::fixed::recovery::{
        RecoveryChoice, SupervisorRecovery, WorkerPreparationRetirement,
    };
    use crate::supervisor::fixed::test_worker::{StartupEndpoint, StartupWorker};
    use crate::supervisor::fixed::{Recovery, RecoveryPolicy, Strategy};
    use crate::worker::StopKind;
    use crate::worker::WorkerSource;
    use crate::worker::{RestartLimit, RestartRelease};
    use crate::worker::{WorkerAttempt, WorkerSubmission};

    use super::{AcceptedWorkerStop, PeerConflict};

    struct TestSource;

    impl WorkerSource<&'static str, StartupWorker> for TestSource {
        type WorkerRejection = ();
        type SourceRejection = ();
    }

    #[expect(
        dead_code,
        reason = "compile-only proof that the exact stop owns its classification"
    )]
    fn accepted_stop_owns_one_terminal_cause<Role, Worker>(
        accepted: super::AcceptedWorkerStop<Role, Worker>,
    ) where
        Worker: behavior::Behavior,
        behavior::BehaviorAddr<Worker>: behavior::EndpointAddress,
        crate::proxy::StableProxy<Worker>:
            behavior::Behavior<Protocol = <Worker as behavior::Behavior>::Protocol>,
    {
        let super::AcceptedWorkerStop {
            owners: _,
            member: _,
        } = accepted;
    }

    #[test]
    fn conflict_detects_rejected_initial_proxy_and_begin_recovery_orders_trigger_before_equal_slot_peer()
     {
        let mut creations = CreationSequence::default();
        let c0 = creations.issue().expect("c0");
        let c1 = creations.issue().expect("c1");
        let c2 = creations.issue().expect("c2");

        let proxy0 = EstablishedActor::<StableProxy<StartupWorker>>::issued(StartupEndpoint(20));
        let (w_ok, op_ok) =
            ProxyOperation::<behavior::Here, _>::initial(c0, WorkerSubmission::new(StartupWorker));
        let pending_ok = PendingProxyInput::new(w_ok);
        drop(op_ok);
        let owner_ok = RosterOwner::<&str, StartupWorker>::starting(ProxyStartingMember::Initial {
            role: MemberRole::declared(RosterPosition::new(2), "gamma"),
            creation: c0,
            proxy: proxy0.clone(),
            pending: pending_ok,
            prepared: None,
        });
        assert!(
            owner_ok
                .conflict(Strategy::OneForAll, RosterPosition::new(1))
                .is_none()
        );

        let (w_rej, op_rej) = ProxyOperation::initial(c0, WorkerSubmission::new(StartupWorker));
        let mut pending_rej = PendingProxyInput::new(w_rej);
        let Ok(None) = pending_rej.admit(SettledItem::Unattempted(op_rej)) else {
            panic!("rejects");
        };
        let owner_rej =
            RosterOwner::<&str, StartupWorker>::starting(ProxyStartingMember::Initial {
                role: MemberRole::declared(RosterPosition::new(2), "gamma"),
                creation: c0,
                proxy: proxy0,
                pending: pending_rej,
                prepared: None,
            });
        assert!(matches!(
            owner_rej.conflict(Strategy::OneForAll, RosterPosition::new(1)),
            Some(PeerConflict::Unrecoverable)
        ));

        // Peer at position 1 alongside trigger at position 1 must partition after trigger (`<`, not `<=`),
        // so the first requested role in `PrepareWorkers` is the trigger ("trigger_role"), not "peer_role"!
        let peer_same_pos = RosterOwner::<&str, StartupWorker>::Online(OnlineMember {
            role: MemberRole::declared(RosterPosition::new(1), "peer_role"),
            creation: c2,
            proxy: EstablishedActor::<StableProxy<StartupWorker>>::issued(StartupEndpoint(22)),
            worker: WorkerAttempt::issued(c2),
        });
        let accepted = AcceptedWorkerStop::new(
            OwnerTable::from_vec(vec![peer_same_pos]),
            OnlineMember {
                role: MemberRole::declared(RosterPosition::new(1), "trigger_role"),
                creation: c1,
                proxy: EstablishedActor::<StableProxy<StartupWorker>>::issued(StartupEndpoint(21)),
                worker: WorkerAttempt::issued(c1),
            },
            ChildStopped::new(c1, Err(crate::Crash::Failed), Instant::now()),
        );
        let sup_rec: SupervisorRecovery<
            TestSource,
            WorkerPreparationRetirement<TestSource, &'static str, StartupWorker>,
        > = Recovery::permanent(
            TestSource,
            RecoveryPolicy {
                strategy: Strategy::OneForAll,
                limit: RestartLimit::DEFAULT,
                delay: RestartRelease::immediate(),
            },
        )
        .into();
        let RecoveryChoice::Prepare(prep) = sup_rec.choose(StopKind::Abnormal) else {
            panic!("expected Prepare");
        };
        let Ok((_rec, _roster, request)) = accepted.begin_recovery::<_, ()>(prep) else {
            panic!("begin_recovery succeeds");
        };
        let (_src, first_role, remaining_roles) = request.into_parts();
        assert_eq!(*first_role.role(), "trigger_role");
        assert_eq!(remaining_roles.len(), 1);
        assert_eq!(*remaining_roles[0].role(), "peer_role");
    }
}
