//! Fixed-supervisor recovery policy and affine worker-source ownership.

mod correlation;
mod stop;

use core::mem;
use std::collections::VecDeque;
use std::ops::ControlFlow;

use behavior::{
    ActionItemResult, Behavior, BehaviorAddr, ChildReport, CreationId, EndpointAddress,
    EstablishedRecipient, InterpreterFault, ItemSettlement, SettledItem,
};

use crate::templates::proxy::PendingProxyInput;
use crate::templates::roster::RoleName;
use crate::templates::worker::{
    PreparationTicket, StopKind, WorkerPreparationExpectation, WorkerPreparationOutcome,
    WorkerPreparationStarted,
};
use crate::worker::{PrepareWorkers, PreparedWorker, WorkerSource};
use crate::{
    ChildStopped, ProxyInputResult, ProxyOperation, ProxyOperationId, ReplacementOutcome,
    ScheduleAfter, ScheduleAfterRejection, StableProxy, TimerElapsed, WorkerAttempt,
};
use behavior::ChildInputReason;

use super::diagnostic::{RecoveryDenied, RestartScheduleFailure, WorkerPreparationFailure};
use super::member::{LiveProxy, OnlineMember, RosterOwner};
use super::protocol::{MemberStatus, UnavailablePhase};
use super::proxy::{
    FixedRoster, ProxyCustody, ProxyStartingMember, ProxyStoppingMember, RetiredProxyMember,
    start_prepared_workers,
};
use super::restart::{RecoveryDenialReason, RestartAdmission, RestartBudget, admit_restart};
use super::role::RosterPosition;
use super::shutdown::FixedShutdown;
use super::shutdown::{FixedProxyOwnership, FixedShutdownMember};
use super::{
    DeferredRecovery, EstablishedRoster, Recovery, RecoveryDecision, RecoveryPolicy, RestartLimit,
    RestartRelease, RosterPreparation, Strategy,
};
use correlation::{AcceptedRecoveryCorrelations, RecoveryCorrelations, RecoveryTimer};

use crate::templates::schedule::ScheduleKey;
pub(super) use correlation::RecoveryTicket;
pub(super) use stop::{
    AcceptedWorkerStop, EmptyMember, PeerConflict, ReadinessPublication, StoppedMember,
    WorkerStopDecision,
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
pub(super) enum WorkerPreparationRetirement<Source, Role, Worker, Plan>
where
    Source: WorkerSource<Role, Worker, Plan>,
    Role: Send + Sync,
    Worker: Behavior + Send,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    EstablishedRecipient<Worker::Protocol>: Send,
{
    Start(ActionItemResult<RosterPreparation<Source, Role, Worker, Plan>>),
    Returned(super::WorkerPreparation<Source, Role, Worker, Plan>),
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

pub(super) enum PreparationAcceptance<Role, Worker, Plan, Source>
where
    Source: WorkerSource<Role, Worker, Plan>,
    Worker: Behavior + Send,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    Prepared {
        owners: Vec<RosterOwner<Role, Worker, Plan>>,
        position: usize,
        prepared: PreparedRecovery<Role, Worker, Plan>,
        source: Source,
    },
    Failed(FailedPreparation<Role, Worker, Plan, Source>),
}

pub(super) enum InitialPreparation<Role, Worker, Plan, Source>
where
    Source: WorkerSource<Role, Worker, Plan>,
    Worker: Behavior + Send,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    Prepared {
        owners: Vec<RosterOwner<Role, Worker, Plan>>,
        prepared: Vec<PreparedWorker<RoleName<Role>, Worker, Plan>>,
        source: Source,
    },
    Failed(FailedPreparation<Role, Worker, Plan, Source>),
}

pub(super) struct FailedPreparation<Role, Worker, Plan, Source>
where
    Source: WorkerSource<Role, Worker, Plan>,
    Worker: Behavior + Send,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    owners: Vec<RosterOwner<Role, Worker, Plan>>,
    /// The stopped worker behind a recovery. Initial preparation has none, and
    /// neither has a recovery whose triggering proxy already stopped.
    trigger: Option<StoppedMember<Role, Worker, Plan>>,
    source: Source,
    diagnostic: WorkerPreparationFailure<
        Role,
        Worker,
        Plan,
        Source::WorkerRejection,
        Source::SourceRejection,
    >,
}

pub(super) struct UnrecoveredMember<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    proxy: ProxyStoppingMember<Role, Worker, Plan>,
    ownership: FixedProxyOwnership<Worker, Plan>,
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

#[cfg(test)]
mod tests {
    use core::num::NonZeroU64;
    use std::collections::VecDeque;

    use crate::templates::pool::worker::startup_pool_correlation::StartupWorker;
    use crate::worker::ImmediateStartup;

    use crate::templates::roster::RoleName;

    use super::{
        RecoveryBatch, RecoveryRosterOwner, RecoveryTicket, RestartReleaseState,
        WorkerSourceCustody,
    };

    struct Workshop;
    struct CompletePreparationReturn;

    #[test]
    fn an_admitted_recovery_retires_with_its_last_participant() {
        let mut recovery =
            RecoveryRosterOwner::<&str, StartupWorker, ImmediateStartup>::Admitted(RecoveryBatch {
                ticket: RecoveryTicket(NonZeroU64::MIN),
                trigger: RoleName::new("gateway"),
                release: RestartReleaseState::Ready,
                members: VecDeque::new(),
            });
        let mut returned = Vec::new();
        let retained = recovery.return_failed_startups(&mut returned);
        assert!(!retained);
        assert_eq!(returned.len(), 0);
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
        fn recovery_ownership_is_current<Role, Worker, Plan>(
            owner: super::RecoveryRosterOwner<Role, Worker, Plan>,
        ) where
            Worker: behavior::Behavior,
            Plan: crate::StartupPlan,
            behavior::BehaviorAddr<Worker>: behavior::EndpointAddress,
            crate::StableProxy<Worker, Plan>: behavior::Behavior<Protocol = Worker::Protocol>,
        {
            match owner {
                super::RecoveryRosterOwner::Preparing(_)
                | super::RecoveryRosterOwner::Admitted(_) => {}
            }
        }
    };
}

impl<Role, Worker, Plan> FixedRoster<Role, Worker, Plan>
where
    Worker: Behavior + Send,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn accept_preparation_start<Source>(
        self,
        input: ActionItemResult<RosterPreparation<Source, Role, Worker, Plan>>,
    ) -> Result<
        ControlFlow<FailedPreparation<Role, Worker, Plan, Source>, Self>,
        (
            Self,
            ActionItemResult<RosterPreparation<Source, Role, Worker, Plan>>,
        ),
    >
    where
        Source: WorkerSource<Role, Worker, Plan>,
        Role: Send + Sync,
        EstablishedRecipient<Worker::Protocol>: Send,
    {
        let mut owners = match self {
            Self::Operating(owners) => owners,
            Self::PreparingInitialWorkers { expected, owners }
                if expected.accepts_issued(&input) =>
            {
                return match input {
                    SettledItem::Attempted(ItemSettlement::Accepted(started)) => {
                        match expected.accept_start(&started) {
                            Ok(expected) => {
                                Ok(ControlFlow::Continue(Self::PreparingInitialWorkers {
                                    expected,
                                    owners,
                                }))
                            }
                            Err(expected) => Err((
                                Self::PreparingInitialWorkers { expected, owners },
                                SettledItem::Attempted(ItemSettlement::Accepted(started)),
                            )),
                        }
                    }
                    SettledItem::Attempted(ItemSettlement::Corrupt { item, fault }) => {
                        Ok(ControlFlow::Break(FailedPreparation::unstarted(
                            owners,
                            None,
                            None,
                            item,
                            Some(fault),
                        )))
                    }
                    SettledItem::Unattempted(item) => Ok(ControlFlow::Break(
                        FailedPreparation::unstarted(owners, None, None, item, None),
                    )),
                    SettledItem::Attempted(ItemSettlement::Rejected { reason, .. }) => {
                        match reason {}
                    }
                    SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
                        match prerequisite {}
                    }
                };
            }
            roster => return Err((roster, input)),
        };
        let Some(position) = owners.iter().position(|owner| {
            matches!(
                owner,
                RosterOwner::Recovery(RecoveryRosterOwner::Preparing(recovery))
                    if recovery.accepts_start(&input)
            )
        }) else {
            return Err((Self::Operating(owners), input));
        };
        let owner = owners.remove(position);
        let RosterOwner::Recovery(RecoveryRosterOwner::Preparing(recovery)) = owner else {
            owners.insert(position, owner);
            return Err((Self::Operating(owners), input));
        };
        match input {
            SettledItem::Attempted(ItemSettlement::Accepted(started)) => {
                match recovery.accept_start(started) {
                    Ok(recovery) => {
                        owners.insert(
                            position,
                            RosterOwner::Recovery(RecoveryRosterOwner::Preparing(recovery)),
                        );
                        Ok(ControlFlow::Continue(Self::Operating(owners)))
                    }
                    Err((recovery, started)) => {
                        owners.insert(
                            position,
                            RosterOwner::Recovery(RecoveryRosterOwner::Preparing(recovery)),
                        );
                        Err((
                            Self::Operating(owners),
                            SettledItem::Attempted(ItemSettlement::Accepted(started)),
                        ))
                    }
                }
            }
            SettledItem::Attempted(ItemSettlement::Corrupt { item, fault }) => {
                let (restored_peers, trigger_role, stopped_trigger) =
                    recovery.restore_peers_after_preparation_failure();
                owners.extend(restored_peers);
                Ok(ControlFlow::Break(FailedPreparation::unstarted(
                    owners,
                    Some(trigger_role),
                    stopped_trigger,
                    item,
                    Some(fault),
                )))
            }
            SettledItem::Unattempted(item) => {
                let (restored_peers, trigger_role, stopped_trigger) =
                    recovery.restore_peers_after_preparation_failure();
                owners.extend(restored_peers);
                Ok(ControlFlow::Break(FailedPreparation::unstarted(
                    owners,
                    Some(trigger_role),
                    stopped_trigger,
                    item,
                    None,
                )))
            }
            SettledItem::Attempted(ItemSettlement::Rejected { reason, .. }) => match reason {},
            SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
                match prerequisite {}
            }
        }
    }

    pub(super) fn accept_preparation_return<Source>(
        self,
        returned: super::WorkerPreparation<Source, Role, Worker, Plan>,
    ) -> Result<
        PreparationAcceptance<Role, Worker, Plan, Source>,
        (Self, super::WorkerPreparation<Source, Role, Worker, Plan>),
    >
    where
        Source: WorkerSource<Role, Worker, Plan>,
        Role: Send + Sync,
    {
        let Self::Operating(mut owners) = self else {
            return Err((self, returned));
        };
        // The one affine source admits at most one preparing recovery, which
        // checks the exact return itself.
        let Some(position) = owners.iter().position(|owner| {
            matches!(
                owner,
                RosterOwner::Recovery(RecoveryRosterOwner::Preparing(_))
            )
        }) else {
            return Err((Self::Operating(owners), returned));
        };
        let owner = owners.remove(position);
        let RosterOwner::Recovery(RecoveryRosterOwner::Preparing(recovery)) = owner else {
            owners.insert(position, owner);
            return Err((Self::Operating(owners), returned));
        };
        match recovery.accept(returned) {
            RecoveryPreparationDecision::Prepared { recovery, source } => {
                Ok(PreparationAcceptance::Prepared {
                    owners,
                    position,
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
                owners.insert(
                    position,
                    RosterOwner::Recovery(RecoveryRosterOwner::Preparing(recovery)),
                );
                Err((Self::Operating(owners), preparation))
            }
        }
    }
}

/// Join the first complete source return with its dormant roster.
pub(super) fn accept_initial_preparation<Source, Role, Worker, Plan>(
    owners: Vec<RosterOwner<Role, Worker, Plan>>,
    returned: super::WorkerPreparation<Source, Role, Worker, Plan>,
) -> InitialPreparation<Role, Worker, Plan, Source>
where
    Source: WorkerSource<Role, Worker, Plan>,
    Worker: Behavior + Send,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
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
            WorkerPreparationFailure::worker_rejected(
                failed_role.clone(),
                prepared,
                failed_role,
                reason,
                remaining,
            ),
        ),
        WorkerPreparationOutcome::SourceRejected {
            source,
            failed_role,
            reason,
            remaining,
        } => (
            source,
            WorkerPreparationFailure::source_rejected(
                failed_role.clone(),
                reason,
                selected_roles(failed_role, remaining),
            ),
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

impl<Role, Worker, Plan, Source> FailedPreparation<Role, Worker, Plan, Source>
where
    Source: WorkerSource<Role, Worker, Plan>,
    Worker: Behavior + Send,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    fn unstarted(
        owners: Vec<RosterOwner<Role, Worker, Plan>>,
        trigger_role: Option<RoleName<Role>>,
        trigger: Option<StoppedMember<Role, Worker, Plan>>,
        request: RosterPreparation<Source, Role, Worker, Plan>,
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
        Vec<RosterOwner<Role, Worker, Plan>>,
        Source,
        WorkerPreparationFailure<
            Role,
            Worker,
            Plan,
            Source::WorkerRejection,
            Source::SourceRejection,
        >,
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
        FixedRoster<Role, Worker, Plan>,
        Source,
        WorkerPreparationFailure<
            Role,
            Worker,
            Plan,
            Source::WorkerRejection,
            Source::SourceRejection,
        >,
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
        FixedShutdown<Role, Worker, Plan>,
        Source,
        WorkerPreparationFailure<
            Role,
            Worker,
            Plan,
            Source::WorkerRejection,
            Source::SourceRejection,
        >,
        Vec<ProxyOperation<behavior::Here, Worker, Plan>>,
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
        FixedRoster<Role, Worker, Plan>,
        Source,
        WorkerPreparationFailure<
            Role,
            Worker,
            Plan,
            Source::WorkerRejection,
            Source::SourceRejection,
        >,
        Vec<ProxyOperation<behavior::Here, Worker, Plan>>,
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

impl<Role, Worker, Plan> UnrecoveredMember<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn role(&self) -> &Role {
        self.proxy.role()
    }

    pub(super) fn live_proxy_role(&self, child: CreationId) -> Option<RoleName<Role>> {
        self.proxy.live_proxy_role(child)
    }

    pub(super) fn position(&self) -> RosterPosition {
        self.proxy.position()
    }

    fn begin(
        member: StoppedMember<Role, Worker, Plan>,
    ) -> (Self, ProxyOperation<behavior::Here, Worker, Plan>) {
        let StoppedMember {
            role,
            creation,
            proxy,
            worker,
            readiness,
            stopped,
        } = member;
        let (proxy, operation) = ProxyStoppingMember::begin(role, creation, proxy);
        (
            Self {
                proxy,
                ownership: FixedProxyOwnership::WorkerStopped {
                    worker,
                    readiness,
                    stopped: Some(stopped),
                    prepared: None,
                },
            },
            operation,
        )
    }

    pub(super) fn begin_replacement_failure(
        role: super::role::MemberRole<Role>,
        creation: CreationId,
        proxy: behavior::EstablishedActor<StableProxy<Worker, Plan>>,
        worker: WorkerAttempt,
        readiness: Plan::Ready,
        stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
    ) -> (Self, ProxyOperation<behavior::Here, Worker, Plan>) {
        let ownership = match stopped {
            Some(stopped) => FixedProxyOwnership::WorkerStopped {
                worker,
                readiness,
                stopped: Some(stopped),
                prepared: None,
            },
            None => FixedProxyOwnership::Ready {
                worker,
                readiness,
                prepared: None,
            },
        };
        let (proxy, operation) = ProxyStoppingMember::begin(role, creation, proxy);
        (Self { proxy, ownership }, operation)
    }

    pub(super) fn begin_after_worker_stop_transfer(
        role: super::role::MemberRole<Role>,
        creation: CreationId,
        proxy: behavior::EstablishedActor<StableProxy<Worker, Plan>>,
    ) -> (Self, ProxyOperation<behavior::Here, Worker, Plan>) {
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
        settlement: ProxyInputResult<behavior::Here, Worker, Plan>,
    ) -> Result<
        ControlFlow<RetiredProxyMember<Role, Worker, Plan>, Self>,
        (Self, ProxyInputResult<behavior::Here, Worker, Plan>),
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
        ControlFlow<RetiredProxyMember<Role, Worker, Plan>, Self>,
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

    pub(super) fn into_shutdown(self) -> FixedShutdownMember<Role, Worker, Plan> {
        FixedShutdownMember::Proxy {
            proxy: ControlFlow::Continue(self.proxy),
            ownership: self.ownership,
        }
    }
}

impl<Role, Worker, Plan> EmptyMember<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn into_custody(
        self,
        prepared: Option<crate::WorkerSubmission<Worker, Plan>>,
    ) -> ProxyCustody<Role, Worker, Plan> {
        ProxyCustody {
            role: self.role,
            creation: self.creation,
            proxy: self.proxy,
            ownership: FixedProxyOwnership::WorkerStopped {
                worker: self.worker,
                readiness: self.readiness,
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
    pub(super) const fn strategy(&self) -> Strategy {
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

    pub(super) fn begin<Role, Worker, Plan, PreparationReturn>(
        self,
        first: RoleName<Role>,
        remaining: Vec<RoleName<Role>>,
        established: EstablishedRoster<Role, Worker::Protocol>,
    ) -> (
        SupervisorRecovery<Source, PreparationReturn>,
        PreparationTicket,
        RosterPreparation<Source, Role, Worker, Plan>,
    )
    where
        Source: WorkerSource<Role, Worker, Plan>,
        Worker: Behavior + Send,
        Plan: super::StartupPlan,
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

pub(super) enum RecoveryParticipant<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    Stopped(StoppedMember<Role, Worker, Plan>),
    Initial {
        role: super::role::MemberRole<Role>,
        creation: CreationId,
        proxy: behavior::EstablishedActor<StableProxy<Worker, Plan>>,
        pending: PendingProxyInput<Worker, Plan>,
    },
    Online(OnlineMember<Role, Worker, Plan>),
}

pub(super) struct PreparedParticipant<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) member: RecoveryParticipant<Role, Worker, Plan>,
    pub(super) submission: crate::WorkerSubmission<Worker, Plan>,
}

impl<Role, Worker, Plan> RecoveryParticipant<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    fn proxy(&self) -> LiveProxy<'_, Role, Worker, Plan> {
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

    pub(super) fn select(
        owner: RosterOwner<Role, Worker, Plan>,
    ) -> Result<Self, RosterOwner<Role, Worker, Plan>> {
        match owner {
            RosterOwner::Starting(ProxyStartingMember::Initial {
                role,
                creation,
                proxy,
                pending,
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
        report: ChildReport<crate::ProxyOutcome<Worker, Plan>>,
    ) -> Result<Self, (Self, ChildReport<crate::ProxyOutcome<Worker, Plan>>)> {
        match (self, report.report) {
            (
                Self::Online(OnlineMember {
                    role,
                    creation,
                    proxy,
                    worker,
                    readiness,
                }),
                crate::ProxyOutcome::WorkerStopped {
                    worker: reported,
                    stopped,
                },
            ) if creation == report.child && worker == reported => {
                Ok(Self::Stopped(StoppedMember {
                    role,
                    creation,
                    proxy,
                    worker,
                    readiness,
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
            Some((worker, readiness, Some(stopped))) => Self::Stopped(StoppedMember {
                role,
                creation,
                proxy,
                worker,
                readiness,
                stopped,
            }),
            Some((worker, readiness, None)) => Self::Online(OnlineMember {
                role,
                creation,
                proxy,
                worker,
                readiness,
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
        prepared: Option<crate::WorkerSubmission<Worker, Plan>>,
    ) -> ProxyCustody<Role, Worker, Plan> {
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
    pub(super) fn release(self) -> RosterOwner<Role, Worker, Plan> {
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
            }),
            Self::Online(member) => RosterOwner::Online(member),
        }
    }

    fn prepared(
        self,
        submission: crate::WorkerSubmission<Worker, Plan>,
    ) -> PreparedParticipant<Role, Worker, Plan> {
        PreparedParticipant {
            member: self,
            submission,
        }
    }
}

pub(super) struct PreparingRecovery<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    expected: WorkerPreparationExpectation,
    before_trigger: Vec<RecoveryParticipant<Role, Worker, Plan>>,
    trigger_role: RoleName<Role>,
    /// Absent once the triggering role lost its proxy.
    trigger: Option<StoppedMember<Role, Worker, Plan>>,
    after_trigger: Vec<RecoveryParticipant<Role, Worker, Plan>>,
}

pub(super) struct PreparedRecovery<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    before_trigger: Vec<PreparedParticipant<Role, Worker, Plan>>,
    trigger: StoppedMember<Role, Worker, Plan>,
    trigger_submission: crate::WorkerSubmission<Worker, Plan>,
    after_trigger: Vec<PreparedParticipant<Role, Worker, Plan>>,
}

pub(super) struct RecoveryFailure<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    owners: Vec<RosterOwner<Role, Worker, Plan>>,
    replacements: UnissuedReplacements<Role, Worker, Plan>,
}

pub(super) struct UnissuedReplacements<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) peers: Vec<PreparedParticipant<Role, Worker, Plan>>,
    /// Absent when the triggering role already lost its proxy.
    pub(super) trigger: Option<ProxyCustody<Role, Worker, Plan>>,
}

pub(super) enum RestartReleaseState {
    Ready,
    Scheduling { timer: ScheduleKey },
    Waiting { timer: ScheduleKey },
}

pub(super) enum RecoveryMember<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    Waiting {
        member: RecoveryParticipant<Role, Worker, Plan>,
        submission: crate::WorkerSubmission<Worker, Plan>,
    },
    Replacing {
        role: super::role::MemberRole<Role>,
        creation: CreationId,
        proxy: behavior::EstablishedActor<StableProxy<Worker, Plan>>,
        replacement: WorkerReplacement<Worker, Plan>,
    },
}

pub(super) struct WorkerReplacement<Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) previous: WorkerAttempt,
    pub(super) readiness: Plan::Ready,
    pub(super) stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
    pub(super) response: ReplacementResponse<Worker, Plan>,
}

pub(super) enum ReplacementResponse<Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    InputPending(crate::templates::proxy::ProxyOperationWitness),
    EarlyOutcome {
        witness: crate::templates::proxy::ProxyOperationWitness,
        outcome: ReplacementOutcome<Worker, Plan>,
    },
    OutcomePending(ProxyOperationId),
    OutcomeReturned(ReplacementOutcome<Worker, Plan>),
    InputRejected {
        operation: ProxyOperation<behavior::Here, Worker, Plan>,
        reason: ChildInputReason,
    },
}

pub(super) enum ReplacementCompletion<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    Restarted {
        role: super::role::MemberRole<Role>,
        creation: CreationId,
        proxy: behavior::EstablishedActor<StableProxy<Worker, Plan>>,
        previous_readiness: Plan::Ready,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
        worker: WorkerAttempt,
        readiness: Plan::Ready,
        recovery: RecoveryTicket,
    },
    InputRejected {
        role: super::role::MemberRole<Role>,
        creation: CreationId,
        proxy: behavior::EstablishedActor<StableProxy<Worker, Plan>>,
        previous: WorkerAttempt,
        previous_readiness: Plan::Ready,
        stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
        operation: ProxyOperation<behavior::Here, Worker, Plan>,
        reason: ChildInputReason,
        recovery: RecoveryTicket,
    },
    ProxyFailed {
        role: super::role::MemberRole<Role>,
        creation: CreationId,
        proxy: behavior::EstablishedActor<StableProxy<Worker, Plan>>,
        previous: WorkerAttempt,
        previous_readiness: Plan::Ready,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
        outcome: ReplacementOutcome<Worker, Plan>,
        recovery: RecoveryTicket,
    },
}

pub(super) struct RecoveryBatch<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) ticket: RecoveryTicket,
    pub(super) trigger: RoleName<Role>,
    pub(super) release: RestartReleaseState,
    pub(super) members: VecDeque<RecoveryMember<Role, Worker, Plan>>,
}

enum RecoveryScheduleAdmission<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    Waiting(RecoveryBatch<Role, Worker, Plan>),
    Rejected {
        trigger: RoleName<Role>,
        replacements: UnissuedReplacements<Role, Worker, Plan>,
        request: ScheduleAfter,
        reason: ScheduleAfterRejection,
    },
    Unrelated {
        recovery: RecoveryBatch<Role, Worker, Plan>,
        input: ActionItemResult<ScheduleAfter>,
    },
}

pub(super) enum RestartScheduleAdmission<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    Waiting(FixedRoster<Role, Worker, Plan>),
    Rejected(RejectedRestartSchedule<Role, Worker, Plan>),
    Unrelated {
        roster: FixedRoster<Role, Worker, Plan>,
        input: ActionItemResult<ScheduleAfter>,
    },
}

pub(super) struct RejectedRestartSchedule<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    failed: RecoveryFailure<Role, Worker, Plan>,
    trigger: RoleName<Role>,
    request: ScheduleAfter,
    reason: ScheduleAfterRejection,
}

pub(super) enum PreparedRecoveryDecision<Role, Worker, Plan, Source, PreparationReturn>
where
    Source: WorkerSource<Role, Worker, Plan>,
    Worker: Behavior + Send,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    Admitted {
        roster: FixedRoster<Role, Worker, Plan>,
        recovery: SupervisorRecovery<Source, PreparationReturn>,
        schedule: Option<ScheduleAfter>,
    },
    Denied {
        failed: RecoveryFailure<Role, Worker, Plan>,
        recovery: SupervisorRecovery<Source, PreparationReturn>,
        diagnostic: RecoveryDenied<Role, Worker>,
    },
}

pub(super) enum RecoveryRosterOwner<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    Preparing(PreparingRecovery<Role, Worker, Plan>),
    Admitted(RecoveryBatch<Role, Worker, Plan>),
}

impl<Role, Worker, Plan> PreparedParticipant<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    fn admit(self) -> RecoveryMember<Role, Worker, Plan> {
        RecoveryMember::Waiting {
            member: self.member,
            submission: self.submission,
        }
    }

    fn cancel(self) -> RosterOwner<Role, Worker, Plan> {
        let Self {
            member,
            submission: _,
        } = self;
        member.release()
    }
}

impl<Role, Worker, Plan> RecoveryFailure<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn terminate(self) -> FixedRoster<Role, Worker, Plan> {
        FixedRoster::Terminating {
            owners: self.owners,
            unissued: Some(self.replacements),
        }
    }

    pub(super) fn stop_supervisor(
        self,
        actor_drain: super::ActorDrainPolicy,
    ) -> (
        FixedShutdown<Role, Worker, Plan>,
        Vec<ProxyOperation<behavior::Here, Worker, Plan>>,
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
        FixedRoster<Role, Worker, Plan>,
        Option<ProxyOperation<behavior::Here, Worker, Plan>>,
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

impl<Role, Worker, Plan> RejectedRestartSchedule<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn into_parts(
        self,
    ) -> (
        RecoveryFailure<Role, Worker, Plan>,
        RestartScheduleFailure<Role>,
    ) {
        (
            self.failed,
            RestartScheduleFailure::new(self.trigger, self.request, self.reason),
        )
    }
}

impl<Role, Worker, Plan> PreparedRecovery<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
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

    fn admit(
        self,
        ticket: RecoveryTicket,
        timer: RecoveryTimer,
    ) -> RecoveryBatch<Role, Worker, Plan> {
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

impl<Role, Worker, Plan> RecoveryMember<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    fn proxy(&self) -> LiveProxy<'_, Role, Worker, Plan> {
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
            Self::Waiting {
                member: RecoveryParticipant::Initial { pending, .. },
                ..
            } if pending.rejected() => Some(PeerConflict::Unrecoverable),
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

    fn authorize(self) -> (Self, Option<ProxyOperation<behavior::Here, Worker, Plan>>) {
        let Self::Waiting { member, submission } = self else {
            return (self, None);
        };
        match member.with_predecessor() {
            RecoveryParticipant::Stopped(StoppedMember {
                role,
                creation,
                proxy,
                worker,
                readiness,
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
                            readiness,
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
                readiness,
            }) => {
                let (witness, operation) = ProxyOperation::replacement(creation, submission);
                (
                    Self::Replacing {
                        role,
                        creation,
                        proxy,
                        replacement: WorkerReplacement {
                            previous: worker,
                            readiness,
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

    pub(super) fn into_custody(self) -> ProxyCustody<Role, Worker, Plan> {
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

    fn into_prepared(self) -> Result<PreparedParticipant<Role, Worker, Plan>, Self> {
        match self {
            Self::Waiting { member, submission } => Ok(PreparedParticipant { member, submission }),
            member => Err(member),
        }
    }

    fn accept_replacement_operation(
        self,
        recovery: RecoveryTicket,
        settlement: ProxyInputResult<behavior::Here, Worker, Plan>,
    ) -> Result<
        ControlFlow<ReplacementCompletion<Role, Worker, Plan>, Self>,
        (Self, ProxyInputResult<behavior::Here, Worker, Plan>),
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
        report: ChildReport<crate::ProxyOutcome<Worker, Plan>>,
    ) -> Result<
        ControlFlow<ReplacementCompletion<Role, Worker, Plan>, Self>,
        (Self, ChildReport<crate::ProxyOutcome<Worker, Plan>>),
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
                crate::ProxyOutcome::Replacement { outcome },
            ) if creation == report.child => match replacement.accept_outcome(outcome) {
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
                        crate::ProxyOutcome::Replacement { outcome },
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
                crate::ProxyOutcome::WorkerStopped { worker, stopped },
            ) if creation == report.child => {
                match replacement.accept_worker_stop(worker, stopped) {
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
                            crate::ProxyOutcome::WorkerStopped { worker, stopped },
                            report.at,
                        ),
                    )),
                }
            }
            (member, outcome) => Err((member, ChildReport::new(report.child, outcome, report.at))),
        }
    }

    fn replacement_progress(
        role: super::role::MemberRole<Role>,
        creation: CreationId,
        proxy: behavior::EstablishedActor<StableProxy<Worker, Plan>>,
        replacement: WorkerReplacement<Worker, Plan>,
        recovery: RecoveryTicket,
    ) -> ControlFlow<ReplacementCompletion<Role, Worker, Plan>, Self> {
        let WorkerReplacement {
            previous,
            readiness: previous_readiness,
            stopped,
            response,
        } = replacement;
        match (stopped, response) {
            (
                Some(stopped),
                ReplacementResponse::OutcomeReturned(ReplacementOutcome::Resolved {
                    result:
                        crate::WorkerStartResult::Ready {
                            attempt: worker,
                            readiness,
                        },
                    ..
                }),
            ) => ControlFlow::Break(ReplacementCompletion::Restarted {
                role,
                creation,
                proxy,
                previous_readiness,
                stopped,
                worker,
                readiness,
                recovery,
            }),
            (Some(stopped), ReplacementResponse::OutcomeReturned(outcome)) => {
                ControlFlow::Break(ReplacementCompletion::ProxyFailed {
                    role,
                    creation,
                    proxy,
                    previous,
                    previous_readiness,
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
                    previous_readiness,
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
                    readiness: previous_readiness,
                    stopped,
                    response,
                },
            }),
        }
    }
}

impl<Worker, Plan> WorkerReplacement<Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn accept_operation(
        self,
        settlement: ProxyInputResult<behavior::Here, Worker, Plan>,
    ) -> Result<Self, (Self, ProxyInputResult<behavior::Here, Worker, Plan>)> {
        let Self {
            previous,
            readiness,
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
                        readiness,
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
                            readiness,
                            stopped,
                            response: next_response,
                        })
                    }
                    Err((witness, receipt)) => Err((
                        Self {
                            previous,
                            readiness,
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
                        readiness,
                        stopped,
                        response: next_response,
                    })
                }
                Err((witness, operation, reason)) => Err((
                    Self {
                        previous,
                        readiness,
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
                    readiness,
                    stopped,
                    response: restore(witness, early_outcome),
                },
                settlement,
            )),
        }
    }

    pub(super) fn accept_outcome(
        self,
        outcome: ReplacementOutcome<Worker, Plan>,
    ) -> Result<Self, (Self, ReplacementOutcome<Worker, Plan>)> {
        let Self {
            previous,
            readiness,
            stopped,
            response,
        } = self;
        let matches_previous = matches!(
            &outcome,
            ReplacementOutcome::WorkerAttemptsExhausted { replaces, .. }
                | ReplacementOutcome::CancelledBeforeBirth { replaces, .. }
                | ReplacementOutcome::RetainedByProxy { replaces, .. }
                | ReplacementOutcome::Resolved { replaces, .. }
                if replaces == &previous
        );
        match response {
            ReplacementResponse::OutcomePending(operation) if matches_previous => {
                drop(operation);
                Ok(Self {
                    previous,
                    readiness,
                    stopped,
                    response: ReplacementResponse::OutcomeReturned(outcome),
                })
            }
            ReplacementResponse::InputPending(witness) if matches_previous => Ok(Self {
                previous,
                readiness,
                stopped,
                response: ReplacementResponse::EarlyOutcome { witness, outcome },
            }),
            other => Err((
                Self {
                    previous,
                    readiness,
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
            readiness,
            stopped,
            response,
        } = self;
        match stopped {
            None if worker == previous => Ok(Self {
                previous,
                readiness,
                stopped: Some(stopped_worker),
                response,
            }),
            stopped => Err((
                Self {
                    previous,
                    readiness,
                    stopped,
                    response,
                },
                worker,
                stopped_worker,
            )),
        }
    }
}

fn into_prepared_members<Role, Worker, Plan>(
    mut members: VecDeque<RecoveryMember<Role, Worker, Plan>>,
) -> Result<
    Vec<PreparedParticipant<Role, Worker, Plan>>,
    VecDeque<RecoveryMember<Role, Worker, Plan>>,
>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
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

fn authorize_recovery_sequence<Role, Worker, Plan>(
    mut members: VecDeque<RecoveryMember<Role, Worker, Plan>>,
) -> (
    VecDeque<RecoveryMember<Role, Worker, Plan>>,
    Option<ProxyOperation<behavior::Here, Worker, Plan>>,
)
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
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

impl<Role, Worker, Plan> RecoveryBatch<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    fn authorization_count(&self) -> usize {
        self.members
            .iter()
            .map(RecoveryMember::authorization_count)
            .sum()
    }

    /// A restart timer outlives its last participant until Bombay settles it.
    pub(super) fn is_finished(&self) -> bool {
        self.members.is_empty() && matches!(self.release, RestartReleaseState::Ready)
    }

    /// Why a selected participant cannot join a wider recovery.
    pub(super) fn conflict(
        &self,
        strategy: Strategy,
        trigger: RosterPosition,
    ) -> Option<PeerConflict> {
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
    pub(super) fn take_unissued(
        &mut self,
        strategy: Strategy,
        trigger: RosterPosition,
    ) -> Vec<RecoveryParticipant<Role, Worker, Plan>> {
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

    fn authorize(self) -> (Self, Option<ProxyOperation<behavior::Here, Worker, Plan>>) {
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
        settlement: ProxyInputResult<behavior::Here, Worker, Plan>,
    ) -> Result<
        ControlFlow<(Self, ReplacementCompletion<Role, Worker, Plan>), Self>,
        (Self, ProxyInputResult<behavior::Here, Worker, Plan>),
    > {
        let Self {
            ticket,
            trigger,
            release,
            mut members,
        } = self;
        let mut examined = VecDeque::new();
        let mut settlement = settlement;
        while let Some(member) = members.pop_front() {
            match member.accept_replacement_operation(ticket, settlement) {
                Ok(ControlFlow::Continue(member)) => {
                    examined.push_back(member);
                    examined.append(&mut members);
                    return Ok(ControlFlow::Continue(Self {
                        ticket,
                        trigger,
                        release,
                        members: examined,
                    }));
                }
                Ok(ControlFlow::Break(completed)) => {
                    examined.append(&mut members);
                    return Ok(ControlFlow::Break((
                        Self {
                            ticket,
                            trigger,
                            release,
                            members: examined,
                        },
                        completed,
                    )));
                }
                Err((member, returned)) => {
                    examined.push_back(member);
                    settlement = returned;
                }
            }
        }
        Err((
            Self {
                ticket,
                trigger,
                release,
                members: examined,
            },
            settlement,
        ))
    }

    fn accept_recovery_report(
        self,
        report: ChildReport<crate::ProxyOutcome<Worker, Plan>>,
    ) -> Result<
        ControlFlow<(Self, ReplacementCompletion<Role, Worker, Plan>), Self>,
        (Self, ChildReport<crate::ProxyOutcome<Worker, Plan>>),
    > {
        let Self {
            ticket,
            trigger,
            release,
            mut members,
        } = self;
        let mut examined = VecDeque::new();
        let mut report = report;
        while let Some(member) = members.pop_front() {
            match member.accept_recovery_report(ticket, report) {
                Ok(ControlFlow::Continue(member)) => {
                    examined.push_back(member);
                    examined.append(&mut members);
                    return Ok(ControlFlow::Continue(Self {
                        ticket,
                        trigger,
                        release,
                        members: examined,
                    }));
                }
                Ok(ControlFlow::Break(completed)) => {
                    examined.append(&mut members);
                    return Ok(ControlFlow::Break((
                        Self {
                            ticket,
                            trigger,
                            release,
                            members: examined,
                        },
                        completed,
                    )));
                }
                Err((member, returned)) => {
                    examined.push_back(member);
                    report = returned;
                }
            }
        }
        Err((
            Self {
                ticket,
                trigger,
                release,
                members: examined,
            },
            report,
        ))
    }

    fn accept_schedule(
        self,
        input: ActionItemResult<ScheduleAfter>,
    ) -> RecoveryScheduleAdmission<Role, Worker, Plan> {
        let Self {
            ticket,
            trigger,
            release,
            members,
        } = self;
        match (release, input) {
            // Without participants, an unarmed timer leaves nothing to recover.
            (
                RestartReleaseState::Scheduling { timer },
                SettledItem::Attempted(
                    ItemSettlement::Rejected { item, .. } | ItemSettlement::Corrupt { item, .. },
                )
                | SettledItem::Unattempted(item),
            ) if members.is_empty() && timer == ScheduleKey::new(item.id, item.generation) => {
                RecoveryScheduleAdmission::Waiting(Self {
                    ticket,
                    trigger,
                    release: RestartReleaseState::Ready,
                    members,
                })
            }
            (
                RestartReleaseState::Scheduling { timer },
                SettledItem::Attempted(ItemSettlement::Accepted(scheduled)),
            ) if timer.id == scheduled.id && timer.generation == scheduled.generation => {
                RecoveryScheduleAdmission::Waiting(Self {
                    ticket,
                    trigger,
                    release: RestartReleaseState::Waiting { timer },
                    members,
                })
            }
            (
                release @ RestartReleaseState::Scheduling { timer },
                SettledItem::Attempted(ItemSettlement::Rejected { item, reason }),
            ) if timer.id == item.id && timer.generation == item.generation => {
                let mut peers = match into_prepared_members(members) {
                    Ok(peers) => peers,
                    Err(members) => {
                        return RecoveryScheduleAdmission::Unrelated {
                            recovery: Self {
                                ticket,
                                trigger,
                                release,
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
                    .iter()
                    .position(|peer| peer.member.name().names_same_role(&trigger));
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
            (release, input) => RecoveryScheduleAdmission::Unrelated {
                recovery: Self {
                    ticket,
                    trigger,
                    release,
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
            RestartReleaseState::Waiting { timer }
                if timer.id == elapsed.id && timer.generation == elapsed.generation =>
            {
                Ok(Self {
                    ticket,
                    trigger,
                    release: RestartReleaseState::Ready,
                    members,
                })
            }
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

impl<Role, Worker, Plan> RecoveryRosterOwner<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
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

    pub(super) fn live_proxies(&self) -> Vec<LiveProxy<'_, Role, Worker, Plan>> {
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

    pub(super) fn authorize(self) -> (Self, Option<ProxyOperation<behavior::Here, Worker, Plan>>) {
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
    ) -> Option<ProxyCustody<Role, Worker, Plan>> {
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
        returned: &mut Vec<RosterOwner<Role, Worker, Plan>>,
    ) -> bool {
        let Self::Admitted(recovery) = self else {
            return true;
        };
        for member in core::mem::take(&mut recovery.members) {
            match member {
                RecoveryMember::Waiting { member, .. } if matches!(&member, RecoveryParticipant::Initial { pending, .. } if pending.failed()) =>
                {
                    returned.push(member.release());
                }
                member => recovery.members.push_back(member),
            }
        }
        !recovery.is_finished()
    }

    fn initial_participants(
        &mut self,
    ) -> impl Iterator<Item = &mut RecoveryParticipant<Role, Worker, Plan>> {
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
    ) -> Option<&mut PendingProxyInput<Worker, Plan>> {
        self.initial_participants().find_map(|member| match member {
            RecoveryParticipant::Initial {
                creation, pending, ..
            } if *creation == child => Some(pending),
            _ => None,
        })
    }

    pub(super) fn accept_initial_operation(
        &mut self,
        mut settlement: ProxyInputResult<behavior::Here, Worker, Plan>,
    ) -> Result<(), ProxyInputResult<behavior::Here, Worker, Plan>> {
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

impl<Role, Worker, Plan> FixedRoster<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn accept_replacement_operation(
        self,
        settlement: ProxyInputResult<behavior::Here, Worker, Plan>,
    ) -> Result<
        ControlFlow<
            (
                Vec<RosterOwner<Role, Worker, Plan>>,
                ReplacementCompletion<Role, Worker, Plan>,
            ),
            Self,
        >,
        (Self, ProxyInputResult<behavior::Here, Worker, Plan>),
    > {
        let Self::Operating(mut owners) = self else {
            return Err((self, settlement));
        };
        let mut settlement = settlement;
        for declaration in 0..owners.len() {
            let owner = owners.remove(declaration);
            match owner {
                RosterOwner::Recovery(RecoveryRosterOwner::Admitted(recovery)) => {
                    match recovery.accept_replacement_operation(settlement) {
                        Ok(ControlFlow::Continue(recovery)) => {
                            owners.insert(
                                declaration,
                                RosterOwner::Recovery(RecoveryRosterOwner::Admitted(recovery)),
                            );
                            return Ok(ControlFlow::Continue(Self::Operating(owners)));
                        }
                        Ok(ControlFlow::Break((recovery, completed))) => {
                            match recovery.members.front() {
                                Some(_) => owners.insert(
                                    declaration,
                                    RosterOwner::Recovery(RecoveryRosterOwner::Admitted(recovery)),
                                ),
                                None => {}
                            }
                            return Ok(ControlFlow::Break((owners, completed)));
                        }
                        Err((recovery, returned)) => {
                            owners.insert(
                                declaration,
                                RosterOwner::Recovery(RecoveryRosterOwner::Admitted(recovery)),
                            );
                            settlement = returned;
                        }
                    }
                }
                owner => owners.insert(declaration, owner),
            }
        }
        Err((Self::Operating(owners), settlement))
    }

    pub(super) fn accept_recovery_report(
        self,
        report: ChildReport<crate::ProxyOutcome<Worker, Plan>>,
    ) -> Result<
        ControlFlow<
            (
                Vec<RosterOwner<Role, Worker, Plan>>,
                ReplacementCompletion<Role, Worker, Plan>,
            ),
            Self,
        >,
        (Self, ChildReport<crate::ProxyOutcome<Worker, Plan>>),
    > {
        let Self::Operating(mut owners) = self else {
            return Err((self, report));
        };
        let mut report = report;
        for declaration in 0..owners.len() {
            let owner = owners.remove(declaration);
            match owner {
                RosterOwner::Recovery(RecoveryRosterOwner::Preparing(mut recovery)) => {
                    let accepted = recovery.accept_worker_stop(report);
                    owners.insert(
                        declaration,
                        RosterOwner::Recovery(RecoveryRosterOwner::Preparing(recovery)),
                    );
                    match accepted {
                        Ok(()) => return Ok(ControlFlow::Continue(Self::Operating(owners))),
                        Err(returned) => report = returned,
                    }
                }
                RosterOwner::Recovery(RecoveryRosterOwner::Admitted(recovery)) => {
                    match recovery.accept_recovery_report(report) {
                        Ok(ControlFlow::Continue(recovery)) => {
                            owners.insert(
                                declaration,
                                RosterOwner::Recovery(RecoveryRosterOwner::Admitted(recovery)),
                            );
                            return Ok(ControlFlow::Continue(Self::Operating(owners)));
                        }
                        Ok(ControlFlow::Break((recovery, completed))) => {
                            match recovery.members.front() {
                                Some(_) => owners.insert(
                                    declaration,
                                    RosterOwner::Recovery(RecoveryRosterOwner::Admitted(recovery)),
                                ),
                                None => {}
                            }
                            return Ok(ControlFlow::Break((owners, completed)));
                        }
                        Err((recovery, returned)) => {
                            owners.insert(
                                declaration,
                                RosterOwner::Recovery(RecoveryRosterOwner::Admitted(recovery)),
                            );
                            report = returned;
                        }
                    }
                }
                owner => owners.insert(declaration, owner),
            }
        }
        Err((Self::Operating(owners), report))
    }

    pub(super) fn accept_restart_schedule(
        self,
        input: ActionItemResult<ScheduleAfter>,
    ) -> RestartScheduleAdmission<Role, Worker, Plan> {
        let Self::Operating(mut owners) = self else {
            return RestartScheduleAdmission::Unrelated {
                roster: self,
                input,
            };
        };
        let mut input = input;
        for declaration in 0..owners.len() {
            let owner = owners.remove(declaration);
            match owner {
                RosterOwner::Recovery(RecoveryRosterOwner::Admitted(recovery)) => {
                    match recovery.accept_schedule(input) {
                        RecoveryScheduleAdmission::Waiting(recovery) => {
                            owners.insert(
                                declaration,
                                RosterOwner::Recovery(RecoveryRosterOwner::Admitted(recovery)),
                            );
                            return RestartScheduleAdmission::Waiting(Self::Operating(owners));
                        }
                        RecoveryScheduleAdmission::Rejected {
                            trigger,
                            replacements,
                            request,
                            reason,
                        } => {
                            return RestartScheduleAdmission::Rejected(RejectedRestartSchedule {
                                failed: RecoveryFailure {
                                    owners,
                                    replacements,
                                },
                                trigger,
                                request,
                                reason,
                            });
                        }
                        RecoveryScheduleAdmission::Unrelated {
                            recovery,
                            input: returned,
                        } => {
                            owners.insert(
                                declaration,
                                RosterOwner::Recovery(RecoveryRosterOwner::Admitted(recovery)),
                            );
                            input = returned;
                        }
                    }
                }
                owner => owners.insert(declaration, owner),
            }
        }
        RestartScheduleAdmission::Unrelated {
            roster: Self::Operating(owners),
            input,
        }
    }

    pub(super) fn accept_restart_elapsed(
        self,
        elapsed: TimerElapsed,
    ) -> Result<Self, (Self, TimerElapsed)> {
        let Self::Operating(mut owners) = self else {
            return Err((self, elapsed));
        };
        let mut elapsed = elapsed;
        for declaration in 0..owners.len() {
            let owner = owners.remove(declaration);
            match owner {
                RosterOwner::Recovery(recovery) => match recovery.accept_elapsed(elapsed) {
                    Ok(recovery) => {
                        owners.insert(declaration, RosterOwner::Recovery(recovery));
                        return Ok(Self::Operating(owners));
                    }
                    Err((recovery, returned)) => {
                        owners.insert(declaration, RosterOwner::Recovery(recovery));
                        elapsed = returned;
                    }
                },
                owner => owners.insert(declaration, owner),
            }
        }
        Err((Self::Operating(owners), elapsed))
    }
}

enum RecoveryPreparationDecision<Role, Worker, Plan, Source>
where
    Source: WorkerSource<Role, Worker, Plan>,
    Worker: Behavior + Send,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    Prepared {
        recovery: PreparedRecovery<Role, Worker, Plan>,
        source: Source,
    },
    Failed {
        restored_peers: Vec<RosterOwner<Role, Worker, Plan>>,
        stopped_trigger: Option<StoppedMember<Role, Worker, Plan>>,
        source: Source,
        diagnostic: WorkerPreparationFailure<
            Role,
            Worker,
            Plan,
            Source::WorkerRejection,
            Source::SourceRejection,
        >,
    },
    Rejected {
        recovery: PreparingRecovery<Role, Worker, Plan>,
        preparation: super::WorkerPreparation<Source, Role, Worker, Plan>,
    },
}

impl<Role, Worker, Plan> PreparingRecovery<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn begin<Source, PreparationReturn>(
        preparation: RecoveryPreparation<Source>,
        before_trigger: Vec<RecoveryParticipant<Role, Worker, Plan>>,
        trigger: StoppedMember<Role, Worker, Plan>,
        after_trigger: Vec<RecoveryParticipant<Role, Worker, Plan>>,
        established: EstablishedRoster<Role, Worker::Protocol>,
    ) -> (
        SupervisorRecovery<Source, PreparationReturn>,
        Self,
        RosterPreparation<Source, Role, Worker, Plan>,
    )
    where
        Source: WorkerSource<Role, Worker, Plan>,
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

    pub(super) fn selected(
        before_trigger: Vec<RecoveryParticipant<Role, Worker, Plan>>,
        trigger: StoppedMember<Role, Worker, Plan>,
        after_trigger: Vec<RecoveryParticipant<Role, Worker, Plan>>,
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
        report: ChildReport<crate::ProxyOutcome<Worker, Plan>>,
    ) -> Result<(), ChildReport<crate::ProxyOutcome<Worker, Plan>>> {
        let mut report = report;
        for peers in [&mut self.before_trigger, &mut self.after_trigger] {
            for position in 0..peers.len() {
                match peers.remove(position).accept_worker_stop(report) {
                    Ok(stopped) => {
                        peers.insert(position, stopped);
                        return Ok(());
                    }
                    Err((peer, returned)) => {
                        peers.insert(position, peer);
                        report = returned;
                    }
                }
            }
        }
        Err(report)
    }

    fn release_participant(
        &mut self,
        child: CreationId,
    ) -> Option<ProxyCustody<Role, Worker, Plan>> {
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
        before_trigger: &[RecoveryParticipant<Role, Worker, Plan>],
        trigger: &StoppedMember<Role, Worker, Plan>,
        after_trigger: &[RecoveryParticipant<Role, Worker, Plan>],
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
        impl Iterator<Item = ProxyCustody<Role, Worker, Plan>>,
    ) {
        let participants = self
            .before_trigger
            .into_iter()
            .chain(self.trigger.map(RecoveryParticipant::Stopped))
            .chain(self.after_trigger)
            .map(|participant| participant.into_custody(None));
        (self.expected, participants)
    }

    fn accepts_start<Source>(
        &self,
        input: &ActionItemResult<RosterPreparation<Source, Role, Worker, Plan>>,
    ) -> bool
    where
        Source: WorkerSource<Role, Worker, Plan>,
        Role: Send + Sync,
        EstablishedRecipient<Worker::Protocol>: Send,
        Worker: Send,
    {
        self.expected.accepts_issued(input)
    }

    fn accept_start(
        self,
        started: WorkerPreparationStarted,
    ) -> Result<Self, (Self, WorkerPreparationStarted)> {
        match self.expected.accept_start(&started) {
            Ok(expected) => Ok(Self { expected, ..self }),
            Err(expected) => Err((Self { expected, ..self }, started)),
        }
    }

    fn accept<Source>(
        self,
        preparation: super::WorkerPreparation<Source, Role, Worker, Plan>,
    ) -> RecoveryPreparationDecision<Role, Worker, Plan, Source>
    where
        Source: WorkerSource<Role, Worker, Plan>,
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
                    diagnostic: WorkerPreparationFailure::worker_rejected(
                        trigger_role,
                        prepared,
                        failed_role,
                        reason,
                        remaining,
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
                    diagnostic: WorkerPreparationFailure::source_rejected(
                        trigger_role,
                        reason,
                        selected_roles(failed_role, remaining),
                    ),
                }
            }
        }
    }

    fn restore_peers_after_preparation_failure(
        self,
    ) -> (
        Vec<RosterOwner<Role, Worker, Plan>>,
        RoleName<Role>,
        Option<StoppedMember<Role, Worker, Plan>>,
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
    pub(super) fn decide_prepared<Role, Worker, Plan, Source, PreparationReturn>(
        self,
        mut owners: Vec<RosterOwner<Role, Worker, Plan>>,
        position: usize,
        mut prepared: PreparedRecovery<Role, Worker, Plan>,
        source: Source,
    ) -> PreparedRecoveryDecision<Role, Worker, Plan, Source, PreparationReturn>
    where
        Source: WorkerSource<Role, Worker, Plan>,
        Role: Send + Sync,
        Worker: Behavior + Send,
        Plan: super::StartupPlan,
        BehaviorAddr<Worker>: EndpointAddress,
        StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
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
            &mut prepared.trigger.role,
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
                        owners.insert(
                            position,
                            RosterOwner::Recovery(RecoveryRosterOwner::Admitted(recovery)),
                        );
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

fn deny_prepared_recovery<Role, Worker, Plan>(
    owners: Vec<RosterOwner<Role, Worker, Plan>>,
    rejected: PreparedRecovery<Role, Worker, Plan>,
    reason: RecoveryDenialReason,
) -> (
    RecoveryFailure<Role, Worker, Plan>,
    RecoveryDenied<Role, Worker>,
)
where
    Worker: Behavior,
    Plan: super::StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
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
        readiness,
        stopped,
    } = trigger;
    let trigger = EmptyMember {
        role,
        creation,
        proxy,
        worker,
        readiness,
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
