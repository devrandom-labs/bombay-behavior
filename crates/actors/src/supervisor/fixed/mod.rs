//! Construction values for one fixed, ordered supervisor roster.

use core::convert::Infallible;
use core::marker::PhantomData;
use core::mem;
use core::ops::ControlFlow;
use std::time::Instant;

use crate::{
    DiagnosticAction, DiagnosticDisposition, EstablishedReplies, ObserveChild, ReplyChannel,
    ReplySink, ScheduleAfter,
};
use behavior::{
    ActionItemResult, Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorAddr,
    BehaviorBase, Births, ChildHead, CreationId, CreationSequence, Creations, CreationsSettled,
    EndpointAddress, EstablishedActor, EstablishedRecipient, InitializationTurn,
    InterpreterRequests, MessageProtocol, Never, SendEffects, SourceActions, Step, User,
};

use crate::lifecycle::ActorDrainPolicy;
use crate::proxy::{ProxyOperation, StableProxy};
use crate::worker::RoleName;
use crate::worker::{PreparedWorker, RestartLimit, RestartRelease, StartupLimit};

mod config;
mod member;
mod protocol;
mod proxy;
mod recovery;
mod shutdown;

pub use config::{
    Config, DeferredRecovery, FixedBuilder, FixedConstructionRejected, InitialSource,
    RecoveryDenialReason, deferred, new,
};

use crate::worker::{
    PrepareWorkers, StopKind, WorkerPreparation, WorkerPreparationExpectation, WorkerSource,
};
pub use member::EstablishedRoster;
pub use protocol::{
    CapabilityResult, FixedCommand, FixedDiagnostic, FixedLifecycle, FixedLifecycleEvent,
    FixedLifecycleRoute, FixedSnapshot, FixedSupervisorEvent, FixedSupervisorRequests,
    MemberStatus, ProxyCreationFailure, ProxyInputFailure, ProxyOutcomeFailure, RecoveryDenied,
    RestartScheduleFailure, UnavailablePhase, WorkerPreparationFailure,
    WorkerPreparationFailureReason, WorkerUnavailable, WorkerUnavailableParts,
};

use config::RosterPosition;
use member::{OnlineMember, OwnerTable, RosterOwner};
use proxy::{FixedRoster, InitialProxyDecision, ProxyExit, start_prepared_workers};
use recovery::{
    AcceptedWorkerStop, InitialPreparation, PeerConflict, PreparationAcceptance,
    PreparedRecoveryDecision, ReadinessPublication, RecoveryChoice, RecoveryFailure,
    RecoveryTicket, ReplacementCompletion, RestartScheduleAdmission, SupervisorRecovery,
    UnrecoveredMember, WorkerPreparationRetirement, WorkerSourceCustody, WorkerStopDecision,
    accept_initial_preparation,
};
use shutdown::FixedShutdown;

/// One preparation request that carries the live proxies of its roster.
type RosterPreparation<Source, Role, Worker> =
    PrepareWorkers<Source, Role, Worker, EstablishedRoster<Role, <Worker as Behavior>::Protocol>>;

/// Ordered member selection for one coordinated automatic recovery.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Strategy {
    /// Recover only the role whose worker stopped.
    OneForOne,
    /// Recover every restartable role in declaration order.
    OneForAll,
    /// Recover the stopped role and every restartable role declared after it.
    RestForOne,
}

impl Strategy {
    /// Whether a stop at `trigger` also recovers the peer declared at `peer`.
    fn recovers_peer(self, trigger: RosterPosition, peer: RosterPosition) -> bool {
        match self {
            Self::OneForOne => false,
            Self::OneForAll => true,
            Self::RestForOne => peer > trigger,
        }
    }
}

/// Member selection, restart allowance, and delay for automatic recovery.
///
/// These choices are independent of the worker source and eligibility selected
/// by [`Recovery::permanent`] or [`Recovery::transient`]. Each delay has already
/// been validated by [`RestartRelease`]; constructing this product performs no
/// work, starts no worker, and changes no restart budget.
///
/// A crashed worker never returns to the ready roster. While the worker source
/// is busy, or a selected peer is already being replaced, its recovery waits. A
/// selected peer whose own recovery was admitted but not yet issued joins the
/// new recovery instead, and its replacement is prepared and admitted again. A
/// normal stop waits only for the source under [`Strategy::OneForOne`]; any
/// other overlap leaves its role empty and returns the exact stop as a
/// diagnostic.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecoveryPolicy {
    /// Select the ordered roles that participate in a recovery.
    pub strategy: Strategy,
    /// Bound replacement workers admitted in one sliding window.
    pub limit: RestartLimit,
    /// Select when admitted replacements may be released.
    pub delay: RestartRelease,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RecoveryDecision<Source> {
    Permanent {
        source: Source,
        policy: RecoveryPolicy,
    },
    Transient {
        source: Source,
        policy: RecoveryPolicy,
    },
    Temporary,
}

/// Complete eligibility, worker source, and policy for recovery.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Recovery<Source> {
    decision: RecoveryDecision<Source>,
}

impl<Source> Recovery<Source> {
    /// Recover after normal or abnormal worker stop through this source.
    #[must_use]
    pub const fn permanent(source: Source, policy: RecoveryPolicy) -> Self {
        Self {
            decision: RecoveryDecision::Permanent { source, policy },
        }
    }

    /// Recover only after abnormal worker stop through this source.
    #[must_use]
    pub const fn transient(source: Source, policy: RecoveryPolicy) -> Self {
        Self {
            decision: RecoveryDecision::Transient { source, policy },
        }
    }
}

impl Recovery<behavior::Never> {
    /// Never recover a stopped worker automatically.
    #[must_use]
    pub const fn temporary() -> Self {
        Self {
            decision: RecoveryDecision::Temporary,
        }
    }
}

/// Fixed-topology reaction when a stable proxy can no longer serve its role.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FailureReaction {
    /// Retire only the unavailable roster member.
    ///
    /// Coordinated recovery never shrinks its selection. After a member
    /// retires, [`Strategy::OneForAll`] refuses every later recovery, and
    /// [`Strategy::RestForOne`] refuses each one whose trigger is declared
    /// before the retired role. [`Strategy::OneForOne`] is unaffected.
    RetireMember,
    /// Stop the complete supervisor.
    StopSupervisor,
}

type FixedReplySends<Replies, A, Outcome> =
    <<Replies as ReplyChannel<A>>::Sink<Outcome> as ReplySink<Outcome>>::Sends;

/// A fixed supervisor whose initial roster is prepared at construction, or by
/// its worker source once every stable proxy exists.
pub struct FixedSupervisor<
    Role,
    Worker,
    Source,
    DiagnosticRoute,
    LifecycleRoute = Infallible,
    Replies = EstablishedReplies,
> where
    Role: Send + Sync,
    Source: WorkerSource<Role, Worker>,
    Worker: Behavior + Send,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    EstablishedRecipient<Worker::Protocol>: Send,
{
    roster: FixedRoster<Role, Worker>,
    creations: CreationSequence,
    startup: StartupLimit,
    recovery: SupervisorRecovery<Source, WorkerPreparationRetirement<Source, Role, Worker>>,
    failure_reaction: FailureReaction,
    actor_drain: ActorDrainPolicy,
    diagnostics: DiagnosticDisposition<DiagnosticRoute>,
    lifecycle: Option<LifecycleRoute>,
    replies: PhantomData<fn() -> Replies>,
}

/// Controlled rejection while establishing a fixed supervisor's proxy roster.
///
/// No variant loses a prepared worker submission or a returned runtime input.
/// Namespace exhaustion retires every locally reserved child route and returns
/// the complete prepared roster partitioned around the exact rejected role.
pub enum FixedSupervisorError<
    Role,
    Worker,
    PreparationStart,
    PreparationReturn,
    Replies = EstablishedReplies,
> where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    /// Initialization was invoked after the new roster had already advanced.
    InitializationUnavailable,
    /// The supervisor cannot issue IDs for its complete initial proxy batch.
    ProxyCreationsExhausted {
        /// Complete prepared roster in declaration order.
        members: Vec<PreparedWorker<Role, Worker>>,
    },
    /// Bombay returned the complete initial proxy batch before every proxy committed.
    ProxyCreationRejected {
        /// Exact routed or unrouted batch returned by the interpreter.
        proxies: CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>,
    },
    /// A typed runtime or application input was not valid in the current phase.
    InputRejected {
        /// Complete returned input, unchanged.
        input: FixedSupervisorEvent<Role, Worker, PreparationStart, PreparationReturn, Replies>,
    },
    /// Stored occupied authorizations exceeded the validated maximum.
    AuthorizationStateRejected {
        /// Occupied operations observed in member state.
        occupied: usize,
        /// Positive configured maximum.
        maximum: usize,
    },
    /// An accepted initial proxy outcome could not rejoin its operating roster.
    InitialOutcomeContradiction {
        /// Complete exact proxy report that exposed the contradiction.
        report: behavior::ChildReport<crate::proxy::ProxyOutcome<Worker>>,
    },
}

impl<Role, Worker, Source, DiagnosticRoute, LifecycleRoute, Replies> BehaviorBase
    for FixedSupervisor<Role, Worker, Source, DiagnosticRoute, LifecycleRoute, Replies>
where
    Role: Send + Sync,
    Worker: Behavior + Send,
    Source: WorkerSource<Role, Worker>,
    BehaviorAddr<Worker>: EndpointAddress,
    <BehaviorAddr<Worker> as Address>::Nonce: Send,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    EstablishedRecipient<Worker::Protocol>: Send,
{
    type Base = Self;

    fn base(&self) -> &Self::Base {
        self
    }
}

impl<Role, Worker, Source, DiagnosticRoute, LifecycleRoute, Replies>
    FixedSupervisor<Role, Worker, Source, DiagnosticRoute, LifecycleRoute, Replies>
where
    Role: Eq + Send + Sync,
    Worker: Behavior + Send,
    Source: WorkerSource<Role, Worker>,
    BehaviorAddr<Worker>: EndpointAddress,
    <BehaviorAddr<Worker> as Address>::Nonce: Send,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    EstablishedActor<StableProxy<Worker>>: Clone + Send,
    EstablishedRecipient<Worker::Protocol>: Send,
    DiagnosticRoute: crate::DiagnosticRoute<FixedDiagnostic<Role, Worker, Source, Replies>> + Clone,
    LifecycleRoute: FixedLifecycleRoute<Role, Worker> + Clone,
    LifecycleRoute::Sends: behavior::SendsFor<
            FixedSupervisorEvent<
                Role,
                Worker,
                ActionItemResult<RosterPreparation<Source, Role, Worker>>,
                WorkerPreparation<Source, Role, Worker>,
                Replies,
            >,
        >,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
    FixedReplySends<Replies, BehaviorAddr<Worker>, FixedSnapshot<Worker::Protocol>>:
        behavior::SendsFor<
                FixedSupervisorEvent<
                    Role,
                    Worker,
                    ActionItemResult<RosterPreparation<Source, Role, Worker>>,
                    WorkerPreparation<Source, Role, Worker>,
                    Replies,
                >,
            >,
    FixedReplySends<Replies, BehaviorAddr<Worker>, CapabilityResult<Role, Worker::Protocol>>:
        behavior::SendsFor<
                FixedSupervisorEvent<
                    Role,
                    Worker,
                    ActionItemResult<RosterPreparation<Source, Role, Worker>>,
                    WorkerPreparation<Source, Role, Worker>,
                    Replies,
                >,
            >,
{
    fn authorize_roster(
        &self,
        roster: FixedRoster<Role, Worker>,
    ) -> Result<
        (
            FixedRoster<Role, Worker>,
            SourceActions<ProxyOperation<behavior::Here, Worker>>,
        ),
        (
            FixedRoster<Role, Worker>,
            FixedSupervisorError<
                Role,
                Worker,
                ActionItemResult<RosterPreparation<Source, Role, Worker>>,
                WorkerPreparation<Source, Role, Worker>,
                Replies,
            >,
        ),
    > {
        let (roster, operations) = match roster.authorize(self.startup.maximum()) {
            Ok(authorized) => authorized,
            Err(rejected) => return Err(rejected),
        };
        let mut proxy_operations = SourceActions::empty();
        for operation in operations {
            proxy_operations.send(operation);
        }
        Ok((roster, proxy_operations))
    }

    fn authorize_waiting(&mut self, mut roster: FixedRoster<Role, Worker>) -> BehaviorActed<Self> {
        let mut sends = <Self as Behavior>::Sends::empty();
        while let FixedRoster::Operating(owners) = &mut roster {
            owners.release_failed_recovery_startups();
            match FixedRoster::take_initial_outcome(owners) {
                Some(InitialProxyDecision::Ready(member, None)) => {
                    if let Some(route) = self.lifecycle.clone() {
                        sends
                            .lifecycle
                            .append(route.deliver(FixedLifecycle::started(
                                member.role.name(),
                                member.proxy.clone(),
                            )));
                    }
                    owners.push(RosterOwner::Online(member));
                    continue;
                }
                Some(decision) => {
                    let FixedRoster::Operating(owners) = roster else {
                        unreachable!("only operating members publish initial readiness")
                    };
                    let actions = match decision {
                        InitialProxyDecision::Ready(member, Some(stopped)) => self
                            .accept_initial_worker_stop(AcceptedWorkerStop::new(
                                owners, member, stopped,
                            ))?,
                        InitialProxyDecision::Failed { role, report } => {
                            self.accept_initial_failure(owners, role, report)?
                        }
                        InitialProxyDecision::InputRejected {
                            role,
                            creation,
                            proxy,
                            operation,
                            reason,
                            early_report,
                            prepared,
                        } => self.accept_initial_input_rejected(
                            owners,
                            role,
                            creation,
                            proxy,
                            operation,
                            reason,
                            early_report,
                            prepared,
                        )?,
                        InitialProxyDecision::Ready(_, None) => {
                            unreachable!("ready worker was published")
                        }
                    };
                    sends.append(actions.sends);
                    if let Step::Stop(stopped) = actions.become_ {
                        return Ok(Actions::new(sends, actions.creates, Step::Stop(stopped)));
                    }
                    roster = mem::replace(&mut self.roster, FixedRoster::Stopped);
                }
                None => break,
            }
        }
        match self.authorize_roster(roster) {
            Ok((next, proxy_operations)) => {
                self.roster = next;
                sends.proxy_operations.append(proxy_operations);
                Ok(Actions::send(sends))
            }
            Err((next, rejection)) => {
                self.roster = next;
                Err(rejection)
            }
        }
    }

    fn member_retired(
        &mut self,
        roster: FixedRoster<Role, Worker>,
        role: RoleName<Role>,
    ) -> BehaviorActed<Self> {
        let mut actions = match self.authorize_waiting(roster) {
            Ok(actions) => actions,
            Err(rejection) => return Err(rejection),
        };
        match self.lifecycle.clone() {
            Some(route) => {
                actions
                    .sends
                    .lifecycle
                    .append(route.deliver(FixedLifecycle::member_retired(role)));
            }
            None => {}
        }
        Ok(actions)
    }

    fn admit_recovery(
        &mut self,
        roster: FixedRoster<Role, Worker>,
        recovery: SupervisorRecovery<Source, WorkerPreparationRetirement<Source, Role, Worker>>,
        schedule: Option<ScheduleAfter>,
    ) -> BehaviorActed<Self> {
        self.recovery = recovery;
        self.roster = roster;
        // A waiting crash may select these replacements before they are issued.
        let mut actions = self.recover_waiting(Ok(Actions::cont()))?;
        if matches!(actions.become_, Step::Continue) {
            let roster = mem::replace(&mut self.roster, FixedRoster::Stopped);
            let authorized = self.authorize_waiting(roster)?;
            actions.sends.append(authorized.sends);
            actions.become_ = authorized.become_;
        }
        if let Some(schedule) = schedule {
            actions.sends.restart_schedules.send(schedule);
        }
        Ok(actions)
    }

    fn accept_restart_schedule(
        &mut self,
        roster: FixedRoster<Role, Worker>,
        input: ActionItemResult<ScheduleAfter>,
    ) -> BehaviorActed<Self> {
        let roster = match roster {
            FixedRoster::ShuttingDown(shutdown) => {
                return match shutdown.accept_schedule(input) {
                    Ok(shutdown) => self.retain_shutdown(shutdown, Vec::new()),
                    Err((shutdown, input)) => {
                        self.roster = FixedRoster::ShuttingDown(shutdown);
                        Err(FixedSupervisorError::InputRejected {
                            input: FixedSupervisorEvent::RestartScheduleSettled(input),
                        })
                    }
                };
            }
            roster => roster,
        };
        match roster.accept_restart_schedule(input) {
            RestartScheduleAdmission::Waiting(roster) => self.authorize_waiting(roster),
            RestartScheduleAdmission::Rejected(rejected) => {
                let (failed, diagnostic) = rejected.into_parts();
                self.apply_recovery_failure(
                    failed,
                    FixedDiagnostic::RestartScheduleFailed(diagnostic),
                )
            }
            RestartScheduleAdmission::Unrelated { roster, input } => {
                self.roster = roster;
                Err(FixedSupervisorError::InputRejected {
                    input: FixedSupervisorEvent::RestartScheduleSettled(input),
                })
            }
        }
    }

    fn finish_failure_termination(
        &mut self,
        roster: FixedRoster<Role, Worker>,
        operations: impl IntoIterator<Item = ProxyOperation<behavior::Here, Worker>>,
        lifecycle: LifecycleRoute::Sends,
        diagnostics: InterpreterRequests<
            DiagnosticAction<DiagnosticRoute, FixedDiagnostic<Role, Worker, Source, Replies>>,
        >,
    ) -> BehaviorActed<Self> {
        self.roster = roster;
        let mut proxy_operations = SourceActions::empty();
        for operation in operations {
            proxy_operations.send(operation);
        }
        let mut requests = FixedSupervisorRequests::empty();
        requests.proxy_operations = proxy_operations;
        requests.lifecycle = lifecycle;
        requests.diagnostics = diagnostics;
        Ok(Actions::new(
            requests,
            Creations::empty(),
            Step::Stop(behavior::Stopped),
        ))
    }

    fn finish_failure_shutdown(
        &mut self,
        shutdown: FixedShutdown<Role, Worker>,
        operations: impl IntoIterator<Item = ProxyOperation<behavior::Here, Worker>>,
        schedule: Option<ScheduleAfter>,
        lifecycle: LifecycleRoute::Sends,
        diagnostics: InterpreterRequests<
            DiagnosticAction<DiagnosticRoute, FixedDiagnostic<Role, Worker, Source, Replies>>,
        >,
    ) -> BehaviorActed<Self> {
        self.roster = FixedRoster::ShuttingDown(shutdown);
        let mut proxy_operations = SourceActions::empty();
        for operation in operations {
            proxy_operations.send(operation);
        }
        let mut restart_schedules = SourceActions::empty();
        if let Some(schedule) = schedule {
            restart_schedules.send(schedule);
        }
        let mut requests = FixedSupervisorRequests::empty();
        requests.proxy_operations = proxy_operations;
        requests.restart_schedules = restart_schedules;
        requests.lifecycle = lifecycle;
        requests.diagnostics = diagnostics;
        Ok(Actions::send(requests))
    }

    fn apply_recovery_failure(
        &mut self,
        failed: RecoveryFailure<Role, Worker>,
        diagnostic: FixedDiagnostic<Role, Worker, Source, Replies>,
    ) -> BehaviorActed<Self> {
        let diagnostics = InterpreterRequests::one(self.diagnostics.action(diagnostic));
        match (&self.diagnostics, self.failure_reaction) {
            (DiagnosticDisposition::Terminate, _) => self.finish_failure_termination(
                failed.terminate(),
                None,
                LifecycleRoute::Sends::empty(),
                diagnostics,
            ),
            (DiagnosticDisposition::DeliverTo(_), FailureReaction::RetireMember) => {
                let (roster, operation) = failed.retire_member();
                let mut actions = self.authorize_waiting(roster)?;
                if let Some(operation) = operation {
                    actions.sends.proxy_operations.send(operation);
                }
                actions.sends.diagnostics.append(diagnostics);
                Ok(actions)
            }
            (DiagnosticDisposition::DeliverTo(_), FailureReaction::StopSupervisor) => {
                let (shutdown, operations, schedule) = failed.stop_supervisor(self.actor_drain);
                self.finish_failure_shutdown(
                    shutdown,
                    operations,
                    schedule,
                    LifecycleRoute::Sends::empty(),
                    diagnostics,
                )
            }
        }
    }

    fn accept_restart_elapsed(
        &mut self,
        roster: FixedRoster<Role, Worker>,
        elapsed: crate::TimerElapsed,
    ) -> BehaviorActed<Self> {
        let roster = match roster {
            FixedRoster::ShuttingDown(shutdown) => {
                return match shutdown.accept_elapsed(elapsed) {
                    Ok(shutdown) => self.retain_shutdown(shutdown, Vec::new()),
                    Err((shutdown, elapsed)) => {
                        self.roster = FixedRoster::ShuttingDown(shutdown);
                        Err(FixedSupervisorError::InputRejected {
                            input: FixedSupervisorEvent::RestartElapsed(elapsed),
                        })
                    }
                };
            }
            roster => roster,
        };
        match roster.accept_restart_elapsed(elapsed) {
            Ok(roster) => self.authorize_waiting(roster),
            Err((roster, elapsed)) => {
                self.roster = roster;
                Err(FixedSupervisorError::InputRejected {
                    input: FixedSupervisorEvent::RestartElapsed(elapsed),
                })
            }
        }
    }

    fn retain_shutdown(
        &mut self,
        shutdown: FixedShutdown<Role, Worker>,
        operations: Vec<ProxyOperation<behavior::Here, Worker>>,
    ) -> BehaviorActed<Self> {
        let (shutdown, become_) = shutdown.into_step(self.recovery.retirement());
        self.roster = FixedRoster::ShuttingDown(shutdown);
        let mut proxy_operations = SourceActions::empty();
        for operation in operations {
            proxy_operations.send(operation);
        }
        let mut requests = FixedSupervisorRequests::empty();
        requests.proxy_operations = proxy_operations;
        Ok(Actions::new(requests, Creations::empty(), become_))
    }

    fn accept_proxy_birth(
        &mut self,
        roster: FixedRoster<Role, Worker>,
        proxies: CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>,
    ) -> BehaviorActed<Self> {
        match roster {
            FixedRoster::ShuttingDown(shutdown) => match shutdown.accept_births(proxies) {
                Ok((shutdown, operations)) => self.retain_shutdown(shutdown, operations),
                Err((shutdown, proxies)) => {
                    self.roster = FixedRoster::ShuttingDown(shutdown);
                    Err(FixedSupervisorError::InputRejected {
                        input: FixedSupervisorEvent::ProxyCreationsSettled(proxies),
                    })
                }
            },
            roster => {
                let exits = roster.early_exits();
                let (mut next, refused) = match roster.accept_births(proxies) {
                    Ok(accepted) => accepted,
                    Err((next, rejection)) => {
                        self.roster = next;
                        return Err(rejection);
                    }
                };
                // A proxy that stopped before its birth settled leaves in this
                // same transition, so no later request can name it.
                let mut lost: Vec<(RosterPosition, RoleName<Role>)> = refused
                    .iter()
                    .map(|(position, failure)| (*position, failure.role_name()))
                    .collect();
                for (position, stopped) in &exits {
                    if let Some(ProxyExit::Unrequested(role)) = next.accept_proxy_stop(*stopped) {
                        lost.push((*position, role));
                    }
                }
                lost.sort_by_key(|(position, _)| *position);
                let lost = lost.into_iter().map(|(_, role)| role).collect();
                let mut diagnosed = Vec::with_capacity(refused.len() + exits.len());
                for (_, failure) in refused {
                    diagnosed.push(
                        self.diagnostics
                            .action(FixedDiagnostic::ProxyCreationRejected(failure)),
                    );
                }
                for (_, stopped) in exits {
                    diagnosed.push(self.diagnostics.action(FixedDiagnostic::UnexpectedInput {
                        input: FixedSupervisorEvent::ProxyStopped(stopped),
                    }));
                }
                self.accept_birth_diagnostics(next, lost, InterpreterRequests::new(diagnosed))
            }
        }
    }

    fn prepare_initial_workers(&mut self, owners: OwnerTable<Role, Worker>) -> BehaviorActed<Self> {
        let established =
            EstablishedRoster::from_live_proxies(owners.iter().flat_map(RosterOwner::live_proxies));
        let mut roles = established.role_names();
        let Some((first, source)) = roles
            .next()
            .and_then(|first| Some((first, self.recovery.take_initial_source()?)))
        else {
            return self.authorize_waiting(FixedRoster::Operating(owners));
        };
        let remaining = roles.collect();
        let (expected, request) =
            PrepareWorkers::with_context(source, first, remaining, established);
        self.roster = FixedRoster::PreparingInitialWorkers {
            expected: WorkerPreparationExpectation::issued(expected),
            owners,
        };
        let mut requests = <Self as Behavior>::Sends::empty();
        requests.worker_preparations.send(request);
        Ok(Actions::send(requests))
    }

    /// Continue after the initial births, or after a proxy left the roster.
    fn continue_roster(&mut self, roster: FixedRoster<Role, Worker>) -> BehaviorActed<Self> {
        match roster {
            FixedRoster::CreatingInitialProxies(owners) => self.prepare_initial_workers(owners),
            roster => self.authorize_waiting(roster),
        }
    }

    /// Diagnose each exit nobody asked for and apply the failure reaction.
    ///
    /// `lost` names the roles these exits retired. An exit can be reported
    /// without a lost role when its proxy was never established.
    fn accept_lost_proxies(
        &mut self,
        roster: FixedRoster<Role, Worker>,
        lost: Vec<RoleName<Role>>,
        exits: Vec<crate::ChildStopped<BehaviorAddr<Worker>>>,
    ) -> BehaviorActed<Self> {
        let diagnosed = InterpreterRequests::new(
            exits
                .into_iter()
                .map(|stopped| {
                    self.diagnostics.action(FixedDiagnostic::UnexpectedInput {
                        input: FixedSupervisorEvent::ProxyStopped(stopped),
                    })
                })
                .collect(),
        );
        self.accept_birth_diagnostics(roster, lost, diagnosed)
    }

    fn accept_birth_diagnostics(
        &mut self,
        roster: FixedRoster<Role, Worker>,
        lost: Vec<RoleName<Role>>,
        diagnosed: InterpreterRequests<
            DiagnosticAction<DiagnosticRoute, FixedDiagnostic<Role, Worker, Source, Replies>>,
        >,
    ) -> BehaviorActed<Self> {
        let mut actions = match (&self.diagnostics, self.failure_reaction) {
            (DiagnosticDisposition::Terminate, _) if !diagnosed.is_empty() => {
                self.roster = roster;
                Actions::new(
                    <Self as Behavior>::Sends::empty(),
                    Creations::empty(),
                    Step::Stop(behavior::Stopped),
                )
            }
            (DiagnosticDisposition::DeliverTo(_), FailureReaction::StopSupervisor)
                if !lost.is_empty() =>
            {
                match self.begin_shutdown(roster) {
                    Ok(acted) => acted?,
                    Err(roster) => {
                        self.roster = roster;
                        Actions::cont()
                    }
                }
            }
            _ => {
                let mut actions = self.continue_roster(roster)?;
                if let Some(route) = &self.lifecycle {
                    for role in lost {
                        actions
                            .sends
                            .lifecycle
                            .append(route.clone().deliver(FixedLifecycle::member_retired(role)));
                    }
                }
                actions
            }
        };
        actions.sends.diagnostics.append(diagnosed);
        Ok(actions)
    }

    /// Begin orderly shutdown, or return a roster that has nothing to stop.
    fn begin_shutdown(
        &mut self,
        roster: FixedRoster<Role, Worker>,
    ) -> Result<BehaviorActed<Self>, FixedRoster<Role, Worker>> {
        let (shutdown, operations, schedule) = roster.begin_shutdown(self.actor_drain)?;
        Ok(self
            .retain_shutdown(shutdown, operations)
            .map(|mut actions| {
                if let Some(schedule) = schedule {
                    actions.sends.restart_schedules.send(schedule);
                }
                actions
            }))
    }

    fn accept_proxy_operation(
        &mut self,
        roster: FixedRoster<Role, Worker>,
        settlement: crate::proxy::ProxyInputResult<behavior::Here, Worker>,
    ) -> BehaviorActed<Self> {
        match roster {
            FixedRoster::ShuttingDown(shutdown) => match shutdown.accept_operation(settlement) {
                Ok(shutdown) => self.retain_shutdown(shutdown, Vec::new()),
                Err((shutdown, settlement)) => {
                    self.roster = FixedRoster::ShuttingDown(shutdown);
                    Err(FixedSupervisorError::InputRejected {
                        input: FixedSupervisorEvent::ProxyInputSettled(settlement),
                    })
                }
            },
            roster => {
                let (roster, settlement) = match roster.accept_replacement_operation(settlement) {
                    Ok(ControlFlow::Continue(roster)) => return self.authorize_waiting(roster),
                    Ok(ControlFlow::Break((owners, completed))) => {
                        return self.accept_replacement_completion(owners, completed);
                    }
                    Err(returned) => returned,
                };
                let (next, progress) = match roster.accept_operation(settlement) {
                    Ok(next) => next,
                    Err((next, rejection)) => {
                        self.roster = next;
                        return Err(rejection);
                    }
                };
                match progress {
                    Some(role) => self.member_retired(next, role),
                    None => self.authorize_waiting(next),
                }
            }
        }
    }

    fn accept_proxy_report(
        &mut self,
        roster: FixedRoster<Role, Worker>,
        report: behavior::ChildReport<crate::proxy::ProxyOutcome<Worker>>,
    ) -> BehaviorActed<Self> {
        let behavior::ChildReport {
            child,
            report: outcome,
            at,
        } = report;
        let report = match outcome {
            crate::proxy::ProxyOutcome::Unavailable {
                sender,
                phase,
                command,
            } => {
                return self.accept_unavailable(roster, child, at, sender, phase, command);
            }
            outcome => behavior::ChildReport::new(child, outcome, at),
        };
        match roster {
            FixedRoster::ShuttingDown(shutdown) => match shutdown.accept_outcome(report) {
                Ok(shutdown) => self.retain_shutdown(shutdown, Vec::new()),
                Err((shutdown, report)) => {
                    self.roster = FixedRoster::ShuttingDown(shutdown);
                    Err(FixedSupervisorError::InputRejected {
                        input: FixedSupervisorEvent::ProxyReported(report),
                    })
                }
            },
            mut roster => {
                let retained = roster
                    .retain_initial_report(report)
                    .or_else(|report| roster.accept_retired_report(report));
                let report = match retained {
                    Ok(()) => {
                        return self.authorize_waiting(roster);
                    }
                    Err(report) => report,
                };
                let (roster, report) = match roster.accept_recovery_report(report) {
                    Ok(ControlFlow::Continue(roster)) => return self.authorize_waiting(roster),
                    Ok(ControlFlow::Break((owners, completed))) => {
                        return self.accept_replacement_completion(owners, completed);
                    }
                    Err(returned) => returned,
                };
                match report.report {
                    outcome @ crate::proxy::ProxyOutcome::WorkerStopped { .. } => {
                        let report = behavior::ChildReport::new(report.child, outcome, report.at);
                        match roster.accept_worker_stop(report) {
                            WorkerStopDecision::Accepted(stopped) => {
                                self.accept_worker_stop(stopped, ReadinessPublication::Published)
                            }
                            WorkerStopDecision::Rejected { roster, report } => {
                                self.roster = roster;
                                Err(FixedSupervisorError::InputRejected {
                                    input: FixedSupervisorEvent::ProxyReported(report),
                                })
                            }
                        }
                    }
                    _ => {
                        self.roster = roster;
                        Err(FixedSupervisorError::InputRejected {
                            input: FixedSupervisorEvent::ProxyReported(report),
                        })
                    }
                }
            }
        }
    }

    fn accept_unavailable(
        &mut self,
        roster: FixedRoster<Role, Worker>,
        child: CreationId,
        at: Instant,
        sender: BehaviorAddr<Worker>,
        phase: crate::proxy::ProxyPhase,
        command: <Worker::Protocol as behavior::Protocol>::Msg,
    ) -> BehaviorActed<Self> {
        let role = match roster.live_proxy_role(child) {
            Some(role) => role,
            None => {
                self.roster = roster;
                return Err(FixedSupervisorError::InputRejected {
                    input: FixedSupervisorEvent::ProxyReported(behavior::ChildReport::new(
                        child,
                        crate::proxy::ProxyOutcome::Unavailable {
                            sender,
                            phase,
                            command,
                        },
                        at,
                    )),
                });
            }
        };
        let unavailable = WorkerUnavailable::new(role, sender, phase, command);
        self.roster = roster;
        match self.lifecycle.clone() {
            Some(route_to_lifecycle) => {
                let mut requests = FixedSupervisorRequests::empty();
                requests.lifecycle =
                    route_to_lifecycle.deliver(FixedLifecycle::unavailable(unavailable));
                Ok(Actions::send(requests))
            }
            None => {
                let become_ = match &self.diagnostics {
                    DiagnosticDisposition::DeliverTo(_) => Step::Continue,
                    DiagnosticDisposition::Terminate => Step::Stop(behavior::Stopped),
                };
                let diagnostic = FixedDiagnostic::WorkerUnavailable(unavailable);
                let mut requests = FixedSupervisorRequests::empty();
                requests.diagnostics =
                    InterpreterRequests::one(self.diagnostics.action(diagnostic));
                Ok(Actions::new(requests, Creations::empty(), become_))
            }
        }
    }

    fn accept_replacement_completion(
        &mut self,
        mut owners: OwnerTable<Role, Worker>,
        completed: ReplacementCompletion<Role, Worker>,
    ) -> BehaviorActed<Self> {
        match completed {
            ReplacementCompletion::Restarted {
                role,
                creation,
                proxy,
                stopped,
                worker,
                recovery,
            } => {
                let name = role.name();
                let lifecycle =
                    match self.lifecycle.clone() {
                        Some(route_to_lifecycle) => {
                            let mut lifecycle = LifecycleRoute::Sends::empty();
                            lifecycle.append(route_to_lifecycle.clone().deliver(
                                FixedLifecycle::worker_stopped_after_admission(
                                    name.clone(),
                                    stopped,
                                    recovery.get(),
                                ),
                            ));
                            lifecycle.append(route_to_lifecycle.deliver(
                                FixedLifecycle::restarted(name, proxy.clone(), recovery.get()),
                            ));
                            lifecycle
                        }
                        None => {
                            let _retired_predecessor = stopped;
                            LifecycleRoute::Sends::empty()
                        }
                    };
                owners.push(RosterOwner::Online(OnlineMember {
                    role,
                    creation,
                    proxy,
                    worker,
                }));
                let (roster, proxy_operations) =
                    match self.authorize_roster(FixedRoster::Operating(owners)) {
                        Ok(authorized) => authorized,
                        Err((roster, rejection)) => {
                            self.roster = roster;
                            return Err(rejection);
                        }
                    };
                self.roster = roster;
                let mut requests = FixedSupervisorRequests::empty();
                requests.proxy_operations = proxy_operations;
                requests.lifecycle = lifecycle;
                Ok(Actions::send(requests))
            }
            ReplacementCompletion::InputRejected {
                role,
                creation,
                proxy,
                previous,
                stopped,
                operation,
                reason,
                recovery,
            } => {
                let diagnostic = FixedDiagnostic::ProxyInputRejected(ProxyInputFailure::new(
                    role.name(),
                    operation,
                    reason,
                ));
                self.apply_replacement_failure(
                    owners,
                    OnlineMember {
                        role,
                        creation,
                        proxy,
                        worker: previous,
                    },
                    stopped,
                    recovery,
                    diagnostic,
                )
            }
            ReplacementCompletion::ProxyFailed {
                role,
                creation,
                proxy,
                previous,
                stopped,
                outcome,
                recovery,
            } => {
                let diagnostic = FixedDiagnostic::ProxyOutcomeFailed(ProxyOutcomeFailure::new(
                    role.name(),
                    crate::proxy::ProxyOutcome::Replacement { outcome },
                ));
                self.apply_replacement_failure(
                    owners,
                    OnlineMember {
                        role,
                        creation,
                        proxy,
                        worker: previous,
                    },
                    Some(stopped),
                    recovery,
                    diagnostic,
                )
            }
        }
    }

    fn apply_replacement_failure(
        &mut self,
        mut owners: OwnerTable<Role, Worker>,
        previous: OnlineMember<Role, Worker>,
        stopped: Option<crate::ChildStopped<BehaviorAddr<Worker>>>,
        recovery: RecoveryTicket,
        diagnostic: FixedDiagnostic<Role, Worker, Source, Replies>,
    ) -> BehaviorActed<Self> {
        let OnlineMember {
            role,
            creation,
            proxy,
            worker,
        } = previous;
        let position = role.position();
        let (member, operation, lifecycle) = match (stopped, self.lifecycle.clone()) {
            (Some(stopped), Some(route_to_lifecycle)) => {
                let lifecycle =
                    route_to_lifecycle.deliver(FixedLifecycle::worker_stopped_after_admission(
                        role.name(),
                        stopped,
                        recovery.get(),
                    ));
                let _ = worker;
                let (member, operation) =
                    UnrecoveredMember::begin_after_worker_stop_transfer(role, creation, proxy);
                (member, operation, lifecycle)
            }
            (stopped, None) | (stopped, Some(_)) => {
                let (member, operation) = UnrecoveredMember::begin_replacement_failure(
                    role, creation, proxy, worker, stopped,
                );
                (member, operation, LifecycleRoute::Sends::empty())
            }
        };
        owners.push(RosterOwner::Unrecovered(member));
        let diagnostics = InterpreterRequests::one(self.diagnostics.action(diagnostic));
        match (&self.diagnostics, self.failure_reaction) {
            (DiagnosticDisposition::Terminate, _) => self.finish_failure_termination(
                FixedRoster::Terminating {
                    owners,
                    unissued: None,
                },
                [operation],
                lifecycle,
                diagnostics,
            ),
            (DiagnosticDisposition::DeliverTo(_), FailureReaction::RetireMember) => {
                self.roster = FixedRoster::Operating(owners);
                let mut requests = FixedSupervisorRequests::empty();
                requests.proxy_operations = SourceActions::sending(operation);
                requests.lifecycle = lifecycle;
                requests.diagnostics = diagnostics;
                Ok(Actions::send(requests))
            }
            (DiagnosticDisposition::DeliverTo(_), FailureReaction::StopSupervisor) => {
                let (shutdown, mut operations, schedule) =
                    FixedShutdown::begin(owners, None, self.actor_drain);
                operations.push((position, operation));
                operations.sort_by_key(|(position, _)| *position);
                self.finish_failure_shutdown(
                    shutdown,
                    operations.into_iter().map(|(_, operation)| operation),
                    schedule,
                    lifecycle,
                    diagnostics,
                )
            }
        }
    }

    fn accept_initial_worker_stop(
        &mut self,
        stopped: AcceptedWorkerStop<Role, Worker>,
    ) -> BehaviorActed<Self> {
        match self.accept_worker_stop(stopped, ReadinessPublication::Pending) {
            Err(FixedSupervisorError::InputRejected { input }) => self.unexpected_input(input),
            acted => acted,
        }
    }

    fn accept_worker_stop(
        &mut self,
        stopped: AcceptedWorkerStop<Role, Worker>,
        publication: ReadinessPublication,
    ) -> BehaviorActed<Self> {
        let recovery = mem::replace(&mut self.recovery, SupervisorRecovery::temporary());
        match recovery.choose(stopped.kind()) {
            RecoveryChoice::LeaveEmpty(recovery) => {
                self.recovery = recovery;
                match self.lifecycle.clone() {
                    Some(route_to_lifecycle) => {
                        let (roster, role, worker_stop) = stopped.release_stop();
                        self.roster = roster;
                        let mut requests = FixedSupervisorRequests::empty();
                        requests.lifecycle = route_to_lifecycle
                            .deliver(FixedLifecycle::worker_stopped_ineligible(role, worker_stop));
                        Ok(Actions::send(requests))
                    }
                    None => {
                        self.roster = stopped.discharge_stop();
                        Ok(Actions::cont())
                    }
                }
            }
            RecoveryChoice::SourceUnavailable { recovery, strategy } => {
                self.recovery = recovery;
                match (stopped.kind(), publication, strategy) {
                    (StopKind::Abnormal, _, _)
                    | (StopKind::Normal, ReadinessPublication::Published, Strategy::OneForOne) => {
                        self.roster = stopped.await_recovery();
                        Ok(Actions::cont())
                    }
                    (
                        StopKind::Normal,
                        ReadinessPublication::Published,
                        Strategy::OneForAll | Strategy::RestForOne,
                    )
                    | (StopKind::Normal, ReadinessPublication::Pending, _) => {
                        self.return_worker_stop(stopped.reject())
                    }
                }
            }
            RecoveryChoice::Prepare(preparation) => match stopped.begin_recovery(preparation) {
                Ok((recovery, roster, request)) => {
                    self.recovery = recovery;
                    self.roster = roster;
                    let mut worker_preparations = SourceActions::empty();
                    worker_preparations.send(request);
                    let mut requests = FixedSupervisorRequests::empty();
                    requests.worker_preparations = worker_preparations;
                    Ok(Actions::send(requests))
                }
                Err((stopped, preparation, conflict)) => {
                    self.recovery = preparation.restore();
                    match (stopped.kind(), conflict) {
                        (StopKind::Abnormal, PeerConflict::Replacing) => {
                            self.roster = stopped.await_recovery();
                            Ok(Actions::cont())
                        }
                        (StopKind::Abnormal, PeerConflict::Unrecoverable)
                        | (StopKind::Normal, _) => self.return_worker_stop(stopped.reject()),
                    }
                }
            },
        }
    }

    fn return_worker_stop(
        &mut self,
        (roster, report): (
            FixedRoster<Role, Worker>,
            behavior::ChildReport<crate::proxy::ProxyOutcome<Worker>>,
        ),
    ) -> BehaviorActed<Self> {
        self.roster = roster;
        Err(FixedSupervisorError::InputRejected {
            input: FixedSupervisorEvent::ProxyReported(report),
        })
    }

    /// Start waiting recoveries while the worker source is available.
    fn recover_waiting(&mut self, acted: BehaviorActed<Self>) -> BehaviorActed<Self> {
        let mut actions = acted?;
        while let (Step::Continue, Some(strategy)) =
            (&actions.become_, self.recovery.available_strategy())
        {
            let roster = mem::replace(&mut self.roster, FixedRoster::Stopped);
            let stopped = match roster.take_waiting_stop(strategy) {
                Ok(stopped) => stopped,
                Err(roster) => {
                    self.roster = roster;
                    break;
                }
            };
            let recovering = match self.accept_worker_stop(stopped, ReadinessPublication::Published)
            {
                Err(FixedSupervisorError::InputRejected { input }) => self.unexpected_input(input),
                acted => acted,
            }?;
            actions.sends.append(recovering.sends);
            actions.become_ = recovering.become_;
        }
        Ok(actions)
    }

    fn apply_failed_preparation(
        &mut self,
        failed: recovery::FailedPreparation<Role, Worker, Source>,
    ) -> BehaviorActed<Self> {
        match (&self.diagnostics, self.failure_reaction) {
            (DiagnosticDisposition::Terminate, _) => {
                let (roster, source, failure) = failed.terminate();
                self.recovery
                    .hold_source(WorkerSourceCustody::Available(source));
                let diagnostics = InterpreterRequests::one(
                    self.diagnostics
                        .action(FixedDiagnostic::WorkerPreparationFailed(failure)),
                );
                self.finish_failure_termination(
                    roster,
                    None,
                    LifecycleRoute::Sends::empty(),
                    diagnostics,
                )
            }
            (DiagnosticDisposition::DeliverTo(_), FailureReaction::RetireMember) => {
                let (roster, source, failure, operations) = failed.retire_member();
                self.recovery
                    .hold_source(WorkerSourceCustody::Available(source));
                let mut actions = self.authorize_waiting(roster)?;
                for operation in operations {
                    actions.sends.proxy_operations.send(operation);
                }
                actions.sends.diagnostics.append(InterpreterRequests::one(
                    self.diagnostics
                        .action(FixedDiagnostic::WorkerPreparationFailed(failure)),
                ));
                Ok(actions)
            }
            (DiagnosticDisposition::DeliverTo(_), FailureReaction::StopSupervisor) => {
                let (shutdown, source, failure, operations, schedule) =
                    failed.stop_supervisor(self.actor_drain);
                self.recovery
                    .hold_source(WorkerSourceCustody::Available(source));
                let diagnostics = InterpreterRequests::one(
                    self.diagnostics
                        .action(FixedDiagnostic::WorkerPreparationFailed(failure)),
                );
                self.finish_failure_shutdown(
                    shutdown,
                    operations,
                    schedule,
                    LifecycleRoute::Sends::empty(),
                    diagnostics,
                )
            }
        }
    }

    fn accept_worker_preparation_start(
        &mut self,
        roster: FixedRoster<Role, Worker>,
        input: ActionItemResult<RosterPreparation<Source, Role, Worker>>,
    ) -> BehaviorActed<Self> {
        let (roster, input) = match roster {
            FixedRoster::ShuttingDown(shutdown) => match shutdown.accept_preparation_start(input) {
                Ok(ControlFlow::Continue(shutdown)) => {
                    return self.retain_shutdown(shutdown, Vec::new());
                }
                Ok(ControlFlow::Break((shutdown, returned))) => {
                    self.recovery.hold_source(WorkerSourceCustody::Retirement(
                        WorkerPreparationRetirement::Start(returned),
                    ));
                    return self.retain_shutdown(shutdown, Vec::new());
                }
                Err((shutdown, input)) => (FixedRoster::ShuttingDown(shutdown), input),
            },
            roster => match roster.accept_preparation_start(input) {
                Ok(ControlFlow::Continue(roster)) => {
                    self.roster = roster;
                    return Ok(Actions::cont());
                }
                Ok(ControlFlow::Break(failed)) => return self.apply_failed_preparation(failed),
                Err(returned) => returned,
            },
        };
        self.roster = roster;
        Err(FixedSupervisorError::InputRejected {
            input: FixedSupervisorEvent::WorkerPreparationStarted(input),
        })
    }

    fn accept_worker_preparation_return(
        &mut self,
        roster: FixedRoster<Role, Worker>,
        returned: WorkerPreparation<Source, Role, Worker>,
    ) -> BehaviorActed<Self> {
        let roster = match roster {
            FixedRoster::ShuttingDown(shutdown) => {
                return match shutdown.accept_preparation_return(returned) {
                    Ok((shutdown, returned)) => {
                        self.recovery.hold_source(WorkerSourceCustody::Retirement(
                            WorkerPreparationRetirement::Returned(returned),
                        ));
                        self.retain_shutdown(shutdown, Vec::new())
                    }
                    Err((shutdown, returned)) => {
                        self.roster = FixedRoster::ShuttingDown(shutdown);
                        Err(FixedSupervisorError::InputRejected {
                            input: FixedSupervisorEvent::WorkerPreparationReturned(returned),
                        })
                    }
                };
            }
            FixedRoster::PreparingInitialWorkers { expected, owners }
                if expected.accepts_return(&returned) =>
            {
                return match accept_initial_preparation(owners, returned) {
                    InitialPreparation::Prepared {
                        owners,
                        prepared,
                        source,
                    } => {
                        self.recovery
                            .hold_source(WorkerSourceCustody::Available(source));
                        let mut unused = prepared;
                        let (owners, retirements) = start_prepared_workers(owners, &mut unused);
                        let mut actions = self.authorize_waiting(FixedRoster::Operating(owners))?;
                        for retirement in retirements {
                            actions.sends.proxy_operations.send(retirement);
                        }
                        if let Some(first) = unused.first() {
                            let role = first.role.clone();
                            actions.sends.diagnostics.append(InterpreterRequests::one(
                                self.diagnostics
                                    .action(FixedDiagnostic::WorkerPreparationFailed(
                                        WorkerPreparationFailure::proxy_stopped(role, unused),
                                    )),
                            ));
                        }
                        Ok(actions)
                    }
                    InitialPreparation::Failed(failed) => self.apply_failed_preparation(failed),
                };
            }
            roster => roster,
        };
        let recovery = mem::replace(&mut self.recovery, SupervisorRecovery::temporary());
        let awaiting = match recovery.expect_source() {
            Ok(awaiting) => awaiting,
            Err(recovery) => {
                self.recovery = recovery;
                self.roster = roster;
                return Err(FixedSupervisorError::InputRejected {
                    input: FixedSupervisorEvent::WorkerPreparationReturned(returned),
                });
            }
        };
        match roster.accept_preparation_return(returned) {
            Ok(PreparationAcceptance::Prepared {
                owners,
                prepared,
                source,
            }) => match awaiting.decide_prepared(owners, prepared, source) {
                PreparedRecoveryDecision::Admitted {
                    roster,
                    recovery,
                    schedule,
                } => self.admit_recovery(roster, recovery, schedule),
                PreparedRecoveryDecision::Denied {
                    failed,
                    recovery,
                    diagnostic,
                } => {
                    self.recovery = recovery;
                    self.apply_recovery_failure(failed, FixedDiagnostic::RecoveryDenied(diagnostic))
                }
            },
            Ok(PreparationAcceptance::Failed(failed)) => {
                self.recovery = awaiting.waiting();
                self.apply_failed_preparation(failed)
            }
            Err((roster, returned)) => {
                self.recovery = awaiting.waiting();
                self.roster = roster;
                Err(FixedSupervisorError::InputRejected {
                    input: FixedSupervisorEvent::WorkerPreparationReturned(returned),
                })
            }
        }
    }

    fn accept_initial_input_rejected(
        &mut self,
        mut owners: OwnerTable<Role, Worker>,
        role: config::MemberRole<Role>,
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker>>,
        operation: ProxyOperation<behavior::Here, Worker>,
        reason: behavior::ChildInputReason,
        early_report: Option<crate::proxy::InitialProxyReport<Worker>>,
        prepared: Option<crate::worker::WorkerSubmission<Worker>>,
    ) -> BehaviorActed<Self> {
        let role_name = role.name();
        owners.push(RosterOwner::starting(
            proxy::ProxyStartingMember::InitialInputRejected {
                role,
                creation,
                proxy,
                prepared,
            },
        ));
        let mut diagnostics =
            InterpreterRequests::one(self.diagnostics.action(FixedDiagnostic::ProxyInputRejected(
                ProxyInputFailure::new(role_name, operation, reason),
            )));
        if let Some(crate::proxy::InitialProxyReport {
            outcome,
            at,
            stopped,
        }) = early_report
        {
            diagnostics.append(InterpreterRequests::one(self.diagnostics.action(
                FixedDiagnostic::UnexpectedInput {
                    input: FixedSupervisorEvent::ProxyReported(behavior::ChildReport::new(
                        creation,
                        crate::proxy::ProxyOutcome::Initial { outcome },
                        at,
                    )),
                },
            )));
            if let Some((worker, stopped)) = stopped {
                let stopped_at = stopped.at;
                diagnostics.append(InterpreterRequests::one(self.diagnostics.action(
                    FixedDiagnostic::UnexpectedInput {
                        input: FixedSupervisorEvent::ProxyReported(behavior::ChildReport::new(
                            creation,
                            crate::proxy::ProxyOutcome::WorkerStopped { worker, stopped },
                            stopped_at,
                        )),
                    },
                )));
            }
        }
        match (&self.diagnostics, self.failure_reaction) {
            (DiagnosticDisposition::Terminate, _) => self.finish_failure_termination(
                FixedRoster::Terminating {
                    owners,
                    unissued: None,
                },
                None,
                LifecycleRoute::Sends::empty(),
                diagnostics,
            ),
            (DiagnosticDisposition::DeliverTo(_), FailureReaction::RetireMember) => {
                self.roster = FixedRoster::Operating(owners);
                let mut requests = FixedSupervisorRequests::empty();
                requests.diagnostics = diagnostics;
                Ok(Actions::send(requests))
            }
            (DiagnosticDisposition::DeliverTo(_), FailureReaction::StopSupervisor) => {
                let roster = FixedRoster::Operating(owners);
                let mut actions = match self.begin_shutdown(roster) {
                    Ok(acted) => acted?,
                    Err(roster) => {
                        self.roster = roster;
                        Actions::cont()
                    }
                };
                actions.sends.diagnostics.append(diagnostics);
                Ok(actions)
            }
        }
    }

    fn accept_initial_failure(
        &mut self,
        owners: OwnerTable<Role, Worker>,
        role: RoleName<Role>,
        report: behavior::ChildReport<crate::proxy::ProxyOutcome<Worker>>,
    ) -> BehaviorActed<Self> {
        let behavior::ChildReport {
            child,
            report: outcome,
            at,
        } = report;
        match (&self.diagnostics, self.failure_reaction) {
            (DiagnosticDisposition::Terminate, _) => {
                let diagnostics = InterpreterRequests::one(self.diagnostics.action(
                    FixedDiagnostic::ProxyOutcomeFailed(ProxyOutcomeFailure::new(role, outcome)),
                ));
                self.finish_failure_termination(
                    FixedRoster::Terminating {
                        owners,
                        unissued: None,
                    },
                    None,
                    LifecycleRoute::Sends::empty(),
                    diagnostics,
                )
            }
            (DiagnosticDisposition::DeliverTo(_), FailureReaction::RetireMember) => {
                let roster = FixedRoster::Operating(owners);
                let (roster, shutdown) = match roster.begin_stop_after_initial_failure(child) {
                    Ok(started) => started,
                    Err(roster) => {
                        self.roster = roster;
                        return Err(FixedSupervisorError::InitialOutcomeContradiction {
                            report: behavior::ChildReport::new(child, outcome, at),
                        });
                    }
                };
                self.roster = roster;
                let mut requests = FixedSupervisorRequests::empty();
                requests.proxy_operations = SourceActions::sending(shutdown);
                requests.diagnostics = InterpreterRequests::one(self.diagnostics.action(
                    FixedDiagnostic::ProxyOutcomeFailed(ProxyOutcomeFailure::new(role, outcome)),
                ));
                Ok(Actions::send(requests))
            }
            (DiagnosticDisposition::DeliverTo(_), FailureReaction::StopSupervisor) => {
                let roster = FixedRoster::Operating(owners);
                let acted = match self.begin_shutdown(roster) {
                    Ok(acted) => acted,
                    Err(roster) => {
                        self.roster = roster;
                        return Err(FixedSupervisorError::InitialOutcomeContradiction {
                            report: behavior::ChildReport::new(child, outcome, at),
                        });
                    }
                };
                let mut actions = acted?;
                actions.sends.diagnostics = InterpreterRequests::one(self.diagnostics.action(
                    FixedDiagnostic::ProxyOutcomeFailed(ProxyOutcomeFailure::new(role, outcome)),
                ));
                Ok(actions)
            }
        }
    }

    fn accept_proxy_exit(
        &mut self,
        roster: FixedRoster<Role, Worker>,
        stopped: crate::ChildStopped<BehaviorAddr<Worker>>,
    ) -> BehaviorActed<Self> {
        match roster {
            FixedRoster::ShuttingDown(shutdown) => match shutdown.accept_stop(stopped) {
                Ok(shutdown) => self.retain_shutdown(shutdown, Vec::new()),
                Err((shutdown, stopped)) => {
                    self.roster = FixedRoster::ShuttingDown(shutdown);
                    Err(FixedSupervisorError::InputRejected {
                        input: FixedSupervisorEvent::ProxyStopped(stopped),
                    })
                }
            },
            mut roster => match roster.accept_proxy_stop(stopped) {
                Some(ProxyExit::Unrequested(role)) => {
                    self.accept_lost_proxies(roster, vec![role], vec![stopped])
                }
                Some(ProxyExit::Retired(role)) => self.member_retired(roster, role),
                Some(ProxyExit::Retained) => self.authorize_waiting(roster),
                None => {
                    self.roster = roster;
                    Err(FixedSupervisorError::InputRejected {
                        input: FixedSupervisorEvent::ProxyStopped(stopped),
                    })
                }
            },
        }
    }

    fn accept_command(
        &mut self,
        roster: FixedRoster<Role, Worker>,
        from: BehaviorAddr<Worker>,
        message: FixedCommand<BehaviorAddr<Worker>, Role, Worker::Protocol, Replies>,
    ) -> BehaviorActed<Self> {
        match message {
            FixedCommand::Shutdown => match self.begin_shutdown(roster) {
                Ok(acted) => acted,
                Err(roster) => {
                    self.roster = roster;
                    Err(FixedSupervisorError::InputRejected {
                        input: FixedSupervisorEvent::Command(User::new(
                            from,
                            FixedCommand::Shutdown,
                        )),
                    })
                }
            },
            FixedCommand::Status { reply_to } => match roster.snapshot() {
                Some(snapshot) => {
                    self.roster = roster;
                    let mut requests = FixedSupervisorRequests::empty();
                    requests.status_replies = reply_to.settle(snapshot);
                    Ok(Actions::send(requests))
                }
                None => {
                    self.roster = roster;
                    Err(FixedSupervisorError::InputRejected {
                        input: FixedSupervisorEvent::Command(User::new(
                            from,
                            FixedCommand::Status { reply_to },
                        )),
                    })
                }
            },
            FixedCommand::Capability { role, reply_to } => match roster.capability(role) {
                Ok(result) => {
                    self.roster = roster;
                    let mut requests = FixedSupervisorRequests::empty();
                    requests.capability_replies = reply_to.settle(result);
                    Ok(Actions::send(requests))
                }
                Err(role) => {
                    self.roster = roster;
                    Err(FixedSupervisorError::InputRejected {
                        input: FixedSupervisorEvent::Command(User::new(
                            from,
                            FixedCommand::Capability { role, reply_to },
                        )),
                    })
                }
            },
        }
    }

    fn unexpected_input(
        &mut self,
        input: FixedSupervisorEvent<
            Role,
            Worker,
            ActionItemResult<RosterPreparation<Source, Role, Worker>>,
            WorkerPreparation<Source, Role, Worker>,
            Replies,
        >,
    ) -> BehaviorActed<Self> {
        let become_ = match &self.diagnostics {
            DiagnosticDisposition::DeliverTo(_) => Step::Continue,
            DiagnosticDisposition::Terminate => Step::Stop(behavior::Stopped),
        };
        let mut requests = FixedSupervisorRequests::empty();
        requests.diagnostics = InterpreterRequests::one(
            self.diagnostics
                .action(FixedDiagnostic::UnexpectedInput { input }),
        );
        Ok(Actions::new(requests, Creations::empty(), become_))
    }
}

impl<Role, Worker, Source, DiagnosticRoute, LifecycleRoute, Replies> Behavior
    for FixedSupervisor<Role, Worker, Source, DiagnosticRoute, LifecycleRoute, Replies>
where
    Role: Eq + Send + Sync,
    Worker: Behavior + Send,
    Source: WorkerSource<Role, Worker>,
    BehaviorAddr<Worker>: EndpointAddress,
    <BehaviorAddr<Worker> as Address>::Nonce: Send,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    EstablishedActor<StableProxy<Worker>>: Clone + Send,
    EstablishedRecipient<Worker::Protocol>: Send,
    DiagnosticRoute: crate::DiagnosticRoute<FixedDiagnostic<Role, Worker, Source, Replies>> + Clone,
    LifecycleRoute: FixedLifecycleRoute<Role, Worker> + Clone,
    LifecycleRoute::Sends: behavior::SendsFor<
            FixedSupervisorEvent<
                Role,
                Worker,
                ActionItemResult<RosterPreparation<Source, Role, Worker>>,
                WorkerPreparation<Source, Role, Worker>,
                Replies,
            >,
        >,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
    FixedReplySends<Replies, BehaviorAddr<Worker>, FixedSnapshot<Worker::Protocol>>:
        behavior::SendsFor<
                FixedSupervisorEvent<
                    Role,
                    Worker,
                    ActionItemResult<RosterPreparation<Source, Role, Worker>>,
                    WorkerPreparation<Source, Role, Worker>,
                    Replies,
                >,
            >,
    FixedReplySends<Replies, BehaviorAddr<Worker>, CapabilityResult<Role, Worker::Protocol>>:
        behavior::SendsFor<
                FixedSupervisorEvent<
                    Role,
                    Worker,
                    ActionItemResult<RosterPreparation<Source, Role, Worker>>,
                    WorkerPreparation<Source, Role, Worker>,
                    Replies,
                >,
            >,
{
    type Protocol = MessageProtocol<
        BehaviorAddr<Worker>,
        FixedCommand<BehaviorAddr<Worker>, Role, Worker::Protocol, Replies>,
    >;
    type Event = FixedSupervisorEvent<
        Role,
        Worker,
        ActionItemResult<RosterPreparation<Source, Role, Worker>>,
        WorkerPreparation<Source, Role, Worker>,
        Replies,
    >;
    type Sends = FixedSupervisorRequests<
        InterpreterRequests<ObserveChild<Worker::Protocol, ChildHead>>,
        SourceActions<RosterPreparation<Source, Role, Worker>>,
        SourceActions<ProxyOperation<behavior::Here, Worker>>,
        SourceActions<ScheduleAfter>,
        LifecycleRoute::Sends,
        FixedReplySends<Replies, BehaviorAddr<Worker>, FixedSnapshot<Worker::Protocol>>,
        FixedReplySends<Replies, BehaviorAddr<Worker>, CapabilityResult<Role, Worker::Protocol>>,
        InterpreterRequests<
            DiagnosticAction<DiagnosticRoute, FixedDiagnostic<Role, Worker, Source, Replies>>,
        >,
    >;
    type Ph = Never;
    type Error = FixedSupervisorError<
        Role,
        Worker,
        ActionItemResult<RosterPreparation<Source, Role, Worker>>,
        WorkerPreparation<Source, Role, Worker>,
        Replies,
    >;
    type Birth = Births<StableProxy<Worker>>;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        let roster = mem::replace(&mut self.roster, FixedRoster::Stopped);
        match roster.begin(&mut self.creations) {
            Ok((next, observations, proxies)) => {
                self.roster = next;
                let mut sends = FixedSupervisorRequests::empty();
                sends.proxy_observations = InterpreterRequests::new(observations);
                Ok(Actions::new(sends, proxies, Step::Continue))
            }
            Err((roster, rejection)) => {
                self.roster = roster;
                Err(rejection)
            }
        }
    }

    fn transition(&mut self, _: ActiveTurn, input: Self::Event) -> BehaviorActed<Self> {
        let roster = mem::replace(&mut self.roster, FixedRoster::Stopped);
        let acted = match input {
            FixedSupervisorEvent::ProxyCreationsSettled(proxies) => {
                self.accept_proxy_birth(roster, proxies)
            }
            FixedSupervisorEvent::ProxyInputSettled(settlement) => {
                self.accept_proxy_operation(roster, settlement)
            }
            FixedSupervisorEvent::ProxyReported(report) => self.accept_proxy_report(roster, report),
            FixedSupervisorEvent::ProxyDiagnosed(report) => {
                self.roster = roster;
                Err(FixedSupervisorError::InputRejected {
                    input: FixedSupervisorEvent::ProxyDiagnosed(report),
                })
            }
            FixedSupervisorEvent::ProxyStopped(stopped) => self.accept_proxy_exit(roster, stopped),
            FixedSupervisorEvent::WorkerPreparationStarted(started) => {
                self.accept_worker_preparation_start(roster, started)
            }
            FixedSupervisorEvent::WorkerPreparationReturned(returned) => {
                self.accept_worker_preparation_return(roster, returned)
            }
            FixedSupervisorEvent::RestartScheduleSettled(input) => {
                self.accept_restart_schedule(roster, input)
            }
            FixedSupervisorEvent::RestartElapsed(elapsed) => {
                self.accept_restart_elapsed(roster, elapsed)
            }
            FixedSupervisorEvent::Command(User { from, message }) => {
                self.accept_command(roster, from, message)
            }
        };
        let acted = match acted {
            Err(FixedSupervisorError::InputRejected { input }) => self.unexpected_input(input),
            acted => acted,
        };
        self.recover_waiting(acted)
    }
}

#[cfg(test)]
mod tests {
    use super::Strategy;
    use super::config::RosterPosition;

    #[test]
    fn strategy_peer_selection_respects_trigger_position_order() {
        let p0 = RosterPosition::new(0);
        let p1 = RosterPosition::new(1);
        let p2 = RosterPosition::new(2);

        assert!(!Strategy::OneForOne.recovers_peer(p1, p0));
        assert!(!Strategy::OneForOne.recovers_peer(p1, p1));
        assert!(!Strategy::OneForOne.recovers_peer(p1, p2));

        assert!(Strategy::OneForAll.recovers_peer(p1, p0));
        assert!(Strategy::OneForAll.recovers_peer(p1, p1));
        assert!(Strategy::OneForAll.recovers_peer(p1, p2));

        assert!(!Strategy::RestForOne.recovers_peer(p1, p0));
        assert!(!Strategy::RestForOne.recovers_peer(p1, p1));
        assert!(Strategy::RestForOne.recovers_peer(p1, p2));
    }
}

#[cfg(test)]
mod test_worker {
    use behavior::{
        ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase, EndpointAddress,
        MessageProtocol, Never, NoBirths, NoSends, Protocol, User,
    };

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub(super) struct StartupAddress(pub(super) u64);
    impl Address for StartupAddress {
        type Nonce = u64;
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub(super) struct StartupEndpoint(pub(super) u64);
    impl EndpointAddress for StartupAddress {
        type Established<P>
            = StartupEndpoint
        where
            P: Protocol<Addr = Self>;
        type Installed<B>
            = StartupEndpoint
        where
            B: Behavior<Protocol: Protocol<Addr = Self>>;
        fn recipient<B>(installed: &Self::Installed<B>) -> Self::Established<B::Protocol>
        where
            B: Behavior<Protocol: Protocol<Addr = Self>>,
        {
            *installed
        }
        fn address<P>(endpoint: &StartupEndpoint) -> Self
        where
            P: Protocol<Addr = Self>,
        {
            StartupAddress(endpoint.0)
        }
    }

    pub(super) struct StartupWorker;
    impl BehaviorBase for StartupWorker {
        type Base = Self;
        fn base(&self) -> &Self::Base {
            self
        }
    }
    impl Behavior for StartupWorker {
        type Protocol = MessageProtocol<StartupAddress, Never>;
        type Event = User<StartupAddress, Never>;
        type Sends = NoSends;
        type Ph = Never;
        type Error = Never;
        type Birth = NoBirths;
        fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
            match event.message {}
        }
    }
}
