//! Complete construction inputs and rejection for a FIFO worker pool.

use core::convert::Infallible;
use core::marker::PhantomData;

use crate::composition::replies::{ExactReplies, MixedReplies, ReplyRoutes};
use behavior::{Behavior, BehaviorAddr, EndpointAddress};

use super::{AcceptedJobSequence, AssignmentSequence, FifoPool, PoolState, ShutdownSequence};
use crate::diagnostic::DiagnosticDisposition;
use crate::lifecycle::ActorDrainPolicy;
use crate::templates::pool::{
    Assignment, BacklogCapacity, DwellClock, InterruptionPolicy, PoolRecovery, QueueDwell,
};
use crate::templates::worker::{
    InitialWorkerPreparation, InitialWorkerRejection, prepare_initial_workers,
};
use crate::worker::{OrderedRoles, StartupLimit};

/// Named choices for one direct-worker FIFO pool.
///
/// The factory and ordered roster remain separate construction inputs. Initial
/// preparation either succeeds for every worker or returns this complete product
/// with the prepared prefix, rejected role and untouched suffix. Validated
/// startup and capacity values retain their existing meanings.
///
/// Backlog capacity cannot stand in for startup capacity:
///
/// ```compile_fail,E0308
/// let config = behavior_actors::pool::queue::Config {
///     startup: behavior_actors::pool::BacklogCapacity::new(4),
///     recovery: behavior_actors::pool::PoolRecovery::temporary(
///         behavior_actors::pool::PoolFailureReaction::RetireRole,
///     ),
///     backlog: behavior_actors::pool::BacklogCapacity::new(4),
///     dwell: None,
///     interruption: behavior_actors::pool::RetryOnInterruption,
///     shutdown: behavior_actors::lifecycle::ActorDrainPolicy::WaitForActorGraph,
///     diagnostics: behavior_actors::diagnostic::DiagnosticDisposition::terminate(),
/// };
/// ```
pub struct Config<Source, DiagnosticRoute, Policy> {
    /// Bound concurrent worker startup.
    pub startup: StartupLimit,
    /// Select eligibility, worker source and recovery failure policy.
    pub recovery: PoolRecovery<Source>,
    /// Bound waiting jobs in the shared admission-order backlog.
    pub backlog: BacklogCapacity,
    /// Bound how long an accepted job may wait for a worker, if at all.
    pub dwell: Option<QueueDwell>,
    /// Select whether interrupted jobs fail or run again.
    pub interruption: Policy,
    /// Select how the worker graph drains during shutdown.
    pub shutdown: ActorDrainPolicy,
    /// Deliver complete diagnostics through a typed route or terminate.
    pub diagnostics: DiagnosticDisposition<DiagnosticRoute>,
}

/// Complete custody when initial worker preparation rejects.
pub struct FifoConstructionRejected<
    Factory,
    Role,
    W,
    P,
    Rejection,
    Source,
    DiagnosticRoute,
    Replies,
    Policy,
    Lifecycle = Infallible,
> {
    /// Complete initial-worker rejection.
    pub workers: InitialWorkerRejection<Factory, Role, W, P, Rejection>,
    /// Complete named choices, unchanged from construction.
    pub config: Config<Source, DiagnosticRoute, Policy>,
    /// Lifecycle route given to [`FifoBuilder::publish_lifecycle`], if any.
    pub lifecycle: Option<Lifecycle>,
    replies: PhantomData<fn() -> Replies>,
}

/// Own the complete pool inputs until ordered worker preparation is requested.
///
/// Construction performs no work. The selected reply family fixes the eventual
/// command and send capabilities without a caller-supplied route marker.
pub struct FifoBuilder<
    Factory,
    Role,
    Source,
    DiagnosticRoute,
    Replies,
    Policy,
    Lifecycle = Infallible,
> {
    factory: Factory,
    roles: OrderedRoles<Role>,
    config: Config<Source, DiagnosticRoute, Policy>,
    lifecycle: Option<Lifecycle>,
    replies: PhantomData<fn() -> Replies>,
}

/// Begin pool construction with named policies and exact customer replies.
///
/// The factory accepts a borrowed role. Its parameter and return types are
/// inferred here; preparation runs only when [`FifoBuilder::build`] is called.
#[must_use]
pub fn new<Factory, Role, Source, DiagnosticRoute, Policy, Preparation>(
    factory: Factory,
    roles: OrderedRoles<Role>,
    config: Config<Source, DiagnosticRoute, Policy>,
) -> FifoBuilder<Factory, Role, Source, DiagnosticRoute, ExactReplies, Policy>
where
    Factory: FnMut(&Role) -> Preparation,
{
    FifoBuilder {
        factory,
        roles,
        config,
        lifecycle: None,
        replies: PhantomData,
    }
}

impl<Factory, Role, Source, DiagnosticRoute, Replies, Policy>
    FifoBuilder<Factory, Role, Source, DiagnosticRoute, Replies, Policy>
{
    /// Publish [`PoolLifecycle`](crate::pool::PoolLifecycle) messages through
    /// one typed route.
    ///
    /// Without this choice the pool has no lifecycle lane and sends nothing.
    #[must_use]
    pub fn publish_lifecycle<Route>(
        self,
        route: Route,
    ) -> FifoBuilder<Factory, Role, Source, DiagnosticRoute, Replies, Policy, Route> {
        FifoBuilder {
            factory: self.factory,
            roles: self.roles,
            config: self.config,
            lifecycle: Some(route),
            replies: PhantomData,
        }
    }
}

impl<Factory, Role, Source, DiagnosticRoute, Policy, Lifecycle>
    FifoBuilder<Factory, Role, Source, DiagnosticRoute, ExactReplies, Policy, Lifecycle>
{
    /// Accept actor addresses as well as direct recipients for customer replies.
    ///
    /// This changes the concrete command and send types. Interpreters must
    /// host the corresponding reply protocol for address delivery.
    #[must_use]
    pub fn replies_by_address(
        self,
    ) -> FifoBuilder<Factory, Role, Source, DiagnosticRoute, MixedReplies, Policy, Lifecycle> {
        FifoBuilder {
            factory: self.factory,
            roles: self.roles,
            config: self.config,
            lifecycle: self.lifecycle,
            replies: PhantomData,
        }
    }
}

impl<Factory, Role, Source, DiagnosticRoute, Replies: ReplyRoutes, Policy, Lifecycle>
    FifoBuilder<Factory, Role, Source, DiagnosticRoute, Replies, Policy, Lifecycle>
{
    /// Prepare every worker in declaration order or return complete custody.
    ///
    /// Workers may emit ordinary business sends alongside assignment completion.
    /// Construction infers the result from an unambiguous completion lane, including
    /// named products and wrappers.
    ///
    /// The factory may return `WorkerSubmission` directly or a fallible
    /// `Result`. Rejection preserves the factory, prepared prefix, rejected
    /// role and reason, untouched suffix, policies and reply capability choice.
    pub fn build<W, P, Preparation, Job, WorkerResult, Path>(
        self,
    ) -> Result<
        FifoPool<
            Role,
            W,
            P,
            Source,
            DiagnosticRoute,
            Job,
            WorkerResult,
            Replies,
            Policy,
            Lifecycle,
        >,
        FifoConstructionRejected<
            Factory,
            Role,
            W,
            P,
            Preparation::Rejection,
            Source,
            DiagnosticRoute,
            Replies,
            Policy,
            Lifecycle,
        >,
    >
    where
        Factory: FnMut(&Role) -> Preparation,
        Preparation: InitialWorkerPreparation<Worker = W, Plan = P>,
        Role: Eq,
        W: Behavior,
        W::Protocol: behavior::Protocol<Msg = Assignment<Job>>,
        W::Sends:
            behavior::SendInput<behavior::ReportToParent<super::Completion<WorkerResult>>, Path>,
        WorkerResult: Send,
        BehaviorAddr<W>: EndpointAddress,
        Policy: InterruptionPolicy<Job>,
    {
        let Self {
            factory,
            roles,
            config,
            lifecycle,
            replies: _,
        } = self;
        let prepared = match prepare_initial_workers(factory, roles) {
            Ok(prepared) => prepared,
            Err(workers) => {
                return Err(FifoConstructionRejected {
                    workers,
                    config,
                    lifecycle,
                    replies: PhantomData,
                });
            }
        };
        let Config {
            startup,
            recovery,
            backlog,
            dwell,
            interruption: _,
            shutdown: actor_drain,
            diagnostics,
        } = config;
        Ok(FifoPool {
            state: PoolState::Constructed(prepared),
            startup,
            recovery: recovery.into(),
            restarts: crate::templates::restart::RestartBudget::empty(),
            backlog,
            interruption: PhantomData,
            clock: DwellClock::new(dwell),
            actor_drain,
            diagnostics,
            lifecycle,
            creations: behavior::CreationSequence::new(),
            jobs: AcceptedJobSequence::new(),
            assignments: AssignmentSequence::new(),
            shutdowns: ShutdownSequence::new(),
            next_restart_timer: 1,
        })
    }
}
