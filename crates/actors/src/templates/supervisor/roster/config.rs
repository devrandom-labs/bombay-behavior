//! Complete construction inputs and rejection for an ordered supervisor roster.

use core::convert::Infallible;
use core::marker::PhantomData;

use crate::composition::replies::{ExactReplies, MixedReplies, ReplyRoutes};

use behavior::{
    Behavior, BehaviorAddr, CreationSequence, EndpointAddress, EstablishedRecipient, Never,
};

use super::{FailureReaction, FixedRoster, FixedSupervisor, Recovery, SupervisorRecovery};
use crate::diagnostic::DiagnosticDisposition;
use crate::lifecycle::ActorDrainPolicy;
use crate::proxy::StableProxy;
use crate::templates::worker::{
    InitialWorkerPreparation, InitialWorkerRejection, WorkerSource, prepare_initial_workers,
};
use crate::worker::{OrderedRoles, StartupLimit, StartupPlan};

/// Named choices for one fixed, ordered supervisor roster.
///
/// Construction performs no work. The worker factory and roster remain separate
/// inputs; [`FixedBuilder::build`] either prepares the entire roster or returns
/// this complete configuration with every initial-worker rejection value.
/// Startup, recovery delay, and restart limits retain their validated values.
///
/// Required choices cannot be omitted:
///
/// ```compile_fail,E0063
/// let config = behavior_actors::supervisor::roster::Config {
///     recovery: behavior_actors::supervisor::roster::Recovery::temporary(),
///     failure: behavior_actors::supervisor::roster::FailureReaction::RetireMember,
///     shutdown: behavior_actors::lifecycle::ActorDrainPolicy::WaitForActorGraph,
///     diagnostics: behavior_actors::diagnostic::DiagnosticDisposition::terminate(),
/// };
/// ```
pub struct Config<Source, DiagnosticRoute> {
    /// Bound concurrent worker startup.
    pub startup: StartupLimit,
    /// Select eligibility, worker source, and automatic recovery policy.
    pub recovery: Recovery<Source>,
    /// Select what happens when a roster member becomes unavailable.
    pub failure: FailureReaction,
    /// Select how the actor graph drains during shutdown.
    pub shutdown: ActorDrainPolicy,
    /// Deliver complete diagnostics through a typed route or terminate.
    pub diagnostics: DiagnosticDisposition<DiagnosticRoute>,
}

/// Recover through the same worker source that prepares a [`deferred`] roster.
///
/// That source is affine and is supplied once, to [`deferred`]. This value
/// names it in [`Recovery::permanent`] or [`Recovery::transient`], where a
/// second source would otherwise go.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InitialSource;

mod sealed {
    pub trait DeferredRecovery {}
}

/// Recovery choice that names no second worker source.
///
/// Only [`InitialSource`] and the [`Never`] of [`Recovery::temporary`]
/// implement this sealed trait, so a [`deferred`] roster cannot be given
/// another source that it would have to discard:
///
/// ```compile_fail,E0277
/// struct Source;
/// impl behavior_actors::supervisor::roster::DeferredRecovery for Source {}
/// ```
pub trait DeferredRecovery: sealed::DeferredRecovery {}

impl sealed::DeferredRecovery for InitialSource {}
impl DeferredRecovery for InitialSource {}
impl sealed::DeferredRecovery for Never {}
impl DeferredRecovery for Never {}

/// Inferred construction value that owns every required supervisor input.
///
/// `Factory` supplies the initial workers: the worker function given to
/// [`new`], or the worker source given to [`deferred`].
pub struct FixedBuilder<
    Factory,
    Role,
    Source,
    DiagnosticRoute,
    LifecycleRoute,
    StatusReplies: ReplyRoutes,
    CapabilityReplies: ReplyRoutes,
> {
    factory: Factory,
    roles: OrderedRoles<Role>,
    config: Config<Source, DiagnosticRoute>,
    lifecycle: Option<LifecycleRoute>,
    replies: PhantomData<fn() -> (StatusReplies, CapabilityReplies)>,
}

/// Complete construction custody returned when one worker cannot be prepared.
pub struct FixedConstructionRejected<
    Factory,
    Role,
    Worker,
    Plan,
    Rejection,
    Source,
    DiagnosticRoute,
    LifecycleRoute,
    StatusReplies: ReplyRoutes,
    CapabilityReplies: ReplyRoutes,
> {
    /// Complete initial-worker rejection.
    pub workers: InitialWorkerRejection<Factory, Role, Worker, Plan, Rejection>,
    /// Complete named choices, unchanged from construction.
    pub config: Config<Source, DiagnosticRoute>,
    /// Optional lifecycle route; absence means autonomous operation.
    pub lifecycle: Option<LifecycleRoute>,
    replies: PhantomData<fn() -> (StatusReplies, CapabilityReplies)>,
}

/// Begin a fixed supervisor whose initial workers are prepared before it exists.
///
/// The factory accepts a borrowed role. Its parameter and return types are
/// inferred here; preparation runs only when [`FixedBuilder::build`] is called.
#[must_use]
pub fn new<Factory, Role, Source, DiagnosticRoute, Preparation>(
    factory: Factory,
    roles: OrderedRoles<Role>,
    config: Config<Source, DiagnosticRoute>,
) -> FixedBuilder<Factory, Role, Source, DiagnosticRoute, Infallible, ExactReplies, ExactReplies>
where
    Factory: FnMut(&Role) -> Preparation,
{
    FixedBuilder {
        factory,
        roles,
        config,
        lifecycle: None,
        replies: PhantomData,
    }
}

/// Begin a fixed supervisor whose source prepares workers after every proxy exists.
///
/// The supervisor first creates one stable proxy per role. It then asks
/// `source` for every initial worker in one ordered request whose context is
/// the complete [`EstablishedRoster`](super::EstablishedRoster), so a worker
/// can be built with exact capabilities for its peers.
///
/// `source` is supplied once. [`Recovery::temporary`] uses it only for the
/// initial roster; [`InitialSource`] also recovers through it. A second worker
/// source is rejected at compile time:
///
/// ```compile_fail,E0277
/// struct Source;
/// fn two_sources(
///     config: behavior_actors::supervisor::roster::Config<Source, core::convert::Infallible>,
/// ) {
///     let _ = behavior_actors::supervisor::roster::deferred(
///         Source,
///         behavior_actors::worker::OrderedRoles::single("search"),
///         config,
///     );
/// }
/// ```
#[must_use]
pub fn deferred<Source, Role, Recurrent, DiagnosticRoute>(
    source: Source,
    roles: OrderedRoles<Role>,
    config: Config<Recurrent, DiagnosticRoute>,
) -> FixedBuilder<Source, Role, Recurrent, DiagnosticRoute, Infallible, ExactReplies, ExactReplies>
where
    Recurrent: DeferredRecovery,
{
    FixedBuilder {
        factory: source,
        roles,
        config,
        lifecycle: None,
        replies: PhantomData,
    }
}

impl<
    Factory,
    Role,
    Source,
    DiagnosticRoute,
    StatusReplies: ReplyRoutes,
    CapabilityReplies: ReplyRoutes,
>
    FixedBuilder<
        Factory,
        Role,
        Source,
        DiagnosticRoute,
        Infallible,
        StatusReplies,
        CapabilityReplies,
    >
{
    /// Publish lifecycle events through one typed route.
    #[must_use]
    pub fn publish_lifecycle<Route>(
        self,
        route: Route,
    ) -> FixedBuilder<Factory, Role, Source, DiagnosticRoute, Route, StatusReplies, CapabilityReplies>
    {
        FixedBuilder {
            factory: self.factory,
            roles: self.roles,
            config: self.config,
            lifecycle: Some(route),
            replies: PhantomData,
        }
    }
}

impl<
    Factory,
    Role,
    Source,
    DiagnosticRoute,
    LifecycleRoute,
    StatusReplies: ReplyRoutes,
    CapabilityReplies: ReplyRoutes,
>
    FixedBuilder<
        Factory,
        Role,
        Source,
        DiagnosticRoute,
        LifecycleRoute,
        StatusReplies,
        CapabilityReplies,
    >
{
    /// Prepare every initial worker in declaration order or return all custody.
    /// The factory returns `WorkerSubmission` directly when preparation cannot
    /// fail, or `Result<WorkerSubmission, Rejection>` for an actual refusal.
    /// Its return value determines the rejection type without a separate slot.
    pub fn build<Worker, Plan, Preparation>(
        self,
    ) -> Result<
        FixedSupervisor<
            Role,
            Worker,
            Plan,
            Source,
            DiagnosticRoute,
            LifecycleRoute,
            StatusReplies,
            CapabilityReplies,
        >,
        FixedConstructionRejected<
            Factory,
            Role,
            Worker,
            Plan,
            Preparation::Rejection,
            Source,
            DiagnosticRoute,
            LifecycleRoute,
            StatusReplies,
            CapabilityReplies,
        >,
    >
    where
        Factory: FnMut(&Role) -> Preparation,
        Preparation: InitialWorkerPreparation<Worker = Worker, Plan = Plan>,
        Role: Send + Sync,
        Source: WorkerSource<Role, Worker, Plan>,
        Worker: behavior::Behavior + Send,
        Plan: StartupPlan,
        BehaviorAddr<Worker>: EndpointAddress,
        StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
        EstablishedRecipient<Worker::Protocol>: Send,
    {
        let Self {
            factory,
            roles,
            config,
            lifecycle,
            replies,
        } = self;
        let prepared = match prepare_initial_workers(factory, roles) {
            Ok(prepared) => prepared,
            Err(workers) => {
                return Err(FixedConstructionRejected {
                    workers,
                    config,
                    lifecycle,
                    replies,
                });
            }
        };
        let Config {
            startup,
            recovery,
            failure: failure_reaction,
            shutdown: actor_drain,
            diagnostics,
        } = config;
        Ok(FixedSupervisor {
            roster: FixedRoster::new(prepared),
            creations: CreationSequence::new(),
            startup,
            recovery: recovery.into(),
            failure_reaction,
            actor_drain,
            diagnostics,
            lifecycle,
            replies,
        })
    }

    /// Build a [`deferred`] supervisor.
    ///
    /// Nothing is prepared here, so construction cannot be rejected.
    #[must_use]
    pub fn build_deferred<Worker, Plan>(
        self,
    ) -> FixedSupervisor<
        Role,
        Worker,
        Plan,
        Factory,
        DiagnosticRoute,
        LifecycleRoute,
        StatusReplies,
        CapabilityReplies,
    >
    where
        Factory: WorkerSource<Role, Worker, Plan>,
        Source: DeferredRecovery,
        Role: Send + Sync,
        Worker: behavior::Behavior + Send,
        Plan: StartupPlan,
        BehaviorAddr<Worker>: EndpointAddress,
        StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
        EstablishedRecipient<Worker::Protocol>: Send,
    {
        FixedSupervisor {
            roster: FixedRoster::Deferred(self.roles.into_roles()),
            creations: CreationSequence::new(),
            startup: self.config.startup,
            recovery: SupervisorRecovery::deferred(self.factory, self.config.recovery),
            failure_reaction: self.config.failure,
            actor_drain: self.config.shutdown,
            diagnostics: self.config.diagnostics,
            lifecycle: self.lifecycle,
            replies: self.replies,
        }
    }
}

impl<Factory, Role, Source, DiagnosticRoute, LifecycleRoute, CapabilityReplies: ReplyRoutes>
    FixedBuilder<
        Factory,
        Role,
        Source,
        DiagnosticRoute,
        LifecycleRoute,
        ExactReplies,
        CapabilityReplies,
    >
{
    /// Allow actor addresses as well as direct recipients for status replies.
    /// Address delivery requires the interpreter to host this reply protocol.
    #[must_use]
    pub fn status_by_address(
        self,
    ) -> FixedBuilder<
        Factory,
        Role,
        Source,
        DiagnosticRoute,
        LifecycleRoute,
        MixedReplies,
        CapabilityReplies,
    > {
        FixedBuilder {
            factory: self.factory,
            roles: self.roles,
            config: self.config,
            lifecycle: self.lifecycle,
            replies: PhantomData,
        }
    }
}

impl<Factory, Role, Source, DiagnosticRoute, LifecycleRoute, StatusReplies: ReplyRoutes>
    FixedBuilder<
        Factory,
        Role,
        Source,
        DiagnosticRoute,
        LifecycleRoute,
        StatusReplies,
        ExactReplies,
    >
{
    /// Allow actor addresses as well as direct recipients for capability replies.
    /// Address delivery requires the interpreter to host this reply protocol.
    #[must_use]
    pub fn capabilities_by_address(
        self,
    ) -> FixedBuilder<
        Factory,
        Role,
        Source,
        DiagnosticRoute,
        LifecycleRoute,
        StatusReplies,
        MixedReplies,
    > {
        FixedBuilder {
            factory: self.factory,
            roles: self.roles,
            config: self.config,
            lifecycle: self.lifecycle,
            replies: PhantomData,
        }
    }
}
