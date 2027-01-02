//! Construction inputs, immutable role positions, and restart-denial mapping for a fixed supervisor.

use core::convert::Infallible;
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use std::time::Instant;

use behavior::{
    Behavior, BehaviorAddr, CreationSequence, EndpointAddress, EstablishedRecipient, Never,
};

use crate::EstablishedReplies;
use crate::diagnostic::DiagnosticDisposition;
use crate::lifecycle::ActorDrainPolicy;
use crate::proxy::StableProxy;
use crate::worker::{
    InitialWorkerPreparation, InitialWorkerRejection, OrderedRoles, RecoveryCount,
    RestartAdmission as SharedRestartAdmission, RestartDenial, RestartLimit, RestartProposal,
    RestartRelease, RestartReleaseFailure, RoleName, StartupLimit, WorkerSource,
    admit_restart as shared_admit_restart, prepare_initial_workers,
};
pub(super) use crate::worker::{RecoveryRelease, RestartBudget};

use super::{FailureReaction, FixedRoster, FixedSupervisor, Recovery, SupervisorRecovery};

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
/// let config = behavior_actors::supervisor::fixed::Config {
///     recovery: behavior_actors::supervisor::fixed::Recovery::temporary(),
///     failure: behavior_actors::supervisor::fixed::FailureReaction::RetireMember,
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
/// impl behavior_actors::supervisor::fixed::DeferredRecovery for Source {}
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
    LifecycleRoute = Infallible,
    Replies = EstablishedReplies,
> {
    factory: Factory,
    roles: OrderedRoles<Role>,
    config: Config<Source, DiagnosticRoute>,
    lifecycle: Option<LifecycleRoute>,
    replies: PhantomData<fn() -> Replies>,
}

/// Complete construction custody returned when one worker cannot be prepared.
pub struct FixedConstructionRejected<
    Factory,
    Role,
    Worker,
    Rejection,
    Source,
    DiagnosticRoute,
    LifecycleRoute,
> {
    /// Complete initial-worker rejection.
    pub workers: InitialWorkerRejection<Factory, Role, Worker, Rejection>,
    /// Complete named choices, unchanged from construction.
    pub config: Config<Source, DiagnosticRoute>,
    /// Optional lifecycle route; absence means autonomous operation.
    pub lifecycle: Option<LifecycleRoute>,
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
) -> FixedBuilder<Factory, Role, Source, DiagnosticRoute, Infallible, EstablishedReplies>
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
///     config: behavior_actors::supervisor::fixed::Config<Source, core::convert::Infallible>,
/// ) {
///     let _ = behavior_actors::supervisor::fixed::deferred(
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
) -> FixedBuilder<Source, Role, Recurrent, DiagnosticRoute, Infallible, EstablishedReplies>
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

impl<Factory, Role, Source, DiagnosticRoute, Replies>
    FixedBuilder<Factory, Role, Source, DiagnosticRoute, Infallible, Replies>
{
    /// Publish lifecycle events through one typed route.
    #[must_use]
    pub fn publish_lifecycle<Route>(
        self,
        route: Route,
    ) -> FixedBuilder<Factory, Role, Source, DiagnosticRoute, Route, Replies> {
        FixedBuilder {
            factory: self.factory,
            roles: self.roles,
            config: self.config,
            lifecycle: Some(route),
            replies: PhantomData,
        }
    }
}

impl<Factory, Role, Source, DiagnosticRoute, LifecycleRoute, Replies>
    FixedBuilder<Factory, Role, Source, DiagnosticRoute, LifecycleRoute, Replies>
{
    /// Select the [`ReplyChannel`](crate::ReplyChannel) used for read-only management replies.
    #[must_use]
    pub fn with_replies<NextReplies>(
        self,
    ) -> FixedBuilder<Factory, Role, Source, DiagnosticRoute, LifecycleRoute, NextReplies> {
        FixedBuilder {
            factory: self.factory,
            roles: self.roles,
            config: self.config,
            lifecycle: self.lifecycle,
            replies: PhantomData,
        }
    }

    /// Prepare every initial worker in declaration order or return all custody.
    /// The factory returns `WorkerSubmission` directly when preparation cannot
    /// fail, or `Result<WorkerSubmission, Rejection>` for an actual refusal.
    /// Its return value determines the rejection type without a separate slot.
    pub fn build<Worker, Preparation>(
        self,
    ) -> Result<
        FixedSupervisor<Role, Worker, Source, DiagnosticRoute, LifecycleRoute, Replies>,
        FixedConstructionRejected<
            Factory,
            Role,
            Worker,
            Preparation::Rejection,
            Source,
            DiagnosticRoute,
            LifecycleRoute,
        >,
    >
    where
        Factory: FnMut(&Role) -> Preparation,
        Preparation: InitialWorkerPreparation<Worker = Worker>,
        Role: Send + Sync,
        Source: WorkerSource<Role, Worker>,
        Worker: behavior::Behavior + Send,
        BehaviorAddr<Worker>: EndpointAddress,
        StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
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
    pub fn build_deferred<Worker>(
        self,
    ) -> FixedSupervisor<Role, Worker, Factory, DiagnosticRoute, LifecycleRoute, Replies>
    where
        Factory: WorkerSource<Role, Worker>,
        Source: DeferredRecovery,
        Role: Send + Sync,
        Worker: behavior::Behavior + Send,
        BehaviorAddr<Worker>: EndpointAddress,
        StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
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

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct RosterPosition(usize);

impl RosterPosition {
    pub(super) const fn new(position: usize) -> Self {
        Self(position)
    }

    pub(super) const fn index(self) -> usize {
        self.0
    }
}

pub(super) struct MemberRole<Role> {
    name: RoleName<Role>,
    recoveries: RecoveryCount,
}

impl<Role> MemberRole<Role> {
    pub(super) fn declared(position: RosterPosition, role: Role) -> Self {
        Self {
            name: RoleName::indexed(position.index(), role),
            recoveries: RecoveryCount::new(),
        }
    }

    pub(super) fn role(&self) -> &Role {
        self.name.role()
    }

    pub(super) const fn position(&self) -> RosterPosition {
        RosterPosition::new(self.name.slot())
    }

    pub(super) fn name(&self) -> RoleName<Role> {
        self.name.clone()
    }

    pub(super) const fn recovery_count(&mut self) -> &mut RecoveryCount {
        &mut self.recoveries
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::worker::RecoveryProposal;

    use super::{MemberRole, RosterPosition};

    struct NonCloneRole<'a> {
        drops: &'a AtomicUsize,
    }

    #[test]
    fn member_keeps_its_declaration_position() {
        let position = RosterPosition::new(2);
        let member = MemberRole::declared(position, "search");

        assert_eq!(member.position(), position);
    }

    impl Drop for NonCloneRole<'_> {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn member_and_outgoing_name_share_one_non_clone_role() {
        let drops = AtomicUsize::new(0);
        let member = MemberRole::declared(RosterPosition::new(0), NonCloneRole { drops: &drops });
        let outgoing = member.name();

        assert!(core::ptr::eq(member.role(), outgoing.role()));
        drop(member);
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        drop(outgoing);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn accepted_recovery_advances_the_members_next_ordinal() {
        let mut member = MemberRole::declared(RosterPosition::new(0), "search");
        let RecoveryProposal::Available(first) = member.recovery_count().propose() else {
            panic!("a new member has its first recovery ordinal")
        };
        assert_eq!(first.ordinal().get(), 1);
        first.accept();

        let RecoveryProposal::Available(second) = member.recovery_count().propose() else {
            panic!("an accepted recovery leaves the next ordinal available")
        };
        assert_eq!(second.ordinal().get(), 2);
        second.decline();
    }
}

/// Exact reason an otherwise prepared fixed-roster recovery was denied.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecoveryDenialReason {
    /// The supervisor cannot issue another non-reused recovery ticket.
    RecoveryTicketsExhausted,
    /// The supervisor cannot issue another non-reused restart-timer identity.
    RestartTimersExhausted,
    /// The active inclusive-window charge plus this request exceeds the limit.
    RestartLimitReached {
        /// Replacement attempts still active inside the configured window.
        active: u32,
        /// Positive replacement count requested by this complete recovery.
        requested: NonZeroUsize,
        /// Configured maximum active replacement count.
        maximum: u32,
    },
    /// The triggering role's checked lifetime recovery count cannot advance.
    RecoveryCountExhausted {
        /// Greatest admitted recovery count representable by this policy.
        admitted: u32,
    },
    /// Checked release-delay calculation failed.
    ReleaseCalculationFailed(RestartReleaseFailure),
}

pub(super) enum RestartAdmission<'a> {
    Proposed(RestartProposal<'a>),
    Denied {
        budget: RestartBudget,
        reason: RecoveryDenialReason,
    },
}

impl RecoveryDenialReason {
    fn restart(reason: RestartDenial) -> Self {
        match reason {
            RestartDenial::RestartLimitReached {
                active,
                requested,
                maximum,
            } => Self::RestartLimitReached {
                active,
                requested,
                maximum,
            },
            RestartDenial::RecoveryCountExhausted { admitted } => {
                Self::RecoveryCountExhausted { admitted }
            }
            RestartDenial::ReleaseCalculationFailed(reason) => {
                Self::ReleaseCalculationFailed(reason)
            }
        }
    }
}

pub(super) fn admit_restart<'a, Role>(
    role: &'a mut MemberRole<Role>,
    budget: RestartBudget,
    limit: RestartLimit,
    release: RestartRelease,
    observed_at: Instant,
    replacements: NonZeroUsize,
) -> RestartAdmission<'a> {
    match shared_admit_restart(
        role.recovery_count(),
        budget,
        limit,
        release,
        observed_at,
        replacements,
    ) {
        SharedRestartAdmission::Proposed(proposal) => RestartAdmission::Proposed(proposal),
        SharedRestartAdmission::Denied { budget, reason } => RestartAdmission::Denied {
            budget,
            reason: RecoveryDenialReason::restart(reason),
        },
    }
}
