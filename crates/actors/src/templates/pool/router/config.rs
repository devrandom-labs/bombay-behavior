//! Complete construction choices and refusal for a keyed worker router.

use core::marker::PhantomData;

use behavior::{Behavior, BehaviorAddr, CreationSequence, EndpointAddress, Protocol};

use super::{
    AcceptedJobSequence, AssignmentSequence, BindingCapacity, KeyedPool, KeyedPoolState,
    SelectRole, ShutdownSequence,
};
use crate::diagnostic::DiagnosticDisposition;
use crate::lifecycle::ActorDrainPolicy;
use crate::pool::{Assignment, BacklogCapacity, InterruptionPolicy, PoolRecovery, QueueDwell};
use crate::templates::pool::DwellClock;
use crate::templates::worker::{
    InitialWorkerPreparation, InitialWorkerRejection, prepare_initial_workers,
};
use crate::worker::{OrderedRoles, StartupLimit};

/// Named choices for one direct-worker pool with per-role queues and key affinity.
///
/// The worker factory, ordered roster and key selector remain separate inputs.
/// Preparation either succeeds for every worker or returns this complete product
/// with the original selector, prepared prefix, refused role and untouched suffix.
/// Backlog and binding capacities retain their distinct validated meanings.
pub struct Config<Source, Diagnostics, Policy> {
    /// Bound concurrent worker startup.
    pub startup: StartupLimit,
    /// Select eligibility, worker source and recovery failure policy.
    pub recovery: PoolRecovery<Source>,
    /// Bound waiting jobs in each role's queue.
    pub backlog: BacklogCapacity,
    /// Bound how long an accepted job may wait for a worker, if at all.
    pub dwell: Option<QueueDwell>,
    /// Bound the number of retained key-to-role bindings.
    pub bindings: BindingCapacity,
    /// Select whether interrupted jobs fail or run again.
    pub interruption: Policy,
    /// Select how the worker graph drains during shutdown.
    pub shutdown: ActorDrainPolicy,
    /// Deliver complete diagnostics through a typed route or terminate.
    pub diagnostics: DiagnosticDisposition<Diagnostics>,
}

/// Complete custody when initial keyed-worker preparation rejects.
pub struct KeyedConstructionRejected<
    Factory,
    Selector,
    Role,
    W,
    P,
    Rejection,
    Source,
    Diagnostics,
    Policy,
> {
    /// Complete initial-worker rejection.
    pub workers: InitialWorkerRejection<Factory, Role, W, P, Rejection>,
    /// Complete key selector.
    pub selector: Selector,
    /// Complete named choices, unchanged from construction.
    pub config: Config<Source, Diagnostics, Policy>,
}

impl<Role, W, P, Source, Selector, Diagnostics, Key, Job, WorkerResult, Policy>
    KeyedPool<Role, W, P, Source, Selector, Diagnostics, Key, Job, WorkerResult, Policy>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    Policy: InterruptionPolicy<Job>,
{
    /// Publish [`PoolLifecycle`](crate::pool::PoolLifecycle) messages through
    /// one typed route.
    ///
    /// Without this choice the pool has no lifecycle lane and sends nothing.
    /// Choose the route before the pool is initialized.
    #[must_use]
    pub fn publish_lifecycle<Route>(
        self,
        route: Route,
    ) -> KeyedPool<Role, W, P, Source, Selector, Diagnostics, Key, Job, WorkerResult, Policy, Route>
    {
        KeyedPool {
            state: self.state,
            selector: self.selector,
            startup: self.startup,
            recovery: self.recovery,
            restarts: self.restarts,
            backlog: self.backlog,
            binding_capacity: self.binding_capacity,
            interruption: PhantomData,
            clock: self.clock,
            actor_drain: self.actor_drain,
            diagnostics: self.diagnostics,
            lifecycle: Some(route),
            creations: self.creations,
            jobs: self.jobs,
            assignments: self.assignments,
            shutdowns: self.shutdowns,
            next_restart_timer: self.next_restart_timer,
        }
    }
}

/// Construct one keyed pool after preparing every declared worker in order.
///
/// Workers may emit ordinary business sends alongside assignment completion.
/// Construction infers the result from an unambiguous completion lane, including
/// named products and wrappers.
/// The factory may return `WorkerSubmission` directly or a fallible `Result`.
/// Rejection returns the original factory, prepared prefix, role, refusal and
/// untouched suffix together with the selector and every construction policy.
pub fn new<
    Factory,
    Selector,
    Role,
    W,
    P,
    Preparation,
    Source,
    Diagnostics,
    Key,
    Job,
    WorkerResult,
    Policy,
    Path,
>(
    factory: Factory,
    roles: OrderedRoles<Role>,
    selector: Selector,
    config: Config<Source, Diagnostics, Policy>,
) -> Result<
    KeyedPool<Role, W, P, Source, Selector, Diagnostics, Key, Job, WorkerResult, Policy>,
    KeyedConstructionRejected<
        Factory,
        Selector,
        Role,
        W,
        P,
        Preparation::Rejection,
        Source,
        Diagnostics,
        Policy,
    >,
>
where
    Factory: FnMut(&Role) -> Preparation,
    Preparation: InitialWorkerPreparation<Worker = W, Plan = P>,
    Selector: SelectRole<Key, Role>,
    Policy: InterruptionPolicy<Job>,
    Role: Eq,
    W: Behavior,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    W::Sends:
        behavior::SendInput<behavior::ReportToParent<crate::pool::Completion<WorkerResult>>, Path>,
    WorkerResult: Send,
    BehaviorAddr<W>: EndpointAddress,
{
    let prepared = match prepare_initial_workers(factory, roles) {
        Ok(prepared) => prepared,
        Err(workers) => {
            return Err(KeyedConstructionRejected {
                workers,
                selector,
                config,
            });
        }
    };
    let Config {
        startup,
        recovery,
        backlog,
        dwell,
        bindings: binding_capacity,
        interruption: _,
        shutdown: actor_drain,
        diagnostics,
    } = config;
    Ok(KeyedPool {
        state: KeyedPoolState::Constructed(prepared),
        selector,
        startup,
        recovery: recovery.into(),
        restarts: crate::templates::restart::RestartBudget::empty(),
        backlog,
        binding_capacity,
        interruption: PhantomData,
        clock: DwellClock::new(dwell),
        actor_drain,
        diagnostics,
        lifecycle: None,
        creations: CreationSequence::new(),
        jobs: AcceptedJobSequence::new(),
        assignments: AssignmentSequence::new(),
        shutdowns: ShutdownSequence::new(),
        next_restart_timer: 1,
    })
}
