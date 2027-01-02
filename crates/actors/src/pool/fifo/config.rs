//! Complete construction inputs and rejection for a FIFO worker pool.

use core::convert::Infallible;
use core::marker::PhantomData;

use behavior::{
    Address, Behavior, BehaviorAddr, EndpointAddress, EstablishedRecipient, MessageProtocol,
};

use super::{FifoOutcome, FifoPool, PoolState};
use crate::diagnostic::DiagnosticDisposition;
use crate::lifecycle::ActorDrainPolicy;
use crate::pool::worker::PoolCore;
use crate::pool::{Assignment, BacklogCapacity, PoolRecovery, QueueDwell};
use crate::worker::{InitialWorkerPreparation, InitialWorkerRejection, prepare_initial_workers};
use crate::worker::{OrderedRoles, StartupLimit};

/// Default customer selector resolving to [`EstablishedRecipient`].
#[doc(hidden)]
pub struct DefaultFifoCustomer;

/// Explicit customer selector resolving to `Customer`.
#[doc(hidden)]
pub struct CustomFifoCustomer<Customer>(PhantomData<fn() -> Customer>);

/// Type-level selector mapping a builder's customer choice to a concrete sink.
#[doc(hidden)]
pub trait SelectFifoCustomer<A, Role, Job, WorkerResult>
where
    A: Address + EndpointAddress,
{
    type Customer;
}

impl<A, Role, Job, WorkerResult> SelectFifoCustomer<A, Role, Job, WorkerResult>
    for DefaultFifoCustomer
where
    A: Address + EndpointAddress,
{
    type Customer = EstablishedRecipient<MessageProtocol<A, FifoOutcome<Role, Job, WorkerResult>>>;
}

impl<A, Role, Job, WorkerResult, Customer> SelectFifoCustomer<A, Role, Job, WorkerResult>
    for CustomFifoCustomer<Customer>
where
    A: Address + EndpointAddress,
{
    type Customer = Customer;
}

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
/// let config = behavior_actors::pool::fifo::Config {
///     startup: behavior_actors::pool::BacklogCapacity::new(4),
///     recovery: behavior_actors::pool::PoolRecovery::<behavior::Never>::temporary(
///         behavior_actors::pool::PoolFailureReaction::RetireRole,
///     ),
///     backlog: behavior_actors::pool::BacklogCapacity::new(4),
///     dwell: None,
///     shutdown: behavior_actors::lifecycle::ActorDrainPolicy::WaitForActorGraph,
///     diagnostics: behavior_actors::diagnostic::DiagnosticDisposition::terminate(),
/// };
/// ```
pub struct Config<Source, DiagnosticRoute> {
    /// Bound concurrent worker startup.
    pub startup: StartupLimit,
    /// Select eligibility, worker source and recovery failure policy.
    pub recovery: PoolRecovery<Source>,
    /// Bound waiting jobs in the shared admission-order backlog.
    pub backlog: BacklogCapacity,
    /// Bound how long an accepted job may wait for a worker, if at all.
    pub dwell: Option<QueueDwell>,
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
    Rejection,
    Source,
    DiagnosticRoute,
    Lifecycle = Infallible,
> {
    /// Complete initial-worker rejection.
    pub workers: InitialWorkerRejection<Factory, Role, W, Rejection>,
    /// Complete named choices, unchanged from construction.
    pub config: Config<Source, DiagnosticRoute>,
    /// Lifecycle route given to [`FifoBuilder::publish_lifecycle`], if any.
    pub lifecycle: Option<Lifecycle>,
}

/// Own the complete pool inputs until ordered worker preparation is requested.
///
/// Construction performs no work.
pub struct FifoBuilder<
    Factory,
    Role,
    Source,
    DiagnosticRoute,
    Lifecycle = Infallible,
    CustomerChoice = DefaultFifoCustomer,
> {
    factory: Factory,
    roles: OrderedRoles<Role>,
    config: Config<Source, DiagnosticRoute>,
    lifecycle: Option<Lifecycle>,
    customer: PhantomData<fn() -> CustomerChoice>,
}

/// Begin pool construction with named policies and exact customer replies.
///
/// The factory accepts a borrowed role. Its parameter and return types are
/// inferred here; preparation runs only when [`FifoBuilder::build`] is called.
///
/// # Panics
///
/// Staging the builder does not panic; [`FifoBuilder::build`] panics only if a
/// process-wide `u64` pool, role, or worker provenance counter is exhausted.
#[must_use]
pub fn new<Factory, Role, Source, DiagnosticRoute, Preparation>(
    factory: Factory,
    roles: OrderedRoles<Role>,
    config: Config<Source, DiagnosticRoute>,
) -> FifoBuilder<Factory, Role, Source, DiagnosticRoute>
where
    Factory: FnMut(&Role) -> Preparation,
{
    FifoBuilder {
        factory,
        roles,
        config,
        lifecycle: None,
        customer: PhantomData,
    }
}

impl<Factory, Role, Source, DiagnosticRoute, CustomerChoice>
    FifoBuilder<Factory, Role, Source, DiagnosticRoute, Infallible, CustomerChoice>
{
    /// Publish [`PoolLifecycle`](crate::pool::PoolLifecycle) messages through
    /// one typed route.
    ///
    /// Without this choice the pool has no lifecycle lane and sends nothing.
    #[must_use]
    pub fn publish_lifecycle<Route>(
        self,
        route: Route,
    ) -> FifoBuilder<Factory, Role, Source, DiagnosticRoute, Route, CustomerChoice> {
        FifoBuilder {
            factory: self.factory,
            roles: self.roles,
            config: self.config,
            lifecycle: Some(route),
            customer: PhantomData,
        }
    }
}

impl<Factory, Role, Source, DiagnosticRoute, Lifecycle, CustomerChoice>
    FifoBuilder<Factory, Role, Source, DiagnosticRoute, Lifecycle, CustomerChoice>
{
    /// Select an unsealed [`CustomerSink`](crate::CustomerSink) for accepted,
    /// rejected, and terminal outcomes.
    #[must_use]
    pub fn with_customer<NextCustomer>(
        self,
    ) -> FifoBuilder<
        Factory,
        Role,
        Source,
        DiagnosticRoute,
        Lifecycle,
        CustomFifoCustomer<NextCustomer>,
    > {
        FifoBuilder {
            factory: self.factory,
            roles: self.roles,
            config: self.config,
            lifecycle: self.lifecycle,
            customer: PhantomData,
        }
    }

    /// Prepare every worker in declaration order or return complete custody.
    ///
    /// Workers may emit ordinary business sends alongside assignment completion.
    /// Construction infers the result from an unambiguous completion lane, including
    /// named products and wrappers.
    ///
    /// The factory may return `WorkerSubmission` directly or a fallible
    /// `Result`. Rejection preserves the factory, prepared prefix, rejected
    /// role and reason, untouched suffix and policies.
    ///
    /// # Panics
    ///
    /// Panics only if a process-wide `u64` pool, role, or worker provenance
    /// counter is exhausted.
    pub fn build<W, Preparation, Job, WorkerResult, Path>(
        self,
    ) -> Result<
        FifoPool<
            Role,
            W,
            Source,
            DiagnosticRoute,
            Job,
            WorkerResult,
            Lifecycle,
            <CustomerChoice as SelectFifoCustomer<BehaviorAddr<W>, Role, Job, WorkerResult>>::Customer,
        >,
        FifoConstructionRejected<
            Factory,
            Role,
            W,
            Preparation::Rejection,
            Source,
            DiagnosticRoute,
            Lifecycle,
        >,
    >
    where
        Factory: FnMut(&Role) -> Preparation,
        Preparation: InitialWorkerPreparation<Worker = W>,
        Role: Eq,
        W: Behavior,
        W::Protocol: behavior::Protocol<Msg = Assignment<Job>>,
        W::Sends:
            behavior::SendInput<behavior::ReportToParent<super::Completion<WorkerResult>>, Path>,
        WorkerResult: Send,
        BehaviorAddr<W>: EndpointAddress,
        CustomerChoice: SelectFifoCustomer<BehaviorAddr<W>, Role, Job, WorkerResult>,
{
        let Self {
            factory,
            roles,
            config,
            lifecycle,
            customer: _,
        } = self;
        let prepared = match prepare_initial_workers(factory, roles) {
            Ok(prepared) => prepared,
            Err(workers) => {
                return Err(FifoConstructionRejected {
                    workers,
                    config,
                    lifecycle,
                });
            }
        };
        let Config {
            startup,
            recovery,
            backlog,
            dwell,
            shutdown: actor_drain,
            diagnostics,
        } = config;
        Ok(FifoPool {
            state: PoolState::Constructed(prepared),
            core: PoolCore::new(startup, recovery, dwell, actor_drain),
            backlog,
            diagnostics,
            lifecycle,
            customer: PhantomData,
        })
    }
}
