//! Complete construction choices and refusal for a keyed worker router.

use core::convert::Infallible;
use core::marker::PhantomData;

use behavior::{
    Address, Behavior, BehaviorAddr, EndpointAddress, MessageProtocol, Protocol, ReplyRoute,
};

use super::{BindingCapacity, KeyedOutcome, KeyedPool, KeyedPoolState, SelectRole};
use crate::EstablishedReplies;
use crate::diagnostic::DiagnosticDisposition;
use crate::lifecycle::ActorDrainPolicy;
use crate::pool::worker::PoolCore;
use crate::pool::{Assignment, BacklogCapacity, PoolRecovery, QueueDwell};
use crate::worker::{InitialWorkerPreparation, InitialWorkerRejection, prepare_initial_workers};
use crate::worker::{OrderedRoles, StartupLimit};

/// Default customer selector resolving to [`ReplyRoute`].
#[doc(hidden)]
pub struct DefaultKeyedCustomer;

/// Explicit customer selector resolving to `Customer`.
#[doc(hidden)]
pub struct CustomKeyedCustomer<Customer>(PhantomData<fn() -> Customer>);

/// Type-level selector mapping a keyed builder's customer choice to a concrete sink.
#[doc(hidden)]
pub trait SelectKeyedCustomer<A, Key, Role, Job, WorkerResult>
where
    A: Address + EndpointAddress,
{
    type Customer;
}

impl<A, Key, Role, Job, WorkerResult> SelectKeyedCustomer<A, Key, Role, Job, WorkerResult>
    for DefaultKeyedCustomer
where
    A: Address + EndpointAddress,
{
    type Customer = ReplyRoute<MessageProtocol<A, KeyedOutcome<Key, Role, Job, WorkerResult>>>;
}

impl<A, Key, Role, Job, WorkerResult, Customer> SelectKeyedCustomer<A, Key, Role, Job, WorkerResult>
    for CustomKeyedCustomer<Customer>
where
    A: Address + EndpointAddress,
{
    type Customer = Customer;
}

/// Named choices for one direct-worker pool with per-role queues and key affinity.
///
/// The worker factory, ordered roster and key selector remain separate inputs.
/// Preparation either succeeds for every worker or returns this complete product
/// with the original selector, prepared prefix, refused role and untouched suffix.
/// Backlog and binding capacities retain their distinct validated meanings.
pub struct Config<Source, Diagnostics> {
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
    Rejection,
    Source,
    Diagnostics,
    Lifecycle = Infallible,
> {
    /// Complete initial-worker rejection.
    pub workers: InitialWorkerRejection<Factory, Role, W, Rejection>,
    /// Complete key selector.
    pub selector: Selector,
    /// Complete named choices, unchanged from construction.
    pub config: Config<Source, Diagnostics>,
    /// Lifecycle route given to [`KeyedBuilder::publish_lifecycle`], if any.
    pub lifecycle: Option<Lifecycle>,
}

/// Own the complete keyed-pool inputs until ordered worker preparation is requested.
pub struct KeyedBuilder<
    Factory,
    Selector,
    Role,
    Source,
    Diagnostics,
    Lifecycle = Infallible,
    CustomerChoice = DefaultKeyedCustomer,
    Replies = EstablishedReplies,
> {
    factory: Factory,
    roles: OrderedRoles<Role>,
    selector: Selector,
    config: Config<Source, Diagnostics>,
    lifecycle: Option<Lifecycle>,
    channels: PhantomData<fn() -> (CustomerChoice, Replies)>,
}

/// Begin keyed-pool construction with configurable lifecycle, customer, and reply channels.
///
/// # Panics
///
/// Staging the builder does not panic; [`KeyedBuilder::build`] panics only if a
/// process-wide `u64` pool, role, or worker provenance counter is exhausted.
#[must_use]
pub fn builder<Factory, Selector, Role, Source, Diagnostics, Preparation>(
    factory: Factory,
    roles: OrderedRoles<Role>,
    selector: Selector,
    config: Config<Source, Diagnostics>,
) -> KeyedBuilder<Factory, Selector, Role, Source, Diagnostics>
where
    Factory: FnMut(&Role) -> Preparation,
{
    KeyedBuilder {
        factory,
        roles,
        selector,
        config,
        lifecycle: None,
        channels: PhantomData,
    }
}

impl<Factory, Selector, Role, Source, Diagnostics, CustomerChoice, Replies>
    KeyedBuilder<Factory, Selector, Role, Source, Diagnostics, Infallible, CustomerChoice, Replies>
{
    /// Publish [`PoolLifecycle`](crate::pool::PoolLifecycle) messages through
    /// one typed route.
    #[must_use]
    pub fn publish_lifecycle<Route>(
        self,
        route: Route,
    ) -> KeyedBuilder<Factory, Selector, Role, Source, Diagnostics, Route, CustomerChoice, Replies>
    {
        KeyedBuilder {
            factory: self.factory,
            roles: self.roles,
            selector: self.selector,
            config: self.config,
            lifecycle: Some(route),
            channels: PhantomData,
        }
    }
}

impl<Factory, Selector, Role, Source, Diagnostics, Lifecycle, CustomerChoice, Replies>
    KeyedBuilder<Factory, Selector, Role, Source, Diagnostics, Lifecycle, CustomerChoice, Replies>
{
    /// Select an unsealed [`CustomerSink`](crate::CustomerSink) for accepted,
    /// rejected, and terminal keyed outcomes.
    #[must_use]
    pub fn with_customer<NextCustomer>(
        self,
    ) -> KeyedBuilder<
        Factory,
        Selector,
        Role,
        Source,
        Diagnostics,
        Lifecycle,
        CustomKeyedCustomer<NextCustomer>,
        Replies,
    > {
        KeyedBuilder {
            factory: self.factory,
            roles: self.roles,
            selector: self.selector,
            config: self.config,
            lifecycle: self.lifecycle,
            channels: PhantomData,
        }
    }

    /// Select the [`ReplyChannel`](crate::ReplyChannel) used for binding management replies.
    #[must_use]
    pub fn with_replies<NextReplies>(
        self,
    ) -> KeyedBuilder<
        Factory,
        Selector,
        Role,
        Source,
        Diagnostics,
        Lifecycle,
        CustomerChoice,
        NextReplies,
    > {
        KeyedBuilder {
            factory: self.factory,
            roles: self.roles,
            selector: self.selector,
            config: self.config,
            lifecycle: self.lifecycle,
            channels: PhantomData,
        }
    }

    /// Prepare every declared worker in order or return complete custody.
    ///
    /// # Panics
    ///
    /// Panics only if a process-wide `u64` pool, role, or worker provenance
    /// counter is exhausted.
    pub fn build<W, Preparation, Key, Job, WorkerResult, Path>(
        self,
    ) -> Result<
        KeyedPool<
            Role,
            W,
            Source,
            Selector,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            <CustomerChoice as SelectKeyedCustomer<
                BehaviorAddr<W>,
                Key,
                Role,
                Job,
                WorkerResult,
            >>::Customer,
            Replies,
        >,
        KeyedConstructionRejected<
            Factory,
            Selector,
            Role,
            W,
            Preparation::Rejection,
            Source,
            Diagnostics,
            Lifecycle,
        >,
    >
    where
        Factory: FnMut(&Role) -> Preparation,
        Preparation: InitialWorkerPreparation<Worker = W>,
        Selector: SelectRole<Key, Role>,
        Role: Eq,
        W: Behavior,
        W::Protocol: Protocol<Msg = Assignment<Job>>,
        W::Sends: behavior::SendInput<
                behavior::ReportToParent<crate::pool::Completion<WorkerResult>>,
                Path,
            >,
        WorkerResult: Send,
        BehaviorAddr<W>: EndpointAddress,
        CustomerChoice: SelectKeyedCustomer<BehaviorAddr<W>, Key, Role, Job, WorkerResult>,
    {
        let Self {
            factory,
            roles,
            selector,
            config,
            lifecycle,
            channels: _,
        } = self;
        let prepared = match prepare_initial_workers(factory, roles) {
            Ok(prepared) => prepared,
            Err(workers) => {
                return Err(KeyedConstructionRejected {
                    workers,
                    selector,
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
            bindings: binding_capacity,
            shutdown: actor_drain,
            diagnostics,
        } = config;
        Ok(KeyedPool {
            state: KeyedPoolState::Constructed(prepared),
            selector,
            core: PoolCore::new(startup, recovery, dwell, actor_drain),
            backlog,
            binding_capacity,
            diagnostics,
            lifecycle,
            channels: PhantomData,
        })
    }
}

impl<Role, W, Source, Selector, Diagnostics, Key, Job, WorkerResult, Customer, Replies>
    KeyedPool<
        Role,
        W,
        Source,
        Selector,
        Diagnostics,
        Key,
        Job,
        WorkerResult,
        Infallible,
        Customer,
        Replies,
    >
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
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
    ) -> KeyedPool<
        Role,
        W,
        Source,
        Selector,
        Diagnostics,
        Key,
        Job,
        WorkerResult,
        Route,
        Customer,
        Replies,
    > {
        KeyedPool {
            state: self.state,
            selector: self.selector,
            core: self.core,
            backlog: self.backlog,
            binding_capacity: self.binding_capacity,
            diagnostics: self.diagnostics,
            lifecycle: Some(route),
            channels: PhantomData,
        }
    }
}

impl<Role, W, Source, Selector, Diagnostics, Key, Job, WorkerResult, Lifecycle, Customer, Replies>
    KeyedPool<
        Role,
        W,
        Source,
        Selector,
        Diagnostics,
        Key,
        Job,
        WorkerResult,
        Lifecycle,
        Customer,
        Replies,
    >
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    /// Select the [`ReplyChannel`](crate::ReplyChannel) used for binding management replies.
    #[must_use]
    pub fn with_replies<NextReplies>(
        self,
    ) -> KeyedPool<
        Role,
        W,
        Source,
        Selector,
        Diagnostics,
        Key,
        Job,
        WorkerResult,
        Lifecycle,
        Customer,
        NextReplies,
    > {
        KeyedPool {
            state: self.state,
            selector: self.selector,
            core: self.core,
            backlog: self.backlog,
            binding_capacity: self.binding_capacity,
            diagnostics: self.diagnostics,
            lifecycle: self.lifecycle,
            channels: PhantomData,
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
///
/// # Panics
///
/// Panics only if a process-wide `u64` pool, role, or worker provenance
/// counter is exhausted.
pub fn new<
    Factory,
    Selector,
    Role,
    W,
    Preparation,
    Source,
    Diagnostics,
    Key,
    Job,
    WorkerResult,
    Path,
>(
    factory: Factory,
    roles: OrderedRoles<Role>,
    selector: Selector,
    config: Config<Source, Diagnostics>,
) -> Result<
    KeyedPool<Role, W, Source, Selector, Diagnostics, Key, Job, WorkerResult>,
    KeyedConstructionRejected<
        Factory,
        Selector,
        Role,
        W,
        Preparation::Rejection,
        Source,
        Diagnostics,
    >,
>
where
    Factory: FnMut(&Role) -> Preparation,
    Preparation: InitialWorkerPreparation<Worker = W>,
    Selector: SelectRole<Key, Role>,
    Role: Eq,
    W: Behavior,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    W::Sends:
        behavior::SendInput<behavior::ReportToParent<crate::pool::Completion<WorkerResult>>, Path>,
    WorkerResult: Send,
    BehaviorAddr<W>: EndpointAddress,
{
    builder(factory, roles, selector, config).build()
}
