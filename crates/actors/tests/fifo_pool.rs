use behavior::{Here, InterpretationProgress};
use behavior_actors::pool::RecoveryPolicy;
mod installed_control;

macro_rules! start_worker_preparation {
    ($pool:expr, $request:expr) => {{
        let (receipt, starting) = $request.start();
        let actions = $pool
            .transition(
                behavior_actors::pool::queue::FifoEvent::WorkerPreparationStarted(
                    behavior::SettledItem::Attempted(behavior::ItemSettlement::Accepted(receipt)),
                ),
            )
            .unwrap_or_else(|error| panic!("worker preparation start failed: {error}"));
        assert!(actions.creates.is_empty());
        starting
    }};
}

use core::ops::ControlFlow;
use std::cell::RefCell;
use std::convert::Infallible;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use behavior::{
    ActionItemResult, Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase,
    BirthProtocol, ChildCreationOutcome, ChildHead, ChildReport, CreationId, CreationSequence,
    CreationSettlement, CreationsSettled, EndpointAddress, ExactDeliveryReason, InterpreterFault,
    InterpreterRequests, ItemSettlement, LogicalDeliveryProtocols, MessageProtocol, Never,
    NoBirthProtocols, NoBirths, Protocol, Recipient, ReportToParent, SettledItem, Step, User,
};
use behavior_actors::composition::replies::{ExactReplies, MixedReplies};
use behavior_actors::diagnostic::{DiagnosticAction, DiagnosticDisposition};
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::queue;
use behavior_actors::pool::queue::{
    AdmissionRejection, AssignedReturnReason, FifoCancelReply, FifoCommand, FifoEvent, FifoOutcome,
    FifoOutcomeKind, FifoPool, QueuedReturnReason,
};
use behavior_actors::pool::{
    Admission, AssignWorker, Assignment, BacklogCapacity, Completion, FailOnInterruption,
    InterruptionPolicy, JobId, PoolFailureReaction, PoolRecovery, RetryOnInterruption,
    SubmissionId,
};
use behavior_actors::worker::{
    ImmediateStartup, OrderedRoles, RestartLimit, RestartRelease, StartWorker, StartupLimit,
    StartupPlan, StartupRejection, WorkerInitializationFailure, WorkerInitializationOutcome,
    WorkerSubmission,
};
use behavior_actors::worker::{PrepareWorkers, WorkerSource};
use behavior_actors::{
    Activate as _, Active, ChildStopped, Crash, EstablishedShutdownResolved, Exit, ReplyDelivery,
    ScheduleAfter, ScheduleAfterRejection, ShutdownRejection, StopOnShutdown,
    SupervisionFailureReason, TimerElapsed, TimerId, TimerScheduled,
};

use assignment_delivery::{AssignmentDeliveryHost, accepted_assignment};

#[path = "support/assignment_delivery.rs"]
mod assignment_delivery;

#[path = "fifo_pool/compile.rs"]
mod compile;
#[path = "fifo_pool/correlation.rs"]
mod correlation;
#[path = "fifo_pool/customer.rs"]
mod customer;
mod direct_pool_customer;
#[path = "fifo_pool/property.rs"]
mod property;
#[path = "fifo_pool/recovery.rs"]
mod recovery;
#[path = "fifo_pool/retirement.rs"]
mod retirement;

#[test]
fn fifo_pool_projects_its_customer_host_from_real_behavior_sends() {
    type ExactPool = FifoPool<
        Role,
        SearchWorker,
        ImmediateStartup,
        Never,
        Infallible,
        u8,
        u16,
        ExactReplies,
        FailOnInterruption,
    >;
    type MixedPool = FifoPool<
        Role,
        SearchWorker,
        ImmediateStartup,
        Never,
        Infallible,
        u8,
        u16,
        MixedReplies,
        FailOnInterruption,
    >;
    type Customer = MessageProtocol<RuntimeAddr, FifoOutcome<Role, u8, u16>>;
    type Cancel = MessageProtocol<RuntimeAddr, FifoCancelReply>;
    type ExpectedMixed = BirthProtocol<Customer, BirthProtocol<Cancel, NoBirthProtocols>>;

    trait Same<T> {}
    impl<T> Same<T> for T {}
    fn exact<Actual: Same<Expected>, Expected>() {}

    exact::<
        <<ExactPool as Behavior>::Sends as LogicalDeliveryProtocols>::Protocols,
        NoBirthProtocols,
    >();
    exact::<<<MixedPool as Behavior>::Sends as LogicalDeliveryProtocols>::Protocols, ExpectedMixed>(
    );
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct RuntimeAddr(u64);

impl Address for RuntimeAddr {
    type Nonce = u64;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Endpoint(u64);

impl EndpointAddress for RuntimeAddr {
    type Established<P>
        = Endpoint
    where
        P: Protocol<Addr = Self>;

    type Installed<B>
        =
        installed_control::InstalledControl<B, <Self as EndpointAddress>::Established<B::Protocol>>
    where
        B: behavior::Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(
        installed: &Self::Installed<B>,
    ) -> <Self as EndpointAddress>::Established<B::Protocol>
    where
        B: behavior::Behavior<Protocol: Protocol<Addr = Self>>,
    {
        installed.endpoint().clone()
    }

    fn address<P>(endpoint: &Endpoint) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        RuntimeAddr(endpoint.0)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Role {
    Search,
    Index,
}

#[derive(Debug, Eq, PartialEq)]
struct SearchWorker;

impl Protocol for SearchWorker {
    type Addr = RuntimeAddr;
    type Msg = Assignment<u8>;
}

impl BehaviorBase for SearchWorker {
    type Base = Self;

    fn base(&self) -> &Self::Base {
        self
    }
}

impl Behavior for SearchWorker {
    type Protocol = Self;
    type Event = User<RuntimeAddr, Assignment<u8>>;
    type Sends = InterpreterRequests<ReportToParent<Completion<u16>>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, assignment: Self::Event) -> BehaviorActed<Self> {
        let worker_result = u16::from(*assignment.message.payload());
        Ok(Actions::cont().with_send(assignment.message.complete(worker_result)))
    }
}

fn prepare_search_worker(
    _: &Role,
) -> Result<WorkerSubmission<SearchWorker, ImmediateStartup>, Never> {
    Ok(WorkerSubmission::immediate(SearchWorker))
}

#[derive(Debug, Eq, PartialEq)]
struct SearchSource;

impl WorkerSource<Role, SearchWorker, ImmediateStartup> for SearchSource {
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SearchWorkerRejection {
    Unavailable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SearchSourceRejection {
    Closed,
}

#[derive(Debug, Eq, PartialEq)]
struct FallibleSearchSource;

impl WorkerSource<Role, SearchWorker, ImmediateStartup> for FallibleSearchSource {
    type WorkerRejection = SearchWorkerRejection;
    type SourceRejection = SearchSourceRejection;
}

struct TrackedSearchSource(Arc<AtomicUsize>);

impl Drop for TrackedSearchSource {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

struct TrackedSourceRejection(Arc<AtomicUsize>);

impl Drop for TrackedSourceRejection {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl WorkerSource<Role, SearchWorker, ImmediateStartup> for TrackedSearchSource {
    type WorkerRejection = Never;
    type SourceRejection = TrackedSourceRejection;
}

struct HeldActivation(Arc<AtomicUsize>);

impl Drop for HeldActivation {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl WorkerSource<Role, SearchWorker, HeldActivation> for SearchSource {
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

struct SearchActivationRejection(Arc<AtomicUsize>);

impl Drop for SearchActivationRejection {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

struct RejectedSearchActivation(Arc<AtomicUsize>);

impl StartupPlan for RejectedSearchActivation {
    type Ready = Never;
    type Rejection = SearchActivationRejection;

    fn start(
        self,
    ) -> impl core::future::Future<Output = Result<Self::Ready, Self::Rejection>> + Send {
        core::future::ready(Err(SearchActivationRejection(self.0)))
    }
}

impl StartupPlan for HeldActivation {
    type Ready = ();
    type Rejection = Never;

    fn start(
        self,
    ) -> impl core::future::Future<Output = Result<Self::Ready, Self::Rejection>> + Send {
        async move {
            drop(self);
            Ok(())
        }
    }
}

fn created_worker(
    creation: behavior::CreateChild<RuntimeAddr, StopOnShutdown<SearchWorker>>,
) -> CreationsSettled<RuntimeAddr, StopOnShutdown<SearchWorker>> {
    let (worker, _, kind) = creation.into_parts();
    let endpoint = Endpoint(40 + worker.get());
    CreationsSettled::new(CreationSettlement::Settled(
        [SettledItem::Attempted(ItemSettlement::Accepted(
            ChildCreationOutcome::<StopOnShutdown<SearchWorker>, ChildHead>::Established(
                behavior::CommittedChild::new(
                    worker,
                    kind,
                    behavior::EstablishedActor::issued(installed_control::InstalledControl::new(
                        endpoint,
                    )),
                ),
            ),
        ))]
        .into_iter()
        .collect(),
    ))
}

struct ReadySearchPool<Source, Policy>
where
    Source: WorkerSource<Role, SearchWorker, ImmediateStartup>,
    Policy: InterruptionPolicy<u8>,
{
    pool: Active<
        FifoPool<
            Role,
            SearchWorker,
            ImmediateStartup,
            Source,
            Infallible,
            u8,
            u16,
            MixedReplies,
            Policy,
        >,
    >,
    workers: Vec<CreationId>,
}

async fn ready_search_pool<Source, Policy>(
    roles: OrderedRoles<Role>,
    backlog: BacklogCapacity,
    interruption: Policy,
    recovery: PoolRecovery<Source>,
) -> ReadySearchPool<Source, Policy>
where
    Source: WorkerSource<Role, SearchWorker, ImmediateStartup>,
    Policy: InterruptionPolicy<u8>,
{
    ready_search_pool_with_drain(
        roles,
        backlog,
        interruption,
        recovery,
        ActorDrainPolicy::WaitForActorGraph,
    )
    .await
}

async fn ready_search_pool_with_drain<Source, Policy>(
    roles: OrderedRoles<Role>,
    backlog: BacklogCapacity,
    interruption: Policy,
    recovery: PoolRecovery<Source>,
    actor_drain: ActorDrainPolicy,
) -> ReadySearchPool<Source, Policy>
where
    Source: WorkerSource<Role, SearchWorker, ImmediateStartup>,
    Policy: InterruptionPolicy<u8>,
{
    let pool = queue::new(
        prepare_search_worker,
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: recovery,
            backlog: backlog,
            dwell: None,
            interruption,
            shutdown: actor_drain,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let mut workers = Vec::new();
    for creation in initialized.actions.creates {
        let committed = pool
            .on(created_worker(creation))
            .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
        let initialization = committed
            .sends
            .worker_initializations
            .into_requests()
            .pop()
            .unwrap_or_else(|| panic!("created worker awaits initialization"));
        workers.push(initialization.worker().creation());
        let initialized_worker = pool
            .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
            .unwrap_or_else(|error| panic!("worker initialization failed: {error}"));
        let startup = initialized_worker
            .sends
            .worker_startups
            .into_requests()
            .pop()
            .unwrap_or_else(|| panic!("initialized worker begins startup"));
        let activation_started = pool
            .on(startup.started())
            .unwrap_or_else(|error| panic!("startup start failed: {error}"));
        assert!(activation_started.sends.worker_assignments.is_empty());
        let worker_ready = pool
            .on(startup.start(Instant::now).await)
            .unwrap_or_else(|error| panic!("worker readiness failed: {error}"));
        assert!(worker_ready.sends.worker_assignments.is_empty());
    }
    ReadySearchPool { pool, workers }
}

fn pending_search_activation<P>(
    startup: P,
) -> (
    Active<
        FifoPool<
            Role,
            SearchWorker,
            P,
            Never,
            Infallible,
            u8,
            u16,
            MixedReplies,
            FailOnInterruption,
        >,
    >,
    CreationId,
    StartWorker<SearchWorker, P>,
)
where
    P: StartupPlan,
{
    pending_search_activation_with_drain(startup, ActorDrainPolicy::WaitForActorGraph)
}

fn pending_search_activation_with_drain<P>(
    startup: P,
    actor_drain: ActorDrainPolicy,
) -> (
    Active<
        FifoPool<
            Role,
            SearchWorker,
            P,
            Never,
            Infallible,
            u8,
            u16,
            MixedReplies,
            FailOnInterruption,
        >,
    >,
    CreationId,
    StartWorker<SearchWorker, P>,
)
where
    P: StartupPlan,
{
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let mut submission = Some(WorkerSubmission::with_startup(SearchWorker, startup));
    let pool = queue::new(
        move |_: &Role| {
            Ok::<_, Never>(
                submission
                    .take()
                    .unwrap_or_else(|| panic!("one-role fixture prepares one worker")),
            )
        },
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: actor_drain,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("initialization emits one worker creation"));
    let committed = pool
        .on(created_worker(creation))
        .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("created worker awaits initialization"));
    let worker = initialization.worker().creation();
    let initialized_worker = pool
        .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("worker initialization failed: {error}"));
    let startup = initialized_worker
        .sends
        .worker_startups
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("initialized worker begins startup"));
    (pool, worker, startup)
}

async fn pool_awaiting_worker_preparation<Source>(
    source: Source,
) -> (
    Active<
        FifoPool<
            Role,
            SearchWorker,
            ImmediateStartup,
            Source,
            Infallible,
            u8,
            u16,
            MixedReplies,
            FailOnInterruption,
        >,
    >,
    PrepareWorkers<Source, Role, SearchWorker, ImmediateStartup>,
)
where
    Source: WorkerSource<Role, SearchWorker, ImmediateStartup>,
{
    let roles = OrderedRoles::new(Role::Search, [Role::Index])
        .unwrap_or_else(|_| panic!("two distinct roles are a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        PoolRecovery::permanent(
            source,
            RecoveryPolicy {
                limit: RestartLimit::new(3, Duration::from_secs(10)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
    )
    .await;
    let stopped = pool
        .on(ChildStopped::new(
            workers.remove(0),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("recovering worker exit input failed: {error}"));
    let preparation = stopped
        .sends
        .worker_preparations
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("permanent stop prepares one replacement"));
    let draining = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    let shutdown = draining
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("shutdown stops the remaining live worker"));
    let settled = pool
        .on(EstablishedShutdownResolved::<SearchWorker>::accepted(
            shutdown.id,
        ))
        .unwrap_or_else(|error| panic!("shutdown settlement failed: {error}"));
    assert!(matches!(settled.become_, Step::Continue));
    let workers_retired = pool
        .on(ChildStopped::new(
            workers.remove(0),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("remaining worker exit input failed: {error}"));
    assert!(matches!(workers_retired.become_, Step::Continue));
    (pool, preparation)
}

fn stop_search_worker<Source, Policy>(
    pool: &mut Active<
        FifoPool<
            Role,
            SearchWorker,
            ImmediateStartup,
            Source,
            Infallible,
            u8,
            u16,
            MixedReplies,
            Policy,
        >,
    >,
    worker: CreationId,
) -> PrepareWorkers<Source, Role, SearchWorker, ImmediateStartup>
where
    Source: WorkerSource<Role, SearchWorker, ImmediateStartup>,
    Policy: InterruptionPolicy<u8>,
{
    pool.on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("worker exit input failed: {error}"))
        .sends
        .worker_preparations
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("permanent stop prepares one replacement"))
}

fn assert_search_pool_unavailable<P, Source, Policy>(
    pool: &mut Active<
        FifoPool<Role, SearchWorker, P, Source, Infallible, u8, u16, MixedReplies, Policy>,
    >,
    submission: u64,
) where
    P: StartupPlan,
    Source: WorkerSource<Role, SearchWorker, P>,
    Policy: InterruptionPolicy<u8>,
{
    let customer = Recipient::<MessageProtocol<RuntimeAddr, FifoOutcome<Role, u8, u16>>>::global(
        RuntimeAddr(88),
    );
    let rejected = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(submission),
                41,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("FIFO submission failed: {error}"));
    assert!(rejected.sends.worker_assignments.is_empty());
    let mut outcomes = rejected.sends.customer_outcomes.into_deliveries();
    assert_eq!(outcomes.len(), 1);
    let outcome = match outcomes
        .pop()
        .unwrap_or_else(|| panic!("retired one-role pool rejects new work"))
    {
        ReplyDelivery::Logical(delivery) => delivery.message,
        ReplyDelivery::Established(_) => panic!("the test customer route is logical"),
    };
    let (_, payload, reason) = outcome
        .into_rejected()
        .unwrap_or_else(|_| panic!("the unavailable pool returns a rejection"));
    assert_eq!(payload, 41);
    assert_eq!(reason, AdmissionRejection::NoRecoverableWorkers);
}

async fn scheduling_search_replacement() -> (
    Active<
        FifoPool<
            Role,
            SearchWorker,
            ImmediateStartup,
            SearchSource,
            Infallible,
            u8,
            u16,
            MixedReplies,
            FailOnInterruption,
        >,
    >,
    ScheduleAfter,
) {
    scheduling_search_replacement_with_drain(ActorDrainPolicy::WaitForActorGraph).await
}

async fn scheduling_search_replacement_with_drain(
    actor_drain: ActorDrainPolicy,
) -> (
    Active<
        FifoPool<
            Role,
            SearchWorker,
            ImmediateStartup,
            SearchSource,
            Infallible,
            u8,
            u16,
            MixedReplies,
            FailOnInterruption,
        >,
    >,
    ScheduleAfter,
) {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool_with_drain(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        PoolRecovery::permanent(
            SearchSource,
            RecoveryPolicy {
                limit: RestartLimit::new(3, Duration::from_secs(10)),
                delay: RestartRelease::constant(Duration::from_secs(1))
                    .unwrap_or_else(|error| panic!("positive restart delay rejected: {error}")),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        actor_drain,
    )
    .await;
    let request = stop_search_worker(
        &mut pool,
        workers
            .pop()
            .unwrap_or_else(|| panic!("the ready worker exists")),
    );
    let ControlFlow::Break(preparation) =
        start_worker_preparation!(pool, request).accept(WorkerSubmission::immediate(SearchWorker))
    else {
        panic!("one selected role completes in one preparation")
    };
    let scheduling = pool
        .transition(FifoEvent::WorkerPreparationReturned(preparation))
        .unwrap_or_else(|error| panic!("worker preparation settlement failed: {error}"));
    let schedule = scheduling
        .sends
        .restart_schedules
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("delayed recovery requests one timer"));
    (pool, schedule)
}

async fn draining_search_restart_schedule() -> (
    Active<
        FifoPool<
            Role,
            SearchWorker,
            ImmediateStartup,
            SearchSource,
            Infallible,
            u8,
            u16,
            MixedReplies,
            FailOnInterruption,
        >,
    >,
    ScheduleAfter,
) {
    let (mut pool, schedule) = scheduling_search_replacement().await;
    let draining = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    assert!(matches!(draining.become_, Step::Continue));
    assert!(draining.sends.diagnostics.is_empty());
    (pool, schedule)
}

fn pending_creation_with_deadline(
    activation_drops: Arc<AtomicUsize>,
) -> (
    Active<
        FifoPool<
            Role,
            SearchWorker,
            HeldActivation,
            Never,
            Infallible,
            u8,
            u16,
            MixedReplies,
            FailOnInterruption,
        >,
    >,
    ScheduleAfter,
) {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let mut startup = Some(HeldActivation(activation_drops));
    let pool = queue::new(
        move |_: &Role| {
            Ok::<_, Never>(WorkerSubmission::with_startup(
                SearchWorker,
                startup
                    .take()
                    .unwrap_or_else(|| panic!("one-role fixture prepares one worker")),
            ))
        },
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::RetireActorGraphAfter {
                deadline: Duration::from_secs(2),
            },
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let creations = initialized.actions.creates;
    assert_eq!(creations.len(), 1);
    drop(creations);
    let draining = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    assert!(matches!(draining.become_, Step::Continue));
    let deadline = draining
        .sends
        .restart_schedules
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("bounded drain schedules one deadline"));
    (pool, deadline)
}

#[test]
fn canonical_fifo_domain_surface_exists_without_structural_types() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let pool = queue::new(
        prepare_search_worker,
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(4),
            dwell: None,
            interruption: RetryOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));

    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let _pool = initialized.behavior;
    let _: Option<JobId> = None;
    let _: Option<SubmissionId> = None;
    let _: Option<FifoCommand<RuntimeAddr, Role, u8, u16, MixedReplies>> = None;
    let _: Option<FifoOutcome<Role, u8, u16>> = None;
}

#[test]
fn construction_rejection_returns_the_worker_roster() {
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum WorkerRole {
        Search,
        Index,
        Spellcheck,
    }

    let calls = Rc::new(RefCell::new(Vec::new()));
    let factory_calls = Rc::clone(&calls);
    let roles = OrderedRoles::new(
        WorkerRole::Search,
        [WorkerRole::Index, WorkerRole::Spellcheck],
    )
    .unwrap_or_else(|_| panic!("worker roles are unique"));
    let startup = StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid"));

    let mut rejection = match queue::new(
        move |role: &WorkerRole| {
            factory_calls.borrow_mut().push(*role);
            match role {
                WorkerRole::Index => Err(SearchWorkerRejection::Unavailable),
                WorkerRole::Search | WorkerRole::Spellcheck => {
                    Ok(WorkerSubmission::immediate(SearchWorker))
                }
            }
        },
        roles,
        queue::Config {
            startup: startup,
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(4),
            dwell: None,
            interruption: RetryOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    {
        Ok(_) => panic!("index worker preparation must reject"),
        Err(rejection) => rejection,
    };

    assert_eq!(*calls.borrow(), [WorkerRole::Search, WorkerRole::Index]);
    assert_eq!(rejection.workers.prepared.len(), 1);
    assert_eq!(rejection.workers.prepared[0].role, WorkerRole::Search);
    assert_eq!(rejection.workers.role, WorkerRole::Index);
    assert_eq!(rejection.workers.reason, SearchWorkerRejection::Unavailable);
    assert_eq!(rejection.workers.remaining, [WorkerRole::Spellcheck]);
    let returned = (rejection.workers.factory)(&WorkerRole::Spellcheck);
    assert_eq!(returned, Ok(WorkerSubmission::immediate(SearchWorker)));
}

#[test]
fn initialization_stop_completes_drain_without_a_second_stop_observation() {
    let activation_drops = Arc::new(AtomicUsize::new(0));
    let factory_drops = Arc::clone(&activation_drops);
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let pool = queue::new(
        move |_: &Role| {
            Ok::<_, Never>(WorkerSubmission::with_startup(
                SearchWorker,
                HeldActivation(Arc::clone(&factory_drops)),
            ))
        },
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));

    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("initialization emits one worker creation"));
    let committed = pool
        .on(created_worker(creation))
        .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("created worker awaits initialization"));
    let worker = initialization.worker().creation();

    let draining = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    assert!(matches!(draining.become_, Step::Continue));
    let shutdown = draining
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("shutdown emits one exact worker request"));
    let shutdown_settled = pool
        .on(EstablishedShutdownResolved::<SearchWorker>::accepted(
            shutdown.id,
        ))
        .unwrap_or_else(|error| panic!("shutdown settlement failed: {error}"));
    assert!(matches!(shutdown_settled.become_, Step::Continue));

    let stopped = ChildStopped::new(worker, Ok(Exit::Normal), Instant::now());
    let retired = pool
        .on(initialization.resolve(WorkerInitializationOutcome::Stopped(stopped)))
        .unwrap_or_else(|error| panic!("initialization stop failed: {error}"));

    assert!(matches!(retired.become_, Step::Stop(_)));
    assert_eq!(retired.sends.diagnostics.len(), 1);
    assert!(retired.sends.worker_startups.is_empty());
    assert!(retired.sends.worker_shutdowns.is_empty());
    assert!(retired.creates.is_empty());
    assert_eq!(activation_drops.load(Ordering::SeqCst), 0);
    drop(retired);
    assert_eq!(activation_drops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn drain_advances_started_activation_without_restoring_eligibility() {
    let (mut pool, worker, startup) = pending_search_activation(ImmediateStartup);

    let draining = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    let shutdown = draining
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("shutdown emits one exact worker request"));
    let awaiting_exit = pool
        .on(EstablishedShutdownResolved::<SearchWorker>::accepted(
            shutdown.id,
        ))
        .unwrap_or_else(|error| panic!("shutdown settlement failed: {error}"));
    assert!(matches!(awaiting_exit.become_, Step::Continue));

    let first_started = startup.started();
    let duplicate_started = startup.started();
    let started = pool
        .on(first_started)
        .unwrap_or_else(|error| panic!("late startup start failed: {error}"));
    assert!(started.sends.diagnostics.is_empty());
    assert!(started.sends.worker_assignments.is_empty());
    let duplicate = pool
        .on(duplicate_started)
        .unwrap_or_else(|error| panic!("duplicate startup start failed: {error}"));
    assert_eq!(duplicate.sends.diagnostics.len(), 1);
    assert!(duplicate.sends.worker_assignments.is_empty());
    let ready = pool
        .on(startup.start(Instant::now).await)
        .unwrap_or_else(|error| panic!("late startup readiness failed: {error}"));
    assert_eq!(ready.sends.diagnostics.len(), 1);
    assert!(ready.sends.worker_assignments.is_empty());

    let retired = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("worker exit input failed: {error}"));
    assert!(matches!(retired.become_, Step::Stop(_)));
    assert!(retired.sends.worker_assignments.is_empty());
}

#[tokio::test]
async fn foreign_drain_activation_cannot_advance_the_worker() {
    let (mut pool, worker, startup) = pending_search_activation(ImmediateStartup);
    let (_foreign_pool, _foreign_worker, foreign_activation) =
        pending_search_activation(ImmediateStartup);

    let draining = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    let shutdown = draining
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("shutdown emits one exact worker request"));

    let foreign = pool
        .on(foreign_activation.started())
        .unwrap_or_else(|error| panic!("foreign startup input failed: {error}"));
    assert_eq!(foreign.sends.diagnostics.len(), 1);
    assert!(foreign.sends.worker_assignments.is_empty());

    let exact = pool
        .on(startup.started())
        .unwrap_or_else(|error| panic!("exact startup input failed: {error}"));
    assert!(exact.sends.diagnostics.is_empty());
    assert!(exact.sends.worker_assignments.is_empty());

    let stopped = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("worker exit input failed: {error}"));
    assert!(matches!(stopped.become_, Step::Continue));
    let retired = pool
        .on(EstablishedShutdownResolved::<SearchWorker>::accepted(
            shutdown.id,
        ))
        .unwrap_or_else(|error| panic!("shutdown settlement failed: {error}"));
    assert!(matches!(retired.become_, Step::Stop(_)));
}

#[tokio::test]
async fn drain_retains_activation_start_rejection_without_assigning_work() {
    let (mut pool, worker, startup) = pending_search_activation(ImmediateStartup);

    let draining = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    let shutdown = draining
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("shutdown emits one exact worker request"));

    let rejected = pool
        .on(startup.start_rejected(StartupRejection::OwnerStopped))
        .unwrap_or_else(|error| panic!("startup start rejection failed: {error}"));
    assert_eq!(rejected.sends.diagnostics.len(), 1);
    assert!(rejected.sends.worker_assignments.is_empty());

    let settled = pool
        .on(EstablishedShutdownResolved::<SearchWorker>::accepted(
            shutdown.id,
        ))
        .unwrap_or_else(|error| panic!("shutdown settlement failed: {error}"));
    assert!(matches!(settled.become_, Step::Continue));
    let retired = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("worker exit input failed: {error}"));
    assert!(matches!(retired.become_, Step::Stop(_)));
}

#[tokio::test]
async fn drain_retains_activation_plan_rejection_without_assigning_work() {
    let rejection_drops = Arc::new(AtomicUsize::new(0));
    let (mut pool, worker, startup) =
        pending_search_activation(RejectedSearchActivation(Arc::clone(&rejection_drops)));

    let started = pool
        .on(startup.started())
        .unwrap_or_else(|error| panic!("startup start failed: {error}"));
    assert!(started.sends.diagnostics.is_empty());
    let draining = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    let shutdown = draining
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("shutdown emits one exact worker request"));

    let rejected = pool
        .on(startup.start(Instant::now).await)
        .unwrap_or_else(|error| panic!("startup rejection failed: {error}"));
    assert_eq!(rejected.sends.diagnostics.len(), 1);
    assert!(rejected.sends.worker_assignments.is_empty());
    assert_eq!(rejection_drops.load(Ordering::SeqCst), 0);
    drop(rejected);
    assert_eq!(rejection_drops.load(Ordering::SeqCst), 1);

    let settled = pool
        .on(EstablishedShutdownResolved::<SearchWorker>::accepted(
            shutdown.id,
        ))
        .unwrap_or_else(|error| panic!("shutdown settlement failed: {error}"));
    assert!(matches!(settled.become_, Step::Continue));
    let retired = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("worker exit input failed: {error}"));
    assert!(matches!(retired.become_, Step::Stop(_)));
}

#[tokio::test]
async fn shutdown_waits_for_exact_worker_preparation_without_restarting() {
    let (mut pool, preparation) = pool_awaiting_worker_preparation(SearchSource).await;

    let ControlFlow::Break(prepared) = start_worker_preparation!(pool, preparation)
        .accept(WorkerSubmission::immediate(SearchWorker))
    else {
        panic!("one selected role completes in one preparation")
    };
    let returned = pool
        .transition(FifoEvent::WorkerPreparationReturned(prepared))
        .unwrap_or_else(|error| panic!("late worker preparation failed: {error}"));
    assert!(matches!(returned.become_, Step::Stop(_)));
    assert_eq!(returned.sends.diagnostics.len(), 1);
    assert!(returned.creates.is_empty());
    assert!(returned.sends.restart_schedules.is_empty());
    assert!(returned.sends.worker_preparations.is_empty());
}

#[tokio::test]
async fn preparation_start_commits_before_shutdown_and_late_worker_return() {
    let roles = OrderedRoles::new(Role::Search, [Role::Index])
        .unwrap_or_else(|_| panic!("two distinct roles are a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        PoolRecovery::permanent(
            SearchSource,
            RecoveryPolicy {
                limit: RestartLimit::new(3, Duration::from_secs(10)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
    )
    .await;
    let preparation = stop_search_worker(&mut pool, workers.remove(0));
    let (receipt, starting) = preparation.start();

    let started = pool
        .transition(FifoEvent::WorkerPreparationStarted(SettledItem::Attempted(
            ItemSettlement::Accepted(receipt),
        )))
        .unwrap_or_else(|error| panic!("exact worker preparation start failed: {error}"));
    assert!(matches!(started.become_, Step::Continue));
    assert!(started.creates.is_empty());
    assert!(started.sends.worker_preparations.is_empty());

    let draining = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    assert!(matches!(draining.become_, Step::Continue));
    let customer = Recipient::<MessageProtocol<RuntimeAddr, FifoOutcome<Role, u8, u16>>>::global(
        RuntimeAddr(88),
    );
    let submitted = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(88),
                41,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("FIFO submission during shutdown failed: {error}"));
    assert!(submitted.creates.is_empty());
    assert!(submitted.sends.worker_assignments.is_empty());
    let reply = submitted
        .sends
        .customer_outcomes
        .into_deliveries()
        .pop()
        .unwrap_or_else(|| panic!("the waiting source cannot delay the job rejection"));
    let ReplyDelivery::Logical(reply) = reply else {
        panic!("the exact logical customer receives the rejection")
    };
    let (_, payload, reason) = reply
        .message
        .into_rejected()
        .unwrap_or_else(|_| panic!("the shutdown reply rejects the job"));
    assert_eq!(payload, 41);
    assert_eq!(reason, AdmissionRejection::ShuttingDown);
    let shutdown = draining
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("shutdown stops the remaining live worker"));
    let settled = pool
        .on(EstablishedShutdownResolved::<SearchWorker>::accepted(
            shutdown.id,
        ))
        .unwrap_or_else(|error| panic!("shutdown settlement failed: {error}"));
    assert!(matches!(settled.become_, Step::Continue));
    let workers_retired = pool
        .on(ChildStopped::new(
            workers.remove(0),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("remaining worker exit input failed: {error}"));
    assert!(matches!(workers_retired.become_, Step::Continue));

    let ControlFlow::Break(prepared) = starting.accept(WorkerSubmission::immediate(SearchWorker))
    else {
        panic!("one selected role completes in one preparation")
    };
    let returned = pool
        .transition(FifoEvent::WorkerPreparationReturned(prepared))
        .unwrap_or_else(|error| panic!("late worker preparation failed: {error}"));
    assert!(matches!(returned.become_, Step::Stop(_)));
    assert_eq!(returned.sends.diagnostics.len(), 1);
    assert!(returned.creates.is_empty());
    assert!(returned.sends.restart_schedules.is_empty());
    assert!(returned.sends.worker_preparations.is_empty());
}

#[tokio::test]
async fn foreign_worker_preparation_cannot_release_the_exact_drain() {
    let (mut pool, exact) = pool_awaiting_worker_preparation(SearchSource).await;
    let (_foreign_pool, foreign) = pool_awaiting_worker_preparation(SearchSource).await;

    let unrelated = pool
        .transition(FifoEvent::WorkerPreparationStarted(
            SettledItem::Unattempted(foreign),
        ))
        .unwrap_or_else(|error| panic!("foreign worker preparation failed: {error}"));
    assert!(matches!(unrelated.become_, Step::Continue));
    assert_eq!(unrelated.sends.diagnostics.len(), 1);
    assert!(unrelated.creates.is_empty());

    let returned = pool
        .transition(FifoEvent::WorkerPreparationStarted(
            SettledItem::Unattempted(exact),
        ))
        .unwrap_or_else(|error| panic!("exact unattempted preparation failed: {error}"));
    assert!(matches!(returned.become_, Step::Stop(_)));
    assert_eq!(returned.sends.diagnostics.len(), 1);
    assert!(returned.creates.is_empty());
    assert!(returned.sends.restart_schedules.is_empty());
}

#[tokio::test]
async fn worker_rejection_during_drain_returns_source_without_recovery() {
    let (mut pool, preparation) = pool_awaiting_worker_preparation(FallibleSearchSource).await;
    let rejected =
        start_worker_preparation!(pool, preparation).reject(SearchWorkerRejection::Unavailable);

    let returned = pool
        .transition(FifoEvent::WorkerPreparationReturned(rejected))
        .unwrap_or_else(|error| panic!("worker preparation rejection failed: {error}"));
    assert!(matches!(returned.become_, Step::Stop(_)));
    assert_eq!(returned.sends.diagnostics.len(), 1);
    assert!(returned.creates.is_empty());
    assert!(returned.sends.restart_schedules.is_empty());
    assert!(returned.sends.worker_preparations.is_empty());
}

#[tokio::test]
async fn source_rejection_during_drain_preserves_affine_custody() {
    let source_drops = Arc::new(AtomicUsize::new(0));
    let reason_drops = Arc::new(AtomicUsize::new(0));
    let (mut pool, preparation) =
        pool_awaiting_worker_preparation(TrackedSearchSource(Arc::clone(&source_drops))).await;

    let starting = start_worker_preparation!(pool, preparation);
    let returned = pool
        .transition(FifoEvent::WorkerPreparationReturned(
            starting.reject_source(TrackedSourceRejection(Arc::clone(&reason_drops))),
        ))
        .unwrap_or_else(|error| panic!("worker source rejection failed: {error}"));
    assert!(matches!(returned.become_, Step::Stop(_)));
    assert_eq!(returned.sends.diagnostics.len(), 1);
    assert!(returned.creates.is_empty());
    assert_eq!(source_drops.load(Ordering::SeqCst), 0);
    assert_eq!(reason_drops.load(Ordering::SeqCst), 0);

    drop(returned);
    assert_eq!(source_drops.load(Ordering::SeqCst), 0);
    assert_eq!(reason_drops.load(Ordering::SeqCst), 1);
    drop(pool);
    assert_eq!(source_drops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn corrupt_worker_preparation_during_drain_cannot_restart() {
    let (mut pool, preparation) = pool_awaiting_worker_preparation(FallibleSearchSource).await;

    let returned = pool
        .transition(FifoEvent::WorkerPreparationStarted(SettledItem::Attempted(
            ItemSettlement::Corrupt {
                item: preparation,
                fault: InterpreterFault::CorruptTraversal,
            },
        )))
        .unwrap_or_else(|error| panic!("corrupt worker preparation failed: {error}"));
    assert!(matches!(returned.become_, Step::Stop(_)));
    assert_eq!(returned.sends.diagnostics.len(), 1);
    assert!(returned.creates.is_empty());
    assert!(returned.sends.restart_schedules.is_empty());
    assert!(returned.sends.worker_preparations.is_empty());
}

#[tokio::test]
async fn shutdown_waits_for_exact_restart_schedule_settlement() {
    let (mut pool, schedule) = draining_search_restart_schedule().await;
    let scheduled = TimerScheduled {
        id: schedule.id,
        generation: schedule.generation,
    };

    let returned = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(scheduled),
        )))
        .unwrap_or_else(|error| panic!("restart schedule settlement failed: {error}"));
    assert!(matches!(returned.become_, Step::Stop(_)));
    assert_eq!(returned.sends.diagnostics.len(), 1);
    assert!(returned.creates.is_empty());
    assert!(returned.sends.restart_schedules.is_empty());

    let duplicate = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(scheduled),
        )))
        .unwrap_or_else(|error| panic!("duplicate restart schedule failed: {error}"));
    assert!(matches!(duplicate.become_, Step::Stop(_)));
    assert_eq!(duplicate.sends.diagnostics.len(), 1);
    assert!(duplicate.creates.is_empty());
}

#[tokio::test]
async fn rejected_restart_schedule_during_drain_returns_the_replacement() {
    let (mut pool, schedule) = draining_search_restart_schedule().await;

    let returned = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Rejected {
                item: schedule,
                reason: ScheduleAfterRejection::DeadlineOverflow,
            },
        )))
        .unwrap_or_else(|error| panic!("restart schedule rejection failed: {error}"));
    assert!(matches!(returned.become_, Step::Stop(_)));
    assert_eq!(returned.sends.diagnostics.len(), 1);
    assert!(returned.creates.is_empty());
}

#[tokio::test]
async fn corrupt_restart_schedule_during_drain_returns_the_replacement() {
    let (mut pool, schedule) = draining_search_restart_schedule().await;

    let returned = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Corrupt {
                item: schedule,
                fault: InterpreterFault::CorruptTraversal,
            },
        )))
        .unwrap_or_else(|error| panic!("corrupt restart schedule failed: {error}"));
    assert!(matches!(returned.become_, Step::Stop(_)));
    assert_eq!(returned.sends.diagnostics.len(), 1);
    assert!(returned.creates.is_empty());
}

#[tokio::test]
async fn unattempted_restart_schedule_during_drain_returns_the_replacement() {
    let (mut pool, schedule) = draining_search_restart_schedule().await;

    let returned = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Unattempted(
            schedule,
        )))
        .unwrap_or_else(|error| panic!("unattempted restart schedule failed: {error}"));
    assert!(matches!(returned.become_, Step::Stop(_)));
    assert_eq!(returned.sends.diagnostics.len(), 1);
    assert!(returned.creates.is_empty());
}

#[tokio::test]
async fn foreign_restart_schedule_during_drain_cannot_return_the_replacement() {
    let (mut pool, schedule) = draining_search_restart_schedule().await;
    let foreign = TimerScheduled {
        id: TimerId(schedule.id.0 + 1),
        generation: schedule.generation,
    };

    let unrelated = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(foreign),
        )))
        .unwrap_or_else(|error| panic!("foreign restart schedule failed: {error}"));
    assert!(matches!(unrelated.become_, Step::Continue));
    assert_eq!(unrelated.sends.diagnostics.len(), 1);

    let returned = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(TimerScheduled {
                id: schedule.id,
                generation: schedule.generation,
            }),
        )))
        .unwrap_or_else(|error| panic!("exact restart schedule failed: {error}"));
    assert!(matches!(returned.become_, Step::Stop(_)));
    assert_eq!(returned.sends.diagnostics.len(), 1);
    assert!(returned.creates.is_empty());
}

#[tokio::test]
async fn shutdown_cancels_an_accepted_restart_timer_without_waiting_for_elapsed() {
    let (mut pool, schedule) = scheduling_search_replacement().await;
    let waiting = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(TimerScheduled {
                id: schedule.id,
                generation: schedule.generation,
            }),
        )))
        .unwrap_or_else(|error| panic!("restart schedule settlement failed: {error}"));
    assert!(matches!(waiting.become_, Step::Continue));

    let retired = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    assert!(matches!(retired.become_, Step::Stop(_)));
    assert_eq!(retired.sends.diagnostics.len(), 1);
    assert!(retired.creates.is_empty());
    assert!(retired.sends.restart_schedules.is_empty());

    let stale = pool
        .on(TimerElapsed::new(schedule.id, schedule.generation))
        .unwrap_or_else(|error| panic!("stale restart timer input failed: {error}"));
    assert!(matches!(stale.become_, Step::Stop(_)));
    assert_eq!(stale.sends.diagnostics.len(), 1);
    assert!(stale.creates.is_empty());
}

#[tokio::test]
async fn cancelled_restart_keeps_the_uncommitted_activation_until_diagnostic_delivery() {
    let initial_drops = Arc::new(AtomicUsize::new(0));
    let replacement_drops = Arc::new(AtomicUsize::new(0));
    let mut initial = Some(HeldActivation(Arc::clone(&initial_drops)));
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let pool = queue::new(
        move |_: &Role| {
            Ok::<_, Never>(WorkerSubmission::with_startup(
                SearchWorker,
                initial
                    .take()
                    .unwrap_or_else(|| panic!("one-role fixture prepares one worker")),
            ))
        },
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::permanent(
                SearchSource,
                RecoveryPolicy {
                    limit: RestartLimit::new(3, Duration::from_secs(10)),
                    delay: RestartRelease::constant(Duration::from_secs(1))
                        .unwrap_or_else(|error| panic!("positive restart delay rejected: {error}")),
                    failure: PoolFailureReaction::RetireRole,
                },
            ),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("initialization emits one worker creation"));
    let committed = pool
        .on(created_worker(creation))
        .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("created worker awaits initialization"));
    let worker = initialization.worker().creation();
    let initialized_worker = pool
        .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("worker initialization failed: {error}"));
    let startup = initialized_worker
        .sends
        .worker_startups
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("initialized worker begins startup"));
    let activation_started = pool
        .on(startup.started())
        .unwrap_or_else(|error| panic!("startup start failed: {error}"));
    assert!(activation_started.sends.worker_assignments.is_empty());
    let worker_ready = pool
        .on(startup.start(Instant::now).await)
        .unwrap_or_else(|error| panic!("worker readiness failed: {error}"));
    assert!(worker_ready.sends.worker_assignments.is_empty());
    assert_eq!(initial_drops.load(Ordering::SeqCst), 1);

    let preparation = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("worker exit input failed: {error}"))
        .sends
        .worker_preparations
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("permanent stop prepares one replacement"));
    let ControlFlow::Break(prepared) =
        start_worker_preparation!(pool, preparation).accept(WorkerSubmission::with_startup(
            SearchWorker,
            HeldActivation(Arc::clone(&replacement_drops)),
        ))
    else {
        panic!("one selected role completes in one preparation")
    };
    let schedule = pool
        .transition(FifoEvent::WorkerPreparationReturned(prepared))
        .unwrap_or_else(|error| panic!("worker preparation settlement failed: {error}"))
        .sends
        .restart_schedules
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("delayed recovery requests one timer"));
    let timer_accepted = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(TimerScheduled {
                id: schedule.id,
                generation: schedule.generation,
            }),
        )))
        .unwrap_or_else(|error| panic!("restart schedule settlement failed: {error}"));
    assert!(matches!(timer_accepted.become_, Step::Continue));
    assert!(timer_accepted.sends.diagnostics.is_empty());
    assert!(timer_accepted.creates.is_empty());

    let retired = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    assert!(matches!(retired.become_, Step::Stop(_)));
    assert_eq!(retired.sends.diagnostics.len(), 1);
    assert_eq!(replacement_drops.load(Ordering::SeqCst), 0);
    drop(retired);
    assert_eq!(replacement_drops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn drain_deadline_cannot_consume_a_worker_restart_schedule() {
    let (mut pool, worker_schedule) =
        scheduling_search_replacement_with_drain(ActorDrainPolicy::RetireActorGraphAfter {
            deadline: Duration::from_secs(2),
        })
        .await;
    let draining = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    let deadline_schedule = draining
        .sends
        .restart_schedules
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("bounded drain schedules one deadline"));
    assert_ne!(worker_schedule.id, deadline_schedule.id);

    let deadline_accepted = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(TimerScheduled {
                id: deadline_schedule.id,
                generation: deadline_schedule.generation,
            }),
        )))
        .unwrap_or_else(|error| panic!("drain deadline schedule failed: {error}"));
    assert!(matches!(deadline_accepted.become_, Step::Continue));
    assert!(deadline_accepted.sends.diagnostics.is_empty());

    let replacement_returned = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(TimerScheduled {
                id: worker_schedule.id,
                generation: worker_schedule.generation,
            }),
        )))
        .unwrap_or_else(|error| panic!("worker restart schedule failed: {error}"));
    assert!(matches!(replacement_returned.become_, Step::Stop(_)));
    assert_eq!(replacement_returned.sends.diagnostics.len(), 1);
    assert!(replacement_returned.creates.is_empty());
}

#[tokio::test]
async fn orderly_retirement_releases_role_history_before_the_pool_is_dropped() {
    let role_owner = Arc::new(());
    let roles = OrderedRoles::new(Arc::clone(&role_owner), [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let pool = queue::new(
        |_: &Arc<()>| Ok::<_, Never>(WorkerSubmission::immediate(SearchWorker)),
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("initialization emits one worker creation"));
    let committed = pool
        .on(created_worker(creation))
        .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("created worker awaits initialization"));
    let worker = initialization.worker().creation();
    let initialized_worker = pool
        .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("worker initialization failed: {error}"));
    let startup = initialized_worker
        .sends
        .worker_startups
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("initialized worker begins startup"));
    let activation_started = pool
        .on(startup.started())
        .unwrap_or_else(|error| panic!("startup start failed: {error}"));
    assert!(activation_started.sends.worker_assignments.is_empty());
    let worker_ready = pool
        .on(startup.start(Instant::now).await)
        .unwrap_or_else(|error| panic!("worker readiness failed: {error}"));
    assert!(worker_ready.sends.worker_assignments.is_empty());

    let draining = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    let shutdown = draining
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("shutdown emits one exact worker request"));
    let settled = pool
        .on(EstablishedShutdownResolved::<SearchWorker>::accepted(
            shutdown.id,
        ))
        .unwrap_or_else(|error| panic!("shutdown settlement failed: {error}"));
    assert!(matches!(settled.become_, Step::Continue));
    let retired = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("worker exit input failed: {error}"));
    assert!(matches!(retired.become_, Step::Stop(_)));
    assert_eq!(Arc::strong_count(&role_owner), 1);

    drop(pool);
    assert_eq!(Arc::strong_count(&role_owner), 1);
}

#[test]
fn rejected_drain_deadline_keeps_pending_creation_until_the_pool_is_dropped() {
    let activation_drops = Arc::new(AtomicUsize::new(0));
    let (mut pool, deadline) = pending_creation_with_deadline(Arc::clone(&activation_drops));

    let retired = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Rejected {
                item: deadline,
                reason: ScheduleAfterRejection::DeadlineOverflow,
            },
        )))
        .unwrap_or_else(|error| panic!("drain deadline rejection failed: {error}"));
    assert!(matches!(retired.become_, Step::Stop(_)));
    assert!(retired.creates.is_empty());
    assert_eq!(activation_drops.load(Ordering::SeqCst), 0);
    drop(retired);
    assert_eq!(activation_drops.load(Ordering::SeqCst), 0);
    drop(pool);
    assert_eq!(activation_drops.load(Ordering::SeqCst), 1);
}

#[test]
fn elapsed_drain_deadline_keeps_pending_creation_until_the_pool_is_dropped() {
    let activation_drops = Arc::new(AtomicUsize::new(0));
    let (mut pool, deadline) = pending_creation_with_deadline(Arc::clone(&activation_drops));
    let scheduled = TimerScheduled {
        id: deadline.id,
        generation: deadline.generation,
    };

    let waiting = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(scheduled),
        )))
        .unwrap_or_else(|error| panic!("drain deadline schedule failed: {error}"));
    assert!(matches!(waiting.become_, Step::Continue));
    let retired = pool
        .on(TimerElapsed::new(deadline.id, deadline.generation))
        .unwrap_or_else(|error| panic!("drain deadline input failed: {error}"));
    assert!(matches!(retired.become_, Step::Stop(_)));
    assert!(retired.creates.is_empty());
    assert_eq!(activation_drops.load(Ordering::SeqCst), 0);
    drop(retired);
    assert_eq!(activation_drops.load(Ordering::SeqCst), 0);
    drop(pool);
    assert_eq!(activation_drops.load(Ordering::SeqCst), 1);
}

#[test]
fn corrupt_and_unattempted_drain_deadlines_keep_pending_creation() {
    let corrupt_drops = Arc::new(AtomicUsize::new(0));
    let (mut corrupt_pool, corrupt_deadline) =
        pending_creation_with_deadline(Arc::clone(&corrupt_drops));
    let corrupt = corrupt_pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Corrupt {
                item: corrupt_deadline,
                fault: InterpreterFault::CorruptTraversal,
            },
        )))
        .unwrap_or_else(|error| panic!("corrupt drain deadline failed: {error}"));
    assert!(matches!(corrupt.become_, Step::Stop(_)));
    assert_eq!(corrupt_drops.load(Ordering::SeqCst), 0);
    drop(corrupt);
    drop(corrupt_pool);
    assert_eq!(corrupt_drops.load(Ordering::SeqCst), 1);

    let skipped_drops = Arc::new(AtomicUsize::new(0));
    let (mut skipped_pool, skipped_deadline) =
        pending_creation_with_deadline(Arc::clone(&skipped_drops));
    let skipped = skipped_pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Unattempted(
            skipped_deadline,
        )))
        .unwrap_or_else(|error| panic!("unattempted drain deadline failed: {error}"));
    assert!(matches!(skipped.become_, Step::Stop(_)));
    assert_eq!(skipped_drops.load(Ordering::SeqCst), 0);
    drop(skipped);
    drop(skipped_pool);
    assert_eq!(skipped_drops.load(Ordering::SeqCst), 1);
}

#[test]
fn drain_deadline_requires_exact_schedule_and_elapsed_once() {
    let activation_drops = Arc::new(AtomicUsize::new(0));
    let (mut pool, deadline) = pending_creation_with_deadline(Arc::clone(&activation_drops));
    let foreign_id = TimerId(deadline.id.0 + 1);

    let foreign_schedule = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(TimerScheduled {
                id: foreign_id,
                generation: deadline.generation,
            }),
        )))
        .unwrap_or_else(|error| panic!("foreign drain schedule failed: {error}"));
    assert!(matches!(foreign_schedule.become_, Step::Continue));
    assert_eq!(foreign_schedule.sends.diagnostics.len(), 1);

    let scheduled = TimerScheduled {
        id: deadline.id,
        generation: deadline.generation,
    };
    let waiting = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(scheduled),
        )))
        .unwrap_or_else(|error| panic!("drain deadline schedule failed: {error}"));
    assert!(matches!(waiting.become_, Step::Continue));
    assert!(waiting.sends.diagnostics.is_empty());

    let duplicate_schedule = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(scheduled),
        )))
        .unwrap_or_else(|error| panic!("duplicate drain schedule failed: {error}"));
    assert!(matches!(duplicate_schedule.become_, Step::Continue));
    assert_eq!(duplicate_schedule.sends.diagnostics.len(), 1);

    let foreign_elapsed = pool
        .on(TimerElapsed::new(foreign_id, deadline.generation))
        .unwrap_or_else(|error| panic!("foreign drain deadline input failed: {error}"));
    assert!(matches!(foreign_elapsed.become_, Step::Continue));
    assert_eq!(foreign_elapsed.sends.diagnostics.len(), 1);

    let retired = pool
        .on(TimerElapsed::new(deadline.id, deadline.generation))
        .unwrap_or_else(|error| panic!("exact drain deadline input failed: {error}"));
    assert!(matches!(retired.become_, Step::Stop(_)));
    assert_eq!(activation_drops.load(Ordering::SeqCst), 0);

    let duplicate_elapsed = pool
        .on(TimerElapsed::new(deadline.id, deadline.generation))
        .unwrap_or_else(|error| panic!("duplicate drain deadline input failed: {error}"));
    assert!(matches!(duplicate_elapsed.become_, Step::Stop(_)));
    assert_eq!(duplicate_elapsed.sends.diagnostics.len(), 1);
    assert_eq!(activation_drops.load(Ordering::SeqCst), 0);
    drop(pool);
    assert_eq!(activation_drops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn rejected_drain_deadline_cannot_settle_a_pending_worker_restart() {
    let (mut pool, worker_schedule) =
        scheduling_search_replacement_with_drain(ActorDrainPolicy::RetireActorGraphAfter {
            deadline: Duration::from_secs(2),
        })
        .await;
    let draining = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    let deadline_schedule = draining
        .sends
        .restart_schedules
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("bounded drain schedules one deadline"));
    assert_ne!(worker_schedule.id, deadline_schedule.id);

    let forced = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Rejected {
                item: deadline_schedule,
                reason: ScheduleAfterRejection::DeadlineOverflow,
            },
        )))
        .unwrap_or_else(|error| panic!("drain deadline rejection failed: {error}"));
    assert!(matches!(forced.become_, Step::Stop(_)));
    assert!(forced.sends.diagnostics.is_empty());
    assert!(forced.creates.is_empty());

    let late_worker_schedule = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(TimerScheduled {
                id: worker_schedule.id,
                generation: worker_schedule.generation,
            }),
        )))
        .unwrap_or_else(|error| panic!("late worker restart schedule failed: {error}"));
    assert!(matches!(late_worker_schedule.become_, Step::Stop(_)));
    assert_eq!(late_worker_schedule.sends.diagnostics.len(), 1);
    assert!(late_worker_schedule.creates.is_empty());
}

#[test]
fn forced_retirement_keeps_external_activation_owned_outside_the_pool() {
    let activation_drops = Arc::new(AtomicUsize::new(0));
    let (mut pool, worker, startup) = pending_search_activation_with_drain(
        HeldActivation(Arc::clone(&activation_drops)),
        ActorDrainPolicy::RetireActorGraphAfter {
            deadline: Duration::from_secs(2),
        },
    );

    let draining = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    assert_eq!(draining.sends.worker_shutdowns.len(), 1);
    let deadline = draining
        .sends
        .restart_schedules
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("bounded drain schedules one deadline"));
    let waiting = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(TimerScheduled {
                id: deadline.id,
                generation: deadline.generation,
            }),
        )))
        .unwrap_or_else(|error| panic!("drain deadline schedule failed: {error}"));
    assert!(matches!(waiting.become_, Step::Continue));

    let forced = pool
        .on(TimerElapsed::new(deadline.id, deadline.generation))
        .unwrap_or_else(|error| panic!("drain deadline input failed: {error}"));
    assert!(matches!(forced.become_, Step::Stop(_)));
    assert_eq!(activation_drops.load(Ordering::SeqCst), 0);

    let late_stop = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("late worker exit input failed: {error}"));
    assert!(matches!(late_stop.become_, Step::Stop(_)));
    assert_eq!(late_stop.sends.diagnostics.len(), 1);
    assert_eq!(activation_drops.load(Ordering::SeqCst), 0);
    drop(pool);
    assert_eq!(activation_drops.load(Ordering::SeqCst), 0);
    drop(startup);
    assert_eq!(activation_drops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn forced_retirement_keeps_worker_source_owned_by_its_pending_request() {
    let source_drops = Arc::new(AtomicUsize::new(0));
    let roles = OrderedRoles::new(Role::Search, [Role::Index])
        .unwrap_or_else(|_| panic!("two distinct roles are a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool_with_drain(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        PoolRecovery::permanent(
            TrackedSearchSource(Arc::clone(&source_drops)),
            RecoveryPolicy {
                limit: RestartLimit::new(3, Duration::from_secs(10)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        ActorDrainPolicy::RetireActorGraphAfter {
            deadline: Duration::from_secs(2),
        },
    )
    .await;
    let preparation = pool
        .on(ChildStopped::new(
            workers.remove(0),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("worker exit input failed: {error}"))
        .sends
        .worker_preparations
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("permanent stop prepares one replacement"));

    let draining = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    let shutdowns = draining.sends.worker_shutdowns;
    assert_eq!(shutdowns.len(), 1);
    let deadline = draining
        .sends
        .restart_schedules
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("bounded drain schedules one deadline"));
    let forced = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Rejected {
                item: deadline,
                reason: ScheduleAfterRejection::DeadlineOverflow,
            },
        )))
        .unwrap_or_else(|error| panic!("drain deadline rejection failed: {error}"));
    assert!(matches!(forced.become_, Step::Stop(_)));
    assert_eq!(source_drops.load(Ordering::SeqCst), 0);
    drop(pool);
    assert_eq!(source_drops.load(Ordering::SeqCst), 0);
    drop(preparation);
    assert_eq!(source_drops.load(Ordering::SeqCst), 1);
    drop(shutdowns);
}

#[tokio::test]
async fn forced_retirement_returns_queued_and_assigned_jobs_once() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        workers: _,
    } = ready_search_pool_with_drain(
        roles,
        BacklogCapacity::new(1),
        RetryOnInterruption,
        PoolRecovery::temporary(PoolFailureReaction::RetireRole),
        ActorDrainPolicy::RetireActorGraphAfter {
            deadline: Duration::from_secs(2),
        },
    )
    .await;
    let customer = Recipient::<MessageProtocol<RuntimeAddr, FifoOutcome<Role, u8, u16>>>::global(
        RuntimeAddr(88),
    );
    let first = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(51),
                7,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("first FIFO submission failed: {error}"));
    let assignment = first
        .sends
        .worker_assignments
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("ready worker receives the first job"));
    let (receipt, delivered) = accepted_assignment(assignment);
    let assignment = delivered.message;
    let second = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(52),
                9,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("second FIFO submission failed: {error}"));
    assert!(second.sends.worker_assignments.is_empty());

    let draining = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    let mut outcomes = draining.sends.customer_outcomes.into_deliveries();
    assert_eq!(outcomes.len(), 2);
    let first_outcome = match outcomes.remove(0) {
        ReplyDelivery::Logical(delivery) => delivery.message,
        ReplyDelivery::Established(_) => panic!("the test customer route is logical"),
    };
    let second_outcome = match outcomes.remove(0) {
        ReplyDelivery::Logical(delivery) => delivery.message,
        ReplyDelivery::Established(_) => panic!("the test customer route is logical"),
    };
    assert_eq!(first_outcome.kind(), FifoOutcomeKind::ReturnedQueued);
    assert_eq!(second_outcome.kind(), FifoOutcomeKind::ReturnedAssigned);
    let deadline = draining
        .sends
        .restart_schedules
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("bounded drain schedules one deadline"));
    let forced = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Rejected {
                item: deadline,
                reason: ScheduleAfterRejection::DeadlineOverflow,
            },
        )))
        .unwrap_or_else(|error| panic!("drain deadline rejection failed: {error}"));
    assert!(matches!(forced.become_, Step::Stop(_)));

    let late_assignment = pool
        .transition(FifoEvent::AssignmentSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(receipt),
        )))
        .unwrap_or_else(|error| panic!("late assignment settlement failed: {error}"));
    assert!(matches!(late_assignment.become_, Step::Stop(_)));
    assert_eq!(late_assignment.sends.diagnostics.len(), 1);
    assert!(
        late_assignment
            .sends
            .customer_outcomes
            .as_slice()
            .is_empty()
    );
    drop(assignment);
}

#[test]
fn assignment_completion_source_shape_needs_no_pool_machinery() {
    fn worker_transition(
        worker: &mut SearchWorker,
        assignment: Assignment<u8>,
    ) -> BehaviorActed<SearchWorker> {
        let worker_result = u16::from(*assignment.payload());
        let _ = worker;
        Ok(Actions::cont().with_send(assignment.complete(worker_result)))
    }

    let _ = worker_transition;
    let _: Option<MessageProtocol<RuntimeAddr, Assignment<u8>>> = None;
}

#[tokio::test]
async fn stop_before_creation_settlement_never_advertises_the_worker() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let pool = queue::new(
        prepare_search_worker,
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("initialization emits one worker creation"));
    let worker = creation.id();

    let stopped = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("pre-creation worker stop failed: {error}"));
    assert!(stopped.sends.diagnostics.is_empty());
    assert!(stopped.sends.worker_preparations.is_empty());

    let committed = pool
        .on(created_worker(creation))
        .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("committed worker returns its initialization outcome"));
    let retired = pool
        .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("worker initialization failed: {error}"));

    assert!(retired.sends.worker_startups.is_empty());
    assert!(retired.sends.worker_assignments.is_empty());
    assert_eq!(retired.sends.diagnostics.len(), 1);
    assert_search_pool_unavailable(&mut pool, 50);
}

#[tokio::test]
async fn stop_during_initialization_is_retained_once_until_initialization_returns() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let pool = queue::new(
        prepare_search_worker,
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("initialization emits one worker creation"));
    let committed = pool
        .on(created_worker(creation))
        .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("created worker awaits initialization"));
    let worker = initialization.worker().creation();

    let stopped = ChildStopped::new(worker, Ok(Exit::Normal), Instant::now());
    let accepted = pool
        .on(stopped)
        .unwrap_or_else(|error| panic!("initializing worker stop failed: {error}"));
    assert!(accepted.sends.diagnostics.is_empty());
    assert!(accepted.sends.worker_preparations.is_empty());

    let duplicate = pool
        .on(stopped)
        .unwrap_or_else(|error| panic!("duplicate worker stop failed: {error}"));
    assert_eq!(duplicate.sends.diagnostics.len(), 1);
    assert!(duplicate.sends.worker_preparations.is_empty());

    let retired = pool
        .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("worker initialization failed: {error}"));
    assert!(retired.sends.worker_startups.is_empty());
    assert_eq!(retired.sends.diagnostics.len(), 1);
    assert_search_pool_unavailable(&mut pool, 51);
}

#[tokio::test]
async fn stop_while_waiting_for_activation_retires_the_exact_role() {
    let roles = OrderedRoles::new(Role::Search, [Role::Index])
        .unwrap_or_else(|_| panic!("two distinct roles are a valid FIFO roster"));
    let pool = queue::new(
        prepare_search_worker,
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let mut initializations = Vec::new();
    for creation in initialized.actions.creates {
        let committed = pool
            .on(created_worker(creation))
            .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
        initializations.push(
            committed
                .sends
                .worker_initializations
                .into_requests()
                .pop()
                .unwrap_or_else(|| panic!("created worker awaits initialization")),
        );
    }
    let first = initializations.remove(0);
    let first_initialized = pool
        .on(first.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("first worker initialization failed: {error}"));
    assert_eq!(first_initialized.sends.worker_startups.len(), 1);

    let waiting = initializations.remove(0);
    let waiting_worker = waiting.worker().creation();
    let second_initialized = pool
        .on(waiting.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("second worker initialization failed: {error}"));
    assert!(second_initialized.sends.worker_startups.is_empty());

    let retired = pool
        .on(ChildStopped::new(
            waiting_worker,
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("waiting worker stop failed: {error}"));
    assert!(retired.sends.worker_startups.is_empty());
    assert!(retired.sends.worker_preparations.is_empty());
    let mut diagnostics = retired.sends.diagnostics.into_requests();
    let diagnostic = match diagnostics
        .pop()
        .unwrap_or_else(|| panic!("retiring a waiting worker retains its startup values"))
    {
        DiagnosticAction::Terminal { diagnostic } => diagnostic,
        DiagnosticAction::Deliver { .. } => panic!("the test selects terminal diagnostics"),
    };
    assert_eq!(diagnostic.role(), Some(&Role::Index));
}

#[tokio::test]
async fn stop_before_activation_start_releases_capacity_only_after_start_returns() {
    let roles = OrderedRoles::new(Role::Search, [Role::Index])
        .unwrap_or_else(|_| panic!("two distinct roles are a valid FIFO roster"));
    let pool = queue::new(
        prepare_search_worker,
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let mut initializations = Vec::new();
    for creation in initialized.actions.creates {
        let committed = pool
            .on(created_worker(creation))
            .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
        initializations.push(
            committed
                .sends
                .worker_initializations
                .into_requests()
                .pop()
                .unwrap_or_else(|| panic!("created worker awaits initialization")),
        );
    }
    let first = initializations.remove(0);
    let first_worker = first.worker().creation();
    let first_initialized = pool
        .on(first.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("first worker initialization failed: {error}"));
    let startup = first_initialized
        .sends
        .worker_startups
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("first worker occupies startup capacity"));
    let second = initializations.remove(0);
    let second_initialized = pool
        .on(second.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("second worker initialization failed: {error}"));
    assert!(second_initialized.sends.worker_startups.is_empty());

    let stopped = ChildStopped::new(first_worker, Ok(Exit::Normal), Instant::now());
    let waiting = pool
        .on(stopped)
        .unwrap_or_else(|error| panic!("startup-dispatched worker stop failed: {error}"));
    assert!(waiting.sends.diagnostics.is_empty());
    assert!(waiting.sends.worker_startups.is_empty());

    let duplicate = pool
        .on(stopped)
        .unwrap_or_else(|error| panic!("duplicate startup worker stop failed: {error}"));
    assert_eq!(duplicate.sends.diagnostics.len(), 1);
    assert!(duplicate.sends.worker_startups.is_empty());

    let released = pool
        .on(startup.start_rejected(StartupRejection::OwnerStopped))
        .unwrap_or_else(|error| panic!("startup rejection failed: {error}"));
    assert_eq!(released.sends.diagnostics.len(), 1);
    assert_eq!(released.sends.worker_startups.len(), 1);
}

#[tokio::test]
async fn stop_before_activation_start_remains_owned_until_late_readiness() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let pool = queue::new(
        prepare_search_worker,
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("initialization emits one worker creation"));
    let committed = pool
        .on(created_worker(creation))
        .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("created worker awaits initialization"));
    let worker = initialization.worker().creation();
    let initialized_worker = pool
        .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("worker initialization failed: {error}"));
    let startup = initialized_worker
        .sends
        .worker_startups
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("initialized worker begins startup"));
    let stopped = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("startup-dispatched worker stop failed: {error}"));
    assert!(stopped.sends.diagnostics.is_empty());
    assert!(stopped.sends.worker_preparations.is_empty());

    let started = pool
        .on(startup.started())
        .unwrap_or_else(|error| panic!("late startup start failed: {error}"));
    assert!(started.sends.diagnostics.is_empty());
    assert!(started.sends.worker_preparations.is_empty());

    let retired = pool
        .on(startup.start(Instant::now).await)
        .unwrap_or_else(|error| panic!("late readiness failed: {error}"));
    assert!(retired.sends.worker_assignments.is_empty());
    assert!(retired.sends.worker_startups.is_empty());
    assert_eq!(retired.sends.diagnostics.len(), 1);
    assert_search_pool_unavailable(&mut pool, 52);
}

#[tokio::test]
async fn initialization_reported_stop_retires_without_a_separate_stop_input() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let pool = queue::new(
        prepare_search_worker,
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("initialization emits one worker creation"));
    let committed = pool
        .on(created_worker(creation))
        .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("created worker awaits initialization"));
    let worker = initialization.worker().creation();
    let retired = pool
        .on(
            initialization.resolve(WorkerInitializationOutcome::Stopped(ChildStopped::new(
                worker,
                Ok(Exit::Normal),
                Instant::now(),
            ))),
        )
        .unwrap_or_else(|error| panic!("initialization stop failed: {error}"));

    assert!(retired.sends.worker_startups.is_empty());
    assert!(retired.sends.worker_preparations.is_empty());
    assert_eq!(retired.sends.diagnostics.len(), 1);
    assert_search_pool_unavailable(&mut pool, 53);
}

#[tokio::test]
async fn initialization_rejection_after_stop_retires_without_losing_the_plan() {
    let activation_drops = Arc::new(AtomicUsize::new(0));
    let factory_drops = Arc::clone(&activation_drops);
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let pool = queue::new(
        move |_: &Role| {
            Ok::<_, Never>(WorkerSubmission::with_startup(
                SearchWorker,
                HeldActivation(Arc::clone(&factory_drops)),
            ))
        },
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("initialization emits one worker creation"));
    let committed = pool
        .on(created_worker(creation))
        .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("created worker awaits initialization"));
    let worker = initialization.worker().creation();
    let stopped = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("initializing worker stop failed: {error}"));
    assert!(stopped.sends.diagnostics.is_empty());

    let retired = pool
        .on(
            initialization.resolve(WorkerInitializationOutcome::EffectsRejected(
                WorkerInitializationFailure::EffectsRejected,
            )),
        )
        .unwrap_or_else(|error| panic!("initialization rejection failed: {error}"));
    assert!(retired.sends.worker_startups.is_empty());
    assert!(retired.sends.worker_preparations.is_empty());
    assert_eq!(retired.sends.diagnostics.len(), 1);
    assert_eq!(activation_drops.load(Ordering::SeqCst), 0);
    assert_search_pool_unavailable(&mut pool, 54);
    drop(retired);
    assert_eq!(activation_drops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn activation_rejection_after_stop_never_restores_worker_eligibility() {
    let rejection_drops = Arc::new(AtomicUsize::new(0));
    let factory_drops = Arc::clone(&rejection_drops);
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let pool = queue::new(
        |_: &Role| {
            Ok::<_, Never>(WorkerSubmission::with_startup(
                SearchWorker,
                RejectedSearchActivation(Arc::clone(&factory_drops)),
            ))
        },
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("initialization emits one worker creation"));
    let committed = pool
        .on(created_worker(creation))
        .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("created worker awaits initialization"));
    let worker = initialization.worker().creation();
    let initialized_worker = pool
        .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("worker initialization failed: {error}"));
    let startup = initialized_worker
        .sends
        .worker_startups
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("initialized worker begins startup"));
    let started = pool
        .on(startup.started())
        .unwrap_or_else(|error| panic!("startup start failed: {error}"));
    assert!(started.sends.diagnostics.is_empty());
    let stopped = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("activating worker stop failed: {error}"));
    assert!(stopped.sends.diagnostics.is_empty());

    let retired = pool
        .on(startup.start(Instant::now).await)
        .unwrap_or_else(|error| panic!("startup rejection input failed: {error}"));
    assert!(retired.sends.worker_assignments.is_empty());
    assert!(retired.sends.worker_startups.is_empty());
    assert_eq!(retired.sends.diagnostics.len(), 1);
    assert_eq!(rejection_drops.load(Ordering::SeqCst), 0);
    drop(retired);
    assert_eq!(rejection_drops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn permanent_pre_ready_stop_requests_replacement_only_after_initialization_returns() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let pool = queue::new(
        prepare_search_worker,
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::permanent(
                SearchSource,
                RecoveryPolicy {
                    limit: RestartLimit::new(3, Duration::from_secs(10)),
                    delay: RestartRelease::immediate(),
                    failure: PoolFailureReaction::RetireRole,
                },
            ),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("initialization emits one worker creation"));
    let committed = pool
        .on(created_worker(creation))
        .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("created worker awaits initialization"));
    let worker = initialization.worker().creation();
    let stopped = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("initializing worker stop failed: {error}"));
    assert!(stopped.sends.worker_preparations.is_empty());

    let recovering = pool
        .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("worker initialization failed: {error}"));
    assert!(recovering.sends.worker_startups.is_empty());
    assert_eq!(recovering.sends.worker_preparations.len(), 1);
    assert_eq!(recovering.sends.diagnostics.len(), 1);
}

#[tokio::test]
async fn foreign_stop_during_initialization_cannot_retire_the_worker() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let pool = queue::new(
        prepare_search_worker,
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("initialization emits one worker creation"));
    let committed = pool
        .on(created_worker(creation))
        .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("created worker awaits initialization"));
    let mut foreign_creations = CreationSequence::new();
    let _first = foreign_creations
        .issue()
        .unwrap_or_else(|| panic!("first test creation exists"));
    let foreign = foreign_creations
        .issue()
        .unwrap_or_else(|| panic!("second test creation exists"));
    let rejected = pool
        .on(ChildStopped::new(foreign, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("foreign worker stop failed: {error}"));
    assert_eq!(rejected.sends.diagnostics.len(), 1);

    let activated = pool
        .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("worker initialization failed: {error}"));
    assert_eq!(activated.sends.worker_startups.len(), 1);
    assert!(activated.sends.worker_preparations.is_empty());
}

#[tokio::test]
async fn initialization_failure_stops_the_worker_before_permanent_recovery() {
    let activation_drops = Arc::new(AtomicUsize::new(0));
    let factory_drops = Arc::clone(&activation_drops);
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let pool = queue::new(
        move |_: &Role| {
            Ok::<_, Never>(WorkerSubmission::with_startup(
                SearchWorker,
                HeldActivation(Arc::clone(&factory_drops)),
            ))
        },
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::permanent(
                SearchSource,
                RecoveryPolicy {
                    limit: RestartLimit::new(3, Duration::from_secs(10)),
                    delay: RestartRelease::immediate(),
                    failure: PoolFailureReaction::RetireRole,
                },
            ),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("initialization emits one worker creation"));
    let committed = pool
        .on(created_worker(creation))
        .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("created worker awaits initialization"));
    let worker = initialization.worker().creation();

    let failed = pool
        .on(
            initialization.resolve(WorkerInitializationOutcome::EffectsRejected(
                WorkerInitializationFailure::InterpreterCorrupt,
            )),
        )
        .unwrap_or_else(|error| panic!("initialization failure input failed: {error}"));
    assert!(failed.sends.worker_startups.is_empty());
    assert!(failed.sends.worker_preparations.is_empty());
    assert_eq!(failed.sends.diagnostics.len(), 1);
    assert_eq!(activation_drops.load(Ordering::SeqCst), 0);
    let shutdown = failed
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("initialization failure stops its installed worker"));

    let waiting = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("failed worker exit input failed: {error}"));
    assert!(waiting.sends.worker_preparations.is_empty());
    let recovering = pool
        .on(EstablishedShutdownResolved::<SearchWorker>::accepted(
            shutdown.id,
        ))
        .unwrap_or_else(|error| panic!("failed worker shutdown settlement failed: {error}"));
    assert_eq!(recovering.sends.worker_preparations.len(), 1);
    assert_eq!(activation_drops.load(Ordering::SeqCst), 0);
    drop(failed.sends.diagnostics);
    assert_eq!(activation_drops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn activation_failure_releases_capacity_but_waits_for_worker_exit() {
    let rejection_drops = Arc::new(AtomicUsize::new(0));
    let factory_drops = Arc::clone(&rejection_drops);
    let roles = OrderedRoles::new(Role::Search, [Role::Index])
        .unwrap_or_else(|_| panic!("two distinct roles are a valid FIFO roster"));
    let pool = queue::new(
        move |_: &Role| {
            Ok::<_, Never>(WorkerSubmission::with_startup(
                SearchWorker,
                RejectedSearchActivation(Arc::clone(&factory_drops)),
            ))
        },
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let mut initializations = Vec::new();
    for creation in initialized.actions.creates {
        let committed = pool
            .on(created_worker(creation))
            .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
        initializations.push(
            committed
                .sends
                .worker_initializations
                .into_requests()
                .pop()
                .unwrap_or_else(|| panic!("created worker awaits initialization")),
        );
    }
    let first = initializations.remove(0);
    let first_worker = first.worker().creation();
    let first_initialized = pool
        .on(first.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("first worker initialization failed: {error}"));
    let startup = first_initialized
        .sends
        .worker_startups
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("first worker occupies startup capacity"));
    let second = initializations.remove(0);
    let second_initialized = pool
        .on(second.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("second worker initialization failed: {error}"));
    assert!(second_initialized.sends.worker_startups.is_empty());
    let started = pool
        .on(startup.started())
        .unwrap_or_else(|error| panic!("startup start failed: {error}"));
    assert!(started.sends.diagnostics.is_empty());

    let failed = pool
        .on(startup.start(Instant::now).await)
        .unwrap_or_else(|error| panic!("startup failure input failed: {error}"));
    assert_eq!(failed.sends.diagnostics.len(), 1);
    assert_eq!(failed.sends.worker_startups.len(), 1);
    assert!(failed.sends.worker_preparations.is_empty());
    assert_eq!(rejection_drops.load(Ordering::SeqCst), 0);
    let shutdown = failed
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("startup failure stops its installed worker"));

    let waiting = pool
        .on(EstablishedShutdownResolved::<SearchWorker>::accepted(
            shutdown.id,
        ))
        .unwrap_or_else(|error| panic!("failed worker shutdown settlement failed: {error}"));
    assert!(waiting.sends.worker_preparations.is_empty());
    let retired = pool
        .on(ChildStopped::new(
            first_worker,
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("failed worker exit input failed: {error}"));
    assert!(retired.sends.worker_preparations.is_empty());
    assert_eq!(rejection_drops.load(Ordering::SeqCst), 0);
    drop(failed.sends.diagnostics);
    assert_eq!(rejection_drops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn activation_start_rejection_stops_the_installed_worker() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let pool = queue::new(
        prepare_search_worker,
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("initialization emits one worker creation"));
    let committed = pool
        .on(created_worker(creation))
        .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("created worker awaits initialization"));
    let worker = initialization.worker().creation();
    let initialized_worker = pool
        .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("worker initialization failed: {error}"));
    let startup = initialized_worker
        .sends
        .worker_startups
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("initialized worker begins startup"));

    let failed = pool
        .on(startup.start_rejected(StartupRejection::OwnerStopped))
        .unwrap_or_else(|error| panic!("startup start rejection failed: {error}"));
    assert_eq!(failed.sends.diagnostics.len(), 1);
    assert!(failed.sends.worker_startups.is_empty());
    assert!(failed.sends.worker_preparations.is_empty());
    let shutdown = failed
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("start rejection stops the installed worker"));
    let waiting = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("failed worker exit input failed: {error}"));
    assert!(waiting.sends.worker_preparations.is_empty());
    let retired = pool
        .on(EstablishedShutdownResolved::<SearchWorker>::accepted(
            shutdown.id,
        ))
        .unwrap_or_else(|error| panic!("failed worker shutdown settlement failed: {error}"));
    assert!(retired.sends.worker_preparations.is_empty());
    assert_search_pool_unavailable(&mut pool, 55);
}

#[tokio::test]
async fn delivery_and_completion_orders_complete_once() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let pool = queue::new(
        prepare_search_worker,
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));

    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("initialization emits one worker creation"));
    let committed = pool
        .on(created_worker(creation))
        .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("created worker awaits initialization"));
    let worker = initialization.worker().creation();
    let initialized_worker = pool
        .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("worker initialization failed: {error}"));
    let startup = initialized_worker
        .sends
        .worker_startups
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("initialized worker begins startup"));
    let activation_started = pool
        .on(startup.started())
        .unwrap_or_else(|error| panic!("startup start failed: {error}"));
    assert!(activation_started.sends.worker_assignments.is_empty());
    let worker_ready = pool
        .on(startup.start(Instant::now).await)
        .unwrap_or_else(|error| panic!("worker readiness failed: {error}"));
    assert!(worker_ready.sends.worker_assignments.is_empty());

    let customer = Recipient::<MessageProtocol<RuntimeAddr, FifoOutcome<Role, u8, u16>>>::global(
        RuntimeAddr(88),
    );
    let submitted = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(9),
                7,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("FIFO submission failed: {error}"));
    assert_eq!(submitted.sends.customer_outcomes.as_slice().len(), 1);
    let assignment = submitted
        .sends
        .worker_assignments
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("ready worker receives the accepted job"));
    let target = assignment.target();
    let (receipt, delivery) = accepted_assignment(assignment);
    assert_eq!(delivery.to, target);
    let assignment = delivery.message;

    let completion = ChildReport::new(worker, assignment.complete(21).into_inner(), Instant::now());
    let waiting = pool
        .on(completion)
        .unwrap_or_else(|error| panic!("completion input failed: {error}"));
    assert!(waiting.sends.customer_outcomes.as_slice().is_empty());
    assert!(waiting.sends.diagnostics.is_empty());

    let accepted: ActionItemResult<AssignWorker<SearchWorker, u8>> =
        SettledItem::Attempted(ItemSettlement::Accepted(receipt));
    let completed = pool
        .transition(FifoEvent::AssignmentSettled(accepted))
        .unwrap_or_else(|error| panic!("assignment settlement failed: {error}"));
    assert!(completed.sends.diagnostics.is_empty());
    let mut deliveries = completed.sends.customer_outcomes.into_deliveries();
    assert_eq!(deliveries.len(), 1);
    let outcome = match deliveries
        .pop()
        .unwrap_or_else(|| panic!("completion emits one customer outcome"))
    {
        ReplyDelivery::Logical(delivery) => delivery.message,
        ReplyDelivery::Established(_) => panic!("the test customer route is logical"),
    };
    assert_eq!(outcome.kind(), FifoOutcomeKind::Completed);
    assert_eq!(outcome.role(), Some(&Role::Search));
    assert_eq!(outcome.worker_result(), Some(&21));

    let submitted = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(10),
                8,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("second FIFO submission failed: {error}"));
    let assignment = submitted
        .sends
        .worker_assignments
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("released worker receives the next job"));
    let (receipt, delivered) = accepted_assignment(assignment);
    let assignment = delivered.message;
    let accepted: ActionItemResult<AssignWorker<SearchWorker, u8>> =
        SettledItem::Attempted(ItemSettlement::Accepted(receipt));
    let waiting = pool
        .transition(FifoEvent::AssignmentSettled(accepted))
        .unwrap_or_else(|error| panic!("second assignment settlement failed: {error}"));
    assert!(waiting.sends.customer_outcomes.as_slice().is_empty());
    assert!(waiting.sends.diagnostics.is_empty());

    let completed = pool
        .on(ChildReport::new(
            worker,
            assignment.complete(34).into_inner(),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("second completion failed: {error}"));
    assert!(completed.sends.diagnostics.is_empty());
    let mut deliveries = completed.sends.customer_outcomes.into_deliveries();
    assert_eq!(deliveries.len(), 1);
    let outcome = match deliveries
        .pop()
        .unwrap_or_else(|| panic!("second completion emits one customer outcome"))
    {
        ReplyDelivery::Logical(delivery) => delivery.message,
        ReplyDelivery::Established(_) => panic!("the test customer route is logical"),
    };
    assert_eq!(outcome.kind(), FifoOutcomeKind::Completed);
    assert_eq!(outcome.worker_result(), Some(&34));

    let submitted = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(11),
                9,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("third FIFO submission failed: {error}"));
    let assignment = submitted
        .sends
        .worker_assignments
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("released worker receives the third job"));
    let (receipt, delivered) = accepted_assignment(assignment);
    let assignment = delivered.message;
    let mut foreign_creations = CreationSequence::new();
    let _first = foreign_creations
        .issue()
        .unwrap_or_else(|| panic!("first test creation exists"));
    let foreign = foreign_creations
        .issue()
        .unwrap_or_else(|| panic!("second test creation exists"));
    let foreign_completion = pool
        .on(ChildReport::new(
            foreign,
            assignment.complete(55).into_inner(),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("foreign completion input failed: {error}"));
    assert!(
        foreign_completion
            .sends
            .customer_outcomes
            .as_slice()
            .is_empty()
    );
    assert_eq!(foreign_completion.sends.diagnostics.len(), 1);

    let accepted: ActionItemResult<AssignWorker<SearchWorker, u8>> =
        SettledItem::Attempted(ItemSettlement::Accepted(receipt));
    let waiting = pool
        .transition(FifoEvent::AssignmentSettled(accepted))
        .unwrap_or_else(|error| panic!("third assignment settlement failed: {error}"));
    assert!(waiting.sends.customer_outcomes.as_slice().is_empty());
    assert!(waiting.sends.diagnostics.is_empty());

    let draining = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    let mut deliveries = draining.sends.customer_outcomes.into_deliveries();
    assert_eq!(deliveries.len(), 1);
    let outcome = match deliveries
        .pop()
        .unwrap_or_else(|| panic!("shutdown reports the still-assigned job"))
    {
        ReplyDelivery::Logical(delivery) => delivery.message,
        ReplyDelivery::Established(_) => panic!("the test customer route is logical"),
    };
    assert_eq!(outcome.kind(), FifoOutcomeKind::AssignedFailed);
    assert_eq!(outcome.payload(), None);
    let (_, reason) = outcome
        .into_assigned_failed()
        .unwrap_or_else(|_| panic!("shutdown fails the assigned job"));
    assert_eq!(reason, AssignedReturnReason::PoolShutdown);
    drop(foreign_completion);
}

#[tokio::test]
async fn rejected_assignment_is_requeued_and_its_worker_is_quarantined() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let pool = queue::new(
        prepare_search_worker,
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(1),
            dwell: None,
            interruption: RetryOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));

    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("initialization emits one worker creation"));
    let committed = pool
        .on(created_worker(creation))
        .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("created worker awaits initialization"));
    let worker = initialization.worker().creation();
    let initialized_worker = pool
        .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("worker initialization failed: {error}"));
    let startup = initialized_worker
        .sends
        .worker_startups
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("initialized worker begins startup"));
    let activation_started = pool
        .on(startup.started())
        .unwrap_or_else(|error| panic!("startup start failed: {error}"));
    assert!(activation_started.sends.worker_assignments.is_empty());
    let worker_ready = pool
        .on(startup.start(Instant::now).await)
        .unwrap_or_else(|error| panic!("worker readiness failed: {error}"));
    assert!(worker_ready.sends.worker_assignments.is_empty());

    let customer = Recipient::<MessageProtocol<RuntimeAddr, FifoOutcome<Role, u8, u16>>>::global(
        RuntimeAddr(88),
    );
    let submitted = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(20),
                13,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("FIFO submission failed: {error}"));
    let assignment = submitted
        .sends
        .worker_assignments
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("ready worker receives the accepted job"));
    let mut delivery_host = AssignmentDeliveryHost::<SearchWorker>::rejecting();
    let rejected: ActionItemResult<AssignWorker<SearchWorker, u8>> = SettledItem::Attempted({
        let mut progress = Some(InterpretationProgress::Original(assignment));
        AssignWorker::<SearchWorker, u8>::settle::<_, (), Here>(&mut progress, &mut delivery_host)
            .await;
        let Some(InterpretationProgress::Completed(settlement)) = progress else {
            panic!("the actual assignment host must return its complete settlement");
        };
        settlement.into_settlement()
    });
    assert_eq!(delivery_host.rejections(), 1);
    let requeued = pool
        .transition(FifoEvent::AssignmentSettled(rejected))
        .unwrap_or_else(|error| panic!("assignment rejection failed: {error}"));

    assert!(requeued.sends.diagnostics.is_empty());
    assert!(requeued.sends.customer_outcomes.as_slice().is_empty());
    assert!(requeued.sends.worker_assignments.is_empty());
    let shutdown = requeued
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("rejected delivery quarantines its worker"));

    let awaiting_settlement = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("quarantined worker exit failed: {error}"));
    assert!(awaiting_settlement.sends.diagnostics.is_empty());
    assert!(
        awaiting_settlement
            .sends
            .customer_outcomes
            .as_slice()
            .is_empty()
    );
    let retired = pool
        .on(EstablishedShutdownResolved::<SearchWorker>::accepted(
            shutdown.id,
        ))
        .unwrap_or_else(|error| panic!("quarantine shutdown settlement failed: {error}"));
    assert!(retired.sends.diagnostics.is_empty());
    let mut retirement_outcomes = retired.sends.customer_outcomes.into_deliveries();
    assert_eq!(retirement_outcomes.len(), 1);
    let returned = match retirement_outcomes
        .pop()
        .unwrap_or_else(|| panic!("temporary retirement returns the requeued job"))
    {
        ReplyDelivery::Logical(delivery) => delivery.message,
        ReplyDelivery::Established(_) => panic!("the test customer route is logical"),
    };
    let (_, payload, reason) = returned
        .into_returned_queued()
        .unwrap_or_else(|_| panic!("temporary retirement returns a queued outcome"));
    assert_eq!(payload, 13);
    assert_eq!(reason, QueuedReturnReason::NoRecoverableWorkers);

    let duplicate = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("duplicate quarantined exit failed: {error}"));
    assert_eq!(duplicate.sends.diagnostics.len(), 1);
    assert!(duplicate.sends.customer_outcomes.as_slice().is_empty());

    let next = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(21),
                17,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("second FIFO submission failed: {error}"));
    assert!(next.sends.worker_assignments.is_empty());
    let mut next_outcomes = next.sends.customer_outcomes.into_deliveries();
    assert_eq!(next_outcomes.len(), 1);
    let rejected = match next_outcomes
        .pop()
        .unwrap_or_else(|| panic!("retired pool rejects the second submission"))
    {
        ReplyDelivery::Logical(delivery) => delivery.message,
        ReplyDelivery::Established(_) => panic!("the test customer route is logical"),
    };
    assert_eq!(rejected.kind(), FifoOutcomeKind::Rejected);
    let (_, payload, reason) = rejected
        .into_rejected()
        .unwrap_or_else(|_| panic!("retired pool returns a rejected outcome"));
    assert_eq!(payload, 17);
    assert_eq!(reason, AdmissionRejection::NoRecoverableWorkers);

    let draining = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    assert!(draining.sends.customer_outcomes.as_slice().is_empty());
}

#[tokio::test]
async fn rejected_quarantine_shutdown_waits_for_worker_exit() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let pool = queue::new(
        prepare_search_worker,
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(1),
            dwell: None,
            interruption: RetryOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));

    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("initialization emits one worker creation"));
    let committed = pool
        .on(created_worker(creation))
        .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("created worker awaits initialization"));
    let worker = initialization.worker().creation();
    let initialized_worker = pool
        .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("worker initialization failed: {error}"));
    let startup = initialized_worker
        .sends
        .worker_startups
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("initialized worker begins startup"));
    let activation_started = pool
        .on(startup.started())
        .unwrap_or_else(|error| panic!("startup start failed: {error}"));
    assert!(activation_started.sends.worker_assignments.is_empty());
    let worker_ready = pool
        .on(startup.start(Instant::now).await)
        .unwrap_or_else(|error| panic!("worker readiness failed: {error}"));
    assert!(worker_ready.sends.worker_assignments.is_empty());

    let customer = Recipient::<MessageProtocol<RuntimeAddr, FifoOutcome<Role, u8, u16>>>::global(
        RuntimeAddr(88),
    );
    let submitted = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(22),
                19,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("FIFO submission failed: {error}"));
    let assignment = submitted
        .sends
        .worker_assignments
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("ready worker receives the accepted job"));
    let rejected: ActionItemResult<AssignWorker<SearchWorker, u8>> =
        SettledItem::Attempted(ItemSettlement::Rejected {
            item: assignment,
            reason: ExactDeliveryReason::ClosedRecipient,
        });
    let requeued = pool
        .transition(FifoEvent::AssignmentSettled(rejected))
        .unwrap_or_else(|error| panic!("assignment rejection failed: {error}"));
    let shutdown = requeued
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("rejected delivery quarantines its worker"));

    let awaiting_exit = pool
        .on(EstablishedShutdownResolved::<SearchWorker>::rejected(
            shutdown.id,
            ShutdownRejection::AlreadyStopping,
        ))
        .unwrap_or_else(|error| panic!("quarantine shutdown rejection failed: {error}"));
    assert!(awaiting_exit.sends.diagnostics.is_empty());
    assert!(awaiting_exit.sends.customer_outcomes.as_slice().is_empty());

    let mut foreign_creations = CreationSequence::new();
    let _first = foreign_creations
        .issue()
        .unwrap_or_else(|| panic!("first test creation exists"));
    let foreign = foreign_creations
        .issue()
        .unwrap_or_else(|| panic!("second test creation exists"));
    let foreign_exit = pool
        .on(ChildStopped::new(foreign, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("foreign worker exit input failed: {error}"));
    assert_eq!(foreign_exit.sends.diagnostics.len(), 1);

    let retired = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("quarantined worker exit failed: {error}"));
    assert_eq!(retired.sends.diagnostics.len(), 1);
    let mut retirement_outcomes = retired.sends.customer_outcomes.into_deliveries();
    assert_eq!(retirement_outcomes.len(), 1);
    let returned = match retirement_outcomes
        .pop()
        .unwrap_or_else(|| panic!("temporary retirement returns the requeued job"))
    {
        ReplyDelivery::Logical(delivery) => delivery.message,
        ReplyDelivery::Established(_) => panic!("the test customer route is logical"),
    };
    let (_, payload, reason) = returned
        .into_returned_queued()
        .unwrap_or_else(|_| panic!("temporary retirement returns a queued outcome"));
    assert_eq!(payload, 19);
    assert_eq!(reason, QueuedReturnReason::NoRecoverableWorkers);

    let duplicate = pool
        .on(EstablishedShutdownResolved::<SearchWorker>::accepted(
            shutdown.id,
        ))
        .unwrap_or_else(|error| panic!("duplicate shutdown settlement failed: {error}"));
    assert_eq!(duplicate.sends.diagnostics.len(), 1);
    assert!(duplicate.sends.customer_outcomes.as_slice().is_empty());

    let draining = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    assert!(draining.sends.customer_outcomes.as_slice().is_empty());
}

#[tokio::test]
async fn accepted_quarantine_shutdown_still_waits_for_worker_exit() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(1),
        RetryOnInterruption,
        PoolRecovery::temporary(PoolFailureReaction::RetireRole),
    )
    .await;
    let worker = workers
        .pop()
        .unwrap_or_else(|| panic!("the ready worker exists"));
    let customer = Recipient::<MessageProtocol<RuntimeAddr, FifoOutcome<Role, u8, u16>>>::global(
        RuntimeAddr(88),
    );
    let submitted = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(23),
                31,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("FIFO submission failed: {error}"));
    let assignment = submitted
        .sends
        .worker_assignments
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("ready worker receives the accepted job"));
    let rejected: ActionItemResult<AssignWorker<SearchWorker, u8>> =
        SettledItem::Attempted(ItemSettlement::Rejected {
            item: assignment,
            reason: ExactDeliveryReason::ClosedRecipient,
        });
    let requeued = pool
        .transition(FifoEvent::AssignmentSettled(rejected))
        .unwrap_or_else(|error| panic!("assignment rejection failed: {error}"));
    let shutdown = requeued
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("rejected delivery quarantines its worker"));

    let awaiting_exit = pool
        .on(EstablishedShutdownResolved::<SearchWorker>::accepted(
            shutdown.id,
        ))
        .unwrap_or_else(|error| panic!("quarantine shutdown settlement failed: {error}"));
    assert!(awaiting_exit.sends.diagnostics.is_empty());
    assert!(awaiting_exit.sends.customer_outcomes.as_slice().is_empty());

    let retired = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("quarantined worker exit failed: {error}"));
    assert!(retired.sends.diagnostics.is_empty());
    let mut retirement_outcomes = retired.sends.customer_outcomes.into_deliveries();
    assert_eq!(retirement_outcomes.len(), 1);
    let returned = match retirement_outcomes
        .pop()
        .unwrap_or_else(|| panic!("temporary retirement returns the requeued job"))
    {
        ReplyDelivery::Logical(delivery) => delivery.message,
        ReplyDelivery::Established(_) => panic!("the test customer route is logical"),
    };
    let (_, payload, reason) = returned
        .into_returned_queued()
        .unwrap_or_else(|_| panic!("temporary retirement returns a queued outcome"));
    assert_eq!(payload, 31);
    assert_eq!(reason, QueuedReturnReason::NoRecoverableWorkers);

    let duplicate = pool
        .on(EstablishedShutdownResolved::<SearchWorker>::accepted(
            shutdown.id,
        ))
        .unwrap_or_else(|error| panic!("duplicate shutdown settlement failed: {error}"));
    assert_eq!(duplicate.sends.diagnostics.len(), 1);
    assert!(duplicate.sends.customer_outcomes.as_slice().is_empty());
}

#[tokio::test]
async fn temporary_retirement_reassigns_retry_to_a_surviving_worker() {
    let roles = OrderedRoles::new(Role::Search, [Role::Index])
        .unwrap_or_else(|_| panic!("two distinct roles are a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(1),
        RetryOnInterruption,
        PoolRecovery::temporary(PoolFailureReaction::RetireRole),
    )
    .await;
    let stopped_worker = workers.remove(0);
    let customer = Recipient::<MessageProtocol<RuntimeAddr, FifoOutcome<Role, u8, u16>>>::global(
        RuntimeAddr(88),
    );
    let submitted = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(24),
                37,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("FIFO submission failed: {error}"));
    let assignment = submitted
        .sends
        .worker_assignments
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("first ready worker receives the accepted job"));
    let (receipt, delivered) = accepted_assignment(assignment);
    let assignment = delivered.message;
    let accepted: ActionItemResult<AssignWorker<SearchWorker, u8>> =
        SettledItem::Attempted(ItemSettlement::Accepted(receipt));
    let waiting = pool
        .transition(FifoEvent::AssignmentSettled(accepted))
        .unwrap_or_else(|error| panic!("assignment settlement failed: {error}"));
    assert!(waiting.sends.customer_outcomes.as_slice().is_empty());

    let retired = pool
        .on(ChildStopped::new(
            stopped_worker,
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("worker exit input failed: {error}"));
    assert!(retired.sends.diagnostics.is_empty());
    assert!(retired.sends.customer_outcomes.as_slice().is_empty());
    let reassigned = retired
        .sends
        .worker_assignments
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("surviving worker receives the retried job"));
    let (receipt, delivered) = accepted_assignment(reassigned);
    assert_eq!(*delivered.message.payload(), 37);
    let accepted: ActionItemResult<AssignWorker<SearchWorker, u8>> =
        SettledItem::Attempted(ItemSettlement::Accepted(receipt));
    let waiting = pool
        .transition(FifoEvent::AssignmentSettled(accepted))
        .unwrap_or_else(|error| panic!("retried assignment settlement failed: {error}"));
    assert!(waiting.sends.customer_outcomes.as_slice().is_empty());
    drop(assignment);
}

#[tokio::test]
async fn temporary_stop_pool_shuts_down_only_surviving_workers() {
    let roles = OrderedRoles::new(Role::Search, [Role::Index])
        .unwrap_or_else(|_| panic!("two distinct roles are a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        PoolRecovery::temporary(PoolFailureReaction::StopPool),
    )
    .await;
    let stopped_worker = workers.remove(0);

    let stopping = pool
        .on(ChildStopped::new(
            stopped_worker,
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("worker exit input failed: {error}"));
    assert!(matches!(stopping.become_, Step::Continue));
    assert_eq!(stopping.sends.worker_shutdowns.len(), 1);
    assert!(stopping.sends.customer_outcomes.as_slice().is_empty());
}

#[tokio::test]
async fn permanent_worker_stop_emits_one_affine_source_request() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        PoolRecovery::permanent(
            SearchSource,
            RecoveryPolicy {
                limit: RestartLimit::new(3, Duration::from_secs(10)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
    )
    .await;
    let worker = workers
        .pop()
        .unwrap_or_else(|| panic!("the ready worker exists"));

    let stopped = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("worker exit input failed: {error}"));
    assert!(stopped.sends.diagnostics.is_empty());
    let mut requests = stopped.sends.worker_preparations.into_items();
    assert_eq!(requests.len(), 1);
    let request = requests
        .pop()
        .unwrap_or_else(|| panic!("permanent stop prepares one replacement"));
    let mut starting = start_worker_preparation!(pool, request);
    let (source, role) = starting.source_and_role();
    assert_eq!(source, &mut SearchSource);
    assert_eq!(role, &Role::Search);
}

#[tokio::test]
async fn transient_normal_stop_retires_without_preparation() {
    for outcome in [Ok(Exit::Normal), Ok(Exit::Collected)] {
        let roles = OrderedRoles::new(Role::Search, [])
            .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
        let ReadySearchPool {
            mut pool,
            mut workers,
        } = ready_search_pool(
            roles,
            BacklogCapacity::new(1),
            FailOnInterruption,
            PoolRecovery::transient(
                SearchSource,
                RecoveryPolicy {
                    limit: RestartLimit::new(3, Duration::from_secs(10)),
                    delay: RestartRelease::immediate(),
                    failure: PoolFailureReaction::RetireRole,
                },
            ),
        )
        .await;
        let worker = workers
            .pop()
            .unwrap_or_else(|| panic!("the ready worker exists"));

        let retired = pool
            .on(ChildStopped::new(worker, outcome, Instant::now()))
            .unwrap_or_else(|error| panic!("worker exit input failed: {error}"));
        assert!(retired.sends.worker_preparations.is_empty());
        let customer =
            Recipient::<MessageProtocol<RuntimeAddr, FifoOutcome<Role, u8, u16>>>::global(
                RuntimeAddr(88),
            );
        let rejected = pool
            .receive(
                RuntimeAddr(7),
                FifoCommand::submit(
                    SubmissionId::new(25),
                    41,
                    customer,
                    Admission::at(Instant::now()),
                ),
            )
            .unwrap_or_else(|error| panic!("FIFO submission failed: {error}"));
        let mut outcomes = rejected.sends.customer_outcomes.into_deliveries();
        let outcome = match outcomes
            .pop()
            .unwrap_or_else(|| panic!("a retired one-role pool rejects new work"))
        {
            ReplyDelivery::Logical(delivery) => delivery.message,
            ReplyDelivery::Established(_) => panic!("the test customer route is logical"),
        };
        let (_, payload, reason) = outcome
            .into_rejected()
            .unwrap_or_else(|_| panic!("the unavailable pool returns a rejection"));
        assert_eq!(payload, 41);
        assert_eq!(reason, AdmissionRejection::NoRecoverableWorkers);
    }
}

#[tokio::test]
async fn transient_abnormal_stop_emits_one_affine_source_request() {
    let outcomes = [
        Ok(Exit::LinkDied(RuntimeAddr(99))),
        Ok(Exit::SupervisionFailed(
            SupervisionFailureReason::StableChildStopped,
        )),
        Err(Crash::Failed),
        Err(Crash::EnvironmentFailed),
        Err(Crash::CapabilityFailed),
        Err(Crash::Panicked),
        Err(Crash::Cancelled),
    ];
    for outcome in outcomes {
        let roles = OrderedRoles::new(Role::Search, [])
            .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
        let ReadySearchPool {
            mut pool,
            mut workers,
        } = ready_search_pool(
            roles,
            BacklogCapacity::new(0),
            FailOnInterruption,
            PoolRecovery::transient(
                SearchSource,
                RecoveryPolicy {
                    limit: RestartLimit::new(3, Duration::from_secs(10)),
                    delay: RestartRelease::immediate(),
                    failure: PoolFailureReaction::RetireRole,
                },
            ),
        )
        .await;
        let worker = workers
            .pop()
            .unwrap_or_else(|| panic!("the ready worker exists"));

        let stopped = pool
            .on(ChildStopped::new(worker, outcome, Instant::now()))
            .unwrap_or_else(|error| panic!("worker crash input failed: {error}"));
        assert_eq!(stopped.sends.worker_preparations.len(), 1);
    }
}

#[tokio::test]
async fn concurrent_stops_do_not_duplicate_the_affine_source() {
    let roles = OrderedRoles::new(Role::Search, [Role::Index])
        .unwrap_or_else(|_| panic!("two distinct roles are a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        PoolRecovery::permanent(
            SearchSource,
            RecoveryPolicy {
                limit: RestartLimit::new(3, Duration::from_secs(10)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
    )
    .await;

    let first = pool
        .on(ChildStopped::new(
            workers.remove(0),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("first worker exit input failed: {error}"));
    assert_eq!(first.sends.worker_preparations.len(), 1);
    let second = pool
        .on(ChildStopped::new(
            workers.remove(0),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("second worker exit input failed: {error}"));
    assert!(second.sends.worker_preparations.is_empty());
    assert!(second.sends.diagnostics.is_empty());
}

#[tokio::test]
async fn accepted_preparation_starts_one_immediate_replacement() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        PoolRecovery::permanent(
            SearchSource,
            RecoveryPolicy {
                limit: RestartLimit::new(3, Duration::from_secs(10)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
    )
    .await;
    let stopped = pool
        .on(ChildStopped::new(
            workers
                .pop()
                .unwrap_or_else(|| panic!("the ready worker exists")),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("worker exit input failed: {error}"));
    let request = stopped
        .sends
        .worker_preparations
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("permanent stop prepares one replacement"));
    let ControlFlow::Break(preparation) =
        start_worker_preparation!(pool, request).accept(WorkerSubmission::immediate(SearchWorker))
    else {
        panic!("one selected role completes in one preparation")
    };
    let restarting = pool
        .transition(FifoEvent::WorkerPreparationReturned(preparation))
        .unwrap_or_else(|error| panic!("worker preparation settlement failed: {error}"));
    assert!(restarting.sends.diagnostics.is_empty());
    assert_eq!(restarting.creates.len(), 1);
    assert!(restarting.sends.worker_preparations.is_empty());
}

#[tokio::test]
async fn returned_source_prepares_the_first_waiting_role() {
    let roles = OrderedRoles::new(Role::Search, [Role::Index])
        .unwrap_or_else(|_| panic!("two distinct roles are a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        PoolRecovery::permanent(
            SearchSource,
            RecoveryPolicy {
                limit: RestartLimit::new(3, Duration::from_secs(10)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
    )
    .await;
    let first = pool
        .on(ChildStopped::new(
            workers.remove(0),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("first worker exit input failed: {error}"));
    let first_request = first
        .sends
        .worker_preparations
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("first stop owns the source request"));
    let waiting = pool
        .on(ChildStopped::new(
            workers.remove(0),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("second worker exit input failed: {error}"));
    assert!(waiting.sends.worker_preparations.is_empty());
    let ControlFlow::Break(preparation) = start_worker_preparation!(pool, first_request)
        .accept(WorkerSubmission::immediate(SearchWorker))
    else {
        panic!("one selected role completes in one preparation")
    };

    let restarting = pool
        .transition(FifoEvent::WorkerPreparationReturned(preparation))
        .unwrap_or_else(|error| panic!("worker preparation settlement failed: {error}"));
    assert!(restarting.sends.diagnostics.is_empty());
    assert_eq!(restarting.creates.len(), 1);
    let mut requests = restarting.sends.worker_preparations.into_items();
    assert_eq!(requests.len(), 1);
    let request = requests
        .pop()
        .unwrap_or_else(|| panic!("returned source serves one waiting role"));
    let mut starting = start_worker_preparation!(pool, request);
    let (source, role) = starting.source_and_role();
    assert_eq!(source, &mut SearchSource);
    assert_eq!(role, &Role::Index);
}

#[tokio::test]
async fn delayed_replacement_waits_for_schedule_and_timer() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        PoolRecovery::permanent(
            SearchSource,
            RecoveryPolicy {
                limit: RestartLimit::new(3, Duration::from_secs(10)),
                delay: RestartRelease::constant(Duration::from_secs(1))
                    .unwrap_or_else(|error| panic!("positive restart delay rejected: {error}")),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
    )
    .await;
    let stopped = pool
        .on(ChildStopped::new(
            workers
                .pop()
                .unwrap_or_else(|| panic!("the ready worker exists")),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("worker exit input failed: {error}"));
    let request = stopped
        .sends
        .worker_preparations
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("permanent stop prepares one replacement"));
    let ControlFlow::Break(preparation) =
        start_worker_preparation!(pool, request).accept(WorkerSubmission::immediate(SearchWorker))
    else {
        panic!("one selected role completes in one preparation")
    };
    let scheduling = pool
        .transition(FifoEvent::WorkerPreparationReturned(preparation))
        .unwrap_or_else(|error| panic!("worker preparation settlement failed: {error}"));
    assert!(scheduling.creates.is_empty());
    let schedule = scheduling
        .sends
        .restart_schedules
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("delayed recovery requests one timer"));
    assert_eq!(schedule.after, Duration::from_secs(1));

    let waiting = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(TimerScheduled {
                id: schedule.id,
                generation: schedule.generation,
            }),
        )))
        .unwrap_or_else(|error| panic!("restart schedule settlement failed: {error}"));
    assert!(waiting.creates.is_empty());
    assert!(waiting.sends.diagnostics.is_empty());
    let restarting = pool
        .on(TimerElapsed::new(schedule.id, schedule.generation))
        .unwrap_or_else(|error| panic!("restart timer input failed: {error}"));
    assert_eq!(restarting.creates.len(), 1);
    assert!(restarting.sends.diagnostics.is_empty());
}

#[tokio::test]
async fn restart_limit_denial_retires_the_role_without_creation() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        PoolRecovery::permanent(
            SearchSource,
            RecoveryPolicy {
                limit: RestartLimit::new(0, Duration::from_secs(10)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
    )
    .await;
    let stopped = pool
        .on(ChildStopped::new(
            workers
                .pop()
                .unwrap_or_else(|| panic!("the ready worker exists")),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("worker exit input failed: {error}"));
    let request = stopped
        .sends
        .worker_preparations
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("permanent stop prepares one replacement"));
    let ControlFlow::Break(preparation) =
        start_worker_preparation!(pool, request).accept(WorkerSubmission::immediate(SearchWorker))
    else {
        panic!("one selected role completes in one preparation")
    };
    let denied = pool
        .transition(FifoEvent::WorkerPreparationReturned(preparation))
        .unwrap_or_else(|error| panic!("worker preparation settlement failed: {error}"));
    assert!(denied.creates.is_empty());
    assert_eq!(denied.sends.diagnostics.len(), 1);
}

#[tokio::test]
async fn restart_limit_keeps_a_charge_at_the_inclusive_cutoff() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        PoolRecovery::permanent(
            SearchSource,
            RecoveryPolicy {
                limit: RestartLimit::new(1, Duration::from_secs(10)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
    )
    .await;
    let first_stop = Instant::now();
    let first = pool
        .on(ChildStopped::new(
            workers
                .pop()
                .unwrap_or_else(|| panic!("the ready worker exists")),
            Ok(Exit::Normal),
            first_stop,
        ))
        .unwrap_or_else(|error| panic!("first worker exit input failed: {error}"));
    let first_request = first
        .sends
        .worker_preparations
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("the first stop prepares one replacement"));
    let ControlFlow::Break(first_preparation) = start_worker_preparation!(pool, first_request)
        .accept(WorkerSubmission::immediate(SearchWorker))
    else {
        panic!("one selected role completes in one preparation")
    };
    let first_replacement = pool
        .transition(FifoEvent::WorkerPreparationReturned(first_preparation))
        .unwrap_or_else(|error| panic!("first preparation settlement failed: {error}"));
    let committed = pool
        .on(created_worker(
            first_replacement
                .creates
                .into_iter()
                .next()
                .unwrap_or_else(|| panic!("the first replacement is created")),
        ))
        .unwrap_or_else(|error| panic!("replacement creation failed: {error}"));
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("the replacement awaits initialization"));
    let replacement = initialization.worker().creation();
    let initialized = pool
        .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("replacement initialization failed: {error}"));
    let startup = initialized
        .sends
        .worker_startups
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("the replacement begins startup"));
    let activation_started = pool
        .on(startup.started())
        .unwrap_or_else(|error| panic!("replacement startup start failed: {error}"));
    assert!(activation_started.sends.worker_assignments.is_empty());
    let replacement_ready = pool
        .on(startup.start(Instant::now).await)
        .unwrap_or_else(|error| panic!("replacement readiness failed: {error}"));
    assert!(replacement_ready.sends.worker_assignments.is_empty());

    let cutoff_stop = first_stop + Duration::from_secs(10);
    let second = pool
        .on(ChildStopped::new(
            replacement,
            Ok(Exit::Normal),
            cutoff_stop,
        ))
        .unwrap_or_else(|error| panic!("replacement exit input failed: {error}"));
    let second_request = second
        .sends
        .worker_preparations
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("the second stop prepares one replacement"));
    let ControlFlow::Break(second_preparation) = start_worker_preparation!(pool, second_request)
        .accept(WorkerSubmission::immediate(SearchWorker))
    else {
        panic!("one selected role completes in one preparation")
    };
    let denied = pool
        .transition(FifoEvent::WorkerPreparationReturned(second_preparation))
        .unwrap_or_else(|error| panic!("second preparation settlement failed: {error}"));
    assert!(denied.creates.is_empty());
    assert_eq!(denied.sends.diagnostics.len(), 1);
}

#[tokio::test]
async fn rejected_restart_schedule_retires_without_creation() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        PoolRecovery::permanent(
            SearchSource,
            RecoveryPolicy {
                limit: RestartLimit::new(3, Duration::from_secs(10)),
                delay: RestartRelease::constant(Duration::from_secs(1))
                    .unwrap_or_else(|error| panic!("positive restart delay rejected: {error}")),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
    )
    .await;
    let stopped = pool
        .on(ChildStopped::new(
            workers
                .pop()
                .unwrap_or_else(|| panic!("the ready worker exists")),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("worker exit input failed: {error}"));
    let request = stopped
        .sends
        .worker_preparations
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("permanent stop prepares one replacement"));
    let ControlFlow::Break(preparation) =
        start_worker_preparation!(pool, request).accept(WorkerSubmission::immediate(SearchWorker))
    else {
        panic!("one selected role completes in one preparation")
    };
    let scheduling = pool
        .transition(FifoEvent::WorkerPreparationReturned(preparation))
        .unwrap_or_else(|error| panic!("worker preparation settlement failed: {error}"));
    let schedule = scheduling
        .sends
        .restart_schedules
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("delayed recovery requests one timer"));
    let rejected = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Rejected {
                item: schedule,
                reason: ScheduleAfterRejection::DeadlineOverflow,
            },
        )))
        .unwrap_or_else(|error| panic!("restart schedule rejection failed: {error}"));
    assert!(rejected.creates.is_empty());
    assert_eq!(rejected.sends.diagnostics.len(), 1);
}

#[tokio::test]
async fn rejected_preparation_restores_source_for_next_waiting_role() {
    let roles = OrderedRoles::new(Role::Search, [Role::Index])
        .unwrap_or_else(|_| panic!("two distinct roles are a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        PoolRecovery::permanent(
            FallibleSearchSource,
            RecoveryPolicy {
                limit: RestartLimit::new(3, Duration::from_secs(10)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
    )
    .await;
    let request = stop_search_worker(&mut pool, workers.remove(0));
    let waiting = pool
        .on(ChildStopped::new(
            workers.remove(0),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("second worker exit input failed: {error}"));
    assert!(waiting.sends.worker_preparations.is_empty());

    let starting = start_worker_preparation!(pool, request);
    let failed = pool
        .transition(FifoEvent::WorkerPreparationReturned(
            starting.reject_source(SearchSourceRejection::Closed),
        ))
        .unwrap_or_else(|error| panic!("worker preparation rejection failed: {error}"));
    assert!(failed.creates.is_empty());
    assert_eq!(failed.sends.diagnostics.len(), 1);
    let mut requests = failed.sends.worker_preparations.into_items();
    assert_eq!(requests.len(), 1);
    let request = requests
        .pop()
        .unwrap_or_else(|| panic!("returned source serves the waiting role"));
    let mut starting = start_worker_preparation!(pool, request);
    let (source, role) = starting.source_and_role();
    assert_eq!(source, &mut FallibleSearchSource);
    assert_eq!(role, &Role::Index);
}

#[tokio::test]
async fn rejected_preparation_preserves_source_and_reason_custody() {
    let source_drops = Arc::new(AtomicUsize::new(0));
    let reason_drops = Arc::new(AtomicUsize::new(0));
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        PoolRecovery::permanent(
            TrackedSearchSource(Arc::clone(&source_drops)),
            RecoveryPolicy {
                limit: RestartLimit::new(3, Duration::from_secs(10)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
    )
    .await;
    let request = stop_search_worker(
        &mut pool,
        workers
            .pop()
            .unwrap_or_else(|| panic!("the ready worker exists")),
    );

    let starting = start_worker_preparation!(pool, request);
    let failed = pool
        .transition(FifoEvent::WorkerPreparationReturned(
            starting.reject_source(TrackedSourceRejection(Arc::clone(&reason_drops))),
        ))
        .unwrap_or_else(|error| panic!("worker preparation rejection failed: {error}"));
    assert_eq!(source_drops.load(Ordering::SeqCst), 0);
    assert_eq!(reason_drops.load(Ordering::SeqCst), 0);

    drop(failed);
    assert_eq!(source_drops.load(Ordering::SeqCst), 0);
    assert_eq!(reason_drops.load(Ordering::SeqCst), 1);
    drop(pool);
    assert_eq!(source_drops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn worker_preparation_rejection_retires_the_role() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        PoolRecovery::permanent(
            FallibleSearchSource,
            RecoveryPolicy {
                limit: RestartLimit::new(3, Duration::from_secs(10)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
    )
    .await;
    let request = stop_search_worker(
        &mut pool,
        workers
            .pop()
            .unwrap_or_else(|| panic!("the ready worker exists")),
    );
    let preparation =
        start_worker_preparation!(pool, request).reject(SearchWorkerRejection::Unavailable);

    let failed = pool
        .transition(FifoEvent::WorkerPreparationReturned(preparation))
        .unwrap_or_else(|error| panic!("worker preparation failure input failed: {error}"));
    assert!(failed.creates.is_empty());
    assert!(failed.sends.worker_preparations.is_empty());
    assert_eq!(failed.sends.diagnostics.len(), 1);
    assert_search_pool_unavailable(&mut pool, 31);
}

#[tokio::test]
async fn preparation_failure_can_stop_the_pool_and_drain_surviving_workers() {
    let roles = OrderedRoles::new(Role::Search, [Role::Index])
        .unwrap_or_else(|_| panic!("two distinct roles are a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        PoolRecovery::permanent(
            FallibleSearchSource,
            RecoveryPolicy {
                limit: RestartLimit::new(3, Duration::from_secs(10)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::StopPool,
            },
        ),
    )
    .await;
    let request = stop_search_worker(&mut pool, workers.remove(0));
    let preparation =
        start_worker_preparation!(pool, request).reject(SearchWorkerRejection::Unavailable);

    let draining = pool
        .transition(FifoEvent::WorkerPreparationReturned(preparation))
        .unwrap_or_else(|error| panic!("worker preparation failure input failed: {error}"));
    assert!(draining.creates.is_empty());
    assert!(draining.sends.worker_preparations.is_empty());
    assert_eq!(draining.sends.worker_shutdowns.len(), 1);
    assert_eq!(draining.sends.diagnostics.len(), 1);
    assert!(matches!(draining.become_, Step::Continue));
}

#[tokio::test]
async fn corrupt_preparation_retires_the_role_without_losing_its_source() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        PoolRecovery::permanent(
            FallibleSearchSource,
            RecoveryPolicy {
                limit: RestartLimit::new(3, Duration::from_secs(10)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
    )
    .await;
    let request = stop_search_worker(
        &mut pool,
        workers
            .pop()
            .unwrap_or_else(|| panic!("the ready worker exists")),
    );

    let failed = pool
        .transition(FifoEvent::WorkerPreparationStarted(SettledItem::Attempted(
            ItemSettlement::Corrupt {
                item: request,
                fault: InterpreterFault::CorruptTraversal,
            },
        )))
        .unwrap_or_else(|error| panic!("corrupt preparation input failed: {error}"));
    assert!(failed.creates.is_empty());
    assert!(failed.sends.worker_preparations.is_empty());
    assert_eq!(failed.sends.diagnostics.len(), 1);
    assert_search_pool_unavailable(&mut pool, 32);
}

#[tokio::test]
async fn unattempted_preparation_retires_the_role_without_losing_its_source() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let ReadySearchPool {
        mut pool,
        mut workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        PoolRecovery::permanent(
            FallibleSearchSource,
            RecoveryPolicy {
                limit: RestartLimit::new(3, Duration::from_secs(10)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
    )
    .await;
    let request = stop_search_worker(
        &mut pool,
        workers
            .pop()
            .unwrap_or_else(|| panic!("the ready worker exists")),
    );

    let failed = pool
        .transition(FifoEvent::WorkerPreparationStarted(
            SettledItem::Unattempted(request),
        ))
        .unwrap_or_else(|error| panic!("unattempted preparation input failed: {error}"));
    assert!(failed.creates.is_empty());
    assert!(failed.sends.worker_preparations.is_empty());
    assert_eq!(failed.sends.diagnostics.len(), 1);
    assert_search_pool_unavailable(&mut pool, 33);
}

#[tokio::test]
async fn foreign_preparation_cannot_advance_another_pool() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let recovery = || {
        PoolRecovery::permanent(
            SearchSource,
            RecoveryPolicy {
                limit: RestartLimit::new(3, Duration::from_secs(10)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        )
    };
    let ReadySearchPool {
        pool: mut first_pool,
        workers: mut first_workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        recovery(),
    )
    .await;
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let ReadySearchPool {
        pool: mut second_pool,
        workers: mut second_workers,
    } = ready_search_pool(
        roles,
        BacklogCapacity::new(0),
        FailOnInterruption,
        recovery(),
    )
    .await;
    let foreign = stop_search_worker(
        &mut first_pool,
        first_workers
            .pop()
            .unwrap_or_else(|| panic!("the first worker exists")),
    );
    let expected = stop_search_worker(
        &mut second_pool,
        second_workers
            .pop()
            .unwrap_or_else(|| panic!("the second worker exists")),
    );
    let ControlFlow::Break(foreign) = start_worker_preparation!(first_pool, foreign)
        .accept(WorkerSubmission::immediate(SearchWorker))
    else {
        panic!("one selected role completes in one preparation")
    };

    let rejected = second_pool
        .transition(FifoEvent::WorkerPreparationReturned(foreign))
        .unwrap_or_else(|error| panic!("foreign preparation input failed: {error}"));
    assert!(rejected.creates.is_empty());
    assert!(rejected.sends.worker_preparations.is_empty());
    assert_eq!(rejected.sends.diagnostics.len(), 1);

    let ControlFlow::Break(expected) = start_worker_preparation!(second_pool, expected)
        .accept(WorkerSubmission::immediate(SearchWorker))
    else {
        panic!("one selected role completes in one preparation")
    };
    let accepted = second_pool
        .transition(FifoEvent::WorkerPreparationReturned(expected))
        .unwrap_or_else(|error| panic!("exact preparation input failed: {error}"));
    assert_eq!(accepted.creates.len(), 1);
    assert!(accepted.sends.diagnostics.is_empty());
}

#[tokio::test]
async fn corrupt_restart_schedule_retires_without_creation() {
    let (mut pool, schedule) = scheduling_search_replacement().await;

    let failed = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Corrupt {
                item: schedule,
                fault: InterpreterFault::CorruptTraversal,
            },
        )))
        .unwrap_or_else(|error| panic!("corrupt restart schedule failed: {error}"));
    assert!(failed.creates.is_empty());
    assert_eq!(failed.sends.diagnostics.len(), 1);
    assert_search_pool_unavailable(&mut pool, 34);
}

#[tokio::test]
async fn unattempted_restart_schedule_retires_without_creation() {
    let (mut pool, schedule) = scheduling_search_replacement().await;

    let failed = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Unattempted(
            schedule,
        )))
        .unwrap_or_else(|error| panic!("unattempted restart schedule failed: {error}"));
    assert!(failed.creates.is_empty());
    assert_eq!(failed.sends.diagnostics.len(), 1);
    assert_search_pool_unavailable(&mut pool, 35);
}

#[tokio::test]
async fn restart_schedule_and_timer_require_exact_correlation_once() {
    let (mut pool, schedule) = scheduling_search_replacement().await;
    let scheduled = TimerScheduled {
        id: schedule.id,
        generation: schedule.generation,
    };
    let foreign_scheduled = TimerScheduled {
        id: TimerId(schedule.id.0 + 1),
        generation: schedule.generation,
    };

    let foreign = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(foreign_scheduled),
        )))
        .unwrap_or_else(|error| panic!("foreign restart schedule input failed: {error}"));
    assert!(foreign.creates.is_empty());
    assert_eq!(foreign.sends.diagnostics.len(), 1);

    let waiting = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(scheduled),
        )))
        .unwrap_or_else(|error| panic!("exact restart schedule input failed: {error}"));
    assert!(waiting.creates.is_empty());
    assert!(waiting.sends.diagnostics.is_empty());

    let duplicate_schedule = pool
        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(scheduled),
        )))
        .unwrap_or_else(|error| panic!("duplicate restart schedule input failed: {error}"));
    assert!(duplicate_schedule.creates.is_empty());
    assert_eq!(duplicate_schedule.sends.diagnostics.len(), 1);

    let foreign_timer = pool
        .on(TimerElapsed::new(
            TimerId(schedule.id.0 + 1),
            schedule.generation,
        ))
        .unwrap_or_else(|error| panic!("foreign restart timer input failed: {error}"));
    assert!(foreign_timer.creates.is_empty());
    assert_eq!(foreign_timer.sends.diagnostics.len(), 1);

    let restarted = pool
        .on(TimerElapsed::new(schedule.id, schedule.generation))
        .unwrap_or_else(|error| panic!("exact restart timer input failed: {error}"));
    assert_eq!(restarted.creates.len(), 1);
    assert!(restarted.sends.diagnostics.is_empty());

    let duplicate_timer = pool
        .on(TimerElapsed::new(schedule.id, schedule.generation))
        .unwrap_or_else(|error| panic!("duplicate restart timer input failed: {error}"));
    assert!(duplicate_timer.creates.is_empty());
    assert_eq!(duplicate_timer.sends.diagnostics.len(), 1);
}

#[tokio::test]
async fn worker_exit_waits_for_delivery_then_retries_the_same_job() {
    let roles = OrderedRoles::new(Role::Search, [])
        .unwrap_or_else(|_| panic!("one role is a valid FIFO roster"));
    let pool = queue::new(
        prepare_search_worker,
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(1),
            dwell: None,
            interruption: RetryOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));

    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("initialization emits one worker creation"));
    let committed = pool
        .on(created_worker(creation))
        .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("created worker awaits initialization"));
    let worker = initialization.worker().creation();
    let initialized_worker = pool
        .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("worker initialization failed: {error}"));
    let startup = initialized_worker
        .sends
        .worker_startups
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("initialized worker begins startup"));
    let activation_started = pool
        .on(startup.started())
        .unwrap_or_else(|error| panic!("startup start failed: {error}"));
    assert!(activation_started.sends.worker_assignments.is_empty());
    let worker_ready = pool
        .on(startup.start(Instant::now).await)
        .unwrap_or_else(|error| panic!("worker readiness failed: {error}"));
    assert!(worker_ready.sends.worker_assignments.is_empty());

    let customer = Recipient::<MessageProtocol<RuntimeAddr, FifoOutcome<Role, u8, u16>>>::global(
        RuntimeAddr(88),
    );
    let submitted = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(30),
                23,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("FIFO submission failed: {error}"));
    let assignment = submitted
        .sends
        .worker_assignments
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("ready worker receives the accepted job"));
    let (receipt, delivered) = accepted_assignment(assignment);
    let assignment = delivered.message;

    let mut foreign_creations = CreationSequence::new();
    let _first = foreign_creations
        .issue()
        .unwrap_or_else(|| panic!("first test creation exists"));
    let foreign = foreign_creations
        .issue()
        .unwrap_or_else(|| panic!("second test creation exists"));
    let foreign_exit = pool
        .on(ChildStopped::new(foreign, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("foreign worker exit input failed: {error}"));
    assert_eq!(foreign_exit.sends.diagnostics.len(), 1);
    assert!(foreign_exit.sends.customer_outcomes.as_slice().is_empty());

    let stopped = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("worker exit input failed: {error}"));
    assert!(stopped.sends.diagnostics.is_empty());
    assert!(stopped.sends.customer_outcomes.as_slice().is_empty());
    assert!(stopped.sends.worker_assignments.is_empty());

    let duplicate = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("duplicate worker exit input failed: {error}"));
    assert_eq!(duplicate.sends.diagnostics.len(), 1);
    assert!(duplicate.sends.customer_outcomes.as_slice().is_empty());

    let accepted: ActionItemResult<AssignWorker<SearchWorker, u8>> =
        SettledItem::Attempted(ItemSettlement::Accepted(receipt));
    let interrupted = pool
        .transition(FifoEvent::AssignmentSettled(accepted))
        .unwrap_or_else(|error| panic!("assignment settlement failed: {error}"));
    assert!(interrupted.sends.diagnostics.is_empty());
    let mut outcomes = interrupted.sends.customer_outcomes.into_deliveries();
    assert_eq!(outcomes.len(), 1);
    let returned = match outcomes
        .pop()
        .unwrap_or_else(|| panic!("the final temporary worker returns the retried job"))
    {
        ReplyDelivery::Logical(delivery) => delivery.message,
        ReplyDelivery::Established(_) => panic!("the test customer route is logical"),
    };
    assert_eq!(returned.kind(), FifoOutcomeKind::ReturnedQueued);
    let (_, payload, reason) = returned
        .into_returned_queued()
        .unwrap_or_else(|_| panic!("temporary retirement returns the retried job as queued"));
    assert_eq!(payload, 23);
    assert_eq!(reason, QueuedReturnReason::NoRecoverableWorkers);
    assert!(interrupted.sends.worker_assignments.is_empty());

    let draining = pool
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("FIFO shutdown failed: {error}"));
    assert!(draining.sends.customer_outcomes.as_slice().is_empty());
    drop(assignment);
}

#[tokio::test]
async fn worker_exit_after_delivery_returns_the_job_under_fail_policy() {
    let roles = OrderedRoles::new(Role::Search, [Role::Index])
        .unwrap_or_else(|_| panic!("two distinct roles are a valid FIFO roster"));
    let pool = queue::new(
        prepare_search_worker,
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid policy")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs the pool"));

    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let mut workers = Vec::new();
    for creation in initialized.actions.creates {
        let committed = pool
            .on(created_worker(creation))
            .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
        let initialization = committed
            .sends
            .worker_initializations
            .into_requests()
            .pop()
            .unwrap_or_else(|| panic!("created worker awaits initialization"));
        workers.push(initialization.worker().creation());
        let initialized_worker = pool
            .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
            .unwrap_or_else(|error| panic!("worker initialization failed: {error}"));
        let startup = initialized_worker
            .sends
            .worker_startups
            .into_requests()
            .pop()
            .unwrap_or_else(|| panic!("initialized worker begins startup"));
        let activation_started = pool
            .on(startup.started())
            .unwrap_or_else(|error| panic!("startup start failed: {error}"));
        assert!(activation_started.sends.worker_assignments.is_empty());
        let worker_ready = pool
            .on(startup.start(Instant::now).await)
            .unwrap_or_else(|error| panic!("worker readiness failed: {error}"));
        assert!(worker_ready.sends.worker_assignments.is_empty());
    }
    assert_eq!(workers.len(), 2);
    let worker = workers
        .pop()
        .unwrap_or_else(|| panic!("the second worker exists"));
    let idle_worker = workers
        .pop()
        .unwrap_or_else(|| panic!("the first worker exists"));
    let idle_stopped = pool
        .on(ChildStopped::new(
            idle_worker,
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("idle worker exit input failed: {error}"));
    assert!(idle_stopped.sends.diagnostics.is_empty());
    assert!(idle_stopped.sends.customer_outcomes.as_slice().is_empty());

    let customer = Recipient::<MessageProtocol<RuntimeAddr, FifoOutcome<Role, u8, u16>>>::global(
        RuntimeAddr(88),
    );
    let submitted = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(40),
                29,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("FIFO submission failed: {error}"));
    let assignment = submitted
        .sends
        .worker_assignments
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("ready worker receives the accepted job"));
    let (receipt, delivered) = accepted_assignment(assignment);
    let assignment = delivered.message;
    let accepted: ActionItemResult<AssignWorker<SearchWorker, u8>> =
        SettledItem::Attempted(ItemSettlement::Accepted(receipt));
    let waiting = pool
        .transition(FifoEvent::AssignmentSettled(accepted))
        .unwrap_or_else(|error| panic!("assignment settlement failed: {error}"));
    assert!(waiting.sends.customer_outcomes.as_slice().is_empty());

    let interrupted = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("worker exit input failed: {error}"));
    assert!(interrupted.sends.diagnostics.is_empty());
    assert!(interrupted.sends.worker_assignments.is_empty());
    let mut outcomes = interrupted.sends.customer_outcomes.into_deliveries();
    assert_eq!(outcomes.len(), 1);
    let failed = match outcomes
        .pop()
        .unwrap_or_else(|| panic!("Fail reports the interrupted job"))
    {
        ReplyDelivery::Logical(delivery) => delivery.message,
        ReplyDelivery::Established(_) => panic!("the test customer route is logical"),
    };
    assert_eq!(failed.kind(), FifoOutcomeKind::AssignedFailed);
    assert_eq!(failed.payload(), None);
    let (_, reason) = failed
        .into_assigned_failed()
        .unwrap_or_else(|_| panic!("Fail reports one assigned outcome"));
    assert_eq!(reason, AssignedReturnReason::WorkerStopped);

    let duplicate = pool
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|error| panic!("duplicate worker exit input failed: {error}"));
    assert_eq!(duplicate.sends.diagnostics.len(), 1);
    assert!(duplicate.sends.customer_outcomes.as_slice().is_empty());
    drop(assignment);
}

#[tokio::test]
async fn queued_cancellation_frees_full_backlog_slot_immediately_while_worker_stays_busy() {
    let roles = OrderedRoles::single(Role::Search);
    let ReadySearchPool { mut pool, workers } = ready_search_pool(
        roles,
        BacklogCapacity::new(1),
        FailOnInterruption,
        PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole),
    )
    .await;
    let worker = workers[0];
    let customer = Recipient::<MessageProtocol<RuntimeAddr, FifoOutcome<Role, u8, u16>>>::global(
        RuntimeAddr(88),
    );
    let cancel_recipient =
        Recipient::<MessageProtocol<RuntimeAddr, FifoCancelReply>>::global(RuntimeAddr(89));

    let first_submitted = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(10),
                41,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("first submission failed: {error}"));
    let mut first_outcomes = first_submitted.sends.customer_outcomes.into_deliveries();
    let first_outcome = match first_outcomes
        .pop()
        .unwrap_or_else(|| panic!("first submission emits Accepted"))
    {
        ReplyDelivery::Logical(delivery) => delivery.message,
        ReplyDelivery::Established(_) => panic!("logical customer route"),
    };
    let (_, first_job) = first_outcome
        .into_accepted()
        .unwrap_or_else(|_| panic!("first submission is accepted"));
    let mut first_assignments = first_submitted.sends.worker_assignments.into_items();
    let first_action = first_assignments
        .pop()
        .unwrap_or_else(|| panic!("idle worker receives first job"));
    let (first_receipt, first_delivered) = accepted_assignment(first_action);
    let first_assignment = first_delivered.message;

    let second_submitted = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(11),
                42,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("second submission failed: {error}"));
    let mut second_outcomes = second_submitted.sends.customer_outcomes.into_deliveries();
    let second_outcome = match second_outcomes
        .pop()
        .unwrap_or_else(|| panic!("second submission emits Accepted"))
    {
        ReplyDelivery::Logical(delivery) => delivery.message,
        ReplyDelivery::Established(_) => panic!("logical customer route"),
    };
    let (_, waiting_job) = second_outcome
        .into_accepted()
        .unwrap_or_else(|_| panic!("second submission queues in backlog"));
    assert!(second_submitted.sends.worker_assignments.is_empty());

    let full_rejected = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(12),
                43,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("third submission failed: {error}"));
    let mut full_outcomes = full_rejected.sends.customer_outcomes.into_deliveries();
    let full_outcome = match full_outcomes
        .pop()
        .unwrap_or_else(|| panic!("full backlog emits Rejected"))
    {
        ReplyDelivery::Logical(delivery) => delivery.message,
        ReplyDelivery::Established(_) => panic!("logical customer route"),
    };
    let (rejected_submission, rejected_payload, rejected_reason) = full_outcome
        .into_rejected()
        .unwrap_or_else(|_| panic!("third submission rejects while backlog is full"));
    assert_eq!(rejected_submission, SubmissionId::new(12));
    assert_eq!(rejected_payload, 43);
    assert_eq!(rejected_reason, AdmissionRejection::BacklogFull);

    let cancelled = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::cancel(waiting_job.clone(), cancel_recipient),
        )
        .unwrap_or_else(|error| panic!("queued cancellation failed: {error}"));
    assert!(matches!(cancelled.become_, Step::Continue));
    assert!(cancelled.sends.worker_assignments.is_empty());
    assert!(cancelled.sends.diagnostics.is_empty());
    let mut cancel_outcomes = cancelled.sends.customer_outcomes.into_deliveries();
    assert_eq!(cancel_outcomes.len(), 1);
    let returned_outcome = match cancel_outcomes
        .pop()
        .unwrap_or_else(|| panic!("cancelled waiting job returns to customer"))
    {
        ReplyDelivery::Logical(delivery) => {
            assert_eq!(delivery.to.address(), RuntimeAddr(88));
            delivery.message
        }
        ReplyDelivery::Established(_) => panic!("logical customer route"),
    };
    let (returned_job, returned_payload, returned_reason) = returned_outcome
        .into_returned_queued()
        .unwrap_or_else(|_| panic!("cancelled job returns queued custody"));
    assert_eq!(returned_job, waiting_job);
    assert_eq!(returned_payload, 42);
    assert_eq!(returned_reason, QueuedReturnReason::Cancelled);
    let mut cancel_replies = cancelled.sends.cancel_replies.into_deliveries();
    assert_eq!(cancel_replies.len(), 1);
    let cancel_reply = match cancel_replies
        .pop()
        .unwrap_or_else(|| panic!("cancellation emits one immediate reply"))
    {
        ReplyDelivery::Logical(delivery) => {
            assert_eq!(delivery.to.address(), RuntimeAddr(89));
            delivery.message
        }
        ReplyDelivery::Established(_) => panic!("logical cancel route"),
    };
    assert_eq!(
        cancel_reply,
        FifoCancelReply::Removed {
            job: waiting_job.clone()
        }
    );

    let readmitted = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(13),
                44,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("re-admission into freed slot failed: {error}"));
    assert!(readmitted.sends.worker_assignments.is_empty());
    let mut readmitted_outcomes = readmitted.sends.customer_outcomes.into_deliveries();
    let readmitted_outcome = match readmitted_outcomes
        .pop()
        .unwrap_or_else(|| panic!("re-admitted submission emits Accepted"))
    {
        ReplyDelivery::Logical(delivery) => delivery.message,
        ReplyDelivery::Established(_) => panic!("logical customer route"),
    };
    let (readmitted_sub, replacement_job) = readmitted_outcome
        .into_accepted()
        .unwrap_or_else(|_| panic!("freed backlog slot accepts new work immediately"));
    assert_eq!(readmitted_sub, SubmissionId::new(13));
    assert_eq!(replacement_job.get(), 3);

    let repeated = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::cancel(waiting_job.clone(), cancel_recipient),
        )
        .unwrap_or_else(|error| panic!("repeated cancellation failed: {error}"));
    assert!(repeated.sends.customer_outcomes.as_slice().is_empty());
    let mut repeated_replies = repeated.sends.cancel_replies.into_deliveries();
    assert_eq!(repeated_replies.len(), 1);
    let repeated_reply = match repeated_replies
        .pop()
        .unwrap_or_else(|| panic!("repeated cancellation emits Stale"))
    {
        ReplyDelivery::Logical(delivery) => delivery.message,
        ReplyDelivery::Established(_) => panic!("logical cancel route"),
    };
    assert_eq!(repeated_reply, FifoCancelReply::Stale { job: waiting_job });

    let accepted_first: ActionItemResult<AssignWorker<SearchWorker, u8>> =
        SettledItem::Attempted(ItemSettlement::Accepted(first_receipt));
    let settled_first = pool
        .transition(FifoEvent::AssignmentSettled(accepted_first))
        .unwrap_or_else(|error| panic!("first delivery acceptance failed: {error}"));
    assert!(settled_first.sends.customer_outcomes.as_slice().is_empty());
    let completed_first = pool
        .on(ChildReport::new(
            worker,
            first_assignment.complete(141).into_inner(),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("first completion failed: {error}"));
    let mut completed_outcomes = completed_first.sends.customer_outcomes.into_deliveries();
    let completed_outcome = match completed_outcomes
        .pop()
        .unwrap_or_else(|| panic!("first completion emits Completed"))
    {
        ReplyDelivery::Logical(delivery) => delivery.message,
        ReplyDelivery::Established(_) => panic!("logical customer route"),
    };
    let (completed_id, completed_val) = completed_outcome
        .into_completed()
        .unwrap_or_else(|_| panic!("first job completed"));
    assert_eq!(completed_id, first_job);
    assert_eq!(completed_val, 141);
    let mut next_assignments = completed_first.sends.worker_assignments.into_items();
    let next_action = next_assignments
        .pop()
        .unwrap_or_else(|| panic!("replacement queued job dispatches next"));
    let (_, next_delivered) = accepted_assignment(next_action);
    assert_eq!(*next_delivered.message.payload(), 44);
}

#[tokio::test]
async fn queued_cancellation_leaves_admission_full_until_overflow_retry_dispatches() {
    let roles = OrderedRoles::new(Role::Search, [Role::Index])
        .unwrap_or_else(|_| panic!("two distinct roles are a valid FIFO roster"));
    let ReadySearchPool { mut pool, workers } = ready_search_pool(
        roles,
        BacklogCapacity::new(1),
        RetryOnInterruption,
        PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole),
    )
    .await;
    let customer = Recipient::<MessageProtocol<RuntimeAddr, FifoOutcome<Role, u8, u16>>>::global(
        RuntimeAddr(88),
    );
    let cancel_recipient =
        Recipient::<MessageProtocol<RuntimeAddr, FifoCancelReply>>::global(RuntimeAddr(89));
    let mut assignments = Vec::new();
    for (submission, payload) in [(1, 41), (2, 42)] {
        let submitted = pool
            .receive(
                RuntimeAddr(7),
                FifoCommand::submit(
                    SubmissionId::new(submission),
                    payload,
                    customer,
                    Admission::at(Instant::now()),
                ),
            )
            .expect("idle worker receives the submission");
        assert_eq!(submitted.sends.customer_outcomes.as_slice().len(), 1);
        let Ok([assignment]): Result<[_; 1], _> =
            submitted.sends.worker_assignments.into_items().try_into()
        else {
            panic!("one assignment per idle worker");
        };
        assignments.push(assignment);
    }
    let Ok([rejected_assignment, busy_assignment]): Result<[_; 2], _> = assignments.try_into()
    else {
        panic!("both workers have assignments");
    };
    let (receipt, delivered) = accepted_assignment(busy_assignment);
    let settled = pool
        .transition(FifoEvent::AssignmentSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(receipt),
        )))
        .expect("the second worker accepts its assignment");
    assert!(settled.sends.customer_outcomes.as_slice().is_empty());
    assert!(settled.sends.worker_assignments.is_empty());

    let queued = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(3),
                43,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .expect("third submission reaches the backlog");
    assert!(queued.sends.worker_assignments.is_empty());
    let Ok([ReplyDelivery::Logical(admitted)]): Result<[_; 1], _> =
        queued.sends.customer_outcomes.into_deliveries().try_into()
    else {
        panic!("queued submission emits one logical outcome");
    };
    let (_, queued_job) = admitted
        .message
        .into_accepted()
        .unwrap_or_else(|_| panic!("third submission is queued"));

    let mut host = AssignmentDeliveryHost::rejecting();
    let mut progress = Some(InterpretationProgress::Original(rejected_assignment));
    AssignWorker::<SearchWorker, u8>::settle::<_, (), Here>(&mut progress, &mut host).await;
    let Some(InterpretationProgress::Completed(rejected)) = progress else {
        panic!("rejected delivery settles");
    };
    let requeued = pool
        .transition(FifoEvent::AssignmentSettled(SettledItem::Attempted(
            rejected.into_settlement(),
        )))
        .expect("rejected delivery requeues while the other worker is busy");
    assert!(requeued.sends.worker_assignments.is_empty());
    assert!(requeued.sends.customer_outcomes.as_slice().is_empty());
    assert_eq!(requeued.sends.worker_shutdowns.len(), 1);

    let cancelled = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::cancel(queued_job.clone(), cancel_recipient),
        )
        .expect("cancellation settles with the retry still queued");
    assert!(cancelled.sends.worker_assignments.is_empty());
    let Ok([ReplyDelivery::Logical(reply)]): Result<[_; 1], _> =
        cancelled.sends.cancel_replies.into_deliveries().try_into()
    else {
        panic!("cancellation emits one logical reply");
    };
    assert_eq!(reply.to.address(), RuntimeAddr(89));
    assert_eq!(
        reply.message,
        FifoCancelReply::Removed {
            job: queued_job.clone()
        }
    );
    let Ok([ReplyDelivery::Logical(outcome)]): Result<[_; 1], _> = cancelled
        .sends
        .customer_outcomes
        .into_deliveries()
        .try_into()
    else {
        panic!("cancellation emits one logical customer outcome");
    };
    assert_eq!(outcome.to.address(), RuntimeAddr(88));
    let returned = outcome
        .message
        .into_returned_queued()
        .unwrap_or_else(|_| panic!("cancellation returns the original queued custody"));
    assert_eq!(returned, (queued_job, 43, QueuedReturnReason::Cancelled));

    let full = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(4),
                44,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .expect("submission settles with backlog at capacity");
    assert!(full.sends.worker_assignments.is_empty());
    let Ok([ReplyDelivery::Logical(rejected)]): Result<[_; 1], _> =
        full.sends.customer_outcomes.into_deliveries().try_into()
    else {
        panic!("full backlog emits one logical outcome");
    };
    let rejection = rejected
        .message
        .into_rejected()
        .unwrap_or_else(|_| panic!("the retry still fills the backlog"));
    assert_eq!(
        rejection,
        (SubmissionId::new(4), 44, AdmissionRejection::BacklogFull)
    );

    let completed = pool
        .on(ChildReport::new(
            workers[1],
            delivered.message.complete(142).into_inner(),
            Instant::now(),
        ))
        .expect("completion dispatches the retry to the remaining worker");
    let Ok([retry]): Result<[_; 1], _> = completed.sends.worker_assignments.into_items().try_into()
    else {
        panic!("completion emits one retry assignment");
    };
    let (_, retry_delivery) = accepted_assignment(retry);
    assert_eq!(*retry_delivery.message.payload(), 41);

    let reopened = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(5),
                45,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .expect("submission settles after the retry dispatches");
    assert!(reopened.sends.worker_assignments.is_empty());
    let Ok([ReplyDelivery::Logical(admitted)]): Result<[_; 1], _> = reopened
        .sends
        .customer_outcomes
        .into_deliveries()
        .try_into()
    else {
        panic!("reopened backlog emits one logical outcome");
    };
    let (admitted_submission, _) = admitted
        .message
        .into_accepted()
        .unwrap_or_else(|_| panic!("new work can queue once the retry dispatches"));
    assert_eq!(admitted_submission, SubmissionId::new(5));
}

#[tokio::test]
async fn cancelling_middle_queued_job_preserves_strict_fifo_order_of_survivors() {
    let roles = OrderedRoles::single(Role::Search);
    let ReadySearchPool { mut pool, workers } = ready_search_pool(
        roles,
        BacklogCapacity::new(3),
        FailOnInterruption,
        PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole),
    )
    .await;
    let worker = workers[0];
    let customer = Recipient::<MessageProtocol<RuntimeAddr, FifoOutcome<Role, u8, u16>>>::global(
        RuntimeAddr(88),
    );
    let cancel_recipient =
        Recipient::<MessageProtocol<RuntimeAddr, FifoCancelReply>>::global(RuntimeAddr(89));

    let active_submitted = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(1),
                10,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("active submission failed: {error}"));
    let mut active_items = active_submitted.sends.worker_assignments.into_items();
    let active_action = active_items
        .pop()
        .unwrap_or_else(|| panic!("worker receives active job"));
    let (active_receipt, active_delivered) = accepted_assignment(active_action);
    let active_assignment = active_delivered.message;

    let mut queued_jobs = Vec::new();
    for (sub, payload) in [(2_u64, 21_u8), (3, 22), (4, 23)] {
        let submitted = pool
            .receive(
                RuntimeAddr(7),
                FifoCommand::submit(
                    SubmissionId::new(sub),
                    payload,
                    customer,
                    Admission::at(Instant::now()),
                ),
            )
            .unwrap_or_else(|error| panic!("queued submission {sub} failed: {error}"));
        let mut outcomes = submitted.sends.customer_outcomes.into_deliveries();
        let outcome = match outcomes
            .pop()
            .unwrap_or_else(|| panic!("queued submission emits Accepted"))
        {
            ReplyDelivery::Logical(delivery) => delivery.message,
            ReplyDelivery::Established(_) => panic!("logical customer route"),
        };
        let (_, job) = outcome
            .into_accepted()
            .unwrap_or_else(|_| panic!("queued submission is accepted"));
        queued_jobs.push(job);
    }
    let middle_job = queued_jobs[1].clone();

    let cancelled = pool
        .receive(
            RuntimeAddr(7),
            FifoCommand::cancel(middle_job.clone(), cancel_recipient),
        )
        .unwrap_or_else(|error| panic!("middle cancellation failed: {error}"));
    let mut cancel_replies = cancelled.sends.cancel_replies.into_deliveries();
    let reply = match cancel_replies
        .pop()
        .unwrap_or_else(|| panic!("middle cancellation emits Removed"))
    {
        ReplyDelivery::Logical(delivery) => delivery.message,
        ReplyDelivery::Established(_) => panic!("logical cancel route"),
    };
    assert_eq!(reply, FifoCancelReply::Removed { job: middle_job });

    let accepted_active: ActionItemResult<AssignWorker<SearchWorker, u8>> =
        SettledItem::Attempted(ItemSettlement::Accepted(active_receipt));
    let _settled = pool
        .transition(FifoEvent::AssignmentSettled(accepted_active))
        .unwrap_or_else(|error| panic!("active settlement failed: {error}"));
    let after_active = pool
        .on(ChildReport::new(
            worker,
            active_assignment.complete(110).into_inner(),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("active completion failed: {error}"));
    let mut first_survivor_items = after_active.sends.worker_assignments.into_items();
    let first_survivor_action = first_survivor_items
        .pop()
        .unwrap_or_else(|| panic!("first survivor A dispatches"));
    let (first_survivor_receipt, first_survivor_delivered) =
        accepted_assignment(first_survivor_action);
    let first_survivor_assignment = first_survivor_delivered.message;
    assert_eq!(*first_survivor_assignment.payload(), 21);

    let accepted_first: ActionItemResult<AssignWorker<SearchWorker, u8>> =
        SettledItem::Attempted(ItemSettlement::Accepted(first_survivor_receipt));
    let _settled = pool
        .transition(FifoEvent::AssignmentSettled(accepted_first))
        .unwrap_or_else(|error| panic!("first survivor settlement failed: {error}"));
    let after_first = pool
        .on(ChildReport::new(
            worker,
            first_survivor_assignment.complete(121).into_inner(),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("first survivor completion failed: {error}"));
    let mut second_survivor_items = after_first.sends.worker_assignments.into_items();
    let second_survivor_action = second_survivor_items
        .pop()
        .unwrap_or_else(|| panic!("second survivor C dispatches in FIFO order"));
    let (_, second_survivor_delivered) = accepted_assignment(second_survivor_action);
    assert_eq!(*second_survivor_delivered.message.payload(), 23);
}

#[tokio::test]
async fn assigned_and_requeued_jobs_report_already_assigned_while_foreign_and_draining_report_exact_verdicts()
 {
    let customer = Recipient::<MessageProtocol<RuntimeAddr, FifoOutcome<Role, u8, u16>>>::global(
        RuntimeAddr(88),
    );
    let cancel_recipient =
        Recipient::<MessageProtocol<RuntimeAddr, FifoCancelReply>>::global(RuntimeAddr(89));

    // 1. Busy worker + foreign pool JobId with equal ordinal 1 + Draining ShuttingDown.
    let ReadySearchPool {
        pool: mut pool_a,
        workers: workers_a,
    } = ready_search_pool(
        OrderedRoles::single(Role::Search),
        BacklogCapacity::new(1),
        RetryOnInterruption,
        PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole),
    )
    .await;
    let ReadySearchPool {
        pool: mut pool_b, ..
    } = ready_search_pool(
        OrderedRoles::single(Role::Search),
        BacklogCapacity::new(1),
        FailOnInterruption,
        PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole),
    )
    .await;

    let sub_a1 = pool_a
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(1),
                51,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("pool A first submit failed: {error}"));
    let mut out_a1 = sub_a1.sends.customer_outcomes.into_deliveries();
    let job_a1 = match out_a1.pop().unwrap_or_else(|| panic!("pool A Accepted")) {
        ReplyDelivery::Logical(d) => {
            d.message
                .into_accepted()
                .unwrap_or_else(|_| panic!("pool A Accepted"))
                .1
        }
        ReplyDelivery::Established(_) => panic!("logical route"),
    };
    let mut assign_a1 = sub_a1.sends.worker_assignments.into_items();
    let action_a1 = assign_a1
        .pop()
        .unwrap_or_else(|| panic!("pool A worker assigned"));

    let sub_a2 = pool_a
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(2),
                52,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("pool A second submit failed: {error}"));
    let mut out_a2 = sub_a2.sends.customer_outcomes.into_deliveries();
    let job_a2 = match out_a2.pop().unwrap_or_else(|| panic!("pool A Accepted 2")) {
        ReplyDelivery::Logical(d) => {
            d.message
                .into_accepted()
                .unwrap_or_else(|_| panic!("pool A Accepted 2"))
                .1
        }
        ReplyDelivery::Established(_) => panic!("logical route"),
    };

    let _sub_b1 = pool_b
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(1),
                61,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("pool B first submit failed: {error}"));
    let sub_b2 = pool_b
        .receive(
            RuntimeAddr(7),
            FifoCommand::submit(
                SubmissionId::new(2),
                62,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("pool B second submit failed: {error}"));
    let mut out_b2 = sub_b2.sends.customer_outcomes.into_deliveries();
    let job_b2 = match out_b2.pop().unwrap_or_else(|| panic!("pool B Accepted 2")) {
        ReplyDelivery::Logical(d) => {
            d.message
                .into_accepted()
                .unwrap_or_else(|_| panic!("pool B Accepted 2"))
                .1
        }
        ReplyDelivery::Established(_) => panic!("logical route"),
    };
    assert_eq!(job_a2.get(), job_b2.get());
    assert_ne!(job_a2, job_b2);

    // Cross-pool Unknown: cancelling pool B's ordinal-2 JobId on pool A must not touch pool A's ordinal-2 queued job.
    let foreign_cancel = pool_a
        .receive(
            RuntimeAddr(7),
            FifoCommand::cancel(job_b2.clone(), cancel_recipient),
        )
        .unwrap_or_else(|error| panic!("foreign cancel failed: {error}"));
    assert!(foreign_cancel.sends.customer_outcomes.as_slice().is_empty());
    let mut foreign_replies = foreign_cancel.sends.cancel_replies.into_deliveries();
    let foreign_reply = match foreign_replies.pop().unwrap() {
        ReplyDelivery::Logical(d) => d.message,
        ReplyDelivery::Established(_) => panic!("logical route"),
    };
    assert_eq!(foreign_reply, FifoCancelReply::Unknown { job: job_b2 });

    // Busy worker AlreadyAssigned.
    let busy_cancel = pool_a
        .receive(
            RuntimeAddr(7),
            FifoCommand::cancel(job_a1.clone(), cancel_recipient),
        )
        .unwrap_or_else(|error| panic!("busy cancel failed: {error}"));
    assert!(busy_cancel.sends.customer_outcomes.as_slice().is_empty());
    let mut busy_replies = busy_cancel.sends.cancel_replies.into_deliveries();
    let busy_reply = match busy_replies.pop().unwrap() {
        ReplyDelivery::Logical(d) => d.message,
        ReplyDelivery::Established(_) => panic!("logical route"),
    };
    assert_eq!(
        busy_reply,
        FifoCancelReply::AlreadyAssigned {
            job: job_a1.clone()
        }
    );

    // Reject delivery of action_a1 -> job_a1 returns to backlog with assigned_role: Some(Role::Search) while worker_a quarantines.
    let mut reject_host = AssignmentDeliveryHost::rejecting();
    let mut progress = Some(InterpretationProgress::Original(action_a1));
    AssignWorker::<SearchWorker, u8>::settle::<_, (), Here>(&mut progress, &mut reject_host).await;
    let Some(InterpretationProgress::Completed(rejected_settlement)) = progress else {
        panic!("rejected assignment completes settlement");
    };
    let quarantined = pool_a
        .transition(FifoEvent::AssignmentSettled(SettledItem::Attempted(
            rejected_settlement.into_settlement(),
        )))
        .unwrap_or_else(|error| panic!("rejected assignment transition failed: {error}"));
    assert_eq!(quarantined.sends.worker_shutdowns.len(), 1);

    // Cancelling requeued job_a1 must still report AlreadyAssigned, whereas still-unassigned job_a2 remains cancellable!
    let requeued_cancel = pool_a
        .receive(
            RuntimeAddr(7),
            FifoCommand::cancel(job_a1.clone(), cancel_recipient),
        )
        .unwrap_or_else(|error| panic!("requeued cancel failed: {error}"));
    assert!(
        requeued_cancel
            .sends
            .customer_outcomes
            .as_slice()
            .is_empty()
    );
    let mut requeued_replies = requeued_cancel.sends.cancel_replies.into_deliveries();
    let requeued_reply = match requeued_replies.pop().unwrap() {
        ReplyDelivery::Logical(d) => d.message,
        ReplyDelivery::Established(_) => panic!("logical route"),
    };
    assert_eq!(
        requeued_reply,
        FifoCancelReply::AlreadyAssigned {
            job: job_a1.clone()
        }
    );

    // Shutting down pool_a extracts backlog and enters Draining (waiting for workers_a[0] exit + shutdown).
    let draining = pool_a
        .receive(RuntimeAddr(7), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("pool A shutdown failed: {error}"));
    assert!(matches!(draining.become_, Step::Continue));
    assert_eq!(draining.sends.customer_outcomes.as_slice().len(), 2);

    let drain_cancel = pool_a
        .receive(
            RuntimeAddr(7),
            FifoCommand::cancel(job_a2.clone(), cancel_recipient),
        )
        .unwrap_or_else(|error| panic!("drain cancel failed: {error}"));
    assert!(drain_cancel.sends.customer_outcomes.as_slice().is_empty());
    assert!(drain_cancel.sends.diagnostics.is_empty());
    let mut drain_replies = drain_cancel.sends.cancel_replies.into_deliveries();
    let drain_reply = match drain_replies.pop().unwrap() {
        ReplyDelivery::Logical(d) => d.message,
        ReplyDelivery::Established(_) => panic!("logical route"),
    };
    assert_eq!(
        drain_reply,
        FifoCancelReply::ShuttingDown {
            job: job_a2.clone()
        }
    );
    let _ = workers_a;
}
