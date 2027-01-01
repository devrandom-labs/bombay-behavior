//! Lifecycle messages published by both direct-worker pools.
//!
//! Every law runs unchanged against `FifoPool` and `KeyedPool`. Each law reads
//! the messages of one transition at a time, so a message published by the
//! wrong transition fails even when the complete history looks right.

mod installed_control;
#[path = "pool_lifecycle/sequences.rs"]
mod sequences;

use core::future::ready;
use core::ops::ControlFlow;
use std::convert::Infallible;
use std::time::{Duration, Instant};

use behavior::{
    ActionItemResult, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase,
    ChildCreationOutcome, ChildHead, ChildNamespaceExhausted, ChildReport, CommittedChild,
    CreateChild, CreationId, CreationSettlement, CreationsSettled, Delivery, EndpointAddress,
    EstablishedActor, EstablishedDelivery, EstablishedRecipient, InterpreterRequests,
    ItemSettlement, Never, NoBirths, NoSends, Protocol, Recipient, ReportToParent, SettledItem,
    Step, User,
};
use behavior_actors::composition::replies::MixedReplies;
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::queue::{self, FifoCommand, FifoEvent, FifoPool};
use behavior_actors::pool::router::{self, BindingCapacity, KeyedCommand, KeyedEvent, KeyedPool};
use behavior_actors::pool::{
    Admission, AssignWorker, Assignment, BacklogCapacity, Completion, FailOnInterruption,
    PoolFailureReaction, PoolLifecycle, PoolLifecycleEvent, PoolRecovery, RecoveryPolicy,
    SubmissionId,
};
use behavior_actors::worker::{
    InitializeWorker, OrderedRoles, PrepareWorkers, RestartLimit, RestartRelease, StartWorker,
    StartingWorkerPreparation, StartupLimit, StartupPlan, StartupRejection,
    WorkerInitializationFailure, WorkerInitializationOutcome, WorkerInitializationReport,
    WorkerPreparation, WorkerSource, WorkerStartup, WorkerStartupGrant, WorkerSubmission,
};
use behavior_actors::{
    Activate as _, Active, ChildStopped, Crash, EstablishedShutdownResolved, Exit, ReplyDeliveries,
    ReplyDelivery, ReplyRoute, ScheduleAfter, ScheduleAfterRejection, ShutdownId, StopOnShutdown,
    TerminalOutcome, TimerElapsed, TimerScheduled,
};

use assignment_delivery::accepted_assignment;
use installed_control::InstalledControl;

#[path = "support/assignment_delivery.rs"]
#[allow(
    dead_code,
    reason = "these laws only deliver assignments that are accepted"
)]
mod assignment_delivery;

const CLIENT: RuntimeAddr = RuntimeAddr(7);
const CUSTOMER: RuntimeAddr = RuntimeAddr(8);
const EXACT_INBOX: Endpoint = Endpoint(901);
const NAMED_INBOX: RuntimeAddr = RuntimeAddr(902);
const WINDOW: Duration = Duration::from_secs(10);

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
        = InstalledControl<B, Endpoint>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(installed: &Self::Installed<B>) -> Endpoint
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>,
    {
        *installed.endpoint()
    }

    fn address<P>(endpoint: &Endpoint) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        RuntimeAddr(endpoint.0)
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
enum Role {
    Search,
    Index,
}

struct SearchWorker;

impl Protocol for SearchWorker {
    type Addr = RuntimeAddr;
    type Msg = Assignment<u8>;
}

impl BehaviorBase for SearchWorker {
    type Base = Self;

    fn base(&self) -> &Self {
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

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let result = u16::from(*event.message.payload()) + 100;
        Ok(behavior::Actions::cont().with_send(event.message.complete(result)))
    }
}

type WorkerProtocol = <SearchWorker as Behavior>::Protocol;

#[derive(Debug)]
enum WorkerRefusal {
    Unavailable,
}

#[derive(Debug)]
enum SourceRefusal {
    Closed,
}

#[derive(Debug)]
enum StartupRefusal {
    IndexMissing,
}

struct SearchStartup;

impl StartupPlan for SearchStartup {
    type Ready = ();
    type Rejection = StartupRefusal;

    fn start(self) -> impl Future<Output = Result<(), StartupRefusal>> + Send {
        ready(Ok(()))
    }
}

struct SearchSource;

impl WorkerSource<Role, SearchWorker, SearchStartup> for SearchSource {
    type WorkerRejection = WorkerRefusal;
    type SourceRejection = SourceRefusal;
}

type Preparation = PrepareWorkers<SearchSource, Role, SearchWorker, SearchStartup>;
type StartingPreparation =
    StartingWorkerPreparation<SearchSource, Role, SearchWorker, SearchStartup, ()>;
type ReturnedPreparation = WorkerPreparation<SearchSource, Role, SearchWorker, SearchStartup>;
type WorkerCreation = CreateChild<RuntimeAddr, StopOnShutdown<SearchWorker>>;

struct LifecycleInbox;

impl Protocol for LifecycleInbox {
    type Addr = RuntimeAddr;
    type Msg = PoolLifecycle<Role>;
}

type ExactInbox = EstablishedRecipient<LifecycleInbox>;
type NamedInbox = Recipient<LifecycleInbox>;
type EitherInbox = ReplyRoute<LifecycleInbox>;

fn exact_inbox() -> ExactInbox {
    EstablishedRecipient::issued(EXACT_INBOX)
}

fn named_inbox() -> NamedInbox {
    Recipient::global(NAMED_INBOX)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Published {
    Admitted(Role, u32),
    Restarted(Role, u32),
    Retired(Role),
    Evicted(u64),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Target {
    Exact,
    Named,
}

fn read(lifecycle: &PoolLifecycle<Role>) -> Published {
    match lifecycle.event() {
        PoolLifecycleEvent::RestartAdmitted { role, recovery } => {
            Published::Admitted(*role, recovery.get())
        }
        PoolLifecycleEvent::Restarted { role, recovery } => {
            Published::Restarted(*role, recovery.get())
        }
        PoolLifecycleEvent::RoleRetired { role } => Published::Retired(*role),
        PoolLifecycleEvent::BindingEvicted { generation } => Published::Evicted(generation.get()),
    }
}

fn read_exact(delivery: &EstablishedDelivery<LifecycleInbox>) -> (Target, Published) {
    assert_eq!(delivery.to, exact_inbox());
    (Target::Exact, read(&delivery.message))
}

fn read_named(delivery: &Delivery<LifecycleInbox>) -> (Target, Published) {
    assert_eq!(delivery.to.address(), NAMED_INBOX);
    (Target::Named, read(&delivery.message))
}

/// One lifecycle lane as the selected route types it.
trait LifecycleLane {
    fn deliveries(&self) -> Vec<(Target, Published)>;
}

impl LifecycleLane for NoSends {
    fn deliveries(&self) -> Vec<(Target, Published)> {
        Vec::new()
    }
}

impl LifecycleLane for Vec<EstablishedDelivery<LifecycleInbox>> {
    fn deliveries(&self) -> Vec<(Target, Published)> {
        self.iter().map(read_exact).collect()
    }
}

impl LifecycleLane for Vec<Delivery<LifecycleInbox>> {
    fn deliveries(&self) -> Vec<(Target, Published)> {
        self.iter().map(read_named).collect()
    }
}

impl LifecycleLane
    for ReplyDeliveries<Delivery<LifecycleInbox>, EstablishedDelivery<LifecycleInbox>>
{
    fn deliveries(&self) -> Vec<(Target, Published)> {
        self.as_slice()
            .iter()
            .map(|delivery| match delivery {
                ReplyDelivery::Logical(delivery) => read_named(delivery),
                ReplyDelivery::Established(delivery) => read_exact(delivery),
            })
            .collect()
    }
}

enum Input {
    Submit(u64, Role),
    Shutdown,
    Created(CreatedWorkers),
    Initialized(WorkerInitializationReport<SearchWorker, SearchStartup>),
    Startup(WorkerStartup<SearchWorker, SearchStartup>),
    Stopped(ChildStopped<RuntimeAddr>),
    Completed(ChildReport<Completion<u16>>),
    Assigned(ActionItemResult<AssignWorker<WorkerProtocol, u8>>),
    PreparationStarted(ActionItemResult<Preparation>),
    PreparationReturned(ReturnedPreparation),
    ScheduleSettled(ActionItemResult<ScheduleAfter>),
    DelayElapsed(TimerElapsed),
    ShutdownSettled(EstablishedShutdownResolved<WorkerProtocol>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Progress {
    Running,
    Stopped,
}

/// Length of every lane other than the lifecycle lane, and the pool's progress.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct LaneLengths {
    creations: usize,
    observations: usize,
    initializations: usize,
    startups: usize,
    outcomes: usize,
    management_replies: usize,
    assignments: usize,
    preparations: usize,
    schedules: usize,
    shutdowns: usize,
    diagnostics: usize,
    progress: Progress,
}

impl LaneLengths {
    /// A transition that emits nothing and keeps the pool running.
    const QUIET: Self = Self {
        creations: 0,
        observations: 0,
        initializations: 0,
        startups: 0,
        outcomes: 0,
        management_replies: 0,
        assignments: 0,
        preparations: 0,
        schedules: 0,
        shutdowns: 0,
        diagnostics: 0,
        progress: Progress::Running,
    };
}

/// Every effect of one transition that a law continues from.
struct Turn {
    lengths: LaneLengths,
    deliveries: Vec<(Target, Published)>,
    creations: Vec<WorkerCreation>,
    initializations: Vec<InitializeWorker<SearchWorker, SearchStartup>>,
    startups: Vec<StartWorker<SearchWorker, SearchStartup>>,
    assignments: Vec<AssignWorker<WorkerProtocol, u8>>,
    preparations: Vec<Preparation>,
    schedules: Vec<ScheduleAfter>,
    shutdowns: Vec<ShutdownId>,
}

impl Turn {
    fn published(&self) -> Vec<Published> {
        self.deliveries
            .iter()
            .map(|(_, published)| *published)
            .collect()
    }

    fn silent(self) -> Self {
        assert_eq!(self.published(), []);
        self
    }

    fn progress(&self) -> Progress {
        self.lengths.progress
    }
}

fn only<T>(mut values: Vec<T>) -> T {
    assert_eq!(values.len(), 1);
    values.remove(0)
}

macro_rules! read_turn {
    ($actions:expr, $management_replies:ident) => {{
        let actions = $actions;
        let sends = actions.sends;
        let creations: Vec<_> = actions.creates.into_iter().collect();
        let initializations = sends.worker_initializations.into_requests();
        let startups = sends.worker_startups.into_requests();
        let assignments = sends.worker_assignments.into_items();
        let preparations = sends.worker_preparations.into_items();
        let schedules = sends.restart_schedules.into_items();
        let shutdowns: Vec<_> = sends
            .worker_shutdowns
            .into_requests()
            .into_iter()
            .map(|request| request.id)
            .collect();
        Turn {
            lengths: LaneLengths {
                creations: creations.len(),
                observations: sends.worker_observations.len(),
                initializations: initializations.len(),
                startups: startups.len(),
                outcomes: sends.customer_outcomes.as_slice().len(),
                management_replies: sends.$management_replies.as_slice().len(),
                assignments: assignments.len(),
                preparations: preparations.len(),
                schedules: schedules.len(),
                shutdowns: shutdowns.len(),
                diagnostics: sends.diagnostics.len(),
                progress: match actions.become_ {
                    Step::Stop(_) => Progress::Stopped,
                    Step::Continue | Step::Goto(_) => Progress::Running,
                },
            },
            deliveries: sends.lifecycle.deliveries(),
            creations,
            initializations,
            startups,
            assignments,
            preparations,
            schedules,
            shutdowns,
        }
    }};
}

macro_rules! apply_input {
    ($pool:expr, $event:ident, $submit:expr, $shutdown:expr, $input:expr) => {
        match $input {
            Input::Submit(submission, role) => $pool.receive(CLIENT, $submit(submission, role)),
            Input::Shutdown => $pool.receive(CLIENT, $shutdown),
            Input::Created(input) => $pool.transition($event::WorkerCreationsSettled(input)),
            Input::Initialized(input) => $pool.transition($event::WorkerInitialization(input)),
            Input::Startup(input) => $pool.transition($event::WorkerStartupReported(input)),
            Input::Stopped(input) => $pool.transition($event::WorkerStopped(input)),
            Input::Completed(input) => $pool.transition($event::WorkerCompleted(input)),
            Input::Assigned(input) => $pool.transition($event::AssignmentSettled(input)),
            Input::PreparationStarted(input) => {
                $pool.transition($event::WorkerPreparationStarted(input))
            }
            Input::PreparationReturned(input) => {
                $pool.transition($event::WorkerPreparationReturned(input))
            }
            Input::ScheduleSettled(input) => {
                $pool.transition($event::RestartScheduleSettled(input))
            }
            Input::DelayElapsed(input) => $pool.transition($event::RestartElapsed(input)),
            Input::ShutdownSettled(input) => $pool.transition($event::WorkerShutdownSettled(input)),
        }
        .unwrap_or_else(|error| panic!("pool transition failed: {error}"))
    };
}

/// One running pool under test.
trait RunningPool {
    fn apply(&mut self, input: Input) -> Turn;
}

type Fifo<Route> = FifoPool<
    Role,
    SearchWorker,
    SearchStartup,
    SearchSource,
    Infallible,
    u8,
    u16,
    MixedReplies,
    FailOnInterruption,
    Route,
>;

type Keyed<Route> = KeyedPool<
    Role,
    SearchWorker,
    SearchStartup,
    SearchSource,
    fn(&Role) -> Role,
    Infallible,
    Role,
    u8,
    u16,
    FailOnInterruption,
    Route,
>;

macro_rules! running_pools {
    ($($route:ty),+ $(,)?) => {
        $(
            impl RunningPool for Active<Fifo<$route>> {
                fn apply(&mut self, input: Input) -> Turn {
                    let submit = |submission, _: Role| {
                        FifoCommand::submit(
                            SubmissionId::new(submission),
                            5,
                            Recipient::global(CUSTOMER), Admission::at(Instant::now()),
)
                    };
                    let actions =
                        apply_input!(self, FifoEvent, submit, FifoCommand::shutdown(), input);
                    read_turn!(actions, cancel_replies)
                }
            }

            impl RunningPool for Active<Keyed<$route>> {
                fn apply(&mut self, input: Input) -> Turn {
                    let submit = |submission, role: Role| {
                        KeyedCommand::submit(
                            SubmissionId::new(submission),
                            role,
                            5,
                            Recipient::global(CUSTOMER), Admission::at(Instant::now()),
)
                    };
                    let actions =
                        apply_input!(self, KeyedEvent, submit, KeyedCommand::shutdown(), input);
                    read_turn!(actions, binding_replies)
                }
            }
        )+
    };
}

running_pools!(Infallible, ExactInbox, NamedInbox, EitherInbox);

struct Setup {
    others: Vec<Role>,
    recovery: PoolRecovery<SearchSource>,
}

impl Setup {
    fn alone(recovery: PoolRecovery<SearchSource>) -> Self {
        Self {
            others: Vec::new(),
            recovery,
        }
    }

    fn pair(recovery: PoolRecovery<SearchSource>) -> Self {
        Self {
            others: vec![Role::Index],
            recovery,
        }
    }

    fn roles(others: Vec<Role>) -> OrderedRoles<Role> {
        OrderedRoles::new(Role::Search, others).unwrap_or_else(|_| panic!("roles are unique"))
    }
}

fn policy(maximum: u32, failure: PoolFailureReaction) -> RecoveryPolicy {
    RecoveryPolicy {
        limit: RestartLimit::new(maximum, WINDOW),
        delay: RestartRelease::immediate(),
        failure,
    }
}

fn permanent(maximum: u32) -> PoolRecovery<SearchSource> {
    PoolRecovery::permanent(
        SearchSource,
        policy(maximum, PoolFailureReaction::RetireRole),
    )
}

fn temporary(failure: PoolFailureReaction) -> PoolRecovery<SearchSource> {
    PoolRecovery::Temporary { failure }
}

fn delayed() -> PoolRecovery<SearchSource> {
    PoolRecovery::permanent(
        SearchSource,
        RecoveryPolicy {
            delay: RestartRelease::constant(Duration::from_secs(1))
                .unwrap_or_else(|_| panic!("one second is a valid delay")),
            ..policy(2, PoolFailureReaction::RetireRole)
        },
    )
}

fn prepare_worker(_: &Role) -> WorkerSubmission<SearchWorker, SearchStartup> {
    WorkerSubmission::with_startup(SearchWorker, SearchStartup)
}

fn fifo_config(
    recovery: PoolRecovery<SearchSource>,
) -> queue::Config<SearchSource, Infallible, FailOnInterruption> {
    queue::Config {
        startup: one_startup(),
        recovery,
        backlog: BacklogCapacity::new(4),
        dwell: None,
        interruption: FailOnInterruption,
        shutdown: ActorDrainPolicy::WaitForActorGraph,
        diagnostics: DiagnosticDisposition::terminate(),
    }
}

fn one_startup() -> StartupLimit {
    StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is a valid limit"))
}

/// Select which pool a law runs against.
trait PoolFamily {
    type Pool<Route>;

    fn declare(setup: Setup) -> Self::Pool<Infallible>;
    fn publish<Route>(setup: Setup, route: Route) -> Self::Pool<Route>;
}

struct SharedQueue;

impl PoolFamily for SharedQueue {
    type Pool<Route> = Fifo<Route>;

    fn declare(setup: Setup) -> Fifo<Infallible> {
        queue::new(
            prepare_worker,
            Setup::roles(setup.others),
            fifo_config(setup.recovery),
        )
        .replies_by_address()
        .build()
        .unwrap_or_else(|_| panic!("the infallible factory constructs the pool"))
    }

    fn publish<Route>(setup: Setup, route: Route) -> Fifo<Route> {
        queue::new(
            prepare_worker,
            Setup::roles(setup.others),
            fifo_config(setup.recovery),
        )
        .publish_lifecycle(route)
        .replies_by_address()
        .build()
        .unwrap_or_else(|_| panic!("the infallible factory constructs the pool"))
    }
}

struct KeyAffinity;

impl PoolFamily for KeyAffinity {
    type Pool<Route> = Keyed<Route>;

    fn declare(setup: Setup) -> Keyed<Infallible> {
        let selector: fn(&Role) -> Role = |key| *key;
        router::new(
            prepare_worker,
            Setup::roles(setup.others),
            selector,
            router::Config {
                startup: one_startup(),
                recovery: setup.recovery,
                backlog: BacklogCapacity::new(4),
                bindings: BindingCapacity::new(4)
                    .unwrap_or_else(|_| panic!("four bindings are valid")),
                dwell: None,
                interruption: FailOnInterruption,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::terminate(),
            },
        )
        .unwrap_or_else(|_| panic!("the infallible factory constructs the pool"))
    }

    fn publish<Route>(setup: Setup, route: Route) -> Keyed<Route> {
        Self::declare(setup).publish_lifecycle(route)
    }
}

/// Initialize a declared pool into its running form.
trait OpenPool {
    type Running: RunningPool;

    fn open(self) -> (Self::Running, Turn);
}

macro_rules! open_pools {
    ($($route:ty),+ $(,)?) => {
        $(
            impl OpenPool for Fifo<$route> {
                type Running = Active<Self>;

                fn open(self) -> (Self::Running, Turn) {
                    let initialized = self
                        .initialize()
                        .unwrap_or_else(|error| panic!("initialization failed: {error}"));
                    let turn = read_turn!(initialized.actions, cancel_replies);
                    (initialized.behavior, turn)
                }
            }

            impl OpenPool for Keyed<$route> {
                type Running = Active<Self>;

                fn open(self) -> (Self::Running, Turn) {
                    let initialized = self
                        .initialize()
                        .unwrap_or_else(|error| panic!("initialization failed: {error}"));
                    let turn = read_turn!(initialized.actions, binding_replies);
                    (initialized.behavior, turn)
                }
            }
        )+
    };
}

open_pools!(Infallible, ExactInbox, NamedInbox, EitherInbox);

type CreatedWorkers = CreationsSettled<RuntimeAddr, StopOnShutdown<SearchWorker>>;

/// How the runtime settles one worker creation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CreationFate {
    Established,
    Unavailable,
}

fn endpoint(worker: CreationId) -> Endpoint {
    Endpoint(40 + worker.get())
}

fn workers_settled(
    creations: impl IntoIterator<Item = (WorkerCreation, CreationFate)>,
) -> CreatedWorkers {
    CreationsSettled::new(
        CreationSettlement::Settled(
            creations
                .into_iter()
                .map(|(creation, fate)| {
                    let (id, _, kind) = creation.into_parts();
                    SettledItem::Attempted(ItemSettlement::Accepted(match fate {
                        CreationFate::Established => ChildCreationOutcome::<
                            StopOnShutdown<SearchWorker>,
                            ChildHead,
                        >::Established(
                            CommittedChild::new(
                                id,
                                kind,
                                EstablishedActor::issued(InstalledControl::new(endpoint(id))),
                            ),
                        ),
                        CreationFate::Unavailable => ChildCreationOutcome::Unavailable { id, kind },
                    }))
                })
                .collect(),
        ),
    )
}

fn worker_created(creation: WorkerCreation) -> CreatedWorkers {
    workers_settled([(creation, CreationFate::Established)])
}

fn workers_unavailable(creations: Vec<WorkerCreation>) -> CreatedWorkers {
    workers_settled(
        creations
            .into_iter()
            .map(|creation| (creation, CreationFate::Unavailable)),
    )
}

fn batch_rejected(creations: Vec<WorkerCreation>) -> CreatedWorkers {
    CreationsSettled::new(CreationSettlement::Rejected {
        creations: creations.into_iter().collect(),
        reason: ChildNamespaceExhausted,
    })
}

fn crash() -> TerminalOutcome<RuntimeAddr> {
    Err(Crash::Failed)
}

type Startup = StartWorker<SearchWorker, SearchStartup>;
type StartupGrant = WorkerStartupGrant<SearchWorker, SearchStartup>;

/// Report of a worker's start that the pool still waits for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Outstanding {
    Creation,
    Initialization,
    StartupReceipt,
    Readiness,
}

/// Report that refuses a worker's start.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StartFailure {
    Initialization,
    StartupReceipt,
    Startup,
}

const START_FAILURES: [StartFailure; 3] = [
    StartFailure::Initialization,
    StartFailure::StartupReceipt,
    StartFailure::Startup,
];

/// Order in which the runtime reports a requested worker shutdown.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StopOrder {
    StopFirst,
    SettlementFirst,
}

/// One running pool together with the complete trace of its transitions.
struct Session<P> {
    pool: P,
    opened: Instant,
    trace: Vec<LaneLengths>,
    history: Vec<(Target, Published)>,
    shutdowns: Vec<ShutdownId>,
}

impl<P: RunningPool> Session<P> {
    fn open<D>(declared: D) -> (Self, Vec<WorkerCreation>)
    where
        D: OpenPool<Running = P>,
    {
        let (pool, turn) = declared.open();
        let turn = turn.silent();
        let session = Self {
            pool,
            opened: Instant::now(),
            trace: vec![turn.lengths],
            history: Vec::new(),
            shutdowns: Vec::new(),
        };
        (session, turn.creations)
    }

    /// Open a pool and make every declared worker ready.
    async fn ready<D>(declared: D) -> (Self, Vec<CreationId>)
    where
        D: OpenPool<Running = P>,
    {
        let (mut session, creations) = Self::open(declared);
        let mut workers = Vec::new();
        for creation in creations {
            let (worker, ready) = session.start_worker(creation).await;
            let ready = ready.silent();
            assert_eq!(ready.progress(), Progress::Running);
            workers.push(worker);
        }
        (session, workers)
    }

    fn apply(&mut self, input: Input) -> Turn {
        let turn = self.pool.apply(input);
        self.trace.push(turn.lengths);
        self.history.extend_from_slice(&turn.deliveries);
        self.shutdowns.extend_from_slice(&turn.shutdowns);
        turn
    }

    fn published(&self) -> Vec<Published> {
        self.history
            .iter()
            .map(|(_, published)| *published)
            .collect()
    }

    /// Advance one worker until only its readiness report is outstanding.
    fn begin_startup(
        &mut self,
        creation: WorkerCreation,
    ) -> (CreationId, StartWorker<SearchWorker, SearchStartup>) {
        let worker = creation.id();
        let created = self
            .apply(Input::Created(worker_created(creation)))
            .silent();
        let initialization = only(created.initializations);
        let initialized = self
            .apply(Input::Initialized(
                initialization.resolve(WorkerInitializationOutcome::ReadyForStartup),
            ))
            .silent();
        let startup = only(initialized.startups);
        let started = self.apply(Input::Startup(startup.started())).silent();
        assert_eq!(started.progress(), Progress::Running);
        (worker, startup)
    }

    async fn start_worker(&mut self, creation: WorkerCreation) -> (CreationId, Turn) {
        let (worker, startup) = self.begin_startup(creation);
        let ready = self.apply(Input::Startup(startup.start(Instant::now).await));
        (worker, ready)
    }

    fn stop(&mut self, worker: CreationId, outcome: TerminalOutcome<RuntimeAddr>, at: u64) -> Turn {
        let at = self.opened + Duration::from_secs(at);
        self.apply(Input::Stopped(ChildStopped::new(worker, outcome, at)))
    }

    /// Stop one worker and begin preparing its replacement.
    fn crash(&mut self, worker: CreationId, at: u64) -> StartingPreparation {
        let stopped = self.stop(worker, crash(), at).silent();
        let (receipt, starting) = only(stopped.preparations).start();
        let started = self
            .apply(Input::PreparationStarted(SettledItem::Attempted(
                ItemSettlement::Accepted(receipt),
            )))
            .silent();
        assert_eq!(started.progress(), Progress::Running);
        starting
    }

    /// Begin one requested preparation and return its replacement worker.
    fn prepare(&mut self, request: Preparation) -> Turn {
        let (receipt, starting) = request.start();
        let started = self
            .apply(Input::PreparationStarted(SettledItem::Attempted(
                ItemSettlement::Accepted(receipt),
            )))
            .silent();
        assert_eq!(started.lengths, LaneLengths::QUIET);
        self.return_worker(starting)
    }

    /// Stop one worker that is not ready while `outstanding` has not returned,
    /// then return it. Neither half may publish anything.
    async fn stop_before_ready(
        &mut self,
        creation: WorkerCreation,
        outstanding: Outstanding,
    ) -> Turn {
        let worker = creation.id();
        self.stop_while(worker, outstanding, Outstanding::Creation);
        let created = self
            .apply(Input::Created(worker_created(creation)))
            .silent();
        self.stop_while(worker, outstanding, Outstanding::Initialization);
        let initialized = self
            .apply(Input::Initialized(
                only(created.initializations).resolve(WorkerInitializationOutcome::ReadyForStartup),
            ))
            .silent();
        match outstanding {
            Outstanding::Creation | Outstanding::Initialization => return initialized,
            Outstanding::StartupReceipt | Outstanding::Readiness => {}
        }
        let startup = only(initialized.startups);
        self.stop_while(worker, outstanding, Outstanding::StartupReceipt);
        let started = self.apply(Input::Startup(startup.started())).silent();
        assert_eq!(started.lengths, LaneLengths::QUIET);
        self.stop_while(worker, outstanding, Outstanding::Readiness);
        self.apply(Input::Startup(startup.start(Instant::now).await))
            .silent()
    }

    /// Stop the worker when the start has reached `selected`, and repeat the
    /// same report. The pool keeps the first and returns the second.
    fn stop_while(&mut self, worker: CreationId, selected: Outstanding, reached: Outstanding) {
        if selected == reached {
            let stopped = self.stop(worker, crash(), 2).silent();
            assert_eq!(stopped.lengths, LaneLengths::QUIET);
            let repeated = self.stop(worker, crash(), 2).silent();
            assert_eq!(
                repeated.lengths,
                LaneLengths {
                    diagnostics: 1,
                    ..LaneLengths::QUIET
                }
            );
        }
    }

    /// Fail one worker's start after its creation, returning the failing turn.
    fn fail_start(&mut self, creation: WorkerCreation, failure: StartFailure) -> Turn {
        let created = self
            .apply(Input::Created(worker_created(creation)))
            .silent();
        let initialization = only(created.initializations);
        let refused = match failure {
            StartFailure::Initialization => Input::Initialized(initialization.resolve(
                WorkerInitializationOutcome::EffectsRejected(
                    WorkerInitializationFailure::EffectsRejected,
                ),
            )),
            StartFailure::StartupReceipt | StartFailure::Startup => {
                let initialized = self
                    .apply(Input::Initialized(
                        initialization.resolve(WorkerInitializationOutcome::ReadyForStartup),
                    ))
                    .silent();
                self.refuse_startup(only(initialized.startups), failure)
            }
        };
        self.apply(refused)
    }

    /// Reach the refusal of one authorized startup without reporting it.
    fn refuse_startup(&mut self, startup: Startup, failure: StartFailure) -> Input {
        match failure {
            StartFailure::Initialization | StartFailure::StartupReceipt => {
                Input::Startup(startup.start_rejected(StartupRejection::OwnerStopped))
            }
            StartFailure::Startup => {
                let started = self.apply(Input::Startup(startup.started())).silent();
                assert_eq!(started.lengths, LaneLengths::QUIET);
                let (_, _, grant) = startup.into_parts();
                Input::Startup(grant.resolve(Err(StartupRefusal::IndexMissing), Instant::now()))
            }
        }
    }

    /// Settle the shutdown of a worker the pool gave up on, in either order.
    fn finish_failed_worker(
        &mut self,
        worker: CreationId,
        shutdown: ShutdownId,
        order: StopOrder,
    ) -> Turn {
        let settled = Input::ShutdownSettled(EstablishedShutdownResolved::accepted(shutdown));
        match order {
            StopOrder::StopFirst => {
                let stopped = self.stop(worker, Ok(Exit::Normal), 2).silent();
                assert_eq!(stopped.lengths, LaneLengths::QUIET);
                self.apply(settled)
            }
            StopOrder::SettlementFirst => {
                let settled = self.apply(settled).silent();
                assert_eq!(settled.lengths, LaneLengths::QUIET);
                self.stop(worker, Ok(Exit::Normal), 2)
            }
        }
    }

    fn return_worker(&mut self, starting: StartingPreparation) -> Turn {
        let ControlFlow::Break(returned) =
            starting.accept(WorkerSubmission::with_startup(SearchWorker, SearchStartup))
        else {
            panic!("one requested role completes its preparation");
        };
        self.apply(Input::PreparationReturned(returned))
    }

    /// Complete one admitted restart, checking the transition of each message.
    async fn restart(
        &mut self,
        role: Role,
        worker: CreationId,
        recovery: u32,
        at: u64,
    ) -> CreationId {
        let starting = self.crash(worker, at);
        let admitted = self.return_worker(starting);
        assert_eq!(admitted.published(), [Published::Admitted(role, recovery)]);
        let (replacement, ready) = self.start_worker(only(admitted.creations)).await;
        assert_eq!(ready.published(), [Published::Restarted(role, recovery)]);
        replacement
    }

    /// Run one job through admission, delivery and completion without a message.
    fn finish_job(&mut self, submission: u64, role: Role, worker: CreationId) {
        let submitted = self.apply(Input::Submit(submission, role)).silent();
        let (receipt, delivery) = accepted_assignment(only(submitted.assignments));
        let assigned = self
            .apply(Input::Assigned(SettledItem::Attempted(
                ItemSettlement::Accepted(receipt),
            )))
            .silent();
        assert_eq!(assigned.progress(), Progress::Running);
        let completion = delivery.message.complete(105).into_inner();
        let completed = self
            .apply(Input::Completed(ChildReport::new(
                worker,
                completion,
                Instant::now(),
            )))
            .silent();
        assert_eq!(completed.lengths.outcomes, 1);
    }

    /// Drain the pool after shutdown began, checking that every step is silent.
    fn drain(&mut self, workers: &[CreationId]) -> Progress {
        for shutdown in std::mem::take(&mut self.shutdowns) {
            let accepted = self
                .apply(Input::ShutdownSettled(
                    EstablishedShutdownResolved::accepted(shutdown),
                ))
                .silent();
            assert_eq!(accepted.progress(), Progress::Running);
        }
        let mut progress = Progress::Running;
        for worker in workers {
            assert_eq!(progress, Progress::Running);
            progress = self.stop(*worker, Ok(Exit::Normal), 90).silent().progress();
        }
        progress
    }
}

async fn initial_startup_publishes_nothing<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let (mut session, workers) =
        Session::ready(F::publish(Setup::pair(permanent(2)), exact_inbox())).await;

    session.finish_job(1, Role::Search, workers[0]);
    assert_eq!(session.published(), []);
}

async fn five_jobs_after_one_restart_publish_one_restarted<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let (mut session, workers) =
        Session::ready(F::publish(Setup::alone(permanent(2)), exact_inbox())).await;

    session.finish_job(1, Role::Search, workers[0]);
    let replacement = session.restart(Role::Search, workers[0], 1, 1).await;
    for submission in 2..=6 {
        session.finish_job(submission, Role::Search, replacement);
    }

    assert_eq!(
        session.published(),
        [
            Published::Admitted(Role::Search, 1),
            Published::Restarted(Role::Search, 1),
        ]
    );
}

async fn restarts_count_up_until_the_limit_retires_the_role<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let (mut session, workers) =
        Session::ready(F::publish(Setup::alone(permanent(2)), exact_inbox())).await;

    let second = session.restart(Role::Search, workers[0], 1, 1).await;
    session.finish_job(1, Role::Search, second);
    let third = session.restart(Role::Search, second, 2, 2).await;
    session.finish_job(2, Role::Search, third);
    let starting = session.crash(third, 3);
    let refused = session.return_worker(starting);
    assert_eq!(refused.published(), [Published::Retired(Role::Search)]);
    assert_eq!(refused.lengths.creations, 0);

    let repeated = session.stop(third, crash(), 4).silent();
    assert_eq!(repeated.lengths.preparations, 0);
    assert_eq!(
        session.published(),
        [
            Published::Admitted(Role::Search, 1),
            Published::Restarted(Role::Search, 1),
            Published::Admitted(Role::Search, 2),
            Published::Restarted(Role::Search, 2),
            Published::Retired(Role::Search),
        ]
    );
}

async fn the_count_outlives_the_restart_window<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let (mut session, workers) =
        Session::ready(F::publish(Setup::alone(permanent(1)), exact_inbox())).await;

    let second = session.restart(Role::Search, workers[0], 1, 1).await;
    let third = session.restart(Role::Search, second, 2, 30).await;
    session.restart(Role::Search, third, 3, 60).await;
}

async fn each_role_counts_its_own_restarts<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let (mut session, workers) =
        Session::ready(F::publish(Setup::pair(permanent(3)), exact_inbox())).await;

    let search = session.restart(Role::Search, workers[0], 1, 1).await;
    session.restart(Role::Search, search, 2, 2).await;
    session.restart(Role::Index, workers[1], 1, 3).await;
}

async fn replay_every_change<P: RunningPool>(
    mut session: Session<P>,
    worker: CreationId,
) -> Session<P> {
    session.finish_job(1, Role::Search, worker);
    let starting = session.crash(worker, 1);
    let admitted = session.return_worker(starting);
    let (replacement, ready) = session.start_worker(only(admitted.creations)).await;
    assert_eq!(ready.progress(), Progress::Running);
    session.finish_job(2, Role::Search, replacement);
    let starting = session.crash(replacement, 2);
    let refused = session.return_worker(starting);
    assert_eq!(refused.lengths.creations, 0);
    session
}

async fn a_default_pool_differs_only_by_its_empty_lane<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
    F::Pool<Infallible>: OpenPool,
{
    let (silent, silent_workers) = Session::ready(F::declare(Setup::alone(permanent(1)))).await;
    let silent = replay_every_change(silent, silent_workers[0]).await;
    let (publishing, workers) =
        Session::ready(F::publish(Setup::alone(permanent(1)), exact_inbox())).await;
    let publishing = replay_every_change(publishing, workers[0]).await;

    assert_eq!(silent_workers, workers);
    assert_eq!(silent.trace, publishing.trace);
    assert_eq!(silent.published(), []);
    assert_eq!(
        publishing.published(),
        [
            Published::Admitted(Role::Search, 1),
            Published::Restarted(Role::Search, 1),
            Published::Retired(Role::Search),
        ]
    );
}

async fn requested_shutdown_publishes_nothing<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let (mut session, workers) =
        Session::ready(F::publish(Setup::pair(permanent(2)), exact_inbox())).await;

    let draining = session.apply(Input::Shutdown).silent();
    assert_eq!(draining.lengths.shutdowns, 2);
    let progress = session.drain(&workers);
    assert_eq!(progress, Progress::Stopped);
    assert_eq!(session.published(), []);
}

async fn shutdown_silences_a_replacement_that_is_starting<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let (mut session, workers) =
        Session::ready(F::publish(Setup::alone(permanent(2)), exact_inbox())).await;
    let starting = session.crash(workers[0], 1);
    let admitted = session.return_worker(starting);
    assert_eq!(admitted.published(), [Published::Admitted(Role::Search, 1)]);
    let (replacement, startup) = session.begin_startup(only(admitted.creations));

    let draining = session.apply(Input::Shutdown).silent();
    assert_eq!(draining.progress(), Progress::Running);
    let ready = session
        .apply(Input::Startup(startup.start(Instant::now).await))
        .silent();
    assert_eq!(ready.progress(), Progress::Running);
    let progress = session.drain(&[replacement]);
    assert_eq!(progress, Progress::Stopped);
    assert_eq!(session.published(), [Published::Admitted(Role::Search, 1)]);
}

async fn shutdown_silences_a_replacement_that_is_being_prepared<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let (mut session, workers) =
        Session::ready(F::publish(Setup::alone(permanent(2)), exact_inbox())).await;
    let starting = session.crash(workers[0], 1);

    let draining = session.apply(Input::Shutdown).silent();
    assert_eq!(draining.progress(), Progress::Running);
    let returned = session.return_worker(starting).silent();
    assert_eq!(returned.progress(), Progress::Stopped);
    assert_eq!(returned.lengths.creations, 0);
    assert_eq!(session.published(), []);
}

async fn an_ineligible_stop_retires_the_role<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let retire = PoolFailureReaction::RetireRole;
    let cases = [
        (PoolRecovery::Temporary { failure: retire }, crash()),
        (
            PoolRecovery::transient(SearchSource, policy(2, retire)),
            Ok(Exit::Normal),
        ),
    ];
    for (recovery, outcome) in cases {
        let (mut session, workers) =
            Session::ready(F::publish(Setup::pair(recovery), exact_inbox())).await;

        let retired = session.stop(workers[0], outcome, 1);
        assert_eq!(retired.published(), [Published::Retired(Role::Search)]);
        assert_eq!(retired.progress(), Progress::Running);
        assert_eq!(retired.lengths.preparations, 0);

        session.finish_job(1, Role::Index, workers[1]);
        let draining = session.apply(Input::Shutdown).silent();
        assert_eq!(draining.lengths.shutdowns, 1);
        let progress = session.drain(&workers[1..]);
        assert_eq!(progress, Progress::Stopped);
        assert_eq!(session.published(), [Published::Retired(Role::Search)]);
    }
}

async fn stopping_the_pool_retires_only_the_failed_role<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let (mut session, workers) = Session::ready(F::publish(
        Setup::pair(PoolRecovery::Temporary {
            failure: PoolFailureReaction::StopPool,
        }),
        exact_inbox(),
    ))
    .await;

    let failed = session.stop(workers[0], crash(), 1);
    assert_eq!(failed.published(), [Published::Retired(Role::Search)]);
    assert_eq!(failed.lengths.shutdowns, 1);
    let progress = session.drain(&workers[1..]);
    assert_eq!(progress, Progress::Stopped);
    assert_eq!(session.published(), [Published::Retired(Role::Search)]);
}

async fn a_refused_restart_that_stops_the_pool_retires_the_failed_role<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let recovery = PoolRecovery::permanent(SearchSource, policy(0, PoolFailureReaction::StopPool));
    let (mut session, workers) =
        Session::ready(F::publish(Setup::pair(recovery), exact_inbox())).await;

    let starting = session.crash(workers[0], 1);
    let refused = session.return_worker(starting);
    assert_eq!(refused.published(), [Published::Retired(Role::Search)]);
    assert_eq!(refused.lengths.shutdowns, 1);
    let progress = session.drain(&workers[1..]);
    assert_eq!(progress, Progress::Stopped);
    assert_eq!(session.published(), [Published::Retired(Role::Search)]);
}

async fn a_failed_preparation_retires_without_admission<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let refusals: [fn(StartingPreparation) -> ReturnedPreparation; 2] = [
        |starting| starting.reject(WorkerRefusal::Unavailable),
        |starting| starting.reject_source(SourceRefusal::Closed),
    ];
    for refuse in refusals {
        let (mut session, workers) =
            Session::ready(F::publish(Setup::alone(permanent(2)), exact_inbox())).await;

        let starting = session.crash(workers[0], 1);
        let refused = session.apply(Input::PreparationReturned(refuse(starting)));
        assert_eq!(refused.published(), [Published::Retired(Role::Search)]);
        assert_eq!(refused.lengths.creations, 0);
        assert_eq!(session.published(), [Published::Retired(Role::Search)]);
    }
}

async fn an_unattempted_preparation_retires_the_role<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let (mut session, workers) =
        Session::ready(F::publish(Setup::alone(permanent(2)), exact_inbox())).await;

    let stopped = session.stop(workers[0], crash(), 1).silent();
    let refused = session.apply(Input::PreparationStarted(SettledItem::Unattempted(only(
        stopped.preparations,
    ))));
    assert_eq!(refused.published(), [Published::Retired(Role::Search)]);
}

async fn refused_initial_creation_retires_each_role_once<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let settlements: [fn(Vec<WorkerCreation>) -> CreatedWorkers; 2] =
        [workers_unavailable, batch_rejected];
    for settle in settlements {
        let (mut session, creations) =
            Session::open(F::publish(Setup::pair(permanent(2)), exact_inbox()));

        let refused = session.apply(Input::Created(settle(creations)));
        assert_eq!(
            refused.published(),
            [
                Published::Retired(Role::Search),
                Published::Retired(Role::Index),
            ]
        );
    }
}

async fn a_refused_sole_worker_stops_the_pool_with_one_diagnostic<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let recovery = PoolRecovery::permanent(SearchSource, policy(2, PoolFailureReaction::StopPool));
    let (mut session, creations) = Session::open(F::publish(Setup::alone(recovery), exact_inbox()));

    let refused = session.apply(Input::Created(batch_rejected(creations)));
    assert_eq!(refused.published(), [Published::Retired(Role::Search)]);
    assert_eq!(refused.lengths.diagnostics, 1);
    assert_eq!(refused.progress(), Progress::Stopped);
}

async fn a_refused_replacement_creation_follows_admission_with_retirement<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let (mut session, workers) =
        Session::ready(F::publish(Setup::alone(permanent(2)), exact_inbox())).await;

    let starting = session.crash(workers[0], 1);
    let admitted = session.return_worker(starting);
    assert_eq!(admitted.published(), [Published::Admitted(Role::Search, 1)]);
    let refused = session.apply(Input::Created(workers_unavailable(admitted.creations)));
    assert_eq!(refused.published(), [Published::Retired(Role::Search)]);
}

async fn a_delayed_restart_is_admitted_before_its_delay<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let (mut session, workers) =
        Session::ready(F::publish(Setup::alone(delayed()), exact_inbox())).await;

    let starting = session.crash(workers[0], 1);
    let admitted = session.return_worker(starting);
    assert_eq!(admitted.published(), [Published::Admitted(Role::Search, 1)]);
    assert_eq!(admitted.lengths.creations, 0);
    let schedule = only(admitted.schedules);
    let (id, generation) = (schedule.id, schedule.generation);
    let scheduled = session
        .apply(Input::ScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(TimerScheduled { id, generation }),
        )))
        .silent();
    assert_eq!(scheduled.lengths.creations, 0);
    let elapsed = session
        .apply(Input::DelayElapsed(TimerElapsed::new(id, generation)))
        .silent();
    let (replacement, ready) = session.start_worker(only(elapsed.creations)).await;
    assert_eq!(ready.published(), [Published::Restarted(Role::Search, 1)]);
    session.finish_job(1, Role::Search, replacement);
}

async fn a_refused_delay_follows_admission_with_retirement<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let (mut session, workers) =
        Session::ready(F::publish(Setup::alone(delayed()), exact_inbox())).await;

    let starting = session.crash(workers[0], 1);
    let admitted = session.return_worker(starting);
    assert_eq!(admitted.published(), [Published::Admitted(Role::Search, 1)]);
    let refused = session.apply(Input::ScheduleSettled(SettledItem::Attempted(
        ItemSettlement::Rejected {
            item: only(admitted.schedules),
            reason: ScheduleAfterRejection::DeadlineOverflow,
        },
    )));
    assert_eq!(refused.published(), [Published::Retired(Role::Search)]);
}

async fn a_replacement_that_stops_before_ready_never_restarted<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let points = [
        Outstanding::Creation,
        Outstanding::Initialization,
        Outstanding::StartupReceipt,
        Outstanding::Readiness,
    ];
    for outstanding in points {
        let (mut session, workers) =
            Session::ready(F::publish(Setup::alone(permanent(2)), exact_inbox())).await;

        let starting = session.crash(workers[0], 1);
        let admitted = session.return_worker(starting);
        let returned = session
            .stop_before_ready(only(admitted.creations), outstanding)
            .await;
        assert_eq!(
            returned.lengths,
            LaneLengths {
                preparations: 1,
                diagnostics: 1,
                ..LaneLengths::QUIET
            }
        );
        let admitted = session.prepare(only(returned.preparations));
        assert_eq!(admitted.published(), [Published::Admitted(Role::Search, 2)]);
        let (_, ready) = session.start_worker(only(admitted.creations)).await;
        assert_eq!(ready.published(), [Published::Restarted(Role::Search, 2)]);
        assert_eq!(
            session.published(),
            [
                Published::Admitted(Role::Search, 1),
                Published::Admitted(Role::Search, 2),
                Published::Restarted(Role::Search, 2),
            ]
        );
    }
}

async fn an_initialization_that_reports_the_stop_starts_recovery<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let (mut session, creations) =
        Session::open(F::publish(Setup::alone(permanent(2)), exact_inbox()));

    let creation = only(creations);
    let worker = creation.id();
    let created = session
        .apply(Input::Created(worker_created(creation)))
        .silent();
    let stopped = ChildStopped::new(worker, crash(), session.opened);
    let returned = session
        .apply(Input::Initialized(
            only(created.initializations).resolve(WorkerInitializationOutcome::Stopped(stopped)),
        ))
        .silent();
    assert_eq!(
        returned.lengths,
        LaneLengths {
            preparations: 1,
            diagnostics: 1,
            ..LaneLengths::QUIET
        }
    );
    let admitted = session.prepare(only(returned.preparations));
    assert_eq!(admitted.published(), [Published::Admitted(Role::Search, 1)]);
}

async fn an_initialization_that_reports_another_worker_stop_changes_nothing<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let (mut session, mut creations) =
        Session::open(F::publish(Setup::pair(permanent(2)), exact_inbox()));
    let other = creations.remove(1).id();
    let creation = creations.remove(0);
    let worker = creation.id();
    let created = session
        .apply(Input::Created(worker_created(creation)))
        .silent();

    let stopped = ChildStopped::new(other, crash(), session.opened);
    let returned = session
        .apply(Input::Initialized(
            only(created.initializations).resolve(WorkerInitializationOutcome::Stopped(stopped)),
        ))
        .silent();
    assert_eq!(
        returned.lengths,
        LaneLengths {
            diagnostics: 1,
            ..LaneLengths::QUIET
        }
    );
    let stopped = session.stop(worker, crash(), 2).silent();
    assert_eq!(stopped.lengths, LaneLengths::QUIET);
}

/// Let the first of two workers hold the only startup slot while the second
/// waits for it.
fn occupy_the_startup_slot<P: RunningPool>(
    session: &mut Session<P>,
    creations: Vec<WorkerCreation>,
) -> (Vec<CreationId>, Startup) {
    let workers = creations.iter().map(CreateChild::id).collect();
    let mut startups = Vec::new();
    for creation in creations {
        let created = session
            .apply(Input::Created(worker_created(creation)))
            .silent();
        let initialized = session
            .apply(Input::Initialized(
                only(created.initializations).resolve(WorkerInitializationOutcome::ReadyForStartup),
            ))
            .silent();
        startups.extend(initialized.startups);
    }
    (workers, only(startups))
}

async fn a_stop_while_waiting_for_startup_starts_recovery<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let (mut session, creations) =
        Session::open(F::publish(Setup::pair(permanent(2)), exact_inbox()));
    let (workers, _) = occupy_the_startup_slot(&mut session, creations);

    let stopped = session.stop(workers[1], crash(), 1).silent();
    assert_eq!(
        stopped.lengths,
        LaneLengths {
            preparations: 1,
            diagnostics: 1,
            ..LaneLengths::QUIET
        }
    );
    let admitted = session.prepare(only(stopped.preparations));
    assert_eq!(admitted.published(), [Published::Admitted(Role::Index, 1)]);
}

async fn an_early_stop_keeps_its_startup_slot_until_the_report_returns<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let (mut session, creations) =
        Session::open(F::publish(Setup::pair(permanent(2)), exact_inbox()));
    let (workers, startup) = occupy_the_startup_slot(&mut session, creations);

    let stopped = session.stop(workers[0], crash(), 1).silent();
    assert_eq!(stopped.lengths, LaneLengths::QUIET);
    let started = session.apply(Input::Startup(startup.started())).silent();
    assert_eq!(started.lengths, LaneLengths::QUIET);
    let returned = session
        .apply(Input::Startup(startup.start(Instant::now).await))
        .silent();
    assert_eq!(
        returned.lengths,
        LaneLengths {
            startups: 1,
            preparations: 1,
            diagnostics: 1,
            ..LaneLengths::QUIET
        }
    );
    let next = only(returned.startups);
    assert_eq!(next.worker().creation(), workers[1]);
}

async fn an_early_stop_retires_a_role_without_recovery<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let cases = [
        (PoolFailureReaction::RetireRole, Progress::Running),
        (PoolFailureReaction::StopPool, Progress::Stopped),
    ];
    for (failure, progress) in cases {
        let (mut session, creations) =
            Session::open(F::publish(Setup::alone(temporary(failure)), exact_inbox()));
        let (worker, startup) = session.begin_startup(only(creations));

        let stopped = session.stop(worker, crash(), 1).silent();
        assert_eq!(stopped.lengths, LaneLengths::QUIET);
        let returned = session.apply(Input::Startup(startup.start(Instant::now).await));
        assert_eq!(returned.published(), [Published::Retired(Role::Search)]);
        assert_eq!(
            returned.lengths,
            LaneLengths {
                diagnostics: 1,
                progress,
                ..LaneLengths::QUIET
            }
        );
    }
}

async fn a_start_that_fails_after_the_stop_starts_recovery<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    for failure in [StartFailure::StartupReceipt, StartFailure::Startup] {
        let (mut session, creations) =
            Session::open(F::publish(Setup::pair(permanent(2)), exact_inbox()));
        let (workers, startup) = occupy_the_startup_slot(&mut session, creations);

        let refused = session.refuse_startup(startup, failure);
        let stopped = session.stop(workers[0], crash(), 1).silent();
        assert_eq!(stopped.lengths, LaneLengths::QUIET);
        let returned = session.apply(refused).silent();
        assert_eq!(
            returned.lengths,
            LaneLengths {
                startups: 1,
                preparations: 1,
                diagnostics: 1,
                ..LaneLengths::QUIET
            }
        );
    }
}

async fn a_failed_start_shuts_the_worker_down_before_recovery<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    for failure in START_FAILURES {
        for order in [StopOrder::StopFirst, StopOrder::SettlementFirst] {
            let (mut session, workers) =
                Session::ready(F::publish(Setup::alone(permanent(2)), exact_inbox())).await;

            let starting = session.crash(workers[0], 1);
            let admitted = session.return_worker(starting);
            assert_eq!(admitted.published(), [Published::Admitted(Role::Search, 1)]);
            let creation = only(admitted.creations);
            let replacement = creation.id();
            let failed = session.fail_start(creation, failure).silent();
            assert_eq!(
                failed.lengths,
                LaneLengths {
                    shutdowns: 1,
                    diagnostics: 1,
                    ..LaneLengths::QUIET
                }
            );
            let recovering = session
                .finish_failed_worker(replacement, only(failed.shutdowns), order)
                .silent();
            assert_eq!(
                recovering.lengths,
                LaneLengths {
                    preparations: 1,
                    ..LaneLengths::QUIET
                }
            );
            let admitted = session.prepare(only(recovering.preparations));
            assert_eq!(admitted.published(), [Published::Admitted(Role::Search, 2)]);
            let (_, ready) = session.start_worker(only(admitted.creations)).await;
            assert_eq!(ready.published(), [Published::Restarted(Role::Search, 2)]);
        }
    }
}

async fn a_failed_start_releases_its_startup_slot<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    for failure in [StartFailure::StartupReceipt, StartFailure::Startup] {
        let (mut session, creations) =
            Session::open(F::publish(Setup::pair(permanent(2)), exact_inbox()));
        let (workers, startup) = occupy_the_startup_slot(&mut session, creations);

        let refused = session.refuse_startup(startup, failure);
        let failed = session.apply(refused).silent();
        assert_eq!(
            failed.lengths,
            LaneLengths {
                startups: 1,
                shutdowns: 1,
                diagnostics: 1,
                ..LaneLengths::QUIET
            }
        );
        let next = only(failed.startups);
        assert_eq!(next.worker().creation(), workers[1]);
    }
}

async fn a_failed_start_retires_a_role_without_recovery<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let reactions = [
        (PoolFailureReaction::RetireRole, Progress::Running),
        (PoolFailureReaction::StopPool, Progress::Stopped),
    ];
    for failure in START_FAILURES {
        for (reaction, progress) in reactions {
            let (mut session, creations) =
                Session::open(F::publish(Setup::alone(temporary(reaction)), exact_inbox()));
            let creation = only(creations);
            let worker = creation.id();

            let failed = session.fail_start(creation, failure).silent();
            let retired = session.finish_failed_worker(
                worker,
                only(failed.shutdowns),
                StopOrder::SettlementFirst,
            );
            assert_eq!(retired.published(), [Published::Retired(Role::Search)]);
            assert_eq!(
                retired.lengths,
                LaneLengths {
                    progress,
                    ..LaneLengths::QUIET
                }
            );
        }
    }
}

async fn a_job_submitted_after_an_early_stop_waits_for_the_replacement<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let (mut session, creations) =
        Session::open(F::publish(Setup::alone(permanent(2)), exact_inbox()));
    let (worker, startup) = session.begin_startup(only(creations));
    let stopped = session.stop(worker, crash(), 1).silent();
    assert_eq!(stopped.lengths, LaneLengths::QUIET);

    let submitted = session.apply(Input::Submit(1, Role::Search)).silent();
    assert_eq!(
        submitted.lengths,
        LaneLengths {
            outcomes: 1,
            ..LaneLengths::QUIET
        }
    );
    let returned = session.apply(Input::Startup(startup.start(Instant::now).await));
    let admitted = session.prepare(only(returned.preparations));
    let (_, ready) = session.start_worker(only(admitted.creations)).await;
    assert_eq!(ready.published(), [Published::Restarted(Role::Search, 1)]);
    assert_eq!(
        ready.lengths,
        LaneLengths {
            assignments: 1,
            ..LaneLengths::QUIET
        }
    );
}

fn stopping() -> PoolRecovery<SearchSource> {
    PoolRecovery::permanent(SearchSource, policy(2, PoolFailureReaction::StopPool))
}

async fn a_refused_batch_that_stops_the_pool_retires_only_its_first_role<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let settlements: [fn(Vec<WorkerCreation>) -> CreatedWorkers; 2] =
        [workers_unavailable, batch_rejected];
    for settle in settlements {
        let (mut session, creations) =
            Session::open(F::publish(Setup::pair(stopping()), exact_inbox()));

        let refused = session.apply(Input::Created(settle(creations)));
        assert_eq!(refused.published(), [Published::Retired(Role::Search)]);
        assert_eq!(
            refused.lengths,
            LaneLengths {
                diagnostics: 2,
                progress: Progress::Stopped,
                ..LaneLengths::QUIET
            }
        );
    }
}

async fn a_worker_created_beside_the_failed_role_is_drained_unstarted<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let (mut session, creations) =
        Session::open(F::publish(Setup::pair(stopping()), exact_inbox()));
    let workers: Vec<_> = creations.iter().map(CreateChild::id).collect();

    let refused = session.apply(Input::Created(workers_settled(
        creations
            .into_iter()
            .zip([CreationFate::Unavailable, CreationFate::Established]),
    )));
    assert_eq!(refused.published(), [Published::Retired(Role::Search)]);
    assert_eq!(
        refused.lengths,
        LaneLengths {
            shutdowns: 1,
            diagnostics: 1,
            ..LaneLengths::QUIET
        }
    );
    let progress = session.drain(&workers[1..]);
    assert_eq!(progress, Progress::Stopped);
    assert_eq!(session.published(), [Published::Retired(Role::Search)]);
}

async fn a_worker_created_before_the_failed_role_is_shut_down<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
{
    let (mut session, creations) =
        Session::open(F::publish(Setup::pair(stopping()), exact_inbox()));
    let workers: Vec<_> = creations.iter().map(CreateChild::id).collect();

    let refused = session.apply(Input::Created(workers_settled(
        creations
            .into_iter()
            .zip([CreationFate::Established, CreationFate::Unavailable]),
    )));
    assert_eq!(refused.published(), [Published::Retired(Role::Index)]);
    assert_eq!(
        refused.lengths,
        LaneLengths {
            initializations: 1,
            shutdowns: 1,
            diagnostics: 1,
            ..LaneLengths::QUIET
        }
    );
    let progress = session.drain(&workers[..1]);
    assert_eq!(progress, Progress::Stopped);
    assert_eq!(session.published(), [Published::Retired(Role::Index)]);
}

async fn deliver_every_change<D: OpenPool>(declared: D) -> Vec<(Target, Published)> {
    let (session, workers) = Session::ready(declared).await;
    replay_every_change(session, workers[0]).await.history
}

fn every_change(target: Target) -> [(Target, Published); 3] {
    [
        (target, Published::Admitted(Role::Search, 1)),
        (target, Published::Restarted(Role::Search, 1)),
        (target, Published::Retired(Role::Search)),
    ]
}

async fn every_route_delivers_to_its_target<F: PoolFamily>()
where
    F::Pool<ExactInbox>: OpenPool,
    F::Pool<NamedInbox>: OpenPool,
    F::Pool<EitherInbox>: OpenPool,
{
    let setup = || Setup::alone(permanent(1));

    let exact = deliver_every_change(F::publish(setup(), exact_inbox())).await;
    assert_eq!(exact, every_change(Target::Exact));
    let named = deliver_every_change(F::publish(setup(), named_inbox())).await;
    assert_eq!(named, every_change(Target::Named));
    let either = EitherInbox::Established(exact_inbox());
    let exact = deliver_every_change(F::publish(setup(), either)).await;
    assert_eq!(exact, every_change(Target::Exact));
    let either = EitherInbox::Logical(named_inbox());
    let named = deliver_every_change(F::publish(setup(), either)).await;
    assert_eq!(named, every_change(Target::Named));
}

macro_rules! laws_for_both_pools {
    ($($law:ident),+ $(,)?) => {
        mod fifo {
            $(
                #[tokio::test]
                async fn $law() {
                    super::$law::<super::SharedQueue>().await;
                }
            )+
        }

        mod keyed {
            $(
                #[tokio::test]
                async fn $law() {
                    super::$law::<super::KeyAffinity>().await;
                }
            )+
        }
    };
}

laws_for_both_pools!(
    initial_startup_publishes_nothing,
    five_jobs_after_one_restart_publish_one_restarted,
    restarts_count_up_until_the_limit_retires_the_role,
    the_count_outlives_the_restart_window,
    each_role_counts_its_own_restarts,
    a_default_pool_differs_only_by_its_empty_lane,
    requested_shutdown_publishes_nothing,
    shutdown_silences_a_replacement_that_is_starting,
    shutdown_silences_a_replacement_that_is_being_prepared,
    an_ineligible_stop_retires_the_role,
    stopping_the_pool_retires_only_the_failed_role,
    a_refused_restart_that_stops_the_pool_retires_the_failed_role,
    a_failed_preparation_retires_without_admission,
    an_unattempted_preparation_retires_the_role,
    refused_initial_creation_retires_each_role_once,
    a_refused_batch_that_stops_the_pool_retires_only_its_first_role,
    a_worker_created_beside_the_failed_role_is_drained_unstarted,
    a_worker_created_before_the_failed_role_is_shut_down,
    a_refused_sole_worker_stops_the_pool_with_one_diagnostic,
    a_refused_replacement_creation_follows_admission_with_retirement,
    a_delayed_restart_is_admitted_before_its_delay,
    a_refused_delay_follows_admission_with_retirement,
    a_replacement_that_stops_before_ready_never_restarted,
    an_initialization_that_reports_the_stop_starts_recovery,
    an_initialization_that_reports_another_worker_stop_changes_nothing,
    a_stop_while_waiting_for_startup_starts_recovery,
    an_early_stop_keeps_its_startup_slot_until_the_report_returns,
    an_early_stop_retires_a_role_without_recovery,
    a_start_that_fails_after_the_stop_starts_recovery,
    a_failed_start_shuts_the_worker_down_before_recovery,
    a_failed_start_releases_its_startup_slot,
    a_failed_start_retires_a_role_without_recovery,
    a_job_submitted_after_an_early_stop_waits_for_the_replacement,
    every_route_delivers_to_its_target,
);

#[test]
fn fifo_construction_rejection_returns_the_lifecycle_route() {
    let rejection = queue::new(
        |_: &Role| {
            Err::<WorkerSubmission<SearchWorker, SearchStartup>, _>(WorkerRefusal::Unavailable)
        },
        Setup::roles(Vec::new()),
        fifo_config(permanent(1)),
    )
    .publish_lifecycle(exact_inbox())
    .replies_by_address()
    .build();
    let Err(rejection) = rejection else {
        panic!("the refused worker rejects construction");
    };

    assert_eq!(rejection.lifecycle, Some(exact_inbox()));
}
