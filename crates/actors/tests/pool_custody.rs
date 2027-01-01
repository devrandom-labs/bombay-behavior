//! What happens to a job that waits in a pool, or whose worker does not finish
//! it.
//!
//! Every law runs unchanged against `FifoPool` and `KeyedPool`. A pool has at
//! most one worker here, so a queued job can only wait for that worker.

mod installed_control;

use core::ops::ControlFlow;
use std::convert::Infallible;
use std::fmt::Debug;
use std::time::{Duration, Instant};

use behavior::{
    ActionItemResult, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase,
    ChildCreationOutcome, ChildHead, ChildReport, CommittedChild, CreateChild, CreationId,
    CreationSettlement, CreationsSettled, Delivery, EndpointAddress, EstablishedActor,
    EstablishedDelivery, InterpreterFault, InterpreterRequests, ItemSettlement, MessageProtocol,
    Never, NoBirths, Protocol, Recipient, ReportToParent, SettledItem, Step, User,
};
use behavior_actors::composition::replies::MixedReplies;
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::queue::{
    self, AssignedReturnReason, FifoCommand, FifoEvent, FifoOutcome, FifoOutcomeKind, FifoPool,
    QueuedReturnReason,
};
use behavior_actors::pool::router::{
    self, BindingCapacity, KeyRetentionPolicy, KeyedAdmissionRejection, KeyedAssignedReturnReason,
    KeyedCommand, KeyedEvent, KeyedOutcome, KeyedPool, KeyedQueuedReturnReason,
};
use behavior_actors::pool::{
    Admission, AssignWorker, Assignment, BacklogCapacity, Completion, CustomerDelivery,
    FailOnInterruption, FlowId, InterruptionPolicy, PoolFailureReaction, PoolLifecycle,
    PoolLifecycleEvent, PoolRecovery, QueueDwell, RecoveryPolicy, RetryOnInterruption,
    SubmissionId,
};
use behavior_actors::worker::{
    ImmediateStartup, InitializeWorker, OrderedRoles, PrepareWorkers, RestartLimit, RestartRelease,
    StartWorker, StartupLimit, WorkerInitializationOutcome, WorkerInitializationReport,
    WorkerPreparation, WorkerSource, WorkerStartup, WorkerSubmission,
};
use behavior_actors::{
    Activate as _, Active, ChildStopped, EstablishedShutdownResolved, Exit, ReplyDeliveries,
    ReplyDelivery, ScheduleAfter, ShutdownId, StopOnShutdown, TimerElapsed,
};

use assignment_delivery::{AssignmentDeliveryHost, accepted_assignment};
use installed_control::InstalledControl;

#[path = "support/assignment_delivery.rs"]
#[allow(
    dead_code,
    reason = "these laws refuse a delivery without interpreting it"
)]
mod assignment_delivery;

const CLIENT: RuntimeAddr = RuntimeAddr(7);
const CUSTOMER: RuntimeAddr = RuntimeAddr(8);
const INBOX: RuntimeAddr = RuntimeAddr(9);
const DWELL: Duration = Duration::from_millis(50);
const TICK: Duration = Duration::from_nanos(1);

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
        Self(endpoint.0)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Role {
    Search,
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

struct SearchSource;

impl WorkerSource<Role, SearchWorker, ImmediateStartup> for SearchSource {
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

type WorkerProtocol = <SearchWorker as Behavior>::Protocol;
type Work = AssignWorker<WorkerProtocol, u8>;
type WorkerCreation = CreateChild<RuntimeAddr, StopOnShutdown<SearchWorker>>;
type Preparation = PrepareWorkers<SearchSource, Role, SearchWorker, ImmediateStartup>;
type ReturnedPreparation = WorkerPreparation<SearchSource, Role, SearchWorker, ImmediateStartup>;
type Inbox = Recipient<MessageProtocol<RuntimeAddr, PoolLifecycle<Role>>>;

/// Why a waiting job came back.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WaitEnd {
    DwellExceeded,
    PoolShutdown,
    WorkerRetired,
}

/// Why a job that a worker held did not complete.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkEnd {
    WorkerStopped,
    PoolShutdown,
}

/// What the customer was told, with every payload it got back.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Told {
    Accepted(u64),
    BacklogFull(u8),
    Completed(u16),
    Waited(u8, WaitEnd),
    /// Nothing returns with the report.
    Failed(WorkEnd),
    HandedBack(u8, WorkEnd),
}

impl From<FifoOutcome<Role, u8, u16>> for Told {
    fn from(outcome: FifoOutcome<Role, u8, u16>) -> Self {
        match outcome.kind() {
            FifoOutcomeKind::Accepted => Self::Accepted(
                outcome
                    .into_accepted()
                    .map(|(submission, _)| submission.get())
                    .unwrap_or_else(|_| panic!("the outcome is accepted")),
            ),
            FifoOutcomeKind::Rejected => {
                let (_, payload, reason) = outcome
                    .into_rejected()
                    .unwrap_or_else(|_| panic!("the outcome is rejected"));
                assert_eq!(reason, queue::AdmissionRejection::BacklogFull);
                Self::BacklogFull(payload)
            }
            FifoOutcomeKind::Completed => Self::Completed(
                outcome
                    .into_completed()
                    .map(|(_, result)| result)
                    .unwrap_or_else(|_| panic!("the outcome is completed")),
            ),
            FifoOutcomeKind::ReturnedQueued => {
                let (_, payload, reason) = outcome
                    .into_returned_queued()
                    .unwrap_or_else(|_| panic!("the outcome returns a waiting job"));
                Self::Waited(
                    payload,
                    match reason {
                        QueuedReturnReason::DwellExceeded => WaitEnd::DwellExceeded,
                        QueuedReturnReason::PoolShutdown => WaitEnd::PoolShutdown,
                        QueuedReturnReason::NoRecoverableWorkers => WaitEnd::WorkerRetired,
                        other => panic!("unexpected return: {other:?}"),
                    },
                )
            }
            FifoOutcomeKind::ReturnedAssigned => {
                let (_, payload, reason) = outcome
                    .into_returned_assigned()
                    .unwrap_or_else(|_| panic!("the outcome returns an assigned job"));
                Self::HandedBack(payload, reason.into())
            }
            FifoOutcomeKind::AssignedFailed => {
                let (_, reason) = outcome
                    .into_assigned_failed()
                    .unwrap_or_else(|_| panic!("the outcome reports a failed job"));
                Self::Failed(reason.into())
            }
        }
    }
}

impl From<AssignedReturnReason> for WorkEnd {
    fn from(reason: AssignedReturnReason) -> Self {
        match reason {
            AssignedReturnReason::WorkerStopped => Self::WorkerStopped,
            AssignedReturnReason::PoolShutdown => Self::PoolShutdown,
            other => panic!("unexpected return: {other:?}"),
        }
    }
}

impl From<KeyedOutcome<u8, Role, u8, u16>> for Told {
    fn from(outcome: KeyedOutcome<u8, Role, u8, u16>) -> Self {
        match outcome {
            KeyedOutcome::Accepted { submission, .. } => Self::Accepted(submission.get()),
            KeyedOutcome::Rejected {
                payload, reason, ..
            } => {
                assert_eq!(reason, KeyedAdmissionRejection::RoleBacklogFull);
                Self::BacklogFull(payload)
            }
            KeyedOutcome::Completed { worker_result, .. } => Self::Completed(worker_result),
            KeyedOutcome::ReturnedQueued {
                payload, reason, ..
            } => Self::Waited(
                payload,
                match reason {
                    KeyedQueuedReturnReason::DwellExceeded => WaitEnd::DwellExceeded,
                    KeyedQueuedReturnReason::PoolShutdown => WaitEnd::PoolShutdown,
                    KeyedQueuedReturnReason::RolePermanentlyUnavailable
                    | KeyedQueuedReturnReason::NoRecoverableWorkers => WaitEnd::WorkerRetired,
                    other => panic!("unexpected return: {other:?}"),
                },
            ),
            KeyedOutcome::AssignedFailed { reason, .. } => Self::Failed(reason.into()),
            KeyedOutcome::ReturnedAssigned {
                payload, reason, ..
            } => Self::HandedBack(payload, reason.into()),
        }
    }
}

impl From<KeyedAssignedReturnReason> for WorkEnd {
    fn from(reason: KeyedAssignedReturnReason) -> Self {
        match reason {
            KeyedAssignedReturnReason::WorkerStopped => Self::WorkerStopped,
            KeyedAssignedReturnReason::PoolShutdown => Self::PoolShutdown,
            other => panic!("unexpected return: {other:?}"),
        }
    }
}

enum Input {
    Submit(u8, Admission),
    Shutdown,
    Created(CreationsSettled<RuntimeAddr, StopOnShutdown<SearchWorker>>),
    Initialized(WorkerInitializationReport<SearchWorker, ImmediateStartup>),
    Startup(WorkerStartup<SearchWorker, ImmediateStartup>),
    Stopped(ChildStopped<RuntimeAddr>),
    Completed(ChildReport<Completion<u16>>),
    Assigned(ActionItemResult<Work>),
    PreparationStarted(ActionItemResult<Preparation>),
    PreparationReturned(ReturnedPreparation),
    TimerElapsed(TimerElapsed),
    ShutdownSettled(EstablishedShutdownResolved<WorkerProtocol>),
}

/// The effects of one transition that a law reads or continues from.
struct Turn {
    told: Vec<Told>,
    evicted: Vec<u64>,
    creations: Vec<WorkerCreation>,
    initializations: Vec<InitializeWorker<SearchWorker, ImmediateStartup>>,
    startups: Vec<StartWorker<SearchWorker, ImmediateStartup>>,
    work: Vec<Work>,
    preparations: Vec<Preparation>,
    timers: Vec<ScheduleAfter>,
    shutdowns: Vec<ShutdownId>,
    diagnostics: usize,
}

fn only<T>(mut values: Vec<T>) -> T {
    assert_eq!(values.len(), 1);
    values.remove(0)
}

macro_rules! read_turn {
    ($actions:expr, $told:expr) => {{
        let actions = $actions;
        assert!(matches!(actions.become_, Step::Continue));
        let sends = actions.sends;
        Turn {
            told: $told(sends.customer_outcomes),
            evicted: sends
                .lifecycle
                .iter()
                .filter_map(|delivery| match delivery.message.event() {
                    PoolLifecycleEvent::BindingEvicted { generation } => Some(generation.get()),
                    PoolLifecycleEvent::RestartAdmitted { .. }
                    | PoolLifecycleEvent::Restarted { .. }
                    | PoolLifecycleEvent::RoleRetired { .. } => None,
                })
                .collect(),
            creations: actions.creates.into_iter().collect(),
            initializations: sends.worker_initializations.into_requests(),
            startups: sends.worker_startups.into_requests(),
            work: sends.worker_assignments.into_items(),
            preparations: sends.worker_preparations.into_items(),
            timers: sends.restart_schedules.into_items(),
            shutdowns: sends
                .worker_shutdowns
                .into_requests()
                .into_iter()
                .map(|request| request.id)
                .collect(),
            diagnostics: sends.diagnostics.len(),
        }
    }};
}

macro_rules! apply_input {
    ($pool:expr, $event:ident, $submit:expr, $shutdown:expr, $input:expr) => {
        match $input {
            Input::Submit(job, admission) => $pool.receive(CLIENT, $submit(job, admission)),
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
            Input::TimerElapsed(input) => $pool.transition($event::RestartElapsed(input)),
            Input::ShutdownSettled(input) => $pool.transition($event::WorkerShutdownSettled(input)),
        }
        .unwrap_or_else(|error| panic!("pool transition failed: {error}"))
    };
}

type Fifo<Policy> = FifoPool<
    Role,
    SearchWorker,
    ImmediateStartup,
    SearchSource,
    Infallible,
    u8,
    u16,
    MixedReplies,
    Policy,
    Inbox,
>;

type Keyed<Policy> = KeyedPool<
    Role,
    SearchWorker,
    ImmediateStartup,
    SearchSource,
    fn(&u8) -> Role,
    Infallible,
    u8,
    u8,
    u16,
    Policy,
    Inbox,
>;

type QueueCustomer = MessageProtocol<RuntimeAddr, FifoOutcome<Role, u8, u16>>;
type RouterCustomer = MessageProtocol<RuntimeAddr, KeyedOutcome<u8, Role, u8, u16>>;

fn told_by_queue(
    outcomes: ReplyDeliveries<Delivery<QueueCustomer>, EstablishedDelivery<QueueCustomer>>,
) -> Vec<Told> {
    outcomes
        .into_deliveries()
        .into_iter()
        .map(|delivery| match delivery {
            ReplyDelivery::Logical(delivery) => Told::from(delivery.message),
            ReplyDelivery::Established(_) => panic!("the customer route is logical"),
        })
        .collect()
}

fn told_by_router(outcomes: InterpreterRequests<CustomerDelivery<RouterCustomer>>) -> Vec<Told> {
    outcomes
        .into_requests()
        .into_iter()
        .map(|delivery| match delivery {
            CustomerDelivery::Logical { delivery }
            | CustomerDelivery::RejectedLogical { delivery, .. } => Told::from(delivery.message),
            CustomerDelivery::Established { .. } | CustomerDelivery::RejectedEstablished { .. } => {
                panic!("the customer route is logical")
            }
        })
        .collect()
}

/// One running pool under test.
trait RunningPool {
    fn apply(&mut self, input: Input) -> Turn;
}

impl<Policy: InterruptionPolicy<u8>> RunningPool for Active<Fifo<Policy>> {
    fn apply(&mut self, input: Input) -> Turn {
        let submit = |job: u8, admission| {
            FifoCommand::submit(
                SubmissionId::new(job.into()),
                job,
                Recipient::global(CUSTOMER),
                admission,
            )
        };
        let actions = apply_input!(self, FifoEvent, submit, FifoCommand::shutdown(), input);
        read_turn!(actions, told_by_queue)
    }
}

/// Jobs with the same last digit share a key, and so a binding.
impl<Policy: InterruptionPolicy<u8>> RunningPool for Active<Keyed<Policy>> {
    fn apply(&mut self, input: Input) -> Turn {
        let submit = |job: u8, admission| {
            KeyedCommand::submit(
                SubmissionId::new(job.into()),
                job % 10,
                job,
                Recipient::global(CUSTOMER),
                admission,
            )
        };
        let actions = apply_input!(self, KeyedEvent, submit, KeyedCommand::shutdown(), input);
        read_turn!(actions, told_by_router)
    }
}

/// What a law selects; every other choice is fixed.
struct Setup<Policy> {
    interruption: Policy,
    dwell: Option<QueueDwell>,
    recovery: PoolRecovery<SearchSource>,
    backlog: usize,
    bindings: usize,
}

impl<Policy> Setup<Policy> {
    fn new(interruption: Policy) -> Self {
        Self {
            interruption,
            dwell: None,
            recovery: PoolRecovery::Temporary {
                failure: PoolFailureReaction::RetireRole,
            },
            backlog: 8,
            bindings: 8,
        }
    }

    fn dwelling(self) -> Self {
        Self {
            dwell: Some(QueueDwell::new(DWELL).unwrap_or_else(|_| panic!("the limit is positive"))),
            ..self
        }
    }

    fn replacing(self) -> Self {
        Self {
            recovery: PoolRecovery::permanent(
                SearchSource,
                RecoveryPolicy {
                    limit: RestartLimit::new(4, Duration::from_secs(10)),
                    delay: RestartRelease::immediate(),
                    failure: PoolFailureReaction::RetireRole,
                },
            ),
            ..self
        }
    }
}

/// Select which pool a law runs against.
trait PoolFamily {
    type Running<Policy: InterruptionPolicy<u8>>: RunningPool;

    fn open<Policy: InterruptionPolicy<u8>>(
        setup: Setup<Policy>,
    ) -> (Self::Running<Policy>, Vec<WorkerCreation>);
}

fn prepare_worker(_: &Role) -> WorkerSubmission<SearchWorker, ImmediateStartup> {
    WorkerSubmission::immediate(SearchWorker)
}

fn sole_role() -> OrderedRoles<Role> {
    OrderedRoles::new(Role::Search, []).unwrap_or_else(|_| panic!("one role is unique"))
}

fn one_startup() -> StartupLimit {
    StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is a valid limit"))
}

struct SharedQueue;

impl PoolFamily for SharedQueue {
    type Running<Policy: InterruptionPolicy<u8>> = Active<Fifo<Policy>>;

    fn open<Policy: InterruptionPolicy<u8>>(
        setup: Setup<Policy>,
    ) -> (Self::Running<Policy>, Vec<WorkerCreation>) {
        let initialized = queue::new(
            prepare_worker,
            sole_role(),
            queue::Config {
                startup: one_startup(),
                recovery: setup.recovery,
                backlog: BacklogCapacity::new(setup.backlog),
                dwell: setup.dwell,
                interruption: setup.interruption,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
            },
        )
        .publish_lifecycle(Inbox::global(INBOX))
        .replies_by_address()
        .build()
        .unwrap_or_else(|_| panic!("the infallible factory constructs the pool"))
        .initialize()
        .unwrap_or_else(|error| panic!("initialization failed: {error}"));
        (
            initialized.behavior,
            initialized.actions.creates.into_iter().collect(),
        )
    }
}

struct KeyAffinity;

impl PoolFamily for KeyAffinity {
    type Running<Policy: InterruptionPolicy<u8>> = Active<Keyed<Policy>>;

    fn open<Policy: InterruptionPolicy<u8>>(
        setup: Setup<Policy>,
    ) -> (Self::Running<Policy>, Vec<WorkerCreation>) {
        let selector: fn(&u8) -> Role = |_| Role::Search;
        let initialized = router::new(
            prepare_worker,
            sole_role(),
            selector,
            router::Config {
                startup: one_startup(),
                recovery: setup.recovery,
                backlog: BacklogCapacity::new(setup.backlog),
                bindings: BindingCapacity::new(setup.bindings)
                    .unwrap_or_else(|_| panic!("the binding capacity is positive"))
                    .with_retention(KeyRetentionPolicy::EvictIdleLru),
                dwell: setup.dwell,
                interruption: setup.interruption,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
            },
        )
        .unwrap_or_else(|_| panic!("the infallible factory constructs the pool"))
        .publish_lifecycle(Inbox::global(INBOX))
        .initialize()
        .unwrap_or_else(|error| panic!("initialization failed: {error}"));
        (
            initialized.behavior,
            initialized.actions.creates.into_iter().collect(),
        )
    }
}

/// How the runtime returns an assignment that no worker received.
#[derive(Clone, Copy, Debug)]
enum Refusal {
    Rejected,
    Unattempted,
    Corrupt,
}

/// One pool with one worker, and the instant its laws count from.
struct Session<P> {
    pool: P,
    worker: CreationId,
    origin: Instant,
}

impl<P: RunningPool> Session<P> {
    async fn ready<F, Policy>(setup: Setup<Policy>) -> Self
    where
        F: PoolFamily<Running<Policy> = P>,
        Policy: InterruptionPolicy<u8>,
    {
        let origin = Instant::now();
        let (pool, creations) = F::open(setup);
        let creation = only(creations);
        let mut session = Self {
            pool,
            worker: creation.id(),
            origin,
        };
        let ready = session.start_worker(creation).await;
        assert_eq!(ready.told, []);
        session
    }

    fn at(&self, elapsed: Duration) -> Instant {
        self.origin + elapsed
    }

    fn submit(&mut self, job: u8, at: Duration) -> Turn {
        let at = self.at(at);
        self.pool.apply(Input::Submit(job, Admission::at(at)))
    }

    /// Submit a job to the idle worker and let the runtime deliver it.
    fn occupy(&mut self, job: u8, at: Duration) -> Assignment<u8> {
        let submitted = self.submit(job, at);
        assert_eq!(submitted.told, [Told::Accepted(job.into())]);
        self.deliver(only(submitted.work))
    }

    fn deliver(&mut self, work: Work) -> Assignment<u8> {
        let (receipt, delivery) = accepted_assignment(work);
        let settled = self.pool.apply(Input::Assigned(SettledItem::Attempted(
            ItemSettlement::Accepted(receipt),
        )));
        assert_eq!(settled.told, []);
        delivery.message
    }

    /// Deliver every assignment and name the jobs that workers received.
    fn received(&mut self, work: Vec<Work>) -> Vec<u8> {
        work.into_iter()
            .map(|work| *self.deliver(work).payload())
            .collect()
    }

    fn complete(&mut self, assignment: Assignment<u8>, at: Duration) -> Turn {
        let result = u16::from(*assignment.payload()) + 100;
        let completion = assignment.complete(result).into_inner();
        let at = self.at(at);
        self.pool.apply(Input::Completed(ChildReport::new(
            self.worker,
            completion,
            at,
        )))
    }

    fn fire(&mut self, timer: ScheduleAfter) -> Turn {
        self.pool.apply(Input::TimerElapsed(TimerElapsed::new(
            timer.id,
            timer.generation,
        )))
    }

    async fn refuse(&mut self, work: Work, refusal: Refusal) -> Turn {
        let settled = match refusal {
            Refusal::Rejected => {
                let mut host = AssignmentDeliveryHost::<WorkerProtocol>::rejecting();
                let mut progress = Some(behavior::InterpretationProgress::Original(work));
                Work::settle::<_, (), behavior::Here>(&mut progress, &mut host).await;
                let Some(behavior::InterpretationProgress::Completed(settled)) = progress else {
                    panic!("the refusing runtime settles the delivery");
                };
                SettledItem::Attempted(settled.into_settlement())
            }
            Refusal::Unattempted => SettledItem::Unattempted(work),
            Refusal::Corrupt => SettledItem::Attempted(ItemSettlement::Corrupt {
                item: work,
                fault: InterpreterFault::CorruptTraversal,
            }),
        };
        self.pool.apply(Input::Assigned(settled))
    }

    fn stop_worker(&mut self, at: Duration) -> Turn {
        let at = self.at(at);
        self.pool.apply(Input::Stopped(ChildStopped::new(
            self.worker,
            Ok(Exit::Normal),
            at,
        )))
    }

    fn accept_shutdown(&mut self, shutdown: ShutdownId) -> Turn {
        self.pool.apply(Input::ShutdownSettled(
            EstablishedShutdownResolved::accepted(shutdown),
        ))
    }

    async fn start_worker(&mut self, creation: WorkerCreation) -> Turn {
        let (worker, _, kind) = creation.into_parts();
        self.worker = worker;
        let created = self.pool.apply(Input::Created(CreationsSettled::new(
            CreationSettlement::Settled(
                [SettledItem::Attempted(ItemSettlement::Accepted(
                    ChildCreationOutcome::<StopOnShutdown<SearchWorker>, ChildHead>::Established(
                        CommittedChild::new(
                            worker,
                            kind,
                            EstablishedActor::issued(InstalledControl::new(Endpoint(
                                40 + worker.get(),
                            ))),
                        ),
                    ),
                ))]
                .into_iter()
                .collect(),
            ),
        )));
        let initialized = self.pool.apply(Input::Initialized(
            only(created.initializations).resolve(WorkerInitializationOutcome::ReadyForStartup),
        ));
        let startup = only(initialized.startups);
        let started = self.pool.apply(Input::Startup(startup.started()));
        assert_eq!(started.told, []);
        let origin = self.origin;
        self.pool
            .apply(Input::Startup(startup.start(|| origin).await))
    }

    /// Prepare the requested replacement and make it ready.
    async fn replace(&mut self, preparation: Preparation) -> Turn {
        let (receipt, starting) = preparation.start();
        let started = self
            .pool
            .apply(Input::PreparationStarted(SettledItem::Attempted(
                ItemSettlement::Accepted(receipt),
            )));
        assert_eq!(started.told, []);
        let ControlFlow::Break(returned) =
            starting.accept(WorkerSubmission::immediate(SearchWorker))
        else {
            panic!("one requested role completes its preparation");
        };
        let admitted = self.pool.apply(Input::PreparationReturned(returned));
        self.start_worker(only(admitted.creations)).await
    }
}

fn ms(milliseconds: u64) -> Duration {
    Duration::from_millis(milliseconds)
}

async fn expired_head_is_returned_and_next_live_job_is_assigned<F: PoolFamily>() {
    let mut session = Session::ready::<F, _>(Setup::new(FailOnInterruption).dwelling()).await;
    let first = session.occupy(1, ms(0));
    let observed = session.submit(2, ms(1)).told;
    assert_eq!(observed, [Told::Accepted(2)]);
    let observed = session.submit(3, ms(30)).told;
    assert_eq!(observed, [Told::Accepted(3)]);

    let completed = session.complete(first, ms(60));

    assert_eq!(
        completed.told,
        [
            Told::Completed(101),
            Told::Waited(2, WaitEnd::DwellExceeded)
        ]
    );
    let observed = session.received(completed.work);
    assert_eq!(observed, [3]);
}

async fn dwell_boundary<F: PoolFamily>() {
    let run = async |completed_at: Duration| {
        let mut session = Session::ready::<F, _>(Setup::new(FailOnInterruption).dwelling()).await;
        let first = session.occupy(1, ms(0));
        let observed = session.submit(2, ms(0)).told;
        assert_eq!(observed, [Told::Accepted(2)]);
        let completed = session.complete(first, completed_at);
        (session.received(completed.work), completed.told)
    };

    let observed = run(DWELL - TICK).await;
    assert_eq!(observed, (vec![2], vec![Told::Completed(101)]));
    let observed = run(DWELL).await;
    assert_eq!(
        observed,
        (
            vec![],
            vec![
                Told::Completed(101),
                Told::Waited(2, WaitEnd::DwellExceeded)
            ]
        )
    );
}

async fn no_dwell_configured_never_returns_dwell_exceeded<F: PoolFamily>() {
    let mut session = Session::ready::<F, _>(Setup::new(FailOnInterruption)).await;
    let first = session.occupy(1, ms(0));
    let queued = session.submit(2, ms(0));
    assert_eq!(queued.told, [Told::Accepted(2)]);
    assert_eq!(queued.timers, []);

    let completed = session.complete(first, Duration::from_secs(86_400));

    assert_eq!(completed.told, [Told::Completed(101)]);
    assert_eq!(completed.timers, []);
    let observed = session.received(completed.work);
    assert_eq!(observed, [2]);
}

/// No submission arrives for longer than the limit, so only the completion can
/// show the pool that the job is late.
async fn completion_event_supplies_now<F: PoolFamily>() {
    let mut session = Session::ready::<F, _>(Setup::new(FailOnInterruption).dwelling()).await;
    let first = session.occupy(1, ms(0));
    let observed = session.submit(2, ms(0)).told;
    assert_eq!(observed, [Told::Accepted(2)]);

    let completed = session.complete(first, ms(500));

    assert!(completed.work.is_empty());
    assert_eq!(
        completed.told,
        [
            Told::Completed(101),
            Told::Waited(2, WaitEnd::DwellExceeded)
        ]
    );
}

async fn stuck_workers_still_release_callers<F: PoolFamily>() {
    let mut session = Session::ready::<F, _>(Setup::new(FailOnInterruption).dwelling()).await;
    let _held = session.occupy(1, ms(0));
    let second = session.submit(2, ms(10));
    assert_eq!(second.told, [Told::Accepted(2)]);
    let timer = only(second.timers);
    assert_eq!(timer.after, DWELL);
    let third = session.submit(3, ms(25));
    assert_eq!(third.told, [Told::Accepted(3)]);
    assert_eq!(third.timers, []);

    let fired = session.fire(timer);
    assert_eq!(fired.told, [Told::Waited(2, WaitEnd::DwellExceeded)]);
    assert!(fired.work.is_empty());
    // The first deadline is the present now, and the next one is 15 ms later.
    let timer = only(fired.timers);
    assert_eq!(timer.after, ms(15));

    let fired = session.fire(timer);
    assert_eq!(fired.told, [Told::Waited(3, WaitEnd::DwellExceeded)]);
    assert_eq!(fired.timers, []);
}

async fn timer_is_armed_for_the_earliest_deadline<F: PoolFamily>() {
    let mut session = Session::ready::<F, _>(Setup::new(FailOnInterruption).dwelling()).await;
    let _held = session.occupy(1, ms(0));

    let later = only(session.submit(2, ms(30)).timers);
    let earlier = only(session.submit(3, ms(10)).timers);

    assert_eq!(later.after, DWELL);
    // The pool has been shown 30 ms, and job 3 is due at 60 ms.
    assert_eq!(earlier.after, ms(30));
    assert_eq!(earlier.id, later.id);
    assert_ne!(earlier.generation, later.generation);
}

async fn stale_timer_generation_sheds_nothing<F: PoolFamily>() {
    let mut session = Session::ready::<F, _>(Setup::new(FailOnInterruption).dwelling()).await;
    let _held = session.occupy(1, ms(0));
    let superseded = only(session.submit(2, ms(30)).timers);
    let armed = only(session.submit(3, ms(10)).timers);

    let stale = session.fire(superseded);
    assert_eq!(stale.told, []);
    assert_eq!(stale.timers, []);
    assert_eq!(stale.diagnostics, 0);

    let fired = session.fire(armed);
    assert_eq!(fired.told, [Told::Waited(3, WaitEnd::DwellExceeded)]);
}

/// Job 2 is late by the instant that job 3's submission showed. The shutdown
/// receipt that frees the queue carries no instant of its own.
async fn unstamped_trigger_uses_the_latest_shown_instant<F: PoolFamily>() {
    let mut session =
        Session::ready::<F, _>(Setup::new(FailOnInterruption).dwelling().replacing()).await;
    let submitted = session.submit(1, ms(0));
    let observed = session.submit(2, ms(0)).told;
    assert_eq!(observed, [Told::Accepted(2)]);
    let refused = session
        .refuse(only(submitted.work), Refusal::Rejected)
        .await;
    let shutdown = only(refused.shutdowns);
    let observed = session.stop_worker(ms(1)).told;
    assert_eq!(observed, []);
    let settled = session.accept_shutdown(shutdown);
    assert_eq!(settled.told, []);
    let observed = session.submit(3, ms(50)).told;
    assert_eq!(observed, [Told::Accepted(3)]);

    // The replacement reports readiness with an older instant than job 3's.
    let ready = session.replace(only(settled.preparations)).await;

    assert_eq!(
        ready.told,
        [
            Told::Waited(1, WaitEnd::DwellExceeded),
            Told::Waited(2, WaitEnd::DwellExceeded)
        ]
    );
    let observed = session.received(ready.work);
    assert_eq!(observed, [3]);
}

/// A refused delivery hands the pool its only copy of the job.
async fn requeued_after<F: PoolFamily>(refusal: Refusal) {
    let mut session = Session::ready::<F, _>(Setup::new(FailOnInterruption).replacing()).await;
    let submitted = session.submit(1, ms(0));
    let observed = session.submit(11, ms(1)).told;
    assert_eq!(observed, [Told::Accepted(11)]);

    let refused = session.refuse(only(submitted.work), refusal).await;
    assert_eq!(refused.told, []);
    assert!(refused.work.is_empty());
    assert_eq!(
        refused.diagnostics,
        match refusal {
            Refusal::Corrupt => 1,
            Refusal::Rejected | Refusal::Unattempted => 0,
        }
    );
    let accepted = session.accept_shutdown(only(refused.shutdowns));
    assert_eq!(accepted.told, []);
    let stopped = session.stop_worker(ms(2));
    assert_eq!(stopped.told, []);

    let ready = session.replace(only(stopped.preparations)).await;
    let first = session.deliver(only(ready.work));
    assert_eq!(first.payload(), &1);
    let completed = session.complete(first, ms(3));
    assert_eq!(completed.told, [Told::Completed(101)]);
    let observed = session.received(completed.work);
    assert_eq!(observed, [11]);
}

async fn refused_delivery_requeues_the_refused_payload<F: PoolFamily>() {
    requeued_after::<F>(Refusal::Rejected).await;
}

async fn unattempted_assignment_frees_the_worker<F: PoolFamily>() {
    requeued_after::<F>(Refusal::Unattempted).await;
}

async fn corrupt_assignment_frees_the_worker<F: PoolFamily>() {
    requeued_after::<F>(Refusal::Corrupt).await;
}

async fn interrupted_job_fails_without_payload_under_fail_policy<F: PoolFamily>() {
    let mut session = Session::ready::<F, _>(Setup::new(FailOnInterruption).replacing()).await;
    let _held = session.occupy(1, ms(0));
    let observed = session.submit(2, ms(1)).told;
    assert_eq!(observed, [Told::Accepted(2)]);

    let stopped = session.stop_worker(ms(2));
    assert_eq!(stopped.told, [Told::Failed(WorkEnd::WorkerStopped)]);

    let ready = session.replace(only(stopped.preparations)).await;
    let observed = session.received(ready.work);
    assert_eq!(observed, [2]);
}

async fn interrupted_job_retries_under_retry_policy<F: PoolFamily>() {
    let mut session = Session::ready::<F, _>(Setup::new(RetryOnInterruption).replacing()).await;
    let _held = session.occupy(1, ms(0));
    let observed = session.submit(11, ms(1)).told;
    assert_eq!(observed, [Told::Accepted(11)]);

    let stopped = session.stop_worker(ms(2));
    assert_eq!(stopped.told, []);

    let ready = session.replace(only(stopped.preparations)).await;
    let observed = session.received(ready.work);
    assert_eq!(observed, [1]);
}

async fn shutdown_told<F, Policy>(interruption: Policy) -> Vec<Told>
where
    F: PoolFamily,
    Policy: InterruptionPolicy<u8>,
{
    let mut session = Session::ready::<F, _>(Setup::new(interruption)).await;
    let _held = session.occupy(1, ms(0));
    let observed = session.submit(2, ms(1)).told;
    assert_eq!(observed, [Told::Accepted(2)]);
    let mut told = session.pool.apply(Input::Shutdown).told;
    told.sort_by_key(|told| match told {
        Told::Waited(..) => 1,
        _ => 0,
    });
    told
}

async fn shutdown_with_assigned_job<F: PoolFamily>() {
    assert_eq!(
        shutdown_told::<F, _>(FailOnInterruption).await,
        [
            Told::Failed(WorkEnd::PoolShutdown),
            Told::Waited(2, WaitEnd::PoolShutdown)
        ]
    );
    assert_eq!(
        shutdown_told::<F, _>(RetryOnInterruption).await,
        [
            Told::HandedBack(1, WorkEnd::PoolShutdown),
            Told::Waited(2, WaitEnd::PoolShutdown)
        ]
    );
}

macro_rules! laws_for_both_pools {
    ($($law:ident),+ $(,)?) => {
        mod shared_queue {
            $(
                #[tokio::test]
                async fn $law() {
                    super::$law::<super::SharedQueue>().await;
                }
            )+
        }

        mod key_affinity {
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
    expired_head_is_returned_and_next_live_job_is_assigned,
    dwell_boundary,
    no_dwell_configured_never_returns_dwell_exceeded,
    completion_event_supplies_now,
    stuck_workers_still_release_callers,
    timer_is_armed_for_the_earliest_deadline,
    stale_timer_generation_sheds_nothing,
    unstamped_trigger_uses_the_latest_shown_instant,
    refused_delivery_requeues_the_refused_payload,
    unattempted_assignment_frees_the_worker,
    corrupt_assignment_frees_the_worker,
    interrupted_job_fails_without_payload_under_fail_policy,
    interrupted_job_retries_under_retry_policy,
    shutdown_with_assigned_job,
);

#[tokio::test]
async fn eviction_emits_binding_evicted_once() {
    let mut session = Session::ready::<KeyAffinity, _>(Setup {
        bindings: 2,
        ..Setup::new(FailOnInterruption)
    })
    .await;
    for job in [1, 2] {
        let held = session.occupy(job, ms(job.into()));
        let observed = session.complete(held, ms(job.into())).evicted;
        assert_eq!(observed, []);
    }

    let submitted = session.submit(3, ms(3));

    // Key 1 has been idle longest, and it holds the first generation.
    assert_eq!(submitted.evicted, [1]);
    let held = session.deliver(only(submitted.work));
    let observed = session.complete(held, ms(4)).evicted;
    assert_eq!(observed, []);
    // Key 2 kept its binding, so its return evicts nothing.
    let observed = session.submit(2, ms(5)).evicted;
    assert_eq!(observed, []);
}

#[tokio::test]
async fn refused_role_capacity_evicts_nothing() {
    let mut session = Session::ready::<KeyAffinity, _>(Setup {
        bindings: 2,
        backlog: 0,
        ..Setup::new(FailOnInterruption)
    })
    .await;
    let held = session.occupy(1, ms(0));
    let observed = session.complete(held, ms(1)).told;
    assert_eq!(observed, [Told::Completed(101)]);
    let held = session.occupy(2, ms(2));

    // Key 1 is idle at binding capacity, and the role has no room for a job.
    let refused = session.submit(3, ms(3));
    assert_eq!(refused.told, [Told::BacklogFull(3)]);
    assert_eq!(refused.evicted, []);

    let observed = session.complete(held, ms(4)).told;
    assert_eq!(observed, [Told::Completed(102)]);

    // Key 1 is still bound: the next new key has to evict its generation.
    let admitted = session.submit(4, ms(5));
    assert_eq!(admitted.told, [Told::Accepted(4)]);
    assert_eq!(admitted.evicted, [1]);
}

/// Two jobs of one flow and one of another: the flows take turns.
#[tokio::test]
async fn flows_of_a_shared_queue_take_turns() {
    let mut session = Session::ready::<SharedQueue, _>(Setup::new(FailOnInterruption)).await;
    let mut held = session.occupy(1, ms(0));
    for (job, flow) in [(2, 1), (3, 1), (4, 2)] {
        let admission = Admission {
            submitted_at: session.at(ms(0)),
            flow: FlowId::new(flow),
        };
        let queued = session.pool.apply(Input::Submit(job, admission));
        assert_eq!(queued.told, [Told::Accepted(job.into())]);
    }
    let mut served = Vec::new();
    for _ in 0..3 {
        let next = only(session.complete(held, ms(1)).work);
        held = session.deliver(next);
        served.push(*held.payload());
    }
    assert_eq!(served, [2, 4, 3]);
}
