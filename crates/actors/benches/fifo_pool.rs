use std::convert::Infallible;
use std::hint::black_box;
use std::time::{Duration, Instant};

use behavior::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase, ChildCreationOutcome,
    ChildHead, ChildReport, CommittedChild, CreationSettlement, CreationsSettled, EndpointAddress,
    EstablishedActor, EstablishedRecipient, InterpreterRequests, ItemSettlement, MessageProtocol,
    Never, NoBirths, Protocol, ReportToParent, SettledItem, Step, User,
};
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::queue;
use behavior_actors::pool::queue::{FifoCommand, FifoEvent, FifoOutcome};
use behavior_actors::pool::{
    Admission, Assignment, BacklogCapacity, Completion, FailOnInterruption, PoolFailureReaction,
    PoolRecovery, SubmissionId,
};
use behavior_actors::worker::{ImmediateStartup, OrderedRoles, StartupLimit, WorkerSubmission};
use behavior_actors::{Activate, StopOnShutdown};

use assignment_delivery::accepted_assignment;

#[path = "../tests/support/assignment_delivery.rs"]
#[expect(
    dead_code,
    reason = "benchmark exercises the accepting path of the shared test interpreter"
)]
mod assignment_delivery;

#[path = "../tests/installed_control/mod.rs"]
mod installed_control;

const DEFAULT_ITERATIONS: usize = 100_000;
const DEFAULT_SAMPLES: usize = 5;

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
enum SearchRole {
    Primary,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct SearchJob(u64);

#[derive(Debug, Eq, PartialEq)]
struct SearchResult(u64);

struct SearchWorker;

impl SearchWorker {
    fn process(&mut self, job: &SearchJob) -> SearchResult {
        SearchResult(job.0.wrapping_add(100))
    }
}

impl Protocol for SearchWorker {
    type Addr = RuntimeAddr;
    type Msg = Assignment<SearchJob>;
}

impl BehaviorBase for SearchWorker {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for SearchWorker {
    type Protocol = Self;
    type Event = User<RuntimeAddr, Assignment<SearchJob>>;
    type Sends = InterpreterRequests<ReportToParent<Completion<SearchResult>>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let result = self.process(event.message.payload());
        Ok(Actions::cont().with_send(event.message.complete(result)))
    }
}

fn prepare_worker(
    _: &SearchRole,
) -> Result<WorkerSubmission<SearchWorker, ImmediateStartup>, Never> {
    Ok(WorkerSubmission::immediate(SearchWorker))
}

fn iterations() -> usize {
    std::env::var("BOMBAY_FIFO_BENCH_ITERATIONS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(DEFAULT_ITERATIONS)
}

fn main() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap_or_else(|error| panic!("benchmark runtime construction failed: {error}"));
    let samples = std::env::var("BOMBAY_FIFO_BENCH_SAMPLES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(DEFAULT_SAMPLES);
    assert!(samples > 0, "a benchmark needs at least one sample");
    let mut rates: Vec<_> = (0..samples).map(|_| runtime.block_on(measure())).collect();
    rates.sort_by(f64::total_cmp);
    println!(
        "METRIC fifo_complete_cycles_per_s={:.0}",
        rates[samples / 2]
    );
    println!("METRIC fifo_complete_cycles_per_s_min={:.0}", rates[0]);
    println!(
        "METRIC fifo_complete_cycles_per_s_max={:.0}",
        rates[samples - 1]
    );
    println!("METRIC fifo_samples={samples}");
    println!("METRIC fifo_iterations={}", iterations());
    let end_delay = std::env::var("BOMBAY_FIFO_BENCH_END_DELAY_MS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    if end_delay != 0 {
        std::thread::sleep(Duration::from_millis(end_delay));
    }
}

async fn measure() -> f64 {
    let roles = OrderedRoles::new(SearchRole::Primary, core::iter::empty())
        .unwrap_or_else(|_| panic!("one role is a valid roster"));
    let pool = queue::new(
        prepare_worker,
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("the worker declaration constructs a FIFO pool"));

    let initialized = pool
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("one worker creation is required"));
    let (worker, _, kind) = creation.into_parts();
    let created = CreationsSettled::new(CreationSettlement::Settled(
        [SettledItem::Attempted(ItemSettlement::Accepted(
            ChildCreationOutcome::<StopOnShutdown<SearchWorker>, ChildHead>::Established(
                CommittedChild::new(
                    worker.clone(),
                    kind,
                    EstablishedActor::issued(installed_control::InstalledControl::new(Endpoint(
                        41,
                    ))),
                ),
            ),
        ))]
        .into_iter()
        .collect(),
    ));
    let created = pool
        .on(created)
        .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
    let initialization = created
        .sends
        .worker_initializations
        .into_requests()
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("created worker requires initialization"));
    let initialized = pool
        .on(initialization
            .resolve(behavior_actors::worker::WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("worker initialization failed: {error}"));
    let startup = initialized
        .sends
        .worker_startups
        .into_requests()
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("initialized worker requires startup"));
    let started = startup.started();
    let ready = startup.start(Instant::now).await;
    let admitted = pool
        .on(started)
        .unwrap_or_else(|error| panic!("startup admission failed: {error}"));
    if !admitted.sends.worker_assignments.is_empty()
        || !admitted.sends.customer_outcomes.as_slice().is_empty()
        || !admitted.creates.is_empty()
        || !matches!(admitted.become_, Step::Continue)
    {
        panic!("startup admission must not emit application work");
    }
    let ready = pool
        .on(ready)
        .unwrap_or_else(|error| panic!("worker readiness failed: {error}"));
    if !ready.sends.worker_assignments.is_empty()
        || !ready.sends.customer_outcomes.as_slice().is_empty()
        || !ready.creates.is_empty()
        || !matches!(ready.become_, Step::Continue)
    {
        panic!("worker readiness must not emit application work");
    }

    let customer = EstablishedRecipient::<
        MessageProtocol<RuntimeAddr, FifoOutcome<SearchRole, SearchJob, SearchResult>>,
    >::issued(Endpoint(88));
    let iterations = iterations();
    assert!(iterations > 0, "a benchmark needs at least one iteration");
    let started = Instant::now();

    for index in 0..iterations {
        let ordinal = u64::try_from(index)
            .unwrap_or_else(|_| panic!("benchmark iteration fits the submission identifier"));
        let submitted = pool
            .receive(
                RuntimeAddr(7),
                FifoCommand::submit(
                    SubmissionId::new(ordinal),
                    SearchJob(black_box(ordinal)),
                    customer.clone(),
                    Admission::at(Instant::now()),
                ),
            )
            .unwrap_or_else(|error| panic!("FIFO submission failed: {error}"));
        if submitted.sends.customer_outcomes.as_slice().len() != 1 {
            panic!("accepted submission must emit one customer receipt");
        }
        let assignment = submitted
            .sends
            .worker_assignments
            .into_items()
            .into_iter()
            .next()
            .unwrap_or_else(|| panic!("accepted submission must emit one assignment"));
        let (receipt, delivered) = accepted_assignment(assignment);
        let assignment = delivered.message;
        let accepted = pool
            .transition(FifoEvent::AssignmentSettled(SettledItem::Attempted(
                ItemSettlement::Accepted(receipt),
            )))
            .unwrap_or_else(|error| panic!("assignment receipt failed: {error}"));
        if !accepted.sends.customer_outcomes.as_slice().is_empty() {
            panic!("assignment receipt cannot terminate customer work");
        }
        let result = SearchResult(assignment.payload().0.wrapping_add(100));
        let completed = pool
            .on(ChildReport::new(
                worker.clone(),
                assignment.complete(result).into_inner(),
                Instant::now(),
            ))
            .unwrap_or_else(|error| panic!("worker completion failed: {error}"));
        if completed.sends.customer_outcomes.as_slice().len() != 1 {
            panic!("one completed assignment must emit one terminal outcome");
        }
        black_box((
            completed.sends.customer_outcomes.as_slice(),
            completed.sends.worker_assignments.len(),
            completed.sends.worker_observations.len(),
            completed.sends.worker_initializations.len(),
            completed.sends.worker_startups.len(),
            completed.sends.worker_preparations.len(),
            completed.sends.restart_schedules.len(),
            completed.sends.worker_shutdowns.len(),
            completed.sends.diagnostics.len(),
            completed.creates.len(),
            matches!(completed.become_, Step::Continue),
        ));
    }

    let elapsed = started.elapsed();
    iterations as f64 / elapsed.as_secs_f64()
}
