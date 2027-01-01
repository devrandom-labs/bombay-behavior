//! Admission time of a new key when every binding slot is taken.
//!
//! Each measured cycle evicts the longest-idle binding, so its cost shows how
//! eviction scales with the number of bindings.

use std::convert::Infallible;
use std::hint::black_box;
use std::time::{Duration, Instant};

use behavior::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase, ChildCreationOutcome,
    ChildHead, ChildReport, CommittedChild, CreationId, CreationSettlement, CreationsSettled,
    EndpointAddress, EstablishedActor, InterpreterRequests, ItemSettlement, Never, NoBirths,
    Protocol, Recipient, ReportToParent, SettledItem, User,
};
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::router::{
    self, BindingCapacity, KeyRetentionPolicy, KeyedCommand, KeyedEvent, KeyedPool,
};
use behavior_actors::pool::{
    Admission, Assignment, BacklogCapacity, Completion, FailOnInterruption, PoolFailureReaction,
    PoolRecovery, SubmissionId,
};
use behavior_actors::worker::{
    ImmediateStartup, OrderedRoles, StartupLimit, WorkerInitializationOutcome, WorkerSubmission,
};
use behavior_actors::{Activate, Active, StopOnShutdown};

use assignment_delivery::accepted_assignment;

#[path = "../tests/support/assignment_delivery.rs"]
#[expect(
    dead_code,
    reason = "benchmark exercises the accepting path of the shared test interpreter"
)]
mod assignment_delivery;

#[path = "../tests/installed_control/mod.rs"]
mod installed_control;

const BINDINGS: [usize; 2] = [1_024, 65_536];
const CYCLES: usize = 10_000;
const SAMPLES: usize = 5;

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

struct SearchWorker;

impl Protocol for SearchWorker {
    type Addr = RuntimeAddr;
    type Msg = Assignment<u64>;
}

impl BehaviorBase for SearchWorker {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for SearchWorker {
    type Protocol = Self;
    type Event = User<RuntimeAddr, Assignment<u64>>;
    type Sends = InterpreterRequests<ReportToParent<Completion<u64>>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let result = *event.message.payload();
        Ok(Actions::cont().with_send(event.message.complete(result)))
    }
}

type Pool = Active<
    KeyedPool<
        SearchRole,
        SearchWorker,
        ImmediateStartup,
        Never,
        fn(&u64) -> SearchRole,
        Infallible,
        u64,
        u64,
        u64,
        FailOnInterruption,
    >,
>;

/// One pool whose only worker is ready, and the next key it has never seen.
struct Admissions {
    pool: Pool,
    worker: CreationId,
    next_key: u64,
}

impl Admissions {
    async fn new(bindings: usize) -> Self {
        let selector: fn(&u64) -> SearchRole = |_| SearchRole::Primary;
        let initialized = router::new(
            |_: &SearchRole| Ok::<_, Never>(WorkerSubmission::immediate(SearchWorker)),
            OrderedRoles::new(SearchRole::Primary, [])
                .unwrap_or_else(|_| panic!("one role is a valid roster")),
            selector,
            router::Config {
                startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid")),
                recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
                backlog: BacklogCapacity::new(0),
                bindings: BindingCapacity::new(bindings)
                    .unwrap_or_else(|_| panic!("the binding capacity is positive"))
                    .with_retention(KeyRetentionPolicy::EvictIdleLru),
                dwell: None,
                interruption: FailOnInterruption,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::terminate(),
            },
        )
        .unwrap_or_else(|_| panic!("the worker declaration constructs a keyed pool"))
        .initialize()
        .unwrap_or_else(|error| panic!("keyed initialization failed: {error}"));
        let mut pool = initialized.behavior;
        let creation = initialized
            .actions
            .creates
            .into_iter()
            .next()
            .unwrap_or_else(|| panic!("one worker creation is required"));
        let (worker, _, kind) = creation.into_parts();
        let created = pool
            .on(CreationsSettled::new(CreationSettlement::Settled(
                [SettledItem::Attempted(ItemSettlement::Accepted(
                    ChildCreationOutcome::<StopOnShutdown<SearchWorker>, ChildHead>::Established(
                        CommittedChild::new(
                            worker,
                            kind,
                            EstablishedActor::issued(installed_control::InstalledControl::new(
                                Endpoint(41),
                            )),
                        ),
                    ),
                ))]
                .into_iter()
                .collect(),
            )))
            .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
        let initialization = created
            .sends
            .worker_initializations
            .into_requests()
            .pop()
            .unwrap_or_else(|| panic!("the created worker requires initialization"));
        let initialized = pool
            .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
            .unwrap_or_else(|error| panic!("worker initialization failed: {error}"));
        let startup = initialized
            .sends
            .worker_startups
            .into_requests()
            .pop()
            .unwrap_or_else(|| panic!("the initialized worker requires startup"));
        for report in [startup.started(), startup.start(Instant::now).await] {
            let started = pool
                .on(report)
                .unwrap_or_else(|error| panic!("worker startup failed: {error}"));
            assert!(started.sends.customer_outcomes.is_empty());
        }
        Self {
            pool,
            worker,
            next_key: 0,
        }
    }

    /// Admit one new key and complete its job, leaving its binding idle.
    fn cycle(&mut self) {
        let key = self.next_key;
        self.next_key = key
            .checked_add(1)
            .unwrap_or_else(|| panic!("the benchmark uses fewer than 2^64 keys"));
        let now = Instant::now();
        let assignment = self
            .pool
            .receive(
                RuntimeAddr(7),
                KeyedCommand::submit(
                    SubmissionId::new(key),
                    black_box(key),
                    key,
                    Recipient::global(RuntimeAddr(8)),
                    Admission::at(now),
                ),
            )
            .unwrap_or_else(|error| panic!("submission failed: {error}"))
            .sends
            .worker_assignments
            .into_items()
            .pop()
            .unwrap_or_else(|| panic!("the idle worker receives the job"));
        let (receipt, delivered) = accepted_assignment(assignment);
        let accepted = self
            .pool
            .transition(KeyedEvent::AssignmentSettled(SettledItem::Attempted(
                ItemSettlement::Accepted(receipt),
            )))
            .unwrap_or_else(|error| panic!("assignment receipt failed: {error}"));
        assert!(accepted.sends.customer_outcomes.is_empty());
        let completed = self
            .pool
            .on(ChildReport::new(
                self.worker,
                delivered.message.complete(key).into_inner(),
                now,
            ))
            .unwrap_or_else(|error| panic!("worker completion failed: {error}"));
        assert_eq!(completed.sends.customer_outcomes.len(), 1);
    }

    fn measure(&mut self) -> Duration {
        let started = Instant::now();
        for _ in 0..CYCLES {
            self.cycle();
        }
        started.elapsed()
    }
}

fn main() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap_or_else(|error| panic!("benchmark runtime construction failed: {error}"));
    for bindings in BINDINGS {
        let mut admissions = runtime.block_on(Admissions::new(bindings));
        for _ in 0..bindings {
            admissions.cycle();
        }
        let mut samples: Vec<_> = (0..SAMPLES).map(|_| admissions.measure()).collect();
        samples.sort_unstable();
        println!(
            "METRIC new_key_cycle_ns_{bindings}={:.0}",
            samples[SAMPLES / 2].as_secs_f64() * 1e9 / CYCLES as f64
        );
    }
}
