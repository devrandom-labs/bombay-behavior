//! Generated runs of both pools against the lifecycle laws.
//!
//! The runtime below owns every request a pool emits and settles it in an
//! arbitrary order. It never reads pool state. Its ledger predicts each message
//! from what the runtime itself reported, so a pool that publishes a message
//! the reports do not justify fails at that transition.

use core::ops::ControlFlow;
use std::collections::BTreeMap;
use std::time::Instant;

use behavior::{
    ChildReport, CreationId, EstablishedRecipient, ItemSettlement, Protocol, SettledItem,
};
use behavior_actors::pool::{AssignWorker, Completion, PoolFailureReaction, PoolRecovery};
use behavior_actors::worker::{
    InitializeWorker, StartupRejection, WorkerInitializationFailure, WorkerInitializationOutcome,
    WorkerSubmission,
};
use behavior_actors::{ChildStopped, EstablishedShutdownResolved, Exit, ShutdownId};
use proptest::collection::vec;
use proptest::prelude::{Just, Strategy, any};
use proptest::test_runner::Config;
use proptest::{prop_oneof, proptest};

use super::assignment_delivery::accepted_assignment;
use super::{
    CreationFate, ExactInbox, Input, KeyAffinity, OpenPool, PoolFamily, Preparation, Progress,
    Published, Role, RunningPool, SearchSource, SearchStartup, SearchWorker, Session, Setup,
    SharedQueue, SourceRefusal, StartingPreparation, Startup, StartupGrant, StartupRefusal, Turn,
    WorkerCreation, WorkerProtocol, WorkerRefusal, crash, endpoint, exact_inbox, policy,
    workers_settled,
};

type Initialization = InitializeWorker<SearchWorker, SearchStartup>;
type WorkerRecipient = EstablishedRecipient<WorkerProtocol>;

/// One request of a worker's start or replacement that awaits its report.
enum StartRequest {
    Create(WorkerCreation),
    Initialize(Initialization),
    AuthorizeStartup(Startup),
    FinishStartup(StartupGrant),
    BeginPreparation(Preparation),
    FinishPreparation(StartingPreparation),
}

/// How the runtime settles one start request.
#[derive(Clone, Copy, Debug)]
enum StartFate {
    Accepted,
    Refused,
    /// The worker is gone during initialization, or its source is closed
    /// during preparation. Every other request is refused.
    Lost,
}

#[derive(Clone, Copy, Debug)]
enum StopFate {
    Crash,
    Exit,
}

/// One thing the runtime or a customer does next.
///
/// The index picks among the requests that are outstanding. A step without a
/// matching request does nothing.
#[derive(Clone, Copy, Debug)]
enum RuntimeStep {
    SettleStart(usize, StartFate),
    StopWorker(usize, StopFate),
    SettleShutdown(usize),
    Submit(Role),
    DeliverJob(usize),
    CompleteJob(usize),
    Shutdown,
}

#[derive(Clone, Copy, Debug)]
enum Eligibility {
    Permanent,
    Transient,
    Temporary,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Observed {
    Running,
    Stopped,
}

struct RuntimeWorker {
    id: CreationId,
    role: Role,
    /// Admission that created this worker; absent for an initial worker.
    recovery: Option<u32>,
    observed: Observed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Employment {
    Serving,
    Retired,
}

/// What the published messages may still say about one role.
struct RoleLedger {
    admitted: u32,
    restarted: u32,
    employment: Employment,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Service {
    Open,
    Closing,
    Closed,
}

struct Runtime<P> {
    session: Session<P>,
    failure: PoolFailureReaction,
    service: Service,
    ledger: BTreeMap<Role, RoleLedger>,
    workers: Vec<RuntimeWorker>,
    stops: u64,
    submissions: u64,
    starts: Vec<StartRequest>,
    shutdowns: Vec<ShutdownId>,
    assignments: Vec<AssignWorker<WorkerProtocol, u8>>,
    completions: Vec<(WorkerRecipient, Completion<u16>)>,
}

/// Take the request an arbitrary index selects, if any is outstanding.
fn choose<T>(outstanding: &mut Vec<T>, index: usize) -> Option<T> {
    index
        .checked_rem(outstanding.len())
        .map(|position| outstanding.remove(position))
}

fn worker_recipient<P: Protocol<Addr = super::RuntimeAddr>>(
    worker: CreationId,
) -> EstablishedRecipient<P> {
    EstablishedRecipient::issued(endpoint(worker))
}

impl<P: RunningPool> Runtime<P> {
    fn open<D>(declared: D, failure: PoolFailureReaction) -> Self
    where
        D: OpenPool<Running = P>,
    {
        let (session, creations) = Session::open(declared);
        let roles = [Role::Search, Role::Index];
        assert_eq!(creations.len(), roles.len());
        let workers = creations
            .iter()
            .zip(roles)
            .map(|(creation, role)| RuntimeWorker {
                id: creation.id(),
                role,
                recovery: None,
                observed: Observed::Running,
            })
            .collect();
        let ledger = roles
            .into_iter()
            .map(|role| {
                let ledger = RoleLedger {
                    admitted: 0,
                    restarted: 0,
                    employment: Employment::Serving,
                };
                (role, ledger)
            })
            .collect();
        Self {
            session,
            failure,
            service: Service::Open,
            ledger,
            workers,
            stops: 0,
            submissions: 0,
            starts: creations.into_iter().map(StartRequest::Create).collect(),
            shutdowns: Vec::new(),
            assignments: Vec::new(),
            completions: Vec::new(),
        }
    }

    fn role_ledger(&mut self, role: Role) -> &mut RoleLedger {
        self.ledger
            .get_mut(&role)
            .unwrap_or_else(|| panic!("{role:?} is a declared role"))
    }

    fn worker(&self, id: CreationId) -> &RuntimeWorker {
        self.workers
            .iter()
            .find(|worker| worker.id == id)
            .unwrap_or_else(|| panic!("the runtime created every reported worker"))
    }

    /// Check one published message against everything reported so far.
    fn record(&mut self, published: Published, restarted: Option<Published>) {
        assert_eq!(self.service, Service::Open, "{published:?} after shutdown");
        match published {
            Published::Evicted(generation) => {
                panic!("binding {generation} was evicted below binding capacity")
            }
            Published::Admitted(role, recovery) => {
                let ledger = self.role_ledger(role);
                assert_eq!(ledger.employment, Employment::Serving);
                assert_eq!(Some(recovery), ledger.admitted.checked_add(1));
                ledger.admitted = recovery;
            }
            Published::Restarted(role, recovery) => {
                assert_eq!(Some(published), restarted);
                let ledger = self.role_ledger(role);
                assert_eq!(ledger.employment, Employment::Serving);
                assert_eq!(recovery, ledger.admitted);
                assert!(recovery > ledger.restarted);
                ledger.restarted = recovery;
            }
            Published::Retired(role) => {
                let ledger = self.role_ledger(role);
                assert_eq!(ledger.employment, Employment::Serving);
                ledger.employment = Employment::Retired;
                match self.failure {
                    PoolFailureReaction::RetireRole => {}
                    PoolFailureReaction::StopPool => self.service = Service::Closing,
                }
            }
        }
    }

    /// Apply one report. Only readiness may name the restart it completes.
    fn apply(&mut self, input: Input, restarted: Option<Published>) {
        let turn = self.session.apply(input);
        let published = turn.published();
        for message in &published {
            self.record(*message, restarted);
        }
        if let Some(restarted) = restarted {
            assert_eq!(published, [restarted]);
        }
        self.collect(turn, &published);
    }

    fn collect(&mut self, turn: Turn, published: &[Published]) {
        match turn.progress() {
            Progress::Running => {}
            Progress::Stopped => self.service = Service::Closed,
        }
        for creation in turn.creations {
            let [Published::Admitted(role, recovery)] = published else {
                panic!("a replacement is created by its own admission, not {published:?}");
            };
            self.workers.push(RuntimeWorker {
                id: creation.id(),
                role: *role,
                recovery: Some(*recovery),
                observed: Observed::Running,
            });
            self.starts.push(StartRequest::Create(creation));
        }
        self.starts.extend(
            turn.initializations
                .into_iter()
                .map(StartRequest::Initialize)
                .chain(
                    turn.startups
                        .into_iter()
                        .map(StartRequest::AuthorizeStartup),
                )
                .chain(
                    turn.preparations
                        .into_iter()
                        .map(StartRequest::BeginPreparation),
                ),
        );
        self.shutdowns.extend(turn.shutdowns);
        self.assignments.extend(turn.assignments);
    }

    fn stop_report(&mut self, id: CreationId, fate: StopFate) -> ChildStopped<super::RuntimeAddr> {
        for worker in &mut self.workers {
            if worker.id == id {
                assert_eq!(worker.observed, Observed::Running);
                worker.observed = Observed::Stopped;
            }
        }
        self.stops += 1;
        let outcome = match fate {
            StopFate::Crash => crash(),
            StopFate::Exit => Ok(Exit::Normal),
        };
        let at = self.session.opened + core::time::Duration::from_secs(self.stops);
        ChildStopped::new(id, outcome, at)
    }

    /// The message a worker's readiness must publish.
    fn restart_completed_by(&self, id: CreationId) -> Option<Published> {
        let worker = self.worker(id);
        match (self.service, worker.observed) {
            (Service::Open, Observed::Running) => worker
                .recovery
                .map(|recovery| Published::Restarted(worker.role, recovery)),
            (Service::Closing | Service::Closed, _) | (_, Observed::Stopped) => None,
        }
    }

    fn settle_start(&mut self, request: StartRequest, fate: StartFate) {
        match request {
            StartRequest::Create(creation) => {
                let fate = match fate {
                    StartFate::Accepted => CreationFate::Established,
                    StartFate::Refused | StartFate::Lost => CreationFate::Unavailable,
                };
                self.apply(Input::Created(workers_settled([(creation, fate)])), None);
            }
            StartRequest::Initialize(initialization) => {
                let worker = initialization.worker().creation();
                let outcome = match (fate, self.worker(worker).observed) {
                    (StartFate::Refused, _) => WorkerInitializationOutcome::EffectsRejected(
                        WorkerInitializationFailure::EffectsRejected,
                    ),
                    (StartFate::Lost, Observed::Running) => WorkerInitializationOutcome::Stopped(
                        self.stop_report(worker, StopFate::Crash),
                    ),
                    (StartFate::Accepted, _) | (StartFate::Lost, Observed::Stopped) => {
                        WorkerInitializationOutcome::ReadyForStartup
                    }
                };
                self.apply(Input::Initialized(initialization.resolve(outcome)), None);
            }
            StartRequest::AuthorizeStartup(startup) => {
                let report = match fate {
                    StartFate::Accepted => {
                        let started = startup.started();
                        let (_, _, grant) = startup.into_parts();
                        self.starts.push(StartRequest::FinishStartup(grant));
                        started
                    }
                    StartFate::Refused | StartFate::Lost => {
                        startup.start_rejected(StartupRejection::OwnerStopped)
                    }
                };
                self.apply(Input::Startup(report), None);
            }
            StartRequest::FinishStartup(grant) => {
                let (reply, restarted) = match fate {
                    StartFate::Accepted => {
                        (Ok(()), self.restart_completed_by(grant.worker().creation()))
                    }
                    StartFate::Refused | StartFate::Lost => {
                        (Err(StartupRefusal::IndexMissing), None)
                    }
                };
                self.apply(
                    Input::Startup(grant.resolve(reply, Instant::now())),
                    restarted,
                );
            }
            StartRequest::BeginPreparation(preparation) => {
                let (receipt, starting) = preparation.start();
                self.starts.push(StartRequest::FinishPreparation(starting));
                self.apply(
                    Input::PreparationStarted(SettledItem::Attempted(ItemSettlement::Accepted(
                        receipt,
                    ))),
                    None,
                );
            }
            StartRequest::FinishPreparation(starting) => {
                let returned = match fate {
                    StartFate::Accepted => {
                        let submission =
                            WorkerSubmission::with_startup(SearchWorker, SearchStartup);
                        let ControlFlow::Break(returned) = starting.accept(submission) else {
                            panic!("one requested role completes its preparation");
                        };
                        returned
                    }
                    StartFate::Refused => starting.reject(WorkerRefusal::Unavailable),
                    StartFate::Lost => starting.reject_source(SourceRefusal::Closed),
                };
                self.apply(Input::PreparationReturned(returned), None);
            }
        }
    }

    fn step(&mut self, step: RuntimeStep) {
        match step {
            RuntimeStep::SettleStart(index, fate) => {
                if let Some(request) = choose(&mut self.starts, index) {
                    self.settle_start(request, fate);
                }
            }
            RuntimeStep::StopWorker(index, fate) => {
                let mut running: Vec<_> = self
                    .workers
                    .iter()
                    .filter(|worker| worker.observed == Observed::Running)
                    .map(|worker| worker.id)
                    .collect();
                if let Some(worker) = choose(&mut running, index) {
                    let stopped = self.stop_report(worker, fate);
                    self.apply(Input::Stopped(stopped), None);
                }
            }
            RuntimeStep::SettleShutdown(index) => {
                if let Some(shutdown) = choose(&mut self.shutdowns, index) {
                    self.apply(
                        Input::ShutdownSettled(EstablishedShutdownResolved::accepted(shutdown)),
                        None,
                    );
                }
            }
            RuntimeStep::Submit(role) => {
                self.submissions += 1;
                self.apply(Input::Submit(self.submissions, role), None);
            }
            RuntimeStep::DeliverJob(index) => {
                if let Some(assignment) = choose(&mut self.assignments, index) {
                    let (receipt, delivery) = accepted_assignment(assignment);
                    self.completions
                        .push((delivery.to, delivery.message.complete(105).into_inner()));
                    self.apply(
                        Input::Assigned(SettledItem::Attempted(ItemSettlement::Accepted(receipt))),
                        None,
                    );
                }
            }
            RuntimeStep::CompleteJob(index) => {
                if let Some((target, completion)) = choose(&mut self.completions, index) {
                    let worker = self
                        .workers
                        .iter()
                        .map(|worker| worker.id)
                        .find(|worker| worker_recipient(*worker) == target)
                        .unwrap_or_else(|| panic!("every job reaches a created worker"));
                    self.apply(
                        Input::Completed(ChildReport::new(worker, completion, Instant::now())),
                        None,
                    );
                }
            }
            RuntimeStep::Shutdown => {
                self.service = match self.service {
                    Service::Open | Service::Closing => Service::Closing,
                    Service::Closed => Service::Closed,
                };
                self.apply(Input::Shutdown, None);
            }
        }
    }

    fn run(&mut self, steps: Vec<RuntimeStep>) {
        for step in steps {
            match self.service {
                Service::Open | Service::Closing => self.step(step),
                Service::Closed => return,
            }
        }
    }

    /// Settle everything still outstanding, one request at a time.
    ///
    /// A pool that lost track of a stop or a report never finishes its drain.
    fn close(&mut self) {
        self.run(vec![RuntimeStep::Shutdown]);
        let settle_one_of_each = [
            RuntimeStep::SettleStart(0, StartFate::Accepted),
            RuntimeStep::DeliverJob(0),
            RuntimeStep::CompleteJob(0),
            RuntimeStep::SettleShutdown(0),
            RuntimeStep::StopWorker(0, StopFate::Exit),
        ];
        // A closing pool creates no worker, and one worker's start and
        // replacement owe at most six reports.
        for _ in 0..self.workers.len() * 6 {
            self.run(settle_one_of_each.to_vec());
        }
        assert_eq!(self.service, Service::Closed);
    }
}

fn recovery(
    eligibility: Eligibility,
    maximum: u32,
    failure: PoolFailureReaction,
) -> PoolRecovery<SearchSource> {
    match eligibility {
        Eligibility::Permanent => PoolRecovery::permanent(SearchSource, policy(maximum, failure)),
        Eligibility::Transient => PoolRecovery::transient(SearchSource, policy(maximum, failure)),
        Eligibility::Temporary => super::temporary(failure),
    }
}

fn follow_the_ledger<F: PoolFamily>(
    eligibility: Eligibility,
    maximum: u32,
    failure: PoolFailureReaction,
    steps: Vec<RuntimeStep>,
) where
    F::Pool<ExactInbox>: OpenPool,
{
    let setup = Setup::pair(recovery(eligibility, maximum, failure));
    let mut runtime = Runtime::open(F::publish(setup, exact_inbox()), failure);
    runtime.run(steps);
    runtime.close();
}

fn eligibilities() -> impl Strategy<Value = Eligibility> {
    prop_oneof![
        4 => Just(Eligibility::Permanent),
        2 => Just(Eligibility::Transient),
        1 => Just(Eligibility::Temporary),
    ]
}

fn failures() -> impl Strategy<Value = PoolFailureReaction> {
    prop_oneof![
        3 => Just(PoolFailureReaction::RetireRole),
        1 => Just(PoolFailureReaction::StopPool),
    ]
}

/// Successful reports dominate, so runs reach several restarts of one role.
fn runtime_steps() -> impl Strategy<Value = Vec<RuntimeStep>> {
    let index = any::<usize>;
    let start = prop_oneof![
        30 => Just(StartFate::Accepted),
        1 => Just(StartFate::Refused),
        1 => Just(StartFate::Lost),
    ];
    let stop = prop_oneof![4 => Just(StopFate::Crash), 1 => Just(StopFate::Exit)];
    let role = prop_oneof![Just(Role::Search), Just(Role::Index)];
    let step = prop_oneof![
        120 => (index(), start).prop_map(|(at, fate)| RuntimeStep::SettleStart(at, fate)),
        20 => (index(), stop).prop_map(|(at, fate)| RuntimeStep::StopWorker(at, fate)),
        20 => index().prop_map(RuntimeStep::SettleShutdown),
        12 => role.prop_map(RuntimeStep::Submit),
        12 => index().prop_map(RuntimeStep::DeliverJob),
        12 => index().prop_map(RuntimeStep::CompleteJob),
        1 => Just(RuntimeStep::Shutdown),
    ];
    vec(step, 0..=320)
}

proptest! {
    #![proptest_config(Config {
        max_shrink_iters: 100_000,
        ..Config::default()
    })]

    #[test]
    fn generated_fifo_runs_publish_only_justified_changes(
        eligibility in eligibilities(),
        maximum in 0_u32..=6,
        failure in failures(),
        steps in runtime_steps(),
    ) {
        follow_the_ledger::<SharedQueue>(eligibility, maximum, failure, steps);
    }

    #[test]
    fn generated_keyed_runs_publish_only_justified_changes(
        eligibility in eligibilities(),
        maximum in 0_u32..=6,
        failure in failures(),
        steps in runtime_steps(),
    ) {
        follow_the_ledger::<KeyAffinity>(eligibility, maximum, failure, steps);
    }
}
