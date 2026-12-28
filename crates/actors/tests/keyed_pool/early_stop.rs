//! Which work a role keeps and accepts while its worker cannot become ready.
//!
//! The worker either stopped before the report of its start returned, or its
//! start failed and the pool shuts it down. The role stays open only while its
//! recovery policy may replace that worker. When it may not, the role returns
//! its queued jobs and loses its bindings at once, not when the drain ends.

use core::future::ready;
use core::ops::ControlFlow;
use std::convert::Infallible;
use std::time::{Duration, Instant};

use behavior::{
    Behavior, ChildCreationOutcome, ChildHead, CommittedChild, CreateChild, CreationId,
    CreationSettlement, CreationsSettled, EstablishedActor, Here, InterpretationProgress,
    ItemSettlement, Recipient, SettledItem, Step,
};
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::router::{
    self, BindingCapacity, BindingEvidence, BindingExpectation, BindingRejection, BindingReply,
    BindingRequestId, KeyedAdmissionRejection, KeyedCommand, KeyedEvent, KeyedOutcome, KeyedPool,
    KeyedQueuedReturnReason,
};
use behavior_actors::pool::{
    Admission, AssignWorker, BacklogCapacity, CustomerDelivery, PoolFailureReaction, PoolRecovery,
    RecoveryPolicy, RetryOnInterruption, SubmissionId,
};
use behavior_actors::worker::{
    InitializeWorker, OrderedRoles, PrepareWorkers, RestartLimit, RestartRelease, StartWorker,
    StartupLimit, StartupPlan, StartupRejection, WorkerInitializationFailure,
    WorkerInitializationOutcome, WorkerSource, WorkerSubmission,
};
use behavior_actors::{
    Activate as _, Active, ChildStopped, Crash, EstablishedShutdownResolved, Exit, ReplyDelivery,
    ShutdownId, StopOnShutdown, TerminalOutcome,
};

use super::assignment_delivery::{AssignmentDeliveryHost, accepted_assignment};
use super::domain::{
    Account, Endpoint, RuntimeAddr, SearchJob, SearchResult, SearchRole, SearchWorker,
};
use super::installed_control::InstalledControl;

const CLIENT: RuntimeAddr = RuntimeAddr(7);
const CUSTOMER: RuntimeAddr = RuntimeAddr(90);
const MANAGER: RuntimeAddr = RuntimeAddr(91);

/// The selector places this key on the replica and every other key on the
/// primary, whose worker cannot become ready.
const REPLICA_KEY: u64 = 3;

struct SearchSource;

impl WorkerSource<SearchRole, SearchWorker, IndexStartup> for SearchSource {
    type WorkerRejection = behavior::Never;
    type SourceRejection = behavior::Never;
}

#[derive(Debug)]
enum IndexRefusal {
    Missing,
}

struct IndexStartup;

impl StartupPlan for IndexStartup {
    type Ready = ();
    type Rejection = IndexRefusal;

    fn start(self) -> impl Future<Output = Result<(), IndexRefusal>> + Send {
        ready(Ok(()))
    }
}

type Creation = CreateChild<RuntimeAddr, StopOnShutdown<SearchWorker>>;
type Initialization = InitializeWorker<SearchWorker, IndexStartup>;
type Startup = StartWorker<SearchWorker, IndexStartup>;
type Preparation = PrepareWorkers<SearchSource, SearchRole, SearchWorker, IndexStartup>;
type Job = AssignWorker<<SearchWorker as Behavior>::Protocol, SearchJob>;
type Pool = Active<
    KeyedPool<
        SearchRole,
        SearchWorker,
        IndexStartup,
        SearchSource,
        fn(&Account) -> SearchRole,
        Infallible,
        Account,
        SearchJob,
        SearchResult,
        RetryOnInterruption,
    >,
>;

/// Report of the worker's start that is still outstanding when it stops.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Outstanding {
    Creation,
    Initialization,
    StartupReceipt,
    Readiness,
}

const OUTSTANDING: [Outstanding; 4] = [
    Outstanding::Creation,
    Outstanding::Initialization,
    Outstanding::StartupReceipt,
    Outstanding::Readiness,
];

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

/// What a customer and the binding manager observe during the wait.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RoleAnswer {
    Open,
    Unavailable,
}

const OPEN: (RoleAnswer, RoleAnswer) = (RoleAnswer::Open, RoleAnswer::Open);
const UNAVAILABLE: (RoleAnswer, RoleAnswer) = (RoleAnswer::Unavailable, RoleAnswer::Unavailable);

type Customer = KeyedOutcome<Account, SearchRole, SearchJob, SearchResult>;
type Management = BindingReply<RuntimeAddr, Account, SearchRole>;

/// Every effect of one transition that these laws read.
struct Turn {
    creations: Vec<Creation>,
    initializations: Vec<Initialization>,
    startups: Vec<Startup>,
    outcomes: Vec<Customer>,
    replies: Vec<Management>,
    assignments: Vec<Job>,
    preparations: Vec<Preparation>,
    shutdowns: Vec<ShutdownId>,
    diagnostics: usize,
}

macro_rules! read_turn {
    ($actions:expr) => {{
        let actions = $actions;
        assert!(matches!(actions.become_, Step::Continue));
        let sends = actions.sends;
        Turn {
            creations: actions.creates.into_iter().collect(),
            initializations: sends.worker_initializations.into_requests(),
            startups: sends.worker_startups.into_requests(),
            outcomes: sends
                .customer_outcomes
                .into_requests()
                .into_iter()
                .map(|delivery| match delivery {
                    CustomerDelivery::Logical { delivery }
                    | CustomerDelivery::RejectedLogical { delivery, .. } => {
                        assert_eq!(delivery.to, Recipient::global(CUSTOMER));
                        delivery.message
                    }
                    CustomerDelivery::Established { .. }
                    | CustomerDelivery::RejectedEstablished { .. } => {
                        panic!("the customer uses one logical route")
                    }
                })
                .collect(),
            replies: sends
                .binding_replies
                .into_deliveries()
                .into_iter()
                .map(|reply| match reply {
                    ReplyDelivery::Logical(delivery) => delivery.message,
                    ReplyDelivery::Established(_) => {
                        panic!("management uses one logical route")
                    }
                })
                .collect(),
            assignments: sends.worker_assignments.into_items(),
            preparations: sends.worker_preparations.into_items(),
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

fn only<T>(mut values: Vec<T>) -> T {
    assert_eq!(values.len(), 1);
    values.remove(0)
}

fn policy() -> RecoveryPolicy {
    RecoveryPolicy {
        limit: RestartLimit::new(3, Duration::from_secs(10)),
        delay: RestartRelease::immediate(),
        failure: PoolFailureReaction::RetireRole,
    }
}

fn permanent() -> PoolRecovery<SearchSource> {
    PoolRecovery::permanent(SearchSource, policy())
}

fn transient() -> PoolRecovery<SearchSource> {
    PoolRecovery::transient(SearchSource, policy())
}

fn temporary() -> PoolRecovery<SearchSource> {
    PoolRecovery::Temporary {
        failure: PoolFailureReaction::RetireRole,
    }
}

fn crashed() -> TerminalOutcome<RuntimeAddr> {
    Err(Crash::Failed)
}

fn exited() -> TerminalOutcome<RuntimeAddr> {
    Ok(Exit::Normal)
}

fn committed(creation: Creation) -> CreationsSettled<RuntimeAddr, StopOnShutdown<SearchWorker>> {
    let (worker, _, kind) = creation.into_parts();
    let installed = EstablishedActor::issued(InstalledControl::new(Endpoint(40 + worker.get())));
    CreationsSettled::new(CreationSettlement::Settled(
        [SettledItem::Attempted(ItemSettlement::Accepted(
            ChildCreationOutcome::<StopOnShutdown<SearchWorker>, ChildHead>::Established(
                CommittedChild::new(worker, kind, installed),
            ),
        ))]
        .into_iter()
        .collect(),
    ))
}

/// Jobs a closing role returned, with the reason each customer reads.
fn returned_jobs(outcomes: Vec<Customer>) -> Vec<(SearchJob, KeyedQueuedReturnReason)> {
    outcomes
        .into_iter()
        .map(|outcome| match outcome {
            KeyedOutcome::ReturnedQueued {
                binding,
                payload,
                reason,
                ..
            } => {
                assert_eq!(binding.role(), &SearchRole::Primary);
                (payload, reason)
            }
            _ => panic!("a closing role only returns its queued jobs"),
        })
        .collect()
}

fn unavailable(jobs: &[u8]) -> Vec<(SearchJob, KeyedQueuedReturnReason)> {
    jobs.iter()
        .map(|job| {
            (
                SearchJob(*job),
                KeyedQueuedReturnReason::RolePermanentlyUnavailable,
            )
        })
        .collect()
}

/// One pool with an unready primary worker and an unready replica worker.
struct Desk {
    pool: Pool,
    submissions: u64,
}

impl Desk {
    /// Open the pool and return the primary worker's creation.
    fn open(recovery: PoolRecovery<SearchSource>) -> (Self, Creation) {
        let selector: fn(&Account) -> SearchRole = |account| match account.0 {
            REPLICA_KEY => SearchRole::Replica,
            _ => SearchRole::Primary,
        };
        let initialized = router::new(
            |_: &SearchRole| {
                Ok::<_, behavior::Never>(WorkerSubmission::with_startup(SearchWorker, IndexStartup))
            },
            OrderedRoles::new(SearchRole::Primary, [SearchRole::Replica])
                .unwrap_or_else(|_| panic!("two distinct roles are a valid roster")),
            selector,
            router::Config {
                startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid")),
                recovery,
                backlog: BacklogCapacity::new(2),
                bindings: BindingCapacity::new(3)
                    .unwrap_or_else(|_| panic!("three bindings are valid")),
                dwell: None,
                interruption: RetryOnInterruption,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::terminate(),
            },
        )
        .unwrap_or_else(|_| panic!("the worker declaration constructs a keyed pool"))
        .initialize()
        .unwrap_or_else(|error| panic!("keyed initialization failed: {error}"));
        let mut opened: Turn = read_turn!(initialized.actions);
        assert_eq!(opened.creations.len(), 2);
        let desk = Self {
            pool: initialized.behavior,
            submissions: 0,
        };
        (desk, opened.creations.remove(0))
    }

    fn create(&mut self, creation: Creation) -> Turn {
        read_turn!(
            self.pool
                .on(committed(creation))
                .unwrap_or_else(|error| panic!("worker creation failed: {error}"))
        )
    }

    fn initialize(
        &mut self,
        initialization: Initialization,
        outcome: WorkerInitializationOutcome<SearchWorker>,
    ) -> Turn {
        read_turn!(
            self.pool
                .on(initialization.resolve(outcome))
                .unwrap_or_else(|error| panic!("worker initialization failed: {error}"))
        )
    }

    fn report_startup(
        &mut self,
        report: behavior_actors::worker::WorkerStartup<SearchWorker, IndexStartup>,
    ) -> Turn {
        read_turn!(
            self.pool
                .on(report)
                .unwrap_or_else(|error| panic!("worker startup failed: {error}"))
        )
    }

    fn stop(&mut self, worker: CreationId, outcome: TerminalOutcome<RuntimeAddr>) -> Turn {
        read_turn!(
            self.pool
                .on(ChildStopped::new(worker, outcome, Instant::now()))
                .unwrap_or_else(|error| panic!("worker stop failed: {error}"))
        )
    }

    fn settle_shutdown(&mut self, shutdown: ShutdownId) -> Turn {
        read_turn!(
            self.pool
                .on(EstablishedShutdownResolved::<SearchWorker>::accepted(
                    shutdown
                ))
                .unwrap_or_else(|error| panic!("worker shutdown settlement failed: {error}"))
        )
    }

    fn submit(&mut self, key: u64, job: u8) -> Customer {
        self.submissions += 1;
        let submitted = read_turn!(
            self.pool
                .receive(
                    CLIENT,
                    KeyedCommand::submit(
                        SubmissionId::new(self.submissions),
                        Account(key),
                        SearchJob(job),
                        Recipient::global(CUSTOMER),
                        Admission::at(Instant::now()),
                    ),
                )
                .unwrap_or_else(|error| panic!("submission failed: {error}"))
        );
        assert_eq!(submitted.assignments.len(), 0);
        only(submitted.outcomes)
    }

    fn queue(&mut self, key: u64, job: u8) -> BindingEvidence<SearchRole> {
        match self.submit(key, job) {
            KeyedOutcome::Accepted { binding, .. } => binding,
            _ => panic!("an open role queues the job"),
        }
    }

    fn rebalance(
        &mut self,
        key: u64,
        expectation: BindingExpectation,
        target: SearchRole,
    ) -> Management {
        only(
            read_turn!(
                self.pool
                    .receive(
                        CLIENT,
                        KeyedCommand::rebalance(
                            BindingRequestId::new(1),
                            Account(key),
                            expectation,
                            target,
                            Recipient::global(MANAGER),
                        ),
                    )
                    .unwrap_or_else(|error| panic!("rebalance failed: {error}"))
            )
            .replies,
        )
    }

    /// Advance the primary worker until `outstanding` is its next report.
    fn start_until(&mut self, creation: Creation, outstanding: Outstanding) -> StartReport {
        if outstanding == Outstanding::Creation {
            return StartReport::Creation(creation);
        }
        let initialization = only(self.create(creation).initializations);
        if outstanding == Outstanding::Initialization {
            return StartReport::Initialization(initialization);
        }
        let initialized =
            self.initialize(initialization, WorkerInitializationOutcome::ReadyForStartup);
        let startup = only(initialized.startups);
        if outstanding == Outstanding::StartupReceipt {
            return StartReport::Startup(startup);
        }
        let started = self.report_startup(startup.started());
        assert_eq!(started.diagnostics, 0);
        StartReport::Startup(startup)
    }

    /// Return the outstanding report and every later one the pool asks for.
    async fn return_report(&mut self, report: StartReport) -> Turn {
        let initialization = match report {
            StartReport::Creation(creation) => only(self.create(creation).initializations),
            StartReport::Initialization(initialization) => initialization,
            StartReport::Startup(startup) => {
                return self.report_startup(startup.start(Instant::now).await);
            }
        };
        self.initialize(initialization, WorkerInitializationOutcome::ReadyForStartup)
    }

    /// Fail the primary worker's start; the pool shuts that worker down.
    fn fail_start(&mut self, creation: Creation, failure: StartFailure) -> Turn {
        let outstanding = match failure {
            StartFailure::Initialization => Outstanding::Initialization,
            StartFailure::StartupReceipt => Outstanding::StartupReceipt,
            StartFailure::Startup => Outstanding::Readiness,
        };
        match self.start_until(creation, outstanding) {
            StartReport::Creation(_) => panic!("a failed start has an installed worker"),
            StartReport::Initialization(initialization) => self.initialize(
                initialization,
                WorkerInitializationOutcome::EffectsRejected(
                    WorkerInitializationFailure::EffectsRejected,
                ),
            ),
            StartReport::Startup(startup) => {
                let refused = match failure {
                    StartFailure::Initialization | StartFailure::StartupReceipt => {
                        startup.start_rejected(StartupRejection::OwnerStopped)
                    }
                    StartFailure::Startup => {
                        let (_, _, grant) = startup.into_parts();
                        grant.resolve(Err(IndexRefusal::Missing), Instant::now())
                    }
                };
                self.report_startup(refused)
            }
        }
    }

    /// Submit one job and bind one key to the primary, and read both answers.
    fn answers(&mut self) -> (RoleAnswer, RoleAnswer) {
        let submission = match self.submit(2, 10) {
            KeyedOutcome::Accepted { .. } => RoleAnswer::Open,
            KeyedOutcome::Rejected { reason, .. } => {
                assert_eq!(reason, KeyedAdmissionRejection::RoleUnavailable);
                RoleAnswer::Unavailable
            }
            _ => panic!("a submission is accepted or rejected"),
        };
        let binding = match self.rebalance(4, BindingExpectation::Absent, SearchRole::Primary) {
            BindingReply::Bound { current, .. } => {
                assert_eq!(current.role(), &SearchRole::Primary);
                RoleAnswer::Open
            }
            BindingReply::Rejected { reason, .. } => {
                assert_eq!(reason, BindingRejection::TargetUnavailable);
                RoleAnswer::Unavailable
            }
            _ => panic!("an absent key is bound or rejected"),
        };
        (submission, binding)
    }

    /// Prove the primary holds no binding for one key it served before.
    ///
    /// The expectation is compared before the target, so a retained binding
    /// would answer `StaleExpectation` instead.
    fn assert_unbound_and_closed(&mut self, key: u64) {
        match self.rebalance(key, BindingExpectation::Absent, SearchRole::Primary) {
            BindingReply::Rejected { reason, .. } => {
                assert_eq!(reason, BindingRejection::TargetUnavailable);
            }
            _ => panic!("a closed role accepts no binding"),
        }
    }

    /// Start the primary's replacement and return its first assignment turn.
    async fn replace(&mut self, preparation: Preparation) -> Turn {
        let (receipt, starting) = preparation.start();
        let started = read_turn!(
            self.pool
                .transition(KeyedEvent::WorkerPreparationStarted(
                    SettledItem::Attempted(ItemSettlement::Accepted(receipt),)
                ))
                .unwrap_or_else(|error| panic!("preparation start failed: {error}"))
        );
        assert_eq!(started.diagnostics, 0);
        let ControlFlow::Break(returned) =
            starting.accept(WorkerSubmission::with_startup(SearchWorker, IndexStartup))
        else {
            panic!("one requested role completes its preparation");
        };
        let admitted = read_turn!(
            self.pool
                .transition(KeyedEvent::WorkerPreparationReturned(returned))
                .unwrap_or_else(|error| panic!("preparation return failed: {error}"))
        );
        let creation = only(admitted.creations);
        let report = self.start_until(creation, Outstanding::Readiness);
        self.return_report(report).await
    }
}

/// Report of the primary worker's start that the runtime still holds.
enum StartReport {
    Creation(Creation),
    Initialization(Initialization),
    Startup(Startup),
}

#[test]
fn a_role_stays_open_while_its_stopped_worker_will_be_replaced() {
    for outstanding in OUTSTANDING {
        for (recovery, outcome) in [
            (permanent(), crashed()),
            (permanent(), exited()),
            (transient(), crashed()),
        ] {
            let (mut desk, creation) = Desk::open(recovery);
            let worker = creation.id();
            let _report = desk.start_until(creation, outstanding);
            desk.queue(5, 11);
            let stopped = desk.stop(worker, outcome);
            assert_eq!(stopped.outcomes.len(), 0);
            assert_eq!(stopped.diagnostics, 0);
            assert_eq!(stopped.preparations.len(), 0);
            let answers = desk.answers();
            assert_eq!(answers, OPEN);
        }
    }
}

#[test]
fn a_role_closes_when_its_stopped_worker_will_not_be_replaced() {
    for outstanding in OUTSTANDING {
        for (recovery, outcome) in [(transient(), exited()), (temporary(), crashed())] {
            let (mut desk, creation) = Desk::open(recovery);
            let worker = creation.id();
            let _report = desk.start_until(creation, outstanding);
            desk.stop(worker, outcome);
            let answers = desk.answers();
            assert_eq!(answers, UNAVAILABLE);
        }
    }
}

#[tokio::test]
async fn a_stop_without_replacement_returns_the_roles_work_before_its_report() {
    for outstanding in OUTSTANDING {
        for (recovery, outcome) in [(transient(), exited()), (temporary(), crashed())] {
            let (mut desk, creation) = Desk::open(recovery);
            let worker = creation.id();
            let report = desk.start_until(creation, outstanding);
            desk.queue(2, 10);
            desk.queue(5, 11);
            let replica = desk.queue(REPLICA_KEY, 20);

            let stopped = desk.stop(worker, outcome);
            let returned = returned_jobs(stopped.outcomes);
            assert_eq!(returned, unavailable(&[10, 11]));
            assert_eq!(stopped.diagnostics, 2);
            desk.assert_unbound_and_closed(2);
            desk.assert_unbound_and_closed(5);
            let kept = desk.rebalance(
                REPLICA_KEY,
                BindingExpectation::Exact(replica.generation().clone()),
                SearchRole::Replica,
            );
            assert!(matches!(
                kept,
                BindingReply::Unchanged { current, .. } if current.generation() == replica.generation()
            ));

            let retired = desk.return_report(report).await;
            assert_eq!(retired.outcomes.len(), 0);
            assert_eq!(retired.diagnostics, 1);
            assert_eq!(retired.preparations.len(), 0);
        }
    }
}

#[tokio::test]
async fn work_accepted_while_a_failed_worker_drains_reaches_its_replacement() {
    for failure in START_FAILURES {
        for (recovery, outcome) in [
            (permanent(), crashed()),
            (permanent(), exited()),
            (transient(), crashed()),
        ] {
            let (mut desk, creation) = Desk::open(recovery);
            let worker = creation.id();
            let earlier = desk.queue(5, 11);
            let replica = desk.queue(REPLICA_KEY, 20);

            let failed = desk.fail_start(creation, failure);
            assert_eq!(failed.outcomes.len(), 0);
            assert_eq!(failed.diagnostics, 1);
            let kept = desk.rebalance(
                5,
                BindingExpectation::Exact(earlier.generation().clone()),
                SearchRole::Primary,
            );
            assert!(matches!(
                kept,
                BindingReply::Unchanged { current, .. } if current.generation() == earlier.generation()
            ));
            let admitted = desk.queue(2, 10);
            assert_eq!(admitted.role(), &SearchRole::Primary);
            let moved = desk.rebalance(
                REPLICA_KEY,
                BindingExpectation::Exact(replica.generation().clone()),
                SearchRole::Primary,
            );
            let BindingReply::Rebalanced { prior, current, .. } = moved else {
                panic!("a recovering role takes a binding from another role");
            };
            assert_eq!(prior.generation(), replica.generation());
            assert_eq!(current.role(), &SearchRole::Primary);
            let KeyedOutcome::Rejected { reason, .. } = desk.submit(2, 12) else {
                panic!("the draining role keeps its backlog capacity");
            };
            assert_eq!(reason, KeyedAdmissionRejection::RoleBacklogFull);

            let stopped = desk.stop(worker, outcome);
            assert_eq!(stopped.outcomes.len(), 0);
            assert_eq!(stopped.preparations.len(), 0);
            let recovering = desk.settle_shutdown(only(failed.shutdowns));
            assert_eq!(recovering.outcomes.len(), 0);
            assert_eq!(recovering.diagnostics, 0);
            let ready = desk.replace(only(recovering.preparations)).await;
            let (_, delivery) = accepted_assignment(only(ready.assignments));
            assert_eq!(delivery.message.payload(), &SearchJob(11));
        }
    }
}

#[test]
fn a_failed_start_without_recovery_returns_the_roles_work_at_once() {
    for failure in START_FAILURES {
        let (mut desk, creation) = Desk::open(temporary());
        let worker = creation.id();
        desk.queue(2, 10);
        desk.queue(5, 11);

        let failed = desk.fail_start(creation, failure);
        let returned = returned_jobs(failed.outcomes);
        assert_eq!(returned, unavailable(&[10, 11]));
        assert_eq!(failed.diagnostics, 3);
        desk.assert_unbound_and_closed(5);
        let answers = desk.answers();
        assert_eq!(answers, UNAVAILABLE);

        let settled = desk.settle_shutdown(only(failed.shutdowns));
        assert_eq!(settled.outcomes.len(), 0);
        assert_eq!(settled.diagnostics, 0);
        let answers = desk.answers();
        assert_eq!(answers, UNAVAILABLE);
        let retired = desk.stop(worker, exited());
        assert_eq!(retired.outcomes.len(), 0);
        assert_eq!(retired.diagnostics, 0);
        assert_eq!(retired.preparations.len(), 0);
    }
}

/// Transient recovery replaces a crashed worker but not one that exits. The
/// role of a failed start therefore closes when the exit is reported.
#[test]
fn a_failed_worker_that_exits_normally_closes_its_transient_role() {
    for failure in START_FAILURES {
        let (mut desk, creation) = Desk::open(transient());
        let worker = creation.id();
        let failed = desk.fail_start(creation, failure);
        let answers = desk.answers();
        assert_eq!(answers, OPEN);

        let stopped = desk.stop(worker, exited());
        let returned = returned_jobs(stopped.outcomes);
        assert_eq!(returned, unavailable(&[10]));
        assert_eq!(stopped.diagnostics, 2);
        desk.assert_unbound_and_closed(2);
        let answers = desk.answers();
        assert_eq!(answers, UNAVAILABLE);

        let retired = desk.settle_shutdown(only(failed.shutdowns));
        assert_eq!(retired.outcomes.len(), 0);
        assert_eq!(retired.diagnostics, 0);
        assert_eq!(retired.preparations.len(), 0);
    }
}

/// A ready worker that refuses a delivery is not an unready worker. Its role
/// takes no new work until the drain ends, even when it will recover.
#[tokio::test]
async fn a_role_stays_closed_while_a_ready_worker_drains() {
    let (mut desk, creation) = Desk::open(permanent());
    let worker = creation.id();
    let kept = desk.queue(5, 11);
    let report = desk.start_until(creation, Outstanding::Readiness);
    let ready = desk.return_report(report).await;

    let mut host = AssignmentDeliveryHost::<SearchWorker>::rejecting();
    let mut progress = Some(InterpretationProgress::Original(only(ready.assignments)));
    Job::settle::<_, (), Here>(&mut progress, &mut host).await;
    let Some(InterpretationProgress::Completed(settlement)) = progress else {
        panic!("the closed worker returns its assignment");
    };
    let refused = read_turn!(
        desk.pool
            .transition(KeyedEvent::AssignmentSettled(SettledItem::Attempted(
                settlement.into_settlement(),
            )))
            .unwrap_or_else(|error| panic!("refused delivery failed: {error}"))
    );
    assert_eq!(refused.outcomes.len(), 0);
    let answers = desk.answers();
    assert_eq!(answers, UNAVAILABLE);

    let stopped = desk.stop(worker, exited());
    assert_eq!(stopped.outcomes.len(), 0);
    assert_eq!(stopped.diagnostics, 0);
    let answers = desk.answers();
    assert_eq!(answers, UNAVAILABLE);
    let recovering = desk.settle_shutdown(only(refused.shutdowns));
    assert_eq!(recovering.preparations.len(), 1);
    let unchanged = desk.rebalance(
        5,
        BindingExpectation::Exact(kept.generation().clone()),
        SearchRole::Primary,
    );
    assert!(matches!(
        unchanged,
        BindingReply::Unchanged { current, .. } if current.generation() == kept.generation()
    ));
}
