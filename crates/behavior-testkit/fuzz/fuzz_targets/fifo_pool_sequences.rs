#![no_main]
//! Arbitrary direct-worker assignment, rejection, cancellation, exit, and shutdown order.

#[path = "installed_control.rs"]
mod installed_control;

use core::future::Future;
use core::task::{Context, Poll, Waker};
use std::collections::{HashSet, VecDeque};
use std::convert::Infallible;
use std::time::Instant;

use behavior_actors::composition::replies::MixedReplies;
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::queue;
use behavior_actors::pool::queue::{
    AssignedReturnReason, FifoCancelReply, FifoCommand, FifoEvent, FifoOutcome, FifoOutcomeKind,
    FifoPool, QueuedReturnReason,
};
use behavior_actors::pool::{
    Admission, AssignWorker, Assignment, AssignmentReceipt, BacklogCapacity, Completion, JobId,
    PoolFailureReaction, PoolRecovery, RetryOnInterruption, SubmissionId,
};
use behavior_actors::worker::{
    ImmediateStartup, OrderedRoles, StartupLimit, WorkerInitializationOutcome, WorkerSubmission,
};
use behavior_actors::{
    Activate as _, Active, ChildStopped, EstablishedShutdownResolved, Exit, ReplyDelivery,
    ShutdownId, ShutdownRejection, StopOnShutdown,
};
use behavior_core::{
    ActionItemResult, Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase,
    ChildCreationOutcome, ChildHead, ChildReport, CreateChild, CreationId, CreationSequence,
    CreationSettlement, CreationsSettled, EndpointAddress, InterpreterRequests, ItemSettlement,
    MessageProtocol, Never, NoBirths, Protocol, Recipient, ReportToParent, SettledItem, Step, User,
};
use libfuzzer_sys::fuzz_target;

use assignment_delivery::{accept_assignment, reject_assignment};

#[path = "assignment_delivery.rs"]
mod assignment_delivery;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct RuntimeAddress(u64);

impl Address for RuntimeAddress {
    type Nonce = u64;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct WorkerEndpoint;

impl EndpointAddress for RuntimeAddress {
    type Established<P>
        = WorkerEndpoint
    where
        P: Protocol<Addr = Self>;

    type Installed<B>
        =
        installed_control::InstalledControl<B, <Self as EndpointAddress>::Established<B::Protocol>>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(
        installed: &Self::Installed<B>,
    ) -> <Self as EndpointAddress>::Established<B::Protocol>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>,
    {
        *installed.endpoint()
    }

    fn address<P>(_: &WorkerEndpoint) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        // Every endpoint of this fixture belongs to one actor.
        RuntimeAddress(0)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Role {
    Search,
}

#[derive(Debug, Eq, PartialEq)]
struct SearchWorker;

type SearchPool = Active<
    FifoPool<
        Role,
        SearchWorker,
        ImmediateStartup,
        Never,
        Infallible,
        u8,
        u16,
        MixedReplies,
        RetryOnInterruption,
    >,
>;

impl Protocol for SearchWorker {
    type Addr = RuntimeAddress;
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
    type Event = User<RuntimeAddress, Assignment<u8>>;
    type Sends = InterpreterRequests<ReportToParent<Completion<u16>>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, assignment: Self::Event) -> BehaviorActed<Self> {
        let result = u16::from(*assignment.message.payload()) + 100;
        Ok(Actions::cont().with_send(assignment.message.complete(result)))
    }
}

fn prepare_worker(_: &Role) -> Result<WorkerSubmission<SearchWorker, ImmediateStartup>, Never> {
    Ok(WorkerSubmission::immediate(SearchWorker))
}

fn created_worker(
    creation: CreateChild<RuntimeAddress, StopOnShutdown<SearchWorker>>,
) -> CreationsSettled<RuntimeAddress, StopOnShutdown<SearchWorker>> {
    let (worker, _, kind) = creation.into_parts();
    CreationsSettled::new(CreationSettlement::Settled(
        [SettledItem::Attempted(ItemSettlement::Accepted(
            ChildCreationOutcome::<StopOnShutdown<SearchWorker>, ChildHead>::Established(
                behavior_core::CommittedChild::new(
                    worker,
                    kind,
                    behavior_core::EstablishedActor::issued(
                        installed_control::InstalledControl::new(WorkerEndpoint),
                    ),
                ),
            ),
        ))]
        .into_iter()
        .collect(),
    ))
}

fn ready_pool() -> (SearchPool, CreationId) {
    let pool = queue::new(
        prepare_worker,
        OrderedRoles::new(Role::Search, core::iter::empty()).expect("one role is a valid roster"),
        queue::Config {
            startup: StartupLimit::new(1).expect("one startup is valid"),
            recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(1),
            dwell: None,
            interruption: RetryOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs a pool"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|_| panic!("FIFO initialization is pure"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .expect("initialization creates one worker");
    let committed = pool
        .on(created_worker(creation))
        .unwrap_or_else(|_| panic!("worker creation commits"));
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .expect("created worker awaits initialization");
    let worker = initialization.worker().creation();
    let initialized_worker = pool
        .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|_| panic!("worker initialization commits"));
    let startup = initialized_worker
        .sends
        .worker_startups
        .into_requests()
        .pop()
        .expect("initialized worker begins startup");
    let started = pool
        .on(startup.started())
        .unwrap_or_else(|_| panic!("worker startup starts"));
    assert!(started.sends.worker_assignments.is_empty());
    let mut future = core::pin::pin!(startup.start(Instant::now));
    let mut context = Context::from_waker(Waker::noop());
    let ready = match future.as_mut().poll(&mut context) {
        Poll::Ready(ready) => ready,
        Poll::Pending => panic!("immediate startup cannot remain pending"),
    };
    let activated = pool
        .on(ready)
        .unwrap_or_else(|_| panic!("worker startup commits"));
    assert!(activated.sends.worker_assignments.is_empty());
    (pool, worker)
}

struct AcceptedWork {
    job: JobId,
    assignment: Option<AssignWorker<SearchWorker, u8>>,
}

fn submit_work(pool: &mut SearchPool, submission: u64, payload: u8) -> AcceptedWork {
    let customer = Recipient::<MessageProtocol<RuntimeAddress, FifoOutcome<Role, u8, u16>>>::global(
        RuntimeAddress(88),
    );
    let acted = pool
        .receive(
            RuntimeAddress(7),
            FifoCommand::submit(
                SubmissionId::new(submission),
                payload,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|_| panic!("ready worker accepts one job"));
    assert_eq!(acted.sends.customer_outcomes.as_slice().len(), 1);
    let outcome = match acted
        .sends
        .customer_outcomes
        .into_deliveries()
        .pop()
        .expect("accepted work emits one admission outcome")
    {
        ReplyDelivery::Logical(delivery) => delivery.message,
        ReplyDelivery::Established(_) => panic!("logical customer route remains logical"),
    };
    let (_, job) = outcome
        .into_accepted()
        .unwrap_or_else(|_| panic!("ready admission is accepted"));
    let mut assignments = acted.sends.worker_assignments.into_items();
    let assignment = assignments.pop();
    assert!(assignments.is_empty());
    AcceptedWork { job, assignment }
}

enum DeliveryCustody {
    Emitted(AssignWorker<SearchWorker, u8>),
    Delivered(Assignment<u8>),
    CompletionBeforeDelivery { receipt: AssignmentReceipt },
    Settled,
}

#[derive(Clone, Copy)]
enum FuzzInput {
    AcceptDelivery,
    Complete,
    RejectDelivery,
    ForeignReceipt,
    ForeignCompletion,
    WorkerStopped,
    ForeignWorkerStopped,
    Shutdown,
    ShutdownAccepted,
    ShutdownRejected,
    ReplayShutdown,
    CancelFirstJob,
    CancelSecondJob,
    CancelForeignJob,
}

impl FuzzInput {
    const fn from_byte(byte: u8) -> Self {
        match byte % 14 {
            0 => Self::AcceptDelivery,
            1 => Self::Complete,
            2 => Self::RejectDelivery,
            3 => Self::ForeignReceipt,
            4 => Self::ForeignCompletion,
            5 => Self::WorkerStopped,
            6 => Self::ForeignWorkerStopped,
            7 => Self::Shutdown,
            8 => Self::ShutdownAccepted,
            9 => Self::ShutdownRejected,
            10 => Self::ReplayShutdown,
            11 => Self::CancelFirstJob,
            12 => Self::CancelSecondJob,
            _ => Self::CancelForeignJob,
        }
    }
}

#[derive(Clone, Copy)]
enum CustomerEmission {
    MustWait,
    MayFinish,
}

#[derive(Clone, Copy)]
enum PoolProgress {
    WorkerPresent,
    WorkerStopped,
    PoolStopped,
}

struct Scenario {
    pool: SearchPool,
    worker: CreationId,
    foreign_worker: CreationId,
    first_job: JobId,
    second_job: JobId,
    foreign_job: JobId,
    delivery: DeliveryCustody,
    foreign_receipts: VecDeque<AssignmentReceipt>,
    foreign_completion: Option<Completion<u16>>,
    pending_shutdowns: VecDeque<ShutdownId>,
    stale_shutdowns: VecDeque<ShutdownId>,
    terminal_jobs: HashSet<JobId>,
    progress: PoolProgress,
}

impl Scenario {
    fn apply(self, input: FuzzInput) -> Self {
        let Self {
            mut pool,
            worker,
            foreign_worker,
            first_job,
            second_job,
            foreign_job,
            delivery,
            mut foreign_receipts,
            mut foreign_completion,
            mut pending_shutdowns,
            mut stale_shutdowns,
            mut terminal_jobs,
            progress,
        } = self;
        let cancel_target = match (progress, input) {
            (PoolProgress::PoolStopped, _) => None,
            (_, FuzzInput::CancelFirstJob) => Some(&first_job),
            (_, FuzzInput::CancelSecondJob) => Some(&second_job),
            (_, FuzzInput::CancelForeignJob) => Some(&foreign_job),
            _ => None,
        };
        let (delivery, selected) = match (delivery, input) {
            (DeliveryCustody::Emitted(action), FuzzInput::AcceptDelivery) => {
                let (receipt, delivery) = accept_assignment(action);
                let assignment = delivery.message;
                let accepted: ActionItemResult<AssignWorker<SearchWorker, u8>> =
                    SettledItem::Attempted(ItemSettlement::Accepted(receipt));
                let expected = match progress {
                    PoolProgress::WorkerPresent => CustomerEmission::MustWait,
                    PoolProgress::WorkerStopped | PoolProgress::PoolStopped => {
                        CustomerEmission::MayFinish
                    }
                };
                (
                    DeliveryCustody::Delivered(assignment),
                    Some((
                        expected,
                        pool.transition(FifoEvent::AssignmentSettled(accepted)),
                    )),
                )
            }
            (DeliveryCustody::Emitted(action), FuzzInput::Complete) => {
                let (receipt, delivery) = accept_assignment(action);
                let assignment = delivery.message;
                let result = u16::from(*assignment.payload()) + 100;
                (
                    DeliveryCustody::CompletionBeforeDelivery { receipt },
                    Some((
                        CustomerEmission::MustWait,
                        pool.on(ChildReport::new(
                            worker,
                            assignment.complete(result).into_inner(),
                            Instant::now(),
                        )),
                    )),
                )
            }
            (DeliveryCustody::Emitted(action), FuzzInput::RejectDelivery) => {
                let rejected: ActionItemResult<AssignWorker<SearchWorker, u8>> =
                    SettledItem::Attempted(reject_assignment(action));
                let expected = match progress {
                    PoolProgress::WorkerPresent => CustomerEmission::MustWait,
                    PoolProgress::WorkerStopped | PoolProgress::PoolStopped => {
                        CustomerEmission::MayFinish
                    }
                };
                (
                    DeliveryCustody::Settled,
                    Some((
                        expected,
                        pool.transition(FifoEvent::AssignmentSettled(rejected)),
                    )),
                )
            }
            (DeliveryCustody::Delivered(assignment), FuzzInput::Complete) => {
                let result = u16::from(*assignment.payload()) + 100;
                (
                    DeliveryCustody::Settled,
                    Some((
                        CustomerEmission::MayFinish,
                        pool.on(ChildReport::new(
                            worker,
                            assignment.complete(result).into_inner(),
                            Instant::now(),
                        )),
                    )),
                )
            }
            (DeliveryCustody::CompletionBeforeDelivery { receipt }, FuzzInput::AcceptDelivery) => {
                let accepted: ActionItemResult<AssignWorker<SearchWorker, u8>> =
                    SettledItem::Attempted(ItemSettlement::Accepted(receipt));
                (
                    DeliveryCustody::Settled,
                    Some((
                        CustomerEmission::MayFinish,
                        pool.transition(FifoEvent::AssignmentSettled(accepted)),
                    )),
                )
            }
            (delivery, FuzzInput::ForeignReceipt) => match foreign_receipts.pop_front() {
                Some(receipt) => {
                    let accepted: ActionItemResult<AssignWorker<SearchWorker, u8>> =
                        SettledItem::Attempted(ItemSettlement::Accepted(receipt));
                    (
                        delivery,
                        Some((
                            CustomerEmission::MustWait,
                            pool.transition(FifoEvent::AssignmentSettled(accepted)),
                        )),
                    )
                }
                None => (delivery, None),
            },
            (delivery, FuzzInput::ForeignCompletion) => match foreign_completion.take() {
                Some(completion) => (
                    delivery,
                    Some((
                        CustomerEmission::MustWait,
                        pool.on(ChildReport::new(worker, completion, Instant::now())),
                    )),
                ),
                None => (delivery, None),
            },
            (delivery, FuzzInput::WorkerStopped) => (
                delivery,
                Some((
                    CustomerEmission::MayFinish,
                    pool.on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now())),
                )),
            ),
            (delivery, FuzzInput::ForeignWorkerStopped) => (
                delivery,
                Some((
                    CustomerEmission::MustWait,
                    pool.on(ChildStopped::new(
                        foreign_worker,
                        Ok(Exit::Normal),
                        Instant::now(),
                    )),
                )),
            ),
            (delivery, FuzzInput::Shutdown) => (
                delivery,
                Some((
                    CustomerEmission::MayFinish,
                    pool.receive(RuntimeAddress(7), FifoCommand::shutdown()),
                )),
            ),
            (delivery, FuzzInput::ShutdownAccepted) => match pending_shutdowns.pop_front() {
                Some(shutdown) => {
                    stale_shutdowns.push_back(shutdown);
                    (
                        delivery,
                        Some((
                            CustomerEmission::MayFinish,
                            pool.on(EstablishedShutdownResolved::<SearchWorker>::accepted(
                                shutdown,
                            )),
                        )),
                    )
                }
                None => (delivery, None),
            },
            (delivery, FuzzInput::ShutdownRejected) => match pending_shutdowns.pop_front() {
                Some(shutdown) => {
                    stale_shutdowns.push_back(shutdown);
                    (
                        delivery,
                        Some((
                            CustomerEmission::MayFinish,
                            pool.on(EstablishedShutdownResolved::<SearchWorker>::rejected(
                                shutdown,
                                ShutdownRejection::AlreadyStopping,
                            )),
                        )),
                    )
                }
                None => (delivery, None),
            },
            (delivery, FuzzInput::ReplayShutdown) => match stale_shutdowns.pop_front() {
                Some(shutdown) => (
                    delivery,
                    Some((
                        CustomerEmission::MustWait,
                        pool.on(EstablishedShutdownResolved::<SearchWorker>::accepted(
                            shutdown,
                        )),
                    )),
                ),
                None => (delivery, None),
            },
            (delivery, _) if let Some(target) = cancel_target => (
                delivery,
                Some((
                    CustomerEmission::MayFinish,
                    pool.receive(
                        RuntimeAddress(7),
                        FifoCommand::cancel(target.clone(), Recipient::global(RuntimeAddress(89))),
                    ),
                )),
            ),
            (delivery, _) => (delivery, None),
        };
        let Some((expected, acted)) = selected else {
            return Self {
                pool,
                worker,
                foreign_worker,
                first_job,
                second_job,
                foreign_job,
                delivery,
                foreign_receipts,
                foreign_completion,
                pending_shutdowns,
                stale_shutdowns,
                terminal_jobs,
                progress,
            };
        };
        let acted = acted.unwrap_or_else(|_| panic!("every selected FIFO input is total"));
        assert!(acted.creates.is_empty());
        assert!(acted.sends.worker_observations.is_empty());
        assert!(acted.sends.worker_initializations.is_empty());
        assert!(acted.sends.worker_startups.is_empty());
        assert!(acted.sends.worker_preparations.is_empty());
        assert!(acted.sends.restart_schedules.is_empty());
        assert!(acted.sends.diagnostics.len() <= 1);

        let replies = acted.sends.cancel_replies.into_deliveries();
        let cancelled = match (cancel_target, replies.as_slice()) {
            (None, []) => None,
            (Some(target), [ReplyDelivery::Logical(delivery)]) => {
                assert_eq!(delivery.to.address(), RuntimeAddress(89));
                match &delivery.message {
                    FifoCancelReply::Removed { job: removed } => {
                        assert_eq!(removed, target);
                        assert_eq!(removed, &second_job);
                        Some(removed)
                    }
                    FifoCancelReply::AlreadyAssigned { job } | FifoCancelReply::Stale { job } => {
                        assert_eq!(job, target);
                        assert_ne!(job, &foreign_job);
                        None
                    }
                    FifoCancelReply::Unknown { job } => {
                        assert_eq!(job, target);
                        assert_eq!(job, &foreign_job);
                        None
                    }
                    FifoCancelReply::ShuttingDown { job } => {
                        assert_eq!(job, target);
                        None
                    }
                }
            }
            _ => panic!("each cancel emits exactly one logical reply"),
        };
        let outcomes = acted.sends.customer_outcomes.into_deliveries();
        match (cancel_target, cancelled, expected) {
            (_, Some(_), _) => assert_eq!(outcomes.len(), 1),
            (Some(_), None, _) | (None, None, CustomerEmission::MustWait) => {
                assert!(outcomes.is_empty());
            }
            (None, None, CustomerEmission::MayFinish) => assert!(outcomes.len() <= 2),
        }
        for outcome in outcomes {
            let outcome = match outcome {
                ReplyDelivery::Logical(delivery) => {
                    assert_eq!(delivery.to.address(), RuntimeAddress(88));
                    delivery.message
                }
                ReplyDelivery::Established(_) => panic!("logical customer route changed"),
            };
            let terminal = match outcome.kind() {
                FifoOutcomeKind::Completed => {
                    let (completed, result) = outcome
                        .into_completed()
                        .unwrap_or_else(|_| panic!("completion retains its result"));
                    assert!(cancelled.is_none());
                    let payload = if completed == first_job { 37 } else { 38 };
                    assert_eq!(result, payload + 100);
                    completed
                }
                FifoOutcomeKind::ReturnedQueued => {
                    let (returned, payload, reason) = outcome
                        .into_returned_queued()
                        .unwrap_or_else(|_| panic!("queued return retains its payload"));
                    assert_eq!(payload, if returned == first_job { 37 } else { 38 });
                    match cancelled {
                        Some(cancelled) => {
                            assert_eq!(&returned, cancelled);
                            assert_eq!(reason, QueuedReturnReason::Cancelled);
                        }
                        None => assert!(matches!(
                            reason,
                            QueuedReturnReason::NoRecoverableWorkers
                                | QueuedReturnReason::PoolShutdown
                        )),
                    }
                    returned
                }
                FifoOutcomeKind::ReturnedAssigned => {
                    let (returned, payload, reason) = outcome
                        .into_returned_assigned()
                        .unwrap_or_else(|_| panic!("assigned return retains its payload"));
                    assert!(cancelled.is_none());
                    assert_eq!(payload, if returned == first_job { 37 } else { 38 });
                    assert!(matches!(
                        reason,
                        AssignedReturnReason::WorkerStopped | AssignedReturnReason::PoolShutdown
                    ));
                    returned
                }
                FifoOutcomeKind::AssignedFailed => {
                    panic!("a pool that retries interrupted jobs retains their payload")
                }
                FifoOutcomeKind::Accepted | FifoOutcomeKind::Rejected => {
                    panic!("no later admission command was sent")
                }
            };
            assert!(terminal == first_job || terminal == second_job);
            let newly_terminal = terminal_jobs.insert(terminal);
            assert!(newly_terminal);
        }
        for shutdown in acted.sends.worker_shutdowns.into_requests() {
            pending_shutdowns.push_back(shutdown.id);
        }
        let mut assignments = acted.sends.worker_assignments.into_items();
        let delivery = match assignments.pop() {
            Some(assignment) => {
                assert!(assignments.is_empty());
                assert!(matches!(delivery, DeliveryCustody::Settled));
                assert!(terminal_jobs.contains(&first_job));
                assert!(!terminal_jobs.contains(&second_job));
                DeliveryCustody::Emitted(assignment)
            }
            None => delivery,
        };
        let progress = match (progress, input, acted.become_) {
            (_, _, Step::Stop(_)) => PoolProgress::PoolStopped,
            (PoolProgress::WorkerPresent, FuzzInput::WorkerStopped, Step::Continue) => {
                PoolProgress::WorkerStopped
            }
            (PoolProgress::WorkerPresent, _, Step::Continue) => PoolProgress::WorkerPresent,
            (PoolProgress::WorkerStopped, _, Step::Continue) => PoolProgress::WorkerStopped,
            (PoolProgress::PoolStopped, _, Step::Continue) => panic!("stopped FIFO pool reopened"),
        };
        Self {
            pool,
            worker,
            foreign_worker,
            first_job,
            second_job,
            foreign_job,
            delivery,
            foreign_receipts,
            foreign_completion,
            pending_shutdowns,
            stale_shutdowns,
            terminal_jobs,
            progress,
        }
    }
}

fn exercise(bytes: &[u8]) {
    let (mut pool, worker) = ready_pool();
    let accepted = submit_work(&mut pool, 41, 37);
    let waiting = submit_work(&mut pool, 42, 38);
    assert!(waiting.assignment.is_none());
    let (mut foreign_pool, _) = ready_pool();
    let foreign = submit_work(&mut foreign_pool, 41, 37);
    assert_eq!(foreign.job.get(), accepted.job.get());
    assert_ne!(foreign.job, accepted.job);
    let (foreign_receipt, foreign_delivery) = accept_assignment(
        foreign
            .assignment
            .expect("foreign worker receives its assignment"),
    );
    let foreign_receipts = VecDeque::from([foreign_receipt]);
    let foreign_completion = Some(foreign_delivery.message.complete(999).into_inner());
    let mut sequence = CreationSequence::new();
    let _occupied = sequence.issue().expect("one creation ID exists");
    let foreign_worker = sequence.issue().expect("a second creation ID exists");
    assert_ne!(foreign_worker, worker);
    let mut scenario = Scenario {
        pool,
        worker,
        foreign_worker,
        first_job: accepted.job,
        second_job: waiting.job,
        foreign_job: foreign.job,
        delivery: DeliveryCustody::Emitted(
            accepted
                .assignment
                .expect("ready worker receives its assignment"),
        ),
        foreign_receipts,
        foreign_completion,
        pending_shutdowns: VecDeque::new(),
        stale_shutdowns: VecDeque::new(),
        terminal_jobs: HashSet::new(),
        progress: PoolProgress::WorkerPresent,
    };
    for byte in bytes.iter().copied().take(256) {
        scenario = scenario.apply(FuzzInput::from_byte(byte));
    }
}

fuzz_target!(|bytes: &[u8]| {
    exercise(bytes);
});
