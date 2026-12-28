#![no_main]
//! Arbitrary keyed assignment delivery, completion, retirement, and shutdown order.

#[path = "installed_control.rs"]
mod installed_control;

use behavior_actors::pool::router;
use core::future::Future;
use core::task::{Context, Poll, Waker};
use std::collections::{BTreeSet, VecDeque};
use std::convert::Infallible;
use std::time::Instant;

use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::router::{
    BindingCapacity, BindingEvidence, BindingGeneration, KeyedAssignedReturnReason, KeyedCommand,
    KeyedEvent, KeyedOutcome, KeyedPool, KeyedQueuedReturnReason,
};
use behavior_actors::pool::{
    Admission, AssignWorker, Assignment, AssignmentReceipt, BacklogCapacity, Completion,
    CustomerDelivery, FailOnInterruption, PoolFailureReaction, PoolRecovery, SubmissionId,
};
use behavior_actors::worker::{
    ImmediateStartup, OrderedRoles, StartupLimit, WorkerInitializationOutcome, WorkerSubmission,
};
use behavior_actors::{
    Activate as _, Active, ChildStopped, Crash, EstablishedShutdownResolved, ShutdownId,
    ShutdownRejection, StopOnShutdown,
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
        installed.endpoint().clone()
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

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct Account(u8);

#[derive(Debug, Eq, PartialEq)]
struct SearchWorker;

type SearchPool = Active<
    KeyedPool<
        Role,
        SearchWorker,
        ImmediateStartup,
        Never,
        fn(&Account) -> Role,
        Infallible,
        Account,
        u8,
        u16,
        FailOnInterruption,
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

fn selected_role(_: &Account) -> Role {
    Role::Search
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
    let pool = router::new(
        prepare_worker,
        OrderedRoles::new(Role::Search, core::iter::empty()).expect("one role is a valid roster"),
        selected_role as fn(&Account) -> Role,
        router::Config {
            startup: StartupLimit::new(1).expect("one startup is valid"),
            recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            bindings: BindingCapacity::new(1).expect("one binding is valid"),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs a pool"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|_| panic!("keyed initialization is pure"));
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
    job: u64,
    binding: BindingEvidence<Role>,
    assignment: AssignWorker<SearchWorker, u8>,
}

fn submit_work(pool: &mut SearchPool) -> AcceptedWork {
    let customer =
        Recipient::<MessageProtocol<RuntimeAddress, KeyedOutcome<Account, Role, u8, u16>>>::global(
            RuntimeAddress(88),
        );
    let acted = pool
        .receive(
            RuntimeAddress(7),
            KeyedCommand::submit(
                SubmissionId::new(41),
                Account(2),
                37,
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|_| panic!("ready worker accepts one keyed job"));
    let accepted = acted
        .sends
        .customer_outcomes
        .into_requests()
        .pop()
        .expect("accepted work emits one admission outcome");
    let (job, binding) = match accepted {
        CustomerDelivery::Logical { delivery } => match delivery.message {
            KeyedOutcome::Accepted {
                submission,
                job,
                binding,
            } => {
                assert_eq!(submission, SubmissionId::new(41));
                assert_eq!(binding.role(), &Role::Search);
                (job.get(), binding)
            }
            _ => panic!("ready admission is accepted"),
        },
        CustomerDelivery::Established { .. }
        | CustomerDelivery::RejectedLogical { .. }
        | CustomerDelivery::RejectedEstablished { .. } => panic!("logical route changed"),
    };
    let assignment = acted
        .sends
        .worker_assignments
        .into_items()
        .pop()
        .expect("ready worker receives the accepted job");
    AcceptedWork {
        job,
        binding,
        assignment,
    }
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
}

impl FuzzInput {
    const fn from_byte(byte: u8) -> Self {
        match byte % 11 {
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
            _ => Self::ReplayShutdown,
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
    job: u64,
    generation: BindingGeneration,
    delivery: DeliveryCustody,
    foreign_receipts: VecDeque<AssignmentReceipt>,
    foreign_completion: Option<Completion<u16>>,
    pending_shutdowns: VecDeque<ShutdownId>,
    stale_shutdowns: VecDeque<ShutdownId>,
    terminal_jobs: BTreeSet<u64>,
    progress: PoolProgress,
}

impl Scenario {
    fn apply(self, input: FuzzInput) -> Self {
        if let PoolProgress::PoolStopped = self.progress {
            return self;
        }
        let Self {
            mut pool,
            worker,
            foreign_worker,
            job,
            generation,
            delivery,
            mut foreign_receipts,
            mut foreign_completion,
            mut pending_shutdowns,
            mut stale_shutdowns,
            mut terminal_jobs,
            progress,
        } = self;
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
                        pool.transition(KeyedEvent::AssignmentSettled(accepted)),
                    )),
                )
            }
            (DeliveryCustody::Emitted(action), FuzzInput::Complete) => {
                let (receipt, delivery) = accept_assignment(action);
                let assignment = delivery.message;
                (
                    DeliveryCustody::CompletionBeforeDelivery { receipt },
                    Some((
                        CustomerEmission::MustWait,
                        pool.on(ChildReport::new(
                            worker,
                            assignment.complete(137).into_inner(),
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
                        pool.transition(KeyedEvent::AssignmentSettled(rejected)),
                    )),
                )
            }
            (DeliveryCustody::Delivered(assignment), FuzzInput::Complete) => (
                DeliveryCustody::Settled,
                Some((
                    CustomerEmission::MayFinish,
                    pool.on(ChildReport::new(
                        worker,
                        assignment.complete(137).into_inner(),
                        Instant::now(),
                    )),
                )),
            ),
            (DeliveryCustody::CompletionBeforeDelivery { receipt }, FuzzInput::AcceptDelivery) => {
                let accepted: ActionItemResult<AssignWorker<SearchWorker, u8>> =
                    SettledItem::Attempted(ItemSettlement::Accepted(receipt));
                (
                    DeliveryCustody::Settled,
                    Some((
                        CustomerEmission::MayFinish,
                        pool.transition(KeyedEvent::AssignmentSettled(accepted)),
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
                            pool.transition(KeyedEvent::AssignmentSettled(accepted)),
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
                    pool.on(ChildStopped::new(
                        worker,
                        Err(Crash::Failed),
                        Instant::now(),
                    )),
                )),
            ),
            (delivery, FuzzInput::ForeignWorkerStopped) => (
                delivery,
                Some((
                    CustomerEmission::MustWait,
                    pool.on(ChildStopped::new(
                        foreign_worker,
                        Err(Crash::Failed),
                        Instant::now(),
                    )),
                )),
            ),
            (delivery, FuzzInput::Shutdown) => (
                delivery,
                Some((
                    CustomerEmission::MayFinish,
                    pool.receive(RuntimeAddress(7), KeyedCommand::shutdown()),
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
            (delivery, _) => (delivery, None),
        };
        let Some((expected, acted)) = selected else {
            return Self {
                pool,
                worker,
                foreign_worker,
                job,
                generation,
                delivery,
                foreign_receipts,
                foreign_completion,
                pending_shutdowns,
                stale_shutdowns,
                terminal_jobs,
                progress,
            };
        };
        let acted = acted.unwrap_or_else(|_| panic!("every selected keyed input is total"));
        assert!(acted.creates.is_empty());
        assert!(acted.sends.worker_observations.is_empty());
        assert!(acted.sends.worker_initializations.is_empty());
        assert!(acted.sends.worker_startups.is_empty());
        assert!(acted.sends.binding_replies.as_slice().is_empty());
        assert!(acted.sends.worker_assignments.is_empty());
        assert!(acted.sends.worker_preparations.is_empty());
        assert!(acted.sends.restart_schedules.is_empty());
        assert!(acted.sends.diagnostics.len() <= 2);

        let outcomes = acted.sends.customer_outcomes.into_requests();
        match expected {
            CustomerEmission::MustWait => assert!(outcomes.is_empty()),
            CustomerEmission::MayFinish => assert!(outcomes.len() <= 1),
        }
        for outcome in outcomes {
            let outcome = match outcome {
                CustomerDelivery::Logical { delivery } => {
                    assert_eq!(delivery.to.address(), RuntimeAddress(88));
                    delivery.message
                }
                CustomerDelivery::Established { .. }
                | CustomerDelivery::RejectedLogical { .. }
                | CustomerDelivery::RejectedEstablished { .. } => panic!("logical route changed"),
            };
            let terminal = match outcome {
                KeyedOutcome::Completed {
                    job,
                    binding,
                    worker_result,
                } => {
                    assert_eq!(worker_result, 137);
                    assert_eq!(binding.role(), &Role::Search);
                    assert_eq!(binding.generation(), &generation);
                    job.get()
                }
                KeyedOutcome::ReturnedQueued {
                    job,
                    binding,
                    payload,
                    reason,
                } => {
                    assert_eq!(payload, 37);
                    assert_eq!(binding.role(), &Role::Search);
                    assert_eq!(binding.generation(), &generation);
                    assert!(matches!(
                        reason,
                        KeyedQueuedReturnReason::PoolShutdown
                            | KeyedQueuedReturnReason::RolePermanentlyUnavailable
                            | KeyedQueuedReturnReason::NoRecoverableWorkers
                            | KeyedQueuedReturnReason::AssignmentCorrelationExhausted
                    ));
                    job.get()
                }
                KeyedOutcome::AssignedFailed {
                    job,
                    binding,
                    reason,
                } => {
                    assert_eq!(binding.role(), &Role::Search);
                    assert_eq!(binding.generation(), &generation);
                    assert!(matches!(
                        reason,
                        KeyedAssignedReturnReason::PoolShutdown
                            | KeyedAssignedReturnReason::RolePermanentlyUnavailable
                            | KeyedAssignedReturnReason::WorkerStopped
                            | KeyedAssignedReturnReason::RetryPreparationRejected
                            | KeyedAssignedReturnReason::ContradictoryAssignmentSettlement
                    ));
                    job.get()
                }
                KeyedOutcome::ReturnedAssigned { .. } => {
                    panic!("a pool that fails interrupted jobs retains no assigned payload")
                }
                KeyedOutcome::Accepted { .. } | KeyedOutcome::Rejected { .. } => {
                    panic!("no later admission command was sent")
                }
            };
            assert_eq!(terminal, job);
            let newly_terminal = terminal_jobs.insert(terminal);
            assert!(newly_terminal);
        }
        for shutdown in acted.sends.worker_shutdowns.into_requests() {
            pending_shutdowns.push_back(shutdown.id);
        }
        assert!(terminal_jobs.len() <= 1);
        let progress = match (progress, input, acted.become_) {
            (_, _, Step::Stop(_)) => PoolProgress::PoolStopped,
            (PoolProgress::WorkerPresent, FuzzInput::WorkerStopped, Step::Continue) => {
                PoolProgress::WorkerStopped
            }
            (PoolProgress::WorkerPresent, _, Step::Continue) => PoolProgress::WorkerPresent,
            (PoolProgress::WorkerStopped, _, Step::Continue) => PoolProgress::WorkerStopped,
            (PoolProgress::PoolStopped, _, Step::Continue) => PoolProgress::PoolStopped,
        };
        Self {
            pool,
            worker,
            foreign_worker,
            job,
            generation,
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
    let accepted = submit_work(&mut pool);
    let (mut foreign_pool, _) = ready_pool();
    let foreign = submit_work(&mut foreign_pool);
    let (foreign_receipt, foreign_delivery) = accept_assignment(foreign.assignment);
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
        job: accepted.job,
        generation: accepted.binding.generation().clone(),
        delivery: DeliveryCustody::Emitted(accepted.assignment),
        foreign_receipts,
        foreign_completion,
        pending_shutdowns: VecDeque::new(),
        stale_shutdowns: VecDeque::new(),
        terminal_jobs: BTreeSet::new(),
        progress: PoolProgress::WorkerPresent,
    };
    for byte in bytes.iter().copied().take(256) {
        scenario = scenario.apply(FuzzInput::from_byte(byte));
    }
}

fuzz_target!(|bytes: &[u8]| {
    exercise(bytes);
});
