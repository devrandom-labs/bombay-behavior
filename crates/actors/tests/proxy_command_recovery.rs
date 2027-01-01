//! Clean-room StableProxy application syntax regression.

mod installed_control;

use std::time::{Duration, Instant};

use behavior::{
    ActionItemResult, Actions, ActiveTurn, Address, Behavior, BehaviorActed, Births,
    ChildCreationOutcome, ChildHead, ChildNamespaceExhausted, ChildReport, CreateChild,
    CreationRejection, CreationSequence, CreationSettlement, CreationsSettled, EndpointAddress,
    EstablishedRecipient, EventIngress, ItemSettlement, Never, NoBirths, Protocol, RoutedCreation,
    SettledItem, Step, User,
};
use behavior_actors::proxy::{
    InitialWorkerOutcome, ProxyControl, ProxyDiagnostic, ProxyDrain, ProxyOutcome, ProxyPhase,
    ReplacementOutcome, StableProxy, WorkerStartResult,
};
use behavior_actors::supervisor::directory::DynamicSupervisorEvent;
use behavior_actors::supervisor::roster::{EstablishedRoster, FixedSupervisorEvent};
use behavior_actors::worker::{
    InitializeWorker, PrepareWorkers, WorkerAttempt, WorkerCreationRejection,
    WorkerInitializationFailure, WorkerInitializationOutcome, WorkerInitializationReport,
    WorkerPreparation,
};
use behavior_actors::{
    Activate as _, Active, ChildStopped, EstablishedShutdownResolved, Exit, ObserveChild,
    ShutdownId, StopOnShutdown,
};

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

#[derive(Clone, Debug, Eq, PartialEq)]
struct Command(u8);

#[derive(Debug, Eq, PartialEq)]
struct Worker(u8);

#[derive(Debug, Eq, PartialEq)]
struct WorkerRejected(u8);

impl Protocol for Worker {
    type Addr = RuntimeAddr;
    type Msg = Command;
}

impl Behavior for Worker {
    type Protocol = Self;
    type Event = User<RuntimeAddr, Command>;
    type Sends = Vec<Never>;
    type Ph = Never;
    type Error = WorkerRejected;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

#[test]
fn supervisors_accept_their_stable_proxy_diagnostic_report() {
    fn require_parent_ingress<Event>()
    where
        Event: EventIngress<Births<StableProxy<Worker>>, ChildReport<ProxyDiagnostic<Worker>>>,
    {
    }

    require_parent_ingress::<
        FixedSupervisorEvent<
            (),
            Worker,
            ActionItemResult<
                PrepareWorkers<
                    Never,
                    (),
                    Worker,
                    EstablishedRoster<(), <Worker as Behavior>::Protocol>,
                >,
            >,
            WorkerPreparation<Never, (), Worker>,
        >,
    >();
    require_parent_ingress::<DynamicSupervisorEvent<(), Worker>>();
}

#[derive(Clone, Copy)]
enum DrainArrival {
    StopThenShutdown,
    ShutdownThenStop,
}

fn worker_observation(_: &ObserveChild<Worker, ChildHead>) {}

fn worker_initialization(_: &InitializeWorker<Worker>) {}

fn retain_initialization_failure(
    failure: WorkerInitializationFailure,
) -> WorkerInitializationFailure {
    match failure {
        WorkerInitializationFailure::EffectsRejected => {
            WorkerInitializationFailure::EffectsRejected
        }
        WorkerInitializationFailure::InterpreterCorrupt => {
            WorkerInitializationFailure::InterpreterCorrupt
        }
    }
}

fn created_worker(
    creation: CreateChild<RuntimeAddr, StopOnShutdown<Worker>>,
    endpoint: Endpoint,
) -> CreationsSettled<RuntimeAddr, StopOnShutdown<Worker>> {
    let (worker, _, kind) = creation.into_parts();
    worker_creation_result(ChildCreationOutcome::Established(
        behavior::CommittedChild::new(
            worker,
            kind,
            behavior::EstablishedActor::issued(installed_control::InstalledControl::new(endpoint)),
        ),
    ))
}

fn worker_creation_result(
    result: ChildCreationOutcome<StopOnShutdown<Worker>, ChildHead>,
) -> CreationsSettled<RuntimeAddr, StopOnShutdown<Worker>> {
    CreationsSettled::new(CreationSettlement::Settled(
        [SettledItem::Attempted(ItemSettlement::Accepted(result))]
            .into_iter()
            .collect(),
    ))
}

#[test]
fn worker_start_result_has_three_domain_decisions() {
    fn classify(result: WorkerStartResult<Worker>) {
        match result {
            WorkerStartResult::CreationRejected { rejection, stopped } => {
                let _ = (rejection, stopped);
            }
            WorkerStartResult::Ready { attempt } => {
                let _ = attempt;
            }
            WorkerStartResult::Unavailable { attempt, drain } => {
                let (_attempt, _drain) = (attempt, drain);
            }
        }
    }

    let contract: fn(WorkerStartResult<Worker>) = classify;
    let _ = contract;
}

fn awaiting_initialization(
    worker: Worker,
    endpoint: Endpoint,
) -> (Active<StableProxy<Worker>>, InitializeWorker<Worker>) {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(worker))
        .expect("initial worker start is total");
    let creation = started
        .creates
        .into_iter()
        .next()
        .expect("one worker creation is staged");
    let settled = created_worker(creation, endpoint);
    let committed = proxy
        .on(settled)
        .expect("committed creation enters initialization");
    let mut initializations = committed.sends.worker_initializations.into_requests();
    let initialization = initializations
        .pop()
        .expect("the child host receives one initialization request");
    assert!(initializations.is_empty());
    (proxy, initialization)
}

fn initial_worker_result(outcome: ProxyOutcome<Worker>) -> WorkerStartResult<Worker> {
    match outcome {
        ProxyOutcome::Initial {
            outcome: InitialWorkerOutcome::Resolved { result },
        } => result,
        _ => panic!("the proxy did not report its initial worker"),
    }
}

fn ready_proxy(worker: Worker, endpoint: Endpoint) -> (Active<StableProxy<Worker>>, WorkerAttempt) {
    let (mut proxy, request) = awaiting_initialization(worker, endpoint);
    let worker = request.worker();
    let ready = proxy
        .on(request.resolve(WorkerInitializationOutcome::Ready))
        .expect("matching readiness completes the worker start");
    match ready
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("the owner receives initial readiness")
        .into_inner()
    {
        ProxyOutcome::Initial {
            outcome:
                InitialWorkerOutcome::Resolved {
                    result: WorkerStartResult::Ready { attempt: ready },
                },
        } => assert_eq!(ready, worker),
        _ => panic!("initial readiness produced the wrong owner outcome"),
    }
    (proxy, worker)
}

fn commit_worker(
    proxy: &mut Active<StableProxy<Worker>>,
    creation: CreateChild<RuntimeAddr, StopOnShutdown<Worker>>,
    endpoint: Endpoint,
) -> InitializeWorker<Worker> {
    let settled = created_worker(creation, endpoint);
    let committed = proxy
        .on(settled)
        .expect("the successor creation commits exactly once");
    committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .expect("the successor initialization is requested once")
}

#[test]
fn dormant_owner_shutdown_stops_without_fabricating_an_owner_outcome() {
    let initialized = StableProxy::<Worker>::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;

    let stopped = proxy
        .on(ProxyControl::shutdown())
        .expect("owner shutdown is total while dormant");

    assert_eq!(proxy.definition().phase(), ProxyPhase::Stopped);
    assert!(matches!(stopped.become_, Step::Stop(_)));
    assert!(stopped.creates.is_empty());
    assert!(stopped.sends.worker_observations.is_empty());
    assert!(stopped.sends.worker_initializations.is_empty());
    assert!(stopped.sends.worker_shutdowns.is_empty());
    assert!(stopped.sends.worker_deliveries.is_empty());
    assert!(stopped.sends.owner_outcomes.is_empty());
    assert!(stopped.sends.diagnostics.is_empty());
}

fn ready_owner_shutdown_finishes_in(arrival: DrainArrival) {
    let (mut proxy, worker) = ready_proxy(Worker(80), Endpoint(180));

    let started = proxy
        .on(ProxyControl::shutdown())
        .expect("ready owner shutdown begins exact worker departure");
    assert_eq!(proxy.definition().phase(), ProxyPhase::ShuttingDown);
    assert!(matches!(started.become_, Step::Continue));
    let shutdown = started
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .expect("ready shutdown emits one exact worker request");
    assert_eq!(shutdown.id, ShutdownId(worker.creation().get()));
    assert!(started.sends.owner_outcomes.is_empty());

    let repeated = proxy
        .on(ProxyControl::shutdown())
        .expect("repeated owner shutdown is idempotent");
    assert!(matches!(repeated.become_, Step::Continue));
    assert!(repeated.sends.worker_shutdowns.is_empty());
    assert!(repeated.sends.owner_outcomes.is_empty());

    let stopped = ChildStopped::new(worker.creation(), Ok(Exit::Normal), Instant::now());
    let terminal = match arrival {
        DrainArrival::StopThenShutdown => {
            let waiting = proxy
                .on(stopped)
                .expect("exact stop waits for shutdown settlement");
            assert_eq!(proxy.definition().phase(), ProxyPhase::ShuttingDown);
            assert!(matches!(waiting.become_, Step::Continue));
            proxy
                .on(EstablishedShutdownResolved::accepted(shutdown.id))
                .expect("shutdown settlement closes exact departure")
        }
        DrainArrival::ShutdownThenStop => {
            let waiting = proxy
                .on(EstablishedShutdownResolved::accepted(shutdown.id))
                .expect("shutdown settlement waits for exact stop");
            assert_eq!(proxy.definition().phase(), ProxyPhase::ShuttingDown);
            assert!(matches!(waiting.become_, Step::Continue));
            proxy
                .on(stopped)
                .expect("exact stop closes worker departure")
        }
    };

    assert_eq!(proxy.definition().phase(), ProxyPhase::Stopped);
    assert!(matches!(terminal.become_, Step::Stop(_)));
    assert!(terminal.sends.owner_outcomes.is_empty());
    assert!(terminal.sends.worker_shutdowns.is_empty());
}

#[test]
fn ready_owner_shutdown_joins_stop_before_shutdown_resolution() {
    ready_owner_shutdown_finishes_in(DrainArrival::StopThenShutdown);
}

#[test]
fn ready_owner_shutdown_joins_shutdown_resolution_before_stop() {
    ready_owner_shutdown_finishes_in(DrainArrival::ShutdownThenStop);
}

#[test]
fn owner_shutdown_waits_for_emitted_creation_rejection_and_retains_the_submission() {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(Worker(86)))
        .expect("initial start stages one creation");
    let creations = started.creates;

    let waiting = proxy
        .on(ProxyControl::shutdown())
        .expect("emitted creation cannot be reconstructed or cancelled");
    assert_eq!(proxy.definition().phase(), ProxyPhase::ShuttingDown);
    assert!(matches!(waiting.become_, Step::Continue));
    assert!(waiting.creates.is_empty());

    let settled = CreationsSettled::new(CreationSettlement::Rejected {
        creations,
        reason: ChildNamespaceExhausted,
    });
    let terminal = proxy
        .on(settled)
        .expect("creation rejection closes terminal ownership");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Stopped);
    assert!(matches!(terminal.become_, Step::Stop(_)));
    assert!(terminal.sends.owner_outcomes.is_empty());
}

#[test]
fn owner_shutdown_after_committed_creation_waits_for_initialization_and_worker_departure() {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(Worker(87)))
        .expect("initial start stages one creation");
    let creation = started
        .creates
        .into_iter()
        .next()
        .expect("one worker creation was emitted");
    let worker = creation.id();
    let waiting = proxy
        .on(ProxyControl::shutdown())
        .expect("shutdown waits for the emitted creation result");
    assert!(matches!(waiting.become_, Step::Continue));
    assert!(waiting.sends.worker_shutdowns.is_empty());
    assert!(waiting.sends.owner_outcomes.is_empty());
    assert!(waiting.creates.is_empty());

    let settled = created_worker(creation, Endpoint(187));
    let draining = proxy
        .on(settled)
        .expect("committed worker starts initialization and exact departure");
    let initialization = draining
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .expect("initialization still settles after shutdown");
    let duplicate = WorkerInitializationReport::EffectsRejected {
        worker: initialization.worker(),
        initialization: initialization.initialization(),
        failure: WorkerInitializationFailure::InterpreterCorrupt,
    };
    let shutdown = draining
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .expect("the committed worker begins one exact departure");

    let initialized = proxy
        .on(initialization.resolve(WorkerInitializationOutcome::Ready))
        .expect("initialization settles without publishing readiness");
    assert!(initialized.sends.owner_outcomes.is_empty());
    assert_eq!(proxy.definition().phase(), ProxyPhase::ShuttingDown);
    let duplicate = proxy
        .on(duplicate)
        .expect("a duplicate initialization result is returned complete");
    match duplicate
        .sends
        .diagnostics
        .into_iter()
        .next()
        .expect("the duplicate initialization result is diagnosed")
        .into_inner()
    {
        ProxyDiagnostic::UnexpectedWorkerInitialization { initialization, .. } => {
            match initialization {
                WorkerInitializationReport::EffectsRejected { failure, .. } => {
                    assert_eq!(failure, WorkerInitializationFailure::InterpreterCorrupt);
                }
                _ => panic!("the duplicate initialization result changed"),
            }
        }
        _ => panic!("the duplicate initialization produced the wrong diagnostic"),
    }
    let waiting = proxy
        .on(EstablishedShutdownResolved::accepted(shutdown.id))
        .expect("shutdown result waits for exact stop");
    assert!(matches!(waiting.become_, Step::Continue));
    let terminal = proxy
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .expect("exact stop closes initialization and departure ownership");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Stopped);
    assert!(matches!(terminal.become_, Step::Stop(_)));
    assert!(terminal.sends.owner_outcomes.is_empty());
}

#[test]
fn owner_shutdown_after_stop_before_creation_never_sends_duplicate_worker_shutdown() {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(Worker(88)))
        .expect("initial start stages one creation");
    let creation = started
        .creates
        .into_iter()
        .next()
        .expect("one worker creation was emitted");
    let worker = creation.id();
    let waiting_for_creation = proxy
        .on(ChildStopped::new(worker, Ok(Exit::Normal), Instant::now()))
        .expect("early stop waits for creation settlement");
    assert!(matches!(waiting_for_creation.become_, Step::Continue));
    assert!(waiting_for_creation.sends.worker_shutdowns.is_empty());
    assert!(waiting_for_creation.sends.owner_outcomes.is_empty());
    assert!(waiting_for_creation.creates.is_empty());
    let waiting_for_creation = proxy
        .on(ProxyControl::shutdown())
        .expect("shutdown preserves the already observed stop");
    assert!(matches!(waiting_for_creation.become_, Step::Continue));
    assert!(waiting_for_creation.sends.worker_shutdowns.is_empty());
    assert!(waiting_for_creation.sends.owner_outcomes.is_empty());
    assert!(waiting_for_creation.creates.is_empty());

    let settled = created_worker(creation, Endpoint(188));
    let initializing = proxy
        .on(settled)
        .expect("committed creation still settles initialization");
    assert!(initializing.sends.worker_shutdowns.is_empty());
    let initialization = initializing
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .expect("initialization result remains required");
    let terminal = proxy
        .on(initialization.resolve(WorkerInitializationOutcome::Ready))
        .expect("initialization closes the already stopped worker");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Stopped);
    assert!(matches!(terminal.become_, Step::Stop(_)));
    assert!(terminal.sends.worker_shutdowns.is_empty());
}

#[test]
fn owner_shutdown_waiting_for_initialization_retains_rejected_effects() {
    let (mut proxy, request) = awaiting_initialization(Worker(89), Endpoint(189));
    let worker = request.worker();
    let draining = proxy
        .on(ProxyControl::shutdown())
        .expect("initializing shutdown begins exact worker departure");
    let shutdown = draining
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .expect("one exact shutdown is emitted");

    let initialized = proxy
        .on(
            request.resolve(WorkerInitializationOutcome::EffectsRejected(
                WorkerInitializationFailure::EffectsRejected,
            )),
        )
        .expect("the rejected initialization report is retained");
    assert_eq!(proxy.definition().phase(), ProxyPhase::ShuttingDown);
    assert!(matches!(initialized.become_, Step::Continue));
    assert!(initialized.sends.owner_outcomes.is_empty());

    let waiting = proxy
        .on(ChildStopped::new(
            worker.creation(),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .expect("worker stop waits for shutdown resolution");
    assert!(matches!(waiting.become_, Step::Continue));
    let terminal = proxy
        .on(EstablishedShutdownResolved::accepted(shutdown.id))
        .expect("initialization return and worker departure close shutdown");
    assert_eq!(shutdown.id, ShutdownId(worker.creation().get()));
    assert_eq!(proxy.definition().phase(), ProxyPhase::Stopped);
    assert!(matches!(terminal.become_, Step::Stop(_)));
    assert!(terminal.sends.owner_outcomes.is_empty());
}

#[test]
fn owner_shutdown_during_initialization_never_publishes_late_readiness() {
    let (mut proxy, request) = awaiting_initialization(Worker(90), Endpoint(190));
    let worker = request.worker();
    let draining = proxy
        .on(ProxyControl::shutdown())
        .expect("initializing shutdown closes readiness and begins worker departure");
    let shutdown = draining
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .expect("one exact shutdown is emitted");

    let initialized = proxy
        .on(request.resolve(WorkerInitializationOutcome::Ready))
        .expect("late readiness is retained without opening service");
    assert_eq!(proxy.definition().phase(), ProxyPhase::ShuttingDown);
    assert!(matches!(initialized.become_, Step::Continue));
    assert!(initialized.sends.owner_outcomes.is_empty());

    let waiting = proxy
        .on(EstablishedShutdownResolved::accepted(shutdown.id))
        .expect("shutdown resolution waits for worker stop");
    assert!(matches!(waiting.become_, Step::Continue));
    let terminal = proxy
        .on(ChildStopped::new(
            worker.creation(),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .expect("late readiness and worker departure close shutdown");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Stopped);
    assert!(matches!(terminal.become_, Step::Stop(_)));
    assert!(terminal.sends.owner_outcomes.is_empty());
}

#[test]
fn owner_shutdown_after_initializing_worker_stop_emits_no_duplicate_shutdown() {
    let (mut proxy, request) = awaiting_initialization(Worker(91), Endpoint(191));
    let worker = request.worker();
    let stopped = proxy
        .on(ChildStopped::new(
            worker.creation(),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .expect("early worker stop is retained while initialization settles");
    assert!(matches!(stopped.become_, Step::Continue));
    let draining = proxy
        .on(ProxyControl::shutdown())
        .expect("owner shutdown preserves the observed stop");
    assert!(draining.sends.worker_shutdowns.is_empty());

    let terminal = proxy
        .on(
            request.resolve(WorkerInitializationOutcome::EffectsRejected(
                WorkerInitializationFailure::EffectsRejected,
            )),
        )
        .expect("initialization return closes the already stopped worker");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Stopped);
    assert!(matches!(terminal.become_, Step::Stop(_)));
    assert!(terminal.sends.owner_outcomes.is_empty());
}

#[test]
fn owner_shutdown_during_pre_ready_return_emits_no_duplicate_shutdown_or_outcome() {
    let (mut proxy, request) = awaiting_initialization(Worker(92), Endpoint(192));
    let worker = request.worker();
    let returning = proxy
        .on(
            request.resolve(WorkerInitializationOutcome::EffectsRejected(
                WorkerInitializationFailure::EffectsRejected,
            )),
        )
        .expect("initialization rejection begins the existing worker departure");
    let shutdown = returning
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .expect("pre-ready return emits one exact shutdown");
    let draining = proxy
        .on(ProxyControl::shutdown())
        .expect("owner shutdown changes only terminal disposition");
    assert!(draining.sends.worker_shutdowns.is_empty());
    assert!(draining.sends.owner_outcomes.is_empty());

    let waiting = proxy
        .on(EstablishedShutdownResolved::accepted(shutdown.id))
        .expect("shutdown result waits for exact worker stop");
    assert!(matches!(waiting.become_, Step::Continue));
    let terminal = proxy
        .on(ChildStopped::new(
            worker.creation(),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .expect("pre-ready return closes into proxy retirement");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Stopped);
    assert!(matches!(terminal.become_, Step::Stop(_)));
    assert!(terminal.sends.owner_outcomes.is_empty());
}

#[test]
fn predecessor_stop_stages_one_successor_before_late_shutdown_resolution() {
    let (mut proxy, previous) = ready_proxy(Worker(64), Endpoint(164));

    let waiting = proxy
        .on(ProxyControl::replace(Worker(65)))
        .expect("replacement begins exact predecessor return");
    let shutdown = waiting
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .expect("the predecessor receives one shutdown");

    let stopped = proxy
        .on(ChildStopped::new(
            previous.creation(),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .expect("the exact predecessor stop stages the successor");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Creating);
    assert_eq!(stopped.creates.len(), 1);
    match stopped
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("the owner receives the exact predecessor stop")
        .into_inner()
    {
        ProxyOutcome::WorkerStopped { worker, .. } => assert_eq!(worker, previous),
        _ => panic!("replacement stop produced the wrong owner outcome"),
    }

    let settled = proxy
        .on(EstablishedShutdownResolved::<Worker>::accepted(shutdown.id))
        .expect("late shutdown resolution belongs to the active replacement");
    assert!(settled.sends.diagnostics.is_empty());
    assert_eq!(proxy.definition().phase(), ProxyPhase::Creating);
}

#[test]
fn predecessor_shutdown_resolution_then_stop_stages_one_successor() {
    let (mut proxy, previous) = ready_proxy(Worker(66), Endpoint(166));

    let waiting = proxy
        .on(ProxyControl::replace(Worker(67)))
        .expect("replacement begins exact predecessor return");
    let shutdown = waiting
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .expect("the predecessor receives one shutdown");

    let resolved = proxy
        .on(EstablishedShutdownResolved::<Worker>::accepted(shutdown.id))
        .expect("the matching shutdown result settles its side of the join");
    assert!(resolved.creates.is_empty());
    assert!(resolved.sends.owner_outcomes.is_empty());

    let stopped = proxy
        .on(ChildStopped::new(
            previous.creation(),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .expect("the later predecessor stop stages the successor");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Creating);
    assert_eq!(stopped.creates.len(), 1);
    match stopped
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("the owner receives the exact predecessor stop")
        .into_inner()
    {
        ProxyOutcome::WorkerStopped { worker, .. } => assert_eq!(worker, previous),
        _ => panic!("replacement stop produced the wrong owner outcome"),
    }
}

#[test]
fn ready_successor_waits_for_late_predecessor_shutdown_resolution() {
    let (mut proxy, previous) = ready_proxy(Worker(68), Endpoint(168));

    let waiting = proxy
        .on(ProxyControl::replace(Worker(69)))
        .expect("replacement begins exact predecessor return");
    let shutdown = waiting
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .expect("the predecessor receives one shutdown");
    let stopped = proxy
        .on(ChildStopped::new(
            previous.creation(),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .expect("the predecessor stop stages the successor");
    let creation = stopped
        .creates
        .into_iter()
        .next()
        .expect("the successor is created only after predecessor stop");
    let initialization = commit_worker(&mut proxy, creation, Endpoint(169));
    let successor = initialization.worker();
    let ready = proxy
        .on(initialization.resolve(WorkerInitializationOutcome::Ready))
        .expect("successor readiness joins the pending predecessor settlement");

    assert_eq!(proxy.definition().phase(), ProxyPhase::Replacing);
    assert!(ready.sends.owner_outcomes.is_empty());
    let published = proxy
        .on(EstablishedShutdownResolved::<Worker>::accepted(shutdown.id))
        .expect("late predecessor settlement publishes the retained replacement result");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Ready);
    match published
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("the owner receives one replacement result")
        .into_inner()
    {
        ProxyOutcome::Replacement {
            outcome:
                ReplacementOutcome::Resolved {
                    replaces,
                    result: WorkerStartResult::Ready { attempt },
                },
        } => {
            assert_eq!(replaces, previous);
            assert_eq!(attempt, successor);
        }
        _ => panic!("late predecessor settlement produced the wrong replacement outcome"),
    }
}

#[test]
fn owner_shutdown_returns_ready_successor_before_late_predecessor_resolution() {
    let (mut proxy, predecessor) = ready_proxy(Worker(93), Endpoint(193));

    let waiting = proxy
        .on(ProxyControl::replace(Worker(94)))
        .expect("replacement begins exact predecessor return");
    let predecessor_shutdown = waiting
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .expect("the predecessor receives one shutdown");
    let stopped = proxy
        .on(ChildStopped::new(
            predecessor.creation(),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .expect("the predecessor stop stages the successor");
    let creation = stopped
        .creates
        .into_iter()
        .next()
        .expect("the successor is created only after predecessor stop");
    let initialization = commit_worker(&mut proxy, creation, Endpoint(194));
    let successor = initialization.worker();
    let ready = proxy
        .on(initialization.resolve(WorkerInitializationOutcome::Ready))
        .expect("successor readiness remains private until predecessor settlement");
    assert!(ready.sends.owner_outcomes.is_empty());
    assert_eq!(proxy.definition().phase(), ProxyPhase::Replacing);

    let draining = proxy
        .on(ProxyControl::shutdown())
        .expect("owner shutdown returns the unpublished ready successor");
    let successor_shutdown = draining
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .expect("the ready successor begins one exact departure");
    let successor_creation = successor.creation();
    assert_eq!(successor_shutdown.id, ShutdownId(successor_creation.get()));
    assert!(draining.sends.owner_outcomes.is_empty());
    assert_eq!(proxy.definition().phase(), ProxyPhase::ShuttingDown);

    let predecessor_settled = proxy
        .on(EstablishedShutdownResolved::<Worker>::accepted(
            predecessor_shutdown.id,
        ))
        .expect("the predecessor result is retained without publishing replacement");
    assert!(matches!(predecessor_settled.become_, Step::Continue));
    assert!(predecessor_settled.sends.owner_outcomes.is_empty());
    let successor_settled = proxy
        .on(EstablishedShutdownResolved::<Worker>::accepted(
            successor_shutdown.id,
        ))
        .expect("the successor result waits for its exact stop");
    assert!(matches!(successor_settled.become_, Step::Continue));
    let terminal = proxy
        .on(ChildStopped::new(
            successor_creation,
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .expect("both worker returns close the proxy");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Stopped);
    assert!(matches!(terminal.become_, Step::Stop(_)));
    let outcomes = terminal.sends.owner_outcomes.into_requests();
    assert_eq!(outcomes.len(), 1);
    assert!(matches!(
        &outcomes[0].report,
        ProxyOutcome::Replacement {
            outcome: ReplacementOutcome::RetainedByProxy { replaces, .. },
        } if replaces == &predecessor
    ));
}

#[test]
fn replacement_from_empty_after_starts_a_fresh_worker() {
    let (mut proxy, previous) = ready_proxy(Worker(70), Endpoint(170));
    let stopped = proxy
        .on(ChildStopped::new(
            previous.creation(),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .expect("the current worker stop leaves replacement provenance");
    assert_eq!(stopped.sends.owner_outcomes.len(), 1);
    assert_eq!(proxy.definition().phase(), ProxyPhase::EmptyAfter);

    let creating = proxy
        .on(ProxyControl::replace(Worker(71)))
        .expect("empty replacement stages the successor immediately");
    let creation = creating
        .creates
        .into_iter()
        .next()
        .expect("empty replacement creates one successor");
    let initialization = commit_worker(&mut proxy, creation, Endpoint(171));
    let successor = initialization.worker();
    let ready = proxy
        .on(initialization.resolve(WorkerInitializationOutcome::Ready))
        .expect("successor readiness completes empty replacement");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Ready);
    match ready
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("the owner receives one replacement result")
        .into_inner()
    {
        ProxyOutcome::Replacement {
            outcome:
                ReplacementOutcome::Resolved {
                    replaces,
                    result: WorkerStartResult::Ready { attempt },
                },
        } => {
            assert_eq!(replaces, previous);
            assert_eq!(attempt, successor);
        }
        _ => panic!("empty replacement produced the wrong owner outcome"),
    }
}

#[test]
fn overlapping_replacement_returns_the_complete_successor() {
    let (mut proxy, _) = ready_proxy(Worker(72), Endpoint(172));
    let waiting = proxy
        .on(ProxyControl::replace(Worker(73)))
        .expect("first replacement begins predecessor shutdown");
    assert_eq!(waiting.sends.worker_shutdowns.len(), 1);

    let overlap = proxy
        .on(ProxyControl::replace(Worker(74)))
        .expect("overlap rejection is a total proxy transition");
    match overlap
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("the complete overlapping replacement is returned")
        .into_inner()
    {
        ProxyOutcome::Replacement {
            outcome: ReplacementOutcome::NotReplaceable { worker, phase },
        } => {
            assert_eq!(worker, Worker(74));
            assert_eq!(phase, ProxyPhase::Replacing);
        }
        _ => panic!("overlap produced the wrong replacement outcome"),
    }
}

#[test]
fn foreign_predecessor_shutdown_result_cannot_advance_replacement() {
    let (mut proxy, predecessor) = ready_proxy(Worker(75), Endpoint(175));
    let waiting = proxy
        .on(ProxyControl::replace(Worker(76)))
        .expect("replacement begins exact predecessor return");
    let shutdown = waiting
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .expect("the predecessor receives one shutdown");

    let foreign = proxy
        .on(EstablishedShutdownResolved::<Worker>::accepted(ShutdownId(
            999,
        )))
        .expect("a foreign shutdown result is returned as a diagnostic");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Replacing);
    assert!(foreign.creates.is_empty());
    assert!(foreign.sends.owner_outcomes.is_empty());
    match foreign
        .sends
        .diagnostics
        .into_requests()
        .pop()
        .expect("the foreign result remains owned by one diagnostic")
        .into_inner()
    {
        ProxyDiagnostic::UnexpectedWorkerShutdown { phase, shutdown } => {
            assert_eq!(phase, ProxyPhase::Replacing);
            assert_eq!(shutdown.id(), ShutdownId(999));
        }
        _ => panic!("foreign shutdown produced the wrong diagnostic"),
    }

    let matching = proxy
        .on(EstablishedShutdownResolved::<Worker>::accepted(shutdown.id))
        .expect("the matching shutdown result still advances the retained join");
    assert!(matching.creates.is_empty());
    assert!(matching.sends.diagnostics.is_empty());
    let stopped = proxy
        .on(ChildStopped::new(
            predecessor.creation(),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .expect("the exact stop still stages the retained successor");
    assert_eq!(stopped.creates.len(), 1);
}

#[test]
fn rejected_successor_waits_for_late_predecessor_shutdown_resolution() {
    let (mut proxy, previous) = ready_proxy(Worker(77), Endpoint(177));
    let waiting = proxy
        .on(ProxyControl::replace(Worker(78)))
        .expect("replacement begins exact predecessor return");
    let shutdown = waiting
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .expect("the predecessor receives one shutdown");
    let stopped = proxy
        .on(ChildStopped::new(
            previous.creation(),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .expect("the predecessor stop stages the successor");
    let creation = stopped
        .creates
        .into_iter()
        .next()
        .expect("the successor is created only after predecessor stop");
    let rejected = proxy
        .on(worker_creation_result(
            ChildCreationOutcome::InitializationRejected {
                creation: RoutedCreation::new(creation, 278),
                error: WorkerRejected(23),
            },
        ))
        .expect("successor rejection joins the pending predecessor settlement");

    assert_eq!(proxy.definition().phase(), ProxyPhase::Replacing);
    assert!(rejected.sends.owner_outcomes.is_empty());
    let published = proxy
        .on(EstablishedShutdownResolved::<Worker>::accepted(shutdown.id))
        .expect("late predecessor settlement publishes the retained rejection");
    assert_eq!(proxy.definition().phase(), ProxyPhase::EmptyAfter);
    match published
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("the owner receives one complete replacement result")
        .into_inner()
    {
        ProxyOutcome::Replacement {
            outcome:
                ReplacementOutcome::Resolved {
                    replaces,
                    result:
                        WorkerStartResult::CreationRejected {
                            rejection: WorkerCreationRejection::WorkerRejected { worker, error },
                            stopped: None,
                        },
                },
        } => {
            assert_eq!(replaces, previous);
            assert_eq!(worker, Worker(78));
            assert_eq!(error, WorkerRejected(23));
        }
        _ => panic!("late predecessor settlement lost the successor rejection"),
    }
}

#[test]
fn owner_shutdown_retains_rejected_successor_until_predecessor_resolution() {
    let (mut proxy, predecessor) = ready_proxy(Worker(95), Endpoint(195));
    let waiting = proxy
        .on(ProxyControl::replace(Worker(96)))
        .expect("replacement begins exact predecessor return");
    let predecessor_shutdown = waiting
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .expect("the predecessor receives one shutdown");
    let stopped = proxy
        .on(ChildStopped::new(
            predecessor.creation(),
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .expect("the predecessor stop stages the successor");
    let creation = stopped
        .creates
        .into_iter()
        .next()
        .expect("the successor is created only after predecessor stop");
    let rejected = proxy
        .on(worker_creation_result(
            ChildCreationOutcome::InitializationRejected {
                creation: RoutedCreation::new(creation, 296),
                error: WorkerRejected(24),
            },
        ))
        .expect("successor rejection remains private until predecessor settlement");
    assert!(rejected.sends.owner_outcomes.is_empty());

    let draining = proxy
        .on(ProxyControl::shutdown())
        .expect("owner shutdown changes the retained rejection disposition");
    assert_eq!(proxy.definition().phase(), ProxyPhase::ShuttingDown);
    assert!(matches!(draining.become_, Step::Continue));
    assert!(draining.sends.worker_shutdowns.is_empty());
    assert!(draining.sends.owner_outcomes.is_empty());

    let terminal = proxy
        .on(EstablishedShutdownResolved::<Worker>::accepted(
            predecessor_shutdown.id,
        ))
        .expect("the exact predecessor result closes all retained replacement values");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Stopped);
    assert!(matches!(terminal.become_, Step::Stop(_)));
    let outcomes = terminal.sends.owner_outcomes.into_requests();
    assert_eq!(outcomes.len(), 1);
    assert!(matches!(
        &outcomes[0].report,
        ProxyOutcome::Replacement {
            outcome: ReplacementOutcome::RetainedByProxy { replaces, .. },
        } if replaces == &predecessor
    ));
}

#[test]
fn canonical_construction_infers_worker_without_runtime_types() {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let start = proxy
        .on(ProxyControl::start(Worker(1)))
        .expect("initial worker start is total");
    assert_eq!(start.creates.len(), 1);
    assert_eq!(start.sends.worker_observations.len(), 1);
    worker_observation(&start.sends.worker_observations[0]);
}

#[test]
fn immediate_start_has_no_unused_plan_input() {
    fn accepts(_: ProxyControl<Worker>) {}
    accepts(ProxyControl::start(Worker(1)));
}

#[test]
fn rejected_worker_is_returned_and_initial_empty_provenance_is_preserved() {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(Worker(7)))
        .expect("initial worker start is total");
    let creation = started
        .creates
        .into_iter()
        .next()
        .expect("one worker creation is staged");
    let settled = worker_creation_result(ChildCreationOutcome::InitializationRejected {
        creation: RoutedCreation::new(creation, 707),
        error: WorkerRejected(11),
    });

    let rejected = proxy
        .on(settled)
        .expect("worker rejection is a total proxy transition");
    assert_eq!(proxy.definition().phase(), ProxyPhase::EmptyInitial);
    assert_eq!(rejected.sends.owner_outcomes.len(), 1);
    assert!(rejected.sends.diagnostics.is_empty());
    match rejected
        .sends
        .owner_outcomes
        .into_iter()
        .next()
        .expect("the owner receives one complete outcome")
        .into_inner()
    {
        ProxyOutcome::Initial {
            outcome:
                InitialWorkerOutcome::Resolved {
                    result:
                        WorkerStartResult::CreationRejected {
                            rejection: WorkerCreationRejection::WorkerRejected { worker, error },
                            stopped: None,
                        },
                },
        } => {
            assert_eq!(worker, Worker(7));
            assert_eq!(error, WorkerRejected(11));
        }
        _ => panic!("unexpected proxy outcome"),
    }
}

#[test]
fn panicked_initial_worker_returns_its_current_definition_without_a_birth() {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(Worker(8)))
        .expect("the proxy stages one initial worker");
    let creation = started
        .creates
        .into_iter()
        .next()
        .expect("one worker creation is staged");
    let rejected = proxy
        .on(worker_creation_result(
            ChildCreationOutcome::InitializationPanicked {
                creation: RoutedCreation::new(creation, 708),
            },
        ))
        .expect("a pure initialization panic is a total proxy input");

    assert_eq!(proxy.definition().phase(), ProxyPhase::EmptyInitial);
    assert!(rejected.creates.is_empty());
    assert!(rejected.sends.diagnostics.is_empty());
    match rejected
        .sends
        .owner_outcomes
        .into_iter()
        .next()
        .expect("the owner receives one exact initial-worker outcome")
        .into_inner()
    {
        ProxyOutcome::Initial {
            outcome:
                InitialWorkerOutcome::Resolved {
                    result:
                        WorkerStartResult::CreationRejected {
                            rejection: WorkerCreationRejection::WorkerPanicked { worker },
                            stopped: None,
                        },
                },
        } => assert_eq!(worker, Worker(8)),
        _ => panic!("the panic must not become an established worker"),
    }
}

#[test]
fn overlapping_start_returns_the_complete_submission() {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(Worker(1)))
        .expect("initial worker start is total");
    assert_eq!(started.creates.len(), 1);

    let overlap = proxy
        .on(ProxyControl::start(Worker(2)))
        .expect("overlap rejection is a total proxy transition");
    assert!(overlap.creates.is_empty());
    assert!(overlap.sends.diagnostics.is_empty());
    match overlap
        .sends
        .owner_outcomes
        .into_iter()
        .next()
        .expect("the owner receives the rejected submission")
        .into_inner()
    {
        ProxyOutcome::Initial {
            outcome: InitialWorkerOutcome::Overlap { worker, phase },
        } => {
            assert_eq!(worker, Worker(2));
            assert_eq!(phase, ProxyPhase::Creating);
        }
        _ => panic!("unexpected proxy outcome"),
    }
}

#[test]
fn non_ready_service_input_is_returned_to_the_owner() {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(Worker(1)))
        .expect("initial worker start is total");
    assert_eq!(started.creates.len(), 1);

    let unavailable = proxy
        .receive(RuntimeAddr(19), Command(23))
        .expect("unavailable service input is a total proxy transition");
    match unavailable
        .sends
        .owner_outcomes
        .into_iter()
        .next()
        .expect("the owner receives the complete service input")
        .into_inner()
    {
        ProxyOutcome::Unavailable {
            sender,
            phase,
            command,
        } => {
            assert_eq!(sender, RuntimeAddr(19));
            assert_eq!(phase, ProxyPhase::Creating);
            assert_eq!(command, Command(23));
        }
        _ => panic!("unexpected proxy outcome"),
    }
}

#[test]
fn foreign_worker_result_is_returned_without_disturbing_the_expected_start() {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(Worker(1)))
        .expect("initial worker start is total");
    assert_eq!(started.creates.len(), 1);
    let target_worker = started
        .creates
        .iter()
        .next()
        .expect("one target worker creation is staged")
        .id();
    let mut foreign_workers = CreationSequence::new();
    let _first_worker = foreign_workers
        .issue()
        .expect("the foreign sequence issues its first worker ID");
    let foreign_worker = foreign_workers
        .issue()
        .expect("the foreign sequence issues a distinct worker ID");
    assert_ne!(foreign_worker, target_worker);
    let foreign_route = 909;
    let foreign = CreateChild::birth(foreign_worker, StopOnShutdown::new(Worker(9)));
    let settlement = worker_creation_result(ChildCreationOutcome::InitializationRejected {
        creation: RoutedCreation::new(foreign, foreign_route),
        error: WorkerRejected(4),
    });

    let returned = proxy
        .on(settlement)
        .expect("foreign worker result is returned explicitly");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Creating);
    assert!(returned.sends.owner_outcomes.is_empty());
    let diagnostic = returned
        .sends
        .diagnostics
        .into_iter()
        .next()
        .expect("the owner receives the foreign result")
        .into_inner();
    let ProxyDiagnostic::UnexpectedWorkerStart { phase, workers } = diagnostic else {
        panic!("a creation settlement changed lifecycle category");
    };
    assert_eq!(phase, ProxyPhase::Creating);
    let CreationSettlement::Settled(workers) = workers.into_settlement() else {
        panic!("the routed worker result changed settlement category");
    };
    let SettledItem::Attempted(ItemSettlement::Accepted(
        ChildCreationOutcome::InitializationRejected { creation, error },
    )) = workers
        .into_iter()
        .next()
        .expect("the complete foreign worker result is retained")
    else {
        panic!("unexpected returned worker result");
    };
    assert_eq!(creation.id(), foreign_worker);
    assert_eq!(creation.route(), foreign_route);
    assert_eq!(error, WorkerRejected(4));
}

#[test]
fn malformed_worker_creation_batch_returns_every_settlement() {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(Worker(1)))
        .expect("initial worker start is total");
    assert_eq!(started.creates.len(), 1);

    let empty = proxy
        .on(CreationsSettled::new(CreationSettlement::Settled(
            behavior::Creations::empty(),
        )))
        .expect("empty settlement is returned to the owner");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Creating);
    let diagnostic = empty
        .sends
        .diagnostics
        .into_iter()
        .next()
        .expect("empty batch has an owner diagnostic")
        .into_inner();
    let ProxyDiagnostic::UnexpectedWorkerStart { workers, .. } = diagnostic else {
        panic!("empty batch changed diagnostic category");
    };
    let CreationSettlement::Settled(workers) = workers.into_settlement() else {
        panic!("empty batch changed settlement category");
    };
    assert!(workers.is_empty());

    let mut sequence = CreationSequence::new();
    let first = sequence.issue().expect("first creation ID is available");
    let second = sequence.issue().expect("second creation ID is available");
    let settlements = [(first, 91, 4), (second, 92, 5)]
        .into_iter()
        .map(|(id, route, error)| {
            SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::InitializationRejected {
                    creation: RoutedCreation::new(
                        CreateChild::birth(id, StopOnShutdown::new(Worker(error))),
                        route,
                    ),
                    error: WorkerRejected(error),
                },
            ))
        })
        .collect();
    let returned = proxy
        .on(CreationsSettled::new(CreationSettlement::Settled(
            settlements,
        )))
        .expect("multi-item settlement is returned to the owner");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Creating);
    assert!(returned.sends.owner_outcomes.is_empty());
    let diagnostic = returned
        .sends
        .diagnostics
        .into_iter()
        .next()
        .expect("multi-item batch has an owner diagnostic")
        .into_inner();
    let ProxyDiagnostic::UnexpectedWorkerStart { phase, workers } = diagnostic else {
        panic!("multi-item batch changed diagnostic category");
    };
    assert_eq!(phase, ProxyPhase::Creating);
    let CreationSettlement::Settled(workers) = workers.into_settlement() else {
        panic!("multi-item batch changed settlement category");
    };
    let returned: Vec<_> = workers
        .into_iter()
        .map(|item| {
            let SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::InitializationRejected { creation, error },
            )) = item
            else {
                panic!("worker settlement changed outcome category");
            };
            (creation.id(), creation.route(), error)
        })
        .collect();
    assert_eq!(
        returned,
        [
            (first, 91, WorkerRejected(4)),
            (second, 92, WorkerRejected(5))
        ]
    );
}

#[test]
fn committed_worker_enters_initializing_without_publishing_readiness() {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(Worker(1)))
        .expect("initial worker start is total");
    let creation = started
        .creates
        .into_iter()
        .next()
        .expect("one worker creation is staged");
    let settled = created_worker(creation, Endpoint(31));

    let committed = proxy
        .on(settled)
        .expect("committed creation is a total proxy transition");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Initializing);
    assert_eq!(committed.sends.worker_initializations.len(), 1);
    worker_initialization(&committed.sends.worker_initializations[0]);
    assert!(committed.sends.owner_outcomes.is_empty());
    assert!(committed.sends.diagnostics.is_empty());

    let request = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .expect("the child host receives one initialization request");
    let expected_worker = request.worker();
    let expected_initialization = request.initialization();
    match request.resolve(WorkerInitializationOutcome::Ready) {
        WorkerInitializationReport::Ready {
            worker,
            initialization,
        } => {
            assert_eq!(worker, expected_worker);
            assert_eq!(initialization, expected_initialization);
        }
        _ => panic!("successful initialization returned the wrong report"),
    }
}

#[test]
fn successful_initialization_opens_ready_service_delivery() {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(Worker(2)))
        .expect("initial worker start is total");
    let creation = started
        .creates
        .into_iter()
        .next()
        .expect("one worker creation is staged");
    let settled = created_worker(creation, Endpoint(51));
    let committed = proxy
        .on(settled)
        .expect("committed creation is a total proxy transition");
    let initialization = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .expect("the child host receives one initialization request");
    assert_eq!(
        initialization.target(),
        EstablishedRecipient::issued(Endpoint(51))
    );
    let expected_worker = initialization.worker();
    let worker_initialized = initialization.resolve(WorkerInitializationOutcome::Ready);
    let ready = proxy
        .on(worker_initialized)
        .expect("matching initialization is a total proxy transition");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Ready);
    assert!(ready.sends.worker_deliveries.is_empty());
    match ready
        .sends
        .owner_outcomes
        .into_iter()
        .next()
        .expect("the owner receives one ready result")
        .into_inner()
    {
        ProxyOutcome::Initial {
            outcome:
                InitialWorkerOutcome::Resolved {
                    result: WorkerStartResult::Ready { attempt },
                },
        } => {
            assert_eq!(attempt, expected_worker);
        }
        _ => panic!("matching initialization produced the wrong owner result"),
    }

    let forwarded = proxy
        .receive(RuntimeAddr(61), Command(17))
        .expect("ready service delivery is a total proxy transition");
    assert_eq!(forwarded.sends.worker_deliveries.len(), 1);
    assert_eq!(
        forwarded.sends.worker_deliveries[0].to,
        EstablishedRecipient::issued(Endpoint(51))
    );
    assert_eq!(forwarded.sends.worker_deliveries[0].message, Command(17));
    assert!(forwarded.sends.owner_outcomes.is_empty());
}

#[test]
fn rejected_initialization_effects_preserve_worker_and_initialization_correlation() {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(Worker(3)))
        .expect("initial worker start is total");
    let creation = started
        .creates
        .into_iter()
        .next()
        .expect("one worker creation is staged");
    let settled = created_worker(creation, Endpoint(33));
    let committed = proxy
        .on(settled)
        .expect("committed creation is a total proxy transition");
    let request = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .expect("the child host receives one initialization request");
    let expected_worker = request.worker();
    let expected_initialization = request.initialization();
    match request.resolve(WorkerInitializationOutcome::EffectsRejected(
        WorkerInitializationFailure::EffectsRejected,
    )) {
        WorkerInitializationReport::EffectsRejected {
            worker,
            initialization,
            failure,
        } => {
            assert_eq!(worker, expected_worker);
            assert_eq!(initialization, expected_initialization);
            assert_eq!(failure, WorkerInitializationFailure::EffectsRejected);
        }
        _ => panic!("rejected initialization effects returned readiness"),
    }
}

fn initialization_effect_rejection_drains_in(
    order: DrainArrival,
    expected_failure: WorkerInitializationFailure,
) {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(Worker(30)))
        .expect("initial worker start is total");
    let creation = started
        .creates
        .into_iter()
        .next()
        .expect("one worker creation is staged");
    let worker = creation.id();
    let settled = created_worker(creation, Endpoint(71));
    let committed = proxy
        .on(settled)
        .expect("committed creation enters initialization");
    let request = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .expect("the child host receives one initialization request");
    let draining = proxy
        .on(
            request.resolve(WorkerInitializationOutcome::EffectsRejected(
                expected_failure,
            )),
        )
        .expect("matching initialization rejection begins exact worker drain");
    assert_eq!(proxy.definition().phase(), ProxyPhase::ReturningWorker);
    assert_eq!(draining.sends.worker_shutdowns.len(), 1);
    assert!(draining.sends.owner_outcomes.is_empty());
    let mut shutdowns = draining.sends.worker_shutdowns.into_requests();
    let shutdown = shutdowns
        .pop()
        .expect("one exact worker shutdown is requested");
    assert!(shutdowns.is_empty());
    assert_eq!(shutdown.id, ShutdownId(worker.get()));
    assert_eq!(
        shutdown.actor().recipient(),
        EstablishedRecipient::issued(Endpoint(71))
    );

    let stopped = ChildStopped::new(worker, Ok(Exit::Normal), Instant::now());
    let resolved = EstablishedShutdownResolved::<Worker>::accepted(shutdown.id);
    let completed = match order {
        DrainArrival::StopThenShutdown => {
            let waiting = proxy
                .on(stopped)
                .expect("the matching worker stop joins the unresolved shutdown");
            assert_eq!(proxy.definition().phase(), ProxyPhase::ReturningWorker);
            assert!(waiting.sends.owner_outcomes.is_empty());
            proxy
                .on(resolved)
                .expect("shutdown resolution completes the exact worker drain")
        }
        DrainArrival::ShutdownThenStop => {
            let waiting = proxy
                .on(resolved)
                .expect("shutdown resolution joins the unresolved worker stop");
            assert_eq!(proxy.definition().phase(), ProxyPhase::ReturningWorker);
            assert!(waiting.sends.owner_outcomes.is_empty());
            proxy
                .on(stopped)
                .expect("the matching worker stop completes the exact worker drain")
        }
    };

    assert_eq!(proxy.definition().phase(), ProxyPhase::EmptyAfter);
    match completed
        .sends
        .owner_outcomes
        .into_iter()
        .next()
        .expect("the owner receives one terminal initialization result")
        .into_inner()
    {
        ProxyOutcome::Initial {
            outcome:
                InitialWorkerOutcome::Resolved {
                    result: WorkerStartResult::Unavailable { attempt, drain },
                },
        } => {
            assert_eq!(attempt.creation(), worker);
            let ProxyDrain::InitializationRejected {
                failure,
                shutdown: Some(shutdown),
                stopped,
            } = drain
            else {
                panic!("the drain lost the initialization rejection");
            };
            assert_eq!(failure, expected_failure);
            assert_eq!(shutdown.id(), ShutdownId(worker.get()));
            assert_eq!(stopped.child, worker);
        }
        _ => panic!("initialization rejection produced the wrong owner result"),
    }
}

#[test]
fn initialization_effect_rejection_joins_stop_before_shutdown_resolution() {
    initialization_effect_rejection_drains_in(
        DrainArrival::StopThenShutdown,
        WorkerInitializationFailure::EffectsRejected,
    );
}

#[test]
fn initialization_effect_rejection_joins_shutdown_resolution_before_stop() {
    initialization_effect_rejection_drains_in(
        DrainArrival::ShutdownThenStop,
        WorkerInitializationFailure::EffectsRejected,
    );
}

#[test]
fn corrupt_initialization_interpretation_drains_without_becoming_effect_rejection() {
    assert_eq!(
        retain_initialization_failure(WorkerInitializationFailure::EffectsRejected),
        WorkerInitializationFailure::EffectsRejected
    );
    assert_eq!(
        retain_initialization_failure(WorkerInitializationFailure::InterpreterCorrupt),
        WorkerInitializationFailure::InterpreterCorrupt
    );
    initialization_effect_rejection_drains_in(
        DrainArrival::ShutdownThenStop,
        WorkerInitializationFailure::InterpreterCorrupt,
    );
}

#[test]
fn initialization_stop_leaves_proxy_empty_after_without_shutdown() {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(Worker(32)))
        .expect("initial worker start is total");
    let creation = started
        .creates
        .into_iter()
        .next()
        .expect("one worker creation is staged");
    let worker = creation.id();
    let settled = created_worker(creation, Endpoint(73));
    let committed = proxy
        .on(settled)
        .expect("committed creation enters initialization");
    let request = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .expect("the child host receives one initialization request");
    let stopped = ChildStopped::new(worker, Ok(Exit::Normal), Instant::now());
    let completed = proxy
        .on(request.resolve(WorkerInitializationOutcome::Stopped(stopped)))
        .expect("initialization stop is a total proxy transition");

    assert_eq!(proxy.definition().phase(), ProxyPhase::EmptyAfter);
    assert!(completed.sends.worker_shutdowns.is_empty());
    match completed
        .sends
        .owner_outcomes
        .into_iter()
        .next()
        .expect("the owner receives one stopped-before-ready result")
        .into_inner()
    {
        ProxyOutcome::Initial {
            outcome:
                InitialWorkerOutcome::Resolved {
                    result: WorkerStartResult::Unavailable { attempt, .. },
                },
        } => assert_eq!(attempt.creation(), worker),
        _ => panic!("initialization stop produced the wrong owner result"),
    }
}

#[test]
fn worker_stop_before_initialization_rejection_drains_without_shutdown() {
    let (mut proxy, initialization) = awaiting_initialization(Worker(96), Endpoint(196));
    let worker = initialization.worker();
    let worker_stopped = ChildStopped::new(worker.creation(), Ok(Exit::Normal), Instant::now());
    let waiting_for_initialization = proxy
        .on(worker_stopped)
        .expect("the proxy retains its worker's stop while initialization is pending");
    assert!(waiting_for_initialization.sends.worker_shutdowns.is_empty());

    let worker_unavailable = proxy
        .on(
            initialization.resolve(WorkerInitializationOutcome::EffectsRejected(
                WorkerInitializationFailure::EffectsRejected,
            )),
        )
        .expect("initialization rejection returns the already stopped worker");
    let result = initial_worker_result(
        worker_unavailable
            .sends
            .owner_outcomes
            .into_requests()
            .pop()
            .expect("the proxy owner receives the unavailable worker")
            .into_inner(),
    );
    let WorkerStartResult::Unavailable { attempt, drain } = result else {
        panic!("the stopped worker became available");
    };
    assert_eq!(attempt, worker);
    let ProxyDrain::InitializationRejected {
        failure,
        shutdown,
        stopped,
    } = drain
    else {
        panic!("the proxy lost the initialization rejection");
    };
    assert_eq!(failure, WorkerInitializationFailure::EffectsRejected);
    assert!(shutdown.is_none());
    assert_eq!(stopped, worker_stopped);
}

#[test]
fn initialization_return_keeps_both_worker_stop_observations() {
    let (mut proxy, initialization) = awaiting_initialization(Worker(97), Endpoint(197));
    let worker = initialization.worker();
    let first_observation_at = Instant::now();
    let proxy_observation =
        ChildStopped::new(worker.creation(), Ok(Exit::Normal), first_observation_at);
    let host_observation = ChildStopped::new(
        worker.creation(),
        Ok(Exit::Normal),
        first_observation_at + Duration::from_nanos(1),
    );
    let waiting_for_initialization = proxy
        .on(proxy_observation)
        .expect("the proxy retains its direct worker observation");
    assert!(waiting_for_initialization.sends.owner_outcomes.is_empty());

    let worker_unavailable = proxy
        .on(initialization.resolve(WorkerInitializationOutcome::Stopped(host_observation)))
        .expect("the initialization host returns its own worker observation");
    let result = initial_worker_result(
        worker_unavailable
            .sends
            .owner_outcomes
            .into_requests()
            .pop()
            .expect("the proxy owner receives the unavailable worker")
            .into_inner(),
    );
    let WorkerStartResult::Unavailable { attempt, drain } = result else {
        panic!("the stopped worker became available");
    };
    assert_eq!(attempt, worker);
    let ProxyDrain::InitializationStopped { observed, returned } = drain else {
        panic!("the proxy lost one worker stop observation");
    };
    assert_eq!(observed, Some(proxy_observation));
    assert_eq!(returned, host_observation);
}

#[test]
fn earlier_worker_stop_prevents_readiness_after_initialization_succeeds() {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(Worker(33)))
        .expect("initial worker start is total");
    let creation = started
        .creates
        .into_iter()
        .next()
        .expect("one worker creation is staged");
    let worker = creation.id();
    let settled = created_worker(creation, Endpoint(79));
    let committed = proxy
        .on(settled)
        .expect("committed creation enters initialization");
    let request = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .expect("the child host receives one initialization request");
    let stopped = ChildStopped::new(worker, Ok(Exit::Normal), Instant::now());
    let waiting = proxy
        .on(stopped)
        .expect("the matching stop waits for initialization");
    assert!(waiting.sends.owner_outcomes.is_empty());
    let completed = proxy
        .on(request.resolve(WorkerInitializationOutcome::Ready))
        .expect("initialization after worker stop is a total transition");

    assert_eq!(proxy.definition().phase(), ProxyPhase::EmptyAfter);
    match completed
        .sends
        .owner_outcomes
        .into_iter()
        .next()
        .expect("the owner receives one stopped-before-ready result")
        .into_inner()
    {
        ProxyOutcome::Initial {
            outcome:
                InitialWorkerOutcome::Resolved {
                    result: WorkerStartResult::Unavailable { attempt, drain },
                },
        } => {
            assert_eq!(attempt.creation(), worker);
            let ProxyDrain::InitializationCompleted { stopped } = drain else {
                panic!("the drain lost the exact stop");
            };
            assert_eq!(stopped.child, worker);
        }
        _ => panic!("initialization after stop produced the wrong owner result"),
    }
}

#[test]
fn initialization_result_sent_to_another_proxy_is_returned_unchanged() {
    let (mut target, expected) = awaiting_initialization(Worker(33), Endpoint(82));
    let (_source, foreign) = awaiting_initialization(Worker(34), Endpoint(83));
    let foreign_worker = foreign.worker();
    let rejected = target
        .on(foreign.resolve(WorkerInitializationOutcome::Ready))
        .expect("foreign initialization is a total diagnostic transition");
    assert_eq!(target.definition().phase(), ProxyPhase::Initializing);
    assert!(rejected.sends.owner_outcomes.is_empty());
    match rejected
        .sends
        .diagnostics
        .into_iter()
        .next()
        .expect("one foreign initialization is returned")
        .into_inner()
    {
        ProxyDiagnostic::UnexpectedWorkerInitialization {
            phase,
            initialization,
        } => {
            assert_eq!(phase, ProxyPhase::Initializing);
            match initialization {
                WorkerInitializationReport::Ready { worker, .. } => {
                    assert_eq!(worker, foreign_worker);
                }
                _ => panic!("foreign initialization changed its result"),
            }
        }
        _ => panic!("foreign initialization produced the wrong diagnostic"),
    }

    let accepted = target
        .on(expected.resolve(WorkerInitializationOutcome::Ready))
        .expect("the target retains its exact initialization");
    assert!(accepted.sends.diagnostics.is_empty());
    assert_eq!(accepted.sends.owner_outcomes.len(), 1);
    assert_eq!(target.definition().phase(), ProxyPhase::Ready);
}

#[test]
fn equal_worker_values_and_endpoints_do_not_share_initialization_authority() {
    let (mut target, expected) = awaiting_initialization(Worker(41), Endpoint(91));
    let (mut source, foreign) = awaiting_initialization(Worker(41), Endpoint(91));
    let foreign_worker = foreign.worker();
    assert_ne!(expected.worker(), foreign_worker);

    let rejected = target
        .on(foreign.resolve(WorkerInitializationOutcome::Ready))
        .expect("foreign initialization is a total diagnostic transition");
    assert_eq!(target.definition().phase(), ProxyPhase::Initializing);
    assert!(matches!(rejected.become_, Step::Continue));
    assert!(rejected.creates.is_empty());
    assert!(rejected.sends.worker_observations.is_empty());
    assert!(rejected.sends.worker_initializations.is_empty());
    assert!(rejected.sends.worker_shutdowns.is_empty());
    assert!(rejected.sends.worker_deliveries.is_empty());
    assert!(rejected.sends.owner_outcomes.is_empty());
    assert_eq!(rejected.sends.diagnostics.len(), 1);

    let returned = match rejected
        .sends
        .diagnostics
        .into_iter()
        .next()
        .expect("the exact foreign initialization is returned")
        .into_inner()
    {
        ProxyDiagnostic::UnexpectedWorkerInitialization {
            phase,
            initialization,
        } => {
            assert_eq!(phase, ProxyPhase::Initializing);
            match &initialization {
                WorkerInitializationReport::Ready { worker, .. } => {
                    assert_eq!(worker, &foreign_worker);
                }
                _ => panic!("foreign initialization changed report variant"),
            }
            initialization
        }
        _ => panic!("foreign initialization changed diagnostic category"),
    };
    let accepted_by_source = source
        .on(returned)
        .expect("the original owner accepts the returned initialization");
    assert!(accepted_by_source.sends.diagnostics.is_empty());
    assert_eq!(source.definition().phase(), ProxyPhase::Ready);

    let accepted_by_target = target
        .on(expected.resolve(WorkerInitializationOutcome::Ready))
        .expect("the target retains its own exact initialization");
    assert!(accepted_by_target.sends.diagnostics.is_empty());
    assert_eq!(target.definition().phase(), ProxyPhase::Ready);
}

#[test]
fn host_rejection_keeps_worker_and_initialization_actions_together() {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(Worker(5)))
        .expect("initial worker start is total");
    let creation = started
        .creates
        .into_iter()
        .next()
        .expect("one worker creation is staged");
    let settled = worker_creation_result(ChildCreationOutcome::HostRejected {
        creation: RoutedCreation::new(creation, 505),
        initialization: Actions::cont(),
        reason: CreationRejection::EnvironmentFailed,
    });

    let rejected = proxy
        .on(settled)
        .expect("host rejection is a total proxy transition");
    match rejected
        .sends
        .owner_outcomes
        .into_iter()
        .next()
        .expect("the owner receives the complete host rejection")
        .into_inner()
    {
        ProxyOutcome::Initial {
            outcome:
                InitialWorkerOutcome::Resolved {
                    result:
                        WorkerStartResult::CreationRejected {
                            rejection: WorkerCreationRejection::HostRejected { recovery, reason },
                            stopped: None,
                        },
                },
        } => {
            let (worker, initialization) = recovery.into_retirement();
            assert_eq!(worker, Worker(5));
            assert_eq!(reason, CreationRejection::EnvironmentFailed);
            assert!(initialization.creates.is_empty());
        }
        _ => panic!("unexpected proxy outcome"),
    }
}

#[test]
fn stop_before_creation_rejection_returns_one_complete_contradiction() {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(Worker(13)))
        .expect("initial worker start is total");
    let worker_id = started
        .creates
        .iter()
        .next()
        .expect("one worker creation is staged")
        .id();
    let creations = started.creates;
    let stopped = ChildStopped::new(worker_id, Ok(Exit::Normal), Instant::now());

    let waiting = proxy
        .on(stopped)
        .expect("a matching stop waits for creation settlement");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Creating);
    assert!(waiting.sends.worker_observations.is_empty());
    assert!(waiting.sends.owner_outcomes.is_empty());
    assert!(waiting.sends.diagnostics.is_empty());

    let settled = CreationsSettled::new(CreationSettlement::Rejected {
        creations,
        reason: ChildNamespaceExhausted,
    });
    let contradicted = proxy
        .on(settled)
        .expect("rejection after a stop retains both inputs");
    assert_eq!(proxy.definition().phase(), ProxyPhase::EmptyInitial);
    match contradicted
        .sends
        .owner_outcomes
        .into_iter()
        .next()
        .expect("the owner receives one complete contradiction")
        .into_inner()
    {
        ProxyOutcome::Initial {
            outcome:
                InitialWorkerOutcome::Resolved {
                    result:
                        WorkerStartResult::CreationRejected {
                            rejection: WorkerCreationRejection::NamespaceExhausted { worker },
                            stopped: Some(stopped),
                        },
                },
        } => {
            assert_eq!(stopped.child, worker_id);
            assert_eq!(stopped.outcome, Ok(Exit::Normal));
            assert_eq!(worker, Worker(13));
        }
        _ => panic!("unexpected proxy outcome"),
    }
}

#[test]
fn stop_before_committed_creation_remains_owned_during_initialization() {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(Worker(17)))
        .expect("initial worker start is total");
    let creation = started
        .creates
        .into_iter()
        .next()
        .expect("one worker creation is staged");
    let worker_id = creation.id();
    let stopped = ChildStopped::new(worker_id, Ok(Exit::Normal), Instant::now());
    let waiting = proxy
        .on(stopped)
        .expect("a matching stop waits for creation settlement");
    assert!(waiting.sends.owner_outcomes.is_empty());

    let settled = created_worker(creation, Endpoint(37));
    let committed = proxy
        .on(settled)
        .expect("committed creation retains the earlier stop");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Initializing);
    assert!(committed.sends.worker_observations.is_empty());
    assert_eq!(committed.sends.worker_initializations.len(), 1);
    worker_initialization(&committed.sends.worker_initializations[0]);
    assert!(committed.sends.owner_outcomes.is_empty());
    assert!(committed.sends.diagnostics.is_empty());

    let request = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .expect("the child host receives one initialization request");
    let expected_worker = request.worker();
    let expected_initialization = request.initialization();
    match request.resolve(WorkerInitializationOutcome::Stopped(stopped)) {
        WorkerInitializationReport::Stopped {
            worker,
            initialization,
            stopped: returned,
        } => {
            assert_eq!(worker, expected_worker);
            assert_eq!(initialization, expected_initialization);
            assert_eq!(returned.child, worker_id);
            assert_eq!(returned.outcome, Ok(Exit::Normal));
        }
        _ => panic!("stopped initialization returned readiness"),
    }
}

#[test]
fn committed_creation_then_stop_remains_owned_during_initialization() {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(Worker(18)))
        .expect("initial worker start is total");
    let creation = started
        .creates
        .into_iter()
        .next()
        .expect("one worker creation is staged");
    let worker = creation.id();
    let settled = created_worker(creation, Endpoint(41));
    let committed = proxy
        .on(settled)
        .expect("committed creation enters initialization");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Initializing);
    assert!(committed.sends.owner_outcomes.is_empty());

    let stopped = ChildStopped::new(worker, Ok(Exit::Normal), Instant::now());
    let waiting = proxy
        .on(stopped)
        .expect("the matching stop joins the unresolved initialization");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Initializing);
    assert!(waiting.sends.worker_observations.is_empty());
    assert!(waiting.sends.owner_outcomes.is_empty());
    assert!(waiting.sends.diagnostics.is_empty());
}

#[test]
fn foreign_and_duplicate_worker_stops_are_diagnostics_without_state_change() {
    let initialized = StableProxy::new()
        .initialize()
        .expect("proxy initialization is pure");
    let mut proxy = initialized.behavior;
    let started = proxy
        .on(ProxyControl::start(Worker(19)))
        .expect("initial worker start is total");
    assert_eq!(started.sends.worker_observations.len(), 1);
    let worker = started
        .creates
        .into_iter()
        .next()
        .expect("one worker creation is staged")
        .id();
    let mut foreign_workers = CreationSequence::new();
    let _first_worker = foreign_workers
        .issue()
        .expect("the foreign sequence issues its first worker ID");
    let foreign_worker = foreign_workers
        .issue()
        .expect("the foreign sequence issues a distinct worker ID");

    let foreign = ChildStopped::new(foreign_worker, Ok(Exit::Normal), Instant::now());
    let rejected = proxy
        .on(foreign)
        .expect("foreign stop is returned as a diagnostic");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Creating);
    match rejected
        .sends
        .diagnostics
        .into_iter()
        .next()
        .expect("one foreign stop is returned")
        .into_inner()
    {
        ProxyDiagnostic::UnexpectedWorkerStop { phase, stopped } => {
            assert_eq!(phase, ProxyPhase::Creating);
            assert_eq!(stopped.child, foreign_worker);
        }
        _ => panic!("unexpected proxy diagnostic"),
    }

    let stopped = ChildStopped::new(worker, Ok(Exit::Normal), Instant::now());
    let waiting = proxy
        .on(stopped)
        .expect("matching stop remains stored while creation is unresolved");
    assert!(waiting.sends.diagnostics.is_empty());
    let duplicate = proxy
        .on(stopped)
        .expect("duplicate stop is returned as a diagnostic");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Creating);
    match duplicate
        .sends
        .diagnostics
        .into_iter()
        .next()
        .expect("one duplicate stop is returned")
        .into_inner()
    {
        ProxyDiagnostic::UnexpectedWorkerStop { phase, stopped } => {
            assert_eq!(phase, ProxyPhase::Creating);
            assert_eq!(stopped.child, worker);
        }
        _ => panic!("unexpected proxy diagnostic"),
    }
}

#[test]
fn contradictory_worker_stop_in_own_initialization_report_drains_or_settles_without_stranding() {
    let mut foreign_creations = CreationSequence::new();
    let _reserved = foreign_creations
        .issue()
        .expect("the foreign sequence issues its first creation ID");
    let foreign_child = foreign_creations
        .issue()
        .expect("the foreign sequence issues a distinct creation ID");
    let now = Instant::now();

    // 1. Contradictory report arrives first (`stopped: None`): diagnoses the report, recalls the
    //    live worker, and settles the failed initial start once own stop and recall return.
    {
        let (mut proxy, request) = awaiting_initialization(Worker(51), Endpoint(101));
        let own_worker = request.worker().creation();
        let foreign_stop = ChildStopped::new(foreign_child, Ok(Exit::Normal), now);
        let contradicted = proxy
            .on(request.resolve(WorkerInitializationOutcome::Stopped(foreign_stop)))
            .expect("contradictory own initialization report is total");
        assert_eq!(proxy.definition().phase(), ProxyPhase::ReturningWorker);
        assert!(contradicted.sends.owner_outcomes.is_empty());
        assert_eq!(contradicted.sends.diagnostics.len(), 1);
        match contradicted
            .sends
            .diagnostics
            .into_iter()
            .next()
            .expect("one contradictory initialization diagnostic")
            .into_inner()
        {
            ProxyDiagnostic::UnexpectedWorkerInitialization {
                phase,
                initialization: WorkerInitializationReport::Stopped { stopped, .. },
            } => {
                assert_eq!(phase, ProxyPhase::Initializing);
                assert_eq!(stopped.child, foreign_child);
            }
            _ => panic!("unexpected proxy diagnostic for contradictory stop"),
        }
        let recall = contradicted
            .sends
            .worker_shutdowns
            .into_requests()
            .pop()
            .expect("live worker receives shutdown after spent contradictory initialization");

        let own_stop = ChildStopped::new(own_worker, Ok(Exit::Normal), now);
        let after_stop = proxy.on(own_stop).expect("own worker stop is accepted");
        assert!(after_stop.sends.owner_outcomes.is_empty());
        assert!(after_stop.sends.diagnostics.is_empty());

        let settled = proxy
            .on(EstablishedShutdownResolved::accepted(recall.id))
            .expect("recall settlement completes failed initialization");
        assert_eq!(proxy.definition().phase(), ProxyPhase::EmptyAfter);
        assert!(settled.sends.diagnostics.is_empty());
        match settled
            .sends
            .owner_outcomes
            .into_iter()
            .next()
            .expect("owner receives unavailable initial outcome")
            .into_inner()
        {
            ProxyOutcome::Initial {
                outcome:
                    InitialWorkerOutcome::Resolved {
                        result: WorkerStartResult::Unavailable { attempt, drain },
                    },
            } => {
                assert_eq!(attempt.creation(), own_worker);
                match drain {
                    ProxyDrain::InitializationRejected {
                        failure,
                        shutdown: Some(resolved),
                        stopped,
                    } => {
                        assert_eq!(failure, WorkerInitializationFailure::InterpreterCorrupt);
                        assert_eq!(resolved.id(), recall.id);
                        assert_eq!(stopped.child, own_worker);
                    }
                    _ => panic!("contradictory stop lost corrupt initialization drain"),
                }
            }
            _ => panic!("unexpected owner outcome"),
        }
    }

    // 2. Own stop arrives first (`stopped: Some(own_stop)`), then contradictory report: diagnoses
    //    the report and immediately settles the failed initial start without recalling a dead worker.
    {
        let (mut proxy, request) = awaiting_initialization(Worker(52), Endpoint(102));
        let own_worker = request.worker().creation();
        let own_stop = ChildStopped::new(own_worker, Ok(Exit::Normal), now);
        let waiting = proxy
            .on(own_stop)
            .expect("early own stop waits for initialization");
        assert!(waiting.sends.owner_outcomes.is_empty());
        assert!(waiting.sends.diagnostics.is_empty());

        let foreign_stop = ChildStopped::new(foreign_child, Ok(Exit::Normal), now);
        let settled = proxy
            .on(request.resolve(WorkerInitializationOutcome::Stopped(foreign_stop)))
            .expect("contradictory report after own stop settles at once");
        assert_eq!(proxy.definition().phase(), ProxyPhase::EmptyAfter);
        assert!(settled.sends.worker_shutdowns.is_empty());
        assert_eq!(settled.sends.diagnostics.len(), 1);
        match settled
            .sends
            .owner_outcomes
            .into_iter()
            .next()
            .expect("owner receives unavailable initial outcome")
            .into_inner()
        {
            ProxyOutcome::Initial {
                outcome:
                    InitialWorkerOutcome::Resolved {
                        result: WorkerStartResult::Unavailable { attempt, drain },
                    },
            } => {
                assert_eq!(attempt.creation(), own_worker);
                match drain {
                    ProxyDrain::InitializationRejected {
                        failure,
                        shutdown: None,
                        stopped,
                    } => {
                        assert_eq!(failure, WorkerInitializationFailure::InterpreterCorrupt);
                        assert_eq!(stopped.child, own_worker);
                    }
                    _ => panic!("contradictory stop after own stop lost corrupt drain"),
                }
            }
            _ => panic!("unexpected owner outcome"),
        }
    }

    // 3. Shutdown requested while initializing (`Departing` and `WaitingForInitialization`), then
    //    contradictory report: diagnoses the report and terminates once own stop and recall settle.
    {
        let (mut proxy, request) = awaiting_initialization(Worker(53), Endpoint(103));
        let own_worker = request.worker().creation();
        let closing = proxy
            .on(ProxyControl::shutdown())
            .expect("owner shutdown begins worker departure");
        let recall = closing
            .sends
            .worker_shutdowns
            .into_requests()
            .pop()
            .expect("running worker is recalled");
        let foreign_stop = ChildStopped::new(foreign_child, Ok(Exit::Normal), now);
        let contradicted = proxy
            .on(request.resolve(WorkerInitializationOutcome::Stopped(foreign_stop)))
            .expect("contradictory report during shutdown departure is diagnosed");
        assert_eq!(contradicted.sends.diagnostics.len(), 1);
        assert!(matches!(contradicted.become_, Step::Continue));

        let after_recall = proxy
            .on(EstablishedShutdownResolved::accepted(recall.id))
            .expect("recall settles while waiting for own stop");
        assert!(matches!(after_recall.become_, Step::Continue));

        let terminal = proxy
            .on(ChildStopped::new(own_worker, Ok(Exit::Normal), now))
            .expect("own stop finishes proxy shutdown");
        assert_eq!(proxy.definition().phase(), ProxyPhase::Stopped);
        assert!(matches!(terminal.become_, Step::Stop(_)));
    }
    {
        let (mut proxy, request) = awaiting_initialization(Worker(54), Endpoint(104));
        let own_worker = request.worker().creation();
        let _early_stop = proxy
            .on(ChildStopped::new(own_worker, Ok(Exit::Normal), now))
            .expect("early own stop recorded");
        let closing = proxy
            .on(ProxyControl::shutdown())
            .expect("owner shutdown waits only for pending initialization");
        assert!(closing.sends.worker_shutdowns.is_empty());
        assert!(matches!(closing.become_, Step::Continue));

        let foreign_stop = ChildStopped::new(foreign_child, Ok(Exit::Normal), now);
        let terminal = proxy
            .on(request.resolve(WorkerInitializationOutcome::Stopped(foreign_stop)))
            .expect("contradictory report closes waiting shutdown");
        assert_eq!(terminal.sends.diagnostics.len(), 1);
        assert_eq!(proxy.definition().phase(), ProxyPhase::Stopped);
        assert!(matches!(terminal.become_, Step::Stop(_)));
    }
}
