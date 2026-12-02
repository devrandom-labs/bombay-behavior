//! One stable service identity backed by at most one exact worker.

use core::mem;
use core::ops::ControlFlow;

use behavior::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorAddr, BehaviorBase, BirthMode,
    Births, ChildCreationProduct, ChildHead, CreateChild, CreationSequence, Creations,
    CreationsSettled, EndpointAddress, EstablishedDelivery, EstablishedRecipient, Here,
    InjectEvent, InterpreterRequests, Never, Protocol, ReportToParent, SendEffects,
    SendSettlements, User,
};

use crate::{
    ChildStopped, EstablishedShutdownResolved, ObserveChild, ShutdownEstablished,
    ShutdownRequested, StopOnShutdown,
};

mod effects;
mod operation;
mod protocol;
mod state;
mod worker;

use super::worker::WorkerAttempt;
use super::worker::WorkerStartupGrant;
use super::worker::{ImmediateStartup, StartWorker, StartupPlan, StartupRejection, WorkerStartup};
use super::worker::{
    InitializationAttempt, InitializeWorker, StartupPermit, WorkerInitializationFailure,
    WorkerInitializationReport,
};
pub use effects::ProxyEffects;
pub(crate) use operation::{
    BufferedInitialReports, BufferedReplacementReports, InitialInputResolution,
    PendingInitialInput, PendingReplacementInput, ProxyOperationId, ProxyOperationWitness,
    ReplacementInputResolution, ReplacementReportMode,
};
pub use operation::{ProxyControlAdmission, ProxyInputReceipt, ProxyInputResult, ProxyOperation};
pub use protocol::{
    InitialWorkerOutcome, ProxyControl, ProxyDiagnostic, ProxyDrain, ProxyOutcome, ProxyPhase,
    ReplacementOutcome,
};
use protocol::{ProxyCommand, ProxyEvent};
use state::{
    PreReadyFailure, PredecessorReturn, PredecessorShutdown, ProxyReplacement, ProxyRetirement,
    ProxyShutdown, ProxyState, ReplacementCompletion, StartupDuringDeparture, StartupProgress,
    WorkerInitializationRetirement, WorkerInitializationShutdown, WorkerStart, WorkerStartKind,
    WorkerStartPhase, WorkerStartRetirement, WorkerStartupRetirement, WorkerStartupShutdown,
};
pub use worker::WorkerStartResult;
use worker::{CurrentWorker, PendingWorker, StoppedWorker, WorkerCreation, WorkerStopping};

/// One stable service identity backed by zero or one exact current worker.
pub struct StableProxy<W, P>
where
    W: Behavior,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
{
    state: ProxyState<W, P>,
    creations: CreationSequence,
}

impl<W> StableProxy<W, ImmediateStartup>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    /// Construct an empty proxy for workers needing no startup work.
    #[must_use]
    pub const fn immediate() -> Self {
        Self::dormant()
    }
}

impl<W, P> StableProxy<W, P>
where
    W: Behavior,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
{
    const fn dormant() -> Self {
        Self {
            state: ProxyState::Dormant,
            creations: CreationSequence::new(),
        }
    }

    /// Construct an empty proxy whose worker submission supplies a startup plan.
    ///
    /// Construction starts no worker and performs no runtime effect. Readiness
    /// follows only after fresh creation, initialization and startup succeed.
    #[must_use]
    pub const fn new() -> Self {
        Self::dormant()
    }

    /// Project the current lifecycle phase without exposing worker authority.
    #[must_use]
    pub const fn phase(&self) -> ProxyPhase {
        self.state.phase()
    }
}

#[cfg(test)]
mod shutdown_ownership_tests {
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::{Duration, Instant};

    use core::ops::ControlFlow;

    use behavior::{
        Actions, ActiveTurn, Address, Behavior, BehaviorActed, CreationSequence, EndpointAddress,
        EstablishedActor, Never, NoBirths, Protocol, User,
    };

    use crate::{ChildStopped, Exit, StopOnShutdown};

    use super::{
        CurrentWorker, ImmediateStartup, InitializationAttempt, StableProxy, WorkerAttempt,
        WorkerInitializationRetirement, WorkerInitializationShutdown, WorkerStopping,
    };

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct SearchAddress;

    impl Address for SearchAddress {
        type Nonce = u64;
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct SearchEndpoint;

    struct SearchInstalled<B: Behavior> {
        endpoint: SearchEndpoint,
        control: mpsc::Sender<B::Event>,
        inbox: Arc<Mutex<mpsc::Receiver<B::Event>>>,
    }

    impl<B: Behavior> Clone for SearchInstalled<B> {
        fn clone(&self) -> Self {
            Self {
                endpoint: self.endpoint,
                control: self.control.clone(),
                inbox: Arc::clone(&self.inbox),
            }
        }
    }

    impl<B: Behavior> SearchInstalled<B> {
        fn new(endpoint: SearchEndpoint) -> Self {
            let (control, inbox) = mpsc::channel();
            Self {
                endpoint,
                control,
                inbox: Arc::new(Mutex::new(inbox)),
            }
        }
    }

    impl EndpointAddress for SearchAddress {
        type Established<P>
            = SearchEndpoint
        where
            P: Protocol<Addr = Self>;

        type Installed<B>
            = SearchInstalled<B>
        where
            B: Behavior<Protocol: Protocol<Addr = Self>>;

        fn recipient<B>(installed: &Self::Installed<B>) -> SearchEndpoint
        where
            B: Behavior<Protocol: Protocol<Addr = Self>>,
        {
            installed.endpoint
        }
    }

    struct SearchWorker;

    impl Protocol for SearchWorker {
        type Addr = SearchAddress;
        type Msg = ();
    }

    impl Behavior for SearchWorker {
        type Protocol = Self;
        type Event = User<SearchAddress, ()>;
        type Sends = Vec<Never>;
        type Ph = Never;
        type Error = Never;
        type Birth = NoBirths;

        fn transition(&mut self, _: ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
            Ok(Actions::cont())
        }
    }

    #[test]
    fn initialization_and_proxy_stops_remain_separately_owned_during_shutdown() {
        let mut creations = CreationSequence::new();
        let creation = creations
            .issue()
            .unwrap_or_else(|| panic!("the first worker creation is available"));
        let worker = WorkerAttempt::issued(creation);
        let initialization = InitializationAttempt::issued(&worker);
        let current = CurrentWorker {
            attempt: worker.clone(),
            initialization: initialization.clone(),
            actor: EstablishedActor::<StopOnShutdown<SearchWorker>>::issued(SearchInstalled::new(
                SearchEndpoint,
            )),
        };
        let (departing, _shutdown) = WorkerStopping::begin(current);
        let proxy_stop = ChildStopped::new(creation, Ok(Exit::Normal), Instant::now());
        let initialization_stop = ChildStopped::new(
            creation,
            Ok(Exit::Normal),
            proxy_stop.at + Duration::from_nanos(1),
        );
        let departing = match departing.worker_stopped(proxy_stop) {
            Ok(ControlFlow::Continue(departing)) => departing,
            Ok(ControlFlow::Break(_)) => panic!("shutdown has not settled"),
            Err(_) => panic!("the proxy stop belongs to the current worker"),
        };

        let retained = StableProxy::<SearchWorker, ImmediateStartup>::retain_initialization_stop(
            departing,
            worker,
            initialization,
            ImmediateStartup,
            initialization_stop,
        );
        let shutdown = match retained {
            Ok(ControlFlow::Continue(shutdown)) => shutdown,
            Ok(ControlFlow::Break(_)) => panic!("shutdown still awaits its settlement"),
            Err(_) => panic!("the initialization stop belongs to the current worker"),
        };
        let WorkerInitializationShutdown::Departing {
            initialization:
                Some(WorkerInitializationRetirement::Stopped {
                    initialization_stop: Some(retained_stop),
                    ..
                }),
            departure,
        } = shutdown
        else {
            panic!("both stop values remain in the current shutdown state");
        };

        assert_eq!(departure.stopped(), Some(&proxy_stop));
        assert_eq!(retained_stop, initialization_stop);
    }

    #[test]
    fn initialization_stop_occupies_the_worker_stop_slot_once() {
        let mut creations = CreationSequence::new();
        let creation = creations
            .issue()
            .unwrap_or_else(|| panic!("the first worker creation is available"));
        let worker = WorkerAttempt::issued(creation);
        let initialization = InitializationAttempt::issued(&worker);
        let current = CurrentWorker {
            attempt: worker.clone(),
            initialization: initialization.clone(),
            actor: EstablishedActor::<StopOnShutdown<SearchWorker>>::issued(SearchInstalled::new(
                SearchEndpoint,
            )),
        };
        let (departing, _shutdown) = WorkerStopping::begin(current);
        let initialization_stop = ChildStopped::new(creation, Ok(Exit::Normal), Instant::now());

        let retained = StableProxy::<SearchWorker, ImmediateStartup>::retain_initialization_stop(
            departing,
            worker,
            initialization,
            ImmediateStartup,
            initialization_stop,
        );
        let shutdown = match retained {
            Ok(ControlFlow::Continue(shutdown)) => shutdown,
            Ok(ControlFlow::Break(_)) => panic!("shutdown still awaits its settlement"),
            Err(_) => panic!("the initialization stop belongs to the current worker"),
        };
        let WorkerInitializationShutdown::Departing {
            initialization:
                Some(WorkerInitializationRetirement::Stopped {
                    initialization_stop: None,
                    ..
                }),
            departure,
        } = shutdown
        else {
            panic!("the initialization stop occupies one ownership slot");
        };

        assert_eq!(departure.stopped(), Some(&initialization_stop));
    }
}

impl<W, P> BehaviorBase for StableProxy<W, P>
where
    W: Behavior,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
{
    type Base = Self;

    fn base(&self) -> &Self::Base {
        self
    }
}

impl<W, P> StableProxy<W, P>
where
    W: Behavior,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as Address>::Nonce: Copy + Eq,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    <StopOnShutdown<W> as Behavior>::Sends: SendSettlements,
    <W::Birth as BirthMode>::Child: ChildCreationProduct<BehaviorAddr<W>, ChildHead>,
    EstablishedRecipient<W::Protocol>: Send,
{
    fn accept(
        current: StableProxy<W, P>,
        event: ProxyEvent<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match event {
            ProxyEvent::Service(service) => Self::service(current, service),
            ProxyEvent::Owner(control) => Self::owner(current, control),
            ProxyEvent::WorkerCreationsSettled(workers) => Self::workers_created(current, workers),
            ProxyEvent::WorkerInitialization(initialization) => {
                Self::worker_initialized(current, initialization)
            }
            ProxyEvent::WorkerStartupReported(startup) => {
                Self::settle_worker_startup(current, startup)
            }
            ProxyEvent::WorkerShutdownResolved(shutdown) => {
                Self::worker_shutdown_resolved(current, shutdown)
            }
            ProxyEvent::WorkerStopped(stopped) => Self::worker_stopped(current, stopped),
        }
    }

    fn admit_startup(
        progress: &StartupProgress<W, P>,
        input: WorkerStartup<W, P>,
    ) -> Result<WorkerStartup<W, P>, WorkerStartup<W, P>> {
        let expected = match progress {
            StartupProgress::WaitingForStart(attempt) | StartupProgress::Running(attempt) => {
                attempt
            }
        };
        if input.attempt() == expected {
            Ok(input)
        } else {
            Err(input)
        }
    }

    fn service(
        current: StableProxy<W, P>,
        service: User<BehaviorAddr<W>, <W::Protocol as Protocol>::Msg>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match current.state {
            ProxyState::Ready { worker } => {
                let delivery = EstablishedDelivery::new(worker.actor.recipient(), service.message);
                (
                    StableProxy {
                        state: ProxyState::Ready { worker },
                        creations: current.creations,
                    },
                    Actions::send(ProxyEffects {
                        worker_observations: InterpreterRequests::empty(),
                        worker_initializations: InterpreterRequests::empty(),
                        worker_startups: InterpreterRequests::empty(),
                        worker_shutdowns: InterpreterRequests::empty(),
                        worker_deliveries: vec![delivery],
                        owner_outcomes: InterpreterRequests::empty(),
                        diagnostics: InterpreterRequests::empty(),
                    }),
                )
            }
            state => {
                let outcome = ProxyOutcome::Unavailable {
                    sender: service.from,
                    phase: state.phase(),
                    command: service.message,
                };
                (
                    StableProxy {
                        state,
                        creations: current.creations,
                    },
                    Self::report(outcome),
                )
            }
        }
    }

    fn owner(
        current: StableProxy<W, P>,
        control: ProxyControl<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match control.command {
            ProxyCommand::Start(submission) => {
                Self::start_initial(current, submission.worker, submission.startup)
            }
            ProxyCommand::Replace(submission) => {
                Self::replace_worker(current, submission.worker, submission.startup)
            }
            ProxyCommand::Shutdown => Self::owner_shutdown(current),
        }
    }

    fn start_initial(
        current: StableProxy<W, P>,
        worker: W,
        startup: P,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match current.state {
            ProxyState::Dormant => Self::begin_initial(current.creations, worker, startup),
            state => {
                let phase = state.phase();
                let outcome = ProxyOutcome::Initial {
                    outcome: InitialWorkerOutcome::Overlap {
                        worker,
                        startup,
                        phase,
                    },
                };
                (
                    StableProxy {
                        state,
                        creations: current.creations,
                    },
                    Self::report(outcome),
                )
            }
        }
    }

    fn begin_initial(
        mut creations: CreationSequence,
        worker: W,
        startup: P,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match PendingWorker::birth(&mut creations, worker, startup) {
            Ok((pending_worker, creation)) => {
                let observation = ObserveChild::new(pending_worker.creation());
                (
                    StableProxy {
                        state: ProxyState::Starting(WorkerStart {
                            kind: WorkerStartKind::Initial,
                            phase: WorkerStartPhase::Creating {
                                worker: pending_worker,
                                stopped: None,
                            },
                        }),
                        creations,
                    },
                    Actions::new(
                        ProxyEffects {
                            worker_observations: InterpreterRequests::one(observation),
                            worker_initializations: InterpreterRequests::empty(),
                            worker_startups: InterpreterRequests::empty(),
                            worker_shutdowns: InterpreterRequests::empty(),
                            worker_deliveries: Vec::new(),
                            owner_outcomes: InterpreterRequests::empty(),
                            diagnostics: InterpreterRequests::empty(),
                        },
                        Creations::one(creation),
                        behavior::Step::Continue,
                    ),
                )
            }
            Err((worker, startup)) => (
                StableProxy {
                    state: ProxyState::Dormant,
                    creations,
                },
                Self::report(ProxyOutcome::Initial {
                    outcome: InitialWorkerOutcome::WorkerAttemptsExhausted { worker, startup },
                }),
            ),
        }
    }

    fn workers_created(
        current: StableProxy<W, P>,
        workers: CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match current.state {
            ProxyState::Starting(WorkerStart {
                kind,
                phase: WorkerStartPhase::Creating { worker, stopped },
            }) => match worker.created(workers, stopped) {
                WorkerCreation::Initializing {
                    worker,
                    startup,
                    stopped,
                } => Self::await_initialization(current.creations, kind, worker, startup, stopped),
                WorkerCreation::Rejected {
                    rejection,
                    startup,
                    stopped,
                } => Self::worker_creation_rejected(
                    current.creations,
                    kind,
                    WorkerStartResult::CreationRejected {
                        rejection,
                        startup,
                        stopped,
                    },
                ),
                WorkerCreation::Unexpected {
                    worker,
                    stopped,
                    workers,
                } => {
                    let phase = ProxyPhase::Creating;
                    (
                        StableProxy {
                            state: ProxyState::Starting(WorkerStart {
                                kind,
                                phase: WorkerStartPhase::Creating { worker, stopped },
                            }),
                            creations: current.creations,
                        },
                        Self::diagnose(ProxyDiagnostic::UnexpectedWorkerStart { phase, workers }),
                    )
                }
            },
            ProxyState::ShuttingDown(shutdown) => {
                Self::shutdown_workers_created(current.creations, shutdown, workers)
            }
            state => {
                let phase = state.phase();
                let diagnostic = ProxyDiagnostic::UnexpectedWorkerStart { phase, workers };
                (
                    StableProxy {
                        state,
                        creations: current.creations,
                    },
                    Self::diagnose(diagnostic),
                )
            }
        }
    }

    fn worker_stopped(
        current: StableProxy<W, P>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match current.state {
            ProxyState::Starting(start) => {
                Self::worker_start_stopped(current.creations, start, stopped)
            }
            ProxyState::Replacing(replacement) => {
                Self::replacement_worker_stopped(current.creations, replacement, stopped)
            }
            ProxyState::ShuttingDown(shutdown) => {
                Self::shutdown_worker_stopped(current.creations, shutdown, stopped)
            }
            ProxyState::Ready { worker } => match worker.admit_stop(stopped) {
                Ok(stopped) => (
                    StableProxy {
                        state: ProxyState::EmptyAfter {
                            previous: worker.attempt.clone(),
                        },
                        creations: current.creations,
                    },
                    Self::report(ProxyOutcome::WorkerStopped {
                        worker: worker.attempt,
                        stopped,
                    }),
                ),
                Err(stopped) => {
                    Self::unexpected_stop(current.creations, ProxyState::Ready { worker }, stopped)
                }
            },
            state => {
                let phase = state.phase();
                (
                    StableProxy {
                        state,
                        creations: current.creations,
                    },
                    Self::diagnose(ProxyDiagnostic::UnexpectedWorkerStop { phase, stopped }),
                )
            }
        }
    }

    fn worker_start_stopped(
        creations: CreationSequence,
        start: WorkerStart<W, P>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        let WorkerStart { kind, phase } = start;
        match phase {
            WorkerStartPhase::ReturningWorker { departure, failure } => {
                match departure.worker_stopped(stopped) {
                    Ok(ControlFlow::Continue(departure)) => (
                        StableProxy {
                            state: ProxyState::Starting(WorkerStart {
                                kind,
                                phase: WorkerStartPhase::ReturningWorker { departure, failure },
                            }),
                            creations,
                        },
                        Actions::cont(),
                    ),
                    Ok(ControlFlow::Break(StoppedWorker {
                        worker,
                        shutdown,
                        stopped,
                    })) => {
                        Self::worker_returned(creations, kind, worker, failure, shutdown, stopped)
                    }
                    Err((departure, input)) => Self::unexpected_stop(
                        creations,
                        ProxyState::Starting(WorkerStart {
                            kind,
                            phase: WorkerStartPhase::ReturningWorker { departure, failure },
                        }),
                        input,
                    ),
                }
            }
            phase => match Self::admit_pre_ready_stop(phase, stopped) {
                Ok(phase) => (
                    StableProxy {
                        state: ProxyState::Starting(WorkerStart { kind, phase }),
                        creations,
                    },
                    Actions::cont(),
                ),
                Err((phase, stopped)) => Self::unexpected_stop(
                    creations,
                    ProxyState::Starting(WorkerStart { kind, phase }),
                    stopped,
                ),
            },
        }
    }

    fn admit_pre_ready_stop(
        phase: WorkerStartPhase<W, P>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> Result<WorkerStartPhase<W, P>, (WorkerStartPhase<W, P>, ChildStopped<BehaviorAddr<W>>)>
    {
        match phase {
            WorkerStartPhase::Creating {
                worker,
                stopped: None,
            } => match worker.admit_stop(stopped) {
                Ok(stopped) => Ok(WorkerStartPhase::Creating {
                    worker,
                    stopped: Some(stopped),
                }),
                Err(stopped) => Err((
                    WorkerStartPhase::Creating {
                        worker,
                        stopped: None,
                    },
                    stopped,
                )),
            },
            WorkerStartPhase::Initializing {
                worker,
                stopped: None,
            } => match worker.admit_stop(stopped) {
                Ok(stopped) => Ok(WorkerStartPhase::Initializing {
                    worker,
                    stopped: Some(stopped),
                }),
                Err(stopped) => Err((
                    WorkerStartPhase::Initializing {
                        worker,
                        stopped: None,
                    },
                    stopped,
                )),
            },
            WorkerStartPhase::Starting {
                worker,
                progress,
                stopped: None,
            } => match worker.admit_stop(stopped) {
                Ok(stopped) => Ok(WorkerStartPhase::Starting {
                    worker,
                    progress,
                    stopped: Some(stopped),
                }),
                Err(stopped) => Err((
                    WorkerStartPhase::Starting {
                        worker,
                        progress,
                        stopped: None,
                    },
                    stopped,
                )),
            },
            phase => Err((phase, stopped)),
        }
    }

    fn unexpected_stop(
        creations: CreationSequence,
        state: ProxyState<W, P>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        let phase = state.phase();
        (
            StableProxy { state, creations },
            Self::diagnose(ProxyDiagnostic::UnexpectedWorkerStop { phase, stopped }),
        )
    }

    fn await_initialization(
        creations: CreationSequence,
        kind: WorkerStartKind<W>,
        worker: CurrentWorker<W>,
        startup: P,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        let request = InitializeWorker::<W, P>::new(
            worker.attempt.clone(),
            worker.initialization.clone(),
            worker.actor.recipient(),
            startup,
        );
        (
            StableProxy {
                state: ProxyState::Starting(WorkerStart {
                    kind,
                    phase: WorkerStartPhase::Initializing { worker, stopped },
                }),
                creations,
            },
            Actions::send(ProxyEffects {
                worker_observations: InterpreterRequests::empty(),
                worker_initializations: InterpreterRequests::one(request),
                worker_startups: InterpreterRequests::empty(),
                worker_shutdowns: InterpreterRequests::empty(),
                worker_deliveries: Vec::new(),
                owner_outcomes: InterpreterRequests::empty(),
                diagnostics: InterpreterRequests::empty(),
            }),
        )
    }

    fn worker_creation_rejected(
        creations: CreationSequence,
        kind: WorkerStartKind<W>,
        result: WorkerStartResult<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match kind {
            WorkerStartKind::Initial => (
                StableProxy {
                    state: ProxyState::EmptyInitial,
                    creations,
                },
                Self::report(ProxyOutcome::Initial {
                    outcome: InitialWorkerOutcome::Resolved { result },
                }),
            ),
            WorkerStartKind::Replacement {
                replaces,
                predecessor_shutdown,
            } => Self::finish_replacement(
                creations,
                replaces.clone(),
                predecessor_shutdown,
                ReplacementCompletion::Empty {
                    worker: replaces,
                    result,
                },
            ),
        }
    }

    fn worker_start_ready(
        creations: CreationSequence,
        kind: WorkerStartKind<W>,
        worker: CurrentWorker<W>,
        readiness: P::Ready,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match kind {
            WorkerStartKind::Initial => {
                let attempt = worker.attempt.clone();
                (
                    StableProxy {
                        state: ProxyState::Ready { worker },
                        creations,
                    },
                    Self::report(ProxyOutcome::Initial {
                        outcome: InitialWorkerOutcome::Resolved {
                            result: WorkerStartResult::Ready { attempt, readiness },
                        },
                    }),
                )
            }
            WorkerStartKind::Replacement {
                replaces,
                predecessor_shutdown,
            } => Self::finish_replacement(
                creations,
                replaces,
                predecessor_shutdown,
                ReplacementCompletion::Ready { worker, readiness },
            ),
        }
    }

    fn worker_start_empty(
        creations: CreationSequence,
        kind: WorkerStartKind<W>,
        previous: WorkerAttempt,
        result: WorkerStartResult<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match kind {
            WorkerStartKind::Initial => (
                StableProxy {
                    state: ProxyState::EmptyAfter { previous },
                    creations,
                },
                Self::report(ProxyOutcome::Initial {
                    outcome: InitialWorkerOutcome::Resolved { result },
                }),
            ),
            WorkerStartKind::Replacement {
                replaces,
                predecessor_shutdown,
            } => Self::finish_replacement(
                creations,
                replaces,
                predecessor_shutdown,
                ReplacementCompletion::Empty {
                    worker: previous,
                    result,
                },
            ),
        }
    }

    fn create_worker(
        observation: ObserveChild<W::Protocol, ChildHead>,
        creation: CreateChild<BehaviorAddr<StopOnShutdown<W>>, StopOnShutdown<W>>,
    ) -> ProxyActions<W, P> {
        Actions::new(
            ProxyEffects {
                worker_observations: InterpreterRequests::one(observation),
                worker_initializations: InterpreterRequests::empty(),
                worker_startups: InterpreterRequests::empty(),
                worker_shutdowns: InterpreterRequests::empty(),
                worker_deliveries: Vec::new(),
                owner_outcomes: InterpreterRequests::empty(),
                diagnostics: InterpreterRequests::empty(),
            },
            Creations::one(creation),
            behavior::Step::Continue,
        )
    }

    fn report(outcome: ProxyOutcome<W, P>) -> ProxyActions<W, P> {
        Actions::send(ProxyEffects {
            worker_observations: InterpreterRequests::empty(),
            worker_initializations: InterpreterRequests::empty(),
            worker_startups: InterpreterRequests::empty(),
            worker_shutdowns: InterpreterRequests::empty(),
            worker_deliveries: Vec::new(),
            owner_outcomes: InterpreterRequests::one(ReportToParent::new(outcome)),
            diagnostics: InterpreterRequests::empty(),
        })
    }

    fn diagnose(diagnostic: ProxyDiagnostic<W, P>) -> ProxyActions<W, P> {
        Actions::send(ProxyEffects {
            worker_observations: InterpreterRequests::empty(),
            worker_initializations: InterpreterRequests::empty(),
            worker_startups: InterpreterRequests::empty(),
            worker_shutdowns: InterpreterRequests::empty(),
            worker_deliveries: Vec::new(),
            owner_outcomes: InterpreterRequests::empty(),
            diagnostics: InterpreterRequests::one(ReportToParent::new(diagnostic)),
        })
    }
}

impl<W, P> Behavior for StableProxy<W, P>
where
    W: Behavior,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as Address>::Nonce: Copy + Eq + Send,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    <StopOnShutdown<W> as Behavior>::Sends: SendSettlements,
    <W::Birth as BirthMode>::Child: ChildCreationProduct<BehaviorAddr<W>, ChildHead>,
    EstablishedRecipient<W::Protocol>: Send,
{
    type Protocol = W::Protocol;
    type Event = ProxyEvent<W, P>;
    type Sends = ProxyEffects<
        InterpreterRequests<ObserveChild<W::Protocol, ChildHead>>,
        InterpreterRequests<InitializeWorker<W, P>>,
        InterpreterRequests<StartWorker<W, P>>,
        InterpreterRequests<ShutdownEstablished<StopOnShutdown<W>, Here>>,
        Vec<EstablishedDelivery<W::Protocol>>,
        InterpreterRequests<ReportToParent<ProxyOutcome<W, P>>>,
        InterpreterRequests<ReportToParent<ProxyDiagnostic<W, P>>>,
    >;
    type Ph = Never;
    type Error = Never;
    type Birth = Births<StopOnShutdown<W>>;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let current = mem::replace(self, Self::dormant());
        let (next, actions) = Self::accept(current, event);
        *self = next;
        Ok(actions)
    }
}

type ProxyActions<W, P> = Actions<
    BehaviorAddr<W>,
    Never,
    ProxyEffects<
        InterpreterRequests<ObserveChild<<W as Behavior>::Protocol, ChildHead>>,
        InterpreterRequests<InitializeWorker<W, P>>,
        InterpreterRequests<StartWorker<W, P>>,
        InterpreterRequests<ShutdownEstablished<StopOnShutdown<W>, Here>>,
        Vec<EstablishedDelivery<<W as Behavior>::Protocol>>,
        InterpreterRequests<ReportToParent<ProxyOutcome<W, P>>>,
        InterpreterRequests<ReportToParent<ProxyDiagnostic<W, P>>>,
    >,
    Births<StopOnShutdown<W>>,
>;

// Worker replacement transitions.
impl<W, P> StableProxy<W, P>
where
    W: Behavior,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as Address>::Nonce: Copy + Eq,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    <StopOnShutdown<W> as Behavior>::Sends: SendSettlements,
    <W::Birth as BirthMode>::Child: ChildCreationProduct<BehaviorAddr<W>, ChildHead>,
    EstablishedRecipient<W::Protocol>: Send,
{
    fn replace_worker(
        current: StableProxy<W, P>,
        worker: W,
        startup: P,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match current.state {
            ProxyState::Ready {
                worker: current_worker,
            } => {
                let replaces = current_worker.attempt.clone();
                let mut creations = current.creations;
                match PendingWorker::replacement(
                    &mut creations,
                    replaces.creation(),
                    worker,
                    startup,
                ) {
                    Ok((successor, creation)) => {
                        let (departure, shutdown) = WorkerStopping::begin(current_worker);
                        (
                            StableProxy {
                                state: ProxyState::Replacing(
                                    ProxyReplacement::ReturningPredecessor {
                                        departure,
                                        successor,
                                        creation,
                                    },
                                ),
                                creations,
                            },
                            Self::request_worker_shutdown(shutdown),
                        )
                    }
                    Err((worker, startup)) => (
                        StableProxy {
                            state: ProxyState::Ready {
                                worker: current_worker,
                            },
                            creations,
                        },
                        Self::report(ProxyOutcome::Replacement {
                            outcome: ReplacementOutcome::WorkerAttemptsExhausted {
                                replaces,
                                worker,
                                startup,
                            },
                        }),
                    ),
                }
            }
            ProxyState::EmptyAfter { previous } => {
                let mut creations = current.creations;
                match PendingWorker::replacement(
                    &mut creations,
                    previous.creation(),
                    worker,
                    startup,
                ) {
                    Ok((pending_worker, creation)) => {
                        let observation = ObserveChild::new(pending_worker.creation());
                        (
                            StableProxy {
                                state: ProxyState::Starting(WorkerStart {
                                    kind: WorkerStartKind::Replacement {
                                        replaces: previous,
                                        predecessor_shutdown: PredecessorShutdown::Settled(None),
                                    },
                                    phase: WorkerStartPhase::Creating {
                                        worker: pending_worker,
                                        stopped: None,
                                    },
                                }),
                                creations,
                            },
                            Self::create_worker(observation, creation),
                        )
                    }
                    Err((worker, startup)) => (
                        StableProxy {
                            state: ProxyState::EmptyAfter {
                                previous: previous.clone(),
                            },
                            creations,
                        },
                        Self::report(ProxyOutcome::Replacement {
                            outcome: ReplacementOutcome::WorkerAttemptsExhausted {
                                replaces: previous,
                                worker,
                                startup,
                            },
                        }),
                    ),
                }
            }
            state => {
                let phase = state.phase();
                (
                    StableProxy {
                        state,
                        creations: current.creations,
                    },
                    Self::report(ProxyOutcome::Replacement {
                        outcome: ReplacementOutcome::NotReplaceable {
                            worker,
                            startup,
                            phase,
                        },
                    }),
                )
            }
        }
    }

    fn replacement_worker_stopped(
        creations: CreationSequence,
        replacement: ProxyReplacement<W, P>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match replacement {
            ProxyReplacement::ReturningPredecessor {
                departure,
                successor,
                creation,
            } => match departure.worker_stopped(stopped) {
                Ok(ControlFlow::Continue(departure)) => {
                    match departure.into_stopped_before_shutdown() {
                        Ok((worker, shutdown, stopped)) => Self::start_successor_after_stop(
                            creations,
                            worker.attempt,
                            PredecessorShutdown::Awaiting { id: shutdown },
                            successor,
                            creation,
                            stopped,
                        ),
                        Err(departure) => (
                            StableProxy {
                                state: ProxyState::Replacing(
                                    ProxyReplacement::ReturningPredecessor {
                                        departure,
                                        successor,
                                        creation,
                                    },
                                ),
                                creations,
                            },
                            Actions::cont(),
                        ),
                    }
                }
                Ok(ControlFlow::Break(StoppedWorker {
                    worker,
                    shutdown,
                    stopped,
                })) => Self::start_successor_after_stop(
                    creations,
                    worker.attempt,
                    PredecessorShutdown::Settled(Some(shutdown)),
                    successor,
                    creation,
                    stopped,
                ),
                Err((departure, input)) => Self::unexpected_stop(
                    creations,
                    ProxyState::Replacing(ProxyReplacement::ReturningPredecessor {
                        departure,
                        successor,
                        creation,
                    }),
                    input,
                ),
            },
            ProxyReplacement::SuccessorResultAwaitingShutdown {
                replaces,
                shutdown,
                completion: ReplacementCompletion::Ready { worker, readiness },
            } => match worker.admit_stop(stopped) {
                Ok(stopped) => (
                    StableProxy {
                        state: ProxyState::Replacing(
                            ProxyReplacement::SuccessorResultAwaitingShutdown {
                                replaces,
                                shutdown,
                                completion: ReplacementCompletion::ReadyAfterStop {
                                    worker: worker.attempt,
                                    readiness,
                                    stopped,
                                },
                            },
                        ),
                        creations,
                    },
                    Actions::cont(),
                ),
                Err(stopped) => Self::unexpected_stop(
                    creations,
                    ProxyState::Replacing(ProxyReplacement::SuccessorResultAwaitingShutdown {
                        replaces,
                        shutdown,
                        completion: ReplacementCompletion::Ready { worker, readiness },
                    }),
                    stopped,
                ),
            },
            replacement => {
                Self::unexpected_stop(creations, ProxyState::Replacing(replacement), stopped)
            }
        }
    }

    fn replacement_shutdown_resolved(
        creations: CreationSequence,
        replacement: ProxyReplacement<W, P>,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match replacement {
            ProxyReplacement::ReturningPredecessor {
                departure,
                successor,
                creation,
            } => match departure.shutdown_resolved(shutdown) {
                Ok(ControlFlow::Continue(departure)) => (
                    StableProxy {
                        state: ProxyState::Replacing(ProxyReplacement::ReturningPredecessor {
                            departure,
                            successor,
                            creation,
                        }),
                        creations,
                    },
                    Actions::cont(),
                ),
                Ok(ControlFlow::Break(StoppedWorker {
                    worker,
                    shutdown,
                    stopped,
                })) => Self::start_successor_after_stop(
                    creations,
                    worker.attempt,
                    PredecessorShutdown::Settled(Some(shutdown)),
                    successor,
                    creation,
                    stopped,
                ),
                Err((departure, input)) => Self::unexpected_shutdown(
                    creations,
                    ProxyState::Replacing(ProxyReplacement::ReturningPredecessor {
                        departure,
                        successor,
                        creation,
                    }),
                    input,
                ),
            },
            ProxyReplacement::SuccessorResultAwaitingShutdown {
                replaces,
                shutdown: expected,
                completion,
            } => match shutdown.id() {
                id if id == expected => Self::publish_replacement(creations, replaces, completion),
                _ => Self::unexpected_shutdown(
                    creations,
                    ProxyState::Replacing(ProxyReplacement::SuccessorResultAwaitingShutdown {
                        replaces,
                        shutdown: expected,
                        completion,
                    }),
                    shutdown,
                ),
            },
        }
    }

    fn finish_replacement(
        creations: CreationSequence,
        replaces: WorkerAttempt,
        predecessor_shutdown: PredecessorShutdown<W::Protocol>,
        completion: ReplacementCompletion<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match predecessor_shutdown {
            PredecessorShutdown::Awaiting { id } => (
                StableProxy {
                    state: ProxyState::Replacing(
                        ProxyReplacement::SuccessorResultAwaitingShutdown {
                            replaces,
                            shutdown: id,
                            completion,
                        },
                    ),
                    creations,
                },
                Actions::cont(),
            ),
            PredecessorShutdown::Settled(_) => {
                Self::publish_replacement(creations, replaces, completion)
            }
        }
    }

    fn publish_replacement(
        creations: CreationSequence,
        replaces: WorkerAttempt,
        completion: ReplacementCompletion<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match completion {
            ReplacementCompletion::Ready { worker, readiness } => {
                let attempt = worker.attempt.clone();
                (
                    StableProxy {
                        state: ProxyState::Ready { worker },
                        creations,
                    },
                    Self::report(ProxyOutcome::Replacement {
                        outcome: ReplacementOutcome::Resolved {
                            replaces,
                            result: WorkerStartResult::Ready { attempt, readiness },
                        },
                    }),
                )
            }
            ReplacementCompletion::Empty { worker, result } => (
                StableProxy {
                    state: ProxyState::EmptyAfter {
                        previous: worker.clone(),
                    },
                    creations,
                },
                Self::report(ProxyOutcome::Replacement {
                    outcome: ReplacementOutcome::Resolved { replaces, result },
                }),
            ),
            ReplacementCompletion::ReadyAfterStop {
                worker,
                readiness,
                stopped,
            } => (
                StableProxy {
                    state: ProxyState::EmptyAfter {
                        previous: worker.clone(),
                    },
                    creations,
                },
                Self::report_pair(
                    ProxyOutcome::Replacement {
                        outcome: ReplacementOutcome::Resolved {
                            replaces,
                            result: WorkerStartResult::Ready {
                                attempt: worker.clone(),
                                readiness,
                            },
                        },
                    },
                    ProxyOutcome::WorkerStopped { worker, stopped },
                ),
            ),
        }
    }

    fn start_successor_after_stop(
        creations: CreationSequence,
        replaces: WorkerAttempt,
        predecessor_shutdown: PredecessorShutdown<W::Protocol>,
        successor: PendingWorker<P>,
        creation: CreateChild<BehaviorAddr<StopOnShutdown<W>>, StopOnShutdown<W>>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        let observation = ObserveChild::new(successor.creation());
        (
            StableProxy {
                state: ProxyState::Starting(WorkerStart {
                    kind: WorkerStartKind::Replacement {
                        replaces: replaces.clone(),
                        predecessor_shutdown,
                    },
                    phase: WorkerStartPhase::Creating {
                        worker: successor,
                        stopped: None,
                    },
                }),
                creations,
            },
            Actions::new(
                ProxyEffects {
                    worker_observations: InterpreterRequests::one(observation),
                    worker_initializations: InterpreterRequests::empty(),
                    worker_startups: InterpreterRequests::empty(),
                    worker_shutdowns: InterpreterRequests::empty(),
                    worker_deliveries: Vec::new(),
                    owner_outcomes: InterpreterRequests::one(ReportToParent::new(
                        ProxyOutcome::WorkerStopped {
                            worker: replaces,
                            stopped,
                        },
                    )),
                    diagnostics: InterpreterRequests::empty(),
                },
                Creations::one(creation),
                behavior::Step::Continue,
            ),
        )
    }

    fn request_worker_shutdown(
        shutdown: ShutdownEstablished<StopOnShutdown<W>, Here>,
    ) -> ProxyActions<W, P> {
        Actions::send(ProxyEffects {
            worker_observations: InterpreterRequests::empty(),
            worker_initializations: InterpreterRequests::empty(),
            worker_startups: InterpreterRequests::empty(),
            worker_shutdowns: InterpreterRequests::one(shutdown),
            worker_deliveries: Vec::new(),
            owner_outcomes: InterpreterRequests::empty(),
            diagnostics: InterpreterRequests::empty(),
        })
    }

    fn report_pair(earlier: ProxyOutcome<W, P>, later: ProxyOutcome<W, P>) -> ProxyActions<W, P> {
        Actions::send(ProxyEffects {
            worker_observations: InterpreterRequests::empty(),
            worker_initializations: InterpreterRequests::empty(),
            worker_startups: InterpreterRequests::empty(),
            worker_shutdowns: InterpreterRequests::empty(),
            worker_deliveries: Vec::new(),
            owner_outcomes: InterpreterRequests::new(vec![
                ReportToParent::new(earlier),
                ReportToParent::new(later),
            ]),
            diagnostics: InterpreterRequests::empty(),
        })
    }
}

// Owner shutdown and terminal custody transitions.
impl<W, P> StableProxy<W, P>
where
    W: Behavior,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as Address>::Nonce: Copy + Eq,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    <StopOnShutdown<W> as Behavior>::Sends: SendSettlements,
    <W::Birth as BirthMode>::Child: ChildCreationProduct<BehaviorAddr<W>, behavior::ChildHead>,
    EstablishedRecipient<W::Protocol>: Send,
{
    fn owner_shutdown(current: StableProxy<W, P>) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match current.state {
            ProxyState::Dormant | ProxyState::EmptyInitial => {
                Self::stop_with(current.creations, ProxyRetirement::Empty { previous: None })
            }
            ProxyState::EmptyAfter { previous } => Self::stop_with(
                current.creations,
                ProxyRetirement::Empty {
                    previous: Some(previous),
                },
            ),
            ProxyState::Ready { worker } => {
                let (departure, shutdown) = WorkerStopping::begin(worker);
                (
                    StableProxy {
                        state: ProxyState::ShuttingDown(ProxyShutdown::ReturningWorker(departure)),
                        creations: current.creations,
                    },
                    Self::request_worker_shutdown(shutdown),
                )
            }
            ProxyState::Starting(start) => Self::shutdown_start(current.creations, start),
            ProxyState::Replacing(replacement) => {
                Self::shutdown_replacement(current.creations, replacement)
            }
            ProxyState::ShuttingDown(shutdown) => (
                StableProxy {
                    state: ProxyState::ShuttingDown(shutdown),
                    creations: current.creations,
                },
                Actions::cont(),
            ),
            ProxyState::Stopped(retirement) => Self::stop_with(current.creations, retirement),
        }
    }

    fn shutdown_start(
        creations: CreationSequence,
        start: WorkerStart<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match start {
            WorkerStart {
                kind,
                phase: WorkerStartPhase::Initializing { worker, stopped },
            } => match stopped {
                Some(stopped) => {
                    let initialization = WorkerInitializationShutdown::WaitingForInitialization {
                        worker,
                        shutdown: None,
                        stopped,
                    };
                    (
                        StableProxy {
                            state: ProxyState::ShuttingDown(ProxyShutdown::Initializing {
                                kind,
                                initialization,
                            }),
                            creations,
                        },
                        Actions::cont(),
                    )
                }
                None => {
                    let (departure, shutdown) = WorkerStopping::begin(worker);
                    let initialization = WorkerInitializationShutdown::Departing {
                        initialization: None,
                        departure,
                    };
                    (
                        StableProxy {
                            state: ProxyState::ShuttingDown(ProxyShutdown::Initializing {
                                kind,
                                initialization,
                            }),
                            creations,
                        },
                        Self::request_worker_shutdown(shutdown),
                    )
                }
            },
            WorkerStart {
                kind,
                phase:
                    WorkerStartPhase::Starting {
                        worker,
                        progress,
                        stopped,
                    },
            } => {
                let (startup, shutdown) = Self::begin_startup_shutdown(worker, progress, stopped);
                let actions = match shutdown {
                    Some(shutdown) => Self::request_worker_shutdown(shutdown),
                    None => Actions::cont(),
                };
                (
                    StableProxy {
                        state: ProxyState::ShuttingDown(ProxyShutdown::Starting { kind, startup }),
                        creations,
                    },
                    actions,
                )
            }
            WorkerStart {
                kind,
                phase: WorkerStartPhase::ReturningWorker { departure, failure },
            } => (
                StableProxy {
                    state: ProxyState::ShuttingDown(ProxyShutdown::ReturningWorkerStart {
                        kind,
                        departure,
                        failure,
                    }),
                    creations,
                },
                Actions::cont(),
            ),
            start => (
                StableProxy {
                    state: ProxyState::ShuttingDown(ProxyShutdown::WaitingForCreation(start)),
                    creations,
                },
                Actions::cont(),
            ),
        }
    }

    fn shutdown_replacement(
        creations: CreationSequence,
        replacement: ProxyReplacement<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match replacement {
            ProxyReplacement::ReturningPredecessor {
                departure,
                successor,
                creation,
            } => {
                let replaces = departure.worker().attempt.clone();
                let (successor_attempt, worker, startup) = successor.cancel(creation);
                (
                    StableProxy {
                        state: ProxyState::ShuttingDown(ProxyShutdown::ReturningPredecessor {
                            departure,
                            replaces: replaces.clone(),
                            successor: successor_attempt,
                        }),
                        creations,
                    },
                    Self::report(ProxyOutcome::Replacement {
                        outcome: ReplacementOutcome::CancelledBeforeBirth {
                            replaces,
                            worker,
                            startup,
                        },
                    }),
                )
            }
            ProxyReplacement::SuccessorResultAwaitingShutdown {
                replaces,
                shutdown,
                completion: ReplacementCompletion::Ready { worker, readiness },
            } => {
                let (departure, successor_shutdown) = WorkerStopping::begin(worker);
                (
                    StableProxy {
                        state: ProxyState::ShuttingDown(ProxyShutdown::ReturningSuccessor {
                            replaces,
                            predecessor: PredecessorReturn::Awaiting { shutdown },
                            departure,
                            readiness,
                        }),
                        creations,
                    },
                    Self::request_worker_shutdown(successor_shutdown),
                )
            }
            ProxyReplacement::SuccessorResultAwaitingShutdown {
                replaces,
                shutdown,
                completion:
                    ReplacementCompletion::ReadyAfterStop {
                        worker,
                        readiness,
                        stopped,
                    },
            } => (
                StableProxy {
                    state: ProxyState::ShuttingDown(ProxyShutdown::WaitingForPredecessor {
                        replaces,
                        shutdown,
                        worker: None,
                        result: WorkerStartResult::Unavailable {
                            attempt: worker,
                            drain: ProxyDrain::StartupCompleted {
                                readiness,
                                shutdown: None,
                                stopped,
                            },
                        },
                    }),
                    creations,
                },
                Actions::cont(),
            ),
            ProxyReplacement::SuccessorResultAwaitingShutdown {
                replaces,
                shutdown,
                completion: ReplacementCompletion::Empty { worker: _, result },
            } => (
                StableProxy {
                    state: ProxyState::ShuttingDown(ProxyShutdown::WaitingForPredecessor {
                        replaces,
                        shutdown,
                        worker: None,
                        result,
                    }),
                    creations,
                },
                Actions::cont(),
            ),
        }
    }

    fn shutdown_workers_created(
        creations: CreationSequence,
        shutdown: ProxyShutdown<W, P>,
        workers: CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match shutdown {
            ProxyShutdown::WaitingForCreation(WorkerStart {
                kind,
                phase: WorkerStartPhase::Creating { worker, stopped },
            }) => match worker.created(workers, stopped) {
                WorkerCreation::Initializing {
                    worker,
                    startup,
                    stopped,
                } => Self::begin_shutdown_initialization(creations, kind, worker, startup, stopped),
                WorkerCreation::Rejected {
                    rejection,
                    startup,
                    stopped,
                } => Self::finish_start_retirement(
                    creations,
                    kind,
                    WorkerStartRetirement::Result {
                        worker: None,
                        result: WorkerStartResult::CreationRejected {
                            rejection,
                            startup,
                            stopped,
                        },
                    },
                ),
                WorkerCreation::Unexpected {
                    worker,
                    stopped,
                    workers,
                } => Self::unexpected_worker_start(
                    creations,
                    ProxyShutdown::WaitingForCreation(WorkerStart {
                        kind,
                        phase: WorkerStartPhase::Creating { worker, stopped },
                    }),
                    workers,
                ),
            },
            shutdown => Self::unexpected_worker_start(creations, shutdown, workers),
        }
    }

    fn begin_shutdown_initialization(
        creations: CreationSequence,
        kind: WorkerStartKind<W>,
        worker: CurrentWorker<W>,
        startup: P,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        let request = InitializeWorker::new(
            worker.attempt.clone(),
            worker.initialization.clone(),
            worker.actor.recipient(),
            startup,
        );
        match stopped {
            Some(stopped) => {
                let initialization = WorkerInitializationShutdown::WaitingForInitialization {
                    worker,
                    shutdown: None,
                    stopped,
                };
                (
                    StableProxy {
                        state: ProxyState::ShuttingDown(ProxyShutdown::Initializing {
                            kind,
                            initialization,
                        }),
                        creations,
                    },
                    Self::request_initialization(request),
                )
            }
            None => {
                let (departure, shutdown) = WorkerStopping::begin(worker);
                let initialization = WorkerInitializationShutdown::Departing {
                    initialization: None,
                    departure,
                };
                (
                    StableProxy {
                        state: ProxyState::ShuttingDown(ProxyShutdown::Initializing {
                            kind,
                            initialization,
                        }),
                        creations,
                    },
                    Self::initialize_and_shutdown(request, shutdown),
                )
            }
        }
    }

    fn shutdown_worker_initialized(
        creations: CreationSequence,
        shutdown: ProxyShutdown<W, P>,
        initialization: WorkerInitializationReport<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match shutdown {
            ProxyShutdown::Initializing {
                kind,
                initialization: current,
            } => match Self::continue_initialization_shutdown(
                creations,
                kind,
                Self::admit_worker_initialized_during_shutdown(current, initialization),
            ) {
                Ok(changed) => changed,
                Err((creations, shutdown, input)) => {
                    Self::unexpected_initialization(creations, shutdown, input)
                }
            },
            shutdown => Self::unexpected_initialization(creations, shutdown, initialization),
        }
    }

    fn unexpected_initialization(
        creations: CreationSequence,
        shutdown: ProxyShutdown<W, P>,
        initialization: WorkerInitializationReport<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        (
            StableProxy {
                state: ProxyState::ShuttingDown(shutdown),
                creations,
            },
            Self::diagnose(ProxyDiagnostic::UnexpectedWorkerInitialization {
                phase: ProxyPhase::ShuttingDown,
                initialization,
            }),
        )
    }

    fn continue_initialization_shutdown<I>(
        creations: CreationSequence,
        kind: WorkerStartKind<W>,
        changed: Result<
            ControlFlow<WorkerStartRetirement<W, P>, WorkerInitializationShutdown<W, P>>,
            (WorkerInitializationShutdown<W, P>, I),
        >,
    ) -> Result<(StableProxy<W, P>, ProxyActions<W, P>), (CreationSequence, ProxyShutdown<W, P>, I)>
    {
        match changed {
            Ok(ControlFlow::Continue(initialization)) => Ok((
                StableProxy {
                    state: ProxyState::ShuttingDown(ProxyShutdown::Initializing {
                        kind,
                        initialization,
                    }),
                    creations,
                },
                Actions::cont(),
            )),
            Ok(ControlFlow::Break(retirement)) => {
                Ok(Self::finish_start_retirement(creations, kind, retirement))
            }
            Err((initialization, input)) => Err((
                creations,
                ProxyShutdown::Initializing {
                    kind,
                    initialization,
                },
                input,
            )),
        }
    }

    fn admit_worker_initialized_during_shutdown(
        current: WorkerInitializationShutdown<W, P>,
        input: WorkerInitializationReport<W, P>,
    ) -> Result<
        ControlFlow<WorkerStartRetirement<W, P>, WorkerInitializationShutdown<W, P>>,
        (
            WorkerInitializationShutdown<W, P>,
            WorkerInitializationReport<W, P>,
        ),
    > {
        match current {
            WorkerInitializationShutdown::Departing {
                initialization: None,
                departure,
            } => match departure.worker().admit_initialization(input) {
                Ok(input) => Self::retain_initialization_while_departing(departure, input),
                Err(input) => Err((
                    WorkerInitializationShutdown::Departing {
                        initialization: None,
                        departure,
                    },
                    input,
                )),
            },
            WorkerInitializationShutdown::Departing {
                initialization,
                departure,
            } => Err((
                WorkerInitializationShutdown::Departing {
                    initialization,
                    departure,
                },
                input,
            )),
            WorkerInitializationShutdown::WaitingForInitialization {
                worker,
                shutdown,
                stopped,
            } => match worker.admit_initialization(input) {
                Ok(input) => match Self::classify_initialization_after_stop(&worker, input) {
                    Ok(initialization) => {
                        Ok(ControlFlow::Break(WorkerStartRetirement::Initialization {
                            initialization,
                            worker,
                            shutdown,
                            stopped,
                        }))
                    }
                    Err(input) => Err((
                        WorkerInitializationShutdown::WaitingForInitialization {
                            worker,
                            shutdown,
                            stopped,
                        },
                        input,
                    )),
                },
                Err(input) => Err((
                    WorkerInitializationShutdown::WaitingForInitialization {
                        worker,
                        shutdown,
                        stopped,
                    },
                    input,
                )),
            },
        }
    }

    fn rejoin_initialization_departure<I>(
        initialization: Option<WorkerInitializationRetirement<W, P>>,
        admitted: Result<ControlFlow<StoppedWorker<W>, WorkerStopping<W>>, (WorkerStopping<W>, I)>,
    ) -> Result<
        ControlFlow<WorkerStartRetirement<W, P>, WorkerInitializationShutdown<W, P>>,
        (WorkerInitializationShutdown<W, P>, I),
    > {
        match admitted {
            Ok(ControlFlow::Continue(departure)) => Ok(ControlFlow::Continue(
                WorkerInitializationShutdown::Departing {
                    initialization,
                    departure,
                },
            )),
            Ok(ControlFlow::Break(departure)) => match initialization {
                None => {
                    let StoppedWorker {
                        worker,
                        shutdown,
                        stopped,
                    } = departure;
                    Ok(ControlFlow::Continue(
                        WorkerInitializationShutdown::WaitingForInitialization {
                            worker,
                            shutdown: Some(shutdown),
                            stopped,
                        },
                    ))
                }
                Some(initialization) => {
                    let StoppedWorker {
                        worker,
                        shutdown,
                        stopped,
                    } = departure;
                    Ok(ControlFlow::Break(WorkerStartRetirement::Initialization {
                        initialization,
                        worker,
                        shutdown: Some(shutdown),
                        stopped,
                    }))
                }
            },
            Err((departure, input)) => Err((
                WorkerInitializationShutdown::Departing {
                    initialization,
                    departure,
                },
                input,
            )),
        }
    }

    fn retain_initialization_while_departing(
        departure: WorkerStopping<W>,
        input: WorkerInitializationReport<W, P>,
    ) -> Result<
        ControlFlow<WorkerStartRetirement<W, P>, WorkerInitializationShutdown<W, P>>,
        (
            WorkerInitializationShutdown<W, P>,
            WorkerInitializationReport<W, P>,
        ),
    > {
        match input {
            WorkerInitializationReport::ReadyForStartup {
                permit, startup, ..
            } => Ok(ControlFlow::Continue(
                Self::wait_for_initialization_departure(
                    departure,
                    WorkerInitializationRetirement::Initialized { permit, startup },
                ),
            )),
            WorkerInitializationReport::EffectsRejected {
                failure, startup, ..
            } => Ok(ControlFlow::Continue(
                Self::wait_for_initialization_departure(
                    departure,
                    WorkerInitializationRetirement::EffectsRejected { failure, startup },
                ),
            )),
            WorkerInitializationReport::Stopped {
                worker,
                initialization,
                startup,
                stopped,
            } => Self::retain_initialization_stop(
                departure,
                worker,
                initialization,
                startup,
                stopped,
            ),
        }
    }

    fn retain_initialization_stop(
        departure: WorkerStopping<W>,
        worker: WorkerAttempt,
        initialization: InitializationAttempt,
        startup: P,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> Result<
        ControlFlow<WorkerStartRetirement<W, P>, WorkerInitializationShutdown<W, P>>,
        (
            WorkerInitializationShutdown<W, P>,
            WorkerInitializationReport<W, P>,
        ),
    > {
        match departure.stopped() {
            Some(_) => match departure.worker().admit_stop(stopped) {
                Ok(stopped) => Ok(ControlFlow::Continue(
                    Self::wait_for_initialization_departure(
                        departure,
                        WorkerInitializationRetirement::Stopped {
                            startup,
                            initialization_stop: Some(stopped),
                        },
                    ),
                )),
                Err(stopped) => Err(Self::return_unrelated_initialization_stop(
                    departure,
                    worker,
                    initialization,
                    startup,
                    stopped,
                )),
            },
            None => match departure.worker_stopped(stopped) {
                Ok(ControlFlow::Continue(departure)) => Ok(ControlFlow::Continue(
                    Self::wait_for_initialization_departure(
                        departure,
                        WorkerInitializationRetirement::Stopped {
                            startup,
                            initialization_stop: None,
                        },
                    ),
                )),
                Ok(ControlFlow::Break(StoppedWorker {
                    worker,
                    shutdown,
                    stopped,
                })) => Ok(ControlFlow::Break(WorkerStartRetirement::Initialization {
                    initialization: WorkerInitializationRetirement::Stopped {
                        startup,
                        initialization_stop: None,
                    },
                    worker,
                    shutdown: Some(shutdown),
                    stopped,
                })),
                Err((departure, input)) => Err(Self::return_unrelated_initialization_stop(
                    departure,
                    worker,
                    initialization,
                    startup,
                    input,
                )),
            },
        }
    }

    fn classify_initialization_after_stop(
        worker: &CurrentWorker<W>,
        input: WorkerInitializationReport<W, P>,
    ) -> Result<WorkerInitializationRetirement<W, P>, WorkerInitializationReport<W, P>> {
        match input {
            WorkerInitializationReport::ReadyForStartup {
                permit, startup, ..
            } => Ok(WorkerInitializationRetirement::Initialized { permit, startup }),
            WorkerInitializationReport::EffectsRejected {
                failure, startup, ..
            } => Ok(WorkerInitializationRetirement::EffectsRejected { failure, startup }),
            WorkerInitializationReport::Stopped {
                worker: attempt,
                initialization,
                startup,
                stopped,
            } => match worker.admit_stop(stopped) {
                Ok(stopped) => Ok(WorkerInitializationRetirement::Stopped {
                    startup,
                    initialization_stop: Some(stopped),
                }),
                Err(stopped) => Err(WorkerInitializationReport::Stopped {
                    worker: attempt,
                    initialization,
                    startup,
                    stopped,
                }),
            },
        }
    }

    fn wait_for_initialization_departure(
        departure: WorkerStopping<W>,
        initialization: WorkerInitializationRetirement<W, P>,
    ) -> WorkerInitializationShutdown<W, P> {
        WorkerInitializationShutdown::Departing {
            initialization: Some(initialization),
            departure,
        }
    }

    fn return_unrelated_initialization_stop(
        departure: WorkerStopping<W>,
        worker: WorkerAttempt,
        initialization: InitializationAttempt,
        startup: P,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> (
        WorkerInitializationShutdown<W, P>,
        WorkerInitializationReport<W, P>,
    ) {
        (
            WorkerInitializationShutdown::Departing {
                initialization: None,
                departure,
            },
            WorkerInitializationReport::Stopped {
                worker,
                initialization,
                startup,
                stopped,
            },
        )
    }

    fn begin_startup_shutdown(
        worker: CurrentWorker<W>,
        startup: StartupProgress<W, P>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
    ) -> (
        WorkerStartupShutdown<W, P>,
        Option<crate::ShutdownEstablished<StopOnShutdown<W>, behavior::Here>>,
    ) {
        match stopped {
            Some(stopped) => (
                WorkerStartupShutdown::WaitingForStartup {
                    startup,
                    worker,
                    shutdown: None,
                    stopped,
                },
                None,
            ),
            None => {
                let (departure, shutdown) = WorkerStopping::begin(worker);
                (
                    WorkerStartupShutdown::Departing {
                        startup: StartupDuringDeparture::Pending(startup),
                        departure,
                    },
                    Some(shutdown),
                )
            }
        }
    }

    fn continue_startup_shutdown<I>(
        creations: CreationSequence,
        kind: WorkerStartKind<W>,
        changed: Result<
            ControlFlow<WorkerStartRetirement<W, P>, WorkerStartupShutdown<W, P>>,
            (WorkerStartupShutdown<W, P>, I),
        >,
    ) -> Result<(StableProxy<W, P>, ProxyActions<W, P>), (CreationSequence, ProxyShutdown<W, P>, I)>
    {
        match changed {
            Ok(ControlFlow::Continue(startup)) => Ok((
                StableProxy {
                    state: ProxyState::ShuttingDown(ProxyShutdown::Starting { kind, startup }),
                    creations,
                },
                Actions::cont(),
            )),
            Ok(ControlFlow::Break(retirement)) => {
                Ok(Self::finish_start_retirement(creations, kind, retirement))
            }
            Err((startup, input)) => {
                Err((creations, ProxyShutdown::Starting { kind, startup }, input))
            }
        }
    }

    fn admit_worker_startup_during_shutdown(
        current: WorkerStartupShutdown<W, P>,
        input: WorkerStartup<W, P>,
    ) -> Result<
        ControlFlow<WorkerStartRetirement<W, P>, WorkerStartupShutdown<W, P>>,
        (WorkerStartupShutdown<W, P>, WorkerStartup<W, P>),
    > {
        match current {
            WorkerStartupShutdown::Departing {
                startup: StartupDuringDeparture::Pending(progress),
                departure,
            } => match Self::admit_startup(&progress, input) {
                Ok(input) => Self::retain_startup_while_departing(progress, departure, input),
                Err(input) => Err((
                    WorkerStartupShutdown::Departing {
                        startup: StartupDuringDeparture::Pending(progress),
                        departure,
                    },
                    input,
                )),
            },
            WorkerStartupShutdown::Departing { startup, departure } => Err((
                WorkerStartupShutdown::Departing { startup, departure },
                input,
            )),
            WorkerStartupShutdown::WaitingForStartup {
                startup,
                worker,
                shutdown,
                stopped,
            } => match Self::admit_startup(&startup, input) {
                Ok(input) => {
                    Self::retain_startup_after_worker(startup, worker, shutdown, stopped, input)
                }
                Err(input) => Err((
                    WorkerStartupShutdown::WaitingForStartup {
                        startup,
                        worker,
                        shutdown,
                        stopped,
                    },
                    input,
                )),
            },
        }
    }

    fn advance_startup_during_shutdown(
        progress: StartupProgress<W, P>,
        input: WorkerStartup<W, P>,
    ) -> Result<StartupDuringDeparture<W, P>, (StartupProgress<W, P>, WorkerStartup<W, P>)> {
        match progress {
            StartupProgress::WaitingForStart(attempt) => match input.into_started() {
                Ok(()) => Ok(StartupDuringDeparture::Pending(StartupProgress::Running(
                    attempt,
                ))),
                Err(input) => match input.into_start_rejection() {
                    Ok((request, reason)) => Ok(StartupDuringDeparture::Returned(
                        WorkerStartupRetirement::StartRejected { request, reason },
                    )),
                    Err(input) => Err((StartupProgress::WaitingForStart(attempt), input)),
                },
            },
            StartupProgress::Running(attempt) => match input.into_ready() {
                Ok(readiness) => Ok(StartupDuringDeparture::Returned(
                    WorkerStartupRetirement::Ready { readiness },
                )),
                Err(input) => match input.into_rejection() {
                    Ok(rejection) => Ok(StartupDuringDeparture::Returned(
                        WorkerStartupRetirement::Rejected { rejection },
                    )),
                    Err(input) => Err((StartupProgress::Running(attempt), input)),
                },
            },
        }
    }

    fn retain_startup_while_departing(
        progress: StartupProgress<W, P>,
        departure: WorkerStopping<W>,
        input: WorkerStartup<W, P>,
    ) -> Result<
        ControlFlow<WorkerStartRetirement<W, P>, WorkerStartupShutdown<W, P>>,
        (WorkerStartupShutdown<W, P>, WorkerStartup<W, P>),
    > {
        match Self::advance_startup_during_shutdown(progress, input) {
            Ok(startup) => Ok(ControlFlow::Continue(WorkerStartupShutdown::Departing {
                startup,
                departure,
            })),
            Err((progress, input)) => Err((
                WorkerStartupShutdown::Departing {
                    startup: StartupDuringDeparture::Pending(progress),
                    departure,
                },
                input,
            )),
        }
    }

    fn retain_startup_after_worker(
        progress: StartupProgress<W, P>,
        worker: CurrentWorker<W>,
        shutdown: Option<EstablishedShutdownResolved<W::Protocol>>,
        stopped: ChildStopped<BehaviorAddr<W>>,
        input: WorkerStartup<W, P>,
    ) -> Result<
        ControlFlow<WorkerStartRetirement<W, P>, WorkerStartupShutdown<W, P>>,
        (WorkerStartupShutdown<W, P>, WorkerStartup<W, P>),
    > {
        match Self::advance_startup_during_shutdown(progress, input) {
            Ok(StartupDuringDeparture::Pending(startup)) => Ok(ControlFlow::Continue(
                WorkerStartupShutdown::WaitingForStartup {
                    startup,
                    worker,
                    shutdown,
                    stopped,
                },
            )),
            Ok(StartupDuringDeparture::Returned(startup)) => {
                Ok(ControlFlow::Break(WorkerStartRetirement::Startup {
                    startup,
                    worker,
                    shutdown,
                    stopped,
                }))
            }
            Err((progress, input)) => Err((
                WorkerStartupShutdown::WaitingForStartup {
                    startup: progress,
                    worker,
                    shutdown,
                    stopped,
                },
                input,
            )),
        }
    }

    fn rejoin_startup_departure<I>(
        startup: StartupDuringDeparture<W, P>,
        admitted: Result<ControlFlow<StoppedWorker<W>, WorkerStopping<W>>, (WorkerStopping<W>, I)>,
    ) -> Result<
        ControlFlow<WorkerStartRetirement<W, P>, WorkerStartupShutdown<W, P>>,
        (WorkerStartupShutdown<W, P>, I),
    > {
        match admitted {
            Ok(ControlFlow::Continue(departure)) => {
                Ok(ControlFlow::Continue(WorkerStartupShutdown::Departing {
                    startup,
                    departure,
                }))
            }
            Ok(ControlFlow::Break(StoppedWorker {
                worker,
                shutdown,
                stopped,
            })) => match startup {
                StartupDuringDeparture::Pending(startup) => Ok(ControlFlow::Continue(
                    WorkerStartupShutdown::WaitingForStartup {
                        startup,
                        worker,
                        shutdown: Some(shutdown),
                        stopped,
                    },
                )),
                StartupDuringDeparture::Returned(startup) => {
                    Ok(ControlFlow::Break(WorkerStartRetirement::Startup {
                        startup,
                        worker,
                        shutdown: Some(shutdown),
                        stopped,
                    }))
                }
            },
            Err((departure, input)) => Err((
                WorkerStartupShutdown::Departing { startup, departure },
                input,
            )),
        }
    }

    fn settle_shutdown_startup(
        creations: CreationSequence,
        shutdown: ProxyShutdown<W, P>,
        input: WorkerStartup<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match shutdown {
            ProxyShutdown::Starting { kind, startup } => {
                match Self::continue_startup_shutdown(
                    creations,
                    kind,
                    Self::admit_worker_startup_during_shutdown(startup, input),
                ) {
                    Ok(changed) => changed,
                    Err((creations, shutdown, input)) => {
                        Self::unexpected_shutdown_startup(creations, shutdown, input)
                    }
                }
            }
            shutdown => Self::unexpected_shutdown_startup(creations, shutdown, input),
        }
    }

    fn unexpected_shutdown_startup(
        creations: CreationSequence,
        shutdown: ProxyShutdown<W, P>,
        startup: WorkerStartup<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        (
            StableProxy {
                state: ProxyState::ShuttingDown(shutdown),
                creations,
            },
            Self::diagnose(ProxyDiagnostic::UnexpectedWorkerStartup {
                phase: ProxyPhase::ShuttingDown,
                startup,
            }),
        )
    }

    fn admit_predecessor_shutdown(
        kind: WorkerStartKind<W>,
        resolution: EstablishedShutdownResolved<W::Protocol>,
    ) -> Result<
        WorkerStartKind<W>,
        (
            WorkerStartKind<W>,
            EstablishedShutdownResolved<W::Protocol>,
        ),
    > {
        match kind {
            WorkerStartKind::Replacement {
                replaces,
                predecessor_shutdown: PredecessorShutdown::Awaiting { id },
            } if resolution.id() == id => Ok(WorkerStartKind::Replacement {
                replaces,
                predecessor_shutdown: PredecessorShutdown::Settled(Some(resolution)),
            }),
            kind => Err((kind, resolution)),
        }
    }

    fn shutdown_resolved(
        creations: CreationSequence,
        shutdown: ProxyShutdown<W, P>,
        resolution: EstablishedShutdownResolved<W::Protocol>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match shutdown {
            ProxyShutdown::WaitingForCreation(WorkerStart { kind, phase }) => {
                match Self::admit_predecessor_shutdown(kind, resolution) {
                    Ok(kind) => (
                        StableProxy {
                            state: ProxyState::ShuttingDown(ProxyShutdown::WaitingForCreation(
                                WorkerStart { kind, phase },
                            )),
                            creations,
                        },
                        Actions::cont(),
                    ),
                    Err((kind, resolution)) => Self::unexpected_shutdown(
                        creations,
                        ProxyState::ShuttingDown(ProxyShutdown::WaitingForCreation(WorkerStart {
                            kind,
                            phase,
                        })),
                        resolution,
                    ),
                }
            }
            ProxyShutdown::ReturningWorker(departure) => {
                match departure.shutdown_resolved(resolution) {
                    Ok(ControlFlow::Continue(departure)) => (
                        StableProxy {
                            state: ProxyState::ShuttingDown(ProxyShutdown::ReturningWorker(
                                departure,
                            )),
                            creations,
                        },
                        Actions::cont(),
                    ),
                    Ok(ControlFlow::Break(StoppedWorker {
                        worker,
                        shutdown,
                        stopped,
                    })) => Self::finish_shutdown(creations, worker, shutdown, stopped),
                    Err((departure, input)) => Self::unexpected_shutdown(
                        creations,
                        ProxyState::ShuttingDown(ProxyShutdown::ReturningWorker(departure)),
                        input,
                    ),
                }
            }
            ProxyShutdown::ReturningWorkerStart {
                kind,
                departure,
                failure,
            } => {
                let (kind, resolution) = match Self::admit_predecessor_shutdown(kind, resolution) {
                    Ok(kind) => {
                        return (
                            StableProxy {
                                state: ProxyState::ShuttingDown(
                                    ProxyShutdown::ReturningWorkerStart {
                                        kind,
                                        departure,
                                        failure,
                                    },
                                ),
                                creations,
                            },
                            Actions::cont(),
                        );
                    }
                    Err(returned) => returned,
                };
                match departure.shutdown_resolved(resolution) {
                    Ok(ControlFlow::Continue(departure)) => (
                        StableProxy {
                            state: ProxyState::ShuttingDown(ProxyShutdown::ReturningWorkerStart {
                                kind,
                                departure,
                                failure,
                            }),
                            creations,
                        },
                        Actions::cont(),
                    ),
                    Ok(ControlFlow::Break(StoppedWorker {
                        worker,
                        shutdown,
                        stopped,
                    })) => {
                        let result = Self::worker_return_result(
                            worker.attempt.clone(),
                            failure,
                            shutdown,
                            stopped,
                        );
                        Self::finish_start_retirement(
                            creations,
                            kind,
                            WorkerStartRetirement::Result {
                                worker: Some(worker),
                                result,
                            },
                        )
                    }
                    Err((departure, input)) => Self::unexpected_shutdown(
                        creations,
                        ProxyState::ShuttingDown(ProxyShutdown::ReturningWorkerStart {
                            kind,
                            departure,
                            failure,
                        }),
                        input,
                    ),
                }
            }
            ProxyShutdown::ReturningPredecessor {
                departure,
                replaces,
                successor,
            } => match departure.shutdown_resolved(resolution) {
                Ok(ControlFlow::Continue(departure)) => (
                    StableProxy {
                        state: ProxyState::ShuttingDown(ProxyShutdown::ReturningPredecessor {
                            departure,
                            replaces,
                            successor,
                        }),
                        creations,
                    },
                    Actions::cont(),
                ),
                Ok(ControlFlow::Break(StoppedWorker {
                    worker,
                    shutdown,
                    stopped,
                })) => Self::finish_cancelled_replacement(
                    creations, replaces, successor, worker, shutdown, stopped,
                ),
                Err((departure, input)) => Self::unexpected_shutdown(
                    creations,
                    ProxyState::ShuttingDown(ProxyShutdown::ReturningPredecessor {
                        departure,
                        replaces,
                        successor,
                    }),
                    input,
                ),
            },
            ProxyShutdown::ReturningSuccessor {
                replaces,
                predecessor: PredecessorReturn::Awaiting { shutdown: expected },
                departure,
                readiness,
            } => match resolution.id() {
                id if id == expected => (
                    StableProxy {
                        state: ProxyState::ShuttingDown(ProxyShutdown::ReturningSuccessor {
                            replaces,
                            predecessor: PredecessorReturn::Returned { resolution },
                            departure,
                            readiness,
                        }),
                        creations,
                    },
                    Actions::cont(),
                ),
                _ => Self::successor_shutdown_resolved(
                    creations,
                    replaces,
                    PredecessorReturn::Awaiting { shutdown: expected },
                    departure,
                    readiness,
                    resolution,
                ),
            },
            ProxyShutdown::ReturningSuccessor {
                replaces,
                predecessor,
                departure,
                readiness,
            } => Self::successor_shutdown_resolved(
                creations,
                replaces,
                predecessor,
                departure,
                readiness,
                resolution,
            ),
            ProxyShutdown::Initializing {
                kind,
                initialization,
            } => {
                let (kind, resolution) = match Self::admit_predecessor_shutdown(kind, resolution) {
                    Ok(kind) => {
                        return (
                            StableProxy {
                                state: ProxyState::ShuttingDown(ProxyShutdown::Initializing {
                                    kind,
                                    initialization,
                                }),
                                creations,
                            },
                            Actions::cont(),
                        );
                    }
                    Err(returned) => returned,
                };
                match initialization {
                    WorkerInitializationShutdown::Departing {
                        initialization,
                        departure,
                    } => match Self::continue_initialization_shutdown(
                        creations,
                        kind,
                        Self::rejoin_initialization_departure(
                            initialization,
                            departure.shutdown_resolved(resolution),
                        ),
                    ) {
                        Ok(changed) => changed,
                        Err((creations, shutdown, input)) => Self::unexpected_shutdown(
                            creations,
                            ProxyState::ShuttingDown(shutdown),
                            input,
                        ),
                    },
                    initialization => Self::unexpected_shutdown(
                        creations,
                        ProxyState::ShuttingDown(ProxyShutdown::Initializing {
                            kind,
                            initialization,
                        }),
                        resolution,
                    ),
                }
            }
            ProxyShutdown::Starting { kind, startup } => {
                let (kind, resolution) = match Self::admit_predecessor_shutdown(kind, resolution) {
                    Ok(kind) => {
                        return (
                            StableProxy {
                                state: ProxyState::ShuttingDown(ProxyShutdown::Starting {
                                    kind,
                                    startup,
                                }),
                                creations,
                            },
                            Actions::cont(),
                        );
                    }
                    Err(returned) => returned,
                };
                let changed = match startup {
                    WorkerStartupShutdown::Departing { startup, departure } => {
                        Self::rejoin_startup_departure(
                            startup,
                            departure.shutdown_resolved(resolution),
                        )
                    }
                    startup => Err((startup, resolution)),
                };
                match Self::continue_startup_shutdown(creations, kind, changed) {
                    Ok(changed) => changed,
                    Err((creations, shutdown, input)) => Self::unexpected_shutdown(
                        creations,
                        ProxyState::ShuttingDown(shutdown),
                        input,
                    ),
                }
            }
            ProxyShutdown::WaitingForPredecessor {
                replaces,
                shutdown: expected,
                worker,
                result,
            } => match resolution.id() {
                id if id == expected => Self::report_and_stop_with(
                    creations,
                    ProxyRetirement::WorkerStart {
                        replaces: Some(replaces.clone()),
                        predecessor: Some(resolution),
                        worker,
                        marker: core::marker::PhantomData,
                    },
                    ProxyOutcome::Replacement {
                        outcome: ReplacementOutcome::Resolved { replaces, result },
                    },
                ),
                _ => Self::unexpected_shutdown(
                    creations,
                    ProxyState::ShuttingDown(ProxyShutdown::WaitingForPredecessor {
                        replaces,
                        shutdown: expected,
                        worker,
                        result,
                    }),
                    resolution,
                ),
            },
        }
    }

    fn successor_shutdown_resolved(
        creations: CreationSequence,
        replaces: WorkerAttempt,
        predecessor: PredecessorReturn<W>,
        departure: WorkerStopping<W>,
        readiness: P::Ready,
        resolution: EstablishedShutdownResolved<W::Protocol>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match departure.shutdown_resolved(resolution) {
            Ok(ControlFlow::Continue(departure)) => (
                StableProxy {
                    state: ProxyState::ShuttingDown(ProxyShutdown::ReturningSuccessor {
                        replaces,
                        predecessor,
                        departure,
                        readiness,
                    }),
                    creations,
                },
                Actions::cont(),
            ),
            Ok(ControlFlow::Break(departure)) => {
                Self::successor_departed(creations, replaces, predecessor, readiness, departure)
            }
            Err((departure, input)) => Self::unexpected_shutdown(
                creations,
                ProxyState::ShuttingDown(ProxyShutdown::ReturningSuccessor {
                    replaces,
                    predecessor,
                    departure,
                    readiness,
                }),
                input,
            ),
        }
    }

    fn successor_departed(
        creations: CreationSequence,
        replaces: WorkerAttempt,
        predecessor: PredecessorReturn<W>,
        readiness: P::Ready,
        departure: StoppedWorker<W>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        let StoppedWorker {
            worker,
            shutdown,
            stopped,
        } = departure;
        let result = WorkerStartResult::Unavailable {
            attempt: worker.attempt.clone(),
            drain: ProxyDrain::StartupCompleted {
                readiness,
                shutdown: Some(shutdown),
                stopped,
            },
        };
        match predecessor {
            PredecessorReturn::Awaiting { shutdown } => (
                StableProxy {
                    state: ProxyState::ShuttingDown(ProxyShutdown::WaitingForPredecessor {
                        replaces,
                        shutdown,
                        worker: Some(worker),
                        result,
                    }),
                    creations,
                },
                Actions::cont(),
            ),
            PredecessorReturn::Returned { resolution } => Self::report_and_stop_with(
                creations,
                ProxyRetirement::WorkerStart {
                    replaces: Some(replaces.clone()),
                    predecessor: Some(resolution),
                    worker: Some(worker),
                    marker: core::marker::PhantomData,
                },
                ProxyOutcome::Replacement {
                    outcome: ReplacementOutcome::Resolved { replaces, result },
                },
            ),
        }
    }

    fn shutdown_worker_stopped(
        creations: CreationSequence,
        shutdown: ProxyShutdown<W, P>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match shutdown {
            ProxyShutdown::ReturningWorker(departure) => match departure.worker_stopped(stopped) {
                Ok(ControlFlow::Continue(departure)) => (
                    StableProxy {
                        state: ProxyState::ShuttingDown(ProxyShutdown::ReturningWorker(departure)),
                        creations,
                    },
                    Actions::cont(),
                ),
                Ok(ControlFlow::Break(StoppedWorker {
                    worker,
                    shutdown,
                    stopped,
                })) => Self::finish_shutdown(creations, worker, shutdown, stopped),
                Err((departure, input)) => Self::unexpected_stop(
                    creations,
                    ProxyState::ShuttingDown(ProxyShutdown::ReturningWorker(departure)),
                    input,
                ),
            },
            ProxyShutdown::ReturningWorkerStart {
                kind,
                departure,
                failure,
            } => match departure.worker_stopped(stopped) {
                Ok(ControlFlow::Continue(departure)) => (
                    StableProxy {
                        state: ProxyState::ShuttingDown(ProxyShutdown::ReturningWorkerStart {
                            kind,
                            departure,
                            failure,
                        }),
                        creations,
                    },
                    Actions::cont(),
                ),
                Ok(ControlFlow::Break(StoppedWorker {
                    worker,
                    shutdown,
                    stopped,
                })) => {
                    let result = Self::worker_return_result(
                        worker.attempt.clone(),
                        failure,
                        shutdown,
                        stopped,
                    );
                    Self::finish_start_retirement(
                        creations,
                        kind,
                        WorkerStartRetirement::Result {
                            worker: Some(worker),
                            result,
                        },
                    )
                }
                Err((departure, input)) => Self::unexpected_stop(
                    creations,
                    ProxyState::ShuttingDown(ProxyShutdown::ReturningWorkerStart {
                        kind,
                        departure,
                        failure,
                    }),
                    input,
                ),
            },
            ProxyShutdown::ReturningPredecessor {
                departure,
                replaces,
                successor,
            } => match departure.worker_stopped(stopped) {
                Ok(ControlFlow::Continue(departure)) => (
                    StableProxy {
                        state: ProxyState::ShuttingDown(ProxyShutdown::ReturningPredecessor {
                            departure,
                            replaces,
                            successor,
                        }),
                        creations,
                    },
                    Actions::cont(),
                ),
                Ok(ControlFlow::Break(StoppedWorker {
                    worker,
                    shutdown,
                    stopped,
                })) => Self::finish_cancelled_replacement(
                    creations, replaces, successor, worker, shutdown, stopped,
                ),
                Err((departure, input)) => Self::unexpected_stop(
                    creations,
                    ProxyState::ShuttingDown(ProxyShutdown::ReturningPredecessor {
                        departure,
                        replaces,
                        successor,
                    }),
                    input,
                ),
            },
            ProxyShutdown::ReturningSuccessor {
                replaces,
                predecessor,
                departure,
                readiness,
            } => match departure.worker_stopped(stopped) {
                Ok(ControlFlow::Continue(departure)) => (
                    StableProxy {
                        state: ProxyState::ShuttingDown(ProxyShutdown::ReturningSuccessor {
                            replaces,
                            predecessor,
                            departure,
                            readiness,
                        }),
                        creations,
                    },
                    Actions::cont(),
                ),
                Ok(ControlFlow::Break(departure)) => {
                    Self::successor_departed(creations, replaces, predecessor, readiness, departure)
                }
                Err((departure, input)) => Self::unexpected_stop(
                    creations,
                    ProxyState::ShuttingDown(ProxyShutdown::ReturningSuccessor {
                        replaces,
                        predecessor,
                        departure,
                        readiness,
                    }),
                    input,
                ),
            },
            ProxyShutdown::Initializing {
                kind,
                initialization,
            } => match initialization {
                WorkerInitializationShutdown::Departing {
                    initialization,
                    departure,
                } => match Self::continue_initialization_shutdown(
                    creations,
                    kind,
                    Self::rejoin_initialization_departure(
                        initialization,
                        departure.worker_stopped(stopped),
                    ),
                ) {
                    Ok(changed) => changed,
                    Err((creations, shutdown, input)) => {
                        Self::unexpected_stop(creations, ProxyState::ShuttingDown(shutdown), input)
                    }
                },
                initialization => Self::unexpected_stop(
                    creations,
                    ProxyState::ShuttingDown(ProxyShutdown::Initializing {
                        kind,
                        initialization,
                    }),
                    stopped,
                ),
            },
            ProxyShutdown::Starting { kind, startup } => {
                let changed = match startup {
                    WorkerStartupShutdown::Departing { startup, departure } => {
                        Self::rejoin_startup_departure(startup, departure.worker_stopped(stopped))
                    }
                    startup => Err((startup, stopped)),
                };
                match Self::continue_startup_shutdown(creations, kind, changed) {
                    Ok(changed) => changed,
                    Err((creations, shutdown, input)) => {
                        Self::unexpected_stop(creations, ProxyState::ShuttingDown(shutdown), input)
                    }
                }
            }
            shutdown => {
                Self::unexpected_stop(creations, ProxyState::ShuttingDown(shutdown), stopped)
            }
        }
    }

    fn finish_shutdown(
        creations: CreationSequence,
        worker: CurrentWorker<W>,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        Self::stop_with(
            creations,
            ProxyRetirement::Worker(StoppedWorker {
                worker,
                shutdown,
                stopped,
            }),
        )
    }

    fn finish_start_retirement(
        creations: CreationSequence,
        kind: WorkerStartKind<W>,
        retirement: WorkerStartRetirement<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        let (worker, result) = retirement.into_start_result();
        match kind {
            WorkerStartKind::Initial => Self::report_and_stop_with(
                creations,
                ProxyRetirement::WorkerStart {
                    replaces: None,
                    predecessor: None,
                    worker,
                    marker: core::marker::PhantomData,
                },
                ProxyOutcome::Initial {
                    outcome: InitialWorkerOutcome::Resolved { result },
                },
            ),
            WorkerStartKind::Replacement {
                replaces,
                predecessor_shutdown: PredecessorShutdown::Settled(predecessor),
            } => Self::report_and_stop_with(
                creations,
                ProxyRetirement::WorkerStart {
                    replaces: Some(replaces.clone()),
                    predecessor,
                    worker,
                    marker: core::marker::PhantomData,
                },
                ProxyOutcome::Replacement {
                    outcome: ReplacementOutcome::Resolved { replaces, result },
                },
            ),
            WorkerStartKind::Replacement {
                replaces,
                predecessor_shutdown: PredecessorShutdown::Awaiting { id },
            } => (
                StableProxy {
                    state: ProxyState::ShuttingDown(ProxyShutdown::WaitingForPredecessor {
                        replaces,
                        shutdown: id,
                        worker,
                        result,
                    }),
                    creations,
                },
                Actions::cont(),
            ),
        }
    }

    fn unexpected_worker_start(
        creations: CreationSequence,
        shutdown: ProxyShutdown<W, P>,
        workers: CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        (
            StableProxy {
                state: ProxyState::ShuttingDown(shutdown),
                creations,
            },
            Self::diagnose(ProxyDiagnostic::UnexpectedWorkerStart {
                phase: ProxyPhase::ShuttingDown,
                workers,
            }),
        )
    }

    fn request_initialization(initialization: InitializeWorker<W, P>) -> ProxyActions<W, P> {
        Actions::send(ProxyEffects {
            worker_observations: InterpreterRequests::empty(),
            worker_initializations: InterpreterRequests::one(initialization),
            worker_startups: InterpreterRequests::empty(),
            worker_shutdowns: InterpreterRequests::empty(),
            worker_deliveries: Vec::new(),
            owner_outcomes: InterpreterRequests::empty(),
            diagnostics: InterpreterRequests::empty(),
        })
    }

    fn initialize_and_shutdown(
        initialization: InitializeWorker<W, P>,
        shutdown: ShutdownEstablished<StopOnShutdown<W>, Here>,
    ) -> ProxyActions<W, P> {
        Actions::send(ProxyEffects {
            worker_observations: InterpreterRequests::empty(),
            worker_initializations: InterpreterRequests::one(initialization),
            worker_startups: InterpreterRequests::empty(),
            worker_shutdowns: InterpreterRequests::one(shutdown),
            worker_deliveries: Vec::new(),
            owner_outcomes: InterpreterRequests::empty(),
            diagnostics: InterpreterRequests::empty(),
        })
    }

    fn finish_cancelled_replacement(
        creations: CreationSequence,
        replaces: WorkerAttempt,
        successor: WorkerAttempt,
        predecessor: CurrentWorker<W>,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        Self::stop_with(
            creations,
            ProxyRetirement::ReplacementCancelled {
                replaces,
                successor,
                predecessor: StoppedWorker {
                    worker: predecessor,
                    shutdown,
                    stopped,
                },
            },
        )
    }

    fn stop_with(
        creations: CreationSequence,
        retirement: ProxyRetirement<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        (
            StableProxy {
                state: ProxyState::Stopped(retirement),
                creations,
            },
            Actions::stop(),
        )
    }

    fn report_and_stop_with(
        creations: CreationSequence,
        retirement: ProxyRetirement<W, P>,
        outcome: ProxyOutcome<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        (
            StableProxy {
                state: ProxyState::Stopped(retirement),
                creations,
            },
            Actions::new(
                ProxyEffects {
                    worker_observations: InterpreterRequests::empty(),
                    worker_initializations: InterpreterRequests::empty(),
                    worker_startups: InterpreterRequests::empty(),
                    worker_shutdowns: InterpreterRequests::empty(),
                    worker_deliveries: Vec::new(),
                    owner_outcomes: InterpreterRequests::one(ReportToParent::new(outcome)),
                    diagnostics: InterpreterRequests::empty(),
                },
                Creations::empty(),
                behavior::Step::Stop(behavior::Stopped),
            ),
        )
    }
}

// Worker startup transitions.
impl<W, P> StableProxy<W, P>
where
    W: Behavior,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as Address>::Nonce: Copy + Eq,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    <StopOnShutdown<W> as Behavior>::Sends: SendSettlements,
    <W::Birth as BirthMode>::Child: ChildCreationProduct<BehaviorAddr<W>, behavior::ChildHead>,
    EstablishedRecipient<W::Protocol>: Send,
{
    fn settle_worker_startup(
        current: StableProxy<W, P>,
        input: WorkerStartup<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match current.state {
            ProxyState::Starting(WorkerStart {
                kind,
                phase:
                    WorkerStartPhase::Starting {
                        worker,
                        progress,
                        stopped,
                    },
            }) => match Self::admit_startup(&progress, input) {
                Ok(input) => match progress {
                    StartupProgress::WaitingForStart(startup) => Self::startup_waiting(
                        current.creations,
                        kind,
                        worker,
                        startup,
                        stopped,
                        input,
                    ),
                    StartupProgress::Running(startup) => Self::startup_running(
                        current.creations,
                        kind,
                        worker,
                        startup,
                        stopped,
                        input,
                    ),
                },
                Err(input) => Self::unexpected_startup(
                    current.creations,
                    ProxyState::Starting(WorkerStart {
                        kind,
                        phase: WorkerStartPhase::Starting {
                            worker,
                            progress,
                            stopped,
                        },
                    }),
                    input,
                ),
            },
            ProxyState::ShuttingDown(shutdown) => {
                Self::settle_shutdown_startup(current.creations, shutdown, input)
            }
            state => Self::unexpected_startup(current.creations, state, input),
        }
    }

    fn startup_waiting(
        creations: CreationSequence,
        kind: WorkerStartKind<W>,
        worker: CurrentWorker<W>,
        startup: WorkerStartupGrant<W, P>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
        input: WorkerStartup<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match input.into_started() {
            Ok(()) => (
                StableProxy {
                    state: ProxyState::Starting(WorkerStart {
                        kind,
                        phase: WorkerStartPhase::Starting {
                            worker,
                            progress: StartupProgress::Running(startup),
                            stopped,
                        },
                    }),
                    creations,
                },
                Actions::cont(),
            ),
            Err(input) => match input.into_start_rejection() {
                Ok((request, reason)) => match stopped {
                    Some(stopped) => Self::worker_start_empty(
                        creations,
                        kind,
                        worker.attempt.clone(),
                        WorkerStartResult::Unavailable {
                            attempt: worker.attempt,
                            drain: ProxyDrain::StartupRefused {
                                request,
                                reason,
                                shutdown: None,
                                stopped,
                            },
                        },
                    ),
                    None => Self::return_worker(
                        creations,
                        kind,
                        worker,
                        PreReadyFailure::StartupRefused { request, reason },
                    ),
                },
                Err(input) => Self::unexpected_startup(
                    creations,
                    ProxyState::Starting(WorkerStart {
                        kind,
                        phase: WorkerStartPhase::Starting {
                            worker,
                            progress: StartupProgress::WaitingForStart(startup),
                            stopped,
                        },
                    }),
                    input,
                ),
            },
        }
    }

    fn startup_running(
        creations: CreationSequence,
        kind: WorkerStartKind<W>,
        worker: CurrentWorker<W>,
        startup: WorkerStartupGrant<W, P>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
        input: WorkerStartup<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match input.into_ready() {
            Ok(readiness) => match stopped {
                Some(stopped) => Self::worker_start_empty(
                    creations,
                    kind,
                    worker.attempt.clone(),
                    WorkerStartResult::Unavailable {
                        attempt: worker.attempt,
                        drain: ProxyDrain::StartupCompleted {
                            readiness,
                            shutdown: None,
                            stopped,
                        },
                    },
                ),
                None => Self::worker_start_ready(creations, kind, worker, readiness),
            },
            Err(input) => match input.into_rejection() {
                Ok(rejection) => match stopped {
                    Some(stopped) => Self::worker_start_empty(
                        creations,
                        kind,
                        worker.attempt.clone(),
                        WorkerStartResult::Unavailable {
                            attempt: worker.attempt,
                            drain: ProxyDrain::StartupRejected {
                                rejection,
                                shutdown: None,
                                stopped,
                            },
                        },
                    ),
                    None => Self::return_worker(
                        creations,
                        kind,
                        worker,
                        PreReadyFailure::StartupRejected { rejection },
                    ),
                },
                Err(input) => Self::unexpected_startup(
                    creations,
                    ProxyState::Starting(WorkerStart {
                        kind,
                        phase: WorkerStartPhase::Starting {
                            worker,
                            progress: StartupProgress::Running(startup),
                            stopped,
                        },
                    }),
                    input,
                ),
            },
        }
    }

    fn unexpected_startup(
        creations: CreationSequence,
        state: ProxyState<W, P>,
        startup: WorkerStartup<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        let phase = state.phase();
        (
            StableProxy { state, creations },
            Self::diagnose(ProxyDiagnostic::UnexpectedWorkerStartup { phase, startup }),
        )
    }
}

// Worker initialization transitions.
impl<W, P> StableProxy<W, P>
where
    W: Behavior,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as Address>::Nonce: Copy + Eq,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    <StopOnShutdown<W> as Behavior>::Sends: SendSettlements,
    <W::Birth as BirthMode>::Child: ChildCreationProduct<BehaviorAddr<W>, behavior::ChildHead>,
    EstablishedRecipient<W::Protocol>: Send,
{
    fn worker_initialized(
        current: StableProxy<W, P>,
        initialization: WorkerInitializationReport<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match current.state {
            ProxyState::Starting(WorkerStart {
                kind,
                phase: WorkerStartPhase::Initializing { worker, stopped },
            }) => match worker.admit_initialization(initialization) {
                Ok(initialization) => Self::initialization_resolved(
                    current.creations,
                    kind,
                    worker,
                    stopped,
                    initialization,
                ),
                Err(initialization) => Self::unexpected_start_initialization(
                    current.creations,
                    kind,
                    worker,
                    stopped,
                    initialization,
                ),
            },
            ProxyState::ShuttingDown(shutdown) => {
                Self::shutdown_worker_initialized(current.creations, shutdown, initialization)
            }
            state => {
                let phase = state.phase();
                (
                    StableProxy {
                        state,
                        creations: current.creations,
                    },
                    Self::diagnose(ProxyDiagnostic::UnexpectedWorkerInitialization {
                        phase,
                        initialization,
                    }),
                )
            }
        }
    }

    fn initialization_resolved(
        creations: CreationSequence,
        kind: WorkerStartKind<W>,
        worker: CurrentWorker<W>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
        initialization: WorkerInitializationReport<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match initialization {
            WorkerInitializationReport::ReadyForStartup {
                startup, permit, ..
            } => match stopped {
                Some(stopped) => Self::worker_start_empty(
                    creations,
                    kind,
                    worker.attempt.clone(),
                    WorkerStartResult::Unavailable {
                        attempt: worker.attempt,
                        drain: ProxyDrain::InitializationCompleted {
                            permit,
                            startup,
                            shutdown: None,
                            stopped,
                        },
                    },
                ),
                None => {
                    let request = StartWorker::new(startup, permit);
                    let startup = request.attempt();
                    (
                        StableProxy {
                            state: ProxyState::Starting(WorkerStart {
                                kind,
                                phase: WorkerStartPhase::Starting {
                                    worker,
                                    progress: StartupProgress::WaitingForStart(startup),
                                    stopped: None,
                                },
                            }),
                            creations,
                        },
                        Self::begin_startup(request),
                    )
                }
            },
            WorkerInitializationReport::EffectsRejected {
                startup, failure, ..
            } => match stopped {
                Some(stopped) => Self::worker_start_empty(
                    creations,
                    kind,
                    worker.attempt.clone(),
                    WorkerStartResult::Unavailable {
                        attempt: worker.attempt,
                        drain: ProxyDrain::InitializationRejected {
                            failure,
                            startup,
                            shutdown: None,
                            stopped,
                        },
                    },
                ),
                None => Self::return_worker(
                    creations,
                    kind,
                    worker,
                    PreReadyFailure::InitializationEffects { failure, startup },
                ),
            },
            WorkerInitializationReport::Stopped {
                worker: worker_attempt,
                initialization,
                startup,
                stopped: returned_stop,
            } => match worker.admit_stop(returned_stop) {
                Ok(returned_stop) => {
                    let drain = ProxyDrain::InitializationStopped {
                        startup,
                        shutdown: None,
                        observed: stopped,
                        returned: returned_stop,
                    };
                    Self::worker_start_empty(
                        creations,
                        kind,
                        worker.attempt.clone(),
                        WorkerStartResult::Unavailable {
                            attempt: worker.attempt,
                            drain,
                        },
                    )
                }
                Err(returned_stop) => Self::unexpected_start_initialization(
                    creations,
                    kind,
                    worker,
                    stopped,
                    WorkerInitializationReport::Stopped {
                        worker: worker_attempt,
                        initialization,
                        startup,
                        stopped: returned_stop,
                    },
                ),
            },
        }
    }

    fn unexpected_start_initialization(
        creations: CreationSequence,
        kind: WorkerStartKind<W>,
        worker: CurrentWorker<W>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
        initialization: WorkerInitializationReport<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        let phase = ProxyPhase::Initializing;
        (
            StableProxy {
                state: ProxyState::Starting(WorkerStart {
                    kind,
                    phase: WorkerStartPhase::Initializing { worker, stopped },
                }),
                creations,
            },
            Self::diagnose(ProxyDiagnostic::UnexpectedWorkerInitialization {
                phase,
                initialization,
            }),
        )
    }

    fn begin_startup(request: StartWorker<W, P>) -> ProxyActions<W, P> {
        Actions::send(ProxyEffects {
            worker_observations: InterpreterRequests::empty(),
            worker_initializations: InterpreterRequests::empty(),
            worker_startups: InterpreterRequests::one(request),
            worker_shutdowns: InterpreterRequests::empty(),
            worker_deliveries: Vec::new(),
            owner_outcomes: InterpreterRequests::empty(),
            diagnostics: InterpreterRequests::empty(),
        })
    }

    fn return_worker(
        creations: CreationSequence,
        kind: WorkerStartKind<W>,
        worker: CurrentWorker<W>,
        failure: PreReadyFailure<W, P>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        let (departure, shutdown) = WorkerStopping::begin(worker);
        (
            StableProxy {
                state: ProxyState::Starting(WorkerStart {
                    kind,
                    phase: WorkerStartPhase::ReturningWorker { departure, failure },
                }),
                creations,
            },
            Self::request_worker_shutdown(shutdown),
        )
    }
}

// Worker shutdown settlement transitions.
impl<W, P> StableProxy<W, P>
where
    W: Behavior,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as Address>::Nonce: Copy + Eq,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    <StopOnShutdown<W> as Behavior>::Sends: SendSettlements,
    <W::Birth as BirthMode>::Child: ChildCreationProduct<BehaviorAddr<W>, behavior::ChildHead>,
    EstablishedRecipient<W::Protocol>: Send,
{
    fn worker_shutdown_resolved(
        current: StableProxy<W, P>,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match current.state {
            ProxyState::Starting(WorkerStart {
                kind:
                    WorkerStartKind::Replacement {
                        replaces,
                        predecessor_shutdown: PredecessorShutdown::Awaiting { id },
                    },
                phase,
            }) if shutdown.id() == id => (
                StableProxy {
                    state: ProxyState::Starting(WorkerStart {
                        kind: WorkerStartKind::Replacement {
                            replaces,
                            predecessor_shutdown: PredecessorShutdown::Settled(Some(shutdown)),
                        },
                        phase,
                    }),
                    creations: current.creations,
                },
                Actions::cont(),
            ),
            ProxyState::Starting(WorkerStart { kind, phase }) => {
                Self::worker_start_shutdown_resolved(current.creations, kind, phase, shutdown)
            }
            ProxyState::Replacing(replacement) => {
                Self::replacement_shutdown_resolved(current.creations, replacement, shutdown)
            }
            ProxyState::ShuttingDown(proxy_shutdown) => {
                Self::shutdown_resolved(current.creations, proxy_shutdown, shutdown)
            }
            state => Self::unexpected_shutdown(current.creations, state, shutdown),
        }
    }

    fn worker_start_shutdown_resolved(
        creations: CreationSequence,
        kind: WorkerStartKind<W>,
        phase: WorkerStartPhase<W, P>,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        match phase {
            WorkerStartPhase::ReturningWorker { departure, failure } => {
                match departure.shutdown_resolved(shutdown) {
                    Ok(ControlFlow::Continue(departure)) => (
                        StableProxy {
                            state: ProxyState::Starting(WorkerStart {
                                kind,
                                phase: WorkerStartPhase::ReturningWorker { departure, failure },
                            }),
                            creations,
                        },
                        Actions::cont(),
                    ),
                    Ok(ControlFlow::Break(StoppedWorker {
                        worker,
                        shutdown,
                        stopped,
                    })) => {
                        Self::worker_returned(creations, kind, worker, failure, shutdown, stopped)
                    }
                    Err((departure, input)) => Self::unexpected_shutdown(
                        creations,
                        ProxyState::Starting(WorkerStart {
                            kind,
                            phase: WorkerStartPhase::ReturningWorker { departure, failure },
                        }),
                        input,
                    ),
                }
            }
            phase => Self::unexpected_shutdown(
                creations,
                ProxyState::Starting(WorkerStart { kind, phase }),
                shutdown,
            ),
        }
    }

    fn unexpected_shutdown(
        creations: CreationSequence,
        state: ProxyState<W, P>,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        let phase = state.phase();
        (
            StableProxy { state, creations },
            Self::diagnose(ProxyDiagnostic::UnexpectedWorkerShutdown { phase, shutdown }),
        )
    }

    fn worker_returned(
        creations: CreationSequence,
        kind: WorkerStartKind<W>,
        worker: CurrentWorker<W>,
        failure: PreReadyFailure<W, P>,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> (StableProxy<W, P>, ProxyActions<W, P>) {
        let worker_attempt = worker.attempt.clone();
        let result = Self::worker_return_result(worker.attempt, failure, shutdown, stopped);
        Self::worker_start_empty(creations, kind, worker_attempt, result)
    }

    fn worker_return_result(
        worker_attempt: WorkerAttempt,
        failure: PreReadyFailure<W, P>,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> WorkerStartResult<W, P> {
        let result = match failure {
            PreReadyFailure::InitializationEffects { failure, startup } => {
                WorkerStartResult::Unavailable {
                    attempt: worker_attempt,
                    drain: ProxyDrain::InitializationRejected {
                        failure,
                        startup,
                        shutdown: Some(shutdown),
                        stopped,
                    },
                }
            }
            PreReadyFailure::StartupRefused { request, reason } => WorkerStartResult::Unavailable {
                attempt: worker_attempt,
                drain: ProxyDrain::StartupRefused {
                    request,
                    reason,
                    shutdown: Some(shutdown),
                    stopped,
                },
            },
            PreReadyFailure::StartupRejected { rejection } => WorkerStartResult::Unavailable {
                attempt: worker_attempt,
                drain: ProxyDrain::StartupRejected {
                    rejection,
                    shutdown: Some(shutdown),
                    stopped,
                },
            },
        };
        result
    }
}
