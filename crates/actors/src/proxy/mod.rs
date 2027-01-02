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

mod operation;
mod protocol;
mod state;

use crate::worker::{
    InitializationAttempt, InitializeWorker, WorkerAttempt, WorkerInitializationFailure,
    WorkerInitializationReport,
};
pub(crate) use operation::ProxyOperationId;
pub(crate) use operation::ProxyOperationWitness;
pub(crate) use operation::{
    InitialProxyProgress, InitialProxyReport, PendingProxyInput, SettledInitialProxy,
};
pub use operation::{ProxyControlAdmission, ProxyInputReceipt, ProxyInputResult, ProxyOperation};
use protocol::{InitialOwner, ProxyCommand, ProxyEvent};
pub use protocol::{
    InitialWorkerOutcome, ProxyControl, ProxyDiagnostic, ProxyDrain, ProxyEffects, ProxyOutcome,
    ProxyPhase, ReplacementOutcome,
};
pub use state::WorkerStartResult;
use state::{CurrentWorker, PendingWorker, StoppedWorker, WorkerCreation, WorkerStopping};
use state::{
    PredecessorReturn, PredecessorShutdown, ProxyReplacement, ProxyRetirement, ProxyShutdown,
    ProxyState, ReplacementCompletion, WorkerInitializationRetirement,
    WorkerInitializationShutdown, WorkerStart, WorkerStartKind, WorkerStartPhase,
    WorkerStartRetirement,
};
pub(crate) use state::{
    StableProxyCreation, StableProxyCreationSettlement, identity as proxy_creation_identity,
    resolve as resolve_proxy_creation,
};

/// One stable service identity backed by zero or one exact current worker.
pub struct StableProxy<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    state: ProxyState<W>,
    creations: CreationSequence,
}

impl<W> StableProxy<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    const fn dormant() -> Self {
        Self {
            state: ProxyState::Dormant,
            creations: CreationSequence::new(),
        }
    }

    /// Construct an empty proxy.
    ///
    /// Construction starts no worker and performs no runtime effect. Readiness
    /// follows only after fresh creation and initialization settle.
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

impl<W> Default for StableProxy<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod shutdown_ownership_tests {
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::{Duration, Instant};

    use core::ops::ControlFlow;

    use behavior::{
        Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase, ChildCreationOutcome,
        ChildHead, ChildNamespaceExhausted, CommittedChild, CreationId, CreationSequence,
        CreationSettlement, CreationsSettled, EndpointAddress, EstablishedActor, ItemSettlement,
        Never, NoBirths, Protocol, SettledItem, Step, Stopped, User,
    };

    use crate::worker::{WorkerInitializationOutcome, WorkerInitializationReport};
    use crate::{
        Activate, Active, ChildStopped, EstablishedShutdownResolved, Exit, ProxyPhase, ShutdownId,
        StopOnShutdown,
    };

    use super::{
        CurrentWorker, InitializationAttempt, ProxyControl, ProxyOutcome, ReplacementOutcome,
        StableProxy, WorkerAttempt, WorkerInitializationRetirement, WorkerInitializationShutdown,
        WorkerStopping,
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

        fn address<P>(_: &SearchEndpoint) -> Self
        where
            P: Protocol<Addr = Self>,
        {
            SearchAddress
        }
    }

    struct SearchWorker;

    impl Protocol for SearchWorker {
        type Addr = SearchAddress;
        type Msg = ();
    }

    impl BehaviorBase for SearchWorker {
        type Base = Self;

        fn base(&self) -> &Self::Base {
            self
        }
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

        let (retained, contradictory) = StableProxy::<SearchWorker>::retain_initialization_stop(
            departing,
            worker,
            initialization,
            initialization_stop,
        );
        assert!(contradictory.is_none());
        let shutdown = match retained {
            ControlFlow::Continue(shutdown) => shutdown,
            ControlFlow::Break(_) => panic!("shutdown still awaits its settlement"),
        };
        let WorkerInitializationShutdown::Departing {
            initialization:
                Some(WorkerInitializationRetirement::Stopped {
                    initialization_stop: Some(retained_stop),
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

        let (retained, contradictory) = StableProxy::<SearchWorker>::retain_initialization_stop(
            departing,
            worker,
            initialization,
            initialization_stop,
        );
        assert!(contradictory.is_none());
        let shutdown = match retained {
            ControlFlow::Continue(shutdown) => shutdown,
            ControlFlow::Break(_) => panic!("shutdown still awaits its settlement"),
        };
        let WorkerInitializationShutdown::Departing {
            initialization:
                Some(WorkerInitializationRetirement::Stopped {
                    initialization_stop: None,
                }),
            departure,
        } = shutdown
        else {
            panic!("the initialization stop occupies one ownership slot");
        };

        assert_eq!(departure.stopped(), Some(&initialization_stop));
    }

    fn ready_search_proxy() -> (Active<StableProxy<SearchWorker>>, CreationId) {
        let mut proxy = StableProxy::<SearchWorker>::new()
            .initialize()
            .expect("proxy initializes")
            .behavior;
        let creating = proxy
            .on(ProxyControl::start(SearchWorker))
            .expect("initial worker start");
        let created = creating
            .creates
            .into_iter()
            .next()
            .expect("initial worker creation");
        let (worker_id, _def, kind) = created.into_parts();
        let actor = EstablishedActor::issued(SearchInstalled::new(SearchEndpoint));
        let init_actions = proxy
            .on(CreationsSettled::new(CreationSettlement::Settled(
                [SettledItem::Attempted(ItemSettlement::Accepted(
                    ChildCreationOutcome::Established(CommittedChild::<
                        StopOnShutdown<SearchWorker>,
                        ChildHead,
                    >::new(
                        worker_id, kind, actor
                    )),
                ))]
                .into_iter()
                .collect(),
            )))
            .expect("worker birth settled");
        let init_req = init_actions
            .sends
            .worker_initializations
            .into_requests()
            .pop()
            .expect("worker initialization requested");
        let _ready = proxy
            .on(init_req.resolve(WorkerInitializationOutcome::Ready))
            .expect("worker initialization ready");
        assert_eq!(proxy.definition().phase(), ProxyPhase::Ready);
        (proxy, worker_id)
    }

    fn foreign_shutdown_id() -> ShutdownId {
        let now = Instant::now();
        let (mut other_proxy, w1_id) = ready_search_proxy();
        let first_replace = other_proxy
            .on(ProxyControl::replace(SearchWorker))
            .expect("other proxy first replace");
        let first_id = first_replace
            .sends
            .worker_shutdowns
            .into_requests()
            .pop()
            .expect("first shutdown id")
            .id;
        let _ack1 = other_proxy
            .on(EstablishedShutdownResolved::accepted(first_id))
            .expect("first shutdown settled");
        let creating2 = other_proxy
            .on(ChildStopped::new(w1_id, Ok(Exit::Normal), now))
            .expect("first worker stopped");
        let (w2_id, _def, w2_kind) = creating2
            .creates
            .into_iter()
            .next()
            .expect("second worker birth")
            .into_parts();
        let w2_actor = EstablishedActor::issued(SearchInstalled::new(SearchEndpoint));
        let init2 = other_proxy
            .on(CreationsSettled::new(CreationSettlement::Settled(
                [SettledItem::Attempted(ItemSettlement::Accepted(
                    ChildCreationOutcome::Established(CommittedChild::<
                        StopOnShutdown<SearchWorker>,
                        ChildHead,
                    >::new(
                        w2_id, w2_kind, w2_actor
                    )),
                ))]
                .into_iter()
                .collect(),
            )))
            .expect("second worker birth settled");
        let init_req2 = init2
            .sends
            .worker_initializations
            .into_requests()
            .pop()
            .expect("second worker init");
        let _ready2 = other_proxy
            .on(init_req2.resolve(WorkerInitializationOutcome::Ready))
            .expect("second worker ready");
        let shutting_down = other_proxy
            .on(ProxyControl::shutdown())
            .expect("other proxy second shutdown");
        let second_id = shutting_down
            .sends
            .worker_shutdowns
            .into_requests()
            .pop()
            .expect("second shutdown request")
            .id;
        assert_ne!(second_id, first_id);
        second_id
    }

    #[test]
    fn behavior_base_returns_active_proxy_and_admit_initialization_checks_both_attempts() {
        let (proxy, _worker_id) = ready_search_proxy();
        assert_eq!(proxy.definition().base().phase(), ProxyPhase::Ready);

        let mut creations = CreationSequence::new();
        let c1 = creations.issue().expect("creation 1");
        let c2 = creations.issue().expect("creation 2");
        let attempt_a = WorkerAttempt::issued(c1);
        let attempt_b = WorkerAttempt::issued(c2);
        let init_a1 = InitializationAttempt::issued(&attempt_a);
        let init_a2 = InitializationAttempt::issued(&attempt_a);
        let current = CurrentWorker {
            attempt: attempt_a.clone(),
            initialization: init_a1.clone(),
            actor: EstablishedActor::<StopOnShutdown<SearchWorker>>::issued(SearchInstalled::new(
                SearchEndpoint,
            )),
        };

        let mismatched_init: WorkerInitializationReport<SearchWorker> =
            WorkerInitializationReport::Ready {
                worker: attempt_a.clone(),
                initialization: init_a2,
            };
        let rejected_init = current.admit_initialization(mismatched_init);
        assert!(rejected_init.is_err());

        let mismatched_worker: WorkerInitializationReport<SearchWorker> =
            WorkerInitializationReport::Ready {
                worker: attempt_b,
                initialization: init_a1.clone(),
            };
        let rejected_worker = current.admit_initialization(mismatched_worker);
        assert!(rejected_worker.is_err());

        let exact_report: WorkerInitializationReport<SearchWorker> =
            WorkerInitializationReport::Ready {
                worker: attempt_a,
                initialization: init_a1,
            };
        let accepted = current.admit_initialization(exact_report);
        assert!(accepted.is_ok());
    }

    #[test]
    fn predecessor_shutdown_correlation_rejects_foreign_ids_across_replacement_and_drain() {
        let now = Instant::now();
        let foreign_id = foreign_shutdown_id();

        // 1. Starting(Replacement { predecessor_shutdown: Awaiting { id } })
        {
            let (mut proxy, w1_id) = ready_search_proxy();
            let replacing = proxy
                .on(ProxyControl::replace(SearchWorker))
                .expect("replace 1");
            let pred_id = replacing
                .sends
                .worker_shutdowns
                .into_requests()
                .pop()
                .expect("predecessor shutdown 1")
                .id;
            let _creating_w2 = proxy
                .on(ChildStopped::new(w1_id, Ok(Exit::Normal), now))
                .expect("predecessor stopped 1");

            let foreign = proxy
                .on(EstablishedShutdownResolved::accepted(foreign_id))
                .expect("foreign shutdown delivered 1");
            assert_eq!(foreign.sends.diagnostics.len(), 1);

            let exact = proxy
                .on(EstablishedShutdownResolved::accepted(pred_id))
                .expect("exact predecessor shutdown 1");
            assert!(exact.sends.diagnostics.is_empty());
        }

        // 2. ProxyShutdown::WaitingForCreation (ProxyShutdown::settle_predecessor)
        {
            let (mut proxy, w1_id) = ready_search_proxy();
            let replacing = proxy
                .on(ProxyControl::replace(SearchWorker))
                .expect("replace 2");
            let pred_id = replacing
                .sends
                .worker_shutdowns
                .into_requests()
                .pop()
                .expect("predecessor shutdown 2")
                .id;
            let creating_w2 = proxy
                .on(ChildStopped::new(w1_id, Ok(Exit::Normal), now))
                .expect("predecessor stopped 2");
            let w2_creates = creating_w2.creates;
            let _draining = proxy
                .on(ProxyControl::shutdown())
                .expect("owner shutdown 2");

            let foreign = proxy
                .on(EstablishedShutdownResolved::accepted(foreign_id))
                .expect("foreign shutdown delivered 2");
            assert_eq!(foreign.sends.diagnostics.len(), 1);

            let exact = proxy
                .on(EstablishedShutdownResolved::accepted(pred_id))
                .expect("exact predecessor shutdown 2");
            assert!(exact.sends.diagnostics.is_empty());

            let terminal = proxy
                .on(CreationsSettled::new(CreationSettlement::Rejected {
                    creations: w2_creates,
                    reason: ChildNamespaceExhausted,
                }))
                .expect("w2 creation rejected 2");
            assert_eq!(terminal.become_, Step::Stop(Stopped));
        }

        // 3. ProxyReplacement::SuccessorResultAwaitingShutdown
        {
            let (mut proxy, w1_id) = ready_search_proxy();
            let replacing = proxy
                .on(ProxyControl::replace(SearchWorker))
                .expect("replace 3");
            let pred_id = replacing
                .sends
                .worker_shutdowns
                .into_requests()
                .pop()
                .expect("predecessor shutdown 3")
                .id;
            let creating_w2 = proxy
                .on(ChildStopped::new(w1_id, Ok(Exit::Normal), now))
                .expect("predecessor stopped 3");
            let (w2_id, _def, w2_kind) = creating_w2
                .creates
                .into_iter()
                .next()
                .expect("w2 birth 3")
                .into_parts();
            let w2_actor = EstablishedActor::issued(SearchInstalled::new(SearchEndpoint));
            let w2_init = proxy
                .on(CreationsSettled::new(CreationSettlement::Settled(
                    [SettledItem::Attempted(ItemSettlement::Accepted(
                        ChildCreationOutcome::Established(CommittedChild::<
                            StopOnShutdown<SearchWorker>,
                            ChildHead,
                        >::new(
                            w2_id, w2_kind, w2_actor
                        )),
                    ))]
                    .into_iter()
                    .collect(),
                )))
                .expect("w2 birth settled 3");
            let w2_init_req = w2_init
                .sends
                .worker_initializations
                .into_requests()
                .pop()
                .expect("w2 init req 3");
            let _awaiting_pred = proxy
                .on(w2_init_req.resolve(WorkerInitializationOutcome::Ready))
                .expect("w2 ready awaiting predecessor 3");

            let foreign = proxy
                .on(EstablishedShutdownResolved::accepted(foreign_id))
                .expect("foreign shutdown delivered 3");
            assert_eq!(foreign.sends.diagnostics.len(), 1);
            assert_eq!(proxy.definition().phase(), ProxyPhase::Replacing);

            let exact = proxy
                .on(EstablishedShutdownResolved::accepted(pred_id))
                .expect("exact predecessor shutdown 3");
            assert!(exact.sends.diagnostics.is_empty());
            assert_eq!(proxy.definition().phase(), ProxyPhase::Ready);
        }

        // 4. ProxyShutdown::WaitingForPredecessor
        {
            let (mut proxy, w1_id) = ready_search_proxy();
            let replacing = proxy
                .on(ProxyControl::replace(SearchWorker))
                .expect("replace 4");
            let pred_id = replacing
                .sends
                .worker_shutdowns
                .into_requests()
                .pop()
                .expect("predecessor shutdown 4")
                .id;
            let creating_w2 = proxy
                .on(ChildStopped::new(w1_id, Ok(Exit::Normal), now))
                .expect("predecessor stopped 4");
            let _w2_failed = proxy
                .on(CreationsSettled::new(CreationSettlement::Rejected {
                    creations: creating_w2.creates,
                    reason: ChildNamespaceExhausted,
                }))
                .expect("w2 creation rejected 4");
            let _draining = proxy
                .on(ProxyControl::shutdown())
                .expect("owner shutdown 4");

            let foreign = proxy
                .on(EstablishedShutdownResolved::accepted(foreign_id))
                .expect("foreign shutdown delivered 4");
            assert_eq!(foreign.sends.diagnostics.len(), 1);
            assert_eq!(foreign.become_, Step::Continue);

            let exact = proxy
                .on(EstablishedShutdownResolved::accepted(pred_id))
                .expect("exact predecessor shutdown 4");
            assert!(exact.sends.diagnostics.is_empty());
            assert_eq!(exact.become_, Step::Stop(Stopped));
            let outcomes = exact.sends.owner_outcomes.into_requests();
            assert_eq!(outcomes.len(), 1);
            assert!(matches!(
                &outcomes[0].report,
                ProxyOutcome::Replacement {
                    outcome: ReplacementOutcome::RetainedByProxy { replaces, .. },
                } if replaces.creation() == w1_id
            ));
        }
    }
}

impl<W> BehaviorBase for StableProxy<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    type Base = Self;

    fn base(&self) -> &Self::Base {
        self
    }
}

impl<W> StableProxy<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as Address>::Nonce: Copy + Eq,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    <StopOnShutdown<W> as Behavior>::Sends: SendSettlements,
    <W::Birth as BirthMode>::Child: ChildCreationProduct<BehaviorAddr<W>, ChildHead>,
    EstablishedRecipient<W::Protocol>: Send,
{
    fn accept(current: StableProxy<W>, event: ProxyEvent<W>) -> (StableProxy<W>, ProxyActions<W>) {
        match event {
            ProxyEvent::Service(service) => Self::service(current, service),
            ProxyEvent::Owner(control) => Self::owner(current, control),
            ProxyEvent::WorkerCreationsSettled(workers) => Self::workers_created(current, workers),
            ProxyEvent::WorkerInitialization(initialization) => {
                Self::worker_initialized(current, initialization)
            }
            ProxyEvent::WorkerShutdownResolved(shutdown) => {
                Self::worker_shutdown_resolved(current, shutdown)
            }
            ProxyEvent::WorkerStopped(stopped) => Self::worker_stopped(current, stopped),
        }
    }

    fn service(
        current: StableProxy<W>,
        service: User<BehaviorAddr<W>, <W::Protocol as Protocol>::Msg>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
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
        current: StableProxy<W>,
        control: ProxyControl<W>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        match control.command {
            ProxyCommand::Start(submission, owner) => {
                Self::start_initial(current, submission.worker, owner)
            }
            ProxyCommand::Replace(submission) => Self::replace_worker(current, submission.worker),
            ProxyCommand::Shutdown => Self::owner_shutdown(current),
        }
    }

    fn start_initial(
        current: StableProxy<W>,
        worker: W,
        owner: InitialOwner,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        match current.state {
            ProxyState::Dormant => Self::begin_initial(current.creations, worker, owner),
            state => {
                let phase = state.phase();
                let outcome = ProxyOutcome::Initial {
                    outcome: InitialWorkerOutcome::Overlap { worker, phase },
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
        owner: InitialOwner,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        match PendingWorker::birth(&mut creations, worker) {
            Ok((pending_worker, creation)) => {
                let observation = ObserveChild::new(pending_worker.creation());
                (
                    StableProxy {
                        state: ProxyState::Starting(WorkerStart {
                            kind: WorkerStartKind::Initial(owner),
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
            Err(worker) => (
                StableProxy {
                    state: ProxyState::Dormant,
                    creations,
                },
                Self::report(ProxyOutcome::Initial {
                    outcome: InitialWorkerOutcome::WorkerAttemptsExhausted { worker },
                }),
            ),
        }
    }

    fn workers_created(
        current: StableProxy<W>,
        workers: CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        match current.state {
            ProxyState::Starting(WorkerStart {
                kind,
                phase: WorkerStartPhase::Creating { worker, stopped },
            }) => match worker.created(workers, stopped) {
                WorkerCreation::Initializing { worker, stopped } => {
                    Self::await_initialization(current.creations, kind, worker, stopped)
                }
                WorkerCreation::Rejected { rejection, stopped } => Self::worker_creation_rejected(
                    current.creations,
                    kind,
                    WorkerStartResult::CreationRejected { rejection, stopped },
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
        current: StableProxy<W>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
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
        start: WorkerStart<W>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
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
        phase: WorkerStartPhase<W>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> Result<WorkerStartPhase<W>, (WorkerStartPhase<W>, ChildStopped<BehaviorAddr<W>>)> {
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
            phase => Err((phase, stopped)),
        }
    }

    fn unexpected_stop(
        creations: CreationSequence,
        state: ProxyState<W>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        let phase = state.phase();
        (
            StableProxy { state, creations },
            Self::diagnose(ProxyDiagnostic::UnexpectedWorkerStop { phase, stopped }),
        )
    }

    fn await_initialization(
        creations: CreationSequence,
        kind: WorkerStartKind,
        worker: CurrentWorker<W>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        let request = InitializeWorker::<W>::new(
            worker.attempt.clone(),
            worker.initialization.clone(),
            worker.actor.recipient(),
        );
        (
            StableProxy {
                state: ProxyState::Starting(WorkerStart {
                    kind,
                    phase: WorkerStartPhase::Initializing { worker, stopped },
                }),
                creations,
            },
            Self::request_initialization(request),
        )
    }

    fn worker_creation_rejected(
        creations: CreationSequence,
        kind: WorkerStartKind,
        result: WorkerStartResult<W>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        match kind {
            WorkerStartKind::Initial(_) => (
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
        kind: WorkerStartKind,
        worker: CurrentWorker<W>,
        result: WorkerStartResult<W>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        match kind {
            WorkerStartKind::Initial(_) => (
                StableProxy {
                    state: ProxyState::Ready { worker },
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
                ReplacementCompletion::Ready { worker, result },
            ),
        }
    }

    fn worker_start_empty(
        creations: CreationSequence,
        kind: WorkerStartKind,
        previous: WorkerAttempt,
        result: WorkerStartResult<W>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        match kind {
            WorkerStartKind::Initial(_) => (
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
    ) -> ProxyActions<W> {
        Actions::new(
            ProxyEffects {
                worker_observations: InterpreterRequests::one(observation),
                worker_initializations: InterpreterRequests::empty(),
                worker_shutdowns: InterpreterRequests::empty(),
                worker_deliveries: Vec::new(),
                owner_outcomes: InterpreterRequests::empty(),
                diagnostics: InterpreterRequests::empty(),
            },
            Creations::one(creation),
            behavior::Step::Continue,
        )
    }

    fn report(outcome: ProxyOutcome<W>) -> ProxyActions<W> {
        Actions::send(ProxyEffects {
            worker_observations: InterpreterRequests::empty(),
            worker_initializations: InterpreterRequests::empty(),
            worker_shutdowns: InterpreterRequests::empty(),
            worker_deliveries: Vec::new(),
            owner_outcomes: InterpreterRequests::one(ReportToParent::new(outcome)),
            diagnostics: InterpreterRequests::empty(),
        })
    }

    fn diagnose(diagnostic: ProxyDiagnostic<W>) -> ProxyActions<W> {
        Actions::send(ProxyEffects {
            worker_observations: InterpreterRequests::empty(),
            worker_initializations: InterpreterRequests::empty(),
            worker_shutdowns: InterpreterRequests::empty(),
            worker_deliveries: Vec::new(),
            owner_outcomes: InterpreterRequests::empty(),
            diagnostics: InterpreterRequests::one(ReportToParent::new(diagnostic)),
        })
    }
}

impl<W> Behavior for StableProxy<W>
where
    W: Behavior,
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
    type Event = ProxyEvent<W>;
    type Sends = ProxyEffects<
        InterpreterRequests<ObserveChild<W::Protocol, ChildHead>>,
        InterpreterRequests<InitializeWorker<W>>,
        InterpreterRequests<ShutdownEstablished<StopOnShutdown<W>, Here>>,
        Vec<EstablishedDelivery<W::Protocol>>,
        InterpreterRequests<ReportToParent<ProxyOutcome<W>>>,
        InterpreterRequests<ReportToParent<ProxyDiagnostic<W>>>,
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

type ProxyActions<W> = Actions<
    BehaviorAddr<W>,
    Never,
    ProxyEffects<
        InterpreterRequests<ObserveChild<<W as Behavior>::Protocol, ChildHead>>,
        InterpreterRequests<InitializeWorker<W>>,
        InterpreterRequests<ShutdownEstablished<StopOnShutdown<W>, Here>>,
        Vec<EstablishedDelivery<<W as Behavior>::Protocol>>,
        InterpreterRequests<ReportToParent<ProxyOutcome<W>>>,
        InterpreterRequests<ReportToParent<ProxyDiagnostic<W>>>,
    >,
    Births<StopOnShutdown<W>>,
>;

// Worker replacement transitions.
impl<W> StableProxy<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as Address>::Nonce: Copy + Eq,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    <StopOnShutdown<W> as Behavior>::Sends: SendSettlements,
    <W::Birth as BirthMode>::Child: ChildCreationProduct<BehaviorAddr<W>, ChildHead>,
    EstablishedRecipient<W::Protocol>: Send,
{
    fn replace_worker(current: StableProxy<W>, worker: W) -> (StableProxy<W>, ProxyActions<W>) {
        match current.state {
            ProxyState::Ready {
                worker: current_worker,
            } => {
                let replaces = current_worker.attempt.clone();
                let mut creations = current.creations;
                match PendingWorker::replacement(&mut creations, replaces.creation(), worker) {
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
                    Err(worker) => (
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
                            },
                        }),
                    ),
                }
            }
            ProxyState::EmptyAfter { previous } => {
                let mut creations = current.creations;
                match PendingWorker::replacement(&mut creations, previous.creation(), worker) {
                    Ok((pending_worker, creation)) => {
                        let observation = ObserveChild::new(pending_worker.creation());
                        (
                            StableProxy {
                                state: ProxyState::Starting(WorkerStart {
                                    kind: WorkerStartKind::Replacement {
                                        replaces: previous,
                                        predecessor_shutdown: PredecessorShutdown::Settled,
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
                    Err(worker) => (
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
                        outcome: ReplacementOutcome::NotReplaceable { worker, phase },
                    }),
                )
            }
        }
    }

    fn replacement_worker_stopped(
        creations: CreationSequence,
        replacement: ProxyReplacement<W>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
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
                    shutdown: _,
                    stopped,
                })) => Self::start_successor_after_stop(
                    creations,
                    worker.attempt,
                    PredecessorShutdown::Settled,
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
                completion: ReplacementCompletion::Ready { worker, result },
            } => match worker.admit_stop(stopped) {
                Ok(stopped) => (
                    StableProxy {
                        state: ProxyState::Replacing(
                            ProxyReplacement::SuccessorResultAwaitingShutdown {
                                replaces,
                                shutdown,
                                completion: ReplacementCompletion::ReadyAfterStop {
                                    worker: worker.attempt,
                                    result,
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
                        completion: ReplacementCompletion::Ready { worker, result },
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
        replacement: ProxyReplacement<W>,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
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
                    shutdown: _,
                    stopped,
                })) => Self::start_successor_after_stop(
                    creations,
                    worker.attempt,
                    PredecessorShutdown::Settled,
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
        predecessor_shutdown: PredecessorShutdown,
        completion: ReplacementCompletion<W>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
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
            PredecessorShutdown::Settled => {
                Self::publish_replacement(creations, replaces, completion)
            }
        }
    }

    fn publish_replacement(
        creations: CreationSequence,
        replaces: WorkerAttempt,
        completion: ReplacementCompletion<W>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        match completion {
            ReplacementCompletion::Ready { worker, result } => (
                StableProxy {
                    state: ProxyState::Ready { worker },
                    creations,
                },
                Self::report(ProxyOutcome::Replacement {
                    outcome: ReplacementOutcome::Resolved { replaces, result },
                }),
            ),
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
                result,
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
                        outcome: ReplacementOutcome::Resolved { replaces, result },
                    },
                    ProxyOutcome::WorkerStopped { worker, stopped },
                ),
            ),
        }
    }

    fn start_successor_after_stop(
        creations: CreationSequence,
        replaces: WorkerAttempt,
        predecessor_shutdown: PredecessorShutdown,
        successor: PendingWorker,
        creation: CreateChild<BehaviorAddr<StopOnShutdown<W>>, StopOnShutdown<W>>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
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
    ) -> ProxyActions<W> {
        Actions::send(ProxyEffects {
            worker_observations: InterpreterRequests::empty(),
            worker_initializations: InterpreterRequests::empty(),
            worker_shutdowns: InterpreterRequests::one(shutdown),
            worker_deliveries: Vec::new(),
            owner_outcomes: InterpreterRequests::empty(),
            diagnostics: InterpreterRequests::empty(),
        })
    }

    fn report_pair(earlier: ProxyOutcome<W>, later: ProxyOutcome<W>) -> ProxyActions<W> {
        Actions::send(ProxyEffects {
            worker_observations: InterpreterRequests::empty(),
            worker_initializations: InterpreterRequests::empty(),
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
impl<W> StableProxy<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as Address>::Nonce: Copy + Eq,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    <StopOnShutdown<W> as Behavior>::Sends: SendSettlements,
    <W::Birth as BirthMode>::Child: ChildCreationProduct<BehaviorAddr<W>, behavior::ChildHead>,
    EstablishedRecipient<W::Protocol>: Send,
{
    fn owner_shutdown(current: StableProxy<W>) -> (StableProxy<W>, ProxyActions<W>) {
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
        start: WorkerStart<W>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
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
        replacement: ProxyReplacement<W>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        match replacement {
            ProxyReplacement::ReturningPredecessor {
                departure,
                successor,
                creation,
            } => {
                let replaces = departure.worker().attempt.clone();
                let (successor_attempt, worker) = successor.cancel(creation);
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
                        outcome: ReplacementOutcome::CancelledBeforeBirth { replaces, worker },
                    }),
                )
            }
            ProxyReplacement::SuccessorResultAwaitingShutdown {
                replaces,
                shutdown,
                completion: ReplacementCompletion::Ready { worker, result },
            } => {
                let (departure, successor_shutdown) = WorkerStopping::begin(worker);
                (
                    StableProxy {
                        state: ProxyState::ShuttingDown(ProxyShutdown::ReturningSuccessor {
                            replaces,
                            predecessor: PredecessorReturn::Awaiting { shutdown },
                            departure,
                            result,
                        }),
                        creations,
                    },
                    Self::request_worker_shutdown(successor_shutdown),
                )
            }
            ProxyReplacement::SuccessorResultAwaitingShutdown {
                replaces,
                shutdown,
                completion,
            } => (
                StableProxy {
                    state: ProxyState::ShuttingDown(ProxyShutdown::WaitingForPredecessor {
                        replaces,
                        shutdown,
                        retirement: WorkerStartRetirement::ReplacementCompletion(completion),
                    }),
                    creations,
                },
                Actions::cont(),
            ),
        }
    }

    fn shutdown_workers_created(
        creations: CreationSequence,
        shutdown: ProxyShutdown<W>,
        workers: CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        match shutdown {
            ProxyShutdown::WaitingForCreation(WorkerStart {
                kind,
                phase: WorkerStartPhase::Creating { worker, stopped },
            }) => match worker.created(workers, stopped) {
                WorkerCreation::Initializing { worker, stopped } => {
                    Self::begin_shutdown_initialization(creations, kind, worker, stopped)
                }
                WorkerCreation::Rejected { rejection, stopped } => Self::finish_start_retirement(
                    creations,
                    kind,
                    WorkerStartRetirement::Result(WorkerStartResult::CreationRejected {
                        rejection,
                        stopped,
                    }),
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
        kind: WorkerStartKind,
        worker: CurrentWorker<W>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        let request = InitializeWorker::new(
            worker.attempt.clone(),
            worker.initialization.clone(),
            worker.actor.recipient(),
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
        shutdown: ProxyShutdown<W>,
        initialization: WorkerInitializationReport<W>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        match shutdown {
            ProxyShutdown::Initializing {
                kind,
                initialization: current,
            } => match Self::admit_worker_initialized_during_shutdown(current, initialization) {
                Ok((progress, contradictory)) => match Self::continue_initialization_shutdown(
                    creations,
                    kind,
                    Ok::<_, (WorkerInitializationShutdown<W>, Never)>(progress),
                ) {
                    Ok((proxy, mut actions)) => {
                        if let Some(initialization) = contradictory {
                            actions.sends.diagnostics.append(InterpreterRequests::one(
                                ReportToParent::new(
                                    ProxyDiagnostic::UnexpectedWorkerInitialization {
                                        phase: ProxyPhase::ShuttingDown,
                                        initialization,
                                    },
                                ),
                            ));
                        }
                        (proxy, actions)
                    }
                    Err((_, _, never)) => match never {},
                },
                Err((current, input)) => Self::unexpected_initialization(
                    creations,
                    ProxyShutdown::Initializing {
                        kind,
                        initialization: current,
                    },
                    input,
                ),
            },
            shutdown => Self::unexpected_initialization(creations, shutdown, initialization),
        }
    }

    fn unexpected_initialization(
        creations: CreationSequence,
        shutdown: ProxyShutdown<W>,
        initialization: WorkerInitializationReport<W>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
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
        kind: WorkerStartKind,
        changed: Result<
            ControlFlow<WorkerStartRetirement<W>, WorkerInitializationShutdown<W>>,
            (WorkerInitializationShutdown<W>, I),
        >,
    ) -> Result<(StableProxy<W>, ProxyActions<W>), (CreationSequence, ProxyShutdown<W>, I)> {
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
        current: WorkerInitializationShutdown<W>,
        input: WorkerInitializationReport<W>,
    ) -> Result<
        (
            ControlFlow<WorkerStartRetirement<W>, WorkerInitializationShutdown<W>>,
            Option<WorkerInitializationReport<W>>,
        ),
        (
            WorkerInitializationShutdown<W>,
            WorkerInitializationReport<W>,
        ),
    > {
        match current {
            WorkerInitializationShutdown::Departing {
                initialization: None,
                departure,
            } => match departure.worker().admit_initialization(input) {
                Ok(input) => Ok(Self::retain_initialization_while_departing(
                    departure, input,
                )),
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
                Ok(input) => {
                    let (initialization, contradictory) =
                        Self::classify_initialization_after_stop(&worker, input);
                    Ok((
                        ControlFlow::Break(WorkerStartRetirement::Initialization {
                            initialization,
                            worker,
                            shutdown,
                            stopped,
                        }),
                        contradictory,
                    ))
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
        }
    }

    fn rejoin_initialization_departure<I>(
        initialization: Option<WorkerInitializationRetirement<W>>,
        admitted: Result<ControlFlow<StoppedWorker<W>, WorkerStopping<W>>, (WorkerStopping<W>, I)>,
    ) -> Result<
        ControlFlow<WorkerStartRetirement<W>, WorkerInitializationShutdown<W>>,
        (WorkerInitializationShutdown<W>, I),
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
        input: WorkerInitializationReport<W>,
    ) -> (
        ControlFlow<WorkerStartRetirement<W>, WorkerInitializationShutdown<W>>,
        Option<WorkerInitializationReport<W>>,
    ) {
        match input {
            WorkerInitializationReport::Ready { .. } => (
                ControlFlow::Continue(Self::wait_for_initialization_departure(
                    departure,
                    WorkerInitializationRetirement::Initialized,
                )),
                None,
            ),
            WorkerInitializationReport::EffectsRejected { failure, .. } => (
                ControlFlow::Continue(Self::wait_for_initialization_departure(
                    departure,
                    WorkerInitializationRetirement::EffectsRejected { failure },
                )),
                None,
            ),
            WorkerInitializationReport::Stopped {
                worker,
                initialization,
                stopped,
            } => Self::retain_initialization_stop(departure, worker, initialization, stopped),
        }
    }

    fn retain_initialization_stop(
        departure: WorkerStopping<W>,
        worker: WorkerAttempt,
        initialization: InitializationAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> (
        ControlFlow<WorkerStartRetirement<W>, WorkerInitializationShutdown<W>>,
        Option<WorkerInitializationReport<W>>,
    ) {
        match departure.stopped() {
            Some(_) => match departure.worker().admit_stop(stopped) {
                Ok(stopped) => (
                    ControlFlow::Continue(Self::wait_for_initialization_departure(
                        departure,
                        WorkerInitializationRetirement::Stopped {
                            initialization_stop: Some(stopped),
                        },
                    )),
                    None,
                ),
                Err(stopped) => (
                    ControlFlow::Continue(Self::wait_for_initialization_departure(
                        departure,
                        WorkerInitializationRetirement::EffectsRejected {
                            failure: WorkerInitializationFailure::InterpreterCorrupt,
                        },
                    )),
                    Some(WorkerInitializationReport::Stopped {
                        worker,
                        initialization,
                        stopped,
                    }),
                ),
            },
            None => match departure.worker_stopped(stopped) {
                Ok(ControlFlow::Continue(departure)) => (
                    ControlFlow::Continue(Self::wait_for_initialization_departure(
                        departure,
                        WorkerInitializationRetirement::Stopped {
                            initialization_stop: None,
                        },
                    )),
                    None,
                ),
                Ok(ControlFlow::Break(StoppedWorker {
                    worker,
                    shutdown,
                    stopped,
                })) => (
                    ControlFlow::Break(WorkerStartRetirement::Initialization {
                        initialization: WorkerInitializationRetirement::Stopped {
                            initialization_stop: None,
                        },
                        worker,
                        shutdown: Some(shutdown),
                        stopped,
                    }),
                    None,
                ),
                Err((departure, input)) => (
                    ControlFlow::Continue(Self::wait_for_initialization_departure(
                        departure,
                        WorkerInitializationRetirement::EffectsRejected {
                            failure: WorkerInitializationFailure::InterpreterCorrupt,
                        },
                    )),
                    Some(WorkerInitializationReport::Stopped {
                        worker,
                        initialization,
                        stopped: input,
                    }),
                ),
            },
        }
    }

    fn classify_initialization_after_stop(
        worker: &CurrentWorker<W>,
        input: WorkerInitializationReport<W>,
    ) -> (
        WorkerInitializationRetirement<W>,
        Option<WorkerInitializationReport<W>>,
    ) {
        match input {
            WorkerInitializationReport::Ready { .. } => {
                (WorkerInitializationRetirement::Initialized, None)
            }
            WorkerInitializationReport::EffectsRejected { failure, .. } => (
                WorkerInitializationRetirement::EffectsRejected { failure },
                None,
            ),
            WorkerInitializationReport::Stopped {
                worker: attempt,
                initialization,
                stopped,
            } => match worker.admit_stop(stopped) {
                Ok(stopped) => (
                    WorkerInitializationRetirement::Stopped {
                        initialization_stop: Some(stopped),
                    },
                    None,
                ),
                Err(stopped) => (
                    WorkerInitializationRetirement::EffectsRejected {
                        failure: WorkerInitializationFailure::InterpreterCorrupt,
                    },
                    Some(WorkerInitializationReport::Stopped {
                        worker: attempt,
                        initialization,
                        stopped,
                    }),
                ),
            },
        }
    }

    fn wait_for_initialization_departure(
        departure: WorkerStopping<W>,
        initialization: WorkerInitializationRetirement<W>,
    ) -> WorkerInitializationShutdown<W> {
        WorkerInitializationShutdown::Departing {
            initialization: Some(initialization),
            departure,
        }
    }

    fn shutdown_resolved(
        creations: CreationSequence,
        shutdown: ProxyShutdown<W>,
        resolution: EstablishedShutdownResolved<W::Protocol>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        let shutdown = match shutdown.settle_predecessor(resolution.id()) {
            Ok(shutdown) => {
                return (
                    StableProxy {
                        state: ProxyState::ShuttingDown(shutdown),
                        creations,
                    },
                    Actions::cont(),
                );
            }
            Err(shutdown) => shutdown,
        };
        match shutdown {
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
            } => match departure.shutdown_resolved(resolution) {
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
                Ok(ControlFlow::Break(departure)) => {
                    Self::finish_worker_start_shutdown(creations, kind, failure, departure)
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
            },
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
                result,
            } => match resolution.id() {
                id if id == expected => (
                    StableProxy {
                        state: ProxyState::ShuttingDown(ProxyShutdown::ReturningSuccessor {
                            replaces,
                            predecessor: PredecessorReturn::Returned { resolution },
                            departure,
                            result,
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
                    result,
                    resolution,
                ),
            },
            ProxyShutdown::ReturningSuccessor {
                replaces,
                predecessor,
                departure,
                result,
            } => Self::successor_shutdown_resolved(
                creations,
                replaces,
                predecessor,
                departure,
                result,
                resolution,
            ),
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
            },
            ProxyShutdown::WaitingForPredecessor {
                replaces,
                shutdown: expected,
                retirement,
            } => match resolution.id() {
                id if id == expected => Self::finish_replacement_after_predecessor(
                    creations, replaces, resolution, retirement,
                ),
                _ => Self::unexpected_shutdown(
                    creations,
                    ProxyState::ShuttingDown(ProxyShutdown::WaitingForPredecessor {
                        replaces,
                        shutdown: expected,
                        retirement,
                    }),
                    resolution,
                ),
            },
            shutdown @ ProxyShutdown::WaitingForCreation(_) => {
                Self::unexpected_shutdown(creations, ProxyState::ShuttingDown(shutdown), resolution)
            }
        }
    }

    fn successor_shutdown_resolved(
        creations: CreationSequence,
        replaces: WorkerAttempt,
        predecessor: PredecessorReturn<W>,
        departure: WorkerStopping<W>,
        result: WorkerStartResult<W>,
        resolution: EstablishedShutdownResolved<W::Protocol>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        match departure.shutdown_resolved(resolution) {
            Ok(ControlFlow::Continue(departure)) => (
                StableProxy {
                    state: ProxyState::ShuttingDown(ProxyShutdown::ReturningSuccessor {
                        replaces,
                        predecessor,
                        departure,
                        result,
                    }),
                    creations,
                },
                Actions::cont(),
            ),
            Ok(ControlFlow::Break(departure)) => {
                Self::successor_departed(creations, replaces, predecessor, result, departure)
            }
            Err((departure, input)) => Self::unexpected_shutdown(
                creations,
                ProxyState::ShuttingDown(ProxyShutdown::ReturningSuccessor {
                    replaces,
                    predecessor,
                    departure,
                    result,
                }),
                input,
            ),
        }
    }

    fn successor_departed(
        creations: CreationSequence,
        replaces: WorkerAttempt,
        predecessor: PredecessorReturn<W>,
        result: WorkerStartResult<W>,
        departure: StoppedWorker<W>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        let retirement = WorkerStartRetirement::ReadyWorker { result, departure };
        match predecessor {
            PredecessorReturn::Awaiting { shutdown } => (
                StableProxy {
                    state: ProxyState::ShuttingDown(ProxyShutdown::WaitingForPredecessor {
                        replaces,
                        shutdown,
                        retirement,
                    }),
                    creations,
                },
                Actions::cont(),
            ),
            PredecessorReturn::Returned { resolution } => {
                Self::finish_replacement_after_predecessor(
                    creations, replaces, resolution, retirement,
                )
            }
        }
    }

    fn finish_replacement_after_predecessor(
        creations: CreationSequence,
        replaces: WorkerAttempt,
        predecessor: EstablishedShutdownResolved<W::Protocol>,
        retirement: WorkerStartRetirement<W>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        let (proxy, mut actions) = Self::stop_with(
            creations,
            ProxyRetirement::ReplacementAfterPredecessor {
                replaces: replaces.clone(),
                predecessor,
                retirement,
            },
        );
        actions.sends.owner_outcomes = Self::report(ProxyOutcome::Replacement {
            outcome: ReplacementOutcome::RetainedByProxy { replaces },
        })
        .sends
        .owner_outcomes;
        (proxy, actions)
    }

    fn shutdown_worker_stopped(
        creations: CreationSequence,
        shutdown: ProxyShutdown<W>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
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
                Ok(ControlFlow::Break(departure)) => {
                    Self::finish_worker_start_shutdown(creations, kind, failure, departure)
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
                result,
            } => match departure.worker_stopped(stopped) {
                Ok(ControlFlow::Continue(departure)) => (
                    StableProxy {
                        state: ProxyState::ShuttingDown(ProxyShutdown::ReturningSuccessor {
                            replaces,
                            predecessor,
                            departure,
                            result,
                        }),
                        creations,
                    },
                    Actions::cont(),
                ),
                Ok(ControlFlow::Break(departure)) => {
                    Self::successor_departed(creations, replaces, predecessor, result, departure)
                }
                Err((departure, input)) => Self::unexpected_stop(
                    creations,
                    ProxyState::ShuttingDown(ProxyShutdown::ReturningSuccessor {
                        replaces,
                        predecessor,
                        departure,
                        result,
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
            ProxyShutdown::WaitingForCreation(WorkerStart { kind, phase }) => {
                match Self::admit_pre_ready_stop(phase, stopped) {
                    Ok(phase) => (
                        StableProxy {
                            state: ProxyState::ShuttingDown(ProxyShutdown::WaitingForCreation(
                                WorkerStart { kind, phase },
                            )),
                            creations,
                        },
                        Actions::cont(),
                    ),
                    Err((phase, stopped)) => Self::unexpected_stop(
                        creations,
                        ProxyState::ShuttingDown(ProxyShutdown::WaitingForCreation(WorkerStart {
                            kind,
                            phase,
                        })),
                        stopped,
                    ),
                }
            }
            shutdown @ ProxyShutdown::WaitingForPredecessor { .. } => {
                Self::unexpected_stop(creations, ProxyState::ShuttingDown(shutdown), stopped)
            }
        }
    }

    fn finish_shutdown(
        creations: CreationSequence,
        worker: CurrentWorker<W>,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        Self::stop_with(
            creations,
            ProxyRetirement::Worker(StoppedWorker {
                worker,
                shutdown,
                stopped,
            }),
        )
    }

    fn finish_worker_start_shutdown(
        creations: CreationSequence,
        kind: WorkerStartKind,
        failure: WorkerInitializationFailure,
        departure: StoppedWorker<W>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        let StoppedWorker {
            worker,
            shutdown,
            stopped,
        } = departure;
        let result = Self::worker_return_result(worker.attempt, failure, shutdown, stopped);
        Self::finish_start_retirement(creations, kind, WorkerStartRetirement::Result(result))
    }

    fn finish_start_retirement(
        creations: CreationSequence,
        kind: WorkerStartKind,
        retirement: WorkerStartRetirement<W>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        match kind {
            WorkerStartKind::Initial(owner) => {
                let (proxy, mut actions) = Self::stop_with(
                    creations,
                    ProxyRetirement::WorkerStart {
                        replaces: None,
                        retirement,
                    },
                );
                if let InitialOwner::Supervisor = owner {
                    actions.sends.owner_outcomes = Self::report(ProxyOutcome::Initial {
                        outcome: InitialWorkerOutcome::RetainedByProxy {},
                    })
                    .sends
                    .owner_outcomes;
                }
                (proxy, actions)
            }
            WorkerStartKind::Replacement {
                replaces,
                predecessor_shutdown: PredecessorShutdown::Settled,
            } => {
                let (proxy, mut actions) = Self::stop_with(
                    creations,
                    ProxyRetirement::WorkerStart {
                        replaces: Some(replaces.clone()),
                        retirement,
                    },
                );
                actions.sends.owner_outcomes = Self::report(ProxyOutcome::Replacement {
                    outcome: ReplacementOutcome::RetainedByProxy { replaces },
                })
                .sends
                .owner_outcomes;
                (proxy, actions)
            }
            WorkerStartKind::Replacement {
                replaces,
                predecessor_shutdown: PredecessorShutdown::Awaiting { id },
            } => (
                StableProxy {
                    state: ProxyState::ShuttingDown(ProxyShutdown::WaitingForPredecessor {
                        replaces,
                        shutdown: id,
                        retirement,
                    }),
                    creations,
                },
                Actions::cont(),
            ),
        }
    }

    fn unexpected_worker_start(
        creations: CreationSequence,
        shutdown: ProxyShutdown<W>,
        workers: CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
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

    fn request_initialization(initialization: InitializeWorker<W>) -> ProxyActions<W> {
        Actions::send(ProxyEffects {
            worker_observations: InterpreterRequests::empty(),
            worker_initializations: InterpreterRequests::one(initialization),
            worker_shutdowns: InterpreterRequests::empty(),
            worker_deliveries: Vec::new(),
            owner_outcomes: InterpreterRequests::empty(),
            diagnostics: InterpreterRequests::empty(),
        })
    }

    fn initialize_and_shutdown(
        initialization: InitializeWorker<W>,
        shutdown: ShutdownEstablished<StopOnShutdown<W>, Here>,
    ) -> ProxyActions<W> {
        Actions::send(ProxyEffects {
            worker_observations: InterpreterRequests::empty(),
            worker_initializations: InterpreterRequests::one(initialization),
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
    ) -> (StableProxy<W>, ProxyActions<W>) {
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
        retirement: ProxyRetirement<W>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        (
            StableProxy {
                state: ProxyState::Stopped(retirement),
                creations,
            },
            Actions::stop(),
        )
    }
}

// Worker initialization transitions.
impl<W> StableProxy<W>
where
    W: Behavior,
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
        current: StableProxy<W>,
        initialization: WorkerInitializationReport<W>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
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
        kind: WorkerStartKind,
        worker: CurrentWorker<W>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
        initialization: WorkerInitializationReport<W>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        match initialization {
            WorkerInitializationReport::Ready { .. } => match stopped {
                Some(stopped) => Self::worker_start_empty(
                    creations,
                    kind,
                    worker.attempt.clone(),
                    WorkerStartResult::Unavailable {
                        attempt: worker.attempt,
                        drain: ProxyDrain::InitializationCompleted { stopped },
                    },
                ),
                None => {
                    let attempt = worker.attempt.clone();
                    Self::worker_start_ready(
                        creations,
                        kind,
                        worker,
                        WorkerStartResult::Ready { attempt },
                    )
                }
            },
            WorkerInitializationReport::EffectsRejected { failure, .. } => match stopped {
                Some(stopped) => Self::worker_start_empty(
                    creations,
                    kind,
                    worker.attempt.clone(),
                    WorkerStartResult::Unavailable {
                        attempt: worker.attempt,
                        drain: ProxyDrain::InitializationRejected {
                            failure,
                            shutdown: None,
                            stopped,
                        },
                    },
                ),
                None => Self::return_worker(creations, kind, worker, failure),
            },
            WorkerInitializationReport::Stopped {
                worker: worker_attempt,
                initialization,
                stopped: returned_stop,
            } => match worker.admit_stop(returned_stop) {
                Ok(returned_stop) => {
                    let drain = ProxyDrain::InitializationStopped {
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
                Err(returned_stop) => Self::contradictory_initialization_stop(
                    creations,
                    kind,
                    worker,
                    stopped,
                    WorkerInitializationReport::Stopped {
                        worker: worker_attempt,
                        initialization,
                        stopped: returned_stop,
                    },
                ),
            },
        }
    }

    fn contradictory_initialization_stop(
        creations: CreationSequence,
        kind: WorkerStartKind,
        worker: CurrentWorker<W>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
        initialization: WorkerInitializationReport<W>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        let failure = WorkerInitializationFailure::InterpreterCorrupt;
        let (proxy, mut actions) = match stopped {
            Some(stopped) => Self::worker_start_empty(
                creations,
                kind,
                worker.attempt.clone(),
                WorkerStartResult::Unavailable {
                    attempt: worker.attempt,
                    drain: ProxyDrain::InitializationRejected {
                        failure,
                        shutdown: None,
                        stopped,
                    },
                },
            ),
            None => Self::return_worker(creations, kind, worker, failure),
        };
        actions
            .sends
            .diagnostics
            .append(InterpreterRequests::one(ReportToParent::new(
                ProxyDiagnostic::UnexpectedWorkerInitialization {
                    phase: ProxyPhase::Initializing,
                    initialization,
                },
            )));
        (proxy, actions)
    }

    fn unexpected_start_initialization(
        creations: CreationSequence,
        kind: WorkerStartKind,
        worker: CurrentWorker<W>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
        initialization: WorkerInitializationReport<W>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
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

    fn return_worker(
        creations: CreationSequence,
        kind: WorkerStartKind,
        worker: CurrentWorker<W>,
        failure: WorkerInitializationFailure,
    ) -> (StableProxy<W>, ProxyActions<W>) {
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
impl<W> StableProxy<W>
where
    W: Behavior,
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
        current: StableProxy<W>,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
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
                            predecessor_shutdown: PredecessorShutdown::Settled,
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
        kind: WorkerStartKind,
        phase: WorkerStartPhase<W>,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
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
        state: ProxyState<W>,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        let phase = state.phase();
        (
            StableProxy { state, creations },
            Self::diagnose(ProxyDiagnostic::UnexpectedWorkerShutdown { phase, shutdown }),
        )
    }

    fn worker_returned(
        creations: CreationSequence,
        kind: WorkerStartKind,
        worker: CurrentWorker<W>,
        failure: WorkerInitializationFailure,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> (StableProxy<W>, ProxyActions<W>) {
        let worker_attempt = worker.attempt;
        let result = Self::worker_return_result(worker_attempt.clone(), failure, shutdown, stopped);
        Self::worker_start_empty(creations, kind, worker_attempt, result)
    }

    fn worker_return_result(
        worker_attempt: WorkerAttempt,
        failure: WorkerInitializationFailure,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> WorkerStartResult<W> {
        WorkerStartResult::Unavailable {
            attempt: worker_attempt,
            drain: ProxyDrain::InitializationRejected {
                failure,
                shutdown: Some(shutdown),
                stopped,
            },
        }
    }
}
