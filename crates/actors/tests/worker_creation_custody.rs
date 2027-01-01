mod installed_control;
use behavior::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase, ChildCreationOutcome,
    ChildHead, CreationId, CreationKind, CreationSequence, CreationSettlement, CreationsSettled,
    EndpointAddress, EstablishedRecipient, InterpreterRequests, ItemSettlement, MessageProtocol,
    Never, NoBirths, Protocol, ReportToParent, SettledItem, Step, User,
};
use behavior_actors::diagnostic::{DiagnosticAction, DiagnosticDisposition};
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::queue;
use behavior_actors::pool::queue::{FifoCommand, FifoOutcome};
use behavior_actors::pool::{
    Admission, Assignment, BacklogCapacity, Completion, FailOnInterruption, PoolFailureReaction,
    PoolRecovery, SubmissionId,
};
use behavior_actors::proxy::{
    InitialWorkerOutcome, ProxyControl, ProxyDiagnostic, ProxyOutcome, ProxyPhase, StableProxy,
    WorkerStartResult,
};
use behavior_actors::worker::{
    OrderedRoles, StartupLimit, WorkerCreationRejection, WorkerInitializationOutcome,
    WorkerSubmission,
};
use behavior_actors::{Activate as _, ChildStopped, Exit, StopOnShutdown};
use std::convert::Infallible;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Instant;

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
        = installed_control::InstalledControl<B, Endpoint>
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
        RuntimeAddr(endpoint.0)
    }
}
#[derive(Debug)]
struct SearchWorker {
    value: Box<u8>,
    retired: Arc<AtomicUsize>,
}
impl SearchWorker {
    fn new(value: u8, retired: Arc<AtomicUsize>) -> Self {
        Self {
            value: Box::new(value),
            retired,
        }
    }
}
impl Drop for SearchWorker {
    fn drop(&mut self) {
        self.retired.fetch_add(1, Ordering::SeqCst);
    }
}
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
    fn transition(&mut self, _: ActiveTurn, assignment: Self::Event) -> BehaviorActed<Self> {
        let result = u16::from(*assignment.message.payload()) + u16::from(*self.value);
        Ok(Actions::cont().with_send(assignment.message.complete(result)))
    }
}
fn unavailable<C>(id: CreationId, kind: CreationKind) -> CreationsSettled<RuntimeAddr, C>
where
    C: Behavior<Protocol: Protocol<Addr = RuntimeAddr>>,
{
    CreationsSettled::new(CreationSettlement::Settled(
        [SettledItem::Attempted(ItemSettlement::Accepted(
            ChildCreationOutcome::<C, ChildHead>::Unavailable { id, kind },
        ))]
        .into_iter()
        .collect(),
    ))
}
fn assert_rejected(
    outcome: ProxyOutcome<SearchWorker>,
    id: CreationId,
    kind: CreationKind,
    at: Instant,
) {
    match outcome {
        ProxyOutcome::Initial {
            outcome:
                InitialWorkerOutcome::Resolved {
                    result:
                        WorkerStartResult::CreationRejected {
                            rejection:
                                WorkerCreationRejection::Unavailable {
                                    id: returned,
                                    kind: returned_kind,
                                },
                            stopped: Some(stopped),
                        },
                },
        } => {
            assert_eq!(returned, id);
            assert_eq!(returned_kind, kind);
            assert_eq!(stopped.child, id);
            assert_eq!(stopped.outcome, Ok(Exit::Normal));
            assert_eq!(stopped.at, at);
        }
        _ => panic!("complete original receipt and prior stop must coexist"),
    }
}
#[test]
fn proxy_unavailable_preserves_receipt_prior_stop_and_replays() {
    let retired = Arc::new(AtomicUsize::new(0));
    let mut proxy = StableProxy::<SearchWorker>::new()
        .initialize()
        .unwrap()
        .behavior;
    let started = proxy
        .on(ProxyControl::start(SearchWorker::new(8, retired.clone())))
        .unwrap();
    assert_eq!(retired.load(Ordering::SeqCst), 0);
    let creation = started.creates.into_iter().next().unwrap();
    let (id, child, kind) = creation.into_parts();
    drop(child);
    assert_eq!(retired.load(Ordering::SeqCst), 1);
    let mut sequence = CreationSequence::new();
    let _ = sequence.issue().unwrap();
    let foreign = sequence.issue().unwrap();
    let rejected = proxy
        .on(unavailable::<StopOnShutdown<SearchWorker>>(foreign, kind))
        .unwrap();
    assert_eq!(proxy.definition().phase(), ProxyPhase::Creating);
    assert!(rejected.sends.owner_outcomes.is_empty());
    let diagnostic = rejected
        .sends
        .diagnostics
        .into_requests()
        .pop()
        .unwrap()
        .into_inner();
    let ProxyDiagnostic::UnexpectedWorkerStart { workers, .. } = diagnostic else {
        panic!("foreign receipt is returned")
    };
    let CreationSettlement::Settled(rows) = workers.into_settlement() else {
        panic!("accepted result remains accepted")
    };
    let row = rows.into_iter().next().unwrap();
    assert!(
        matches!(row,SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::Unavailable{id,kind:returned})) if id==foreign && returned==kind)
    );
    let at = Instant::now();
    let waiting = proxy
        .on(ChildStopped::new(id, Ok(Exit::Normal), at))
        .unwrap();
    assert!(waiting.sends.owner_outcomes.is_empty());
    let returned = proxy
        .on(unavailable::<StopOnShutdown<SearchWorker>>(id, kind))
        .unwrap();
    assert_eq!(proxy.definition().phase(), ProxyPhase::EmptyInitial);
    assert!(returned.creates.is_empty());
    assert!(returned.sends.worker_initializations.is_empty());
    assert!(returned.sends.worker_shutdowns.is_empty());
    assert_rejected(
        returned
            .sends
            .owner_outcomes
            .into_requests()
            .pop()
            .unwrap()
            .into_inner(),
        id,
        kind,
        at,
    );
    let replay = proxy
        .on(unavailable::<StopOnShutdown<SearchWorker>>(id, kind))
        .unwrap();
    assert_eq!(proxy.definition().phase(), ProxyPhase::EmptyInitial);
    assert!(replay.sends.owner_outcomes.is_empty());
    assert_eq!(replay.sends.diagnostics.len(), 1);
}
#[test]
fn shutdown_outside_proxy_preserves_unavailable_inner_lane() {
    let retired = Arc::new(AtomicUsize::new(0));
    let mut proxy = StopOnShutdown::new(StableProxy::<SearchWorker>::new())
        .initialize()
        .unwrap()
        .behavior;
    let started = proxy
        .on_path(ProxyControl::start(SearchWorker::new(9, retired.clone())))
        .unwrap();
    assert_eq!(retired.load(Ordering::SeqCst), 0);
    let creation = started.creates.into_iter().next().unwrap();
    let (id, child, kind) = creation.into_parts();
    drop(child);
    assert_eq!(retired.load(Ordering::SeqCst), 1);
    let returned = proxy
        .on_path(unavailable::<StopOnShutdown<SearchWorker>>(id, kind))
        .unwrap();
    assert_eq!(proxy.base().phase(), ProxyPhase::EmptyInitial);
    assert_eq!(returned.sends.inner.owner_outcomes.len(), 1);
}
#[test]
fn shutdown_inside_proxy_preserves_unavailable_child_lane() {
    let retired = Arc::new(AtomicUsize::new(0));
    let mut proxy = StableProxy::<StopOnShutdown<SearchWorker>>::new()
        .initialize()
        .unwrap()
        .behavior;
    let started = proxy
        .on(ProxyControl::start(StopOnShutdown::new(SearchWorker::new(
            10,
            retired.clone(),
        ))))
        .unwrap();
    assert_eq!(retired.load(Ordering::SeqCst), 0);
    let creation = started.creates.into_iter().next().unwrap();
    let (id, child, kind) = creation.into_parts();
    drop(child);
    assert_eq!(retired.load(Ordering::SeqCst), 1);
    let returned = proxy
        .on(unavailable::<StopOnShutdown<StopOnShutdown<SearchWorker>>>(
            id, kind,
        ))
        .unwrap();
    assert_eq!(proxy.definition().phase(), ProxyPhase::EmptyInitial);
    assert_eq!(returned.sends.owner_outcomes.len(), 1);
}
#[derive(Debug, Eq, PartialEq)]
enum Role {
    Search,
    Index,
}
#[test]
fn fifo_unavailable_uses_only_configured_failure_reaction() {
    for reaction in [
        PoolFailureReaction::RetireRole,
        PoolFailureReaction::StopPool,
    ] {
        let retired = Arc::new(AtomicUsize::new(0));
        let workers = retired.clone();
        let declared = queue::new(
            move |role: &Role| {
                Ok::<_, Never>(WorkerSubmission::new(SearchWorker::new(
                    match role {
                        Role::Search => 1,
                        Role::Index => 2,
                    },
                    workers.clone(),
                )))
            },
            OrderedRoles::new(Role::Search, [Role::Index]).unwrap(),
            queue::Config {
                startup: StartupLimit::new(2).unwrap(),
                recovery: PoolRecovery::<Never>::temporary(reaction),
                backlog: BacklogCapacity::new(4),
                dwell: None,
                interruption: FailOnInterruption,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
            },
        )
        .build()
        .unwrap_or_else(|_| panic!("valid role declarations construct FIFO"));
        let initialized = declared.initialize().unwrap();
        assert_eq!(retired.load(Ordering::SeqCst), 0);
        let mut pool = initialized.behavior;
        let mut creations = initialized.actions.creates.into_iter();
        let failed = creations.next().unwrap();
        let (id, failed_child, kind) = failed.into_parts();
        drop(failed_child);
        let sibling = creations.next().unwrap();
        let (sibling_id, sibling_child, sibling_kind) = sibling.into_parts();
        drop(sibling_child);
        assert_eq!(retired.load(Ordering::SeqCst), 2);
        let committed = pool
            .on(CreationsSettled::new(CreationSettlement::Settled(
                [SettledItem::Attempted(ItemSettlement::Accepted(
                    ChildCreationOutcome::<StopOnShutdown<SearchWorker>, ChildHead>::Established(
                        behavior::CommittedChild::new(
                            sibling_id,
                            sibling_kind,
                            behavior::EstablishedActor::issued(
                                installed_control::InstalledControl::new(Endpoint(72)),
                            ),
                        ),
                    ),
                ))]
                .into_iter()
                .collect(),
            )))
            .unwrap();
        let init = committed
            .sends
            .worker_initializations
            .into_requests()
            .pop()
            .unwrap();
        let ready = pool
            .on(init.resolve(WorkerInitializationOutcome::Ready))
            .unwrap();
        assert!(ready.creates.is_empty());
        assert!(matches!(ready.become_, Step::Continue));
        assert!(ready.sends.worker_observations.is_empty());
        assert!(ready.sends.worker_initializations.is_empty());
        assert!(ready.sends.customer_outcomes.as_slice().is_empty());
        assert!(ready.sends.worker_assignments.is_empty());
        assert!(ready.sends.worker_preparations.is_empty());
        assert!(ready.sends.restart_schedules.is_empty());
        assert!(ready.sends.worker_shutdowns.is_empty());
        assert!(ready.sends.diagnostics.is_empty());
        let at = Instant::now();
        let waiting = pool
            .on(ChildStopped::new(id, Ok(Exit::Normal), at))
            .unwrap();
        assert!(waiting.sends.diagnostics.is_empty());
        let returned = pool
            .on(unavailable::<StopOnShutdown<SearchWorker>>(id, kind))
            .unwrap();
        assert!(returned.creates.is_empty());
        assert!(returned.sends.worker_preparations.is_empty());
        assert!(returned.sends.restart_schedules.is_empty());
        let diagnostic = match returned.sends.diagnostics.into_requests().pop().unwrap() {
            DiagnosticAction::Terminal { diagnostic } => diagnostic,
            DiagnosticAction::Deliver { .. } => panic!("terminal policy retains diagnostic"),
        };
        assert_eq!(diagnostic.role(), Some(&Role::Search));
        drop(diagnostic);
        match reaction {
            PoolFailureReaction::RetireRole => {
                assert!(returned.sends.worker_shutdowns.is_empty());
                assert!(matches!(returned.become_, Step::Continue));
                let accepted = pool
                    .receive(
                        RuntimeAddr(7),
                        FifoCommand::submit(
                            SubmissionId::new(9),
                            55,
                            EstablishedRecipient::<
                                MessageProtocol<RuntimeAddr, FifoOutcome<Role, u8, u16>>,
                            >::issued(Endpoint(90)),
                            Admission::at(Instant::now()),
                        ),
                    )
                    .unwrap();
                assert_eq!(accepted.sends.worker_assignments.len(), 1);
            }
            PoolFailureReaction::StopPool => {
                assert_eq!(returned.sends.worker_shutdowns.len(), 1);
                assert!(matches!(returned.become_, Step::Continue));
            }
        }
        let replay = pool
            .on(unavailable::<StopOnShutdown<SearchWorker>>(id, kind))
            .unwrap();
        assert!(!replay.sends.diagnostics.is_empty());
        assert!(replay.sends.worker_preparations.is_empty());
        assert!(replay.creates.is_empty());
    }
}

#[test]
fn unavailable_receipt_cannot_become_committed_authority() {
    let id = CreationSequence::new().issue().unwrap();
    let kind = CreationKind::Replacement { previous: id };
    let receipt =
        ChildCreationOutcome::<StopOnShutdown<SearchWorker>, ChildHead>::Unavailable { id, kind };
    let Err(ChildCreationOutcome::Unavailable {
        id: returned,
        kind: returned_kind,
    }) = receipt.into_committed()
    else {
        panic!("unavailability must return the complete original receipt");
    };
    assert_eq!(returned, id);
    assert_eq!(returned_kind, kind);
}
