#[path = "../../../../tests/installed_control/mod.rs"]
mod installed_control;
use crate::diagnostic::{DiagnosticAction, DiagnosticDisposition};
use crate::lifecycle::ActorDrainPolicy;
use crate::pool::queue;
use crate::pool::queue::{FifoCommand, FifoOutcome};
use crate::pool::{
    Admission, Assignment, BacklogCapacity, Completion, FailOnInterruption, PoolFailureReaction,
    PoolRecovery, SubmissionId,
};
use crate::worker::{
    OrderedRoles, StartupLimit, WorkerCreationRejection, WorkerInitializationOutcome,
    WorkerSubmission,
};
use crate::{Activate as _, ChildStopped, Exit, StopOnShutdown};
use behavior::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase, ChildCreationOutcome,
    ChildHead, CreationId, CreationKind, CreationSequence, CreationSettlement, CreationsSettled,
    EndpointAddress, EstablishedRecipient, InterpreterRequests, ItemSettlement, MessageProtocol,
    Never, NoBirths, Protocol, ReportToParent, SettledItem, Step, User,
};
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
    definition: Box<u8>,
    retired: Arc<AtomicUsize>,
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
        let result = u16::from(*assignment.message.payload()) + u16::from(*self.definition);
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
#[derive(Debug, Eq, PartialEq)]
enum Role {
    Search,
    Index,
}
#[test]
fn fifo_unavailable_diagnostic_preserves_exact_receipt_and_prior_stop() {
    for reaction in [
        PoolFailureReaction::RetireRole,
        PoolFailureReaction::StopPool,
    ] {
        let retired = Arc::new(AtomicUsize::new(0));
        let workers = retired.clone();
        let declared = queue::new(
            move |role: &Role| {
                let definition = Box::new(match role {
                    Role::Search => 1,
                    Role::Index => 2,
                });
                Ok::<_, Never>(WorkerSubmission::new(SearchWorker {
                    definition,
                    retired: workers.clone(),
                }))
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
        let mut pool = initialized.behavior;
        let mut creations = initialized.actions.creates.into_iter();
        let failed = creations.next().unwrap();
        let (id, _, kind) = failed.into_parts();
        let sibling = creations.next().unwrap();
        let (sibling_id, _, sibling_kind) = sibling.into_parts();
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
        let mut foreign_ids = CreationSequence::new();
        let _ = foreign_ids.issue().unwrap();
        let _ = foreign_ids.issue().unwrap();
        let foreign = foreign_ids.issue().unwrap();
        let unrelated = pool
            .on(unavailable::<StopOnShutdown<SearchWorker>>(foreign, kind))
            .unwrap();
        assert!(unrelated.sends.worker_shutdowns.is_empty());
        assert!(unrelated.sends.worker_preparations.is_empty());
        let original = match unrelated.sends.diagnostics.into_requests().pop().unwrap() {
            DiagnosticAction::Terminal { diagnostic } => diagnostic,
            DiagnosticAction::Deliver { .. } => panic!("terminal policy retains foreign input"),
        };
        let super::FifoDiagnosticCause::Unexpected(
            crate::pool::queue::FifoEvent::WorkerCreationsSettled(original),
        ) = original.cause
        else {
            panic!("foreign input preserves its complete original event")
        };
        let CreationSettlement::Settled(rows) = original.into_settlement() else {
            panic!("foreign receipt remains accepted")
        };
        let row = rows.into_iter().next().unwrap();
        assert!(
            matches!(row,SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::Unavailable{id,kind:returned_kind})) if id==foreign && returned_kind==kind)
        );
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
        match &diagnostic.cause {
            super::FifoDiagnosticCause::WorkerCreationRejected {
                rejection:
                    WorkerCreationRejection::Unavailable {
                        id: returned_id,
                        kind: returned_kind,
                    },
                stopped: Some(stopped),
                role,
            } => {
                assert_eq!(*returned_id, id);
                assert_eq!(*returned_kind, kind);
                assert_eq!(role.role(), &Role::Search);
                assert_eq!(stopped.child, id);
                assert_eq!(stopped.outcome, Ok(Exit::Normal));
                assert_eq!(stopped.at, at);
            }
            _ => panic!("exact unavailable receipt and prior stop remain together"),
        }
        drop(diagnostic);
        assert_eq!(retired.load(Ordering::SeqCst), 2);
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
        let diagnostic = match replay.sends.diagnostics.into_requests().pop().unwrap() {
            DiagnosticAction::Terminal { diagnostic } => diagnostic,
            DiagnosticAction::Deliver { .. } => panic!("terminal policy retains replay"),
        };
        let super::FifoDiagnosticCause::Unexpected(
            crate::pool::queue::FifoEvent::WorkerCreationsSettled(original),
        ) = diagnostic.cause
        else {
            panic!("replay preserves its complete original event")
        };
        let CreationSettlement::Settled(rows) = original.into_settlement() else {
            panic!("replayed receipt remains accepted")
        };
        let row = rows.into_iter().next().unwrap();
        assert!(
            matches!(row,SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::Unavailable{id:returned_id,kind:returned_kind})) if returned_id==id && returned_kind==kind)
        );
    }
}
