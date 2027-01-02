mod installed_control;

use core::convert::Infallible;
use core::marker::PhantomData;
use std::time::{Duration, Instant};

use behavior::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase, ChildCreationOutcome,
    ChildHead, ChildReport, CommittedChild, CreationSettlement, CreationsSettled, Delivery,
    EndpointAddress, EstablishedActor, InterpreterRequest, InterpreterRequests, ItemSettlement,
    LogicalDeliveryProtocols, MessageProtocol, Never, NoBirthProtocols, NoBirths,
    NoReturnToEmitter, OwnedItem, Protocol, Recipient, ReportToParent, SendEffects, SettledItem,
    User, UserEvent,
};
use behavior_actors::diagnostic::{DiagnosticAction, DiagnosticDisposition, DiagnosticRoute};
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::queue::{
    self, AssignedReturnReason, FifoCommand, FifoEvent, FifoOutcome, FifoOutcomeKind,
};
use behavior_actors::pool::router::{
    self, BindingCapacity, BindingExpectation, BindingRejection, BindingReply, BindingRequestId,
    KeyRetentionPolicy, KeyedAdmissionRejection, KeyedAssignedReturnReason, KeyedCommand,
    KeyedEvent, KeyedOutcome, KeyedQueuedReturnReason,
};
use behavior_actors::pool::{
    Admission, Assignment, BacklogCapacity, Completion, CustomerSink, PoolFailureReaction,
    PoolLifecycleEvent, PoolRecovery, QueueDwell, RecoveryPolicy, SubmissionId,
};
use behavior_actors::supervisor::directory::{
    self, CancellationReceipt, DynamicCommand, DynamicLifecycle, DynamicStatus, EntryCapacity,
    QueryReply, UnexpectedExit,
};
use behavior_actors::supervisor::roster::{
    self, CapabilityResult, FailureReaction, FixedCommand, FixedLifecycle, FixedLifecycleEvent,
    FixedSnapshot, MemberStatus, Recovery,
};
use behavior_actors::worker::{
    OrderedRoles, RestartLimit, RestartRelease, StartupLimit, WorkerInitializationOutcome,
    WorkerSource, WorkerSubmission,
};
use behavior_actors::{
    Activate as _, Batch, BatchLimits, Batcher, BatcherLifecycle, BatcherMessage, BatcherOutcome,
    BatcherRejection, BreakerAttempt, BreakerMessage, BreakerOutcome, BreakerRejection,
    ChildStopped, CircuitBreaker, Crash, DiscardOutcome, Exit, FlushCause, LifecycleRoute,
    LogicalReplies, PartitionedBreakerMessage, PartitionedCircuitBreaker, ReplyChannel, ReplySink,
    StopOnShutdown, TimerElapsed, TimerId,
};

use installed_control::InstalledControl;

#[path = "support/assignment_delivery.rs"]
#[allow(dead_code, reason = "shared assignment settlement support")]
mod assignment_delivery;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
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
        = InstalledControl<B, Endpoint>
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
        Self(endpoint.0)
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
enum SearchRole {
    Primary,
    Replica,
}

#[derive(Debug, Eq, PartialEq)]
struct SearchWorker;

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

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let total = u16::from(*event.message.payload()) + 100;
        Ok(Actions::cont().with_send(event.message.complete(total)))
    }
}

struct SearchSource;

impl WorkerSource<SearchRole, SearchWorker> for SearchSource {
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

/// Intentionally affine (`!Clone`, `!Copy`) one-shot reply capability mirroring
/// downstream direct oneshot tokens.
#[derive(Debug, Eq, PartialEq)]
struct AffineReply<Outcome> {
    ticket: u64,
    marker: PhantomData<fn(Outcome)>,
}

impl<Outcome> AffineReply<Outcome> {
    const fn issue(ticket: u64) -> Self {
        Self {
            ticket,
            marker: PhantomData,
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
struct RecordedReply<Outcome> {
    ticket: u64,
    outcome: Outcome,
}

impl<Outcome> InterpreterRequest for RecordedReply<Outcome> {
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

impl<Outcome: Send> OwnedItem for RecordedReply<Outcome> {
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
}

impl<Outcome> ReplySink<Outcome> for AffineReply<Outcome> {
    type Sends = InterpreterRequests<RecordedReply<Outcome>>;

    fn settle(self, outcome: Outcome) -> Self::Sends {
        InterpreterRequests::one(RecordedReply {
            ticket: self.ticket,
            outcome,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct AffineReplies;

impl<A> ReplyChannel<A> for AffineReplies {
    type Sink<Outcome> = AffineReply<Outcome>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct VitalLifecycleSink(u64);

#[derive(Debug, Eq, PartialEq)]
struct RecordedLifecycle<Notice> {
    channel: u64,
    notice: Notice,
}

impl<Notice> InterpreterRequest for RecordedLifecycle<Notice> {
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

impl<Notice: Send> OwnedItem for RecordedLifecycle<Notice> {
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
}

impl<Notice, A> LifecycleRoute<Notice, A> for VitalLifecycleSink {
    type Sends = InterpreterRequests<RecordedLifecycle<Notice>>;

    fn publish(self, message: Notice) -> Self::Sends {
        InterpreterRequests::one(RecordedLifecycle {
            channel: self.0,
            notice: message,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct VitalDiagnosticSink(u64);

impl<Diagnostic> DiagnosticRoute<Diagnostic> for VitalDiagnosticSink {
    type Rejection = Never;
    type LogicalProtocols = NoBirthProtocols;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct VitalCustomerSink(u64);

#[derive(Clone, Debug, Eq, PartialEq)]
enum VitalCustomerNotice {
    RejectedAdmission { call: u64 },
    AssignedFailed { call: u64 },
    ReturnedQueued { call: u64, payload: u8 },
}

impl InterpreterRequest for VitalCustomerNotice {
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

impl OwnedItem for VitalCustomerNotice {
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
}

impl CustomerSink<FifoOutcome<SearchRole, u8, u16>> for VitalCustomerSink {
    type Sends = InterpreterRequests<VitalCustomerNotice>;

    fn deliver(self, outcome: FifoOutcome<SearchRole, u8, u16>) -> Self::Sends {
        match outcome.kind() {
            FifoOutcomeKind::Accepted | FifoOutcomeKind::Completed => SendEffects::empty(),
            FifoOutcomeKind::AssignedFailed => {
                let (_, reason) = outcome
                    .into_assigned_failed()
                    .unwrap_or_else(|_| panic!("assigned failure outcome"));
                assert_eq!(reason, AssignedReturnReason::WorkerStopped);
                InterpreterRequests::one(VitalCustomerNotice::AssignedFailed { call: self.0 })
            }
            FifoOutcomeKind::ReturnedQueued => {
                let (_, payload, _) = outcome
                    .into_returned_queued()
                    .unwrap_or_else(|_| panic!("returned queued outcome"));
                InterpreterRequests::one(VitalCustomerNotice::ReturnedQueued {
                    call: self.0,
                    payload,
                })
            }
            FifoOutcomeKind::Rejected | FifoOutcomeKind::ReturnedAssigned => {
                panic!("unexpected FIFO vital customer outcome")
            }
        }
    }

    fn deliver_rejected(self, outcome: FifoOutcome<SearchRole, u8, u16>) -> Self::Sends {
        assert_eq!(outcome.kind(), FifoOutcomeKind::Rejected);
        InterpreterRequests::one(VitalCustomerNotice::RejectedAdmission { call: self.0 })
    }
}

impl CustomerSink<KeyedOutcome<u16, SearchRole, u8, u16>> for VitalCustomerSink {
    type Sends = InterpreterRequests<VitalCustomerNotice>;

    fn deliver(self, outcome: KeyedOutcome<u16, SearchRole, u8, u16>) -> Self::Sends {
        match outcome {
            KeyedOutcome::Accepted { .. } | KeyedOutcome::Completed { .. } => SendEffects::empty(),
            KeyedOutcome::AssignedFailed { reason, .. } => {
                assert_eq!(reason, KeyedAssignedReturnReason::WorkerStopped);
                InterpreterRequests::one(VitalCustomerNotice::AssignedFailed { call: self.0 })
            }
            KeyedOutcome::ReturnedQueued { payload, .. } => {
                InterpreterRequests::one(VitalCustomerNotice::ReturnedQueued {
                    call: self.0,
                    payload,
                })
            }
            KeyedOutcome::Rejected { .. } | KeyedOutcome::ReturnedAssigned { .. } => {
                panic!("unexpected keyed vital customer outcome")
            }
        }
    }

    fn deliver_rejected(self, outcome: KeyedOutcome<u16, SearchRole, u8, u16>) -> Self::Sends {
        let KeyedOutcome::Rejected { reason, .. } = outcome else {
            panic!("deliver_rejected receives only Rejected outcomes");
        };
        assert_eq!(reason, KeyedAdmissionRejection::RoleBacklogFull);
        InterpreterRequests::one(VitalCustomerNotice::RejectedAdmission { call: self.0 })
    }
}

/// Sink that relies on [`CustomerSink::deliver_rejected`]'s default delegation to [`CustomerSink::deliver`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct DefaultDelegatedCustomerSink(u64);

impl CustomerSink<FifoOutcome<SearchRole, u8, u16>> for DefaultDelegatedCustomerSink {
    type Sends = InterpreterRequests<VitalCustomerNotice>;

    fn deliver(self, outcome: FifoOutcome<SearchRole, u8, u16>) -> Self::Sends {
        match outcome.kind() {
            FifoOutcomeKind::Accepted | FifoOutcomeKind::Completed => SendEffects::empty(),
            FifoOutcomeKind::Rejected => {
                InterpreterRequests::one(VitalCustomerNotice::RejectedAdmission { call: self.0 })
            }
            FifoOutcomeKind::ReturnedQueued
            | FifoOutcomeKind::ReturnedAssigned
            | FifoOutcomeKind::AssignedFailed => {
                panic!("unexpected outcome for default-delegated customer sink")
            }
        }
    }
}

fn commit_worker(
    creation: behavior::CreateChild<RuntimeAddr, StopOnShutdown<SearchWorker>>,
) -> CreationsSettled<RuntimeAddr, StopOnShutdown<SearchWorker>> {
    let (worker, _, kind) = creation.into_parts();
    CreationsSettled::new(CreationSettlement::Settled(
        [SettledItem::Attempted(ItemSettlement::Accepted(
            ChildCreationOutcome::<StopOnShutdown<SearchWorker>, ChildHead>::Established(
                CommittedChild::new(
                    worker,
                    kind,
                    EstablishedActor::issued(InstalledControl::new(Endpoint(40 + worker.get()))),
                ),
            ),
        ))]
        .into_iter()
        .collect(),
    ))
}

#[test]
fn unsealed_fifo_customer_lifecycle_and_diagnostic_sinks_project_zero_logical_protocols() {
    let roles = OrderedRoles::single(SearchRole::Primary);
    let declared = queue::new(
        |_: &SearchRole| WorkerSubmission::new(SearchWorker),
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("startup 1")),
            recovery: PoolRecovery::permanent(
                SearchSource,
                RecoveryPolicy {
                    limit: RestartLimit::new(2, Duration::from_secs(30)),
                    delay: RestartRelease::immediate(),
                    failure: PoolFailureReaction::RetireRole,
                },
            ),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(VitalDiagnosticSink(77)),
        },
    )
    .publish_lifecycle(VitalLifecycleSink(55))
    .with_customer::<VitalCustomerSink>()
    .build()
    .unwrap_or_else(|_| panic!("unsealed FIFO pool builds"));

    trait Same<T> {}
    impl<T> Same<T> for T {}
    fn exact<Actual: Same<Expected>, Expected>() {}

    type UnsealedFifo = behavior_actors::pool::queue::FifoPool<
        SearchRole,
        SearchWorker,
        SearchSource,
        VitalDiagnosticSink,
        u8,
        u16,
        VitalLifecycleSink,
        VitalCustomerSink,
    >;
    exact::<
        <<UnsealedFifo as Behavior>::Sends as LogicalDeliveryProtocols>::Protocols,
        NoBirthProtocols,
    >();

    let initialized = declared
        .initialize()
        .unwrap_or_else(|error| panic!("FIFO initializes: {error}"));
    let mut pool = initialized.behavior;
    let creation = initialized
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("one worker creation"));
    let worker = creation.id();
    let committed = pool
        .on(commit_worker(creation))
        .unwrap_or_else(|error| panic!("worker created: {error}"));
    let init_req = committed
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("worker initialization"));
    let ready = pool
        .on(init_req.resolve(WorkerInitializationOutcome::Ready))
        .unwrap_or_else(|error| panic!("worker ready: {error}"));
    assert!(ready.sends.lifecycle.is_empty());

    // 1. Accepted & Completed return empty sends through VitalCustomerSink!
    let submitted = pool
        .receive(
            RuntimeAddr(1),
            FifoCommand::submit(
                SubmissionId::new(1),
                12,
                VitalCustomerSink(101),
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("first job accepted: {error}"));
    assert!(submitted.sends.customer_outcomes.is_empty());
    let assignment_action = submitted
        .sends
        .worker_assignments
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("worker assigned"));
    let (receipt, delivery) = assignment_delivery::accepted_assignment(assignment_action);
    let settled = pool
        .transition(FifoEvent::AssignmentSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(receipt),
        )))
        .unwrap_or_else(|error| panic!("assignment settled: {error}"));
    assert!(settled.sends.customer_outcomes.is_empty());

    // 2. While busy with backlog = 0, a second submission triggers CustomerSink::deliver_rejected!
    let rejected = pool
        .receive(
            RuntimeAddr(1),
            FifoCommand::submit(
                SubmissionId::new(2),
                99,
                VitalCustomerSink(102),
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("second job rejected: {error}"));
    let rejected_notices = rejected.sends.customer_outcomes.into_requests();
    assert_eq!(
        rejected_notices,
        vec![VitalCustomerNotice::RejectedAdmission { call: 102 }]
    );

    // 3. Completing first job emits empty sends through VitalCustomerSink!
    let completed = pool
        .on(ChildReport::new(
            worker,
            delivery.message.complete(112).into_inner(),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("job completed: {error}"));
    assert!(completed.sends.customer_outcomes.is_empty());

    // 4. Foreign ChildStopped routes directly through VitalDiagnosticSink!
    let mut foreign_seq = behavior::CreationSequence::new();
    let _ = foreign_seq.issue().unwrap_or_else(|| panic!("id 1"));
    let foreign_id = foreign_seq.issue().unwrap_or_else(|| panic!("id 2"));
    let diagnosed = pool
        .on(ChildStopped::new(
            foreign_id,
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("foreign stop diagnosed: {error}"));
    let mut diagnostics = diagnosed.sends.diagnostics.into_requests();
    assert_eq!(diagnostics.len(), 1);
    match diagnostics
        .pop()
        .unwrap_or_else(|| panic!("one diagnostic"))
    {
        DiagnosticAction::Deliver { route, .. } => assert_eq!(route, VitalDiagnosticSink(77)),
        DiagnosticAction::Terminal { .. } => panic!("expected routed diagnostic"),
    }

    // 5. Submit another job and crash worker -> AssignedFailed notice + VitalLifecycleSink RestartAdmitted!
    let submitted_crash = pool
        .receive(
            RuntimeAddr(1),
            FifoCommand::submit(
                SubmissionId::new(3),
                20,
                VitalCustomerSink(103),
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("third job accepted: {error}"));
    let crash_action = submitted_crash
        .sends
        .worker_assignments
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("assigned"));
    let (crash_receipt, _crash_delivery) = assignment_delivery::accepted_assignment(crash_action);
    let crash_settled = pool
        .transition(FifoEvent::AssignmentSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(crash_receipt),
        )))
        .unwrap_or_else(|error| panic!("settled: {error}"));
    assert!(crash_settled.sends.customer_outcomes.is_empty());
    let stopped = pool
        .on(ChildStopped::new(
            worker,
            Err(Crash::Failed),
            Instant::now(),
        ))
        .unwrap_or_else(|error| panic!("worker crashed: {error}"));
    let stopped_notices = stopped.sends.customer_outcomes.into_requests();
    assert_eq!(
        stopped_notices,
        vec![VitalCustomerNotice::AssignedFailed { call: 103 }]
    );
    let prep = stopped
        .sends
        .worker_preparations
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("replacement preparation"));
    let (started, starting) = prep.start();
    let prep_started = pool
        .transition(FifoEvent::WorkerPreparationStarted(SettledItem::Attempted(
            ItemSettlement::Accepted(started),
        )))
        .unwrap_or_else(|error| panic!("prep started: {error}"));
    assert!(prep_started.creates.is_empty());
    let core::ops::ControlFlow::Break(prepared) =
        starting.accept(WorkerSubmission::new(SearchWorker))
    else {
        panic!("single role prepared");
    };
    let admitted = pool
        .transition(FifoEvent::WorkerPreparationReturned(prepared))
        .unwrap_or_else(|error| panic!("prep returned: {error}"));
    let mut vital_events = admitted.sends.lifecycle.into_requests();
    assert_eq!(vital_events.len(), 1);
    let recorded = vital_events
        .pop()
        .unwrap_or_else(|| panic!("lifecycle published"));
    assert_eq!(recorded.channel, 55);
    assert!(matches!(
        recorded.notice.event(),
        PoolLifecycleEvent::RestartAdmitted {
            role: &SearchRole::Primary,
            ..
        }
    ));
}

#[test]
fn default_customer_sink_deliver_rejected_delegates_to_deliver_and_option_lifecycle_routes() {
    let some_route: Option<VitalLifecycleSink> = Some(VitalLifecycleSink(91));
    let published_some = <Option<VitalLifecycleSink> as LifecycleRoute<u32, RuntimeAddr>>::publish(
        some_route, 42_u32,
    );
    assert_eq!(published_some.as_slice().len(), 1);
    assert_eq!(published_some.as_slice()[0].channel, 91);
    assert_eq!(published_some.as_slice()[0].notice, 42);

    let none_route: Option<VitalLifecycleSink> = None;
    let published_none = <Option<VitalLifecycleSink> as LifecycleRoute<u32, RuntimeAddr>>::publish(
        none_route, 42_u32,
    );
    assert!(published_none.is_empty());

    let declared = queue::new(
        |_: &SearchRole| WorkerSubmission::new(SearchWorker),
        OrderedRoles::single(SearchRole::Primary),
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("startup 1")),
            recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            dwell: None,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .with_customer::<DefaultDelegatedCustomerSink>()
    .build()
    .unwrap_or_else(|_| panic!("default-delegated FIFO builds"));

    // Before worker creation settles, the worker is Creating (not Idle) and backlog = 0 -> Rejected!
    let mut pool = declared
        .initialize()
        .unwrap_or_else(|error| panic!("init: {error}"))
        .behavior;
    let rejected = pool
        .receive(
            RuntimeAddr(1),
            FifoCommand::submit(
                SubmissionId::new(1),
                5,
                DefaultDelegatedCustomerSink(303),
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("rejected by zero backlog while creating: {error}"));
    let delegated_notices = rejected.sends.customer_outcomes.into_requests();
    assert_eq!(
        delegated_notices,
        vec![VitalCustomerNotice::RejectedAdmission { call: 303 }]
    );

    // Also exercise `CustomerSink for Recipient<P>` directly through `FifoBuilder::with_customer`.
    let logical_declared = queue::new(
        |_: &SearchRole| WorkerSubmission::new(SearchWorker),
        OrderedRoles::single(SearchRole::Primary),
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("startup 1")),
            recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(1),
            dwell: None,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .with_customer::<Recipient<MessageProtocol<RuntimeAddr, FifoOutcome<SearchRole, u8, u16>>>>()
    .build()
    .unwrap_or_else(|_| panic!("logical-customer FIFO builds"));
    let mut logical_fifo = logical_declared
        .initialize()
        .unwrap_or_else(|error| panic!("logical FIFO init: {error}"))
        .behavior;
    let logical_customer = Recipient::global(RuntimeAddr(404));
    let logical_accepted = logical_fifo
        .receive(
            RuntimeAddr(1),
            FifoCommand::submit(
                SubmissionId::new(9),
                17,
                logical_customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("logical FIFO submit: {error}"));
    assert_eq!(logical_accepted.sends.customer_outcomes.len(), 1);
    assert_eq!(
        logical_accepted.sends.customer_outcomes[0].to,
        logical_customer
    );
    assert_eq!(
        logical_accepted.sends.customer_outcomes[0].message.kind(),
        FifoOutcomeKind::Accepted
    );

    let extracted =
        FifoCommand::<RuntimeAddr, SearchRole, u8, u16, DefaultDelegatedCustomerSink>::submit(
            SubmissionId::new(10),
            73,
            DefaultDelegatedCustomerSink(1),
            Admission::at(Instant::now()),
        )
        .into_payload();
    assert_eq!(extracted, Some(73));
    let shutdown_extracted =
        FifoCommand::<RuntimeAddr, SearchRole, u8, u16, DefaultDelegatedCustomerSink>::shutdown()
            .into_payload();
    assert_eq!(shutdown_extracted, None);
}

#[test]
fn keyed_pool_affine_one_shot_and_logical_reply_channels_plus_custom_customer_sink() {
    let roles = OrderedRoles::new(SearchRole::Primary, [SearchRole::Replica])
        .unwrap_or_else(|_| panic!("two distinct keyed roles"));
    let selector: fn(&u16) -> SearchRole = |key| match key % 2 {
        0 => SearchRole::Primary,
        _ => SearchRole::Replica,
    };
    let declared = router::builder(
        |_: &SearchRole| WorkerSubmission::new(SearchWorker),
        roles,
        selector,
        router::Config {
            startup: StartupLimit::new(2).unwrap_or_else(|_| panic!("startup 2")),
            recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(0),
            bindings: BindingCapacity::new(4)
                .unwrap_or_else(|_| panic!("4 bindings"))
                .with_retention(KeyRetentionPolicy::EvictIdleLru),
            dwell: None,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(VitalDiagnosticSink(88)),
        },
    )
    .publish_lifecycle(VitalLifecycleSink(66))
    .with_customer::<VitalCustomerSink>()
    .with_replies::<AffineReplies>()
    .build()
    .unwrap_or_else(|_| panic!("unsealed keyed pool builds"));

    let initialized = declared
        .initialize()
        .unwrap_or_else(|error| panic!("keyed init: {error}"));
    let mut pool = initialized.behavior;
    for creation in initialized.actions.creates {
        let created = pool
            .on(commit_worker(creation))
            .unwrap_or_else(|error| panic!("created: {error}"));
        let init_req = created
            .sends
            .worker_initializations
            .into_requests()
            .pop()
            .unwrap_or_else(|| panic!("init req"));
        let ready_act = pool
            .on(init_req.resolve(WorkerInitializationOutcome::Ready))
            .unwrap_or_else(|error| panic!("ready: {error}"));
        assert!(ready_act.sends.worker_assignments.is_empty());
    }

    // 1. Bind key 10 using !Clone AffineReply(701) -> Bound!
    let bound_act = pool
        .receive(
            RuntimeAddr(1),
            KeyedCommand::rebalance(
                BindingRequestId::new(1),
                10_u16,
                BindingExpectation::Absent,
                SearchRole::Replica,
                AffineReply::issue(701),
            ),
        )
        .unwrap_or_else(|error| panic!("affine rebalance: {error}"));
    let mut bound_replies = bound_act.sends.binding_replies.into_requests();
    assert_eq!(bound_replies.len(), 1);
    let recorded_bound = bound_replies.pop().unwrap_or_else(|| panic!("bound reply"));
    assert_eq!(recorded_bound.ticket, 701);
    let current_gen = match recorded_bound.outcome {
        BindingReply::Bound { request, current } => {
            assert_eq!(request, BindingRequestId::new(1));
            assert_eq!(current.role(), &SearchRole::Replica);
            current.generation().clone()
        }
        _ => panic!("expected Bound"),
    };

    // 2. Stale expectation with !Clone AffineReply(702) -> Rejected { command, StaleExpectation }!
    //    Re-attach a fresh AffineReply(703) via command.with_reply(...) and retry!
    let stale_act = pool
        .receive(
            RuntimeAddr(1),
            KeyedCommand::rebalance(
                BindingRequestId::new(2),
                10_u16,
                BindingExpectation::Absent,
                SearchRole::Primary,
                AffineReply::issue(702),
            ),
        )
        .unwrap_or_else(|error| panic!("stale affine rebalance: {error}"));
    let recorded_stale = stale_act
        .sends
        .binding_replies
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("stale reply"));
    assert_eq!(recorded_stale.ticket, 702);
    let BindingReply::Rejected { command, reason } = recorded_stale.outcome else {
        panic!("expected Rejected");
    };
    assert_eq!(
        reason,
        BindingRejection::StaleExpectation {
            actual: BindingExpectation::Exact(current_gen.clone()),
        }
    );
    let retried_cmd = command.with_reply(AffineReply::issue(703));

    // Unbind key 10 first so retrying retried_cmd (expecting Absent!) succeeds with ticket 703!
    let unbind_act = pool
        .receive(
            RuntimeAddr(1),
            KeyedCommand::unbind(
                BindingRequestId::new(3),
                10_u16,
                BindingExpectation::Exact(current_gen),
                AffineReply::issue(704),
            ),
        )
        .unwrap_or_else(|error| panic!("affine unbind: {error}"));
    let recorded_unbind = unbind_act
        .sends
        .binding_replies
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("unbind reply"));
    assert_eq!(recorded_unbind.ticket, 704);
    assert!(matches!(
        recorded_unbind.outcome,
        BindingReply::Unbound { key: 10, .. }
    ));

    let retried_act = pool
        .receive(RuntimeAddr(1), KeyedCommand::binding(retried_cmd))
        .unwrap_or_else(|error| panic!("retried binding command: {error}"));
    let recorded_retried = retried_act
        .sends
        .binding_replies
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("retried reply"));
    assert_eq!(recorded_retried.ticket, 703);
    let retried_gen = match recorded_retried.outcome {
        BindingReply::Bound { current, .. } => current.generation().clone(),
        _ => panic!("expected Bound"),
    };

    // 2b. Retrying a rejected affine `BindingCommand` WITHOUT re-attaching a fresh reply sink
    //     routes straight to diagnostics even when its expectation now matches current state!
    let exhausted_act = pool
        .receive(
            RuntimeAddr(1),
            KeyedCommand::rebalance(
                BindingRequestId::new(20),
                10_u16,
                BindingExpectation::Absent,
                SearchRole::Primary,
                AffineReply::issue(705),
            ),
        )
        .unwrap_or_else(|error| panic!("stale affine rebalance for exhaustion check: {error}"));
    let exhausted_reply = exhausted_act
        .sends
        .binding_replies
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("exhausted rejection reply"));
    assert_eq!(exhausted_reply.ticket, 705);
    let BindingReply::Rejected {
        command: exhausted_cmd,
        ..
    } = exhausted_reply.outcome
    else {
        panic!("expected Rejected");
    };
    let unbind_for_exhausted = pool
        .receive(
            RuntimeAddr(1),
            KeyedCommand::unbind(
                BindingRequestId::new(21),
                10_u16,
                BindingExpectation::Exact(retried_gen),
                AffineReply::issue(706),
            ),
        )
        .unwrap_or_else(|error| panic!("unbind before exhausted retry: {error}"));
    assert_eq!(unbind_for_exhausted.sends.binding_replies.len(), 1);

    let diagnosed_retry = pool
        .receive(RuntimeAddr(1), KeyedCommand::binding(exhausted_cmd))
        .unwrap_or_else(|error| panic!("exhausted retry diagnosed: {error}"));
    assert!(diagnosed_retry.sends.binding_replies.is_empty());
    let mut retry_diags = diagnosed_retry.sends.diagnostics.into_requests();
    assert_eq!(retry_diags.len(), 1);
    match retry_diags.pop().unwrap_or_else(|| panic!("diagnostic")) {
        DiagnosticAction::Deliver { route, .. } => assert_eq!(route, VitalDiagnosticSink(88)),
        DiagnosticAction::Terminal { .. } => panic!("expected routed diagnostic"),
    }

    let keyed_extracted = KeyedCommand::<
        RuntimeAddr,
        u16,
        SearchRole,
        u8,
        u16,
        VitalCustomerSink,
        AffineReplies,
    >::submit(
        SubmissionId::new(77),
        10_u16,
        81_u8,
        VitalCustomerSink(999),
        Admission::at(Instant::now()),
    )
    .into_payload();
    assert_eq!(keyed_extracted, Some(81));
    let keyed_shutdown_extracted = KeyedCommand::<
        RuntimeAddr,
        u16,
        SearchRole,
        u8,
        u16,
        VitalCustomerSink,
        AffineReplies,
    >::shutdown()
    .into_payload();
    assert_eq!(keyed_shutdown_extracted, None);

    // 3. Submit work through VitalCustomerSink on KeyedPool: Accepted -> empty, Rejected -> notice!
    let sub1 = pool
        .receive(
            RuntimeAddr(1),
            KeyedCommand::submit(
                SubmissionId::new(10),
                10_u16,
                42_u8,
                VitalCustomerSink(201),
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("keyed submit 1: {error}"));
    assert!(sub1.sends.customer_outcomes.is_empty());
    let sub2 = pool
        .receive(
            RuntimeAddr(1),
            KeyedCommand::submit(
                SubmissionId::new(11),
                10_u16,
                43_u8,
                VitalCustomerSink(202),
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("keyed submit 2 rejected by zero backlog: {error}"));
    let sub2_notices = sub2.sends.customer_outcomes.into_requests();
    assert_eq!(
        sub2_notices,
        vec![VitalCustomerNotice::RejectedAdmission { call: 202 }]
    );
    let _ = KeyedEvent::<
        SearchRole,
        SearchWorker,
        u16,
        u8,
        u16,
        Never,
        Never,
        VitalCustomerSink,
        AffineReplies,
    >::user(RuntimeAddr(1), KeyedCommand::shutdown());

    // 4. Verify LogicalReplies retains its Recipient automatically on rejection so
    //    KeyedCommand::binding(command) retries without .with_reply(...)!
    let logical_pool = router::new(
        |_: &SearchRole| WorkerSubmission::new(SearchWorker),
        OrderedRoles::single(SearchRole::Primary),
        |_: &u16| SearchRole::Primary,
        router::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("startup 1")),
            recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(1),
            bindings: BindingCapacity::new(2).unwrap_or_else(|_| panic!("2 bindings")),
            dwell: None,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .unwrap_or_else(|_| panic!("logical keyed pool builds"))
    .with_replies::<LogicalReplies>();
    let mut active_logical = logical_pool
        .initialize()
        .unwrap_or_else(|error| panic!("init: {error}"))
        .behavior;
    let logical_reply_to: Recipient<
        MessageProtocol<RuntimeAddr, BindingReply<RuntimeAddr, u16, SearchRole, LogicalReplies>>,
    > = Recipient::global(RuntimeAddr(555));
    let mut bound_key2 = active_logical
        .receive(
            RuntimeAddr(1),
            KeyedCommand::rebalance(
                BindingRequestId::new(8),
                2_u16,
                BindingExpectation::Absent,
                SearchRole::Primary,
                logical_reply_to,
            ),
        )
        .unwrap_or_else(|error| panic!("bind key 2: {error}"));
    let key2_gen = match bound_key2
        .sends
        .binding_replies
        .pop()
        .unwrap_or_else(|| panic!("bound key 2"))
        .message
    {
        BindingReply::Bound { current, .. } => current.generation().clone(),
        _ => panic!("expected Bound"),
    };
    let rejected_logical = active_logical
        .receive(
            RuntimeAddr(1),
            KeyedCommand::rebalance(
                BindingRequestId::new(9),
                2_u16,
                BindingExpectation::Absent,
                SearchRole::Primary,
                logical_reply_to,
            ),
        )
        .unwrap_or_else(|error| panic!("stale rebalance on bound key 2: {error}"));
    let Delivery { to, message } = rejected_logical
        .sends
        .binding_replies
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("logical delivery"));
    assert_eq!(to, logical_reply_to);
    let BindingReply::Rejected { command, .. } = message else {
        panic!("expected Rejected");
    };
    let unbound_key2 = active_logical
        .receive(
            RuntimeAddr(1),
            KeyedCommand::unbind(
                BindingRequestId::new(10),
                2_u16,
                BindingExpectation::Exact(key2_gen),
                logical_reply_to,
            ),
        )
        .unwrap_or_else(|error| panic!("unbind key 2: {error}"));
    assert_eq!(unbound_key2.sends.binding_replies.len(), 1);
    // Retrying `command` directly (without `.with_reply`) emits its Bound reply to `logical_reply_to`!
    let retried_logical = active_logical
        .receive(RuntimeAddr(1), KeyedCommand::binding(command))
        .unwrap_or_else(|error| panic!("retry logical command: {error}"));
    let Delivery {
        to: retried_to,
        message: retried_msg,
    } = retried_logical
        .sends
        .binding_replies
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("retried logical delivery"));
    assert_eq!(retried_to, logical_reply_to);
    assert!(matches!(retried_msg, BindingReply::Bound { .. }));
}

#[test]
fn keyed_pool_sweeps_expired_dwell_at_binding_and_backlog_bounds_and_retains_slot_routing() {
    let selector: fn(&u16) -> SearchRole = |key| match key % 2 {
        0 => SearchRole::Primary,
        _ => SearchRole::Replica,
    };
    let dwell = QueueDwell::new(Duration::from_millis(50)).unwrap_or_else(|_| panic!("50ms dwell"));

    // Case A: binding table at capacity (`vacancies().is_none()`) while queues still have room
    // (`backlog == 2`, only 1 queued item) AND verify retained-binding routing for BOTH slot 0
    // (`Primary`) and slot 1 (`Replica`).
    let binding_bound_declared = router::builder(
        |_: &SearchRole| WorkerSubmission::new(SearchWorker),
        OrderedRoles::new(SearchRole::Primary, [SearchRole::Replica])
            .unwrap_or_else(|_| panic!("two distinct keyed roles")),
        selector,
        router::Config {
            startup: StartupLimit::new(2).unwrap_or_else(|_| panic!("startup 2")),
            recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(2),
            bindings: BindingCapacity::new(2).unwrap_or_else(|_| panic!("2 bindings")),
            dwell: Some(dwell),
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .with_customer::<Recipient<
        MessageProtocol<RuntimeAddr, KeyedOutcome<u16, SearchRole, u8, u16>>,
    >>()
    .build()
    .unwrap_or_else(|_| panic!("binding-bound keyed pool builds"));
    let mut binding_pool = binding_bound_declared
        .initialize()
        .unwrap_or_else(|error| panic!("init: {error}"))
        .behavior;
    let customer = Recipient::global(RuntimeAddr(910));
    let t0 = Instant::now();

    // Queue key 2 (Primary, slot 0) and key 3 (Replica, slot 1) while workers are still creating,
    // then submit a second job on each retained key at t0 + 10ms so both retained slot 0 and
    // retained slot 1 are exercised!
    let a1 = binding_pool
        .receive(
            RuntimeAddr(1),
            KeyedCommand::submit(
                SubmissionId::new(1),
                2_u16,
                10_u8,
                customer,
                Admission::at(t0),
            ),
        )
        .unwrap_or_else(|error| panic!("submit key 2: {error}"));
    assert_eq!(a1.sends.customer_outcomes.len(), 1);
    let a2 = binding_pool
        .receive(
            RuntimeAddr(1),
            KeyedCommand::submit(
                SubmissionId::new(2),
                3_u16,
                20_u8,
                customer,
                Admission::at(t0),
            ),
        )
        .unwrap_or_else(|error| panic!("submit key 3: {error}"));
    assert_eq!(a2.sends.customer_outcomes.len(), 1);

    let retained_primary = binding_pool
        .receive(
            RuntimeAddr(1),
            KeyedCommand::submit(
                SubmissionId::new(3),
                2_u16,
                11_u8,
                customer,
                Admission::at(t0 + Duration::from_millis(10)),
            ),
        )
        .unwrap_or_else(|error| panic!("retained primary submit: {error}"));
    assert!(matches!(
        &retained_primary.sends.customer_outcomes[0].message,
        KeyedOutcome::Accepted { binding, .. } if binding.role() == &SearchRole::Primary
    ));
    let retained_replica = binding_pool
        .receive(
            RuntimeAddr(1),
            KeyedCommand::submit(
                SubmissionId::new(4),
                3_u16,
                21_u8,
                customer,
                Admission::at(t0 + Duration::from_millis(10)),
            ),
        )
        .unwrap_or_else(|error| panic!("retained replica submit: {error}"));
    assert!(matches!(
        &retained_replica.sends.customer_outcomes[0].message,
        KeyedOutcome::Accepted { binding, .. } if binding.role() == &SearchRole::Replica
    ));

    // Drop key 3's second job by using a fresh 1-binding pool where queue room IS available (`backlog == 2`, 1 item queued)
    // so ONLY `bindings.vacancies().is_none()` triggers `is_at_a_bound()`!
    let single_binding_declared = router::builder(
        |_: &SearchRole| WorkerSubmission::new(SearchWorker),
        OrderedRoles::new(SearchRole::Primary, [SearchRole::Replica])
            .unwrap_or_else(|_| panic!("two distinct keyed roles")),
        selector,
        router::Config {
            startup: StartupLimit::new(2).unwrap_or_else(|_| panic!("startup 2")),
            recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(2),
            bindings: BindingCapacity::new(1)
                .unwrap_or_else(|_| panic!("1 binding"))
                .with_retention(KeyRetentionPolicy::EvictIdleLru),
            dwell: Some(dwell),
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .with_customer::<Recipient<
        MessageProtocol<RuntimeAddr, KeyedOutcome<u16, SearchRole, u8, u16>>,
    >>()
    .build()
    .unwrap_or_else(|_| panic!("single-binding keyed pool builds"));
    let mut single_binding_pool = single_binding_declared
        .initialize()
        .unwrap_or_else(|error| panic!("init: {error}"))
        .behavior;
    let sb1 = single_binding_pool
        .receive(
            RuntimeAddr(1),
            KeyedCommand::submit(
                SubmissionId::new(1),
                2_u16,
                10_u8,
                customer,
                Admission::at(t0),
            ),
        )
        .unwrap_or_else(|error| panic!("sb1: {error}"));
    assert_eq!(sb1.sends.customer_outcomes.len(), 1);
    // At t0 + 60ms, bindings has 0 vacancies while Primary's queue still has room (1/2 used).
    // Submitting new key 4 MUST sweep expired key 2 (making it idle so EvictIdleLru evicts it) and accept key 4!
    let sb2 = single_binding_pool
        .receive(
            RuntimeAddr(1),
            KeyedCommand::submit(
                SubmissionId::new(2),
                4_u16,
                40_u8,
                customer,
                Admission::at(t0 + Duration::from_millis(60)),
            ),
        )
        .unwrap_or_else(|error| panic!("sb2: {error}"));
    assert_eq!(sb2.sends.customer_outcomes.len(), 2);
    assert!(matches!(
        sb2.sends.customer_outcomes[0].message,
        KeyedOutcome::ReturnedQueued {
            payload: 10,
            reason: KeyedQueuedReturnReason::DwellExceeded,
            ..
        }
    ));
    assert!(matches!(
        sb2.sends.customer_outcomes[1].message,
        KeyedOutcome::Accepted {
            submission,
            ..
        } if submission == SubmissionId::new(2)
    ));

    // Case B: binding table STILL has vacancies (`bindings == 4`, only 1 bound) while Primary's
    // queue is full (`backlog == 1`, 1 item queued), so ONLY `queues.iter().any(|q| q.room().is_none())`
    // triggers `is_at_a_bound()`!
    let queue_bound_declared = router::builder(
        |_: &SearchRole| WorkerSubmission::new(SearchWorker),
        OrderedRoles::new(SearchRole::Primary, [SearchRole::Replica])
            .unwrap_or_else(|_| panic!("two distinct keyed roles")),
        selector,
        router::Config {
            startup: StartupLimit::new(2).unwrap_or_else(|_| panic!("startup 2")),
            recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(1),
            bindings: BindingCapacity::new(4).unwrap_or_else(|_| panic!("4 bindings")),
            dwell: Some(dwell),
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .with_customer::<Recipient<
        MessageProtocol<RuntimeAddr, KeyedOutcome<u16, SearchRole, u8, u16>>,
    >>()
    .build()
    .unwrap_or_else(|_| panic!("queue-bound keyed pool builds"));
    let mut queue_bound_pool = queue_bound_declared
        .initialize()
        .unwrap_or_else(|error| panic!("init: {error}"))
        .behavior;
    let qb1 = queue_bound_pool
        .receive(
            RuntimeAddr(1),
            KeyedCommand::submit(
                SubmissionId::new(1),
                2_u16,
                10_u8,
                customer,
                Admission::at(t0),
            ),
        )
        .unwrap_or_else(|error| panic!("qb1: {error}"));
    assert_eq!(qb1.sends.customer_outcomes.len(), 1);
    let qb2 = queue_bound_pool
        .receive(
            RuntimeAddr(1),
            KeyedCommand::submit(
                SubmissionId::new(2),
                2_u16,
                20_u8,
                customer,
                Admission::at(t0 + Duration::from_millis(60)),
            ),
        )
        .unwrap_or_else(|error| panic!("qb2: {error}"));
    assert_eq!(qb2.sends.customer_outcomes.len(), 2);
    assert!(matches!(
        qb2.sends.customer_outcomes[0].message,
        KeyedOutcome::ReturnedQueued {
            payload: 10,
            reason: KeyedQueuedReturnReason::DwellExceeded,
            ..
        }
    ));
    assert!(matches!(
        qb2.sends.customer_outcomes[1].message,
        KeyedOutcome::Accepted {
            submission,
            ..
        } if submission == SubmissionId::new(2)
    ));
}

#[test]
fn dynamic_and_fixed_supervisors_accept_affine_replies_and_unsealed_lifecycle_and_diagnostics() {
    // 1. DynamicSupervisor with AffineReplies, VitalLifecycleSink, and VitalDiagnosticSink!
    let dynamic_declared = directory::new::<u64, SearchWorker, _, _>(directory::Config {
        entries: EntryCapacity::new(4).unwrap_or_else(|_| panic!("4 entries")),
        startup: StartupLimit::new(2).unwrap_or_else(|_| panic!("2 startups")),
        exit: UnexpectedExit::Retire,
        shutdown: ActorDrainPolicy::WaitForActorGraph,
        lifecycle: VitalLifecycleSink(31),
        diagnostics: DiagnosticDisposition::deliver_to(VitalDiagnosticSink(32)),
    })
    .with_replies::<AffineReplies>();

    let mut dynamic_sup = dynamic_declared
        .initialize()
        .unwrap_or_else(|_| panic!("dynamic init"))
        .behavior;
    let query_absent = dynamic_sup
        .receive(
            RuntimeAddr(1),
            DynamicCommand::Query {
                key: 99_u64,
                reply_to: AffineReply::issue(801),
            },
        )
        .unwrap_or_else(|_| panic!("dynamic query absent"));
    let absent_reply = query_absent
        .sends
        .query_replies
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("dynamic query reply"));
    assert_eq!(absent_reply.ticket, 801);
    assert!(matches!(
        absent_reply.outcome,
        QueryReply::Unknown { key: 99 }
    ));

    // Issue Start with AffineReply(802) -> returns WorkerChangeReceipt with CancelAuthority!
    let start_act = dynamic_sup
        .receive(
            RuntimeAddr(1),
            DynamicCommand::Start {
                key: 7_u64,
                submission: WorkerSubmission::new(SearchWorker),
                reply_to: AffineReply::issue(802),
            },
        )
        .unwrap_or_else(|_| panic!("dynamic start"));
    let proxy_creation = start_act
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("dynamic proxy creation"));
    let (proxy_id, _, proxy_kind) = proxy_creation.into_parts();
    let start_reply = start_act
        .sends
        .start_replies
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("affine start reply"));
    assert_eq!(start_reply.ticket, 802);
    let receipt = start_reply
        .outcome
        .unwrap_or_else(|_| panic!("start accepted"));
    assert_eq!(receipt.key, 7);

    let query_known = dynamic_sup
        .receive(
            RuntimeAddr(1),
            DynamicCommand::Query {
                key: 7_u64,
                reply_to: AffineReply::issue(803),
            },
        )
        .unwrap_or_else(|_| panic!("dynamic query known"));
    let known_reply = query_known
        .sends
        .query_replies
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("known query reply"));
    assert_eq!(known_reply.ticket, 803);
    assert!(matches!(
        known_reply.outcome,
        QueryReply::Known {
            key: 7,
            status: DynamicStatus::CreatingProxy,
        }
    ));

    // Cancel before proxy creation settles -> returns submission via AffineReply(804),
    // and settling the cancelled proxy creation publishes OperationCancelled through VitalLifecycleSink(31)!
    let cancel_act = dynamic_sup
        .receive(
            RuntimeAddr(1),
            DynamicCommand::Cancel {
                authority: receipt.cancel,
                reply_to: AffineReply::issue(804),
            },
        )
        .unwrap_or_else(|_| panic!("cancel active start"));
    let cancel_reply = cancel_act
        .sends
        .cancel_replies
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("affine cancel reply"));
    assert_eq!(cancel_reply.ticket, 804);
    assert!(matches!(
        cancel_reply.outcome,
        CancellationReceipt::Returned { .. }
    ));
    let cancelled_settled = dynamic_sup
        .on(CreationsSettled::new(CreationSettlement::Settled(
            [SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::<
                    behavior_actors::proxy::StableProxy<SearchWorker>,
                    ChildHead,
                >::Unavailable {
                    id: proxy_id,
                    kind: proxy_kind,
                },
            ))]
            .into_iter()
            .collect(),
        )))
        .unwrap_or_else(|_| panic!("cancelled proxy creation settled"));
    let dynamic_lifecycle = cancelled_settled.sends.lifecycle.into_requests();
    assert_eq!(dynamic_lifecycle.len(), 2);
    assert_eq!(dynamic_lifecycle[0].channel, 31);
    assert_eq!(dynamic_lifecycle[1].channel, 31);
    assert!(matches!(
        dynamic_lifecycle[0].notice,
        DynamicLifecycle::OperationCancelled { .. }
    ));
    assert!(matches!(
        dynamic_lifecycle[1].notice,
        DynamicLifecycle::EntryRetired { .. }
    ));

    // 2. FixedSupervisor with AffineReplies, VitalLifecycleSink, and VitalDiagnosticSink!
    let fixed_declared = roster::new(
        |_: &SearchRole| WorkerSubmission::new(SearchWorker),
        OrderedRoles::single(SearchRole::Primary),
        roster::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("1 startup")),
            recovery: Recovery::<Never>::temporary(),
            failure: FailureReaction::RetireMember,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(VitalDiagnosticSink(42)),
        },
    )
    .publish_lifecycle(VitalLifecycleSink(41))
    .with_replies::<AffineReplies>()
    .build()
    .unwrap_or_else(|_| panic!("fixed supervisor builds"));

    let fixed_init = fixed_declared
        .initialize()
        .unwrap_or_else(|_| panic!("fixed init"));
    let mut fixed_sup = fixed_init.behavior;
    let fixed_status_act = fixed_sup
        .receive(
            RuntimeAddr(1),
            FixedCommand::status(AffineReply::issue(901)),
        )
        .unwrap_or_else(|_| panic!("fixed status"));
    let fixed_status_reply = fixed_status_act
        .sends
        .status_replies
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("fixed status reply"));
    assert_eq!(fixed_status_reply.ticket, 901);
    let FixedSnapshot { members, .. } = fixed_status_reply.outcome;
    assert_eq!(members.len(), 1);
    assert!(matches!(members[0], MemberStatus::CreatingProxy));

    let fixed_cap_act = fixed_sup
        .receive(
            RuntimeAddr(1),
            FixedCommand::capability(SearchRole::Primary, AffineReply::issue(902)),
        )
        .unwrap_or_else(|_| panic!("fixed capability"));
    let fixed_cap_reply = fixed_cap_act
        .sends
        .capability_replies
        .into_requests()
        .pop()
        .unwrap_or_else(|| panic!("fixed capability reply"));
    assert_eq!(fixed_cap_reply.ticket, 902);
    assert!(matches!(
        fixed_cap_reply.outcome,
        CapabilityResult::Unavailable {
            role: SearchRole::Primary,
            ..
        }
    ));

    // Settle proxy creation (FixedSupervisor creates StableProxy<SearchWorker> directly)
    let fixed_proxy_creation = fixed_init
        .actions
        .creates
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("fixed proxy creation"));
    let (fixed_proxy_id, _, fixed_proxy_kind) = fixed_proxy_creation.into_parts();
    let proxy_settled = fixed_sup
        .on(CreationsSettled::new(CreationSettlement::Settled(
            [SettledItem::Attempted(
                ItemSettlement::Accepted(ChildCreationOutcome::<
                    behavior_actors::proxy::StableProxy<SearchWorker>,
                    ChildHead,
                >::Established(CommittedChild::new(
                    fixed_proxy_id,
                    fixed_proxy_kind,
                    EstablishedActor::issued(InstalledControl::new(Endpoint(600))),
                ))),
            )]
            .into_iter()
            .collect(),
        )))
        .unwrap_or_else(|_| panic!("fixed proxy created"));
    assert!(proxy_settled.sends.lifecycle.is_empty());

    // Foreign stop routes directly through VitalDiagnosticSink(42)!
    let mut foreign_seq = behavior::CreationSequence::new();
    let _ = foreign_seq.issue().unwrap_or_else(|| panic!("1"));
    let foreign_child = foreign_seq.issue().unwrap_or_else(|| panic!("2"));
    let fixed_diag_act = fixed_sup
        .on(ChildStopped::new(
            foreign_child,
            Ok(Exit::Normal),
            Instant::now(),
        ))
        .unwrap_or_else(|_| panic!("foreign stop diagnosed"));
    let mut fixed_diags = fixed_diag_act.sends.diagnostics.into_requests();
    assert_eq!(fixed_diags.len(), 1);
    match fixed_diags.pop().unwrap_or_else(|| panic!("diagnostic")) {
        DiagnosticAction::Deliver { route, .. } => assert_eq!(route, VitalDiagnosticSink(42)),
        DiagnosticAction::Terminal { .. } => panic!("expected routed diagnostic"),
    }
    let _ = FixedLifecycleEvent::<SearchRole, SearchWorker>::MemberRetired {
        role: &SearchRole::Primary,
    };
    let _ = FixedLifecycle::<SearchRole, SearchWorker>::event;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct RecordedBreakerSink(u64);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct RecordedBreakerOutcome {
    call: u64,
    outcome: BreakerOutcome,
}

impl InterpreterRequest for RecordedBreakerOutcome {
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

impl OwnedItem for RecordedBreakerOutcome {
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
}

impl CustomerSink<BreakerOutcome> for RecordedBreakerSink {
    type Sends = InterpreterRequests<RecordedBreakerOutcome>;

    fn deliver(self, outcome: BreakerOutcome) -> Self::Sends {
        InterpreterRequests::one(RecordedBreakerOutcome {
            call: self.0,
            outcome,
        })
    }
}

#[test]
fn batcher_accepts_affine_reply_sink_and_token_only_done_plus_discard_outcome() {
    type Downstream = MessageProtocol<RuntimeAddr, Batch<u8, u32>>;
    type AffineBatcher = Batcher<
        u8,
        u32,
        Recipient<Downstream>,
        AffineReply<BatcherOutcome<u32>>,
        VitalLifecycleSink,
    >;

    let limits = BatchLimits {
        max_items: core::num::NonZeroUsize::new(2).unwrap_or_else(|| panic!("2 items")),
        max_pending: core::num::NonZeroUsize::MIN,
        max_partitions: core::num::NonZeroUsize::new(2).unwrap_or_else(|| panic!("2 partitions")),
        linger: None,
    };

    let mut batcher: behavior_actors::Active<AffineBatcher> =
        Batcher::new(limits, Recipient::global(RuntimeAddr(70)))
            .publish_lifecycle(VitalLifecycleSink(91))
            .initialize()
            .unwrap_or_else(|never| match never {})
            .behavior;

    // 1. First item flushes immediately; affine `!Clone` reply settles once with ticket 501.
    let first_add = batcher
        .receive(
            RuntimeAddr(1),
            BatcherMessage::Add {
                partition: 3,
                item: 10,
                reply_to: AffineReply::issue(501),
            },
        )
        .unwrap_or_else(|never| match never {});
    let first_outcomes = first_add.sends.outcomes.into_requests();
    assert_eq!(
        first_outcomes,
        vec![RecordedReply {
            ticket: 501,
            outcome: BatcherOutcome::Accepted,
        }]
    );
    let first_batch = first_add
        .sends
        .batches
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("first batch emitted"))
        .message;
    assert_eq!(first_batch.partition, 3);
    assert_eq!(first_batch.items, vec![10]);
    assert_eq!(first_batch.cause, FlushCause::Idle);

    // 2. Second item queues behind in-flight batch; third item rejects with PartitionFull via AffineReply.
    let second_add = batcher
        .receive(
            RuntimeAddr(1),
            BatcherMessage::Add {
                partition: 3,
                item: 20,
                reply_to: AffineReply::issue(502),
            },
        )
        .unwrap_or_else(|never| match never {});
    let second_outcomes = second_add.sends.outcomes.into_requests();
    assert_eq!(
        second_outcomes,
        vec![RecordedReply {
            ticket: 502,
            outcome: BatcherOutcome::Accepted,
        }]
    );
    assert!(second_add.sends.batches.is_empty());

    let third_add = batcher
        .receive(
            RuntimeAddr(1),
            BatcherMessage::Add {
                partition: 3,
                item: 30,
                reply_to: AffineReply::issue(503),
            },
        )
        .unwrap_or_else(|never| match never {});
    let third_outcomes = third_add.sends.outcomes.into_requests();
    assert_eq!(
        third_outcomes,
        vec![RecordedReply {
            ticket: 503,
            outcome: BatcherOutcome::Rejected {
                item: 30,
                reason: BatcherRejection::PartitionFull,
            },
        }]
    );

    // 3. Token-only `Done { token }` correlates partition 3 internally and flushes [20]!
    let completed = batcher
        .receive(
            RuntimeAddr(70),
            BatcherMessage::Done {
                token: first_batch.token,
            },
        )
        .unwrap_or_else(|never| match never {});
    assert!(completed.sends.lifecycle.is_empty());
    let second_batch = completed
        .sends
        .batches
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("waiting batch flushed"))
        .message;
    assert_eq!(second_batch.partition, 3);
    assert_eq!(second_batch.items, vec![20]);
    assert_eq!(second_batch.cause, FlushCause::Completed);

    // 4. Replaying `Done { token: first_batch.token }` emits `StaleDone` without releasing `second_batch`!
    let replayed = batcher
        .receive(
            RuntimeAddr(70),
            BatcherMessage::Done {
                token: first_batch.token,
            },
        )
        .unwrap_or_else(|never| match never {});
    assert!(replayed.sends.batches.is_empty());
    let replayed_lifecycle = replayed.sends.lifecycle.into_requests();
    assert_eq!(
        replayed_lifecycle,
        vec![RecordedLifecycle {
            channel: 91,
            notice: BatcherLifecycle::StaleDone {
                token: first_batch.token,
            },
        }]
    );
    assert_eq!(batcher.definition().partitions(), 1);

    let finished = batcher
        .receive(
            RuntimeAddr(70),
            BatcherMessage::Done {
                token: second_batch.token,
            },
        )
        .unwrap_or_else(|never| match never {});
    assert!(finished.sends.batches.is_empty());
    assert!(finished.sends.lifecycle.is_empty());
    assert_eq!(batcher.definition().partitions(), 0);

    // 5. `DiscardOutcome` also works as a zero-cost `ReplySink` for `Batcher`!
    assert_eq!(
        <DiscardOutcome as ReplySink<BatcherOutcome<u32>>>::retain_for_retry(&DiscardOutcome),
        None
    );
    let mut silent_batcher = Batcher::<u8, u32, Recipient<Downstream>, DiscardOutcome>::new(
        limits,
        Recipient::global(RuntimeAddr(71)),
    )
    .initialize()
    .unwrap_or_else(|never| match never {})
    .behavior;
    let silent_add = silent_batcher
        .receive(
            RuntimeAddr(1),
            BatcherMessage::Add {
                partition: 1,
                item: 99,
                reply_to: DiscardOutcome,
            },
        )
        .unwrap_or_else(|never| match never {});
    let behavior::NoSends = silent_add.sends.outcomes;
    assert_eq!(silent_add.sends.batches.len(), 1);
}

#[test]
fn circuit_breakers_accept_custom_customer_sink_and_zero_cost_discard_outcome() {
    trait Same<T> {}
    impl<T> Same<T> for T {}
    fn exact<Actual: Same<Expected>, Expected>() {}

    type CustomBreaker = CircuitBreaker<RuntimeAddr, RecordedBreakerSink>;
    type SilentBreaker = CircuitBreaker<RuntimeAddr, DiscardOutcome>;
    type CustomPartitioned = PartitionedCircuitBreaker<u16, RuntimeAddr, RecordedBreakerSink>;
    type SilentPartitioned = PartitionedCircuitBreaker<u16, RuntimeAddr, DiscardOutcome>;

    exact::<
        <<CustomBreaker as Behavior>::Sends as LogicalDeliveryProtocols>::Protocols,
        NoBirthProtocols,
    >();
    exact::<
        <<SilentBreaker as Behavior>::Sends as LogicalDeliveryProtocols>::Protocols,
        NoBirthProtocols,
    >();
    exact::<
        <<CustomPartitioned as Behavior>::Sends as LogicalDeliveryProtocols>::Protocols,
        NoBirthProtocols,
    >();
    exact::<
        <<SilentPartitioned as Behavior>::Sends as LogicalDeliveryProtocols>::Protocols,
        NoBirthProtocols,
    >();

    // 1. Single-circuit `CircuitBreaker` with custom `RecordedBreakerSink`
    let mut breaker = CustomBreaker::new(
        core::num::NonZeroU32::MIN,
        Duration::from_secs(2),
        TimerId(10),
    )
    .unwrap_or_else(|error| panic!("valid breaker: {error}"))
    .initialize()
    .unwrap_or_else(|error| panic!("breaker init: {error}"))
    .behavior;

    let admitted = breaker
        .receive(
            RuntimeAddr(1),
            BreakerMessage::Admit {
                reply_to: RecordedBreakerSink(601),
            },
        )
        .unwrap_or_else(|error| panic!("admit: {error}"));
    let admitted_replies = admitted.sends.replies.into_requests();
    assert_eq!(
        admitted_replies,
        vec![RecordedBreakerOutcome {
            call: 601,
            outcome: BreakerOutcome::Admitted {
                attempt: BreakerAttempt(0),
            },
        }]
    );

    let busy = breaker
        .receive(
            RuntimeAddr(1),
            BreakerMessage::Admit {
                reply_to: RecordedBreakerSink(602),
            },
        )
        .unwrap_or_else(|error| panic!("busy reject: {error}"));
    let busy_replies = busy.sends.replies.into_requests();
    assert_eq!(
        busy_replies,
        vec![RecordedBreakerOutcome {
            call: 602,
            outcome: BreakerOutcome::Rejected(BreakerRejection::Busy),
        }]
    );

    let failed = breaker
        .receive(
            RuntimeAddr(1),
            BreakerMessage::Failed {
                attempt: BreakerAttempt(0),
            },
        )
        .unwrap_or_else(|error| panic!("failed: {error}"));
    let reset = failed.sends.schedules.as_slice()[0];
    let failed_replies = failed.sends.replies.into_requests();
    assert_eq!(
        failed_replies,
        vec![RecordedBreakerOutcome {
            call: 601,
            outcome: BreakerOutcome::Opened {
                attempt: BreakerAttempt(0),
                generation: reset.generation,
            },
        }]
    );

    // 2. `PartitionedCircuitBreaker` with custom `RecordedBreakerSink` AND `DiscardOutcome`!
    let mut partitioned = CustomPartitioned::new(
        core::num::NonZeroU32::MIN,
        Duration::from_secs(2),
        core::num::NonZeroUsize::new(2).unwrap_or_else(|| panic!("2 partitions")),
        TimerId(20),
    )
    .unwrap_or_else(|error| panic!("valid partitioned: {error}"))
    .initialize()
    .unwrap_or_else(|error| panic!("partitioned init: {error}"))
    .behavior;

    let part_admit = partitioned
        .receive(
            RuntimeAddr(1),
            PartitionedBreakerMessage::Admit {
                partition: 7,
                reply_to: RecordedBreakerSink(701),
            },
        )
        .unwrap_or_else(|error| panic!("part admit: {error}"));
    let part_admit_replies = part_admit.sends.replies.into_requests();
    assert_eq!(
        part_admit_replies,
        vec![RecordedBreakerOutcome {
            call: 701,
            outcome: BreakerOutcome::Admitted {
                attempt: BreakerAttempt(0),
            },
        }]
    );
    let part_ok = partitioned
        .receive(
            RuntimeAddr(1),
            PartitionedBreakerMessage::Succeeded {
                attempt: BreakerAttempt(0),
            },
        )
        .unwrap_or_else(|error| panic!("part succeed: {error}"));
    let part_ok_replies = part_ok.sends.replies.into_requests();
    assert_eq!(
        part_ok_replies,
        vec![RecordedBreakerOutcome {
            call: 701,
            outcome: BreakerOutcome::Succeeded {
                attempt: BreakerAttempt(0),
            },
        }]
    );

    let mut silent_partitioned = SilentPartitioned::new(
        core::num::NonZeroU32::MIN,
        Duration::from_secs(2),
        core::num::NonZeroUsize::MIN,
        TimerId(30),
    )
    .unwrap_or_else(|error| panic!("silent partitioned: {error}"))
    .initialize()
    .unwrap_or_else(|error| panic!("silent init: {error}"))
    .behavior;
    let silent_admit = silent_partitioned
        .receive(
            RuntimeAddr(1),
            PartitionedBreakerMessage::Admit {
                partition: 1,
                reply_to: DiscardOutcome::default(),
            },
        )
        .unwrap_or_else(|error| panic!("silent admit: {error}"));
    let behavior::NoSends = silent_admit.sends.replies;
    let lease = silent_admit.sends.attempt_leases.as_slice()[0];
    let silent_expired = silent_partitioned
        .on_path(TimerElapsed::new(lease.id, lease.generation))
        .unwrap_or_else(|error| panic!("silent lease expire: {error}"));
    let behavior::NoSends = silent_expired.sends.replies;
    assert_eq!(silent_expired.sends.schedules.len(), 1);
}
