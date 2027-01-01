//! Cycle B Red-Team Adversarial Verification Suite for `bombay-behavior-actors` v0.37.0.
//!
//! Contains:
//! 1. Crisp, deterministic `red_witness_*` defect-inversion tests covering
//!    `[TRAP-F2-6]`, `[TRAP-F2-7]`, `[TRAP-F2-8]`, `[TRAP-F2-13]`, `[TRAP-F2-14]`,
//!    `[TRAP-F2-15]`, `[TRAP-F2-16]`, `[TRAP-F2-17]`, `[TRAP-F2-19]`, `[TRAP-F2-20]`,
//!    `[TRAP-F2-21]`, `[TRAP-F2-22]`, `[TRAP-F2-24]`, `[TRAP-F2-25]`, and `[TRAP-F2-26]`.
//! 2. Zero-shared-code `BTreeMap`/`VecDeque` `proptest` (`cases >= 256`) reference
//!    oracles over `FixedSupervisor`, `KeyedPool` (`FairQueue` + `EvictIdleLru`),
//!    `Batcher`, and `PubSub`.

use core::convert::Infallible;
use core::future::{Future, ready};
use core::marker::PhantomData;
use core::num::{NonZeroU32, NonZeroUsize};
use core::ops::ControlFlow;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use behavior::{
    ActionItem, ActionItemResult, Actions, ActiveTurn, Address, Behavior, BehaviorActed,
    BehaviorBase, Births, ChildChoice, ChildCreationOutcome, ChildHead, ChildInputReason,
    ChildNamespaceExhausted, ChildOccurrence, ChildReport, ChildRole, ChildTail, Children,
    ClassifySettlement, CommittedChild, CreateChild, CreationId, CreationKind, CreationRejection,
    CreationSequence, CreationSettlement, Creations, CreationsSettled, DeclaredChildOccurrence,
    EndpointAddress, EstablishedActor, EstablishedRecipient, EventIngress, Here, Ingress,
    InitializationTurn, InjectEvent, Inside, InterpretItem, InterpretSends, Interpretation,
    InterpretationProgress, InterpreterRequests, ItemSettlement, MailAddr, MessageProtocol, Never,
    NoBirths, NoSends, OfferOutcome, OfferRejection, Offers, OffersSettled, Protocol, Recipient,
    ReplyRoute, ReportToParent, RoutedCreation, SettledItem, SettlementStatus, Step, Stopped, User,
    UserEvent,
};
use behavior_actors::composition::replies::MixedReplies;
use behavior_actors::diagnostic::{DiagnosticAction, DiagnosticDisposition};
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::queue::{
    Config as FifoConfig, FifoCommand, FifoEvent, FifoOutcome, FifoPool, QueuedReturnReason,
    new as fifo_new,
};
use behavior_actors::pool::router::{
    BindingCapacity, BindingExpectation, BindingReply, BindingRequestId, Config as KeyedConfig,
    KeyRetentionPolicy, KeyedCommand, KeyedEvent, KeyedOutcome, KeyedPool, KeyedQueuedReturnReason,
    new as keyed_new,
};
use behavior_actors::pool::{
    Admission, AssignWorker, Assignment, BacklogCapacity, Completion, CustomerDelivery,
    FailOnInterruption, PoolFailureReaction, PoolLifecycle, PoolRecovery, QueueDwell,
    RecoveryPolicy as PoolRecoveryPolicy, RetryOnInterruption, SubmissionId,
};
use behavior_actors::proxy::{
    ProxyControl, ProxyControlAdmission, ProxyInputReceipt, ProxyOperation, ProxyOutcome,
    ProxyPhase, StableProxy,
};
use behavior_actors::supervisor::directory::{
    CancellationOutcome, CancellationReceipt, Config as DynamicConfig, DynamicCommand,
    DynamicDiagnostic, DynamicLifecycle, DynamicStatus, DynamicSupervisor, DynamicSupervisorEvent,
    EntryCapacity, EntryRetirement, InterruptedWorker, QueryReply, UnexpectedExit, WorkerChange,
    WorkerChangeInterruption, new as dynamic_new,
};
use behavior_actors::supervisor::roster::{
    CapabilityResult, Config as RosterConfig, EstablishedRoster, FailureReaction, FixedCommand,
    FixedDiagnostic, FixedLifecycle, FixedLifecycleEvent, FixedSnapshot, FixedSupervisor,
    FixedSupervisorEvent, MemberStatus, Recovery, RecoveryPolicy as RosterRecoveryPolicy,
    Strategy as RosterStrategy, UnavailablePhase, new as roster_new,
};
use behavior_actors::worker::{
    ImmediateStartup, OrderedRoles, PrepareWorkers, RestartLimit, RestartRelease, StartWorker,
    StartupLimit, StartupPlan, WorkerInitializationOutcome, WorkerPreparation, WorkerSource,
    WorkerSubmission,
};
use behavior_actors::{
    Activate, Active, Barrier, BarrierError, BarrierGeneration, BarrierMembership, BarrierMessage,
    BarrierReleased, Batch, BatchLimits, BatchToken, Batcher, BatcherEvent, BatcherLifecycle,
    BatcherMessage, BatcherOutcome, BatcherRejection, BreakerAttempt, BreakerCompletion,
    BreakerConfigError, BreakerError, BreakerMessage, BreakerOutcome, BreakerPhase,
    ChildShutdownRejected, ChildShutdownRejection, ChildStopped, CircuitBreaker, ClosedPhase,
    Crash, CreationResolved, EstablishedObservation, EstablishedShutdownResolved, Exit, FlushCause,
    InstallShutdownPlan, Machine, Move, ObservationAuthority, ObservationRelationship,
    ObserveCreation, OfferedPublication, PeerStopped, ProbePhase, PubSub, PubSubEvent,
    PubSubLifecycle, PubSubLimit, PubSubLimits, PubSubMessage, PubSubOutcome, Publication,
    RateLimiter, RateLimiterMessage, RateLimiterOutcome, RatePolicy, Registry, RegistryError,
    RegistryMessage, RegistryResult, ReplyDelivery, ReportShutdownPlan, ScheduleAfter,
    ShutdownChild, ShutdownCoordinatorError, ShutdownRequested, SlowSubscriber, StopOnShutdown,
    TimerElapsed, TimerGeneration, TimerId, TimerScheduled, Topic, TopicError, TopicMessage,
    Workflow, WorkflowDefinition, WorkflowMessage, WorkflowOutcome, WorkflowRejection,
    shutdown_after_children,
};
use proptest::prelude::*;
use proptest::test_runner::Config as ProptestConfig;

fn cycle_b_proptest_config() -> ProptestConfig {
    ProptestConfig {
        failure_persistence: None,
        ..ProptestConfig::with_cases(256)
    }
}

// ============================================================================
// Shared Clean-Room Address, Endpoint, Proxy Control, and Worker Fixtures
// ============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct SimAddr(u64);

impl Address for SimAddr {
    type Nonce = u64;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct SimEndpoint {
    addr: SimAddr,
    epoch: u64,
}

#[derive(Debug, PartialEq, Eq)]
struct SimControlSlot<B> {
    endpoint: SimEndpoint,
    marker: PhantomData<fn() -> B>,
}

impl<B> Clone for SimControlSlot<B> {
    fn clone(&self) -> Self {
        Self {
            endpoint: self.endpoint,
            marker: PhantomData,
        }
    }
}

impl<B> SimControlSlot<B> {
    const fn new(endpoint: SimEndpoint) -> Self {
        Self {
            endpoint,
            marker: PhantomData,
        }
    }
}

impl EndpointAddress for SimAddr {
    type Established<P>
        = SimEndpoint
    where
        P: Protocol<Addr = Self>;

    type Installed<B>
        = SimControlSlot<B>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(installed: &Self::Installed<B>) -> SimEndpoint
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>,
    {
        installed.endpoint
    }

    fn address<P>(endpoint: &SimEndpoint) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        endpoint.addr
    }
}

/// Non-`Clone` owned payload proving zero-copy custody and conservation.
#[derive(Debug, PartialEq, Eq)]
struct AffinePayload {
    tag: u64,
    note: String,
}

impl AffinePayload {
    fn new(tag: u64, note: &str) -> Self {
        Self {
            tag,
            note: note.to_owned(),
        }
    }
}

fn logical_to<M>(id: u64) -> Recipient<MessageProtocol<SimAddr, M>> {
    Recipient::global(SimAddr(id))
}

fn exact_to<M>(id: u64, epoch: u64) -> EstablishedRecipient<MessageProtocol<SimAddr, M>> {
    EstablishedRecipient::issued(SimEndpoint {
        addr: SimAddr(id),
        epoch,
    })
}

struct ProxyControlHost<Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    SimAddr: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
    Worker::Protocol: Protocol<Addr = SimAddr>,
{
    proxy: Option<EstablishedActor<StableProxy<Worker, Plan>>>,
    admitted: Option<(CreationId, ProxyControl<Worker, Plan>)>,
}

impl<Worker, Plan> ProxyControlAdmission<Worker, Plan> for ProxyControlHost<Worker, Plan>
where
    Worker: Behavior<Protocol: Protocol<Addr = SimAddr>>,
    Plan: StartupPlan,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    fn admit_proxy_control(
        &mut self,
        creation: CreationId,
        control: ProxyControl<Worker, Plan>,
    ) -> ItemSettlement<
        ProxyControl<Worker, Plan>,
        EstablishedActor<StableProxy<Worker, Plan>>,
        ChildInputReason,
        Never,
    > {
        let Some(proxy) = self.proxy.take() else {
            return ItemSettlement::Rejected {
                item: control,
                reason: ChildInputReason::ClosedControlLane,
            };
        };
        self.admitted = Some((creation, control));
        ItemSettlement::Accepted(proxy)
    }
}

fn settle_proxy_control<Worker, Plan>(
    operation: ProxyOperation<Here, Worker, Plan>,
    proxy: EstablishedActor<StableProxy<Worker, Plan>>,
) -> (
    CreationId,
    ProxyControl<Worker, Plan>,
    ProxyInputReceipt<Worker, Plan>,
)
where
    Worker: Behavior<Protocol: Protocol<Addr = SimAddr>>,
    Plan: StartupPlan,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    let mut host = ProxyControlHost {
        proxy: Some(proxy),
        admitted: None,
    };
    let mut progress = Some(InterpretationProgress::Original(operation));
    ProxyOperation::settle(&mut progress, &mut host);
    let Some(InterpretationProgress::Completed(completed)) = progress else {
        panic!("proxy control settlement must complete");
    };
    let ItemSettlement::Accepted(receipt) = completed.into_settlement() else {
        panic!("proxy control settlement must accept");
    };
    let (creation, control) = host
        .admitted
        .take()
        .expect("admitted control must be captured");
    (creation, control, receipt)
}

// ============================================================================
// FixedSupervisor & DynamicSupervisor Shared Domain Fixtures
// ============================================================================

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum StageRole {
    Alpha,
    Beta,
    Gamma,
}

#[derive(Debug, Eq, PartialEq)]
struct StageWorker(u32);

impl Protocol for StageWorker {
    type Addr = SimAddr;
    type Msg = Never;
}

impl BehaviorBase for StageWorker {
    type Base = Self;
    fn base(&self) -> &Self::Base {
        self
    }
}

impl Behavior for StageWorker {
    type Protocol = Self;
    type Event = User<SimAddr, Never>;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {}
    }
}

struct StageWorkshop;

impl WorkerSource<StageRole, StageWorker, ImmediateStartup> for StageWorkshop {
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

type StageRosterContext = EstablishedRoster<StageRole, StageWorker>;
type StagePreparationRequest =
    PrepareWorkers<StageWorkshop, StageRole, StageWorker, ImmediateStartup, StageRosterContext>;
type StageDiagnosticProto = MessageProtocol<
    SimAddr,
    FixedDiagnostic<
        StageRole,
        StageWorker,
        ImmediateStartup,
        StageWorkshop,
        MixedReplies,
        MixedReplies,
    >,
>;
type StageLifecycleProto =
    MessageProtocol<SimAddr, FixedLifecycle<StageRole, StageWorker, ImmediateStartup>>;

type TestFixedSupervisor = FixedSupervisor<
    StageRole,
    StageWorker,
    ImmediateStartup,
    StageWorkshop,
    Recipient<StageDiagnosticProto>,
    Recipient<StageLifecycleProto>,
    MixedReplies,
    MixedReplies,
>;

type TestFixedEvent = FixedSupervisorEvent<
    StageRole,
    StageWorker,
    ImmediateStartup,
    ActionItemResult<StagePreparationRequest>,
    WorkerPreparation<StageWorkshop, StageRole, StageWorker, ImmediateStartup>,
    MixedReplies,
    MixedReplies,
>;

#[derive(Clone, Copy)]
enum PreparationMode {
    Immediate,
    Manual,
}

struct LiveProxyCell {
    creation_id: CreationId,
    proxy_actor: EstablishedActor<StableProxy<StageWorker, ImmediateStartup>>,
    proxy_behavior: Active<StableProxy<StageWorker, ImmediateStartup>>,
    current_worker: Option<CreationId>,
}

/// Pure deterministic interpreter for `FixedSupervisor` + real `StableProxy` children.
struct FixedClusterRig {
    supervisor: Active<TestFixedSupervisor>,
    proxies: BTreeMap<u64, LiveProxyCell>,
    pending_preparations: VecDeque<StagePreparationRequest>,
    timers: BTreeMap<u64, (TimerId, TimerGeneration, Instant)>,
    status_snapshots: Vec<FixedSnapshot<StageWorker>>,
    capability_replies: Vec<CapabilityResult<StageRole, StageWorker>>,
    lifecycle_notices: Vec<FixedLifecycle<StageRole, StageWorker, ImmediateStartup>>,
    diagnostics: Vec<
        FixedDiagnostic<
            StageRole,
            StageWorker,
            ImmediateStartup,
            StageWorkshop,
            MixedReplies,
            MixedReplies,
        >,
    >,
    preparation_mode: PreparationMode,
    now: Instant,
    next_addr: u64,
    next_worker_label: u32,
    last_step: Step<Never, Stopped>,
}

impl FixedClusterRig {
    fn boot(
        roles: OrderedRoles<StageRole>,
        startup_limit: usize,
        recovery: Recovery<StageWorkshop>,
        failure: FailureReaction,
        preparation_mode: PreparationMode,
        now: Instant,
    ) -> Self {
        let lifecycle_to =
            logical_to::<FixedLifecycle<StageRole, StageWorker, ImmediateStartup>>(901);
        let diagnostic_to = logical_to::<
            FixedDiagnostic<
                StageRole,
                StageWorker,
                ImmediateStartup,
                StageWorkshop,
                MixedReplies,
                MixedReplies,
            >,
        >(902);
        let built = roster_new(
            |_role: &StageRole| WorkerSubmission::immediate(StageWorker(0)),
            roles,
            RosterConfig {
                startup: StartupLimit::new(startup_limit).expect("positive startup limit"),
                recovery,
                failure,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::deliver_to(diagnostic_to),
            },
        )
        .publish_lifecycle(lifecycle_to)
        .status_by_address()
        .capabilities_by_address()
        .build()
        .unwrap_or_else(|_| panic!("initial roster builds"));

        let initialized = built
            .initialize()
            .unwrap_or_else(|_| panic!("fixed supervisor initializes"));
        let mut rig = Self {
            supervisor: initialized.behavior,
            proxies: BTreeMap::new(),
            pending_preparations: VecDeque::new(),
            timers: BTreeMap::new(),
            status_snapshots: Vec::new(),
            capability_replies: Vec::new(),
            lifecycle_notices: Vec::new(),
            diagnostics: Vec::new(),
            preparation_mode,
            now,
            next_addr: 500,
            next_worker_label: 10,
            last_step: Step::Continue,
        };
        rig.settle_supervisor_actions(initialized.actions);
        rig
    }

    fn ordered_proxy_ids(&self) -> Vec<CreationId> {
        self.proxies.values().map(|cell| cell.creation_id).collect()
    }

    fn alloc_endpoint(&mut self, epoch: u64) -> SimEndpoint {
        let addr = SimAddr(self.next_addr);
        self.next_addr += 1;
        SimEndpoint { addr, epoch }
    }

    fn settle_supervisor_actions(
        &mut self,
        actions: Actions<
            SimAddr,
            Never,
            <TestFixedSupervisor as Behavior>::Sends,
            Births<StableProxy<StageWorker, ImmediateStartup>>,
        >,
    ) {
        let mut inbox: VecDeque<TestFixedEvent> = VecDeque::new();
        self.enqueue_from_supervisor(actions, &mut inbox);
        while let Some(event) = inbox.pop_front() {
            let next_actions = self
                .supervisor
                .transition(event)
                .unwrap_or_else(|_| panic!("supervisor transition must succeed"));
            self.enqueue_from_supervisor(next_actions, &mut inbox);
        }
    }

    fn enqueue_from_supervisor(
        &mut self,
        actions: Actions<
            SimAddr,
            Never,
            <TestFixedSupervisor as Behavior>::Sends,
            Births<StableProxy<StageWorker, ImmediateStartup>>,
        >,
        inbox: &mut VecDeque<TestFixedEvent>,
    ) {
        self.last_step = actions.become_;

        if !actions.creates.is_empty() {
            let mut settlements = Vec::new();
            for created in actions.creates {
                let (id, proxy_def, kind) = created.into_parts();
                let endpoint = self.alloc_endpoint(id.get());
                let proxy_actor = EstablishedActor::issued(SimControlSlot::new(endpoint));
                let proxy_init = proxy_def.initialize().expect("proxy initializes");
                self.proxies.insert(
                    id.get(),
                    LiveProxyCell {
                        creation_id: id,
                        proxy_actor: proxy_actor.clone(),
                        proxy_behavior: proxy_init.behavior,
                        current_worker: None,
                    },
                );
                let committed = CommittedChild::new(id, kind, proxy_actor);
                settlements.push(SettledItem::Attempted(ItemSettlement::Accepted(
                    ChildCreationOutcome::Established(committed),
                )));
            }
            let settled = CreationsSettled::new(CreationSettlement::Settled(
                settlements.into_iter().collect(),
            ));
            inbox.push_back(FixedSupervisorEvent::ProxyCreationsSettled(settled));
        }

        for status_delivery in actions.sends.status_replies.into_deliveries() {
            match status_delivery {
                ReplyDelivery::Logical(d) => self.status_snapshots.push(d.message),
                ReplyDelivery::Established(d) => self.status_snapshots.push(d.message),
            }
        }

        for cap_delivery in actions.sends.capability_replies.into_deliveries() {
            match cap_delivery {
                ReplyDelivery::Logical(d) => self.capability_replies.push(d.message),
                ReplyDelivery::Established(d) => self.capability_replies.push(d.message),
            }
        }

        for lc in actions.sends.lifecycle {
            self.lifecycle_notices.push(lc.message);
        }

        for diag_action in actions.sends.diagnostics.into_requests() {
            match diag_action {
                DiagnosticAction::Deliver { diagnostic, .. }
                | DiagnosticAction::Terminal { diagnostic } => {
                    self.diagnostics.push(diagnostic);
                }
            }
        }

        for schedule in actions.sends.restart_schedules.into_items() {
            let fire_at = self.now + schedule.after;
            self.timers
                .insert(schedule.id.0, (schedule.id, schedule.generation, fire_at));
            let accepted = TimerScheduled {
                id: schedule.id,
                generation: schedule.generation,
            };
            inbox.push_back(FixedSupervisorEvent::RestartScheduleSettled(
                SettledItem::Attempted(ItemSettlement::Accepted(accepted)),
            ));
        }

        for prep in actions.sends.worker_preparations.into_items() {
            match self.preparation_mode {
                PreparationMode::Manual => {
                    self.pending_preparations.push_back(prep);
                }
                PreparationMode::Immediate => {
                    let (started, starting) = prep.start();
                    inbox.push_back(FixedSupervisorEvent::WorkerPreparationStarted(
                        SettledItem::Attempted(ItemSettlement::Accepted(started)),
                    ));
                    let label = self.next_worker_label;
                    self.next_worker_label += 1;
                    let finished = match starting
                        .accept(WorkerSubmission::immediate(StageWorker(label)))
                    {
                        ControlFlow::Break(done) => done,
                        ControlFlow::Continue(mut more) => loop {
                            let next_label = self.next_worker_label;
                            self.next_worker_label += 1;
                            match more.accept(WorkerSubmission::immediate(StageWorker(next_label)))
                            {
                                ControlFlow::Break(done) => break done,
                                ControlFlow::Continue(rest) => more = rest,
                            }
                        },
                    };
                    inbox.push_back(FixedSupervisorEvent::WorkerPreparationReturned(finished));
                }
            }
        }

        for op in actions.sends.proxy_operations.into_items() {
            let target = op.creation();
            let target_key = target.get();
            if let Some(proxy_actor) = self.proxies.get(&target_key).map(|c| c.proxy_actor.clone())
            {
                let (_cid, control, receipt) = settle_proxy_control(op, proxy_actor);
                inbox.push_back(FixedSupervisorEvent::ProxyInputSettled(
                    SettledItem::Attempted(ItemSettlement::Accepted(receipt)),
                ));
                self.drive_proxy_control(target, control, inbox);
            } else {
                let mut host = ProxyControlHost::<StageWorker, ImmediateStartup> {
                    proxy: None,
                    admitted: None,
                };
                let mut progress = Some(InterpretationProgress::Original(op));
                ProxyOperation::settle(&mut progress, &mut host);
                let Some(InterpretationProgress::Completed(completed)) = progress else {
                    panic!("rejected proxy operation must complete");
                };
                inbox.push_back(FixedSupervisorEvent::ProxyInputSettled(
                    SettledItem::Attempted(completed.into_settlement()),
                ));
            }
        }
    }

    fn drive_proxy_control(
        &mut self,
        proxy_id: CreationId,
        control: ProxyControl<StageWorker, ImmediateStartup>,
        inbox: &mut VecDeque<TestFixedEvent>,
    ) {
        let key = proxy_id.get();
        let acted = {
            let cell = self.proxies.get_mut(&key).expect("live proxy exists");
            cell.proxy_behavior
                .on(control)
                .expect("proxy accepts control")
        };
        self.settle_proxy_actions(proxy_id, acted, inbox);
    }

    fn settle_proxy_actions(
        &mut self,
        proxy_id: CreationId,
        mut actions: Actions<
            SimAddr,
            Never,
            <StableProxy<StageWorker, ImmediateStartup> as Behavior>::Sends,
            Births<StopOnShutdown<StageWorker>>,
        >,
        inbox: &mut VecDeque<TestFixedEvent>,
    ) {
        let key = proxy_id.get();
        loop {
            for report in actions.sends.owner_outcomes.into_requests() {
                inbox.push_back(FixedSupervisorEvent::ProxyReported(ChildReport::from((
                    proxy_id, report, self.now,
                ))));
            }
            for diag in actions.sends.diagnostics.into_requests() {
                inbox.push_back(FixedSupervisorEvent::ProxyDiagnosed(ChildReport::from((
                    proxy_id, diag, self.now,
                ))));
            }

            if matches!(actions.become_, Step::Stop(_)) {
                self.proxies.remove(&key);
                inbox.push_back(FixedSupervisorEvent::ProxyStopped(ChildStopped::new(
                    proxy_id,
                    Ok(Exit::Normal),
                    self.now,
                )));
                return;
            }

            if !actions.creates.is_empty() {
                let mut settlements = Vec::new();
                for created in actions.creates {
                    let (worker_id, _worker_def, kind) = created.into_parts();
                    let endpoint = self.alloc_endpoint(worker_id.get());
                    let worker_actor = EstablishedActor::issued(SimControlSlot::new(endpoint));
                    if let Some(cell) = self.proxies.get_mut(&key) {
                        cell.current_worker = Some(worker_id);
                    }
                    let committed = CommittedChild::<StopOnShutdown<StageWorker>, ChildHead>::new(
                        worker_id,
                        kind,
                        worker_actor,
                    );
                    settlements.push(SettledItem::Attempted(ItemSettlement::Accepted(
                        ChildCreationOutcome::Established(committed),
                    )));
                }
                let settled = CreationsSettled::new(CreationSettlement::Settled(
                    settlements.into_iter().collect(),
                ));
                actions = self
                    .proxies
                    .get_mut(&key)
                    .expect("proxy exists")
                    .proxy_behavior
                    .on(settled)
                    .expect("proxy accepts worker creation");
                continue;
            }

            let mut init_requests = actions.sends.worker_initializations.into_requests();
            if let Some(init_req) = init_requests.pop() {
                let resolved = init_req.resolve(WorkerInitializationOutcome::ReadyForStartup);
                actions = self
                    .proxies
                    .get_mut(&key)
                    .expect("proxy exists")
                    .proxy_behavior
                    .on(resolved)
                    .expect("proxy accepts worker initialization");
                continue;
            }

            let mut start_requests = actions.sends.worker_startups.into_requests();
            if let Some(start_req) = start_requests.pop() {
                let started = start_req.started();
                let (_permit, _plan, grant) = start_req.into_parts();
                let mid = self
                    .proxies
                    .get_mut(&key)
                    .expect("proxy exists")
                    .proxy_behavior
                    .on(started)
                    .expect("proxy accepts startup started");
                for report in mid.sends.owner_outcomes.into_requests() {
                    inbox.push_back(FixedSupervisorEvent::ProxyReported(ChildReport::from((
                        proxy_id, report, self.now,
                    ))));
                }
                let ready_report = grant.resolve(Ok(()), self.now);
                actions = self
                    .proxies
                    .get_mut(&key)
                    .expect("proxy exists")
                    .proxy_behavior
                    .on(ready_report)
                    .expect("proxy accepts startup ready");
                continue;
            }

            let mut shutdown_requests = actions.sends.worker_shutdowns.into_requests();
            if let Some(shutdown_req) = shutdown_requests.pop() {
                let current_worker = self
                    .proxies
                    .get_mut(&key)
                    .and_then(|c| c.current_worker.take());
                let mut mid = self
                    .proxies
                    .get_mut(&key)
                    .expect("proxy exists")
                    .proxy_behavior
                    .on(EstablishedShutdownResolved::accepted(shutdown_req.id))
                    .expect("proxy accepts worker shutdown resolution");
                let mid_outcomes = core::mem::replace(
                    &mut mid.sends.owner_outcomes,
                    InterpreterRequests::new(Vec::new()),
                )
                .into_requests();
                for report in mid_outcomes {
                    inbox.push_back(FixedSupervisorEvent::ProxyReported(ChildReport::from((
                        proxy_id, report, self.now,
                    ))));
                }
                if let Some(worker_id) = current_worker {
                    actions = self
                        .proxies
                        .get_mut(&key)
                        .expect("proxy exists")
                        .proxy_behavior
                        .on(ChildStopped::new(worker_id, Ok(Exit::Normal), self.now))
                        .expect("proxy accepts stopped worker");
                    continue;
                }
                actions = mid;
                continue;
            }

            break;
        }
    }

    fn emit_worker_crash_from_proxy(
        &mut self,
        proxy_id: CreationId,
        stopped_at: Instant,
    ) -> ChildReport<ProxyOutcome<StageWorker, ImmediateStartup>> {
        let cell = self.proxies.get_mut(&proxy_id.get()).expect("proxy exists");
        let worker_id = cell
            .current_worker
            .take()
            .expect("proxy must own a running worker");
        let acted = cell
            .proxy_behavior
            .on(ChildStopped::new(
                worker_id,
                Err(Crash::Panicked),
                stopped_at,
            ))
            .expect("proxy records worker crash");
        let mut reports = acted.sends.owner_outcomes.into_requests();
        let report = reports
            .pop()
            .expect("proxy must emit WorkerStopped outcome");
        ChildReport::from((proxy_id, report, stopped_at))
    }

    fn query_snapshot(&mut self) -> FixedSnapshot<StageWorker> {
        let reply_to = ReplyRoute::logical(logical_to::<FixedSnapshot<StageWorker>>(910));
        let event = <TestFixedEvent as UserEvent>::user(SimAddr(1), FixedCommand::status(reply_to));
        let acted = self
            .supervisor
            .transition(event)
            .unwrap_or_else(|_| panic!("status query succeeds"));
        self.settle_supervisor_actions(acted);
        self.status_snapshots
            .pop()
            .expect("one status snapshot emitted")
    }

    fn query_capability(&mut self, role: StageRole) -> CapabilityResult<StageRole, StageWorker> {
        let reply_to =
            ReplyRoute::logical(logical_to::<CapabilityResult<StageRole, StageWorker>>(911));
        let event = <TestFixedEvent as UserEvent>::user(
            SimAddr(1),
            FixedCommand::capability(role, reply_to),
        );
        let acted = self
            .supervisor
            .transition(event)
            .unwrap_or_else(|_| panic!("capability query succeeds"));
        self.settle_supervisor_actions(acted);
        self.capability_replies
            .pop()
            .expect("one capability reply emitted")
    }

    fn fire_due_timers(&mut self, target_now: Instant) {
        self.now = target_now;
        loop {
            let due_key = self
                .timers
                .iter()
                .find(|(_, (_, _, fire_at))| *fire_at <= self.now)
                .map(|(k, _)| *k);
            let Some(key) = due_key else {
                break;
            };
            let (id, generation, _) = self.timers.remove(&key).expect("timer exists");
            let acted = self
                .supervisor
                .transition(FixedSupervisorEvent::RestartElapsed(TimerElapsed::new(
                    id, generation,
                )))
                .unwrap_or_else(|_| panic!("timer elapsed accepted"));
            self.settle_supervisor_actions(acted);
        }
    }
}

// ============================================================================
// 1. [TRAP-F2-6] HIGH — FixedSupervisor OneForOne + Permanent rejects second
//    worker stop while first worker's replacement is PreparingWorkers
// ============================================================================

#[test]
fn red_witness_trap_f2_6_fixed_one_for_one_second_stop_during_preparing_workers() {
    let roles = OrderedRoles::new(StageRole::Alpha, [StageRole::Beta]).expect("distinct roles");
    let policy = RosterRecoveryPolicy {
        strategy: RosterStrategy::OneForOne,
        limit: RestartLimit::new(5, Duration::from_secs(60)),
        delay: RestartRelease::immediate(),
    };
    let now = Instant::now();
    let mut rig = FixedClusterRig::boot(
        roles,
        2,
        Recovery::permanent(StageWorkshop, policy),
        FailureReaction::StopSupervisor,
        PreparationMode::Manual,
        now,
    );

    let proxy_ids = rig.ordered_proxy_ids();
    assert_eq!(proxy_ids.len(), 2);
    let alpha_proxy = proxy_ids[0];
    let beta_proxy = proxy_ids[1];

    // 1. Alpha crashes -> enters PreparingWorkers (holding StageWorkshop).
    let alpha_stop = rig.emit_worker_crash_from_proxy(alpha_proxy, now);
    let alpha_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(alpha_stop))
        .unwrap_or_else(|_| panic!("first worker stop begins preparation"));
    rig.settle_supervisor_actions(alpha_acted);
    assert_eq!(rig.pending_preparations.len(), 1);

    // 2. Before Alpha's WorkerPreparation returns StageWorkshop, sibling Beta crashes.
    let beta_stop = rig.emit_worker_crash_from_proxy(beta_proxy, now + Duration::from_millis(5));
    let beta_result = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(beta_stop));
    let beta_accepted = beta_result.is_ok();
    assert!(
        beta_accepted,
        "[TRAP-F2-6] sibling worker stop during PreparingWorkers was rejected with InputRejected instead of waiting for source availability"
    );
    let beta_acted = beta_result.unwrap_or_else(|_| panic!("sibling stop accepted"));
    assert_eq!(beta_acted.become_, Step::Continue);
    rig.settle_supervisor_actions(beta_acted);
    let unexpected_diag_count = rig.diagnostics.len();
    assert_eq!(
        unexpected_diag_count, 0,
        "[TRAP-F2-6] FixedSupervisor rejected sibling Beta's WorkerStopped during PreparingWorkers as FixedDiagnostic::UnexpectedInput (and left Beta's proxy empty while pretending Beta is still Online)"
    );

    // 3. Complete Alpha's preparation and any subsequent queued preparation for Beta.
    rig.preparation_mode = PreparationMode::Immediate;
    while let Some(prep) = rig.pending_preparations.pop_front() {
        let (started, starting) = prep.start();
        let started_acted = rig
            .supervisor
            .transition(FixedSupervisorEvent::WorkerPreparationStarted(
                SettledItem::Attempted(ItemSettlement::Accepted(started)),
            ))
            .unwrap_or_else(|_| panic!("preparation start accepted"));
        rig.settle_supervisor_actions(started_acted);
        let finished = match starting.accept(WorkerSubmission::immediate(StageWorker(99))) {
            ControlFlow::Break(done) => done,
            ControlFlow::Continue(_) => panic!("OneForOne prepares exactly one role"),
        };
        let returned_acted = rig
            .supervisor
            .transition(FixedSupervisorEvent::WorkerPreparationReturned(finished))
            .unwrap_or_else(|_| panic!("preparation return accepted"));
        rig.settle_supervisor_actions(returned_acted);
    }

    let snapshot = rig.query_snapshot();
    let ready_count = snapshot
        .members
        .iter()
        .filter(|status_item| matches!(status_item, MemberStatus::Ready { .. }))
        .count();
    assert_eq!(
        ready_count, 2,
        "both Alpha and Beta must recover to Ready once source returns"
    );
    let beta_has_live_worker = rig
        .proxies
        .get(&beta_proxy.get())
        .and_then(|cell| cell.current_worker)
        .is_some();
    assert!(
        beta_has_live_worker,
        "[TRAP-F2-6] Beta's StableProxy was never restarted and still has no live worker"
    );
}

// ============================================================================
// 2. [TRAP-F2-7] HIGH — FixedSupervisor OneForAll / RestForOne peer stop during
//    Preparing recovery matches no owner
// ============================================================================

#[test]
fn red_witness_trap_f2_7_fixed_one_for_all_peer_stop_during_preparing_recovery() {
    let roles = OrderedRoles::new(StageRole::Alpha, [StageRole::Beta]).expect("distinct roles");
    let policy = RosterRecoveryPolicy {
        strategy: RosterStrategy::OneForAll,
        limit: RestartLimit::new(6, Duration::from_secs(60)),
        delay: RestartRelease::immediate(),
    };
    let now = Instant::now();
    let mut rig = FixedClusterRig::boot(
        roles,
        2,
        Recovery::permanent(StageWorkshop, policy),
        FailureReaction::StopSupervisor,
        PreparationMode::Manual,
        now,
    );

    let proxy_ids = rig.ordered_proxy_ids();
    let alpha_proxy = proxy_ids[0];
    let beta_proxy = proxy_ids[1];

    // 1. Alpha crashes under OneForAll -> Beta moves into RecoveryRosterOwner::Preparing.
    let alpha_stop = rig.emit_worker_crash_from_proxy(alpha_proxy, now);
    let alpha_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(alpha_stop))
        .unwrap_or_else(|_| panic!("trigger stop begins OneForAll preparation"));
    rig.settle_supervisor_actions(alpha_acted);

    let prep = rig
        .pending_preparations
        .pop_front()
        .expect("OneForAll emits batch preparation");
    let (started, starting) = prep.start();
    let started_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationStarted(
            SettledItem::Attempted(ItemSettlement::Accepted(started)),
        ))
        .unwrap_or_else(|_| panic!("preparation start accepted"));
    rig.settle_supervisor_actions(started_acted);

    // 2. Peer Beta crashes BEFORE WorkerPreparation completes.
    let beta_stop = rig.emit_worker_crash_from_proxy(beta_proxy, now + Duration::from_millis(2));
    let beta_result = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(beta_stop));
    let beta_accepted = beta_result.is_ok();
    assert!(
        beta_accepted,
        "[TRAP-F2-7] peer stop during Preparing recovery matched no owner and returned InputRejected"
    );
    let beta_acted = beta_result.unwrap_or_else(|_| panic!("peer stop accepted during Preparing"));
    assert_eq!(beta_acted.become_, Step::Continue);
    rig.settle_supervisor_actions(beta_acted);
    let peer_stop_diags = rig.diagnostics.len();
    assert_eq!(
        peer_stop_diags, 0,
        "[TRAP-F2-7] OneForAll peer stop during Preparing recovery matched no owner (stop.rs:187, recovery/mod.rs:2854) and emitted FixedDiagnostic::UnexpectedInput"
    );

    // 3. Complete batch preparation for Alpha and Beta -> both must recover cleanly to Ready.
    let ControlFlow::Continue(after_first) =
        starting.accept(WorkerSubmission::immediate(StageWorker(101)))
    else {
        panic!("OneForAll prepares two roles");
    };
    let ControlFlow::Break(finished) =
        after_first.accept(WorkerSubmission::immediate(StageWorker(102)))
    else {
        panic!("second role completes preparation");
    };
    let returned_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationReturned(finished))
        .unwrap_or_else(|_| panic!("preparation return accepted"));
    rig.settle_supervisor_actions(returned_acted);

    let snapshot = rig.query_snapshot();
    let ready_count = snapshot
        .members
        .iter()
        .filter(|status_item| matches!(status_item, MemberStatus::Ready { .. }))
        .count();
    assert_eq!(
        ready_count, 2,
        "both OneForAll members must recover to Ready"
    );
}

// ============================================================================
// 3. [TRAP-F2-8] Shared catalogue actors (Registry, Topic, Barrier) returning
//    Err(Behavior::Error) on ordinary caller rejections (killing shared actor!)
// ============================================================================

#[test]
fn red_witness_trap_f2_8_shared_catalogue_actors_do_not_fail_behavior_on_caller_rejection() {
    // A. Registry: duplicate Bind by a second caller must not fail the Registry Behavior.
    type RegTarget = MessageProtocol<SimAddr, u32>;
    type RegReply = MessageProtocol<SimAddr, RegistryResult<u8, RegTarget>>;
    type SharedRegistry = Registry<SimAddr, u8, RegTarget, Recipient<RegReply>>;

    let mut registry = SharedRegistry::new()
        .initialize()
        .expect("registry initializes")
        .behavior;
    let first_owner = logical_to::<u32>(1);
    let second_caller = logical_to::<u32>(2);
    let bind_ok = registry
        .receive(
            SimAddr(10),
            RegistryMessage::Bind {
                key: 7,
                recipient: first_owner,
            },
        )
        .expect("initial bind succeeds");
    assert_eq!(bind_ok.become_, Step::Continue);

    let duplicate_bind_ok = registry
        .receive(
            SimAddr(11),
            RegistryMessage::Bind {
                key: 7,
                recipient: second_caller,
            },
        )
        .is_ok();

    // B. Topic: Publish when zero subscribers are present must not fail the Topic Behavior.
    type TopicSub = Recipient<MessageProtocol<SimAddr, u32>>;
    type SharedTopic = Topic<SimAddr, u32, TopicSub>;
    let mut topic = SharedTopic::new()
        .initialize()
        .expect("topic initializes")
        .behavior;
    let empty_publish_ok = topic
        .receive(SimAddr(12), TopicMessage::Publish(42))
        .is_ok();

    // C. Barrier: duplicate participant arrival must not fail the Barrier Behavior.
    type BarrierReply = Recipient<MessageProtocol<SimAddr, BarrierReleased>>;
    type SharedBarrier = Barrier<SimAddr, u8, BarrierReply>;
    let membership = BarrierMembership::new(vec![1_u8, 2_u8]).expect("valid barrier membership");
    let mut barrier = SharedBarrier::new(membership)
        .initialize()
        .expect("barrier initializes")
        .behavior;
    let first_arrival = barrier
        .receive(
            SimAddr(21),
            BarrierMessage {
                generation: BarrierGeneration(0),
                participant: 1,
                reply_to: logical_to::<BarrierReleased>(21),
            },
        )
        .expect("first arrival accepted");
    assert_eq!(first_arrival.become_, Step::Continue);

    let duplicate_arrival_ok = barrier
        .receive(
            SimAddr(21),
            BarrierMessage {
                generation: BarrierGeneration(0),
                participant: 1,
                reply_to: logical_to::<BarrierReleased>(21),
            },
        )
        .is_ok();

    assert!(
        duplicate_bind_ok && empty_publish_ok && duplicate_arrival_ok,
        "[TRAP-F2-8] shared catalogue actors returned Err(Behavior::Error) on ordinary caller rejections, forcing Driver to retire the shared actor: registry_ok={duplicate_bind_ok}, topic_ok={empty_publish_ok}, barrier_ok={duplicate_arrival_ok}"
    );
}

// ============================================================================
// 4. [TRAP-F2-13] MEDIUM — DynamicSupervisor keeps a zombie entry forever when
//    its proxy exits unexpectedly
// ============================================================================

#[test]
fn red_witness_trap_f2_13_dynamic_supervisor_unrequested_proxy_stop_retires_entry() {
    let lifecycle_to =
        logical_to::<DynamicLifecycle<&'static str, StageWorker, ImmediateStartup>>(920);
    let diagnostic_to =
        logical_to::<DynamicDiagnostic<&'static str, StageWorker, ImmediateStartup>>(921);
    let initialized =
        dynamic_new::<&'static str, StageWorker, ImmediateStartup, _, _>(DynamicConfig {
            entries: EntryCapacity::new(1).expect("capacity 1"),
            startup: StartupLimit::new(1).expect("startup 1"),
            exit: UnexpectedExit::Retire,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            lifecycle: lifecycle_to,
            diagnostics: DiagnosticDisposition::deliver_to(diagnostic_to),
        })
        .replies_by_address()
        .initialize()
        .unwrap_or_else(|_| panic!("dynamic supervisor initializes"));

    let mut supervisor = initialized.behavior;
    let now = Instant::now();

    // 1. Start key "alpha" and bring its proxy + worker to Ready.
    let start_reply = ReplyRoute::logical(logical_to(922));
    let starting = supervisor
        .receive(
            SimAddr(1),
            DynamicCommand::Start {
                key: "alpha",
                submission: WorkerSubmission::immediate(StageWorker(1)),
                reply_to: start_reply,
            },
        )
        .unwrap_or_else(|_| panic!("start command accepted"));
    let proxy_create = starting
        .creates
        .into_iter()
        .next()
        .expect("one proxy creation emitted");
    let (proxy_id, proxy_def, kind) = proxy_create.into_parts();
    let proxy_actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
        addr: SimAddr(600),
        epoch: 1,
    }));
    let mut proxy = proxy_def.initialize().expect("proxy init").behavior;
    let committed = CreationsSettled::new(CreationSettlement::Settled(
        [SettledItem::Attempted(ItemSettlement::Accepted(
            ChildCreationOutcome::Established(CommittedChild::new(
                proxy_id,
                kind,
                proxy_actor.clone(),
            )),
        ))]
        .into_iter()
        .collect(),
    ));
    let dispatched = supervisor
        .on(committed)
        .unwrap_or_else(|_| panic!("proxy birth settles"));
    let op = dispatched
        .sends
        .proxy_operations
        .into_items()
        .pop()
        .expect("start operation dispatched");
    let (_cid, control, receipt) = settle_proxy_control(op, proxy_actor);
    let _settled_input = supervisor
        .on(SettledItem::Attempted(ItemSettlement::Accepted(receipt)))
        .unwrap_or_else(|_| panic!("input receipt settles"));

    // Drive proxy to Ready and report Initial Ready outcome to DynamicSupervisor.
    let w_creating = proxy.on(control).expect("proxy creates worker");
    let w_create = w_creating.creates.into_iter().next().expect("worker birth");
    let (w_id, _w_def, w_kind) = w_create.into_parts();
    let w_actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
        addr: SimAddr(601),
        epoch: 1,
    }));
    let w_init_actions = proxy
        .on(CreationsSettled::new(CreationSettlement::Settled(
            [SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::Established(CommittedChild::<
                    StopOnShutdown<StageWorker>,
                    ChildHead,
                >::new(w_id, w_kind, w_actor)),
            ))]
            .into_iter()
            .collect(),
        )))
        .expect("worker created");
    let init_req = w_init_actions
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .expect("init request");
    let start_actions = proxy
        .on(init_req.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .expect("init resolved");
    let start_req = start_actions
        .sends
        .worker_startups
        .into_requests()
        .pop()
        .expect("startup request");
    let _started = proxy.on(start_req.started()).expect("startup started");
    let (_permit, _plan, grant) = start_req.into_parts();
    let ready_actions = proxy.on(grant.resolve(Ok(()), now)).expect("startup ready");
    let ready_report = ready_actions
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("ready report");
    let _online = supervisor
        .on(ChildReport::from((proxy_id, ready_report, now)))
        .unwrap_or_else(|_| panic!("supervisor marks alpha Ready"));

    // 2. Simulate an unrequested proxy crash/exit!
    let _proxy_crashed = supervisor
        .transition(DynamicSupervisorEvent::ProxyStopped(ChildStopped::new(
            proxy_id,
            Err(Crash::Panicked),
            now + Duration::from_millis(10),
        )))
        .unwrap_or_else(|_| panic!("supervisor accepts proxy stop"));

    // 3. Query "alpha": dead proxy must NOT remain wedged as a Ready zombie entry!
    let query_actions = supervisor
        .receive(
            SimAddr(1),
            DynamicCommand::Query {
                key: "alpha",
                reply_to: ReplyRoute::logical(logical_to(923)),
            },
        )
        .unwrap_or_else(|_| panic!("query succeeds"));
    let deliveries = query_actions.sends.query_replies.into_deliveries();
    let query_reply = match &deliveries[0] {
        ReplyDelivery::Logical(d) => &d.message,
        ReplyDelivery::Established(d) => &d.message,
    };
    let is_retired = matches!(query_reply, QueryReply::Unknown { key: "alpha" });
    assert!(
        is_retired,
        "[TRAP-F2-13] DynamicSupervisor kept dead proxy as zombie Known entry instead of retiring it"
    );
}

// ============================================================================
// 5. [TRAP-F2-14] & [TRAP-F2-15] MEDIUM — StableProxy hangs in
//    WaitingForPredecessor & loses early worker stop during ShuttingDown
// ============================================================================

fn bring_proxy_ready() -> (
    Active<StableProxy<StageWorker, ImmediateStartup>>,
    CreationId,
) {
    let now = Instant::now();
    let mut proxy = StableProxy::<StageWorker, ImmediateStartup>::immediate()
        .initialize()
        .expect("proxy initializes")
        .behavior;
    let creating = proxy
        .on(ProxyControl::start(StageWorker(1)))
        .expect("start worker 1");
    let created = creating.creates.into_iter().next().expect("worker 1 birth");
    let (w1_id, _def, kind) = created.into_parts();
    let w1_actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
        addr: SimAddr(701),
        epoch: 1,
    }));
    let init_actions = proxy
        .on(CreationsSettled::new(CreationSettlement::Settled(
            [SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::Established(CommittedChild::<
                    StopOnShutdown<StageWorker>,
                    ChildHead,
                >::new(w1_id, kind, w1_actor)),
            ))]
            .into_iter()
            .collect(),
        )))
        .expect("worker 1 birth settled");
    let init_req = init_actions
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .expect("worker 1 init req");
    let start_actions = proxy
        .on(init_req.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .expect("worker 1 initialized");
    let start_req = start_actions
        .sends
        .worker_startups
        .into_requests()
        .pop()
        .expect("worker 1 start req");
    let _started = proxy.on(start_req.started()).expect("worker 1 started");
    let (_permit, _plan, grant) = start_req.into_parts();
    let _ready = proxy
        .on(grant.resolve(Ok(()), now))
        .expect("worker 1 ready");
    assert_eq!(proxy.definition().phase(), ProxyPhase::Ready);
    (proxy, w1_id)
}

#[test]
fn red_witness_trap_f2_14_stable_proxy_predecessor_shutdown_resolved_during_shutdown_creation() {
    let now = Instant::now();
    let (mut proxy, w1_id) = bring_proxy_ready();

    // 1. Replace worker 1 with worker 2 -> requests shutdown of predecessor worker 1.
    let replacing = proxy
        .on(ProxyControl::replace(StageWorker(2)))
        .expect("begin replacement");
    let pred_shutdown = replacing
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .expect("predecessor shutdown requested");
    let pred_shutdown_id = pred_shutdown.id;

    // 2. Predecessor worker 1 exits BEFORE EstablishedShutdownResolved arrives ->
    //    proxy emits successor worker 2 creation with PredecessorShutdown::Awaiting { id }.
    let successor_creating = proxy
        .on(ChildStopped::new(w1_id, Ok(Exit::Normal), now))
        .expect("predecessor stopped before shutdown receipt");
    let successor_creates = successor_creating.creates;
    assert_eq!(successor_creates.len(), 1);

    // 3. Owner requests proxy shutdown while waiting for successor creation.
    let draining = proxy
        .on(ProxyControl::shutdown())
        .expect("owner shutdown accepted");
    assert_eq!(draining.become_, Step::Continue);

    // 4. Predecessor's EstablishedShutdownResolved arrives NOW (during WaitingForCreation).
    let pred_resolved = proxy
        .on(EstablishedShutdownResolved::accepted(pred_shutdown_id))
        .expect("predecessor shutdown resolution delivered");
    let pred_diags = pred_resolved.sends.diagnostics;
    assert!(
        pred_diags.is_empty(),
        "[TRAP-F2-14] StableProxy rejected predecessor EstablishedShutdownResolved during ShuttingDown(WaitingForCreation) as unexpected"
    );

    // 5. Successor creation settles (rejected with ChildNamespaceExhausted) ->
    //    proxy must terminate cleanly instead of hanging forever in WaitingForPredecessor!
    let final_actions = proxy
        .on(CreationsSettled::new(CreationSettlement::Rejected {
            creations: successor_creates,
            reason: ChildNamespaceExhausted,
        }))
        .expect("successor creation rejection delivered");
    assert!(
        matches!(final_actions.become_, Step::Stop(_)),
        "[TRAP-F2-14] StableProxy hung in WaitingForPredecessor instead of stopping after predecessor had already resolved"
    );
}

#[test]
fn red_witness_trap_f2_15_stable_proxy_early_worker_stop_during_shutdown_waiting_for_creation() {
    let now = Instant::now();
    let mut proxy = StableProxy::<StageWorker, ImmediateStartup>::immediate()
        .initialize()
        .expect("proxy initializes")
        .behavior;

    // 1. Begin initial worker creation.
    let creating = proxy
        .on(ProxyControl::start(StageWorker(1)))
        .expect("start worker");
    let created = creating
        .creates
        .into_iter()
        .next()
        .expect("worker creation");
    let (w1_id, _def, kind) = created.into_parts();

    // 2. Owner initiates shutdown BEFORE CreationsSettled arrives -> WaitingForCreation.
    let shutting_down = proxy
        .on(ProxyControl::shutdown())
        .expect("shutdown during creation");
    assert_eq!(shutting_down.become_, Step::Continue);

    // 3. Early ChildStopped for w1_id arrives before CreationsSettled.
    let early_stop = proxy
        .on(ChildStopped::new(w1_id, Err(Crash::Panicked), now))
        .expect("early worker stop delivered");
    let stop_diags = early_stop.sends.diagnostics;
    assert!(
        stop_diags.is_empty(),
        "[TRAP-F2-15] StableProxy discarded early worker stop during ShuttingDown(WaitingForCreation) as unexpected"
    );

    // 4. CreationsSettled commits w1_id and InitializeWorker resolves ->
    //    proxy must remember w1_id already stopped and terminate with Step::Stop!
    let w1_actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
        addr: SimAddr(702),
        epoch: 1,
    }));
    let init_actions = proxy
        .on(CreationsSettled::new(CreationSettlement::Settled(
            [SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::Established(CommittedChild::<
                    StopOnShutdown<StageWorker>,
                    ChildHead,
                >::new(w1_id, kind, w1_actor)),
            ))]
            .into_iter()
            .collect(),
        )))
        .expect("creation settled after early stop");
    let init_req = init_actions
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .expect("initialization requested");
    let final_actions = proxy
        .on(init_req.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .expect("initialization resolved");
    assert!(
        matches!(final_actions.become_, Step::Stop(_)),
        "[TRAP-F2-15] StableProxy hung waiting for ChildStopped because early stop during WaitingForCreation was lost"
    );
}

// ============================================================================
// 6. [TRAP-F2-16] MEDIUM — Fixed supervisor shutdown rejects WorkerStopped from
//    a ready member racing shutdown start
// ============================================================================

#[test]
fn red_witness_trap_f2_16_fixed_shutdown_accepts_racing_ready_worker_stop() {
    let roles = OrderedRoles::new(StageRole::Alpha, []).expect("single role");
    let policy = RosterRecoveryPolicy {
        strategy: RosterStrategy::OneForOne,
        limit: RestartLimit::new(3, Duration::from_secs(60)),
        delay: RestartRelease::immediate(),
    };
    let now = Instant::now();
    let mut rig = FixedClusterRig::boot(
        roles,
        1,
        Recovery::permanent(StageWorkshop, policy),
        FailureReaction::StopSupervisor,
        PreparationMode::Immediate,
        now,
    );

    let alpha_proxy = rig.ordered_proxy_ids()[0];

    // 1. Alpha's worker exits inside StableProxy right before proxy receives shutdown,
    //    putting ChildReport(ProxyOutcome::WorkerStopped) in flight to FixedSupervisor.
    let racing_worker_stop = rig.emit_worker_crash_from_proxy(alpha_proxy, now);

    // 2. FixedCommand::Shutdown arrives at FixedSupervisor FIRST, moving Alpha into
    //    FixedShutdownMember with FixedProxyOwnership::Ready.
    let shutdown_event = <TestFixedEvent as UserEvent>::user(SimAddr(1), FixedCommand::shutdown());
    let shutdown_started = rig
        .supervisor
        .transition(shutdown_event)
        .unwrap_or_else(|_| panic!("supervisor begins shutdown"));
    assert_eq!(shutdown_started.become_, Step::Continue);

    // 3. The in-flight ChildReport(ProxyOutcome::WorkerStopped) lands at FixedSupervisor
    //    before proxy shutdown settles.
    let report_result = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(racing_worker_stop));
    let report_accepted = report_result.is_ok();
    assert!(
        report_accepted,
        "[TRAP-F2-16] FixedSupervisor shutdown rejected racing WorkerStopped from ready member with InputRejected"
    );
    let report_actions = report_result.unwrap_or_else(|_| panic!("racing WorkerStopped accepted"));
    rig.settle_supervisor_actions(report_actions);
    let shutdown_diag_count = rig.diagnostics.len();
    assert_eq!(
        shutdown_diag_count, 0,
        "[TRAP-F2-16] FixedSupervisor shutdown rejected racing WorkerStopped from ready member at shutdown/member.rs:466 (emitting FixedDiagnostic::UnexpectedInput)"
    );
    rig.settle_supervisor_actions(shutdown_started);
    assert_eq!(rig.last_step, Step::Stop(Stopped));
}

// ============================================================================
// 7. [TRAP-F2-17] MEDIUM — Abandoned caller attempt wedges CircuitBreaker
//    permanently in ClosedPhase::Awaiting (Busy)
// ============================================================================

#[test]
fn red_witness_trap_f2_17_circuit_breaker_recovers_from_abandoned_caller_attempt() {
    type BreakerReplyProto = MessageProtocol<SimAddr, BreakerOutcome>;
    type TestBreaker = CircuitBreaker<SimAddr, Recipient<BreakerReplyProto>>;

    let timer_id = TimerId(44);
    let mut breaker = TestBreaker::new(
        NonZeroU32::new(2).expect("threshold 2"),
        Duration::from_secs(1),
        timer_id,
    )
    .expect("valid circuit breaker")
    .initialize()
    .expect("breaker initializes")
    .behavior;

    // 1. Caller A acquires admission, then crashes/disconnects without ever sending
    //    BreakerMessage::Succeeded or BreakerMessage::Failed.
    let first_admit = breaker
        .receive(
            SimAddr(10),
            BreakerMessage::Admit {
                reply_to: logical_to::<BreakerOutcome>(10),
            },
        )
        .expect("first admit succeeds");
    assert!(matches!(
        first_admit.sends.replies[0].message,
        BreakerOutcome::Admitted {
            attempt: BreakerAttempt(0)
        }
    ));

    // 2. Drain any scheduled lease/reset timers emitted by CircuitBreaker.
    let mut pending_schedules: VecDeque<ScheduleAfter> =
        first_admit.sends.attempt_leases.into_requests().into();
    for req in first_admit.sends.schedules.into_requests() {
        pending_schedules.push_back(req);
    }
    let mut guard_steps = 0_usize;
    while let Some(req) = pending_schedules.pop_front() {
        guard_steps += 1;
        if guard_steps > 8 {
            break;
        }
        let elapsed = breaker
            .on_path(TimerElapsed::new(req.id, req.generation))
            .expect("scheduled timer elapsed accepted");
        for next_lease in elapsed.sends.attempt_leases.into_requests() {
            pending_schedules.push_back(next_lease);
        }
        for next_req in elapsed.sends.schedules.into_requests() {
            pending_schedules.push_back(next_req);
        }
    }

    // 3. Caller B requests admission after timeout -> breaker must NOT be wedged in Busy forever!
    let second_admit = breaker
        .receive(
            SimAddr(20),
            BreakerMessage::Admit {
                reply_to: logical_to::<BreakerOutcome>(20),
            },
        )
        .expect("second admit transition succeeds");
    let second_outcome = second_admit.sends.replies[0].message;
    assert!(
        matches!(
            second_outcome,
            BreakerOutcome::Admitted { .. } | BreakerOutcome::ProbeAdmitted { .. }
        ),
        "[TRAP-F2-17] abandoned caller attempt permanently wedged CircuitBreaker in {second_outcome:?} with zero lease/timeout recovery"
    );
}

// ============================================================================
// 8. [TRAP-F2-19] Machine::drain replays re-deferred inputs out of FIFO order
// ============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GatePhase {
    Holding,
    Selective,
    Draining,
}

fn gate_machine_step(
    phase: GatePhase,
    trace: &mut Vec<char>,
    msg: &char,
) -> Result<Move<GatePhase>, Never> {
    match (phase, *msg) {
        (GatePhase::Holding, 'g') => Ok(Move::Goto(GatePhase::Selective)),
        (GatePhase::Holding, _) => Ok(Move::Defer),
        (GatePhase::Selective, 'a') => Ok(Move::Defer),
        (GatePhase::Selective, 'b') => {
            trace.push('b');
            Ok(Move::Goto(GatePhase::Draining))
        }
        (GatePhase::Selective, other) => {
            trace.push(other);
            Ok(Move::Stay)
        }
        (GatePhase::Draining, other) => {
            trace.push(other);
            Ok(Move::Stay)
        }
    }
}

#[test]
fn red_witness_trap_f2_19_machine_drain_preserves_arrival_order_on_nested_goto() {
    let mut machine = Machine::<SimAddr, Vec<char>, char, GatePhase, Never>::new(
        Vec::new(),
        GatePhase::Holding,
        gate_machine_step,
    )
    .initialize()
    .expect("machine initializes")
    .behavior;

    // Defer ['a', 'b', 'c'] in Holding phase.
    for item in ['a', 'b', 'c'] {
        let deferred = machine.receive(SimAddr(1), item).expect("defer succeeds");
        assert_eq!(deferred.become_, Step::Continue);
    }
    assert_eq!(machine.definition().held(), 3);

    // Trigger Goto(Selective):
    // - 'a' re-defers in Selective,
    // - 'b' records 'b' and triggers Goto(Draining),
    // - remaining held items must replay in original arrival order ['a', 'c'], NOT ['c', 'a']!
    let drained = machine
        .receive(SimAddr(1), 'g')
        .expect("goto drain succeeds");
    assert_eq!(drained.become_, Step::Continue);
    assert_eq!(
        machine.definition().state().as_slice(),
        &['b', 'a', 'c'],
        "[TRAP-F2-19] Machine::drain appended re-deferred 'a' after unread 'c', violating FIFO arrival order"
    );
}

// ============================================================================
// 9. [TRAP-F2-20] MEDIUM — Cancelling a Running Workflow fails to notify the
//    workflow's reply_to owner
// ============================================================================

#[test]
fn red_witness_trap_f2_20_workflow_cancel_notifies_running_owner() {
    type WorkflowReply = MessageProtocol<SimAddr, WorkflowOutcome<&'static str>>;
    type TestWorkflow = Workflow<SimAddr, &'static str, Recipient<WorkflowReply>>;

    let definition = WorkflowDefinition {
        steps: vec!["acquire", "commit"],
        dependencies: vec![("acquire", "commit")],
    };
    let mut workflow = TestWorkflow::new(definition)
        .expect("valid workflow graph")
        .initialize()
        .expect("workflow initializes")
        .behavior;

    let owner_addr = SimAddr(10);
    let canceller_addr = SimAddr(20);

    // Caller A starts the workflow and owns `WorkflowState::Running { reply_to: owner }`.
    let started = workflow
        .receive(
            owner_addr,
            WorkflowMessage::Start {
                reply_to: Recipient::global(owner_addr),
            },
        )
        .expect("workflow starts");
    assert_eq!(started.sends.len(), 1);
    assert_eq!(
        started.sends[0].message,
        WorkflowOutcome::Started {
            activated: vec!["acquire"]
        }
    );

    // Caller B cancels the running workflow.
    let cancelled = workflow
        .receive(
            canceller_addr,
            WorkflowMessage::Cancel {
                reply_to: Recipient::global(canceller_addr),
            },
        )
        .expect("workflow cancels");

    let notified_owner = cancelled.sends.iter().any(|delivery| {
        delivery.to.address() == owner_addr && delivery.message == WorkflowOutcome::Cancelled
    });
    let recipient_addrs: Vec<SimAddr> = cancelled.sends.iter().map(|d| d.to.address()).collect();
    assert!(
        notified_owner,
        "[TRAP-F2-20] cancelling a Running Workflow failed to deliver WorkflowOutcome::Cancelled to the workflow owner ({owner_addr:?}): notified={recipient_addrs:?}"
    );
}

// ============================================================================
// 10. [TRAP-F2-21] MEDIUM — ChildShutdownPlan ignores post-init dynamic /
//     replacement child creations
// ============================================================================

struct LeafStore;
struct LeafGateway;

impl Protocol for LeafStore {
    type Addr = MailAddr;
    type Msg = Never;
}

impl Behavior for LeafStore {
    type Protocol = Self;
    type Event = User<MailAddr, Never>;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {}
    }
}

impl Protocol for LeafGateway {
    type Addr = MailAddr;
    type Msg = Never;
}

impl Behavior for LeafGateway {
    type Protocol = Self;
    type Event = User<MailAddr, Never>;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {}
    }
}

type SupervisedStore = StopOnShutdown<LeafStore>;
type SupervisedGateway = StopOnShutdown<LeafGateway>;

struct StorePhaseRole;
struct GatewayPhaseRole;

enum DynamicChildAppMsg {
    ReplaceStore,
    SpawnEphemeralStore(CreationId),
}

struct DynamicChildApp {
    initial_store: CreationId,
    gateway: CreationId,
    replacement_store: CreationId,
}

impl DynamicChildApp {
    fn issue() -> Self {
        let mut seq = CreationSequence::new();
        let initial_store = seq.issue().expect("initial store id");
        let gateway = seq.issue().expect("gateway id");
        let replacement_store = seq.issue().expect("replacement store id");
        Self {
            initial_store,
            gateway,
            replacement_store,
        }
    }
}

impl Protocol for DynamicChildApp {
    type Addr = MailAddr;
    type Msg = DynamicChildAppMsg;
}

impl BehaviorBase for DynamicChildApp {
    type Base = Self;
    fn base(&self) -> &Self::Base {
        self
    }
}

impl ChildRole<DynamicChildApp> for StorePhaseRole {
    type Child = SupervisedStore;
    type Position = ChildTail<ChildHead>;
}

impl ChildOccurrence<DynamicChildApp> for StorePhaseRole {
    type Resolution = DeclaredChildOccurrence;
}

impl ChildRole<DynamicChildApp> for GatewayPhaseRole {
    type Child = SupervisedGateway;
    type Position = ChildHead;
}

impl ChildOccurrence<DynamicChildApp> for GatewayPhaseRole {
    type Resolution = DeclaredChildOccurrence;
}

impl Behavior for DynamicChildApp {
    type Protocol = Self;
    type Event = User<MailAddr, DynamicChildAppMsg>;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = Births<ChildChoice<SupervisedGateway, ChildChoice<SupervisedStore, Never>>>;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        let creates = Children::<MailAddr>::new()
            .child(self.initial_store, StopOnShutdown::new(LeafStore))
            .child(self.gateway, StopOnShutdown::new(LeafGateway))
            .into_creates();
        Ok(Actions::create(creates))
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {
            DynamicChildAppMsg::ReplaceStore => {
                let replacement = CreateChild::replacement(
                    self.replacement_store,
                    self.initial_store,
                    ChildChoice::Tail(ChildChoice::Head(StopOnShutdown::new(LeafStore))),
                );
                Ok(Actions::create(Creations::one(replacement)))
            }
            DynamicChildAppMsg::SpawnEphemeralStore(ephemeral_id) => {
                let birth = CreateChild::birth(
                    ephemeral_id,
                    ChildChoice::Tail(ChildChoice::Head(StopOnShutdown::new(LeafStore))),
                );
                Ok(Actions::create(Creations::one(birth)))
            }
        }
    }
}

struct ShutdownPlanRecorder<Event> {
    queued_events: Vec<Event>,
    requested_shutdowns: Vec<CreationId>,
    exited_before_shutdown: Vec<CreationId>,
    next_addr: u64,
}

impl<Event> Default for ShutdownPlanRecorder<Event> {
    fn default() -> Self {
        Self {
            queued_events: Vec::new(),
            requested_shutdowns: Vec::new(),
            exited_before_shutdown: Vec::new(),
            next_addr: u64::from(200_u16),
        }
    }
}

impl<Event, Plan, Path> InterpretItem<ReportShutdownPlan<Plan>, Event, Path>
    for ShutdownPlanRecorder<Event>
where
    Event: EventIngress<Here, InstallShutdownPlan<Plan>> + Send,
    Plan: Send,
{
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<ReportShutdownPlan<Plan>>,
        received: &'a mut Option<<ReportShutdownPlan<Plan> as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        ReportShutdownPlan<Plan>: 'a,
    {
        if received.is_some() {
            return ready(());
        }
        let Some(request) = input.take() else {
            return ready(());
        };
        self.queued_events.push(request.into_event());
        *received = Some(ItemSettlement::Accepted(()));
        ready(())
    }
}

impl<Event, P, Occurrence, Path> InterpretItem<ObserveCreation<P, Occurrence>, Event, Path>
    for ShutdownPlanRecorder<Event>
where
    Event: InjectEvent<CreationResolved<MailAddr>, Path> + Send,
    P: Protocol<Addr = MailAddr>,
{
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<ObserveCreation<P, Occurrence>>,
        received: &'a mut Option<<ObserveCreation<P, Occurrence> as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        ObserveCreation<P, Occurrence>: 'a,
    {
        if received.is_some() {
            return ready(());
        }
        let Some(request) = input.take() else {
            return ready(());
        };
        let address = MailAddr(self.next_addr);
        self.next_addr += 1;
        self.queued_events.push(
            Ingress::<_, Path>::new().event(CreationResolved::birth(request.creation, address)),
        );
        *received = Some(ItemSettlement::Accepted(()));
        ready(())
    }
}

impl<Event, Child, Occurrence, Path> InterpretItem<ShutdownChild<Child, Occurrence>, Event, Path>
    for ShutdownPlanRecorder<Event>
where
    Event:
        InjectEvent<ChildStopped<MailAddr>, Path> + InjectEvent<ChildShutdownRejected, Path> + Send,
    Child: Behavior<Protocol: Protocol<Addr = MailAddr>>,
{
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<ShutdownChild<Child, Occurrence>>,
        received: &'a mut Option<<ShutdownChild<Child, Occurrence> as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        ShutdownChild<Child, Occurrence>: 'a,
    {
        if received.is_some() {
            return ready(());
        }
        let Some(request) = input.take() else {
            return ready(());
        };
        self.requested_shutdowns.push(request.child);
        if self.exited_before_shutdown.contains(&request.child) {
            self.queued_events
                .push(Ingress::<_, Path>::new().event(ChildShutdownRejected::new(
                    request.child,
                    ChildShutdownRejection::NotEstablished,
                )));
        } else {
            self.queued_events
                .push(Ingress::<_, Path>::new().event(ChildStopped::new(
                    request.child,
                    Ok(Exit::Normal),
                    Instant::now(),
                )));
        }
        *received = Some(ItemSettlement::Accepted(()));
        ready(())
    }
}

async fn settle_recorder_sends<Sends, Event>(
    sends: Sends,
    recorder: &mut ShutdownPlanRecorder<Event>,
) where
    Event: Send,
    Sends: InterpretSends<ShutdownPlanRecorder<Event>, Event, Here>,
    Sends::Settlements: ClassifySettlement,
{
    let mut progress = Some(InterpretationProgress::Original(sends));
    <Sends as InterpretSends<ShutdownPlanRecorder<Event>, Event, Here>>::interpret(
        &mut progress,
        recorder,
    )
    .await;
    let Some(InterpretationProgress::Completed(Interpretation::Complete(settlements))) = progress
    else {
        panic!("recorder must complete send settlement");
    };
    assert_eq!(settlements.settlement_status(), SettlementStatus::Accepted);
}

#[tokio::test]
async fn red_witness_trap_f2_21_child_shutdown_plan_tracks_post_init_replacement_child() {
    let app = DynamicChildApp::issue();
    let replacement_store = app.replacement_store;
    let gateway = app.gateway;

    let initialized = shutdown_after_children(app)
        .shutdown_phase(StorePhaseRole)
        .shutdown_phase(GatewayPhaseRole)
        .finish()
        .initialize()
        .expect("shutdown plan wrapper initializes");

    let mut active = initialized.behavior;
    let mut recorder = ShutdownPlanRecorder::default();
    settle_recorder_sends(initialized.actions.sends, &mut recorder).await;

    while !recorder.queued_events.is_empty() {
        let ev = recorder.queued_events.remove(0);
        let next = active.transition(ev).expect("init creation settles");
        settle_recorder_sends(next.sends, &mut recorder).await;
    }

    // Post-init transition creates a replacement child `replacement_store`.
    let replaced = active
        .receive(MailAddr(1), DynamicChildAppMsg::ReplaceStore)
        .expect("post-init child creation succeeds");
    assert_eq!(replaced.creates.len(), 1);
    settle_recorder_sends(replaced.sends, &mut recorder).await;
    while !recorder.queued_events.is_empty() {
        let ev = recorder.queued_events.remove(0);
        let next = active
            .transition(ev)
            .expect("post-init creation observation settles");
        settle_recorder_sends(next.sends, &mut recorder).await;
    }

    // Initiate orderly shutdown: the live post-init `replacement_store` MUST be shut down!
    let draining = active
        .on(ShutdownRequested)
        .expect("shutdown requested accepted");
    settle_recorder_sends(draining.sends, &mut recorder).await;
    while !recorder.queued_events.is_empty() {
        let ev = recorder.queued_events.remove(0);
        let next = active.transition(ev).expect("child stop settles");
        settle_recorder_sends(next.sends, &mut recorder).await;
    }

    assert_eq!(
        recorder.requested_shutdowns,
        vec![replacement_store, gateway],
        "[TRAP-F2-21] ChildShutdownPlan::wrap_transition ignored post-init child creation and shut down stale init child instead"
    );
}

// ============================================================================
// 11. [TRAP-F2-22] MEDIUM — Full RateLimiter rescans entire table twice on
//     every refused novel key (plus KeyedPool StartupLimit saturating_sub check)
// ============================================================================

fn measure_rate_limiter_novel_refusals(max_partitions: usize, novel_probes: u32) -> Duration {
    type TargetProto = MessageProtocol<SimAddr, u32>;
    type ReplyProto = MessageProtocol<SimAddr, RateLimiterOutcome<u32>>;
    type BenchLimiter =
        RateLimiter<SimAddr, u32, u32, Recipient<TargetProto>, Recipient<ReplyProto>>;

    let policy = RatePolicy::new(
        NonZeroU32::new(1).expect("burst 1"),
        Duration::from_secs(60),
    )
    .expect("valid policy")
    .with_max_partitions(NonZeroUsize::new(max_partitions).expect("positive cap"));

    let mut limiter = BenchLimiter::new(policy)
        .initialize()
        .expect("limiter initializes")
        .behavior;
    let origin = Instant::now();
    let target = logical_to::<u32>(1);
    let reply = logical_to::<RateLimiterOutcome<u32>>(2);

    for key in 0..u32::try_from(max_partitions).expect("fits u32") {
        let acted = limiter
            .receive(
                SimAddr(0),
                RateLimiterMessage::Acquire {
                    partition: key,
                    at: origin,
                    value: key,
                    to: target,
                    reply_to: reply,
                },
            )
            .expect("admit active partition");
        assert_eq!(
            acted.sends.outcomes[0].message,
            RateLimiterOutcome::Admitted
        );
    }

    let base_novel = u32::try_from(max_partitions).expect("fits u32");
    let started = Instant::now();
    for offset in 0..novel_probes {
        let probe_key = base_novel + offset;
        let probe_at = origin + Duration::from_nanos(u64::from(offset) + 1);
        let acted = limiter
            .receive(
                SimAddr(0),
                RateLimiterMessage::Acquire {
                    partition: probe_key,
                    at: probe_at,
                    value: offset,
                    to: target,
                    reply_to: reply,
                },
            )
            .expect("novel refusal transition");
        assert_eq!(
            acted.sends.outcomes[0].message,
            RateLimiterOutcome::PartitionsExhausted { value: offset }
        );
    }
    started.elapsed()
}

#[test]
fn red_witness_trap_f2_22_rate_limiter_refused_novel_keys_do_not_double_rescan_full_table() {
    let novel_probes = 1_500_u32;
    let small_elapsed = measure_rate_limiter_novel_refusals(64, novel_probes);
    let full_elapsed = measure_rate_limiter_novel_refusals(32_768, novel_probes);

    // With O(1) earliest-replenishment / ordered eviction, 1,500 novel refusals before any
    // partition replenishes do zero full-table scans regardless of whether 64 or 32,768
    // partitions are tracked. Double-scanning 32,768 entries per refusal visits 98,304,000
    // HashMap slots (~300x-800x slower).
    let ceiling = small_elapsed.max(Duration::from_millis(2)) * 20;
    assert!(
        full_elapsed <= ceiling,
        "[TRAP-F2-22] RateLimiter double-rescanned all 32,768 partitions on every refused novel key: small(64)={small_elapsed:?}, full(32768)={full_elapsed:?}, ceiling={ceiling:?}"
    );
}

// ============================================================================
// 12. [TRAP-F2-24] MEDIUM — PubSub address-ABA stale stop unsubscribes newer
//     route at same address
// ============================================================================

#[test]
fn red_witness_trap_f2_24_pubsub_address_aba_stale_stop_preserves_newer_route() {
    type SubProto = MessageProtocol<SimAddr, Publication<u16, u32>>;
    type OutcomeProto = MessageProtocol<SimAddr, PubSubOutcome<u16, u32>>;
    type LifecycleProto = MessageProtocol<SimAddr, PubSubLifecycle<u16, SimAddr>>;
    type Hub = PubSub<u16, SubProto, Recipient<OutcomeProto>, Recipient<LifecycleProto>>;

    let limits = PubSubLimits::standard();
    let reply_to = logical_to::<PubSubOutcome<u16, u32>>(800);
    let lifecycle_to = logical_to::<PubSubLifecycle<u16, SimAddr>>(801);
    let mut hub: Active<Hub> = PubSub::new(limits)
        .publish_lifecycle(lifecycle_to)
        .initialize()
        .expect("pubsub initializes")
        .behavior;

    let shared_addr = SimAddr(77);

    // Path A: Logical subscriber at shared_addr subscribes then unsubscribes (racing an
    // already-in-flight PeerStopped(shared_addr)), and a newer Established subscriber
    // (epoch 2) at shared_addr subscribes before the stale PeerStopped arrives.
    let sub_logical = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Subscribe {
                topic: 1,
                subscriber: ReplyRoute::logical(Recipient::global(shared_addr)),
                reply_to,
            },
        )
        .expect("logical subscribe");
    assert_eq!(
        sub_logical.sends.outcomes[0].message,
        PubSubOutcome::Subscribed { topic: 1 }
    );

    let unsub_logical = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Unsubscribe {
                topic: 1,
                subscriber: shared_addr,
                reply_to,
            },
        )
        .expect("logical unsubscribe");
    assert_eq!(
        unsub_logical.sends.outcomes[0].message,
        PubSubOutcome::Unsubscribed { topic: 1 }
    );

    let sub_exact_v2 = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Subscribe {
                topic: 1,
                subscriber: ReplyRoute::established(exact_to(77, 2)),
                reply_to,
            },
        )
        .expect("exact epoch 2 subscribe");
    let obs_req = sub_exact_v2
        .sends
        .subscriber_observations
        .into_requests()
        .pop()
        .expect("exact observation requested");
    let auth_v2 = ObservationAuthority::issued(obs_req);
    let _started = hub
        .transition(PubSubEvent::Observation(EstablishedObservation::started(
            auth_v2,
        )))
        .expect("exact observation started");

    // Stale PeerStopped from the unwatched logical peer arrives: must NOT prune exact epoch 2!
    let _stale_peer_stop = hub
        .transition(PubSubEvent::PeerStopped(PeerStopped::new(
            shared_addr,
            Ok(Exit::Normal),
        )))
        .expect("stale peer stop accepted");

    let remaining: Vec<SimAddr> = hub.definition().subscribers(&1).collect();
    assert_eq!(
        remaining,
        vec![shared_addr],
        "[TRAP-F2-24] stale logical PeerStopped at reused address pruned live Established subscriber"
    );

    // Path B (`pub_sub.rs:808-811`): Established epoch 1 subscribes to topic 10,
    // Established epoch 2 at the same address subscribes to topic 20, then epoch 1 stops ->
    // live epoch 2 on topic 20 must NOT be pruned by epoch 1's stop!
    let mut hub2: Active<Hub> = PubSub::new(limits)
        .publish_lifecycle(lifecycle_to)
        .initialize()
        .expect("pubsub initializes")
        .behavior;
    let s_e1 = hub2
        .receive(
            SimAddr(1),
            PubSubMessage::Subscribe {
                topic: 10,
                subscriber: ReplyRoute::established(exact_to(88, 1)),
                reply_to,
            },
        )
        .expect("epoch 1 subscribe");
    let obs_e1 = s_e1
        .sends
        .subscriber_observations
        .into_requests()
        .pop()
        .expect("epoch 1 observation");
    let auth_e1 = ObservationAuthority::issued(obs_e1);
    let rel_e1 = auth_e1.relationship().clone();
    let _started_e1 = hub2
        .transition(PubSubEvent::Observation(EstablishedObservation::started(
            auth_e1,
        )))
        .expect("epoch 1 observation started");

    let s_e2 = hub2
        .receive(
            SimAddr(1),
            PubSubMessage::Subscribe {
                topic: 20,
                subscriber: ReplyRoute::established(exact_to(88, 2)),
                reply_to,
            },
        )
        .expect("epoch 2 subscribe");
    for req in s_e2.sends.subscriber_observations.into_requests() {
        let auth_e2 = ObservationAuthority::issued(req);
        let _started_e2 = hub2
            .transition(PubSubEvent::Observation(EstablishedObservation::started(
                auth_e2,
            )))
            .expect("epoch 2 observation started");
    }

    let _stopped_e1 = hub2
        .transition(PubSubEvent::Observation(EstablishedObservation::stopped(
            rel_e1,
            Ok(Exit::Normal),
            Instant::now(),
        )))
        .expect("epoch 1 observation stopped");

    let remaining_topic20: Vec<SimAddr> = hub2.definition().subscribers(&20).collect();
    assert_eq!(
        remaining_topic20,
        vec![SimAddr(88)],
        "[TRAP-F2-24] stopping epoch 1 at SimAddr(88) pruned distinct live Established epoch 2 on topic 20"
    );
}

// ============================================================================
// 13. [TRAP-F2-25] MEDIUM — Pool retry carries already-expired dwell expires_at
//     deadline and discards running job on worker crash
// ============================================================================

struct PoolSimWorker;

impl Protocol for PoolSimWorker {
    type Addr = SimAddr;
    type Msg = Assignment<u64>;
}

impl BehaviorBase for PoolSimWorker {
    type Base = Self;
    fn base(&self) -> &Self::Base {
        self
    }
}

impl Behavior for PoolSimWorker {
    type Protocol = Self;
    type Event = User<SimAddr, Assignment<u64>>;
    type Sends = InterpreterRequests<ReportToParent<Completion<u64>>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

struct PoolSimWorkshop;

impl<Role> WorkerSource<Role, PoolSimWorker, ImmediateStartup> for PoolSimWorkshop {
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

fn settle_typed_assignment(
    assign: AssignWorker<PoolSimWorker, u64>,
) -> (
    Option<(SimAddr, Assignment<u64>)>,
    ActionItemResult<AssignWorker<PoolSimWorker, u64>>,
) {
    let mut progress = Some(InterpretationProgress::Original(assign));
    <AssignWorker<PoolSimWorker, u64> as ActionItem>::prepare_interpretation(&mut progress);
    let mut delivered: Option<(SimAddr, Assignment<u64>)> = None;
    if let Some(InterpretationProgress::Interpreting(custody)) = progress.as_mut()
        && let Some((input, reply)) =
            <AssignWorker<PoolSimWorker, u64> as ActionItem>::interpretation_input(custody)
        && let Some(item) = input.take()
    {
        let addr = item.to.address();
        delivered = Some((addr, item.message));
        *reply = Some(ItemSettlement::Accepted(()));
    }
    <AssignWorker<PoolSimWorker, u64> as ActionItem>::finish_interpretation(&mut progress);
    let Some(InterpretationProgress::Completed(Interpretation::Complete(settlement))) = progress
    else {
        panic!("AssignWorker settlement must complete");
    };
    (delivered, SettledItem::Attempted(settlement))
}

#[test]
fn red_witness_trap_f2_25_fifo_pool_retry_on_interruption_not_discarded_by_initial_queue_dwell() {
    type RetryPool = FifoPool<
        StageRole,
        PoolSimWorker,
        ImmediateStartup,
        PoolSimWorkshop,
        Infallible,
        u64,
        u64,
        MixedReplies,
        RetryOnInterruption,
    >;
    type RetryEvent = FifoEvent<
        StageRole,
        PoolSimWorker,
        ImmediateStartup,
        u64,
        u64,
        ActionItemResult<
            PrepareWorkers<PoolSimWorkshop, StageRole, PoolSimWorker, ImmediateStartup>,
        >,
        WorkerPreparation<PoolSimWorkshop, StageRole, PoolSimWorker, ImmediateStartup>,
        MixedReplies,
    >;

    let origin = Instant::now();
    let roles = OrderedRoles::new(StageRole::Alpha, [StageRole::Beta]).expect("two roles");
    let recovery_policy = PoolRecoveryPolicy {
        limit: RestartLimit::new(4, Duration::from_secs(60)),
        delay: RestartRelease::immediate(),
        failure: PoolFailureReaction::StopPool,
    };
    let pool_def = fifo_new(
        |_role: &StageRole| WorkerSubmission::immediate(PoolSimWorker),
        roles,
        FifoConfig {
            startup: StartupLimit::new(2).expect("startup 2"),
            recovery: PoolRecovery::permanent(PoolSimWorkshop, recovery_policy),
            backlog: BacklogCapacity::new(4),
            dwell: Some(QueueDwell::new(Duration::from_millis(50)).expect("50ms dwell")),
            interruption: RetryOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("fifo pool builds"));

    let initialized = pool_def.initialize().expect("fifo pool initializes");
    let mut pool: Active<RetryPool> = initialized.behavior;
    let mut worker_by_addr: BTreeMap<SimAddr, CreationId> = BTreeMap::new();
    let mut assigned_jobs: Vec<(SimAddr, Assignment<u64>)> = Vec::new();
    let mut customer_outcomes: Vec<FifoOutcome<StageRole, u64, u64>> = Vec::new();
    let mut next_addr = 1_200_u64;

    let drain_fifo = |pool: &mut Active<RetryPool>,
                      worker_by_addr: &mut BTreeMap<SimAddr, CreationId>,
                      assigned_jobs: &mut Vec<(SimAddr, Assignment<u64>)>,
                      customer_outcomes: &mut Vec<FifoOutcome<StageRole, u64, u64>>,
                      next_addr: &mut u64,
                      initial_actions: Actions<
        SimAddr,
        Never,
        <RetryPool as Behavior>::Sends,
        Births<StopOnShutdown<PoolSimWorker>>,
    >,
                      stamp: Instant| {
        let mut queue: VecDeque<RetryEvent> = VecDeque::new();
        let mut current = Some(initial_actions);
        loop {
            let actions = match current.take() {
                Some(act) => act,
                None => match queue.pop_front() {
                    Some(ev) => pool.transition(ev).expect("fifo pool transition"),
                    None => break,
                },
            };
            if !actions.creates.is_empty() {
                let mut settled = Vec::new();
                for created in actions.creates {
                    let (id, _def, kind) = created.into_parts();
                    let addr = SimAddr(*next_addr);
                    *next_addr += 1;
                    worker_by_addr.insert(addr, id);
                    let actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
                        addr,
                        epoch: id.get(),
                    }));
                    settled.push(SettledItem::Attempted(ItemSettlement::Accepted(
                        ChildCreationOutcome::Established(CommittedChild::<
                            StopOnShutdown<PoolSimWorker>,
                            ChildHead,
                        >::new(
                            id, kind, actor
                        )),
                    )));
                }
                queue.push_back(FifoEvent::WorkerCreationsSettled(CreationsSettled::new(
                    CreationSettlement::Settled(settled.into_iter().collect()),
                )));
            }
            for init_req in actions.sends.worker_initializations.into_requests() {
                queue.push_back(FifoEvent::WorkerInitialization(
                    init_req.resolve(WorkerInitializationOutcome::ReadyForStartup),
                ));
            }
            for start_req in actions.sends.worker_startups.into_requests() {
                let started = start_req.started();
                let (_permit, _plan, grant) = start_req.into_parts();
                queue.push_back(FifoEvent::WorkerStartupReported(started));
                queue.push_back(FifoEvent::WorkerStartupReported(
                    grant.resolve(Ok(()), stamp),
                ));
            }
            for assign in actions.sends.worker_assignments.into_items() {
                let (captured, settled) = settle_typed_assignment(assign);
                if let Some(pair) = captured {
                    assigned_jobs.push(pair);
                }
                queue.push_back(FifoEvent::AssignmentSettled(settled));
            }
            for prep in actions.sends.worker_preparations.into_items() {
                let (started, starting) = prep.start();
                queue.push_back(FifoEvent::WorkerPreparationStarted(SettledItem::Attempted(
                    ItemSettlement::Accepted(started),
                )));
                let ControlFlow::Break(done) =
                    starting.accept(WorkerSubmission::immediate(PoolSimWorker))
                else {
                    panic!("single role preparation");
                };
                queue.push_back(FifoEvent::WorkerPreparationReturned(done));
            }
            for sched in actions.sends.restart_schedules.into_items() {
                queue.push_back(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
                    ItemSettlement::Accepted(TimerScheduled {
                        id: sched.id,
                        generation: sched.generation,
                    }),
                )));
            }
            for cust in actions.sends.customer_outcomes.into_deliveries() {
                match cust {
                    ReplyDelivery::Logical(d) => customer_outcomes.push(d.message),
                    ReplyDelivery::Established(d) => customer_outcomes.push(d.message),
                }
            }
        }
    };

    drain_fifo(
        &mut pool,
        &mut worker_by_addr,
        &mut assigned_jobs,
        &mut customer_outcomes,
        &mut next_addr,
        initialized.actions,
        origin,
    );
    assert_eq!(worker_by_addr.len(), 2);

    // 1. Submit job at `origin` -> assigned immediately (0ms queue dwell!) to Worker 1.
    let customer_route = ReplyRoute::logical(logical_to::<FifoOutcome<StageRole, u64, u64>>(950));
    let submit_cmd = FifoCommand::submit(
        SubmissionId::new(1),
        777_u64,
        customer_route,
        Admission::at(origin),
    );
    let submit_actions = pool.receive(SimAddr(1), submit_cmd).expect("job submitted");
    drain_fifo(
        &mut pool,
        &mut worker_by_addr,
        &mut assigned_jobs,
        &mut customer_outcomes,
        &mut next_addr,
        submit_actions,
        origin,
    );
    assert_eq!(assigned_jobs.len(), 1);
    let (first_worker_addr, _first_assignment) = assigned_jobs.remove(0);
    let first_worker_id = *worker_by_addr
        .get(&first_worker_addr)
        .expect("assigned worker known");

    // 2. Worker 1 runs for 100ms (past the 50ms initial queue dwell) and crashes!
    //    Idle Worker 2 is immediately available; RetryOnInterruption must retry the job
    //    on Worker 2 instead of discarding it as QueuedReturnReason::DwellExceeded!
    let crash_at = origin + Duration::from_millis(100);
    let crash_actions = pool
        .transition(FifoEvent::WorkerStopped(ChildStopped::new(
            first_worker_id,
            Err(Crash::Panicked),
            crash_at,
        )))
        .expect("worker crash accepted");
    drain_fifo(
        &mut pool,
        &mut worker_by_addr,
        &mut assigned_jobs,
        &mut customer_outcomes,
        &mut next_addr,
        crash_actions,
        crash_at,
    );

    let mut dwell_discarded_count = 0_usize;
    for outcome in customer_outcomes {
        if let Ok((_job_id, _payload, QueuedReturnReason::DwellExceeded)) =
            outcome.into_returned_queued()
        {
            dwell_discarded_count += 1;
        }
    }
    let retried_count = assigned_jobs.len();
    assert!(
        dwell_discarded_count == 0 && retried_count == 1,
        "[TRAP-F2-25] RetryOnInterruption carried stale initial queue-dwell expires_at and discarded retried job as DwellExceeded instead of assigning to idle Worker 2: dwell_discarded={dwell_discarded_count}, retried={retried_count}"
    );
}

// ============================================================================
// 14. [TRAP-F2-26] MEDIUM — Exponential backoff DurationOverflow before clamping
//     to maximum AND out-of-order per-child stopped.at ClockRegressed
// ============================================================================

#[test]
fn red_witness_trap_f2_26a_exponential_backoff_clamps_to_maximum_without_duration_overflow() {
    let roles = OrderedRoles::new(StageRole::Alpha, []).expect("single role");
    let release = RestartRelease::exponential(Duration::from_secs(1), Duration::from_secs(5))
        .expect("valid 1s..=5s exponential backoff");
    let policy = RosterRecoveryPolicy {
        strategy: RosterStrategy::OneForOne,
        limit: RestartLimit::new(3, Duration::from_secs(60)),
        delay: release,
    };
    let mut now = Instant::now();
    let mut rig = FixedClusterRig::boot(
        roles,
        1,
        Recovery::permanent(StageWorkshop, policy),
        FailureReaction::RetireMember,
        PreparationMode::Immediate,
        now,
    );

    let alpha_proxy = rig.ordered_proxy_ids()[0];

    // 66 spaced-out crashes (120s apart, always 0 active charges in the 60s window).
    // At ordinal 65 (shift 64), `1s * 2^64` overflows u64 seconds before `.min(5s)`!
    for round in 1_u32..=66 {
        now += Duration::from_secs(120);
        rig.now = now;
        let stop_report = rig.emit_worker_crash_from_proxy(alpha_proxy, now);
        let acted = rig
            .supervisor
            .transition(FixedSupervisorEvent::ProxyReported(stop_report))
            .unwrap_or_else(|_| panic!("crash report accepted"));
        rig.settle_supervisor_actions(acted);
        rig.fire_due_timers(now + Duration::from_secs(5));

        let diagnostic_count = rig.diagnostics.len();
        assert_eq!(
            diagnostic_count, 0,
            "[TRAP-F2-26a] exponential backoff failed with RecoveryDenied(DurationOverflow) on spaced-out restart #{round} instead of clamping to 5s maximum"
        );
    }

    let snapshot = rig.query_snapshot();
    assert!(matches!(snapshot.members[0], MemberStatus::Ready { .. }));
}

#[test]
fn red_witness_trap_f2_26b_fixed_supervisor_out_of_order_stop_stamps_do_not_fail_clock_regressed() {
    let roles = OrderedRoles::new(StageRole::Alpha, [StageRole::Beta]).expect("two roles");
    let policy = RosterRecoveryPolicy {
        strategy: RosterStrategy::OneForOne,
        limit: RestartLimit::new(5, Duration::from_secs(60)),
        delay: RestartRelease::immediate(),
    };
    let origin = Instant::now();
    let mut rig = FixedClusterRig::boot(
        roles,
        2,
        Recovery::permanent(StageWorkshop, policy),
        FailureReaction::RetireMember,
        PreparationMode::Immediate,
        origin,
    );

    let proxy_ids = rig.ordered_proxy_ids();
    let alpha_proxy = proxy_ids[0];
    let beta_proxy = proxy_ids[1];

    // Independent proxies stamp ChildStopped.at concurrently: Beta stopped at +10ms and
    // Alpha stopped at +20ms, but Alpha's report reaches FixedSupervisor before Beta's.
    let beta_earlier_stop =
        rig.emit_worker_crash_from_proxy(beta_proxy, origin + Duration::from_millis(10));
    let alpha_later_stop =
        rig.emit_worker_crash_from_proxy(alpha_proxy, origin + Duration::from_millis(20));

    let alpha_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(alpha_later_stop))
        .unwrap_or_else(|_| panic!("Alpha stop accepted"));
    rig.settle_supervisor_actions(alpha_acted);

    let beta_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(beta_earlier_stop))
        .unwrap_or_else(|_| panic!("Beta stop accepted"));
    rig.settle_supervisor_actions(beta_acted);

    let diagnostic_count = rig.diagnostics.len();
    assert_eq!(
        diagnostic_count, 0,
        "[TRAP-F2-26b] out-of-order per-child stopped.at triggered ClockRegressed denial"
    );
    let snapshot = rig.query_snapshot();
    let ready_count = snapshot
        .members
        .iter()
        .filter(|status_item| matches!(status_item, MemberStatus::Ready { .. }))
        .count();
    assert_eq!(ready_count, 2);
}

// ============================================================================
// 15. Deterministic Verification of KeyedPool StartupLimit (`pool/router/mod.rs:898`)
// ============================================================================

struct KeyedSimWorker;

impl Protocol for KeyedSimWorker {
    type Addr = SimAddr;
    type Msg = Assignment<AffinePayload>;
}

impl BehaviorBase for KeyedSimWorker {
    type Base = Self;
    fn base(&self) -> &Self::Base {
        self
    }
}

impl Behavior for KeyedSimWorker {
    type Protocol = Self;
    type Event = User<SimAddr, Assignment<AffinePayload>>;
    type Sends = InterpreterRequests<ReportToParent<Completion<u64>>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

struct KeyedSimWorkshop;

impl<Role> WorkerSource<Role, KeyedSimWorker, ImmediateStartup> for KeyedSimWorkshop {
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

fn select_role_mod3(key: &u16) -> usize {
    usize::from(*key) % 3
}

fn select_role_mod2(key: &u16) -> usize {
    usize::from(*key) % 2
}

#[test]
fn keyed_pool_startup_limit_never_exceeds_configured_maximum() {
    let roles = OrderedRoles::consecutive(NonZeroUsize::new(3).expect("3 roles"));
    let recovery_policy = PoolRecoveryPolicy {
        limit: RestartLimit::new(4, Duration::from_secs(60)),
        delay: RestartRelease::immediate(),
        failure: PoolFailureReaction::StopPool,
    };
    let config = KeyedConfig {
        startup: StartupLimit::new(1).expect("strict startup limit 1"),
        recovery: PoolRecovery::permanent(KeyedSimWorkshop, recovery_policy),
        backlog: BacklogCapacity::new(4),
        dwell: None,
        bindings: BindingCapacity::new(4)
            .expect("4")
            .with_retention(KeyRetentionPolicy::EvictIdleLru),
        interruption: FailOnInterruption,
        shutdown: ActorDrainPolicy::WaitForActorGraph,
        diagnostics: DiagnosticDisposition::terminate(),
    };

    let pool_def = keyed_new(
        |_role: &usize| WorkerSubmission::immediate(KeyedSimWorker),
        roles,
        select_role_mod3 as fn(&u16) -> usize,
        config,
    )
    .ok()
    .expect("keyed pool builds");

    let initialized = pool_def.initialize().expect("keyed pool initializes");
    let mut pool = initialized.behavior;

    // Settle all 3 worker creations simultaneously.
    let mut created_settlements = Vec::new();
    for (idx, created) in initialized.actions.creates.into_iter().enumerate() {
        let (id, _def, kind) = created.into_parts();
        let actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
            addr: SimAddr(1_500 + idx as u64),
            epoch: id.get(),
        }));
        created_settlements.push(SettledItem::Attempted(ItemSettlement::Accepted(
            ChildCreationOutcome::Established(CommittedChild::<
                StopOnShutdown<KeyedSimWorker>,
                ChildHead,
            >::new(id, kind, actor)),
        )));
    }
    let init_actions = pool
        .transition(KeyedEvent::WorkerCreationsSettled(CreationsSettled::new(
            CreationSettlement::Settled(created_settlements.into_iter().collect()),
        )))
        .expect("creations settle");

    // Resolve all 3 worker initializations before completing ANY startup ->
    // at most 1 StartWorker request may be authorized concurrently!
    let mut active_startups: Vec<StartWorker<KeyedSimWorker, ImmediateStartup>> = Vec::new();
    for init_req in init_actions.sends.worker_initializations.into_requests() {
        let acted = pool
            .transition(KeyedEvent::WorkerInitialization(
                init_req.resolve(WorkerInitializationOutcome::ReadyForStartup),
            ))
            .expect("initialization settles");
        active_startups.extend(acted.sends.worker_startups.into_requests());
        assert_eq!(
            active_startups.len(),
            1,
            "StartupLimit(1) must authorize exactly 1 startup at a time"
        );
    }

    // Completing each startup releases the next waiting role one by one.
    let now = Instant::now();
    let mut completed_count = 0_usize;
    while let Some(start_req) = active_startups.pop() {
        let started = start_req.started();
        let (_permit, _plan, grant) = start_req.into_parts();
        let s1 = pool
            .transition(KeyedEvent::WorkerStartupReported(started))
            .expect("startup started");
        assert!(s1.sends.worker_startups.is_empty());
        let s2 = pool
            .transition(KeyedEvent::WorkerStartupReported(
                grant.resolve(Ok(()), now),
            ))
            .expect("startup ready");
        completed_count += 1;
        active_startups.extend(s2.sends.worker_startups.into_requests());
        if completed_count < 3 {
            assert_eq!(active_startups.len(), 1);
        } else {
            assert!(active_startups.is_empty());
        }
    }
    assert_eq!(completed_count, 3);
}

// ============================================================================
// 16. Zero-Shared-Code Reference Models (`proptest`, `cases >= 256`)
// ============================================================================

#[derive(Clone, Debug)]
enum FixedOracleStep {
    CrashAndRecover { role_index: usize, advance_ms: u64 },
    QueryStatus,
    QueryCapability { role_index: usize },
}

fn fixed_oracle_strategy() -> impl Strategy<Value = (usize, Vec<FixedOracleStep>)> {
    let step = prop_oneof![
        4 => (0_usize..3, 1_u64..50).prop_map(|(role_index, advance_ms)| {
            FixedOracleStep::CrashAndRecover {
                role_index,
                advance_ms,
            }
        }),
        2 => Just(FixedOracleStep::QueryStatus),
        2 => (0_usize..3).prop_map(|role_index| FixedOracleStep::QueryCapability { role_index }),
    ];
    (1_usize..=3, prop::collection::vec(step, 15..=40))
}

#[derive(Clone, Debug)]
enum KeyedOracleStep {
    Submit { key: u16, tag: u64, advance_ms: u64 },
    CompleteRole { role: usize, advance_ms: u64 },
    CrashRole { role: usize, advance_ms: u64 },
    UnbindIfIdle { key: u16 },
    AdvanceClock { advance_ms: u64 },
}

fn keyed_oracle_strategy() -> impl Strategy<Value = Vec<KeyedOracleStep>> {
    let step = prop_oneof![
        5 => (0_u16..5, 1_u64..10_000, 0_u64..25).prop_map(|(key, tag, advance_ms)| {
            KeyedOracleStep::Submit {
                key,
                tag,
                advance_ms,
            }
        }),
        4 => (0_usize..2, 0_u64..15).prop_map(|(role, advance_ms)| {
            KeyedOracleStep::CompleteRole { role, advance_ms }
        }),
        1 => (0_usize..2, 1_u64..15).prop_map(|(role, advance_ms)| {
            KeyedOracleStep::CrashRole { role, advance_ms }
        }),
        2 => (0_u16..5).prop_map(|key| KeyedOracleStep::UnbindIfIdle { key }),
        2 => (10_u64..60).prop_map(|advance_ms| KeyedOracleStep::AdvanceClock { advance_ms }),
    ];
    prop::collection::vec(step, 25..=60)
}

fn settle_keyed_assignment(
    assign: AssignWorker<KeyedSimWorker, AffinePayload>,
) -> (
    Option<(SimAddr, Assignment<AffinePayload>)>,
    ActionItemResult<AssignWorker<KeyedSimWorker, AffinePayload>>,
) {
    let mut progress = Some(InterpretationProgress::Original(assign));
    <AssignWorker<KeyedSimWorker, AffinePayload> as ActionItem>::prepare_interpretation(
        &mut progress,
    );
    let mut captured: Option<(SimAddr, Assignment<AffinePayload>)> = None;
    if let Some(InterpretationProgress::Interpreting(custody)) = progress.as_mut()
        && let Some((input, reply)) =
            <AssignWorker<KeyedSimWorker, AffinePayload> as ActionItem>::interpretation_input(
                custody,
            )
        && let Some(item) = input.take()
    {
        let addr = item.to.address();
        captured = Some((addr, item.message));
        *reply = Some(ItemSettlement::Accepted(()));
    }
    <AssignWorker<KeyedSimWorker, AffinePayload> as ActionItem>::finish_interpretation(
        &mut progress,
    );
    let Some(InterpretationProgress::Completed(Interpretation::Complete(settlement))) = progress
    else {
        panic!("KeyedPool AssignWorker settlement must complete");
    };
    (captured, SettledItem::Attempted(settlement))
}

#[derive(Clone, Debug)]
enum BatcherOracleStep {
    Add { partition: u8, tag: u64 },
    CompleteInFlight { partition: u8 },
    FireLinger { partition: u8 },
    FireStaleTimer { raw_gen: u64 },
}

fn batcher_oracle_strategy() -> impl Strategy<Value = (usize, Vec<BatcherOracleStep>)> {
    let step = prop_oneof![
        6 => (0_u8..3, 1_u64..50_000).prop_map(|(partition, tag)| BatcherOracleStep::Add { partition, tag }),
        3 => (0_u8..3).prop_map(|partition| BatcherOracleStep::CompleteInFlight { partition }),
        2 => (0_u8..3).prop_map(|partition| BatcherOracleStep::FireLinger { partition }),
        1 => (500_u64..600).prop_map(|raw_gen| BatcherOracleStep::FireStaleTimer { raw_gen }),
    ];
    (1_usize..=4, prop::collection::vec(step, 25..=65))
}

#[derive(Clone, Copy, Debug)]
enum OfferOutcomeChoice {
    Accepted,
    Full,
    Closed,
}

#[derive(Clone, Debug)]
enum PubSubOracleStep {
    SubscribeLogical { topic: u16, peer: u64 },
    SubscribeEstablished { topic: u16, peer: u64 },
    Unsubscribe { topic: u16, peer: u64 },
    Publish { topic: u16, payload: u32 },
    SettleOldest { choices: Vec<OfferOutcomeChoice> },
}

fn pubsub_oracle_strategy() -> impl Strategy<Value = Vec<PubSubOracleStep>> {
    let choice = prop_oneof![
        4 => Just(OfferOutcomeChoice::Accepted),
        3 => Just(OfferOutcomeChoice::Full),
        1 => Just(OfferOutcomeChoice::Closed),
    ];
    let step = prop_oneof![
        3 => (0_u16..4, 1_u64..4).prop_map(|(topic, peer)| PubSubOracleStep::SubscribeLogical { topic, peer }),
        3 => (0_u16..4, 10_u64..13).prop_map(|(topic, peer)| PubSubOracleStep::SubscribeEstablished { topic, peer }),
        2 => (0_u16..4, prop_oneof![1_u64..4, 10_u64..13]).prop_map(|(topic, peer)| PubSubOracleStep::Unsubscribe { topic, peer }),
        4 => (0_u16..4, 1_u32..5_000).prop_map(|(topic, payload)| PubSubOracleStep::Publish { topic, payload }),
        4 => prop::collection::vec(choice, 1..=4).prop_map(|choices| PubSubOracleStep::SettleOldest { choices }),
    ];
    prop::collection::vec(step, 30..=70)
}

proptest! {
    #![proptest_config(cycle_b_proptest_config())]

    #[test]
    fn proptest_fixed_supervisor_reference_model(
        (startup_cap, steps) in fixed_oracle_strategy()
    ) {
        let role_list = [StageRole::Alpha, StageRole::Beta, StageRole::Gamma];
        let ordered = OrderedRoles::new(
            StageRole::Alpha,
            [StageRole::Beta, StageRole::Gamma],
        ).expect("distinct roles");
        let policy = RosterRecoveryPolicy {
            strategy: RosterStrategy::OneForOne,
            limit: RestartLimit::new(256, Duration::from_secs(3_600)),
            delay: RestartRelease::immediate(),
        };
        let mut now = Instant::now();
        let mut rig = FixedClusterRig::boot(
            ordered,
            startup_cap,
            Recovery::permanent(StageWorkshop, policy),
            FailureReaction::StopSupervisor,
            PreparationMode::Immediate,
            now,
        );

        let proxy_ids = rig.ordered_proxy_ids();
        prop_assert_eq!(proxy_ids.len(), 3);

        // Zero-shared-code reference model: tracks expected recovery count per role.
        let mut expected_restarts: BTreeMap<StageRole, u64> = BTreeMap::from([
            (StageRole::Alpha, 0),
            (StageRole::Beta, 0),
            (StageRole::Gamma, 0),
        ]);

        for step in steps {
            match step {
                FixedOracleStep::CrashAndRecover { role_index, advance_ms } => {
                    now += Duration::from_millis(advance_ms);
                    rig.now = now;
                    let role = role_list[role_index];
                    let proxy_id = proxy_ids[role_index];
                    let stop_report = rig.emit_worker_crash_from_proxy(proxy_id, now);
                    let acted = rig
                        .supervisor
                        .transition(FixedSupervisorEvent::ProxyReported(stop_report))
                        .unwrap_or_else(|_| panic!("OneForOne monotonic recovery succeeds"));
                    rig.settle_supervisor_actions(acted);
                    *expected_restarts.get_mut(&role).expect("role tracked") += 1;
                    prop_assert!(rig.diagnostics.is_empty());
                    prop_assert_eq!(rig.last_step, Step::Continue);
                }
                FixedOracleStep::QueryStatus => {
                    let snapshot = rig.query_snapshot();
                    let all_ready = snapshot
                        .members
                        .iter()
                        .all(|m| matches!(m, MemberStatus::Ready { .. }));
                    prop_assert_eq!(snapshot.members.len(), 3);
                    prop_assert!(all_ready);
                }
                FixedOracleStep::QueryCapability { role_index } => {
                    let role = role_list[role_index];
                    let cap = rig.query_capability(role);
                    let ready_matches = matches!(
                        cap,
                        CapabilityResult::Ready { role: actual, .. } if actual == role
                    );
                    prop_assert!(ready_matches);
                }
            }
        }

        let total_restarts: u64 = expected_restarts.values().sum();
        let observed_restarts = rig
            .lifecycle_notices
            .iter()
            .filter(|ev| matches!(ev.event(), FixedLifecycleEvent::Restarted { .. }))
            .count() as u64;
        prop_assert_eq!(observed_restarts, total_restarts);

        // Finally verify orderly shutdown reaches Step::Stop(Stopped).
        let shutdown_ev = <TestFixedEvent as UserEvent>::user(SimAddr(1), FixedCommand::shutdown());
        let shutdown_acted = rig
            .supervisor
            .transition(shutdown_ev)
            .unwrap_or_else(|_| panic!("shutdown accepted"));
        rig.settle_supervisor_actions(shutdown_acted);
        prop_assert_eq!(rig.last_step, Step::Stop(Stopped));
    }

    #[test]
    fn proptest_keyed_pool_fair_queue_reference_model(
        steps in keyed_oracle_strategy()
    ) {
        type ModelPool = KeyedPool<
            usize,
            KeyedSimWorker,
            ImmediateStartup,
            KeyedSimWorkshop,
            fn(&u16) -> usize,
            Infallible,
            u16,
            AffinePayload,
            u64,
            FailOnInterruption,
            Recipient<MessageProtocol<SimAddr, PoolLifecycle<usize>>>,
        >;
        type ModelEvent = KeyedEvent<
            usize,
            KeyedSimWorker,
            ImmediateStartup,
            u16,
            AffinePayload,
            u64,
            ActionItemResult<PrepareWorkers<KeyedSimWorkshop, usize, KeyedSimWorker, ImmediateStartup>>,
            WorkerPreparation<KeyedSimWorkshop, usize, KeyedSimWorker, ImmediateStartup>,
        >;

        let mut now = Instant::now();
        let roles = OrderedRoles::consecutive(NonZeroUsize::new(2).expect("2 roles"));
        let recovery_policy = PoolRecoveryPolicy {
            limit: RestartLimit::new(256, Duration::from_secs(3_600)),
            delay: RestartRelease::immediate(),
            failure: PoolFailureReaction::StopPool,
        };
        let config = KeyedConfig {
            startup: StartupLimit::new(2).expect("2"),
            recovery: PoolRecovery::permanent(KeyedSimWorkshop, recovery_policy),
            backlog: BacklogCapacity::new(3),
            dwell: Some(QueueDwell::new(Duration::from_millis(40)).expect("40ms")),
            bindings: BindingCapacity::new(3)
                .expect("3 bindings")
                .with_retention(KeyRetentionPolicy::EvictIdleLru),
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        };
        let pool_def = keyed_new(
            |_role: &usize| WorkerSubmission::immediate(KeyedSimWorker),
            roles,
            select_role_mod2 as fn(&u16) -> usize,
            config,
        )
        .ok()
        .expect("keyed pool builds")
        .publish_lifecycle(logical_to::<PoolLifecycle<usize>>(960));

        let initialized = pool_def.initialize().expect("keyed pool initializes");
        let mut pool: Active<ModelPool> = initialized.behavior;

        let mut next_addr = 2_000_u64;
        let mut worker_id_by_addr: BTreeMap<SimAddr, CreationId> = BTreeMap::new();
        let mut role_by_worker_raw: BTreeMap<u64, (CreationId, usize)> = BTreeMap::new();
        let mut active_by_role: BTreeMap<usize, (CreationId, Assignment<AffinePayload>)> = BTreeMap::new();
        let mut timers: BTreeMap<u64, (TimerId, TimerGeneration, Instant)> = BTreeMap::new();
        let mut outcomes: Vec<KeyedOutcome<u16, usize, AffinePayload, u64>> = Vec::new();
        let mut binding_replies: Vec<BindingReply<SimAddr, u16, usize>> = Vec::new();
        let mut next_role_hint = 0_usize;

        // Conservation ledger: every submitted unique tag must be accounted for exactly once!
        let mut submitted_tags: BTreeSet<u64> = BTreeSet::new();
        let mut settled_tags: BTreeSet<u64> = BTreeSet::new();

        let settle_pool = |pool: &mut Active<ModelPool>,
                           initial: Actions<SimAddr, Never, <ModelPool as Behavior>::Sends, Births<StopOnShutdown<KeyedSimWorker>>>,
                           stamp: Instant,
                           next_addr: &mut u64,
                           next_role_hint: &mut usize,
                           worker_id_by_addr: &mut BTreeMap<SimAddr, CreationId>,
                           role_by_worker_raw: &mut BTreeMap<u64, (CreationId, usize)>,
                           active_by_role: &mut BTreeMap<usize, (CreationId, Assignment<AffinePayload>)>,
                           timers: &mut BTreeMap<u64, (TimerId, TimerGeneration, Instant)>,
                           outcomes: &mut Vec<KeyedOutcome<u16, usize, AffinePayload, u64>>,
                           binding_replies: &mut Vec<BindingReply<SimAddr, u16, usize>>| {
            let mut queue: VecDeque<ModelEvent> = VecDeque::new();
            let mut pending = Some(initial);
            let mut next_prep_role: Option<usize> = None;
            loop {
                let actions = match pending.take() {
                    Some(act) => act,
                    None => match queue.pop_front() {
                        Some(ev) => pool.transition(ev).expect("keyed transition"),
                        None => break,
                    },
                };
                if !actions.creates.is_empty() {
                    let mut settled = Vec::new();
                    for created in actions.creates {
                        let (id, _def, kind) = created.into_parts();
                        let addr = SimAddr(*next_addr);
                        *next_addr += 1;
                        let assigned_role = match next_prep_role.take() {
                            Some(r) => r,
                            None => {
                                let r = *next_role_hint;
                                *next_role_hint += 1;
                                r
                            }
                        };
                        worker_id_by_addr.insert(addr, id);
                        role_by_worker_raw.insert(id.get(), (id, assigned_role));
                        let actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
                            addr,
                            epoch: id.get(),
                        }));
                        settled.push(SettledItem::Attempted(ItemSettlement::Accepted(
                            ChildCreationOutcome::Established(
                                CommittedChild::<StopOnShutdown<KeyedSimWorker>, ChildHead>::new(
                                    id, kind, actor,
                                ),
                            ),
                        )));
                    }
                    queue.push_back(KeyedEvent::WorkerCreationsSettled(CreationsSettled::new(
                        CreationSettlement::Settled(settled.into_iter().collect()),
                    )));
                }
                for init_req in actions.sends.worker_initializations.into_requests() {
                    queue.push_back(KeyedEvent::WorkerInitialization(
                        init_req.resolve(WorkerInitializationOutcome::ReadyForStartup),
                    ));
                }
                for start_req in actions.sends.worker_startups.into_requests() {
                    let started = start_req.started();
                    let (_permit, _plan, grant) = start_req.into_parts();
                    queue.push_back(KeyedEvent::WorkerStartupReported(started));
                    queue.push_back(KeyedEvent::WorkerStartupReported(grant.resolve(Ok(()), stamp)));
                }
                for assign in actions.sends.worker_assignments.into_items() {
                    let (captured, settled) = settle_keyed_assignment(assign);
                    if let Some((addr, assignment)) = captured {
                        let wid = *worker_id_by_addr.get(&addr).expect("worker addr known");
                        let (_, role) = *role_by_worker_raw.get(&wid.get()).expect("worker role known");
                        let previous = active_by_role.insert(role, (wid, assignment));
                        assert!(previous.is_none(), "single-flight role invariant violated");
                    }
                    queue.push_back(KeyedEvent::AssignmentSettled(settled));
                }
                for prep in actions.sends.worker_preparations.into_items() {
                    let (started, mut starting) = prep.start();
                    let (_, &role) = starting.source_and_role();
                    next_prep_role = Some(role);
                    queue.push_back(KeyedEvent::WorkerPreparationStarted(
                        SettledItem::Attempted(ItemSettlement::Accepted(started)),
                    ));
                    let ControlFlow::Break(done) =
                        starting.accept(WorkerSubmission::immediate(KeyedSimWorker))
                    else {
                        panic!("single role recovery");
                    };
                    queue.push_back(KeyedEvent::WorkerPreparationReturned(done));
                }
                for sched in actions.sends.restart_schedules.into_items() {
                    timers.insert(sched.id.0, (sched.id, sched.generation, stamp + sched.after));
                    queue.push_back(KeyedEvent::RestartScheduleSettled(SettledItem::Attempted(
                        ItemSettlement::Accepted(TimerScheduled {
                            id: sched.id,
                            generation: sched.generation,
                        }),
                    )));
                }
                for cust in actions.sends.customer_outcomes.into_requests() {
                    let msg = match cust {
                        CustomerDelivery::Logical { delivery }
                        | CustomerDelivery::RejectedLogical { delivery, .. } => delivery.message,
                        CustomerDelivery::Established { delivery }
                        | CustomerDelivery::RejectedEstablished { delivery, .. } => delivery.message,
                    };
                    outcomes.push(msg);
                }
                for reply in actions.sends.binding_replies.into_deliveries() {
                    match reply {
                        ReplyDelivery::Logical(d) => binding_replies.push(d.message),
                        ReplyDelivery::Established(d) => binding_replies.push(d.message),
                    }
                }
            }
        };

        settle_pool(
            &mut pool,
            initialized.actions,
            now,
            &mut next_addr,
            &mut next_role_hint,
            &mut worker_id_by_addr,
            &mut role_by_worker_raw,
            &mut active_by_role,
            &mut timers,
            &mut outcomes,
            &mut binding_replies,
        );

        let mut next_sub_id = 1_u64;
        let customer_to =
            ReplyRoute::logical(logical_to::<KeyedOutcome<u16, usize, AffinePayload, u64>>(961));
        let binding_to = ReplyRoute::logical(logical_to::<BindingReply<SimAddr, u16, usize>>(962));
        let mut expected_role_by_sub: BTreeMap<u64, usize> = BTreeMap::new();

        for (step_idx, step) in steps.into_iter().enumerate() {
            match step {
                KeyedOracleStep::Submit { key, tag, advance_ms } => {
                    now += Duration::from_millis(advance_ms);
                    let unique_tag = ((step_idx as u64) + 1) * 100_000 + (tag % 99_999);
                    submitted_tags.insert(unique_tag);
                    let raw_sub = next_sub_id;
                    next_sub_id += 1;
                    expected_role_by_sub.insert(raw_sub, select_role_mod2(&key));
                    let cmd = KeyedCommand::submit(
                        SubmissionId::new(raw_sub),
                        key,
                        AffinePayload::new(unique_tag, "job"),
                        customer_to.clone(),
                        Admission::at(now),
                    );
                    let acted = pool.receive(SimAddr(1), cmd).expect("submit transition");
                    settle_pool(
                        &mut pool,
                        acted,
                        now,
                        &mut next_addr,
                        &mut next_role_hint,
                        &mut worker_id_by_addr,
                        &mut role_by_worker_raw,
                        &mut active_by_role,
                        &mut timers,
                        &mut outcomes,
                        &mut binding_replies,
                    );
                }
                KeyedOracleStep::CompleteRole { role, advance_ms } => {
                    now += Duration::from_millis(advance_ms);
                    if let Some((wid, assignment)) = active_by_role.remove(&role) {
                        let (payload, ticket) = assignment.take_payload();
                        let tag = payload.tag;
                        let report = ticket.complete(tag);
                        let acted = pool
                            .transition(KeyedEvent::WorkerCompleted(ChildReport::new(
                                wid,
                                report.into_inner(),
                                now,
                            )))
                            .expect("completion transition");
                        settle_pool(
                            &mut pool,
                            acted,
                            now,
                            &mut next_addr,
                            &mut next_role_hint,
                            &mut worker_id_by_addr,
                            &mut role_by_worker_raw,
                            &mut active_by_role,
                            &mut timers,
                            &mut outcomes,
                            &mut binding_replies,
                        );
                    }
                }
                KeyedOracleStep::CrashRole { role, advance_ms } => {
                    now += Duration::from_millis(advance_ms);
                    let target_wid = active_by_role
                        .remove(&role)
                        .map(|(wid, assignment)| {
                            let (payload, _ticket) = assignment.take_payload();
                            let inserted = settled_tags.insert(payload.tag);
                            assert!(inserted, "duplicate payload custody on crash");
                            wid
                        })
                        .or_else(|| {
                            role_by_worker_raw
                                .values()
                                .find(|(_, r)| *r == role)
                                .map(|(wid, _)| *wid)
                        });
                    if let Some(wid) = target_wid {
                        role_by_worker_raw.remove(&wid.get());
                        let acted = pool
                            .transition(KeyedEvent::WorkerStopped(ChildStopped::new(
                                wid,
                                Err(Crash::Panicked),
                                now,
                            )))
                            .expect("worker crash transition");
                        settle_pool(
                            &mut pool,
                            acted,
                            now,
                            &mut next_addr,
                            &mut next_role_hint,
                            &mut worker_id_by_addr,
                            &mut role_by_worker_raw,
                            &mut active_by_role,
                            &mut timers,
                            &mut outcomes,
                            &mut binding_replies,
                        );
                    }
                }
                KeyedOracleStep::UnbindIfIdle { key } => {
                    let req_id = BindingRequestId::new(next_sub_id);
                    next_sub_id += 1;
                    let cmd = KeyedCommand::unbind(
                        req_id,
                        key,
                        BindingExpectation::Absent,
                        binding_to.clone(),
                    );
                    let acted = pool.receive(SimAddr(1), cmd).expect("unbind check transition");
                    settle_pool(
                        &mut pool,
                        acted,
                        now,
                        &mut next_addr,
                        &mut next_role_hint,
                        &mut worker_id_by_addr,
                        &mut role_by_worker_raw,
                        &mut active_by_role,
                        &mut timers,
                        &mut outcomes,
                        &mut binding_replies,
                    );
                    let _reply = binding_replies.pop().expect("binding reply emitted");
                }
                KeyedOracleStep::AdvanceClock { advance_ms } => {
                    now += Duration::from_millis(advance_ms);
                    loop {
                        let due = timers
                            .iter()
                            .find(|(_, (_, _, fire_at))| *fire_at <= now)
                            .map(|(k, _)| *k);
                        let Some(k) = due else {
                            break;
                        };
                        let (id, generation, _) = timers.remove(&k).expect("timer exists");
                        let acted = pool
                            .transition(KeyedEvent::RestartElapsed(TimerElapsed::new(id, generation)))
                            .expect("dwell/restart timer elapsed");
                        settle_pool(
                            &mut pool,
                            acted,
                            now,
                            &mut next_addr,
                            &mut next_role_hint,
                            &mut worker_id_by_addr,
                            &mut role_by_worker_raw,
                            &mut active_by_role,
                            &mut timers,
                            &mut outcomes,
                            &mut binding_replies,
                        );
                    }
                }
            }

            // Record every terminal outcome in our conservation ledger and check key->role affinity!
            for outcome in outcomes.drain(..) {
                match outcome {
                    KeyedOutcome::Accepted { submission, binding, .. } => {
                        if let Some(&expected_role) = expected_role_by_sub.get(&submission.get()) {
                            prop_assert_eq!(*binding.role(), expected_role);
                        }
                    }
                    KeyedOutcome::Rejected { payload, .. } => {
                        let newly_settled = settled_tags.insert(payload.tag);
                        prop_assert!(newly_settled);
                    }
                    KeyedOutcome::ReturnedQueued { payload, .. } => {
                        let newly_settled = settled_tags.insert(payload.tag);
                        prop_assert!(newly_settled);
                    }
                    KeyedOutcome::ReturnedAssigned { payload, .. } => {
                        let newly_settled = settled_tags.insert(payload.tag);
                        prop_assert!(newly_settled);
                    }
                    KeyedOutcome::AssignedFailed { .. } => {}
                    KeyedOutcome::Completed { worker_result, .. } => {
                        let newly_settled = settled_tags.insert(worker_result);
                        prop_assert!(newly_settled);
                    }
                }
            }
        }

        // Complete all active and queued assignments (draining newly dispatched jobs as roles become free),
        // then initiate shutdown and verify 100% affine payload conservation!
        while let Some(&role) = active_by_role.keys().next() {
            if let Some((wid, assignment)) = active_by_role.remove(&role) {
                let (payload, ticket) = assignment.take_payload();
                let report = ticket.complete(payload.tag);
                let acted = pool
                    .transition(KeyedEvent::WorkerCompleted(ChildReport::new(
                        wid,
                        report.into_inner(),
                        now,
                    )))
                    .expect("final completion");
                settle_pool(
                    &mut pool,
                    acted,
                    now,
                    &mut next_addr,
                    &mut next_role_hint,
                    &mut worker_id_by_addr,
                    &mut role_by_worker_raw,
                    &mut active_by_role,
                    &mut timers,
                    &mut outcomes,
                    &mut binding_replies,
                );
            }
        }
        let shutdown_acted = pool
            .receive(SimAddr(1), KeyedCommand::shutdown())
            .expect("pool shutdown");
        settle_pool(
            &mut pool,
            shutdown_acted,
            now,
            &mut next_addr,
            &mut next_role_hint,
            &mut worker_id_by_addr,
            &mut role_by_worker_raw,
            &mut active_by_role,
            &mut timers,
            &mut outcomes,
            &mut binding_replies,
        );
        for outcome in outcomes.drain(..) {
            match outcome {
                KeyedOutcome::Rejected { payload, .. }
                | KeyedOutcome::ReturnedQueued { payload, .. }
                | KeyedOutcome::ReturnedAssigned { payload, .. } => {
                    let newly_settled = settled_tags.insert(payload.tag);
                    prop_assert!(newly_settled);
                }
                KeyedOutcome::Completed { worker_result, .. } => {
                    let newly_settled = settled_tags.insert(worker_result);
                    prop_assert!(newly_settled);
                }
                KeyedOutcome::Accepted { .. } | KeyedOutcome::AssignedFailed { .. } => {}
            }
        }
        prop_assert_eq!(settled_tags, submitted_tags);
    }

    #[test]
    fn proptest_batcher_reference_model(
        (max_items, steps) in batcher_oracle_strategy()
    ) {
        type TargetProto = MessageProtocol<SimAddr, Batch<u8, AffinePayload>>;
        type OutcomeProto = MessageProtocol<SimAddr, BatcherOutcome<AffinePayload>>;
        type LifecycleProto = MessageProtocol<SimAddr, BatcherLifecycle<u8, AffinePayload>>;
        type SubjectBatcher = Batcher<
            u8,
            AffinePayload,
            Recipient<TargetProto>,
            Recipient<OutcomeProto>,
            Recipient<LifecycleProto>,
        >;

        let limits = BatchLimits {
            max_items: NonZeroUsize::new(max_items).expect("positive max_items"),
            max_pending: NonZeroUsize::new(4).expect("4 pending"),
            max_partitions: NonZeroUsize::new(2).expect("2 partitions"),
            linger: Some(Duration::from_millis(25)),
        };

        let target_to = logical_to::<Batch<u8, AffinePayload>>(10);
        let reply_to = logical_to::<BatcherOutcome<AffinePayload>>(11);
        let lifecycle_to = logical_to::<BatcherLifecycle<u8, AffinePayload>>(12);

        let mut batcher: Active<SubjectBatcher> = Batcher::new(limits, target_to)
            .publish_lifecycle(lifecycle_to)
            .initialize()
            .expect("batcher initializes")
            .behavior;

        enum ModelPart {
            Lingering {
                timer: TimerId,
                generation: TimerGeneration,
                items: Vec<u64>,
            },
            InFlight {
                token: BatchToken,
                waiting: VecDeque<Vec<u64>>,
            },
        }
        let mut model_parts: BTreeMap<u8, ModelPart> = BTreeMap::new();
        let mut delivered_per_part: BTreeMap<u8, Vec<u64>> = BTreeMap::new();
        let mut admitted_per_part: BTreeMap<u8, Vec<u64>> = BTreeMap::new();

        for step in steps {
            match step {
                BatcherOracleStep::Add { partition, tag } => {
                    let acted = batcher
                        .receive(
                            SimAddr(1),
                            BatcherMessage::Add {
                                partition,
                                item: AffinePayload::new(tag, "item"),
                                reply_to,
                            },
                        )
                        .expect("batcher add");

                    let mut linger_reqs = acted.sends.linger_timers.into_items();
                    let scheduled_timer = linger_reqs.pop();
                    if let Some(sched) = scheduled_timer {
                        let settled = batcher
                            .transition(BatcherEvent::LingerScheduled(SettledItem::Attempted(
                                ItemSettlement::Accepted(TimerScheduled {
                                    id: sched.id,
                                    generation: sched.generation,
                                }),
                            )))
                            .expect("linger timer settled");
                        let settled_batches = settled.sends.batches.into_items();
                        prop_assert!(settled_batches.is_empty());
                    }

                    let emitted_batches = acted.sends.batches.into_items();
                    for deliv in &emitted_batches {
                        let _settled = batcher
                            .transition(BatcherEvent::LogicalBatchSettled(SettledItem::Attempted(
                                ItemSettlement::Accepted(()),
                            )))
                            .expect("logical batch settled");
                        for item in &deliv.message.items {
                            delivered_per_part
                                .entry(deliv.message.partition)
                                .or_default()
                                .push(item.tag);
                        }
                    }

                    let outcome_msg = &acted.sends.outcomes[0].message;
                    match model_parts.remove(&partition) {
                        None => {
                            if model_parts.len() >= 2 {
                                let rejected_too_many = matches!(
                                    outcome_msg,
                                    BatcherOutcome::Rejected {
                                        reason: BatcherRejection::TooManyPartitions,
                                        ..
                                    }
                                );
                                prop_assert!(rejected_too_many);
                                prop_assert!(emitted_batches.is_empty());
                            } else {
                                prop_assert_eq!(outcome_msg, &BatcherOutcome::Accepted);
                                admitted_per_part.entry(partition).or_default().push(tag);
                                if max_items == 1 {
                                    prop_assert_eq!(emitted_batches.len(), 1);
                                    prop_assert_eq!(emitted_batches[0].message.cause, FlushCause::Full);
                                    model_parts.insert(
                                        partition,
                                        ModelPart::InFlight {
                                            token: emitted_batches[0].message.token,
                                            waiting: VecDeque::new(),
                                        },
                                    );
                                } else {
                                    let sched = scheduled_timer.expect("linger timer scheduled");
                                    prop_assert!(emitted_batches.is_empty());
                                    model_parts.insert(
                                        partition,
                                        ModelPart::Lingering {
                                            timer: sched.id,
                                            generation: sched.generation,
                                            items: vec![tag],
                                        },
                                    );
                                }
                            }
                        }
                        Some(ModelPart::Lingering { timer, generation, mut items }) => {
                            prop_assert_eq!(outcome_msg, &BatcherOutcome::Accepted);
                            admitted_per_part.entry(partition).or_default().push(tag);
                            items.push(tag);
                            if items.len() == max_items {
                                prop_assert_eq!(emitted_batches.len(), 1);
                                prop_assert_eq!(emitted_batches[0].message.cause, FlushCause::Full);
                                let actual_tags: Vec<u64> = emitted_batches[0]
                                    .message
                                    .items
                                    .iter()
                                    .map(|p| p.tag)
                                    .collect();
                                prop_assert_eq!(actual_tags, items);
                                model_parts.insert(
                                    partition,
                                    ModelPart::InFlight {
                                        token: emitted_batches[0].message.token,
                                        waiting: VecDeque::new(),
                                    },
                                );
                            } else {
                                prop_assert!(emitted_batches.is_empty());
                                model_parts.insert(
                                    partition,
                                    ModelPart::Lingering { timer, generation, items },
                                );
                            }
                        }
                        Some(ModelPart::InFlight { token, mut waiting }) => {
                            let pending_count: usize = waiting.iter().map(Vec::len).sum();
                            if pending_count >= 4 {
                                let rejected_full = matches!(
                                    outcome_msg,
                                    BatcherOutcome::Rejected {
                                        reason: BatcherRejection::PartitionFull,
                                        ..
                                    }
                                );
                                prop_assert!(rejected_full);
                            } else {
                                prop_assert_eq!(outcome_msg, &BatcherOutcome::Accepted);
                                admitted_per_part.entry(partition).or_default().push(tag);
                                match waiting.back_mut() {
                                    Some(last) if last.len() < max_items => last.push(tag),
                                    _ => waiting.push_back(vec![tag]),
                                }
                            }
                            prop_assert!(emitted_batches.is_empty());
                            model_parts.insert(partition, ModelPart::InFlight { token, waiting });
                        }
                    }
                }
                BatcherOracleStep::CompleteInFlight { partition } => {
                    match model_parts.remove(&partition) {
                        Some(ModelPart::InFlight { token, mut waiting }) => {
                            let acted = batcher
                                .receive(SimAddr(1), BatcherMessage::Done { partition, token })
                                .expect("done accepted");
                            let emitted = acted.sends.batches.into_items();
                            if let Some(expected_next) = waiting.pop_front() {
                                prop_assert_eq!(emitted.len(), 1);
                                prop_assert_eq!(emitted[0].message.cause, FlushCause::Completed);
                                let actual_tags: Vec<u64> =
                                    emitted[0].message.items.iter().map(|p| p.tag).collect();
                                prop_assert_eq!(actual_tags, expected_next);
                                for tag in &emitted[0].message.items {
                                    delivered_per_part
                                        .entry(partition)
                                        .or_default()
                                        .push(tag.tag);
                                }
                                let _settled = batcher
                                    .transition(BatcherEvent::LogicalBatchSettled(
                                        SettledItem::Attempted(ItemSettlement::Accepted(())),
                                    ))
                                    .expect("next batch settled");
                                model_parts.insert(
                                    partition,
                                    ModelPart::InFlight {
                                        token: emitted[0].message.token,
                                        waiting,
                                    },
                                );
                            } else {
                                prop_assert!(emitted.is_empty());
                            }
                        }
                        Some(lingering @ ModelPart::Lingering { .. }) => {
                            model_parts.insert(partition, lingering);
                        }
                        None => {}
                    }
                }
                BatcherOracleStep::FireLinger { partition } => {
                    match model_parts.remove(&partition) {
                        Some(ModelPart::Lingering {
                            timer,
                            generation,
                            items,
                        }) => {
                            let acted = batcher
                                .transition(BatcherEvent::LingerElapsed(TimerElapsed::new(
                                    timer, generation,
                                )))
                                .expect("linger elapsed");
                            let emitted = acted.sends.batches.into_items();
                            prop_assert_eq!(emitted.len(), 1);
                            prop_assert_eq!(emitted[0].message.cause, FlushCause::Lingered);
                            let actual_tags: Vec<u64> =
                                emitted[0].message.items.iter().map(|p| p.tag).collect();
                            prop_assert_eq!(actual_tags, items);
                            for tag in &emitted[0].message.items {
                                delivered_per_part
                                    .entry(partition)
                                    .or_default()
                                    .push(tag.tag);
                            }
                            let _settled = batcher
                                .transition(BatcherEvent::LogicalBatchSettled(
                                    SettledItem::Attempted(ItemSettlement::Accepted(())),
                                ))
                                .expect("lingered batch settled");
                            model_parts.insert(
                                partition,
                                ModelPart::InFlight {
                                    token: emitted[0].message.token,
                                    waiting: VecDeque::new(),
                                },
                            );
                        }
                        Some(in_flight @ ModelPart::InFlight { .. }) => {
                            model_parts.insert(partition, in_flight);
                        }
                        None => {}
                    }
                }
                BatcherOracleStep::FireStaleTimer { raw_gen } => {
                    let acted = batcher
                        .transition(BatcherEvent::LingerElapsed(TimerElapsed::new(
                            TimerId(999),
                            TimerGeneration(raw_gen),
                        )))
                        .expect("stale timer ignored");
                    let stale_batches = acted.sends.batches.into_items();
                    prop_assert!(stale_batches.is_empty());
                }
            }
            prop_assert_eq!(batcher.definition().partitions(), model_parts.len());
        }

        // Drain all lingering & in-flight partitions and verify per-partition FIFO conservation!
        let lingering_keys: Vec<u8> = model_parts.keys().copied().collect();
        for p in lingering_keys {
            match model_parts.remove(&p) {
                Some(ModelPart::Lingering {
                    timer, generation, ..
                }) => {
                    let acted = batcher
                        .transition(BatcherEvent::LingerElapsed(TimerElapsed::new(
                            timer, generation,
                        )))
                        .expect("final linger flush");
                    let emitted = acted.sends.batches.into_items();
                    for item in &emitted[0].message.items {
                        delivered_per_part.entry(p).or_default().push(item.tag);
                    }
                    let settled_act = batcher
                        .transition(BatcherEvent::LogicalBatchSettled(SettledItem::Attempted(
                            ItemSettlement::Accepted(()),
                        )))
                        .expect("settled");
                    prop_assert_eq!(settled_act.become_, Step::Continue);
                    model_parts.insert(
                        p,
                        ModelPart::InFlight {
                            token: emitted[0].message.token,
                            waiting: VecDeque::new(),
                        },
                    );
                }
                Some(in_flight @ ModelPart::InFlight { .. }) => {
                    model_parts.insert(p, in_flight);
                }
                None => {}
            }
            while let Some(ModelPart::InFlight { token, mut waiting }) = model_parts.remove(&p) {
                let acted = batcher
                    .receive(SimAddr(1), BatcherMessage::Done { partition: p, token })
                    .expect("final done");
                let emitted = acted.sends.batches.into_items();
                if let Some(_next) = waiting.pop_front() {
                    for item in &emitted[0].message.items {
                        delivered_per_part.entry(p).or_default().push(item.tag);
                    }
                    let settled_act = batcher
                        .transition(BatcherEvent::LogicalBatchSettled(SettledItem::Attempted(
                            ItemSettlement::Accepted(()),
                        )))
                        .expect("settled");
                    prop_assert_eq!(settled_act.become_, Step::Continue);
                    model_parts.insert(
                        p,
                        ModelPart::InFlight {
                            token: emitted[0].message.token,
                            waiting,
                        },
                    );
                }
            }
        }
        prop_assert_eq!(batcher.definition().partitions(), 0);
        prop_assert_eq!(delivered_per_part, admitted_per_part);
    }

    #[test]
    fn proptest_pubsub_reference_model(
        steps in pubsub_oracle_strategy()
    ) {
        type SubProto = MessageProtocol<SimAddr, Publication<u16, u32>>;
        type OutcomeProto = MessageProtocol<SimAddr, PubSubOutcome<u16, u32>>;
        type LifecycleProto = MessageProtocol<SimAddr, PubSubLifecycle<u16, SimAddr>>;
        type ModelHub = PubSub<u16, SubProto, Recipient<OutcomeProto>, Recipient<LifecycleProto>>;

        let limits = PubSubLimits {
            topics: NonZeroUsize::new(3).expect("3 topics"),
            subscribers_per_topic: NonZeroUsize::new(3).expect("3 subscribers"),
            slow_subscriber: SlowSubscriber::EvictAfter(NonZeroU32::new(2).expect("evict at 2")),
        };
        let reply_to = logical_to::<PubSubOutcome<u16, u32>>(850);
        let lifecycle_to = logical_to::<PubSubLifecycle<u16, SimAddr>>(851);
        let mut hub: Active<ModelHub> = PubSub::new(limits)
            .publish_lifecycle(lifecycle_to)
            .initialize()
            .expect("hub initializes")
            .behavior;

        // Zero-shared-code BTreeMap reference state:
        // topic -> Vec<(SimAddr, subscribed_pub_id, next_ordinal, consecutive_full)>
        let mut topic_order: Vec<u16> = Vec::new();
        let mut members: BTreeMap<u16, Vec<(SimAddr, u64, u64, u32)>> = BTreeMap::new();
        let mut next_pub_id: u64 = 1;
        let mut pending_offers: VecDeque<Offers<SubProto, OfferedPublication<u16>>> = VecDeque::new();
        let mut active_rels: BTreeMap<SimAddr, ObservationRelationship<SubProto>> = BTreeMap::new();

        for step in steps {
            match step {
                PubSubOracleStep::SubscribeLogical { topic, peer } => {
                    let addr = SimAddr(peer);
                    let acted = hub
                        .receive(
                            SimAddr(1),
                            PubSubMessage::Subscribe {
                                topic,
                                subscriber: ReplyRoute::logical(Recipient::global(addr)),
                                reply_to,
                            },
                        )
                        .expect("logical subscribe");
                    let expected = if let Some(list) = members.get_mut(&topic) {
                        if list.iter().any(|(a, _, _, _)| *a == addr) {
                            PubSubOutcome::AlreadySubscribed { topic }
                        } else if list.len() >= 3 {
                            PubSubOutcome::SubscriptionRefused {
                                topic,
                                limit: PubSubLimit::SubscribersPerTopic,
                            }
                        } else {
                            list.push((addr, next_pub_id, 1, 0));
                            PubSubOutcome::Subscribed { topic }
                        }
                    } else if members.len() >= 3 {
                        PubSubOutcome::SubscriptionRefused {
                            topic,
                            limit: PubSubLimit::Topics,
                        }
                    } else {
                        topic_order.push(topic);
                        members.insert(topic, vec![(addr, next_pub_id, 1, 0)]);
                        PubSubOutcome::Subscribed { topic }
                    };
                    prop_assert_eq!(&acted.sends.outcomes[0].message, &expected);
                }
                PubSubOracleStep::SubscribeEstablished { topic, peer } => {
                    let addr = SimAddr(peer);
                    let acted = hub
                        .receive(
                            SimAddr(1),
                            PubSubMessage::Subscribe {
                                topic,
                                subscriber: ReplyRoute::established(exact_to(peer, 1)),
                                reply_to,
                            },
                        )
                        .expect("established subscribe");
                    for req in acted.sends.subscriber_observations.into_requests() {
                        let auth = ObservationAuthority::issued(req);
                        let rel = auth.relationship().clone();
                        let _started = hub
                            .transition(PubSubEvent::Observation(EstablishedObservation::started(auth)))
                            .expect("observation started");
                        active_rels.insert(addr, rel);
                    }
                    let expected = if let Some(list) = members.get_mut(&topic) {
                        if list.iter().any(|(a, _, _, _)| *a == addr) {
                            PubSubOutcome::AlreadySubscribed { topic }
                        } else if list.len() >= 3 {
                            PubSubOutcome::SubscriptionRefused {
                                topic,
                                limit: PubSubLimit::SubscribersPerTopic,
                            }
                        } else {
                            list.push((addr, next_pub_id, 1, 0));
                            PubSubOutcome::Subscribed { topic }
                        }
                    } else if members.len() >= 3 {
                        PubSubOutcome::SubscriptionRefused {
                            topic,
                            limit: PubSubLimit::Topics,
                        }
                    } else {
                        topic_order.push(topic);
                        members.insert(topic, vec![(addr, next_pub_id, 1, 0)]);
                        PubSubOutcome::Subscribed { topic }
                    };
                    prop_assert_eq!(&acted.sends.outcomes[0].message, &expected);
                }
                PubSubOracleStep::Unsubscribe { topic, peer } => {
                    let addr = SimAddr(peer);
                    let acted = hub
                        .receive(
                            SimAddr(1),
                            PubSubMessage::Unsubscribe {
                                topic,
                                subscriber: addr,
                                reply_to,
                            },
                        )
                        .expect("unsubscribe");
                    let mut found = None;
                    if let Some(list) = members.get_mut(&topic)
                        && let Some(pos) = list.iter().position(|(a, _, _, _)| *a == addr)
                    {
                        list.remove(pos);
                        found = Some(());
                        if list.is_empty() {
                            members.remove(&topic);
                            topic_order.retain(|t| *t != topic);
                        }
                    }
                    let expected = match found {
                        Some(()) => PubSubOutcome::Unsubscribed { topic },
                        None => PubSubOutcome::NotSubscribed { topic },
                    };
                    prop_assert_eq!(&acted.sends.outcomes[0].message, &expected);
                }
                PubSubOracleStep::Publish { topic, payload } => {
                    let acted = hub
                        .receive(
                            SimAddr(1),
                            PubSubMessage::Publish {
                                topic,
                                value: payload,
                                reply_to,
                            },
                        )
                        .expect("publish");
                    if let Some(list) = members.get_mut(&topic) {
                        let pub_id = next_pub_id;
                        next_pub_id += 1;
                        let mut expected_ordinals = Vec::new();
                        for (addr, _, next_ord, _) in list.iter_mut() {
                            expected_ordinals.push((*addr, *next_ord));
                            *next_ord += 1;
                        }
                        let mut items = acted.sends.publications.into_items();
                        let offer_batch = items.pop().expect("offers emitted");
                        prop_assert_eq!(offer_batch.tag.publication.get(), pub_id);
                        let actual_ordinals: Vec<(SimAddr, u64)> = offer_batch
                            .offers
                            .iter()
                            .map(|o| (o.to.address(), o.message.ordinal.get()))
                            .collect();
                        prop_assert_eq!(actual_ordinals, expected_ordinals);
                        pending_offers.push_back(offer_batch);
                    } else {
                        prop_assert_eq!(
                            &acted.sends.outcomes[0].message,
                            &PubSubOutcome::NoSubscribers {
                                topic,
                                value: payload,
                            }
                        );
                    }
                }
                PubSubOracleStep::SettleOldest { choices } => {
                    if let Some(batch) = pending_offers.pop_front() {
                        let pub_id = batch.tag.publication.get();
                        let topic = batch.tag.topic;
                        let mut offer_outcomes = Vec::new();
                        for (idx, offer) in batch.offers.into_iter().enumerate() {
                            let addr = offer.to.address();
                            let choice = choices
                                .get(idx)
                                .copied()
                                .unwrap_or(OfferOutcomeChoice::Accepted);
                            let res = match choice {
                                OfferOutcomeChoice::Accepted => Ok(()),
                                OfferOutcomeChoice::Full => Err(OfferRejection::RecipientFull),
                                OfferOutcomeChoice::Closed => Err(OfferRejection::ClosedRecipient),
                            };
                            offer_outcomes.push(OfferOutcome { to: addr, result: res });

                            // Apply identical law in reference model.
                            let is_current = members
                                .get(&topic)
                                .and_then(|list| list.iter().find(|(a, _, _, _)| *a == addr))
                                .map(|(_, sub_at, _, _)| pub_id >= *sub_at);
                            if let Some(true) = is_current {
                                match res {
                                    Ok(()) => {
                                        if let Some(list) = members.get_mut(&topic)
                                            && let Some(entry) = list.iter_mut().find(|(a, _, _, _)| *a == addr)
                                        {
                                            entry.3 = 0;
                                        }
                                    }
                                    Err(OfferRejection::RecipientFull) => {
                                        if let Some(list) = members.get_mut(&topic)
                                            && let Some(pos) = list.iter().position(|(a, _, _, _)| *a == addr)
                                        {
                                            list[pos].3 += 1;
                                            if list[pos].3 >= 2 {
                                                list.remove(pos);
                                                if list.is_empty() {
                                                    members.remove(&topic);
                                                    topic_order.retain(|t| *t != topic);
                                                }
                                            }
                                        }
                                    }
                                    Err(OfferRejection::ClosedRecipient) | Err(OfferRejection::UnknownAddress) => {
                                        let all_topics = topic_order.clone();
                                        for t in all_topics {
                                            if let Some(list) = members.get_mut(&t) {
                                                list.retain(|(a, _, _, _)| *a != addr);
                                                if list.is_empty() {
                                                    members.remove(&t);
                                                    topic_order.retain(|rem| *rem != t);
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        let _settled = hub
                            .transition(PubSubEvent::OffersSettled(SettledItem::Attempted(
                                ItemSettlement::Accepted(OffersSettled {
                                    tag: batch.tag,
                                    outcomes: offer_outcomes,
                                }),
                            )))
                            .expect("offers settled");
                    }
                }
            }

            let actual_topics: Vec<u16> = hub.definition().topics().copied().collect();
            prop_assert_eq!(&actual_topics, &topic_order);
            for t in &topic_order {
                let actual_subs: Vec<SimAddr> = hub.definition().subscribers(t).collect();
                let expected_subs: Vec<SimAddr> = members
                    .get(t)
                    .expect("topic exists")
                    .iter()
                    .map(|(a, _, _, _)| *a)
                    .collect();
                prop_assert_eq!(actual_subs, expected_subs);
            }
        }
    }
}

// ============================================================================
// 17. Loop 2 Adversarial Re-Attack & Edge-Case Verification Suite
// ============================================================================

#[test]
fn loop2_fixed_supervisor_three_staggered_stops_during_preparing_and_shutdown() {
    let roles = OrderedRoles::new(StageRole::Alpha, [StageRole::Beta, StageRole::Gamma])
        .expect("three distinct roles");
    let policy = RosterRecoveryPolicy {
        strategy: RosterStrategy::OneForOne,
        limit: RestartLimit::new(8, Duration::from_secs(60)),
        delay: RestartRelease::immediate(),
    };
    let origin = Instant::now();
    let mut rig = FixedClusterRig::boot(
        roles,
        3,
        Recovery::permanent(StageWorkshop, policy.clone()),
        FailureReaction::StopSupervisor,
        PreparationMode::Manual,
        origin,
    );

    let proxy_ids = rig.ordered_proxy_ids();
    let alpha_proxy = proxy_ids[0];
    let beta_proxy = proxy_ids[1];
    let gamma_proxy = proxy_ids[2];

    // 1. Alpha crashes at +30ms -> checks out StageWorkshop into PreparingWorkers.
    let alpha_stop =
        rig.emit_worker_crash_from_proxy(alpha_proxy, origin + Duration::from_millis(30));
    let alpha_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(alpha_stop))
        .unwrap_or_else(|_| panic!("Alpha stop begins preparation"));
    rig.settle_supervisor_actions(alpha_acted);
    assert_eq!(rig.pending_preparations.len(), 1);

    // 2. While StageWorkshop is busy with Alpha, Gamma (+10ms, earliest!) and Beta (+20ms)
    //    crash out-of-order -> both enter RosterOwner::AwaitingRecovery!
    let gamma_stop =
        rig.emit_worker_crash_from_proxy(gamma_proxy, origin + Duration::from_millis(10));
    let beta_stop =
        rig.emit_worker_crash_from_proxy(beta_proxy, origin + Duration::from_millis(20));
    let beta_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(beta_stop))
        .unwrap_or_else(|_| panic!("Beta stop queued in AwaitingRecovery"));
    rig.settle_supervisor_actions(beta_acted);
    let gamma_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(gamma_stop))
        .unwrap_or_else(|_| panic!("Gamma stop queued in AwaitingRecovery"));
    rig.settle_supervisor_actions(gamma_acted);
    assert!(rig.diagnostics.is_empty());

    // 3. Status & Capability queries while awaiting source MUST report Recovering,
    //    NEVER claiming Ready on empty proxies!
    let mid_snapshot = rig.query_snapshot();
    assert_eq!(mid_snapshot.members.len(), 3);
    let all_recovering = mid_snapshot
        .members
        .iter()
        .all(|m| matches!(m, MemberStatus::Recovering));
    assert!(all_recovering);
    for role in [StageRole::Alpha, StageRole::Beta, StageRole::Gamma] {
        let cap = rig.query_capability(role);
        let cap_recovering = matches!(
            cap,
            CapabilityResult::Unavailable {
                role: actual,
                phase: UnavailablePhase::Recovering,
            } if actual == role
        );
        assert!(cap_recovering);
    }

    // 4. Complete Alpha's preparation -> take_waiting_stop MUST select Gamma (+10ms) before Beta (+20ms)!
    let alpha_prep = rig
        .pending_preparations
        .pop_front()
        .expect("Alpha preparation");
    let (alpha_started, alpha_starting) = alpha_prep.start();
    let alpha_start_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationStarted(
            SettledItem::Attempted(ItemSettlement::Accepted(alpha_started)),
        ))
        .unwrap_or_else(|_| panic!("Alpha prep start"));
    rig.settle_supervisor_actions(alpha_start_acted);
    let ControlFlow::Break(alpha_done) =
        alpha_starting.accept(WorkerSubmission::immediate(StageWorker(201)))
    else {
        panic!("OneForOne single role");
    };
    let alpha_ret_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationReturned(alpha_done))
        .unwrap_or_else(|_| panic!("Alpha prep returned"));
    rig.settle_supervisor_actions(alpha_ret_acted);

    assert_eq!(rig.pending_preparations.len(), 1);
    let second_prep = rig
        .pending_preparations
        .pop_front()
        .expect("second preparation");
    let (second_started, mut second_starting) = second_prep.start();
    let (_, &second_role) = second_starting.source_and_role();
    assert_eq!(
        second_role,
        StageRole::Gamma,
        "earliest stopped role Gamma (+10ms) must be recovered before Beta (+20ms)"
    );
    let second_start_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationStarted(
            SettledItem::Attempted(ItemSettlement::Accepted(second_started)),
        ))
        .unwrap_or_else(|_| panic!("Gamma prep start"));
    rig.settle_supervisor_actions(second_start_acted);
    let ControlFlow::Break(second_done) =
        second_starting.accept(WorkerSubmission::immediate(StageWorker(202)))
    else {
        panic!("OneForOne single role");
    };
    let second_ret_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationReturned(second_done))
        .unwrap_or_else(|_| panic!("Gamma prep returned"));
    rig.settle_supervisor_actions(second_ret_acted);

    assert_eq!(rig.pending_preparations.len(), 1);
    let third_prep = rig
        .pending_preparations
        .pop_front()
        .expect("Beta preparation");
    let (third_started, mut third_starting) = third_prep.start();
    let (_, &third_role) = third_starting.source_and_role();
    assert_eq!(third_role, StageRole::Beta);
    let third_start_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationStarted(
            SettledItem::Attempted(ItemSettlement::Accepted(third_started)),
        ))
        .unwrap_or_else(|_| panic!("Beta prep start"));
    rig.settle_supervisor_actions(third_start_acted);
    let ControlFlow::Break(third_done) =
        third_starting.accept(WorkerSubmission::immediate(StageWorker(203)))
    else {
        panic!("OneForOne single role");
    };
    let third_ret_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationReturned(third_done))
        .unwrap_or_else(|_| panic!("Beta prep returned"));
    rig.settle_supervisor_actions(third_ret_acted);

    let recovered_snapshot = rig.query_snapshot();
    assert!(
        recovered_snapshot
            .members
            .iter()
            .all(|m| matches!(m, MemberStatus::Ready { .. }))
    );
    assert!(rig.diagnostics.is_empty());

    // 5. Sub-case B: Shutdown arriving while Beta and Gamma sit in AwaitingRecovery and
    //    Alpha holds StageWorkshop in PreparingWorkers!
    let a2 = rig.emit_worker_crash_from_proxy(alpha_proxy, origin + Duration::from_millis(50));
    let a2_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(a2))
        .unwrap_or_else(|_| panic!("Alpha second crash"));
    rig.settle_supervisor_actions(a2_acted);
    let b2 = rig.emit_worker_crash_from_proxy(beta_proxy, origin + Duration::from_millis(55));
    let g2 = rig.emit_worker_crash_from_proxy(gamma_proxy, origin + Duration::from_millis(60));
    let b2_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(b2))
        .unwrap_or_else(|_| panic!("Beta awaiting recovery"));
    rig.settle_supervisor_actions(b2_acted);
    let g2_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(g2))
        .unwrap_or_else(|_| panic!("Gamma awaiting recovery"));
    rig.settle_supervisor_actions(g2_acted);

    let shutdown_ev = <TestFixedEvent as UserEvent>::user(SimAddr(1), FixedCommand::shutdown());
    let shutdown_acted = rig
        .supervisor
        .transition(shutdown_ev)
        .unwrap_or_else(|_| panic!("shutdown accepted while AwaitingRecovery"));
    rig.settle_supervisor_actions(shutdown_acted);
    assert_eq!(
        rig.last_step,
        Step::Continue,
        "must wait for checked-out StageWorkshop before stopping"
    );

    let inflight_prep = rig
        .pending_preparations
        .pop_front()
        .expect("inflight Alpha preparation");
    let (in_started, in_starting) = inflight_prep.start();
    let in_s_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationStarted(
            SettledItem::Attempted(ItemSettlement::Accepted(in_started)),
        ))
        .unwrap_or_else(|_| panic!("inflight prep started during shutdown"));
    rig.settle_supervisor_actions(in_s_acted);
    let ControlFlow::Break(in_done) =
        in_starting.accept(WorkerSubmission::immediate(StageWorker(204)))
    else {
        panic!("single role");
    };
    let in_r_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationReturned(in_done))
        .unwrap_or_else(|_| panic!("inflight prep returned during shutdown"));
    rig.settle_supervisor_actions(in_r_acted);
    assert!(rig.diagnostics.is_empty());
    assert_eq!(rig.last_step, Step::Stop(Stopped));
}

#[test]
fn loop2_fixed_supervisor_rest_for_one_overlapping_downstream_stops_and_shutdown() {
    let roles = OrderedRoles::new(StageRole::Alpha, [StageRole::Beta, StageRole::Gamma])
        .expect("three roles");
    let policy = RosterRecoveryPolicy {
        strategy: RosterStrategy::RestForOne,
        limit: RestartLimit::new(12, Duration::from_secs(60)),
        delay: RestartRelease::immediate(),
    };
    let origin = Instant::now();
    let mut rig = FixedClusterRig::boot(
        roles,
        3,
        Recovery::permanent(StageWorkshop, policy),
        FailureReaction::StopSupervisor,
        PreparationMode::Manual,
        origin,
    );

    let proxy_ids = rig.ordered_proxy_ids();
    let alpha_proxy = proxy_ids[0];
    let beta_proxy = proxy_ids[1];
    let gamma_proxy = proxy_ids[2];

    // 1. Alpha crashes under RestForOne -> selects downstream [Beta, Gamma] into Preparing.
    let alpha_stop = rig.emit_worker_crash_from_proxy(alpha_proxy, origin);
    let alpha_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(alpha_stop))
        .unwrap_or_else(|_| panic!("Alpha triggers RestForOne"));
    rig.settle_supervisor_actions(alpha_acted);

    let prep = rig
        .pending_preparations
        .pop_front()
        .expect("RestForOne batch preparation");
    let (started, starting) = prep.start();
    let s_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationStarted(
            SettledItem::Attempted(ItemSettlement::Accepted(started)),
        ))
        .unwrap_or_else(|_| panic!("RestForOne prep started"));
    rig.settle_supervisor_actions(s_acted);

    // 2. BOTH downstream peers Beta and Gamma crash while Preparing is in flight!
    let gamma_stop =
        rig.emit_worker_crash_from_proxy(gamma_proxy, origin + Duration::from_millis(3));
    let beta_stop = rig.emit_worker_crash_from_proxy(beta_proxy, origin + Duration::from_millis(4));
    let g_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(gamma_stop))
        .unwrap_or_else(|_| panic!("downstream Gamma stop accepted during RestForOne Preparing"));
    rig.settle_supervisor_actions(g_acted);
    let b_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(beta_stop))
        .unwrap_or_else(|_| panic!("downstream Beta stop accepted during RestForOne Preparing"));
    rig.settle_supervisor_actions(b_acted);
    assert!(rig.diagnostics.is_empty());

    // 3. Return all 3 prepared workers -> Alpha, Beta, and Gamma all recover to Ready!
    let ControlFlow::Continue(step1) =
        starting.accept(WorkerSubmission::immediate(StageWorker(301)))
    else {
        panic!("3 roles");
    };
    let ControlFlow::Continue(step2) = step1.accept(WorkerSubmission::immediate(StageWorker(302)))
    else {
        panic!("3 roles");
    };
    let ControlFlow::Break(finished) = step2.accept(WorkerSubmission::immediate(StageWorker(303)))
    else {
        panic!("3rd role completes");
    };
    let r_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationReturned(finished))
        .unwrap_or_else(|_| panic!("RestForOne prep returned"));
    rig.settle_supervisor_actions(r_acted);
    assert!(rig.diagnostics.is_empty());

    let snapshot = rig.query_snapshot();
    assert!(
        snapshot
            .members
            .iter()
            .all(|m| matches!(m, MemberStatus::Ready { .. }))
    );

    // 4. Simultaneous RestForOne Preparing + overlapping peer stop + FixedCommand::Shutdown!
    let b_trigger =
        rig.emit_worker_crash_from_proxy(beta_proxy, origin + Duration::from_millis(20));
    let b_trig_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(b_trigger))
        .unwrap_or_else(|_| panic!("Beta triggers RestForOne for [Beta, Gamma]"));
    rig.settle_supervisor_actions(b_trig_acted);
    let prep2 = rig
        .pending_preparations
        .pop_front()
        .expect("RestForOne [Beta, Gamma] prep");
    let (started2, starting2) = prep2.start();
    let s2_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationStarted(
            SettledItem::Attempted(ItemSettlement::Accepted(started2)),
        ))
        .unwrap_or_else(|_| panic!("prep2 started"));
    rig.settle_supervisor_actions(s2_acted);

    let g_peer_stop =
        rig.emit_worker_crash_from_proxy(gamma_proxy, origin + Duration::from_millis(22));
    let gp_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(g_peer_stop))
        .unwrap_or_else(|_| panic!("Gamma peer stop during Preparing"));
    rig.settle_supervisor_actions(gp_acted);

    let shutdown_ev = <TestFixedEvent as UserEvent>::user(SimAddr(1), FixedCommand::shutdown());
    let shut_acted = rig
        .supervisor
        .transition(shutdown_ev)
        .unwrap_or_else(|_| panic!("Shutdown during RestForOne Preparing"));
    rig.settle_supervisor_actions(shut_acted);
    assert_eq!(rig.last_step, Step::Continue);

    let ControlFlow::Continue(p2_mid) =
        starting2.accept(WorkerSubmission::immediate(StageWorker(304)))
    else {
        panic!("2 roles");
    };
    let ControlFlow::Break(p2_done) = p2_mid.accept(WorkerSubmission::immediate(StageWorker(305)))
    else {
        panic!("2nd completes");
    };
    let r2_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationReturned(p2_done))
        .unwrap_or_else(|_| panic!("prep2 returned during shutdown"));
    rig.settle_supervisor_actions(r2_acted);
    assert!(rig.diagnostics.is_empty());
    assert_eq!(rig.last_step, Step::Stop(Stopped));
}

#[test]
fn loop2_dynamic_supervisor_restart_same_key_after_unrequested_proxy_stop() {
    let lifecycle_to =
        logical_to::<DynamicLifecycle<&'static str, StageWorker, ImmediateStartup>>(930);
    let diagnostic_to =
        logical_to::<DynamicDiagnostic<&'static str, StageWorker, ImmediateStartup>>(931);
    let initialized =
        dynamic_new::<&'static str, StageWorker, ImmediateStartup, _, _>(DynamicConfig {
            entries: EntryCapacity::new(1).expect("capacity 1"),
            startup: StartupLimit::new(1).expect("startup 1"),
            exit: UnexpectedExit::Retire,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            lifecycle: lifecycle_to,
            diagnostics: DiagnosticDisposition::deliver_to(diagnostic_to),
        })
        .replies_by_address()
        .initialize()
        .unwrap_or_else(|_| panic!("dynamic supervisor initializes"));

    let mut supervisor = initialized.behavior;
    let now = Instant::now();

    // Sub-case A: Start "alpha" -> WaitingForProxyInput -> unrequested ProxyStopped BEFORE
    // ProxyInputSettled -> settle ProxyInputSettled(Rejected) -> immediately restart "alpha"!
    let s1 = supervisor
        .receive(
            SimAddr(1),
            DynamicCommand::Start {
                key: "alpha",
                submission: WorkerSubmission::immediate(StageWorker(10)),
                reply_to: ReplyRoute::logical(logical_to(932)),
            },
        )
        .unwrap_or_else(|_| panic!("start 1 accepted"));
    let c1 = s1.creates.into_iter().next().expect("proxy 1 created");
    let (p1_id, _p1_def, p1_kind) = c1.into_parts();
    let p1_actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
        addr: SimAddr(610),
        epoch: 1,
    }));
    let d1 = supervisor
        .on(CreationsSettled::new(CreationSettlement::Settled(
            [SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::Established(CommittedChild::new(p1_id, p1_kind, p1_actor)),
            ))]
            .into_iter()
            .collect(),
        )))
        .unwrap_or_else(|_| panic!("proxy 1 birth settled"));
    let op1 = d1
        .sends
        .proxy_operations
        .into_items()
        .pop()
        .expect("proxy 1 start op emitted");

    // Unrequested proxy stop arrives BEFORE op1 settles!
    let early_crash = supervisor
        .transition(DynamicSupervisorEvent::ProxyStopped(ChildStopped::new(
            p1_id,
            Err(Crash::Panicked),
            now,
        )))
        .unwrap_or_else(|_| panic!("unrequested proxy stop accepted while WaitingForProxyInput"));
    assert!(early_crash.sends.lifecycle.is_empty());

    // Now op1 settles as Rejected(ClosedControlLane) -> retires generation 1!
    let mut dead_host = ProxyControlHost::<StageWorker, ImmediateStartup> {
        proxy: None,
        admitted: None,
    };
    let mut op1_progress = Some(InterpretationProgress::Original(op1));
    ProxyOperation::settle(&mut op1_progress, &mut dead_host);
    let Some(InterpretationProgress::Completed(op1_completed)) = op1_progress else {
        panic!("rejected proxy op completes");
    };
    let retired_gen1 = supervisor
        .on(SettledItem::Attempted(op1_completed.into_settlement()))
        .unwrap_or_else(|_| panic!("rejected input completes retirement"));
    let gen1_lifecycle: Vec<_> = retired_gen1
        .sends
        .lifecycle
        .into_iter()
        .map(|d| d.message)
        .collect();
    assert_eq!(gen1_lifecycle.len(), 2);
    assert!(matches!(
        &gen1_lifecycle[0],
        DynamicLifecycle::WorkerChangeInterrupted {
            key: "alpha",
            generation: 1,
            interruption: WorkerChangeInterruption::ProxyStopped {
                change: WorkerChange::Start,
            },
            worker: InterruptedWorker::ProxyInputRejected,
            ..
        }
    ));
    assert!(matches!(
        &gen1_lifecycle[1],
        DynamicLifecycle::EntryRetired {
            key: "alpha",
            generation: 1,
            cause: EntryRetirement::ProxyStopped,
        }
    ));

    // Sub-case B: Immediately re-start "alpha" (generation 2) in the freed EntryCapacity(1) slot!
    let s2 = supervisor
        .receive(
            SimAddr(1),
            DynamicCommand::Start {
                key: "alpha",
                submission: WorkerSubmission::immediate(StageWorker(20)),
                reply_to: ReplyRoute::logical(logical_to(933)),
            },
        )
        .unwrap_or_else(|_| panic!("re-start of alpha accepted"));
    let start_replies = s2.sends.start_replies.into_deliveries();
    let start2_ok = match &start_replies[0] {
        ReplyDelivery::Logical(d) => d.message.is_ok(),
        ReplyDelivery::Established(d) => d.message.is_ok(),
    };
    assert!(
        start2_ok,
        "re-starting alpha after ProxyStopped must succeed"
    );

    let c2 = s2.creates.into_iter().next().expect("proxy 2 created");
    let (p2_id, p2_def, p2_kind) = c2.into_parts();
    let p2_endpoint = SimEndpoint {
        addr: SimAddr(611),
        epoch: 2,
    };
    let p2_actor = EstablishedActor::issued(SimControlSlot::new(p2_endpoint));
    let mut proxy2 = p2_def.initialize().expect("proxy 2 init").behavior;
    let d2 = supervisor
        .on(CreationsSettled::new(CreationSettlement::Settled(
            [SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::Established(CommittedChild::new(
                    p2_id,
                    p2_kind,
                    p2_actor.clone(),
                )),
            ))]
            .into_iter()
            .collect(),
        )))
        .unwrap_or_else(|_| panic!("proxy 2 birth settled"));
    let op2 = d2
        .sends
        .proxy_operations
        .into_items()
        .pop()
        .expect("proxy 2 start op");
    let (_cid2, control2, receipt2) = settle_proxy_control(op2, p2_actor);
    let _ack2 = supervisor
        .on(SettledItem::Attempted(ItemSettlement::Accepted(receipt2)))
        .unwrap_or_else(|_| panic!("receipt 2 settled"));

    let w_creating = proxy2.on(control2).expect("proxy 2 creates worker");
    let w_create = w_creating.creates.into_iter().next().expect("worker 2");
    let (w_id, _w_def, w_kind) = w_create.into_parts();
    let w_actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
        addr: SimAddr(612),
        epoch: 2,
    }));
    let w_init = proxy2
        .on(CreationsSettled::new(CreationSettlement::Settled(
            [SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::Established(CommittedChild::<
                    StopOnShutdown<StageWorker>,
                    ChildHead,
                >::new(w_id, w_kind, w_actor)),
            ))]
            .into_iter()
            .collect(),
        )))
        .expect("worker 2 created");
    let init_req = w_init
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .expect("init req 2");
    let start_act = proxy2
        .on(init_req.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .expect("init 2");
    let start_req = start_act
        .sends
        .worker_startups
        .into_requests()
        .pop()
        .expect("start req 2");
    let _st = proxy2.on(start_req.started()).expect("started 2");
    let (_perm, _plan, grant) = start_req.into_parts();
    let r_act = proxy2.on(grant.resolve(Ok(()), now)).expect("ready 2");
    let r_rep = r_act
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("ready report 2");
    let _online2 = supervisor
        .on(ChildReport::from((p2_id, r_rep, now)))
        .unwrap_or_else(|_| panic!("alpha generation 2 online"));

    let q_act = supervisor
        .receive(
            SimAddr(1),
            DynamicCommand::Query {
                key: "alpha",
                reply_to: ReplyRoute::logical(logical_to(934)),
            },
        )
        .unwrap_or_else(|_| panic!("query alpha gen 2"));
    let q_deliveries = q_act.sends.query_replies.into_deliveries();
    let q_msg = match &q_deliveries[0] {
        ReplyDelivery::Logical(d) => &d.message,
        ReplyDelivery::Established(d) => &d.message,
    };
    assert!(matches!(
        q_msg,
        QueryReply::Known {
            key: "alpha",
            status: DynamicStatus::Ready { .. },
        }
    ));
}

#[test]
fn loop2_stable_proxy_multistep_replacement_shutdown_late_predecessor_and_early_successor_stop() {
    let now = Instant::now();

    // Path A: W1 -> W2 replacement -> W1 stops early -> W2 creation emitted ->
    // owner requests proxy shutdown -> W2 stops EARLY before CreationsSettled ->
    // CreationsSettled commits W2 (ShuttingDown::Initializing) ->
    // late predecessor EstablishedShutdownResolved arrives during Initializing ->
    // W2 initialization resolves -> proxy stops cleanly with zero diagnostics!
    let (mut proxy, w1_id) = bring_proxy_ready();
    let rep = proxy
        .on(ProxyControl::replace(StageWorker(2)))
        .expect("begin replace");
    let pred_shut = rep
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .expect("predecessor shutdown");
    let pred_shut_id = pred_shut.id;

    let succ_creating = proxy
        .on(ChildStopped::new(w1_id, Ok(Exit::Normal), now))
        .expect("predecessor stopped early");
    let succ_created = succ_creating
        .creates
        .into_iter()
        .next()
        .expect("successor W2 creation");
    let (w2_id, _w2_def, w2_kind) = succ_created.into_parts();

    let draining = proxy
        .on(ProxyControl::shutdown())
        .expect("owner shutdown during successor creation");
    assert_eq!(draining.become_, Step::Continue);

    let early_succ_stop = proxy
        .on(ChildStopped::new(w2_id, Err(Crash::Panicked), now))
        .expect("early successor stop before CreationsSettled");
    assert!(early_succ_stop.sends.diagnostics.is_empty());

    let w2_actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
        addr: SimAddr(720),
        epoch: 2,
    }));
    let w2_init_actions = proxy
        .on(CreationsSettled::new(CreationSettlement::Settled(
            [SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::Established(CommittedChild::<
                    StopOnShutdown<StageWorker>,
                    ChildHead,
                >::new(w2_id, w2_kind, w2_actor)),
            ))]
            .into_iter()
            .collect(),
        )))
        .expect("successor creation settled");
    let w2_init_req = w2_init_actions
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .expect("successor init requested");

    // Late predecessor shutdown resolution arrives during ShuttingDown::Initializing!
    let late_pred_ack = proxy
        .on(EstablishedShutdownResolved::accepted(pred_shut_id))
        .expect("late predecessor shutdown resolved during Initializing");
    assert!(late_pred_ack.sends.diagnostics.is_empty());
    assert_eq!(late_pred_ack.become_, Step::Continue);

    let final_a = proxy
        .on(w2_init_req.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .expect("successor init resolved");
    assert!(final_a.sends.diagnostics.is_empty());
    assert_eq!(final_a.become_, Step::Stop(Stopped));

    // Path B: Late predecessor EstablishedShutdownResolved arriving during ShuttingDown::Starting!
    let (mut proxy_b, w1_b) = bring_proxy_ready();
    let rep_b = proxy_b
        .on(ProxyControl::replace(StageWorker(3)))
        .expect("replace B");
    let pred_b_id = rep_b
        .sends
        .worker_shutdowns
        .into_requests()
        .pop()
        .expect("pred B shutdown")
        .id;
    let succ_b_creating = proxy_b
        .on(ChildStopped::new(w1_b, Ok(Exit::Normal), now))
        .expect("pred B early stop");
    let (w2_b, _def_b, kind_b) = succ_b_creating
        .creates
        .into_iter()
        .next()
        .expect("succ B creation")
        .into_parts();
    let w2_b_actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
        addr: SimAddr(721),
        epoch: 3,
    }));
    let init_b = proxy_b
        .on(CreationsSettled::new(CreationSettlement::Settled(
            [SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::Established(CommittedChild::<
                    StopOnShutdown<StageWorker>,
                    ChildHead,
                >::new(w2_b, kind_b, w2_b_actor)),
            ))]
            .into_iter()
            .collect(),
        )))
        .expect("succ B birth settled");
    let init_req_b = init_b
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .expect("succ B init req");
    let start_b = proxy_b
        .on(init_req_b.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .expect("succ B init ready");
    let start_req_b = start_b
        .sends
        .worker_startups
        .into_requests()
        .pop()
        .expect("succ B start req");

    // Owner requests shutdown while successor B is in Starting (before startup settles)!
    let shut_b = proxy_b
        .on(ProxyControl::shutdown())
        .expect("shutdown during Starting");
    let mut succ_b_shutdowns = shut_b.sends.worker_shutdowns.into_requests();
    let succ_b_shut_id = succ_b_shutdowns
        .pop()
        .expect("successor B shutdown requested")
        .id;

    // Deliver successor B's shutdown resolution FIRST while predecessor B is STILL awaiting
    // pred_b_id: settle_predecessor MUST compare `id == resolved` and NOT swallow succ_b_shut_id!
    let _st_b = proxy_b.on(start_req_b.started()).expect("succ B started");
    let (_p, _pl, grant_b) = start_req_b.into_parts();
    let _rd_b = proxy_b
        .on(grant_b.resolve(Ok(()), now))
        .expect("succ B startup resolved");
    let ack_succ_b = proxy_b
        .on(EstablishedShutdownResolved::accepted(succ_b_shut_id))
        .expect("succ B shutdown resolved before pred B");
    assert!(ack_succ_b.sends.diagnostics.is_empty());
    let late_pred_b = proxy_b
        .on(EstablishedShutdownResolved::accepted(pred_b_id))
        .expect("late pred B resolved after succ B");
    assert!(late_pred_b.sends.diagnostics.is_empty());
    let final_b = proxy_b
        .on(ChildStopped::new(w2_b, Ok(Exit::Normal), now))
        .expect("succ B stopped");
    assert!(final_b.sends.diagnostics.is_empty());
    assert_eq!(final_b.become_, Step::Stop(Stopped));
}

#[test]
fn loop2_circuit_breaker_late_completions_after_lease_expiry_and_never_admitted_error() {
    type BreakerReplyProto = MessageProtocol<SimAddr, BreakerOutcome>;
    type TestBreaker = CircuitBreaker<SimAddr, Recipient<BreakerReplyProto>>;

    let zero_lease = TestBreaker::new(
        NonZeroU32::new(2).expect("2"),
        Duration::from_secs(5),
        TimerId(77),
    )
    .expect("valid base")
    .with_attempt_lease(Duration::ZERO);
    assert!(matches!(
        zero_lease,
        Err(BreakerConfigError::ZeroAttemptLease)
    ));

    let mut breaker = TestBreaker::new(
        NonZeroU32::new(2).expect("2"),
        Duration::from_secs(5),
        TimerId(77),
    )
    .expect("valid base")
    .with_attempt_lease(Duration::from_millis(250))
    .expect("nonzero lease")
    .initialize()
    .expect("breaker initializes")
    .behavior;

    // 0. Before any admission (`next_attempt == 0`), completion for attempt 0 MUST fail
    //    with UnexpectedCompletion (kills `<` -> `<=` boundary mutant on `attempt.0 < next_attempt`).
    let pre_admit_zero = breaker.receive(
        SimAddr(9),
        BreakerMessage::Succeeded {
            attempt: BreakerAttempt(0),
        },
    );
    assert_eq!(
        pre_admit_zero.err(),
        Some(BreakerError::UnexpectedCompletion(
            BreakerCompletion::Succeeded {
                attempt: BreakerAttempt(0),
            }
        ))
    );

    // 1. Admit attempt 0 and expire its 250ms lease.
    let admit0 = breaker
        .receive(
            SimAddr(1),
            BreakerMessage::Admit {
                reply_to: logical_to(1),
            },
        )
        .expect("admit 0");
    assert_eq!(
        admit0.sends.replies[0].message,
        BreakerOutcome::Admitted {
            attempt: BreakerAttempt(0),
        }
    );
    let lease0 = admit0.sends.attempt_leases.as_slice()[0];
    assert_eq!(lease0.after, Duration::from_millis(250));

    let expired0 = breaker
        .on_path(TimerElapsed::new(lease0.id, lease0.generation))
        .expect("lease 0 elapsed");
    assert_eq!(
        expired0.sends.replies[0].message,
        BreakerOutcome::FailureRecorded {
            attempt: BreakerAttempt(0),
            consecutive_failures: 1,
        }
    );

    // 2. Admit attempt 1 while attempt 0's caller is late.
    let admit1 = breaker
        .receive(
            SimAddr(2),
            BreakerMessage::Admit {
                reply_to: logical_to(2),
            },
        )
        .expect("admit 1");
    assert_eq!(
        admit1.sends.replies[0].message,
        BreakerOutcome::Admitted {
            attempt: BreakerAttempt(1),
        }
    );

    // 3. Late Succeeded(0) and late Failed(0) MUST be consumed as no-ops without
    //    resetting consecutive_failures or opening the breaker!
    for late_msg in [
        BreakerMessage::Succeeded {
            attempt: BreakerAttempt(0),
        },
        BreakerMessage::Failed {
            attempt: BreakerAttempt(0),
        },
    ] {
        let ignored = breaker
            .receive(SimAddr(1), late_msg)
            .expect("late completion for expired attempt 0 is ignored");
        assert!(ignored.sends.replies.is_empty());
        assert!(ignored.sends.schedules.is_empty());
        assert!(ignored.sends.attempt_leases.is_empty());
        assert!(matches!(
            *breaker.definition().phase(),
            BreakerPhase::Closed(ClosedPhase::Awaiting {
                consecutive_failures: 1,
                ref in_flight,
            }) if in_flight.len() == 1 && in_flight.contains_key(&BreakerAttempt(1))
        ));
    }

    // 4. Completion for a NEVER-admitted attempt MUST still return UnexpectedCompletion!
    let unowned = breaker.receive(
        SimAddr(9),
        BreakerMessage::Succeeded {
            attempt: BreakerAttempt(99),
        },
    );
    assert_eq!(
        unowned.err(),
        Some(BreakerError::UnexpectedCompletion(
            BreakerCompletion::Succeeded {
                attempt: BreakerAttempt(99),
            }
        ))
    );

    // 5. Attempt 1 succeeds normally and resets consecutive_failures to 0.
    let ok1 = breaker
        .receive(
            SimAddr(2),
            BreakerMessage::Succeeded {
                attempt: BreakerAttempt(1),
            },
        )
        .expect("attempt 1 succeeds");
    assert_eq!(
        ok1.sends.replies[0].message,
        BreakerOutcome::Succeeded {
            attempt: BreakerAttempt(1),
        }
    );
    assert!(matches!(
        *breaker.definition().phase(),
        BreakerPhase::Closed(ClosedPhase::Idle {
            consecutive_failures: 0,
        })
    ));

    // Exact boundary `attempt.0 == next_attempt (2)` while Idle MUST also fail with UnexpectedCompletion.
    let exact_next_boundary = breaker.receive(
        SimAddr(9),
        BreakerMessage::Failed {
            attempt: BreakerAttempt(2),
        },
    );
    assert_eq!(
        exact_next_boundary.err(),
        Some(BreakerError::UnexpectedCompletion(
            BreakerCompletion::Failed {
                attempt: BreakerAttempt(2),
            }
        ))
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MultiGatePhase {
    Stage0,
    Stage1,
    Stage2,
    Stage3,
}

fn multi_level_machine_step(
    phase: MultiGatePhase,
    trace: &mut Vec<u8>,
    msg: &u8,
) -> Result<Move<MultiGatePhase>, Never> {
    match (phase, *msg) {
        (MultiGatePhase::Stage0, 0) => Ok(Move::Goto(MultiGatePhase::Stage1)),
        (MultiGatePhase::Stage0, _) => Ok(Move::Defer),
        (MultiGatePhase::Stage1, 1) => Ok(Move::Defer),
        (MultiGatePhase::Stage1, 2) => {
            trace.push(2);
            Ok(Move::Goto(MultiGatePhase::Stage2))
        }
        (MultiGatePhase::Stage1, other) => {
            trace.push(other);
            Ok(Move::Stay)
        }
        (MultiGatePhase::Stage2, 1 | 3) => Ok(Move::Defer),
        (MultiGatePhase::Stage2, 4) => {
            trace.push(4);
            Ok(Move::Goto(MultiGatePhase::Stage3))
        }
        (MultiGatePhase::Stage2, other) => {
            trace.push(other);
            Ok(Move::Stay)
        }
        (MultiGatePhase::Stage3, other) => {
            trace.push(other);
            Ok(Move::Stay)
        }
    }
}

#[test]
fn loop2_shared_catalogue_with_diagnostics_affine_conservation_and_nested_machine_and_workflow() {
    // A. Topic::with_diagnostics preserves unique ownership (Arc::strong_count == 1) on rejection.
    type SharedPayload = Arc<AffinePayload>;
    type TopicSub = Recipient<MessageProtocol<SimAddr, SharedPayload>>;
    type TopicDiag = Recipient<MessageProtocol<SimAddr, TopicError<SharedPayload>>>;
    let diag_to: TopicDiag = logical_to(401);
    let mut topic = Topic::<SimAddr, SharedPayload, TopicSub>::new()
        .with_diagnostics(DiagnosticDisposition::deliver_to(diag_to))
        .initialize()
        .expect("topic init")
        .behavior;

    let item = Arc::new(AffinePayload::new(55, "conserved"));
    let rejected_pub = topic
        .receive(SimAddr(1), TopicMessage::Publish(item))
        .expect("empty topic publish returns diagnostic");
    assert!(rejected_pub.sends.deliveries.is_empty());
    let mut topic_diags = rejected_pub.sends.diagnostics.into_requests();
    assert_eq!(topic_diags.len(), 1);
    let recovered_arc = match topic_diags.pop().expect("one diagnostic") {
        DiagnosticAction::Deliver {
            route,
            diagnostic: TopicError::NoSubscribers(payload),
        } => {
            assert_eq!(route.address(), SimAddr(401));
            payload
        }
        DiagnosticAction::Terminal { .. } => panic!("expected routed diagnostic"),
    };
    let unique_payload = Arc::into_inner(recovered_arc).expect("zero extra Arc clones retained");
    assert_eq!(unique_payload, AffinePayload::new(55, "conserved"));

    // B. Registry::with_diagnostics routes NotBound, AlreadyBound, and StaleBinding.
    type RegDest = MessageProtocol<SimAddr, AffinePayload>;
    type RegReply = MessageProtocol<SimAddr, RegistryResult<String, RegDest>>;
    type RegDiag = Recipient<MessageProtocol<SimAddr, RegistryError<String, RegDest>>>;
    let reg_diag_to: RegDiag = logical_to(402);
    let mut registry = Registry::<SimAddr, String, RegDest, Recipient<RegReply>>::new()
        .with_diagnostics(DiagnosticDisposition::deliver_to(reg_diag_to))
        .initialize()
        .expect("registry init")
        .behavior;
    let r1 = logical_to::<AffinePayload>(1);
    let r2 = logical_to::<AffinePayload>(2);
    let unbind_missing = registry
        .receive(
            SimAddr(9),
            RegistryMessage::Unbind {
                key: "svc".to_owned(),
                recipient: r1,
            },
        )
        .expect("not bound");
    let reg_d1 = unbind_missing.sends.diagnostics.into_requests();
    assert!(matches!(
        &reg_d1[0],
        DiagnosticAction::Deliver {
            diagnostic: RegistryError::NotBound { key, recipient },
            ..
        } if key == "svc" && *recipient == r1
    ));
    let _bound = registry
        .receive(
            SimAddr(9),
            RegistryMessage::Bind {
                key: "svc".to_owned(),
                recipient: r1,
            },
        )
        .expect("bind");
    let dup_bind = registry
        .receive(
            SimAddr(9),
            RegistryMessage::Bind {
                key: "svc".to_owned(),
                recipient: r2,
            },
        )
        .expect("duplicate bind");
    let reg_d2 = dup_bind.sends.diagnostics.into_requests();
    assert!(matches!(
        &reg_d2[0],
        DiagnosticAction::Deliver {
            diagnostic: RegistryError::AlreadyBound { key, recipient, current },
            ..
        } if key == "svc" && *recipient == r2 && *current == r1
    ));
    let stale_unbind = registry
        .receive(
            SimAddr(9),
            RegistryMessage::Unbind {
                key: "svc".to_owned(),
                recipient: r2,
            },
        )
        .expect("stale unbind");
    let reg_d3 = stale_unbind.sends.diagnostics.into_requests();
    assert!(matches!(
        &reg_d3[0],
        DiagnosticAction::Deliver {
            diagnostic: RegistryError::StaleBinding { key, recipient, current },
            ..
        } if key == "svc" && *recipient == r2 && *current == r1
    ));

    // C. Barrier::with_diagnostics routes UnknownParticipant, FutureGeneration, DuplicateArrival,
    //    and StaleGeneration while preserving exact participant & reply_to custody.
    type BarReply = Recipient<MessageProtocol<SimAddr, BarrierReleased>>;
    type BarDiag = Recipient<MessageProtocol<SimAddr, BarrierError<String, BarReply>>>;
    let bar_diag_to: BarDiag = logical_to(403);
    let membership =
        BarrierMembership::new(vec!["p1".to_owned(), "p2".to_owned()]).expect("membership");
    let mut barrier = Barrier::<SimAddr, String, BarReply>::new(membership)
        .with_diagnostics(DiagnosticDisposition::deliver_to(bar_diag_to))
        .initialize()
        .expect("barrier init")
        .behavior;
    assert_eq!(
        barrier.definition().members(),
        &["p1".to_owned(), "p2".to_owned()]
    );
    let p1_to: BarReply = logical_to(11);
    let p2_to: BarReply = logical_to(12);
    let unknown_arr = barrier
        .receive(
            SimAddr(9),
            BarrierMessage {
                generation: BarrierGeneration(0),
                participant: "ghost".to_owned(),
                reply_to: p1_to,
            },
        )
        .expect("unknown participant");
    let bar_d1 = unknown_arr.sends.diagnostics.into_requests();
    assert!(matches!(
        &bar_d1[0],
        DiagnosticAction::Deliver {
            diagnostic: BarrierError::UnknownParticipant { participant, reply_to },
            ..
        } if participant == "ghost" && *reply_to == p1_to
    ));
    let future_arr = barrier
        .receive(
            SimAddr(9),
            BarrierMessage {
                generation: BarrierGeneration(3),
                participant: "p1".to_owned(),
                reply_to: p1_to,
            },
        )
        .expect("future generation");
    let bar_d2 = future_arr.sends.diagnostics.into_requests();
    assert!(matches!(
        &bar_d2[0],
        DiagnosticAction::Deliver {
            diagnostic: BarrierError::FutureGeneration {
                current: BarrierGeneration(0),
                observed: BarrierGeneration(3),
                ..
            },
            ..
        }
    ));
    let _arr1 = barrier
        .receive(
            SimAddr(9),
            BarrierMessage {
                generation: BarrierGeneration(0),
                participant: "p1".to_owned(),
                reply_to: p1_to,
            },
        )
        .expect("p1 arrives");
    let released = barrier
        .receive(
            SimAddr(9),
            BarrierMessage {
                generation: BarrierGeneration(0),
                participant: "p2".to_owned(),
                reply_to: p2_to,
            },
        )
        .expect("p2 releases generation 0");
    assert_eq!(released.sends.deliveries.len(), 2);
    assert!(released.sends.diagnostics.is_empty());

    // D. 4-level nested Machine Defer + Goto FIFO conservation!
    let mut machine = Machine::<SimAddr, Vec<u8>, u8, MultiGatePhase, Never>::new(
        Vec::new(),
        MultiGatePhase::Stage0,
        multi_level_machine_step,
    )
    .initialize()
    .expect("machine init")
    .behavior;
    for item in 1_u8..=6 {
        let _held = machine.receive(SimAddr(1), item).expect("defer");
    }
    let _cascaded = machine.receive(SimAddr(1), 0).expect("cascade goto");
    assert_eq!(machine.definition().held(), 0);
    assert_eq!(
        machine.definition().state().as_slice(),
        &[2, 4, 1, 3, 5, 6],
        "multi-level nested Goto + Defer must preserve global arrival order across 3 nested drains"
    );

    // E. Workflow Cancel: same-address starter==canceller single delivery vs distinct-address dual
    //    delivery + post-cancel stale Complete/Fail routed to retained starter!
    type WfReply = MessageProtocol<SimAddr, WorkflowOutcome<&'static str>>;
    type TestWf = Workflow<SimAddr, &'static str, Recipient<WfReply>>;
    let wf_def = WorkflowDefinition {
        steps: vec!["acquire", "commit"],
        dependencies: vec![("acquire", "commit")],
    };

    // E1: Cancel in Ready -> single report to canceller, retained route is canceller.
    let mut wf_ready = TestWf::new(wf_def.clone())
        .expect("wf")
        .initialize()
        .expect("init")
        .behavior;
    let ready_cancel = wf_ready
        .receive(
            SimAddr(30),
            WorkflowMessage::Cancel {
                reply_to: logical_to(30),
            },
        )
        .expect("cancel ready");
    assert_eq!(ready_cancel.sends.len(), 1);
    assert_eq!(ready_cancel.sends[0].to.address(), SimAddr(30));
    assert_eq!(ready_cancel.sends[0].message, WorkflowOutcome::Cancelled);
    let stale_after_ready_cancel = wf_ready
        .receive(SimAddr(99), WorkflowMessage::Complete { step: "acquire" })
        .expect("stale complete");
    assert_eq!(stale_after_ready_cancel.sends[0].to.address(), SimAddr(30));
    assert_eq!(
        stale_after_ready_cancel.sends[0].message,
        WorkflowOutcome::Rejected(WorkflowRejection::Terminal {
            step: Some("acquire"),
        })
    );

    // E2: Starter == Canceller -> single Cancelled report (no duplicate!).
    let mut wf_same = TestWf::new(wf_def.clone())
        .expect("wf")
        .initialize()
        .expect("init")
        .behavior;
    let _st_same = wf_same
        .receive(
            SimAddr(10),
            WorkflowMessage::Start {
                reply_to: logical_to(10),
            },
        )
        .expect("start");
    let cancel_same = wf_same
        .receive(
            SimAddr(10),
            WorkflowMessage::Cancel {
                reply_to: logical_to(10),
            },
        )
        .expect("self cancel");
    assert_eq!(cancel_same.sends.len(), 1);
    assert_eq!(cancel_same.sends[0].to.address(), SimAddr(10));

    // E3: Starter (10) != Canceller (20) -> starter receives Cancelled, canceller receives Cancelled,
    //     and later stale Fail("acquire") routes to starter (10), NOT canceller (20)!
    let mut wf_dual = TestWf::new(wf_def)
        .expect("wf")
        .initialize()
        .expect("init")
        .behavior;
    let _st_dual = wf_dual
        .receive(
            SimAddr(10),
            WorkflowMessage::Start {
                reply_to: logical_to(10),
            },
        )
        .expect("start");
    let cancel_dual = wf_dual
        .receive(
            SimAddr(20),
            WorkflowMessage::Cancel {
                reply_to: logical_to(20),
            },
        )
        .expect("other cancel");
    let dual_recipients: Vec<SimAddr> = cancel_dual.sends.iter().map(|d| d.to.address()).collect();
    assert_eq!(dual_recipients, vec![SimAddr(10), SimAddr(20)]);
    let stale_fail = wf_dual
        .receive(SimAddr(20), WorkflowMessage::Fail { step: "acquire" })
        .expect("stale fail");
    assert_eq!(stale_fail.sends[0].to.address(), SimAddr(10));

    // F. KeyedPool RetryOnInterruption + QueueDwell non-monotonic renewed deadline ordering!
    fn select_only_zero(_key: &u16) -> usize {
        0
    }
    type RetryKeyedPool = KeyedPool<
        usize,
        PoolSimWorker,
        ImmediateStartup,
        PoolSimWorkshop,
        fn(&u16) -> usize,
        Infallible,
        u16,
        u64,
        u64,
        RetryOnInterruption,
    >;
    type RetryKeyedEvent = KeyedEvent<
        usize,
        PoolSimWorker,
        ImmediateStartup,
        u16,
        u64,
        u64,
        ActionItemResult<PrepareWorkers<PoolSimWorkshop, usize, PoolSimWorker, ImmediateStartup>>,
        WorkerPreparation<PoolSimWorkshop, usize, PoolSimWorker, ImmediateStartup>,
    >;

    let t0 = Instant::now();
    let keyed_roles = OrderedRoles::consecutive(NonZeroUsize::new(1).expect("1 role"));
    let keyed_recovery = PoolRecoveryPolicy {
        limit: RestartLimit::new(4, Duration::from_secs(60)),
        delay: RestartRelease::constant(Duration::from_secs(5)).expect("5s delay"),
        failure: PoolFailureReaction::StopPool,
    };
    let keyed_def = keyed_new(
        |_role: &usize| WorkerSubmission::immediate(PoolSimWorker),
        keyed_roles,
        select_only_zero as fn(&u16) -> usize,
        KeyedConfig {
            startup: StartupLimit::new(1).expect("1"),
            recovery: PoolRecovery::permanent(PoolSimWorkshop, keyed_recovery),
            backlog: BacklogCapacity::new(4),
            dwell: Some(QueueDwell::new(Duration::from_millis(50)).expect("50ms")),
            bindings: BindingCapacity::new(4).expect("4"),
            interruption: RetryOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .ok()
    .expect("keyed retry pool builds");

    let keyed_init = keyed_def.initialize().expect("keyed retry pool init");
    let mut kpool: Active<RetryKeyedPool> = keyed_init.behavior;
    let mut k_workers: BTreeMap<SimAddr, CreationId> = BTreeMap::new();
    let mut k_timers: BTreeMap<u64, (TimerId, TimerGeneration, Instant)> = BTreeMap::new();
    let mut k_outcomes: Vec<KeyedOutcome<u16, usize, u64, u64>> = Vec::new();
    let mut k_next_addr = 3_100_u64;

    let drain_kpool = |kpool: &mut Active<RetryKeyedPool>,
                       initial: Actions<
        SimAddr,
        Never,
        <RetryKeyedPool as Behavior>::Sends,
        Births<StopOnShutdown<PoolSimWorker>>,
    >,
                       stamp: Instant,
                       k_workers: &mut BTreeMap<SimAddr, CreationId>,
                       k_timers: &mut BTreeMap<u64, (TimerId, TimerGeneration, Instant)>,
                       k_outcomes: &mut Vec<KeyedOutcome<u16, usize, u64, u64>>,
                       k_next_addr: &mut u64| {
        let mut queue: VecDeque<RetryKeyedEvent> = VecDeque::new();
        let mut current = Some(initial);
        loop {
            let actions = match current.take() {
                Some(act) => act,
                None => match queue.pop_front() {
                    Some(ev) => kpool.transition(ev).expect("keyed retry transition"),
                    None => break,
                },
            };
            if !actions.creates.is_empty() {
                let mut settled = Vec::new();
                for created in actions.creates {
                    let (id, _def, kind) = created.into_parts();
                    let addr = SimAddr(*k_next_addr);
                    *k_next_addr += 1;
                    k_workers.insert(addr, id);
                    let actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
                        addr,
                        epoch: id.get(),
                    }));
                    settled.push(SettledItem::Attempted(ItemSettlement::Accepted(
                        ChildCreationOutcome::Established(CommittedChild::<
                            StopOnShutdown<PoolSimWorker>,
                            ChildHead,
                        >::new(
                            id, kind, actor
                        )),
                    )));
                }
                queue.push_back(KeyedEvent::WorkerCreationsSettled(CreationsSettled::new(
                    CreationSettlement::Settled(settled.into_iter().collect()),
                )));
            }
            for init_req in actions.sends.worker_initializations.into_requests() {
                queue.push_back(KeyedEvent::WorkerInitialization(
                    init_req.resolve(WorkerInitializationOutcome::ReadyForStartup),
                ));
            }
            for start_req in actions.sends.worker_startups.into_requests() {
                let started = start_req.started();
                let (_permit, _plan, grant) = start_req.into_parts();
                queue.push_back(KeyedEvent::WorkerStartupReported(started));
                queue.push_back(KeyedEvent::WorkerStartupReported(
                    grant.resolve(Ok(()), stamp),
                ));
            }
            for assign in actions.sends.worker_assignments.into_items() {
                let (_captured, settled) = settle_typed_assignment(assign);
                queue.push_back(KeyedEvent::AssignmentSettled(settled));
            }
            for prep in actions.sends.worker_preparations.into_items() {
                let (started, starting) = prep.start();
                queue.push_back(KeyedEvent::WorkerPreparationStarted(
                    SettledItem::Attempted(ItemSettlement::Accepted(started)),
                ));
                let ControlFlow::Break(done) =
                    starting.accept(WorkerSubmission::immediate(PoolSimWorker))
                else {
                    panic!("single role");
                };
                queue.push_back(KeyedEvent::WorkerPreparationReturned(done));
            }
            for sched in actions.sends.restart_schedules.into_items() {
                k_timers.insert(
                    sched.id.0,
                    (sched.id, sched.generation, stamp + sched.after),
                );
                queue.push_back(KeyedEvent::RestartScheduleSettled(SettledItem::Attempted(
                    ItemSettlement::Accepted(TimerScheduled {
                        id: sched.id,
                        generation: sched.generation,
                    }),
                )));
            }
            for cust in actions.sends.customer_outcomes.into_requests() {
                let msg = match cust {
                    CustomerDelivery::Logical { delivery }
                    | CustomerDelivery::RejectedLogical { delivery, .. } => delivery.message,
                    CustomerDelivery::Established { delivery }
                    | CustomerDelivery::RejectedEstablished { delivery, .. } => delivery.message,
                };
                k_outcomes.push(msg);
            }
        }
    };

    drain_kpool(
        &mut kpool,
        keyed_init.actions,
        t0,
        &mut k_workers,
        &mut k_timers,
        &mut k_outcomes,
        &mut k_next_addr,
    );
    let sole_worker_id = *k_workers.values().next().expect("sole worker");
    let k_cust_to = ReplyRoute::logical(logical_to::<KeyedOutcome<u16, usize, u64, u64>>(970));

    // Job 1 at t0 -> assigned immediately; Job 2 at t0+10ms -> queued (expires t0+60ms).
    let j1_act = kpool
        .receive(
            SimAddr(1),
            KeyedCommand::submit(
                SubmissionId::new(1),
                1,
                111_u64,
                k_cust_to.clone(),
                Admission::at(t0),
            ),
        )
        .expect("submit j1");
    drain_kpool(
        &mut kpool,
        j1_act,
        t0,
        &mut k_workers,
        &mut k_timers,
        &mut k_outcomes,
        &mut k_next_addr,
    );
    let j2_act = kpool
        .receive(
            SimAddr(1),
            KeyedCommand::submit(
                SubmissionId::new(2),
                2,
                222_u64,
                k_cust_to,
                Admission::at(t0 + Duration::from_millis(10)),
            ),
        )
        .expect("submit j2");
    drain_kpool(
        &mut kpool,
        j2_act,
        t0 + Duration::from_millis(10),
        &mut k_workers,
        &mut k_timers,
        &mut k_outcomes,
        &mut k_next_addr,
    );
    k_outcomes.clear();

    // Sole worker crashes at t0+30ms (entering 5s restart delay) -> Job 1 is requeued at front
    // with renewed deadline t0+80ms (> Job 2's t0+60ms!).
    let crash_act = kpool
        .transition(KeyedEvent::WorkerStopped(ChildStopped::new(
            sole_worker_id,
            Err(Crash::Panicked),
            t0 + Duration::from_millis(30),
        )))
        .expect("sole worker crash");
    drain_kpool(
        &mut kpool,
        crash_act,
        t0 + Duration::from_millis(30),
        &mut k_workers,
        &mut k_timers,
        &mut k_outcomes,
        &mut k_next_addr,
    );
    assert!(k_outcomes.is_empty());

    // At t0+60ms -> Job 2 (payload 222) MUST expire first, leaving Job 1 waiting until t0+80ms!
    let due_60 = k_timers
        .iter()
        .find(|(_, (_, _, fire_at))| *fire_at <= t0 + Duration::from_millis(60))
        .map(|(k, _)| *k)
        .expect("dwell timer armed for t0+60ms");
    let (tid60, tgen60, _) = k_timers.remove(&due_60).expect("timer 60");
    let el60 = kpool
        .transition(KeyedEvent::RestartElapsed(TimerElapsed::new(tid60, tgen60)))
        .expect("elapsed at 60ms");
    drain_kpool(
        &mut kpool,
        el60,
        t0 + Duration::from_millis(60),
        &mut k_workers,
        &mut k_timers,
        &mut k_outcomes,
        &mut k_next_addr,
    );
    assert_eq!(k_outcomes.len(), 1);
    assert!(matches!(
        &k_outcomes[0],
        KeyedOutcome::ReturnedQueued {
            payload: 222,
            reason: KeyedQueuedReturnReason::DwellExceeded,
            ..
        }
    ));
    k_outcomes.clear();

    // At t0+80ms -> Job 1 (payload 111) expires at its renewed deadline!
    let due_80 = k_timers
        .iter()
        .find(|(_, (_, _, fire_at))| *fire_at <= t0 + Duration::from_millis(80))
        .map(|(k, _)| *k)
        .expect("dwell timer re-armed for t0+80ms");
    let (tid80, tgen80, _) = k_timers.remove(&due_80).expect("timer 80");
    let el80 = kpool
        .transition(KeyedEvent::RestartElapsed(TimerElapsed::new(tid80, tgen80)))
        .expect("elapsed at 80ms");
    drain_kpool(
        &mut kpool,
        el80,
        t0 + Duration::from_millis(80),
        &mut k_workers,
        &mut k_timers,
        &mut k_outcomes,
        &mut k_next_addr,
    );
    assert_eq!(k_outcomes.len(), 1);
    assert!(matches!(
        &k_outcomes[0],
        KeyedOutcome::ReturnedQueued {
            payload: 111,
            reason: KeyedQueuedReturnReason::DwellExceeded,
            ..
        }
    ));
}

#[derive(Debug, Eq, PartialEq)]
struct MsgStageWorker;

impl Protocol for MsgStageWorker {
    type Addr = SimAddr;
    type Msg = u32;
}

impl BehaviorBase for MsgStageWorker {
    type Base = Self;
    fn base(&self) -> &Self::Base {
        self
    }
}

impl Behavior for MsgStageWorker {
    type Protocol = Self;
    type Event = User<SimAddr, u32>;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

struct MsgStageWorkshop;

impl WorkerSource<StageRole, MsgStageWorker, ImmediateStartup> for MsgStageWorkshop {
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

#[test]
fn loop2_fixed_supervisor_mutant_kill_stale_attempts_startup_cap_and_roster_context() {
    let origin = Instant::now();

    // Part A: Strict StartupLimit(1) during step-by-step initial boot + spurious birth rejection
    // + declaration-order authorization (`awaits_birth`, `authorization_count`, `first_roster_position`).
    let lifecycle_to =
        logical_to::<FixedLifecycle<StageRole, MsgStageWorker, ImmediateStartup>>(981);
    let diagnostic_to = logical_to::<
        FixedDiagnostic<
            StageRole,
            MsgStageWorker,
            ImmediateStartup,
            MsgStageWorkshop,
            MixedReplies,
            MixedReplies,
        >,
    >(982);
    let roles_abg = OrderedRoles::new(StageRole::Alpha, [StageRole::Beta, StageRole::Gamma])
        .expect("three roles");
    let sup_def = roster_new(
        |_role: &StageRole| WorkerSubmission::immediate(MsgStageWorker),
        roles_abg,
        RosterConfig {
            startup: StartupLimit::new(1).expect("strict startup limit 1"),
            recovery: Recovery::permanent(
                MsgStageWorkshop,
                RosterRecoveryPolicy {
                    strategy: RosterStrategy::OneForOne,
                    limit: RestartLimit::new(10, Duration::from_secs(60)),
                    delay: RestartRelease::immediate(),
                },
            ),
            failure: FailureReaction::RetireMember,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(diagnostic_to),
        },
    )
    .publish_lifecycle(lifecycle_to)
    .status_by_address()
    .capabilities_by_address()
    .build()
    .unwrap_or_else(|_| panic!("builds"));

    let init = sup_def.initialize().unwrap_or_else(|_| panic!("inits"));
    let mut sup = init.behavior;
    let mut proxy_actors = Vec::new();
    let mut proxy_behaviors = Vec::new();
    let mut proxy_ids = Vec::new();
    let mut settlements = Vec::new();
    for (idx, created) in init.actions.creates.into_iter().enumerate() {
        let (id, p_def, kind) = created.into_parts();
        let actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
            addr: SimAddr(4_000 + idx as u64),
            epoch: id.get(),
        }));
        let p_beh = p_def.initialize().expect("p init").behavior;
        proxy_ids.push(id);
        proxy_actors.push(actor.clone());
        proxy_behaviors.push(p_beh);
        settlements.push(SettledItem::Attempted(ItemSettlement::Accepted(
            ChildCreationOutcome::Established(CommittedChild::new(id, kind, actor)),
        )));
    }
    let after_births = sup
        .transition(FixedSupervisorEvent::ProxyCreationsSettled(
            CreationsSettled::new(CreationSettlement::Settled(
                settlements.into_iter().collect(),
            )),
        ))
        .unwrap_or_else(|_| panic!("births settle"));

    // StartupLimit(1) MUST emit exactly ONE initial proxy_operation (for Alpha at position 0)!
    let mut ops_step1 = after_births.sends.proxy_operations.into_items();
    assert_eq!(
        ops_step1.len(),
        1,
        "StartupLimit(1) must authorize only Alpha initially"
    );
    let op_alpha = ops_step1.pop().expect("Alpha op");
    assert_eq!(op_alpha.creation(), proxy_ids[0]);

    // Settle Alpha's ProxyInputSettled BEFORE Alpha's ProxyOutcome::Initial arrives ->
    // Alpha STILL occupies the StartupLimit(1) slot (`authorization_count == 1`), so Beta MUST NOT start yet!
    let (_cid_a, ctrl_a, receipt_a) = settle_proxy_control(op_alpha, proxy_actors[0].clone());
    let after_alpha_input = sup
        .transition(FixedSupervisorEvent::ProxyInputSettled(
            SettledItem::Attempted(ItemSettlement::Accepted(receipt_a)),
        ))
        .unwrap_or_else(|_| panic!("Alpha input settled"));
    let premature_ops = after_alpha_input.sends.proxy_operations.into_items();
    assert!(
        premature_ops.is_empty(),
        "StartupLimit(1) must block Beta while Alpha awaits initial outcome"
    );

    // Spurious ProxyCreationsSettled while Operating MUST be rejected via `awaits_birth == false`!
    let bogus_actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
        addr: SimAddr(4_099),
        epoch: 99,
    }));
    let spurious_births = sup
        .transition(FixedSupervisorEvent::ProxyCreationsSettled(
            CreationsSettled::new(CreationSettlement::Settled(
                [
                    SettledItem::Attempted(ItemSettlement::Accepted(
                        ChildCreationOutcome::Established(CommittedChild::new(
                            proxy_ids[0],
                            behavior::CreationKind::Birth,
                            bogus_actor.clone(),
                        )),
                    )),
                    SettledItem::Attempted(ItemSettlement::Accepted(
                        ChildCreationOutcome::Established(CommittedChild::new(
                            proxy_ids[1],
                            behavior::CreationKind::Birth,
                            bogus_actor.clone(),
                        )),
                    )),
                    SettledItem::Attempted(ItemSettlement::Accepted(
                        ChildCreationOutcome::Established(CommittedChild::new(
                            proxy_ids[2],
                            behavior::CreationKind::Birth,
                            bogus_actor,
                        )),
                    )),
                ]
                .into_iter()
                .collect(),
            )),
        ))
        .unwrap_or_else(|_| panic!("spurious births diagnosed"));
    assert_eq!(spurious_births.sends.diagnostics.len(), 1);

    // Drive Alpha, then Beta, then Gamma to Ready one by one: verify Beta (pos 1) is authorized
    // strictly before Gamma (pos 2) (`first_roster_position`)!
    let drive_msg_proxy_ready =
        |p_beh: &mut Active<StableProxy<MsgStageWorker, ImmediateStartup>>,
         ctrl: ProxyControl<MsgStageWorker, ImmediateStartup>,
         addr_seed: u64|
         -> (
            CreationId,
            ReportToParent<ProxyOutcome<MsgStageWorker, ImmediateStartup>>,
        ) {
            let creating = p_beh.on(ctrl).expect("ctrl");
            let (wid, _wdef, wkind) = creating
                .creates
                .into_iter()
                .next()
                .expect("w birth")
                .into_parts();
            let wactor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
                addr: SimAddr(addr_seed),
                epoch: wid.get(),
            }));
            let init_act = p_beh
                .on(CreationsSettled::new(CreationSettlement::Settled(
                    [SettledItem::Attempted(ItemSettlement::Accepted(
                        ChildCreationOutcome::Established(CommittedChild::<
                            StopOnShutdown<MsgStageWorker>,
                            ChildHead,
                        >::new(
                            wid, wkind, wactor
                        )),
                    ))]
                    .into_iter()
                    .collect(),
                )))
                .expect("w created");
            let ireq = init_act
                .sends
                .worker_initializations
                .into_requests()
                .pop()
                .expect("ireq");
            let sact = p_beh
                .on(ireq.resolve(WorkerInitializationOutcome::ReadyForStartup))
                .expect("ires");
            let sreq = sact
                .sends
                .worker_startups
                .into_requests()
                .pop()
                .expect("sreq");
            let _st = p_beh.on(sreq.started()).expect("started");
            let (_perm, _plan, grant) = sreq.into_parts();
            let ract = p_beh.on(grant.resolve(Ok(()), origin)).expect("ready");
            let out = ract
                .sends
                .owner_outcomes
                .into_requests()
                .pop()
                .expect("ready outcome");
            (wid, out)
        };

    let (w_alpha, out_alpha) = drive_msg_proxy_ready(&mut proxy_behaviors[0], ctrl_a, 4_100);
    let after_alpha_ready = sup
        .transition(FixedSupervisorEvent::ProxyReported(ChildReport::from((
            proxy_ids[0],
            out_alpha,
            origin,
        ))))
        .unwrap_or_else(|_| panic!("Alpha ready"));
    let mut ops_step2 = after_alpha_ready.sends.proxy_operations.into_items();
    assert_eq!(ops_step2.len(), 1);
    let op_beta = ops_step2.pop().expect("Beta op");
    assert_eq!(
        op_beta.creation(),
        proxy_ids[1],
        "first_roster_position must authorize Beta before Gamma"
    );
    let (_cid_b, ctrl_b, receipt_b) = settle_proxy_control(op_beta, proxy_actors[1].clone());
    let b_in_act = sup
        .transition(FixedSupervisorEvent::ProxyInputSettled(
            SettledItem::Attempted(ItemSettlement::Accepted(receipt_b)),
        ))
        .unwrap_or_else(|_| panic!("Beta input settled"));
    assert_eq!(b_in_act.become_, Step::Continue);
    let (w_beta, out_beta) = drive_msg_proxy_ready(&mut proxy_behaviors[1], ctrl_b, 4_101);
    let after_beta_ready = sup
        .transition(FixedSupervisorEvent::ProxyReported(ChildReport::from((
            proxy_ids[1],
            out_beta,
            origin,
        ))))
        .unwrap_or_else(|_| panic!("Beta ready"));
    let mut ops_step3 = after_beta_ready.sends.proxy_operations.into_items();
    assert_eq!(ops_step3.len(), 1);
    let op_gamma = ops_step3.pop().expect("Gamma op");
    assert_eq!(op_gamma.creation(), proxy_ids[2]);
    let (_cid_g, ctrl_g, receipt_g) = settle_proxy_control(op_gamma, proxy_actors[2].clone());
    let g_in_act = sup
        .transition(FixedSupervisorEvent::ProxyInputSettled(
            SettledItem::Attempted(ItemSettlement::Accepted(receipt_g)),
        ))
        .unwrap_or_else(|_| panic!("Gamma input settled"));
    assert_eq!(g_in_act.become_, Step::Continue);
    let (w_gamma, out_gamma) = drive_msg_proxy_ready(&mut proxy_behaviors[2], ctrl_g, 4_102);
    let g_ready_act = sup
        .transition(FixedSupervisorEvent::ProxyReported(ChildReport::from((
            proxy_ids[2],
            out_gamma,
            origin,
        ))))
        .unwrap_or_else(|_| panic!("Gamma ready"));
    assert_eq!(g_ready_act.become_, Step::Continue);

    // Crash Alpha -> PreparingWorkers; Crash Gamma -> AwaitingRecovery.
    // While Gamma is in AwaitingRecovery:
    // 1) Deliver a user message to Gamma's empty proxy -> emits ProxyOutcome::Unavailable,
    //    which calls `RosterOwner::live_proxy_role` on `AwaitingRecovery` and publishes
    //    `FixedLifecycle::unavailable(StageRole::Gamma)` (NOT UnexpectedInput)!
    // 2) Complete Alpha's preparation -> Gamma's PrepareWorkers context MUST include all 3
    //    live proxies (`RosterOwner::live_proxies` on `AwaitingRecovery`)!
    // 3) Finish Gamma's preparation while Alpha holds the StartupLimit(1) replacement slot,
    //    then crash & prepare Beta so `owners` holds `[Alpha(replacing), Gamma(waiting), Beta(waiting)]`;
    //    when Alpha's replacement becomes Ready, `first_roster_position` MUST authorize Beta (pos 1)
    //    strictly before Gamma (pos 2)!
    let a_crash_act = proxy_behaviors[0]
        .on(ChildStopped::new(w_alpha, Err(Crash::Panicked), origin))
        .expect("a crash");
    let a_rep = a_crash_act
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("a stop rep");
    let a_prep_actions = sup
        .transition(FixedSupervisorEvent::ProxyReported(ChildReport::from((
            proxy_ids[0],
            a_rep,
            origin,
        ))))
        .unwrap_or_else(|_| panic!("a prep"));
    let mut a_preps = a_prep_actions.sends.worker_preparations.into_items();
    let a_prep = a_preps.pop().expect("a prep item");

    let g_crash_act = proxy_behaviors[2]
        .on(ChildStopped::new(w_gamma, Err(Crash::Panicked), origin))
        .expect("g crash");
    let g_rep = g_crash_act
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("g stop rep");
    let g_await_act = sup
        .transition(FixedSupervisorEvent::ProxyReported(ChildReport::from((
            proxy_ids[2],
            g_rep,
            origin,
        ))))
        .unwrap_or_else(|_| panic!("g awaiting recovery"));
    assert_eq!(g_await_act.become_, Step::Continue);

    let g_unavail_act = proxy_behaviors[2]
        .receive(SimAddr(77), 999_u32)
        .expect("msg to empty gamma proxy");
    let g_unavail_rep = g_unavail_act
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("unavailable outcome");
    let unavail_sup = sup
        .transition(FixedSupervisorEvent::ProxyReported(ChildReport::from((
            proxy_ids[2],
            g_unavail_rep,
            origin,
        ))))
        .unwrap_or_else(|_| panic!("supervisor handles unavailable from AwaitingRecovery"));
    assert!(
        unavail_sup.sends.diagnostics.is_empty(),
        "live_proxy_role must recognize AwaitingRecovery proxy and emit lifecycle instead of UnexpectedInput"
    );
    let mut unavail_lcs = unavail_sup.sends.lifecycle.into_iter();
    let first_unavail_lc = unavail_lcs.next().expect("one unavailable lifecycle");
    let extra_unavail_lc = unavail_lcs.next();
    assert!(extra_unavail_lc.is_none());
    let unavail_role_ok = first_unavail_lc
        .message
        .into_unavailable()
        .is_ok_and(|u| *u.role() == StageRole::Gamma);
    assert!(unavail_role_ok);

    let (a_p_started, mut a_p_starting) = a_prep.start();
    let (_, _, roster_ctx) = a_p_starting.source_role_and_context();
    assert_eq!(roster_ctx.iter().len(), 3);
    let ap_start_act = sup
        .transition(FixedSupervisorEvent::WorkerPreparationStarted(
            SettledItem::Attempted(ItemSettlement::Accepted(a_p_started)),
        ))
        .unwrap_or_else(|_| panic!("a prep start"));
    assert_eq!(ap_start_act.become_, Step::Continue);
    let ControlFlow::Break(a_p_done) =
        a_p_starting.accept(WorkerSubmission::immediate(MsgStageWorker))
    else {
        panic!("1 role");
    };
    let g_prep_actions = sup
        .transition(FixedSupervisorEvent::WorkerPreparationReturned(a_p_done))
        .unwrap_or_else(|_| panic!("a prep done -> Alpha replace op + Gamma prep emitted"));
    let mut a_rep_ops = g_prep_actions.sends.proxy_operations.into_items();
    let a_rep_op = a_rep_ops.pop().expect("Alpha replacement op");
    assert_eq!(a_rep_op.creation(), proxy_ids[0]);
    let (_cid_a2, ctrl_a2, receipt_a2) = settle_proxy_control(a_rep_op, proxy_actors[0].clone());
    let a2_in_act = sup
        .transition(FixedSupervisorEvent::ProxyInputSettled(
            SettledItem::Attempted(ItemSettlement::Accepted(receipt_a2)),
        ))
        .unwrap_or_else(|_| panic!("Alpha replace input settled"));
    assert_eq!(a2_in_act.become_, Step::Continue);

    let mut g_preps = g_prep_actions.sends.worker_preparations.into_items();
    let g_prep = g_preps.pop().expect("g prep");
    let (g_started, mut g_starting) = g_prep.start();
    let (_, &g_role, g_ctx) = g_starting.source_role_and_context();
    assert_eq!(g_role, StageRole::Gamma);
    assert_eq!(
        g_ctx.iter().len(),
        3,
        "live_proxies must include AwaitingRecovery and Online siblings"
    );
    let gp_start_act = sup
        .transition(FixedSupervisorEvent::WorkerPreparationStarted(
            SettledItem::Attempted(ItemSettlement::Accepted(g_started)),
        ))
        .unwrap_or_else(|_| panic!("g prep start"));
    assert_eq!(gp_start_act.become_, Step::Continue);
    let ControlFlow::Break(g_done) = g_starting.accept(WorkerSubmission::immediate(MsgStageWorker))
    else {
        panic!("1 role");
    };
    let g_waiting = sup
        .transition(FixedSupervisorEvent::WorkerPreparationReturned(g_done))
        .unwrap_or_else(|_| panic!("g admitted waiting behind Alpha's StartupLimit(1) slot"));
    assert!(g_waiting.sends.proxy_operations.is_empty());

    // Now crash & prepare Beta so `owners` holds `[Alpha(replacing), Gamma(waiting), Beta(waiting)]`.
    let b_crash_act = proxy_behaviors[1]
        .on(ChildStopped::new(w_beta, Err(Crash::Panicked), origin))
        .expect("b crash");
    let b_rep = b_crash_act
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("b stop rep");
    let b_prep_act = sup
        .transition(FixedSupervisorEvent::ProxyReported(ChildReport::from((
            proxy_ids[1],
            b_rep,
            origin,
        ))))
        .unwrap_or_else(|_| panic!("b prep emitted"));
    let mut b_preps = b_prep_act.sends.worker_preparations.into_items();
    let (b_started, b_starting) = b_preps.pop().expect("b prep").start();
    let bp_start_act = sup
        .transition(FixedSupervisorEvent::WorkerPreparationStarted(
            SettledItem::Attempted(ItemSettlement::Accepted(b_started)),
        ))
        .unwrap_or_else(|_| panic!("b prep start"));
    assert_eq!(bp_start_act.become_, Step::Continue);
    let ControlFlow::Break(b_done) = b_starting.accept(WorkerSubmission::immediate(MsgStageWorker))
    else {
        panic!("1 role");
    };
    let b_waiting = sup
        .transition(FixedSupervisorEvent::WorkerPreparationReturned(b_done))
        .unwrap_or_else(|_| panic!("b admitted waiting behind Alpha"));
    assert!(b_waiting.sends.proxy_operations.is_empty());

    // Complete Alpha's replacement -> `first_roster_position` MUST authorize Beta (pos 1) before Gamma (pos 2)!
    let (_w_alpha2, out_alpha2) = drive_msg_proxy_ready(&mut proxy_behaviors[0], ctrl_a2, 4_103);
    let after_a2_ready = sup
        .transition(FixedSupervisorEvent::ProxyReported(ChildReport::from((
            proxy_ids[0],
            out_alpha2,
            origin,
        ))))
        .unwrap_or_else(|_| panic!("Alpha replacement ready"));
    let mut next_waiting_ops = after_a2_ready.sends.proxy_operations.into_items();
    assert_eq!(next_waiting_ops.len(), 1);
    let next_waiting_op = next_waiting_ops.pop().expect("next op");
    assert_eq!(
        next_waiting_op.creation(),
        proxy_ids[1],
        "first_roster_position must authorize Beta (pos 1) ahead of Gamma (pos 2)"
    );

    // Part B: Stale WorkerAttempt rejection during RestForOne `Preparing` AND during `ShuttingDown`,
    // plus crashing ONLY downstream Gamma (`after_trigger[1]`) while Beta (`after_trigger[0]`) stays Online!
    let mut rig = FixedClusterRig::boot(
        OrderedRoles::new(StageRole::Alpha, [StageRole::Beta, StageRole::Gamma]).expect("3 roles"),
        3,
        Recovery::permanent(
            StageWorkshop,
            RosterRecoveryPolicy {
                strategy: RosterStrategy::RestForOne,
                limit: RestartLimit::new(12, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
            },
        ),
        FailureReaction::StopSupervisor,
        PreparationMode::Immediate,
        origin,
    );
    let r_proxies = rig.ordered_proxy_ids();
    let r_alpha = r_proxies[0];
    let r_beta = r_proxies[1];
    let r_gamma = r_proxies[2];

    // Crash Beta once in Immediate mode to capture Beta's stale `beta_attempt_v1` while advancing Beta to v2!
    let beta_stop_v1 = rig.emit_worker_crash_from_proxy(r_beta, origin + Duration::from_millis(5));
    let ProxyOutcome::WorkerStopped {
        worker: beta_attempt_v1,
        stopped: beta_child_stop_v1,
    } = &beta_stop_v1.report
    else {
        panic!("expected WorkerStopped");
    };
    let stale_beta_attempt = beta_attempt_v1.clone();
    let stale_beta_stopped = *beta_child_stop_v1;
    let b_rec = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(beta_stop_v1))
        .unwrap_or_else(|_| panic!("Beta v1 recovers to v2"));
    rig.settle_supervisor_actions(b_rec);
    assert!(rig.diagnostics.is_empty());

    // Switch to Manual preparation and crash Alpha -> [Beta(v2), Gamma(v2)] enter `Preparing`!
    rig.preparation_mode = PreparationMode::Manual;
    let a_stop = rig.emit_worker_crash_from_proxy(r_alpha, origin + Duration::from_millis(10));
    let a_act = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(a_stop))
        .unwrap_or_else(|_| panic!("Alpha triggers RestForOne Preparing"));
    rig.settle_supervisor_actions(a_act);
    let r_prep = rig.pending_preparations.pop_front().expect("batch prep");
    let (rp_started, rp_starting) = r_prep.start();
    let rps_act = rig
        .supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationStarted(
            SettledItem::Attempted(ItemSettlement::Accepted(rp_started)),
        ))
        .unwrap_or_else(|_| panic!("prep started"));
    rig.settle_supervisor_actions(rps_act);

    // 1) Replay stale `beta_attempt_v1` on `r_beta` during `Preparing` -> MUST emit UnexpectedInput!
    let stale_during_prep = ChildReport::new(
        r_beta,
        ProxyOutcome::WorkerStopped {
            worker: stale_beta_attempt.clone(),
            stopped: stale_beta_stopped,
        },
        origin + Duration::from_millis(11),
    );
    let stale_prep_act = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(stale_during_prep))
        .unwrap_or_else(|_| panic!("stale stop diagnosed"));
    rig.settle_supervisor_actions(stale_prep_act);
    assert_eq!(
        rig.diagnostics.len(),
        1,
        "stale WorkerAttempt during Preparing must be rejected as UnexpectedInput"
    );
    rig.diagnostics.clear();

    // 2) Crash ONLY Gamma (`after_trigger[1]`) while Beta (`after_trigger[0]`) stays Online!
    let g_only_stop = rig.emit_worker_crash_from_proxy(r_gamma, origin + Duration::from_millis(12));
    let g_only_act = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(g_only_stop))
        .unwrap_or_else(|_| panic!("Gamma stop accepted without touching Online Beta"));
    rig.settle_supervisor_actions(g_only_act);
    assert!(rig.diagnostics.is_empty());

    // Complete batch preparation -> Online Beta is replaced and Stopped Gamma is started cleanly!
    let ControlFlow::Continue(rp1) =
        rp_starting.accept(WorkerSubmission::immediate(StageWorker(401)))
    else {
        panic!("3 roles");
    };
    let ControlFlow::Continue(rp2) = rp1.accept(WorkerSubmission::immediate(StageWorker(402)))
    else {
        panic!("3 roles");
    };
    let ControlFlow::Break(rp_done) = rp2.accept(WorkerSubmission::immediate(StageWorker(403)))
    else {
        panic!("3rd completes");
    };
    let rpr_act = rig
        .supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationReturned(rp_done))
        .unwrap_or_else(|_| panic!("batch prep returned"));
    rig.settle_supervisor_actions(rpr_act);
    assert!(rig.diagnostics.is_empty());

    // 3) Begin FixedCommand::Shutdown while Beta is Ready (with v3), and BEFORE settling proxy
    //    shutdown operations, send stale `beta_attempt_v1` -> MUST emit UnexpectedInput!
    let shut_cmd = <TestFixedEvent as UserEvent>::user(SimAddr(1), FixedCommand::shutdown());
    let shut_started = rig
        .supervisor
        .transition(shut_cmd)
        .unwrap_or_else(|_| panic!("shutdown begins"));
    let stale_during_shut = ChildReport::new(
        r_beta,
        ProxyOutcome::WorkerStopped {
            worker: stale_beta_attempt,
            stopped: stale_beta_stopped,
        },
        origin + Duration::from_millis(20),
    );
    let stale_shut_act = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(stale_during_shut))
        .unwrap_or_else(|_| panic!("stale stop during shutdown diagnosed"));
    rig.settle_supervisor_actions(stale_shut_act);
    assert_eq!(
        rig.diagnostics.len(),
        1,
        "stale WorkerAttempt during ShuttingDown must be rejected as UnexpectedInput"
    );
    rig.diagnostics.clear();
    rig.settle_supervisor_actions(shut_started);
    assert_eq!(rig.last_step, Step::Stop(Stopped));
}

// ============================================================================
// 18. Loop 2 Failing Defect Witnesses (`red_witness_loop2_*`) — Kept Failing
//     in Place for Loop 3 Blue-Team Remediation
// ============================================================================

/// [LOOP2-BUG-1] `CircuitBreaker` shares one `TimerId` between `attempt_leases`
/// and `schedules` (open-circuit reset cooldowns) and computes `lease_of` using
/// only the *current* turn's `next_reset()`. When `threshold >= 2`, `BreakerAttempt(0)`
/// is leased as `TimerGeneration(0)`. After `BreakerAttempt(0)` and `BreakerAttempt(1)`
/// fail quickly, the circuit opens at `BreakerPhase::Open { generation: TimerGeneration(0) }`
/// with a 60s reset cooldown — and `BreakerAttempt(0)`'s still-in-flight 50ms
/// `TimerGeneration(0)` lease timer arrives and **forges the 60s open-circuit reset**,
/// prematurely transitioning `Open` to `Probing`!
#[test]
fn red_witness_loop2_circuit_breaker_stale_attempt_lease_forges_open_reset_cooldown() {
    type BreakerReplyProto = MessageProtocol<SimAddr, BreakerOutcome>;
    type TestBreaker = CircuitBreaker<SimAddr, Recipient<BreakerReplyProto>>;

    let mut breaker = TestBreaker::new(
        NonZeroU32::new(2).expect("threshold 2"),
        Duration::from_secs(60),
        TimerId(51),
    )
    .expect("valid breaker")
    .with_attempt_lease(Duration::from_millis(50))
    .expect("50ms attempt lease")
    .initialize()
    .expect("breaker initializes")
    .behavior;

    // 1. Caller 0 is admitted (BreakerAttempt(0)) and receives a 50ms attempt lease.
    let admit0 = breaker
        .receive(
            SimAddr(10),
            BreakerMessage::Admit {
                reply_to: logical_to(10),
            },
        )
        .expect("admit 0");
    let lease0 = admit0.sends.attempt_leases.as_slice()[0];

    // 2. Caller 0 fails immediately at 1ms (its 50ms lease0 remains pending in Timers).
    let _fail0 = breaker
        .receive(
            SimAddr(10),
            BreakerMessage::Failed {
                attempt: BreakerAttempt(0),
            },
        )
        .expect("fail 0");

    // 3. Caller 1 is admitted (BreakerAttempt(1)) and fails immediately at 2ms ->
    //    opens the circuit at `Open { generation: TimerGeneration(0) }` for 60 seconds!
    let _admit1 = breaker
        .receive(
            SimAddr(11),
            BreakerMessage::Admit {
                reply_to: logical_to(11),
            },
        )
        .expect("admit 1");
    let fail1 = breaker
        .receive(
            SimAddr(11),
            BreakerMessage::Failed {
                attempt: BreakerAttempt(1),
            },
        )
        .expect("fail 1 opens circuit");
    assert_eq!(
        fail1.sends.replies[0].message,
        BreakerOutcome::Opened {
            attempt: BreakerAttempt(1),
            generation: TimerGeneration(0),
        }
    );

    // 4. At 50ms (59.95s BEFORE the 60s reset cooldown!), Caller 0's stale attempt lease
    //    fires. It MUST be ignored as stale timer evidence and keep the circuit Open!
    let _stale_lease = breaker
        .on_path(TimerElapsed::new(lease0.id, lease0.generation))
        .expect("stale attempt 0 lease delivered");

    let current_phase = breaker.definition().phase();
    let remained_open = matches!(
        current_phase,
        BreakerPhase::Open {
            generation: TimerGeneration(0),
        }
    );
    let became_probing = matches!(
        current_phase,
        BreakerPhase::Probing {
            phase: ProbePhase::Available,
            ..
        }
    );
    assert!(
        remained_open,
        "[LOOP2-BUG-1] stale attempt_lease timer from already-failed BreakerAttempt(0) ({lease0:?}) collided with Open(TimerGeneration(0)) reset timer and prematurely half-opened the circuit 59.95s before reset_after (became_probing={became_probing})"
    );
}

/// [LOOP2-BUG-2] When `threshold == 1`, `CircuitBreaker::lease_of` maps `BreakerAttempt(0)`
/// to `TimerGeneration(u64::MAX)` (because `attempt.0 == 0` collides with `next_reset == 0`),
/// AND after `BreakerAttempt(0)` fails and the 10ms reset elapses, `lease_of` **also** maps
/// probe `BreakerAttempt(1)` to the exact same `TimerGeneration(u64::MAX)` (because
/// `attempt.0 == 1` collides with `next_reset == 1`)! When `BreakerAttempt(0)`'s stale 30s
/// lease fires while probe `BreakerAttempt(1)` is running, it falsely kills live `BreakerAttempt(1)`!
#[test]
fn red_witness_loop2_circuit_breaker_stale_max_gen_lease_kills_live_probe_attempt() {
    type BreakerReplyProto = MessageProtocol<SimAddr, BreakerOutcome>;
    type TestBreaker = CircuitBreaker<SimAddr, Recipient<BreakerReplyProto>>;

    let mut breaker = TestBreaker::new(NonZeroU32::MIN, Duration::from_millis(10), TimerId(52))
        .expect("valid threshold-1 breaker")
        .with_attempt_lease(Duration::from_secs(30))
        .expect("30s attempt lease")
        .initialize()
        .expect("breaker initializes")
        .behavior;

    // 1. Caller 0 admitted -> leased for 30s; fails after 1ms -> opens circuit for 10ms.
    let admit0 = breaker
        .receive(
            SimAddr(10),
            BreakerMessage::Admit {
                reply_to: logical_to(10),
            },
        )
        .expect("admit 0");
    let lease0 = admit0.sends.attempt_leases.as_slice()[0];
    let fail0 = breaker
        .receive(
            SimAddr(10),
            BreakerMessage::Failed {
                attempt: BreakerAttempt(0),
            },
        )
        .expect("fail 0 opens reset 0");
    let reset0 = fail0.sends.schedules.as_slice()[0];

    // 2. 10ms reset elapses -> Probe Caller 1 is admitted (`BreakerAttempt(1)`) with a fresh 30s lease.
    let _half_open = breaker
        .on_path(TimerElapsed::new(reset0.id, reset0.generation))
        .expect("reset 0 elapsed");
    let admit_probe1 = breaker
        .receive(
            SimAddr(20),
            BreakerMessage::Admit {
                reply_to: logical_to(20),
            },
        )
        .expect("probe 1 admitted");
    assert_eq!(
        admit_probe1.sends.replies[0].message,
        BreakerOutcome::ProbeAdmitted {
            attempt: BreakerAttempt(1),
        }
    );

    // 3. Stale lease0 from already-failed BreakerAttempt(0) arrives while Probe Caller 1 is active!
    let stale_lease0 = breaker
        .on_path(TimerElapsed::new(lease0.id, lease0.generation))
        .expect("stale lease 0 delivered");
    let probe1_still_awaiting = matches!(
        breaker.definition().phase(),
        BreakerPhase::Probing {
            generation: TimerGeneration(0),
            phase: ProbePhase::Awaiting {
                attempt: BreakerAttempt(1),
                ..
            },
        }
    );
    let stale_replies: Vec<BreakerOutcome> = stale_lease0
        .sends
        .replies
        .into_iter()
        .map(|d| d.message)
        .collect();
    assert!(
        stale_replies.is_empty() && probe1_still_awaiting,
        "[LOOP2-BUG-2] stale u64::MAX lease from BreakerAttempt(0) collided with Probe BreakerAttempt(1)'s u64::MAX lease and killed live Probe Attempt 1: replies={stale_replies:?}, probe1_still_awaiting={probe1_still_awaiting}"
    );
}

/// [LOOP2-BUG-3] Under `RosterStrategy::RestForOne` + `Recovery::permanent`, when a
/// downstream role (`Beta`, index 1) crashes first and checks out `WorkerSource`
/// (`PreparingWorkers`), upstream role `Alpha` (index 0) is NOT in `Beta`'s `RestForOne`
/// group and stays `Online`. If `Alpha`'s worker crashes while `WorkerSource` is busy
/// preparing `Beta`, `FixedSupervisor` (`roster/mod.rs:1147-1153`) rejects `Alpha`'s
/// genuine worker stop as `FixedDiagnostic::UnexpectedInput` and strands `Alpha` permanently
/// dead in `MemberStatus::Empty`!
#[test]
fn red_witness_loop2_fixed_rest_for_one_independent_stop_during_preparing_workers() {
    let roles = OrderedRoles::new(StageRole::Alpha, [StageRole::Beta]).expect("two roles");
    let policy = RosterRecoveryPolicy {
        strategy: RosterStrategy::RestForOne,
        limit: RestartLimit::new(6, Duration::from_secs(60)),
        delay: RestartRelease::immediate(),
    };
    let origin = Instant::now();
    let mut rig = FixedClusterRig::boot(
        roles,
        2,
        Recovery::permanent(StageWorkshop, policy),
        FailureReaction::StopSupervisor,
        PreparationMode::Manual,
        origin,
    );

    let proxy_ids = rig.ordered_proxy_ids();
    let alpha_proxy = proxy_ids[0];
    let beta_proxy = proxy_ids[1];

    // 1. Downstream Beta (index 1) crashes first -> RestForOne prepares ONLY Beta, leaving
    //    upstream Alpha (index 0) Online while StageWorkshop is checked out.
    let beta_stop = rig.emit_worker_crash_from_proxy(beta_proxy, origin);
    let beta_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(beta_stop))
        .unwrap_or_else(|_| panic!("Beta crash begins RestForOne preparation"));
    rig.settle_supervisor_actions(beta_acted);
    assert_eq!(rig.pending_preparations.len(), 1);

    // 2. While StageWorkshop is busy preparing Beta, upstream Online Alpha crashes!
    let alpha_stop =
        rig.emit_worker_crash_from_proxy(alpha_proxy, origin + Duration::from_millis(5));
    let alpha_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(alpha_stop))
        .unwrap_or_else(|_| panic!("Alpha stop transition succeeds"));
    rig.settle_supervisor_actions(alpha_acted);

    // 3. Complete all pending preparations once StageWorkshop returns.
    rig.preparation_mode = PreparationMode::Immediate;
    while let Some(prep) = rig.pending_preparations.pop_front() {
        let (started, starting) = prep.start();
        let s_act = rig
            .supervisor
            .transition(FixedSupervisorEvent::WorkerPreparationStarted(
                SettledItem::Attempted(ItemSettlement::Accepted(started)),
            ))
            .unwrap_or_else(|_| panic!("prep started"));
        rig.settle_supervisor_actions(s_act);
        let finished = match starting.accept(WorkerSubmission::immediate(StageWorker(501))) {
            ControlFlow::Break(done) => done,
            ControlFlow::Continue(mut more) => loop {
                match more.accept(WorkerSubmission::immediate(StageWorker(502))) {
                    ControlFlow::Break(done) => break done,
                    ControlFlow::Continue(rest) => more = rest,
                }
            },
        };
        let r_act = rig
            .supervisor
            .transition(FixedSupervisorEvent::WorkerPreparationReturned(finished))
            .unwrap_or_else(|_| panic!("prep returned"));
        rig.settle_supervisor_actions(r_act);
    }

    let unexpected_count = rig.diagnostics.len();
    let snapshot = rig.query_snapshot();
    let ready_count = snapshot
        .members
        .iter()
        .filter(|m| matches!(m, MemberStatus::Ready { .. }))
        .count();
    assert!(
        unexpected_count == 0 && ready_count == 2,
        "[LOOP2-BUG-3] FixedSupervisor RestForOne rejected upstream Alpha's real worker crash while StageWorkshop was preparing Beta (unexpected_diagnostics={unexpected_count}, ready_count={ready_count}/2), stranding Alpha permanently dead in Empty!"
    );
}

/// [LOOP2-BUG-4] Under `RosterStrategy::OneForOne` + `Recovery::permanent`, if `Beta`'s
/// initial worker reaches `Ready` inside `StableProxy` and immediately crashes *before*
/// `Beta`'s `ProxyInputSettled` publishes `Beta`'s readiness (`InitialProxyDecision::Ready(beta, Some(stopped))`),
/// while sibling `Alpha` is holding `WorkerSource` in `PreparingWorkers`, `roster/mod.rs:1150`
/// matches `(ReadinessPublication::Pending, _) => self.return_worker_stop(stopped.reject())`,
/// rejecting `Beta`'s real worker stop with `UnexpectedInput` and stranding `Beta` permanently
/// dead in `MemberStatus::Empty` instead of queuing `Beta` in `AwaitingRecovery`!
#[test]
fn red_witness_loop2_fixed_initial_stop_before_readiness_publication_while_source_busy() {
    let origin = Instant::now();
    let lifecycle_to = logical_to::<FixedLifecycle<StageRole, StageWorker, ImmediateStartup>>(985);
    let diagnostic_to = logical_to::<
        FixedDiagnostic<
            StageRole,
            StageWorker,
            ImmediateStartup,
            StageWorkshop,
            MixedReplies,
            MixedReplies,
        >,
    >(986);
    let sup_def = roster_new(
        |_role: &StageRole| WorkerSubmission::immediate(StageWorker(1)),
        OrderedRoles::new(StageRole::Alpha, [StageRole::Beta]).expect("two roles"),
        RosterConfig {
            startup: StartupLimit::new(2).expect("startup 2"),
            recovery: Recovery::permanent(
                StageWorkshop,
                RosterRecoveryPolicy {
                    strategy: RosterStrategy::OneForOne,
                    limit: RestartLimit::new(6, Duration::from_secs(60)),
                    delay: RestartRelease::immediate(),
                },
            ),
            failure: FailureReaction::StopSupervisor,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(diagnostic_to),
        },
    )
    .publish_lifecycle(lifecycle_to)
    .status_by_address()
    .capabilities_by_address()
    .build()
    .unwrap_or_else(|_| panic!("builds"));

    let init = sup_def.initialize().unwrap_or_else(|_| panic!("inits"));
    let mut sup = init.behavior;
    let mut proxy_ids = Vec::new();
    let mut proxy_actors = Vec::new();
    let mut proxy_behaviors = Vec::new();
    let mut birth_settlements = Vec::new();
    for (idx, created) in init.actions.creates.into_iter().enumerate() {
        let (id, p_def, kind) = created.into_parts();
        let actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
            addr: SimAddr(4_500 + idx as u64),
            epoch: id.get(),
        }));
        proxy_ids.push(id);
        proxy_actors.push(actor.clone());
        proxy_behaviors.push(p_def.initialize().expect("p init").behavior);
        birth_settlements.push(SettledItem::Attempted(ItemSettlement::Accepted(
            ChildCreationOutcome::Established(CommittedChild::new(id, kind, actor)),
        )));
    }
    let after_births = sup
        .transition(FixedSupervisorEvent::ProxyCreationsSettled(
            CreationsSettled::new(CreationSettlement::Settled(
                birth_settlements.into_iter().collect(),
            )),
        ))
        .unwrap_or_else(|_| panic!("births settle"));
    let mut init_ops = after_births.sends.proxy_operations.into_items();
    let op_beta = init_ops.pop().expect("Beta op");
    let op_alpha = init_ops.pop().expect("Alpha op");

    // 1. Settle Alpha's input + initial Ready -> Alpha is Online, then Alpha crashes and checks out StageWorkshop!
    let (_ca, ctrl_a, receipt_a) = settle_proxy_control(op_alpha, proxy_actors[0].clone());
    let a_in_settled = sup
        .transition(FixedSupervisorEvent::ProxyInputSettled(
            SettledItem::Attempted(ItemSettlement::Accepted(receipt_a)),
        ))
        .unwrap_or_else(|_| panic!("Alpha input settled"));
    assert_eq!(a_in_settled.become_, Step::Continue);
    let boot_stage_proxy = |p_beh: &mut Active<StableProxy<StageWorker, ImmediateStartup>>,
                            ctrl: ProxyControl<StageWorker, ImmediateStartup>,
                            seed: u64| {
        let cr = p_beh.on(ctrl).expect("ctrl");
        let (wid, _def, wkind) = cr.creates.into_iter().next().expect("w").into_parts();
        let wact = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
            addr: SimAddr(seed),
            epoch: wid.get(),
        }));
        let ia = p_beh
            .on(CreationsSettled::new(CreationSettlement::Settled(
                [SettledItem::Attempted(ItemSettlement::Accepted(
                    ChildCreationOutcome::Established(CommittedChild::<
                        StopOnShutdown<StageWorker>,
                        ChildHead,
                    >::new(wid, wkind, wact)),
                ))]
                .into_iter()
                .collect(),
            )))
            .expect("w birth");
        let ir = ia
            .sends
            .worker_initializations
            .into_requests()
            .pop()
            .expect("ir");
        let sa = p_beh
            .on(ir.resolve(WorkerInitializationOutcome::ReadyForStartup))
            .expect("ires");
        let sr = sa.sends.worker_startups.into_requests().pop().expect("sr");
        let st_act = p_beh.on(sr.started()).expect("st");
        assert_eq!(st_act.become_, Step::Continue);
        let (_perm, _plan, grant) = sr.into_parts();
        let ra = p_beh.on(grant.resolve(Ok(()), origin)).expect("ready");
        let out = ra
            .sends
            .owner_outcomes
            .into_requests()
            .pop()
            .expect("ready report");
        (wid, out)
    };
    let (w_alpha, out_alpha) = boot_stage_proxy(&mut proxy_behaviors[0], ctrl_a, 4_510);
    let a_online_act = sup
        .transition(FixedSupervisorEvent::ProxyReported(ChildReport::from((
            proxy_ids[0],
            out_alpha,
            origin,
        ))))
        .unwrap_or_else(|_| panic!("Alpha Online"));
    assert_eq!(a_online_act.become_, Step::Continue);
    let a_crash = proxy_behaviors[0]
        .on(ChildStopped::new(w_alpha, Err(Crash::Panicked), origin))
        .expect("Alpha crashes");
    let a_stop_rep = a_crash
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("Alpha stop report");
    let a_prep_act = sup
        .transition(FixedSupervisorEvent::ProxyReported(ChildReport::from((
            proxy_ids[0],
            a_stop_rep,
            origin,
        ))))
        .unwrap_or_else(|_| panic!("Alpha holds StageWorkshop"));
    assert_eq!(a_prep_act.sends.worker_preparations.len(), 1);

    // 2. Beta's StableProxy boots its worker to Ready AND its worker crashes BEFORE Beta's
    //    ProxyInputSettled reaches FixedSupervisor (`ReadinessPublication::Pending`)!
    let (_cb, ctrl_b, receipt_b) = settle_proxy_control(op_beta, proxy_actors[1].clone());
    let (w_beta, out_beta) = boot_stage_proxy(&mut proxy_behaviors[1], ctrl_b, 4_511);
    let b_ret1 = sup
        .transition(FixedSupervisorEvent::ProxyReported(ChildReport::from((
            proxy_ids[1],
            out_beta,
            origin,
        ))))
        .unwrap_or_else(|_| panic!("Beta initial Ready retained before input receipt"));
    assert_eq!(b_ret1.become_, Step::Continue);
    let b_crash = proxy_behaviors[1]
        .on(ChildStopped::new(w_beta, Err(Crash::Panicked), origin))
        .expect("Beta worker crashes");
    let b_stop_rep = b_crash
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("Beta stop report");
    let b_ret2 = sup
        .transition(FixedSupervisorEvent::ProxyReported(ChildReport::from((
            proxy_ids[1],
            b_stop_rep,
            origin,
        ))))
        .unwrap_or_else(|_| panic!("Beta early stop retained before input receipt"));
    assert_eq!(b_ret2.become_, Step::Continue);

    // 3. Now Beta's ProxyInputSettled arrives while StageWorkshop is busy with Alpha!
    let beta_settled = sup
        .transition(FixedSupervisorEvent::ProxyInputSettled(
            SettledItem::Attempted(ItemSettlement::Accepted(receipt_b)),
        ))
        .unwrap_or_else(|_| panic!("Beta input settled"));
    let diag_count = beta_settled.sends.diagnostics.len();
    assert_eq!(
        diag_count, 0,
        "[LOOP2-BUG-4] OneForOne FixedSupervisor rejected Beta's retained initial WorkerStopped (ReadinessPublication::Pending) while StageWorkshop was busy as UnexpectedInput, stranding Beta permanently Empty!"
    );
}

/// [LOOP2-BUG-5] When `WorkerSource` IS available (`RecoveryChoice::Prepare`) under
/// `RosterStrategy::RestForOne` (or `OneForAll`) because a downstream peer (`Beta`) already
/// finished `WorkerPreparation` and is sitting in `RecoveryRosterOwner::Admitted` waiting on
/// its restart backoff timer, an upstream crash of `Alpha` causes `stopped.begin_recovery`
/// to return `Err` (since `Beta` is in `Admitted`, not `Online`), and `roster/mod.rs:1168`
/// calls **`stopped.decline()`** — which puts dead, workerless `Alpha` BACK into
/// `RosterOwner::Online`, permanently lying in `FixedSnapshot` (`MemberStatus::Ready`) and
/// `CapabilityResult::Ready` when `Alpha`'s `StableProxy` has NO live worker!
#[test]
fn red_witness_loop2_fixed_declined_group_recovery_leaves_dead_proxy_claiming_ready() {
    let roles = OrderedRoles::new(StageRole::Alpha, [StageRole::Beta]).expect("two roles");
    let policy = RosterRecoveryPolicy {
        strategy: RosterStrategy::RestForOne,
        limit: RestartLimit::new(6, Duration::from_secs(60)),
        delay: RestartRelease::constant(Duration::from_secs(5)).expect("5s delay"),
    };
    let origin = Instant::now();
    let mut rig = FixedClusterRig::boot(
        roles,
        2,
        Recovery::permanent(StageWorkshop, policy),
        FailureReaction::StopSupervisor,
        PreparationMode::Immediate,
        origin,
    );

    let proxy_ids = rig.ordered_proxy_ids();
    let alpha_proxy = proxy_ids[0];
    let beta_proxy = proxy_ids[1];

    // 1. Beta crashes -> Immediate preparation finishes and returns StageWorkshop to Available,
    //    while Beta sits in RecoveryRosterOwner::Admitted waiting on its 5s restart timer!
    let beta_stop = rig.emit_worker_crash_from_proxy(beta_proxy, origin);
    let beta_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(beta_stop))
        .unwrap_or_else(|_| panic!("Beta enters Admitted 5s backoff"));
    rig.settle_supervisor_actions(beta_acted);

    // 2. While Beta is waiting on its 5s timer (StageWorkshop is Available!), Alpha crashes!
    //    Alpha's StableProxy now has `current_worker == None` (NO live worker!).
    let alpha_stop =
        rig.emit_worker_crash_from_proxy(alpha_proxy, origin + Duration::from_millis(10));
    let alpha_acted = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(alpha_stop))
        .unwrap_or_else(|_| panic!("Alpha stop transition"));
    rig.settle_supervisor_actions(alpha_acted);

    // Advance clock past Beta's 5s backoff timer.
    rig.fire_due_timers(origin + Duration::from_secs(6));

    let alpha_proxy_has_live_worker = rig
        .proxies
        .get(&alpha_proxy.get())
        .and_then(|cell| cell.current_worker)
        .is_some();
    let snapshot = rig.query_snapshot();
    let supervisor_claims_alpha_ready = matches!(snapshot.members[0], MemberStatus::Ready { .. });
    let alpha_cap = rig.query_capability(StageRole::Alpha);
    let capability_claims_alpha_ready = matches!(alpha_cap, CapabilityResult::Ready { .. });

    assert!(
        !(supervisor_claims_alpha_ready && !alpha_proxy_has_live_worker)
            && !(capability_claims_alpha_ready && !alpha_proxy_has_live_worker)
            && alpha_proxy_has_live_worker
            && rig.diagnostics.is_empty(),
        "[LOOP2-BUG-5] stopped.decline() put dead workerless Alpha back into RosterOwner::Online: supervisor_claims_ready={supervisor_claims_alpha_ready}, capability_claims_ready={capability_claims_alpha_ready}, alpha_proxy_has_live_worker={alpha_proxy_has_live_worker}, unexpected_diagnostics={}",
        rig.diagnostics.len()
    );
}

/// [LOOP2-BUG-6] When a `DynamicSupervisor` proxy child stops *before* its own
/// `CreationsSettled` arrives (the exact async race handled by `FixedSupervisor::early_exits`
/// and `StableProxy` `TRAP-F2-15`), `DynamicSupervisor::accept_unrequested_proxy_stop`
/// (`directory/mod.rs:2387`) hits `phase => phase` on `DynamicEntryPhase::CreatingProxy`,
/// discarding the `ChildStopped` fact! When `CreationsSettled` then commits the dead proxy
/// and `ProxyOperation::start` rejects with `ClosedControlLane`, `"alpha"` wedges forever in
/// `DynamicEntryPhase::Retiring { stopped: None }` and permanently leaks its `EntryCapacity(1)` slot!
#[test]
fn red_witness_loop2_dynamic_supervisor_early_proxy_stop_before_creations_settled() {
    let lifecycle_to =
        logical_to::<DynamicLifecycle<&'static str, StageWorker, ImmediateStartup>>(940);
    let diagnostic_to =
        logical_to::<DynamicDiagnostic<&'static str, StageWorker, ImmediateStartup>>(941);
    let initialized =
        dynamic_new::<&'static str, StageWorker, ImmediateStartup, _, _>(DynamicConfig {
            entries: EntryCapacity::new(1).expect("capacity 1"),
            startup: StartupLimit::new(1).expect("startup 1"),
            exit: UnexpectedExit::Retire,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            lifecycle: lifecycle_to,
            diagnostics: DiagnosticDisposition::deliver_to(diagnostic_to),
        })
        .replies_by_address()
        .initialize()
        .unwrap_or_else(|_| panic!("dynamic supervisor initializes"));

    let mut supervisor = initialized.behavior;
    let now = Instant::now();

    // 1. Start "alpha" -> emits proxy creation `proxy_id` (`CreatingProxy`).
    let starting = supervisor
        .receive(
            SimAddr(1),
            DynamicCommand::Start {
                key: "alpha",
                submission: WorkerSubmission::immediate(StageWorker(1)),
                reply_to: ReplyRoute::logical(logical_to(942)),
            },
        )
        .unwrap_or_else(|_| panic!("start accepted"));
    let created = starting.creates.into_iter().next().expect("proxy creation");
    let (proxy_id, _proxy_def, kind) = created.into_parts();

    // 2. Newly spawned proxy exits early (`ChildStopped(proxy_id)` arrives BEFORE `CreationsSettled`).
    let _early_stop = supervisor
        .transition(DynamicSupervisorEvent::ProxyStopped(ChildStopped::new(
            proxy_id,
            Err(Crash::Panicked),
            now,
        )))
        .unwrap_or_else(|_| panic!("early proxy stop delivered"));

    // 3. `CreationsSettled` arrives for `proxy_id`, and any emitted `ProxyOperation` to the
    //    already-dead proxy rejects with `ClosedControlLane`.
    let proxy_actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
        addr: SimAddr(640),
        epoch: 1,
    }));
    let after_birth = supervisor
        .on(CreationsSettled::new(CreationSettlement::Settled(
            [SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::Established(CommittedChild::new(proxy_id, kind, proxy_actor)),
            ))]
            .into_iter()
            .collect(),
        )))
        .unwrap_or_else(|_| panic!("proxy creation settled"));

    for op in after_birth.sends.proxy_operations.into_items() {
        let mut dead_host = ProxyControlHost::<StageWorker, ImmediateStartup> {
            proxy: None,
            admitted: None,
        };
        let mut progress = Some(InterpretationProgress::Original(op));
        ProxyOperation::settle(&mut progress, &mut dead_host);
        let Some(InterpretationProgress::Completed(completed)) = progress else {
            panic!("rejected proxy op completes");
        };
        let rejected_settled = supervisor
            .on(SettledItem::Attempted(completed.into_settlement()))
            .unwrap_or_else(|_| panic!("rejected op settled"));
        assert_eq!(rejected_settled.become_, Step::Continue);
    }

    // 4. Query "alpha": must be retired (`Unknown`), NOT wedged forever in `Retiring`!
    let query_actions = supervisor
        .receive(
            SimAddr(1),
            DynamicCommand::Query {
                key: "alpha",
                reply_to: ReplyRoute::logical(logical_to(943)),
            },
        )
        .unwrap_or_else(|_| panic!("query succeeds"));
    let deliveries = query_actions.sends.query_replies.into_deliveries();
    let query_reply = match &deliveries[0] {
        ReplyDelivery::Logical(d) => &d.message,
        ReplyDelivery::Established(d) => &d.message,
    };
    let is_retired = matches!(query_reply, QueryReply::Unknown { key: "alpha" });
    let wedged_retiring = matches!(
        query_reply,
        QueryReply::Known {
            key: "alpha",
            status: DynamicStatus::Retiring,
        }
    );
    assert!(
        is_retired,
        "[LOOP2-BUG-6] DynamicSupervisor lost early ProxyStopped during CreatingProxy and wedged \"alpha\" forever (wedged_retiring={wedged_retiring}), leaking EntryCapacity(1)"
    );
}

/// [LOOP2-BUG-7] When an application wrapped in `shutdown_after_children` creates post-init
/// dynamic children via `CreateChild::birth` that complete their work and stop cleanly
/// (`Exit::Normal`) *before* owner shutdown begins, `ChildShutdownPlan` never prunes stopped
/// children from `RoleChildren::established` (unbounded `O(total births)` memory leak),
/// `HeterogeneousShutdownCoordinator` rejects their runtime `ChildStopped` with
/// `UnexpectedChildStopped`, and at `ShutdownRequested` it issues `ShutdownChild` for already-dead
/// children (failing orderly shutdown with `ChildRejected(NotEstablished)` instead of stopping cleanly)!
#[tokio::test]
async fn red_witness_loop2_child_shutdown_plan_prunes_stopped_post_init_dynamic_children() {
    let app = DynamicChildApp::issue();
    let initial_store = app.initial_store;
    let gateway = app.gateway;
    let mut seq = CreationSequence::new();
    let _ = seq.issue();
    let _ = seq.issue();
    let _ = seq.issue();
    let ephemeral_store = seq.issue().expect("ephemeral dynamic store id");

    let initialized = shutdown_after_children(app)
        .shutdown_phase(StorePhaseRole)
        .shutdown_phase(GatewayPhaseRole)
        .finish()
        .initialize()
        .expect("shutdown plan wrapper initializes");

    let mut active = initialized.behavior;
    let mut recorder = ShutdownPlanRecorder::default();
    settle_recorder_sends(initialized.actions.sends, &mut recorder).await;
    while !recorder.queued_events.is_empty() {
        let ev = recorder.queued_events.remove(0);
        let next = active.transition(ev).expect("init creation settles");
        settle_recorder_sends(next.sends, &mut recorder).await;
    }

    // 1. Spawn a short-lived post-init dynamic child `ephemeral_store` via `CreateChild::birth`.
    let spawned = active
        .receive(
            MailAddr(1),
            DynamicChildAppMsg::SpawnEphemeralStore(ephemeral_store),
        )
        .expect("ephemeral child creation succeeds");
    assert_eq!(spawned.creates.len(), 1);
    settle_recorder_sends(spawned.sends, &mut recorder).await;
    while !recorder.queued_events.is_empty() {
        let ev = recorder.queued_events.remove(0);
        let next = active
            .transition(ev)
            .expect("ephemeral creation observation settles");
        settle_recorder_sends(next.sends, &mut recorder).await;
    }

    // 2. `ephemeral_store` finishes its job and stops cleanly BEFORE owner shutdown begins!
    recorder.exited_before_shutdown.push(ephemeral_store);
    let pre_shutdown_stop = active.on_path(ChildStopped::new(
        ephemeral_store,
        Ok(Exit::Normal),
        Instant::now(),
    ));
    let accepted_pre_shutdown_stop = pre_shutdown_stop.is_ok();
    if let Ok(stop_actions) = pre_shutdown_stop {
        settle_recorder_sends(stop_actions.sends, &mut recorder).await;
        while !recorder.queued_events.is_empty() {
            let ev = recorder.queued_events.remove(0);
            let next = active
                .transition(ev)
                .expect("updated plan after child stop settles");
            settle_recorder_sends(next.sends, &mut recorder).await;
        }
    }

    // 3. Initiate orderly owner shutdown: ONLY live `[initial_store, gateway]` may receive
    //    `ShutdownChild`, and orderly shutdown MUST reach `Step::Stop(Stopped)` without error!
    let draining = active
        .on(ShutdownRequested)
        .expect("shutdown requested accepted");
    let mut final_step = draining.become_;
    settle_recorder_sends(draining.sends, &mut recorder).await;
    let mut shutdown_failed = false;
    while !recorder.queued_events.is_empty() {
        let ev = recorder.queued_events.remove(0);
        match active.transition(ev) {
            Ok(next) => {
                final_step = next.become_;
                settle_recorder_sends(next.sends, &mut recorder).await;
            }
            Err(_) => {
                shutdown_failed = true;
                break;
            }
        }
    }

    assert!(
        accepted_pre_shutdown_stop
            && !shutdown_failed
            && recorder.requested_shutdowns == vec![initial_store, gateway]
            && final_step == Step::Stop(Stopped),
        "[LOOP2-BUG-7] ChildShutdownPlan leaked already-stopped post-init dynamic child {ephemeral_store:?} instead of pruning it: accepted_pre_shutdown_stop={accepted_pre_shutdown_stop}, shutdown_failed={shutdown_failed}, requested_shutdowns={:?} (expected {:?}), final_step={final_step:?}",
        recorder.requested_shutdowns,
        vec![initial_store, gateway]
    );
}

// ============================================================================
// 19. Loop 3 Exhaustive L3 CanonicalBfsExplorer State-Space Suites
// ============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum BreakerBfsStep {
    Admit,
    Succeeded(u64),
    Failed(u64),
    Timer { id: u64, generation: u64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum BreakerCanonicalPhase {
    ClosedIdle {
        consecutive_failures: u32,
    },
    ClosedAwaiting {
        consecutive_failures: u32,
        attempt: u64,
    },
    Open {
        generation: u64,
    },
    ProbingAvailable {
        generation: u64,
    },
    ProbingAwaiting {
        generation: u64,
        attempt: u64,
    },
    Exhausted,
}

impl BreakerCanonicalPhase {
    const fn awaited_attempt(self) -> Option<u64> {
        match self {
            Self::ClosedAwaiting { attempt, .. } | Self::ProbingAwaiting { attempt, .. } => {
                Some(attempt)
            }
            Self::ClosedIdle { .. }
            | Self::Open { .. }
            | Self::ProbingAvailable { .. }
            | Self::Exhausted => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct BreakerCanonicalNode {
    phase: BreakerCanonicalPhase,
    next_attempt: u64,
    emitted_resets: BTreeSet<(u64, u64)>,
    emitted_leases: BTreeSet<(u64, u64)>,
}

type BfsBreakerReplyProto = MessageProtocol<SimAddr, BreakerOutcome>;
type BfsBreaker = CircuitBreaker<SimAddr, Recipient<BfsBreakerReplyProto>>;

fn project_breaker_phase(
    phase: &BreakerPhase<Recipient<BfsBreakerReplyProto>>,
) -> BreakerCanonicalPhase {
    match phase {
        BreakerPhase::Closed(ClosedPhase::Idle {
            consecutive_failures,
        }) => BreakerCanonicalPhase::ClosedIdle {
            consecutive_failures: *consecutive_failures,
        },
        BreakerPhase::Closed(ClosedPhase::Awaiting {
            consecutive_failures,
            in_flight,
        }) => {
            assert_eq!(in_flight.len(), 1);
            let (&attempt, _) = in_flight.iter().next().expect("non-empty Awaiting");
            BreakerCanonicalPhase::ClosedAwaiting {
                consecutive_failures: *consecutive_failures,
                attempt: attempt.0,
            }
        }
        BreakerPhase::Open { generation } => BreakerCanonicalPhase::Open {
            generation: generation.0,
        },
        BreakerPhase::Probing {
            generation,
            phase: ProbePhase::Available,
        } => BreakerCanonicalPhase::ProbingAvailable {
            generation: generation.0,
        },
        BreakerPhase::Probing {
            generation,
            phase: ProbePhase::Awaiting { attempt, .. },
        } => BreakerCanonicalPhase::ProbingAwaiting {
            generation: generation.0,
            attempt: attempt.0,
        },
        BreakerPhase::Exhausted => BreakerCanonicalPhase::Exhausted,
    }
}

struct BreakerBfsRig {
    breaker: Active<BfsBreaker>,
    next_attempt: u64,
    emitted_resets: BTreeSet<(u64, u64)>,
    emitted_leases: BTreeSet<(u64, u64)>,
}

impl BreakerBfsRig {
    fn replay(threshold: NonZeroU32, trace: &[BreakerBfsStep]) -> Self {
        let breaker = BfsBreaker::new(threshold, Duration::from_secs(60), TimerId(51))
            .expect("valid breaker")
            .with_attempt_lease(Duration::from_millis(50))
            .expect("valid lease")
            .initialize()
            .expect("breaker initializes")
            .behavior;
        let mut rig = Self {
            breaker,
            next_attempt: 0,
            emitted_resets: BTreeSet::new(),
            emitted_leases: BTreeSet::new(),
        };
        for &step in trace {
            match rig.apply(step) {
                Ok(_) | Err(_) => {}
            }
        }
        rig
    }

    fn canonical(&self) -> BreakerCanonicalNode {
        BreakerCanonicalNode {
            phase: project_breaker_phase(self.breaker.definition().phase()),
            next_attempt: self.next_attempt,
            emitted_resets: self.emitted_resets.clone(),
            emitted_leases: self.emitted_leases.clone(),
        }
    }

    fn apply(
        &mut self,
        step: BreakerBfsStep,
    ) -> Result<
        (
            Vec<BreakerOutcome>,
            Vec<ScheduleAfter>,
            Vec<ScheduleAfter>,
            Step<Never, Stopped>,
        ),
        BreakerError,
    > {
        let outcome = match step {
            BreakerBfsStep::Admit => {
                let caller = 100 + self.next_attempt;
                self.breaker.receive(
                    SimAddr(caller),
                    BreakerMessage::Admit {
                        reply_to: logical_to(caller),
                    },
                )
            }
            BreakerBfsStep::Succeeded(attempt) => self.breaker.receive(
                SimAddr(10),
                BreakerMessage::Succeeded {
                    attempt: BreakerAttempt(attempt),
                },
            ),
            BreakerBfsStep::Failed(attempt) => self.breaker.receive(
                SimAddr(10),
                BreakerMessage::Failed {
                    attempt: BreakerAttempt(attempt),
                },
            ),
            BreakerBfsStep::Timer { id, generation } => self
                .breaker
                .on_path(TimerElapsed::new(TimerId(id), TimerGeneration(generation))),
        };
        match outcome {
            Ok(actions) => {
                let step_decision = actions.become_;
                let replies: Vec<BreakerOutcome> = actions
                    .sends
                    .replies
                    .into_iter()
                    .map(|d| d.message)
                    .collect();
                let schedules = actions.sends.schedules.into_requests();
                let leases = actions.sends.attempt_leases.into_requests();
                for reply in &replies {
                    if let BreakerOutcome::Admitted { attempt }
                    | BreakerOutcome::ProbeAdmitted { attempt } = reply
                    {
                        self.next_attempt = self.next_attempt.max(attempt.0 + 1);
                    }
                }
                for sched in &schedules {
                    self.emitted_resets.insert((sched.id.0, sched.generation.0));
                }
                for lease in &leases {
                    self.emitted_leases.insert((lease.id.0, lease.generation.0));
                }
                Ok((replies, schedules, leases, step_decision))
            }
            Err(err) => Err(err),
        }
    }
}

#[test]
fn bfs_explorer_circuit_breaker_all_timer_and_completion_interleavings() {
    const MAX_DEPTH: usize = 6;
    const LEASE_BIT: u64 = 1_u64 << 63;

    for raw_threshold in [1_u32, 2_u32] {
        let threshold = NonZeroU32::new(raw_threshold).expect("nonzero threshold");
        let root_rig = BreakerBfsRig::replay(threshold, &[]);
        let root_canonical = root_rig.canonical();

        let mut visited: BTreeSet<BreakerCanonicalNode> = BTreeSet::new();
        visited.insert(root_canonical);
        let mut queue: VecDeque<Vec<BreakerBfsStep>> = VecDeque::new();
        queue.push_back(Vec::new());
        let mut explored_transitions: usize = 0;

        while let Some(trace) = queue.pop_front() {
            let base_rig = BreakerBfsRig::replay(threshold, &trace);
            let pre_node = base_rig.canonical();

            let mut enabled: Vec<BreakerBfsStep> = Vec::new();
            enabled.push(BreakerBfsStep::Admit);
            for attempt in 0..=pre_node.next_attempt {
                enabled.push(BreakerBfsStep::Succeeded(attempt));
                enabled.push(BreakerBfsStep::Failed(attempt));
                // Unscheduled plain TimerGeneration(attempt.0) probe:
                enabled.push(BreakerBfsStep::Timer {
                    id: 51,
                    generation: attempt,
                });
            }
            for &(id, generation) in &pre_node.emitted_resets {
                enabled.push(BreakerBfsStep::Timer { id, generation });
                enabled.push(BreakerBfsStep::Timer { id: 99, generation });
            }
            for &(id, generation) in &pre_node.emitted_leases {
                enabled.push(BreakerBfsStep::Timer { id, generation });
                enabled.push(BreakerBfsStep::Timer { id: 99, generation });
            }
            enabled.sort();
            enabled.dedup();

            for step in enabled {
                explored_transitions += 1;
                let mut step_rig = BreakerBfsRig::replay(threshold, &trace);
                let result = step_rig.apply(step);
                let post_node = step_rig.canonical();

                match step {
                    BreakerBfsStep::Succeeded(attempt) | BreakerBfsStep::Failed(attempt) => {
                        if attempt == pre_node.next_attempt {
                            let expected = match step {
                                BreakerBfsStep::Succeeded(_) => BreakerCompletion::Succeeded {
                                    attempt: BreakerAttempt(attempt),
                                },
                                BreakerBfsStep::Failed(_) => BreakerCompletion::Failed {
                                    attempt: BreakerAttempt(attempt),
                                },
                                _ => unreachable!(),
                            };
                            assert_eq!(
                                result,
                                Err(BreakerError::UnexpectedCompletion(expected)),
                                "unadmitted attempt == next_attempt must fail with UnexpectedCompletion (trace={trace:?}, step={step:?})"
                            );
                            assert_eq!(
                                post_node, pre_node,
                                "UnexpectedCompletion must not mutate breaker state (trace={trace:?}, step={step:?})"
                            );
                        } else if pre_node.phase.awaited_attempt() != Some(attempt) {
                            let (replies, schedules, leases, step_decision) =
                                result.expect("past unawaited completion must be a clean no-op");
                            assert!(
                                replies.is_empty() && schedules.is_empty() && leases.is_empty(),
                                "past unawaited completion must emit zero effects (trace={trace:?}, step={step:?})"
                            );
                            assert_eq!(step_decision, Step::Continue);
                            assert_eq!(
                                post_node, pre_node,
                                "past unawaited completion must not mutate breaker state (trace={trace:?}, step={step:?})"
                            );
                        } else {
                            let (replies, _, _, step_decision) =
                                result.expect("awaited completion succeeds");
                            assert_eq!(step_decision, Step::Continue);
                            if let (
                                BreakerBfsStep::Failed(failed_attempt),
                                BreakerCanonicalPhase::ProbingAwaiting { generation, .. },
                            ) = (step, pre_node.phase)
                            {
                                assert_eq!(
                                    replies.as_slice(),
                                    &[BreakerOutcome::Opened {
                                        attempt: BreakerAttempt(failed_attempt),
                                        generation: TimerGeneration(generation + 1),
                                    }],
                                    "Probing failure must reopen circuit at generation + 1"
                                );
                            }
                        }
                    }
                    BreakerBfsStep::Timer { id, generation } => {
                        let (replies, schedules, leases, step_decision) =
                            result.expect("timer evidence never errors");
                        assert_eq!(step_decision, Step::Continue);
                        assert!(leases.is_empty(), "timer elapse never issues attempt lease");

                        if let BreakerCanonicalPhase::Open {
                            generation: active_gen,
                        } = pre_node.phase
                        {
                            if id == 51 && generation == active_gen {
                                assert_eq!(
                                    post_node.phase,
                                    BreakerCanonicalPhase::ProbingAvailable {
                                        generation: active_gen,
                                    },
                                    "matching Open reset timer must transition Open -> Probing (trace={trace:?})"
                                );
                            } else {
                                assert_eq!(
                                    post_node.phase,
                                    BreakerCanonicalPhase::Open {
                                        generation: active_gen,
                                    },
                                    "stale lease or reset timer ({id}, {generation:#x}) forged Open({active_gen}) -> Probing! (trace={trace:?})"
                                );
                                assert!(replies.is_empty() && schedules.is_empty());
                            }
                        } else if let Some(live_attempt) = pre_node.phase.awaited_attempt() {
                            let expected_lease = LEASE_BIT | live_attempt;
                            if id == 51 && generation == expected_lease {
                                assert_ne!(
                                    post_node.phase.awaited_attempt(),
                                    Some(live_attempt),
                                    "active lease_of(attempt) must terminate live attempt (trace={trace:?})"
                                );
                                assert_eq!(replies.len(), 1);
                            } else {
                                assert_eq!(
                                    post_node.phase, pre_node.phase,
                                    "unscheduled plain generation or stale timer ({id}, {generation:#x}) killed live attempt {live_attempt}! (trace={trace:?})"
                                );
                                assert!(replies.is_empty() && schedules.is_empty());
                            }
                        } else {
                            assert_eq!(post_node.phase, pre_node.phase);
                            assert!(replies.is_empty() && schedules.is_empty());
                        }
                    }
                    BreakerBfsStep::Admit => {
                        let (replies, schedules, _, step_decision) =
                            result.expect("admit never fails Behavior");
                        assert_eq!(step_decision, Step::Continue);
                        assert_eq!(replies.len(), 1);
                        assert!(schedules.is_empty());
                    }
                }

                if trace.len() < MAX_DEPTH && visited.insert(post_node) {
                    let mut next_trace = trace.clone();
                    next_trace.push(step);
                    queue.push_back(next_trace);
                }
            }
        }

        assert!(
            visited.len() >= 15 && explored_transitions >= 200,
            "CircuitBreaker BFS must explore non-trivial state graph (threshold={raw_threshold}, states={}, transitions={explored_transitions})",
            visited.len()
        );
    }
}

// ----------------------------------------------------------------------------
// Suite 2: FixedSupervisor Exhaustive L3 CanonicalBfsExplorer
// ----------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum FixedBfsBootMode {
    PendingInitialPublication,
    AllPublishedLimit3,
    AllPublishedLimit1,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum FixedBfsStep {
    CrashWorker(usize),
    PublishInitialReceipt(usize),
    FinishWorkerPreparation,
    FireActiveTimer(u64),
    FireStaleTimer(u64),
    Shutdown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum CanonicalMemberPhase {
    CreatingProxy,
    WaitingForStartup,
    AwaitingProxy,
    Ready,
    Recovering,
    Stopping,
    Empty,
    Retired,
    ShuttingDownOrStopped,
}

fn classify_member_status(item: &MemberStatus<StageWorker>) -> CanonicalMemberPhase {
    match item {
        MemberStatus::CreatingProxy => CanonicalMemberPhase::CreatingProxy,
        MemberStatus::WaitingForStartup => CanonicalMemberPhase::WaitingForStartup,
        MemberStatus::AwaitingProxy => CanonicalMemberPhase::AwaitingProxy,
        MemberStatus::Ready { .. } => CanonicalMemberPhase::Ready,
        MemberStatus::Recovering => CanonicalMemberPhase::Recovering,
        MemberStatus::Stopping => CanonicalMemberPhase::Stopping,
        MemberStatus::Empty => CanonicalMemberPhase::Empty,
        MemberStatus::Retired => CanonicalMemberPhase::Retired,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum InitialReceiptState {
    Deferred,
    Published,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum SupervisorDrainMode {
    Operating,
    ShuttingDown,
    Stopped,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct FixedCanonicalNode {
    members: [(CanonicalMemberPhase, Option<u64>, InitialReceiptState); 3],
    pending_preparations: usize,
    active_timer_gens: Vec<u64>,
    has_stale_timer: usize,
    lifecycle_len: usize,
    drain_mode: SupervisorDrainMode,
}

struct FixedBfsExplorerRig {
    cluster: FixedClusterRig,
    proxy_ids: [CreationId; 3],
    deferred_receipts: [Option<ProxyInputReceipt<StageWorker, ImmediateStartup>>; 3],
    past_timers: Vec<(TimerId, TimerGeneration)>,
    shutdown_requested: SupervisorDrainMode,
}

impl FixedBfsExplorerRig {
    fn replay(
        strategy: RosterStrategy,
        boot_mode: FixedBfsBootMode,
        trace: &[FixedBfsStep],
    ) -> Self {
        let origin = Instant::now();
        let policy = RosterRecoveryPolicy {
            strategy,
            limit: RestartLimit::new(16, Duration::from_secs(60)),
            delay: RestartRelease::constant(Duration::from_secs(5)).expect("5s delay"),
        };
        let roles = OrderedRoles::new(StageRole::Alpha, [StageRole::Beta, StageRole::Gamma])
            .expect("three roles");

        let mut rig = match boot_mode {
            FixedBfsBootMode::AllPublishedLimit3 | FixedBfsBootMode::AllPublishedLimit1 => {
                let limit = match boot_mode {
                    FixedBfsBootMode::AllPublishedLimit1 => 1,
                    _ => 3,
                };
                let cluster = FixedClusterRig::boot(
                    roles,
                    limit,
                    Recovery::permanent(StageWorkshop, policy),
                    FailureReaction::StopSupervisor,
                    PreparationMode::Manual,
                    origin,
                );
                let ordered = cluster.ordered_proxy_ids();
                let proxy_ids = [ordered[0], ordered[1], ordered[2]];
                Self {
                    cluster,
                    proxy_ids,
                    deferred_receipts: [None, None, None],
                    past_timers: Vec::new(),
                    shutdown_requested: SupervisorDrainMode::Operating,
                }
            }
            FixedBfsBootMode::PendingInitialPublication => {
                let lifecycle_to =
                    logical_to::<FixedLifecycle<StageRole, StageWorker, ImmediateStartup>>(901);
                let diagnostic_to = logical_to::<
                    FixedDiagnostic<
                        StageRole,
                        StageWorker,
                        ImmediateStartup,
                        StageWorkshop,
                        MixedReplies,
                        MixedReplies,
                    >,
                >(902);
                let built = roster_new(
                    |_role: &StageRole| WorkerSubmission::immediate(StageWorker(0)),
                    roles,
                    RosterConfig {
                        startup: StartupLimit::new(3).expect("startup 3"),
                        recovery: Recovery::permanent(StageWorkshop, policy),
                        failure: FailureReaction::StopSupervisor,
                        shutdown: ActorDrainPolicy::WaitForActorGraph,
                        diagnostics: DiagnosticDisposition::deliver_to(diagnostic_to),
                    },
                )
                .publish_lifecycle(lifecycle_to)
                .status_by_address()
                .capabilities_by_address()
                .build()
                .unwrap_or_else(|_| panic!("initial roster builds"));

                let initialized = built
                    .initialize()
                    .unwrap_or_else(|_| panic!("fixed supervisor initializes"));
                let mut cluster = FixedClusterRig {
                    supervisor: initialized.behavior,
                    proxies: BTreeMap::new(),
                    pending_preparations: VecDeque::new(),
                    timers: BTreeMap::new(),
                    status_snapshots: Vec::new(),
                    capability_replies: Vec::new(),
                    lifecycle_notices: Vec::new(),
                    diagnostics: Vec::new(),
                    preparation_mode: PreparationMode::Manual,
                    now: origin,
                    next_addr: 500,
                    next_worker_label: 10,
                    last_step: Step::Continue,
                };

                // Settle proxy creations manually so we can hold Beta & Gamma initial receipts!
                let mut settlements = Vec::new();
                for created in initialized.actions.creates {
                    let (id, proxy_def, kind) = created.into_parts();
                    let endpoint = cluster.alloc_endpoint(id.get());
                    let proxy_actor = EstablishedActor::issued(SimControlSlot::new(endpoint));
                    let proxy_init = proxy_def.initialize().expect("proxy initializes");
                    cluster.proxies.insert(
                        id.get(),
                        LiveProxyCell {
                            creation_id: id,
                            proxy_actor: proxy_actor.clone(),
                            proxy_behavior: proxy_init.behavior,
                            current_worker: None,
                        },
                    );
                    let committed = CommittedChild::new(id, kind, proxy_actor);
                    settlements.push(SettledItem::Attempted(ItemSettlement::Accepted(
                        ChildCreationOutcome::Established(committed),
                    )));
                }
                let ordered = cluster.ordered_proxy_ids();
                let proxy_ids = [ordered[0], ordered[1], ordered[2]];
                let after_births = cluster
                    .supervisor
                    .transition(FixedSupervisorEvent::ProxyCreationsSettled(
                        CreationsSettled::new(CreationSettlement::Settled(
                            settlements.into_iter().collect(),
                        )),
                    ))
                    .unwrap_or_else(|_| panic!("births settle"));

                let mut deferred_receipts: [Option<
                    ProxyInputReceipt<StageWorker, ImmediateStartup>,
                >; 3] = [None, None, None];
                let mut inbox: VecDeque<TestFixedEvent> = VecDeque::new();
                for op in after_births.sends.proxy_operations.into_items() {
                    let target = op.creation();
                    let role_idx = proxy_ids
                        .iter()
                        .position(|&pid| pid == target)
                        .expect("known proxy id");
                    let proxy_actor = cluster
                        .proxies
                        .get(&target.get())
                        .expect("proxy cell")
                        .proxy_actor
                        .clone();
                    let (_cid, control, receipt) = settle_proxy_control(op, proxy_actor);
                    cluster.drive_proxy_control(target, control, &mut inbox);
                    if role_idx == 0 {
                        inbox.push_back(FixedSupervisorEvent::ProxyInputSettled(
                            SettledItem::Attempted(ItemSettlement::Accepted(receipt)),
                        ));
                    } else {
                        deferred_receipts[role_idx] = Some(receipt);
                    }
                }
                while let Some(ev) = inbox.pop_front() {
                    let next = cluster
                        .supervisor
                        .transition(ev)
                        .unwrap_or_else(|_| panic!("boot event settles"));
                    cluster.enqueue_from_supervisor(next, &mut inbox);
                }

                Self {
                    cluster,
                    proxy_ids,
                    deferred_receipts,
                    past_timers: Vec::new(),
                    shutdown_requested: SupervisorDrainMode::Operating,
                }
            }
        };

        for &step in trace {
            rig.apply(step);
        }
        rig
    }

    fn apply(&mut self, step: FixedBfsStep) {
        self.cluster.diagnostics.clear();
        self.cluster.now += Duration::from_millis(5);
        match step {
            FixedBfsStep::CrashWorker(idx) => {
                let pid = self.proxy_ids[idx];
                let stop_report = self
                    .cluster
                    .emit_worker_crash_from_proxy(pid, self.cluster.now);
                let acted = self
                    .cluster
                    .supervisor
                    .transition(FixedSupervisorEvent::ProxyReported(stop_report))
                    .unwrap_or_else(|_| panic!("worker crash report accepted"));
                self.cluster.settle_supervisor_actions(acted);
            }
            FixedBfsStep::PublishInitialReceipt(idx) => {
                let receipt = self.deferred_receipts[idx]
                    .take()
                    .expect("deferred receipt present");
                let acted = self
                    .cluster
                    .supervisor
                    .transition(FixedSupervisorEvent::ProxyInputSettled(
                        SettledItem::Attempted(ItemSettlement::Accepted(receipt)),
                    ))
                    .unwrap_or_else(|_| panic!("deferred initial receipt accepted"));
                self.cluster.settle_supervisor_actions(acted);
            }
            FixedBfsStep::FinishWorkerPreparation => {
                let prep = self
                    .cluster
                    .pending_preparations
                    .pop_front()
                    .expect("pending preparation present");
                let (started, starting) = prep.start();
                let s_act = self
                    .cluster
                    .supervisor
                    .transition(FixedSupervisorEvent::WorkerPreparationStarted(
                        SettledItem::Attempted(ItemSettlement::Accepted(started)),
                    ))
                    .unwrap_or_else(|_| panic!("preparation start accepted"));
                self.cluster.settle_supervisor_actions(s_act);
                let first_label = self.cluster.next_worker_label;
                self.cluster.next_worker_label += 1;
                let finished =
                    match starting.accept(WorkerSubmission::immediate(StageWorker(first_label))) {
                        ControlFlow::Break(done) => done,
                        ControlFlow::Continue(mut more) => loop {
                            let label = self.cluster.next_worker_label;
                            self.cluster.next_worker_label += 1;
                            match more.accept(WorkerSubmission::immediate(StageWorker(label))) {
                                ControlFlow::Break(done) => break done,
                                ControlFlow::Continue(rest) => more = rest,
                            }
                        },
                    };
                let r_act = self
                    .cluster
                    .supervisor
                    .transition(FixedSupervisorEvent::WorkerPreparationReturned(finished))
                    .unwrap_or_else(|_| panic!("preparation return accepted"));
                self.cluster.settle_supervisor_actions(r_act);
            }
            FixedBfsStep::FireActiveTimer(target_gen) => {
                let key = self
                    .cluster
                    .timers
                    .iter()
                    .find(|(_, (_, generation, _))| generation.0 == target_gen)
                    .map(|(k, _)| *k)
                    .expect("armed timer generation exists");
                let (id, generation, fire_at) = self.cluster.timers.remove(&key).expect("timer");
                if fire_at > self.cluster.now {
                    self.cluster.now = fire_at;
                }
                self.past_timers.push((id, generation));
                let acted = self
                    .cluster
                    .supervisor
                    .transition(FixedSupervisorEvent::RestartElapsed(TimerElapsed::new(
                        id, generation,
                    )))
                    .unwrap_or_else(|_| panic!("active restart timer accepted"));
                self.cluster.settle_supervisor_actions(acted);
            }
            FixedBfsStep::FireStaleTimer(stale_gen) => {
                let &(id, generation) = self
                    .past_timers
                    .iter()
                    .find(|(_, g)| g.0 == stale_gen)
                    .expect("stale timer exists");
                let acted = self
                    .cluster
                    .supervisor
                    .transition(FixedSupervisorEvent::RestartElapsed(TimerElapsed::new(
                        id, generation,
                    )))
                    .unwrap_or_else(|_| panic!("stale timer handled cleanly"));
                self.cluster.settle_supervisor_actions(acted);
            }
            FixedBfsStep::Shutdown => {
                self.shutdown_requested = SupervisorDrainMode::ShuttingDown;
                let event =
                    <TestFixedEvent as UserEvent>::user(SimAddr(1), FixedCommand::shutdown());
                let acted = self
                    .cluster
                    .supervisor
                    .transition(event)
                    .unwrap_or_else(|_| panic!("shutdown command accepted"));
                self.cluster.settle_supervisor_actions(acted);
            }
        }
        if matches!(self.cluster.last_step, Step::Stop(_)) {
            self.shutdown_requested = SupervisorDrainMode::Stopped;
        }
    }

    fn canonical(&mut self) -> FixedCanonicalNode {
        let member_phases = if self.shutdown_requested == SupervisorDrainMode::Stopped {
            [CanonicalMemberPhase::ShuttingDownOrStopped; 3]
        } else {
            let snap = self.cluster.query_snapshot();
            let mut out = [CanonicalMemberPhase::ShuttingDownOrStopped; 3];
            for (idx, item) in snap.members.iter().enumerate() {
                out[idx] = classify_member_status(item);
            }
            out
        };

        let mut members = [(
            CanonicalMemberPhase::ShuttingDownOrStopped,
            None,
            InitialReceiptState::Published,
        ); 3];
        for idx in 0..3 {
            let pid = self.proxy_ids[idx];
            let worker_slot = self
                .cluster
                .proxies
                .get(&pid.get())
                .and_then(|cell| cell.current_worker.map(|wid| wid.get()));
            let receipt_state = match self.deferred_receipts[idx] {
                Some(_) => InitialReceiptState::Deferred,
                None => InitialReceiptState::Published,
            };
            members[idx] = (member_phases[idx], worker_slot, receipt_state);
        }

        let mut active_timer_gens: Vec<u64> =
            self.cluster.timers.values().map(|(_, g, _)| g.0).collect();
        active_timer_gens.sort_unstable();

        FixedCanonicalNode {
            members,
            pending_preparations: self.cluster.pending_preparations.len(),
            active_timer_gens,
            has_stale_timer: usize::from(!self.past_timers.is_empty()),
            lifecycle_len: self.cluster.lifecycle_notices.len(),
            drain_mode: self.shutdown_requested,
        }
    }

    fn enabled_steps(&self) -> Vec<FixedBfsStep> {
        if self.shutdown_requested == SupervisorDrainMode::Stopped {
            return Vec::new();
        }
        let mut steps = Vec::new();
        for idx in 0..3 {
            if self.deferred_receipts[idx].is_some() {
                steps.push(FixedBfsStep::PublishInitialReceipt(idx));
            }
            if self.shutdown_requested == SupervisorDrainMode::Operating {
                let pid = self.proxy_ids[idx];
                let has_live_worker = self
                    .cluster
                    .proxies
                    .get(&pid.get())
                    .and_then(|c| c.current_worker)
                    .is_some();
                if has_live_worker {
                    steps.push(FixedBfsStep::CrashWorker(idx));
                }
            }
        }
        if !self.cluster.pending_preparations.is_empty() {
            steps.push(FixedBfsStep::FinishWorkerPreparation);
        }
        for (_, generation, _) in self.cluster.timers.values() {
            steps.push(FixedBfsStep::FireActiveTimer(generation.0));
        }
        if self.shutdown_requested == SupervisorDrainMode::Operating {
            if let Some(&(_, stale_gen)) = self.past_timers.last() {
                steps.push(FixedBfsStep::FireStaleTimer(stale_gen.0));
            }
            steps.push(FixedBfsStep::Shutdown);
        }
        steps
    }

    fn assert_node_truthfulness(&mut self, context_note: &str) {
        if self.shutdown_requested == SupervisorDrainMode::Stopped {
            return;
        }
        let snap = self.cluster.query_snapshot();
        let roles = [StageRole::Alpha, StageRole::Beta, StageRole::Gamma];
        for idx in 0..3 {
            let pid = self.proxy_ids[idx];
            let proxy_has_live_worker = self
                .cluster
                .proxies
                .get(&pid.get())
                .and_then(|c| c.current_worker)
                .is_some();
            let initial_published = self.deferred_receipts[idx].is_none();
            let cap = self.cluster.query_capability(roles[idx]);
            let snap_claims_ready = matches!(snap.members[idx], MemberStatus::Ready { .. });
            let cap_claims_ready = matches!(cap, CapabilityResult::Ready { .. });

            if !proxy_has_live_worker || !initial_published {
                assert!(
                    !snap_claims_ready && !cap_claims_ready,
                    "Truthfulness violation ({context_note}): role {:?} has proxy_has_live_worker={proxy_has_live_worker}, initial_published={initial_published}, yet snap_claims_ready={snap_claims_ready}, cap_claims_ready={cap_claims_ready}",
                    roles[idx]
                );
            }
            assert_eq!(
                snap_claims_ready, cap_claims_ready,
                "Snapshot and CapabilityResult disagreed on role {:?} ({context_note})",
                roles[idx]
            );
        }
    }

    fn drain_recovery_and_assert_all_ready(&mut self, context_note: &str) {
        for idx in 0..3 {
            if self.deferred_receipts[idx].is_some() {
                self.apply(FixedBfsStep::PublishInitialReceipt(idx));
                assert!(
                    self.cluster.diagnostics.is_empty(),
                    "Unexpected diagnostic while draining deferred initial receipt ({context_note})"
                );
            }
        }
        let mut guard: usize = 0;
        while !self.cluster.pending_preparations.is_empty() || !self.cluster.timers.is_empty() {
            guard += 1;
            assert!(
                guard <= 32,
                "Recovery drain exceeded 32 iterations without converging ({context_note})"
            );
            if !self.cluster.pending_preparations.is_empty() {
                self.apply(FixedBfsStep::FinishWorkerPreparation);
                assert!(
                    self.cluster.diagnostics.is_empty(),
                    "Unexpected diagnostic while draining preparation ({context_note})"
                );
            } else if let Some(&(_, generation, _)) = self.cluster.timers.values().next() {
                self.apply(FixedBfsStep::FireActiveTimer(generation.0));
                assert!(
                    self.cluster.diagnostics.is_empty(),
                    "Unexpected diagnostic while draining restart timer ({context_note})"
                );
            }
        }

        assert_eq!(
            self.cluster.last_step,
            Step::Continue,
            "Supervisor stopped unexpectedly during recovery drain ({context_note})"
        );
        let snap = self.cluster.query_snapshot();
        let roles = [StageRole::Alpha, StageRole::Beta, StageRole::Gamma];
        for idx in 0..3 {
            let pid = self.proxy_ids[idx];
            let proxy_has_live_worker = self
                .cluster
                .proxies
                .get(&pid.get())
                .and_then(|c| c.current_worker)
                .is_some();
            let snap_ready = matches!(snap.members[idx], MemberStatus::Ready { .. });
            let cap = self.cluster.query_capability(roles[idx]);
            let cap_ready = matches!(cap, CapabilityResult::Ready { .. });
            let snap_phase = classify_member_status(&snap.members[idx]);
            assert!(
                proxy_has_live_worker && snap_ready && cap_ready,
                "Liveness violation ({context_note}): role {:?} stranded after recovery drain (proxy_live={proxy_has_live_worker}, status={snap_phase:?}, cap_ready={cap_ready})",
                roles[idx]
            );
        }
    }

    fn drain_shutdown_and_assert_stopped(&mut self, context_note: &str) {
        if self.shutdown_requested == SupervisorDrainMode::Operating {
            self.apply(FixedBfsStep::Shutdown);
            assert!(
                self.cluster.diagnostics.is_empty(),
                "Unexpected diagnostic on FixedCommand::Shutdown ({context_note})"
            );
        }
        for idx in 0..3 {
            if self.deferred_receipts[idx].is_some()
                && self.shutdown_requested != SupervisorDrainMode::Stopped
            {
                self.apply(FixedBfsStep::PublishInitialReceipt(idx));
            }
        }
        let mut guard: usize = 0;
        while self.shutdown_requested != SupervisorDrainMode::Stopped
            && (!self.cluster.pending_preparations.is_empty() || !self.cluster.timers.is_empty())
        {
            guard += 1;
            assert!(
                guard <= 32,
                "Shutdown drain exceeded 32 iterations ({context_note})"
            );
            if !self.cluster.pending_preparations.is_empty() {
                self.apply(FixedBfsStep::FinishWorkerPreparation);
            } else if let Some(&(_, generation, _)) = self.cluster.timers.values().next() {
                self.apply(FixedBfsStep::FireActiveTimer(generation.0));
            }
        }
        assert_eq!(
            self.cluster.last_step,
            Step::Stop(Stopped),
            "Shutdown convergence violation ({context_note}): FixedSupervisor failed to reach Step::Stop(Stopped)"
        );
        assert!(
            self.cluster.proxies.is_empty(),
            "All StableProxy children must stop during supervisor shutdown ({context_note})"
        );
    }
}

#[test]
fn bfs_explorer_fixed_supervisor_interleavings() {
    const MAX_DEPTH: usize = 4;
    let strategies = [
        RosterStrategy::OneForOne,
        RosterStrategy::RestForOne,
        RosterStrategy::OneForAll,
    ];
    let boot_modes = [
        FixedBfsBootMode::PendingInitialPublication,
        FixedBfsBootMode::AllPublishedLimit3,
        FixedBfsBootMode::AllPublishedLimit1,
    ];

    let mut total_states: usize = 0;
    let mut total_transitions: usize = 0;

    for strategy in strategies {
        for boot_mode in boot_modes {
            let mut root = FixedBfsExplorerRig::replay(strategy, boot_mode, &[]);
            let root_note = format!("strategy={strategy:?}, boot={boot_mode:?}, root");
            root.assert_node_truthfulness(&root_note);
            let root_key = root.canonical();

            let mut visited: BTreeSet<FixedCanonicalNode> = BTreeSet::new();
            visited.insert(root_key);
            let mut queue: VecDeque<Vec<FixedBfsStep>> = VecDeque::new();
            queue.push_back(Vec::new());

            while let Some(trace) = queue.pop_front() {
                let node_rig = FixedBfsExplorerRig::replay(strategy, boot_mode, &trace);
                let enabled = node_rig.enabled_steps();

                if node_rig.shutdown_requested == SupervisorDrainMode::Operating {
                    let mut recovery_copy =
                        FixedBfsExplorerRig::replay(strategy, boot_mode, &trace);
                    let note =
                        format!("strategy={strategy:?}, boot={boot_mode:?}, trace={trace:?}");
                    recovery_copy.drain_recovery_and_assert_all_ready(&note);
                }
                {
                    let mut shutdown_copy =
                        FixedBfsExplorerRig::replay(strategy, boot_mode, &trace);
                    let note =
                        format!("strategy={strategy:?}, boot={boot_mode:?}, trace={trace:?}");
                    shutdown_copy.drain_shutdown_and_assert_stopped(&note);
                }

                if trace.len() >= MAX_DEPTH {
                    continue;
                }

                for step in enabled {
                    total_transitions += 1;
                    let mut next_rig = FixedBfsExplorerRig::replay(strategy, boot_mode, &trace);
                    let pre_active_timers: Vec<u64> = next_rig
                        .cluster
                        .timers
                        .values()
                        .map(|(_, g, _)| g.0)
                        .collect();
                    next_rig.apply(step);

                    let mut next_trace = trace.clone();
                    next_trace.push(step);
                    let note =
                        format!("strategy={strategy:?}, boot={boot_mode:?}, trace={next_trace:?}");

                    match step {
                        FixedBfsStep::FireStaleTimer(_) => {
                            for diag in &next_rig.cluster.diagnostics {
                                let is_stale_timer_diag = matches!(
                                    diag,
                                    FixedDiagnostic::UnexpectedInput {
                                        input: FixedSupervisorEvent::RestartElapsed(_),
                                    }
                                );
                                assert!(
                                    is_stale_timer_diag,
                                    "Stale timer emitted non-timer diagnostic ({note})"
                                );
                            }
                            let post_active_timers: Vec<u64> = next_rig
                                .cluster
                                .timers
                                .values()
                                .map(|(_, g, _)| g.0)
                                .collect();
                            assert_eq!(
                                post_active_timers, pre_active_timers,
                                "Stale timer prematurely released an active restart timer ({note})"
                            );
                        }
                        _ => {
                            let diag_len = next_rig.cluster.diagnostics.len();
                            assert_eq!(
                                diag_len, 0,
                                "Genuine supervisor transition emitted UnexpectedInput or failure diagnostic ({note})"
                            );
                        }
                    }

                    next_rig.assert_node_truthfulness(&note);
                    let next_key = next_rig.canonical();
                    if visited.insert(next_key) {
                        queue.push_back(next_trace);
                    }
                }
            }

            total_states += visited.len();
        }
    }

    assert!(
        total_states >= 250 && total_transitions >= 800,
        "FixedSupervisor BFS must explore substantial multi-strategy state space (states={total_states}, transitions={total_transitions})"
    );
}

// ----------------------------------------------------------------------------
// Suite 3: DynamicSupervisor Exhaustive L3 CanonicalBfsExplorer (`EntryCapacity(1)`)
// ----------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum DynamicBfsStep {
    StartAlpha,
    StopAlpha,
    EarlyProxyCrash(u64),
    SettleCreationCommitted(u64),
    SettleProxyOpAcceptedAndDrive(usize),
    SettleProxyOpAcceptedBeforeOutcome(usize),
    CompleteAdmittedProxyWork(u64),
    SettleProxyOpRejected(usize),
}

type BfsDynamicLifecycleProto =
    MessageProtocol<SimAddr, DynamicLifecycle<&'static str, StageWorker, ImmediateStartup>>;
type BfsDynamicDiagnosticProto =
    MessageProtocol<SimAddr, DynamicDiagnostic<&'static str, StageWorker, ImmediateStartup>>;
type BfsDynamicSupervisor = DynamicSupervisor<
    &'static str,
    StageWorker,
    ImmediateStartup,
    Recipient<BfsDynamicLifecycleProto>,
    Recipient<BfsDynamicDiagnosticProto>,
    MixedReplies,
>;
type BfsDynamicEvent =
    DynamicSupervisorEvent<&'static str, StageWorker, ImmediateStartup, MixedReplies>;

enum DynamicProxyCellState {
    Creating {
        id: CreationId,
        kind: CreationKind,
        proxy_def: StableProxy<StageWorker, ImmediateStartup>,
    },
    CreatingAfterEarlyCrash {
        id: CreationId,
        kind: CreationKind,
    },
    Live {
        id: CreationId,
        proxy_actor: EstablishedActor<StableProxy<StageWorker, ImmediateStartup>>,
        proxy_behavior: Active<StableProxy<StageWorker, ImmediateStartup>>,
        current_worker: Option<CreationId>,
        queued_controls: VecDeque<ProxyControl<StageWorker, ImmediateStartup>>,
    },
    ClosingLane {
        id: CreationId,
    },
    Departed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum CanonicalDynamicStatus {
    Unknown,
    CreatingProxy,
    WaitingForStartup,
    AwaitingProxy,
    Ready,
    Empty,
    Replacing,
    Stopping,
    Cancelling,
    Retiring,
    Draining,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum CanonicalProxyCell {
    Creating,
    CreatingAfterEarlyCrash,
    LiveIdle,
    LiveWithQueuedControl(usize),
    ClosingLane,
    Departed,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct DynamicCanonicalNode {
    alpha_status: CanonicalDynamicStatus,
    proxy_cells: Vec<(u64, CanonicalProxyCell)>,
    pending_ops: Vec<(usize, u64)>,
    admitted_counts: Vec<(u64, usize)>,
    reported_outcomes_count: usize,
    lifecycle_count: usize,
}

struct DynamicBfsRig {
    supervisor: Active<BfsDynamicSupervisor>,
    proxy_cells: BTreeMap<u64, DynamicProxyCellState>,
    pending_ops: Vec<(usize, ProxyOperation<Here, StageWorker, ImmediateStartup>)>,
    admitted_counts: BTreeMap<u64, usize>,
    reported_outcomes_count: usize,
    lifecycle_count: usize,
    next_op_seq: usize,
    now: Instant,
    next_addr: u64,
    next_worker_label: u32,
    last_step: Step<Never, Stopped>,
}

impl DynamicBfsRig {
    fn replay(trace: &[DynamicBfsStep]) -> Self {
        let lifecycle_to =
            logical_to::<DynamicLifecycle<&'static str, StageWorker, ImmediateStartup>>(940);
        let diagnostic_to =
            logical_to::<DynamicDiagnostic<&'static str, StageWorker, ImmediateStartup>>(941);
        let initialized =
            dynamic_new::<&'static str, StageWorker, ImmediateStartup, _, _>(DynamicConfig {
                entries: EntryCapacity::new(1).expect("capacity 1"),
                startup: StartupLimit::new(1).expect("startup 1"),
                exit: UnexpectedExit::Retire,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                lifecycle: lifecycle_to,
                diagnostics: DiagnosticDisposition::deliver_to(diagnostic_to),
            })
            .replies_by_address()
            .initialize()
            .unwrap_or_else(|_| panic!("dynamic supervisor initializes"));

        let mut rig = Self {
            supervisor: initialized.behavior,
            proxy_cells: BTreeMap::new(),
            pending_ops: Vec::new(),
            admitted_counts: BTreeMap::new(),
            reported_outcomes_count: 0,
            lifecycle_count: 0,
            next_op_seq: 0,
            now: Instant::now(),
            next_addr: 700,
            next_worker_label: 1,
            last_step: Step::Continue,
        };
        for &step in trace {
            rig.apply(step);
        }
        rig
    }

    fn alloc_endpoint(&mut self, epoch: u64) -> SimEndpoint {
        let addr = SimAddr(self.next_addr);
        self.next_addr += 1;
        SimEndpoint { addr, epoch }
    }

    fn capture_supervisor_actions(
        &mut self,
        actions: Actions<
            SimAddr,
            Never,
            <BfsDynamicSupervisor as Behavior>::Sends,
            Births<StableProxy<StageWorker, ImmediateStartup>>,
        >,
    ) {
        self.last_step = actions.become_;
        for created in actions.creates {
            let (id, proxy_def, kind) = created.into_parts();
            self.proxy_cells.insert(
                id.get(),
                DynamicProxyCellState::Creating {
                    id,
                    kind,
                    proxy_def,
                },
            );
        }
        self.lifecycle_count += actions.sends.lifecycle.len();
        for op in actions.sends.proxy_operations.into_items() {
            let seq = self.next_op_seq;
            self.next_op_seq += 1;
            self.pending_ops.push((seq, op));
        }
    }

    fn drive_live_proxy_control(&mut self, raw_id: u64) {
        loop {
            let maybe_ctrl = match self.proxy_cells.get_mut(&raw_id) {
                Some(DynamicProxyCellState::Live {
                    queued_controls, ..
                }) => queued_controls.pop_front(),
                _ => None,
            };
            let Some(control) = maybe_ctrl else {
                break;
            };
            let (proxy_id, mut proxy_actions) = match self.proxy_cells.get_mut(&raw_id) {
                Some(DynamicProxyCellState::Live {
                    id, proxy_behavior, ..
                }) => {
                    let acted = proxy_behavior.on(control).expect("proxy accepts control");
                    (*id, acted)
                }
                _ => break,
            };
            let mut events_for_sup: VecDeque<BfsDynamicEvent> = VecDeque::new();
            loop {
                for report in proxy_actions.sends.owner_outcomes.into_requests() {
                    events_for_sup.push_back(DynamicSupervisorEvent::ProxyReported(
                        ChildReport::from((proxy_id, report, self.now)),
                    ));
                }
                for diag in proxy_actions.sends.diagnostics.into_requests() {
                    events_for_sup.push_back(DynamicSupervisorEvent::ProxyDiagnosed(
                        ChildReport::from((proxy_id, diag, self.now)),
                    ));
                }
                if matches!(proxy_actions.become_, Step::Stop(_)) {
                    self.proxy_cells
                        .insert(raw_id, DynamicProxyCellState::Departed);
                    events_for_sup.push_back(DynamicSupervisorEvent::ProxyStopped(
                        ChildStopped::new(proxy_id, Ok(Exit::Normal), self.now),
                    ));
                    break;
                }
                if !proxy_actions.creates.is_empty() {
                    let mut settlements = Vec::new();
                    for created in proxy_actions.creates {
                        let (wid, _wdef, wkind) = created.into_parts();
                        let ep = self.alloc_endpoint(wid.get());
                        let wactor = EstablishedActor::issued(SimControlSlot::new(ep));
                        if let Some(DynamicProxyCellState::Live { current_worker, .. }) =
                            self.proxy_cells.get_mut(&raw_id)
                        {
                            *current_worker = Some(wid);
                        }
                        settlements.push(SettledItem::Attempted(ItemSettlement::Accepted(
                            ChildCreationOutcome::Established(CommittedChild::<
                                StopOnShutdown<StageWorker>,
                                ChildHead,
                            >::new(
                                wid, wkind, wactor
                            )),
                        )));
                    }
                    let settled = CreationsSettled::new(CreationSettlement::Settled(
                        settlements.into_iter().collect(),
                    ));
                    let Some(DynamicProxyCellState::Live { proxy_behavior, .. }) =
                        self.proxy_cells.get_mut(&raw_id)
                    else {
                        break;
                    };
                    proxy_actions = proxy_behavior.on(settled).expect("worker created");
                    continue;
                }
                let mut init_reqs = proxy_actions.sends.worker_initializations.into_requests();
                if let Some(ireq) = init_reqs.pop() {
                    let Some(DynamicProxyCellState::Live { proxy_behavior, .. }) =
                        self.proxy_cells.get_mut(&raw_id)
                    else {
                        break;
                    };
                    proxy_actions = proxy_behavior
                        .on(ireq.resolve(WorkerInitializationOutcome::ReadyForStartup))
                        .expect("worker init");
                    continue;
                }
                let mut start_reqs = proxy_actions.sends.worker_startups.into_requests();
                if let Some(sreq) = start_reqs.pop() {
                    let started = sreq.started();
                    let (_perm, _plan, grant) = sreq.into_parts();
                    let Some(DynamicProxyCellState::Live { proxy_behavior, .. }) =
                        self.proxy_cells.get_mut(&raw_id)
                    else {
                        break;
                    };
                    let mid = proxy_behavior.on(started).expect("startup started");
                    for report in mid.sends.owner_outcomes.into_requests() {
                        events_for_sup.push_back(DynamicSupervisorEvent::ProxyReported(
                            ChildReport::from((proxy_id, report, self.now)),
                        ));
                    }
                    proxy_actions = proxy_behavior
                        .on(grant.resolve(Ok(()), self.now))
                        .expect("startup ready");
                    continue;
                }
                let mut shut_reqs = proxy_actions.sends.worker_shutdowns.into_requests();
                if let Some(shreq) = shut_reqs.pop() {
                    let cur_worker = match self.proxy_cells.get_mut(&raw_id) {
                        Some(DynamicProxyCellState::Live { current_worker, .. }) => {
                            current_worker.take()
                        }
                        _ => None,
                    };
                    let Some(DynamicProxyCellState::Live { proxy_behavior, .. }) =
                        self.proxy_cells.get_mut(&raw_id)
                    else {
                        break;
                    };
                    let mut mid = proxy_behavior
                        .on(EstablishedShutdownResolved::accepted(shreq.id))
                        .expect("worker shutdown resolved");
                    let mid_reports = core::mem::replace(
                        &mut mid.sends.owner_outcomes,
                        InterpreterRequests::new(Vec::new()),
                    )
                    .into_requests();
                    for report in mid_reports {
                        events_for_sup.push_back(DynamicSupervisorEvent::ProxyReported(
                            ChildReport::from((proxy_id, report, self.now)),
                        ));
                    }
                    if let Some(wid) = cur_worker {
                        proxy_actions = proxy_behavior
                            .on(ChildStopped::new(wid, Ok(Exit::Normal), self.now))
                            .expect("worker stopped");
                        continue;
                    }
                    proxy_actions = mid;
                    continue;
                }
                break;
            }
            while let Some(ev) = events_for_sup.pop_front() {
                if matches!(ev, DynamicSupervisorEvent::ProxyReported(_)) {
                    self.reported_outcomes_count += 1;
                }
                let acted = self
                    .supervisor
                    .transition(ev)
                    .unwrap_or_else(|_| panic!("dynamic supervisor accepts proxy event"));
                self.capture_supervisor_actions(acted);
            }
        }
    }

    fn apply(&mut self, step: DynamicBfsStep) {
        self.now += Duration::from_millis(2);
        match step {
            DynamicBfsStep::StartAlpha => {
                let label = self.next_worker_label;
                self.next_worker_label += 1;
                let acted = self
                    .supervisor
                    .receive(
                        SimAddr(1),
                        DynamicCommand::Start {
                            key: "alpha",
                            submission: WorkerSubmission::immediate(StageWorker(label)),
                            reply_to: ReplyRoute::logical(logical_to(942)),
                        },
                    )
                    .unwrap_or_else(|_| panic!("Start command handled"));
                self.capture_supervisor_actions(acted);
            }
            DynamicBfsStep::StopAlpha => {
                let acted = self
                    .supervisor
                    .receive(
                        SimAddr(1),
                        DynamicCommand::Stop {
                            key: "alpha",
                            reply_to: ReplyRoute::logical(logical_to(944)),
                        },
                    )
                    .unwrap_or_else(|_| panic!("Stop command handled"));
                self.capture_supervisor_actions(acted);
            }
            DynamicBfsStep::EarlyProxyCrash(raw_id) => {
                let prev = self
                    .proxy_cells
                    .remove(&raw_id)
                    .expect("tracked proxy cell exists");
                let proxy_id = match prev {
                    DynamicProxyCellState::Creating { id, kind, .. } => {
                        self.proxy_cells.insert(
                            raw_id,
                            DynamicProxyCellState::CreatingAfterEarlyCrash { id, kind },
                        );
                        id
                    }
                    DynamicProxyCellState::Live { id, .. }
                    | DynamicProxyCellState::ClosingLane { id } => {
                        self.proxy_cells
                            .insert(raw_id, DynamicProxyCellState::Departed);
                        id
                    }
                    _ => panic!("EarlyProxyCrash only enabled for non-departed proxy"),
                };
                let acted = self
                    .supervisor
                    .transition(DynamicSupervisorEvent::ProxyStopped(ChildStopped::new(
                        proxy_id,
                        Err(Crash::Panicked),
                        self.now,
                    )))
                    .unwrap_or_else(|_| panic!("early ProxyStopped accepted"));
                self.capture_supervisor_actions(acted);
            }
            DynamicBfsStep::SettleCreationCommitted(raw_id) => {
                let prev = self
                    .proxy_cells
                    .remove(&raw_id)
                    .expect("creating cell exists");
                let ep = self.alloc_endpoint(raw_id);
                let proxy_actor = EstablishedActor::issued(SimControlSlot::new(ep));
                let (id, kind) = match prev {
                    DynamicProxyCellState::Creating {
                        id,
                        kind,
                        proxy_def,
                    } => {
                        let proxy_behavior = proxy_def.initialize().expect("proxy init").behavior;
                        self.proxy_cells.insert(
                            raw_id,
                            DynamicProxyCellState::Live {
                                id,
                                proxy_actor: proxy_actor.clone(),
                                proxy_behavior,
                                current_worker: None,
                                queued_controls: VecDeque::new(),
                            },
                        );
                        (id, kind)
                    }
                    DynamicProxyCellState::CreatingAfterEarlyCrash { id, kind } => {
                        self.proxy_cells
                            .insert(raw_id, DynamicProxyCellState::Departed);
                        (id, kind)
                    }
                    _ => panic!("SettleCreationCommitted requires unsettled creation"),
                };
                let settled = CreationsSettled::new(CreationSettlement::Settled(
                    [SettledItem::Attempted(ItemSettlement::Accepted(
                        ChildCreationOutcome::Established(CommittedChild::new(
                            id,
                            kind,
                            proxy_actor,
                        )),
                    ))]
                    .into_iter()
                    .collect(),
                ));
                let acted = self
                    .supervisor
                    .on(settled)
                    .unwrap_or_else(|_| panic!("CreationsSettled accepted"));
                self.capture_supervisor_actions(acted);
            }
            DynamicBfsStep::SettleProxyOpAcceptedAndDrive(idx) => {
                let (_, op) = self.pending_ops.remove(idx);
                let raw_id = op.creation().get();
                let proxy_actor = match self.proxy_cells.get(&raw_id) {
                    Some(DynamicProxyCellState::Live { proxy_actor, .. }) => proxy_actor.clone(),
                    _ => panic!("Accepted requires Live proxy"),
                };
                let (_cid, control, receipt) = settle_proxy_control(op, proxy_actor);
                *self.admitted_counts.entry(raw_id).or_insert(0) += 1;
                if let Some(DynamicProxyCellState::Live {
                    queued_controls, ..
                }) = self.proxy_cells.get_mut(&raw_id)
                {
                    queued_controls.push_back(control);
                }
                let acted = self
                    .supervisor
                    .on(SettledItem::Attempted(ItemSettlement::Accepted(receipt)))
                    .unwrap_or_else(|_| panic!("ProxyInputSettled Accepted"));
                self.capture_supervisor_actions(acted);
                self.drive_live_proxy_control(raw_id);
            }
            DynamicBfsStep::SettleProxyOpAcceptedBeforeOutcome(idx) => {
                let (_, op) = self.pending_ops.remove(idx);
                let raw_id = op.creation().get();
                let proxy_actor = match self.proxy_cells.get(&raw_id) {
                    Some(DynamicProxyCellState::Live { proxy_actor, .. }) => proxy_actor.clone(),
                    _ => panic!("AcceptedBeforeOutcome requires Live proxy"),
                };
                let (_cid, control, receipt) = settle_proxy_control(op, proxy_actor);
                *self.admitted_counts.entry(raw_id).or_insert(0) += 1;
                if let Some(DynamicProxyCellState::Live {
                    queued_controls, ..
                }) = self.proxy_cells.get_mut(&raw_id)
                {
                    queued_controls.push_back(control);
                }
                let acted = self
                    .supervisor
                    .on(SettledItem::Attempted(ItemSettlement::Accepted(receipt)))
                    .unwrap_or_else(|_| panic!("ProxyInputSettled Accepted before outcome"));
                self.capture_supervisor_actions(acted);
            }
            DynamicBfsStep::CompleteAdmittedProxyWork(raw_id) => {
                self.drive_live_proxy_control(raw_id);
            }
            DynamicBfsStep::SettleProxyOpRejected(idx) => {
                let (_, op) = self.pending_ops.remove(idx);
                let raw_id = op.creation().get();
                // ClosedControlLane only occurs when the target proxy has closed its lane
                // (already Departed, or crashing/terminating with ChildStopped in flight).
                if let Some(DynamicProxyCellState::Live { id, .. }) = self.proxy_cells.get(&raw_id)
                {
                    let pid = *id;
                    self.proxy_cells
                        .insert(raw_id, DynamicProxyCellState::ClosingLane { id: pid });
                }
                let mut dead_host = ProxyControlHost::<StageWorker, ImmediateStartup> {
                    proxy: None,
                    admitted: None,
                };
                let mut progress = Some(InterpretationProgress::Original(op));
                ProxyOperation::settle(&mut progress, &mut dead_host);
                let Some(InterpretationProgress::Completed(completed)) = progress else {
                    panic!("rejected proxy op completes");
                };
                let acted = self
                    .supervisor
                    .on(SettledItem::Attempted(completed.into_settlement()))
                    .unwrap_or_else(|_| panic!("ProxyInputSettled Rejected"));
                self.capture_supervisor_actions(acted);
            }
        }
    }

    fn query_alpha(&mut self) -> CanonicalDynamicStatus {
        let acted = self
            .supervisor
            .receive(
                SimAddr(1),
                DynamicCommand::Query {
                    key: "alpha",
                    reply_to: ReplyRoute::logical(logical_to(945)),
                },
            )
            .unwrap_or_else(|_| panic!("Query succeeds"));
        let deliveries = acted.sends.query_replies.into_deliveries();
        let msg = match &deliveries[0] {
            ReplyDelivery::Logical(d) => &d.message,
            ReplyDelivery::Established(d) => &d.message,
        };
        match msg {
            QueryReply::Unknown { .. } => CanonicalDynamicStatus::Unknown,
            QueryReply::Known { status, .. } => match status {
                DynamicStatus::CreatingProxy => CanonicalDynamicStatus::CreatingProxy,
                DynamicStatus::WaitingForStartup => CanonicalDynamicStatus::WaitingForStartup,
                DynamicStatus::AwaitingProxy => CanonicalDynamicStatus::AwaitingProxy,
                DynamicStatus::Ready { .. } => CanonicalDynamicStatus::Ready,
                DynamicStatus::Empty => CanonicalDynamicStatus::Empty,
                DynamicStatus::Replacing => CanonicalDynamicStatus::Replacing,
                DynamicStatus::Stopping => CanonicalDynamicStatus::Stopping,
                DynamicStatus::Cancelling => CanonicalDynamicStatus::Cancelling,
                DynamicStatus::Retiring => CanonicalDynamicStatus::Retiring,
                DynamicStatus::Draining => CanonicalDynamicStatus::Draining,
            },
        }
    }

    fn canonical(&mut self) -> DynamicCanonicalNode {
        let alpha_status = self.query_alpha();
        let proxy_cells = self
            .proxy_cells
            .iter()
            .map(|(&raw_id, state)| {
                let tag = match state {
                    DynamicProxyCellState::Creating { .. } => CanonicalProxyCell::Creating,
                    DynamicProxyCellState::CreatingAfterEarlyCrash { .. } => {
                        CanonicalProxyCell::CreatingAfterEarlyCrash
                    }
                    DynamicProxyCellState::Live {
                        queued_controls, ..
                    } => {
                        if queued_controls.is_empty() {
                            CanonicalProxyCell::LiveIdle
                        } else {
                            CanonicalProxyCell::LiveWithQueuedControl(queued_controls.len())
                        }
                    }
                    DynamicProxyCellState::ClosingLane { .. } => CanonicalProxyCell::ClosingLane,
                    DynamicProxyCellState::Departed => CanonicalProxyCell::Departed,
                };
                (raw_id, tag)
            })
            .collect();
        let pending_ops = self
            .pending_ops
            .iter()
            .map(|(seq, op)| (*seq, op.creation().get()))
            .collect();
        let admitted_counts = self
            .admitted_counts
            .iter()
            .map(|(&id, &cnt)| (id, cnt))
            .collect();
        DynamicCanonicalNode {
            alpha_status,
            proxy_cells,
            pending_ops,
            admitted_counts,
            reported_outcomes_count: self.reported_outcomes_count,
            lifecycle_count: self.lifecycle_count,
        }
    }

    fn enabled_steps(&self) -> Vec<DynamicBfsStep> {
        let mut steps = Vec::new();
        if self.proxy_cells.len() < 2 {
            steps.push(DynamicBfsStep::StartAlpha);
        }
        steps.push(DynamicBfsStep::StopAlpha);

        for (&raw_id, cell) in &self.proxy_cells {
            match cell {
                DynamicProxyCellState::Creating { .. } => {
                    steps.push(DynamicBfsStep::EarlyProxyCrash(raw_id));
                    steps.push(DynamicBfsStep::SettleCreationCommitted(raw_id));
                }
                DynamicProxyCellState::CreatingAfterEarlyCrash { .. } => {
                    steps.push(DynamicBfsStep::SettleCreationCommitted(raw_id));
                }
                DynamicProxyCellState::Live {
                    queued_controls, ..
                } => {
                    steps.push(DynamicBfsStep::EarlyProxyCrash(raw_id));
                    if !queued_controls.is_empty() {
                        steps.push(DynamicBfsStep::CompleteAdmittedProxyWork(raw_id));
                    }
                }
                DynamicProxyCellState::ClosingLane { .. } => {
                    steps.push(DynamicBfsStep::EarlyProxyCrash(raw_id));
                }
                DynamicProxyCellState::Departed => {}
            }
        }

        // Enforce strict per-proxy FIFO control settlement so only the front pending
        // operation for each target proxy can settle next.
        let mut seen_proxy_targets: BTreeSet<u64> = BTreeSet::new();
        for (idx, (_, op)) in self.pending_ops.iter().enumerate() {
            let raw_id = op.creation().get();
            if !seen_proxy_targets.insert(raw_id) {
                continue;
            }
            let is_live = matches!(
                self.proxy_cells.get(&raw_id),
                Some(DynamicProxyCellState::Live { .. })
            );
            if is_live {
                steps.push(DynamicBfsStep::SettleProxyOpAcceptedAndDrive(idx));
                steps.push(DynamicBfsStep::SettleProxyOpAcceptedBeforeOutcome(idx));
            }
            steps.push(DynamicBfsStep::SettleProxyOpRejected(idx));
        }

        steps
    }

    fn drain_to_quiescence(&mut self) {
        let mut guard: usize = 0;
        loop {
            guard += 1;
            assert!(guard <= 32, "DynamicSupervisor drain exceeded 32 steps");
            let unsettled_creation = self.proxy_cells.iter().find_map(|(&raw_id, cell)| {
                matches!(
                    cell,
                    DynamicProxyCellState::Creating { .. }
                        | DynamicProxyCellState::CreatingAfterEarlyCrash { .. }
                )
                .then_some(raw_id)
            });
            if let Some(raw_id) = unsettled_creation {
                self.apply(DynamicBfsStep::SettleCreationCommitted(raw_id));
                continue;
            }
            let closing_lane = self.proxy_cells.iter().find_map(|(&raw_id, cell)| {
                matches!(cell, DynamicProxyCellState::ClosingLane { .. }).then_some(raw_id)
            });
            if let Some(raw_id) = closing_lane {
                self.apply(DynamicBfsStep::EarlyProxyCrash(raw_id));
                continue;
            }
            if !self.pending_ops.is_empty() {
                let raw_id = self.pending_ops[0].1.creation().get();
                let is_live = matches!(
                    self.proxy_cells.get(&raw_id),
                    Some(DynamicProxyCellState::Live { .. })
                );
                if is_live {
                    self.apply(DynamicBfsStep::SettleProxyOpAcceptedAndDrive(0));
                } else {
                    self.apply(DynamicBfsStep::SettleProxyOpRejected(0));
                }
                continue;
            }
            let queued_live = self
                .proxy_cells
                .iter()
                .find_map(|(&raw_id, cell)| match cell {
                    DynamicProxyCellState::Live {
                        queued_controls, ..
                    } if !queued_controls.is_empty() => Some(raw_id),
                    _ => None,
                });
            if let Some(raw_id) = queued_live {
                self.apply(DynamicBfsStep::CompleteAdmittedProxyWork(raw_id));
                continue;
            }
            break;
        }
    }
}

#[test]
fn bfs_explorer_dynamic_supervisor_early_stop_and_settlement_interleavings() {
    const MAX_DEPTH: usize = 5;

    let mut root = DynamicBfsRig::replay(&[]);
    let root_key = root.canonical();
    let mut visited: BTreeSet<DynamicCanonicalNode> = BTreeSet::new();
    visited.insert(root_key);
    let mut queue: VecDeque<Vec<DynamicBfsStep>> = VecDeque::new();
    queue.push_back(Vec::new());
    let mut explored_transitions: usize = 0;
    let mut failures: Vec<(CanonicalDynamicStatus, Vec<DynamicBfsStep>)> = Vec::new();

    while let Some(trace) = queue.pop_front() {
        let mut drain_copy = DynamicBfsRig::replay(&trace);
        drain_copy.drain_to_quiescence();
        let drained_status = drain_copy.query_alpha();
        if !matches!(
            drained_status,
            CanonicalDynamicStatus::Ready | CanonicalDynamicStatus::Unknown
        ) {
            failures.push((drained_status, trace.clone()));
        } else if drained_status == CanonicalDynamicStatus::Unknown {
            // Prove EntryCapacity(1) was completely freed so re-Start("alpha") reaches Ready!
            drain_copy.apply(DynamicBfsStep::StartAlpha);
            drain_copy.drain_to_quiescence();
            let restarted_status = drain_copy.query_alpha();
            if restarted_status != CanonicalDynamicStatus::Ready {
                failures.push((restarted_status, trace.clone()));
            }
        }

        if trace.len() >= MAX_DEPTH {
            continue;
        }

        let node_rig = DynamicBfsRig::replay(&trace);
        let enabled = node_rig.enabled_steps();
        for step in enabled {
            explored_transitions += 1;
            let mut next_trace = trace.clone();
            next_trace.push(step);
            let mut next_rig = DynamicBfsRig::replay(&next_trace);
            let next_key = next_rig.canonical();
            if visited.insert(next_key) {
                queue.push_back(next_trace);
            }
        }
    }

    assert!(
        failures.is_empty(),
        "DynamicSupervisor wedged in {} reachable BFS states! First minimal FIFO trace: {:?} -> {:?}",
        failures.len(),
        failures[0].1,
        failures[0].0
    );
    assert!(
        visited.len() >= 30 && explored_transitions >= 100,
        "DynamicSupervisor BFS must explore substantial interleaving space (states={}, transitions={explored_transitions})",
        visited.len()
    );
}

#[test]
fn loop3_dynamic_supervisor_early_exits_and_unrequested_retirement_mutant_kill() {
    let lifecycle_to =
        logical_to::<DynamicLifecycle<&'static str, StageWorker, ImmediateStartup>>(950);
    let diagnostic_to =
        logical_to::<DynamicDiagnostic<&'static str, StageWorker, ImmediateStartup>>(951);
    let initialized =
        dynamic_new::<&'static str, StageWorker, ImmediateStartup, _, _>(DynamicConfig {
            entries: EntryCapacity::new(2).expect("capacity 2"),
            startup: StartupLimit::new(2).expect("startup 2"),
            exit: UnexpectedExit::Retire,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            lifecycle: lifecycle_to,
            diagnostics: DiagnosticDisposition::deliver_to(diagnostic_to),
        })
        .replies_by_address()
        .initialize()
        .unwrap_or_else(|_| panic!("dynamic supervisor initializes"));

    let mut supervisor = initialized.behavior;
    let now = Instant::now();

    // 1. Start both "alpha" (proxy_a) and "beta" (proxy_b) -> both in CreatingProxy.
    let start_a = supervisor
        .receive(
            SimAddr(1),
            DynamicCommand::Start {
                key: "alpha",
                submission: WorkerSubmission::immediate(StageWorker(1)),
                reply_to: ReplyRoute::logical(logical_to(952)),
            },
        )
        .unwrap_or_else(|_| panic!("start alpha"));
    let (proxy_a, _def_a, kind_a) = start_a
        .creates
        .into_iter()
        .next()
        .expect("proxy_a")
        .into_parts();

    let start_b = supervisor
        .receive(
            SimAddr(1),
            DynamicCommand::Start {
                key: "beta",
                submission: WorkerSubmission::immediate(StageWorker(2)),
                reply_to: ReplyRoute::logical(logical_to(953)),
            },
        )
        .unwrap_or_else(|_| panic!("start beta"));
    let (proxy_b, def_b, kind_b) = start_b
        .creates
        .into_iter()
        .next()
        .expect("proxy_b")
        .into_parts();

    // 2. Early ProxyStopped(proxy_a) arrives BEFORE CreationsSettled -> retained with 0 diagnostics.
    let early_a = supervisor
        .transition(DynamicSupervisorEvent::ProxyStopped(ChildStopped::new(
            proxy_a,
            Err(Crash::Panicked),
            now,
        )))
        .unwrap_or_else(|_| panic!("early_a"));
    assert!(early_a.sends.diagnostics.is_empty());
    assert!(early_a.sends.lifecycle.is_empty());

    // Duplicate early ProxyStopped(proxy_a) MUST NOT be buffered twice; it must emit 1 diagnostic!
    let dup_early_a = supervisor
        .transition(DynamicSupervisorEvent::ProxyStopped(ChildStopped::new(
            proxy_a,
            Err(Crash::Panicked),
            now,
        )))
        .unwrap_or_else(|_| panic!("dup_early_a"));
    assert_eq!(dup_early_a.sends.diagnostics.len(), 1);

    // 3. Settle proxy_b's CreationsSettled FIRST while proxy_a's early_exit is buffered!
    //    `stopped.child == creation` MUST NOT steal proxy_a's early_exit for proxy_b!
    let actor_b = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
        addr: SimAddr(750),
        epoch: 1,
    }));
    let mut beh_b = def_b.initialize().expect("beh_b init").behavior;
    let settled_b = supervisor
        .on(CreationsSettled::new(CreationSettlement::Settled(
            [SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::Established(CommittedChild::new(
                    proxy_b,
                    kind_b,
                    actor_b.clone(),
                )),
            ))]
            .into_iter()
            .collect(),
        )))
        .unwrap_or_else(|_| panic!("settled_b"));
    assert!(settled_b.sends.diagnostics.is_empty());
    let op_b = settled_b
        .sends
        .proxy_operations
        .into_items()
        .pop()
        .expect("proxy_b start op must be emitted");
    assert_eq!(op_b.creation(), proxy_b);

    // 4. Now settle proxy_a's CreationsSettled(Committed) -> `retire_departed_proxy` retires "alpha",
    //    returning WorkerChangeInterrupted(ProxyStopped) + EntryRetired(ProxyStopped) + RejectedProxyStop!
    let actor_a = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
        addr: SimAddr(751),
        epoch: 1,
    }));
    let settled_a = supervisor
        .on(CreationsSettled::new(CreationSettlement::Settled(
            [SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::Established(CommittedChild::new(proxy_a, kind_a, actor_a)),
            ))]
            .into_iter()
            .collect(),
        )))
        .unwrap_or_else(|_| panic!("settled_a"));
    assert_eq!(settled_a.sends.diagnostics.len(), 1);
    let lc_a: Vec<_> = settled_a
        .sends
        .lifecycle
        .into_iter()
        .map(|d| d.message)
        .collect();
    assert_eq!(lc_a.len(), 2);
    assert!(matches!(
        &lc_a[0],
        DynamicLifecycle::WorkerChangeInterrupted {
            key: "alpha",
            interruption: WorkerChangeInterruption::ProxyStopped {
                change: WorkerChange::Start,
            },
            worker: InterruptedWorker::Submission(_),
            ..
        }
    ));
    assert!(matches!(
        &lc_a[1],
        DynamicLifecycle::EntryRetired {
            key: "alpha",
            cause: EntryRetirement::ProxyStopped,
            ..
        }
    ));

    // 5. On "beta" (currently in WaitingForProxyInput with op_b unsettled):
    //    Deliver unrequested ProxyStopped(proxy_b), THEN deliver Beta's retained Initial Ready report
    //    while still AwaitingSettlement (`directory/mod.rs:2590`), THEN settle op_b as Accepted!
    let (_cid_b, ctrl_b, receipt_b) = settle_proxy_control(op_b, actor_b);
    let w_cr = beh_b.on(ctrl_b).expect("b worker create");
    let (wid_b, _wdef_b, wkind_b) = w_cr.creates.into_iter().next().expect("wb").into_parts();
    let wact_b = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
        addr: SimAddr(752),
        epoch: 1,
    }));
    let w_in = beh_b
        .on(CreationsSettled::new(CreationSettlement::Settled(
            [SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::Established(CommittedChild::<
                    StopOnShutdown<StageWorker>,
                    ChildHead,
                >::new(wid_b, wkind_b, wact_b)),
            ))]
            .into_iter()
            .collect(),
        )))
        .expect("wb settled");
    let ireq_b = w_in
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .expect("ireq_b");
    let sact_b = beh_b
        .on(ireq_b.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .expect("ires_b");
    let sreq_b = sact_b
        .sends
        .worker_startups
        .into_requests()
        .pop()
        .expect("sreq_b");
    let _st_b = beh_b.on(sreq_b.started()).expect("started_b");
    let (_perm_b, _plan_b, grant_b) = sreq_b.into_parts();
    let ract_b = beh_b.on(grant_b.resolve(Ok(()), now)).expect("ready_b");
    let rep_b = ract_b
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("rep_b");

    let unreq_b = supervisor
        .transition(DynamicSupervisorEvent::ProxyStopped(ChildStopped::new(
            proxy_b,
            Err(Crash::Panicked),
            now,
        )))
        .unwrap_or_else(|_| panic!("unreq_b"));
    assert_eq!(unreq_b.sends.diagnostics.len(), 1);
    assert!(unreq_b.sends.lifecycle.is_empty());

    let retained_rep_b = supervisor
        .on(ChildReport::from((proxy_b, rep_b, now)))
        .unwrap_or_else(|_| panic!("retained report during ProxyStopped AwaitingSettlement"));
    assert!(retained_rep_b.sends.diagnostics.is_empty());

    let retired_b = supervisor
        .on(SettledItem::Attempted(ItemSettlement::Accepted(receipt_b)))
        .unwrap_or_else(|_| panic!("op_b accepted closes ProxyStopped retirement"));
    let lc_b: Vec<_> = retired_b
        .sends
        .lifecycle
        .into_iter()
        .map(|d| d.message)
        .collect();
    assert_eq!(lc_b.len(), 2);
    assert!(matches!(
        &lc_b[0],
        DynamicLifecycle::WorkerChangeInterrupted {
            key: "beta",
            interruption: WorkerChangeInterruption::ProxyStopped {
                change: WorkerChange::Start,
            },
            worker: InterruptedWorker::ProxyReported(_),
            ..
        }
    ));
    assert!(matches!(
        &lc_b[1],
        DynamicLifecycle::EntryRetired {
            key: "beta",
            cause: EntryRetirement::ProxyStopped,
            ..
        }
    ));

    // 6. Start "alpha" and "beta" again: both early-exit before CreationsSettled, and "alpha"
    //    rejects creation (`StableProxyCreation::Rejected` + buffered `early_exit`) while "beta"
    //    was cancelled (`CancellingProxyCreation` + buffered `early_exit`)!
    let s_a2 = supervisor
        .receive(
            SimAddr(1),
            DynamicCommand::Start {
                key: "alpha",
                submission: WorkerSubmission::immediate(StageWorker(3)),
                reply_to: ReplyRoute::logical(logical_to(954)),
            },
        )
        .unwrap_or_else(|_| panic!("s_a2"));
    let created_a2 = s_a2.creates.into_iter().next().expect("pa2");
    let pa2 = created_a2.id();

    let s_b2 = supervisor
        .receive(
            SimAddr(1),
            DynamicCommand::Start {
                key: "beta",
                submission: WorkerSubmission::immediate(StageWorker(4)),
                reply_to: ReplyRoute::logical(logical_to(955)),
            },
        )
        .unwrap_or_else(|_| panic!("s_b2"));
    let (pb2, _db2, kb2) = s_b2.creates.into_iter().next().expect("pb2").into_parts();
    let b2_start_replies = s_b2.sends.start_replies.into_deliveries();
    let b2_receipt = match b2_start_replies.into_iter().next().expect("b2 start reply") {
        ReplyDelivery::Logical(d) => d.message.expect("b2 start accepted"),
        ReplyDelivery::Established(d) => d.message.expect("b2 start accepted"),
    };

    let ea2 = supervisor
        .transition(DynamicSupervisorEvent::ProxyStopped(ChildStopped::new(
            pa2,
            Err(Crash::Panicked),
            now,
        )))
        .unwrap_or_else(|_| panic!("ea2"));
    assert!(ea2.sends.diagnostics.is_empty());

    // Second distinct early exit while `early_exits` is non-empty (`exit.child != creation`)!
    let eb2 = supervisor
        .transition(DynamicSupervisorEvent::ProxyStopped(ChildStopped::new(
            pb2,
            Err(Crash::Panicked),
            now,
        )))
        .unwrap_or_else(|_| panic!("eb2"));
    assert!(eb2.sends.diagnostics.is_empty());

    let cancel_b2 = supervisor
        .receive(
            SimAddr(1),
            DynamicCommand::Cancel {
                authority: b2_receipt.cancel,
                reply_to: ReplyRoute::logical(logical_to(956)),
            },
        )
        .unwrap_or_else(|_| panic!("cancel_b2"));
    let cancel_replies = cancel_b2.sends.cancel_replies.into_deliveries();
    let cancel_msg = match &cancel_replies[0] {
        ReplyDelivery::Logical(d) => &d.message,
        ReplyDelivery::Established(d) => &d.message,
    };
    assert!(matches!(cancel_msg, CancellationReceipt::Returned { .. }));

    let rej_a2 = supervisor
        .on(CreationsSettled::new(CreationSettlement::Settled(
            [SettledItem::Unattempted(RoutedCreation::new(
                created_a2, 754,
            ))]
            .into_iter()
            .collect(),
        )))
        .unwrap_or_else(|_| panic!("rej_a2"));
    assert_eq!(rej_a2.sends.diagnostics.len(), 1);

    let actor_b2 = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
        addr: SimAddr(753),
        epoch: 1,
    }));
    let settled_b2 = supervisor
        .on(CreationsSettled::new(CreationSettlement::Settled(
            [SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::Established(CommittedChild::new(pb2, kb2, actor_b2)),
            ))]
            .into_iter()
            .collect(),
        )))
        .unwrap_or_else(|_| panic!("settled_b2"));
    let lc_b2: Vec<_> = settled_b2
        .sends
        .lifecycle
        .into_iter()
        .map(|d| d.message)
        .collect();
    assert!(matches!(
        lc_b2.as_slice(),
        [
            DynamicLifecycle::OperationCancelled {
                key: "beta",
                outcome: CancellationOutcome::WorkerReturned,
                ..
            },
            DynamicLifecycle::EntryRetired {
                key: "beta",
                cause: EntryRetirement::Cancellation,
                ..
            }
        ]
    ));
}

#[test]
fn loop3_child_shutdown_and_coordinator_mutant_kill() {
    let now = Instant::now();
    let app = DynamicChildApp::issue();
    let initial_store = app.initial_store;
    let gateway = app.gateway;
    let mut seq = CreationSequence::new();
    let _ = seq.issue();
    let _ = seq.issue();
    let _ = seq.issue();
    let dyn0 = seq.issue().expect("dyn0");
    let dyn1 = seq.issue().expect("dyn1");
    let dyn2 = seq.issue().expect("dyn2");
    let foreign_child = seq.issue().expect("foreign child");

    let initialized = shutdown_after_children(app)
        .shutdown_phase(StorePhaseRole)
        .shutdown_phase(GatewayPhaseRole)
        .finish()
        .initialize()
        .expect("shutdown plan initializes");
    let mut active = initialized.behavior;
    let mut interp = BfsShutdownPlanInterpreter::default();
    settle_bfs_shutdown_sends_sync(initialized.actions.sends, &mut interp);
    while let Some((_cid, ev)) = interp.creation_events.pop() {
        let next = active.transition(ev).expect("init creation");
        settle_bfs_shutdown_sends_sync(next.sends, &mut interp);
    }
    while let Some(ev) = interp.plan_events.pop_front() {
        let next = active.transition(ev).expect("init plan");
        settle_bfs_shutdown_sends_sync(next.sends, &mut interp);
    }

    // 1. Kill `shutdown_coordinator.rs:1727:19` (`matches!(Stopping) -> true` on `NotEstablished`):
    //    `ChildShutdownRejected(NotEstablished)` while in `ShutdownState::Ready` MUST error with
    //    `UnexpectedChildRejection`!
    let premature_not_est = active.on_path(ChildShutdownRejected::new(
        initial_store,
        ChildShutdownRejection::NotEstablished,
    ));
    let rejected_while_ready = matches!(
        premature_not_est,
        Err(ShutdownCoordinatorError::UnexpectedChildRejection {
            child,
            reason: ChildShutdownRejection::NotEstablished,
        }) if child == initial_store
    );
    assert!(
        rejected_while_ready,
        "NotEstablished while Ready must return UnexpectedChildRejection"
    );

    // 2. Spawn `dyn0` and `dyn1` (both awaiting CreationResolved in `StorePhaseRole`).
    //    - Kill `child_shutdown.rs:981:51` (`&& -> ||` in `RoleChildren::accept_stop`):
    //      while `awaiting` is non-empty and `early_exits` is empty, an unknown `foreign_child`
    //      ChildStopped MUST return `Err(UnexpectedChildStopped)`!
    let sp0 = active
        .receive(MailAddr(1), DynamicChildAppMsg::SpawnEphemeralStore(dyn0))
        .expect("spawn dyn0");
    settle_bfs_shutdown_sends_sync(sp0.sends, &mut interp);
    let sp1 = active
        .receive(MailAddr(1), DynamicChildAppMsg::SpawnEphemeralStore(dyn1))
        .expect("spawn dyn1");
    settle_bfs_shutdown_sends_sync(sp1.sends, &mut interp);
    interp.creation_events.clear();

    let foreign_stop_res = active.on_path(ChildStopped::new(foreign_child, Ok(Exit::Normal), now));
    let foreign_rejected = matches!(
        foreign_stop_res,
        Err(ShutdownCoordinatorError::UnexpectedChildStopped(stopped)) if stopped.child == foreign_child
    );
    assert!(
        foreign_rejected,
        "Unknown foreign ChildStopped while awaiting dynamic births must error"
    );

    // 3. Kill `child_shutdown.rs:991:61` (`== -> !=` in `RoleChildren::establish`) and
    //    `child_shutdown.rs:1489:54` (`!= -> ==` in `early_exits.retain` on rejected creation):
    //    - Both `dyn0` and `dyn1` exit early (`early_exits = [dyn0, dyn1]`).
    //    - Also spawn `dyn2` (stays live, NOT in `early_exits`!).
    //    - Settle `dyn0` as `CreationResolved::rejected`: `early_exits.retain(|e| *e != dyn0)`
    //      MUST keep `dyn1` in `early_exits`!
    //    - Settle `dyn2` as `CreationResolved::birth` BEFORE `dyn1`: `establish(dyn2)` MUST NOT
    //      consume `dyn1`'s `early_exit` (`*exit == child`), so `dyn2` IS established while `dyn1`
    //      (settled next as `CreationResolved::birth`) IS pruned!
    let sp2 = active
        .receive(MailAddr(1), DynamicChildAppMsg::SpawnEphemeralStore(dyn2))
        .expect("spawn dyn2");
    settle_bfs_shutdown_sends_sync(sp2.sends, &mut interp);
    interp.creation_events.clear();

    let _e0 = active
        .on_path(ChildStopped::new(dyn0, Ok(Exit::Normal), now))
        .expect("early stop dyn0");
    let _e1 = active
        .on_path(ChildStopped::new(dyn1, Ok(Exit::Normal), now))
        .expect("early stop dyn1");

    let rej_dyn0 = active
        .on_path::<_, Inside<Inside<Here>>>(CreationResolved::rejected(
            dyn0,
            CreationKind::Birth,
            CreationRejection::EnvironmentFailed,
        ))
        .expect("rejected dyn0");
    settle_bfs_shutdown_sends_sync(rej_dyn0.sends, &mut interp);

    let est_dyn2 = active
        .on_path::<_, Inside<Inside<Here>>>(CreationResolved::birth(dyn2, MailAddr(350)))
        .expect("birth dyn2");
    settle_bfs_shutdown_sends_sync(est_dyn2.sends, &mut interp);

    let est_dyn1 = active
        .on_path::<_, Inside<Inside<Here>>>(CreationResolved::birth(dyn1, MailAddr(351)))
        .expect("birth dyn1 after early stop");
    settle_bfs_shutdown_sends_sync(est_dyn1.sends, &mut interp);

    while let Some(ev) = interp.plan_events.pop_front() {
        let next = active.transition(ev).expect("install updated plan");
        settle_bfs_shutdown_sends_sync(next.sends, &mut interp);
    }

    // 4. Kill `child_shutdown.rs:976:79` (`== -> !=` in `RoleChildren::accept_stop` on `established`):
    //    `Gateway` is at role position 0 (`[gateway]`) and `Store` is at role position 1
    //    (`[initial_store, dyn2]`). Stop `dyn2` pre-shutdown (`accept_stop(dyn2)` must remove `dyn2`
    //    from `Store`, NOT `gateway` from `Gateway`!), then spawn & settle `dyn3` to force a fresh
    //    `ReportShutdownPlan` rebuilt from `ChildShutdownPlan`'s `roles`!
    let _stop_dyn2 = active
        .on_path(ChildStopped::new(dyn2, Ok(Exit::Normal), now))
        .expect("stop dyn2");
    let dyn3 = seq.issue().expect("dyn3");
    let sp3 = active
        .receive(MailAddr(1), DynamicChildAppMsg::SpawnEphemeralStore(dyn3))
        .expect("spawn dyn3");
    settle_bfs_shutdown_sends_sync(sp3.sends, &mut interp);
    interp.creation_events.clear();
    let est_dyn3 = active
        .on_path::<_, Inside<Inside<Here>>>(CreationResolved::birth(dyn3, MailAddr(352)))
        .expect("birth dyn3");
    settle_bfs_shutdown_sends_sync(est_dyn3.sends, &mut interp);
    while let Some(ev) = interp.plan_events.pop_front() {
        let next = active.transition(ev).expect("install rebuilt plan");
        settle_bfs_shutdown_sends_sync(next.sends, &mut interp);
    }

    // 5. Begin `ShutdownRequested`: phase 0 must target ONLY `[initial_store, dyn3]` (neither
    //    `dyn0`, `dyn1`, nor `dyn2`!).
    //    While in `ShutdownState::Stopping` (phase 0), kill `shutdown_coordinator.rs:1618:57`
    //    (`awaiting.contains(&child) -> true`) by verifying an unknown `foreign_child` stop
    //    errors with `UnexpectedChildStopped`, AND stopping phase 0 advances to phase 1 `[gateway]`!
    let draining = active.on(ShutdownRequested).expect("shutdown begins");
    settle_bfs_shutdown_sends_sync(draining.sends, &mut interp);
    let phase0_targets: Vec<CreationId> = interp.shutdown_targets.drain(..).collect();
    assert_eq!(phase0_targets, vec![initial_store, dyn3]);

    let foreign_during_stopping =
        active.on_path(ChildStopped::new(foreign_child, Ok(Exit::Normal), now));
    let foreign_stopping_rejected = matches!(
        foreign_during_stopping,
        Err(ShutdownCoordinatorError::UnexpectedChildStopped(stopped)) if stopped.child == foreign_child
    );
    assert!(
        foreign_stopping_rejected,
        "Unknown foreign ChildStopped during Stopping must error with UnexpectedChildStopped"
    );

    let after_init_store = active
        .on_path(ChildStopped::new(initial_store, Ok(Exit::Normal), now))
        .expect("initial_store stopped");
    settle_bfs_shutdown_sends_sync(after_init_store.sends, &mut interp);
    assert!(interp.shutdown_targets.is_empty());

    let after_dyn3 = active
        .on_path(ChildStopped::new(dyn3, Ok(Exit::Normal), now))
        .expect("dyn3 stopped -> phase 1 gateway");
    settle_bfs_shutdown_sends_sync(after_dyn3.sends, &mut interp);
    let phase1_targets: Vec<CreationId> = interp.shutdown_targets.drain(..).collect();
    assert_eq!(phase1_targets, vec![gateway]);

    let finished = active
        .on_path(ChildStopped::new(gateway, Ok(Exit::Normal), now))
        .expect("gateway stopped");
    assert_eq!(finished.become_, Step::Stop(Stopped));
}

#[test]
fn loop3_fixed_supervisor_take_unissued_and_rejected_initial_conflict_mutant_kill() {
    let origin = Instant::now();

    // Part A: Kill `roster/recovery/mod.rs:2317:9` (`take_unissued -> vec![]`) and `2323:22`
    // (`strategy.recovers_peer -> false` in `take_unissued`):
    // Under `RestForOne` + 5s restart delay over `[Alpha, Beta, Gamma]`:
    // 1. Crash Gamma (pos 2) -> prepare Gamma (1 role) -> Gamma sits in `Admitted` waiting on 5s timer 0.
    // 2. Crash Beta (pos 1) -> `take_unissued` MUST pull Gamma out of `Admitted` into Beta's
    //    `Preparing` batch so Beta's `PrepareWorkers` demands TWO submissions (`[Beta, Gamma]`),
    //    NOT one! And firing timer 0 while `[Beta, Gamma]` is `Preparing` MUST NOT restart Gamma!
    let roles = OrderedRoles::new(StageRole::Alpha, [StageRole::Beta, StageRole::Gamma])
        .expect("three roles");
    let policy = RosterRecoveryPolicy {
        strategy: RosterStrategy::RestForOne,
        limit: RestartLimit::new(10, Duration::from_secs(60)),
        delay: RestartRelease::constant(Duration::from_secs(5)).expect("5s delay"),
    };
    let mut rig = FixedClusterRig::boot(
        roles,
        3,
        Recovery::permanent(StageWorkshop, policy),
        FailureReaction::StopSupervisor,
        PreparationMode::Manual,
        origin,
    );
    let p_ids = rig.ordered_proxy_ids();
    let beta_p = p_ids[1];
    let gamma_p = p_ids[2];

    let g_stop = rig.emit_worker_crash_from_proxy(gamma_p, origin);
    let g_act = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(g_stop))
        .unwrap_or_else(|_| panic!("gamma crash"));
    rig.settle_supervisor_actions(g_act);
    let g_prep = rig.pending_preparations.pop_front().expect("gamma prep");
    let (g_started, g_starting) = g_prep.start();
    let gs_act = rig
        .supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationStarted(
            SettledItem::Attempted(ItemSettlement::Accepted(g_started)),
        ))
        .unwrap_or_else(|_| panic!("gamma prep start"));
    rig.settle_supervisor_actions(gs_act);
    let ControlFlow::Break(g_done) =
        g_starting.accept(WorkerSubmission::immediate(StageWorker(21)))
    else {
        panic!("Gamma alone is 1 role");
    };
    let gr_act = rig
        .supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationReturned(g_done))
        .unwrap_or_else(|_| panic!("gamma admitted to 5s timer"));
    rig.settle_supervisor_actions(gr_act);
    assert_eq!(rig.timers.len(), 1);

    // Crash Beta (pos 1) while Gamma (pos 2) is unissued in `Admitted`:
    let b_stop = rig.emit_worker_crash_from_proxy(beta_p, origin + Duration::from_millis(10));
    let b_act = rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(b_stop))
        .unwrap_or_else(|_| panic!("beta crash steals unissued gamma"));
    rig.settle_supervisor_actions(b_act);
    let bg_prep = rig
        .pending_preparations
        .pop_front()
        .expect("beta+gamma batch prep");
    let (bg_started, bg_starting) = bg_prep.start();
    let bgs_act = rig
        .supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationStarted(
            SettledItem::Attempted(ItemSettlement::Accepted(bg_started)),
        ))
        .unwrap_or_else(|_| panic!("bg prep start"));
    rig.settle_supervisor_actions(bgs_act);

    // `bg_starting.accept(...)` MUST return `Continue` (2 roles `[Beta, Gamma]`), NOT `Break` (1 role)!
    let ControlFlow::Continue(bg_after_beta) =
        bg_starting.accept(WorkerSubmission::immediate(StageWorker(22)))
    else {
        panic!("take_unissued failed to include unissued Gamma in Beta's RestForOne preparation!");
    };

    // Firing Gamma's old 5s timer while `[Beta, Gamma]` is still `Preparing` must NOT make Gamma Ready!
    rig.fire_due_timers(origin + Duration::from_secs(6));
    let snap_mid = rig.query_snapshot();
    assert!(matches!(snap_mid.members[2], MemberStatus::Recovering));

    let ControlFlow::Break(bg_done) =
        bg_after_beta.accept(WorkerSubmission::immediate(StageWorker(23)))
    else {
        panic!("2nd role completes [Beta, Gamma]");
    };
    let bgr_act = rig
        .supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationReturned(bg_done))
        .unwrap_or_else(|_| panic!("bg prep returned"));
    rig.settle_supervisor_actions(bgr_act);
    rig.fire_due_timers(origin + Duration::from_secs(12));
    let snap_done = rig.query_snapshot();
    assert!(matches!(snap_done.members[1], MemberStatus::Ready { .. }));
    assert!(matches!(snap_done.members[2], MemberStatus::Ready { .. }));

    // Part B: Kill `roster/recovery/mod.rs:1739:18` (`pending.rejected() -> false` in
    // `RecoveryMember::conflict`):
    // 1. Boot `[Alpha, Beta, Gamma]` under `RestForOne` + 5s delay + `FailureReaction::RetireMember`.
    // 2. Settle Alpha & Beta to `Online` while holding Gamma's initial `op_gamma` unsettled.
    // 3. Crash Beta -> `[Beta, Gamma(Initial)]` enters `Preparing`.
    // 4. While `[Beta, Gamma(Initial)]` is in `Preparing`, settle `op_gamma` as `Rejected(ClosedControlLane)`
    //    (so `Gamma`'s `pending.rejected() == true`!) AND crash `Alpha` (so `Alpha` enters `AwaitingRecovery`).
    // 5. Return `[Beta, Gamma]`'s `WorkerPreparationReturned`: `admit_recovery` runs `recover_waiting`
    //    BEFORE `return_failed_startups`, evaluating `RecoveryMember::conflict` on `Gamma` where
    //    `pending.rejected() == true` -> MUST see `PeerConflict::Unrecoverable` and reject `Alpha`'s
    //    recovery with `FixedDiagnostic::UnexpectedInput` (leaving 0 new `worker_preparations`)!
    let lc_to = logical_to::<FixedLifecycle<StageRole, StageWorker, ImmediateStartup>>(991);
    let diag_to = logical_to::<
        FixedDiagnostic<
            StageRole,
            StageWorker,
            ImmediateStartup,
            StageWorkshop,
            MixedReplies,
            MixedReplies,
        >,
    >(992);
    let sup_def = roster_new(
        |_role: &StageRole| WorkerSubmission::immediate(StageWorker(1)),
        OrderedRoles::new(StageRole::Alpha, [StageRole::Beta, StageRole::Gamma])
            .expect("three roles"),
        RosterConfig {
            startup: StartupLimit::new(3).expect("startup 3"),
            recovery: Recovery::permanent(StageWorkshop, policy),
            failure: FailureReaction::RetireMember,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(diag_to),
        },
    )
    .publish_lifecycle(lc_to)
    .status_by_address()
    .capabilities_by_address()
    .build()
    .unwrap_or_else(|_| panic!("builds"));

    let init2 = sup_def.initialize().unwrap_or_else(|_| panic!("inits"));
    let mut sup2 = init2.behavior;
    let mut pids2 = Vec::new();
    let mut pacts2 = Vec::new();
    let mut pbehs2 = Vec::new();
    let mut b_settle = Vec::new();
    for (idx, cr) in init2.actions.creates.into_iter().enumerate() {
        let (id, pdef, kind) = cr.into_parts();
        let pact = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
            addr: SimAddr(5_200 + idx as u64),
            epoch: id.get(),
        }));
        pids2.push(id);
        pacts2.push(pact.clone());
        pbehs2.push(pdef.initialize().expect("p init").behavior);
        b_settle.push(SettledItem::Attempted(ItemSettlement::Accepted(
            ChildCreationOutcome::Established(CommittedChild::new(id, kind, pact)),
        )));
    }
    let births2 = sup2
        .transition(FixedSupervisorEvent::ProxyCreationsSettled(
            CreationsSettled::new(CreationSettlement::Settled(b_settle.into_iter().collect())),
        ))
        .unwrap_or_else(|_| panic!("births2"));
    let mut ops2 = births2.sends.proxy_operations.into_items();
    let op_g2 = ops2.pop().expect("op_g2");
    let op_b2 = ops2.pop().expect("op_b2");
    let op_a2 = ops2.pop().expect("op_a2");

    let boot_one = |sup: &mut Active<TestFixedSupervisor>,
                    pbeh: &mut Active<StableProxy<StageWorker, ImmediateStartup>>,
                    pid: CreationId,
                    pact: EstablishedActor<StableProxy<StageWorker, ImmediateStartup>>,
                    op: ProxyOperation<Here, StageWorker, ImmediateStartup>,
                    seed: u64|
     -> CreationId {
        let (_c, ctrl, rec) = settle_proxy_control(op, pact);
        let _in_ok = sup
            .transition(FixedSupervisorEvent::ProxyInputSettled(
                SettledItem::Attempted(ItemSettlement::Accepted(rec)),
            ))
            .unwrap_or_else(|_| panic!("in_ok"));
        let wcr = pbeh.on(ctrl).expect("ctrl");
        let (wid, _wd, wk) = wcr.creates.into_iter().next().expect("w").into_parts();
        let wact = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
            addr: SimAddr(seed),
            epoch: wid.get(),
        }));
        let win = pbeh
            .on(CreationsSettled::new(CreationSettlement::Settled(
                [SettledItem::Attempted(ItemSettlement::Accepted(
                    ChildCreationOutcome::Established(CommittedChild::<
                        StopOnShutdown<StageWorker>,
                        ChildHead,
                    >::new(wid, wk, wact)),
                ))]
                .into_iter()
                .collect(),
            )))
            .expect("win");
        let ir = win
            .sends
            .worker_initializations
            .into_requests()
            .pop()
            .expect("ir");
        let sa = pbeh
            .on(ir.resolve(WorkerInitializationOutcome::ReadyForStartup))
            .expect("sa");
        let sr = sa.sends.worker_startups.into_requests().pop().expect("sr");
        let _st = pbeh.on(sr.started()).expect("st");
        let (_pm, _pl, gr) = sr.into_parts();
        let ra = pbeh.on(gr.resolve(Ok(()), origin)).expect("ra");
        let out = ra.sends.owner_outcomes.into_requests().pop().expect("out");
        let _r_ok = sup
            .transition(FixedSupervisorEvent::ProxyReported(ChildReport::from((
                pid, out, origin,
            ))))
            .unwrap_or_else(|_| panic!("r_ok"));
        wid
    };

    let wid_a2 = boot_one(
        &mut sup2,
        &mut pbehs2[0],
        pids2[0],
        pacts2[0].clone(),
        op_a2,
        5_300,
    );
    let wid_b2 = boot_one(
        &mut sup2,
        &mut pbehs2[1],
        pids2[1],
        pacts2[1].clone(),
        op_b2,
        5_301,
    );

    // Crash Beta -> `[Beta, Gamma(Initial)]` enters `Preparing`!
    let b2_crash = pbehs2[1]
        .on(ChildStopped::new(wid_b2, Err(Crash::Panicked), origin))
        .expect("b2 crash");
    let b2_rep = b2_crash
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("b2 rep");
    let b2_prep_act = sup2
        .transition(FixedSupervisorEvent::ProxyReported(ChildReport::from((
            pids2[1], b2_rep, origin,
        ))))
        .unwrap_or_else(|_| panic!("b2 prep"));
    let prep2 = b2_prep_act
        .sends
        .worker_preparations
        .into_items()
        .pop()
        .expect("prep2");
    let (p2_started, p2_starting) = prep2.start();
    let _p2s = sup2
        .transition(FixedSupervisorEvent::WorkerPreparationStarted(
            SettledItem::Attempted(ItemSettlement::Accepted(p2_started)),
        ))
        .unwrap_or_else(|_| panic!("p2 started"));

    // Reject Gamma's initial `op_g2` while `[Beta, Gamma]` is `Preparing`, AND crash Alpha!
    let mut dead_g = ProxyControlHost::<StageWorker, ImmediateStartup> {
        proxy: None,
        admitted: None,
    };
    let mut g_prog = Some(InterpretationProgress::Original(op_g2));
    ProxyOperation::settle(&mut g_prog, &mut dead_g);
    let Some(InterpretationProgress::Completed(g_comp)) = g_prog else {
        panic!("g_prog completes");
    };
    let _g_rej = sup2
        .transition(FixedSupervisorEvent::ProxyInputSettled(
            SettledItem::Attempted(g_comp.into_settlement()),
        ))
        .unwrap_or_else(|_| panic!("g_rej accepted into Preparing"));

    let a2_crash = pbehs2[0]
        .on(ChildStopped::new(wid_a2, Err(Crash::Panicked), origin))
        .expect("a2 crash");
    let a2_rep = a2_crash
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("a2 rep");
    let _a2_wait = sup2
        .transition(FixedSupervisorEvent::ProxyReported(ChildReport::from((
            pids2[0], a2_rep, origin,
        ))))
        .unwrap_or_else(|_| panic!("a2 awaits recovery"));

    // Return `[Beta, Gamma]` preparation -> `RecoveryMember::conflict` sees `pending.rejected()`
    // (`PeerConflict::Unrecoverable`) and refuses to start a new `[Alpha, Beta, Gamma]` preparation!
    let ControlFlow::Continue(p2_mid) =
        p2_starting.accept(WorkerSubmission::immediate(StageWorker(31)))
    else {
        panic!("2 roles");
    };
    let ControlFlow::Break(p2_done) = p2_mid.accept(WorkerSubmission::immediate(StageWorker(32)))
    else {
        panic!("2nd completes");
    };
    let after_p2 = sup2
        .transition(FixedSupervisorEvent::WorkerPreparationReturned(p2_done))
        .unwrap_or_else(|_| panic!("p2 returned"));
    assert!(
        after_p2.sends.worker_preparations.is_empty(),
        "Rejected initial peer in Admitted must report PeerConflict::Unrecoverable and block Alpha's coordinated recovery"
    );
    assert!(
        !after_p2.sends.diagnostics.is_empty(),
        "Unrecoverable peer conflict must emit diagnostic"
    );

    // Part C: Under `OneForAll`, crashing middle role `Beta` (pos 1) must partition `Alpha` (pos 0)
    // into `before_trigger` ahead of `Beta` (pos 1) and `Gamma` (pos 2) into `after_trigger`,
    // so `PrepareWorkers` requests `[Alpha, Beta, Gamma]` in strict declaration order!
    let one_for_all_policy = RosterRecoveryPolicy {
        strategy: RosterStrategy::OneForAll,
        limit: RestartLimit::new(10, Duration::from_secs(60)),
        delay: RestartRelease::immediate(),
    };
    let mut ofa_rig = FixedClusterRig::boot(
        OrderedRoles::new(StageRole::Alpha, [StageRole::Beta, StageRole::Gamma])
            .expect("three roles"),
        3,
        Recovery::permanent(StageWorkshop, one_for_all_policy),
        FailureReaction::StopSupervisor,
        PreparationMode::Manual,
        origin,
    );
    let ofa_pids = ofa_rig.ordered_proxy_ids();
    let ofa_beta_stop = ofa_rig.emit_worker_crash_from_proxy(ofa_pids[1], origin);
    let ofa_act = ofa_rig
        .supervisor
        .transition(FixedSupervisorEvent::ProxyReported(ofa_beta_stop))
        .unwrap_or_else(|_| panic!("ofa beta stop"));
    ofa_rig.settle_supervisor_actions(ofa_act);
    let ofa_prep = ofa_rig
        .pending_preparations
        .pop_front()
        .expect("ofa batch prep");
    let (_ofa_started, mut ofa_starting) = ofa_prep.start();
    let (_, &first_role, _) = ofa_starting.source_role_and_context();
    assert_eq!(
        first_role,
        StageRole::Alpha,
        "before_trigger partition (pos < trigger) must place Alpha first when Beta triggers OneForAll"
    );
    let ControlFlow::Continue(mut ofa_second) =
        ofa_starting.accept(WorkerSubmission::immediate(StageWorker(41)))
    else {
        panic!("3 roles");
    };
    let (_, &second_role, _) = ofa_second.source_role_and_context();
    assert_eq!(second_role, StageRole::Beta);
    let ControlFlow::Continue(mut ofa_third) =
        ofa_second.accept(WorkerSubmission::immediate(StageWorker(42)))
    else {
        panic!("3 roles");
    };
    let (_, &third_role, _) = ofa_third.source_role_and_context();
    assert_eq!(third_role, StageRole::Gamma);
}

// ============================================================================
// 20. Loop 3 Failing Defect Witness Discovered by L3 CanonicalBfsExplorer
// ============================================================================

/// [LOOP3-BUG-1] Discovered by `bfs_explorer_dynamic_supervisor_early_stop_and_settlement_interleavings`
/// (`EntryCapacity(1)`):
///
/// In `crates/actors/src/templates/supervisor/directory/mod.rs:2296-2300`, Blue Team handled
/// `ProxyInputCustody::AwaitingOutcome(_)` (when a `StableProxy` crashes/stops after its
/// `ProxyControl::Start` or `Replace` was accepted into its mailbox, taking the worker with it
/// without emitting a `ProxyOutcome`) **ONLY** inside `ProxyInputPurpose::ProxyStopped`.
///
/// When `DynamicCommand::Stop`, `DynamicCommand::Cancel`, or `DynamicSupervisorEvent::Shutdown`
/// arrives *before* `ProxyStopped` (putting the entry into `DynamicEntryPhase::Retiring` under
/// `ProxyInputPurpose::InterruptedStart`, `ProxyInputPurpose::Cancellation`, or
/// `ProxyInputPurpose::SupervisorStart` / `SupervisorReplacement` at
/// `directory/mod.rs:2192-2245` and `2338-2352`), `close_retirement` calls
/// `input.into_interrupted_worker()` on `ProxyInputCustody::AwaitingOutcome(_)`, returning `Err`:
/// 1. Under `Stop("alpha")` or `Cancel("alpha")`, `"alpha"` wedges **forever** in
///    `DynamicStatus::Retiring` even after all proxy operations have settled and the proxy child
///    has terminated (`ChildStopped`), permanently leaking `EntryCapacity(1)`!
/// 2. Under `DynamicSupervisorEvent::Shutdown(ShutdownRequested)` with
///    `ActorDrainPolicy::WaitForActorGraph`, **`DynamicSupervisor` itself hangs forever in
///    `Step::Continue`** even after all `0` child actors remain alive!
#[test]
fn red_witness_loop3_dynamic_supervisor_retiring_wedges_when_proxy_stops_awaiting_outcome() {
    let now = Instant::now();
    let boot_dynamic = || {
        let lifecycle_to =
            logical_to::<DynamicLifecycle<&'static str, StageWorker, ImmediateStartup>>(960);
        let diagnostic_to =
            logical_to::<DynamicDiagnostic<&'static str, StageWorker, ImmediateStartup>>(961);
        dynamic_new::<&'static str, StageWorker, ImmediateStartup, _, _>(DynamicConfig {
            entries: EntryCapacity::new(1).expect("capacity 1"),
            startup: StartupLimit::new(1).expect("startup 1"),
            exit: UnexpectedExit::Retire,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            lifecycle: lifecycle_to,
            diagnostics: DiagnosticDisposition::deliver_to(diagnostic_to),
        })
        .replies_by_address()
        .initialize()
        .unwrap_or_else(|_| panic!("dynamic supervisor initializes"))
        .behavior
    };

    // Case A: Exact minimal FIFO BFS trace with `Stop("alpha")`:
    //   [StartAlpha, SettleCreationCommitted(1), SettleProxyOpAcceptedBeforeOutcome(0), StopAlpha, EarlyProxyCrash(1)]
    //   + drain `ProxyOperation::shutdown` (`Rejected(ClosedControlLane)`).
    let mut sup_stop = boot_dynamic();
    let s1 = sup_stop
        .receive(
            SimAddr(1),
            DynamicCommand::Start {
                key: "alpha",
                submission: WorkerSubmission::immediate(StageWorker(1)),
                reply_to: ReplyRoute::logical(logical_to(962)),
            },
        )
        .unwrap_or_else(|_| panic!("start alpha"));
    let (p1_id, _p1_def, p1_kind) = s1.creates.into_iter().next().expect("proxy 1").into_parts();
    let p1_actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
        addr: SimAddr(760),
        epoch: 1,
    }));
    let c1 = sup_stop
        .on(CreationsSettled::new(CreationSettlement::Settled(
            [SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::Established(CommittedChild::new(
                    p1_id,
                    p1_kind,
                    p1_actor.clone(),
                )),
            ))]
            .into_iter()
            .collect(),
        )))
        .unwrap_or_else(|_| panic!("proxy 1 creation settled"));
    let op_start = c1
        .sends
        .proxy_operations
        .into_items()
        .pop()
        .expect("start op");
    let (_cid, _ctrl, receipt_start) = settle_proxy_control(op_start, p1_actor);
    let _awaiting_outcome = sup_stop
        .on(SettledItem::Attempted(ItemSettlement::Accepted(
            receipt_start,
        )))
        .unwrap_or_else(|_| panic!("start op accepted -> WaitingForProxyOutcome"));

    let stop_cmd = sup_stop
        .receive(
            SimAddr(1),
            DynamicCommand::Stop {
                key: "alpha",
                reply_to: ReplyRoute::logical(logical_to(963)),
            },
        )
        .unwrap_or_else(|_| panic!("Stop(\"alpha\") accepted -> Retiring(InterruptedStart)"));
    let op_shut = stop_cmd
        .sends
        .proxy_operations
        .into_items()
        .pop()
        .expect("shutdown op");

    // Proxy 1 crashes during StartupPlan before emitting ProxyOutcome::Initial; op_shut rejects on dead lane.
    let _crashed = sup_stop
        .transition(DynamicSupervisorEvent::ProxyStopped(ChildStopped::new(
            p1_id,
            Err(Crash::Panicked),
            now,
        )))
        .unwrap_or_else(|_| panic!("ProxyStopped accepted"));
    let mut dead_host = ProxyControlHost::<StageWorker, ImmediateStartup> {
        proxy: None,
        admitted: None,
    };
    let mut progress = Some(InterpretationProgress::Original(op_shut));
    ProxyOperation::settle(&mut progress, &mut dead_host);
    let Some(InterpretationProgress::Completed(completed)) = progress else {
        panic!("shutdown rejection completes");
    };
    let _shut_rejected = sup_stop
        .on(SettledItem::Attempted(completed.into_settlement()))
        .unwrap_or_else(|_| panic!("shutdown op rejection settled"));

    let q_act = sup_stop
        .receive(
            SimAddr(1),
            DynamicCommand::Query {
                key: "alpha",
                reply_to: ReplyRoute::logical(logical_to(964)),
            },
        )
        .unwrap_or_else(|_| panic!("query alpha"));
    let q_deliveries = q_act.sends.query_replies.into_deliveries();
    let q_msg = match &q_deliveries[0] {
        ReplyDelivery::Logical(d) => &d.message,
        ReplyDelivery::Established(d) => &d.message,
    };
    let stop_retired = matches!(q_msg, QueryReply::Unknown { key: "alpha" });

    // Case B: `DynamicSupervisorEvent::Shutdown(ShutdownRequested)` (`SupervisorStart`) wedges
    // the entire `DynamicSupervisor` forever in `Step::Continue` even after all 0 children remain!
    let mut sup_drain = boot_dynamic();
    let s2 = sup_drain
        .receive(
            SimAddr(1),
            DynamicCommand::Start {
                key: "alpha",
                submission: WorkerSubmission::immediate(StageWorker(2)),
                reply_to: ReplyRoute::logical(logical_to(965)),
            },
        )
        .unwrap_or_else(|_| panic!("start alpha 2"));
    let (p2_id, _p2_def, p2_kind) = s2.creates.into_iter().next().expect("proxy 2").into_parts();
    let p2_actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
        addr: SimAddr(761),
        epoch: 1,
    }));
    let c2 = sup_drain
        .on(CreationsSettled::new(CreationSettlement::Settled(
            [SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::Established(CommittedChild::new(
                    p2_id,
                    p2_kind,
                    p2_actor.clone(),
                )),
            ))]
            .into_iter()
            .collect(),
        )))
        .unwrap_or_else(|_| panic!("proxy 2 creation settled"));
    let op_start2 = c2
        .sends
        .proxy_operations
        .into_items()
        .pop()
        .expect("start op 2");
    let (_cid2, _ctrl2, receipt_start2) = settle_proxy_control(op_start2, p2_actor);
    let _await2 = sup_drain
        .on(SettledItem::Attempted(ItemSettlement::Accepted(
            receipt_start2,
        )))
        .unwrap_or_else(|_| panic!("start op 2 accepted"));

    let draining = sup_drain
        .on(ShutdownRequested)
        .unwrap_or_else(|_| panic!("ShutdownRequested accepted"));
    let op_shut2 = draining
        .sends
        .proxy_operations
        .into_items()
        .pop()
        .expect("supervisor shutdown op");
    let _crashed2 = sup_drain
        .transition(DynamicSupervisorEvent::ProxyStopped(ChildStopped::new(
            p2_id,
            Err(Crash::Panicked),
            now,
        )))
        .unwrap_or_else(|_| panic!("ProxyStopped 2 accepted"));
    let mut dead_host2 = ProxyControlHost::<StageWorker, ImmediateStartup> {
        proxy: None,
        admitted: None,
    };
    let mut progress2 = Some(InterpretationProgress::Original(op_shut2));
    ProxyOperation::settle(&mut progress2, &mut dead_host2);
    let Some(InterpretationProgress::Completed(completed2)) = progress2 else {
        panic!("shutdown 2 rejection completes");
    };
    let after_all_dead = sup_drain
        .on(SettledItem::Attempted(completed2.into_settlement()))
        .unwrap_or_else(|_| panic!("shutdown 2 settled"));
    let supervisor_stopped = after_all_dead.become_ == Step::Stop(Stopped);

    assert!(
        stop_retired && supervisor_stopped,
        "[LOOP3-BUG-1] DynamicSupervisor::close_retirement (directory/mod.rs:2192-2245, 2338-2352) wedged when proxy crashed in AwaitingOutcome after Stop/Shutdown: stop_retired={stop_retired}, supervisor_stopped={supervisor_stopped} (become_={:?})",
        after_all_dead.become_
    );
}

// ----------------------------------------------------------------------------
// Suite 4: ChildShutdownPlan Exhaustive L3 CanonicalBfsExplorer
// ----------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum PlanChildSlot {
    InitialStore,
    Gateway,
    DynamicStoreZero,
    DynamicStoreOne,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum PlanChildLifecycle {
    Unborn,
    ObservingBirth,
    Live,
    StoppedBeforeShutdown,
    RacingShutdownBothPending,
    RacingShutdownOnlyStopPending,
    RacingShutdownOnlyRejectionPending,
    Terminated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum PlanOwnerPhase {
    Running,
    ShuttingDown,
    Stopped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum ShutdownPlanBfsStep {
    SpawnDynamic(PlanChildSlot),
    SettleCreationObservation(PlanChildSlot),
    InstallNextReportedPlan,
    PreShutdownNormalExit(PlanChildSlot),
    RequestShutdown,
    SettleShutdownStop(PlanChildSlot),
    BeginShutdownRace(PlanChildSlot),
    DeliverShutdownNotEstablished(PlanChildSlot),
    DeliverRacingChildStop(PlanChildSlot),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ShutdownPlanCanonicalNode {
    owner_phase: PlanOwnerPhase,
    children: [PlanChildLifecycle; 4],
    pending_plan_reports: usize,
    pending_shutdown_requests: Vec<PlanChildSlot>,
}

struct BfsShutdownPlanInterpreter<Event> {
    creation_events: Vec<(CreationId, Event)>,
    plan_events: VecDeque<Event>,
    shutdown_targets: Vec<CreationId>,
    next_addr: u64,
}

impl<Event> Default for BfsShutdownPlanInterpreter<Event> {
    fn default() -> Self {
        Self {
            creation_events: Vec::new(),
            plan_events: VecDeque::new(),
            shutdown_targets: Vec::new(),
            next_addr: 300,
        }
    }
}

impl<Event, Plan, Path> InterpretItem<ReportShutdownPlan<Plan>, Event, Path>
    for BfsShutdownPlanInterpreter<Event>
where
    Event: EventIngress<Here, InstallShutdownPlan<Plan>> + Send,
    Plan: Send,
{
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<ReportShutdownPlan<Plan>>,
        received: &'a mut Option<<ReportShutdownPlan<Plan> as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        ReportShutdownPlan<Plan>: 'a,
    {
        if received.is_some() {
            return ready(());
        }
        let Some(request) = input.take() else {
            return ready(());
        };
        self.plan_events.push_back(request.into_event());
        *received = Some(ItemSettlement::Accepted(()));
        ready(())
    }
}

impl<Event, P, Occurrence, Path> InterpretItem<ObserveCreation<P, Occurrence>, Event, Path>
    for BfsShutdownPlanInterpreter<Event>
where
    Event: InjectEvent<CreationResolved<MailAddr>, Path> + Send,
    P: Protocol<Addr = MailAddr>,
{
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<ObserveCreation<P, Occurrence>>,
        received: &'a mut Option<<ObserveCreation<P, Occurrence> as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        ObserveCreation<P, Occurrence>: 'a,
    {
        if received.is_some() {
            return ready(());
        }
        let Some(request) = input.take() else {
            return ready(());
        };
        let address = MailAddr(self.next_addr);
        self.next_addr += 1;
        let event =
            Ingress::<_, Path>::new().event(CreationResolved::birth(request.creation, address));
        self.creation_events.push((request.creation, event));
        *received = Some(ItemSettlement::Accepted(()));
        ready(())
    }
}

impl<Event, Child, Occurrence, Path> InterpretItem<ShutdownChild<Child, Occurrence>, Event, Path>
    for BfsShutdownPlanInterpreter<Event>
where
    Event: Send,
    Child: Behavior<Protocol: Protocol<Addr = MailAddr>>,
{
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<ShutdownChild<Child, Occurrence>>,
        received: &'a mut Option<<ShutdownChild<Child, Occurrence> as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        ShutdownChild<Child, Occurrence>: 'a,
    {
        if received.is_some() {
            return ready(());
        }
        let Some(request) = input.take() else {
            return ready(());
        };
        self.shutdown_targets.push(request.child);
        *received = Some(ItemSettlement::Accepted(()));
        ready(())
    }
}

fn settle_bfs_shutdown_sends_sync<Sends, Event>(
    sends: Sends,
    interpreter: &mut BfsShutdownPlanInterpreter<Event>,
) where
    Event: Send,
    Sends: InterpretSends<BfsShutdownPlanInterpreter<Event>, Event, Here>,
    Sends::Settlements: ClassifySettlement,
{
    let mut progress = Some(InterpretationProgress::Original(sends));
    {
        let fut =
            <Sends as InterpretSends<BfsShutdownPlanInterpreter<Event>, Event, Here>>::interpret(
                &mut progress,
                interpreter,
            );
        let mut pinned = pin!(fut);
        let mut cx = Context::from_waker(Waker::noop());
        let poll_res = pinned.as_mut().poll(&mut cx);
        assert!(matches!(poll_res, Poll::Ready(())));
    }
    let Some(InterpretationProgress::Completed(Interpretation::Complete(settlements))) = progress
    else {
        panic!("synchronous shutdown-plan interpreter must complete");
    };
    assert_eq!(settlements.settlement_status(), SettlementStatus::Accepted);
}

#[test]
fn bfs_explorer_child_shutdown_plan_dynamic_births_and_stops() {
    const MAX_DEPTH: usize = 5;

    let slot_index = |slot: PlanChildSlot| -> usize {
        match slot {
            PlanChildSlot::InitialStore => 0,
            PlanChildSlot::Gateway => 1,
            PlanChildSlot::DynamicStoreZero => 2,
            PlanChildSlot::DynamicStoreOne => 3,
        }
    };
    let all_slots = [
        PlanChildSlot::InitialStore,
        PlanChildSlot::Gateway,
        PlanChildSlot::DynamicStoreZero,
        PlanChildSlot::DynamicStoreOne,
    ];

    let run_trace = |trace: &[ShutdownPlanBfsStep]| {
        let app = DynamicChildApp::issue();
        let initial_store = app.initial_store;
        let gateway = app.gateway;
        let mut seq = CreationSequence::new();
        let _ = seq.issue();
        let _ = seq.issue();
        let _ = seq.issue();
        let dyn0 = seq.issue().expect("dyn0 id");
        let dyn1 = seq.issue().expect("dyn1 id");
        let ids = [initial_store, gateway, dyn0, dyn1];
        let slot_for_id = |cid: CreationId| -> PlanChildSlot {
            if cid == initial_store {
                PlanChildSlot::InitialStore
            } else if cid == gateway {
                PlanChildSlot::Gateway
            } else if cid == dyn0 {
                PlanChildSlot::DynamicStoreZero
            } else if cid == dyn1 {
                PlanChildSlot::DynamicStoreOne
            } else {
                panic!("unknown creation id {cid:?}")
            }
        };

        let initialized = shutdown_after_children(app)
            .shutdown_phase(StorePhaseRole)
            .shutdown_phase(GatewayPhaseRole)
            .finish()
            .initialize()
            .expect("shutdown plan wrapper initializes");

        let mut active = initialized.behavior;
        let mut interp = BfsShutdownPlanInterpreter::default();
        settle_bfs_shutdown_sends_sync(initialized.actions.sends, &mut interp);

        // Settle initial [initial_store, gateway] creation observations and initial plan report.
        while let Some((_cid, ev)) = interp.creation_events.pop() {
            let next = active.transition(ev).expect("initial creation settles");
            settle_bfs_shutdown_sends_sync(next.sends, &mut interp);
        }
        while let Some(ev) = interp.plan_events.pop_front() {
            let next = active.transition(ev).expect("initial plan installs");
            settle_bfs_shutdown_sends_sync(next.sends, &mut interp);
        }

        let mut owner_phase = PlanOwnerPhase::Running;
        let mut children = [
            PlanChildLifecycle::Live,
            PlanChildLifecycle::Live,
            PlanChildLifecycle::Unborn,
            PlanChildLifecycle::Unborn,
        ];
        let mut pending_shutdown_requests: Vec<PlanChildSlot> = Vec::new();
        let mut all_emitted_shutdowns: Vec<PlanChildSlot> = Vec::new();
        let now = Instant::now();

        let absorb_emitted_shutdowns =
            |interp: &mut BfsShutdownPlanInterpreter<_>,
             pending: &mut Vec<PlanChildSlot>,
             all_emitted: &mut Vec<PlanChildSlot>| {
                for cid in interp.shutdown_targets.drain(..) {
                    let slot = slot_for_id(cid);
                    pending.push(slot);
                    all_emitted.push(slot);
                }
            };

        for &step in trace {
            match step {
                ShutdownPlanBfsStep::SpawnDynamic(slot) => {
                    let idx = slot_index(slot);
                    let cid = ids[idx];
                    let spawned = active
                        .receive(MailAddr(1), DynamicChildAppMsg::SpawnEphemeralStore(cid))
                        .unwrap_or_else(|err| {
                            panic!("SpawnDynamic({slot:?}) failed with {err:?} (trace={trace:?})")
                        });
                    assert_eq!(spawned.creates.len(), 1);
                    children[idx] = PlanChildLifecycle::ObservingBirth;
                    settle_bfs_shutdown_sends_sync(spawned.sends, &mut interp);
                    absorb_emitted_shutdowns(
                        &mut interp,
                        &mut pending_shutdown_requests,
                        &mut all_emitted_shutdowns,
                    );
                }
                ShutdownPlanBfsStep::SettleCreationObservation(slot) => {
                    let idx = slot_index(slot);
                    let cid = ids[idx];
                    let pos = interp
                        .creation_events
                        .iter()
                        .position(|(c, _)| *c == cid)
                        .expect("pending creation event exists");
                    let (_, ev) = interp.creation_events.remove(pos);
                    let next = active.transition(ev).unwrap_or_else(|err| {
                        panic!("CreationResolved({slot:?}) failed with {err:?} (trace={trace:?})")
                    });
                    if children[idx] == PlanChildLifecycle::ObservingBirth {
                        children[idx] = PlanChildLifecycle::Live;
                    }
                    settle_bfs_shutdown_sends_sync(next.sends, &mut interp);
                    absorb_emitted_shutdowns(
                        &mut interp,
                        &mut pending_shutdown_requests,
                        &mut all_emitted_shutdowns,
                    );
                    if matches!(next.become_, Step::Stop(_)) {
                        owner_phase = PlanOwnerPhase::Stopped;
                    }
                }
                ShutdownPlanBfsStep::InstallNextReportedPlan => {
                    let ev = interp
                        .plan_events
                        .pop_front()
                        .expect("pending plan report exists");
                    let next = active.transition(ev).unwrap_or_else(|err| {
                        panic!("InstallShutdownPlan failed with {err:?} (trace={trace:?})")
                    });
                    settle_bfs_shutdown_sends_sync(next.sends, &mut interp);
                    absorb_emitted_shutdowns(
                        &mut interp,
                        &mut pending_shutdown_requests,
                        &mut all_emitted_shutdowns,
                    );
                    if matches!(next.become_, Step::Stop(_)) {
                        owner_phase = PlanOwnerPhase::Stopped;
                    }
                }
                ShutdownPlanBfsStep::PreShutdownNormalExit(slot) => {
                    let idx = slot_index(slot);
                    let cid = ids[idx];
                    let next = active
                        .on_path(ChildStopped::new(cid, Ok(Exit::Normal), now))
                        .unwrap_or_else(|err| {
                            panic!(
                                "Pre-shutdown Exit::Normal for {slot:?} rejected with {err:?} (trace={trace:?})"
                            )
                        });
                    children[idx] = PlanChildLifecycle::StoppedBeforeShutdown;
                    settle_bfs_shutdown_sends_sync(next.sends, &mut interp);
                    absorb_emitted_shutdowns(
                        &mut interp,
                        &mut pending_shutdown_requests,
                        &mut all_emitted_shutdowns,
                    );
                    if matches!(next.become_, Step::Stop(_)) {
                        owner_phase = PlanOwnerPhase::Stopped;
                    }
                }
                ShutdownPlanBfsStep::RequestShutdown => {
                    owner_phase = PlanOwnerPhase::ShuttingDown;
                    let next = active.on(ShutdownRequested).unwrap_or_else(|err| {
                        panic!("ShutdownRequested failed with {err:?} (trace={trace:?})")
                    });
                    settle_bfs_shutdown_sends_sync(next.sends, &mut interp);
                    absorb_emitted_shutdowns(
                        &mut interp,
                        &mut pending_shutdown_requests,
                        &mut all_emitted_shutdowns,
                    );
                    if matches!(next.become_, Step::Stop(_)) {
                        owner_phase = PlanOwnerPhase::Stopped;
                    }
                }
                ShutdownPlanBfsStep::SettleShutdownStop(slot) => {
                    let idx = slot_index(slot);
                    let cid = ids[idx];
                    let pos = pending_shutdown_requests
                        .iter()
                        .position(|&s| s == slot)
                        .expect("pending shutdown request exists");
                    pending_shutdown_requests.remove(pos);
                    children[idx] = PlanChildLifecycle::Terminated;
                    let next = active
                        .on_path(ChildStopped::new(cid, Ok(Exit::Normal), now))
                        .unwrap_or_else(|err| {
                            panic!(
                                "ChildStopped({slot:?}) during shutdown failed with {err:?} (trace={trace:?})"
                            )
                        });
                    settle_bfs_shutdown_sends_sync(next.sends, &mut interp);
                    absorb_emitted_shutdowns(
                        &mut interp,
                        &mut pending_shutdown_requests,
                        &mut all_emitted_shutdowns,
                    );
                    if matches!(next.become_, Step::Stop(_)) {
                        owner_phase = PlanOwnerPhase::Stopped;
                    }
                }
                ShutdownPlanBfsStep::BeginShutdownRace(slot) => {
                    let idx = slot_index(slot);
                    let pos = pending_shutdown_requests
                        .iter()
                        .position(|&s| s == slot)
                        .expect("pending shutdown request exists");
                    pending_shutdown_requests.remove(pos);
                    children[idx] = PlanChildLifecycle::RacingShutdownBothPending;
                }
                ShutdownPlanBfsStep::DeliverShutdownNotEstablished(slot) => {
                    let idx = slot_index(slot);
                    let cid = ids[idx];
                    if let Some(pos) = pending_shutdown_requests.iter().position(|&s| s == slot) {
                        pending_shutdown_requests.remove(pos);
                        children[idx] = PlanChildLifecycle::Terminated;
                    } else {
                        children[idx] = match children[idx] {
                            PlanChildLifecycle::RacingShutdownBothPending => {
                                PlanChildLifecycle::RacingShutdownOnlyStopPending
                            }
                            PlanChildLifecycle::RacingShutdownOnlyRejectionPending => {
                                PlanChildLifecycle::Terminated
                            }
                            other => panic!("unexpected lifecycle {other:?} for NotEstablished"),
                        };
                    }
                    let next = active
                        .on_path(ChildShutdownRejected::new(
                            cid,
                            ChildShutdownRejection::NotEstablished,
                        ))
                        .unwrap_or_else(|err| {
                            panic!(
                                "ChildShutdownRejected(NotEstablished) for {slot:?} failed with {err:?} (trace={trace:?})"
                            )
                        });
                    settle_bfs_shutdown_sends_sync(next.sends, &mut interp);
                    absorb_emitted_shutdowns(
                        &mut interp,
                        &mut pending_shutdown_requests,
                        &mut all_emitted_shutdowns,
                    );
                    if matches!(next.become_, Step::Stop(_)) {
                        owner_phase = PlanOwnerPhase::Stopped;
                    }
                }
                ShutdownPlanBfsStep::DeliverRacingChildStop(slot) => {
                    let idx = slot_index(slot);
                    let cid = ids[idx];
                    children[idx] = match children[idx] {
                        PlanChildLifecycle::RacingShutdownBothPending => {
                            PlanChildLifecycle::RacingShutdownOnlyRejectionPending
                        }
                        PlanChildLifecycle::RacingShutdownOnlyStopPending => {
                            PlanChildLifecycle::Terminated
                        }
                        other => panic!("unexpected lifecycle {other:?} for racing stop"),
                    };
                    let next = active
                        .on_path(ChildStopped::new(cid, Ok(Exit::Normal), now))
                        .unwrap_or_else(|err| {
                            panic!(
                                "Racing ChildStopped({slot:?}) failed with {err:?} (trace={trace:?})"
                            )
                        });
                    settle_bfs_shutdown_sends_sync(next.sends, &mut interp);
                    absorb_emitted_shutdowns(
                        &mut interp,
                        &mut pending_shutdown_requests,
                        &mut all_emitted_shutdowns,
                    );
                    if matches!(next.become_, Step::Stop(_)) {
                        owner_phase = PlanOwnerPhase::Stopped;
                    }
                }
            }
        }

        let pending_creation_slots: Vec<PlanChildSlot> = interp
            .creation_events
            .iter()
            .map(|(cid, _)| slot_for_id(*cid))
            .collect();
        let canonical = ShutdownPlanCanonicalNode {
            owner_phase,
            children,
            pending_plan_reports: interp.plan_events.len(),
            pending_shutdown_requests: pending_shutdown_requests.clone(),
        };
        (canonical, pending_creation_slots, all_emitted_shutdowns)
    };

    let (root_canonical, _, _) = run_trace(&[]);
    let mut visited: BTreeSet<ShutdownPlanCanonicalNode> = BTreeSet::new();
    visited.insert(root_canonical);
    let mut queue: VecDeque<Vec<ShutdownPlanBfsStep>> = VecDeque::new();
    queue.push_back(Vec::new());
    let mut explored_transitions: usize = 0;

    while let Some(trace) = queue.pop_front() {
        let (node, pending_creation_slots, _) = run_trace(&trace);

        // Verify ShutdownRequested convergence from EVERY reachable node!
        {
            let mut drain_trace = trace.clone();
            let mut guard: usize = 0;
            loop {
                guard += 1;
                assert!(
                    guard <= 32,
                    "ChildShutdownPlan drain exceeded 32 steps (trace={trace:?})"
                );
                let (cur, cur_creation_slots, cur_emitted) = run_trace(&drain_trace);
                if cur.owner_phase == PlanOwnerPhase::Stopped {
                    // When all creations and plan updates had already settled before
                    // ShutdownRequested in the original node, verify pruned dynamic children
                    // were NEVER sent ShutdownChild!
                    if node.owner_phase == PlanOwnerPhase::Running
                        && pending_creation_slots.is_empty()
                        && node.pending_plan_reports == 0
                    {
                        for dyn_slot in [
                            PlanChildSlot::DynamicStoreZero,
                            PlanChildSlot::DynamicStoreOne,
                        ] {
                            let idx = slot_index(dyn_slot);
                            if node.children[idx] == PlanChildLifecycle::StoppedBeforeShutdown {
                                assert!(
                                    !cur_emitted.contains(&dyn_slot),
                                    "Pruned dynamic child {dyn_slot:?} still received ShutdownChild (trace={trace:?}, emitted={cur_emitted:?})!"
                                );
                            }
                        }
                    }
                    break;
                }
                if let Some(&chosen) = cur_creation_slots.first() {
                    drain_trace.push(ShutdownPlanBfsStep::SettleCreationObservation(chosen));
                    continue;
                }
                if cur.pending_plan_reports > 0 {
                    drain_trace.push(ShutdownPlanBfsStep::InstallNextReportedPlan);
                    continue;
                }
                if cur.owner_phase == PlanOwnerPhase::Running {
                    drain_trace.push(ShutdownPlanBfsStep::RequestShutdown);
                    continue;
                }
                if let Some(&req_slot) = cur.pending_shutdown_requests.first() {
                    let idx = slot_index(req_slot);
                    if cur.children[idx] == PlanChildLifecycle::StoppedBeforeShutdown {
                        drain_trace
                            .push(ShutdownPlanBfsStep::DeliverShutdownNotEstablished(req_slot));
                    } else {
                        drain_trace.push(ShutdownPlanBfsStep::SettleShutdownStop(req_slot));
                    }
                    continue;
                }
                if let Some(race_slot) = all_slots.into_iter().find(|&s| {
                    matches!(
                        cur.children[slot_index(s)],
                        PlanChildLifecycle::RacingShutdownBothPending
                            | PlanChildLifecycle::RacingShutdownOnlyStopPending
                            | PlanChildLifecycle::RacingShutdownOnlyRejectionPending
                    )
                }) {
                    match cur.children[slot_index(race_slot)] {
                        PlanChildLifecycle::RacingShutdownBothPending
                        | PlanChildLifecycle::RacingShutdownOnlyRejectionPending => {
                            drain_trace.push(ShutdownPlanBfsStep::DeliverShutdownNotEstablished(
                                race_slot,
                            ));
                        }
                        PlanChildLifecycle::RacingShutdownOnlyStopPending => {
                            drain_trace
                                .push(ShutdownPlanBfsStep::DeliverRacingChildStop(race_slot));
                        }
                        _ => unreachable!(),
                    }
                    continue;
                }
                panic!(
                    "ChildShutdownPlan stuck in ShuttingDown without reaching Step::Stop(Stopped) (trace={drain_trace:?}, state={cur:?})"
                );
            }
        }

        if trace.len() >= MAX_DEPTH || node.owner_phase == PlanOwnerPhase::Stopped {
            continue;
        }

        let mut enabled: Vec<ShutdownPlanBfsStep> = Vec::new();
        if node.owner_phase == PlanOwnerPhase::Running {
            if node.children[slot_index(PlanChildSlot::DynamicStoreZero)]
                == PlanChildLifecycle::Unborn
            {
                enabled.push(ShutdownPlanBfsStep::SpawnDynamic(
                    PlanChildSlot::DynamicStoreZero,
                ));
            } else if node.children[slot_index(PlanChildSlot::DynamicStoreOne)]
                == PlanChildLifecycle::Unborn
            {
                enabled.push(ShutdownPlanBfsStep::SpawnDynamic(
                    PlanChildSlot::DynamicStoreOne,
                ));
            }
            for dyn_slot in [
                PlanChildSlot::DynamicStoreZero,
                PlanChildSlot::DynamicStoreOne,
            ] {
                let st = node.children[slot_index(dyn_slot)];
                if matches!(
                    st,
                    PlanChildLifecycle::ObservingBirth | PlanChildLifecycle::Live
                ) {
                    enabled.push(ShutdownPlanBfsStep::PreShutdownNormalExit(dyn_slot));
                }
            }
            enabled.push(ShutdownPlanBfsStep::RequestShutdown);
        }

        for dyn_slot in [
            PlanChildSlot::DynamicStoreZero,
            PlanChildSlot::DynamicStoreOne,
        ] {
            let mut spawned_count = 0_usize;
            let mut settled_count = 0_usize;
            for &past in &trace {
                if past == ShutdownPlanBfsStep::SpawnDynamic(dyn_slot) {
                    spawned_count += 1;
                }
                if past == ShutdownPlanBfsStep::SettleCreationObservation(dyn_slot) {
                    settled_count += 1;
                }
            }
            if spawned_count > settled_count {
                enabled.push(ShutdownPlanBfsStep::SettleCreationObservation(dyn_slot));
            }
        }

        if node.pending_plan_reports > 0 {
            enabled.push(ShutdownPlanBfsStep::InstallNextReportedPlan);
        }

        for &req_slot in &node.pending_shutdown_requests {
            let st = node.children[slot_index(req_slot)];
            if st == PlanChildLifecycle::StoppedBeforeShutdown {
                enabled.push(ShutdownPlanBfsStep::DeliverShutdownNotEstablished(req_slot));
            } else {
                enabled.push(ShutdownPlanBfsStep::SettleShutdownStop(req_slot));
                enabled.push(ShutdownPlanBfsStep::BeginShutdownRace(req_slot));
            }
        }

        for slot in all_slots {
            match node.children[slot_index(slot)] {
                PlanChildLifecycle::RacingShutdownBothPending => {
                    enabled.push(ShutdownPlanBfsStep::DeliverShutdownNotEstablished(slot));
                    enabled.push(ShutdownPlanBfsStep::DeliverRacingChildStop(slot));
                }
                PlanChildLifecycle::RacingShutdownOnlyRejectionPending => {
                    enabled.push(ShutdownPlanBfsStep::DeliverShutdownNotEstablished(slot));
                }
                PlanChildLifecycle::RacingShutdownOnlyStopPending => {
                    enabled.push(ShutdownPlanBfsStep::DeliverRacingChildStop(slot));
                }
                _ => {}
            }
        }

        enabled.sort();
        enabled.dedup();

        for step in enabled {
            explored_transitions += 1;
            let mut next_trace = trace.clone();
            next_trace.push(step);
            let (next_node, _, _) = run_trace(&next_trace);
            if visited.insert(next_node) {
                queue.push_back(next_trace);
            }
        }
    }

    assert!(
        visited.len() >= 40 && explored_transitions >= 120,
        "ChildShutdownPlan BFS must explore substantial dynamic birth/stop/race space (states={}, transitions={explored_transitions})",
        visited.len()
    );
}

#[test]
fn loop3_dynamic_supervisor_close_retirement_cancel_replace_shutdown_and_startup_slot_wakeup() {
    let now = Instant::now();
    let boot_sup = |entries: usize, startup: usize| {
        let lifecycle_to =
            logical_to::<DynamicLifecycle<&'static str, StageWorker, ImmediateStartup>>(970);
        let diagnostic_to =
            logical_to::<DynamicDiagnostic<&'static str, StageWorker, ImmediateStartup>>(971);
        dynamic_new::<&'static str, StageWorker, ImmediateStartup, _, _>(DynamicConfig {
            entries: EntryCapacity::new(entries).expect("positive entry capacity"),
            startup: StartupLimit::new(startup).expect("positive startup limit"),
            exit: UnexpectedExit::Retire,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            lifecycle: lifecycle_to,
            diagnostics: DiagnosticDisposition::deliver_to(diagnostic_to),
        })
        .replies_by_address()
        .initialize()
        .unwrap_or_else(|_| panic!("dynamic supervisor initializes"))
        .behavior
    };

    let reject_op_on_dead_lane = |op: ProxyOperation<Here, StageWorker, ImmediateStartup>| {
        let mut dead_host = ProxyControlHost::<StageWorker, ImmediateStartup> {
            proxy: None,
            admitted: None,
        };
        let mut progress = Some(InterpretationProgress::Original(op));
        ProxyOperation::settle(&mut progress, &mut dead_host);
        let Some(InterpretationProgress::Completed(completed)) = progress else {
            panic!("dead lane rejection completes");
        };
        SettledItem::Attempted(completed.into_settlement())
    };

    let drive_proxy_to_ready_report =
        |p_beh: &mut Active<StableProxy<StageWorker, ImmediateStartup>>,
         ctrl: ProxyControl<StageWorker, ImmediateStartup>,
         addr_seed: u64| {
            let w_cr = p_beh.on(ctrl).expect("worker creation staged");
            let (wid, _wdef, wkind) = w_cr
                .creates
                .into_iter()
                .next()
                .expect("worker birth")
                .into_parts();
            let wactor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
                addr: SimAddr(addr_seed),
                epoch: wid.get(),
            }));
            let w_in = p_beh
                .on(CreationsSettled::new(CreationSettlement::Settled(
                    [SettledItem::Attempted(ItemSettlement::Accepted(
                        ChildCreationOutcome::Established(CommittedChild::<
                            StopOnShutdown<StageWorker>,
                            ChildHead,
                        >::new(
                            wid, wkind, wactor
                        )),
                    ))]
                    .into_iter()
                    .collect(),
                )))
                .expect("worker birth settled");
            let ireq = w_in
                .sends
                .worker_initializations
                .into_requests()
                .pop()
                .expect("worker init request");
            let sact = p_beh
                .on(ireq.resolve(WorkerInitializationOutcome::ReadyForStartup))
                .expect("worker init resolved");
            let sreq = sact
                .sends
                .worker_startups
                .into_requests()
                .pop()
                .expect("worker startup request");
            let _st = p_beh.on(sreq.started()).expect("worker startup started");
            let (_perm, _plan, grant) = sreq.into_parts();
            let ract = p_beh.on(grant.resolve(Ok(()), now)).expect("worker ready");
            ract.sends
                .owner_outcomes
                .into_requests()
                .pop()
                .expect("ready report")
        };

    // ------------------------------------------------------------------------
    // 1a. DynamicCommand::Cancel on Start while in AwaitingOutcome + abnormal
    //     proxy crash (`Err(Crash::Panicked)`) -> closes retirement cleanly
    //     with `EntryRetired(Cancellation)`.
    // ------------------------------------------------------------------------
    {
        let mut sup = boot_sup(1, 1);
        let started = sup
            .receive(
                SimAddr(1),
                DynamicCommand::Start {
                    key: "alpha",
                    submission: WorkerSubmission::immediate(StageWorker(10)),
                    reply_to: ReplyRoute::logical(logical_to(972)),
                },
            )
            .unwrap_or_else(|_| panic!("start accepted"));
        let start_replies = started.sends.start_replies.into_deliveries();
        let start_receipt = match start_replies.into_iter().next().expect("start reply") {
            ReplyDelivery::Logical(d) => d.message.expect("start ok"),
            ReplyDelivery::Established(d) => d.message.expect("start ok"),
        };
        let (p_id, _p_def, p_kind) = started
            .creates
            .into_iter()
            .next()
            .expect("proxy birth")
            .into_parts();
        let p_actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
            addr: SimAddr(801),
            epoch: 1,
        }));
        let committed = sup
            .on(CreationsSettled::new(CreationSettlement::Settled(
                [SettledItem::Attempted(ItemSettlement::Accepted(
                    ChildCreationOutcome::Established(CommittedChild::new(
                        p_id,
                        p_kind,
                        p_actor.clone(),
                    )),
                ))]
                .into_iter()
                .collect(),
            )))
            .unwrap_or_else(|_| panic!("proxy committed"));
        let op_start = committed
            .sends
            .proxy_operations
            .into_items()
            .pop()
            .expect("start op");
        let (_cid, _ctrl, receipt_start) = settle_proxy_control(op_start, p_actor);
        let _await_out = sup
            .on(SettledItem::Attempted(ItemSettlement::Accepted(
                receipt_start,
            )))
            .unwrap_or_else(|_| panic!("WaitingForProxyOutcome"));

        let cancelled = sup
            .receive(
                SimAddr(1),
                DynamicCommand::Cancel {
                    authority: start_receipt.cancel,
                    reply_to: ReplyRoute::logical(logical_to(973)),
                },
            )
            .unwrap_or_else(|_| panic!("cancel start accepted"));
        let cancel_deliveries = cancelled.sends.cancel_replies.into_deliveries();
        let cancel_reply = match &cancel_deliveries[0] {
            ReplyDelivery::Logical(d) => &d.message,
            ReplyDelivery::Established(d) => &d.message,
        };
        assert!(matches!(cancel_reply, CancellationReceipt::Pending { .. }));
        let op_shut = cancelled
            .sends
            .proxy_operations
            .into_items()
            .pop()
            .expect("cancel shutdown op");

        let crashed = sup
            .transition(DynamicSupervisorEvent::ProxyStopped(ChildStopped::new(
                p_id,
                Err(Crash::Panicked),
                now,
            )))
            .unwrap_or_else(|_| panic!("proxy crash accepted"));
        assert!(crashed.sends.lifecycle.is_empty());

        let settled_shut = sup
            .on(reject_op_on_dead_lane(op_shut))
            .unwrap_or_else(|_| panic!("cancel shutdown rejection closes retirement"));
        let lcs: Vec<_> = settled_shut
            .sends
            .lifecycle
            .into_iter()
            .map(|d| d.message)
            .collect();
        assert_eq!(lcs.len(), 1);
        assert!(matches!(
            &lcs[0],
            DynamicLifecycle::EntryRetired {
                key: "alpha",
                cause: EntryRetirement::Cancellation,
                ..
            }
        ));
    }

    // ------------------------------------------------------------------------
    // 1b. DynamicCommand::Cancel on Replace while in ReplacementAwaitingOutcome
    //     + abnormal proxy crash (`Err(Crash::Panicked)`) -> closes retirement
    //     cleanly with `EntryRetired(Cancellation)`.
    // ------------------------------------------------------------------------
    {
        let mut sup = boot_sup(1, 1);
        let started = sup
            .receive(
                SimAddr(1),
                DynamicCommand::Start {
                    key: "alpha",
                    submission: WorkerSubmission::immediate(StageWorker(11)),
                    reply_to: ReplyRoute::logical(logical_to(974)),
                },
            )
            .unwrap_or_else(|_| panic!("start accepted"));
        let (p_id, p_def, p_kind) = started
            .creates
            .into_iter()
            .next()
            .expect("proxy")
            .into_parts();
        let p_actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
            addr: SimAddr(802),
            epoch: 1,
        }));
        let mut p_beh = p_def.initialize().expect("proxy init").behavior;
        let committed = sup
            .on(CreationsSettled::new(CreationSettlement::Settled(
                [SettledItem::Attempted(ItemSettlement::Accepted(
                    ChildCreationOutcome::Established(CommittedChild::new(
                        p_id,
                        p_kind,
                        p_actor.clone(),
                    )),
                ))]
                .into_iter()
                .collect(),
            )))
            .unwrap_or_else(|_| panic!("committed"));
        let op_start = committed
            .sends
            .proxy_operations
            .into_items()
            .pop()
            .expect("start op");
        let (_cid, ctrl_start, rec_start) = settle_proxy_control(op_start, p_actor.clone());
        let _in_ok = sup
            .on(SettledItem::Attempted(ItemSettlement::Accepted(rec_start)))
            .unwrap_or_else(|_| panic!("start receipt"));
        let ready_rep = drive_proxy_to_ready_report(&mut p_beh, ctrl_start, 803);
        let _ready = sup
            .on(ChildReport::from((p_id, ready_rep, now)))
            .unwrap_or_else(|_| panic!("alpha ready"));

        let replaced = sup
            .receive(
                SimAddr(1),
                DynamicCommand::Replace {
                    key: "alpha",
                    submission: WorkerSubmission::immediate(StageWorker(12)),
                    reply_to: ReplyRoute::logical(logical_to(975)),
                },
            )
            .unwrap_or_else(|_| panic!("replace accepted"));
        let rep_deliveries = replaced.sends.replace_replies.into_deliveries();
        let rep_receipt = match rep_deliveries.into_iter().next().expect("replace reply") {
            ReplyDelivery::Logical(d) => d.message.expect("replace ok"),
            ReplyDelivery::Established(d) => d.message.expect("replace ok"),
        };
        let op_rep = replaced
            .sends
            .proxy_operations
            .into_items()
            .pop()
            .expect("replace op");
        let (_rcid, _rctrl, rec_rep) = settle_proxy_control(op_rep, p_actor);
        let _rep_await = sup
            .on(SettledItem::Attempted(ItemSettlement::Accepted(rec_rep)))
            .unwrap_or_else(|_| panic!("ReplacementAwaitingOutcome"));

        let cancelled = sup
            .receive(
                SimAddr(1),
                DynamicCommand::Cancel {
                    authority: rep_receipt.cancel,
                    reply_to: ReplyRoute::logical(logical_to(976)),
                },
            )
            .unwrap_or_else(|_| panic!("cancel replace accepted"));
        let op_shut = cancelled
            .sends
            .proxy_operations
            .into_items()
            .pop()
            .expect("cancel replace shutdown op");
        let _crashed = sup
            .transition(DynamicSupervisorEvent::ProxyStopped(ChildStopped::new(
                p_id,
                Err(Crash::Panicked),
                now,
            )))
            .unwrap_or_else(|_| panic!("proxy crash"));
        let retired = sup
            .on(reject_op_on_dead_lane(op_shut))
            .unwrap_or_else(|_| panic!("cancel replace shutdown settled"));
        let lcs: Vec<_> = retired
            .sends
            .lifecycle
            .into_iter()
            .map(|d| d.message)
            .collect();
        assert_eq!(lcs.len(), 1);
        assert!(matches!(
            &lcs[0],
            DynamicLifecycle::EntryRetired {
                key: "alpha",
                cause: EntryRetirement::Cancellation,
                ..
            }
        ));
    }

    // ------------------------------------------------------------------------
    // 2. Normal proxy exit (`Ok(Exit::Normal)`) during `Start` in
    //    `AwaitingOutcome` MUST STILL WAIT for the proxy's initial worker
    //    outcome report before closing retirement (preserving exact report
    //    custody), whereas abnormal crash (`Err(Crash::Panicked)`) closes
    //    immediately!
    // ------------------------------------------------------------------------
    {
        let mut sup = boot_sup(1, 1);
        let started = sup
            .receive(
                SimAddr(1),
                DynamicCommand::Start {
                    key: "alpha",
                    submission: WorkerSubmission::immediate(StageWorker(20)),
                    reply_to: ReplyRoute::logical(logical_to(977)),
                },
            )
            .unwrap_or_else(|_| panic!("start accepted"));
        let start_replies = started.sends.start_replies.into_deliveries();
        let start_receipt = match start_replies.into_iter().next().expect("start reply") {
            ReplyDelivery::Logical(d) => d.message.expect("start ok"),
            ReplyDelivery::Established(d) => d.message.expect("start ok"),
        };
        let (p_id, p_def, p_kind) = started
            .creates
            .into_iter()
            .next()
            .expect("proxy")
            .into_parts();
        let p_actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
            addr: SimAddr(810),
            epoch: 1,
        }));
        let mut p_beh = p_def.initialize().expect("proxy init").behavior;
        let committed = sup
            .on(CreationsSettled::new(CreationSettlement::Settled(
                [SettledItem::Attempted(ItemSettlement::Accepted(
                    ChildCreationOutcome::Established(CommittedChild::new(
                        p_id,
                        p_kind,
                        p_actor.clone(),
                    )),
                ))]
                .into_iter()
                .collect(),
            )))
            .unwrap_or_else(|_| panic!("committed"));
        let op_start = committed
            .sends
            .proxy_operations
            .into_items()
            .pop()
            .expect("start op");
        let (_cid, ctrl_start, rec_start) = settle_proxy_control(op_start, p_actor.clone());
        let _await_out = sup
            .on(SettledItem::Attempted(ItemSettlement::Accepted(rec_start)))
            .unwrap_or_else(|_| panic!("WaitingForProxyOutcome"));

        // Real StableProxy reaches Ready (emitting `delayed_initial_report` into transit),
        // then Cancel arrives and StableProxy drains its worker to `Step::Stop(Stopped)` (`Ok(Exit::Normal)`).
        let delayed_initial_report = drive_proxy_to_ready_report(&mut p_beh, ctrl_start, 811);

        let cancelled = sup
            .receive(
                SimAddr(1),
                DynamicCommand::Cancel {
                    authority: start_receipt.cancel,
                    reply_to: ReplyRoute::logical(logical_to(978)),
                },
            )
            .unwrap_or_else(|_| panic!("cancel accepted"));
        let op_shut = cancelled
            .sends
            .proxy_operations
            .into_items()
            .pop()
            .expect("shutdown op");
        let (_scid, ctrl_shut, rec_shut) = settle_proxy_control(op_shut, p_actor);
        let _shut_accepted = sup
            .on(SettledItem::Attempted(ItemSettlement::Accepted(rec_shut)))
            .unwrap_or_else(|_| panic!("shutdown accepted"));

        let mut proxy_stopping = p_beh.on(ctrl_shut).expect("proxy begins worker drain");
        if let Some(sh_req) = proxy_stopping.sends.worker_shutdowns.into_requests().pop() {
            let _mid = p_beh
                .on(EstablishedShutdownResolved::accepted(sh_req.id))
                .expect("worker shutdown resolved");
            let mut seq = CreationSequence::new();
            let first_wid = seq.issue().expect("first worker id");
            proxy_stopping = p_beh
                .on(ChildStopped::new(first_wid, Ok(Exit::Normal), now))
                .expect("worker stopped cleanly");
        }
        assert_eq!(proxy_stopping.become_, Step::Stop(Stopped));

        // Deliver `ChildStopped(Ok(Exit::Normal))` FIRST (before `delayed_initial_report`):
        // DynamicSupervisor MUST keep "alpha" in `Retiring` waiting for `delayed_initial_report`!
        let after_normal_exit = sup
            .transition(DynamicSupervisorEvent::ProxyStopped(ChildStopped::new(
                p_id,
                Ok(Exit::Normal),
                now,
            )))
            .unwrap_or_else(|_| panic!("normal proxy exit accepted"));
        assert!(
            after_normal_exit.sends.lifecycle.is_empty(),
            "Normal proxy exit in Start AwaitingOutcome must wait for Initial report instead of retiring early"
        );
        let q_mid = sup
            .receive(
                SimAddr(1),
                DynamicCommand::Query {
                    key: "alpha",
                    reply_to: ReplyRoute::logical(logical_to(979)),
                },
            )
            .unwrap_or_else(|_| panic!("query mid"));
        let q_mid_deliveries = q_mid.sends.query_replies.into_deliveries();
        let q_mid_msg = match &q_mid_deliveries[0] {
            ReplyDelivery::Logical(d) => &d.message,
            ReplyDelivery::Established(d) => &d.message,
        };
        assert!(matches!(
            q_mid_msg,
            QueryReply::Known {
                key: "alpha",
                status: DynamicStatus::Retiring,
            }
        ));

        // Now deliver `delayed_initial_report` -> closes retirement with `OperationCancelled(ProxyReported)` + `EntryRetired`!
        let after_report = sup
            .on(ChildReport::from((p_id, delayed_initial_report, now)))
            .unwrap_or_else(|_| panic!("delayed initial report closes retirement"));
        assert!(after_report.sends.diagnostics.is_empty());
        let lcs: Vec<_> = after_report
            .sends
            .lifecycle
            .into_iter()
            .map(|d| d.message)
            .collect();
        assert!(matches!(
            lcs.as_slice(),
            [
                DynamicLifecycle::OperationCancelled {
                    key: "alpha",
                    change: WorkerChange::Start,
                    outcome: CancellationOutcome::ProxyReported { .. },
                    ..
                },
                DynamicLifecycle::EntryRetired {
                    key: "alpha",
                    cause: EntryRetirement::Cancellation,
                    ..
                }
            ]
        ));
    }

    // ------------------------------------------------------------------------
    // 3. `DynamicSupervisorEvent::Shutdown` during `SupervisorReplacement` in
    //    `AwaitingOutcome` + abnormal proxy crash -> drains to `Step::Stop(Stopped)`!
    // ------------------------------------------------------------------------
    {
        let mut sup = boot_sup(1, 1);
        let started = sup
            .receive(
                SimAddr(1),
                DynamicCommand::Start {
                    key: "alpha",
                    submission: WorkerSubmission::immediate(StageWorker(30)),
                    reply_to: ReplyRoute::logical(logical_to(980)),
                },
            )
            .unwrap_or_else(|_| panic!("start accepted"));
        let (p_id, p_def, p_kind) = started
            .creates
            .into_iter()
            .next()
            .expect("proxy")
            .into_parts();
        let p_actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
            addr: SimAddr(820),
            epoch: 1,
        }));
        let mut p_beh = p_def.initialize().expect("proxy init").behavior;
        let committed = sup
            .on(CreationsSettled::new(CreationSettlement::Settled(
                [SettledItem::Attempted(ItemSettlement::Accepted(
                    ChildCreationOutcome::Established(CommittedChild::new(
                        p_id,
                        p_kind,
                        p_actor.clone(),
                    )),
                ))]
                .into_iter()
                .collect(),
            )))
            .unwrap_or_else(|_| panic!("committed"));
        let op_start = committed
            .sends
            .proxy_operations
            .into_items()
            .pop()
            .expect("start op");
        let (_cid, ctrl_start, rec_start) = settle_proxy_control(op_start, p_actor.clone());
        let _in_ok = sup
            .on(SettledItem::Attempted(ItemSettlement::Accepted(rec_start)))
            .unwrap_or_else(|_| panic!("start receipt"));
        let ready_rep = drive_proxy_to_ready_report(&mut p_beh, ctrl_start, 821);
        let _ready = sup
            .on(ChildReport::from((p_id, ready_rep, now)))
            .unwrap_or_else(|_| panic!("alpha ready"));

        let replaced = sup
            .receive(
                SimAddr(1),
                DynamicCommand::Replace {
                    key: "alpha",
                    submission: WorkerSubmission::immediate(StageWorker(31)),
                    reply_to: ReplyRoute::logical(logical_to(981)),
                },
            )
            .unwrap_or_else(|_| panic!("replace accepted"));
        let op_rep = replaced
            .sends
            .proxy_operations
            .into_items()
            .pop()
            .expect("replace op");
        let (_rcid, _rctrl, rec_rep) = settle_proxy_control(op_rep, p_actor);
        let _rep_await = sup
            .on(SettledItem::Attempted(ItemSettlement::Accepted(rec_rep)))
            .unwrap_or_else(|_| panic!("ReplacementAwaitingOutcome"));

        let draining = sup
            .on(ShutdownRequested)
            .unwrap_or_else(|_| panic!("ShutdownRequested accepted"));
        assert_eq!(draining.become_, Step::Continue);
        let op_shut = draining
            .sends
            .proxy_operations
            .into_items()
            .pop()
            .expect("shutdown op");
        let _crashed = sup
            .transition(DynamicSupervisorEvent::ProxyStopped(ChildStopped::new(
                p_id,
                Err(Crash::Panicked),
                now,
            )))
            .unwrap_or_else(|_| panic!("proxy crashed"));
        let finished = sup
            .on(reject_op_on_dead_lane(op_shut))
            .unwrap_or_else(|_| panic!("shutdown settled"));
        assert_eq!(finished.become_, Step::Stop(Stopped));
        let lcs: Vec<_> = finished
            .sends
            .lifecycle
            .into_iter()
            .map(|d| d.message)
            .collect();
        assert!(matches!(
            lcs.as_slice(),
            [DynamicLifecycle::EntryRetired {
                key: "alpha",
                cause: EntryRetirement::Shutdown,
                ..
            }]
        ));
    }

    // ------------------------------------------------------------------------
    // 4. `StartupLimit(1)` (`EntryCapacity(2)`) wakeup on retiring proxy stop:
    //    "alpha" holds the sole `StartupLimit(1)` slot while retiring in
    //    `AwaitingOutcome` (`shutdown` already `Accepted`), and sibling "beta"
    //    is queued in `WaitingForStartup`. When "alpha"'s proxy crashes and
    //    closes retirement, `authorize_waiting()` MUST emit "beta"'s
    //    `ProxyOperation::start` immediately on that same transition!
    // ------------------------------------------------------------------------
    {
        let mut sup = boot_sup(2, 1);
        let s_alpha = sup
            .receive(
                SimAddr(1),
                DynamicCommand::Start {
                    key: "alpha",
                    submission: WorkerSubmission::immediate(StageWorker(40)),
                    reply_to: ReplyRoute::logical(logical_to(982)),
                },
            )
            .unwrap_or_else(|_| panic!("start alpha"));
        let (pa_id, _pa_def, pa_kind) = s_alpha
            .creates
            .into_iter()
            .next()
            .expect("proxy alpha")
            .into_parts();
        let pa_actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
            addr: SimAddr(830),
            epoch: 1,
        }));
        let c_alpha = sup
            .on(CreationsSettled::new(CreationSettlement::Settled(
                [SettledItem::Attempted(ItemSettlement::Accepted(
                    ChildCreationOutcome::Established(CommittedChild::new(
                        pa_id,
                        pa_kind,
                        pa_actor.clone(),
                    )),
                ))]
                .into_iter()
                .collect(),
            )))
            .unwrap_or_else(|_| panic!("alpha committed"));
        let op_alpha_start = c_alpha
            .sends
            .proxy_operations
            .into_items()
            .pop()
            .expect("alpha start op");
        let (_acid, _actrl, rec_alpha_start) =
            settle_proxy_control(op_alpha_start, pa_actor.clone());
        let _alpha_await = sup
            .on(SettledItem::Attempted(ItemSettlement::Accepted(
                rec_alpha_start,
            )))
            .unwrap_or_else(|_| panic!("alpha WaitingForProxyOutcome"));

        // Start "beta" -> committed, but blocked in `WaitingForStartup` behind `StartupLimit(1)`!
        let s_beta = sup
            .receive(
                SimAddr(1),
                DynamicCommand::Start {
                    key: "beta",
                    submission: WorkerSubmission::immediate(StageWorker(41)),
                    reply_to: ReplyRoute::logical(logical_to(983)),
                },
            )
            .unwrap_or_else(|_| panic!("start beta"));
        let (pb_id, _pb_def, pb_kind) = s_beta
            .creates
            .into_iter()
            .next()
            .expect("proxy beta")
            .into_parts();
        let pb_actor = EstablishedActor::issued(SimControlSlot::new(SimEndpoint {
            addr: SimAddr(831),
            epoch: 1,
        }));
        let c_beta = sup
            .on(CreationsSettled::new(CreationSettlement::Settled(
                [SettledItem::Attempted(ItemSettlement::Accepted(
                    ChildCreationOutcome::Established(CommittedChild::new(
                        pb_id, pb_kind, pb_actor,
                    )),
                ))]
                .into_iter()
                .collect(),
            )))
            .unwrap_or_else(|_| panic!("beta committed"));
        assert!(
            c_beta.sends.proxy_operations.is_empty(),
            "StartupLimit(1) must hold beta in WaitingForStartup while alpha awaits outcome"
        );

        // Stop "alpha" and settle `op_alpha_shut` as `Accepted` BEFORE `pa_id` crashes ->
        // "alpha" is in `Retiring { shutdown: Accepted, work: InterruptedStart(AwaitingOutcome), stopped: None }`
        // and STILL occupies `StartupLimit(1)`.
        let stop_alpha = sup
            .receive(
                SimAddr(1),
                DynamicCommand::Stop {
                    key: "alpha",
                    reply_to: ReplyRoute::logical(logical_to(984)),
                },
            )
            .unwrap_or_else(|_| panic!("stop alpha"));
        let op_alpha_shut = stop_alpha
            .sends
            .proxy_operations
            .into_items()
            .pop()
            .expect("alpha shutdown op");
        let (_ash_cid, _ash_ctrl, rec_alpha_shut) = settle_proxy_control(op_alpha_shut, pa_actor);
        let after_shut_receipt = sup
            .on(SettledItem::Attempted(ItemSettlement::Accepted(
                rec_alpha_shut,
            )))
            .unwrap_or_else(|_| panic!("alpha shutdown receipt accepted"));
        assert!(
            after_shut_receipt.sends.proxy_operations.is_empty(),
            "alpha still holds StartupLimit(1) until its proxy stops or reports"
        );

        // Now `pa_id` crashes (`Err(Crash::Panicked)`) -> closes "alpha" retirement AND immediately
        // wakes "beta" from `WaitingForStartup` via `authorize_waiting()`!
        let wakeup = sup
            .transition(DynamicSupervisorEvent::ProxyStopped(ChildStopped::new(
                pa_id,
                Err(Crash::Panicked),
                now,
            )))
            .unwrap_or_else(|_| panic!("alpha proxy crash closes retirement and wakes beta"));
        let mut emitted_ops = wakeup.sends.proxy_operations.into_items();
        assert_eq!(
            emitted_ops.len(),
            1,
            "closing retiring entry on proxy crash must immediately authorize queued sibling beta"
        );
        let op_beta_start = emitted_ops.pop().expect("beta start op");
        assert_eq!(op_beta_start.creation(), pb_id);
    }
}
