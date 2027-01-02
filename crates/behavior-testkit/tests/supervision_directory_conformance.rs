//! Independent conformance suite for the fixed roster, the dynamic directory, the batcher, the
//! circuit breakers, and the provenance that separates one owner's correlation values from
//! another's.
//!
//! Every expectation is computed from the published contract by a model that shares no code and
//! no representation with the production templates:
//!
//! - [`CastModel`] holds one seat per declared role. It scans the seats where the supervisor
//!   looks an owner up, and it predicts every lane of every turn.
//! - [`LedgerModel`] holds one line per entry in admission order. Status, waiting order and
//!   startup-slot use are counted from the lines each time and stored nowhere.
//! - [`DockLedger`] holds what each partition of the batcher has moored now.
//! - [`DockWaterway`] holds who is in the air and how each gate stands. A single circuit breaker
//!   is a waterway with one gate, so one law judges both breakers.
//!
//! The supervisors are driven together with real proxies: a proxy's reports reach its supervisor
//! exactly as the proxy published them. Replies, lifecycle notices, diagnostics and customer
//! outcomes travel through sinks this suite owns. [`Slip`] is a reply capability that exists
//! once, and every copy of a [`DockBuoy`] is counted.

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::future::Future;
use std::marker::PhantomData;
use std::mem;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::ops::ControlFlow;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use behavior_actors::diagnostic::{DiagnosticAction, DiagnosticDisposition, DiagnosticRoute};
use behavior_actors::proxy::{
    InitialWorkerOutcome, ProxyControl, ProxyControlAdmission, ProxyDiagnostic, ProxyInputResult,
    ProxyOperation, ProxyOutcome, ProxyPhase, ReplacementOutcome, StableProxy, WorkerStartResult,
};
use behavior_actors::routing::{
    Batch, BatchLimits, BatchToken, Batcher, BatcherEvent, BatcherLifecycle, BatcherMessage,
    BatcherOutcome, BatcherRejection, BreakerAttempt, BreakerError, BreakerMessage, BreakerOutcome,
    BreakerPhase, BreakerPolicy, BreakerRejection, BreakerReport, CircuitBreaker, ClosedPhase,
    FlushCause, PartitionedBreakerMessage, PartitionedCircuitBreaker, ProbePhase,
};
use behavior_actors::supervisor::roster::{
    CapabilityResult, DeferredRecovery, EstablishedRoster, FailureReaction, FixedCommand,
    FixedDiagnostic, FixedLifecycle, FixedLifecycleEvent, FixedSnapshot, FixedSupervisor,
    FixedSupervisorError, FixedSupervisorEvent, InitialSource, MemberStatus, Recovery,
    RecoveryDenialReason, RecoveryPolicy, UnavailablePhase, WorkerPreparationFailureReason,
};
use behavior_actors::supervisor::{directory, roster};
use behavior_actors::worker::{
    DuplicateRole, OrderedRoles, PrepareWorkers, RestartLimit, RestartRelease,
    RestartReleaseFailure, StartingWorkerPreparation, StartupLimit, WorkerAttempt,
    WorkerCreationRejection, WorkerInitializationOutcome, WorkerPreparation, WorkerSource,
    WorkerSubmission,
};
use behavior_actors::{
    Activate as _, Active, ActorDrainPolicy, ChildStopped, Crash, CustomerSink, DiscardOutcome,
    EstablishedReplies, EstablishedShutdownResolved, Exit, LifecycleRoute, ObservePeer,
    PeerStopped, ReplyChannel, ReplySink, ScheduleAfter, ScheduleAfterRejection, ShutdownId,
    ShutdownRequested, StopOnShutdown, TimedEvent, TimerElapsed, TimerGeneration, TimerId,
    TimerScheduled,
};
use behavior_core::{
    ActionItem, ActionItemResult, Actions, ActiveTurn, Address, Behavior, BehaviorActed,
    BehaviorBase, ChildCreationOutcome, ChildHead, ChildInputReason, ChildReport, CommittedChild,
    CreateChild, CreationId, CreationKind, CreationRejection, CreationSettlement, CreationsSettled,
    Delivery, EndpointAddress, EstablishedActor, EstablishedRecipient, EventLayer, Here,
    InterpretItem, InterpretSends, Interpretation, InterpretationProgress, InterpreterFault,
    InterpreterRequest, InterpreterRequests, ItemSettlement, LogicalDeliveryReason,
    MessageProtocol, Never, NoBirthProtocols, NoBirths, NoReturnToEmitter, NoSends, OwnedItem,
    Protocol, Recipient, RoutedCreation, SendSettlements, SendsFor, SettledItem, Step, User,
};
use proptest::collection::vec;
use proptest::prelude::*;

// ---------------------------------------------------------------------------------------------
// Shared vocabulary
// ---------------------------------------------------------------------------------------------

/// Exactly one value, or a panic that says how many there were.
fn sole<Item>(items: impl IntoIterator<Item = Item>) -> Item {
    let mut items = items.into_iter();
    let first = items.next();
    let surplus = items.count();
    assert_eq!(surplus, 0, "exactly one value was expected");
    first.expect("exactly one value was expected, got none")
}

fn positive(count: usize) -> NonZeroUsize {
    NonZeroUsize::new(count).expect("a positive count")
}

fn times(count: u32) -> NonZeroU32 {
    NonZeroU32::new(count).expect("a positive count")
}

/// A test epoch far enough from the clock's origin that earlier stamps exist.
fn epoch() -> Instant {
    Instant::now() + Duration::from_secs(86_400)
}

/// Generated cases leave no regression file beside this suite.
fn unpersisted() -> ProptestConfig {
    ProptestConfig {
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

/// The address of every actor in this suite.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct Plot(u64);

impl Address for Plot {
    type Nonce = u64;
}

/// One exact endpoint. `issue` separates two actors that were placed on one plot.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct Deed {
    plot: u64,
    issue: u64,
}

impl EndpointAddress for Plot {
    type Established<P>
        = Deed
    where
        P: Protocol<Addr = Self>;

    type Installed<B>
        = Deed
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(installed: &Deed) -> Deed
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>,
    {
        *installed
    }

    fn address<P>(deed: &Deed) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        Self(deed.plot)
    }
}

/// A reply capability that can be spent once: it is neither `Clone` nor `Copy`.
#[derive(Debug, Eq, PartialEq)]
struct Slip<Outcome> {
    serial: u64,
    marker: PhantomData<fn(Outcome)>,
}

impl<Outcome> Slip<Outcome> {
    const fn numbered(serial: u64) -> Self {
        Self {
            serial,
            marker: PhantomData,
        }
    }
}

/// What a spent [`Slip`] carried, as the interpreter request it became.
#[derive(Debug, Eq, PartialEq)]
struct Answered<Outcome> {
    serial: u64,
    outcome: Outcome,
}

impl<Outcome> InterpreterRequest for Answered<Outcome> {
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

impl<Outcome: Send> OwnedItem for Answered<Outcome> {
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
}

impl<Outcome> ReplySink<Outcome> for Slip<Outcome> {
    type Sends = InterpreterRequests<Answered<Outcome>>;

    fn settle(self, outcome: Outcome) -> Self::Sends {
        InterpreterRequests::one(Answered {
            serial: self.serial,
            outcome,
        })
    }
}

/// The reply channel whose every sink is a [`Slip`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct SlipReplies;

impl<A> ReplyChannel<A> for SlipReplies {
    type Sink<Outcome> = Slip<Outcome>;
}

/// A lifecycle route that keeps each notice beside the edition it was published under.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Gazette(u64);

#[derive(Debug, Eq, PartialEq)]
struct Gazetted<Notice> {
    edition: u64,
    notice: Notice,
}

impl<Notice> InterpreterRequest for Gazetted<Notice> {
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

impl<Notice: Send> OwnedItem for Gazetted<Notice> {
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
}

impl<Notice, A> LifecycleRoute<Notice, A> for Gazette {
    type Sends = InterpreterRequests<Gazetted<Notice>>;

    fn publish(self, message: Notice) -> Self::Sends {
        InterpreterRequests::one(Gazetted {
            edition: self.0,
            notice: message,
        })
    }
}

/// A diagnostic route that never refuses and names no logical destination.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Inquest(u64);

impl<Diagnostic> DiagnosticRoute<Diagnostic> for Inquest {
    type Rejection = Never;
    type LogicalProtocols = NoBirthProtocols;
}

// MODELS:
//   CastModel: a fixed roster as one flat list of seat records scanned on every cue; it owns the selection per strategy, the eligibility table, the restart allowance as a flat list of stamps, the release delay by repeated addition or doubling, the startup quota, and the status, capability, lifecycle and diagnostic expected after each step.
//   cast_first_repeat: ordered-role validation as a scan for the first role that an earlier position already holds.

// ---------------------------------------------------------------------------------------------
// Fixed supervisor: vocabulary shared by the host and the reference model
// ---------------------------------------------------------------------------------------------

const CAST_EDITION: u64 = 41;
const CAST_DOCKET: u64 = 9;
const CAST_CALLER: Plot = Plot(7);
const CAST_STRANGER: CastRole = CastRole(200);
const CAST_TICK: Duration = Duration::from_millis(20);

/// One declared role of a fixed roster.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct CastRole(u8);

/// What a caller may tell a worker through its stable proxy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastOrder {
    Retire,
    Collapse,
}

/// Why a worker's transition failed.
#[derive(Debug, Eq, PartialEq)]
struct CastCollapse;

/// Which worker this is: the role it was prepared for and the source's count at that moment.
/// The first workers of an eager roster carry count zero.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct CastBadge {
    role: CastRole,
    take: u64,
}

/// A real worker. It is not `Clone`, so every start moves the one prepared value.
#[derive(Debug, Eq, PartialEq)]
struct CastWorker {
    badge: CastBadge,
}

impl Behavior for CastWorker {
    type Protocol = MessageProtocol<Plot, CastOrder>;
    type Event = User<Plot, CastOrder>;
    type Sends = NoSends;
    type Ph = Never;
    type Error = CastCollapse;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {
            CastOrder::Retire => Ok(Actions::stop()),
            CastOrder::Collapse => Err(CastCollapse),
        }
    }
}

impl BehaviorBase for CastWorker {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

/// The source of every prepared worker. It counts what it hands out.
struct CastSource {
    issued: u64,
}

impl CastSource {
    fn prepare(&mut self, role: CastRole) -> CastWorker {
        self.issued += 1;
        CastWorker {
            badge: CastBadge {
                role,
                take: self.issued,
            },
        }
    }
}

impl WorkerSource<CastRole, CastWorker> for CastSource {
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

type CastService = MessageProtocol<Plot, CastOrder>;
type CastProxy = StableProxy<CastWorker>;
type CastShell = StopOnShutdown<CastWorker>;
type CastDiagnostic = FixedDiagnostic<CastRole, CastWorker, CastSource, SlipReplies>;
type CastSupervisor =
    FixedSupervisor<CastRole, CastWorker, CastSource, Inquest, Gazette, SlipReplies>;
type CastAskRequest =
    PrepareWorkers<CastSource, CastRole, CastWorker, EstablishedRoster<CastRole, CastService>>;
type CastAskStarted = StartingWorkerPreparation<
    CastSource,
    CastRole,
    CastWorker,
    EstablishedRoster<CastRole, CastService>,
>;
type CastAskReturn = WorkerPreparation<CastSource, CastRole, CastWorker>;
type CastEvent = FixedSupervisorEvent<
    CastRole,
    CastWorker,
    ActionItemResult<CastAskRequest>,
    CastAskReturn,
    SlipReplies,
>;
type CastOperation = ProxyOperation<Here, CastWorker>;
type CastCommand = FixedCommand<Plot, CastRole, CastService, SlipReplies>;

/// The endpoint this suite gives the stable proxy of one seat.
fn cast_proxy_deed(seat: usize) -> Deed {
    Deed {
        plot: 100 + u64::try_from(seat).expect("a short roster"),
        issue: 0,
    }
}

fn cast_role(seat: usize) -> CastRole {
    CastRole(u8::try_from(seat).expect("a short roster"))
}

fn cast_roles(seats: usize) -> OrderedRoles<CastRole> {
    OrderedRoles::new(cast_role(0), (1..seats).map(cast_role))
        .unwrap_or_else(|_| panic!("the seats of a roster are distinct roles"))
}

// ---------------------------------------------------------------------------------------------
// Fixed supervisor: what one transition showed, with every distinguishing field kept
// ---------------------------------------------------------------------------------------------

/// How a worker ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastManner {
    Quit,
    Crashed,
}

fn cast_manner(stop: &ChildStopped<Plot>) -> CastManner {
    match stop.outcome {
        Ok(_) => CastManner::Quit,
        Err(_) => CastManner::Crashed,
    }
}

/// One member's status, with a ready proxy reduced to its exact endpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastPhase {
    CreatingProxy,
    WaitingForStartup,
    AwaitingProxy,
    Ready(Deed),
    Empty,
    Recovering,
    Stopping,
    Retired,
}

/// One capability reply.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastAnswer {
    Ready { role: CastRole, proxy: Deed },
    Unavailable { role: CastRole, phase: CastPhase },
    Unknown { submitted: CastRole },
}

/// One worker-preparation request: the role asked first and the peers its context names.
#[derive(Clone, Debug, Eq, PartialEq)]
struct CastAsk {
    first: CastRole,
    peers: Vec<(CastRole, Deed)>,
}

/// One lifecycle notice. A recovery is named by the order in which recoveries first appeared.
#[derive(Clone, Debug, Eq, PartialEq)]
enum CastNotice {
    Started {
        role: CastRole,
        proxy: Deed,
    },
    Restarted {
        role: CastRole,
        proxy: Deed,
        revival: u64,
    },
    StoppedIneligible {
        role: CastRole,
        stop: ChildStopped<Plot>,
    },
    StoppedAdmitted {
        role: CastRole,
        stop: ChildStopped<Plot>,
        revival: u64,
    },
    Unavailable {
        role: CastRole,
        sender: Plot,
        phase: ProxyPhase,
        command: CastOrder,
    },
    Retired {
        role: CastRole,
    },
}

/// How one worker start resolved.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastStart {
    Refused,
    Ready { worker: CreationId },
    Unserviceable { worker: CreationId },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastInitial {
    Overlap {
        worker: CastBadge,
        phase: ProxyPhase,
    },
    Exhausted {
        worker: CastBadge,
    },
    Retained,
    Resolved(CastStart),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastReplacement {
    NotReplaceable {
        worker: CastBadge,
        phase: ProxyPhase,
    },
    Exhausted {
        replaces: CreationId,
        worker: CastBadge,
    },
    Cancelled {
        replaces: CreationId,
        worker: CastBadge,
    },
    Retained {
        replaces: CreationId,
    },
    Resolved {
        replaces: CreationId,
        start: CastStart,
    },
}

/// One report of a stable proxy to its owner.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastTale {
    Initial(CastInitial),
    Replacement(CastReplacement),
    WorkerStopped {
        worker: CreationId,
        stop: ChildStopped<Plot>,
    },
    Unavailable {
        sender: Plot,
        phase: ProxyPhase,
        command: CastOrder,
    },
}

/// One diagnostic of a stable proxy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastLapse {
    Start(ProxyPhase),
    Stop(ProxyPhase, ChildStopped<Plot>),
    Readiness(ProxyPhase),
    Recall(ProxyPhase, ShutdownId),
}

/// The proxy an input names: a seat of this roster, or a creation no seat owns.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastWho {
    Seat(usize),
    Stranger(CreationId),
}

/// How one proxy birth settled.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastHousing {
    Built,
    Refused,
    Lost,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastCommandSeen {
    Shutdown,
    Status(u64),
    Capability(CastRole, u64),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastOrderVerdict {
    Taken,
    Refused(ChildInputReason),
    Unsettled,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastAlarmVerdict {
    Set,
    Refused(ScheduleAfterRejection),
    Corrupt,
    Unattempted,
}

/// An input that the supervisor returned because nobody awaited it.
#[derive(Clone, Debug, Eq, PartialEq)]
enum CastStray {
    Command {
        from: Plot,
        command: CastCommandSeen,
    },
    Births(Vec<(CreationId, CastHousing)>),
    /// A receipt names its proxy only to its owner.
    OrderTaken,
    OrderSettled {
        proxy: CastWho,
        verdict: CastOrderVerdict,
    },
    Report {
        proxy: CastWho,
        tale: CastTale,
        at: Instant,
    },
    Lapse {
        proxy: CastWho,
        lapse: CastLapse,
        at: Instant,
    },
    Exit(ChildStopped<Plot>),
    AskStart,
    AskReturn,
    AlarmSettled {
        id: TimerId,
        generation: TimerGeneration,
        verdict: CastAlarmVerdict,
    },
    Rang {
        id: TimerId,
        generation: TimerGeneration,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastPreparationCause {
    WorkerRejected,
    SourceRejected,
    Faulted,
    Unattempted,
    ProxyStopped,
}

/// One operational diagnostic.
#[derive(Clone, Debug, Eq, PartialEq)]
enum CastFinding {
    Denied {
        role: CastRole,
        stop: ChildStopped<Plot>,
        reason: RecoveryDenialReason,
    },
    AlarmFailed {
        role: CastRole,
        after: Duration,
        reason: ScheduleAfterRejection,
    },
    OrderRefused {
        role: CastRole,
        proxy: CastWho,
        reason: ChildInputReason,
    },
    OutcomeFailed {
        role: CastRole,
        tale: CastTale,
    },
    PreparationFailed {
        role: CastRole,
        cause: CastPreparationCause,
        prepared: Vec<CastRole>,
        remaining: Vec<CastRole>,
    },
    Unserved {
        role: CastRole,
        sender: Plot,
        phase: ProxyPhase,
        command: CastOrder,
    },
    Stray(CastStray),
    /// A diagnostic this suite has no reading for.
    Unlisted,
}

/// Where a diagnostic went.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastVia {
    Desk(u64),
    Terminal,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct CastFiled {
    via: CastVia,
    finding: CastFinding,
}

/// A transition that failed instead of acting.
#[derive(Clone, Debug, Eq, PartialEq)]
enum CastFailure {
    BirthsRefused(Vec<(CreationId, CastHousing)>),
    Other,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum CastCourse {
    Continues,
    Ends,
    Failed(CastFailure),
}

/// All that one supervisor transition produced: each send lane, the creations and the course.
#[derive(Clone, Debug, Eq, PartialEq)]
struct CastSeen {
    watched: usize,
    born: usize,
    asks: Vec<CastAsk>,
    orders: Vec<usize>,
    alarms: Vec<Duration>,
    press: Vec<CastNotice>,
    tallies: Vec<(u64, Vec<CastPhase>)>,
    grants: Vec<(u64, CastAnswer)>,
    filed: Vec<CastFiled>,
    course: CastCourse,
}

impl CastSeen {
    /// A transition that sent nothing, created nothing and continues.
    const fn quiet() -> Self {
        Self {
            watched: 0,
            born: 0,
            asks: Vec::new(),
            orders: Vec::new(),
            alarms: Vec::new(),
            press: Vec::new(),
            tallies: Vec::new(),
            grants: Vec::new(),
            filed: Vec::new(),
            course: CastCourse::Continues,
        }
    }
}

fn cast_start(result: &WorkerStartResult<CastWorker>) -> CastStart {
    match result {
        WorkerStartResult::CreationRejected { .. } => CastStart::Refused,
        WorkerStartResult::Ready { attempt } => CastStart::Ready {
            worker: attempt.creation(),
        },
        WorkerStartResult::Unavailable { attempt, .. } => CastStart::Unserviceable {
            worker: attempt.creation(),
        },
    }
}

fn cast_tale(outcome: &ProxyOutcome<CastWorker>) -> CastTale {
    match outcome {
        ProxyOutcome::Initial { outcome } => CastTale::Initial(match outcome {
            InitialWorkerOutcome::Overlap { worker, phase } => CastInitial::Overlap {
                worker: worker.badge,
                phase: *phase,
            },
            InitialWorkerOutcome::WorkerAttemptsExhausted { worker } => CastInitial::Exhausted {
                worker: worker.badge,
            },
            InitialWorkerOutcome::RetainedByProxy { .. } => CastInitial::Retained,
            InitialWorkerOutcome::Resolved { result } => CastInitial::Resolved(cast_start(result)),
        }),
        ProxyOutcome::Replacement { outcome } => CastTale::Replacement(match outcome {
            ReplacementOutcome::NotReplaceable { worker, phase } => {
                CastReplacement::NotReplaceable {
                    worker: worker.badge,
                    phase: *phase,
                }
            }
            ReplacementOutcome::WorkerAttemptsExhausted { replaces, worker } => {
                CastReplacement::Exhausted {
                    replaces: replaces.creation(),
                    worker: worker.badge,
                }
            }
            ReplacementOutcome::CancelledBeforeBirth { replaces, worker } => {
                CastReplacement::Cancelled {
                    replaces: replaces.creation(),
                    worker: worker.badge,
                }
            }
            ReplacementOutcome::RetainedByProxy { replaces, .. } => CastReplacement::Retained {
                replaces: replaces.creation(),
            },
            ReplacementOutcome::Resolved { replaces, result } => CastReplacement::Resolved {
                replaces: replaces.creation(),
                start: cast_start(result),
            },
        }),
        ProxyOutcome::WorkerStopped { worker, stopped } => CastTale::WorkerStopped {
            worker: worker.creation(),
            stop: *stopped,
        },
        ProxyOutcome::Unavailable {
            sender,
            phase,
            command,
        } => CastTale::Unavailable {
            sender: *sender,
            phase: *phase,
            command: *command,
        },
    }
}

fn cast_lapse(diagnostic: &ProxyDiagnostic<CastWorker>) -> CastLapse {
    match diagnostic {
        ProxyDiagnostic::UnexpectedWorkerStart { phase, .. } => CastLapse::Start(*phase),
        ProxyDiagnostic::UnexpectedWorkerStop { phase, stopped } => {
            CastLapse::Stop(*phase, *stopped)
        }
        ProxyDiagnostic::UnexpectedWorkerInitialization { phase, .. } => {
            CastLapse::Readiness(*phase)
        }
        ProxyDiagnostic::UnexpectedWorkerShutdown { phase, shutdown } => {
            CastLapse::Recall(*phase, shutdown.id())
        }
    }
}

/// The seat whose proxy endpoint a service capability names.
fn cast_recipient_deed(recipient: &EstablishedRecipient<CastService>, seats: usize) -> Deed {
    (0..seats)
        .map(cast_proxy_deed)
        .find(|deed| EstablishedRecipient::<CastService>::issued(*deed) == *recipient)
        .expect("a capability names a proxy of this roster")
}

fn cast_actor_deed(actor: &EstablishedActor<CastProxy>, seats: usize) -> Deed {
    (0..seats)
        .map(cast_proxy_deed)
        .find(|deed| EstablishedActor::<CastProxy>::issued(*deed) == *actor)
        .expect("a lifecycle notice names a proxy of this roster")
}

const fn cast_unavailable(phase: UnavailablePhase) -> CastPhase {
    match phase {
        UnavailablePhase::CreatingProxy => CastPhase::CreatingProxy,
        UnavailablePhase::WaitingForStartup => CastPhase::WaitingForStartup,
        UnavailablePhase::AwaitingProxy => CastPhase::AwaitingProxy,
        UnavailablePhase::Empty => CastPhase::Empty,
        UnavailablePhase::Recovering => CastPhase::Recovering,
        UnavailablePhase::Stopping => CastPhase::Stopping,
        UnavailablePhase::Retired => CastPhase::Retired,
    }
}

fn cast_phases(snapshot: &FixedSnapshot<CastService>, seats: usize) -> Vec<CastPhase> {
    snapshot
        .members
        .iter()
        .map(|member| match member {
            MemberStatus::CreatingProxy => CastPhase::CreatingProxy,
            MemberStatus::WaitingForStartup => CastPhase::WaitingForStartup,
            MemberStatus::AwaitingProxy => CastPhase::AwaitingProxy,
            MemberStatus::Ready { proxy } => CastPhase::Ready(cast_recipient_deed(proxy, seats)),
            MemberStatus::Empty => CastPhase::Empty,
            MemberStatus::Recovering => CastPhase::Recovering,
            MemberStatus::Stopping => CastPhase::Stopping,
            MemberStatus::Retired => CastPhase::Retired,
        })
        .collect()
}

fn cast_answer(result: &CapabilityResult<CastRole, CastService>, seats: usize) -> CastAnswer {
    match result {
        CapabilityResult::Ready { role, proxy } => CastAnswer::Ready {
            role: *role,
            proxy: cast_recipient_deed(proxy, seats),
        },
        CapabilityResult::Unavailable { role, phase } => CastAnswer::Unavailable {
            role: *role,
            phase: cast_unavailable(*phase),
        },
        CapabilityResult::UnknownRole { submitted } => CastAnswer::Unknown {
            submitted: *submitted,
        },
    }
}

/// The peers a preparation context names, in its own order. `len`, `is_empty` and `get` must
/// agree with that listing for every declared role and for one role nobody declared.
fn cast_peers(
    context: &EstablishedRoster<CastRole, CastService>,
    seats: usize,
) -> Vec<(CastRole, Deed)> {
    let listed: Vec<(CastRole, Deed)> = context
        .iter()
        .map(|(role, proxy)| (*role, cast_recipient_deed(proxy, seats)))
        .collect();
    assert_eq!(context.len(), listed.len(), "`len` counts the listed peers");
    assert_eq!(context.is_empty(), listed.is_empty());
    for seat in 0..seats {
        let role = cast_role(seat);
        let named = context
            .get(&role)
            .map(|proxy| cast_recipient_deed(proxy, seats));
        let expected = listed
            .iter()
            .find(|(peer, _)| *peer == role)
            .map(|(_, deed)| *deed);
        assert_eq!(
            named, expected,
            "`get` agrees with the listing for {role:?}"
        );
    }
    assert!(
        context.get(&CAST_STRANGER).is_none(),
        "a role nobody declared has no peer"
    );
    listed
}

fn cast_births(batch: CreationsSettled<Plot, CastProxy>) -> Vec<(CreationId, CastHousing)> {
    match batch.into_settlement() {
        CreationSettlement::Settled(items) => items
            .into_iter()
            .map(|item| match item {
                SettledItem::Attempted(ItemSettlement::Accepted(outcome)) => match outcome {
                    ChildCreationOutcome::Established(child) => (child.id(), CastHousing::Built),
                    ChildCreationOutcome::Unavailable { id, .. } => (id, CastHousing::Lost),
                    ChildCreationOutcome::InitializationRejected { creation, .. }
                    | ChildCreationOutcome::InitializationPanicked { creation }
                    | ChildCreationOutcome::HostRejected { creation, .. } => {
                        (creation.id(), CastHousing::Lost)
                    }
                },
                SettledItem::Attempted(ItemSettlement::Rejected { item, .. }) => {
                    (item.id(), CastHousing::Refused)
                }
                SettledItem::Attempted(ItemSettlement::Corrupt { item, .. })
                | SettledItem::Unattempted(item) => (item.id(), CastHousing::Lost),
                SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
                    match prerequisite {}
                }
            })
            .collect(),
        CreationSettlement::Rejected { creations, .. }
        | CreationSettlement::Corrupt { creations, .. } => creations
            .iter()
            .map(|creation| (creation.id(), CastHousing::Lost))
            .collect(),
    }
}

fn cast_alarm_verdict(settled: &ActionItemResult<ScheduleAfter>) -> CastStray {
    match settled {
        SettledItem::Attempted(ItemSettlement::Accepted(scheduled)) => CastStray::AlarmSettled {
            id: scheduled.id,
            generation: scheduled.generation,
            verdict: CastAlarmVerdict::Set,
        },
        SettledItem::Attempted(ItemSettlement::Rejected { item, reason }) => {
            CastStray::AlarmSettled {
                id: item.id,
                generation: item.generation,
                verdict: CastAlarmVerdict::Refused(*reason),
            }
        }
        SettledItem::Attempted(ItemSettlement::Corrupt { item, .. }) => CastStray::AlarmSettled {
            id: item.id,
            generation: item.generation,
            verdict: CastAlarmVerdict::Corrupt,
        },
        SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
            match *prerequisite {}
        }
        SettledItem::Unattempted(item) => CastStray::AlarmSettled {
            id: item.id,
            generation: item.generation,
            verdict: CastAlarmVerdict::Unattempted,
        },
    }
}

// ---------------------------------------------------------------------------------------------
// Fixed supervisor: the reference model, written from the law documents in its own terms
// ---------------------------------------------------------------------------------------------

/// How the first workers arrive.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastEntry {
    /// Every first worker is prepared when the supervisor is built.
    Eager,
    /// The source prepares the first workers once every proxy exists.
    Deferred,
}

/// Which seats a renewal covers besides the seat whose worker ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastReach {
    Alone,
    Everyone,
    Later,
}

/// Which endings are renewed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastRenewal {
    Always,
    AfterCrash,
    Never,
}

/// How long an admitted renewal waits before its replacements may start.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastPace {
    Prompt,
    Steady(Duration),
    Rising { step: Duration, cap: Duration },
    Doubling { start: Duration, cap: Duration },
}

/// What follows a renewal that cannot go on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastRemedy {
    DropSeat,
    CloseHouse,
}

/// How long a closing house waits for its proxies.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastPatience {
    Unbounded,
    Until(Duration),
}

/// All that a roster is configured with, in the model's terms.
#[derive(Clone, Copy, Debug)]
struct CastBill {
    seats: usize,
    entry: CastEntry,
    quota: usize,
    reach: CastReach,
    renewal: CastRenewal,
    allowance: u32,
    span: Duration,
    pace: CastPace,
    remedy: CastRemedy,
    patience: CastPatience,
    via: CastVia,
}

/// An eager roster that renews every ending alone and at once, with room for many renewals.
const fn cast_bill(seats: usize) -> CastBill {
    CastBill {
        seats,
        entry: CastEntry::Eager,
        quota: seats,
        reach: CastReach::Alone,
        renewal: CastRenewal::Always,
        allowance: 50,
        span: Duration::from_secs(10),
        pace: CastPace::Prompt,
        remedy: CastRemedy::DropSeat,
        patience: CastPatience::Unbounded,
        via: CastVia::Desk(CAST_DOCKET),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastReceipt {
    Owed,
    Given,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastStock {
    Stocked,
    Bare,
}

/// How far one replacement has come.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastStep {
    Held,
    Sent(CastReceipt),
    Landed,
}

/// Where one seat stands.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastStanding {
    Unhoused,
    Idle(CastStock),
    Opening(CastReceipt),
    Serving,
    Vacant,
    Stalled(ChildStopped<Plot>),
    Summoned(Option<ChildStopped<Plot>>),
    Reviving {
        revival: usize,
        stop: Option<ChildStopped<Plot>>,
        step: CastStep,
    },
    Leaving(CastReceipt),
    Gone,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastGate {
    Unanswered,
    Armed,
    Open,
}

#[derive(Clone, Copy, Debug)]
struct CastRevival {
    lead: usize,
    gate: CastGate,
    label: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastAgency {
    Home,
    Opening,
    Reviving { lead: usize },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastHouse {
    Open,
    Closing,
    Dark,
}

/// What the configured renewal promises one ending.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastClaim {
    Renewed,
    Released,
}

/// Whether the seats a renewal needs can join it.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum CastClash {
    Clear,
    Busy,
    Barred,
}

/// One input of the supervisor, as the model names it.
#[derive(Clone, Copy, Debug)]
enum CastCue {
    Raised,
    Housed,
    /// Every birth but those of the set bits succeeded.
    HousedWithout(u8),
    /// The seat's own worker, in a stop that names the child of somebody else.
    Misnamed {
        seat: usize,
        worker: CreationId,
        stop: ChildStopped<Plot>,
    },
    AskTaken,
    AskAnswered,
    OrderTaken(usize),
    Opened(usize),
    Stopped(usize, ChildStopped<Plot>),
    Revived(usize),
    AlarmSet(usize),
    AlarmRefused(usize, ScheduleAfterRejection),
    Rang(usize),
    Departed(usize),
}

#[derive(Clone, Copy, Debug)]
struct CastSeat {
    standing: CastStanding,
    led: u32,
}

struct CastModel {
    bill: CastBill,
    seats: Vec<CastSeat>,
    stamps: Vec<Instant>,
    agency: CastAgency,
    revivals: Vec<CastRevival>,
    alarms: Vec<(usize, Duration)>,
    labels: u64,
    house: CastHouse,
}

impl CastModel {
    fn new(bill: CastBill) -> Self {
        Self {
            bill,
            seats: vec![
                CastSeat {
                    standing: CastStanding::Unhoused,
                    led: 0,
                };
                bill.seats
            ],
            stamps: Vec::new(),
            agency: CastAgency::Home,
            revivals: Vec::new(),
            alarms: Vec::new(),
            labels: 0,
            house: CastHouse::Open,
        }
    }

    /// Every seat that has a live proxy, with that proxy's endpoint.
    fn tenants(&self) -> Vec<(CastRole, Deed)> {
        self.seats
            .iter()
            .enumerate()
            .filter(|(_, seat)| {
                !matches!(
                    seat.standing,
                    CastStanding::Unhoused | CastStanding::Leaving(_) | CastStanding::Gone
                )
            })
            .map(|(seat, _)| (cast_role(seat), cast_proxy_deed(seat)))
            .collect()
    }

    fn census(&self) -> Vec<CastPhase> {
        self.seats
            .iter()
            .enumerate()
            .map(|(seat, record)| match (self.house, record.standing) {
                (_, CastStanding::Gone) => CastPhase::Retired,
                (CastHouse::Closing | CastHouse::Dark, _) | (_, CastStanding::Leaving(_)) => {
                    CastPhase::Stopping
                }
                (_, CastStanding::Unhoused) => CastPhase::CreatingProxy,
                (_, CastStanding::Idle(_)) => CastPhase::WaitingForStartup,
                (_, CastStanding::Opening(_)) => CastPhase::AwaitingProxy,
                (_, CastStanding::Serving) => CastPhase::Ready(cast_proxy_deed(seat)),
                (_, CastStanding::Vacant) => CastPhase::Empty,
                (
                    _,
                    CastStanding::Stalled(_)
                    | CastStanding::Summoned(_)
                    | CastStanding::Reviving { .. },
                ) => CastPhase::Recovering,
            })
            .collect()
    }

    fn answer(&self, role: CastRole) -> CastAnswer {
        let census = self.census();
        let seat = (0..self.bill.seats).find(|seat| cast_role(*seat) == role);
        match seat.map(|seat| census[seat]) {
            None => CastAnswer::Unknown { submitted: role },
            Some(CastPhase::Ready(proxy)) => CastAnswer::Ready { role, proxy },
            Some(phase) => CastAnswer::Unavailable { role, phase },
        }
    }

    /// The roles the outstanding preparation asks for, in the order it asks.
    fn summoned(&self) -> Vec<CastRole> {
        match self.agency {
            CastAgency::Home => Vec::new(),
            CastAgency::Opening => (0..self.bill.seats).map(cast_role).collect(),
            CastAgency::Reviving { .. } => self
                .seats
                .iter()
                .enumerate()
                .filter(|(_, seat)| matches!(seat.standing, CastStanding::Summoned(_)))
                .map(|(seat, _)| cast_role(seat))
                .collect(),
        }
    }

    /// The seats one renewal led by `lead` covers, in declaration order.
    fn chosen(&self, lead: usize) -> Vec<usize> {
        match self.bill.reach {
            CastReach::Alone => vec![lead],
            CastReach::Everyone => (0..self.bill.seats).collect(),
            CastReach::Later => (lead..self.bill.seats).collect(),
        }
    }

    /// Whether every covered peer can join: a renewal never shrinks to the peers that can.
    fn clash(&self, lead: usize) -> CastClash {
        self.chosen(lead)
            .into_iter()
            .filter(|peer| *peer != lead)
            .map(|peer| match self.seats[peer].standing {
                CastStanding::Serving
                | CastStanding::Stalled(_)
                | CastStanding::Opening(_)
                | CastStanding::Reviving {
                    step: CastStep::Held,
                    ..
                } => CastClash::Clear,
                CastStanding::Idle(CastStock::Stocked)
                | CastStanding::Summoned(_)
                | CastStanding::Reviving { .. } => CastClash::Busy,
                CastStanding::Unhoused
                | CastStanding::Idle(CastStock::Bare)
                | CastStanding::Vacant
                | CastStanding::Leaving(_)
                | CastStanding::Gone => CastClash::Barred,
            })
            .max()
            .unwrap_or(CastClash::Clear)
    }

    fn file(&mut self, finding: CastFinding, seen: &mut CastSeen) {
        seen.filed.push(CastFiled {
            via: self.bill.via,
            finding,
        });
        match self.bill.via {
            CastVia::Desk(_) => {}
            CastVia::Terminal => {
                seen.course = CastCourse::Ends;
                self.house = CastHouse::Dark;
            }
        }
    }

    /// The exact stop report that a refused renewal returns.
    fn returned(seat: usize, stop: ChildStopped<Plot>) -> CastFinding {
        CastFinding::Stray(CastStray::Report {
            proxy: CastWho::Seat(seat),
            tale: CastTale::WorkerStopped {
                worker: stop.child,
                stop,
            },
            at: stop.at,
        })
    }

    /// Apply the configured remedy to the seat whose renewal cannot go on.
    fn remedy(&mut self, seat: usize, seen: &mut CastSeen) {
        match (self.house, self.bill.remedy) {
            (CastHouse::Dark | CastHouse::Closing, _) => {}
            (CastHouse::Open, CastRemedy::DropSeat) => {
                self.seats[seat].standing = CastStanding::Leaving(CastReceipt::Owed);
                seen.orders.push(seat);
            }
            (CastHouse::Open, CastRemedy::CloseHouse) => {
                self.house = CastHouse::Closing;
                for (peer, record) in self.seats.iter().enumerate() {
                    match record.standing {
                        CastStanding::Unhoused | CastStanding::Leaving(_) | CastStanding::Gone => {}
                        _ => seen.orders.push(peer),
                    }
                }
                match self.bill.patience {
                    CastPatience::Unbounded => {}
                    CastPatience::Until(deadline) => seen.alarms.push(deadline),
                }
            }
        }
    }

    /// Begin a renewal led by `lead`, or say why it cannot begin.
    fn launch(&mut self, lead: usize, stop: ChildStopped<Plot>, seen: &mut CastSeen) {
        match (self.clash(lead), cast_manner(&stop)) {
            (CastClash::Clear, _) => {
                let chosen = self.chosen(lead);
                for peer in &chosen {
                    let standing = self.seats[*peer].standing;
                    self.seats[*peer].standing = match standing {
                        _ if *peer == lead => CastStanding::Summoned(Some(stop)),
                        CastStanding::Serving => CastStanding::Summoned(None),
                        CastStanding::Stalled(own) => CastStanding::Summoned(Some(own)),
                        CastStanding::Reviving {
                            stop: own,
                            step: CastStep::Held,
                            ..
                        } => CastStanding::Summoned(own),
                        other => panic!("the model does not let {other:?} join a renewal"),
                    };
                }
                self.agency = CastAgency::Reviving { lead };
                seen.asks.push(CastAsk {
                    first: cast_role(chosen[0]),
                    peers: self.tenants(),
                });
            }
            (CastClash::Busy, CastManner::Crashed) => {
                self.seats[lead].standing = CastStanding::Stalled(stop);
            }
            (CastClash::Barred, _) | (CastClash::Busy, CastManner::Quit) => {
                self.seats[lead].standing = CastStanding::Vacant;
                self.file(Self::returned(lead, stop), seen);
            }
        }
    }

    fn claim(&self, stop: &ChildStopped<Plot>) -> CastClaim {
        match (self.bill.renewal, cast_manner(stop)) {
            (CastRenewal::Always, _) | (CastRenewal::AfterCrash, CastManner::Crashed) => {
                CastClaim::Renewed
            }
            (CastRenewal::AfterCrash, CastManner::Quit) | (CastRenewal::Never, _) => {
                CastClaim::Released
            }
        }
    }

    /// An ending nobody renews leaves its seat empty behind the live proxy.
    fn release(&mut self, seat: usize, stop: ChildStopped<Plot>, seen: &mut CastSeen) {
        self.seats[seat].standing = CastStanding::Vacant;
        seen.press.push(CastNotice::StoppedIneligible {
            role: cast_role(seat),
            stop,
        });
    }

    fn stopped(&mut self, seat: usize, stop: ChildStopped<Plot>, seen: &mut CastSeen) {
        match self.seats[seat].standing {
            CastStanding::Reviving {
                revival,
                stop: None,
                step,
            } => {
                self.seats[seat].standing = CastStanding::Reviving {
                    revival,
                    stop: Some(stop),
                    step,
                };
                self.land(seat, seen);
            }
            CastStanding::Serving => {
                match (
                    self.claim(&stop),
                    self.agency,
                    cast_manner(&stop),
                    self.bill.reach,
                ) {
                    (CastClaim::Released, _, _, _) => self.release(seat, stop, seen),
                    (CastClaim::Renewed, CastAgency::Home, _, _) => self.launch(seat, stop, seen),
                    (CastClaim::Renewed, _, CastManner::Crashed, _)
                    | (CastClaim::Renewed, _, CastManner::Quit, CastReach::Alone) => {
                        self.seats[seat].standing = CastStanding::Stalled(stop);
                    }
                    (CastClaim::Renewed, _, CastManner::Quit, _) => {
                        self.seats[seat].standing = CastStanding::Vacant;
                        self.file(Self::returned(seat, stop), seen);
                    }
                }
            }
            other => panic!("the model does not cover a worker stop while a seat is {other:?}"),
        }
    }

    /// Publish a replacement whose start is ready and whose predecessor is known to have ended.
    fn land(&mut self, seat: usize, seen: &mut CastSeen) {
        let CastStanding::Reviving {
            revival,
            stop: Some(stop),
            step: CastStep::Landed,
        } = self.seats[seat].standing
        else {
            return;
        };
        let label = match self.revivals[revival].label {
            Some(label) => label,
            None => {
                self.labels += 1;
                self.revivals[revival].label = Some(self.labels);
                self.labels
            }
        };
        self.seats[seat].standing = CastStanding::Serving;
        seen.press.push(CastNotice::StoppedAdmitted {
            role: cast_role(seat),
            stop,
            revival: label,
        });
        seen.press.push(CastNotice::Restarted {
            role: cast_role(seat),
            proxy: cast_proxy_deed(seat),
            revival: label,
        });
    }

    /// How long the renewal numbered `ordinal` for its lead waits, or that no delay exists.
    fn wait(&self, ordinal: u32) -> Result<Option<Duration>, RestartReleaseFailure> {
        match self.bill.pace {
            CastPace::Prompt => Ok(None),
            CastPace::Steady(delay) => Ok(Some(delay)),
            CastPace::Rising { step, cap } => {
                let mut total = Duration::ZERO;
                for _ in 0..ordinal {
                    total = total
                        .checked_add(step)
                        .ok_or(RestartReleaseFailure::DurationOverflow)?;
                }
                Ok(Some(total.min(cap)))
            }
            CastPace::Doubling { start, cap } => {
                let mut delay = start.min(cap);
                for _ in 1..ordinal {
                    delay = delay.checked_add(delay).map_or(cap, |twice| twice.min(cap));
                }
                Ok(Some(delay))
            }
        }
    }

    /// Decide the renewal whose workers the source has just returned.
    fn admit(&mut self, lead: usize, seen: &mut CastSeen) {
        let members: Vec<usize> = self
            .seats
            .iter()
            .enumerate()
            .filter(|(_, seat)| matches!(seat.standing, CastStanding::Summoned(_)))
            .map(|(seat, _)| seat)
            .collect();
        let CastStanding::Summoned(Some(stop)) = self.seats[lead].standing else {
            panic!("the lead of a renewal is the seat whose worker ended");
        };
        let charged = self
            .stamps
            .iter()
            .copied()
            .chain([stop.at])
            .max()
            .expect("the lead's own stop has a time");
        let active = self
            .stamps
            .iter()
            .filter(|stamp| charged.duration_since(**stamp) <= self.bill.span)
            .count();
        let requested = NonZeroUsize::new(members.len()).expect("a renewal has its lead");
        let within = u32::try_from(active + members.len())
            .ok()
            .filter(|total| *total <= self.bill.allowance);
        let verdict = match within {
            None => Err(RecoveryDenialReason::RestartLimitReached {
                active: u32::try_from(active).expect("a short history"),
                requested,
                maximum: self.bill.allowance,
            }),
            Some(_) => self
                .wait(self.seats[lead].led + 1)
                .map_err(RecoveryDenialReason::ReleaseCalculationFailed),
        };
        match verdict {
            Err(reason) => {
                for member in members {
                    match self.seats[member].standing {
                        CastStanding::Summoned(None) => {
                            self.seats[member].standing = CastStanding::Serving;
                        }
                        CastStanding::Summoned(Some(own)) => {
                            self.seats[member].standing = CastStanding::Stalled(own);
                        }
                        other => panic!("a summoned seat cannot stand {other:?}"),
                    }
                }
                self.seats[lead].standing = CastStanding::Vacant;
                self.file(
                    CastFinding::Denied {
                        role: cast_role(lead),
                        stop,
                        reason,
                    },
                    seen,
                );
                self.remedy(lead, seen);
            }
            Ok(wait) => {
                self.seats[lead].led += 1;
                self.stamps.extend(vec![charged; members.len()]);
                let revival = self.revivals.len();
                self.revivals.push(CastRevival {
                    lead,
                    gate: match wait {
                        None => CastGate::Open,
                        Some(_) => CastGate::Unanswered,
                    },
                    label: None,
                });
                for member in members {
                    let CastStanding::Summoned(own) = self.seats[member].standing else {
                        panic!("a summoned seat stays summoned until its renewal is decided");
                    };
                    self.seats[member].standing = CastStanding::Reviving {
                        revival,
                        stop: own,
                        step: CastStep::Held,
                    };
                }
                if let Some(after) = wait {
                    seen.alarms.push(after);
                    self.alarms.push((revival, after));
                }
            }
        }
    }

    /// Start whatever may start: waiting seats in declaration order, while the quota has room.
    fn sweep(&mut self, seen: &mut CastSeen) {
        let mut busy = self
            .seats
            .iter()
            .filter(|seat| {
                matches!(
                    seat.standing,
                    CastStanding::Opening(_)
                        | CastStanding::Reviving {
                            step: CastStep::Sent(_),
                            ..
                        }
                )
            })
            .count();
        for seat in 0..self.bill.seats {
            if busy >= self.bill.quota {
                break;
            }
            let next = match self.seats[seat].standing {
                CastStanding::Idle(CastStock::Stocked) => {
                    Some(CastStanding::Opening(CastReceipt::Owed))
                }
                CastStanding::Reviving {
                    revival,
                    stop,
                    step: CastStep::Held,
                } if self.revivals[revival].gate == CastGate::Open => {
                    Some(CastStanding::Reviving {
                        revival,
                        stop,
                        step: CastStep::Sent(CastReceipt::Owed),
                    })
                }
                _ => None,
            };
            if let Some(standing) = next {
                self.seats[seat].standing = standing;
                seen.orders.push(seat);
                busy += 1;
            }
        }
    }

    /// Take up the endings that waited, while the source is at home.
    fn resume(&mut self, seen: &mut CastSeen) {
        while self.agency == CastAgency::Home && self.house == CastHouse::Open {
            let next = self
                .seats
                .iter()
                .enumerate()
                .filter_map(|(seat, record)| match record.standing {
                    CastStanding::Stalled(stop) => Some((seat, stop)),
                    _ => None,
                })
                .filter(|(seat, _)| self.clash(*seat) != CastClash::Busy)
                .min_by_key(|(seat, stop)| {
                    let stamp = match self.bill.reach {
                        CastReach::Alone => Some(stop.at),
                        CastReach::Everyone | CastReach::Later => None,
                    };
                    (stamp, *seat)
                });
            let Some((seat, stop)) = next else {
                break;
            };
            match self.claim(&stop) {
                CastClaim::Renewed => self.launch(seat, stop, seen),
                CastClaim::Released => self.release(seat, stop, seen),
            }
        }
    }

    /// What the supervisor owes for one input, as one complete observation.
    fn expect(&mut self, cue: CastCue) -> CastSeen {
        let mut seen = CastSeen::quiet();
        assert_eq!(
            self.house,
            CastHouse::Open,
            "the model follows an open house"
        );
        match cue {
            CastCue::Raised => {
                seen.watched = self.bill.seats;
                seen.born = self.bill.seats;
                return seen;
            }
            CastCue::Housed => {
                let stock = match self.bill.entry {
                    CastEntry::Eager => CastStock::Stocked,
                    CastEntry::Deferred => CastStock::Bare,
                };
                for seat in &mut self.seats {
                    assert_eq!(seat.standing, CastStanding::Unhoused);
                    seat.standing = CastStanding::Idle(stock);
                }
                match self.bill.entry {
                    CastEntry::Eager => {}
                    CastEntry::Deferred => {
                        self.agency = CastAgency::Opening;
                        seen.asks.push(CastAsk {
                            first: cast_role(0),
                            peers: self.tenants(),
                        });
                    }
                }
            }
            CastCue::HousedWithout(lost) => {
                assert_eq!(
                    (self.bill.entry, self.bill.remedy, self.bill.via),
                    (
                        CastEntry::Eager,
                        CastRemedy::DropSeat,
                        CastVia::Desk(CAST_DOCKET)
                    ),
                    "only this roster goes on without a proxy"
                );
                for (seat, record) in self.seats.iter_mut().enumerate() {
                    assert_eq!(record.standing, CastStanding::Unhoused);
                    record.standing = match cast_housing(lost, seat) {
                        CastHousing::Built => CastStanding::Idle(CastStock::Stocked),
                        CastHousing::Refused | CastHousing::Lost => CastStanding::Gone,
                    };
                }
            }
            CastCue::Misnamed { seat, worker, stop } => self.file(
                CastFinding::Stray(CastStray::Report {
                    proxy: CastWho::Seat(seat),
                    tale: CastTale::WorkerStopped { worker, stop },
                    at: stop.at,
                }),
                &mut seen,
            ),
            CastCue::AskTaken => {}
            CastCue::AskAnswered => match self.agency {
                CastAgency::Opening => {
                    self.agency = CastAgency::Home;
                    for seat in &mut self.seats {
                        assert_eq!(seat.standing, CastStanding::Idle(CastStock::Bare));
                        seat.standing = CastStanding::Idle(CastStock::Stocked);
                    }
                }
                CastAgency::Reviving { lead } => {
                    self.agency = CastAgency::Home;
                    self.admit(lead, &mut seen);
                    // "A selected peer whose own recovery was admitted but not yet issued joins
                    // the new recovery": an ending that waited goes before these replacements.
                    if self.house == CastHouse::Open {
                        self.resume(&mut seen);
                    }
                }
                CastAgency::Home => panic!("no preparation is outstanding"),
            },
            CastCue::OrderTaken(seat) => {
                self.seats[seat].standing = match self.seats[seat].standing {
                    CastStanding::Opening(CastReceipt::Owed) => {
                        CastStanding::Opening(CastReceipt::Given)
                    }
                    CastStanding::Reviving {
                        revival,
                        stop,
                        step: CastStep::Sent(CastReceipt::Owed),
                    } => CastStanding::Reviving {
                        revival,
                        stop,
                        step: CastStep::Sent(CastReceipt::Given),
                    },
                    CastStanding::Leaving(CastReceipt::Owed) => {
                        CastStanding::Leaving(CastReceipt::Given)
                    }
                    other => panic!("no receipt is owed to a seat that is {other:?}"),
                };
            }
            CastCue::Opened(seat) => {
                assert_eq!(
                    self.seats[seat].standing,
                    CastStanding::Opening(CastReceipt::Given)
                );
                self.seats[seat].standing = CastStanding::Serving;
                seen.press.push(CastNotice::Started {
                    role: cast_role(seat),
                    proxy: cast_proxy_deed(seat),
                });
            }
            CastCue::Stopped(seat, stop) => self.stopped(seat, stop, &mut seen),
            CastCue::Revived(seat) => {
                let CastStanding::Reviving {
                    revival,
                    stop,
                    step: CastStep::Sent(CastReceipt::Given),
                } = self.seats[seat].standing
                else {
                    panic!("a replacement lands only after its receipt");
                };
                self.seats[seat].standing = CastStanding::Reviving {
                    revival,
                    stop,
                    step: CastStep::Landed,
                };
                self.land(seat, &mut seen);
            }
            CastCue::AlarmSet(alarm) => {
                let (revival, _) = self.alarms[alarm];
                assert_eq!(self.revivals[revival].gate, CastGate::Unanswered);
                self.revivals[revival].gate = CastGate::Armed;
            }
            CastCue::AlarmRefused(alarm, reason) => {
                let (revival, after) = self.alarms[alarm];
                assert_eq!(self.revivals[revival].gate, CastGate::Unanswered);
                self.revivals[revival].gate = CastGate::Open;
                let lead = self.revivals[revival].lead;
                assert_eq!(self.lead_waits(alarm), CastCover::Covered);
                for record in &mut self.seats {
                    match record.standing {
                        CastStanding::Reviving {
                            revival: own,
                            stop,
                            step: CastStep::Held,
                        } if own == revival => {
                            record.standing = match stop {
                                None => CastStanding::Serving,
                                Some(stop) => CastStanding::Stalled(stop),
                            };
                        }
                        _ => {}
                    }
                }
                self.seats[lead].standing = CastStanding::Vacant;
                self.file(
                    CastFinding::AlarmFailed {
                        role: cast_role(lead),
                        after,
                        reason,
                    },
                    &mut seen,
                );
                self.remedy(lead, &mut seen);
            }
            CastCue::Rang(alarm) => {
                let (revival, _) = self.alarms[alarm];
                assert_eq!(self.revivals[revival].gate, CastGate::Armed);
                self.revivals[revival].gate = CastGate::Open;
            }
            CastCue::Departed(seat) => {
                assert_eq!(
                    self.seats[seat].standing,
                    CastStanding::Leaving(CastReceipt::Given)
                );
                self.seats[seat].standing = CastStanding::Gone;
                seen.press.push(CastNotice::Retired {
                    role: cast_role(seat),
                });
            }
        }
        if self.house == CastHouse::Open {
            self.sweep(&mut seen);
            self.resume(&mut seen);
        }
        seen
    }
}

/// The fate of one birth when the set bits of `lost` name the refused seats.
const fn cast_housing(lost: u8, seat: usize) -> CastHousing {
    if (lost >> seat) & 1 == 1 {
        CastHousing::Refused
    } else {
        CastHousing::Built
    }
}

/// Whether the model speaks about one possible input.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastCover {
    Covered,
    Beyond,
}

impl CastModel {
    /// A worker's ending is modelled for a serving seat and for a seat whose renewal still waits
    /// for its predecessor, once every first start of a coordinated roster has resolved.
    fn covers_stop(&self, seat: usize) -> CastCover {
        let opening = self
            .seats
            .iter()
            .any(|record| matches!(record.standing, CastStanding::Opening(_)));
        match (self.seats[seat].standing, self.bill.reach, opening) {
            (CastStanding::Reviving { stop: None, .. }, _, _)
            | (CastStanding::Serving, CastReach::Alone, _)
            | (CastStanding::Serving, _, false) => CastCover::Covered,
            _ => CastCover::Beyond,
        }
    }

    fn alarm_gate(&self, alarm: usize) -> CastGate {
        self.revivals[self.alarms[alarm].0].gate
    }

    /// Whether the seat that led this alarm's renewal still takes part in it.
    fn lead_waits(&self, alarm: usize) -> CastCover {
        let revival = self.alarms[alarm].0;
        match self.seats[self.revivals[revival].lead].standing {
            CastStanding::Reviving { revival: own, .. } if own == revival => CastCover::Covered,
            _ => CastCover::Beyond,
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Fixed supervisor: the host (an interpreter over real proxies and real workers)
// ---------------------------------------------------------------------------------------------

enum CastPost {
    Asked(Box<CreateChild<Plot, CastProxy>>),
    Running(Box<Active<CastProxy>>),
    Ended,
    Absent,
}

/// The live worker of one proxy.
struct CastCrew {
    creation: CreationId,
    worker: Active<CastShell>,
}

/// One stable proxy with everything its interpreter keeps for it.
struct CastBooth {
    creation: CreationId,
    post: CastPost,
    crew: Option<CastCrew>,
    orders: VecDeque<CastOperation>,
    reports: VecDeque<ProxyOutcome<CastWorker>>,
    hired: Vec<CastBadge>,
}

/// The settlement of one requested birth.
type CastBirth<B> = SettledItem<
    RoutedCreation<Plot, B>,
    ItemSettlement<
        RoutedCreation<Plot, B>,
        ChildCreationOutcome<B, ChildHead>,
        CreationRejection,
        Never,
    >,
>;

fn cast_built<B>(id: CreationId, kind: CreationKind, deed: Deed) -> CastBirth<B>
where
    B: Behavior<Protocol: Protocol<Addr = Plot>>,
{
    SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::Established(
        CommittedChild::new(id, kind, EstablishedActor::issued(deed)),
    )))
}

fn cast_unbuilt<B>(request: CreateChild<Plot, B>) -> CastBirth<B>
where
    B: Behavior<Protocol: Protocol<Addr = Plot>>,
{
    let route = request.id().get();
    SettledItem::Attempted(ItemSettlement::Rejected {
        item: RoutedCreation::new(request, route),
        reason: CreationRejection::EnvironmentFailed,
    })
}

/// Run one real proxy to quiescence: settle each worker birth by running the real worker, answer
/// its initialization with readiness, carry each service message and shutdown to that worker, and
/// queue every owner report.
fn cast_pump(
    booth: &mut CastBooth,
    proxy: &mut Active<CastProxy>,
    now: Instant,
    first: BehaviorActed<CastProxy>,
) -> CastCourse {
    let mut course = CastCourse::Continues;
    let mut pending = VecDeque::from([first]);
    while let Some(acted) = pending.pop_front() {
        let actions = acted.unwrap_or_else(|never| match never {});
        match actions.become_ {
            Step::Continue => {}
            Step::Stop(_) => course = CastCourse::Ends,
            Step::Goto(never) => match never {},
        }
        let sends = actions.sends;
        assert_eq!(
            sends.diagnostics.len(),
            0,
            "this interpreter gives a proxy no input it must diagnose"
        );
        booth.reports.extend(
            sends
                .owner_outcomes
                .into_requests()
                .into_iter()
                .map(|told| told.report),
        );
        for delivery in sends.worker_deliveries {
            let crew = booth
                .crew
                .take()
                .expect("a proxy delivers to the worker it has");
            let CastCrew {
                creation,
                mut worker,
            } = crew;
            let outcome = match worker.receive(CAST_CALLER, delivery.message) {
                Ok(actions) => {
                    assert!(
                        matches!(actions.become_, Step::Stop(_)),
                        "every order of this suite ends the worker"
                    );
                    Ok(Exit::Normal)
                }
                Err(CastCollapse) => Err(Crash::Failed),
            };
            let stopped: ChildStopped<Plot> = ChildStopped::new(creation, outcome, now);
            pending.push_back(proxy.on(stopped));
        }
        for request in sends.worker_shutdowns.into_requests() {
            let CastCrew {
                creation,
                mut worker,
            } = booth
                .crew
                .take()
                .expect("a proxy shuts down the worker it has");
            pending.push_back(
                proxy.on(EstablishedShutdownResolved::<CastService>::accepted(
                    request.id,
                )),
            );
            let Ok(ended) = worker.on(ShutdownRequested) else {
                panic!("a worker shell always honours its shutdown");
            };
            assert!(matches!(ended.become_, Step::Stop(_)));
            let stopped: ChildStopped<Plot> = ChildStopped::new(creation, Ok(Exit::Normal), now);
            pending.push_back(proxy.on(stopped));
        }
        for birth in actions.creates {
            let (creation, shell, kind) = birth.into_parts();
            let opened = shell
                .initialize()
                .unwrap_or_else(|_| panic!("a worker shell opens without rejection"));
            booth.hired.push(opened.behavior.base().badge);
            booth.crew = Some(CastCrew {
                creation,
                worker: opened.behavior,
            });
            let deed = Deed {
                plot: 1_000,
                issue: u64::try_from(booth.hired.len()).expect("a short history"),
            };
            pending.push_back(
                proxy.on(CreationsSettled::new(CreationSettlement::Settled(
                    [cast_built::<CastShell>(creation, kind, deed)]
                        .into_iter()
                        .collect(),
                ))),
            );
        }
        for question in sends.worker_initializations.into_requests() {
            pending.push_back(proxy.on(question.resolve(WorkerInitializationOutcome::Ready)));
        }
    }
    course
}

/// The control lane of one proxy for one operation.
struct CastTurnstile<'host> {
    seat: usize,
    booth: &'host mut CastBooth,
    now: Instant,
    verdict: CastOrderVerdict,
}

impl ProxyControlAdmission<CastWorker> for CastTurnstile<'_> {
    fn admit_proxy_control(
        &mut self,
        creation: CreationId,
        control: ProxyControl<CastWorker>,
    ) -> ItemSettlement<
        ProxyControl<CastWorker>,
        EstablishedActor<CastProxy>,
        ChildInputReason,
        Never,
    > {
        assert_eq!(
            creation, self.booth.creation,
            "a control names the proxy its operation was emitted for"
        );
        if let CastOrderVerdict::Refused(reason) = self.verdict {
            return ItemSettlement::Rejected {
                item: control,
                reason,
            };
        }
        let CastPost::Running(mut proxy) = mem::replace(&mut self.booth.post, CastPost::Absent)
        else {
            panic!("only a running proxy admits a control");
        };
        let acted = proxy.on(control);
        self.booth.post = match cast_pump(self.booth, &mut proxy, self.now, acted) {
            CastCourse::Continues => CastPost::Running(proxy),
            _ => CastPost::Ended,
        };
        ItemSettlement::Accepted(EstablishedActor::issued(cast_proxy_deed(self.seat)))
    }
}

/// The real supervisor and the state an interpreter keeps for it.
struct CastHost {
    ward: Active<CastSupervisor>,
    bill: CastBill,
    base: Instant,
    booths: Vec<CastBooth>,
    asks: VecDeque<CastAskRequest>,
    starting: Option<CastAskStarted>,
    alarms: Vec<(ScheduleAfter, CastGate)>,
    revivals: Vec<NonZeroU64>,
    ticks: u32,
}

fn cast_supervisor(bill: &CastBill) -> CastSupervisor {
    let policy = RecoveryPolicy {
        strategy: match bill.reach {
            CastReach::Alone => roster::Strategy::OneForOne,
            CastReach::Everyone => roster::Strategy::OneForAll,
            CastReach::Later => roster::Strategy::RestForOne,
        },
        limit: RestartLimit::new(bill.allowance, bill.span),
        delay: match bill.pace {
            CastPace::Prompt => RestartRelease::immediate(),
            CastPace::Steady(delay) => RestartRelease::constant(delay).expect("a positive delay"),
            CastPace::Rising { step, cap } => {
                RestartRelease::linear(step, cap).expect("a growing delay")
            }
            CastPace::Doubling { start, cap } => {
                RestartRelease::exponential(start, cap).expect("a growing delay")
            }
        },
    };
    match (bill.entry, bill.renewal) {
        (CastEntry::Eager, CastRenewal::Always) => {
            cast_eager(bill, Recovery::permanent(CastSource { issued: 0 }, policy))
        }
        (CastEntry::Eager, CastRenewal::AfterCrash) => {
            cast_eager(bill, Recovery::transient(CastSource { issued: 0 }, policy))
        }
        (CastEntry::Eager, CastRenewal::Never) => {
            panic!("an eager roster that never renews has no source to name")
        }
        (CastEntry::Deferred, CastRenewal::Always) => {
            cast_deferred(bill, Recovery::permanent(InitialSource, policy))
        }
        (CastEntry::Deferred, CastRenewal::AfterCrash) => {
            cast_deferred(bill, Recovery::transient(InitialSource, policy))
        }
        (CastEntry::Deferred, CastRenewal::Never) => cast_deferred(bill, Recovery::temporary()),
    }
}

fn cast_config<Source>(
    bill: &CastBill,
    recovery: Recovery<Source>,
) -> roster::Config<Source, Inquest> {
    roster::Config {
        startup: StartupLimit::from_non_zero(positive(bill.quota)),
        recovery,
        failure: match bill.remedy {
            CastRemedy::DropSeat => FailureReaction::RetireMember,
            CastRemedy::CloseHouse => FailureReaction::StopSupervisor,
        },
        shutdown: match bill.patience {
            CastPatience::Unbounded => ActorDrainPolicy::WaitForActorGraph,
            CastPatience::Until(deadline) => ActorDrainPolicy::RetireActorGraphAfter { deadline },
        },
        diagnostics: match bill.via {
            CastVia::Desk(docket) => DiagnosticDisposition::deliver_to(Inquest(docket)),
            CastVia::Terminal => DiagnosticDisposition::Terminate,
        },
    }
}

fn cast_eager(bill: &CastBill, recovery: Recovery<CastSource>) -> CastSupervisor {
    roster::new(
        |role: &CastRole| {
            WorkerSubmission::new(CastWorker {
                badge: CastBadge {
                    role: *role,
                    take: 0,
                },
            })
        },
        cast_roles(bill.seats),
        cast_config(bill, recovery),
    )
    .publish_lifecycle(Gazette(CAST_EDITION))
    .with_replies::<SlipReplies>()
    .build()
    .unwrap_or_else(|_| panic!("every seat has a first worker"))
}

fn cast_deferred<Recurrent>(bill: &CastBill, recovery: Recovery<Recurrent>) -> CastSupervisor
where
    Recurrent: DeferredRecovery,
{
    roster::deferred(
        CastSource { issued: 0 },
        cast_roles(bill.seats),
        cast_config(bill, recovery),
    )
    .publish_lifecycle(Gazette(CAST_EDITION))
    .with_replies::<SlipReplies>()
    .build_deferred()
}

impl CastHost {
    fn open(bill: CastBill) -> (Self, CastSeen) {
        let opened = cast_supervisor(&bill)
            .initialize()
            .unwrap_or_else(|_| panic!("a fixed supervisor opens without rejection"));
        let mut host = Self {
            ward: opened.behavior,
            bill,
            base: epoch(),
            booths: Vec::new(),
            asks: VecDeque::new(),
            starting: None,
            alarms: Vec::new(),
            revivals: Vec::new(),
            ticks: 0,
        };
        let seen = host.digest(Ok(opened.actions));
        (host, seen)
    }

    fn who(&self, creation: CreationId) -> CastWho {
        self.booths
            .iter()
            .position(|booth| booth.creation == creation)
            .map_or(CastWho::Stranger(creation), CastWho::Seat)
    }

    /// Number each recovery by the order in which it first appeared.
    fn revival(&mut self, recovery: NonZeroU64) -> u64 {
        let index = match self.revivals.iter().position(|known| *known == recovery) {
            Some(index) => index,
            None => {
                self.revivals.push(recovery);
                self.revivals.len() - 1
            }
        };
        u64::try_from(index).expect("a short history") + 1
    }

    fn notice(&mut self, gazetted: &Gazetted<FixedLifecycle<CastRole, CastWorker>>) -> CastNotice {
        assert_eq!(
            gazetted.edition, CAST_EDITION,
            "every notice goes to the configured lifecycle route"
        );
        let seats = self.bill.seats;
        match gazetted.notice.event() {
            FixedLifecycleEvent::Started { role, proxy } => CastNotice::Started {
                role: *role,
                proxy: cast_actor_deed(proxy, seats),
            },
            FixedLifecycleEvent::Restarted {
                role,
                proxy,
                recovery,
            } => CastNotice::Restarted {
                role: *role,
                proxy: cast_actor_deed(proxy, seats),
                revival: self.revival(recovery),
            },
            FixedLifecycleEvent::WorkerStoppedIneligible { role, stopped } => {
                CastNotice::StoppedIneligible {
                    role: *role,
                    stop: *stopped,
                }
            }
            FixedLifecycleEvent::WorkerStoppedAfterAdmission {
                role,
                stopped,
                recovery,
            } => CastNotice::StoppedAdmitted {
                role: *role,
                stop: *stopped,
                revival: self.revival(recovery),
            },
            FixedLifecycleEvent::Unavailable {
                role,
                sender,
                phase,
                command,
            } => CastNotice::Unavailable {
                role: *role,
                sender: *sender,
                phase,
                command: *command,
            },
            FixedLifecycleEvent::MemberRetired { role } => CastNotice::Retired { role: *role },
        }
    }

    fn stray(&self, input: CastEvent) -> CastStray {
        match input {
            FixedSupervisorEvent::Command(User { from, message }) => CastStray::Command {
                from,
                command: match message {
                    FixedCommand::Shutdown => CastCommandSeen::Shutdown,
                    FixedCommand::Status { reply_to } => CastCommandSeen::Status(reply_to.serial),
                    FixedCommand::Capability { role, reply_to } => {
                        CastCommandSeen::Capability(role, reply_to.serial)
                    }
                },
            },
            FixedSupervisorEvent::ProxyCreationsSettled(batch) => {
                CastStray::Births(cast_births(batch))
            }
            FixedSupervisorEvent::ProxyInputSettled(settled) => match settled {
                SettledItem::Attempted(ItemSettlement::Accepted(_)) => CastStray::OrderTaken,
                SettledItem::Attempted(ItemSettlement::Rejected { item, reason }) => {
                    CastStray::OrderSettled {
                        proxy: self.who(item.creation()),
                        verdict: CastOrderVerdict::Refused(reason),
                    }
                }
                SettledItem::Attempted(ItemSettlement::Corrupt { item, .. })
                | SettledItem::Unattempted(item) => CastStray::OrderSettled {
                    proxy: self.who(item.creation()),
                    verdict: CastOrderVerdict::Unsettled,
                },
                SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
                    match prerequisite {}
                }
            },
            FixedSupervisorEvent::ProxyReported(report) => CastStray::Report {
                proxy: self.who(report.child),
                tale: cast_tale(&report.report),
                at: report.at,
            },
            FixedSupervisorEvent::ProxyDiagnosed(report) => CastStray::Lapse {
                proxy: self.who(report.child),
                lapse: cast_lapse(&report.report),
                at: report.at,
            },
            FixedSupervisorEvent::ProxyStopped(stopped) => CastStray::Exit(stopped),
            FixedSupervisorEvent::WorkerPreparationStarted(_) => CastStray::AskStart,
            FixedSupervisorEvent::WorkerPreparationReturned(_) => CastStray::AskReturn,
            FixedSupervisorEvent::RestartScheduleSettled(settled) => cast_alarm_verdict(&settled),
            FixedSupervisorEvent::RestartElapsed(elapsed) => CastStray::Rang {
                id: elapsed.id,
                generation: elapsed.generation,
            },
        }
    }

    fn finding(&self, diagnostic: CastDiagnostic) -> CastFinding {
        match diagnostic {
            FixedDiagnostic::ProxyOutcomeFailed(failure) => CastFinding::OutcomeFailed {
                role: *failure.role(),
                tale: cast_tale(failure.outcome()),
            },
            FixedDiagnostic::ProxyInputRejected(failure) => CastFinding::OrderRefused {
                role: *failure.role(),
                proxy: self.who(failure.operation().creation()),
                reason: failure.reason(),
            },
            FixedDiagnostic::WorkerPreparationFailed(failure) => CastFinding::PreparationFailed {
                role: *failure.role(),
                cause: match failure.reason() {
                    WorkerPreparationFailureReason::WorkerRejected { .. } => {
                        CastPreparationCause::WorkerRejected
                    }
                    WorkerPreparationFailureReason::SourceRejected(_) => {
                        CastPreparationCause::SourceRejected
                    }
                    WorkerPreparationFailureReason::InterpreterFault(_) => {
                        CastPreparationCause::Faulted
                    }
                    WorkerPreparationFailureReason::Unattempted => {
                        CastPreparationCause::Unattempted
                    }
                    WorkerPreparationFailureReason::ProxyStopped => {
                        CastPreparationCause::ProxyStopped
                    }
                },
                prepared: failure
                    .prepared()
                    .map(|(role, submission)| {
                        assert_eq!(submission.worker().badge.role, *role);
                        *role
                    })
                    .collect(),
                remaining: failure.remaining_roles().copied().collect(),
            },
            FixedDiagnostic::RecoveryDenied(denied) => CastFinding::Denied {
                role: *denied.role(),
                stop: *denied.stopped(),
                reason: *denied.reason(),
            },
            FixedDiagnostic::RestartScheduleFailed(failure) => CastFinding::AlarmFailed {
                role: *failure.role(),
                after: failure.request().after,
                reason: failure.reason(),
            },
            // A diagnostic added for a law that has none today is counted, not misread.
            diagnostic => match diagnostic {
                FixedDiagnostic::WorkerUnavailable(unserved) => CastFinding::Unserved {
                    role: *unserved.role(),
                    sender: *unserved.sender(),
                    phase: unserved.phase(),
                    command: *unserved.command(),
                },
                FixedDiagnostic::UnexpectedInput { input } => CastFinding::Stray(self.stray(input)),
                _ => CastFinding::Unlisted,
            },
        }
    }

    /// Reduce one transition to every lane it produced, keeping what the interpreter now owes.
    fn digest(&mut self, acted: BehaviorActed<CastSupervisor>) -> CastSeen {
        let seats = self.bill.seats;
        let mut seen = CastSeen::quiet();
        let actions = match acted {
            Ok(actions) => actions,
            Err(error) => {
                seen.course = CastCourse::Failed(match error {
                    FixedSupervisorError::ProxyCreationRejected { proxies } => {
                        CastFailure::BirthsRefused(cast_births(proxies))
                    }
                    _ => CastFailure::Other,
                });
                return seen;
            }
        };
        seen.course = match actions.become_ {
            Step::Continue => CastCourse::Continues,
            Step::Stop(_) => CastCourse::Ends,
            Step::Goto(never) => match never {},
        };
        for birth in actions.creates {
            assert_eq!(birth.kind(), CreationKind::Birth);
            seen.born += 1;
            self.booths.push(CastBooth {
                creation: birth.id(),
                post: CastPost::Asked(Box::new(birth)),
                crew: None,
                orders: VecDeque::new(),
                reports: VecDeque::new(),
                hired: Vec::new(),
            });
        }
        let sends = actions.sends;
        seen.watched = sends.proxy_observations.len();
        for mut request in sends.worker_preparations.into_items() {
            let peers = cast_peers(request.context(), seats);
            let (_, role) = request.source_and_role();
            seen.asks.push(CastAsk {
                first: *role,
                peers,
            });
            self.asks.push_back(request);
        }
        for operation in sends.proxy_operations.into_items() {
            let CastWho::Seat(seat) = self.who(operation.creation()) else {
                panic!("an operation names a proxy of this roster");
            };
            self.booths[seat].orders.push_back(operation);
            seen.orders.push(seat);
        }
        for schedule in sends.restart_schedules.into_items() {
            seen.alarms.push(schedule.after);
            self.alarms.push((schedule, CastGate::Unanswered));
        }
        for gazetted in sends.lifecycle.into_requests() {
            let notice = self.notice(&gazetted);
            seen.press.push(notice);
        }
        for answered in sends.status_replies.into_requests() {
            seen.tallies
                .push((answered.serial, cast_phases(&answered.outcome, seats)));
        }
        for answered in sends.capability_replies.into_requests() {
            seen.grants
                .push((answered.serial, cast_answer(&answered.outcome, seats)));
        }
        for action in sends.diagnostics.into_requests() {
            let (via, diagnostic) = match action {
                DiagnosticAction::Deliver { route, diagnostic } => {
                    (CastVia::Desk(route.0), diagnostic)
                }
                DiagnosticAction::Terminal { diagnostic } => (CastVia::Terminal, diagnostic),
            };
            let finding = self.finding(diagnostic);
            seen.filed.push(CastFiled { via, finding });
        }
        seen
    }

    fn command(&mut self, command: CastCommand) -> CastSeen {
        let acted = self.ward.receive(CAST_CALLER, command);
        self.digest(acted)
    }

    fn give(&mut self, event: CastEvent) -> CastSeen {
        let acted = self.ward.transition(event);
        self.digest(acted)
    }

    /// Settle every proxy birth, in an order and with a fate the caller chooses per position.
    fn house_as(&mut self, order: &[usize], fate: impl Fn(usize) -> CastHousing) -> CastSeen {
        let settled = order
            .iter()
            .map(|seat| {
                let booth = &mut self.booths[*seat];
                let CastPost::Asked(request) = mem::replace(&mut booth.post, CastPost::Absent)
                else {
                    panic!("the proxy of seat {seat} was settled before");
                };
                match fate(*seat) {
                    CastHousing::Built => {
                        let (creation, definition, kind) = request.into_parts();
                        let opened = definition
                            .initialize()
                            .unwrap_or_else(|never| match never {});
                        booth.post = CastPost::Running(Box::new(opened.behavior));
                        cast_built::<CastProxy>(creation, kind, cast_proxy_deed(*seat))
                    }
                    CastHousing::Refused => cast_unbuilt(*request),
                    CastHousing::Lost => panic!("this host loses no proxy"),
                }
            })
            .collect();
        self.give(FixedSupervisorEvent::ProxyCreationsSettled(
            CreationsSettled::new(CreationSettlement::Settled(settled)),
        ))
    }

    fn house(&mut self) -> CastSeen {
        let order: Vec<usize> = (0..self.bill.seats).collect();
        self.house_as(&order, |_| CastHousing::Built)
    }

    fn take_ask(&mut self) -> CastSeen {
        let request = self.asks.pop_front().expect("a requested preparation");
        let (receipt, starting) = request.start();
        self.starting = Some(starting);
        self.give(FixedSupervisorEvent::WorkerPreparationStarted(
            SettledItem::Attempted(ItemSettlement::Accepted(receipt)),
        ))
    }

    /// Prepare a worker for each role the outstanding request names, in its own order.
    fn prepared(&mut self) -> (Vec<CastRole>, CastAskReturn) {
        let mut starting = self.starting.take().expect("a started preparation");
        let (source, role) = starting.source_and_role();
        let mut asked = vec![*role];
        let worker = source.prepare(*role);
        let mut progress = starting.accept(WorkerSubmission::new(worker));
        loop {
            match progress {
                ControlFlow::Break(returned) => return (asked, returned),
                ControlFlow::Continue(mut pending) => {
                    let (source, role) = pending.source_and_role();
                    asked.push(*role);
                    let worker = source.prepare(*role);
                    progress = pending.accept(WorkerSubmission::new(worker));
                }
            }
        }
    }

    fn answer_ask(&mut self) -> (Vec<CastRole>, CastSeen) {
        let (asked, returned) = self.prepared();
        let seen = self.give(FixedSupervisorEvent::WorkerPreparationReturned(returned));
        (asked, seen)
    }

    fn settle_order(&mut self, seat: usize, verdict: CastOrderVerdict) -> CastSeen {
        let settled = self.judge_order(seat, verdict);
        self.give(settled)
    }

    /// Hand the seat's next operation to its proxy and keep the receipt back.
    fn judge_order(&mut self, seat: usize, verdict: CastOrderVerdict) -> CastEvent {
        let now = self.base + CAST_TICK * self.ticks;
        let booth = &mut self.booths[seat];
        let operation = booth.orders.pop_front().expect("an unsettled operation");
        let mut turnstile = CastTurnstile {
            seat,
            booth,
            now,
            verdict,
        };
        let mut progress = Some(InterpretationProgress::Original(operation));
        ProxyOperation::settle(&mut progress, &mut turnstile);
        let Some(InterpretationProgress::Completed(settlement)) = progress else {
            panic!("the control lane settles the operation it was given");
        };
        FixedSupervisorEvent::ProxyInputSettled(SettledItem::Attempted(
            settlement.into_settlement(),
        ))
    }

    fn take_order(&mut self, seat: usize) -> CastSeen {
        self.settle_order(seat, CastOrderVerdict::Taken)
    }

    /// Tell the live worker of one seat, through its stable proxy, to end at one tick.
    fn end_worker(&mut self, seat: usize, order: CastOrder, tick: u32) {
        self.ticks = self.ticks.max(tick);
        let now = self.base + CAST_TICK * tick;
        let booth = &mut self.booths[seat];
        let CastPost::Running(mut proxy) = mem::replace(&mut booth.post, CastPost::Absent) else {
            panic!("only a running proxy takes a service message");
        };
        let acted = proxy.receive(CAST_CALLER, order);
        let course = cast_pump(booth, &mut proxy, now, acted);
        assert_eq!(course, CastCourse::Continues, "a proxy outlives its worker");
        booth.post = CastPost::Running(proxy);
    }

    fn next_report(&self, seat: usize) -> Option<CastTale> {
        self.booths[seat].reports.front().map(cast_tale)
    }

    fn report(&mut self, seat: usize) -> CastSeen {
        let booth = &mut self.booths[seat];
        let outcome = booth.reports.pop_front().expect("a queued report");
        let at = match &outcome {
            ProxyOutcome::WorkerStopped { stopped, .. } => stopped.at,
            _ => self.base,
        };
        let report = ChildReport::new(booth.creation, outcome, at);
        self.give(FixedSupervisorEvent::ProxyReported(report))
    }

    /// A child that is not the worker whose stop the seat's proxy reports next.
    fn other_child(&self, seat: usize) -> Option<CreationId> {
        let Some(CastTale::WorkerStopped { worker, .. }) = self.next_report(seat) else {
            return None;
        };
        self.booths
            .iter()
            .map(|booth| booth.creation)
            .find(|creation| *creation != worker)
    }

    /// Report the seat's own worker with a stop that names `other`. The real report stays queued.
    fn misname(
        &mut self,
        seat: usize,
        other: CreationId,
    ) -> (CreationId, ChildStopped<Plot>, CastSeen) {
        let booth = &self.booths[seat];
        let Some(ProxyOutcome::WorkerStopped { worker, stopped }) = booth.reports.front() else {
            panic!("seat {seat} reports no stop");
        };
        let misnamed: ChildStopped<Plot> = ChildStopped::new(other, stopped.outcome, stopped.at);
        let named = worker.creation();
        let report = ChildReport::new(
            booth.creation,
            ProxyOutcome::WorkerStopped {
                worker: worker.clone(),
                stopped: misnamed,
            },
            misnamed.at,
        );
        let seen = self.give(FixedSupervisorEvent::ProxyReported(report));
        (named, misnamed, seen)
    }

    fn set_alarm(&mut self, alarm: usize) -> CastSeen {
        let (schedule, gate) = &mut self.alarms[alarm];
        *gate = CastGate::Armed;
        let scheduled = TimerScheduled {
            id: schedule.id,
            generation: schedule.generation,
        };
        self.give(FixedSupervisorEvent::RestartScheduleSettled(
            SettledItem::Attempted(ItemSettlement::Accepted(scheduled)),
        ))
    }

    fn refuse_alarm(&mut self, alarm: usize) -> CastSeen {
        let (schedule, gate) = &mut self.alarms[alarm];
        *gate = CastGate::Open;
        let item = *schedule;
        self.give(FixedSupervisorEvent::RestartScheduleSettled(
            SettledItem::Attempted(ItemSettlement::Rejected {
                item,
                reason: ScheduleAfterRejection::DeadlineOverflow,
            }),
        ))
    }

    fn ring(&mut self, alarm: usize) -> CastSeen {
        let (schedule, gate) = &mut self.alarms[alarm];
        *gate = CastGate::Open;
        let elapsed = TimerElapsed::new(schedule.id, schedule.generation);
        self.give(FixedSupervisorEvent::RestartElapsed(elapsed))
    }

    fn depart(&mut self, seat: usize) -> CastSeen {
        let booth = &mut self.booths[seat];
        assert!(
            matches!(booth.post, CastPost::Ended),
            "only a proxy that selected its own stop departs"
        );
        booth.post = CastPost::Absent;
        let stopped: ChildStopped<Plot> =
            ChildStopped::new(booth.creation, Ok(Exit::Normal), self.base);
        self.give(FixedSupervisorEvent::ProxyStopped(stopped))
    }

    fn census(&mut self) -> Vec<CastPhase> {
        let seen = self.command(FixedCommand::status(Slip::numbered(1)));
        let (serial, census) = sole(seen.tallies);
        assert_eq!(serial, 1, "the submitted slip is the one that is spent");
        census
    }

    /// Answer all that an open supervisor asked for until nothing is owed in either direction.
    fn settle_all(&mut self) {
        loop {
            let order = self
                .booths
                .iter()
                .position(|booth| !booth.orders.is_empty());
            let report = self
                .booths
                .iter()
                .position(|booth| !booth.reports.is_empty());
            if self.starting.is_some() {
                drop(self.answer_ask());
            } else if !self.asks.is_empty() {
                drop(self.take_ask());
            } else if let Some(seat) = order {
                drop(self.take_order(seat));
            } else if let Some(seat) = report {
                drop(self.report(seat));
            } else {
                return;
            }
        }
    }

    /// Answer everything that is owed to a closing supervisor until it stops.
    fn wind_down(&mut self, first: CastSeen) -> Vec<CastSeen> {
        let mut history = vec![first];
        while history.last().map(|seen| &seen.course) == Some(&CastCourse::Continues) {
            let seats = 0..self.booths.len();
            let seen = if self.starting.is_some() {
                self.answer_ask().1
            } else if !self.asks.is_empty() {
                self.take_ask()
            } else if let Some(alarm) = self
                .alarms
                .iter()
                .position(|(_, gate)| *gate == CastGate::Unanswered)
            {
                self.set_alarm(alarm)
            } else if let Some(seat) = seats
                .clone()
                .find(|seat| !self.booths[*seat].orders.is_empty())
            {
                self.take_order(seat)
            } else if let Some(seat) = seats
                .clone()
                .find(|seat| !self.booths[*seat].reports.is_empty())
            {
                self.report(seat)
            } else if let Some(seat) = seats
                .clone()
                .find(|seat| matches!(self.booths[*seat].post, CastPost::Ended))
            {
                self.depart(seat)
            } else {
                panic!("a closing supervisor waits for nothing: {history:#?}")
            };
            history.push(seen);
        }
        history
    }
}

// ---------------------------------------------------------------------------------------------
// Fixed supervisor: the real roster beside its model
// ---------------------------------------------------------------------------------------------

/// One answer an interpreter, or one ending a caller, may give now.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CastAct {
    House,
    HouseWithout(u8),
    Misname(usize),
    TakeAsk,
    AnswerAsk,
    TakeOrder(usize),
    Report(usize),
    End(usize, CastOrder, u32),
    SetAlarm(usize),
    RefuseAlarm(usize),
    Ring(usize),
    Depart(usize),
}

struct CastBench {
    host: CastHost,
    model: CastModel,
    trace: Vec<CastAct>,
}

impl CastBench {
    fn open(bill: CastBill) -> Self {
        let (host, seen) = CastHost::open(bill);
        let mut model = CastModel::new(bill);
        assert_eq!(seen, model.expect(CastCue::Raised), "opening {bill:?}");
        Self {
            host,
            model,
            trace: Vec::new(),
        }
    }

    /// Open a roster and bring every first worker up.
    fn serving(bill: CastBill) -> Self {
        let mut bench = Self::open(bill);
        drop(bench.play(CastAct::House));
        bench.rest();
        assert_eq!(
            bench.model.census(),
            (0..bill.seats)
                .map(|seat| CastPhase::Ready(cast_proxy_deed(seat)))
                .collect::<Vec<_>>()
        );
        bench
    }

    fn play(&mut self, act: CastAct) -> CastSeen {
        self.trace.push(act);
        let (observed, cue) = match act {
            CastAct::House => (self.host.house(), CastCue::Housed),
            CastAct::HouseWithout(lost) => {
                let order: Vec<usize> = (0..self.model.bill.seats).collect();
                let seen = self.host.house_as(&order, |seat| cast_housing(lost, seat));
                (seen, CastCue::HousedWithout(lost))
            }
            CastAct::Misname(seat) => {
                let other = self.host.other_child(seat).expect("a second child");
                let (worker, stop, seen) = self.host.misname(seat, other);
                (seen, CastCue::Misnamed { seat, worker, stop })
            }
            CastAct::TakeAsk => (self.host.take_ask(), CastCue::AskTaken),
            CastAct::AnswerAsk => {
                let expected = self.model.summoned();
                let (asked, seen) = self.host.answer_ask();
                assert_eq!(asked, expected, "roles asked for after {:?}", self.trace);
                (seen, CastCue::AskAnswered)
            }
            CastAct::TakeOrder(seat) => {
                let before = self.host.booths[seat].hired.len();
                let seen = self.host.take_order(seat);
                for hired in &self.host.booths[seat].hired[before..] {
                    assert_eq!(
                        hired.role,
                        cast_role(seat),
                        "a proxy receives the worker prepared for its own role"
                    );
                }
                (seen, CastCue::OrderTaken(seat))
            }
            CastAct::Report(seat) => {
                let cue = match self.host.next_report(seat).expect("a queued report") {
                    CastTale::Initial(CastInitial::Resolved(CastStart::Ready { .. })) => {
                        CastCue::Opened(seat)
                    }
                    CastTale::Replacement(CastReplacement::Resolved {
                        start: CastStart::Ready { .. },
                        ..
                    }) => CastCue::Revived(seat),
                    CastTale::WorkerStopped { stop, .. } => CastCue::Stopped(seat, stop),
                    other => panic!("this interpreter never makes a proxy report {other:?}"),
                };
                (self.host.report(seat), cue)
            }
            CastAct::End(seat, order, tick) => {
                self.host.end_worker(seat, order, tick);
                return CastSeen::quiet();
            }
            CastAct::SetAlarm(alarm) => (self.host.set_alarm(alarm), CastCue::AlarmSet(alarm)),
            CastAct::RefuseAlarm(alarm) => (
                self.host.refuse_alarm(alarm),
                CastCue::AlarmRefused(alarm, ScheduleAfterRejection::DeadlineOverflow),
            ),
            CastAct::Ring(alarm) => (self.host.ring(alarm), CastCue::Rang(alarm)),
            CastAct::Depart(seat) => (self.host.depart(seat), CastCue::Departed(seat)),
        };
        let expected = self.model.expect(cue);
        let compared = match act {
            // What this turn must report has its own scripted laws.
            CastAct::HouseWithout(_) => CastSeen {
                press: Vec::new(),
                filed: Vec::new(),
                ..observed.clone()
            },
            _ => observed.clone(),
        };
        assert_eq!(compared, expected, "lanes after {:?}", self.trace);
        if self.model.house == CastHouse::Open {
            self.compare_queries();
        }
        observed
    }

    fn compare_queries(&mut self) {
        assert_eq!(
            self.host.census(),
            self.model.census(),
            "status after {:?}",
            self.trace
        );
        for role in (0..self.model.bill.seats)
            .map(cast_role)
            .chain([CAST_STRANGER])
        {
            let serial = 2 + u64::from(role.0);
            let observed = self
                .host
                .command(FixedCommand::capability(role, Slip::numbered(serial)));
            let expected = CastSeen {
                grants: vec![(serial, self.model.answer(role))],
                ..CastSeen::quiet()
            };
            assert_eq!(observed, expected, "capability after {:?}", self.trace);
        }
    }

    /// All that an interpreter still owes this supervisor, in no particular order of merit.
    fn owed(&self) -> Vec<CastAct> {
        let mut acts = Vec::new();
        match (&self.host.starting, self.host.asks.len()) {
            (Some(_), _) => acts.push(CastAct::AnswerAsk),
            (None, 1..) => acts.push(CastAct::TakeAsk),
            (None, 0) => {}
        }
        for (seat, booth) in self.host.booths.iter().enumerate() {
            let standing = self.model.seats[seat].standing;
            if !booth.orders.is_empty() {
                acts.push(CastAct::TakeOrder(seat));
            }
            match (self.host.next_report(seat), standing) {
                (None, _) | (_, CastStanding::Leaving(_) | CastStanding::Gone) => {}
                (Some(CastTale::WorkerStopped { .. }), _) => {
                    if self.model.covers_stop(seat) == CastCover::Covered {
                        acts.push(CastAct::Report(seat));
                    }
                }
                (Some(_), _) => acts.push(CastAct::Report(seat)),
            }
            if let (CastPost::Ended, CastStanding::Leaving(CastReceipt::Given)) =
                (&booth.post, standing)
            {
                acts.push(CastAct::Depart(seat));
            }
        }
        for alarm in 0..self.model.alarms.len() {
            match self.model.alarm_gate(alarm) {
                CastGate::Unanswered => acts.push(CastAct::SetAlarm(alarm)),
                CastGate::Armed => acts.push(CastAct::Ring(alarm)),
                CastGate::Open => {}
            }
        }
        acts
    }

    /// What may happen although nobody waits for it: endings, refused alarms and misnamed stops.
    fn whims(&self, tick: u32) -> Vec<CastAct> {
        let endings = self
            .host
            .booths
            .iter()
            .enumerate()
            .filter(|(seat, booth)| {
                booth.crew.is_some()
                    && !matches!(
                        self.model.seats[*seat].standing,
                        CastStanding::Leaving(_) | CastStanding::Gone
                    )
            })
            .flat_map(|(seat, _)| {
                [CastOrder::Retire, CastOrder::Collapse]
                    .map(|order| CastAct::End(seat, order, tick))
            });
        let refusals = (0..self.model.alarms.len())
            .filter(|alarm| {
                self.model.alarm_gate(*alarm) == CastGate::Unanswered
                    && self.model.lead_waits(*alarm) == CastCover::Covered
            })
            .map(CastAct::RefuseAlarm);
        let misnamed = (0..self.model.bill.seats)
            .filter(|seat| {
                self.host.other_child(*seat).is_some()
                    && !matches!(
                        self.model.seats[*seat].standing,
                        CastStanding::Leaving(_) | CastStanding::Gone
                    )
            })
            .map(CastAct::Misname);
        endings.chain(refusals).chain(misnamed).collect()
    }

    /// Answer everything owed, oldest kind first, until the open house owes and is owed nothing.
    fn rest(&mut self) {
        while self.model.house == CastHouse::Open {
            let Some(act) = self.owed().first().copied() else {
                break;
            };
            drop(self.play(act));
        }
    }

    /// End one worker and deliver its proxy's report.
    fn fall(&mut self, seat: usize, order: CastOrder, tick: u32) -> CastSeen {
        drop(self.play(CastAct::End(seat, order, tick)));
        self.play(CastAct::Report(seat))
    }

    /// Close an open house and require that it stops once everything owed has been answered.
    fn close(mut self) {
        if self.model.house == CastHouse::Open {
            let closing = self.host.command(FixedCommand::shutdown());
            drop(self.host.wind_down(closing));
        }
    }
}

const CAST_REACHES: [CastReach; 3] = [CastReach::Alone, CastReach::Everyone, CastReach::Later];

/// Every order of the numbers below `count`.
fn cast_orders(count: usize) -> Vec<Vec<usize>> {
    let mut orders = vec![Vec::new()];
    for next in 0..count {
        orders = orders
            .into_iter()
            .flat_map(|order: Vec<usize>| {
                (0..=order.len()).map(move |place| {
                    let mut longer = order.clone();
                    longer.insert(place, next);
                    longer
                })
            })
            .collect();
    }
    orders
}

// ---------------------------------------------------------------------------------------------
// Fixed supervisor: startup
// ---------------------------------------------------------------------------------------------

/// "After every transition that releases startup capacity, the supervisor scans waiting roles in
/// declaration order. It reserves at most the remaining positive capacity and emits each eligible
/// initial or replacement input in that same order."
#[test]
fn fixed_first_starts_follow_declaration_order_within_the_limit() {
    for entry in [CastEntry::Eager, CastEntry::Deferred] {
        for seats in 1..=4 {
            for quota in 1..=seats + 1 {
                let mut bench = CastBench::open(CastBill {
                    entry,
                    quota,
                    ..cast_bill(seats)
                });
                let mut issued = bench.play(CastAct::House).orders;
                if entry == CastEntry::Deferred {
                    assert_eq!(
                        issued,
                        [],
                        "no first worker exists before the source returns"
                    );
                    drop(bench.play(CastAct::TakeAsk));
                    issued = bench.play(CastAct::AnswerAsk).orders;
                }
                assert_eq!(issued, (0..quota.min(seats)).collect::<Vec<_>>());
                while let Some(seat) = issued.pop() {
                    drop(bench.play(CastAct::TakeOrder(seat)));
                    issued.extend(bench.play(CastAct::Report(seat)).orders);
                }
                assert_eq!(
                    bench.model.census(),
                    (0..seats)
                        .map(|seat| CastPhase::Ready(cast_proxy_deed(seat)))
                        .collect::<Vec<_>>()
                );
                bench.close();
            }
        }
    }
}

/// Replacements that wait for one slot start in declaration order, however their workers fell.
#[test]
fn fixed_waiting_replacements_start_in_declaration_order() {
    for order in cast_orders(4) {
        let mut bench = CastBench::serving(CastBill {
            quota: 1,
            ..cast_bill(4)
        });
        let mut started = Vec::new();
        for (tick, seat) in (1..).zip(&order) {
            drop(bench.fall(*seat, CastOrder::Collapse, tick));
            drop(bench.play(CastAct::TakeAsk));
            started.extend(bench.play(CastAct::AnswerAsk).orders);
        }
        assert_eq!(started, [order[0]], "one slot admits the first renewal");
        while let Some(seat) = started.last().copied() {
            drop(bench.play(CastAct::TakeOrder(seat)));
            let next = bench.play(CastAct::Report(seat)).orders;
            if next.is_empty() {
                break;
            }
            started.extend(next);
        }
        let mut later: Vec<usize> = order[1..].to_vec();
        later.sort_unstable();
        assert_eq!(started[1..], later, "the rest follow declaration order");
        bench.close();
    }
}

/// A batch whose proxies arrive out of declaration order is returned whole and changes nothing:
/// the exact batch is still accepted afterwards.
#[test]
fn fixed_a_reordered_birth_batch_is_returned_whole() {
    for entry in [CastEntry::Eager, CastEntry::Deferred] {
        for order in cast_orders(3) {
            let bill = CastBill {
                entry,
                ..cast_bill(3)
            };
            let (mut host, _) = CastHost::open(bill);
            let seen = host.house_as(&order, |_| CastHousing::Built);
            let reordered: Vec<(CreationId, CastHousing)> = order
                .iter()
                .map(|seat| (host.booths[*seat].creation, CastHousing::Built))
                .collect();
            if order.is_sorted() {
                assert_eq!(seen.filed, []);
                assert_eq!(
                    seen.orders.len() + seen.asks.len(),
                    [3, 1][usize::from(entry == CastEntry::Deferred)]
                );
                continue;
            }
            assert_eq!(
                seen,
                CastSeen {
                    filed: vec![CastFiled {
                        via: bill.via,
                        finding: CastFinding::Stray(CastStray::Births(reordered)),
                    }],
                    ..CastSeen::quiet()
                }
            );
            assert_eq!(host.census(), [CastPhase::CreatingProxy; 3]);
        }
    }
}

/// An eager roster goes on with the proxies it has; a deferred roster, whose source must be told
/// every peer, returns the whole batch as its typed failure.
#[test]
fn fixed_a_partial_birth_batch_serves_only_an_eager_roster() {
    for lost in 0..3 {
        let fate = |seat: usize| {
            if seat == lost {
                CastHousing::Refused
            } else {
                CastHousing::Built
            }
        };
        let (mut eager, _) = CastHost::open(cast_bill(3));
        let seen = eager.house_as(&[0, 1, 2], fate);
        assert_eq!(seen.course, CastCourse::Continues);
        assert!(
            seen.orders.iter().all(|seat| *seat != lost),
            "no operation names a proxy that does not exist"
        );
        let (mut deferred, _) = CastHost::open(CastBill {
            entry: CastEntry::Deferred,
            ..cast_bill(3)
        });
        let refused = deferred.house_as(&[0, 1, 2], fate);
        let batch = (0..3)
            .map(|seat| (deferred.booths[seat].creation, fate(seat)))
            .collect();
        assert_eq!(
            refused,
            CastSeen {
                course: CastCourse::Failed(CastFailure::BirthsRefused(batch)),
                ..CastSeen::quiet()
            }
        );
        assert_eq!(deferred.census(), [CastPhase::CreatingProxy; 3]);
    }
}

/// `docs/actor-laws/fixed-supervisor.md`: a rejected proxy birth "retains the complete initial
/// input and applies the configured topology-failure reaction. `RetireMember` enters `Retired`
/// because no proxy exists."
///
/// The roles declared after the refused one still start: nothing about them failed.
#[test]
fn fixed_a_refused_eager_birth_retires_its_role_and_starts_the_others() {
    for lost in 0..3 {
        let (mut host, _) = CastHost::open(cast_bill(3));
        let seen = host.house_as(&[0, 1, 2], |seat| {
            if seat == lost {
                CastHousing::Refused
            } else {
                CastHousing::Built
            }
        });
        let others: Vec<usize> = (0..3).filter(|seat| *seat != lost).collect();
        assert_eq!(seen.orders, others, "every live proxy receives its worker");
        assert_eq!(
            host.census()[lost],
            CastPhase::Retired,
            "a role without a proxy leaves the live topology"
        );
    }
}

/// A crash whose peer is still being replaced waits for that peer and then renews both.
#[test]
fn fixed_a_crash_waits_for_the_replacement_of_its_peer() {
    let mut bench = CastBench::serving(CastBill {
        reach: CastReach::Everyone,
        ..cast_bill(2)
    });
    drop(bench.fall(0, CastOrder::Collapse, 1));
    for act in [
        CastAct::TakeAsk,
        CastAct::AnswerAsk,
        CastAct::TakeOrder(1),
        CastAct::Report(1),
        CastAct::Report(1),
    ] {
        drop(bench.play(act));
    }
    let waiting = bench.fall(1, CastOrder::Collapse, 2);
    assert_eq!(waiting, CastSeen::quiet());
    drop(bench.play(CastAct::TakeOrder(0)));
    let landed = bench.play(CastAct::Report(0));
    assert_eq!(sole(landed.asks).first, cast_role(0));
    bench.rest();
    let hired: Vec<usize> = bench
        .host
        .booths
        .iter()
        .map(|booth| booth.hired.len())
        .collect();
    assert_eq!(hired, [3, 3]);
    bench.close();
}

/// `docs/actor-laws/fixed-supervisor.md`: a worker stop "first produces the semantic `Empty`
/// subject", and when its recovery cannot be admitted "the configured failure reaction applies to
/// that exact now-empty role".
///
/// A stop that returned to the host never returns to the supervisor. A later coordinated renewal
/// that still waits for it never ends, and every recovery after it waits as well.
#[test]
fn fixed_a_returned_stop_never_leaves_a_later_renewal_waiting() {
    let mut bench = CastBench::serving(CastBill {
        reach: CastReach::Everyone,
        ..cast_bill(2)
    });
    drop(bench.fall(0, CastOrder::Collapse, 1));
    drop(bench.play(CastAct::TakeAsk));
    let renewed = bench.play(CastAct::AnswerAsk);
    assert_eq!(renewed.orders, [0, 1]);
    // Role 1 has its successor while role 0 is still being replaced.
    for act in [
        CastAct::TakeOrder(1),
        CastAct::Report(1),
        CastAct::Report(1),
        CastAct::End(1, CastOrder::Retire, 2),
    ] {
        drop(bench.play(act));
    }
    let mut host = bench.host;
    let returned = host.report(1);
    assert_eq!(returned.filed.len(), 1, "the stop returns whole");
    drop(host.take_order(0));
    drop(host.report(0));
    host.end_worker(0, CastOrder::Collapse, 3);
    host.settle_all();
    let census = host.census();
    assert!(
        census.iter().all(|phase| *phase != CastPhase::Recovering),
        "nothing is owed to this roster, yet it still waits: {census:?}"
    );
}

/// The roles that are left after a refused birth serve, answer, recover and close as a roster
/// whose lost role retired: "Coordinated recovery never shrinks its selection", so a renewal that
/// needs the lost role is refused and its worker's role is left empty.
#[test]
fn fixed_the_roles_left_by_a_refused_birth_recover_answer_and_close() {
    for reach in CAST_REACHES {
        for quota in 1..=3 {
            for lost in 0..3 {
                for fallen in (0..3).filter(|seat| *seat != lost) {
                    for order in [CastOrder::Retire, CastOrder::Collapse] {
                        let mut bench = CastBench::open(CastBill {
                            reach,
                            quota,
                            ..cast_bill(3)
                        });
                        drop(bench.play(CastAct::HouseWithout(1 << lost)));
                        bench.rest();
                        drop(bench.fall(fallen, order, 1));
                        bench.rest();
                        let recovers = match reach {
                            CastReach::Alone => CastClaim::Renewed,
                            CastReach::Later if lost < fallen => CastClaim::Renewed,
                            CastReach::Later | CastReach::Everyone => CastClaim::Released,
                        };
                        let expected: Vec<CastPhase> = (0..3)
                            .map(|seat| match (seat, recovers) {
                                (seat, _) if seat == lost => CastPhase::Retired,
                                (seat, CastClaim::Released) if seat == fallen => CastPhase::Empty,
                                (seat, _) => CastPhase::Ready(cast_proxy_deed(seat)),
                            })
                            .collect();
                        assert_eq!(bench.host.census(), expected);
                        let mut host = bench.host;
                        let closing = host.command(FixedCommand::shutdown());
                        let told: Vec<usize> = (0..3).filter(|seat| *seat != lost).collect();
                        assert_eq!(closing.orders, told, "every live proxy is asked to stop");
                        assert_eq!(
                            host.census()[lost],
                            CastPhase::Retired,
                            "a role without a proxy has nothing left to drain"
                        );
                        let ended = host.wind_down(closing);
                        assert!(ended.iter().all(|seen| seen.filed.is_empty()));
                    }
                }
            }
        }
    }
}

/// A roster that lost every proxy has nobody to wait for when it is closed.
#[test]
fn fixed_a_roster_without_any_proxy_closes_at_once() {
    for seats in 1..=3 {
        let mut bench = CastBench::open(cast_bill(seats));
        drop(bench.play(CastAct::HouseWithout(u8::MAX)));
        assert_eq!(bench.host.census(), vec![CastPhase::Retired; seats]);
        let closing = bench.host.command(FixedCommand::shutdown());
        assert_eq!(
            closing,
            CastSeen {
                course: CastCourse::Ends,
                ..CastSeen::quiet()
            }
        );
    }
}

/// "Every topology failure first constructs one exact diagnostic", and "proxy creation
/// rejection" is listed as one. "`MemberRetired` reports the durable topology change."
/// (`docs/actor-laws/fixed-supervisor.md`, "Failure reaction" and "Lifecycle and diagnostic
/// values")
#[test]
fn fixed_a_refused_eager_birth_is_reported_once() {
    for lost in 0..3 {
        let bill = cast_bill(3);
        let (mut host, _) = CastHost::open(bill);
        let seen = host.house_as(&[0, 1, 2], |seat| cast_housing(1 << lost, seat));
        assert_eq!(
            seen.filed.iter().map(|filed| filed.via).collect::<Vec<_>>(),
            [bill.via],
            "the refusal of role {lost} reaches the configured diagnostic route"
        );
        assert_eq!(
            seen.press,
            [CastNotice::Retired {
                role: cast_role(lost),
            }]
        );
    }
}

/// A rejected proxy birth "applies the configured topology-failure reaction. [...]
/// `StopSupervisor` starts global drain." (`docs/actor-laws/fixed-supervisor.md`)
#[test]
fn fixed_a_refused_eager_birth_closes_a_house_that_stops_on_failure() {
    for lost in 0..3 {
        let (mut host, _) = CastHost::open(CastBill {
            remedy: CastRemedy::CloseHouse,
            ..cast_bill(3)
        });
        let seen = host.house_as(&[0, 1, 2], |seat| cast_housing(1 << lost, seat));
        let census = host.census();
        for other in (0..3).filter(|seat| *seat != lost) {
            assert_eq!(
                census[other],
                CastPhase::Stopping,
                "role {lost} has no proxy and the whole roster must stop: {census:?}"
            );
        }
        let ended = host.wind_down(seen);
        assert_eq!(
            ended.last().map(|seen| &seen.course),
            Some(&CastCourse::Ends)
        );
    }
}

/// "If diagnostic disposition is `Terminate`, it dominates `RetireMember`: the diagnostic action
/// selects terminal settlement." (`docs/actor-laws/fixed-supervisor.md`)
#[test]
fn fixed_a_refused_eager_birth_ends_a_supervisor_that_terminates_on_failure() {
    for remedy in [CastRemedy::DropSeat, CastRemedy::CloseHouse] {
        for lost in 0..3 {
            let (mut host, _) = CastHost::open(CastBill {
                remedy,
                via: CastVia::Terminal,
                ..cast_bill(3)
            });
            let seen = host.house_as(&[0, 1, 2], |seat| cast_housing(1 << lost, seat));
            assert_eq!(
                (seen.course, seen.filed.len()),
                (CastCourse::Ends, 1),
                "role {lost} under {remedy:?}"
            );
        }
    }
}

/// "All runtime-input cells require exact expected source, kind, operation, and correlation for
/// admission. Every mismatch is `F-`": the state is kept and the complete input is returned.
/// (`docs/actor-laws/fixed-supervisor.md`)
///
/// A stop that names the seat's own worker but another child empties nobody, whether the seat
/// serves, waits for its replacement to be prepared, is being replaced, or drains. The exact
/// stop is still accepted afterwards.
#[test]
fn fixed_a_stop_that_names_another_child_empties_nobody() {
    for reach in CAST_REACHES {
        for order in [CastOrder::Retire, CastOrder::Collapse] {
            let bill = CastBill {
                reach,
                ..cast_bill(3)
            };
            let served = CastPhase::Ready(cast_proxy_deed(1));

            // The seat serves, and a peer is being replaced.
            let mut bench = CastBench::serving(bill);
            drop(bench.play(CastAct::End(1, order, 1)));
            assert_eq!(bench.play(CastAct::Misname(1)).filed.len(), 1);
            assert_eq!(bench.host.census()[1], served);
            assert_eq!(bench.play(CastAct::Report(1)).asks.len(), 1);
            drop(bench.play(CastAct::TakeAsk));
            drop(bench.play(CastAct::AnswerAsk));
            drop(bench.play(CastAct::End(2, order, 2)));
            assert_eq!(bench.play(CastAct::Misname(2)).filed.len(), 1);
            drop(bench.play(CastAct::Report(2)));
            bench.rest();
            assert_eq!(bench.host.census()[1], served);
            bench.close();

            // The seat's peers are being prepared. The model leaves the real stop to the host.
            let mut bench = CastBench::serving(bill);
            drop(bench.fall(1, CastOrder::Collapse, 1));
            drop(bench.play(CastAct::TakeAsk));
            drop(bench.play(CastAct::End(2, CastOrder::Collapse, 2)));
            assert_eq!(bench.play(CastAct::Misname(2)).filed.len(), 1);
            let mut host = bench.host;
            assert_eq!(host.report(2), CastSeen::quiet());
            host.settle_all();
            assert_eq!(
                host.census(),
                (0..3)
                    .map(|seat| CastPhase::Ready(cast_proxy_deed(seat)))
                    .collect::<Vec<_>>()
            );

            // The roster drains.
            let mut bench = CastBench::serving(bill);
            drop(bench.play(CastAct::End(1, order, 1)));
            let mut host = bench.host;
            let closing = host.command(FixedCommand::shutdown());
            let other = host.other_child(1).expect("a second child");
            let (worker, stop, returned) = host.misname(1, other);
            assert_eq!(
                returned,
                CastSeen {
                    filed: vec![CastFiled {
                        via: bill.via,
                        finding: CastFinding::Stray(CastStray::Report {
                            proxy: CastWho::Seat(1),
                            tale: CastTale::WorkerStopped { worker, stop },
                            at: stop.at,
                        }),
                    }],
                    ..CastSeen::quiet()
                }
            );
            let ended = host.wind_down(closing);
            assert!(
                ended.iter().all(|seen| seen.filed.is_empty()),
                "the exact stop still belongs to the draining seat"
            );
        }
    }
}

/// "If the ready worker reports its exact stop while the receipt is pending", the stop is kept
/// with the first outcome. A stop that names another child is not exact: it is returned, and the
/// exact one is still kept and renewed once the receipt arrives.
#[test]
fn fixed_an_early_stop_that_names_another_child_is_returned() {
    let (mut host, _) = CastHost::open(cast_bill(2));
    assert_eq!(host.house().orders, [0, 1]);
    let receipt = host.judge_order(0, CastOrderVerdict::Taken);
    assert_eq!(host.report(0), CastSeen::quiet());
    host.end_worker(0, CastOrder::Collapse, 1);
    let other = host.other_child(0).expect("a second child");
    let (worker, stop, returned) = host.misname(0, other);
    assert_eq!(
        sole(returned.filed).finding,
        CastFinding::Stray(CastStray::Report {
            proxy: CastWho::Seat(0),
            tale: CastTale::WorkerStopped { worker, stop },
            at: stop.at,
        })
    );
    assert_eq!(host.report(0), CastSeen::quiet());
    let settled = host.give(receipt);
    assert_eq!(settled.filed, []);
    assert_eq!(settled.asks.len(), 1, "the exact stop is renewed");
    host.settle_all();
    assert_eq!(
        host.census(),
        [0, 1].map(|seat| CastPhase::Ready(cast_proxy_deed(seat)))
    );
    assert_eq!(host.booths[0].hired.len(), 2);
}

// ---------------------------------------------------------------------------------------------
// Fixed supervisor: eligibility, strategy and allowance
// ---------------------------------------------------------------------------------------------

/// Every strategy, eligibility, trigger and manner of ending, on rosters of one to four roles.
#[test]
fn fixed_every_ending_renews_exactly_the_roles_its_policy_selects() {
    for seats in 1..=4 {
        for reach in CAST_REACHES {
            for (entry, renewal) in [
                (CastEntry::Eager, CastRenewal::Always),
                (CastEntry::Eager, CastRenewal::AfterCrash),
                (CastEntry::Deferred, CastRenewal::Always),
                (CastEntry::Deferred, CastRenewal::AfterCrash),
                (CastEntry::Deferred, CastRenewal::Never),
            ] {
                for lead in 0..seats {
                    for order in [CastOrder::Retire, CastOrder::Collapse] {
                        let mut bench = CastBench::serving(CastBill {
                            entry,
                            reach,
                            renewal,
                            ..cast_bill(seats)
                        });
                        drop(bench.fall(lead, order, 1));
                        bench.rest();
                        let renewed: Vec<usize> = (0..seats)
                            .filter(|seat| bench.host.booths[*seat].hired.len() == 2)
                            .collect();
                        let lawful: Vec<usize> = match (renewal, order, reach) {
                            (CastRenewal::Never, _, _)
                            | (CastRenewal::AfterCrash, CastOrder::Retire, _) => Vec::new(),
                            (_, _, CastReach::Alone) => vec![lead],
                            (_, _, CastReach::Everyone) => (0..seats).collect(),
                            (_, _, CastReach::Later) => (lead..seats).collect(),
                        };
                        assert_eq!(renewed, lawful, "{renewal:?} {order:?} {reach:?} {lead}");
                        bench.close();
                    }
                }
            }
        }
    }
}

/// A charge exactly one window old still counts; one tick older does not.
#[test]
fn fixed_the_restart_window_is_inclusive() {
    for (second, verdict) in [(9, "within"), (10, "edge"), (11, "after")] {
        let mut bench = CastBench::serving(CastBill {
            allowance: 1,
            span: CAST_TICK * 10,
            ..cast_bill(2)
        });
        drop(bench.fall(0, CastOrder::Collapse, 20));
        bench.rest();
        drop(bench.fall(1, CastOrder::Collapse, 20 + second));
        drop(bench.play(CastAct::TakeAsk));
        let decided = bench.play(CastAct::AnswerAsk);
        let denials: Vec<RecoveryDenialReason> = decided
            .filed
            .iter()
            .map(|filed| match &filed.finding {
                CastFinding::Denied { role, reason, .. } => {
                    assert_eq!(*role, cast_role(1));
                    *reason
                }
                other => panic!("an unexpected finding: {other:?}"),
            })
            .collect();
        let lawful = match second {
            11 => Vec::new(),
            _ => vec![RecoveryDenialReason::RestartLimitReached {
                active: 1,
                requested: positive(1),
                maximum: 1,
            }],
        };
        assert_eq!(denials, lawful, "a second ending {verdict} the window");
        bench.rest();
        bench.close();
    }
}

/// A coordinated renewal spends one unit per worker, and the last unit is spendable.
#[test]
fn fixed_a_coordinated_renewal_is_charged_for_every_worker() {
    for seats in 1..=3_usize {
        for allowance in 1..=7_u32 {
            let mut bench = CastBench::serving(CastBill {
                reach: CastReach::Everyone,
                allowance,
                ..cast_bill(seats)
            });
            let mut rounds = 0;
            for tick in 1..=8 {
                if bench.model.seats[0].standing != CastStanding::Serving {
                    break;
                }
                drop(bench.fall(0, CastOrder::Collapse, tick));
                bench.rest();
                if bench.model.seats[0].standing == CastStanding::Serving {
                    rounds += 1;
                }
            }
            assert_eq!(
                rounds,
                allowance / u32::try_from(seats).expect("a short roster"),
                "{seats} workers under an allowance of {allowance}"
            );
            bench.close();
        }
    }
}

/// The remedy of a denied renewal: one member leaves, or the whole supervisor closes.
#[test]
fn fixed_a_denied_renewal_applies_the_configured_remedy() {
    for lead in 0..3 {
        for remedy in [CastRemedy::DropSeat, CastRemedy::CloseHouse] {
            for via in [CastVia::Desk(CAST_DOCKET), CastVia::Terminal] {
                let mut bench = CastBench::serving(CastBill {
                    allowance: 0,
                    remedy,
                    via,
                    ..cast_bill(3)
                });
                drop(bench.fall(lead, CastOrder::Collapse, 1));
                drop(bench.play(CastAct::TakeAsk));
                let denied = bench.play(CastAct::AnswerAsk);
                let (orders, course) = match (via, remedy) {
                    (CastVia::Terminal, _) => (Vec::new(), CastCourse::Ends),
                    (CastVia::Desk(_), CastRemedy::DropSeat) => (vec![lead], CastCourse::Continues),
                    (CastVia::Desk(_), CastRemedy::CloseHouse) => {
                        (vec![0, 1, 2], CastCourse::Continues)
                    }
                };
                assert_eq!((&denied.orders, &denied.course), (&orders, &course));
                match (via, remedy) {
                    (CastVia::Terminal, _) => {}
                    (_, CastRemedy::CloseHouse) => {
                        let history = bench.host.wind_down(denied);
                        assert_eq!(history.len(), 1 + 3 + 3, "three receipts and three exits");
                    }
                    (_, CastRemedy::DropSeat) => {
                        bench.rest();
                        assert_eq!(bench.model.census()[lead], CastPhase::Retired);
                        bench.close();
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Fixed supervisor: delayed release
// ---------------------------------------------------------------------------------------------

/// The n-th renewal of a role waits as its release schedule says; the cap and the overflow rule
/// are reached within four renewals.
#[test]
fn fixed_release_delays_follow_their_schedule() {
    let tick = CAST_TICK;
    for (pace, waits) in [
        (CastPace::Steady(tick), vec![tick; 4]),
        (
            CastPace::Rising {
                step: tick,
                cap: tick * 3,
            },
            vec![tick, tick * 2, tick * 3, tick * 3],
        ),
        (
            CastPace::Doubling {
                start: tick,
                cap: tick * 7,
            },
            vec![tick, tick * 2, tick * 4, tick * 7],
        ),
        (
            CastPace::Doubling {
                start: Duration::MAX,
                cap: Duration::MAX,
            },
            vec![Duration::MAX; 4],
        ),
    ] {
        let mut bench = CastBench::serving(CastBill {
            pace,
            ..cast_bill(2)
        });
        let mut observed = Vec::new();
        for turn in 1..=4 {
            drop(bench.fall(1, CastOrder::Retire, turn));
            drop(bench.play(CastAct::TakeAsk));
            let admitted = bench.play(CastAct::AnswerAsk);
            assert_eq!(admitted.orders, [], "a delayed renewal starts nothing yet");
            observed.extend(admitted.alarms);
            bench.rest();
        }
        assert_eq!(observed, waits, "{pace:?}");
        bench.close();
    }
}

/// A linear delay that no duration can hold denies the renewal; it does not become the maximum.
#[test]
fn fixed_an_unrepresentable_linear_delay_denies_the_renewal() {
    let mut bench = CastBench::serving(CastBill {
        pace: CastPace::Rising {
            step: Duration::MAX,
            cap: Duration::MAX,
        },
        ..cast_bill(2)
    });
    drop(bench.fall(1, CastOrder::Collapse, 1));
    bench.rest();
    let stop = bench.fall(1, CastOrder::Collapse, 2);
    assert_eq!(stop.asks.len(), 1);
    drop(bench.play(CastAct::TakeAsk));
    let denied = bench.play(CastAct::AnswerAsk);
    assert_eq!(denied.alarms, []);
    let CastFinding::Denied { role, reason, .. } = sole(denied.filed).finding else {
        panic!("an impossible delay is a denied renewal");
    };
    assert_eq!(
        (role, reason),
        (
            cast_role(1),
            RecoveryDenialReason::ReleaseCalculationFailed(RestartReleaseFailure::DurationOverflow)
        )
    );
    bench.rest();
    bench.close();
}

/// A refused schedule is the failure of the role whose worker ended, at any position, and its
/// selected peers go on serving.
#[test]
fn fixed_a_refused_schedule_names_the_role_that_fell() {
    for reach in CAST_REACHES {
        for lead in 0..3 {
            let mut bench = CastBench::serving(CastBill {
                reach,
                pace: CastPace::Steady(CAST_TICK),
                ..cast_bill(3)
            });
            drop(bench.fall(lead, CastOrder::Collapse, 1));
            drop(bench.play(CastAct::TakeAsk));
            drop(bench.play(CastAct::AnswerAsk));
            let refused = bench.play(CastAct::RefuseAlarm(0));
            assert_eq!(
                sole(refused.filed).finding,
                CastFinding::AlarmFailed {
                    role: cast_role(lead),
                    after: CAST_TICK,
                    reason: ScheduleAfterRejection::DeadlineOverflow,
                }
            );
            assert_eq!(refused.orders, [lead], "only the fallen member is recalled");
            bench.rest();
            let expected: Vec<CastPhase> = (0..3)
                .map(|seat| {
                    if seat == lead {
                        CastPhase::Retired
                    } else {
                        CastPhase::Ready(cast_proxy_deed(seat))
                    }
                })
                .collect();
            assert_eq!(bench.model.census(), expected);
            bench.close();
        }
    }
}

/// An elapsed timer acts only for its exact schedule, after that schedule was accepted, once.
#[test]
fn fixed_an_early_foreign_or_repeated_alarm_starts_nothing() {
    let mut bench = CastBench::serving(CastBill {
        pace: CastPace::Steady(CAST_TICK),
        ..cast_bill(2)
    });
    drop(bench.fall(0, CastOrder::Collapse, 1));
    drop(bench.play(CastAct::TakeAsk));
    drop(bench.play(CastAct::AnswerAsk));
    let (schedule, _) = bench.host.alarms[0];
    let returned = |bench: &mut CastBench, id: TimerId, generation: TimerGeneration| {
        let observed = bench
            .host
            .give(FixedSupervisorEvent::RestartElapsed(TimerElapsed::new(
                id, generation,
            )));
        assert_eq!(
            observed,
            CastSeen {
                filed: vec![CastFiled {
                    via: CastVia::Desk(CAST_DOCKET),
                    finding: CastFinding::Stray(CastStray::Rang { id, generation }),
                }],
                ..CastSeen::quiet()
            }
        );
        bench.compare_queries();
    };
    returned(&mut bench, schedule.id, schedule.generation);
    drop(bench.play(CastAct::SetAlarm(0)));
    returned(&mut bench, TimerId(schedule.id.0 + 1), schedule.generation);
    returned(
        &mut bench,
        schedule.id,
        TimerGeneration(schedule.generation.0 + 1),
    );
    assert_eq!(bench.play(CastAct::Ring(0)).orders, [0]);
    returned(&mut bench, schedule.id, schedule.generation);
    bench.rest();
    bench.close();
}

/// Two delayed renewals own two timers; each alarm releases its own, in either order.
#[test]
fn fixed_each_alarm_releases_its_own_renewal() {
    for order in cast_orders(3) {
        let mut bench = CastBench::serving(CastBill {
            pace: CastPace::Steady(CAST_TICK),
            ..cast_bill(4)
        });
        for (tick, seat) in (1..).zip([3, 1, 0]) {
            drop(bench.fall(seat, CastOrder::Collapse, tick));
            drop(bench.play(CastAct::TakeAsk));
            drop(bench.play(CastAct::AnswerAsk));
        }
        for alarm in &order {
            drop(bench.play(CastAct::SetAlarm(*alarm)));
        }
        for alarm in order.iter().rev() {
            assert_eq!(
                bench.play(CastAct::Ring(*alarm)).orders,
                [[3, 1, 0][*alarm]]
            );
        }
        bench.rest();
        bench.close();
    }
}

// ---------------------------------------------------------------------------------------------
// Fixed supervisor: endings that wait for the source
// ---------------------------------------------------------------------------------------------

/// Under one-for-one, endings that arrived while the source was away resume by the time each
/// worker ended, whatever the declaration or the arrival order was.
#[test]
fn fixed_waiting_endings_resume_in_the_order_the_workers_ended() {
    for arrival in cast_orders(3) {
        for ended in cast_orders(3) {
            let mut bench = CastBench::serving(cast_bill(4));
            drop(bench.fall(3, CastOrder::Collapse, 1));
            drop(bench.play(CastAct::TakeAsk));
            for (tick, seat) in (2..).zip(&ended) {
                drop(bench.play(CastAct::End(*seat, CastOrder::Retire, tick)));
            }
            for seat in &arrival {
                assert_eq!(
                    bench.play(CastAct::Report(*seat)),
                    CastSeen::quiet(),
                    "an ending waits while the source is away"
                );
            }
            let mut resumed = Vec::new();
            let mut answered = bench.play(CastAct::AnswerAsk);
            while let Some(ask) = answered.asks.pop() {
                resumed.push(ask.first);
                drop(bench.play(CastAct::TakeAsk));
                answered = bench.play(CastAct::AnswerAsk);
            }
            let lawful: Vec<CastRole> = ended.iter().copied().map(cast_role).collect();
            assert_eq!(resumed, lawful);
            bench.rest();
            bench.close();
        }
    }
}

/// A preparation that another supervisor asked for is returned, and the own one is still taken.
#[test]
fn fixed_workers_prepared_for_another_roster_are_returned() {
    let away = |bench: &mut CastBench| {
        drop(bench.fall(0, CastOrder::Collapse, 1));
        drop(bench.play(CastAct::TakeAsk));
    };
    let mut lender = CastBench::serving(cast_bill(2));
    away(&mut lender);
    let mut target = CastBench::serving(cast_bill(2));
    away(&mut target);
    let (_, foreign) = lender.host.prepared();
    let observed = target
        .host
        .give(FixedSupervisorEvent::WorkerPreparationReturned(foreign));
    assert_eq!(
        observed,
        CastSeen {
            filed: vec![CastFiled {
                via: CastVia::Desk(CAST_DOCKET),
                finding: CastFinding::Stray(CastStray::AskReturn),
            }],
            ..CastSeen::quiet()
        }
    );
    target.compare_queries();
    assert_eq!(target.play(CastAct::AnswerAsk).orders, [0]);
    target.rest();
    target.close();
}

// ---------------------------------------------------------------------------------------------
// Fixed supervisor: shutdown
// ---------------------------------------------------------------------------------------------

/// Each exit retires its own role, in every order, and the last one ends the supervisor.
#[test]
fn fixed_shutdown_ends_with_the_last_exit_in_any_order() {
    for order in cast_orders(3) {
        let mut host = CastBench::serving(cast_bill(3)).host;
        let closing = host.command(FixedCommand::shutdown());
        assert_eq!(
            closing,
            CastSeen {
                orders: vec![0, 1, 2],
                ..CastSeen::quiet()
            }
        );
        let repeated = host.command(FixedCommand::shutdown());
        assert_eq!(
            repeated,
            CastSeen::quiet(),
            "a second shutdown asks nothing"
        );
        for seat in &order {
            assert_eq!(host.take_order(*seat), CastSeen::quiet());
        }
        let mut census = [CastPhase::Stopping; 3];
        for (place, seat) in order.iter().enumerate() {
            assert_eq!(host.census(), census);
            let left = host.depart(*seat);
            let course = match place {
                2 => CastCourse::Ends,
                _ => CastCourse::Continues,
            };
            assert_eq!(
                left,
                CastSeen {
                    course,
                    ..CastSeen::quiet()
                }
            );
            census[*seat] = CastPhase::Retired;
        }
    }
}

/// A shutdown while renewals wait for their alarms settles each schedule without a finding, and
/// an unsettled schedule holds the supervisor open.
#[test]
fn fixed_shutdown_settles_the_alarms_of_delayed_renewals() {
    for armed in [&[][..], &[0], &[1], &[0, 1]] {
        let mut bench = CastBench::serving(CastBill {
            pace: CastPace::Steady(CAST_TICK),
            ..cast_bill(3)
        });
        for (tick, seat) in (1..).zip([2, 0]) {
            drop(bench.fall(seat, CastOrder::Collapse, tick));
            drop(bench.play(CastAct::TakeAsk));
            drop(bench.play(CastAct::AnswerAsk));
        }
        for alarm in armed {
            drop(bench.play(CastAct::SetAlarm(*alarm)));
        }
        let mut host = bench.host;
        let closing = host.command(FixedCommand::shutdown());
        assert_eq!(closing.orders, [0, 1, 2]);
        assert_eq!((closing.filed, closing.alarms), (vec![], vec![]));
        for seat in 0..3 {
            drop(host.take_order(seat));
        }
        let mut course = CastCourse::Continues;
        for seat in 0..3 {
            assert_eq!(course, CastCourse::Continues);
            let left = host.depart(seat);
            assert_eq!(left.filed, []);
            course = left.course;
        }
        for alarm in [1, 0] {
            if armed.contains(&alarm) {
                continue;
            }
            assert_eq!(
                course,
                CastCourse::Continues,
                "an unsettled schedule holds the supervisor open"
            );
            let settled = host.set_alarm(alarm);
            assert_eq!(settled.filed, [], "the schedule of alarm {alarm} is known");
            course = settled.course;
        }
        assert_eq!(course, CastCourse::Ends);
    }
}

/// The drain deadline ends a shutdown once it is refused or has elapsed.
#[test]
fn fixed_a_refused_or_elapsed_deadline_forces_the_stop() {
    let bill = CastBill {
        patience: CastPatience::Until(CAST_TICK * 9),
        ..cast_bill(2)
    };
    for forced in [CastGate::Unanswered, CastGate::Armed] {
        let mut host = CastBench::serving(bill).host;
        let closing = host.command(FixedCommand::shutdown());
        assert_eq!(closing.alarms, [CAST_TICK * 9]);
        assert_eq!(closing.course, CastCourse::Continues);
        let ended = match forced {
            CastGate::Unanswered => host.refuse_alarm(0),
            _ => {
                assert_eq!(host.set_alarm(0), CastSeen::quiet());
                host.ring(0)
            }
        };
        assert_eq!(
            ended,
            CastSeen {
                course: CastCourse::Ends,
                ..CastSeen::quiet()
            }
        );
    }
}

// ---------------------------------------------------------------------------------------------
// Fixed supervisor: ordered roles
// ---------------------------------------------------------------------------------------------

/// The roles before the first repetition, the repeated role, and the roles after it.
fn cast_first_repeat(roles: &[u8]) -> Result<Vec<u8>, DuplicateRole<u8>> {
    let repeat = (0..roles.len()).find(|place| roles[..*place].contains(&roles[*place]));
    match repeat {
        None => Ok(roles.to_vec()),
        Some(place) => Err(DuplicateRole {
            declared: roles[..place].to_vec(),
            duplicate: roles[place],
            remaining: roles[place + 1..].to_vec(),
        }),
    }
}

/// Every sequence of one to six roles over four names.
#[test]
fn provenance_ordered_roles_return_the_first_repetition_whole() {
    let mut examined = 0_u32;
    for length in 1..=6_u32 {
        for code in 0..4_u32.pow(length) {
            let roles: Vec<u8> = (0..length)
                .map(|place| u8::try_from(code / 4_u32.pow(place) % 4).expect("one of four names"))
                .collect();
            let observed = OrderedRoles::new(roles[0], roles[1..].iter().copied());
            let expected = cast_first_repeat(&roles);
            match (observed, expected) {
                (Ok(declared), Ok(lawful)) => {
                    let [first, rest @ ..] = lawful.as_slice() else {
                        panic!("a roster is never empty");
                    };
                    assert_eq!(
                        Ok(declared),
                        OrderedRoles::new(*first, rest.iter().copied())
                    );
                }
                (observed, expected) => {
                    assert_eq!(observed.err(), expected.err(), "{roles:?}");
                }
            }
            examined += 1;
        }
    }
    assert_eq!(examined, 4 + 16 + 64 + 256 + 1_024 + 4_096);
}

#[test]
fn provenance_consecutive_roles_start_at_zero() {
    for count in 1..=5 {
        assert_eq!(
            Ok(OrderedRoles::consecutive(positive(count))),
            OrderedRoles::new(0, 1..count)
        );
    }
    assert_eq!(
        Ok(OrderedRoles::single(7_u8)),
        OrderedRoles::new(7_u8, []),
        "a single role is the one-role roster"
    );
}

/// Every role keeps its own name through start, ending, preparation and renewal, even when two
/// rosters declare equal roles: each notice and capability names the seat that caused it.
#[test]
fn provenance_equal_rosters_never_answer_for_each_other() {
    let mut first = CastBench::serving(cast_bill(3));
    let mut second = CastBench::serving(cast_bill(3));
    for seat in 0..3 {
        let fallen = first.fall(seat, CastOrder::Collapse, 1);
        assert_eq!(sole(fallen.asks).first, cast_role(seat));
        second.compare_queries();
        first.rest();
    }
    drop(second.fall(1, CastOrder::Collapse, 1));
    second.rest();
    first.compare_queries();
    first.close();
    second.close();
}

// ---------------------------------------------------------------------------------------------
// Fixed supervisor: generated histories
// ---------------------------------------------------------------------------------------------

fn cast_any_bill() -> impl Strategy<Value = CastBill> {
    (
        (1_usize..=4, 1_usize..=4, 0_u32..14, 1_u32..30),
        prop_oneof![
            Just((CastEntry::Eager, CastRenewal::Always)),
            Just((CastEntry::Eager, CastRenewal::AfterCrash)),
            Just((CastEntry::Deferred, CastRenewal::Always)),
            Just((CastEntry::Deferred, CastRenewal::AfterCrash)),
            Just((CastEntry::Deferred, CastRenewal::Never)),
        ],
        prop_oneof![
            Just(CastReach::Alone),
            Just(CastReach::Everyone),
            Just(CastReach::Later),
        ],
        prop_oneof![
            Just(CastPace::Prompt),
            Just(CastPace::Steady(CAST_TICK)),
            Just(CastPace::Rising {
                step: CAST_TICK,
                cap: CAST_TICK * 3,
            }),
            Just(CastPace::Doubling {
                start: CAST_TICK,
                cap: CAST_TICK * 5,
            }),
        ],
        prop_oneof![
            3 => Just(CastRemedy::DropSeat),
            1 => Just(CastRemedy::CloseHouse),
        ],
    )
        .prop_map(
            |((seats, quota, allowance, span), (entry, renewal), reach, pace, remedy)| CastBill {
                seats,
                entry,
                quota,
                reach,
                renewal,
                allowance,
                span: CAST_TICK * span,
                pace,
                remedy,
                patience: CastPatience::Unbounded,
                via: CastVia::Desk(CAST_DOCKET),
            },
        )
}

/// House one roster, play the picked history on it and its model, and close it.
fn cast_history(bill: CastBill, house: CastAct, picks: &[(usize, u32)]) {
    let mut bench = CastBench::open(bill);
    drop(bench.play(house));
    for (tick, (pick, mood)) in (1..).zip(picks) {
        if bench.model.house != CastHouse::Open {
            break;
        }
        let acts = match mood {
            0 => bench.whims(tick),
            _ => bench.owed(),
        };
        if acts.is_empty() {
            continue;
        }
        drop(bench.play(acts[pick % acts.len()]));
    }
    bench.close();
}

proptest! {
    #![proptest_config(unpersisted())]

    /// Long generated histories: every lane, status and capability equals the model's, and a
    /// house that is then closed ends once everything owed to it was answered.
    #[test]
    fn fixed_generated_histories_equal_the_model(
        bill in cast_any_bill(),
        picks in proptest::collection::vec((0_usize..1_000, 0_u32..5), 0..110),
    ) {
        cast_history(bill, CastAct::House, &picks);
    }

    /// The same for an eager roster that goes on without the proxies the host refused.
    #[test]
    fn fixed_generated_histories_after_refused_births_equal_the_model(
        bill in cast_any_bill().prop_map(|bill| CastBill {
            entry: CastEntry::Eager,
            renewal: match bill.renewal {
                CastRenewal::Never => CastRenewal::Always,
                renewal => renewal,
            },
            remedy: CastRemedy::DropSeat,
            ..bill
        }),
        lost in 1_u8..16,
        picks in proptest::collection::vec((0_usize..1_000, 0_u32..5), 0..110),
    ) {
        cast_history(bill, CastAct::HouseWithout(lost), &picks);
    }
}

// ---------------------------------------------------------------------------------------------
// Dynamic supervisor: vocabulary
// ---------------------------------------------------------------------------------------------

/// The edition every lifecycle notice of this section is published under.
const LEDGER_EDITION: u64 = 41;
/// The inquest every diagnostic of this section is delivered to.
const LEDGER_INQUEST: u64 = 43;
/// The sender of every management command.
const LEDGER_CALLER: Plot = Plot(9);
/// A key that is never started, so a directory must always answer that it is unknown.
const LEDGER_STRANGER: u8 = 250;
/// The serial of every query that only reads the directory between two inputs.
const LEDGER_SWEEP: u64 = 0;

/// Whether a worker's birth succeeds inside its proxy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LedgerTemper {
    Sound,
    Stillborn,
}

/// A worker that cannot be cloned; its badge proves which submission a value came from.
#[derive(Debug, Eq, PartialEq)]
struct LedgerWorker {
    badge: u64,
    temper: LedgerTemper,
}

impl BehaviorBase for LedgerWorker {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for LedgerWorker {
    type Protocol = MessageProtocol<Plot, u64>;
    type Event = User<Plot, u64>;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::stop())
    }
}

type LedgerService = MessageProtocol<Plot, u64>;
type LedgerProxy = StableProxy<LedgerWorker>;
type LedgerSupervisor =
    directory::DynamicSupervisor<u8, LedgerWorker, Gazette, Inquest, SlipReplies>;
type LedgerEvent = directory::DynamicSupervisorEvent<u8, LedgerWorker, SlipReplies>;
type LedgerCommand = directory::DynamicCommand<u8, LedgerWorker, SlipReplies>;
type LedgerOperation = ProxyOperation<Here, LedgerWorker>;
type LedgerDoor = EstablishedRecipient<LedgerService>;

/// The sizes and policies one supervisor is opened with.
#[derive(Clone, Copy, Debug)]
struct LedgerTerms {
    rooms: usize,
    slots: usize,
    policy: directory::UnexpectedExit,
    drain: ActorDrainPolicy,
}

/// Terms that keep an empty service and wait for the whole actor graph.
fn ledger_terms(rooms: usize, slots: usize) -> LedgerTerms {
    LedgerTerms {
        rooms,
        slots,
        policy: directory::UnexpectedExit::KeepEmpty,
        drain: ActorDrainPolicy::WaitForActorGraph,
    }
}

/// The endpoint the host installs the proxy of `name` at for its `stall`-th creation.
fn ledger_deed(name: u8, stall: u64) -> Deed {
    Deed {
        plot: 100 + u64::from(name),
        issue: stall,
    }
}

fn ledger_door(deed: Deed) -> LedgerDoor {
    EstablishedRecipient::issued(deed)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LedgerManner {
    Graceful,
    Abrupt,
}

/// One proxy's termination as the interpreter told it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct LedgerExit {
    stall: u64,
    manner: LedgerManner,
    tick: u64,
}

/// One worker's termination inside its proxy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct LedgerRest {
    manner: LedgerManner,
    tick: u64,
}

/// What a real proxy reported to its owner; `hand` numbers worker attempts by first sight.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LedgerTale {
    Opened {
        hand: usize,
    },
    OpeningFailed {
        badge: u64,
        rest: Option<LedgerRest>,
    },
    Relieved {
        replaces: usize,
        hand: usize,
    },
    ReliefFailed {
        replaces: usize,
        badge: u64,
        rest: Option<LedgerRest>,
    },
    Departed {
        hand: usize,
        rest: LedgerRest,
    },
}

/// Where an interrupted or cancelled worker ended up.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LedgerCustody {
    /// The supervisor still held the submission and published it.
    Kept { badge: u64 },
    /// The submission went back to the caller with the cancellation receipt.
    Returned,
    /// The proxy input that carried the worker was refused.
    InputRefused,
    /// The proxy answered for the worker.
    Told(LedgerTale),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LedgerEnding {
    Clean(LedgerExit),
    Refused {
        reason: ChildInputReason,
        exit: Option<LedgerExit>,
    },
}

/// One lifecycle notice with every distinguishing field kept.
#[derive(Clone, Debug, Eq, PartialEq)]
enum LedgerNotice {
    Started {
        name: u8,
        era: u64,
        ticket: u64,
        door: LedgerDoor,
    },
    BirthRefused {
        name: u8,
        era: u64,
        badge: u64,
        stall: u64,
        reason: CreationRejection,
    },
    Interrupted {
        name: u8,
        era: u64,
        ticket: u64,
        why: directory::WorkerChangeInterruption,
        worker: LedgerCustody,
    },
    StartInputRefused {
        name: u8,
        era: u64,
    },
    ReliefInputRefused {
        name: u8,
        era: u64,
        ticket: u64,
    },
    StartFailed {
        name: u8,
        era: u64,
        ticket: u64,
        tale: LedgerTale,
    },
    Replaced {
        name: u8,
        era: u64,
        ticket: u64,
        door: LedgerDoor,
    },
    ReliefFailed {
        name: u8,
        era: u64,
        ticket: u64,
        badge: u64,
        rest: Option<LedgerRest>,
    },
    StopFinished {
        name: u8,
        era: u64,
        ticket: u64,
        door: LedgerDoor,
        ending: LedgerEnding,
    },
    WorkerLeft {
        name: u8,
        era: u64,
        hand: usize,
        rest: LedgerRest,
        policy: directory::UnexpectedExit,
    },
    Cancelled {
        name: u8,
        era: u64,
        ticket: u64,
        change: directory::WorkerChange,
        worker: LedgerCustody,
    },
    Retired {
        name: u8,
        era: u64,
        cause: directory::EntryRetirement,
    },
}

impl LedgerNotice {
    fn name(&self) -> u8 {
        match self {
            Self::Started { name, .. }
            | Self::BirthRefused { name, .. }
            | Self::Interrupted { name, .. }
            | Self::StartInputRefused { name, .. }
            | Self::ReliefInputRefused { name, .. }
            | Self::StartFailed { name, .. }
            | Self::Replaced { name, .. }
            | Self::ReliefFailed { name, .. }
            | Self::StopFinished { name, .. }
            | Self::WorkerLeft { name, .. }
            | Self::Cancelled { name, .. }
            | Self::Retired { name, .. } => *name,
        }
    }
}

/// One diagnostic with every distinguishing field kept.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LedgerFinding {
    StrayReport {
        stall: u64,
        tale: LedgerTale,
        tick: u64,
    },
    InputRefused {
        name: u8,
        era: u64,
        stall: u64,
        reason: ChildInputReason,
    },
    BirthRefused {
        name: u8,
        era: u64,
        stall: u64,
        reason: CreationRejection,
    },
    OrderRefused {
        name: u8,
        era: u64,
        stall: u64,
        reason: ChildInputReason,
    },
    StrayExit(LedgerExit),
}

/// The published position of one key.
#[derive(Clone, Debug, Eq, PartialEq)]
enum LedgerStatus {
    Unknown,
    CreatingProxy,
    WaitingForStartup,
    AwaitingProxy,
    Ready(LedgerDoor),
    Empty,
    Replacing,
    Stopping,
    Cancelling,
    Retiring,
    Draining,
}

/// One reply with the serial of the slip it spent and the key it speaks about.
#[derive(Clone, Debug, Eq, PartialEq)]
struct LedgerReply<Outcome> {
    serial: u64,
    name: u8,
    outcome: Outcome,
}

/// The immediate answer to a start or a replacement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LedgerGrant<Reason> {
    Granted,
    Declined { badge: u64, reason: Reason },
}

/// The immediate answer to a cancellation.
#[derive(Clone, Debug, Eq, PartialEq)]
enum LedgerReceipt {
    Returned { badge: u64 },
    Pending(LedgerStatus),
    Committed(LedgerStatus),
    Cancelled,
    Stale,
    Draining,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LedgerVerdict {
    /// The supervisor took the input.
    Taken,
    /// The supervisor returned the input as its error and changed no lane.
    Returned,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LedgerCourse {
    Continues,
    Stops,
}

/// Every lane of one supervisor transition.
#[derive(Debug, Eq, PartialEq)]
struct LedgerSeen {
    verdict: LedgerVerdict,
    course: LedgerCourse,
    /// Stalls of the proxies whose creation was requested.
    births: Vec<u64>,
    /// Stalls of the proxies whose termination is to be observed.
    watches: Vec<u64>,
    /// Stalls of the proxies a proxy operation was emitted for, in emission order.
    orders: Vec<u64>,
    /// Delays of the shutdown deadlines that were requested.
    timers: Vec<Duration>,
    starts: Vec<LedgerReply<LedgerGrant<directory::StartRejection>>>,
    replaces: Vec<LedgerReply<LedgerGrant<directory::ReplaceRejection>>>,
    stops: Vec<Answered<Result<u8, directory::StopRejection<u8>>>>,
    queries: Vec<LedgerReply<LedgerStatus>>,
    cancels: Vec<LedgerReply<LedgerReceipt>>,
    notices: Vec<LedgerNotice>,
    findings: Vec<LedgerFinding>,
}

impl LedgerSeen {
    /// The same lanes with the cross-entry order removed, for the one input whose published
    /// law leaves that order open.
    fn arranged(mut self) -> Self {
        self.orders.sort_unstable();
        self.notices.sort_by_key(LedgerNotice::name);
        self
    }
}

/// A transition that took its input and emitted no effect.
fn ledger_quiet() -> LedgerSeen {
    LedgerSeen {
        verdict: LedgerVerdict::Taken,
        course: LedgerCourse::Continues,
        births: Vec::new(),
        watches: Vec::new(),
        orders: Vec::new(),
        timers: Vec::new(),
        starts: Vec::new(),
        replaces: Vec::new(),
        stops: Vec::new(),
        queries: Vec::new(),
        cancels: Vec::new(),
        notices: Vec::new(),
        findings: Vec::new(),
    }
}

/// What a real proxy did with one admitted control.
#[derive(Clone, Debug, Eq, PartialEq)]
struct LedgerReaction {
    /// Badges of the workers the proxy asked to be created.
    hired: Vec<u64>,
    course: LedgerCourse,
}

// ---------------------------------------------------------------------------------------------
// Dynamic supervisor: script and resolved inputs
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LedgerBirth {
    Commit,
    Refuse,
    /// A settlement that names the right creation with a replacement kind.
    Mislabel,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LedgerGate {
    Admit,
    Refuse,
}

/// One scripted step, addressed by key; the host resolves it against its own state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LedgerMove {
    Start(u8, LedgerTemper),
    Replace(u8, LedgerTemper),
    Stop(u8),
    /// Present the authority granted by the n-th accepted change.
    Cancel(usize),
    Birth(u8, LedgerBirth),
    /// Settle the oldest unsettled proxy operation of the key's current proxy.
    Settle(u8, LedgerGate),
    /// Deliver the next report the key's real proxy has emitted.
    Report(u8),
    /// The key's live worker stops by itself; its proxy will report that.
    Depart(u8),
    Exit(u8, LedgerManner),
    /// Deliver again the exit of the proxy the key had before its current one.
    Echo(u8),
    Shutdown,
    Timer(LedgerGate),
    Deadline,
}

/// One fully resolved input, as both the real supervisor and the model receive it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LedgerCue {
    Start {
        name: u8,
        badge: u64,
        temper: LedgerTemper,
        serial: u64,
    },
    Replace {
        name: u8,
        badge: u64,
        temper: LedgerTemper,
        serial: u64,
    },
    Stop {
        name: u8,
        serial: u64,
    },
    Cancel {
        slot: usize,
        serial: u64,
    },
    Birth {
        stall: u64,
        ruling: LedgerBirth,
        deed: Deed,
        reason: CreationRejection,
    },
    Settle {
        stall: u64,
        gate: LedgerGate,
        reason: ChildInputReason,
    },
    Report {
        stall: u64,
        tale: LedgerTale,
        tick: u64,
    },
    Depart {
        stall: u64,
        tick: u64,
    },
    Exit {
        exit: LedgerExit,
    },
    Shutdown,
    Timer(LedgerGate),
    Deadline,
}

/// How strictly the host limits itself to the orderings the generator may produce.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LedgerRigor {
    /// A written scenario: any answer an interpreter may give.
    Scripted,
    /// A generated sequence: a graceful exit follows the proxy's last report.
    Generated,
}

// ---------------------------------------------------------------------------------------------
// Dynamic supervisor: the host (what an interpreter may answer)
// ---------------------------------------------------------------------------------------------

/// Stamps every report and termination with its own instant after one origin.
#[derive(Debug)]
struct LedgerClock {
    origin: Instant,
    ticks: u64,
}

impl LedgerClock {
    fn next(&mut self) -> u64 {
        self.ticks += 1;
        self.ticks
    }

    fn at(&self, tick: u64) -> Instant {
        self.origin + Duration::from_millis(tick)
    }

    fn read(&self, at: Instant) -> u64 {
        u64::try_from(at.duration_since(self.origin).as_millis()).expect("a short test clock")
    }
}

/// The proxy of one stall, from its requested birth to its end.
enum LedgerCradle {
    /// The birth is requested and not yet settled.
    Asked(Box<CreateChild<Plot, LedgerProxy>>),
    /// The real proxy is installed and can take controls.
    Running(Box<Active<LedgerProxy>>),
    /// The real proxy selected its own stop.
    Ended,
    /// No proxy can take a control: its birth was refused, or it left abruptly.
    Absent,
}

/// Whether the supervisor has been told of this stall's exit, and which exit it was.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LedgerTold {
    Silent,
    Told(LedgerExit),
}

/// One requested proxy creation and the interpreter state that belongs to it.
struct LedgerStall {
    name: u8,
    creation: CreationId,
    deed: Deed,
    cradle: LedgerCradle,
    told: LedgerTold,
    /// Emitted proxy operations that no gate has settled yet, oldest first.
    queue: VecDeque<LedgerOperation>,
    /// Reports the real proxy has emitted and the supervisor has not received, oldest first.
    outbox: VecDeque<(LedgerTale, ProxyOutcome<LedgerWorker>)>,
    /// The creation of the proxy's live worker.
    crew: Option<CreationId>,
}

impl LedgerStall {
    fn asked(&mut self) -> CreateChild<Plot, LedgerProxy> {
        match mem::replace(&mut self.cradle, LedgerCradle::Absent) {
            LedgerCradle::Asked(request) => *request,
            _ => panic!("the birth of this stall is already settled"),
        }
    }
}

fn ledger_born<B>(id: CreationId, kind: CreationKind, deed: Deed) -> CreationsSettled<Plot, B>
where
    B: Behavior<Protocol: Protocol<Addr = Plot>>,
{
    CreationsSettled::new(CreationSettlement::Settled(
        [SettledItem::Attempted(ItemSettlement::Accepted(
            ChildCreationOutcome::Established(CommittedChild::new(
                id,
                kind,
                EstablishedActor::issued(deed),
            )),
        ))]
        .into_iter()
        .collect(),
    ))
}

fn ledger_unborn<B>(
    request: CreateChild<Plot, B>,
    reason: CreationRejection,
) -> CreationsSettled<Plot, B>
where
    B: Behavior<Protocol: Protocol<Addr = Plot>>,
{
    let route = request.id().get();
    CreationsSettled::new(CreationSettlement::Settled(
        [SettledItem::Attempted(ItemSettlement::Rejected {
            item: RoutedCreation::new(request, route),
            reason,
        })]
        .into_iter()
        .collect(),
    ))
}

fn ledger_mislabelled<B>(id: CreationId) -> CreationsSettled<Plot, B>
where
    B: Behavior<Protocol: Protocol<Addr = Plot>>,
{
    CreationsSettled::new(CreationSettlement::Settled(
        [SettledItem::Attempted(ItemSettlement::Accepted(
            ChildCreationOutcome::Unavailable {
                id,
                kind: CreationKind::Replacement { previous: id },
            },
        ))]
        .into_iter()
        .collect(),
    ))
}

fn ledger_manner(outcome: Result<Exit<Plot>, Crash>) -> LedgerManner {
    match outcome {
        Ok(Exit::Normal) => LedgerManner::Graceful,
        Err(Crash::Panicked) => LedgerManner::Abrupt,
        other => panic!("the host never ends an actor as {other:?}"),
    }
}

fn ledger_hand(hands: &[WorkerAttempt], attempt: &WorkerAttempt) -> usize {
    hands
        .iter()
        .position(|known| known == attempt)
        .expect("a worker attempt is first seen in the report that makes it ready")
}

fn ledger_refused_badge(rejection: &WorkerCreationRejection<LedgerWorker>) -> u64 {
    match rejection {
        WorkerCreationRejection::CreationRejected {
            worker,
            reason: CreationRejection::EnvironmentFailed,
        } => worker.badge,
        other => panic!("the host refuses a worker birth only for its environment, not {other:?}"),
    }
}

fn ledger_start_tale(
    hands: &[WorkerAttempt],
    clock: &LedgerClock,
    result: &WorkerStartResult<LedgerWorker>,
) -> LedgerTale {
    match result {
        WorkerStartResult::Ready { attempt } => LedgerTale::Opened {
            hand: ledger_hand(hands, attempt),
        },
        WorkerStartResult::CreationRejected { rejection, stopped } => LedgerTale::OpeningFailed {
            badge: ledger_refused_badge(rejection),
            rest: stopped.as_ref().map(|stopped| ledger_rest(clock, stopped)),
        },
        WorkerStartResult::Unavailable { .. } => {
            panic!("every worker the host initializes becomes ready")
        }
    }
}

fn ledger_rest(clock: &LedgerClock, stopped: &ChildStopped<Plot>) -> LedgerRest {
    LedgerRest {
        manner: ledger_manner(stopped.outcome),
        tick: clock.read(stopped.at),
    }
}

fn ledger_opening_tale(
    hands: &[WorkerAttempt],
    clock: &LedgerClock,
    outcome: &InitialWorkerOutcome<LedgerWorker>,
) -> LedgerTale {
    match outcome {
        InitialWorkerOutcome::Resolved { result } => ledger_start_tale(hands, clock, result),
        _ => panic!("the real proxy resolves every initial worker the host gives it"),
    }
}

fn ledger_tale(
    hands: &[WorkerAttempt],
    clock: &LedgerClock,
    outcome: &ProxyOutcome<LedgerWorker>,
) -> LedgerTale {
    match outcome {
        ProxyOutcome::Initial { outcome } => ledger_opening_tale(hands, clock, outcome),
        ProxyOutcome::Replacement {
            outcome: ReplacementOutcome::Resolved { replaces, result },
        } => match ledger_start_tale(hands, clock, result) {
            LedgerTale::Opened { hand } => LedgerTale::Relieved {
                replaces: ledger_hand(hands, replaces),
                hand,
            },
            LedgerTale::OpeningFailed { badge, rest } => LedgerTale::ReliefFailed {
                replaces: ledger_hand(hands, replaces),
                badge,
                rest,
            },
            other => panic!("a start result reads as an opening, not {other:?}"),
        },
        ProxyOutcome::WorkerStopped { worker, stopped } => {
            assert_eq!(
                worker.creation(),
                stopped.child,
                "a departure names the creation of the attempt that departed"
            );
            LedgerTale::Departed {
                hand: ledger_hand(hands, worker),
                rest: ledger_rest(clock, stopped),
            }
        }
        _ => panic!("the real proxy reported outside this suite's vocabulary"),
    }
}

/// All that the pump needs besides the proxy itself.
struct LedgerRig<'host> {
    hands: &'host mut Vec<WorkerAttempt>,
    clock: &'host mut LedgerClock,
    outbox: &'host mut VecDeque<(LedgerTale, ProxyOutcome<LedgerWorker>)>,
    crew: &'host mut Option<CreationId>,
    reaction: LedgerReaction,
}

/// Run a real proxy to quiescence: settle each worker birth by the worker's own temper, answer
/// every initialization with readiness and every worker shutdown with acceptance and the
/// worker's exit, and queue each owner report for later delivery.
fn ledger_pump(
    proxy: &mut Active<LedgerProxy>,
    rig: &mut LedgerRig<'_>,
    first: BehaviorActed<LedgerProxy>,
) {
    let mut pending = VecDeque::from([first]);
    while let Some(acted) = pending.pop_front() {
        let actions = acted.unwrap_or_else(|never| match never {});
        match actions.become_ {
            Step::Continue => {}
            Step::Stop(_) => rig.reaction.course = LedgerCourse::Stops,
            Step::Goto(never) => match never {},
        }
        let sends = actions.sends;
        assert!(
            sends.worker_deliveries.is_empty(),
            "no service message is sent in this section"
        );
        assert_eq!(
            sends.diagnostics.len(),
            0,
            "the host gives a real proxy no input it must diagnose"
        );
        for told in sends.owner_outcomes.into_requests() {
            let outcome = told.report;
            match &outcome {
                ProxyOutcome::Initial {
                    outcome:
                        InitialWorkerOutcome::Resolved {
                            result: WorkerStartResult::Ready { attempt },
                        },
                }
                | ProxyOutcome::Replacement {
                    outcome:
                        ReplacementOutcome::Resolved {
                            result: WorkerStartResult::Ready { attempt },
                            ..
                        },
                } => rig.hands.push(attempt.clone()),
                _ => {}
            }
            let tale = ledger_tale(rig.hands, rig.clock, &outcome);
            rig.outbox.push_back((tale, outcome));
        }
        for request in sends.worker_shutdowns.into_requests() {
            let worker = rig
                .crew
                .take()
                .expect("a proxy shuts down the worker it has");
            pending.push_back(
                proxy.on(EstablishedShutdownResolved::<LedgerService>::accepted(
                    request.id,
                )),
            );
            let tick = rig.clock.next();
            let stopped: ChildStopped<Plot> =
                ChildStopped::new(worker, Ok(Exit::Normal), rig.clock.at(tick));
            pending.push_back(proxy.on(stopped));
        }
        for birth in actions.creates {
            let worker = birth.child().base();
            let (badge, temper) = (worker.badge, worker.temper);
            rig.reaction.hired.push(badge);
            match temper {
                LedgerTemper::Sound => {
                    *rig.crew = Some(birth.id());
                    let deed = Deed {
                        plot: 1_000 + badge,
                        issue: 0,
                    };
                    pending.push_back(proxy.on(ledger_born(birth.id(), birth.kind(), deed)));
                }
                LedgerTemper::Stillborn => pending.push_back(
                    proxy.on(ledger_unborn(birth, CreationRejection::EnvironmentFailed)),
                ),
            }
        }
        for question in sends.worker_initializations.into_requests() {
            pending.push_back(proxy.on(question.resolve(WorkerInitializationOutcome::Ready)));
        }
    }
}

/// The admission gate of one proxy for one operation.
struct LedgerTurnstile<'host> {
    booth: &'host mut LedgerStall,
    hands: &'host mut Vec<WorkerAttempt>,
    clock: &'host mut LedgerClock,
    gate: LedgerGate,
    reason: ChildInputReason,
    reaction: Option<LedgerReaction>,
}

impl ProxyControlAdmission<LedgerWorker> for LedgerTurnstile<'_> {
    fn admit_proxy_control(
        &mut self,
        creation: CreationId,
        control: ProxyControl<LedgerWorker>,
    ) -> ItemSettlement<
        ProxyControl<LedgerWorker>,
        EstablishedActor<LedgerProxy>,
        ChildInputReason,
        Never,
    > {
        assert_eq!(
            creation, self.booth.creation,
            "a control names the proxy its operation was emitted for"
        );
        match self.gate {
            LedgerGate::Refuse => ItemSettlement::Rejected {
                item: control,
                reason: self.reason,
            },
            LedgerGate::Admit => {
                let LedgerStall {
                    cradle,
                    outbox,
                    crew,
                    deed,
                    ..
                } = &mut *self.booth;
                let LedgerCradle::Running(proxy) = cradle else {
                    panic!("only a running proxy admits a control");
                };
                let mut rig = LedgerRig {
                    hands: &mut *self.hands,
                    clock: &mut *self.clock,
                    outbox,
                    crew,
                    reaction: LedgerReaction {
                        hired: Vec::new(),
                        course: LedgerCourse::Continues,
                    },
                };
                let acted = proxy.on(control);
                ledger_pump(proxy, &mut rig, acted);
                let reaction = rig.reaction;
                if reaction.course == LedgerCourse::Stops {
                    *cradle = LedgerCradle::Ended;
                }
                self.reaction = Some(reaction);
                ItemSettlement::Accepted(EstablishedActor::issued(*deed))
            }
        }
    }
}

/// Who a transition's new proxies belong to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LedgerFounder {
    Named(u8),
    Nobody,
}

/// What the supervisor did with a report that contradicts itself.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LedgerContradiction {
    ReturnedWhole,
    Taken,
}

/// The real supervisor with everything an interpreter keeps for it.
struct LedgerHost {
    ward: Active<LedgerSupervisor>,
    /// Stall `n` lives at index `n - 1`.
    stalls: Vec<LedgerStall>,
    hands: Vec<WorkerAttempt>,
    /// Every cancel authority ever granted or adopted, by grant order.
    wallet: Vec<Option<directory::CancelAuthority<u8>>>,
    /// The wallet slot whose authority is inside a cancellation command.
    lent: Option<usize>,
    timer: Option<ScheduleAfter>,
    clock: LedgerClock,
    serials: u64,
    badges: u64,
}

fn ledger_index(stall: u64) -> usize {
    usize::try_from(stall).expect("a short list of stalls") - 1
}

fn ledger_config(terms: LedgerTerms) -> directory::Config<Gazette, Inquest> {
    directory::Config {
        entries: directory::EntryCapacity::from_non_zero(positive(terms.rooms)),
        startup: StartupLimit::from_non_zero(positive(terms.slots)),
        exit: terms.policy,
        shutdown: terms.drain,
        lifecycle: Gazette(LEDGER_EDITION),
        diagnostics: DiagnosticDisposition::deliver_to(Inquest(LEDGER_INQUEST)),
    }
}

impl LedgerHost {
    fn open(terms: LedgerTerms) -> Self {
        Self::raise(directory::new(ledger_config(terms)).with_replies::<SlipReplies>())
    }

    fn raise(supervisor: LedgerSupervisor) -> Self {
        let opened = supervisor
            .initialize()
            .unwrap_or_else(|_| panic!("a directory supervisor opens without rejection"));
        let mut host = Self {
            ward: opened.behavior,
            stalls: Vec::new(),
            hands: Vec::new(),
            wallet: Vec::new(),
            lent: None,
            timer: None,
            clock: LedgerClock {
                origin: epoch(),
                ticks: 0,
            },
            serials: 0,
            badges: 0,
        };
        let opening = host.digest(LedgerFounder::Nobody, Ok(opened.actions));
        assert_eq!(opening, ledger_quiet(), "initialization emits no effect");
        host
    }

    fn stall_of(&self, creation: CreationId) -> u64 {
        let index = self
            .stalls
            .iter()
            .position(|booth| booth.creation == creation)
            .expect("the supervisor names a proxy creation it requested");
        u64::try_from(index).expect("a short list of stalls") + 1
    }

    fn exit_of(&self, stopped: &ChildStopped<Plot>) -> LedgerExit {
        LedgerExit {
            stall: self.stall_of(stopped.child),
            manner: ledger_manner(stopped.outcome),
            tick: self.clock.read(stopped.at),
        }
    }

    fn refused_input(
        &self,
        input: &ProxyInputResult<Here, LedgerWorker>,
    ) -> (u64, ChildInputReason) {
        match input {
            SettledItem::Attempted(ItemSettlement::Rejected { item, reason }) => {
                (self.stall_of(item.creation()), *reason)
            }
            _ => panic!("the gate answers a proxy operation with acceptance or refusal only"),
        }
    }

    fn notice(
        &self,
        gazetted: Gazetted<directory::DynamicLifecycle<u8, LedgerWorker>>,
    ) -> LedgerNotice {
        assert_eq!(
            gazetted.edition, LEDGER_EDITION,
            "every notice goes to the configured lifecycle route"
        );
        let (hands, clock) = (self.hands.as_slice(), &self.clock);
        match gazetted.notice {
            directory::DynamicLifecycle::Started {
                key,
                generation,
                operation,
                proxy,
            } => LedgerNotice::Started {
                name: key,
                era: generation,
                ticket: operation,
                door: proxy.recipient(),
            },
            directory::DynamicLifecycle::StartCreationRejected {
                key,
                generation,
                submission,
                creation,
            } => {
                let SettledItem::Attempted(ItemSettlement::Rejected { item, reason }) = creation
                else {
                    panic!("the host refuses a proxy birth as a rejected creation only");
                };
                LedgerNotice::BirthRefused {
                    name: key,
                    era: generation,
                    badge: submission.worker().badge,
                    stall: self.stall_of(item.id()),
                    reason,
                }
            }
            directory::DynamicLifecycle::WorkerChangeInterrupted {
                key,
                generation,
                operation,
                interruption,
                worker,
            } => LedgerNotice::Interrupted {
                name: key,
                era: generation,
                ticket: operation,
                why: interruption,
                worker: match worker {
                    directory::InterruptedWorker::Submission(submission) => LedgerCustody::Kept {
                        badge: submission.worker().badge,
                    },
                    directory::InterruptedWorker::ProxyInputRejected => LedgerCustody::InputRefused,
                    directory::InterruptedWorker::ProxyReported(outcome) => {
                        LedgerCustody::Told(ledger_tale(hands, clock, &outcome))
                    }
                },
            },
            directory::DynamicLifecycle::StartInputRejected { key, generation } => {
                LedgerNotice::StartInputRefused {
                    name: key,
                    era: generation,
                }
            }
            directory::DynamicLifecycle::ReplacementInputRejected {
                key,
                generation,
                operation,
            } => LedgerNotice::ReliefInputRefused {
                name: key,
                era: generation,
                ticket: operation,
            },
            directory::DynamicLifecycle::StartOutcomeRejected {
                key,
                generation,
                operation,
                outcome,
            } => LedgerNotice::StartFailed {
                name: key,
                era: generation,
                ticket: operation,
                tale: ledger_opening_tale(hands, clock, &outcome),
            },
            directory::DynamicLifecycle::Replaced {
                key,
                generation,
                operation,
                proxy,
            } => LedgerNotice::Replaced {
                name: key,
                era: generation,
                ticket: operation,
                door: proxy.recipient(),
            },
            directory::DynamicLifecycle::ReplacementFailed {
                key,
                generation,
                operation,
                failure,
            } => match failure {
                directory::ReplacementFailure::WorkerCreationRejected { rejection, stopped } => {
                    LedgerNotice::ReliefFailed {
                        name: key,
                        era: generation,
                        ticket: operation,
                        badge: ledger_refused_badge(&rejection),
                        rest: stopped.as_ref().map(|stopped| ledger_rest(clock, stopped)),
                    }
                }
                _ => panic!("the host fails a replacement only by refusing the worker's birth"),
            },
            directory::DynamicLifecycle::StopFinished {
                key,
                generation,
                operation,
                proxy,
                result,
            } => LedgerNotice::StopFinished {
                name: key,
                era: generation,
                ticket: operation,
                door: proxy.recipient(),
                ending: match result {
                    Ok(stopped) => LedgerEnding::Clean(self.exit_of(&stopped)),
                    Err(failure) => {
                        let (reason, stopped) = failure.into_parts();
                        let directory::EntryStopFailureReason::ControlRejected(reason) = reason
                        else {
                            panic!("the gate refuses a stop order as a rejected control only");
                        };
                        LedgerEnding::Refused {
                            reason,
                            exit: stopped.as_ref().map(|stopped| self.exit_of(stopped)),
                        }
                    }
                },
            },
            directory::DynamicLifecycle::UnexpectedWorkerStopped {
                key,
                generation,
                worker,
                stopped,
                disposition,
            } => LedgerNotice::WorkerLeft {
                name: key,
                era: generation,
                hand: ledger_hand(hands, &worker),
                rest: ledger_rest(clock, &stopped),
                policy: disposition,
            },
            directory::DynamicLifecycle::CommandUnavailable { .. } => {
                panic!("no service message is sent in this section")
            }
            directory::DynamicLifecycle::OperationCancelled {
                key,
                generation,
                operation,
                change,
                outcome,
            } => LedgerNotice::Cancelled {
                name: key,
                era: generation,
                ticket: operation,
                change,
                worker: match outcome {
                    directory::CancellationOutcome::WorkerReturned => LedgerCustody::Returned,
                    directory::CancellationOutcome::ProxyInputRejected => {
                        LedgerCustody::InputRefused
                    }
                    directory::CancellationOutcome::ProxyReported { outcome } => {
                        LedgerCustody::Told(ledger_tale(hands, clock, &outcome))
                    }
                },
            },
            directory::DynamicLifecycle::EntryRetired {
                key,
                generation,
                cause,
            } => LedgerNotice::Retired {
                name: key,
                era: generation,
                cause,
            },
        }
    }

    fn finding(
        &self,
        action: DiagnosticAction<Inquest, directory::DynamicDiagnostic<u8, LedgerWorker>>,
    ) -> LedgerFinding {
        let DiagnosticAction::Deliver { route, diagnostic } = action else {
            panic!("a delivered disposition never ends the supervisor");
        };
        assert_eq!(
            route,
            Inquest(LEDGER_INQUEST),
            "every diagnostic goes to the configured route"
        );
        match diagnostic {
            directory::DynamicDiagnostic::RejectedProxyOutcome { report } => {
                LedgerFinding::StrayReport {
                    stall: self.stall_of(report.child),
                    tale: ledger_tale(&self.hands, &self.clock, &report.report),
                    tick: self.clock.read(report.at),
                }
            }
            directory::DynamicDiagnostic::ProxyDiagnosticReported { .. } => {
                panic!("no proxy diagnostic is delivered in this section")
            }
            directory::DynamicDiagnostic::ProxyInputRejected {
                key,
                generation,
                input,
            } => {
                let (stall, reason) = self.refused_input(&input);
                LedgerFinding::InputRefused {
                    name: key,
                    era: generation,
                    stall,
                    reason,
                }
            }
            directory::DynamicDiagnostic::ProxyCreationRejected {
                key,
                generation,
                creation,
            } => {
                let SettledItem::Attempted(ItemSettlement::Rejected { item, reason }) = creation
                else {
                    panic!("the host refuses a proxy birth as a rejected creation only");
                };
                LedgerFinding::BirthRefused {
                    name: key,
                    era: generation,
                    stall: self.stall_of(item.id()),
                    reason,
                }
            }
            directory::DynamicDiagnostic::ProxyShutdownRejected {
                key,
                generation,
                input,
            } => {
                let (stall, reason) = self.refused_input(&input);
                LedgerFinding::OrderRefused {
                    name: key,
                    era: generation,
                    stall,
                    reason,
                }
            }
            directory::DynamicDiagnostic::RejectedProxyStop { stopped } => {
                LedgerFinding::StrayExit(self.exit_of(&stopped))
            }
        }
    }

    fn grant<Reason>(
        &mut self,
        answered: Answered<
            Result<
                directory::WorkerChangeReceipt<u8>,
                directory::WorkerChangeRejection<u8, LedgerWorker, Reason>,
            >,
        >,
    ) -> LedgerReply<LedgerGrant<Reason>> {
        match answered.outcome {
            Ok(receipt) => {
                assert_eq!(
                    receipt.cancel.key(),
                    &receipt.key,
                    "a cancel authority names the key it was granted for"
                );
                self.wallet.push(Some(receipt.cancel));
                LedgerReply {
                    serial: answered.serial,
                    name: receipt.key,
                    outcome: LedgerGrant::Granted,
                }
            }
            Err(rejection) => LedgerReply {
                serial: answered.serial,
                name: rejection.key,
                outcome: LedgerGrant::Declined {
                    badge: rejection.submission.worker().badge,
                    reason: rejection.reason,
                },
            },
        }
    }

    fn receipt(
        &mut self,
        answered: Answered<directory::CancellationReceipt<u8, LedgerWorker>>,
    ) -> LedgerReply<LedgerReceipt> {
        let (authority, outcome) = match answered.outcome {
            directory::CancellationReceipt::Returned {
                authority,
                submission,
            } => (
                authority,
                LedgerReceipt::Returned {
                    badge: submission.worker().badge,
                },
            ),
            directory::CancellationReceipt::Pending { authority, phase } => {
                (authority, LedgerReceipt::Pending(ledger_status(phase)))
            }
            directory::CancellationReceipt::Committed {
                authority,
                resulting_phase,
            } => (
                authority,
                LedgerReceipt::Committed(ledger_status(resulting_phase)),
            ),
            directory::CancellationReceipt::Cancelled { authority } => {
                (authority, LedgerReceipt::Cancelled)
            }
            directory::CancellationReceipt::Stale { authority } => {
                (authority, LedgerReceipt::Stale)
            }
            directory::CancellationReceipt::Draining { authority } => {
                (authority, LedgerReceipt::Draining)
            }
        };
        let name = *authority.key();
        let slot = self
            .lent
            .take()
            .expect("a cancellation receipt answers a presented authority");
        self.wallet[slot] = Some(authority);
        LedgerReply {
            serial: answered.serial,
            name,
            outcome,
        }
    }

    /// Reduce one transition to its complete lanes, keeping what the interpreter now owes.
    fn digest(
        &mut self,
        founder: LedgerFounder,
        acted: BehaviorActed<LedgerSupervisor>,
    ) -> LedgerSeen {
        let Ok(actions) = acted else {
            return LedgerSeen {
                verdict: LedgerVerdict::Returned,
                ..ledger_quiet()
            };
        };
        let mut seen = ledger_quiet();
        seen.course = match actions.become_ {
            Step::Continue => LedgerCourse::Continues,
            Step::Stop(_) => LedgerCourse::Stops,
            Step::Goto(never) => match never {},
        };
        for birth in actions.creates {
            assert_eq!(
                birth.kind(),
                CreationKind::Birth,
                "a directory entry's proxy is a first birth"
            );
            let LedgerFounder::Named(name) = founder else {
                panic!("only a start asks for a proxy");
            };
            let stall = u64::try_from(self.stalls.len()).expect("a short list of stalls") + 1;
            self.stalls.push(LedgerStall {
                name,
                creation: birth.id(),
                deed: ledger_deed(name, stall),
                cradle: LedgerCradle::Asked(Box::new(birth)),
                told: LedgerTold::Silent,
                queue: VecDeque::new(),
                outbox: VecDeque::new(),
                crew: None,
            });
            seen.births.push(stall);
        }
        let sends = actions.sends;
        for watch in sends.proxy_observations.into_requests() {
            seen.watches.push(self.stall_of(watch.child));
        }
        for operation in sends.proxy_operations.into_items() {
            let stall = self.stall_of(operation.creation());
            self.stalls[ledger_index(stall)].queue.push_back(operation);
            seen.orders.push(stall);
        }
        for schedule in sends.shutdown_schedules.into_items() {
            seen.timers.push(schedule.after);
            self.timer = Some(schedule);
        }
        for answered in sends.start_replies.into_requests() {
            let reply = self.grant(answered);
            seen.starts.push(reply);
        }
        for answered in sends.replace_replies.into_requests() {
            let reply = self.grant(answered);
            seen.replaces.push(reply);
        }
        seen.stops = sends.stop_replies.into_requests();
        for answered in sends.query_replies.into_requests() {
            let (name, outcome) = match answered.outcome {
                directory::QueryReply::Unknown { key } => (key, LedgerStatus::Unknown),
                directory::QueryReply::Known { key, status } => (key, ledger_status(status)),
            };
            seen.queries.push(LedgerReply {
                serial: answered.serial,
                name,
                outcome,
            });
        }
        for answered in sends.cancel_replies.into_requests() {
            let reply = self.receipt(answered);
            seen.cancels.push(reply);
        }
        for gazetted in sends.lifecycle.into_requests() {
            seen.notices.push(self.notice(gazetted));
        }
        for action in sends.diagnostics.into_requests() {
            seen.findings.push(self.finding(action));
        }
        seen
    }

    fn command(&mut self, founder: LedgerFounder, command: LedgerCommand) -> LedgerSeen {
        let acted = self.ward.receive(LEDGER_CALLER, command);
        self.digest(founder, acted)
    }

    /// Ask the real directory about one key.
    fn query(&mut self, name: u8) -> LedgerSeen {
        self.command(
            LedgerFounder::Nobody,
            LedgerCommand::Query {
                key: name,
                reply_to: Slip::numbered(LEDGER_SWEEP),
            },
        )
    }

    /// Give one written step and return what the supervisor showed.
    fn give(&mut self, step: LedgerMove) -> LedgerSeen {
        let cue = self
            .cue(step, LedgerRigor::Scripted)
            .unwrap_or_else(|| panic!("no interpreter gives {step:?} now"));
        self.enact(&cue).0
    }

    /// Report the key's own worker with a stop that names the child of somebody else.
    fn misname(&mut self, name: u8) -> LedgerContradiction {
        let worker = self.departing(name);
        let other = self
            .stalls
            .iter()
            .map(|booth| booth.creation)
            .find(|creation| *creation != worker.creation())
            .expect("a second child");
        self.contradict(name, worker, other)
    }

    /// The worker whose stop the key's proxy reports next.
    fn departing(&self, name: u8) -> WorkerAttempt {
        let booth = &self.stalls[self.current(name).expect("a started key")];
        let Some((_, ProxyOutcome::WorkerStopped { worker, .. })) = booth.outbox.front() else {
            panic!("key {name} reports no stop");
        };
        worker.clone()
    }

    /// Report a stop of `worker` that names `child` through the key's proxy. The real report
    /// stays queued. The usual reading of a report refuses a contradictory stop, so what the
    /// supervisor did is read here from its lanes.
    fn contradict(
        &mut self,
        name: u8,
        worker: WorkerAttempt,
        child: CreationId,
    ) -> LedgerContradiction {
        let tick = self.clock.next();
        let at = self.clock.at(tick);
        let proxy = self.stalls[self.current(name).expect("a started key")].creation;
        let misnamed: ChildStopped<Plot> = ChildStopped::new(child, Ok(Exit::Normal), at);
        let report = ProxyOutcome::WorkerStopped {
            worker: worker.clone(),
            stopped: misnamed,
        };
        let Ok(actions) = self.ward.on(ChildReport::new(proxy, report, at)) else {
            panic!("a report never fails the supervisor");
        };
        let sends = actions.sends;
        let returned: Vec<_> = sends
            .diagnostics
            .into_requests()
            .into_iter()
            .filter_map(|action| match action {
                DiagnosticAction::Deliver {
                    diagnostic:
                        directory::DynamicDiagnostic::RejectedProxyOutcome {
                            report:
                                ChildReport {
                                    child,
                                    report: ProxyOutcome::WorkerStopped { worker, stopped },
                                    at,
                                },
                        },
                    ..
                } => Some((child, worker, stopped, at)),
                _ => None,
            })
            .collect();
        let effects = sends.proxy_operations.len() + sends.lifecycle.into_requests().len();
        match (actions.become_, effects) {
            (Step::Continue, 0) if returned == [(proxy, worker, misnamed, at)] => {
                LedgerContradiction::ReturnedWhole
            }
            _ => LedgerContradiction::Taken,
        }
    }

    /// Every key this supervisor was ever asked to start, and one it never was.
    fn names(&self) -> Vec<u8> {
        let mut names: Vec<u8> = self.stalls.iter().map(|booth| booth.name).collect();
        names.sort_unstable();
        names.dedup();
        names.push(LEDGER_STRANGER);
        names
    }

    /// Put an authority granted elsewhere into the wallet; returns its slot.
    fn adopt(&mut self, authority: directory::CancelAuthority<u8>) -> usize {
        self.wallet.push(Some(authority));
        self.wallet.len() - 1
    }

    /// Take an authority out of the wallet for good.
    fn surrender(&mut self, slot: usize) -> directory::CancelAuthority<u8> {
        self.wallet[slot]
            .take()
            .expect("the authority is in the wallet")
    }

    fn current(&self, name: u8) -> Option<usize> {
        self.stalls.iter().rposition(|booth| booth.name == name)
    }

    fn previous(&self, name: u8) -> Option<usize> {
        let current = self.current(name)?;
        self.stalls[..current]
            .iter()
            .rposition(|booth| booth.name == name)
    }

    /// Resolve one scripted step against the interpreter state, or decline it when no
    /// interpreter could give that answer now.
    fn cue(&mut self, step: LedgerMove, rigor: LedgerRigor) -> Option<LedgerCue> {
        match step {
            LedgerMove::Start(name, temper) => {
                self.badges += 1;
                self.serials += 1;
                Some(LedgerCue::Start {
                    name,
                    badge: self.badges,
                    temper,
                    serial: self.serials,
                })
            }
            LedgerMove::Replace(name, temper) => {
                self.badges += 1;
                self.serials += 1;
                Some(LedgerCue::Replace {
                    name,
                    badge: self.badges,
                    temper,
                    serial: self.serials,
                })
            }
            LedgerMove::Stop(name) => {
                self.serials += 1;
                Some(LedgerCue::Stop {
                    name,
                    serial: self.serials,
                })
            }
            LedgerMove::Cancel(slot) => {
                self.wallet.get(slot)?;
                self.serials += 1;
                Some(LedgerCue::Cancel {
                    slot,
                    serial: self.serials,
                })
            }
            LedgerMove::Birth(name, ruling) => {
                let index = self.current(name)?;
                let booth = &self.stalls[index];
                match booth.cradle {
                    LedgerCradle::Asked(_) => Some(LedgerCue::Birth {
                        stall: self.stall_of(booth.creation),
                        ruling,
                        deed: booth.deed,
                        reason: CreationRejection::EnvironmentFailed,
                    }),
                    _ => None,
                }
            }
            LedgerMove::Settle(name, gate) => {
                let index = self.current(name)?;
                let booth = &self.stalls[index];
                booth.queue.front()?;
                let reason = match (&booth.cradle, gate) {
                    (LedgerCradle::Running(_), _) => ChildInputReason::MissingBinding,
                    (_, LedgerGate::Refuse) => ChildInputReason::ClosedControlLane,
                    (_, LedgerGate::Admit) => return None,
                };
                Some(LedgerCue::Settle {
                    stall: self.stall_of(booth.creation),
                    gate,
                    reason,
                })
            }
            LedgerMove::Report(name) => {
                let index = self.current(name)?;
                let (tale, _) = self.stalls[index].outbox.front()?;
                let tale = *tale;
                let tick = self.clock.next();
                Some(LedgerCue::Report {
                    stall: self.stall_of(self.stalls[index].creation),
                    tale,
                    tick,
                })
            }
            LedgerMove::Depart(name) => {
                let index = self.current(name)?;
                let booth = &self.stalls[index];
                match (&booth.cradle, booth.crew) {
                    (LedgerCradle::Running(_), Some(_)) => {
                        let tick = self.clock.next();
                        Some(LedgerCue::Depart {
                            stall: self.stall_of(self.stalls[index].creation),
                            tick,
                        })
                    }
                    _ => None,
                }
            }
            LedgerMove::Exit(name, manner) => {
                let index = self.current(name)?;
                let booth = &self.stalls[index];
                let stall = self.stall_of(booth.creation);
                match (booth.told, manner, &booth.cradle) {
                    (LedgerTold::Told(first), LedgerManner::Abrupt, _) => {
                        Some(LedgerCue::Exit { exit: first })
                    }
                    (LedgerTold::Silent, LedgerManner::Graceful, LedgerCradle::Ended) => {
                        match (rigor, booth.outbox.len()) {
                            (LedgerRigor::Scripted, _) | (LedgerRigor::Generated, 0) => {
                                let tick = self.clock.next();
                                Some(LedgerCue::Exit {
                                    exit: LedgerExit {
                                        stall,
                                        manner,
                                        tick,
                                    },
                                })
                            }
                            (LedgerRigor::Generated, _) => None,
                        }
                    }
                    (
                        LedgerTold::Silent,
                        LedgerManner::Abrupt,
                        LedgerCradle::Asked(_) | LedgerCradle::Running(_) | LedgerCradle::Absent,
                    ) => {
                        let tick = self.clock.next();
                        Some(LedgerCue::Exit {
                            exit: LedgerExit {
                                stall,
                                manner,
                                tick,
                            },
                        })
                    }
                    _ => None,
                }
            }
            LedgerMove::Echo(name) => {
                let index = self.previous(name)?;
                match self.stalls[index].told {
                    LedgerTold::Told(first) => Some(LedgerCue::Exit { exit: first }),
                    LedgerTold::Silent => None,
                }
            }
            LedgerMove::Shutdown => Some(LedgerCue::Shutdown),
            LedgerMove::Timer(gate) => self.timer.map(|_| LedgerCue::Timer(gate)),
            LedgerMove::Deadline => self.timer.map(|_| LedgerCue::Deadline),
        }
    }

    fn settle_birth(
        &mut self,
        stall: u64,
        ruling: LedgerBirth,
        reason: CreationRejection,
    ) -> LedgerSeen {
        let booth = &mut self.stalls[ledger_index(stall)];
        let settled = match ruling {
            LedgerBirth::Mislabel => ledger_mislabelled(booth.creation),
            LedgerBirth::Refuse => ledger_unborn(booth.asked(), reason),
            LedgerBirth::Commit => {
                let (creation, definition, kind) = booth.asked().into_parts();
                if booth.told == LedgerTold::Silent {
                    let opened = definition
                        .initialize()
                        .unwrap_or_else(|never| match never {});
                    assert!(
                        opened.actions.creates.is_empty()
                            && opened.actions.sends.owner_outcomes.is_empty()
                            && matches!(opened.actions.become_, Step::Continue),
                        "a dormant proxy opens without effects"
                    );
                    booth.cradle = LedgerCradle::Running(Box::new(opened.behavior));
                }
                ledger_born(creation, kind, booth.deed)
            }
        };
        let acted = self.ward.on(settled);
        self.digest(LedgerFounder::Nobody, acted)
    }

    fn settle_operation(
        &mut self,
        stall: u64,
        gate: LedgerGate,
        reason: ChildInputReason,
    ) -> (LedgerSeen, Option<LedgerReaction>) {
        let index = ledger_index(stall);
        let operation = self.stalls[index]
            .queue
            .pop_front()
            .expect("an unsettled proxy operation");
        let mut turnstile = LedgerTurnstile {
            booth: &mut self.stalls[index],
            hands: &mut self.hands,
            clock: &mut self.clock,
            gate,
            reason,
            reaction: None,
        };
        let mut progress = Some(InterpretationProgress::Original(operation));
        ProxyOperation::settle(&mut progress, &mut turnstile);
        let reaction = turnstile.reaction;
        let Some(InterpretationProgress::Completed(settlement)) = progress else {
            panic!("the gate settles the operation it was given");
        };
        let settled: ProxyInputResult<Here, LedgerWorker> =
            SettledItem::Attempted(settlement.into_settlement());
        let acted = self.ward.on(settled);
        (self.digest(LedgerFounder::Nobody, acted), reaction)
    }

    fn depart(&mut self, stall: u64, tick: u64) {
        let at = self.clock.at(tick);
        let LedgerStall {
            cradle,
            outbox,
            crew,
            ..
        } = &mut self.stalls[ledger_index(stall)];
        let LedgerCradle::Running(proxy) = cradle else {
            panic!("only a running proxy has a worker that can leave");
        };
        let worker = crew.take().expect("a live worker");
        let mut rig = LedgerRig {
            hands: &mut self.hands,
            clock: &mut self.clock,
            outbox,
            crew,
            reaction: LedgerReaction {
                hired: Vec::new(),
                course: LedgerCourse::Continues,
            },
        };
        let stopped: ChildStopped<Plot> = ChildStopped::new(worker, Ok(Exit::Normal), at);
        let acted = proxy.on(stopped);
        ledger_pump(proxy, &mut rig, acted);
        assert_eq!(
            rig.reaction,
            LedgerReaction {
                hired: Vec::new(),
                course: LedgerCourse::Continues,
            },
            "a proxy outlives its worker and hires no other by itself"
        );
    }

    /// Give one resolved input to the real supervisor and return its complete lanes, together
    /// with the real proxy's reaction when a control was admitted.
    fn enact(&mut self, cue: &LedgerCue) -> (LedgerSeen, Option<LedgerReaction>) {
        match *cue {
            LedgerCue::Start {
                name,
                badge,
                temper,
                serial,
            } => {
                let command = LedgerCommand::Start {
                    key: name,
                    submission: WorkerSubmission::new(LedgerWorker { badge, temper }),
                    reply_to: Slip::numbered(serial),
                };
                (self.command(LedgerFounder::Named(name), command), None)
            }
            LedgerCue::Replace {
                name,
                badge,
                temper,
                serial,
            } => {
                let command = LedgerCommand::Replace {
                    key: name,
                    submission: WorkerSubmission::new(LedgerWorker { badge, temper }),
                    reply_to: Slip::numbered(serial),
                };
                (self.command(LedgerFounder::Nobody, command), None)
            }
            LedgerCue::Stop { name, serial } => {
                let command = LedgerCommand::Stop {
                    key: name,
                    reply_to: Slip::numbered(serial),
                };
                (self.command(LedgerFounder::Nobody, command), None)
            }
            LedgerCue::Cancel { slot, serial } => {
                let authority = self.surrender(slot);
                self.lent = Some(slot);
                let command = LedgerCommand::Cancel {
                    authority,
                    reply_to: Slip::numbered(serial),
                };
                (self.command(LedgerFounder::Nobody, command), None)
            }
            LedgerCue::Birth {
                stall,
                ruling,
                reason,
                ..
            } => (self.settle_birth(stall, ruling, reason), None),
            LedgerCue::Settle {
                stall,
                gate,
                reason,
            } => self.settle_operation(stall, gate, reason),
            LedgerCue::Report { stall, tick, .. } => {
                let at = self.clock.at(tick);
                let booth = &mut self.stalls[ledger_index(stall)];
                let (_, outcome) = booth
                    .outbox
                    .pop_front()
                    .expect("a report the proxy has emitted");
                let acted = self.ward.on(ChildReport::new(booth.creation, outcome, at));
                (self.digest(LedgerFounder::Nobody, acted), None)
            }
            LedgerCue::Depart { stall, tick } => {
                self.depart(stall, tick);
                (ledger_quiet(), None)
            }
            LedgerCue::Exit { exit } => {
                let at = self.clock.at(exit.tick);
                let booth = &mut self.stalls[ledger_index(exit.stall)];
                if booth.told == LedgerTold::Silent {
                    booth.told = LedgerTold::Told(exit);
                }
                let outcome = match exit.manner {
                    LedgerManner::Graceful => Ok(Exit::Normal),
                    LedgerManner::Abrupt => {
                        if let LedgerCradle::Running(_) = booth.cradle {
                            booth.cradle = LedgerCradle::Absent;
                        }
                        booth.outbox.clear();
                        booth.crew = None;
                        Err(Crash::Panicked)
                    }
                };
                let stopped: ChildStopped<Plot> = ChildStopped::new(booth.creation, outcome, at);
                let acted = self.ward.on(stopped);
                (self.digest(LedgerFounder::Nobody, acted), None)
            }
            LedgerCue::Shutdown => {
                let acted = self.ward.on(ShutdownRequested);
                (self.digest(LedgerFounder::Nobody, acted), None)
            }
            LedgerCue::Timer(gate) => {
                let schedule = self.timer.expect("a requested shutdown deadline");
                let settled = match gate {
                    LedgerGate::Admit => {
                        SettledItem::Attempted(ItemSettlement::Accepted(TimerScheduled {
                            id: schedule.id,
                            generation: schedule.generation,
                        }))
                    }
                    LedgerGate::Refuse => SettledItem::Attempted(ItemSettlement::Rejected {
                        item: schedule,
                        reason: ScheduleAfterRejection::DeadlineOverflow,
                    }),
                };
                let acted = self
                    .ward
                    .transition(LedgerEvent::ShutdownScheduleSettled(settled));
                (self.digest(LedgerFounder::Nobody, acted), None)
            }
            LedgerCue::Deadline => {
                let schedule = self.timer.expect("a requested shutdown deadline");
                let acted = self
                    .ward
                    .on(TimerElapsed::new(schedule.id, schedule.generation));
                (self.digest(LedgerFounder::Nobody, acted), None)
            }
        }
    }
}

fn ledger_status(status: directory::DynamicStatus<LedgerService>) -> LedgerStatus {
    match status {
        directory::DynamicStatus::CreatingProxy => LedgerStatus::CreatingProxy,
        directory::DynamicStatus::WaitingForStartup => LedgerStatus::WaitingForStartup,
        directory::DynamicStatus::AwaitingProxy => LedgerStatus::AwaitingProxy,
        directory::DynamicStatus::Ready { proxy } => LedgerStatus::Ready(proxy),
        directory::DynamicStatus::Empty => LedgerStatus::Empty,
        directory::DynamicStatus::Replacing => LedgerStatus::Replacing,
        directory::DynamicStatus::Stopping => LedgerStatus::Stopping,
        directory::DynamicStatus::Cancelling => LedgerStatus::Cancelling,
        directory::DynamicStatus::Retiring => LedgerStatus::Retiring,
        directory::DynamicStatus::Draining => LedgerStatus::Draining,
    }
}

// ---------------------------------------------------------------------------------------------
// Dynamic supervisor: the model
// ---------------------------------------------------------------------------------------------

/// One accepted start or replacement whose worker has not been resolved.
#[derive(Clone, Copy, Debug)]
struct LedgerErrand {
    change: directory::WorkerChange,
    ticket: u64,
    badge: u64,
}

/// The last worker a settled proxy is known to have.
#[derive(Clone, Copy, Debug)]
enum LedgerTenant {
    Live(usize),
    Gone(usize),
}

impl LedgerTenant {
    fn hand(self) -> usize {
        match self {
            Self::Live(hand) | Self::Gone(hand) => hand,
        }
    }
}

/// How the last finished change of a settled entry ended.
#[derive(Clone, Copy, Debug)]
enum LedgerLast {
    Done,
    Withdrawn,
}

/// What was asked of an entry while its proxy's birth is unsettled.
#[derive(Clone, Copy, Debug)]
enum LedgerWish {
    Serve { badge: u64 },
    Stop { start: u64, badge: u64 },
    Withdraw,
    Close,
    CloseAfterStop,
}

/// Where a sent worker input stands.
#[derive(Clone, Copy, Debug)]
enum LedgerInput {
    Unsettled,
    Working,
    Refused,
    Told(LedgerTale),
}

/// Who waits for the end of a worker change that left with its entry.
#[derive(Clone, Copy, Debug)]
enum LedgerClaim {
    Caller,
    Stop,
    Closing,
    Nobody,
}

#[derive(Clone, Copy, Debug)]
enum LedgerLeave {
    Plain(directory::EntryRetirement),
    Handed(directory::WorkerChange),
    Owed {
        errand: LedgerErrand,
        claim: LedgerClaim,
        input: LedgerInput,
    },
}

/// Where a proxy's shutdown order stands.
#[derive(Clone, Copy, Debug)]
enum LedgerOrder {
    Unsettled,
    Taken,
    TurnedAway,
}

#[derive(Clone, Copy, Debug)]
enum LedgerPlace {
    Unborn(LedgerWish),
    Queued {
        errand: LedgerErrand,
        base: Option<LedgerTenant>,
    },
    Sent {
        errand: LedgerErrand,
        base: Option<LedgerTenant>,
        input: LedgerInput,
    },
    Open {
        tenant: LedgerTenant,
        last: LedgerLast,
    },
    Stopping {
        restore: Option<LedgerTenant>,
        order: LedgerOrder,
    },
    Leaving {
        why: LedgerLeave,
        order: LedgerOrder,
    },
}

/// What an emitted proxy operation carried.
#[derive(Clone, Copy, Debug)]
enum LedgerCargo {
    Worker(u64),
    Close,
}

/// One retained key.
#[derive(Clone, Debug)]
struct LedgerLine {
    name: u8,
    era: u64,
    /// The latest ticket this entry consumed.
    ticket: u64,
    stall: u64,
    exit: Option<LedgerExit>,
    place: LedgerPlace,
    cargo: VecDeque<LedgerCargo>,
}

impl LedgerLine {
    fn door(&self) -> LedgerDoor {
        ledger_door(ledger_deed(self.name, self.stall))
    }

    fn retired(&self, cause: directory::EntryRetirement) -> LedgerNotice {
        LedgerNotice::Retired {
            name: self.name,
            era: self.era,
            cause,
        }
    }

    fn interrupted(
        &self,
        ticket: u64,
        why: directory::WorkerChangeInterruption,
        worker: LedgerCustody,
    ) -> LedgerNotice {
        LedgerNotice::Interrupted {
            name: self.name,
            era: self.era,
            ticket,
            why,
            worker,
        }
    }

    fn stopped_early(&self, start: u64, badge: u64) -> LedgerNotice {
        self.interrupted(
            start,
            directory::WorkerChangeInterruption::ExplicitStop {
                operation: self.ticket,
            },
            LedgerCustody::Kept { badge },
        )
    }

    fn cancelled(
        &self,
        change: directory::WorkerChange,
        worker: LedgerCustody,
    ) -> Vec<LedgerNotice> {
        vec![
            LedgerNotice::Cancelled {
                name: self.name,
                era: self.era,
                ticket: self.ticket,
                change,
                worker,
            },
            self.retired(directory::EntryRetirement::Cancellation),
        ]
    }

    fn stop_finished(&self, ending: LedgerEnding) -> LedgerNotice {
        LedgerNotice::StopFinished {
            name: self.name,
            era: self.era,
            ticket: self.ticket,
            door: self.door(),
            ending,
        }
    }

    /// Order the proxy to shut down and keep the entry until that is settled and the proxy left.
    fn leave(&mut self, why: LedgerLeave) -> u64 {
        self.cargo.push_back(LedgerCargo::Close);
        self.place = LedgerPlace::Leaving {
            why,
            order: LedgerOrder::Unsettled,
        };
        self.stall
    }

    fn occupancy(&self) -> usize {
        match self.place {
            LedgerPlace::Sent { .. }
            | LedgerPlace::Leaving {
                why:
                    LedgerLeave::Owed {
                        input: LedgerInput::Unsettled | LedgerInput::Working,
                        ..
                    },
                ..
            } => 1,
            _ => 0,
        }
    }

    /// The notices that end a leaving entry, once nothing about it is outstanding.
    fn closing_notices(&self) -> Option<Vec<LedgerNotice>> {
        let LedgerPlace::Leaving { why, order } = self.place else {
            return None;
        };
        let exit = self.exit?;
        if let LedgerOrder::Unsettled = order {
            return None;
        }
        let (errand, claim, input) = match why {
            LedgerLeave::Plain(cause) => return Some(vec![self.retired(cause)]),
            LedgerLeave::Handed(change) => {
                return Some(self.cancelled(change, LedgerCustody::Returned));
            }
            LedgerLeave::Owed {
                errand,
                claim,
                input,
            } => (errand, claim, input),
        };
        let custody = match (input, exit.manner, errand.change) {
            (LedgerInput::Unsettled, _, _)
            | (LedgerInput::Working, LedgerManner::Graceful, directory::WorkerChange::Start) => {
                return None;
            }
            (LedgerInput::Working, _, _) => None,
            (LedgerInput::Refused, _, _) => Some(LedgerCustody::InputRefused),
            (LedgerInput::Told(tale), _, _) => Some(LedgerCustody::Told(tale)),
        };
        let interrupted = |why| {
            custody
                .map(|worker| self.interrupted(errand.ticket, why, worker))
                .into_iter()
        };
        let change = errand.change;
        Some(match claim {
            LedgerClaim::Caller => match custody {
                Some(worker) => self.cancelled(change, worker),
                None => vec![self.retired(directory::EntryRetirement::Cancellation)],
            },
            LedgerClaim::Stop => interrupted(directory::WorkerChangeInterruption::ExplicitStop {
                operation: self.ticket,
            })
            .chain(match order {
                LedgerOrder::Taken => Some(self.stop_finished(LedgerEnding::Clean(exit))),
                LedgerOrder::TurnedAway | LedgerOrder::Unsettled => None,
            })
            .chain([self.retired(directory::EntryRetirement::Stop)])
            .collect(),
            LedgerClaim::Closing => {
                interrupted(directory::WorkerChangeInterruption::SupervisorShutdown { change })
                    .chain([self.retired(directory::EntryRetirement::Shutdown)])
                    .collect()
            }
            LedgerClaim::Nobody => {
                interrupted(directory::WorkerChangeInterruption::ProxyStopped { change })
                    .chain([self.retired(directory::EntryRetirement::ProxyStopped)])
                    .collect()
            }
        })
    }
}

/// Where the supervisor's own shutdown stands.
#[derive(Clone, Copy, Debug)]
enum LedgerClosing {
    Serving,
    Untimed,
    TimerAsked,
    TimerSet,
    Forced,
}

/// The directory as plain lines. No line here is an index: every question is answered by
/// looking at all lines.
#[derive(Debug)]
struct LedgerModel {
    terms: LedgerTerms,
    lines: Vec<LedgerLine>,
    /// The name and ticket of each granted authority, in grant order.
    grants: Vec<(u8, u64)>,
    closing: LedgerClosing,
    eras: u64,
    tickets: u64,
    stalls: u64,
}

impl LedgerModel {
    fn open(terms: LedgerTerms) -> Self {
        Self {
            terms,
            lines: Vec::new(),
            grants: Vec::new(),
            closing: LedgerClosing::Serving,
            eras: 0,
            tickets: 0,
            stalls: 0,
        }
    }

    fn place_of(&self, name: u8) -> Option<usize> {
        self.lines.iter().position(|line| line.name == name)
    }

    fn place_of_stall(&self, stall: u64) -> Option<usize> {
        self.lines.iter().position(|line| line.stall == stall)
    }

    /// Whether a taken input leaves the supervisor running.
    fn course(&self) -> LedgerCourse {
        match (self.closing, self.lines.len()) {
            (LedgerClosing::Serving, _) => LedgerCourse::Continues,
            (_, 0) | (LedgerClosing::Forced, _) => LedgerCourse::Stops,
            _ => LedgerCourse::Continues,
        }
    }

    fn status(&self, name: u8) -> LedgerStatus {
        let Some(index) = self.place_of(name) else {
            return LedgerStatus::Unknown;
        };
        let line = &self.lines[index];
        match (self.closing, line.place) {
            (LedgerClosing::Serving, place) => match place {
                LedgerPlace::Unborn(LedgerWish::Serve { .. }) => LedgerStatus::CreatingProxy,
                LedgerPlace::Unborn(LedgerWish::Stop { .. }) | LedgerPlace::Stopping { .. } => {
                    LedgerStatus::Stopping
                }
                LedgerPlace::Unborn(LedgerWish::Withdraw) => LedgerStatus::Cancelling,
                LedgerPlace::Unborn(LedgerWish::Close | LedgerWish::CloseAfterStop) => {
                    LedgerStatus::Draining
                }
                LedgerPlace::Queued { errand, .. } => match errand.change {
                    directory::WorkerChange::Start => LedgerStatus::WaitingForStartup,
                    directory::WorkerChange::Replacement => LedgerStatus::Replacing,
                },
                LedgerPlace::Sent { errand, .. } => match errand.change {
                    directory::WorkerChange::Start => LedgerStatus::AwaitingProxy,
                    directory::WorkerChange::Replacement => LedgerStatus::Replacing,
                },
                LedgerPlace::Open {
                    tenant: LedgerTenant::Live(_),
                    ..
                } => LedgerStatus::Ready(line.door()),
                LedgerPlace::Open {
                    tenant: LedgerTenant::Gone(_),
                    ..
                } => LedgerStatus::Empty,
                LedgerPlace::Leaving { .. } => LedgerStatus::Retiring,
            },
            _ => LedgerStatus::Draining,
        }
    }

    /// Hand one free startup slot to the change that was admitted first.
    fn authorise(&mut self) -> Option<u64> {
        let occupied: usize = self.lines.iter().map(LedgerLine::occupancy).sum();
        if occupied >= self.terms.slots {
            return None;
        }
        let (_, index) = self
            .lines
            .iter()
            .enumerate()
            .filter_map(|(index, line)| match line.place {
                LedgerPlace::Queued { errand, .. } => Some((errand.ticket, index)),
                _ => None,
            })
            .min()?;
        let line = &mut self.lines[index];
        let LedgerPlace::Queued { errand, base } = line.place else {
            panic!("the chosen line is queued");
        };
        line.cargo.push_back(LedgerCargo::Worker(errand.badge));
        line.place = LedgerPlace::Sent {
            errand,
            base,
            input: LedgerInput::Unsettled,
        };
        Some(line.stall)
    }

    /// Remove a leaving line once it owes nothing, then hand out the slot it may have freed.
    fn close_then_authorise(&mut self, index: usize, seen: &mut LedgerSeen) {
        if let Some(notices) = self.lines[index].closing_notices() {
            seen.notices.extend(notices);
            drop(self.lines.remove(index));
        }
        seen.orders.extend(self.authorise());
    }

    fn start(&mut self, name: u8, badge: u64, serial: u64) -> LedgerSeen {
        let mut seen = ledger_quiet();
        let refusal = match (self.closing, self.place_of(name)) {
            (LedgerClosing::Serving, Some(_)) => Some(directory::StartRejection::AlreadyExists),
            (LedgerClosing::Serving, None) if self.lines.len() >= self.terms.rooms => {
                Some(directory::StartRejection::AtCapacity)
            }
            (LedgerClosing::Serving, None) => None,
            _ => Some(directory::StartRejection::ShuttingDown),
        };
        let outcome = match refusal {
            Some(reason) => LedgerGrant::Declined { badge, reason },
            None => {
                self.eras += 1;
                self.tickets += 1;
                self.stalls += 1;
                self.grants.push((name, self.tickets));
                self.lines.push(LedgerLine {
                    name,
                    era: self.eras,
                    ticket: self.tickets,
                    stall: self.stalls,
                    exit: None,
                    place: LedgerPlace::Unborn(LedgerWish::Serve { badge }),
                    cargo: VecDeque::new(),
                });
                seen.births.push(self.stalls);
                seen.watches.push(self.stalls);
                LedgerGrant::Granted
            }
        };
        seen.starts.push(LedgerReply {
            serial,
            name,
            outcome,
        });
        seen
    }

    fn replace(&mut self, name: u8, badge: u64, serial: u64) -> LedgerSeen {
        let mut seen = ledger_quiet();
        let admission = match (self.closing, self.place_of(name)) {
            (LedgerClosing::Serving, None) => Err(directory::ReplaceRejection::Unknown),
            (LedgerClosing::Serving, Some(index)) => match self.lines[index].place {
                LedgerPlace::Open { tenant, .. } => Ok((index, tenant)),
                _ => Err(directory::ReplaceRejection::Unavailable),
            },
            _ => Err(directory::ReplaceRejection::ShuttingDown),
        };
        let outcome = match admission {
            Err(reason) => LedgerGrant::Declined { badge, reason },
            Ok((index, tenant)) => {
                self.tickets += 1;
                self.grants.push((name, self.tickets));
                self.lines[index].ticket = self.tickets;
                self.lines[index].place = LedgerPlace::Queued {
                    errand: LedgerErrand {
                        change: directory::WorkerChange::Replacement,
                        ticket: self.tickets,
                        badge,
                    },
                    base: Some(tenant),
                };
                seen.orders.extend(self.authorise());
                LedgerGrant::Granted
            }
        };
        seen.replaces.push(LedgerReply {
            serial,
            name,
            outcome,
        });
        seen
    }

    fn stop(&mut self, name: u8, serial: u64) -> LedgerSeen {
        let mut seen = ledger_quiet();
        let outcome = self.stop_entry(name, &mut seen).map(|()| name);
        seen.stops.push(Answered { serial, outcome });
        seen
    }

    fn stop_entry(
        &mut self,
        name: u8,
        seen: &mut LedgerSeen,
    ) -> Result<(), directory::StopRejection<u8>> {
        let index = match (self.closing, self.place_of(name)) {
            (LedgerClosing::Serving, Some(index)) => index,
            (LedgerClosing::Serving, None) => {
                return Err(directory::StopRejection::Unknown { key: name });
            }
            _ => return Err(directory::StopRejection::ShuttingDown { key: name }),
        };
        let ticket = self.tickets + 1;
        let line = &mut self.lines[index];
        match line.place {
            LedgerPlace::Unborn(LedgerWish::Serve { badge }) => {
                line.place = LedgerPlace::Unborn(LedgerWish::Stop {
                    start: line.ticket,
                    badge,
                });
                line.ticket = ticket;
            }
            LedgerPlace::Queued {
                errand:
                    LedgerErrand {
                        change: directory::WorkerChange::Start,
                        badge,
                        ticket: start,
                    },
                ..
            } => {
                line.ticket = ticket;
                seen.notices.push(line.stopped_early(start, badge));
                line.cargo.push_back(LedgerCargo::Close);
                seen.orders.push(line.stall);
                line.place = LedgerPlace::Stopping {
                    restore: None,
                    order: LedgerOrder::Unsettled,
                };
            }
            LedgerPlace::Sent { errand, input, .. }
                if errand.change == directory::WorkerChange::Start =>
            {
                line.ticket = ticket;
                seen.orders.push(line.leave(LedgerLeave::Owed {
                    errand,
                    claim: LedgerClaim::Stop,
                    input,
                }));
            }
            LedgerPlace::Open { tenant, .. } => {
                line.ticket = ticket;
                line.cargo.push_back(LedgerCargo::Close);
                seen.orders.push(line.stall);
                line.place = LedgerPlace::Stopping {
                    restore: Some(tenant),
                    order: LedgerOrder::Unsettled,
                };
            }
            LedgerPlace::Unborn(LedgerWish::Stop { .. }) | LedgerPlace::Stopping { .. } => {
                return Err(directory::StopRejection::AlreadyStopping { key: name });
            }
            LedgerPlace::Unborn(_)
            | LedgerPlace::Queued { .. }
            | LedgerPlace::Sent { .. }
            | LedgerPlace::Leaving { .. } => {
                return Err(directory::StopRejection::Unavailable { key: name });
            }
        }
        self.tickets = ticket;
        Ok(())
    }

    fn cancel(&mut self, slot: usize, serial: u64) -> LedgerSeen {
        let (name, ticket) = self.grants[slot];
        let mut seen = ledger_quiet();
        let current = match self.closing {
            LedgerClosing::Serving => self
                .place_of(name)
                .filter(|&index| self.lines[index].ticket == ticket)
                .ok_or(LedgerReceipt::Stale),
            _ => Err(LedgerReceipt::Draining),
        };
        let outcome = match current {
            Err(receipt) => receipt,
            Ok(index) => self.cancel_entry(index, &mut seen),
        };
        seen.cancels.push(LedgerReply {
            serial,
            name,
            outcome,
        });
        seen
    }

    fn cancel_entry(&mut self, index: usize, seen: &mut LedgerSeen) -> LedgerReceipt {
        let before = self.status(self.lines[index].name);
        let line = &mut self.lines[index];
        match line.place {
            LedgerPlace::Unborn(LedgerWish::Serve { badge }) => {
                line.place = LedgerPlace::Unborn(LedgerWish::Withdraw);
                LedgerReceipt::Returned { badge }
            }
            LedgerPlace::Unborn(LedgerWish::Withdraw)
            | LedgerPlace::Open {
                last: LedgerLast::Withdrawn,
                ..
            }
            | LedgerPlace::Leaving {
                why:
                    LedgerLeave::Handed(_)
                    | LedgerLeave::Owed {
                        claim: LedgerClaim::Caller,
                        ..
                    },
                ..
            } => LedgerReceipt::Cancelled,
            LedgerPlace::Queued {
                errand,
                base: Some(tenant),
            } => {
                line.place = LedgerPlace::Open {
                    tenant,
                    last: LedgerLast::Withdrawn,
                };
                LedgerReceipt::Returned {
                    badge: errand.badge,
                }
            }
            LedgerPlace::Queued { errand, base: None } => {
                seen.orders
                    .push(line.leave(LedgerLeave::Handed(errand.change)));
                LedgerReceipt::Returned {
                    badge: errand.badge,
                }
            }
            LedgerPlace::Sent { errand, input, .. } => {
                seen.orders.push(line.leave(LedgerLeave::Owed {
                    errand,
                    claim: LedgerClaim::Caller,
                    input,
                }));
                LedgerReceipt::Pending(before)
            }
            LedgerPlace::Open {
                last: LedgerLast::Done,
                ..
            }
            | LedgerPlace::Leaving { .. } => LedgerReceipt::Committed(before),
            LedgerPlace::Unborn(_) | LedgerPlace::Stopping { .. } => {
                panic!("a stop consumed a later ticket than any authority names")
            }
        }
    }

    fn birth(&mut self, stall: u64, ruling: LedgerBirth, reason: CreationRejection) -> LedgerSeen {
        let mut seen = ledger_quiet();
        let index = self
            .place_of_stall(stall)
            .expect("an entry outlives the birth it asked for");
        let LedgerPlace::Unborn(wish) = self.lines[index].place else {
            panic!("the birth of this stall was settled before");
        };
        match ruling {
            LedgerBirth::Mislabel => {
                seen.verdict = LedgerVerdict::Returned;
            }
            LedgerBirth::Refuse => {
                let line = self.lines.remove(index);
                let (name, era) = (line.name, line.era);
                let finding = LedgerFinding::BirthRefused {
                    name,
                    era,
                    stall,
                    reason,
                };
                match wish {
                    LedgerWish::Serve { badge } => seen.notices.push(LedgerNotice::BirthRefused {
                        name,
                        era,
                        badge,
                        stall,
                        reason,
                    }),
                    wish => {
                        seen.notices.extend(ledger_unmet(&line, wish));
                        seen.findings.push(finding);
                    }
                }
                seen.findings
                    .extend(line.exit.map(LedgerFinding::StrayExit));
            }
            LedgerBirth::Commit => match self.lines[index].exit {
                Some(exit) => {
                    let line = self.lines.remove(index);
                    match wish {
                        LedgerWish::Serve { badge } => {
                            seen.notices.push(line.interrupted(
                                line.ticket,
                                directory::WorkerChangeInterruption::ProxyStopped {
                                    change: directory::WorkerChange::Start,
                                },
                                LedgerCustody::Kept { badge },
                            ));
                            seen.notices
                                .push(line.retired(directory::EntryRetirement::ProxyStopped));
                            seen.findings.push(LedgerFinding::StrayExit(exit));
                        }
                        LedgerWish::Stop { .. } | LedgerWish::CloseAfterStop => {
                            seen.notices.extend(ledger_unmet(&line, wish));
                            let retired = seen.notices.pop();
                            seen.notices
                                .push(line.stop_finished(LedgerEnding::Clean(exit)));
                            seen.notices.extend(retired);
                        }
                        LedgerWish::Withdraw | LedgerWish::Close => {
                            seen.notices.extend(ledger_unmet(&line, wish));
                        }
                    }
                }
                None => self.settle_in(index, wish, &mut seen),
            },
        }
        seen
    }

    /// The proxy of one entry exists: queue the start it was made for, or order it to leave.
    fn settle_in(&mut self, index: usize, wish: LedgerWish, seen: &mut LedgerSeen) {
        let line = &mut self.lines[index];
        match wish {
            LedgerWish::Serve { badge } => {
                line.place = LedgerPlace::Queued {
                    errand: LedgerErrand {
                        change: directory::WorkerChange::Start,
                        ticket: line.ticket,
                        badge,
                    },
                    base: None,
                };
                seen.orders.extend(self.authorise());
            }
            LedgerWish::Withdraw => {
                seen.orders
                    .push(line.leave(LedgerLeave::Handed(directory::WorkerChange::Start)));
            }
            LedgerWish::Close => {
                seen.orders
                    .push(line.leave(LedgerLeave::Plain(directory::EntryRetirement::Shutdown)));
            }
            LedgerWish::Stop { .. } | LedgerWish::CloseAfterStop => {
                if let LedgerWish::Stop { start, badge } = wish {
                    seen.notices.push(line.stopped_early(start, badge));
                }
                line.cargo.push_back(LedgerCargo::Close);
                line.place = LedgerPlace::Stopping {
                    restore: None,
                    order: LedgerOrder::Unsettled,
                };
                seen.orders.push(line.stall);
            }
        }
    }

    fn settle(
        &mut self,
        stall: u64,
        gate: LedgerGate,
        reason: ChildInputReason,
    ) -> (LedgerSeen, Option<LedgerReaction>) {
        let mut seen = ledger_quiet();
        let index = self
            .place_of_stall(stall)
            .expect("an entry outlives the operations it emitted");
        let line = &mut self.lines[index];
        let (name, era) = (line.name, line.era);
        let cargo = line
            .cargo
            .pop_front()
            .expect("an operation that was emitted");
        let reaction = match (gate, cargo) {
            (LedgerGate::Refuse, _) => None,
            (LedgerGate::Admit, LedgerCargo::Worker(badge)) => Some(LedgerReaction {
                hired: vec![badge],
                course: LedgerCourse::Continues,
            }),
            (LedgerGate::Admit, LedgerCargo::Close) => Some(LedgerReaction {
                hired: Vec::new(),
                course: LedgerCourse::Stops,
            }),
        };
        if gate == LedgerGate::Refuse {
            seen.findings.push(match cargo {
                LedgerCargo::Worker(_) => LedgerFinding::InputRefused {
                    name,
                    era,
                    stall,
                    reason,
                },
                LedgerCargo::Close => LedgerFinding::OrderRefused {
                    name,
                    era,
                    stall,
                    reason,
                },
            });
        }
        match (cargo, line.place) {
            (LedgerCargo::Worker(_), LedgerPlace::Sent { errand, base, .. }) => {
                match (gate, base) {
                    (LedgerGate::Admit, _) => {
                        line.place = LedgerPlace::Sent {
                            errand,
                            base,
                            input: LedgerInput::Working,
                        };
                    }
                    (LedgerGate::Refuse, None) => {
                        seen.notices
                            .push(LedgerNotice::StartInputRefused { name, era });
                        seen.orders.push(
                            line.leave(LedgerLeave::Plain(directory::EntryRetirement::StartFailed)),
                        );
                        seen.orders.extend(self.authorise());
                    }
                    (LedgerGate::Refuse, Some(tenant)) => {
                        line.place = LedgerPlace::Open {
                            tenant,
                            last: LedgerLast::Done,
                        };
                        seen.notices.push(LedgerNotice::ReliefInputRefused {
                            name,
                            era,
                            ticket: errand.ticket,
                        });
                        seen.orders.extend(self.authorise());
                    }
                }
            }
            (
                LedgerCargo::Worker(_),
                LedgerPlace::Leaving {
                    why: LedgerLeave::Owed { errand, claim, .. },
                    order,
                },
            ) => {
                line.place = LedgerPlace::Leaving {
                    why: LedgerLeave::Owed {
                        errand,
                        claim,
                        input: match gate {
                            LedgerGate::Admit => LedgerInput::Working,
                            LedgerGate::Refuse => LedgerInput::Refused,
                        },
                    },
                    order,
                };
                self.close_then_authorise(index, &mut seen);
            }
            (LedgerCargo::Close, LedgerPlace::Stopping { restore, .. }) => match gate {
                LedgerGate::Admit => {
                    line.place = LedgerPlace::Stopping {
                        restore,
                        order: LedgerOrder::Taken,
                    };
                    if let Some(exit) = line.exit {
                        self.finish_stop(index, exit, &mut seen);
                    }
                }
                LedgerGate::Refuse => {
                    seen.notices.push(line.stop_finished(LedgerEnding::Refused {
                        reason,
                        exit: line.exit,
                    }));
                    match (line.exit, restore) {
                        (Some(_), _) => {
                            seen.notices
                                .push(line.retired(directory::EntryRetirement::Stop));
                            drop(self.lines.remove(index));
                        }
                        (None, Some(tenant)) => {
                            line.place = LedgerPlace::Open {
                                tenant,
                                last: LedgerLast::Done,
                            };
                        }
                        (None, None) => {
                            line.place = LedgerPlace::Leaving {
                                why: LedgerLeave::Plain(directory::EntryRetirement::Stop),
                                order: LedgerOrder::TurnedAway,
                            };
                        }
                    }
                }
            },
            (LedgerCargo::Close, LedgerPlace::Leaving { why, .. }) => {
                let order = match gate {
                    LedgerGate::Admit => LedgerOrder::Taken,
                    LedgerGate::Refuse => LedgerOrder::TurnedAway,
                };
                if let (
                    LedgerGate::Refuse,
                    LedgerLeave::Owed {
                        claim: LedgerClaim::Stop,
                        ..
                    },
                ) = (gate, why)
                {
                    seen.notices.push(line.stop_finished(LedgerEnding::Refused {
                        reason,
                        exit: line.exit,
                    }));
                }
                line.place = LedgerPlace::Leaving { why, order };
                self.close_then_authorise(index, &mut seen);
            }
            (cargo, place) => panic!("no operation {cargo:?} is outstanding in {place:?}"),
        }
        (seen, reaction)
    }

    fn finish_stop(&mut self, index: usize, exit: LedgerExit, seen: &mut LedgerSeen) {
        let line = self.lines.remove(index);
        seen.notices
            .push(line.stop_finished(LedgerEnding::Clean(exit)));
        seen.notices
            .push(line.retired(directory::EntryRetirement::Stop));
    }

    fn report(&mut self, stall: u64, tale: LedgerTale, tick: u64) -> LedgerSeen {
        let mut seen = ledger_quiet();
        let stray = LedgerFinding::StrayReport { stall, tale, tick };
        let Some(index) = self.place_of_stall(stall) else {
            seen.findings.push(stray);
            return seen;
        };
        let policy = self.terms.policy;
        let line = &mut self.lines[index];
        let (name, era, ticket, door) = (line.name, line.era, line.ticket, line.door());
        match (line.place, tale) {
            (
                LedgerPlace::Sent {
                    base: None,
                    input: LedgerInput::Working,
                    ..
                },
                LedgerTale::Opened { hand },
            ) => {
                line.place = LedgerPlace::Open {
                    tenant: LedgerTenant::Live(hand),
                    last: LedgerLast::Done,
                };
                seen.notices.push(LedgerNotice::Started {
                    name,
                    era,
                    ticket,
                    door,
                });
                seen.orders.extend(self.authorise());
            }
            (
                LedgerPlace::Sent {
                    base: None,
                    input: LedgerInput::Working,
                    ..
                },
                LedgerTale::OpeningFailed { .. },
            ) => {
                seen.notices.push(LedgerNotice::StartFailed {
                    name,
                    era,
                    ticket,
                    tale,
                });
                seen.orders
                    .push(line.leave(LedgerLeave::Plain(directory::EntryRetirement::StartFailed)));
                seen.orders.extend(self.authorise());
            }
            (
                LedgerPlace::Sent {
                    errand,
                    base: Some(LedgerTenant::Live(serving)),
                    input,
                },
                LedgerTale::Departed { hand, .. },
            ) if serving == hand => {
                line.place = LedgerPlace::Sent {
                    errand,
                    base: Some(LedgerTenant::Gone(hand)),
                    input,
                };
            }
            (
                LedgerPlace::Queued {
                    errand,
                    base: Some(LedgerTenant::Live(serving)),
                },
                LedgerTale::Departed { hand, .. },
            ) if serving == hand => {
                line.place = LedgerPlace::Queued {
                    errand,
                    base: Some(LedgerTenant::Gone(hand)),
                };
            }
            (
                LedgerPlace::Sent {
                    base: Some(tenant),
                    input: LedgerInput::Working,
                    ..
                },
                LedgerTale::Relieved { replaces, hand },
            ) if tenant.hand() == replaces => {
                line.place = LedgerPlace::Open {
                    tenant: LedgerTenant::Live(hand),
                    last: LedgerLast::Done,
                };
                seen.notices.push(LedgerNotice::Replaced {
                    name,
                    era,
                    ticket,
                    door,
                });
                seen.orders.extend(self.authorise());
            }
            (
                LedgerPlace::Sent {
                    base: Some(tenant),
                    input: LedgerInput::Working,
                    ..
                },
                LedgerTale::ReliefFailed {
                    replaces,
                    badge,
                    rest,
                },
            ) if tenant.hand() == replaces => {
                line.place = LedgerPlace::Open {
                    tenant: LedgerTenant::Gone(replaces),
                    last: LedgerLast::Done,
                };
                seen.notices.push(LedgerNotice::ReliefFailed {
                    name,
                    era,
                    ticket,
                    badge,
                    rest,
                });
                seen.orders.extend(self.authorise());
            }
            (
                LedgerPlace::Open {
                    tenant: LedgerTenant::Live(serving),
                    last,
                },
                LedgerTale::Departed { hand, rest },
            ) if serving == hand => {
                seen.notices.push(LedgerNotice::WorkerLeft {
                    name,
                    era,
                    hand,
                    rest,
                    policy,
                });
                match policy {
                    directory::UnexpectedExit::KeepEmpty => {
                        line.place = LedgerPlace::Open {
                            tenant: LedgerTenant::Gone(hand),
                            last,
                        };
                    }
                    directory::UnexpectedExit::Retire => seen.orders.push(line.leave(
                        LedgerLeave::Plain(directory::EntryRetirement::UnexpectedWorkerStopped),
                    )),
                }
            }
            (
                LedgerPlace::Leaving {
                    why:
                        LedgerLeave::Owed {
                            errand,
                            claim,
                            input: LedgerInput::Working,
                        },
                    order,
                },
                LedgerTale::Opened { .. }
                | LedgerTale::OpeningFailed { .. }
                | LedgerTale::Relieved { .. }
                | LedgerTale::ReliefFailed { .. },
            ) => {
                line.place = LedgerPlace::Leaving {
                    why: LedgerLeave::Owed {
                        errand,
                        claim,
                        input: LedgerInput::Told(tale),
                    },
                    order,
                };
                self.close_then_authorise(index, &mut seen);
            }
            _ => seen.findings.push(stray),
        }
        seen
    }

    fn exit(&mut self, exit: LedgerExit) -> LedgerSeen {
        let mut seen = ledger_quiet();
        let Some(index) = self
            .place_of_stall(exit.stall)
            .filter(|&index| self.lines[index].exit.is_none())
        else {
            seen.findings.push(LedgerFinding::StrayExit(exit));
            return seen;
        };
        let line = &mut self.lines[index];
        match line.place {
            LedgerPlace::Unborn(_)
            | LedgerPlace::Stopping {
                order: LedgerOrder::Unsettled,
                ..
            } => line.exit = Some(exit),
            LedgerPlace::Stopping { .. } => self.finish_stop(index, exit, &mut seen),
            LedgerPlace::Leaving { .. } => {
                line.exit = Some(exit);
                self.close_then_authorise(index, &mut seen);
            }
            LedgerPlace::Sent {
                errand,
                input: LedgerInput::Unsettled,
                ..
            } => {
                seen.findings.push(LedgerFinding::StrayExit(exit));
                line.exit = Some(exit);
                line.place = LedgerPlace::Leaving {
                    why: LedgerLeave::Owed {
                        errand,
                        claim: LedgerClaim::Nobody,
                        input: LedgerInput::Unsettled,
                    },
                    order: LedgerOrder::TurnedAway,
                };
            }
            LedgerPlace::Queued { errand, .. } => {
                seen.findings.push(LedgerFinding::StrayExit(exit));
                seen.notices.push(line.interrupted(
                    errand.ticket,
                    directory::WorkerChangeInterruption::ProxyStopped {
                        change: errand.change,
                    },
                    LedgerCustody::Kept {
                        badge: errand.badge,
                    },
                ));
                self.orphan(index, &mut seen);
            }
            LedgerPlace::Open { .. } | LedgerPlace::Sent { .. } => {
                seen.findings.push(LedgerFinding::StrayExit(exit));
                self.orphan(index, &mut seen);
            }
        }
        seen
    }

    fn orphan(&mut self, index: usize, seen: &mut LedgerSeen) {
        let line = self.lines.remove(index);
        seen.notices
            .push(line.retired(directory::EntryRetirement::ProxyStopped));
        seen.orders.extend(self.authorise());
    }

    fn shut_down(&mut self) -> LedgerSeen {
        let mut seen = ledger_quiet();
        let LedgerClosing::Serving = self.closing else {
            return seen;
        };
        self.closing = match self.terms.drain {
            ActorDrainPolicy::WaitForActorGraph => LedgerClosing::Untimed,
            ActorDrainPolicy::RetireActorGraphAfter { deadline: after } => {
                seen.timers.push(after);
                LedgerClosing::TimerAsked
            }
        };
        let closing = |change| directory::WorkerChangeInterruption::SupervisorShutdown { change };
        for line in &mut self.lines {
            match line.place {
                LedgerPlace::Unborn(LedgerWish::Serve { badge }) => {
                    seen.notices.push(line.interrupted(
                        line.ticket,
                        closing(directory::WorkerChange::Start),
                        LedgerCustody::Kept { badge },
                    ));
                    line.place = LedgerPlace::Unborn(LedgerWish::Close);
                }
                LedgerPlace::Unborn(LedgerWish::Stop { start, badge }) => {
                    seen.notices.push(line.stopped_early(start, badge));
                    line.place = LedgerPlace::Unborn(LedgerWish::CloseAfterStop);
                }
                LedgerPlace::Queued { errand, .. } => {
                    seen.notices.push(line.interrupted(
                        errand.ticket,
                        closing(errand.change),
                        LedgerCustody::Kept {
                            badge: errand.badge,
                        },
                    ));
                    seen.orders
                        .push(line.leave(LedgerLeave::Plain(directory::EntryRetirement::Shutdown)));
                }
                LedgerPlace::Sent { errand, input, .. } => {
                    seen.orders.push(line.leave(LedgerLeave::Owed {
                        errand,
                        claim: LedgerClaim::Closing,
                        input,
                    }));
                }
                LedgerPlace::Open { .. } => seen
                    .orders
                    .push(line.leave(LedgerLeave::Plain(directory::EntryRetirement::Shutdown))),
                LedgerPlace::Unborn(_)
                | LedgerPlace::Stopping { .. }
                | LedgerPlace::Leaving { .. } => {}
            }
        }
        seen
    }

    /// The complete lawful answer to one input.
    fn expect(&mut self, cue: &LedgerCue) -> (LedgerSeen, Option<LedgerReaction>) {
        let returned = || LedgerSeen {
            verdict: LedgerVerdict::Returned,
            ..ledger_quiet()
        };
        let (mut seen, reaction) = match *cue {
            LedgerCue::Depart { .. } => return (ledger_quiet(), None),
            LedgerCue::Settle {
                stall,
                gate,
                reason,
            } => self.settle(stall, gate, reason),
            LedgerCue::Start {
                name,
                badge,
                serial,
                ..
            } => (self.start(name, badge, serial), None),
            LedgerCue::Replace {
                name,
                badge,
                serial,
                ..
            } => (self.replace(name, badge, serial), None),
            LedgerCue::Stop { name, serial } => (self.stop(name, serial), None),
            LedgerCue::Cancel { slot, serial } => (self.cancel(slot, serial), None),
            LedgerCue::Birth {
                stall,
                ruling,
                reason,
                deed,
            } => {
                assert_eq!(
                    deed.issue, stall,
                    "the host places each proxy by its own stall"
                );
                (self.birth(stall, ruling, reason), None)
            }
            LedgerCue::Report { stall, tale, tick } => (self.report(stall, tale, tick), None),
            LedgerCue::Exit { exit } => (self.exit(exit), None),
            LedgerCue::Shutdown => (self.shut_down(), None),
            LedgerCue::Timer(gate) => match (self.closing, gate) {
                (LedgerClosing::TimerAsked, LedgerGate::Admit) => {
                    self.closing = LedgerClosing::TimerSet;
                    (ledger_quiet(), None)
                }
                (LedgerClosing::TimerAsked, LedgerGate::Refuse) => {
                    self.closing = LedgerClosing::Forced;
                    (ledger_quiet(), None)
                }
                _ => (returned(), None),
            },
            LedgerCue::Deadline => match self.closing {
                LedgerClosing::TimerSet => {
                    self.closing = LedgerClosing::Forced;
                    (ledger_quiet(), None)
                }
                _ => (returned(), None),
            },
        };
        if seen.verdict == LedgerVerdict::Taken {
            seen.course = self.course();
        }
        (seen, reaction)
    }
}

/// The notices of an entry whose proxy will never serve, for what had been asked of it.
fn ledger_unmet(line: &LedgerLine, wish: LedgerWish) -> Vec<LedgerNotice> {
    match wish {
        LedgerWish::Stop { start, badge } => vec![
            line.stopped_early(start, badge),
            line.retired(directory::EntryRetirement::Stop),
        ],
        LedgerWish::CloseAfterStop => vec![line.retired(directory::EntryRetirement::Stop)],
        LedgerWish::Withdraw => {
            line.cancelled(directory::WorkerChange::Start, LedgerCustody::Returned)
        }
        LedgerWish::Close => vec![line.retired(directory::EntryRetirement::Shutdown)],
        LedgerWish::Serve { .. } => panic!("a served start has its own notices"),
    }
}

// ---------------------------------------------------------------------------------------------
// Dynamic supervisor: the real directory beside its model
// ---------------------------------------------------------------------------------------------

struct LedgerBench {
    host: LedgerHost,
    model: LedgerModel,
    trace: Vec<LedgerMove>,
}

impl LedgerBench {
    fn open(terms: LedgerTerms) -> Self {
        Self {
            host: LedgerHost::open(terms),
            model: LedgerModel::open(terms),
            trace: Vec::new(),
        }
    }

    /// Give both sides one step, compare every lane, then compare the status of every key.
    fn offer(&mut self, step: LedgerMove, rigor: LedgerRigor) -> Option<LedgerSeen> {
        let cue = self.host.cue(step, rigor)?;
        self.trace.push(step);
        let (observed, reaction) = self.host.enact(&cue);
        let (expected, expected_reaction) = self.model.expect(&cue);
        let (observed, expected) = match step {
            LedgerMove::Shutdown => (observed.arranged(), expected.arranged()),
            _ => (observed, expected),
        };
        assert_eq!(observed, expected, "lanes after {:?}", self.trace);
        assert_eq!(
            reaction, expected_reaction,
            "the proxy's reaction after {:?}",
            self.trace
        );
        for name in self.host.names() {
            let observed = self.host.query(name);
            let expected = LedgerSeen {
                course: self.model.course(),
                queries: vec![LedgerReply {
                    serial: LEDGER_SWEEP,
                    name,
                    outcome: self.model.status(name),
                }],
                ..ledger_quiet()
            };
            assert_eq!(observed, expected, "status after {:?}", self.trace);
        }
        Some(observed)
    }

    /// A step of a written scenario.
    fn play(&mut self, step: LedgerMove) -> LedgerSeen {
        self.offer(step, LedgerRigor::Scripted)
            .unwrap_or_else(|| panic!("no interpreter gives {step:?} after {:?}", self.trace))
    }

    fn play_all(&mut self, steps: &[LedgerMove]) {
        for step in steps {
            drop(self.play(*step));
        }
    }

    /// Start one key and bring its worker up.
    fn serve(&mut self, name: u8) {
        self.play_all(&[
            LedgerMove::Start(name, LedgerTemper::Sound),
            LedgerMove::Birth(name, LedgerBirth::Commit),
            LedgerMove::Settle(name, LedgerGate::Admit),
            LedgerMove::Report(name),
        ]);
    }

    /// What the interpreter still owes the key's current proxy.
    fn owed(&self, name: u8) -> Option<LedgerMove> {
        let booth = &self.host.stalls[self.host.current(name)?];
        let (queued, told) = (booth.queue.len(), booth.outbox.len());
        match (&booth.cradle, queued, told, booth.told) {
            (LedgerCradle::Asked(_), ..) => Some(LedgerMove::Birth(name, LedgerBirth::Commit)),
            (LedgerCradle::Running(_), 1.., ..) => {
                Some(LedgerMove::Settle(name, LedgerGate::Admit))
            }
            (_, 1.., ..) => Some(LedgerMove::Settle(name, LedgerGate::Refuse)),
            (_, 0, 1.., _) => Some(LedgerMove::Report(name)),
            (LedgerCradle::Ended, 0, 0, LedgerTold::Silent) => {
                Some(LedgerMove::Exit(name, LedgerManner::Graceful))
            }
            (LedgerCradle::Running(_), 0, 0, LedgerTold::Silent)
                if self.model.place_of(name).is_some() =>
            {
                Some(LedgerMove::Exit(name, LedgerManner::Abrupt))
            }
            _ => None,
        }
    }

    /// Ask for shutdown and answer everything outstanding; the supervisor must then stop.
    fn close(mut self) {
        let mut course = self.play(LedgerMove::Shutdown).course;
        let mut names = self.host.names();
        names.pop();
        while course == LedgerCourse::Continues {
            let step = names
                .iter()
                .find_map(|name| self.owed(*name))
                .unwrap_or_else(|| {
                    panic!("a closing supervisor waits for nothing: {:?}", self.trace)
                });
            course = self.play(step).course;
        }
        assert_eq!(
            self.model.lines.len(),
            0,
            "a graceful close leaves no entry behind"
        );
    }
}

/// Every order in which `names` can be arranged.
fn ledger_orders(names: &[u8]) -> Vec<Vec<u8>> {
    match names {
        [] => vec![Vec::new()],
        _ => names
            .iter()
            .flat_map(|first| {
                let rest: Vec<u8> = names.iter().copied().filter(|name| name != first).collect();
                ledger_orders(&rest).into_iter().map(move |mut order| {
                    order.insert(0, *first);
                    order
                })
            })
            .collect(),
    }
}

// ---------------------------------------------------------------------------------------------
// Dynamic supervisor: startup slots and capacity
// ---------------------------------------------------------------------------------------------

/// `docs/actor-laws/dynamic-supervisor.md`: "After every occupancy release, waiting
/// starts/replacements issue in increasing `OperationCorrelation` up to the positive limit."
///
/// Every admission order of four keys meets every slot count. Proxies are born in the reverse
/// order, so neither the key nor the birth order can stand in for the admission order.
#[test]
fn dynamic_waiting_starts_take_freed_slots_in_admission_order() {
    for admitted in ledger_orders(&[1, 2, 3, 4]) {
        for slots in 1..=3 {
            let mut bench = LedgerBench::open(ledger_terms(4, slots));
            for name in &admitted {
                drop(bench.play(LedgerMove::Start(*name, LedgerTemper::Sound)));
            }
            let mut authorised = Vec::new();
            for name in admitted.iter().rev() {
                authorised.extend(
                    bench
                        .play(LedgerMove::Birth(*name, LedgerBirth::Commit))
                        .orders,
                );
            }
            assert_eq!(
                authorised,
                (0..slots)
                    .map(|back| 4 - u64::try_from(back).expect("a small count"))
                    .collect::<Vec<_>>(),
                "the first proxies to exist take the free slots"
            );
            let mut released = Vec::new();
            let mut next = 0;
            while next < authorised.len() {
                let stall = authorised[next];
                let name = admitted[ledger_index(stall)];
                drop(bench.play(LedgerMove::Settle(name, LedgerGate::Admit)));
                let freed = bench.play(LedgerMove::Report(name)).orders;
                released.extend(freed.iter().copied());
                authorised.extend(freed);
                next += 1;
            }
            assert_eq!(
                released,
                (1..=4 - u64::try_from(slots).expect("a small count")).collect::<Vec<_>>(),
                "each freed slot goes to the earliest waiting admission"
            );
            bench.close();
        }
    }
}

/// A replacement waits in the same line as the starts that were admitted before and after it.
#[test]
fn dynamic_a_replacement_waits_in_line_with_starts() {
    let mut bench = LedgerBench::open(ledger_terms(5, 1));
    bench.serve(9);
    bench.play_all(&[
        LedgerMove::Start(5, LedgerTemper::Sound),
        LedgerMove::Birth(5, LedgerBirth::Commit),
        LedgerMove::Start(7, LedgerTemper::Sound),
        LedgerMove::Birth(7, LedgerBirth::Commit),
        LedgerMove::Replace(9, LedgerTemper::Sound),
        LedgerMove::Start(1, LedgerTemper::Sound),
        LedgerMove::Birth(1, LedgerBirth::Commit),
        LedgerMove::Settle(5, LedgerGate::Admit),
    ]);
    assert_eq!(
        bench.play(LedgerMove::Report(5)).orders,
        [3],
        "key 7 is next"
    );
    drop(bench.play(LedgerMove::Settle(7, LedgerGate::Refuse)));
    assert_eq!(
        bench.model.status(9),
        LedgerStatus::Replacing,
        "the replacement was authorised by the refused start"
    );
    drop(bench.play(LedgerMove::Settle(9, LedgerGate::Admit)));
    assert_eq!(
        bench.play(LedgerMove::Report(9)).orders,
        Vec::<u64>::new(),
        "the predecessor's departure frees no slot"
    );
    assert_eq!(
        bench.play(LedgerMove::Report(9)).orders,
        [4],
        "the finished replacement hands its slot to the last start"
    );
    bench.close();
}

/// A change that leaves the line must not be given a slot later.
#[test]
fn dynamic_a_withdrawn_waiting_change_never_takes_a_slot() {
    let withdrawals = [
        vec![LedgerMove::Cancel(1)],
        vec![LedgerMove::Stop(2)],
        vec![LedgerMove::Exit(2, LedgerManner::Abrupt)],
    ];
    for withdrawal in withdrawals {
        let mut bench = LedgerBench::open(ledger_terms(4, 1));
        for name in 1..=3 {
            bench.play_all(&[
                LedgerMove::Start(name, LedgerTemper::Sound),
                LedgerMove::Birth(name, LedgerBirth::Commit),
            ]);
        }
        bench.play_all(&withdrawal);
        drop(bench.play(LedgerMove::Settle(1, LedgerGate::Admit)));
        assert_eq!(
            bench.play(LedgerMove::Report(1)).orders,
            [3],
            "the freed slot passes over the withdrawn start of key 2"
        );
        bench.close();
    }
}

/// "The configured positive entry limit bounds every retained entry, including entries still
/// creating, cancelling, draining, or retiring."
#[test]
fn dynamic_every_retained_entry_counts_against_the_capacity() {
    let holds: [&[LedgerMove]; 6] = [
        &[],
        &[LedgerMove::Cancel(0)],
        &[LedgerMove::Stop(1)],
        &[LedgerMove::Birth(1, LedgerBirth::Commit)],
        &[
            LedgerMove::Birth(1, LedgerBirth::Commit),
            LedgerMove::Cancel(0),
        ],
        &[
            LedgerMove::Birth(1, LedgerBirth::Commit),
            LedgerMove::Settle(1, LedgerGate::Refuse),
        ],
    ];
    for rooms in 1..=3_u8 {
        for hold in holds {
            let mut bench = LedgerBench::open(ledger_terms(usize::from(rooms), 2));
            for name in 1..=rooms {
                drop(bench.play(LedgerMove::Start(name, LedgerTemper::Sound)));
            }
            bench.play_all(hold);
            let surplus = bench.play(LedgerMove::Start(rooms + 1, LedgerTemper::Sound));
            let duplicate = bench.play(LedgerMove::Start(rooms, LedgerTemper::Sound));
            assert_eq!(
                (sole(surplus.starts).outcome, sole(duplicate.starts).outcome),
                (
                    LedgerGrant::Declined {
                        badge: u64::from(rooms) + 1,
                        reason: directory::StartRejection::AtCapacity,
                    },
                    LedgerGrant::Declined {
                        badge: u64::from(rooms) + 2,
                        reason: directory::StartRejection::AlreadyExists,
                    },
                ),
                "a full directory returns the worker; a retained key is named first"
            );
            bench.close();
        }
    }
}

/// A refused birth and a finished stop each free exactly one room, under a fresh generation.
#[test]
fn dynamic_a_vacated_room_is_let_under_a_fresh_generation() {
    let mut bench = LedgerBench::open(ledger_terms(1, 1));
    for era in 1..=4_u64 {
        drop(bench.play(LedgerMove::Start(1, LedgerTemper::Sound)));
        let notices = match era % 2 {
            0 => {
                bench.play_all(&[
                    LedgerMove::Birth(1, LedgerBirth::Commit),
                    LedgerMove::Settle(1, LedgerGate::Admit),
                    LedgerMove::Report(1),
                    LedgerMove::Stop(1),
                    LedgerMove::Settle(1, LedgerGate::Admit),
                ]);
                bench
                    .play(LedgerMove::Exit(1, LedgerManner::Graceful))
                    .notices
            }
            _ => {
                bench
                    .play(LedgerMove::Birth(1, LedgerBirth::Refuse))
                    .notices
            }
        };
        let eras: Vec<u64> = notices
            .iter()
            .map(|notice| match notice {
                LedgerNotice::BirthRefused { era, .. }
                | LedgerNotice::StopFinished { era, .. }
                | LedgerNotice::Retired { era, .. } => *era,
                other => panic!("an unexpected notice: {other:?}"),
            })
            .collect();
        assert_eq!(eras, vec![era; notices.len()]);
        assert_eq!(bench.model.status(1), LedgerStatus::Unknown);
    }
    bench.close();
}

// ---------------------------------------------------------------------------------------------
// Dynamic supervisor: cancel authority
// ---------------------------------------------------------------------------------------------

/// "An older, removed-generation, foreign, or never-issued authority returns
/// `CancellationReceipt::Stale` without mutation."
///
/// The key is reused, so the old authority names a key that exists again.
#[test]
fn dynamic_an_authority_of_a_removed_generation_cannot_cancel_its_successor() {
    let mut bench = LedgerBench::open(ledger_terms(2, 1));
    bench.play_all(&[
        LedgerMove::Start(1, LedgerTemper::Sound),
        LedgerMove::Birth(1, LedgerBirth::Refuse),
        LedgerMove::Start(1, LedgerTemper::Sound),
    ]);
    let stale = bench.play(LedgerMove::Cancel(0));
    assert_eq!(sole(stale.cancels).outcome, LedgerReceipt::Stale);
    let current = bench.play(LedgerMove::Cancel(1));
    assert_eq!(
        sole(current.cancels).outcome,
        LedgerReceipt::Returned { badge: 2 },
        "the stale attempt left the current worker in place"
    );
    bench.close();
}

/// "When a new operation is accepted, the prior terminal record retires."
#[test]
fn dynamic_a_later_operation_supersedes_an_earlier_authority() {
    let later = [
        LedgerMove::Replace(1, LedgerTemper::Sound),
        LedgerMove::Stop(1),
    ];
    for change in later {
        let mut bench = LedgerBench::open(ledger_terms(2, 1));
        bench.serve(1);
        let committed = bench.play(LedgerMove::Cancel(0));
        assert_eq!(
            sole(committed.cancels).outcome,
            LedgerReceipt::Committed(LedgerStatus::Ready(ledger_door(ledger_deed(1, 1)))),
        );
        drop(bench.play(change));
        let superseded = bench.play(LedgerMove::Cancel(0));
        assert_eq!(sole(superseded.cancels).outcome, LedgerReceipt::Stale);
        bench.close();
    }
}

/// A cancelled replacement is remembered as cancelled, and the predecessor keeps serving.
#[test]
fn dynamic_a_cancelled_replacement_restores_the_serving_worker() {
    let mut bench = LedgerBench::open(ledger_terms(3, 1));
    bench.serve(1);
    bench.play_all(&[
        LedgerMove::Start(2, LedgerTemper::Sound),
        LedgerMove::Birth(2, LedgerBirth::Commit),
        LedgerMove::Replace(1, LedgerTemper::Sound),
    ]);
    let receipts: Vec<LedgerReceipt> = (0..2)
        .map(|_| sole(bench.play(LedgerMove::Cancel(2)).cancels).outcome)
        .collect();
    assert_eq!(
        receipts,
        [
            LedgerReceipt::Returned { badge: 3 },
            LedgerReceipt::Cancelled
        ]
    );
    assert_eq!(
        bench.model.status(1),
        LedgerStatus::Ready(ledger_door(ledger_deed(1, 1)))
    );
    drop(bench.play(LedgerMove::Settle(2, LedgerGate::Admit)));
    assert_eq!(
        bench.play(LedgerMove::Report(2)).orders,
        Vec::<u64>::new(),
        "the cancelled replacement holds no place in line"
    );
    bench.close();
}

/// "An older, removed-generation, foreign, or never-issued authority returns
/// `CancellationReceipt::Stale` without mutation." (`docs/actor-laws/dynamic-supervisor.md`)
///
/// Two supervisors each accept one start of the same key. The authority that the first one
/// issued says nothing about the second one's worker.
#[test]
fn dynamic_an_authority_issued_by_another_supervisor_is_stale() {
    let [mut lender, mut target] = [0, 1].map(|_| LedgerHost::open(ledger_terms(2, 1)));
    for host in [&mut lender, &mut target] {
        let cue = host
            .cue(
                LedgerMove::Start(1, LedgerTemper::Sound),
                LedgerRigor::Scripted,
            )
            .expect("a start can always be asked");
        let (granted, _) = host.enact(&cue);
        assert_eq!(sole(granted.starts).outcome, LedgerGrant::Granted);
    }
    let foreign = lender.surrender(0);
    let slot = target.adopt(foreign);
    let cue = target
        .cue(LedgerMove::Cancel(slot), LedgerRigor::Scripted)
        .expect("the adopted authority is in the wallet");
    let (answered, _) = target.enact(&cue);
    assert_eq!(
        sole(answered.cancels).outcome,
        LedgerReceipt::Stale,
        "a foreign authority cannot take this supervisor's worker"
    );
    let after = target.query(1);
    assert_eq!(sole(after.queries).outcome, LedgerStatus::CreatingProxy);
}

/// A foreign authority changes nothing where it is presented, comes back whole, and still works
/// where it was issued. That holds in every phase a change can be in, and however often the reply
/// channel was selected before the supervisor started.
#[test]
fn dynamic_a_stale_foreign_authority_still_serves_its_issuer() {
    let sound = LedgerTemper::Sound;
    let served = [
        LedgerMove::Start(1, sound),
        LedgerMove::Birth(1, LedgerBirth::Commit),
        LedgerMove::Settle(1, LedgerGate::Admit),
        LedgerMove::Report(1),
        LedgerMove::Replace(1, sound),
        LedgerMove::Settle(1, LedgerGate::Admit),
    ];
    for reached in 1..=served.len() {
        let terms = ledger_terms(2, 1);
        let reselected = directory::new(ledger_config(terms))
            .with_replies::<SlipReplies>()
            .with_replies::<EstablishedReplies>()
            .with_replies::<SlipReplies>();
        let mut control = LedgerHost::open(terms);
        let mut lender = LedgerHost::open(terms);
        let mut target = LedgerHost::raise(reselected);
        for host in [&mut control, &mut lender, &mut target] {
            for step in &served[..reached] {
                drop(host.give(*step));
            }
        }
        let latest = control.wallet.len() - 1;
        let due = sole(control.give(LedgerMove::Cancel(latest)).cancels).outcome;
        assert_ne!(due, LedgerReceipt::Stale);

        let lent = target.adopt(lender.surrender(latest));
        let before = target.query(1);
        let refused = target.give(LedgerMove::Cancel(lent));
        let answer = sole(refused.cancels.clone());
        assert_eq!((answer.name, answer.outcome), (1, LedgerReceipt::Stale));
        assert_eq!(
            refused,
            LedgerSeen {
                cancels: refused.cancels.clone(),
                ..ledger_quiet()
            },
            "a stale cancellation only answers"
        );
        assert_eq!(target.query(1), before);

        let home = lender.adopt(target.surrender(lent));
        for (host, slot) in [(&mut lender, home), (&mut target, latest)] {
            let honoured = sole(host.give(LedgerMove::Cancel(slot)).cancels);
            assert_eq!(honoured.outcome, due, "after {reached} steps");
        }

        let late = target.adopt(lender.surrender(home));
        assert_eq!(
            target.give(LedgerMove::Shutdown).course,
            LedgerCourse::Continues
        );
        assert_eq!(
            sole(target.give(LedgerMove::Cancel(late)).cancels).outcome,
            LedgerReceipt::Draining
        );
    }
}

// ---------------------------------------------------------------------------------------------
// Dynamic supervisor: births and exits
// ---------------------------------------------------------------------------------------------

/// "Stale, duplicate, foreign, wrong-generation, wrong-operation, wrong-kind, and contradictory
/// inputs cannot mutate a current entry."
///
/// A settlement that names the right creation with a replacement kind is returned whole in every
/// creation phase, with and without a buffered exit, and the real settlement still decides.
#[test]
fn dynamic_a_birth_settlement_of_the_wrong_kind_changes_nothing() {
    let asked: [&[LedgerMove]; 5] = [
        &[],
        &[LedgerMove::Stop(1)],
        &[LedgerMove::Cancel(0)],
        &[LedgerMove::Shutdown],
        &[LedgerMove::Stop(1), LedgerMove::Shutdown],
    ];
    let exits: [&[LedgerMove]; 2] = [&[], &[LedgerMove::Exit(1, LedgerManner::Abrupt)]];
    for wish in asked {
        for exit in exits {
            for ruling in [LedgerBirth::Commit, LedgerBirth::Refuse] {
                let mut bench = LedgerBench::open(ledger_terms(3, 1));
                bench.play_all(&[
                    LedgerMove::Start(1, LedgerTemper::Sound),
                    LedgerMove::Start(2, LedgerTemper::Sound),
                ]);
                bench.play_all(wish);
                bench.play_all(exit);
                let returned = bench.play(LedgerMove::Birth(1, LedgerBirth::Mislabel));
                assert_eq!(returned.verdict, LedgerVerdict::Returned);
                let settled = bench.play(LedgerMove::Birth(1, ruling));
                assert_eq!(settled.verdict, LedgerVerdict::Taken);
                bench.close();
            }
        }
    }
}

/// An exit that outruns its birth is kept for that birth, for two proxies at once, in both
/// settlement orders; only a repeated exit is stray.
#[test]
fn dynamic_exits_that_outrun_two_births_are_each_kept_for_their_own() {
    for order in ledger_orders(&[1, 2]) {
        for rulings in [
            [LedgerBirth::Commit, LedgerBirth::Commit],
            [LedgerBirth::Commit, LedgerBirth::Refuse],
            [LedgerBirth::Refuse, LedgerBirth::Commit],
        ] {
            let mut bench = LedgerBench::open(ledger_terms(2, 2));
            for name in 1..=2 {
                drop(bench.play(LedgerMove::Start(name, LedgerTemper::Sound)));
            }
            for name in 1..=2 {
                let kept = bench.play(LedgerMove::Exit(name, LedgerManner::Abrupt));
                assert_eq!(kept, ledger_quiet(), "the first exit waits for the birth");
            }
            let repeated = bench.play(LedgerMove::Exit(1, LedgerManner::Abrupt));
            assert_eq!(
                repeated.findings,
                [LedgerFinding::StrayExit(LedgerExit {
                    stall: 1,
                    manner: LedgerManner::Abrupt,
                    tick: 1,
                })]
            );
            for (name, ruling) in order.iter().zip(rulings) {
                let settled = bench.play(LedgerMove::Birth(*name, ruling));
                assert_eq!(
                    settled.findings,
                    [LedgerFinding::StrayExit(LedgerExit {
                        stall: u64::from(*name),
                        manner: LedgerManner::Abrupt,
                        tick: u64::from(*name),
                    })]
                );
                assert_eq!(bench.model.status(*name), LedgerStatus::Unknown);
            }
            bench.close();
        }
    }
}

/// Because child routes and generations are never reused, a late exit of an old entry cannot
/// match the new entry; it is returned whole as a stale diagnostic.
#[test]
fn dynamic_a_late_exit_of_a_removed_proxy_leaves_its_successor_alone() {
    let successors: [&[LedgerMove]; 4] = [
        &[],
        &[LedgerMove::Birth(1, LedgerBirth::Commit)],
        &[
            LedgerMove::Birth(1, LedgerBirth::Commit),
            LedgerMove::Settle(1, LedgerGate::Admit),
        ],
        &[
            LedgerMove::Birth(1, LedgerBirth::Commit),
            LedgerMove::Settle(1, LedgerGate::Admit),
            LedgerMove::Report(1),
        ],
    ];
    for successor in successors {
        let mut bench = LedgerBench::open(ledger_terms(2, 1));
        bench.serve(1);
        bench.play_all(&[
            LedgerMove::Exit(1, LedgerManner::Abrupt),
            LedgerMove::Start(1, LedgerTemper::Sound),
        ]);
        bench.play_all(successor);
        let before = bench.model.status(1);
        let echoed = bench.play(LedgerMove::Echo(1));
        assert_eq!(
            sole(echoed.findings),
            LedgerFinding::StrayExit(LedgerExit {
                stall: 1,
                manner: LedgerManner::Abrupt,
                tick: 2,
            })
        );
        assert_eq!(bench.model.status(1), before);
        bench.close();
    }
}

/// "An exact spontaneous worker stop from `Ready` first makes the entry unavailable and emits
/// `UnexpectedWorkerStopped`. `KeepEmpty` enters `Empty` and continues to consume capacity.
/// `Retire` enters `Retiring`, shuts down the stable proxy, and releases capacity only after
/// exact drain."
#[test]
fn dynamic_an_unexpected_worker_exit_follows_the_configured_policy() {
    for (policy, orders, status) in [
        (
            directory::UnexpectedExit::KeepEmpty,
            Vec::new(),
            LedgerStatus::Empty,
        ),
        (
            directory::UnexpectedExit::Retire,
            vec![1],
            LedgerStatus::Retiring,
        ),
    ] {
        let mut bench = LedgerBench::open(LedgerTerms {
            policy,
            ..ledger_terms(1, 1)
        });
        bench.serve(1);
        drop(bench.play(LedgerMove::Depart(1)));
        let left = bench.play(LedgerMove::Report(1));
        assert_eq!(left.orders, orders);
        assert_eq!(
            sole(left.notices),
            LedgerNotice::WorkerLeft {
                name: 1,
                era: 1,
                hand: 0,
                rest: LedgerRest {
                    manner: LedgerManner::Graceful,
                    tick: 2,
                },
                policy,
            }
        );
        assert_eq!(bench.model.status(1), status);
        let full = bench.play(LedgerMove::Start(2, LedgerTemper::Sound));
        assert_eq!(
            sole(full.starts).outcome,
            LedgerGrant::Declined {
                badge: 2,
                reason: directory::StartRejection::AtCapacity
            }
        );
        bench.close();
    }
}

/// "`WorkerStopped` while replacement still waits for authorization changes a `WasReady` base
/// into the exact empty predecessor; it does not open an unexpected-exit policy decision or a
/// second operation because the accepted replacement already owns the service mutation."
/// (`docs/actor-laws/dynamic-supervisor.md`)
///
/// The replacement is then cancelled, so its base becomes visible: the service is empty.
#[test]
fn dynamic_a_departure_behind_a_waiting_replacement_empties_its_base() {
    let mut bench = LedgerBench::open(ledger_terms(2, 1));
    bench.serve(1);
    bench.play_all(&[
        LedgerMove::Start(2, LedgerTemper::Sound),
        LedgerMove::Birth(2, LedgerBirth::Commit),
        LedgerMove::Replace(1, LedgerTemper::Sound),
        LedgerMove::Depart(1),
    ]);
    let departed = bench.play(LedgerMove::Report(1));
    assert_eq!(departed, ledger_quiet());
    let cancelled = bench.play(LedgerMove::Cancel(2));
    assert_eq!(
        sole(cancelled.cancels).outcome,
        LedgerReceipt::Returned { badge: 3 }
    );
    let after = bench.host.query(1);
    assert_eq!(sole(after.queries).outcome, LedgerStatus::Empty);
}

/// The phases in which key 1 has a worker whose stop is awaited or possible, and in which
/// `contradict` was not returned whole or changed the key's status. Key 3 serves beside it.
fn ledger_phases_moved_by(
    contradict: impl Fn(&mut LedgerHost) -> LedgerContradiction,
) -> Vec<&'static str> {
    let sound = LedgerTemper::Sound;
    let serve = |name| {
        [
            LedgerMove::Start(name, sound),
            LedgerMove::Birth(name, LedgerBirth::Commit),
            LedgerMove::Settle(name, LedgerGate::Admit),
            LedgerMove::Report(name),
        ]
    };
    let replace = LedgerMove::Replace(1, sound);
    let phases: [(&str, Vec<LedgerMove>); 4] = [
        ("serving", vec![]),
        (
            "waiting for a slot",
            vec![
                LedgerMove::Start(2, sound),
                LedgerMove::Birth(2, LedgerBirth::Commit),
                replace,
            ],
        ),
        ("awaiting the receipt", vec![replace]),
        (
            "awaiting the outcome",
            vec![replace, LedgerMove::Settle(1, LedgerGate::Admit)],
        ),
    ];
    phases
        .into_iter()
        .filter_map(|(phase, steps)| {
            let mut host = LedgerHost::open(ledger_terms(3, 1));
            for step in serve(3).iter().chain(&serve(1)).chain(&steps) {
                drop(host.give(*step));
            }
            let index = host.current(1).expect("a started key");
            if host.stalls[index].outbox.is_empty() {
                drop(host.give(LedgerMove::Depart(1)));
            }
            let before = host.query(1);
            let answer = contradict(&mut host);
            let after = host.query(1);
            (answer == LedgerContradiction::Taken || after != before).then_some(phase)
        })
        .collect()
}

/// "Stale, duplicate, foreign, wrong-generation, wrong-operation, wrong-kind, and contradictory
/// inputs cannot mutate a current entry." (`docs/actor-laws/dynamic-supervisor.md`)
///
/// A report that names the key's own worker while its stop names another child contradicts
/// itself. The fixed roster returns it in every phase, and the directory does so while a first
/// start awaits its receipt.
#[test]
fn dynamic_a_stop_that_names_another_child_empties_no_entry() {
    assert_eq!(
        ledger_phases_moved_by(|host| host.misname(1)),
        Vec::<&str>::new(),
        "phases that took a contradictory stop for the worker's own"
    );
}

/// "For `WasEmpty`, or for any non-matching worker attempt, another stop is `F`."
/// (`docs/actor-laws/dynamic-supervisor.md`)
///
/// The stop is complete and belongs to the worker of key 3.
#[test]
fn dynamic_a_stop_of_another_keys_worker_empties_no_entry() {
    let moved = ledger_phases_moved_by(|host| {
        drop(host.give(LedgerMove::Depart(3)));
        let worker = host.departing(3);
        let child = worker.creation();
        host.contradict(1, worker, child)
    });
    assert_eq!(moved, Vec::<&str>::new());
}

// ---------------------------------------------------------------------------------------------
// Dynamic supervisor: shutdown
// ---------------------------------------------------------------------------------------------

#[test]
fn dynamic_shutdown_of_an_empty_directory_stops_at_once() {
    for drain in [
        ActorDrainPolicy::WaitForActorGraph,
        ActorDrainPolicy::RetireActorGraphAfter {
            deadline: Duration::from_secs(3),
        },
    ] {
        let mut bench = LedgerBench::open(LedgerTerms {
            drain,
            ..ledger_terms(1, 1)
        });
        assert_eq!(
            bench.play(LedgerMove::Shutdown).course,
            LedgerCourse::Stops,
            "nothing is left to drain"
        );
    }
}

/// The deadline ends a shutdown whether it cannot be scheduled or has elapsed, never before.
#[test]
fn dynamic_a_refused_or_elapsed_deadline_forces_the_stop() {
    for forcing in [
        vec![LedgerMove::Timer(LedgerGate::Refuse)],
        vec![LedgerMove::Timer(LedgerGate::Admit), LedgerMove::Deadline],
    ] {
        let mut bench = LedgerBench::open(LedgerTerms {
            drain: ActorDrainPolicy::RetireActorGraphAfter {
                deadline: Duration::from_secs(3),
            },
            ..ledger_terms(2, 1)
        });
        bench.serve(1);
        let closing = bench.play(LedgerMove::Shutdown);
        assert_eq!(
            (closing.course, closing.timers),
            (LedgerCourse::Continues, vec![Duration::from_secs(3)])
        );
        let premature = bench.play(LedgerMove::Deadline);
        assert_eq!(premature.verdict, LedgerVerdict::Returned);
        let courses: Vec<LedgerCourse> = forcing
            .iter()
            .map(|step| bench.play(*step).course)
            .collect();
        assert_eq!(
            courses.last(),
            Some(&LedgerCourse::Stops),
            "{forcing:?} ends the supervisor with one proxy still leaving"
        );
        assert_eq!(
            courses.len() - 1,
            courses
                .iter()
                .filter(|course| **course == LedgerCourse::Continues)
                .count()
        );
    }
}

/// A supervisor without a shutdown in progress asked for no deadline and returns one whole.
#[test]
fn dynamic_a_second_shutdown_is_idempotent_and_mutations_stay_closed() {
    let mut bench = LedgerBench::open(ledger_terms(3, 1));
    bench.serve(1);
    bench.play_all(&[
        LedgerMove::Start(2, LedgerTemper::Sound),
        LedgerMove::Shutdown,
    ]);
    assert_eq!(bench.play(LedgerMove::Shutdown), ledger_quiet());
    let start = bench.play(LedgerMove::Start(3, LedgerTemper::Sound));
    let replace = bench.play(LedgerMove::Replace(1, LedgerTemper::Sound));
    let stop = bench.play(LedgerMove::Stop(1));
    let cancel = bench.play(LedgerMove::Cancel(1));
    assert_eq!(
        sole(start.starts).outcome,
        LedgerGrant::Declined {
            badge: 3,
            reason: directory::StartRejection::ShuttingDown
        }
    );
    assert_eq!(
        sole(replace.replaces).outcome,
        LedgerGrant::Declined {
            badge: 4,
            reason: directory::ReplaceRejection::ShuttingDown
        }
    );
    assert_eq!(
        sole(stop.stops).outcome,
        Err(directory::StopRejection::ShuttingDown { key: 1 })
    );
    assert_eq!(sole(cancel.cancels).outcome, LedgerReceipt::Draining);
    bench.close();
}

// ---------------------------------------------------------------------------------------------
// Dynamic supervisor: every phase and generated histories
// ---------------------------------------------------------------------------------------------

/// Scripts that bring key 1 into each phase while key 2 waits for, or holds, the only slot.
fn ledger_phases() -> Vec<Vec<LedgerMove>> {
    let (sound, admit) = (LedgerTemper::Sound, LedgerGate::Admit);
    let start = LedgerMove::Start(1, sound);
    let born = LedgerMove::Birth(1, LedgerBirth::Commit);
    let rival = [
        LedgerMove::Start(2, sound),
        LedgerMove::Birth(2, LedgerBirth::Commit),
    ];
    let served = [
        start,
        born,
        LedgerMove::Settle(1, admit),
        LedgerMove::Report(1),
    ];
    let joined = |parts: &[&[LedgerMove]]| parts.concat();
    vec![
        vec![start],
        joined(&[&[start], &rival]),
        joined(&[&rival, &[start, born]]),
        joined(&[&[start, born], &rival]),
        joined(&[&[start, born], &rival, &[LedgerMove::Settle(1, admit)]]),
        joined(&[&served, &rival]),
        joined(&[
            &served,
            &[LedgerMove::Depart(1), LedgerMove::Report(1)],
            &rival,
        ]),
        joined(&[&served, &rival, &[LedgerMove::Replace(1, sound)]]),
        joined(&[&served, &[LedgerMove::Replace(1, sound)], &rival]),
        joined(&[
            &served,
            &[LedgerMove::Replace(1, LedgerTemper::Stillborn)],
            &rival,
            &[LedgerMove::Settle(1, admit)],
        ]),
        joined(&[
            &[LedgerMove::Start(1, LedgerTemper::Stillborn), born],
            &rival,
            &[LedgerMove::Settle(1, admit)],
        ]),
        joined(&[&served, &[LedgerMove::Stop(1)], &rival]),
    ]
}

/// From every phase, every follow-up of up to three inputs is answered as the law says, and the
/// supervisor then closes without leaving an entry, a worker or a slot behind.
#[test]
fn dynamic_every_phase_answers_every_short_follow_up() {
    let alphabet = [
        LedgerMove::Stop(1),
        LedgerMove::Replace(1, LedgerTemper::Sound),
        LedgerMove::Cancel(0),
        LedgerMove::Cancel(1),
        LedgerMove::Cancel(2),
        LedgerMove::Birth(1, LedgerBirth::Commit),
        LedgerMove::Birth(1, LedgerBirth::Refuse),
        LedgerMove::Settle(1, LedgerGate::Admit),
        LedgerMove::Settle(1, LedgerGate::Refuse),
        LedgerMove::Report(1),
        LedgerMove::Depart(1),
        LedgerMove::Exit(1, LedgerManner::Abrupt),
        LedgerMove::Exit(1, LedgerManner::Graceful),
        LedgerMove::Shutdown,
    ];
    let mut histories = 0_u32;
    for policy in [
        directory::UnexpectedExit::KeepEmpty,
        directory::UnexpectedExit::Retire,
    ] {
        for phase in ledger_phases() {
            for first in alphabet {
                for second in alphabet {
                    for third in alphabet {
                        let mut bench = LedgerBench::open(LedgerTerms {
                            policy,
                            ..ledger_terms(3, 1)
                        });
                        bench.play_all(&phase);
                        let mut course = LedgerCourse::Continues;
                        for step in [first, second, third] {
                            if course == LedgerCourse::Continues
                                && let Some(seen) = bench.offer(step, LedgerRigor::Generated)
                            {
                                course = seen.course;
                            }
                        }
                        histories += 1;
                        if course == LedgerCourse::Continues {
                            bench.close();
                        }
                    }
                }
            }
        }
    }
    assert_eq!(histories, 2 * 12 * 14 * 14 * 14);
}

fn ledger_any_temper() -> impl Strategy<Value = LedgerTemper> {
    prop_oneof![
        3 => Just(LedgerTemper::Sound),
        1 => Just(LedgerTemper::Stillborn),
    ]
}

fn ledger_any_gate() -> impl Strategy<Value = LedgerGate> {
    prop_oneof![
        4 => Just(LedgerGate::Admit),
        1 => Just(LedgerGate::Refuse),
    ]
}

fn ledger_any_step(names: u8) -> impl Strategy<Value = LedgerMove> {
    let name = 1..=names;
    prop_oneof![
        6 => (name.clone(), ledger_any_temper()).prop_map(|(name, temper)| LedgerMove::Start(name, temper)),
        3 => (name.clone(), ledger_any_temper()).prop_map(|(name, temper)| LedgerMove::Replace(name, temper)),
        2 => name.clone().prop_map(LedgerMove::Stop),
        3 => (0_usize..12).prop_map(LedgerMove::Cancel),
        8 => (
            name.clone(),
            prop_oneof![
                6 => Just(LedgerBirth::Commit),
                1 => Just(LedgerBirth::Refuse),
                1 => Just(LedgerBirth::Mislabel),
            ],
        )
            .prop_map(|(name, ruling)| LedgerMove::Birth(name, ruling)),
        10 => (name.clone(), ledger_any_gate()).prop_map(|(name, gate)| LedgerMove::Settle(name, gate)),
        9 => name.clone().prop_map(LedgerMove::Report),
        4 => name.clone().prop_map(LedgerMove::Depart),
        4 => (
            name.clone(),
            prop_oneof![Just(LedgerManner::Graceful), Just(LedgerManner::Graceful), Just(LedgerManner::Abrupt)],
        )
            .prop_map(|(name, manner)| LedgerMove::Exit(name, manner)),
        1 => name.prop_map(LedgerMove::Echo),
        1 => Just(LedgerMove::Shutdown),
        1 => ledger_any_gate().prop_map(LedgerMove::Timer),
        1 => Just(LedgerMove::Deadline),
    ]
}

proptest! {
    #![proptest_config(unpersisted())]

    /// Long generated histories over two to four keys: after every input, all thirteen lanes and
    /// the status of every key equal the model's, and a live supervisor can then be closed.
    #[test]
    fn dynamic_generated_histories_equal_the_model(
        rooms in 1_usize..=4,
        slots in 1_usize..=4,
        policy in prop_oneof![
            Just(directory::UnexpectedExit::KeepEmpty),
            Just(directory::UnexpectedExit::Retire),
        ],
        drain in prop_oneof![
            Just(ActorDrainPolicy::WaitForActorGraph),
            Just(ActorDrainPolicy::RetireActorGraphAfter { deadline: Duration::from_secs(5) }),
        ],
        steps in (2_u8..=4).prop_flat_map(|names| vec(ledger_any_step(names), 0..90)),
    ) {
        let mut bench = LedgerBench::open(LedgerTerms { rooms, slots, policy, drain });
        let mut course = LedgerCourse::Continues;
        for step in steps {
            if course == LedgerCourse::Continues
                && let Some(seen) = bench.offer(step, LedgerRigor::Generated)
            {
                course = seen.course;
            }
        }
        if course == LedgerCourse::Continues {
            bench.close();
        }
    }

    /// The same from every phase a key can be in while another key competes for the only slot:
    /// a waiting replacement is the start of these histories and not a rare accident.
    #[test]
    fn dynamic_generated_histories_from_every_phase_equal_the_model(
        phase in prop::sample::select(ledger_phases()),
        policy in prop_oneof![
            Just(directory::UnexpectedExit::KeepEmpty),
            Just(directory::UnexpectedExit::Retire),
        ],
        steps in vec(ledger_any_step(3), 0..60),
    ) {
        let mut bench = LedgerBench::open(LedgerTerms { policy, ..ledger_terms(3, 1) });
        bench.play_all(&phase);
        let mut course = LedgerCourse::Continues;
        for step in steps {
            if course == LedgerCourse::Continues
                && let Some(seen) = bench.offer(step, LedgerRigor::Generated)
            {
                course = seen.course;
            }
        }
        if course == LedgerCourse::Continues {
            bench.close();
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Batcher: lanes of one turn
// ---------------------------------------------------------------------------------------------

const DOCK_CLIENT: Plot = Plot(7_001);
const DOCK_DOWNSTREAM: Plot = Plot(7_002);
const DOCK_STRANGER: Plot = Plot(7_003);
const DOCK_LINGER: Duration = Duration::from_millis(25);

/// A batched item that exists once: it is neither `Clone` nor `Copy`.
#[derive(Debug, Eq, PartialEq)]
struct DockCrate(u32);

type DockWork = MessageProtocol<Plot, Batch<u8, DockCrate>>;
type DockReceipt = BatcherOutcome<DockCrate>;
type DockInput<Desk> = BatcherEvent<u8, DockCrate, DockWork, Desk>;
type DockPacker<Desk> = Batcher<u8, DockCrate, Recipient<DockWork>, Desk, Gazette>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DockAnswer {
    Accepted,
    PartitionFull(u32),
    TooManyPartitions(u32),
    TokensExhausted(u32),
}

impl DockAnswer {
    fn of(receipt: &DockReceipt) -> Self {
        match receipt {
            BatcherOutcome::Accepted => Self::Accepted,
            BatcherOutcome::Rejected { item, reason } => match reason {
                BatcherRejection::PartitionFull => Self::PartitionFull(item.0),
                BatcherRejection::TooManyPartitions => Self::TooManyPartitions(item.0),
                BatcherRejection::TokensExhausted => Self::TokensExhausted(item.0),
            },
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DockVoice {
    Answers,
    Silent,
}

/// A reply sink of the batcher whose effects this suite can read.
trait DockDesk: ReplySink<DockReceipt, Sends: SendsFor<DockInput<Self>>> {
    const VOICE: DockVoice;
    fn issued(serial: u64) -> Self;
    fn heard(sends: Self::Sends) -> Vec<(u64, DockAnswer)>;
}

impl DockDesk for Slip<DockReceipt> {
    const VOICE: DockVoice = DockVoice::Answers;

    fn issued(serial: u64) -> Self {
        Self::numbered(serial)
    }

    fn heard(sends: Self::Sends) -> Vec<(u64, DockAnswer)> {
        sends
            .iter()
            .map(|answered| (answered.serial, DockAnswer::of(&answered.outcome)))
            .collect()
    }
}

impl DockDesk for DiscardOutcome {
    const VOICE: DockVoice = DockVoice::Silent;

    fn issued(_: u64) -> Self {
        Self
    }

    fn heard(_: NoSends) -> Vec<(u64, DockAnswer)> {
        Vec::new()
    }
}

/// One batch, with its token as the number a log would show.
#[derive(Clone, Debug, Eq, PartialEq)]
struct DockManifest {
    partition: u8,
    token: u64,
    crates: Vec<u32>,
    cause: FlushCause,
}

impl DockManifest {
    fn of(batch: &Batch<u8, DockCrate>) -> Self {
        Self {
            partition: batch.partition,
            token: batch.token.get(),
            crates: batch.items.iter().map(|item| item.0).collect(),
            cause: batch.cause,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum DockNotice {
    Abandoned {
        partition: u8,
        token: u64,
        crates: usize,
    },
    Undelivered(DockManifest),
    Stale {
        token: u64,
    },
}

impl DockNotice {
    fn of(notice: &BatcherLifecycle<u8, DockCrate>) -> Self {
        match notice {
            BatcherLifecycle::Abandoned {
                partition,
                token,
                items,
            } => Self::Abandoned {
                partition: *partition,
                token: token.get(),
                crates: items.get(),
            },
            BatcherLifecycle::Undelivered { batch } => Self::Undelivered(DockManifest::of(batch)),
            BatcherLifecycle::StaleDone { token } => Self::Stale { token: token.get() },
        }
    }
}

/// All that one batcher turn published.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct DockTurn {
    watched: Vec<Plot>,
    /// Generation and delay of each requested linger.
    bells: Vec<(u64, Duration)>,
    sailings: Vec<DockManifest>,
    answers: Vec<(u64, DockAnswer)>,
    notices: Vec<DockNotice>,
}

impl DockTurn {
    /// The batcher promises no order between partitions within one turn.
    fn by_partition(mut self) -> Self {
        self.sailings.sort_by_key(|manifest| manifest.partition);
        self.notices.sort_by_key(|notice| match notice {
            DockNotice::Abandoned { partition, .. }
            | DockNotice::Undelivered(DockManifest { partition, .. }) => u64::from(*partition),
            DockNotice::Stale { token } => *token,
        });
        self
    }
}

// ---------------------------------------------------------------------------------------------
// Batcher: the model
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct DockLot {
    ticket: u64,
    crates: Vec<u32>,
}

#[derive(Clone, Debug)]
enum DockStay {
    Loading(DockLot),
    Sailing {
        ticket: u64,
        crates: usize,
        queue: VecDeque<DockLot>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DockLookout {
    Absent,
    Posted,
}

/// A batcher described by what each partition holds now.
#[derive(Clone, Debug)]
struct DockLedger {
    limits: BatchLimits,
    lookout: DockLookout,
    tickets: u64,
    moored: BTreeMap<u8, DockStay>,
}

impl DockLedger {
    const fn new(limits: BatchLimits) -> Self {
        Self {
            limits,
            lookout: DockLookout::Absent,
            tickets: 0,
            moored: BTreeMap::new(),
        }
    }

    fn lot(&mut self, item: u32) -> DockLot {
        self.tickets += 1;
        DockLot {
            ticket: self.tickets,
            crates: vec![item],
        }
    }

    fn sail(
        &mut self,
        partition: u8,
        lot: DockLot,
        queue: VecDeque<DockLot>,
        cause: FlushCause,
        turn: &mut DockTurn,
    ) {
        if self.lookout == DockLookout::Absent {
            turn.watched.push(DOCK_DOWNSTREAM);
            self.lookout = DockLookout::Posted;
        }
        self.moored.insert(
            partition,
            DockStay::Sailing {
                ticket: lot.ticket,
                crates: lot.crates.len(),
                queue,
            },
        );
        turn.sailings.push(DockManifest {
            partition,
            token: lot.ticket,
            crates: lot.crates,
            cause,
        });
    }

    fn add(&mut self, serial: u64, partition: u8, item: u32) -> DockTurn {
        let mut turn = DockTurn::default();
        let most = self.limits.max_items.get();
        let answer = match self.moored.remove(&partition) {
            None if self.moored.len() == self.limits.max_partitions.get() => {
                DockAnswer::TooManyPartitions(item)
            }
            None => {
                let lot = self.lot(item);
                match self.limits.linger {
                    None => self.sail(partition, lot, VecDeque::new(), FlushCause::Idle, &mut turn),
                    Some(_) if most == 1 => {
                        self.sail(partition, lot, VecDeque::new(), FlushCause::Full, &mut turn);
                    }
                    Some(linger) => {
                        turn.bells.push((lot.ticket, linger));
                        self.moored.insert(partition, DockStay::Loading(lot));
                    }
                }
                DockAnswer::Accepted
            }
            Some(DockStay::Loading(mut lot)) => {
                lot.crates.push(item);
                if lot.crates.len() == most {
                    self.sail(partition, lot, VecDeque::new(), FlushCause::Full, &mut turn);
                } else {
                    self.moored.insert(partition, DockStay::Loading(lot));
                }
                DockAnswer::Accepted
            }
            Some(DockStay::Sailing {
                ticket,
                crates,
                mut queue,
            }) => {
                let waiting: usize = queue.iter().map(|lot| lot.crates.len()).sum();
                let answer = if waiting == self.limits.max_pending.get() {
                    DockAnswer::PartitionFull(item)
                } else {
                    match queue.back_mut().filter(|lot| lot.crates.len() < most) {
                        Some(last) => last.crates.push(item),
                        None => {
                            let lot = self.lot(item);
                            queue.push_back(lot);
                        }
                    }
                    DockAnswer::Accepted
                };
                self.moored.insert(
                    partition,
                    DockStay::Sailing {
                        ticket,
                        crates,
                        queue,
                    },
                );
                answer
            }
        };
        turn.answers.push((serial, answer));
        turn
    }

    /// The partition whose sailing lot is `token`, with that lot's size.
    fn sailing(&self, token: u64) -> Option<(u8, usize)> {
        self.moored.iter().find_map(|(partition, stay)| match stay {
            DockStay::Sailing { ticket, crates, .. } if *ticket == token => {
                Some((*partition, *crates))
            }
            DockStay::Sailing { .. } | DockStay::Loading(_) => None,
        })
    }

    fn moor_next(&mut self, partition: u8, cause: FlushCause, turn: &mut DockTurn) {
        let Some(DockStay::Sailing { mut queue, .. }) = self.moored.remove(&partition) else {
            panic!("the model ends only sailing lots");
        };
        if let Some(next) = queue.pop_front() {
            self.sail(partition, next, queue, cause, turn);
        }
    }

    fn finish(&mut self, token: u64) -> DockTurn {
        let mut turn = DockTurn::default();
        match self.sailing(token) {
            Some((partition, _)) => self.moor_next(partition, FlushCause::Completed, &mut turn),
            None => turn.notices.push(DockNotice::Stale { token }),
        }
        turn
    }

    /// The bell of the lot `ticket` rang, or was never hung.
    fn bell(&mut self, ticket: u64, cause: FlushCause) -> DockTurn {
        let mut turn = DockTurn::default();
        let loading = self.moored.iter().find_map(|(partition, stay)| match stay {
            DockStay::Loading(lot) if lot.ticket == ticket => Some((*partition, lot.clone())),
            DockStay::Loading(_) | DockStay::Sailing { .. } => None,
        });
        if let Some((partition, lot)) = loading {
            self.sail(partition, lot, VecDeque::new(), cause, &mut turn);
        }
        turn
    }

    fn downstream_gone(&mut self) -> DockTurn {
        let mut turn = DockTurn::default();
        self.lookout = DockLookout::Absent;
        let ended: Vec<_> = self
            .moored
            .iter()
            .filter_map(|(partition, stay)| match stay {
                DockStay::Sailing { ticket, crates, .. } => Some((*partition, *ticket, *crates)),
                DockStay::Loading(_) => None,
            })
            .collect();
        for (partition, token, crates) in ended {
            self.moor_next(partition, FlushCause::Released, &mut turn);
            turn.notices.push(DockNotice::Abandoned {
                partition,
                token,
                crates,
            });
        }
        turn
    }

    fn undelivered(&mut self, batch: DockManifest, refusal: DockRefusal) -> DockTurn {
        let mut turn = DockTurn::default();
        if refusal == DockRefusal::Unknown {
            self.lookout = DockLookout::Absent;
        }
        if let Some((partition, _)) = self.sailing(batch.token) {
            self.moor_next(partition, FlushCause::Released, &mut turn);
        }
        turn.notices.push(DockNotice::Undelivered(batch));
        turn
    }
}

// ---------------------------------------------------------------------------------------------
// Batcher: the bench that plays both
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DockRefusal {
    Closed,
    Unknown,
    Faulty,
    Skipped,
}

const DOCK_REFUSALS: [DockRefusal; 4] = [
    DockRefusal::Closed,
    DockRefusal::Unknown,
    DockRefusal::Faulty,
    DockRefusal::Skipped,
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DockBellRefusal {
    Rejected,
    Faulty,
    Skipped,
}

/// One input of the batcher. An index selects among what the batcher has emitted so far.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DockMove {
    Add(u8),
    /// `Done` with any token ever received, so ended batches are repeated too.
    Done(usize),
    DoneLatest,
    Ring(usize),
    RingLatest,
    RefuseBell(usize, DockBellRefusal),
    Refuse(usize, DockRefusal),
    RefuseLatest(DockRefusal),
    DownstreamStops,
    StrangerStops,
}

struct DockBench<Desk>
where
    Desk: DockDesk,
{
    packer: Active<DockPacker<Desk>>,
    ledger: DockLedger,
    serial: u64,
    tokens: Vec<BatchToken>,
    undecided: Vec<Delivery<DockWork>>,
    bells: Vec<ScheduleAfter>,
    /// Names of the bells that hang now, by the ticket of their lot.
    hanging: BTreeMap<u64, TimerId>,
    trace: Vec<DockMove>,
}

const fn dock_limits(
    items: usize,
    pending: usize,
    partitions: usize,
    linger: Option<Duration>,
) -> BatchLimits {
    let (Some(max_items), Some(max_pending), Some(max_partitions)) = (
        std::num::NonZeroUsize::new(items),
        std::num::NonZeroUsize::new(pending),
        std::num::NonZeroUsize::new(partitions),
    ) else {
        panic!("limits are positive");
    };
    BatchLimits {
        max_items,
        max_pending,
        max_partitions,
        linger,
    }
}

impl<Desk> DockBench<Desk>
where
    Desk: DockDesk,
{
    fn open(limits: BatchLimits) -> Self {
        Self::raise(
            limits,
            Batcher::new(limits, Recipient::global(DOCK_DOWNSTREAM)).publish_lifecycle(Gazette(11)),
        )
    }

    fn raise(limits: BatchLimits, packer: DockPacker<Desk>) -> Self {
        let Ok(initialized) = packer.initialize();
        Self {
            packer: initialized.behavior,
            ledger: DockLedger::new(limits),
            serial: 0,
            tokens: Vec::new(),
            undecided: Vec::new(),
            bells: Vec::new(),
            hanging: BTreeMap::new(),
            trace: Vec::new(),
        }
    }

    /// Give one input to the batcher and keep everything it published.
    fn turn(&mut self, input: DockInput<Desk>) -> DockTurn {
        let Ok(actions) = self.packer.transition(input);
        let sends = actions.sends;
        let bells = sends.linger_timers.into_items();
        let sailings = sends.batches.into_items();
        let turn = DockTurn {
            watched: sends
                .observations
                .iter()
                .map(|request| request.peer)
                .collect(),
            bells: bells
                .iter()
                .map(|bell| (bell.generation.get(), bell.after))
                .collect(),
            sailings: sailings
                .iter()
                .map(|delivery| DockManifest::of(&delivery.message))
                .collect(),
            answers: Desk::heard(sends.outcomes),
            notices: sends
                .lifecycle
                .iter()
                .map(|notice| {
                    assert_eq!(notice.edition, 11);
                    DockNotice::of(&notice.notice)
                })
                .collect(),
        };
        for delivery in &sailings {
            assert_eq!(delivery.to.address(), DOCK_DOWNSTREAM);
            self.hanging.remove(&delivery.message.token.get());
            self.tokens.push(delivery.message.token);
        }
        self.undecided.extend(sailings);
        for bell in bells {
            assert!(
                self.hanging.values().all(|hanging| *hanging != bell.id),
                "two gathering partitions share one timer name"
            );
            self.hanging.insert(bell.generation.get(), bell.id);
            self.bells.push(bell);
        }
        turn
    }

    fn add(&mut self, partition: u8) -> (u64, DockTurn) {
        self.serial += 1;
        let item = u32::try_from(self.serial).expect("a short history");
        let turn = self.turn(BatcherEvent::Command(User::new(
            DOCK_CLIENT,
            BatcherMessage::Add {
                partition,
                item: DockCrate(item),
                reply_to: Desk::issued(self.serial),
            },
        )));
        (self.serial, turn)
    }

    fn done(&mut self, token: BatchToken) -> DockTurn {
        self.turn(BatcherEvent::Command(User::new(
            DOCK_DOWNSTREAM,
            BatcherMessage::Done { token },
        )))
    }

    fn stopped(&mut self, peer: Plot) -> DockTurn {
        self.turn(BatcherEvent::PeerStopped(PeerStopped::new(
            peer,
            Ok(Exit::Normal),
        )))
    }

    fn refuse(&mut self, item: Delivery<DockWork>, refusal: DockRefusal) -> DockTurn {
        self.turn(BatcherEvent::LogicalBatchSettled(match refusal {
            DockRefusal::Closed => SettledItem::Attempted(ItemSettlement::Rejected {
                item,
                reason: LogicalDeliveryReason::ClosedRecipient,
            }),
            DockRefusal::Unknown => SettledItem::Attempted(ItemSettlement::Rejected {
                item,
                reason: LogicalDeliveryReason::UnknownAddress,
            }),
            DockRefusal::Faulty => SettledItem::Attempted(ItemSettlement::Corrupt {
                item,
                fault: InterpreterFault::CorruptTraversal,
            }),
            DockRefusal::Skipped => SettledItem::Unattempted(item),
        }))
    }

    fn refuse_bell(&mut self, item: ScheduleAfter, refusal: DockBellRefusal) -> DockTurn {
        self.turn(BatcherEvent::LingerScheduled(match refusal {
            DockBellRefusal::Rejected => SettledItem::Attempted(ItemSettlement::Rejected {
                item,
                reason: ScheduleAfterRejection::QueueGenerationExhausted,
            }),
            DockBellRefusal::Faulty => SettledItem::Attempted(ItemSettlement::Corrupt {
                item,
                fault: InterpreterFault::CorruptTraversal,
            }),
            DockBellRefusal::Skipped => SettledItem::Unattempted(item),
        }))
    }

    /// Play one move on the batcher and on the model, unless nothing it names exists yet.
    fn play(&mut self, next: DockMove) {
        self.trace.push(next);
        let (published, mut forecast) = match next {
            DockMove::Add(partition) => {
                let (serial, published) = self.add(partition);
                let item = u32::try_from(serial).expect("a short history");
                (published, self.ledger.add(serial, partition, item))
            }
            DockMove::Done(pick) => {
                let Some(token) = self.tokens.get(pick).copied() else {
                    return;
                };
                (self.done(token), self.ledger.finish(token.get()))
            }
            DockMove::DoneLatest => {
                let Some(token) = self.tokens.last().copied() else {
                    return;
                };
                (self.done(token), self.ledger.finish(token.get()))
            }
            DockMove::Ring(_) | DockMove::RingLatest => {
                let bell = match next {
                    DockMove::Ring(pick) => self.bells.get(pick),
                    _ => self.bells.last(),
                };
                let Some(bell) = bell.copied() else {
                    return;
                };
                let rang = BatcherEvent::LingerElapsed(TimerElapsed::new(bell.id, bell.generation));
                (
                    self.turn(rang),
                    self.ledger
                        .bell(bell.generation.get(), FlushCause::Lingered),
                )
            }
            DockMove::RefuseBell(pick, refusal) => {
                let Some(bell) = self.bells.get(pick).copied() else {
                    return;
                };
                (
                    self.refuse_bell(bell, refusal),
                    self.ledger.bell(bell.generation.get(), FlushCause::Idle),
                )
            }
            DockMove::Refuse(_, refusal) | DockMove::RefuseLatest(refusal) => {
                let pick = match next {
                    DockMove::Refuse(pick, _) => Some(pick),
                    _ => self.undecided.len().checked_sub(1),
                };
                let Some(pick) = pick.filter(|pick| *pick < self.undecided.len()) else {
                    return;
                };
                let delivery = self.undecided.remove(pick);
                let manifest = DockManifest::of(&delivery.message);
                (
                    self.refuse(delivery, refusal),
                    self.ledger.undelivered(manifest, refusal),
                )
            }
            DockMove::DownstreamStops => {
                (self.stopped(DOCK_DOWNSTREAM), self.ledger.downstream_gone())
            }
            DockMove::StrangerStops => (self.stopped(DOCK_STRANGER), DockTurn::default()),
        };
        if Desk::VOICE == DockVoice::Silent {
            forecast.answers.clear();
        }
        assert_eq!(
            published.by_partition(),
            forecast.by_partition(),
            "after {:?}",
            self.trace
        );
        assert_eq!(
            self.packer.definition().partitions(),
            self.ledger.moored.len(),
            "after {:?}",
            self.trace
        );
    }

    fn play_all(&mut self, moves: &[DockMove]) {
        for next in moves {
            self.play(*next);
        }
    }

    /// Complete every batch until the batcher is empty: nothing accepted may be stranded.
    fn drain(&mut self) {
        let mut turns = 0_usize;
        while !self.ledger.moored.is_empty() {
            turns += 1;
            assert!(turns < 10_000, "the batcher never empties");
            let ticket = self.ledger.moored.values().next().map(|stay| match stay {
                DockStay::Loading(lot) => lot.ticket,
                DockStay::Sailing { ticket, .. } => *ticket,
            });
            let bell = self
                .bells
                .iter()
                .position(|bell| Some(bell.generation.get()) == ticket);
            let token = self
                .tokens
                .iter()
                .position(|token| Some(token.get()) == ticket);
            match (token, bell) {
                (Some(token), _) => self.play(DockMove::Done(token)),
                (None, Some(bell)) => self.play(DockMove::Ring(bell)),
                (None, None) => panic!("a lot has neither a token nor a bell"),
            }
        }
        assert_eq!(self.packer.definition().partitions(), 0);
    }
}

/// Play every sequence of `depth` moves on a fresh bench.
fn dock_every_history<Desk>(limits: BatchLimits, alphabet: &[DockMove], depth: u32)
where
    Desk: DockDesk,
{
    for code in 0..alphabet.len().pow(depth) {
        let mut rest = code;
        let mut bench = DockBench::<Desk>::open(limits);
        for _ in 0..depth {
            bench.play(alphabet[rest % alphabet.len()]);
            rest /= alphabet.len();
        }
        bench.drain();
    }
}

#[test]
fn batcher_every_short_history_equals_the_ledger() {
    let alphabet = [
        DockMove::Add(0),
        DockMove::Add(1),
        DockMove::Done(0),
        DockMove::DoneLatest,
        DockMove::RefuseLatest(DockRefusal::Closed),
        DockMove::RefuseLatest(DockRefusal::Unknown),
        DockMove::DownstreamStops,
    ];
    for limits in [
        dock_limits(1, 1, 1, None),
        dock_limits(1, 2, 2, None),
        dock_limits(2, 2, 2, None),
        dock_limits(2, 3, 2, None),
        dock_limits(1, 1, 2, Some(DOCK_LINGER)),
    ] {
        dock_every_history::<Slip<DockReceipt>>(limits, &alphabet, 5);
    }
}

#[test]
fn batcher_every_short_lingering_history_equals_the_ledger() {
    let alphabet = [
        DockMove::Add(0),
        DockMove::Add(1),
        DockMove::DoneLatest,
        DockMove::Ring(0),
        DockMove::RingLatest,
        DockMove::RefuseBell(0, DockBellRefusal::Rejected),
        DockMove::DownstreamStops,
    ];
    for limits in [
        dock_limits(2, 1, 2, Some(DOCK_LINGER)),
        dock_limits(3, 2, 2, Some(DOCK_LINGER)),
    ] {
        dock_every_history::<Slip<DockReceipt>>(limits, &alphabet, 5);
    }
}

#[test]
fn batcher_a_discarded_outcome_changes_no_other_lane() {
    let alphabet = [
        DockMove::Add(0),
        DockMove::Add(1),
        DockMove::DoneLatest,
        DockMove::RingLatest,
        DockMove::RefuseLatest(DockRefusal::Faulty),
        DockMove::DownstreamStops,
    ];
    for limits in [
        dock_limits(2, 1, 1, None),
        dock_limits(2, 1, 1, Some(DOCK_LINGER)),
    ] {
        dock_every_history::<DiscardOutcome>(limits, &alphabet, 4);
    }
    let NoSends = ReplySink::<DockReceipt>::settle(DiscardOutcome, BatcherOutcome::Accepted);
    assert_eq!(
        ReplySink::<DockReceipt>::retain_for_retry(&DiscardOutcome),
        None
    );
    let slip = Slip::<DockReceipt>::numbered(1);
    assert_eq!(ReplySink::retain_for_retry(&slip), None);
}

/// Two partitions complete in the order their batches left, and each release belongs to its own.
#[test]
fn batcher_back_to_back_completions_each_release_their_own_partition() {
    for order in [[0, 1], [1, 0]] {
        let mut bench = DockBench::<Slip<DockReceipt>>::open(dock_limits(2, 4, 2, None));
        for partition in [0, 1, 0, 1, 0] {
            bench.play(DockMove::Add(partition));
        }
        let first = [bench.tokens[0], bench.tokens[1]];
        let waiting = [vec![3, 5], vec![4]];
        for index in order {
            let released = bench.done(first[index]);
            let manifest = sole(released.sailings);
            assert_eq!(manifest.partition, if index == 0 { 0 } else { 1 });
            assert_eq!(manifest.crates, waiting[index]);
            assert_eq!(manifest.cause, FlushCause::Completed);
            assert_eq!(released.notices, []);
            // The same token again finds its successor in flight and leaves it there.
            let repeated = bench.done(first[index]);
            assert_eq!(
                repeated,
                DockTurn {
                    notices: vec![DockNotice::Stale {
                        token: first[index].get()
                    }],
                    ..DockTurn::default()
                }
            );
        }
        assert_eq!(bench.packer.definition().partitions(), 2);
    }
}

#[test]
fn batcher_every_refusal_returns_the_whole_batch_once() {
    for refusal in DOCK_REFUSALS {
        // Before completion the refusal releases the partition.
        let mut bench = DockBench::<Slip<DockReceipt>>::open(dock_limits(2, 2, 1, None));
        bench.play_all(&[
            DockMove::Add(0),
            DockMove::Add(0),
            DockMove::Add(0),
            DockMove::Refuse(0, refusal),
            DockMove::Done(0),
            DockMove::RefuseLatest(refusal),
        ]);
        assert_eq!(bench.packer.definition().partitions(), 0, "{refusal:?}");
        // After completion it only reports.
        let mut bench = DockBench::<Slip<DockReceipt>>::open(dock_limits(2, 2, 1, None));
        bench.play_all(&[
            DockMove::Add(0),
            DockMove::Add(0),
            DockMove::Done(0),
            DockMove::Refuse(0, refusal),
        ]);
        assert_eq!(bench.packer.definition().partitions(), 1, "{refusal:?}");
        bench.drain();
    }
}

/// A bell releases the lot it was hung for, and only under its exact name and generation.
#[test]
fn batcher_a_bell_of_another_name_or_generation_releases_nobody() {
    let mut bench = DockBench::<Slip<DockReceipt>>::open(dock_limits(3, 1, 2, Some(DOCK_LINGER)));
    bench.play_all(&[DockMove::Add(0), DockMove::Add(1)]);
    let [first, second] = [bench.bells[0], bench.bells[1]];
    assert_ne!(first.id, second.id);
    for (id, generation) in [
        (first.id, second.generation),
        (second.id, first.generation),
        (first.id, TimerGeneration(u64::MAX)),
        (TimerId(u64::MAX), first.generation),
    ] {
        let rang = bench.turn(BatcherEvent::LingerElapsed(TimerElapsed::new(
            id, generation,
        )));
        assert_eq!(rang, DockTurn::default(), "{id:?} {generation:?}");
    }
    let accepted = bench.turn(BatcherEvent::LingerScheduled(SettledItem::Attempted(
        ItemSettlement::Accepted(TimerScheduled {
            id: first.id,
            generation: first.generation,
        }),
    )));
    assert_eq!(accepted, DockTurn::default());
    bench.play_all(&[DockMove::Ring(1), DockMove::Ring(0), DockMove::Ring(1)]);
}

#[test]
fn batcher_a_full_dock_returns_the_item_and_keeps_its_partitions() {
    let mut bench = DockBench::<Slip<DockReceipt>>::open(dock_limits(2, 3, 1, None));
    bench.play_all(&[DockMove::Add(0); 4]);
    let (serial, full) = bench.add(0);
    assert_eq!(full.answers, [(serial, DockAnswer::PartitionFull(5))]);
    let (serial, crowded) = bench.add(1);
    assert_eq!(
        crowded.answers,
        [(serial, DockAnswer::TooManyPartitions(6))]
    );
    bench.drain();
    let (serial, reopened) = bench.add(1);
    assert_eq!(reopened.answers, [(serial, DockAnswer::Accepted)]);
}

/// A token names one batch of one batcher: the same number issued elsewhere is stale here.
#[test]
fn provenance_a_batch_token_of_another_batcher_releases_nobody() {
    let limits = dock_limits(1, 1, 1, None);
    let mut foreign = DockBench::<Slip<DockReceipt>>::open(limits);
    drop(foreign.add(0));
    let stray = foreign.tokens[0];
    // The ledger is left out: how a batcher numbers its tokens is not part of this law.
    let mut bench = DockBench::<Slip<DockReceipt>>::open(limits);
    for _ in 0..2 {
        drop(bench.add(0));
    }
    let answered = bench.done(stray);
    assert_eq!(
        answered.sailings,
        [],
        "a batch left although its predecessor is still in flight"
    );
    assert_eq!(answered.notices.len(), 1);
}

/// Tokens of different batchers differ even when their numbers agree, with and without a
/// lifecycle route. A foreign token is returned exactly as it was given and releases nothing, and
/// each batcher's own tokens still release their own batches.
#[test]
fn provenance_equal_numbers_of_different_batchers_are_different_tokens() {
    let limits = dock_limits(1, 1, 3, None);
    let mut docks = [(); 2].map(|()| DockBench::<Slip<DockReceipt>>::open(limits));
    for dock in &mut docks {
        dock.play_all(&[DockMove::Add(0), DockMove::Add(1), DockMove::Add(2)]);
    }
    // This one never selected a lifecycle route, so it can only be seen to release nothing.
    let Ok(unpublished) = Batcher::<u8, DockCrate, Recipient<DockWork>, DiscardOutcome>::new(
        limits,
        Recipient::global(DOCK_DOWNSTREAM),
    )
    .initialize();
    let mut unpublished = unpublished.behavior;
    let mut offer = |message| {
        let Ok(actions) =
            unpublished.transition(BatcherEvent::Command(User::new(DOCK_DOWNSTREAM, message)));
        actions
            .sends
            .batches
            .into_items()
            .into_iter()
            .map(|delivery| delivery.message.token)
            .collect::<Vec<_>>()
    };
    let add = |partition| BatcherMessage::Add {
        partition,
        item: DockCrate(0),
        reply_to: DiscardOutcome,
    };
    let silent: Vec<BatchToken> = (0..3).flat_map(|partition| offer(add(partition))).collect();
    assert_eq!(offer(add(0)), [], "the second item waits behind the first");
    for token in docks.iter().flat_map(|dock| &dock.tokens) {
        assert_eq!(offer(BatcherMessage::Done { token: *token }), []);
    }
    assert_eq!(offer(BatcherMessage::Done { token: silent[0] }).len(), 1);

    let mut tokens: Vec<Vec<BatchToken>> = docks.iter().map(|dock| dock.tokens.clone()).collect();
    tokens.push(silent);
    let numbers: HashSet<Vec<u64>> = tokens
        .iter()
        .map(|row| row.iter().map(|token| token.get()).collect())
        .collect();
    assert_eq!(numbers.len(), 1, "the three batchers number alike");
    let distinct: HashSet<BatchToken> = tokens.iter().flatten().copied().collect();
    assert_eq!(distinct.len(), 9);
    for (home, dock) in docks.iter_mut().enumerate() {
        for (owner, row) in tokens.iter().enumerate() {
            for token in row.iter().filter(|_| owner != home) {
                let Ok(actions) = dock.packer.transition(BatcherEvent::Command(User::new(
                    DOCK_DOWNSTREAM,
                    BatcherMessage::Done { token: *token },
                )));
                assert!(actions.sends.batches.is_empty());
                let named: Vec<BatchToken> = actions
                    .sends
                    .lifecycle
                    .iter()
                    .map(|gazetted| match &gazetted.notice {
                        BatcherLifecycle::StaleDone { token } => *token,
                        _ => panic!("a stale completion is only reported as stale"),
                    })
                    .collect();
                assert_eq!(named, [*token]);
                assert_eq!(dock.packer.definition().partitions(), 3);
            }
        }
        dock.drain();
    }
}

/// A token that no batch of this batcher carries is stale under every reading.
#[test]
fn provenance_an_unissued_batch_token_is_stale() {
    let mut foreign = DockBench::<Slip<DockReceipt>>::open(dock_limits(1, 1, 1, None));
    drop(foreign.add(0));
    drop(foreign.done(foreign.tokens[0]));
    drop(foreign.add(0));
    let stray = foreign.tokens[1];
    assert_ne!(stray, foreign.tokens[0]);
    let mut bench = DockBench::<Slip<DockReceipt>>::open(dock_limits(1, 1, 1, None));
    drop(bench.add(0));
    let answered = bench.done(stray);
    assert_eq!(
        answered,
        DockTurn {
            notices: vec![DockNotice::Stale { token: stray.get() }],
            ..DockTurn::default()
        }
    );
}

fn dock_any_move() -> impl Strategy<Value = DockMove> {
    let refusal = prop::sample::select(DOCK_REFUSALS.to_vec());
    let bell = prop::sample::select(vec![
        DockBellRefusal::Rejected,
        DockBellRefusal::Faulty,
        DockBellRefusal::Skipped,
    ]);
    prop_oneof![
        8 => (0_u8..4).prop_map(DockMove::Add),
        4 => (0_usize..40).prop_map(DockMove::Done),
        3 => Just(DockMove::DoneLatest),
        1 => (0_usize..20).prop_map(DockMove::Ring),
        2 => Just(DockMove::RingLatest),
        1 => ((0_usize..20), bell).prop_map(|(pick, refusal)| DockMove::RefuseBell(pick, refusal)),
        1 => ((0_usize..20), refusal.clone()).prop_map(|(pick, refusal)| DockMove::Refuse(pick, refusal)),
        1 => refusal.prop_map(DockMove::RefuseLatest),
        1 => Just(DockMove::DownstreamStops),
        1 => Just(DockMove::StrangerStops),
    ]
}

proptest! {
    #![proptest_config(unpersisted())]

    #[test]
    fn batcher_generated_histories_equal_the_ledger(
        items in 1_usize..5,
        pending in 1_usize..8,
        partitions in 1_usize..4,
        linger in prop::option::of(Just(DOCK_LINGER)),
        moves in vec(dock_any_move(), 0..120),
    ) {
        let mut bench = DockBench::<Slip<DockReceipt>>::open(
            dock_limits(items, pending, partitions, linger),
        );
        bench.play_all(&moves);
        bench.drain();
    }
}

// ---------------------------------------------------------------------------------------------
// Breakers: sinks and the two actors behind one bench
// ---------------------------------------------------------------------------------------------

/// A customer capability of a runtime. Every copy of it shares one tether, so a test can count
/// how many copies exist.
#[derive(Clone, Debug)]
struct DockBuoy {
    serial: u64,
    tether: Arc<()>,
}

/// One outcome a buoy carried. It gave up its tether when it was spent.
#[derive(Debug, Eq, PartialEq)]
struct DockHail {
    serial: u64,
    outcome: BreakerOutcome,
}

impl InterpreterRequest for DockHail {
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

impl OwnedItem for DockHail {
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
}

impl CustomerSink<BreakerOutcome> for DockBuoy {
    type Sends = InterpreterRequests<DockHail>;

    fn deliver(self, outcome: BreakerOutcome) -> Self::Sends {
        let Self { serial, tether } = self;
        drop(tether);
        InterpreterRequests::one(DockHail { serial, outcome })
    }
}

/// A customer sink of a breaker whose effects this suite can read.
trait DockPilot:
    CustomerSink<
        BreakerOutcome,
        Sends: SendsFor<TimedEvent<User<Plot, BreakerMessage<Self>>>>
                   + SendsFor<TimedEvent<User<Plot, PartitionedBreakerMessage<u8, Self>>>>,
    >
{
    const VOICE: DockVoice;
    fn issued(serial: u64, tether: &Arc<()>) -> Self;
    fn heard(sends: Self::Sends) -> Vec<(u64, BreakerOutcome)>;
}

impl DockPilot for DockBuoy {
    const VOICE: DockVoice = DockVoice::Answers;

    fn issued(serial: u64, tether: &Arc<()>) -> Self {
        Self {
            serial,
            tether: Arc::clone(tether),
        }
    }

    fn heard(sends: Self::Sends) -> Vec<(u64, BreakerOutcome)> {
        sends
            .iter()
            .map(|hail| (hail.serial, hail.outcome))
            .collect()
    }
}

impl DockPilot for DiscardOutcome {
    const VOICE: DockVoice = DockVoice::Silent;

    fn issued(_: u64, _: &Arc<()>) -> Self {
        Self
    }

    fn heard(_: NoSends) -> Vec<(u64, BreakerOutcome)> {
        Vec::new()
    }
}

/// What a breaker shows of one gate.
#[derive(Clone, Debug, Eq, PartialEq)]
enum DockWater {
    Flowing { failures: u32, aloft: Vec<u64> },
    Shut { generation: u64 },
    Ajar { generation: u64, probe: Option<u64> },
    Spent,
}

impl DockWater {
    fn of<Route>(phase: &BreakerPhase<Route>) -> Self {
        match phase {
            BreakerPhase::Closed(ClosedPhase::Idle {
                consecutive_failures,
            }) => Self::Flowing {
                failures: *consecutive_failures,
                aloft: Vec::new(),
            },
            BreakerPhase::Closed(ClosedPhase::Awaiting {
                consecutive_failures,
                in_flight,
            }) => Self::Flowing {
                failures: *consecutive_failures,
                aloft: in_flight.keys().map(|attempt| attempt.0).collect(),
            },
            BreakerPhase::Open { generation } => Self::Shut {
                generation: generation.get(),
            },
            BreakerPhase::Probing { generation, phase } => Self::Ajar {
                generation: generation.get(),
                probe: match phase {
                    ProbePhase::Available => None,
                    ProbePhase::Awaiting { attempt, .. } => Some(attempt.0),
                },
            },
            BreakerPhase::Exhausted => Self::Spent,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DockLanding {
    Good,
    Bad,
}

/// All that one breaker turn published.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct DockWake {
    hails: Vec<(u64, BreakerOutcome)>,
    /// Name, generation and delay of each requested reset.
    resets: Vec<(u64, u64, Duration)>,
    /// Name and delay of each requested attempt lease.
    leases: Vec<(u64, Duration)>,
}

/// One breaker turn together with the exact requests, which the bench may ring later.
type DockBreakerTurn = Result<(DockWake, Vec<ScheduleAfter>, Vec<ScheduleAfter>), BreakerError>;

/// The two breakers behind one vocabulary.
enum DockLock<Pilot>
where
    Pilot: DockPilot,
{
    Single(Active<CircuitBreaker<Plot, Pilot>>),
    Partitioned(Active<PartitionedCircuitBreaker<u8, Plot, Pilot>>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DockBuild {
    Single,
    Partitioned { most: usize },
}

impl DockBuild {
    const fn most(self) -> usize {
        match self {
            Self::Single => 1,
            Self::Partitioned { most } => most,
        }
    }
}

fn dock_wake<Pilot>(
    hails: Vec<(u64, BreakerOutcome)>,
    resets: InterpreterRequests<ScheduleAfter>,
    leases: InterpreterRequests<ScheduleAfter>,
) -> (DockWake, Vec<ScheduleAfter>, Vec<ScheduleAfter>)
where
    Pilot: DockPilot,
{
    let wake = DockWake {
        hails,
        resets: resets
            .iter()
            .map(|bell| (bell.id.get(), bell.generation.get(), bell.after))
            .collect(),
        leases: leases
            .iter()
            .map(|bell| (bell.id.get(), bell.after))
            .collect(),
    };
    (wake, resets.into_requests(), leases.into_requests())
}

impl<Pilot> DockLock<Pilot>
where
    Pilot: DockPilot,
{
    fn build(build: DockBuild, policy: BreakerPolicy, base: TimerId) -> Self {
        match build {
            DockBuild::Single => {
                let Ok(initialized) = CircuitBreaker::from_policy(policy, base).initialize() else {
                    panic!("a breaker starts");
                };
                Self::Single(initialized.behavior)
            }
            DockBuild::Partitioned { most } => {
                let Ok(initialized) =
                    PartitionedCircuitBreaker::from_policy(policy, positive(most), base)
                        .initialize()
                else {
                    panic!("a breaker starts");
                };
                Self::Partitioned(initialized.behavior)
            }
        }
    }

    fn single(
        &mut self,
        event: EventLayer<TimerElapsed, BreakerMessage<Pilot>>,
    ) -> DockBreakerTurn {
        let Self::Single(breaker) = self else {
            panic!("this lock has partitions");
        };
        let event = match event {
            EventLayer::Owned(elapsed) => EventLayer::Owned(elapsed),
            EventLayer::Inner(message) => EventLayer::Inner(User::new(DOCK_CLIENT, message)),
        };
        let sends = breaker.transition(event)?.sends;
        Ok(dock_wake::<Pilot>(
            Pilot::heard(sends.replies),
            sends.schedules,
            sends.attempt_leases,
        ))
    }

    fn partitioned(
        &mut self,
        event: EventLayer<TimerElapsed, PartitionedBreakerMessage<u8, Pilot>>,
    ) -> DockBreakerTurn {
        let Self::Partitioned(breaker) = self else {
            panic!("this lock has one gate");
        };
        let event = match event {
            EventLayer::Owned(elapsed) => EventLayer::Owned(elapsed),
            EventLayer::Inner(message) => EventLayer::Inner(User::new(DOCK_CLIENT, message)),
        };
        let sends = breaker.transition(event)?.sends;
        Ok(dock_wake::<Pilot>(
            Pilot::heard(sends.replies),
            sends.schedules,
            sends.attempt_leases,
        ))
    }

    fn admit(&mut self, partition: u8, reply_to: Pilot) -> DockBreakerTurn {
        match self {
            Self::Single(_) => self.single(EventLayer::Inner(BreakerMessage::Admit { reply_to })),
            Self::Partitioned(_) => {
                self.partitioned(EventLayer::Inner(PartitionedBreakerMessage::Admit {
                    partition,
                    reply_to,
                }))
            }
        }
    }

    fn land(&mut self, attempt: BreakerAttempt, landing: DockLanding) -> DockBreakerTurn {
        match self {
            Self::Single(_) => self.single(EventLayer::Inner(match landing {
                DockLanding::Good => BreakerMessage::Succeeded { attempt },
                DockLanding::Bad => BreakerMessage::Failed { attempt },
            })),
            Self::Partitioned(_) => self.partitioned(EventLayer::Inner(match landing {
                DockLanding::Good => PartitionedBreakerMessage::Succeeded { attempt },
                DockLanding::Bad => PartitionedBreakerMessage::Failed { attempt },
            })),
        }
    }

    fn ring(&mut self, elapsed: TimerElapsed) -> DockBreakerTurn {
        match self {
            Self::Single(_) => self.single(EventLayer::Owned(elapsed)),
            Self::Partitioned(_) => self.partitioned(EventLayer::Owned(elapsed)),
        }
    }

    fn water(&self, partition: u8) -> Option<DockWater> {
        match self {
            Self::Single(breaker) => {
                (partition == 0).then(|| DockWater::of(breaker.definition().phase()))
            }
            Self::Partitioned(breaker) => breaker.definition().phase(&partition).map(DockWater::of),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Breakers: the model
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DockStanding {
    Current,
    Probe,
    Draining,
}

/// One admitted operation that has not ended.
#[derive(Clone, Copy, Debug)]
struct DockFlight {
    gate: u8,
    serial: u64,
    lease: u64,
    standing: DockStanding,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DockGate {
    Flowing { failures: u32 },
    Shut { generation: u64, reset: u64 },
    Ajar { generation: u64 },
}

/// How much a gate has to lose when it is displaced, least first.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum DockTrouble {
    Untroubled,
    Troubled,
    HalfOpen,
}

/// Both breakers described by who is in the air and how each gate stands.
#[derive(Clone, Debug)]
struct DockWaterway {
    policy: BreakerPolicy,
    most: usize,
    base: u64,
    attempts: u64,
    openings: u64,
    flights: BTreeMap<u64, DockFlight>,
    /// The gate that was least recently admitted comes first.
    gates: Vec<(u8, DockGate)>,
}

impl DockWaterway {
    const fn new(policy: BreakerPolicy, most: usize, base: u64) -> Self {
        Self {
            policy,
            most,
            base,
            attempts: 0,
            openings: 0,
            flights: BTreeMap::new(),
            gates: Vec::new(),
        }
    }

    /// The lowest timer name that no flight and no shut gate holds.
    fn spare_name(&self) -> u64 {
        let held: BTreeSet<u64> = self
            .flights
            .values()
            .map(|flight| flight.lease)
            .chain(self.gates.iter().filter_map(|(_, gate)| match gate {
                DockGate::Shut { reset, .. } => Some(*reset),
                DockGate::Flowing { .. } | DockGate::Ajar { .. } => None,
            }))
            .collect();
        (self.base..)
            .find(|name| !held.contains(name))
            .expect("names remain")
    }

    fn aloft(&self, gate: u8, standing: DockStanding) -> Vec<u64> {
        self.flights
            .iter()
            .filter(|(_, flight)| flight.gate == gate && flight.standing == standing)
            .map(|(attempt, _)| *attempt)
            .collect()
    }

    /// The gate a newcomer displaces: untroubled first, then troubled, then half-open.
    fn displaced(&self) -> Option<usize> {
        let busy: BTreeSet<u8> = self.flights.values().map(|flight| flight.gate).collect();
        self.gates
            .iter()
            .enumerate()
            .filter(|(_, (name, _))| !busy.contains(name))
            .filter_map(|(place, (_, gate))| match gate {
                DockGate::Flowing { failures: 0 } => Some((DockTrouble::Untroubled, place)),
                DockGate::Flowing { .. } => Some((DockTrouble::Troubled, place)),
                DockGate::Ajar { .. } => Some((DockTrouble::HalfOpen, place)),
                DockGate::Shut { .. } => None,
            })
            .min()
            .map(|(_, place)| place)
    }

    fn admit(&mut self, serial: u64, gate: u8) -> DockWake {
        let refused = |rejection| DockWake {
            hails: vec![(serial, BreakerOutcome::Rejected(rejection))],
            ..DockWake::default()
        };
        let standing = match self.gates.iter().position(|(name, _)| *name == gate) {
            Some(place) => {
                let standing = match self.gates[place].1 {
                    DockGate::Shut { generation, .. } => {
                        return refused(BreakerRejection::Open {
                            generation: TimerGeneration(generation),
                        });
                    }
                    DockGate::Flowing { .. } => DockStanding::Current,
                    DockGate::Ajar { .. } => DockStanding::Probe,
                };
                let most = match standing {
                    DockStanding::Probe => 1,
                    DockStanding::Current | DockStanding::Draining => {
                        self.policy.max_in_flight().get()
                    }
                };
                if self.aloft(gate, standing).len() == most {
                    return refused(BreakerRejection::Busy);
                }
                let entry = self.gates.remove(place);
                self.gates.push(entry);
                standing
            }
            None => {
                if self.gates.len() == self.most {
                    let Some(place) = self.displaced() else {
                        return refused(BreakerRejection::PartitionsExhausted);
                    };
                    self.gates.remove(place);
                }
                self.gates.push((gate, DockGate::Flowing { failures: 0 }));
                DockStanding::Current
            }
        };
        let lease = self.spare_name();
        let number = self.attempts;
        self.attempts += 1;
        self.flights.insert(
            number,
            DockFlight {
                gate,
                serial,
                lease,
                standing,
            },
        );
        let attempt = BreakerAttempt(number);
        DockWake {
            hails: vec![(
                serial,
                match standing {
                    DockStanding::Probe => BreakerOutcome::ProbeAdmitted { attempt },
                    DockStanding::Current | DockStanding::Draining => {
                        BreakerOutcome::Admitted { attempt }
                    }
                },
            )],
            leases: vec![(lease, self.policy.attempt_lease())],
            ..DockWake::default()
        }
    }

    fn land(&mut self, number: u64, landing: DockLanding) -> Result<DockWake, BreakerError> {
        let attempt = BreakerAttempt(number);
        let Some(flight) = self.flights.remove(&number) else {
            if number < self.attempts {
                return Ok(DockWake::default());
            }
            return Err(BreakerError::UnexpectedCompletion(match landing {
                DockLanding::Good => BreakerReport::Succeeded { attempt },
                DockLanding::Bad => BreakerReport::Failed { attempt },
            }));
        };
        let place = self
            .gates
            .iter()
            .position(|(name, _)| *name == flight.gate)
            .expect("a gate with a flight is never displaced");
        let mut wake = DockWake::default();
        let outcome = match (flight.standing, landing) {
            (DockStanding::Draining, DockLanding::Good) => {
                BreakerOutcome::DrainedSucceeded { attempt }
            }
            (DockStanding::Draining, DockLanding::Bad) => BreakerOutcome::DrainedFailed { attempt },
            (DockStanding::Current | DockStanding::Probe, DockLanding::Good) => {
                self.gates[place].1 = DockGate::Flowing { failures: 0 };
                BreakerOutcome::Succeeded { attempt }
            }
            (DockStanding::Current | DockStanding::Probe, DockLanding::Bad) => {
                let failures = match self.gates[place].1 {
                    DockGate::Flowing { failures } => failures + 1,
                    DockGate::Shut { .. } | DockGate::Ajar { .. } => self.policy.threshold().get(),
                };
                if failures < self.policy.threshold().get() {
                    self.gates[place].1 = DockGate::Flowing { failures };
                    BreakerOutcome::FailureRecorded {
                        attempt,
                        consecutive_failures: failures,
                    }
                } else {
                    for left in self.flights.values_mut() {
                        if left.gate == flight.gate {
                            left.standing = DockStanding::Draining;
                        }
                    }
                    let generation = self.openings;
                    self.openings += 1;
                    let reset = self.spare_name();
                    self.gates[place].1 = DockGate::Shut { generation, reset };
                    wake.resets
                        .push((reset, generation, self.policy.reset_after()));
                    BreakerOutcome::Opened {
                        attempt,
                        generation: TimerGeneration(generation),
                    }
                }
            }
        };
        wake.hails.push((flight.serial, outcome));
        Ok(wake)
    }

    /// The reset of one opening rang.
    fn reopen(&mut self, opening: u64) {
        for (_, gate) in &mut self.gates {
            if let DockGate::Shut { generation, .. } = *gate
                && generation == opening
            {
                *gate = DockGate::Ajar { generation };
            }
        }
    }

    fn water(&self, name: u8) -> Option<DockWater> {
        let (_, gate) = self.gates.iter().find(|(gate, _)| *gate == name)?;
        Some(match *gate {
            DockGate::Flowing { failures } => DockWater::Flowing {
                failures,
                aloft: self.aloft(name, DockStanding::Current),
            },
            DockGate::Shut { generation, .. } => DockWater::Shut { generation },
            DockGate::Ajar { generation } => DockWater::Ajar {
                generation,
                probe: self.aloft(name, DockStanding::Probe).first().copied(),
            },
        })
    }
}

// ---------------------------------------------------------------------------------------------
// Breakers: the bench that plays both
// ---------------------------------------------------------------------------------------------

/// What a requested breaker timer is for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DockPurpose {
    Lease(u64),
    Reset(u64),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DockTide {
    Admit(u8),
    /// End the flight that has been up longest.
    LandOldest(DockLanding),
    LandNewest(DockLanding),
    /// End any attempt ever admitted, most of which have ended already.
    Land(usize, DockLanding),
    RingOldest,
    RingNewest,
    Ring(usize),
    /// Ring the newest bell under a name another bell has.
    RingMisnamed,
    /// Complete an attempt nobody was ever given.
    LandUnadmitted(DockLanding),
}

const DOCK_RESET: Duration = Duration::from_millis(40);
const DOCK_LEASE: Duration = Duration::from_millis(900);
const DOCK_BASE: u64 = 70;

fn dock_policy(threshold: u32, flights: usize) -> BreakerPolicy {
    BreakerPolicy::new(times(threshold), DOCK_RESET)
        .and_then(|policy| policy.with_attempt_lease(DOCK_LEASE))
        .expect("positive delays")
        .with_max_in_flight(positive(flights))
}

struct DockYard<Pilot>
where
    Pilot: DockPilot,
{
    lock: DockLock<Pilot>,
    waterway: DockWaterway,
    tethers: Vec<Arc<()>>,
    bells: Vec<(ScheduleAfter, DockPurpose)>,
    trace: Vec<DockTide>,
}

impl<Pilot> DockYard<Pilot>
where
    Pilot: DockPilot,
{
    fn open(build: DockBuild, policy: BreakerPolicy) -> Self {
        Self {
            lock: DockLock::build(build, policy, TimerId(DOCK_BASE)),
            waterway: DockWaterway::new(policy, build.most(), DOCK_BASE),
            tethers: Vec::new(),
            bells: Vec::new(),
            trace: Vec::new(),
        }
    }

    fn admit(&mut self, gate: u8) -> DockBreakerTurn {
        let tether = Arc::new(());
        let serial = u64::try_from(self.tethers.len()).expect("a short history");
        let pilot = Pilot::issued(serial, &tether);
        self.tethers.push(tether);
        self.lock.admit(gate, pilot)
    }

    fn compare(&mut self, turn: DockBreakerTurn, forecast: Result<DockWake, BreakerError>) {
        let turn = turn.map(|(wake, resets, leases)| {
            for reset in resets {
                self.bells
                    .push((reset, DockPurpose::Reset(reset.generation.get())));
            }
            for lease in leases {
                assert!(
                    self.bells
                        .iter()
                        .all(|(bell, _)| bell.generation != lease.generation),
                    "two timers share one generation after {:?}",
                    self.trace
                );
                let attempt = self
                    .waterway
                    .attempts
                    .checked_sub(1)
                    .expect("a lease follows an admission");
                self.bells.push((lease, DockPurpose::Lease(attempt)));
            }
            wake
        });
        let forecast = forecast.map(|mut wake| {
            if Pilot::VOICE == DockVoice::Silent {
                wake.hails.clear();
            }
            wake
        });
        assert_eq!(turn, forecast, "after {:?}", self.trace);
        for gate in 0..5 {
            let shown = self.lock.water(gate);
            let expected = match (&self.lock, self.waterway.water(gate)) {
                // A single breaker has its gate before the first admission.
                (DockLock::Single(_), None) if gate == 0 => Some(DockWater::Flowing {
                    failures: 0,
                    aloft: Vec::new(),
                }),
                (_, expected) => expected,
            };
            assert_eq!(shown, expected, "gate {gate} after {:?}", self.trace);
        }
        match &self.lock {
            DockLock::Single(breaker) => assert_eq!(
                breaker.definition().draining_flights(),
                self.waterway.aloft(0, DockStanding::Draining).len(),
                "after {:?}",
                self.trace
            ),
            DockLock::Partitioned(breaker) => assert_eq!(
                breaker.definition().partitions(),
                self.waterway.gates.len(),
                "after {:?}",
                self.trace
            ),
        }
        if Pilot::VOICE == DockVoice::Answers {
            self.count_copies();
        }
    }

    /// A breaker holds one copy of each capability it still owes an outcome, and no other.
    fn count_copies(&self) {
        for (serial, tether) in self.tethers.iter().enumerate() {
            let owed = self
                .waterway
                .flights
                .values()
                .filter(|flight| usize::try_from(flight.serial) == Ok(serial))
                .count();
            assert_eq!(
                Arc::strong_count(tether),
                owed + 1,
                "customer {serial} after {:?}",
                self.trace
            );
        }
    }

    fn ring(&mut self, pick: usize) {
        let Some((bell, purpose)) = self.bells.get(pick).copied() else {
            return;
        };
        let turn = self.lock.ring(TimerElapsed::new(bell.id, bell.generation));
        let forecast = match purpose {
            DockPurpose::Lease(attempt) => self.waterway.land(attempt, DockLanding::Bad),
            DockPurpose::Reset(opening) => {
                self.waterway.reopen(opening);
                Ok(DockWake::default())
            }
        };
        self.compare(turn, forecast);
    }

    fn land(&mut self, attempt: u64, landing: DockLanding) {
        let turn = self.lock.land(BreakerAttempt(attempt), landing);
        let forecast = self.waterway.land(attempt, landing);
        self.compare(turn, forecast);
    }

    fn play(&mut self, tide: DockTide) {
        self.trace.push(tide);
        match tide {
            DockTide::Admit(gate) => {
                let serial = u64::try_from(self.tethers.len()).expect("a short history");
                let turn = self.admit(gate);
                let forecast = self.waterway.admit(serial, gate);
                self.compare(turn, Ok(forecast));
            }
            DockTide::LandOldest(landing) => {
                if let Some(attempt) = self.waterway.flights.keys().next().copied() {
                    self.land(attempt, landing);
                }
            }
            DockTide::LandNewest(landing) => {
                if let Some(attempt) = self.waterway.flights.keys().next_back().copied() {
                    self.land(attempt, landing);
                }
            }
            DockTide::Land(pick, landing) => {
                let attempt = u64::try_from(pick).expect("a short history");
                if attempt < self.waterway.attempts {
                    self.land(attempt, landing);
                }
            }
            DockTide::RingOldest => self.ring(0),
            DockTide::RingNewest => {
                if let Some(pick) = self.bells.len().checked_sub(1) {
                    self.ring(pick);
                }
            }
            DockTide::Ring(pick) => self.ring(pick),
            DockTide::RingMisnamed => {
                if let Some((bell, _)) = self.bells.last().copied() {
                    let wrong = TimerId(bell.id.get() + 1);
                    let turn = self.lock.ring(TimerElapsed::new(wrong, bell.generation));
                    self.compare(turn, Ok(DockWake::default()));
                }
            }
            DockTide::LandUnadmitted(landing) => {
                self.land(self.waterway.attempts, landing);
                self.land(u64::MAX, landing);
            }
        }
    }

    fn play_all(&mut self, tides: &[DockTide]) {
        for tide in tides {
            self.play(*tide);
        }
    }

    /// End every flight; every capability then has been spent.
    fn clear(&mut self) {
        while let Some(attempt) = self.waterway.flights.keys().next().copied() {
            self.land(attempt, DockLanding::Good);
        }
    }
}

fn dock_every_tide<Pilot>(
    build: DockBuild,
    policy: BreakerPolicy,
    alphabet: &[DockTide],
    depth: u32,
) where
    Pilot: DockPilot,
{
    for code in 0..alphabet.len().pow(depth) {
        let mut rest = code;
        let mut yard = DockYard::<Pilot>::open(build, policy);
        for _ in 0..depth {
            yard.play(alphabet[rest % alphabet.len()]);
            rest /= alphabet.len();
        }
        yard.clear();
    }
}

const DOCK_SINGLE_TIDES: [DockTide; 7] = [
    DockTide::Admit(0),
    DockTide::LandOldest(DockLanding::Good),
    DockTide::LandOldest(DockLanding::Bad),
    DockTide::LandNewest(DockLanding::Bad),
    DockTide::RingOldest,
    DockTide::RingNewest,
    DockTide::RingMisnamed,
];

#[test]
fn breaker_every_short_history_equals_the_waterway() {
    for (threshold, flights) in [(1, 1), (1, 2), (2, 1), (2, 2)] {
        dock_every_tide::<DockBuoy>(
            DockBuild::Single,
            dock_policy(threshold, flights),
            &DOCK_SINGLE_TIDES,
            5,
        );
    }
}

#[test]
fn breaker_a_discarded_outcome_changes_no_other_lane() {
    for (threshold, flights) in [(1, 1), (2, 2)] {
        for build in [DockBuild::Single, DockBuild::Partitioned { most: 1 }] {
            dock_every_tide::<DiscardOutcome>(
                build,
                dock_policy(threshold, flights),
                &DOCK_SINGLE_TIDES,
                4,
            );
        }
    }
    let NoSends = CustomerSink::<BreakerOutcome>::deliver(
        DiscardOutcome,
        BreakerOutcome::Rejected(BreakerRejection::Busy),
    );
    let NoSends = CustomerSink::<BreakerOutcome>::deliver_rejected(
        DiscardOutcome,
        BreakerOutcome::Rejected(BreakerRejection::Busy),
    );
}

#[test]
fn breaker_a_lease_and_a_reset_each_use_their_own_delay() {
    for build in [DockBuild::Single, DockBuild::Partitioned { most: 1 }] {
        let mut lock = DockLock::<DockBuoy>::build(build, dock_policy(1, 1), TimerId(DOCK_BASE));
        let tether = Arc::new(());
        let (admitted, _, leases) = lock
            .admit(0, DockBuoy::issued(1, &tether))
            .expect("an admission");
        assert_eq!(admitted.leases, [(DOCK_BASE, DOCK_LEASE)]);
        assert_eq!(admitted.resets, []);
        let lease = sole(leases);
        let (opened, resets, _) = lock
            .ring(TimerElapsed::new(lease.id, lease.generation))
            .expect("an expired lease");
        assert_eq!(opened.leases, []);
        assert_eq!(opened.resets, [(DOCK_BASE, 0, DOCK_RESET)]);
        assert_eq!(
            opened.hails,
            [(
                1,
                BreakerOutcome::Opened {
                    attempt: BreakerAttempt(0),
                    generation: sole(resets).generation,
                }
            )]
        );
    }
}

#[test]
fn breaker_a_completion_nobody_was_admitted_for_is_an_error() {
    for build in [DockBuild::Single, DockBuild::Partitioned { most: 2 }] {
        let mut yard = DockYard::<DockBuoy>::open(build, dock_policy(2, 2));
        yard.play_all(&[
            DockTide::LandUnadmitted(DockLanding::Good),
            DockTide::Admit(0),
            DockTide::LandUnadmitted(DockLanding::Bad),
            DockTide::LandOldest(DockLanding::Good),
            DockTide::Land(0, DockLanding::Good),
            DockTide::Land(0, DockLanding::Bad),
            DockTide::LandUnadmitted(DockLanding::Good),
        ]);
    }
}

#[test]
fn partitioned_every_short_history_equals_the_waterway() {
    let alphabet = [
        DockTide::Admit(0),
        DockTide::Admit(1),
        DockTide::Admit(2),
        DockTide::LandOldest(DockLanding::Good),
        DockTide::LandOldest(DockLanding::Bad),
        DockTide::LandNewest(DockLanding::Bad),
        DockTide::RingNewest,
    ];
    for (threshold, flights, most) in [(1, 1, 2), (2, 1, 2), (1, 2, 1), (2, 2, 2)] {
        dock_every_tide::<DockBuoy>(
            DockBuild::Partitioned { most },
            dock_policy(threshold, flights),
            &alphabet,
            5,
        );
    }
}

/// A newcomer displaces the least recently admitted idle gate, untroubled gates first.
#[test]
fn partitioned_displacement_follows_trouble_before_recency() {
    let good = DockTide::LandOldest(DockLanding::Good);
    let bad = DockTide::LandOldest(DockLanding::Bad);
    let mut yard =
        DockYard::<DockBuoy>::open(DockBuild::Partitioned { most: 3 }, dock_policy(2, 1));
    // Gate 0 is troubled, gate 1 half-open, gate 2 untroubled and most recent.
    yard.play_all(&[DockTide::Admit(0), bad]);
    yard.play_all(&[DockTide::Admit(1), bad, DockTide::Admit(1), bad]);
    yard.play(DockTide::RingNewest);
    yard.play_all(&[DockTide::Admit(2), good]);
    for (newcomer, displaced) in [(3, 2), (4, 0)] {
        yard.play(DockTide::Admit(newcomer));
        assert_eq!(yard.lock.water(displaced), None);
    }
    yard.play(DockTide::Admit(0));
    assert_eq!(yard.lock.water(1), None);
    // All three gates are busy now.
    yard.play(DockTide::Admit(1));
    assert_eq!(yard.lock.water(1), None);
    yard.clear();
}

/// Only an admission counts as use: a refused one leaves the order of displacement alone.
#[test]
fn partitioned_a_refused_admission_does_not_renew_a_gate() {
    let good = DockTide::LandOldest(DockLanding::Good);
    for (visits, displaced, kept) in [(&[DockTide::Admit(0), good][..], 1, 0), (&[][..], 0, 1)] {
        let mut yard =
            DockYard::<DockBuoy>::open(DockBuild::Partitioned { most: 2 }, dock_policy(2, 1));
        yard.play_all(&[DockTide::Admit(0), good, DockTide::Admit(1), good]);
        yard.play_all(visits);
        yard.play(DockTide::Admit(2));
        assert_eq!(yard.lock.water(displaced), None);
        assert!(yard.lock.water(kept).is_some());
    }
    let mut yard =
        DockYard::<DockBuoy>::open(DockBuild::Partitioned { most: 2 }, dock_policy(2, 1));
    yard.play_all(&[
        DockTide::Admit(0),
        DockTide::Admit(1),
        // Gate 0 is busy, so this changes nothing.
        DockTide::Admit(0),
        good,
        good,
        DockTide::Admit(2),
    ]);
    assert_eq!(yard.lock.water(0), None);
    assert!(yard.lock.water(1).is_some());
}

fn dock_any_tide(gates: u8) -> impl Strategy<Value = DockTide> {
    let landing = || prop::sample::select(vec![DockLanding::Good, DockLanding::Bad]);
    prop_oneof![
        8 => (0..gates).prop_map(DockTide::Admit),
        3 => landing().prop_map(DockTide::LandOldest),
        3 => landing().prop_map(DockTide::LandNewest),
        2 => ((0_usize..40), landing()).prop_map(|(pick, landing)| DockTide::Land(pick, landing)),
        3 => Just(DockTide::RingNewest),
        2 => (0_usize..60).prop_map(DockTide::Ring),
        1 => Just(DockTide::RingMisnamed),
        1 => landing().prop_map(DockTide::LandUnadmitted),
    ]
}

proptest! {
    #![proptest_config(unpersisted())]

    #[test]
    fn breaker_generated_histories_equal_the_waterway(
        threshold in 1_u32..4,
        flights in 1_usize..4,
        tides in vec(dock_any_tide(1), 0..120),
    ) {
        let mut yard =
            DockYard::<DockBuoy>::open(DockBuild::Single, dock_policy(threshold, flights));
        yard.play_all(&tides);
        yard.clear();
    }

    #[test]
    fn partitioned_generated_histories_equal_the_waterway(
        threshold in 1_u32..4,
        flights in 1_usize..4,
        most in 1_usize..5,
        tides in vec(dock_any_tide(5), 0..160),
    ) {
        let mut yard = DockYard::<DockBuoy>::open(
            DockBuild::Partitioned { most },
            dock_policy(threshold, flights),
        );
        yard.play_all(&tides);
        yard.clear();
    }
}

// ---------------------------------------------------------------------------------------------
// An interpreter that stops part of the way through one turn
// ---------------------------------------------------------------------------------------------

/// A request of a batcher or breaker turn, named apart from its contents.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DockMark {
    Watch,
    Bell(u64),
    Sailing(u64),
    Answer(u64),
    Notice,
    Hail(u64),
}

trait DockMarked: OwnedItem {
    fn mark(&self) -> DockMark;
    fn receipt(self) -> Self::Accepted;
}

impl DockMarked for ObservePeer<Plot> {
    fn mark(&self) -> DockMark {
        DockMark::Watch
    }

    fn receipt(self) {}
}

impl DockMarked for ScheduleAfter {
    fn mark(&self) -> DockMark {
        DockMark::Bell(self.id.get())
    }

    fn receipt(self) -> TimerScheduled {
        TimerScheduled {
            id: self.id,
            generation: self.generation,
        }
    }
}

impl DockMarked for Delivery<DockWork> {
    fn mark(&self) -> DockMark {
        DockMark::Sailing(self.message.token.get())
    }

    fn receipt(self) {}
}

impl DockMarked for Answered<DockReceipt> {
    fn mark(&self) -> DockMark {
        DockMark::Answer(self.serial)
    }

    fn receipt(self) {}
}

impl DockMarked for Gazetted<BatcherLifecycle<u8, DockCrate>> {
    fn mark(&self) -> DockMark {
        DockMark::Notice
    }

    fn receipt(self) {}
}

impl DockMarked for DockHail {
    fn mark(&self) -> DockMark {
        DockMark::Hail(self.serial)
    }

    fn receipt(self) {}
}

/// Takes requests in order and faults on the one at `fault`.
struct DockClerk {
    fault: Option<usize>,
    taken: Vec<DockMark>,
}

impl<Item, RootEvent, Path> InterpretItem<Item, RootEvent, Path> for DockClerk
where
    Item: DockMarked,
{
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<Item>,
        received: &'a mut Option<<Item as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        Item: 'a,
    {
        async move {
            let item = input.take().expect("a request is offered with its input");
            if self.fault == Some(self.taken.len()) {
                *received = Some(ItemSettlement::Corrupt {
                    item,
                    fault: InterpreterFault::CorruptTraversal,
                });
                return;
            }
            self.taken.push(item.mark());
            *received = Some(ItemSettlement::Accepted(item.receipt()));
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DockRow {
    Taken,
    Spoiled(DockMark),
    Untouched(DockMark),
}

fn dock_rows<Item>(settled: &[ActionItemResult<Item>]) -> Vec<DockRow>
where
    Item: DockMarked,
{
    settled
        .iter()
        .map(|settled| match settled {
            SettledItem::Attempted(ItemSettlement::Accepted(_)) => DockRow::Taken,
            SettledItem::Attempted(ItemSettlement::Corrupt { item, .. }) => {
                DockRow::Spoiled(item.mark())
            }
            SettledItem::Attempted(
                ItemSettlement::Rejected { .. } | ItemSettlement::Blocked { .. },
            ) => panic!("this clerk neither rejects nor blocks"),
            SettledItem::Unattempted(item) => DockRow::Untouched(item.mark()),
        })
        .collect()
}

/// Fault at every place of one turn: what came before was taken once, and the rest returns whole.
fn dock_halted_everywhere<Product>(
    stage: impl Fn() -> Product,
    rows: fn(Product::Settlements) -> Vec<DockRow>,
    expected: &[DockMark],
) where
    Product: InterpretSends<DockClerk, (), Here>,
{
    for place in 0..=expected.len() {
        let mut clerk = DockClerk {
            fault: Some(place),
            taken: Vec::new(),
        };
        let mut progress = Some(InterpretationProgress::Original(stage()));
        {
            let walk = pin!(Product::interpret(&mut progress, &mut clerk));
            let polled = walk.poll(&mut Context::from_waker(Waker::noop()));
            assert_eq!(polled, Poll::Ready(()), "this clerk never waits");
        }
        let settled = match progress {
            Some(InterpretationProgress::Completed(Interpretation::Complete(settled))) => {
                assert_eq!(place, expected.len(), "a fault at {place} was lost");
                settled
            }
            Some(InterpretationProgress::Completed(Interpretation::Corrupt(settled))) => {
                assert!(place < expected.len(), "a clean walk ended as corrupt");
                settled
            }
            Some(InterpretationProgress::Original(_) | InterpretationProgress::Interpreting(_))
            | None => panic!("the walk did not finish at {place}"),
        };
        let forecast: Vec<_> = expected
            .iter()
            .enumerate()
            .map(|(index, mark)| match index.cmp(&place) {
                std::cmp::Ordering::Less => DockRow::Taken,
                std::cmp::Ordering::Equal => DockRow::Spoiled(*mark),
                std::cmp::Ordering::Greater => DockRow::Untouched(*mark),
            })
            .collect();
        let settled = rows(settled);
        assert_eq!(settled, forecast, "a fault at {place}");
        assert_eq!(clerk.taken, expected[..place], "a fault at {place}");
    }
}

type DockBatcherSends = <DockPacker<Slip<DockReceipt>> as Behavior>::Sends;

fn dock_batcher_rows(settled: <DockBatcherSends as SendSettlements>::Settlements) -> Vec<DockRow> {
    let mut rows = dock_rows(&settled.observations);
    rows.extend(dock_rows(&settled.linger_timers.into_inputs()));
    rows.extend(dock_rows(&settled.batches.into_inputs()));
    rows.extend(dock_rows(&settled.outcomes));
    rows.extend(dock_rows(&settled.lifecycle));
    rows
}

#[test]
fn batcher_a_turn_is_kept_whole_wherever_its_interpreter_stops() {
    // The first batch of a batcher: watch, batch, answer.
    let opening = || {
        let mut bench = DockBench::<Slip<DockReceipt>>::open(dock_limits(1, 1, 1, None));
        let Ok(actions) = bench.packer.transition(BatcherEvent::Command(User::new(
            DOCK_CLIENT,
            BatcherMessage::Add {
                partition: 0,
                item: DockCrate(1),
                reply_to: Slip::numbered(1),
            },
        )));
        actions.sends
    };
    dock_halted_everywhere::<DockBatcherSends>(
        opening,
        dock_batcher_rows,
        &[DockMark::Watch, DockMark::Sailing(1), DockMark::Answer(1)],
    );
    // A lost downstream: watch again, two released batches, two notices.
    let released = || {
        let mut bench = DockBench::<Slip<DockReceipt>>::open(dock_limits(1, 1, 2, None));
        bench.play_all(&[DockMove::Add(0), DockMove::Add(0), DockMove::Add(1)]);
        let Ok(actions) = bench
            .packer
            .transition(BatcherEvent::PeerStopped(PeerStopped::new(
                DOCK_DOWNSTREAM,
                Ok(Exit::Normal),
            )));
        actions.sends
    };
    dock_halted_everywhere::<DockBatcherSends>(
        released,
        dock_batcher_rows,
        &[
            DockMark::Watch,
            DockMark::Sailing(2),
            DockMark::Notice,
            DockMark::Notice,
        ],
    );
}

type DockBreakerSends = <PartitionedCircuitBreaker<u8, Plot, DockBuoy> as Behavior>::Sends;

fn dock_breaker_rows(settled: <DockBreakerSends as SendSettlements>::Settlements) -> Vec<DockRow> {
    let mut rows = dock_rows(&settled.replies);
    rows.extend(dock_rows(&settled.schedules));
    rows.extend(dock_rows(&settled.attempt_leases));
    rows
}

#[test]
fn partitioned_a_turn_is_kept_whole_wherever_its_interpreter_stops() {
    let breaker = || {
        let Ok(initialized) = PartitionedCircuitBreaker::from_policy(
            dock_policy(1, 1),
            positive(1),
            TimerId(DOCK_BASE),
        )
        .initialize() else {
            panic!("a breaker starts");
        };
        initialized.behavior
    };
    let admission = || {
        EventLayer::Inner(User::new(
            DOCK_CLIENT,
            PartitionedBreakerMessage::Admit {
                partition: 0,
                reply_to: DockBuoy::issued(5, &Arc::new(())),
            },
        ))
    };
    dock_halted_everywhere::<DockBreakerSends>(
        || {
            breaker()
                .transition(admission())
                .expect("an admission")
                .sends
        },
        dock_breaker_rows,
        &[DockMark::Hail(5), DockMark::Bell(DOCK_BASE)],
    );
    dock_halted_everywhere::<DockBreakerSends>(
        || {
            let mut breaker = breaker();
            let admitted = breaker.transition(admission()).expect("an admission");
            drop(admitted);
            breaker
                .transition(EventLayer::Inner(User::new(
                    DOCK_CLIENT,
                    PartitionedBreakerMessage::Failed {
                        attempt: BreakerAttempt(0),
                    },
                )))
                .expect("a completion")
                .sends
        },
        dock_breaker_rows,
        &[DockMark::Hail(5), DockMark::Bell(DOCK_BASE)],
    );
}
