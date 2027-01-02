//! DynamicSupervisor requests, events, commands, replies, lifecycle, and diagnostics.

use core::num::NonZeroU64;
use core::sync::atomic::{AtomicU64, Ordering};

use behavior::{
    ActionItemResult, Address, Behavior, BehaviorAddr, Births, ChildInputReason, ChildReport,
    CreationsSettled, EndpointAddress, EstablishedActor, EventIngress, InjectEvent,
    InterpreterFault, Protocol, RecoverEvent, User, UserEvent,
};

use crate::protocol::ChildCreationSettlement;
use crate::proxy::ProxyDiagnostic;
use crate::proxy::{InitialWorkerOutcome, ProxyInputResult, ProxyOutcome, ProxyPhase, StableProxy};
use crate::worker::{WorkerAttempt, WorkerSubmission};
use crate::{
    ChildStopped, EstablishedReplies, ReplyChannel, ScheduleAfter, ShutdownRequested, TimerElapsed,
    WorkerCreationRejection,
};

/// Named request lanes in their declared interpretation order.
#[doc(hidden)]
#[derive(behavior_macros::Sends)]
pub struct DynamicSupervisorRequests<
    ProxyObservations,
    ProxyOperations,
    ShutdownSchedules,
    StartReplies,
    ReplaceReplies,
    StopReplies,
    QueryReplies,
    CancelReplies,
    Lifecycle,
    Diagnostics,
> {
    pub proxy_observations: ProxyObservations,
    pub proxy_operations: ProxyOperations,
    pub shutdown_schedules: ShutdownSchedules,
    pub start_replies: StartReplies,
    pub replace_replies: ReplaceReplies,
    pub stop_replies: StopReplies,
    pub query_replies: QueryReplies,
    pub cancel_replies: CancelReplies,
    pub lifecycle: Lifecycle,
    pub diagnostics: Diagnostics,
}

/// Diagnostic value requiring one routed attempt or terminal custody.
pub enum DynamicDiagnostic<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    RejectedProxyOutcome {
        report: ChildReport<ProxyOutcome<Worker>>,
    },
    ProxyDiagnosticReported {
        report: ChildReport<ProxyDiagnostic<Worker>>,
    },
    ProxyInputRejected {
        key: Key,
        generation: u64,
        input: ProxyInputResult<behavior::Here, Worker>,
    },
    ProxyCreationRejected {
        key: Key,
        generation: u64,
        creation: ChildCreationSettlement<BehaviorAddr<Worker>, StableProxy<Worker>>,
    },
    ProxyShutdownRejected {
        key: Key,
        generation: u64,
        input: ProxyInputResult<behavior::Here, Worker>,
    },
    RejectedProxyStop {
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    },
}

/// Complete typed input sum for one dynamic supervisor.
#[doc(hidden)]
pub enum DynamicSupervisorEvent<Key, Worker, Replies = EstablishedReplies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    Command(User<BehaviorAddr<Worker>, DynamicCommand<Key, Worker, Replies>>),
    ProxyCreationsSettled(CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>),
    ProxyInputSettled(ProxyInputResult<behavior::Here, Worker>),
    ProxyReported(ChildReport<ProxyOutcome<Worker>>),
    ProxyDiagnosed(ChildReport<ProxyDiagnostic<Worker>>),
    ProxyStopped(ChildStopped<BehaviorAddr<Worker>>),
    Shutdown(ShutdownRequested),
    ShutdownScheduleSettled(ActionItemResult<ScheduleAfter>),
    ShutdownElapsed(TimerElapsed),
}

impl<Key, Worker, Replies> InjectEvent<ShutdownRequested, behavior::Here>
    for DynamicSupervisorEvent<Key, Worker, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn inject_at(input: ShutdownRequested) -> Self {
        Self::Shutdown(input)
    }
}

impl<Key, Worker, Replies> EventIngress<ScheduleAfter, ActionItemResult<ScheduleAfter>>
    for DynamicSupervisorEvent<Key, Worker, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn ingress(input: ActionItemResult<ScheduleAfter>) -> Self {
        Self::ShutdownScheduleSettled(input)
    }
}

impl<Key, Worker, Replies> InjectEvent<TimerElapsed, behavior::Here>
    for DynamicSupervisorEvent<Key, Worker, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn inject_at(input: TimerElapsed) -> Self {
        Self::ShutdownElapsed(input)
    }
}

impl<Key, Worker, Replies> RecoverEvent<TimerElapsed, behavior::Here>
    for DynamicSupervisorEvent<Key, Worker, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn recover(event: Self) -> Result<TimerElapsed, Self> {
        match event {
            Self::ShutdownElapsed(elapsed) => Ok(elapsed),
            input => Err(input),
        }
    }
}

impl<Key, Worker, Replies> UserEvent for DynamicSupervisorEvent<Key, Worker, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    type Addr = BehaviorAddr<Worker>;
    type Message = DynamicCommand<Key, Worker, Replies>;

    fn user(from: Self::Addr, message: Self::Message) -> Self {
        Self::Command(User::new(from, message))
    }

    fn into_user(self) -> Result<User<Self::Addr, Self::Message>, Self> {
        match self {
            Self::Command(command) => Ok(command),
            input => Err(input),
        }
    }
}

impl<Key, Worker, Replies>
    EventIngress<
        Births<StableProxy<Worker>>,
        CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>,
    > for DynamicSupervisorEvent<Key, Worker, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn ingress(input: CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>) -> Self {
        Self::ProxyCreationsSettled(input)
    }
}

impl<Key, Worker, Replies>
    InjectEvent<CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>, behavior::Here>
    for DynamicSupervisorEvent<Key, Worker, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn inject_at(input: CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>) -> Self {
        Self::ProxyCreationsSettled(input)
    }
}

impl<Key, Worker, Replies> EventIngress<behavior::Here, ProxyInputResult<behavior::Here, Worker>>
    for DynamicSupervisorEvent<Key, Worker, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn ingress(input: ProxyInputResult<behavior::Here, Worker>) -> Self {
        Self::ProxyInputSettled(input)
    }
}

impl<Key, Worker, Replies> InjectEvent<ProxyInputResult<behavior::Here, Worker>, behavior::Here>
    for DynamicSupervisorEvent<Key, Worker, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn inject_at(input: ProxyInputResult<behavior::Here, Worker>) -> Self {
        Self::ProxyInputSettled(input)
    }
}

impl<Key, Worker, Replies>
    EventIngress<Births<StableProxy<Worker>>, ChildReport<ProxyOutcome<Worker>>>
    for DynamicSupervisorEvent<Key, Worker, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn ingress(input: ChildReport<ProxyOutcome<Worker>>) -> Self {
        Self::ProxyReported(input)
    }
}

impl<Key, Worker, Replies>
    EventIngress<Births<StableProxy<Worker>>, ChildReport<ProxyDiagnostic<Worker>>>
    for DynamicSupervisorEvent<Key, Worker, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn ingress(input: ChildReport<ProxyDiagnostic<Worker>>) -> Self {
        Self::ProxyDiagnosed(input)
    }
}

impl<Key, Worker, Replies> InjectEvent<ChildReport<ProxyDiagnostic<Worker>>, behavior::Here>
    for DynamicSupervisorEvent<Key, Worker, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn inject_at(input: ChildReport<ProxyDiagnostic<Worker>>) -> Self {
        Self::ProxyDiagnosed(input)
    }
}

impl<Key, Worker, Replies> RecoverEvent<ChildReport<ProxyDiagnostic<Worker>>, behavior::Here>
    for DynamicSupervisorEvent<Key, Worker, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn recover(event: Self) -> Result<ChildReport<ProxyDiagnostic<Worker>>, Self> {
        match event {
            Self::ProxyDiagnosed(report) => Ok(report),
            input => Err(input),
        }
    }
}

impl<Key, Worker, Replies> InjectEvent<ChildReport<ProxyOutcome<Worker>>, behavior::Here>
    for DynamicSupervisorEvent<Key, Worker, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn inject_at(input: ChildReport<ProxyOutcome<Worker>>) -> Self {
        Self::ProxyReported(input)
    }
}

impl<Key, Worker, Replies> InjectEvent<ChildStopped<BehaviorAddr<Worker>>, behavior::Here>
    for DynamicSupervisorEvent<Key, Worker, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn inject_at(input: ChildStopped<BehaviorAddr<Worker>>) -> Self {
        Self::ProxyStopped(input)
    }
}

/// Why one keyed service is being removed after its proxy drains.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EntryRetirement {
    /// The accepted worker change was cancelled.
    Cancellation,
    /// The initial worker could not become ready.
    StartFailed,
    /// Policy selected retirement after the ready worker stopped.
    UnexpectedWorkerStopped,
    /// An admitted explicit stop observed the stable proxy's exact exit.
    Stop,
    /// Global supervisor shutdown drained or proved absent this entry.
    Shutdown,
    /// The stable proxy stopped although nothing had asked it to.
    ProxyStopped,
}

/// Exact reason an admitted keyed-service stop could not complete normally.
pub enum EntryStopFailureReason {
    /// The child input capability rejected the shutdown request.
    ControlRejected(ChildInputReason),
    /// The interpreter violated its child-input contract.
    InterpreterCorrupt(InterpreterFault),
    /// Product traversal ended before attempting the shutdown request.
    InterpretationSkipped,
}

/// Typed failure of one admitted explicit keyed-service stop.
///
/// The settlement reason and optional exact proxy stop are independent current
/// values. A missing stop permits restoration; a present stop requires entry
/// retirement.
pub struct EntryStopFailure<A>
where
    A: Address,
{
    pub(super) reason: EntryStopFailureReason,
    pub(super) stopped: Option<ChildStopped<A>>,
}

impl<A> EntryStopFailure<A>
where
    A: Address,
{
    /// Borrow the exact shutdown-settlement reason.
    #[must_use]
    pub const fn reason(&self) -> &EntryStopFailureReason {
        &self.reason
    }

    /// Borrow the exact proxy stop when it arrived before settlement failed.
    #[must_use]
    pub const fn stopped(&self) -> Option<&ChildStopped<A>> {
        self.stopped.as_ref()
    }

    /// Transfer the complete independent reason and proxy-stop values.
    #[must_use]
    pub fn into_parts(self) -> (EntryStopFailureReason, Option<ChildStopped<A>>) {
        (self.reason, self.stopped)
    }
}

/// Management operation whose cancellation is durably completed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerChange {
    /// Creation of the entry's first worker.
    Start,
    /// Replacement of an existing or unavailable worker.
    Replacement,
}

/// Why an accepted worker change cannot publish availability.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerChangeInterruption {
    /// An admitted explicit Stop interrupted an initial start.
    ExplicitStop {
        /// Exact stop operation, distinct from the interrupted start operation.
        operation: u64,
    },
    /// Supervisor shutdown interrupted the named worker-change kind.
    SupervisorShutdown { change: WorkerChange },
    /// The stable proxy stopped before it finished the named worker change.
    ProxyStopped { change: WorkerChange },
}

/// Complete worker-custody result of one cancelled management operation.
pub enum CancellationOutcome<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    /// The complete worker submission returned through the cancellation reply.
    WorkerReturned,
    /// The emitted proxy input was rejected and moved to diagnostic custody.
    ProxyInputRejected,
    /// The proxy produced a late result retained by the lifecycle owner.
    ProxyReported { outcome: ProxyOutcome<Worker> },
}

/// Complete worker disposition when a start is interrupted before availability.
pub enum InterruptedWorker<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    /// The worker never left the supervisor's local submission.
    Submission(WorkerSubmission<Worker>),
    /// The emitted proxy input was rejected and moved to diagnostic custody.
    ProxyInputRejected,
    /// The proxy returned the exact result of the interrupted input.
    ProxyReported(ProxyOutcome<Worker>),
}

/// Exact replacement failure values not retained by the next service state.
pub enum ReplacementFailure<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    /// StableProxy refused the input without changing its current worker.
    ProxyRefused { worker: Worker, phase: ProxyPhase },
    /// StableProxy returned the worker after exhausting fresh attempt IDs.
    WorkerAttemptsExhausted { worker: Worker },
    /// Successor creation failed before a worker was committed.
    WorkerCreationRejected {
        rejection: WorkerCreationRejection<Worker>,
        stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
    },
    /// A committed successor could not become available and was drained.
    WorkerUnavailable {
        drain: crate::proxy::ProxyDrain<Worker>,
    },
}

/// Durable dynamic-supervisor lifecycle message.
pub enum DynamicLifecycle<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Started {
        key: Key,
        generation: u64,
        operation: u64,
        proxy: EstablishedActor<StableProxy<Worker>>,
    },
    StartCreationRejected {
        key: Key,
        generation: u64,
        submission: WorkerSubmission<Worker>,
        creation: ChildCreationSettlement<BehaviorAddr<Worker>, StableProxy<Worker>>,
    },
    WorkerChangeInterrupted {
        key: Key,
        generation: u64,
        operation: u64,
        interruption: WorkerChangeInterruption,
        worker: InterruptedWorker<Worker>,
    },
    StartInputRejected {
        key: Key,
        generation: u64,
    },
    ReplacementInputRejected {
        key: Key,
        generation: u64,
        operation: u64,
    },
    StartOutcomeRejected {
        key: Key,
        generation: u64,
        operation: u64,
        outcome: InitialWorkerOutcome<Worker>,
    },
    Replaced {
        key: Key,
        generation: u64,
        operation: u64,
        proxy: EstablishedActor<StableProxy<Worker>>,
    },
    ReplacementFailed {
        key: Key,
        generation: u64,
        operation: u64,
        failure: ReplacementFailure<Worker>,
    },
    StopFinished {
        key: Key,
        generation: u64,
        operation: u64,
        proxy: EstablishedActor<StableProxy<Worker>>,
        result: Result<ChildStopped<BehaviorAddr<Worker>>, EntryStopFailure<BehaviorAddr<Worker>>>,
    },
    UnexpectedWorkerStopped {
        key: Key,
        generation: u64,
        worker: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
        disposition: super::UnexpectedExit,
    },
    CommandUnavailable {
        key: Key,
        generation: u64,
        sender: BehaviorAddr<Worker>,
        proxy_phase: ProxyPhase,
        command: <Worker::Protocol as Protocol>::Msg,
    },
    OperationCancelled {
        key: Key,
        generation: u64,
        operation: u64,
        change: WorkerChange,
        outcome: CancellationOutcome<Worker>,
    },
    EntryRetired {
        key: Key,
        generation: u64,
        cause: EntryRetirement,
    },
}

static NEXT_DIRECTORY_PROVENANCE: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct DirectoryProvenance(NonZeroU64);

impl DirectoryProvenance {
    pub(super) fn issue() -> Self {
        // Memory ordering: `Relaxed` RMW is sufficient because `DirectoryProvenance`
        // publishes no dependent shared state; it requires only global uniqueness
        // of each issued `NonZeroU64` provenance token across threads.
        let issued = NEXT_DIRECTORY_PROVENANCE
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .unwrap_or_else(|_| panic!("directory provenance counter exhausted"));
        let Some(provenance) = NonZeroU64::new(issued) else {
            panic!("directory provenance counter wrapped to zero");
        };
        Self(provenance)
    }
}

/// Affine authority to cancel one accepted start or replacement.
///
/// ```compile_fail,E0382
/// fn duplicate<Key>(authority: behavior_actors::supervisor::dynamic::CancelAuthority<Key>) {
///     let first = authority;
///     let second = authority;
/// }
/// ```
///
/// Applications cannot forge an operation authority from a key and number:
///
/// ```compile_fail,E0451
/// let _authority = behavior_actors::supervisor::dynamic::CancelAuthority {
///     key: "search",
///     provenance: todo!(),
///     operation: 1,
/// };
/// ```
#[must_use = "cancellation authority must be used or deliberately retained"]
pub struct CancelAuthority<Key> {
    key: Key,
    provenance: DirectoryProvenance,
    operation: u64,
}

impl<Key> CancelAuthority<Key> {
    pub(super) const fn issued(key: Key, provenance: DirectoryProvenance, operation: u64) -> Self {
        Self {
            key,
            provenance,
            operation,
        }
    }

    /// Inspect the application key governed by this authority.
    #[must_use]
    pub const fn key(&self) -> &Key {
        &self.key
    }

    pub(super) const fn provenance(&self) -> DirectoryProvenance {
        self.provenance
    }

    pub(super) const fn operation(&self) -> u64 {
        self.operation
    }
}

/// Immediate proof that one worker change was accepted.
#[must_use = "accepted worker-change authority must be retained"]
pub struct WorkerChangeReceipt<Key> {
    /// Equal application key retained for the requesting actor.
    pub key: Key,
    /// Affine authority for this exact accepted operation.
    pub cancel: CancelAuthority<Key>,
}

/// Complete worker change returned when admission is rejected.
#[derive(Debug, Eq, PartialEq)]
pub struct WorkerChangeRejection<Key, Worker, Reason> {
    /// Submitted application key.
    pub key: Key,
    /// Submitted worker.
    pub submission: WorkerSubmission<Worker>,
    /// Operation-specific rejection reason.
    pub reason: Reason,
}

/// Why a new keyed service was not admitted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StartRejection {
    /// The key already belongs to a retained entry.
    AlreadyExists,
    /// The configured entry maximum is occupied.
    AtCapacity,
    /// Global shutdown has closed mutation.
    ShuttingDown,
    /// No fresh entry generation can be issued.
    EntryGenerationExhausted,
    /// No fresh ordered management operation can be issued.
    OperationExhausted,
    /// No fresh proxy creation ID can be issued.
    ProxyCreationExhausted,
}

/// Why a replacement was not admitted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplaceRejection {
    /// The key is not retained.
    Unknown,
    /// The current entry phase cannot accept replacement.
    Unavailable,
    /// Global shutdown has closed mutation.
    ShuttingDown,
    /// No fresh ordered management operation can be issued.
    OperationExhausted,
}

/// Complete keyed rejection of an explicit stop.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StopRejection<Key> {
    /// The submitted key is not retained.
    Unknown { key: Key },
    /// The entry cannot begin an explicit stop in its current phase.
    Unavailable { key: Key },
    /// The entry is already stopping.
    AlreadyStopping { key: Key },
    /// Global shutdown has closed mutation.
    ShuttingDown { key: Key },
    /// No fresh ordered management operation can be issued.
    OperationExhausted { key: Key },
}

/// Application-visible phase of one retained keyed service.
pub enum DynamicStatus<Service>
where
    Service: Protocol,
    Service::Addr: EndpointAddress,
{
    CreatingProxy,
    WaitingForStartup,
    AwaitingProxy,
    Ready {
        /// Stable service capability; never a direct worker capability.
        proxy: behavior::EstablishedRecipient<Service>,
    },
    Empty,
    Replacing,
    Stopping,
    Cancelling,
    Retiring,
    /// The supervisor has closed management and is draining this entry.
    Draining,
}

/// Immediate reply to a read-only keyed query.
pub enum QueryReply<Key, Service>
where
    Service: Protocol,
    Service::Addr: EndpointAddress,
{
    Unknown {
        key: Key,
    },
    Known {
        key: Key,
        status: DynamicStatus<Service>,
    },
}

/// Complete immediate result of one cancellation request.
pub enum CancellationReceipt<Key, Worker>
where
    Worker: Behavior,
    <Worker::Protocol as Protocol>::Addr: EndpointAddress,
{
    Returned {
        authority: CancelAuthority<Key>,
        submission: WorkerSubmission<Worker>,
    },
    Pending {
        authority: CancelAuthority<Key>,
        phase: DynamicStatus<Worker::Protocol>,
    },
    Committed {
        authority: CancelAuthority<Key>,
        resulting_phase: DynamicStatus<Worker::Protocol>,
    },
    Cancelled {
        authority: CancelAuthority<Key>,
    },
    Stale {
        authority: CancelAuthority<Key>,
    },
    /// Global shutdown owns the operation and returns its affine authority.
    Draining {
        authority: CancelAuthority<Key>,
    },
}

/// Five application operations accepted by one dynamic supervisor.
///
/// Each command transfers its reply sink into its immediate reply; lifecycle
/// publication uses the independently configured durable route.
pub enum DynamicCommand<Key, Worker, Replies = EstablishedReplies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    Start {
        key: Key,
        submission: WorkerSubmission<Worker>,
        reply_to: Replies::Sink<
            Result<WorkerChangeReceipt<Key>, WorkerChangeRejection<Key, Worker, StartRejection>>,
        >,
    },
    Replace {
        key: Key,
        submission: WorkerSubmission<Worker>,
        reply_to: Replies::Sink<
            Result<WorkerChangeReceipt<Key>, WorkerChangeRejection<Key, Worker, ReplaceRejection>>,
        >,
    },
    Stop {
        key: Key,
        reply_to: Replies::Sink<Result<Key, StopRejection<Key>>>,
    },
    Query {
        key: Key,
        reply_to: Replies::Sink<QueryReply<Key, Worker::Protocol>>,
    },
    Cancel {
        authority: CancelAuthority<Key>,
        reply_to: Replies::Sink<CancellationReceipt<Key, Worker>>,
    },
}

#[cfg(test)]
mod tests {
    use super::{CancelAuthority, DirectoryProvenance};

    #[expect(
        dead_code,
        reason = "compile-only proof of one cancellation operation correlation"
    )]
    fn cancellation_authority_names_key_and_operation() {
        let _authority = CancelAuthority::issued("search", DirectoryProvenance::issue(), 1);
    }
}
