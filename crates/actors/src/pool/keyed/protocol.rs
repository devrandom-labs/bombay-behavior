//! Keyed-pool requests, role selection, events, binding commands, and outcomes.

use std::time::Instant;

use behavior::{
    ActionItemResult, Address, Behavior, BehaviorAddr, Births, ChildReport, CreationsSettled,
    EndpointAddress, EventIngress, InjectEvent, InterpreterFault, MessageProtocol, Protocol,
    RecoverEvent, ReplyRoute, User, UserEvent,
};

use crate::pool::worker::{
    CurrentWorker, SlotDiagnostic, WorkerPreparationError, WorkerReplacementError,
};
use crate::pool::{Admission, AssignWorker, Assignment, Completion, JobId, SubmissionId};
use crate::worker::{
    PrepareWorkers, RoleName, WorkerAttempt, WorkerCreationRejection, WorkerInitializationReport,
    WorkerPreparation, WorkerSource,
};
use crate::{
    ChildStopped, EstablishedReplies, EstablishedShutdownResolved, ReplyChannel, ReplySink,
    ScheduleAfter, ShutdownRequested, StopOnShutdown, TimerElapsed,
};

use super::{BindingEvidence, BindingExpectation, BindingRequestId};

/// Named keyed-pool request lanes in their declared interpretation order.
#[doc(hidden)]
#[derive(behavior_macros::Sends)]
pub struct KeyedRequests<
    WorkerObservations,
    WorkerInitializations,
    CustomerOutcomes,
    BindingReplies,
    WorkerAssignments,
    WorkerPreparations,
    RestartSchedules,
    WorkerShutdowns,
    Lifecycle,
    Diagnostics,
> {
    pub worker_observations: WorkerObservations,
    pub worker_initializations: WorkerInitializations,
    pub customer_outcomes: CustomerOutcomes,
    pub binding_replies: BindingReplies,
    pub worker_assignments: WorkerAssignments,
    pub worker_preparations: WorkerPreparations,
    pub restart_schedules: RestartSchedules,
    pub worker_shutdowns: WorkerShutdowns,
    pub lifecycle: Lifecycle,
    pub diagnostics: Diagnostics,
}

/// Chooses the role for a key when it is bound.
///
/// Every `Fn(&Key) -> Role` selects by its return value. A selector that needs
/// state implements this trait on a named type, so a pool that holds it can be
/// named too:
///
/// ```
/// struct Shards(u64);
///
/// impl behavior_actors::pool::keyed::SelectRole<u64, u64> for Shards {
///     fn select(&self, key: &u64) -> u64 {
///         key % self.0
///     }
/// }
///
/// let shards = Shards(4);
/// assert_eq!(behavior_actors::pool::keyed::SelectRole::select(&shards, &9), 1);
/// ```
pub trait SelectRole<Key, Role> {
    /// Choose the role of `key`. The pool asks once per binding, and rejects
    /// the submission if its roster does not declare the chosen role.
    fn select(&self, key: &Key) -> Role;
}

impl<Key, Role, Select> SelectRole<Key, Role> for Select
where
    Select: Fn(&Key) -> Role,
{
    fn select(&self, key: &Key) -> Role {
        self(key)
    }
}

/// Every typed input accepted by one keyed pool.
#[doc(hidden)]
pub enum KeyedEvent<
    Role,
    W,
    Key,
    Job,
    WorkerResult,
    PreparationStart,
    PreparationReturn,
    Customer = ReplyRoute<
        MessageProtocol<BehaviorAddr<W>, KeyedOutcome<Key, Role, Job, WorkerResult>>,
    >,
    Replies = EstablishedReplies,
> where
    W: Behavior,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
    Replies: ReplyChannel<BehaviorAddr<W>>,
{
    Command(
        User<
            BehaviorAddr<W>,
            KeyedCommand<BehaviorAddr<W>, Key, Role, Job, WorkerResult, Customer, Replies>,
        >,
    ),
    WorkerCreationsSettled(CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>),
    WorkerInitialization(WorkerInitializationReport<W>),
    WorkerStopped(ChildStopped<BehaviorAddr<W>>),
    WorkerCompleted(ChildReport<Completion<WorkerResult>>),
    AssignmentSettled(ActionItemResult<AssignWorker<W::Protocol, Job>>),
    WorkerPreparationStarted(PreparationStart),
    WorkerPreparationReturned(PreparationReturn),
    RestartScheduleSettled(ActionItemResult<ScheduleAfter>),
    RestartElapsed(TimerElapsed),
    WorkerShutdownSettled(EstablishedShutdownResolved<W::Protocol>),
    Shutdown(ShutdownRequested),
}

impl<Role, W, Key, Job, WorkerResult, PreparationStart, PreparationReturn, Customer, Replies>
    KeyedEvent<
        Role,
        W,
        Key,
        Job,
        WorkerResult,
        PreparationStart,
        PreparationReturn,
        Customer,
        Replies,
    >
where
    W: Behavior,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
    Replies: ReplyChannel<BehaviorAddr<W>>,
{
    /// The instant stamped into this input, if it carries one.
    pub(super) const fn stamped_at(&self) -> Option<Instant> {
        match self {
            Self::Command(User { message, .. }) => message.submitted_at(),
            Self::WorkerInitialization(WorkerInitializationReport::Stopped { stopped, .. })
            | Self::WorkerStopped(stopped) => Some(stopped.at),
            Self::WorkerCompleted(completion) => Some(completion.at),
            Self::WorkerCreationsSettled(_)
            | Self::WorkerInitialization(_)
            | Self::AssignmentSettled(_)
            | Self::WorkerPreparationStarted(_)
            | Self::WorkerPreparationReturned(_)
            | Self::RestartScheduleSettled(_)
            | Self::RestartElapsed(_)
            | Self::WorkerShutdownSettled(_)
            | Self::Shutdown(_) => None,
        }
    }
}

impl<Role, W, Key, Job, WorkerResult, PreparationStart, PreparationReturn, Customer, Replies>
    UserEvent
    for KeyedEvent<
        Role,
        W,
        Key,
        Job,
        WorkerResult,
        PreparationStart,
        PreparationReturn,
        Customer,
        Replies,
    >
where
    W: Behavior,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
    Replies: ReplyChannel<BehaviorAddr<W>>,
{
    type Addr = BehaviorAddr<W>;
    type Message = KeyedCommand<BehaviorAddr<W>, Key, Role, Job, WorkerResult, Customer, Replies>;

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

macro_rules! injected_keyed_input {
    ($input:ty, $variant:ident) => {
        impl<
            Role,
            W,
            Key,
            Job,
            WorkerResult,
            PreparationStart,
            PreparationReturn,
            Customer,
            Replies,
        > InjectEvent<$input, behavior::Here>
            for KeyedEvent<
                Role,
                W,
                Key,
                Job,
                WorkerResult,
                PreparationStart,
                PreparationReturn,
                Customer,
                Replies,
            >
        where
            W: Behavior,
            W::Protocol: Protocol<Msg = Assignment<Job>>,
            BehaviorAddr<W>: EndpointAddress,
            <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
            Job: Send,
            Replies: ReplyChannel<BehaviorAddr<W>>,
        {
            fn inject_at(input: $input) -> Self {
                Self::$variant(input)
            }
        }

        impl<
            Role,
            W,
            Key,
            Job,
            WorkerResult,
            PreparationStart,
            PreparationReturn,
            Customer,
            Replies,
        > RecoverEvent<$input, behavior::Here>
            for KeyedEvent<
                Role,
                W,
                Key,
                Job,
                WorkerResult,
                PreparationStart,
                PreparationReturn,
                Customer,
                Replies,
            >
        where
            W: Behavior,
            W::Protocol: Protocol<Msg = Assignment<Job>>,
            BehaviorAddr<W>: EndpointAddress,
            <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
            Job: Send,
            Replies: ReplyChannel<BehaviorAddr<W>>,
        {
            fn recover(event: Self) -> Result<$input, Self> {
                match event {
                    Self::$variant(input) => Ok(input),
                    input => Err(input),
                }
            }
        }
    };
}

macro_rules! returned_keyed_input {
    ($request:ty, $input:ty, $variant:ident) => {
        impl<
            Role,
            W,
            Key,
            Job,
            WorkerResult,
            PreparationStart,
            PreparationReturn,
            Customer,
            Replies,
        > EventIngress<$request, $input>
            for KeyedEvent<
                Role,
                W,
                Key,
                Job,
                WorkerResult,
                PreparationStart,
                PreparationReturn,
                Customer,
                Replies,
            >
        where
            W: Behavior,
            W::Protocol: Protocol<Msg = Assignment<Job>>,
            BehaviorAddr<W>: EndpointAddress,
            <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
            Job: Send,
            Replies: ReplyChannel<BehaviorAddr<W>>,
        {
            fn ingress(input: $input) -> Self {
                Self::$variant(input)
            }
        }
    };
}

injected_keyed_input!(
    CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    WorkerCreationsSettled
);
injected_keyed_input!(WorkerInitializationReport<W>, WorkerInitialization);
injected_keyed_input!(ChildStopped<BehaviorAddr<W>>, WorkerStopped);
injected_keyed_input!(ChildReport<Completion<WorkerResult>>, WorkerCompleted);
injected_keyed_input!(TimerElapsed, RestartElapsed);
injected_keyed_input!(
    EstablishedShutdownResolved<W::Protocol>,
    WorkerShutdownSettled
);
injected_keyed_input!(ShutdownRequested, Shutdown);

returned_keyed_input!(
    Births<StopOnShutdown<W>>,
    CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    WorkerCreationsSettled
);
returned_keyed_input!(
    Births<StopOnShutdown<W>>,
    ChildReport<Completion<WorkerResult>>,
    WorkerCompleted
);
returned_keyed_input!(
    AssignWorker<W::Protocol, Job>,
    ActionItemResult<AssignWorker<W::Protocol, Job>>,
    AssignmentSettled
);
returned_keyed_input!(
    ScheduleAfter,
    ActionItemResult<ScheduleAfter>,
    RestartScheduleSettled
);

impl<Role, W, Source, Key, Job, WorkerResult, Customer, Replies>
    EventIngress<PrepareWorkers<Source, Role, W>, ActionItemResult<PrepareWorkers<Source, Role, W>>>
    for KeyedEvent<
        Role,
        W,
        Key,
        Job,
        WorkerResult,
        ActionItemResult<PrepareWorkers<Source, Role, W>>,
        WorkerPreparation<Source, Role, W>,
        Customer,
        Replies,
    >
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
    Replies: ReplyChannel<BehaviorAddr<W>>,
{
    fn ingress(input: ActionItemResult<PrepareWorkers<Source, Role, W>>) -> Self {
        Self::WorkerPreparationStarted(input)
    }
}

impl<Role, W, Source, Key, Job, WorkerResult, Customer, Replies>
    InjectEvent<WorkerPreparation<Source, Role, W>, behavior::Here>
    for KeyedEvent<
        Role,
        W,
        Key,
        Job,
        WorkerResult,
        ActionItemResult<PrepareWorkers<Source, Role, W>>,
        WorkerPreparation<Source, Role, W>,
        Customer,
        Replies,
    >
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
    Replies: ReplyChannel<BehaviorAddr<W>>,
{
    fn inject_at(returned: WorkerPreparation<Source, Role, W>) -> Self {
        Self::WorkerPreparationReturned(returned)
    }
}

impl<Role, W, Source, Key, Job, WorkerResult, Customer, Replies>
    RecoverEvent<WorkerPreparation<Source, Role, W>, behavior::Here>
    for KeyedEvent<
        Role,
        W,
        Key,
        Job,
        WorkerResult,
        ActionItemResult<PrepareWorkers<Source, Role, W>>,
        WorkerPreparation<Source, Role, W>,
        Customer,
        Replies,
    >
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
    Replies: ReplyChannel<BehaviorAddr<W>>,
{
    fn recover(event: Self) -> Result<WorkerPreparation<Source, Role, W>, Self> {
        match event {
            Self::WorkerPreparationReturned(returned) => Ok(returned),
            event => Err(event),
        }
    }
}

pub(super) enum BindingChange<Role> {
    Rebalance(Role),
    Unbind,
}

/// One complete generation-exact binding management command.
///
/// Applications construct this value through [`KeyedCommand`] so binding
/// management has one canonical command spelling. Replies deliver via any
/// `Replies::Sink<BindingReply<...>>` implementing [`ReplySink`] (defaulting to
/// [`EstablishedRecipient`](behavior::EstablishedRecipient) through
/// [`EstablishedReplies`], and supporting [`LogicalReplies`](crate::LogicalReplies)
/// or custom one-shot [`ReplyChannel`] sinks).
pub struct BindingCommand<A, Key, Role, Replies = EstablishedReplies>
where
    A: Address + EndpointAddress,
    Replies: ReplyChannel<A>,
{
    request: BindingRequestId,
    key: Key,
    expected: BindingExpectation,
    change: BindingChange<Role>,
    reply: Option<Box<Replies::Sink<BindingReply<A, Key, Role, Replies>>>>,
}

impl<A, Key, Role, Replies> BindingCommand<A, Key, Role, Replies>
where
    A: Address + EndpointAddress,
    Replies: ReplyChannel<A>,
{
    pub(super) fn rebalance(
        request: BindingRequestId,
        key: Key,
        expected: BindingExpectation,
        target: Role,
        reply: Replies::Sink<BindingReply<A, Key, Role, Replies>>,
    ) -> Self {
        Self {
            request,
            key,
            expected,
            change: BindingChange::Rebalance(target),
            reply: Some(Box::new(reply)),
        }
    }

    pub(super) fn unbind(
        request: BindingRequestId,
        key: Key,
        expected: BindingExpectation,
        reply: Replies::Sink<BindingReply<A, Key, Role, Replies>>,
    ) -> Self {
        Self {
            request,
            key,
            expected,
            change: BindingChange::Unbind,
            reply: Some(Box::new(reply)),
        }
    }

    /// Attach a reply sink (`Replies::Sink<BindingReply<...>>`, implementing
    /// [`ReplySink`]) before retrying a returned command over an affine
    /// one-shot [`ReplyChannel`].
    #[must_use]
    pub fn with_reply(mut self, reply: Replies::Sink<BindingReply<A, Key, Role, Replies>>) -> Self {
        self.reply = Some(Box::new(reply));
        self
    }

    /// Borrow the caller-authored correlation.
    #[must_use]
    pub const fn request(&self) -> BindingRequestId {
        self.request
    }

    /// Borrow the caller-owned lookup key.
    #[must_use]
    pub const fn key(&self) -> &Key {
        &self.key
    }

    /// Borrow the exact state required before mutation.
    #[must_use]
    pub const fn expectation(&self) -> &BindingExpectation {
        &self.expected
    }

    pub(super) const fn has_reply(&self) -> bool {
        self.reply.is_some()
    }

    pub(super) fn into_reply(self) -> Option<Replies::Sink<BindingReply<A, Key, Role, Replies>>> {
        self.reply.map(|reply| *reply)
    }

    pub(super) fn take_reply_retaining_retry(
        &mut self,
    ) -> Option<Replies::Sink<BindingReply<A, Key, Role, Replies>>> {
        let reply = *self.reply.take()?;
        self.reply = reply.retain_for_retry().map(Box::new);
        Some(reply)
    }

    pub(super) const fn change(&self) -> &BindingChange<Role> {
        &self.change
    }
}

/// Why one binding management command could not change retained affinity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BindingRejection {
    /// The expected absence or generation does not match current state.
    StaleExpectation {
        /// Current absent or exact generation state.
        actual: BindingExpectation,
    },
    /// The requested semantic role is not declared by this pool.
    UnknownTarget,
    /// The declared role cannot accept future affinity.
    TargetUnavailable,
    /// No additional binding can be retained.
    BindingCapacityExhausted,
    /// No fresh binding generation remains.
    GenerationExhausted,
    /// Global shutdown has closed binding management.
    ShuttingDown,
}

/// Complete result of one binding management command, delivered through any
/// [`ReplyChannel`] sink implementing [`ReplySink`] (defaulting to
/// [`EstablishedRecipient`](behavior::EstablishedRecipient) via
/// [`EstablishedReplies`], including one-shot [`ReplyChannel`] sinks).
pub enum BindingReply<A, Key, Role, Replies = EstablishedReplies>
where
    A: Address + EndpointAddress,
    Replies: ReplyChannel<A>,
{
    /// An absent key was bound to the requested role.
    Bound {
        /// Caller-authored correlation.
        request: BindingRequestId,
        /// Newly retained role and generation.
        current: BindingEvidence<Role>,
    },
    /// An existing key moved to another role with a fresh generation.
    Rebalanced {
        /// Caller-authored correlation.
        request: BindingRequestId,
        /// Previously retained role and generation.
        prior: BindingEvidence<Role>,
        /// Newly retained role and generation.
        current: BindingEvidence<Role>,
    },
    /// A same-role rebalance preserved the exact generation.
    Unchanged {
        /// Caller-authored correlation.
        request: BindingRequestId,
        /// Still-current role and generation.
        current: BindingEvidence<Role>,
    },
    /// The exact retained binding was removed.
    Unbound {
        /// Caller-authored correlation.
        request: BindingRequestId,
        /// Key formerly owned by the binding table.
        key: Key,
        /// Removed role and generation.
        removed: BindingEvidence<Role>,
    },
    /// The command expected absence and the key was already absent.
    AlreadyUnbound {
        /// Complete unchanged command for retry or inspection.
        command: BindingCommand<A, Key, Role, Replies>,
    },
    /// The command was rejected without changing the table.
    Rejected {
        /// Complete unchanged command for retry or inspection.
        command: BindingCommand<A, Key, Role, Replies>,
        /// Exact rejection reason.
        reason: BindingRejection,
    },
}

/// Exact reason a keyed submission never entered pool ownership.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyedAdmissionRejection {
    /// Global shutdown has closed admission.
    ShuttingDown,
    /// The bounded binding table cannot retain another key.
    BindingCapacityExhausted,
    /// The selector returned a role absent from the declared roster.
    UnknownSelectedRole,
    /// The selected or retained role cannot serve or queue work.
    RoleUnavailable,
    /// The selected role's own waiting capacity is full.
    RoleBacklogFull,
    /// No direct worker can serve now or recover later.
    NoRecoverableWorkers,
    /// No fresh binding generation remains.
    BindingGenerationExhausted,
    /// No fresh job correlation remains.
    JobCorrelationExhausted,
    /// Immediate assignment cannot issue fresh completion authority.
    AssignmentCorrelationExhausted,
}

/// Exact reason accepted queued work returned without assignment completion.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum KeyedQueuedReturnReason {
    /// Global pool shutdown extracted the waiting work.
    PoolShutdown,
    /// Its permanently unavailable role can no longer serve it.
    RolePermanentlyUnavailable,
    /// No recoverable direct worker remains in the pool.
    NoRecoverableWorkers,
    /// A ready worker could not obtain fresh assignment authority.
    AssignmentCorrelationExhausted,
    /// The job waited for the pool's queue dwell without reaching a worker, or
    /// the runtime refused the timer that would have ended its wait. The refusal
    /// is also reported as a diagnostic.
    DwellExceeded,
}

/// Exact reason accepted assigned work ended without a completed result.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyedAssignedReturnReason {
    /// Global pool shutdown extracted the assignment.
    PoolShutdown,
    /// The exact direct worker stopped before completing the job.
    WorkerStopped,
    /// Delivery settlement contradicted an already received completion.
    ContradictoryAssignmentSettlement,
}

/// Complete customer-visible progress or terminal result for keyed work.
pub enum KeyedOutcome<Key, Role, Job, WorkerResult> {
    /// One submission and its binding were accepted together.
    Accepted {
        /// Customer-authored admission correlation.
        submission: SubmissionId,
        /// Pool-issued accepted-job correlation.
        job: JobId,
        /// Immutable admitted role and generation.
        binding: BindingEvidence<Role>,
    },
    /// Admission rejected without retaining the key or payload.
    Rejected {
        /// Customer-authored admission correlation.
        submission: SubmissionId,
        /// Complete submitted key.
        key: Key,
        /// Complete submitted payload.
        payload: Job,
        /// Exact rejection reason.
        reason: KeyedAdmissionRejection,
    },
    /// The exact accepted assignment completed.
    Completed {
        /// Pool-issued accepted-job correlation.
        job: JobId,
        /// Immutable admitted role and generation.
        binding: BindingEvidence<Role>,
        /// Worker-produced domain result.
        worker_result: WorkerResult,
    },
    /// Accepted queued work returned before assignment.
    ReturnedQueued {
        /// Pool-issued accepted-job correlation.
        job: JobId,
        /// Immutable admitted role and generation.
        binding: BindingEvidence<Role>,
        /// Complete retained payload.
        payload: Job,
        /// Exact terminal reason.
        reason: KeyedQueuedReturnReason,
    },
    /// Accepted assigned work ended without completion, and its payload was
    /// lost with the worker that held it.
    AssignedFailed {
        /// Pool-issued accepted-job correlation.
        job: JobId,
        /// Immutable admitted role and generation.
        binding: BindingEvidence<Role>,
        /// Exact terminal reason.
        reason: KeyedAssignedReturnReason,
    },
    /// Accepted assigned work returned without completion.
    ReturnedAssigned {
        /// Pool-issued accepted-job correlation.
        job: JobId,
        /// Immutable admitted role and generation.
        binding: BindingEvidence<Role>,
        /// Complete retained payload.
        payload: Job,
        /// Exact terminal reason.
        reason: KeyedAssignedReturnReason,
    },
}

pub(super) enum KeyedRequest<A, Key, Role, Customer, Job, Replies>
where
    A: Address + EndpointAddress,
    Replies: ReplyChannel<A>,
{
    Submit {
        submission: SubmissionId,
        key: Key,
        payload: Job,
        customer: Customer,
        admission: Admission,
    },
    Binding(BindingCommand<A, Key, Role, Replies>),
    Shutdown,
}

/// One application command accepted by a keyed pool.
pub struct KeyedCommand<
    A,
    Key,
    Role,
    Job,
    WorkerResult,
    Customer = ReplyRoute<MessageProtocol<A, KeyedOutcome<Key, Role, Job, WorkerResult>>>,
    Replies = EstablishedReplies,
> where
    A: Address + EndpointAddress,
    Replies: ReplyChannel<A>,
{
    request: KeyedRequest<A, Key, Role, Customer, Job, Replies>,
    worker_result: core::marker::PhantomData<fn() -> WorkerResult>,
}

impl<A, Key, Role, Job, WorkerResult, Customer, Replies>
    KeyedCommand<A, Key, Role, Job, WorkerResult, Customer, Replies>
where
    A: Address + EndpointAddress,
    Replies: ReplyChannel<A>,
{
    /// Submit one affinity key, payload, correlation, and customer capability.
    ///
    /// The pool serves one flow per binding, so it ignores the flow named by
    /// `admission` and uses only its instant.
    #[must_use]
    pub fn submit<Route>(
        submission: SubmissionId,
        key: Key,
        payload: Job,
        customer: Route,
        admission: Admission,
    ) -> Self
    where
        Route: Into<Customer>,
    {
        Self {
            request: KeyedRequest::Submit {
                submission,
                key,
                payload,
                customer: customer.into(),
                admission,
            },
            worker_result: core::marker::PhantomData,
        }
    }

    /// Request generation-exact affinity for an absent or retained key, delivering
    /// the reply via `reply` (`Replies::Sink<BindingReply<...>>`, implementing
    /// [`ReplySink`], defaulting to [`EstablishedRecipient`](behavior::EstablishedRecipient)
    /// and supporting one-shot [`ReplyChannel`] sinks).
    #[must_use]
    pub fn rebalance(
        request: BindingRequestId,
        key: Key,
        expected: BindingExpectation,
        target: Role,
        reply: Replies::Sink<BindingReply<A, Key, Role, Replies>>,
    ) -> Self {
        Self {
            request: KeyedRequest::Binding(BindingCommand::rebalance(
                request, key, expected, target, reply,
            )),
            worker_result: core::marker::PhantomData,
        }
    }

    /// Remove one exact retained binding or report that absence was current,
    /// delivering the reply via `reply` (`Replies::Sink<BindingReply<...>>`,
    /// implementing [`ReplySink`], defaulting to
    /// [`EstablishedRecipient`](behavior::EstablishedRecipient) and supporting
    /// one-shot [`ReplyChannel`] sinks).
    #[must_use]
    pub fn unbind(
        request: BindingRequestId,
        key: Key,
        expected: BindingExpectation,
        reply: Replies::Sink<BindingReply<A, Key, Role, Replies>>,
    ) -> Self {
        Self {
            request: KeyedRequest::Binding(BindingCommand::unbind(request, key, expected, reply)),
            worker_result: core::marker::PhantomData,
        }
    }

    /// Retry a complete binding command returned by an earlier reply.
    #[must_use]
    pub const fn binding(command: BindingCommand<A, Key, Role, Replies>) -> Self {
        Self {
            request: KeyedRequest::Binding(command),
            worker_result: core::marker::PhantomData,
        }
    }

    /// Close admission and retire the complete owned actor graph.
    #[must_use]
    pub const fn shutdown() -> Self {
        Self {
            request: KeyedRequest::Shutdown,
            worker_result: core::marker::PhantomData,
        }
    }

    /// Extract the submitted payload when this command is a work submission.
    #[must_use]
    pub fn into_payload(self) -> Option<Job> {
        match self.request {
            KeyedRequest::Submit { payload, .. } => Some(payload),
            KeyedRequest::Binding(_) | KeyedRequest::Shutdown => None,
        }
    }

    pub(super) const fn submitted_at(&self) -> Option<Instant> {
        match &self.request {
            KeyedRequest::Submit { admission, .. } => Some(admission.submitted_at),
            KeyedRequest::Binding(_) | KeyedRequest::Shutdown => None,
        }
    }

    pub(super) fn into_request(self) -> KeyedRequest<A, Key, Role, Customer, Job, Replies> {
        self.request
    }

    pub(super) const fn from_request(
        request: KeyedRequest<A, Key, Role, Customer, Job, Replies>,
    ) -> Self {
        Self {
            request,
            worker_result: core::marker::PhantomData,
        }
    }
}

#[expect(dead_code, reason = "transferred intact to diagnostic custody")]
pub(super) enum KeyedDiagnosticCause<
    Role,
    W,
    Source,
    Key,
    Job,
    WorkerResult,
    Customer = ReplyRoute<
        MessageProtocol<BehaviorAddr<W>, KeyedOutcome<Key, Role, Job, WorkerResult>>,
    >,
    Replies = EstablishedReplies,
> where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
    Replies: ReplyChannel<BehaviorAddr<W>>,
{
    BindingRemoved {
        key: Key,
        binding: BindingEvidence<Role>,
    },
    WorkerCreationRejected {
        role: RoleName<Role>,
        rejection: WorkerCreationRejection<W>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
    },
    StoppedWorkerEstablished {
        role: RoleName<Role>,
        worker: CurrentWorker<W>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    },
    UnmatchedWorkerReturn {
        id: behavior::CreationId,
        kind: behavior::CreationKind,
        rejection: WorkerCreationRejection<W>,
    },
    AssignmentCorrupt {
        role: RoleName<Role>,
        fault: InterpreterFault,
    },
    WorkerShutdownRejected {
        role: RoleName<Role>,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
    },
    WorkerPreparationFailed {
        role: RoleName<Role>,
        previous: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
        returned_source: Option<Source>,
        error: WorkerPreparationError<Source::WorkerRejection, Source::SourceRejection>,
    },
    WorkerReplacementFailed {
        role: RoleName<Role>,
        previous: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
        submission: crate::worker::WorkerSubmission<W>,
        returned_source: Option<Source>,
        error: WorkerReplacementError,
    },
    Unexpected(
        KeyedEvent<
            Role,
            W,
            Key,
            Job,
            WorkerResult,
            behavior::ActionItemResult<PrepareWorkers<Source, Role, W>>,
            crate::worker::WorkerPreparation<Source, Role, W>,
            Customer,
            Replies,
        >,
    ),
}

impl<Role, W, Source, Key, Job, WorkerResult, Customer, Replies>
    From<SlotDiagnostic<Role, W, Source, WorkerResult>>
    for KeyedDiagnosticCause<Role, W, Source, Key, Job, WorkerResult, Customer, Replies>
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
    Replies: ReplyChannel<BehaviorAddr<W>>,
{
    fn from(diagnostic: SlotDiagnostic<Role, W, Source, WorkerResult>) -> Self {
        match diagnostic {
            SlotDiagnostic::WorkerCreationRejected {
                role,
                rejection,
                stopped,
            } => Self::WorkerCreationRejected {
                role,
                rejection,
                stopped,
            },
            SlotDiagnostic::StoppedWorkerEstablished {
                role,
                worker,
                stopped,
            } => Self::StoppedWorkerEstablished {
                role,
                worker,
                stopped,
            },
            SlotDiagnostic::UnmatchedWorkerReturn {
                id,
                kind,
                rejection,
            } => Self::UnmatchedWorkerReturn {
                id,
                kind,
                rejection,
            },
            SlotDiagnostic::WorkersReturned(workers) => {
                Self::Unexpected(KeyedEvent::WorkerCreationsSettled(workers))
            }
            SlotDiagnostic::AssignmentCorrupt { role, fault } => {
                Self::AssignmentCorrupt { role, fault }
            }
            SlotDiagnostic::WorkerShutdownRejected { role, shutdown } => {
                Self::WorkerShutdownRejected { role, shutdown }
            }
            SlotDiagnostic::WorkerPreparationFailed {
                role,
                previous,
                stopped,
                returned_source,
                error,
            } => Self::WorkerPreparationFailed {
                role,
                previous,
                stopped,
                returned_source,
                error,
            },
            SlotDiagnostic::WorkerReplacementFailed {
                role,
                previous,
                stopped,
                submission,
                returned_source,
                error,
            } => Self::WorkerReplacementFailed {
                role,
                previous,
                stopped,
                submission,
                returned_source,
                error,
            },
            SlotDiagnostic::UnexpectedInitialization(report) => {
                Self::Unexpected(KeyedEvent::WorkerInitialization(report))
            }
            SlotDiagnostic::UnexpectedCompletion(completion) => {
                Self::Unexpected(KeyedEvent::WorkerCompleted(completion))
            }
        }
    }
}

/// Complete keyed-pool input or precise aggregate failure selected for diagnostics.
pub struct KeyedDiagnostic<
    Role,
    W,
    Source,
    Key,
    Job,
    WorkerResult,
    Customer = ReplyRoute<
        MessageProtocol<BehaviorAddr<W>, KeyedOutcome<Key, Role, Job, WorkerResult>>,
    >,
    Replies = EstablishedReplies,
> where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
    Replies: ReplyChannel<BehaviorAddr<W>>,
{
    #[allow(
        dead_code,
        reason = "Bombay's diagnostic custodian receives the complete opaque cause"
    )]
    cause: KeyedDiagnosticCause<Role, W, Source, Key, Job, WorkerResult, Customer, Replies>,
}

impl<Role, W, Source, Key, Job, WorkerResult, Customer, Replies>
    From<KeyedDiagnosticCause<Role, W, Source, Key, Job, WorkerResult, Customer, Replies>>
    for KeyedDiagnostic<Role, W, Source, Key, Job, WorkerResult, Customer, Replies>
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
    Replies: ReplyChannel<BehaviorAddr<W>>,
{
    fn from(
        cause: KeyedDiagnosticCause<Role, W, Source, Key, Job, WorkerResult, Customer, Replies>,
    ) -> Self {
        Self { cause }
    }
}

impl<Role, W, Source, Key, Job, WorkerResult, Customer, Replies> core::fmt::Debug
    for KeyedDiagnostic<Role, W, Source, Key, Job, WorkerResult, Customer, Replies>
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
    Replies: ReplyChannel<BehaviorAddr<W>>,
{
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_struct("KeyedDiagnostic")
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod live_startup_correlation {
    use super::super::binding::{BindingCapacity, BindingTable};
    use super::super::{KeyedOperating, KeyedPool, KeyedPoolState};
    use super::KeyedRequests;
    use super::{KeyedDiagnostic, KeyedDiagnosticCause, KeyedEvent};
    use crate::lifecycle::ActorDrainPolicy;
    use crate::pool::assignment::{AcceptedJobSequence, AssignmentSequence};
    use crate::pool::startup_pool_correlation::{
        StartupEndpoint, StartupWorker, assert_current_worker, issue_initialization,
    };
    use crate::pool::worker::{
        CurrentWorker, Member, MemberState, PoolCore, Worker, WorkerPhase, WorkerSlots,
    };
    use crate::pool::{BacklogCapacity, PoolFailureReaction, PoolRecovery};
    use crate::pool::{DwellClock, FairQueue, ShutdownSequence};
    use crate::worker::RecoveryCount;
    use crate::worker::RestartBudget;
    use crate::worker::RoleName;
    use crate::worker::{
        StartupLimit, WorkerAttempt, WorkerInitializationOutcome, WorkerInitializationReport,
    };
    use crate::{
        Active, ChildStopped, DiagnosticAction, DiagnosticDisposition, Exit, StopOnShutdown,
    };
    use behavior::{Actions, CreationSequence, EstablishedActor, Never, Step};
    use core::convert::Infallible;
    use core::marker::PhantomData;
    use std::sync::Arc;
    use std::time::Instant;
    fn role_for_key(_: &u64) -> u64 {
        23
    }

    #[test]
    fn keyed_initializing_live_returns_the_original_foreign_initialization_twice() {
        let mut creations = CreationSequence::new();
        let creation = creations.issue().expect("one original worker creation");
        let worker = WorkerAttempt::issued(creation);
        let actor = EstablishedActor::<StopOnShutdown<StartupWorker>>::issued(StartupEndpoint(19));
        let expected_actor = actor.clone();
        let (original_attempt, _original) = issue_initialization(worker.clone(), actor.recipient());
        let (foreign_attempt, foreign_request) =
            issue_initialization(worker.clone(), actor.recipient());
        assert_ne!(original_attempt, foreign_attempt);

        let role = RoleName::new(23_u64);
        let expected_role = role.clone().into_role();
        let member = Member {
            role,
            recoveries: RecoveryCount::default(),
            state: MemberState::Worker(Worker {
                current: CurrentWorker::new(worker.clone(), expected_actor.clone()),
                phase: WorkerPhase::Initializing {
                    initialization: original_attempt.clone(),
                    stopped: None,
                },
            }),
        };
        let binding_capacity = BindingCapacity::new(2).expect("two real binding slots");
        let pool: KeyedPool<u64, StartupWorker, Never, fn(&u64) -> u64, Infallible, u64, u8, u16> =
            KeyedPool {
                state: KeyedPoolState::Operating(KeyedOperating {
                    slots: WorkerSlots::from_members(vec![member]),
                    queues: vec![FairQueue::new(BacklogCapacity::new(2))],
                    bindings: BindingTable::new(binding_capacity),
                }),
                selector: role_for_key,
                core: PoolCore {
                    startup: StartupLimit::new(1).expect("one actual startup slot"),
                    recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole)
                        .into(),
                    restarts: RestartBudget::empty(),
                    clock: DwellClock::new(None),
                    actor_drain: ActorDrainPolicy::WaitForActorGraph,
                    creations: CreationSequence::new(),
                    jobs: AcceptedJobSequence::new(),
                    assignments: AssignmentSequence::new(),
                    shutdowns: ShutdownSequence::new(),
                    next_restart_timer: 1,
                },
                backlog: BacklogCapacity::new(2),
                binding_capacity,
                diagnostics: DiagnosticDisposition::terminate(),
                lifecycle: None,
                channels: PhantomData,
            };
        let mut pool = Active { behavior: pool };
        let mut returned = foreign_request.resolve(WorkerInitializationOutcome::Ready);
        for _ in 0..2 {
            let actions = pool
                .transition(KeyedEvent::WorkerInitialization(returned))
                .unwrap_or_else(|error| {
                    panic!("the initialization transition returns its real Actions: {error}")
                });
            let Actions {
                sends,
                creates,
                become_,
            } = actions;
            let KeyedRequests {
                worker_observations,
                worker_initializations,
                customer_outcomes,
                binding_replies,
                worker_assignments,
                worker_preparations,
                restart_schedules,
                worker_shutdowns,
                lifecycle: behavior::NoSends,
                diagnostics,
            } = sends;
            assert!(worker_observations.is_empty());
            assert!(worker_initializations.is_empty());
            assert!(customer_outcomes.is_empty());
            assert!(binding_replies.as_slice().is_empty());
            assert!(worker_assignments.is_empty());
            assert!(worker_preparations.is_empty());
            assert!(restart_schedules.is_empty());
            assert!(worker_shutdowns.is_empty());
            assert!(creates.is_empty());
            assert!(matches!(become_, Step::Continue));
            let mut diagnostics = diagnostics.into_requests();
            assert_eq!(diagnostics.len(), 1);
            let DiagnosticAction::Terminal {
                diagnostic:
                    KeyedDiagnostic {
                        cause:
                            KeyedDiagnosticCause::Unexpected(KeyedEvent::WorkerInitialization(input)),
                    },
            } = diagnostics.remove(0)
            else {
                panic!("a foreign attempt returns the complete original report through Unexpected")
            };
            assert_eq!(input.worker(), &worker);
            assert_eq!(input.initialization(), &foreign_attempt);
            assert!(matches!(input, WorkerInitializationReport::Ready { .. }));
            returned = input;
            let KeyedPoolState::Operating(operating) = &pool.definition().state else {
                panic!("foreign initialization must not retire the original pool")
            };
            assert_eq!(operating.slots.len(), 1);
            assert_eq!(operating.queues[0].len(), 0);
            assert!(operating.bindings.binding(&7_u64).is_none());
            let member = operating.slots.slot(0);
            let role = member.role.clone().into_role();
            assert!(Arc::ptr_eq(&role, &expected_role));
            assert_eq!(*role, 23);
            assert_eq!(member.recoveries, RecoveryCount::default());
            let MemberState::Worker(Worker {
                current,
                phase:
                    WorkerPhase::Initializing {
                        initialization,
                        stopped,
                    },
            }) = &member.state
            else {
                panic!("foreign report preserves the exact original worker phase")
            };
            assert_current_worker(current, &worker, &expected_actor);
            assert_eq!(initialization, &original_attempt);
            assert!(stopped.is_none());
        }
    }

    #[test]
    fn keyed_initializing_stopped_returns_the_original_foreign_initialization_twice() {
        let mut creations = CreationSequence::new();
        let creation = creations.issue().expect("one original worker creation");
        let worker = WorkerAttempt::issued(creation);
        let actor = EstablishedActor::<StopOnShutdown<StartupWorker>>::issued(StartupEndpoint(19));
        let expected_actor = actor.clone();
        let (original_attempt, _original) = issue_initialization(worker.clone(), actor.recipient());
        let (foreign_attempt, foreign_request) =
            issue_initialization(worker.clone(), actor.recipient());
        assert_ne!(original_attempt, foreign_attempt);
        let stopped_at = Instant::now();

        let role = RoleName::new(23_u64);
        let expected_role = role.clone().into_role();
        let member = Member {
            role,
            recoveries: RecoveryCount::default(),
            state: MemberState::Worker(Worker {
                current: CurrentWorker::new(worker.clone(), expected_actor.clone()),
                phase: WorkerPhase::Initializing {
                    initialization: original_attempt.clone(),
                    stopped: Some(ChildStopped::new(creation, Ok(Exit::Normal), stopped_at)),
                },
            }),
        };
        let binding_capacity = BindingCapacity::new(2).expect("two real binding slots");
        let pool: KeyedPool<u64, StartupWorker, Never, fn(&u64) -> u64, Infallible, u64, u8, u16> =
            KeyedPool {
                state: KeyedPoolState::Operating(KeyedOperating {
                    slots: WorkerSlots::from_members(vec![member]),
                    queues: vec![FairQueue::new(BacklogCapacity::new(2))],
                    bindings: BindingTable::new(binding_capacity),
                }),
                selector: role_for_key,
                core: PoolCore {
                    startup: StartupLimit::new(1).expect("one actual startup slot"),
                    recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole)
                        .into(),
                    restarts: RestartBudget::empty(),
                    clock: DwellClock::new(None),
                    actor_drain: ActorDrainPolicy::WaitForActorGraph,
                    creations: CreationSequence::new(),
                    jobs: AcceptedJobSequence::new(),
                    assignments: AssignmentSequence::new(),
                    shutdowns: ShutdownSequence::new(),
                    next_restart_timer: 1,
                },
                backlog: BacklogCapacity::new(2),
                binding_capacity,
                diagnostics: DiagnosticDisposition::terminate(),
                lifecycle: None,
                channels: PhantomData,
            };
        let mut pool = Active { behavior: pool };
        let mut returned = foreign_request.resolve(WorkerInitializationOutcome::Ready);
        for _ in 0..2 {
            let actions = pool
                .transition(KeyedEvent::WorkerInitialization(returned))
                .unwrap_or_else(|error| {
                    panic!("the initialization transition returns its real Actions: {error}")
                });
            let Actions {
                sends,
                creates,
                become_,
            } = actions;
            let KeyedRequests {
                worker_observations,
                worker_initializations,
                customer_outcomes,
                binding_replies,
                worker_assignments,
                worker_preparations,
                restart_schedules,
                worker_shutdowns,
                lifecycle: behavior::NoSends,
                diagnostics,
            } = sends;
            assert!(worker_observations.is_empty());
            assert!(worker_initializations.is_empty());
            assert!(customer_outcomes.is_empty());
            assert!(binding_replies.as_slice().is_empty());
            assert!(worker_assignments.is_empty());
            assert!(worker_preparations.is_empty());
            assert!(restart_schedules.is_empty());
            assert!(worker_shutdowns.is_empty());
            assert!(creates.is_empty());
            assert!(matches!(become_, Step::Continue));
            let mut diagnostics = diagnostics.into_requests();
            assert_eq!(diagnostics.len(), 1);
            let DiagnosticAction::Terminal {
                diagnostic:
                    KeyedDiagnostic {
                        cause:
                            KeyedDiagnosticCause::Unexpected(KeyedEvent::WorkerInitialization(input)),
                    },
            } = diagnostics.remove(0)
            else {
                panic!("a foreign attempt returns the complete original report through Unexpected")
            };
            assert_eq!(input.worker(), &worker);
            assert_eq!(input.initialization(), &foreign_attempt);
            assert!(matches!(input, WorkerInitializationReport::Ready { .. }));
            returned = input;
            let KeyedPoolState::Operating(operating) = &pool.definition().state else {
                panic!("foreign initialization must not retire the original pool")
            };
            assert_eq!(operating.slots.len(), 1);
            assert_eq!(operating.queues[0].len(), 0);
            assert!(operating.bindings.binding(&7_u64).is_none());
            let member = operating.slots.slot(0);
            let role = member.role.clone().into_role();
            assert!(Arc::ptr_eq(&role, &expected_role));
            assert_eq!(*role, 23);
            assert_eq!(member.recoveries, RecoveryCount::default());
            let MemberState::Worker(Worker {
                current,
                phase:
                    WorkerPhase::Initializing {
                        initialization,
                        stopped,
                    },
            }) = &member.state
            else {
                panic!("foreign report preserves the exact original worker phase")
            };
            assert_current_worker(current, &worker, &expected_actor);
            assert_eq!(initialization, &original_attempt);
            let Some(stopped) = stopped else {
                panic!("the original stopped child remains owned")
            };
            assert_eq!(stopped.child, creation);
            assert!(matches!(&stopped.outcome, Ok(Exit::Normal)));
            assert_eq!(stopped.at, stopped_at);
        }
    }

    #[test]
    fn keyed_original_initialization_ready_preserves_all_lanes() {
        let mut creations = CreationSequence::new();
        let creation = creations.issue().expect("one original worker creation");
        let worker = WorkerAttempt::issued(creation);
        let actor = EstablishedActor::<StopOnShutdown<StartupWorker>>::issued(StartupEndpoint(19));
        let expected_actor = actor.clone();
        let (original_attempt, original_request) =
            issue_initialization(worker.clone(), actor.recipient());
        let role = RoleName::new(23_u64);
        let expected_role = role.clone().into_role();
        let member = Member {
            role,
            recoveries: RecoveryCount::default(),
            state: MemberState::Worker(Worker {
                current: CurrentWorker::new(worker.clone(), expected_actor.clone()),
                phase: WorkerPhase::Initializing {
                    initialization: original_attempt,
                    stopped: None,
                },
            }),
        };
        let binding_capacity = BindingCapacity::new(2).expect("two real binding slots");
        let pool: KeyedPool<u64, StartupWorker, Never, fn(&u64) -> u64, Infallible, u64, u8, u16> =
            KeyedPool {
                state: KeyedPoolState::Operating(KeyedOperating {
                    slots: WorkerSlots::from_members(vec![member]),
                    queues: vec![FairQueue::new(BacklogCapacity::new(2))],
                    bindings: BindingTable::new(binding_capacity),
                }),
                selector: role_for_key,
                core: PoolCore {
                    startup: StartupLimit::new(1).expect("one actual startup slot"),
                    recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole)
                        .into(),
                    restarts: RestartBudget::empty(),
                    clock: DwellClock::new(None),
                    actor_drain: ActorDrainPolicy::WaitForActorGraph,
                    creations: CreationSequence::new(),
                    jobs: AcceptedJobSequence::new(),
                    assignments: AssignmentSequence::new(),
                    shutdowns: ShutdownSequence::new(),
                    next_restart_timer: 1,
                },
                backlog: BacklogCapacity::new(2),
                binding_capacity,
                diagnostics: DiagnosticDisposition::terminate(),
                lifecycle: None,
                channels: PhantomData,
            };
        let mut pool = Active { behavior: pool };

        let actions = pool
            .transition(KeyedEvent::WorkerInitialization(
                original_request.resolve(WorkerInitializationOutcome::Ready),
            ))
            .unwrap_or_else(|error| {
                panic!("the original initialization returns complete Actions: {error}")
            });
        let Actions {
            sends,
            creates,
            become_,
        } = actions;
        let KeyedRequests {
            worker_observations,
            worker_initializations,
            customer_outcomes,
            binding_replies,
            worker_assignments,
            worker_preparations,
            restart_schedules,
            worker_shutdowns,
            lifecycle: behavior::NoSends,
            diagnostics,
        } = sends;
        assert!(worker_observations.is_empty());
        assert!(worker_initializations.is_empty());
        assert!(customer_outcomes.is_empty());
        assert!(binding_replies.as_slice().is_empty());
        assert!(worker_assignments.is_empty());
        assert!(worker_preparations.is_empty());
        assert!(restart_schedules.is_empty());
        assert!(worker_shutdowns.is_empty());
        assert!(diagnostics.is_empty());
        assert!(creates.is_empty());
        assert!(matches!(become_, Step::Continue));
        let KeyedPoolState::Operating(operating) = &pool.definition().state else {
            panic!("original initialization leaves the pool operating")
        };
        assert_eq!(operating.slots.len(), 1);
        assert_eq!(operating.queues[0].len(), 0);
        assert!(operating.bindings.binding(&7_u64).is_none());
        let member = operating.slots.slot(0);
        let actual_role = member.role.clone().into_role();
        assert!(Arc::ptr_eq(&actual_role, &expected_role));
        assert_eq!(*actual_role, 23);
        assert_eq!(member.recoveries, RecoveryCount::default());
        let MemberState::Worker(Worker { current, phase }) = &member.state else {
            panic!("the actual original worker stays owned")
        };
        assert_current_worker(current, &worker, &expected_actor);
        assert!(matches!(phase, WorkerPhase::Idle));
    }
}

#[cfg(test)]
#[path = "custody.rs"]
mod custody;
