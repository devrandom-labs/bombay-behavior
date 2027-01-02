//! FIFO pool requests, events, commands, outcomes, and diagnostics.

use std::sync::Arc;
use std::time::Instant;

use behavior::{
    ActionItemResult, Address, Behavior, BehaviorAddr, Births, ChildReport, CreationsSettled,
    EndpointAddress, EstablishedRecipient, EventIngress, InjectEvent, InterpreterFault,
    MessageProtocol, Protocol, RecoverEvent, User, UserEvent,
};

use crate::pool::worker::{
    CurrentWorker, SlotDiagnostic, WorkerPreparationError, WorkerReplacementError,
};
use crate::pool::{Admission, AssignWorker, Assignment, Completion, JobId, SubmissionId};
use crate::worker::{
    PrepareWorkers, RoleName, WorkerAttempt, WorkerCreationRejection, WorkerInitializationReport,
    WorkerPreparation, WorkerSource, WorkerSubmission,
};
use crate::{
    ChildStopped, EstablishedShutdownResolved, ScheduleAfter, ShutdownRequested, StopOnShutdown,
    TimerElapsed,
};

/// Named FIFO request lanes in their declared interpretation order.
#[doc(hidden)]
#[derive(behavior_macros::Sends)]
pub struct FifoRequests<
    WorkerObservations,
    WorkerInitializations,
    CustomerOutcomes,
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
    pub worker_assignments: WorkerAssignments,
    pub worker_preparations: WorkerPreparations,
    pub restart_schedules: RestartSchedules,
    pub worker_shutdowns: WorkerShutdowns,
    pub lifecycle: Lifecycle,
    pub diagnostics: Diagnostics,
}

/// Every typed input accepted by one FIFO pool.
#[doc(hidden)]
pub enum FifoEvent<
    Role,
    W,
    Job,
    WorkerResult,
    PreparationStart,
    PreparationReturn,
    Customer = EstablishedRecipient<
        MessageProtocol<BehaviorAddr<W>, FifoOutcome<Role, Job, WorkerResult>>,
    >,
> where
    W: Behavior,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    Command(User<BehaviorAddr<W>, FifoCommand<BehaviorAddr<W>, Role, Job, WorkerResult, Customer>>),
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

impl<Role, W, Job, WorkerResult, PreparationStart, PreparationReturn, Customer> UserEvent
    for FifoEvent<Role, W, Job, WorkerResult, PreparationStart, PreparationReturn, Customer>
where
    W: Behavior,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    type Addr = BehaviorAddr<W>;
    type Message = FifoCommand<BehaviorAddr<W>, Role, Job, WorkerResult, Customer>;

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

impl<Role, W, Job, WorkerResult, PreparationStart, PreparationReturn, Customer>
    FifoEvent<Role, W, Job, WorkerResult, PreparationStart, PreparationReturn, Customer>
where
    W: Behavior,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    /// The instant this input was stamped with, if its source reads a clock.
    pub(super) const fn stamped_at(&self) -> Option<Instant> {
        match self {
            Self::Command(User {
                message: FifoCommand::Submit { admission, .. },
                ..
            }) => Some(admission.submitted_at),
            Self::WorkerInitialization(WorkerInitializationReport::Stopped { stopped, .. })
            | Self::WorkerStopped(stopped) => Some(stopped.at),
            Self::WorkerCompleted(completion) => Some(completion.at),
            Self::Command(_)
            | Self::WorkerCreationsSettled(_)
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

macro_rules! injected_fifo_input {
    ($input:ty, $variant:ident) => {
        impl<Role, W, Job, WorkerResult, PreparationStart, PreparationReturn, Customer>
            InjectEvent<$input, behavior::Here>
            for FifoEvent<Role, W, Job, WorkerResult, PreparationStart, PreparationReturn, Customer>
        where
            W: Behavior,
            W::Protocol: Protocol<Msg = Assignment<Job>>,
            BehaviorAddr<W>: EndpointAddress,
            <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
            Job: Send,
        {
            fn inject_at(input: $input) -> Self {
                Self::$variant(input)
            }
        }

        impl<Role, W, Job, WorkerResult, PreparationStart, PreparationReturn, Customer>
            RecoverEvent<$input, behavior::Here>
            for FifoEvent<Role, W, Job, WorkerResult, PreparationStart, PreparationReturn, Customer>
        where
            W: Behavior,
            W::Protocol: Protocol<Msg = Assignment<Job>>,
            BehaviorAddr<W>: EndpointAddress,
            <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
            Job: Send,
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

macro_rules! returned_fifo_input {
    ($request:ty, $input:ty, $variant:ident) => {
        impl<Role, W, Job, WorkerResult, PreparationStart, PreparationReturn, Customer>
            EventIngress<$request, $input>
            for FifoEvent<Role, W, Job, WorkerResult, PreparationStart, PreparationReturn, Customer>
        where
            W: Behavior,
            W::Protocol: Protocol<Msg = Assignment<Job>>,
            BehaviorAddr<W>: EndpointAddress,
            <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
            Job: Send,
        {
            fn ingress(input: $input) -> Self {
                Self::$variant(input)
            }
        }
    };
}

injected_fifo_input!(
    CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    WorkerCreationsSettled
);
injected_fifo_input!(WorkerInitializationReport<W>, WorkerInitialization);
injected_fifo_input!(ChildStopped<BehaviorAddr<W>>, WorkerStopped);
injected_fifo_input!(ChildReport<Completion<WorkerResult>>, WorkerCompleted);
injected_fifo_input!(TimerElapsed, RestartElapsed);
injected_fifo_input!(
    EstablishedShutdownResolved<W::Protocol>,
    WorkerShutdownSettled
);
injected_fifo_input!(ShutdownRequested, Shutdown);

returned_fifo_input!(
    Births<StopOnShutdown<W>>,
    CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    WorkerCreationsSettled
);
returned_fifo_input!(
    Births<StopOnShutdown<W>>,
    ChildReport<Completion<WorkerResult>>,
    WorkerCompleted
);
returned_fifo_input!(
    AssignWorker<W::Protocol, Job>,
    ActionItemResult<AssignWorker<W::Protocol, Job>>,
    AssignmentSettled
);
returned_fifo_input!(
    ScheduleAfter,
    ActionItemResult<ScheduleAfter>,
    RestartScheduleSettled
);

impl<Role, W, Source, Job, WorkerResult, Customer>
    EventIngress<PrepareWorkers<Source, Role, W>, ActionItemResult<PrepareWorkers<Source, Role, W>>>
    for FifoEvent<
        Role,
        W,
        Job,
        WorkerResult,
        ActionItemResult<PrepareWorkers<Source, Role, W>>,
        WorkerPreparation<Source, Role, W>,
        Customer,
    >
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    fn ingress(input: ActionItemResult<PrepareWorkers<Source, Role, W>>) -> Self {
        Self::WorkerPreparationStarted(input)
    }
}

impl<Role, W, Source, Job, WorkerResult, Customer>
    InjectEvent<WorkerPreparation<Source, Role, W>, behavior::Here>
    for FifoEvent<
        Role,
        W,
        Job,
        WorkerResult,
        ActionItemResult<PrepareWorkers<Source, Role, W>>,
        WorkerPreparation<Source, Role, W>,
        Customer,
    >
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    fn inject_at(returned: WorkerPreparation<Source, Role, W>) -> Self {
        Self::WorkerPreparationReturned(returned)
    }
}

impl<Role, W, Source, Job, WorkerResult, Customer>
    RecoverEvent<WorkerPreparation<Source, Role, W>, behavior::Here>
    for FifoEvent<
        Role,
        W,
        Job,
        WorkerResult,
        ActionItemResult<PrepareWorkers<Source, Role, W>>,
        WorkerPreparation<Source, Role, W>,
        Customer,
    >
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    fn recover(event: Self) -> Result<WorkerPreparation<Source, Role, W>, Self> {
        match event {
            Self::WorkerPreparationReturned(returned) => Ok(returned),
            event => Err(event),
        }
    }
}

/// Exact reason a submitted job never entered pool ownership.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdmissionRejection {
    /// No direct worker can serve now or recover later.
    NoRecoverableWorkers,
    /// Waiting capacity is full and no worker is ready for immediate assignment.
    BacklogFull,
    /// The accepted-job sequence cannot issue another non-reused correlation.
    JobCorrelationUnavailable,
    /// Immediate assignment cannot issue another non-reused correlation.
    AssignmentCorrelationUnavailable,
    /// The pool has closed admission.
    ShuttingDown,
}

/// Exact reason a queued job returned without assignment completion.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum QueuedReturnReason {
    /// Every direct worker retired without a recoverable successor.
    NoRecoverableWorkers,
    /// Assignment correlation could not be issued while a worker was ready.
    AssignmentCorrelationUnavailable,
    /// Pool shutdown extracted the waiting job.
    PoolShutdown,
    /// The job waited for the configured [`QueueDwell`](crate::pool::QueueDwell),
    /// or the runtime refused the timer that would have ended its wait. The
    /// refusal is also reported as a diagnostic.
    DwellExceeded,
}

/// Exact reason an assigned job ended without a completed result.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AssignedReturnReason {
    /// The exact assigned worker stopped before completing the job.
    WorkerStopped,
    /// Pool shutdown extracted the assigned customer obligation.
    PoolShutdown,
    /// Delivery returned authority that contradicted an already received completion.
    ContradictoryAssignmentSettlement,
}

enum CustomerOutcome<Role, Job, WorkerResult> {
    Accepted {
        submission: SubmissionId,
        job: JobId,
    },
    Rejected {
        submission: SubmissionId,
        payload: Job,
        reason: AdmissionRejection,
    },
    Completed {
        job: JobId,
        role: RoleName<Role>,
        worker_result: WorkerResult,
    },
    ReturnedQueued {
        job: JobId,
        payload: Job,
        reason: QueuedReturnReason,
    },
    ReturnedAssigned {
        job: JobId,
        role: RoleName<Role>,
        payload: Job,
        reason: AssignedReturnReason,
    },
    AssignedFailed {
        job: JobId,
        role: RoleName<Role>,
        reason: AssignedReturnReason,
    },
}

/// Customer-visible alternative selected by one FIFO outcome.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FifoOutcomeKind {
    Accepted,
    Rejected,
    Completed,
    ReturnedQueued,
    ReturnedAssigned,
    AssignedFailed,
}

/// Complete customer-visible progress or terminal outcome for FIFO work.
///
/// The value is opaque so a pool can retain a non-`Clone` application role
/// while an outcome borrows the same immutable role name. Exact consuming
/// projections return owned payloads and results without exposing shared
/// storage.
pub struct FifoOutcome<Role, Job, WorkerResult> {
    outcome: CustomerOutcome<Role, Job, WorkerResult>,
}

impl<Role, Job, WorkerResult> FifoOutcome<Role, Job, WorkerResult> {
    pub(super) const fn accepted(submission: SubmissionId, job: JobId) -> Self {
        Self {
            outcome: CustomerOutcome::Accepted { submission, job },
        }
    }

    pub(super) const fn rejected(
        submission: SubmissionId,
        payload: Job,
        reason: AdmissionRejection,
    ) -> Self {
        Self {
            outcome: CustomerOutcome::Rejected {
                submission,
                payload,
                reason,
            },
        }
    }

    pub(super) const fn completed(
        job: JobId,
        role: RoleName<Role>,
        worker_result: WorkerResult,
    ) -> Self {
        Self {
            outcome: CustomerOutcome::Completed {
                job,
                role,
                worker_result,
            },
        }
    }

    pub(super) const fn returned_queued(
        job: JobId,
        payload: Job,
        reason: QueuedReturnReason,
    ) -> Self {
        Self {
            outcome: CustomerOutcome::ReturnedQueued {
                job,
                payload,
                reason,
            },
        }
    }

    pub(super) const fn returned_assigned(
        job: JobId,
        role: RoleName<Role>,
        payload: Job,
        reason: AssignedReturnReason,
    ) -> Self {
        Self {
            outcome: CustomerOutcome::ReturnedAssigned {
                job,
                role,
                payload,
                reason,
            },
        }
    }

    pub(super) const fn assigned_failed(
        job: JobId,
        role: RoleName<Role>,
        reason: AssignedReturnReason,
    ) -> Self {
        Self {
            outcome: CustomerOutcome::AssignedFailed { job, role, reason },
        }
    }

    /// Identify the customer-visible alternative without consuming it.
    #[must_use]
    pub const fn kind(&self) -> FifoOutcomeKind {
        match &self.outcome {
            CustomerOutcome::Accepted { .. } => FifoOutcomeKind::Accepted,
            CustomerOutcome::Rejected { .. } => FifoOutcomeKind::Rejected,
            CustomerOutcome::Completed { .. } => FifoOutcomeKind::Completed,
            CustomerOutcome::ReturnedQueued { .. } => FifoOutcomeKind::ReturnedQueued,
            CustomerOutcome::ReturnedAssigned { .. } => FifoOutcomeKind::ReturnedAssigned,
            CustomerOutcome::AssignedFailed { .. } => FifoOutcomeKind::AssignedFailed,
        }
    }

    /// Borrow the semantic worker role carried by a terminal assigned outcome.
    #[must_use]
    pub fn role(&self) -> Option<&Role> {
        match &self.outcome {
            CustomerOutcome::Completed { role, .. }
            | CustomerOutcome::ReturnedAssigned { role, .. }
            | CustomerOutcome::AssignedFailed { role, .. } => Some(role.role()),
            CustomerOutcome::Accepted { .. }
            | CustomerOutcome::Rejected { .. }
            | CustomerOutcome::ReturnedQueued { .. } => None,
        }
    }

    /// Borrow a returned customer payload, when present.
    #[must_use]
    pub const fn payload(&self) -> Option<&Job> {
        match &self.outcome {
            CustomerOutcome::Rejected { payload, .. }
            | CustomerOutcome::ReturnedQueued { payload, .. }
            | CustomerOutcome::ReturnedAssigned { payload, .. } => Some(payload),
            CustomerOutcome::Accepted { .. }
            | CustomerOutcome::Completed { .. }
            | CustomerOutcome::AssignedFailed { .. } => None,
        }
    }

    /// Borrow a completed worker result, when present.
    #[must_use]
    pub const fn worker_result(&self) -> Option<&WorkerResult> {
        match &self.outcome {
            CustomerOutcome::Completed { worker_result, .. } => Some(worker_result),
            CustomerOutcome::Accepted { .. }
            | CustomerOutcome::Rejected { .. }
            | CustomerOutcome::ReturnedQueued { .. }
            | CustomerOutcome::ReturnedAssigned { .. }
            | CustomerOutcome::AssignedFailed { .. } => None,
        }
    }

    /// Consume an accepted-admission outcome.
    pub fn into_accepted(self) -> core::result::Result<(SubmissionId, JobId), Self> {
        match self.outcome {
            CustomerOutcome::Accepted { submission, job } => Ok((submission, job)),
            outcome => Err(Self { outcome }),
        }
    }

    /// Consume a rejected-admission outcome and recover its complete payload.
    pub fn into_rejected(
        self,
    ) -> core::result::Result<(SubmissionId, Job, AdmissionRejection), Self> {
        match self.outcome {
            CustomerOutcome::Rejected {
                submission,
                payload,
                reason,
            } => Ok((submission, payload, reason)),
            outcome => Err(Self { outcome }),
        }
    }

    /// Consume a completed outcome after borrowing its role if needed.
    pub fn into_completed(self) -> core::result::Result<(JobId, WorkerResult), Self> {
        match self.outcome {
            CustomerOutcome::Completed {
                job, worker_result, ..
            } => Ok((job, worker_result)),
            outcome => Err(Self { outcome }),
        }
    }

    /// Consume a returned queued outcome and recover its complete payload.
    pub fn into_returned_queued(
        self,
    ) -> core::result::Result<(JobId, Job, QueuedReturnReason), Self> {
        match self.outcome {
            CustomerOutcome::ReturnedQueued {
                job,
                payload,
                reason,
            } => Ok((job, payload, reason)),
            outcome => Err(Self { outcome }),
        }
    }

    /// Consume a returned assigned outcome after borrowing its role if needed.
    pub fn into_returned_assigned(
        self,
    ) -> core::result::Result<(JobId, Job, AssignedReturnReason), Self> {
        match self.outcome {
            CustomerOutcome::ReturnedAssigned {
                job,
                payload,
                reason,
                ..
            } => Ok((job, payload, reason)),
            outcome => Err(Self { outcome }),
        }
    }

    /// Consume the outcome of a job that a worker held when the worker stopped
    /// or the pool shut down.
    ///
    /// The worker held the only copy, so there is no payload to return, and the
    /// pool cannot prove that the job did not run.
    pub fn into_assigned_failed(self) -> core::result::Result<(JobId, AssignedReturnReason), Self> {
        match self.outcome {
            CustomerOutcome::AssignedFailed { job, reason, .. } => Ok((job, reason)),
            outcome => Err(Self { outcome }),
        }
    }
}

/// Application commands accepted by one FIFO pool.
pub enum FifoCommand<
    A,
    Role,
    Job,
    WorkerResult,
    Customer = EstablishedRecipient<MessageProtocol<A, FifoOutcome<Role, Job, WorkerResult>>>,
> where
    A: Address + EndpointAddress,
{
    /// Submit one payload and its customer correlation and reply capability.
    Submit {
        /// Customer-authored admission correlation.
        submission: SubmissionId,
        /// Payload retained by the pool while accepted.
        payload: Job,
        /// Typed customer capability.
        customer: Customer,
        /// Submission instant and scheduling flow.
        admission: Admission,
    },
    /// Close admission and retire the complete owned actor graph.
    Shutdown,
    #[doc(hidden)]
    __Unreachable(
        core::convert::Infallible,
        core::marker::PhantomData<fn() -> (A, Role, WorkerResult)>,
    ),
}

impl<A, Role, Job, WorkerResult, Customer> FifoCommand<A, Role, Job, WorkerResult, Customer>
where
    A: Address + EndpointAddress,
{
    /// Construct one complete submission without exposing pool internals.
    #[must_use]
    pub const fn submit(
        submission: SubmissionId,
        payload: Job,
        customer: Customer,
        admission: Admission,
    ) -> Self {
        Self::Submit {
            submission,
            payload,
            customer,
            admission,
        }
    }

    /// Construct shutdown without a reply placeholder.
    #[must_use]
    pub const fn shutdown() -> Self {
        Self::Shutdown
    }

    /// Extract the submitted payload when this command is a work submission.
    #[must_use]
    pub fn into_payload(self) -> Option<Job> {
        match self {
            Self::Submit { payload, .. } => Some(payload),
            Self::Shutdown => None,
            Self::__Unreachable(never, _) => match never {},
        }
    }
}

#[expect(
    dead_code,
    reason = "diagnostic disposition transfers complete affine values to their next owner"
)]
pub(super) enum FifoDiagnosticCause<
    Role,
    W,
    Source,
    Job,
    WorkerResult,
    Customer = EstablishedRecipient<
        MessageProtocol<BehaviorAddr<W>, FifoOutcome<Role, Job, WorkerResult>>,
    >,
> where
    Role: Send + Sync,
    W: behavior::Behavior + Send,
    W::Protocol: behavior::Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    Unexpected(
        FifoEvent<
            Role,
            W,
            Job,
            WorkerResult,
            behavior::ActionItemResult<PrepareWorkers<Source, Role, W>>,
            WorkerPreparation<Source, Role, W>,
            Customer,
        >,
    ),
    WorkerCreationRejected {
        role: RoleName<Role>,
        rejection: WorkerCreationRejection<W>,
        stopped: Option<crate::ChildStopped<BehaviorAddr<W>>>,
    },
    AssignmentCorrupt {
        role: RoleName<Role>,
        fault: InterpreterFault,
    },
    WorkersReturned(behavior::CreationsSettled<BehaviorAddr<W>, crate::StopOnShutdown<W>>),
    StoppedWorkerEstablished {
        role: RoleName<Role>,
        worker: CurrentWorker<W>,
        stopped: crate::ChildStopped<BehaviorAddr<W>>,
    },
    UnmatchedWorkerReturn {
        id: behavior::CreationId,
        kind: behavior::CreationKind,
        rejection: WorkerCreationRejection<W>,
    },
    WorkerShutdownRejected {
        role: RoleName<Role>,
        shutdown: crate::EstablishedShutdownResolved<W::Protocol>,
    },
    WorkerPreparationFailed {
        role: RoleName<Role>,
        previous: crate::worker::WorkerAttempt,
        stopped: crate::ChildStopped<BehaviorAddr<W>>,
        returned_source: Option<Source>,
        error: WorkerPreparationError<Source::WorkerRejection, Source::SourceRejection>,
    },
    WorkerReplacementFailed {
        role: RoleName<Role>,
        previous: crate::worker::WorkerAttempt,
        stopped: crate::ChildStopped<BehaviorAddr<W>>,
        submission: WorkerSubmission<W>,
        returned_source: Option<Source>,
        error: WorkerReplacementError,
    },
}

impl<Role, W, Source, Job, WorkerResult, Customer>
    From<SlotDiagnostic<Role, W, Source, WorkerResult>>
    for FifoDiagnosticCause<Role, W, Source, Job, WorkerResult, Customer>
where
    Role: Send + Sync,
    W: behavior::Behavior + Send,
    W::Protocol: behavior::Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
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
            SlotDiagnostic::WorkersReturned(workers) => Self::WorkersReturned(workers),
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
                Self::Unexpected(FifoEvent::WorkerInitialization(report))
            }
            SlotDiagnostic::UnexpectedCompletion(completion) => {
                Self::Unexpected(FifoEvent::WorkerCompleted(completion))
            }
        }
    }
}

/// Complete FIFO input or precise aggregate failure selected for diagnostics.
///
/// The value is opaque so runtime correlation and private role-sharing evidence
/// cannot become application construction syntax. The selected diagnostic route
/// or Bombay's terminal custodian receives the complete owned value. Applications
/// can borrow the associated semantic role when one exists, or consume an original
/// worker or source rejection with [`Self::into_worker_rejection`] or
/// [`Self::into_source_rejection`]. Each projection retains
/// shared role ownership and returns every other complete diagnostic unchanged.
pub struct FifoDiagnostic<
    Role,
    W,
    Source,
    Job,
    WorkerResult,
    Customer = EstablishedRecipient<
        MessageProtocol<BehaviorAddr<W>, FifoOutcome<Role, Job, WorkerResult>>,
    >,
> where
    Role: Send + Sync,
    W: behavior::Behavior + Send,
    W::Protocol: behavior::Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    cause: FifoDiagnosticCause<Role, W, Source, Job, WorkerResult, Customer>,
}

impl<Role, W, Source, Job, WorkerResult, Customer>
    FifoDiagnostic<Role, W, Source, Job, WorkerResult, Customer>
where
    Role: Send + Sync,
    W: behavior::Behavior + Send,
    W::Protocol: behavior::Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    pub(super) const fn new(
        cause: FifoDiagnosticCause<Role, W, Source, Job, WorkerResult, Customer>,
    ) -> Self {
        Self { cause }
    }

    /// Borrow the semantic role associated with a role-specific failure.
    #[must_use]
    pub fn role(&self) -> Option<&Role> {
        match &self.cause {
            FifoDiagnosticCause::WorkerCreationRejected { role, .. }
            | FifoDiagnosticCause::AssignmentCorrupt { role, .. }
            | FifoDiagnosticCause::StoppedWorkerEstablished { role, .. }
            | FifoDiagnosticCause::WorkerShutdownRejected { role, .. }
            | FifoDiagnosticCause::WorkerPreparationFailed { role, .. }
            | FifoDiagnosticCause::WorkerReplacementFailed { role, .. } => Some(role.role()),
            FifoDiagnosticCause::Unexpected(_)
            | FifoDiagnosticCause::WorkersReturned(_)
            | FifoDiagnosticCause::UnmatchedWorkerReturn { .. } => None,
        }
    }

    /// Consume the complete worker-rejection diagnostic, returning every other
    /// diagnostic unchanged. The role retains its original shared allocation;
    /// this operation does not clone a role or alter the pool's recovery policy.
    /// The returned source is present only when the existing diagnostic owned it.
    pub fn into_worker_rejection(
        self,
    ) -> Result<
        (
            Arc<Role>,
            WorkerAttempt,
            ChildStopped<BehaviorAddr<W>>,
            Option<Source>,
            Source::WorkerRejection,
        ),
        Self,
    > {
        match self.cause {
            FifoDiagnosticCause::WorkerPreparationFailed {
                role,
                previous,
                stopped,
                returned_source,
                error: WorkerPreparationError::WorkerRejected(reason),
            } => Ok((role.into_role(), previous, stopped, returned_source, reason)),
            cause => Err(Self { cause }),
        }
    }

    /// Consume the complete source-rejection diagnostic, returning every other
    /// diagnostic unchanged. The role retains its original shared allocation;
    /// this operation does not clone a role or alter the pool's recovery policy.
    /// The returned source is present only when the existing diagnostic owned it.
    pub fn into_source_rejection(
        self,
    ) -> Result<
        (
            Arc<Role>,
            WorkerAttempt,
            ChildStopped<BehaviorAddr<W>>,
            Option<Source>,
            Source::SourceRejection,
        ),
        Self,
    > {
        match self.cause {
            FifoDiagnosticCause::WorkerPreparationFailed {
                role,
                previous,
                stopped,
                returned_source,
                error: WorkerPreparationError::SourceRejected(reason),
            } => Ok((role.into_role(), previous, stopped, returned_source, reason)),
            cause => Err(Self { cause }),
        }
    }
}

impl<Role, W, Source, Job, WorkerResult, Customer> core::fmt::Debug
    for FifoDiagnostic<Role, W, Source, Job, WorkerResult, Customer>
where
    Role: Send + Sync,
    W: behavior::Behavior + Send,
    W::Protocol: behavior::Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_struct("FifoDiagnostic")
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod live_startup_correlation {
    use super::super::{FifoOperating, FifoPool, PoolState};
    use super::FifoRequests;
    use super::{
        AdmissionRejection, FifoCommand, FifoDiagnostic, FifoDiagnosticCause, FifoEvent,
        QueuedReturnReason,
    };
    use crate::lifecycle::ActorDrainPolicy;
    use crate::pool::assignment::{AcceptedJobSequence, AssignmentSequence};
    use crate::pool::worker::{
        CurrentWorker, Member, MemberState, PoolCore, Worker, WorkerPhase, WorkerSlots,
    };
    use crate::pool::worker::{
        StartupAddress, StartupEndpoint, StartupWorker, assert_current_worker, issue_initialization,
    };
    use crate::pool::{
        Admission, BacklogCapacity, PoolFailureReaction, PoolRecovery, SubmissionId,
    };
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
    use behavior::{
        Actions, CreationSequence, EstablishedActor, EstablishedRecipient, Never, Step,
    };
    use core::convert::Infallible;
    use core::marker::PhantomData;
    use std::sync::Arc;
    use std::time::Instant;

    #[test]
    fn failed_dispatch_retires_the_job_id_before_later_queued_submission() {
        let mut creations = CreationSequence::new();
        let busy = creations
            .issue()
            .expect("first worker creation correlation");
        let idle = creations
            .issue()
            .expect("second worker creation correlation");
        let workers = [(0, busy, 19), (1, idle, 23)].map(|(slot, creation, address)| Member {
            role: RoleName::indexed(slot, address),
            recoveries: RecoveryCount::default(),
            state: MemberState::Worker(Worker {
                current: CurrentWorker::new(
                    WorkerAttempt::issued(creation),
                    EstablishedActor::<StopOnShutdown<StartupWorker>>::issued(StartupEndpoint(
                        address,
                    )),
                ),
                phase: WorkerPhase::Idle,
            }),
        });
        let pool: FifoPool<u64, StartupWorker, Never, Infallible, u8, u16> = FifoPool {
            state: PoolState::Operating(FifoOperating {
                slots: WorkerSlots::from_members(workers.into()),
                backlog: FairQueue::new(BacklogCapacity::new(1)),
                cursor: 0,
            }),
            core: PoolCore {
                startup: StartupLimit::new(1).expect("one startup slot is valid"),
                recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole).into(),
                restarts: RestartBudget::empty(),
                clock: DwellClock::new(None),
                actor_drain: ActorDrainPolicy::WaitForActorGraph,
                creations,
                jobs: AcceptedJobSequence::new(),
                assignments: AssignmentSequence::with_one_remaining(),
                shutdowns: ShutdownSequence::new(),
                next_restart_timer: 1,
            },
            backlog: BacklogCapacity::new(1),
            diagnostics: DiagnosticDisposition::terminate(),
            lifecycle: None,
            customer: PhantomData,
        };
        let mut pool = Active::uninitialized_for_test(pool);
        let customer = EstablishedRecipient::issued(StartupEndpoint(88));
        let mut outcomes = Vec::new();
        for (submission, payload, assignments) in [(1, 41, 1), (2, 42, 0), (3, 43, 0)] {
            if submission == 3 {
                let stopped = pool
                    .on(ChildStopped::new(idle, Ok(Exit::Normal), Instant::now()))
                    .expect("idle worker retirement settles");
                assert!(stopped.sends.customer_outcomes.is_empty());
                assert!(stopped.sends.worker_assignments.is_empty());
            }
            let submitted = pool
                .receive(
                    StartupAddress(7),
                    FifoCommand::submit(
                        SubmissionId::new(submission),
                        payload,
                        customer.clone(),
                        Admission::at(Instant::now()),
                    ),
                )
                .expect("submission settles");
            assert_eq!(submitted.sends.worker_assignments.len(), assignments);
            let Ok([outcome]): Result<[_; 1], _> = submitted.sends.customer_outcomes.try_into()
            else {
                panic!("submission emits one exact customer outcome");
            };
            outcomes.push(outcome.message);
        }
        let Ok([first, rejected, queued]): Result<[_; 3], _> = outcomes.try_into() else {
            panic!("three admissions settled");
        };
        let (_, first_job) = first
            .into_accepted()
            .unwrap_or_else(|_| panic!("last assignment is available"));
        let rejection = rejected
            .into_rejected()
            .unwrap_or_else(|_| panic!("dispatch correlation is exhausted"));
        assert_eq!(
            rejection,
            (
                SubmissionId::new(2),
                42,
                AdmissionRejection::AssignmentCorrelationUnavailable
            )
        );
        let (_, queued_job) = queued
            .into_accepted()
            .unwrap_or_else(|_| panic!("the next job queues behind the busy worker"));
        assert_eq!(queued_job.get(), first_job.get() + 2);

        let shutdown = pool
            .receive(StartupAddress(7), FifoCommand::shutdown())
            .expect("shutdown extracts queued custody");
        let mut outcomes = shutdown.sends.customer_outcomes.into_iter();
        let queued_returned = outcomes
            .next()
            .expect("queued job returns first")
            .message
            .into_returned_queued()
            .unwrap_or_else(|_| panic!("shutdown returns queued custody"));
        assert_eq!(
            queued_returned,
            (queued_job, 43, QueuedReturnReason::PoolShutdown)
        );
        assert!(shutdown.sends.worker_assignments.is_empty());
    }

    #[test]
    fn fifo_initializing_live_returns_the_original_foreign_initialization_twice() {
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
        let pool: FifoPool<u64, StartupWorker, Never, Infallible, u8, u16> = FifoPool {
            state: PoolState::Operating(FifoOperating {
                slots: WorkerSlots::from_members(vec![member]),
                backlog: FairQueue::new(BacklogCapacity::new(2)),
                cursor: 0,
            }),
            core: PoolCore {
                startup: StartupLimit::new(1).expect("one actual startup slot"),
                recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole).into(),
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
            diagnostics: DiagnosticDisposition::terminate(),
            lifecycle: None,
            customer: PhantomData,
        };
        let mut pool = Active::uninitialized_for_test(pool);
        let mut returned = foreign_request.resolve(WorkerInitializationOutcome::Ready);
        for _ in 0..2 {
            let actions = pool
                .transition(FifoEvent::WorkerInitialization(returned))
                .unwrap_or_else(|error| {
                    panic!("the initialization transition returns its real Actions: {error}")
                });
            let Actions {
                sends,
                creates,
                become_,
            } = actions;
            let FifoRequests {
                worker_observations,
                worker_initializations,
                customer_outcomes,
                worker_assignments,
                worker_preparations,
                restart_schedules,
                worker_shutdowns,
                lifecycle: behavior::NoSends,
                diagnostics,
            } = sends;
            assert!(worker_observations.is_empty());
            assert!(worker_initializations.is_empty());
            assert!(customer_outcomes.as_slice().is_empty());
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
                    FifoDiagnostic {
                        cause:
                            FifoDiagnosticCause::Unexpected(FifoEvent::WorkerInitialization(input)),
                    },
            } = diagnostics.remove(0)
            else {
                panic!("a foreign attempt returns the complete original report through Unexpected")
            };
            assert_eq!(input.worker(), &worker);
            assert_eq!(input.initialization(), &foreign_attempt);
            assert!(matches!(input, WorkerInitializationReport::Ready { .. }));
            returned = input;
            let PoolState::Operating(operating) = &pool.definition().state else {
                panic!("foreign initialization must not retire the original pool")
            };
            assert_eq!(operating.slots.len(), 1);
            assert!(operating.backlog.len() == 0);
            assert_eq!(operating.cursor, 0);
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
    fn fifo_initializing_stopped_returns_the_original_foreign_initialization_twice() {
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
        let pool: FifoPool<u64, StartupWorker, Never, Infallible, u8, u16> = FifoPool {
            state: PoolState::Operating(FifoOperating {
                slots: WorkerSlots::from_members(vec![member]),
                backlog: FairQueue::new(BacklogCapacity::new(2)),
                cursor: 0,
            }),
            core: PoolCore {
                startup: StartupLimit::new(1).expect("one actual startup slot"),
                recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole).into(),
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
            diagnostics: DiagnosticDisposition::terminate(),
            lifecycle: None,
            customer: PhantomData,
        };
        let mut pool = Active::uninitialized_for_test(pool);
        let mut returned = foreign_request.resolve(WorkerInitializationOutcome::Ready);
        for _ in 0..2 {
            let actions = pool
                .transition(FifoEvent::WorkerInitialization(returned))
                .unwrap_or_else(|error| {
                    panic!("the initialization transition returns its real Actions: {error}")
                });
            let Actions {
                sends,
                creates,
                become_,
            } = actions;
            let FifoRequests {
                worker_observations,
                worker_initializations,
                customer_outcomes,
                worker_assignments,
                worker_preparations,
                restart_schedules,
                worker_shutdowns,
                lifecycle: behavior::NoSends,
                diagnostics,
            } = sends;
            assert!(worker_observations.is_empty());
            assert!(worker_initializations.is_empty());
            assert!(customer_outcomes.as_slice().is_empty());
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
                    FifoDiagnostic {
                        cause:
                            FifoDiagnosticCause::Unexpected(FifoEvent::WorkerInitialization(input)),
                    },
            } = diagnostics.remove(0)
            else {
                panic!("a foreign attempt returns the complete original report through Unexpected")
            };
            assert_eq!(input.worker(), &worker);
            assert_eq!(input.initialization(), &foreign_attempt);
            assert!(matches!(input, WorkerInitializationReport::Ready { .. }));
            returned = input;
            let PoolState::Operating(operating) = &pool.definition().state else {
                panic!("foreign initialization must not retire the original pool")
            };
            assert_eq!(operating.slots.len(), 1);
            assert!(operating.backlog.len() == 0);
            assert_eq!(operating.cursor, 0);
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
    fn fifo_original_initialization_ready_preserves_all_lanes() {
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
        let pool: FifoPool<u64, StartupWorker, Never, Infallible, u8, u16> = FifoPool {
            state: PoolState::Operating(FifoOperating {
                slots: WorkerSlots::from_members(vec![member]),
                backlog: FairQueue::new(BacklogCapacity::new(2)),
                cursor: 0,
            }),
            core: PoolCore {
                startup: StartupLimit::new(1).expect("one actual startup slot"),
                recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole).into(),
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
            diagnostics: DiagnosticDisposition::terminate(),
            lifecycle: None,
            customer: PhantomData,
        };
        let mut pool = Active::uninitialized_for_test(pool);

        let actions = pool
            .transition(FifoEvent::WorkerInitialization(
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
        let FifoRequests {
            worker_observations,
            worker_initializations,
            customer_outcomes,
            worker_assignments,
            worker_preparations,
            restart_schedules,
            worker_shutdowns,
            lifecycle: behavior::NoSends,
            diagnostics,
        } = sends;
        assert!(worker_observations.is_empty());
        assert!(worker_initializations.is_empty());
        assert!(customer_outcomes.as_slice().is_empty());
        assert!(worker_assignments.is_empty());
        assert!(worker_preparations.is_empty());
        assert!(restart_schedules.is_empty());
        assert!(worker_shutdowns.is_empty());
        assert!(diagnostics.is_empty());
        assert!(creates.is_empty());
        assert!(matches!(become_, Step::Continue));
        let PoolState::Operating(operating) = &pool.definition().state else {
            panic!("original initialization leaves the pool operating")
        };
        assert_eq!(operating.slots.len(), 1);
        assert!(operating.backlog.len() == 0);
        assert_eq!(operating.cursor, 0);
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

#[cfg(test)]
mod rejection_custody {
    use super::{FifoDiagnostic, FifoDiagnosticCause};
    use crate::pool::worker::StartupWorker;
    use crate::pool::worker::WorkerPreparationError;
    use crate::worker::RoleName;
    use crate::worker::{WorkerAttempt, WorkerSource};
    use crate::{ChildStopped, Exit};
    use behavior::CreationSequence;
    use std::sync::Arc;
    use std::time::Instant;

    struct WorkerWorkshop {
        retained: Box<Vec<u64>>,
    }

    impl WorkerSource<u64, StartupWorker> for WorkerWorkshop {
        type WorkerRejection = Box<Vec<u64>>;
        type SourceRejection = Box<Vec<u64>>;
    }

    #[test]
    fn fifo_worker_rejection_survives_the_wrong_source_projection() {
        let role = RoleName::new(197_u64);
        let original_role = role.clone().into_role();
        let source = WorkerWorkshop {
            retained: Box::new(vec![211_u64, 223]),
        };
        let source_pointer = source.retained.as_ptr();
        let reason = Box::new(vec![227_u64, 229]);
        let reason_pointer = reason.as_ptr();
        let mut creations = CreationSequence::new();
        let creation = creations.issue().expect("one original stopped worker");
        let previous = WorkerAttempt::issued(creation);
        let original_attempt = previous.clone();
        let at = Instant::now();
        let stopped = ChildStopped::new(creation, Ok(Exit::Normal), at);
        let diagnostic = FifoDiagnostic::<_, StartupWorker, WorkerWorkshop, u8, u16>::new(
            FifoDiagnosticCause::WorkerPreparationFailed {
                role,
                previous,
                stopped,
                returned_source: Some(source),
                error: WorkerPreparationError::WorkerRejected(reason),
            },
        );
        let diagnostic = match diagnostic.into_source_rejection() {
            Err(original) => original,
            Ok(_) => panic!("the other rejection category cannot be accepted"),
        };
        let (role, previous, stopped, returned_source, reason) = diagnostic
            .into_worker_rejection()
            .unwrap_or_else(|_| panic!("the original rejection survives"));
        assert!(Arc::ptr_eq(&role, &original_role));
        assert_eq!(*role, 197);
        assert_eq!(previous, original_attempt);
        assert_eq!(stopped.child, creation);
        assert_eq!(stopped.outcome, Ok(Exit::Normal));
        assert_eq!(stopped.at, at);
        let source = returned_source.expect("the same diagnostic still owns its source");
        assert_eq!(source.retained.as_ptr(), source_pointer);
        assert_eq!(*source.retained, [211, 223]);
        assert_eq!(reason.as_ptr(), reason_pointer);
        assert_eq!(*reason, [227, 229]);
    }

    #[test]
    fn fifo_source_rejection_survives_the_wrong_worker_projection() {
        let role = RoleName::new(197_u64);
        let original_role = role.clone().into_role();
        let source = WorkerWorkshop {
            retained: Box::new(vec![211_u64, 223]),
        };
        let source_pointer = source.retained.as_ptr();
        let reason = Box::new(vec![227_u64, 229]);
        let reason_pointer = reason.as_ptr();
        let mut creations = CreationSequence::new();
        let creation = creations.issue().expect("one original stopped worker");
        let previous = WorkerAttempt::issued(creation);
        let original_attempt = previous.clone();
        let at = Instant::now();
        let stopped = ChildStopped::new(creation, Ok(Exit::Normal), at);
        let diagnostic = FifoDiagnostic::<_, StartupWorker, WorkerWorkshop, u8, u16>::new(
            FifoDiagnosticCause::WorkerPreparationFailed {
                role,
                previous,
                stopped,
                returned_source: Some(source),
                error: WorkerPreparationError::SourceRejected(reason),
            },
        );
        let diagnostic = match diagnostic.into_worker_rejection() {
            Err(original) => original,
            Ok(_) => panic!("the other rejection category cannot be accepted"),
        };
        let (role, previous, stopped, returned_source, reason) = diagnostic
            .into_source_rejection()
            .unwrap_or_else(|_| panic!("the original rejection survives"));
        assert!(Arc::ptr_eq(&role, &original_role));
        assert_eq!(*role, 197);
        assert_eq!(previous, original_attempt);
        assert_eq!(stopped.child, creation);
        assert_eq!(stopped.outcome, Ok(Exit::Normal));
        assert_eq!(stopped.at, at);
        let source = returned_source.expect("the same diagnostic still owns its source");
        assert_eq!(source.retained.as_ptr(), source_pointer);
        assert_eq!(*source.retained, [211, 223]);
        assert_eq!(reason.as_ptr(), reason_pointer);
        assert_eq!(*reason, [227, 229]);
    }
}
