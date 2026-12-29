//! FIFO submission, assignment, completion, and customer outcomes.

use crate::composition::replies::ReplyRoutes;

use std::sync::Arc;

use behavior::{Address, BehaviorAddr, EndpointAddress, InterpreterFault, MessageProtocol};

use crate::ChildStopped;
use crate::templates::roster::RoleName;

use super::{FifoEvent, PrepareWorkers};
use crate::templates::pool::worker::{
    CurrentWorker, WorkerPreparationError, WorkerReplacementError,
};
use crate::templates::pool::{Admission, Assignment, JobId, SubmissionId};
use crate::templates::worker::{WorkerStartupGrant, WorkerStartupOutcome};
use crate::worker::{
    StartupPermit, StartupPlan, WorkerAttempt, WorkerCreationRejection, WorkerSubmission,
};
use crate::worker::{WorkerPreparation, WorkerSource};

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
    /// Single-job queued cancellation removed the waiting job before worker assignment.
    Cancelled,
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
    /// A retried job could not reserve fresh assignment authority.
    RetryPreparationRejected,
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

/// Immediate reply to one [`FifoCommand::Cancel`] request.
///
/// Queued cancellation removes only unexecuted waiting work that has never been
/// dispatched to a worker. Once worker assignment has been issued—whether the
/// worker is currently executing or the job was requeued after rejected delivery
/// or worker interruption—Bombay's queued-cancellation policy refuses to cancel
/// the job and leaves its customer custody and position untouched.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FifoCancelReply {
    /// One waiting job was removed from the backlog before worker assignment.
    /// Its payload is returned to its customer via [`FifoOutcome::into_returned_queued`]
    /// with [`QueuedReturnReason::Cancelled`]. New work can queue once the total
    /// backlog, including requeued retries, is below capacity.
    Removed {
        /// Pool-issued accepted-job correlation.
        job: JobId,
    },
    /// Worker assignment already won (currently executing, or requeued in the
    /// backlog after rejected delivery or worker interruption).
    AlreadyAssigned {
        /// Pool-issued accepted-job correlation.
        job: JobId,
    },
    /// The job was issued by this pool and has already terminally settled
    /// (including repeated cancellation).
    Stale {
        /// Pool-issued accepted-job correlation.
        job: JobId,
    },
    /// The job correlation belongs to a different pool instance.
    Unknown {
        /// Foreign job correlation.
        job: JobId,
    },
    /// Global pool shutdown has already closed management and extracted queued
    /// work.
    ShuttingDown {
        /// Submitted job correlation.
        job: JobId,
    },
}

/// Application commands accepted by one FIFO pool.
pub enum FifoCommand<A, Role, Job, WorkerResult, Replies: ReplyRoutes>
where
    A: Address + EndpointAddress,
{
    /// Submit one payload and its customer correlation and reply capability.
    Submit {
        /// Customer-authored admission correlation.
        submission: SubmissionId,
        /// Payload retained by the pool while accepted.
        payload: Job,
        /// Temporary typed customer capability.
        customer: Replies::Route<MessageProtocol<A, FifoOutcome<Role, Job, WorkerResult>>>,
        /// Submission instant and scheduling flow.
        admission: Admission,
    },
    /// Cancel one waiting accepted job before worker assignment. A successful
    /// cancellation removes one backlog entry. New work can queue only while
    /// the total backlog, including requeued retries, is below capacity.
    Cancel {
        /// Pool-issued correlation returned when the submission was accepted.
        job: JobId,
        /// Temporary typed reply capability for the immediate cancellation verdict.
        reply_to: Replies::Route<MessageProtocol<A, FifoCancelReply>>,
    },
    /// Close admission and retire the complete owned actor graph.
    Shutdown,
}

impl<A, Role, Job, WorkerResult, Replies: ReplyRoutes>
    FifoCommand<A, Role, Job, WorkerResult, Replies>
where
    A: Address + EndpointAddress,
{
    /// Construct one complete submission without exposing pool internals.
    #[must_use]
    pub fn submit<Route>(
        submission: SubmissionId,
        payload: Job,
        customer: Route,
        admission: Admission,
    ) -> Self
    where
        Route: Into<Replies::Route<MessageProtocol<A, FifoOutcome<Role, Job, WorkerResult>>>>,
    {
        Self::Submit {
            submission,
            payload,
            customer: customer.into(),
            admission,
        }
    }

    /// Construct one single-job queued cancellation command.
    #[must_use]
    pub fn cancel<Route>(job: JobId, reply_to: Route) -> Self
    where
        Route: Into<Replies::Route<MessageProtocol<A, FifoCancelReply>>>,
    {
        Self::Cancel {
            job,
            reply_to: reply_to.into(),
        }
    }

    /// Construct shutdown without a reply placeholder.
    #[must_use]
    pub const fn shutdown() -> Self {
        Self::Shutdown
    }
}

#[expect(
    dead_code,
    reason = "diagnostic disposition transfers complete affine values to their next owner"
)]
pub(super) enum FifoDiagnosticCause<Role, W, P, Source, Job, WorkerResult, Replies: ReplyRoutes>
where
    Role: Send + Sync,
    W: behavior::Behavior + Send,
    W::Protocol: behavior::Protocol<Msg = Assignment<Job>>,
    P: StartupPlan,
    Source: WorkerSource<Role, W, P>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    Unexpected(
        FifoEvent<
            Role,
            W,
            P,
            Job,
            WorkerResult,
            behavior::ActionItemResult<PrepareWorkers<Source, Role, W, P>>,
            WorkerPreparation<Source, Role, W, P>,
            Replies,
        >,
    ),
    WorkerCreationRejected {
        role: RoleName<Role>,
        rejection: WorkerCreationRejection<W>,
        startup: P,
        stopped: Option<crate::ChildStopped<BehaviorAddr<W>>>,
    },
    AssignmentCorrupt {
        role: RoleName<Role>,
        fault: InterpreterFault,
    },
    WorkersReturned(behavior::CreationsSettled<BehaviorAddr<W>, crate::StopOnShutdown<W>>),
    UnusedStartup {
        role: RoleName<Role>,
        permit: Option<StartupPermit<W>>,
        startup: P,
    },
    StoppedWorkerEstablished {
        role: RoleName<Role>,
        worker: CurrentWorker<W>,
        startup: P,
        stopped: crate::ChildStopped<BehaviorAddr<W>>,
    },
    UnmatchedWorkerReturn {
        id: behavior::CreationId,
        kind: behavior::CreationKind,
        rejection: WorkerCreationRejection<W>,
    },
    WorkerStartupReturned {
        role: RoleName<Role>,
        worker: WorkerAttempt,
        startup: WorkerStartupGrant<W, P>,
        outcome: WorkerStartupOutcome<W, P>,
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
        submission: WorkerSubmission<W, P>,
        returned_source: Option<Source>,
        error: WorkerReplacementError,
    },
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
pub struct FifoDiagnostic<Role, W, P, Source, Job, WorkerResult, Replies: ReplyRoutes>
where
    Role: Send + Sync,
    W: behavior::Behavior + Send,
    W::Protocol: behavior::Protocol<Msg = Assignment<Job>>,
    P: StartupPlan,
    Source: WorkerSource<Role, W, P>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    cause: FifoDiagnosticCause<Role, W, P, Source, Job, WorkerResult, Replies>,
}

impl<Role, W, P, Source, Job, WorkerResult, Replies: ReplyRoutes>
    FifoDiagnostic<Role, W, P, Source, Job, WorkerResult, Replies>
where
    Role: Send + Sync,
    W: behavior::Behavior + Send,
    W::Protocol: behavior::Protocol<Msg = Assignment<Job>>,
    P: StartupPlan,
    Source: WorkerSource<Role, W, P>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    pub(super) const fn new(
        cause: FifoDiagnosticCause<Role, W, P, Source, Job, WorkerResult, Replies>,
    ) -> Self {
        Self { cause }
    }

    /// Borrow the semantic role associated with a role-specific failure.
    #[must_use]
    pub fn role(&self) -> Option<&Role> {
        match &self.cause {
            FifoDiagnosticCause::WorkerCreationRejected { role, .. }
            | FifoDiagnosticCause::AssignmentCorrupt { role, .. }
            | FifoDiagnosticCause::UnusedStartup { role, .. }
            | FifoDiagnosticCause::StoppedWorkerEstablished { role, .. }
            | FifoDiagnosticCause::WorkerStartupReturned { role, .. }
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

impl<Role, W, P, Source, Job, WorkerResult, Replies: ReplyRoutes> core::fmt::Debug
    for FifoDiagnostic<Role, W, P, Source, Job, WorkerResult, Replies>
where
    Role: Send + Sync,
    W: behavior::Behavior + Send,
    W::Protocol: behavior::Protocol<Msg = Assignment<Job>>,
    P: StartupPlan,
    Source: WorkerSource<Role, W, P>,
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
    use super::super::requests::FifoRequests;
    use super::super::{FifoEvent, FifoOperating, FifoPool, PoolState};
    use super::{
        AdmissionRejection, FifoCancelReply, FifoCommand, FifoDiagnostic, FifoDiagnosticCause,
        QueuedReturnReason,
    };
    use crate::composition::replies::MixedReplies;
    use crate::lifecycle::ActorDrainPolicy;
    use crate::pool::{
        Admission, BacklogCapacity, FailOnInterruption, PoolFailureReaction, PoolRecovery,
        RetryOnInterruption, SubmissionId,
    };
    use crate::templates::pool::assignment::{AcceptedJobSequence, AssignmentSequence};
    use crate::templates::pool::worker::startup_pool_correlation::{
        StartupAddress, StartupEndpoint, StartupWorker, assert_current_worker, initialized_startup,
    };
    use crate::templates::pool::worker::{CurrentWorker, Member, MemberState, Worker, WorkerPhase};
    use crate::templates::pool::{DwellClock, FairQueue, ShutdownSequence};
    use crate::templates::restart::RecoveryCount;
    use crate::templates::restart::RestartBudget;
    use crate::templates::roster::RoleName;
    use crate::templates::worker::WorkerStartupOutcome;
    use crate::worker::{ImmediateStartup, StartupLimit, WorkerAttempt};
    use crate::{
        Active, ChildStopped, DiagnosticAction, DiagnosticDisposition, Exit, ReplyDelivery,
        StopOnShutdown,
    };
    use behavior::{Actions, CreationSequence, EstablishedActor, Never, Recipient, Step};
    use core::convert::Infallible;
    use core::marker::PhantomData;
    use std::sync::Arc;
    use std::time::Instant;

    #[test]
    fn failed_dispatch_retires_the_job_id_before_later_queued_cancellation() {
        let mut creations = CreationSequence::new();
        let busy = creations
            .issue()
            .expect("first worker creation correlation");
        let idle = creations
            .issue()
            .expect("second worker creation correlation");
        let workers = [(busy, 19), (idle, 23)].map(|(creation, address)| Member {
            role: RoleName::new(address),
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
        let pool: FifoPool<
            u64,
            StartupWorker,
            ImmediateStartup,
            Never,
            Infallible,
            u8,
            u16,
            MixedReplies,
            RetryOnInterruption,
        > = FifoPool {
            state: PoolState::Operating(FifoOperating {
                members: workers.into(),
                backlog: FairQueue::new(BacklogCapacity::new(1)),
                cursor: 0,
            }),
            startup: StartupLimit::new(1).expect("one startup slot is valid"),
            recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole).into(),
            restarts: RestartBudget::empty(),
            backlog: BacklogCapacity::new(1),
            interruption: PhantomData,
            clock: DwellClock::new(None),
            actor_drain: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
            lifecycle: None,
            creations,
            jobs: AcceptedJobSequence::new(),
            assignments: AssignmentSequence::with_one_remaining(),
            shutdowns: ShutdownSequence::new(),
            next_restart_timer: 1,
        };
        let mut pool = Active { behavior: pool };
        let customer = Recipient::global(StartupAddress(88));
        let mut outcomes = Vec::new();
        for (submission, payload, assignments) in [(1, 41, 1), (2, 42, 0), (3, 43, 0)] {
            if submission == 3 {
                let stopped = pool
                    .on(ChildStopped::new(idle, Ok(Exit::Normal), Instant::now()))
                    .expect("idle worker retirement settles");
                assert!(stopped.sends.customer_outcomes.as_slice().is_empty());
                assert!(stopped.sends.worker_assignments.is_empty());
            }
            let submitted = pool
                .receive(
                    StartupAddress(7),
                    FifoCommand::submit(
                        SubmissionId::new(submission),
                        payload,
                        customer,
                        Admission::at(Instant::now()),
                    ),
                )
                .expect("submission settles");
            assert_eq!(submitted.sends.worker_assignments.len(), assignments);
            let Ok([ReplyDelivery::Logical(outcome)]): Result<[_; 1], _> = submitted
                .sends
                .customer_outcomes
                .into_deliveries()
                .try_into()
            else {
                panic!("submission emits one logical customer outcome");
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

        let cancelled = pool
            .receive(
                StartupAddress(7),
                FifoCommand::cancel(queued_job.clone(), Recipient::global(StartupAddress(89))),
            )
            .expect("queued cancellation settles");
        let Ok([ReplyDelivery::Logical(reply)]): Result<[_; 1], _> =
            cancelled.sends.cancel_replies.into_deliveries().try_into()
        else {
            panic!("cancellation emits one logical reply");
        };
        assert_eq!(
            reply.message,
            FifoCancelReply::Removed {
                job: queued_job.clone()
            }
        );
        let Ok([ReplyDelivery::Logical(outcome)]): Result<[_; 1], _> = cancelled
            .sends
            .customer_outcomes
            .into_deliveries()
            .try_into()
        else {
            panic!("cancellation emits one logical customer outcome");
        };
        let returned = outcome
            .message
            .into_returned_queued()
            .unwrap_or_else(|_| panic!("cancellation returns queued custody"));
        assert_eq!(returned, (queued_job, 43, QueuedReturnReason::Cancelled));
        assert!(cancelled.sends.worker_assignments.is_empty());
    }

    #[tokio::test]
    async fn fifo_dispatched_live_returns_the_original_foreign_startup_twice() {
        let mut creations = CreationSequence::new();
        let creation = creations.issue().expect("one original worker creation");
        let worker = WorkerAttempt::issued(creation);
        let actor = EstablishedActor::<StopOnShutdown<StartupWorker>>::issued(StartupEndpoint(19));
        let expected_actor = actor.clone();
        let original = initialized_startup(worker.clone(), actor.recipient());
        let foreign = initialized_startup(worker.clone(), actor.recipient());
        let original_attempt = original.attempt();
        let foreign_attempt = foreign.attempt();
        assert!(original_attempt != foreign_attempt);
        let inputs = [
            (
                foreign.started(),
                WorkerStartupOutcome::<StartupWorker, ImmediateStartup>::Started,
            ),
            (
                foreign.start(Instant::now).await,
                WorkerStartupOutcome::<StartupWorker, ImmediateStartup>::Ready {
                    readiness: (),
                    at: Instant::now(),
                },
            ),
        ];
        for (input, report) in inputs {
            let role = RoleName::new(23_u64);
            let expected_role = role.clone().into_role();
            let member = Member {
                role,
                recoveries: RecoveryCount::default(),
                state: MemberState::Worker(Worker {
                    current: CurrentWorker::new(worker.clone(), expected_actor.clone()),
                    phase: WorkerPhase::StartupRequested {
                        attempt: original_attempt.clone(),
                        stopped: None,
                    },
                }),
            };
            let pool: FifoPool<
                u64,
                StartupWorker,
                ImmediateStartup,
                Never,
                Infallible,
                u8,
                u16,
                MixedReplies,
                FailOnInterruption,
            > = FifoPool {
                state: PoolState::Operating(FifoOperating {
                    members: vec![member],
                    backlog: FairQueue::new(BacklogCapacity::new(2)),
                    cursor: 0,
                }),
                startup: StartupLimit::new(1).expect("one actual startup slot"),
                recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole).into(),
                restarts: RestartBudget::empty(),
                backlog: BacklogCapacity::new(2),
                interruption: PhantomData,
                clock: DwellClock::new(None),
                actor_drain: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::terminate(),
                lifecycle: None,
                creations: CreationSequence::new(),
                jobs: AcceptedJobSequence::new(),
                assignments: AssignmentSequence::new(),
                shutdowns: ShutdownSequence::new(),
                next_restart_timer: 1,
            };
            let mut pool = Active { behavior: pool };
            let mut returned = input;
            for _ in 0..2 {
                let actions = pool
                    .transition(FifoEvent::WorkerStartupReported(returned))
                    .unwrap_or_else(|error| {
                        panic!("the startup fold returns its real Actions: {error}")
                    });
                let Actions {
                    sends,
                    creates,
                    become_,
                } = actions;
                let FifoRequests {
                    worker_observations,
                    worker_initializations,
                    worker_startups,
                    customer_outcomes,
                    cancel_replies,
                    worker_assignments,
                    worker_preparations,
                    restart_schedules,
                    worker_shutdowns,
                    lifecycle: behavior::NoSends,
                    diagnostics,
                } = sends;
                assert!(worker_observations.is_empty());
                assert!(worker_initializations.is_empty());
                assert!(worker_startups.is_empty());
                assert!(customer_outcomes.as_slice().is_empty());
                assert!(cancel_replies.as_slice().is_empty());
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
                                FifoDiagnosticCause::Unexpected(FifoEvent::WorkerStartupReported(input)),
                        },
                } = diagnostics.remove(0)
                else {
                    panic!(
                        "a foreign attempt returns the complete original startup through the existing Unexpected policy"
                    )
                };
                assert_eq!(input.worker(), worker);
                assert!(input.attempt() == &foreign_attempt);
                returned = input;
                let PoolState::Operating(operating) = &pool.definition().state else {
                    panic!("foreign startup must not retire the original pool")
                };
                assert_eq!(operating.members.len(), 1);
                assert!(operating.backlog.len() == 0);
                assert_eq!(operating.cursor, 0);
                let member = &operating.members[0];
                let role = member.role.clone().into_role();
                assert!(Arc::ptr_eq(&role, &expected_role));
                assert_eq!(*role, 23);
                assert_eq!(member.recoveries, RecoveryCount::default());
                let MemberState::Worker(Worker {
                    current,
                    phase: WorkerPhase::StartupRequested { attempt, stopped },
                }) = &member.state
                else {
                    panic!("foreign report preserves the exact original worker phase")
                };
                assert_current_worker(current, &worker, &expected_actor);
                assert!(attempt == &original_attempt);
                assert!(stopped.is_none());
            }
            let (returned_worker, returned_attempt, outcome) = returned.into_parts();
            assert_eq!(returned_worker, worker);
            assert!(returned_attempt == foreign_attempt);
            match (report, outcome) {
                (WorkerStartupOutcome::Started, WorkerStartupOutcome::Started)
                | (WorkerStartupOutcome::Ready { .. }, WorkerStartupOutcome::Ready { .. }) => {}
                _ => panic!("the original complete startup outcome is preserved"),
            }
        }
        drop(original);
    }

    #[tokio::test]
    async fn fifo_dispatched_stopped_returns_the_original_foreign_startup_twice() {
        let mut creations = CreationSequence::new();
        let creation = creations.issue().expect("one original worker creation");
        let worker = WorkerAttempt::issued(creation);
        let actor = EstablishedActor::<StopOnShutdown<StartupWorker>>::issued(StartupEndpoint(19));
        let expected_actor = actor.clone();
        let original = initialized_startup(worker.clone(), actor.recipient());
        let foreign = initialized_startup(worker.clone(), actor.recipient());
        let original_attempt = original.attempt();
        let foreign_attempt = foreign.attempt();
        assert!(original_attempt != foreign_attempt);
        let stopped_at = Instant::now();
        let inputs = [
            (
                foreign.started(),
                WorkerStartupOutcome::<StartupWorker, ImmediateStartup>::Started,
            ),
            (
                foreign.start(Instant::now).await,
                WorkerStartupOutcome::<StartupWorker, ImmediateStartup>::Ready {
                    readiness: (),
                    at: Instant::now(),
                },
            ),
        ];
        for (input, report) in inputs {
            let role = RoleName::new(23_u64);
            let expected_role = role.clone().into_role();
            let member = Member {
                role,
                recoveries: RecoveryCount::default(),
                state: MemberState::Worker(Worker {
                    current: CurrentWorker::new(worker.clone(), expected_actor.clone()),
                    phase: WorkerPhase::StartupRequested {
                        attempt: original_attempt.clone(),
                        stopped: Some(ChildStopped::new(creation, Ok(Exit::Normal), stopped_at)),
                    },
                }),
            };
            let pool: FifoPool<
                u64,
                StartupWorker,
                ImmediateStartup,
                Never,
                Infallible,
                u8,
                u16,
                MixedReplies,
                FailOnInterruption,
            > = FifoPool {
                state: PoolState::Operating(FifoOperating {
                    members: vec![member],
                    backlog: FairQueue::new(BacklogCapacity::new(2)),
                    cursor: 0,
                }),
                startup: StartupLimit::new(1).expect("one actual startup slot"),
                recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole).into(),
                restarts: RestartBudget::empty(),
                backlog: BacklogCapacity::new(2),
                interruption: PhantomData,
                clock: DwellClock::new(None),
                actor_drain: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::terminate(),
                lifecycle: None,
                creations: CreationSequence::new(),
                jobs: AcceptedJobSequence::new(),
                assignments: AssignmentSequence::new(),
                shutdowns: ShutdownSequence::new(),
                next_restart_timer: 1,
            };
            let mut pool = Active { behavior: pool };
            let mut returned = input;
            for _ in 0..2 {
                let actions = pool
                    .transition(FifoEvent::WorkerStartupReported(returned))
                    .unwrap_or_else(|error| {
                        panic!("the startup fold returns its real Actions: {error}")
                    });
                let Actions {
                    sends,
                    creates,
                    become_,
                } = actions;
                let FifoRequests {
                    worker_observations,
                    worker_initializations,
                    worker_startups,
                    customer_outcomes,
                    cancel_replies,
                    worker_assignments,
                    worker_preparations,
                    restart_schedules,
                    worker_shutdowns,
                    lifecycle: behavior::NoSends,
                    diagnostics,
                } = sends;
                assert!(worker_observations.is_empty());
                assert!(worker_initializations.is_empty());
                assert!(worker_startups.is_empty());
                assert!(customer_outcomes.as_slice().is_empty());
                assert!(cancel_replies.as_slice().is_empty());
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
                                FifoDiagnosticCause::Unexpected(FifoEvent::WorkerStartupReported(input)),
                        },
                } = diagnostics.remove(0)
                else {
                    panic!(
                        "a foreign attempt returns the complete original startup through the existing Unexpected policy"
                    )
                };
                assert_eq!(input.worker(), worker);
                assert!(input.attempt() == &foreign_attempt);
                returned = input;
                let PoolState::Operating(operating) = &pool.definition().state else {
                    panic!("foreign startup must not retire the original pool")
                };
                assert_eq!(operating.members.len(), 1);
                assert!(operating.backlog.len() == 0);
                assert_eq!(operating.cursor, 0);
                let member = &operating.members[0];
                let role = member.role.clone().into_role();
                assert!(Arc::ptr_eq(&role, &expected_role));
                assert_eq!(*role, 23);
                assert_eq!(member.recoveries, RecoveryCount::default());
                let MemberState::Worker(Worker {
                    current,
                    phase: WorkerPhase::StartupRequested { attempt, stopped },
                }) = &member.state
                else {
                    panic!("foreign report preserves the exact original worker phase")
                };
                assert_current_worker(current, &worker, &expected_actor);
                assert!(attempt == &original_attempt);
                let Some(stopped) = stopped else {
                    panic!("the original stopped child remains owned")
                };
                assert_eq!(stopped.child, creation);
                assert!(matches!(&stopped.outcome, Ok(Exit::Normal)));
                assert_eq!(stopped.at, stopped_at);
            }
            let (returned_worker, returned_attempt, outcome) = returned.into_parts();
            assert_eq!(returned_worker, worker);
            assert!(returned_attempt == foreign_attempt);
            match (report, outcome) {
                (WorkerStartupOutcome::Started, WorkerStartupOutcome::Started)
                | (WorkerStartupOutcome::Ready { .. }, WorkerStartupOutcome::Ready { .. }) => {}
                _ => panic!("the original complete startup outcome is preserved"),
            }
        }
        drop(original);
    }

    #[tokio::test]
    async fn fifo_starting_live_returns_the_original_foreign_startup_twice() {
        let mut creations = CreationSequence::new();
        let creation = creations.issue().expect("one original worker creation");
        let worker = WorkerAttempt::issued(creation);
        let actor = EstablishedActor::<StopOnShutdown<StartupWorker>>::issued(StartupEndpoint(19));
        let expected_actor = actor.clone();
        let original = initialized_startup(worker.clone(), actor.recipient());
        let foreign = initialized_startup(worker.clone(), actor.recipient());
        let original_attempt = original.attempt();
        let foreign_attempt = foreign.attempt();
        assert!(original_attempt != foreign_attempt);
        let inputs = [
            (
                foreign.started(),
                WorkerStartupOutcome::<StartupWorker, ImmediateStartup>::Started,
            ),
            (
                foreign.start(Instant::now).await,
                WorkerStartupOutcome::<StartupWorker, ImmediateStartup>::Ready {
                    readiness: (),
                    at: Instant::now(),
                },
            ),
        ];
        for (input, report) in inputs {
            let role = RoleName::new(23_u64);
            let expected_role = role.clone().into_role();
            let member = Member {
                role,
                recoveries: RecoveryCount::default(),
                state: MemberState::Worker(Worker {
                    current: CurrentWorker::new(worker.clone(), expected_actor.clone()),
                    phase: WorkerPhase::Starting {
                        attempt: original_attempt.clone(),
                        stopped: None,
                    },
                }),
            };
            let pool: FifoPool<
                u64,
                StartupWorker,
                ImmediateStartup,
                Never,
                Infallible,
                u8,
                u16,
                MixedReplies,
                FailOnInterruption,
            > = FifoPool {
                state: PoolState::Operating(FifoOperating {
                    members: vec![member],
                    backlog: FairQueue::new(BacklogCapacity::new(2)),
                    cursor: 0,
                }),
                startup: StartupLimit::new(1).expect("one actual startup slot"),
                recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole).into(),
                restarts: RestartBudget::empty(),
                backlog: BacklogCapacity::new(2),
                interruption: PhantomData,
                clock: DwellClock::new(None),
                actor_drain: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::terminate(),
                lifecycle: None,
                creations: CreationSequence::new(),
                jobs: AcceptedJobSequence::new(),
                assignments: AssignmentSequence::new(),
                shutdowns: ShutdownSequence::new(),
                next_restart_timer: 1,
            };
            let mut pool = Active { behavior: pool };
            let mut returned = input;
            for _ in 0..2 {
                let actions = pool
                    .transition(FifoEvent::WorkerStartupReported(returned))
                    .unwrap_or_else(|error| {
                        panic!("the startup fold returns its real Actions: {error}")
                    });
                let Actions {
                    sends,
                    creates,
                    become_,
                } = actions;
                let FifoRequests {
                    worker_observations,
                    worker_initializations,
                    worker_startups,
                    customer_outcomes,
                    cancel_replies,
                    worker_assignments,
                    worker_preparations,
                    restart_schedules,
                    worker_shutdowns,
                    lifecycle: behavior::NoSends,
                    diagnostics,
                } = sends;
                assert!(worker_observations.is_empty());
                assert!(worker_initializations.is_empty());
                assert!(worker_startups.is_empty());
                assert!(customer_outcomes.as_slice().is_empty());
                assert!(cancel_replies.as_slice().is_empty());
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
                                FifoDiagnosticCause::Unexpected(FifoEvent::WorkerStartupReported(input)),
                        },
                } = diagnostics.remove(0)
                else {
                    panic!(
                        "a foreign attempt returns the complete original startup through the existing Unexpected policy"
                    )
                };
                assert_eq!(input.worker(), worker);
                assert!(input.attempt() == &foreign_attempt);
                returned = input;
                let PoolState::Operating(operating) = &pool.definition().state else {
                    panic!("foreign startup must not retire the original pool")
                };
                assert_eq!(operating.members.len(), 1);
                assert!(operating.backlog.len() == 0);
                assert_eq!(operating.cursor, 0);
                let member = &operating.members[0];
                let role = member.role.clone().into_role();
                assert!(Arc::ptr_eq(&role, &expected_role));
                assert_eq!(*role, 23);
                assert_eq!(member.recoveries, RecoveryCount::default());
                let MemberState::Worker(Worker {
                    current,
                    phase: WorkerPhase::Starting { attempt, stopped },
                }) = &member.state
                else {
                    panic!("foreign report preserves the exact original worker phase")
                };
                assert_current_worker(current, &worker, &expected_actor);
                assert!(attempt == &original_attempt);
                assert!(stopped.is_none());
            }
            let (returned_worker, returned_attempt, outcome) = returned.into_parts();
            assert_eq!(returned_worker, worker);
            assert!(returned_attempt == foreign_attempt);
            match (report, outcome) {
                (WorkerStartupOutcome::Started, WorkerStartupOutcome::Started)
                | (WorkerStartupOutcome::Ready { .. }, WorkerStartupOutcome::Ready { .. }) => {}
                _ => panic!("the original complete startup outcome is preserved"),
            }
        }
        drop(original);
    }

    #[tokio::test]
    async fn fifo_starting_stopped_returns_the_original_foreign_startup_twice() {
        let mut creations = CreationSequence::new();
        let creation = creations.issue().expect("one original worker creation");
        let worker = WorkerAttempt::issued(creation);
        let actor = EstablishedActor::<StopOnShutdown<StartupWorker>>::issued(StartupEndpoint(19));
        let expected_actor = actor.clone();
        let original = initialized_startup(worker.clone(), actor.recipient());
        let foreign = initialized_startup(worker.clone(), actor.recipient());
        let original_attempt = original.attempt();
        let foreign_attempt = foreign.attempt();
        assert!(original_attempt != foreign_attempt);
        let stopped_at = Instant::now();
        let inputs = [
            (
                foreign.started(),
                WorkerStartupOutcome::<StartupWorker, ImmediateStartup>::Started,
            ),
            (
                foreign.start(Instant::now).await,
                WorkerStartupOutcome::<StartupWorker, ImmediateStartup>::Ready {
                    readiness: (),
                    at: Instant::now(),
                },
            ),
        ];
        for (input, report) in inputs {
            let role = RoleName::new(23_u64);
            let expected_role = role.clone().into_role();
            let member = Member {
                role,
                recoveries: RecoveryCount::default(),
                state: MemberState::Worker(Worker {
                    current: CurrentWorker::new(worker.clone(), expected_actor.clone()),
                    phase: WorkerPhase::Starting {
                        attempt: original_attempt.clone(),
                        stopped: Some(ChildStopped::new(creation, Ok(Exit::Normal), stopped_at)),
                    },
                }),
            };
            let pool: FifoPool<
                u64,
                StartupWorker,
                ImmediateStartup,
                Never,
                Infallible,
                u8,
                u16,
                MixedReplies,
                FailOnInterruption,
            > = FifoPool {
                state: PoolState::Operating(FifoOperating {
                    members: vec![member],
                    backlog: FairQueue::new(BacklogCapacity::new(2)),
                    cursor: 0,
                }),
                startup: StartupLimit::new(1).expect("one actual startup slot"),
                recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole).into(),
                restarts: RestartBudget::empty(),
                backlog: BacklogCapacity::new(2),
                interruption: PhantomData,
                clock: DwellClock::new(None),
                actor_drain: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::terminate(),
                lifecycle: None,
                creations: CreationSequence::new(),
                jobs: AcceptedJobSequence::new(),
                assignments: AssignmentSequence::new(),
                shutdowns: ShutdownSequence::new(),
                next_restart_timer: 1,
            };
            let mut pool = Active { behavior: pool };
            let mut returned = input;
            for _ in 0..2 {
                let actions = pool
                    .transition(FifoEvent::WorkerStartupReported(returned))
                    .unwrap_or_else(|error| {
                        panic!("the startup fold returns its real Actions: {error}")
                    });
                let Actions {
                    sends,
                    creates,
                    become_,
                } = actions;
                let FifoRequests {
                    worker_observations,
                    worker_initializations,
                    worker_startups,
                    customer_outcomes,
                    cancel_replies,
                    worker_assignments,
                    worker_preparations,
                    restart_schedules,
                    worker_shutdowns,
                    lifecycle: behavior::NoSends,
                    diagnostics,
                } = sends;
                assert!(worker_observations.is_empty());
                assert!(worker_initializations.is_empty());
                assert!(worker_startups.is_empty());
                assert!(customer_outcomes.as_slice().is_empty());
                assert!(cancel_replies.as_slice().is_empty());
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
                                FifoDiagnosticCause::Unexpected(FifoEvent::WorkerStartupReported(input)),
                        },
                } = diagnostics.remove(0)
                else {
                    panic!(
                        "a foreign attempt returns the complete original startup through the existing Unexpected policy"
                    )
                };
                assert_eq!(input.worker(), worker);
                assert!(input.attempt() == &foreign_attempt);
                returned = input;
                let PoolState::Operating(operating) = &pool.definition().state else {
                    panic!("foreign startup must not retire the original pool")
                };
                assert_eq!(operating.members.len(), 1);
                assert!(operating.backlog.len() == 0);
                assert_eq!(operating.cursor, 0);
                let member = &operating.members[0];
                let role = member.role.clone().into_role();
                assert!(Arc::ptr_eq(&role, &expected_role));
                assert_eq!(*role, 23);
                assert_eq!(member.recoveries, RecoveryCount::default());
                let MemberState::Worker(Worker {
                    current,
                    phase: WorkerPhase::Starting { attempt, stopped },
                }) = &member.state
                else {
                    panic!("foreign report preserves the exact original worker phase")
                };
                assert_current_worker(current, &worker, &expected_actor);
                assert!(attempt == &original_attempt);
                let Some(stopped) = stopped else {
                    panic!("the original stopped child remains owned")
                };
                assert_eq!(stopped.child, creation);
                assert!(matches!(&stopped.outcome, Ok(Exit::Normal)));
                assert_eq!(stopped.at, stopped_at);
            }
            let (returned_worker, returned_attempt, outcome) = returned.into_parts();
            assert_eq!(returned_worker, worker);
            assert!(returned_attempt == foreign_attempt);
            match (report, outcome) {
                (WorkerStartupOutcome::Started, WorkerStartupOutcome::Started)
                | (WorkerStartupOutcome::Ready { .. }, WorkerStartupOutcome::Ready { .. }) => {}
                _ => panic!("the original complete startup outcome is preserved"),
            }
        }
        drop(original);
    }

    #[tokio::test]
    async fn fifo_original_startup_started_then_ready_preserves_all_lanes() {
        let mut creations = CreationSequence::new();
        let creation = creations.issue().expect("one original worker creation");
        let worker = WorkerAttempt::issued(creation);
        let actor = EstablishedActor::<StopOnShutdown<StartupWorker>>::issued(StartupEndpoint(19));
        let expected_actor = actor.clone();
        let original = initialized_startup(worker.clone(), actor.recipient());
        let original_attempt = original.attempt();
        let started = original.started();
        let role = RoleName::new(23_u64);
        let expected_role = role.clone().into_role();
        let member = Member {
            role,
            recoveries: RecoveryCount::default(),
            state: MemberState::Worker(Worker {
                current: CurrentWorker::new(worker.clone(), expected_actor.clone()),
                phase: WorkerPhase::StartupRequested {
                    attempt: original_attempt.clone(),
                    stopped: None,
                },
            }),
        };
        let pool: FifoPool<
            u64,
            StartupWorker,
            ImmediateStartup,
            Never,
            Infallible,
            u8,
            u16,
            MixedReplies,
            RetryOnInterruption,
        > = FifoPool {
            state: PoolState::Operating(FifoOperating {
                members: vec![member],
                backlog: FairQueue::new(BacklogCapacity::new(2)),
                cursor: 0,
            }),
            startup: StartupLimit::new(1).expect("one actual startup slot"),
            recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole).into(),
            restarts: RestartBudget::empty(),
            backlog: BacklogCapacity::new(2),
            interruption: PhantomData,
            clock: DwellClock::new(None),
            actor_drain: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
            lifecycle: None,
            creations: CreationSequence::new(),
            jobs: AcceptedJobSequence::new(),
            assignments: AssignmentSequence::new(),
            shutdowns: ShutdownSequence::new(),
            next_restart_timer: 1,
        };
        let mut pool = Active { behavior: pool };

        let inputs = [
            (
                started,
                WorkerStartupOutcome::<StartupWorker, ImmediateStartup>::Started,
            ),
            (
                original.start(Instant::now).await,
                WorkerStartupOutcome::<StartupWorker, ImmediateStartup>::Ready {
                    readiness: (),
                    at: Instant::now(),
                },
            ),
        ];
        for (input, report) in inputs {
            let actions = pool
                .transition(FifoEvent::WorkerStartupReported(input))
                .unwrap_or_else(|error| {
                    panic!("the original startup returns complete Actions: {error}")
                });
            let Actions {
                sends,
                creates,
                become_,
            } = actions;
            let FifoRequests {
                worker_observations,
                worker_initializations,
                worker_startups,
                customer_outcomes,
                cancel_replies,
                worker_assignments,
                worker_preparations,
                restart_schedules,
                worker_shutdowns,
                lifecycle: behavior::NoSends,
                diagnostics,
            } = sends;
            assert!(worker_observations.is_empty());
            assert!(worker_initializations.is_empty());
            assert!(worker_startups.is_empty());
            assert!(customer_outcomes.as_slice().is_empty());
            assert!(cancel_replies.as_slice().is_empty());
            assert!(worker_assignments.is_empty());
            assert!(worker_preparations.is_empty());
            assert!(restart_schedules.is_empty());
            assert!(worker_shutdowns.is_empty());
            assert!(diagnostics.is_empty());
            assert!(creates.is_empty());
            assert!(matches!(become_, Step::Continue));
            let PoolState::Operating(operating) = &pool.definition().state else {
                panic!("original startup leaves the pool operating")
            };
            assert_eq!(operating.members.len(), 1);
            assert!(operating.backlog.len() == 0);
            assert_eq!(operating.cursor, 0);
            let member = &operating.members[0];
            let actual_role = member.role.clone().into_role();
            assert!(Arc::ptr_eq(&actual_role, &expected_role));
            assert_eq!(*actual_role, 23);
            assert_eq!(member.recoveries, RecoveryCount::default());
            let MemberState::Worker(Worker { current, phase }) = &member.state else {
                panic!("the actual original worker stays owned")
            };
            assert_current_worker(current, &worker, &expected_actor);
            match (report, phase) {
                (
                    WorkerStartupOutcome::Started,
                    WorkerPhase::Starting {
                        attempt,
                        stopped: None,
                    },
                ) => {
                    assert!(attempt == &original_attempt);
                }
                (WorkerStartupOutcome::Ready { .. }, WorkerPhase::Idle) => {}
                _ => panic!("actual Started enters Starting and actual Ready enters Idle"),
            }
        }
    }
}

#[cfg(test)]
#[path = "creation_custody.rs"]
mod creation_custody;

#[cfg(test)]
mod rejection_custody {
    use super::{FifoDiagnostic, FifoDiagnosticCause};
    use crate::composition::replies::MixedReplies;
    use crate::templates::pool::worker::WorkerPreparationError;
    use crate::templates::pool::worker::startup_pool_correlation::StartupWorker;
    use crate::templates::roster::RoleName;
    use crate::worker::{ImmediateStartup, WorkerAttempt, WorkerSource};
    use crate::{ChildStopped, Exit};
    use behavior::CreationSequence;
    use std::sync::Arc;
    use std::time::Instant;

    struct WorkerWorkshop {
        retained: Box<Vec<u64>>,
    }

    impl WorkerSource<u64, StartupWorker, ImmediateStartup> for WorkerWorkshop {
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
        let diagnostic = FifoDiagnostic::<
            _,
            StartupWorker,
            ImmediateStartup,
            WorkerWorkshop,
            u8,
            u16,
            MixedReplies,
        >::new(FifoDiagnosticCause::WorkerPreparationFailed {
            role,
            previous,
            stopped,
            returned_source: Some(source),
            error: WorkerPreparationError::WorkerRejected(reason),
        });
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
        let diagnostic = FifoDiagnostic::<
            _,
            StartupWorker,
            ImmediateStartup,
            WorkerWorkshop,
            u8,
            u16,
            MixedReplies,
        >::new(FifoDiagnosticCause::WorkerPreparationFailed {
            role,
            previous,
            stopped,
            returned_source: Some(source),
            error: WorkerPreparationError::SourceRejected(reason),
        });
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
