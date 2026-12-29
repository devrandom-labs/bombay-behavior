//! Direct workers with one bounded admission-order backlog.

use crate::composition::replies::ReplyRoutes;
use crate::composition::{LifecycleRoute, publish};

use core::{convert::Infallible, marker::PhantomData, num::NonZeroUsize, ops::ControlFlow};
use std::collections::BTreeMap;
use std::mem;
use std::time::Instant;

use behavior::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorAddr, BehaviorBase, Births,
    ChildCreationSettled, ChildHead, ChildReport, CreateChild, CreationKind, CreationSequence,
    CreationSettlement, Creations, CreationsSettled, EndpointAddress, Here, InitializationTurn,
    InjectEvent, InterpreterRequests, ItemSettlement, MessageProtocol, Never, Protocol,
    SendEffects, SettledItem, SourceActions, User,
};
use thiserror::Error;

use crate::templates::drain::{ForcedRetirementCause, ShutdownDeadline};
use crate::{
    DeliveryRoute, DiagnosticAction, DiagnosticDisposition, DiagnosticRoute,
    EstablishedShutdownResolved, ObserveChild, ScheduleAfter, ShutdownEstablished,
    ShutdownRequested, StopOnShutdown,
};

use crate::lifecycle::ActorDrainPolicy;
use crate::templates::pool::worker::CreationBatchRejection;
use crate::templates::roster::RoleName;
use crate::worker::{
    InitializeWorker, PreparedWorker, StartWorker, StartupLimit, StartupPlan, WorkerSubmission,
};
use crate::worker::{PrepareWorkers, WorkerPreparation, WorkerSource};

mod config;
mod event;
mod job;
mod protocol;
mod requests;

pub use config::{Config, FifoBuilder, FifoConstructionRejected, new};
pub use event::FifoEvent;
pub use protocol::{
    AdmissionRejection, AssignedReturnReason, FifoCancelReply, FifoCommand, FifoDiagnostic,
    FifoOutcome, FifoOutcomeKind, QueuedReturnReason,
};
pub use requests::FifoRequests;

use crate::templates::pool::assignment::{
    AcceptedJobSequence, AdmissionOrdinal, AssignedJob, AssignmentReceiptOutcome,
    AssignmentRefusal, AssignmentRejectionOutcome, AssignmentSequence, AssignmentSettlement,
    AssignmentShutdown, CorrelationMatch, CustomerAssignment, CustomerJob, WorkerCompletionOutcome,
    WorkerExitOutcome,
};
use crate::templates::pool::fair_queue::QueueFull;
use crate::templates::pool::worker as direct_worker;
use crate::templates::pool::worker::{
    Member, MemberState, PreparedReplacement, RetiringWorker, RetiringWorkerInitialization,
    RetiringWorkerStartup, ShutdownJoin, StoppingWorker, Worker, WorkerCreationAdmission,
    WorkerCustody, WorkerDeparture, WorkerPhase, WorkerPreparationError,
    WorkerPreparationStartFault, WorkerRecoveryPreparation, WorkerReplacementError,
    WorkerReplacementRelease, WorkerStartupAdmission, creation_identity,
};
use crate::templates::pool::{
    Admission, AssignWorker, Assignment, AssignmentReceipt, BacklogCapacity, Completion,
    DwellClock, FairQueue, Interrupted, InterruptionPolicy, JobId, PoolFailureReaction,
    PoolLifecycle, PoolLifecycleChange, PoolRecoveryState, Queued, QueuedWork, RoleChange,
    ShutdownSequence, SubmissionId, WorkerRecoveryDecision,
};
use crate::templates::restart::{RecoveryRelease, RestartAdmission, RestartBudget, admit_restart};
use crate::templates::schedule::ScheduleKey;
use crate::templates::worker::{WorkerPreparationExpectation, WorkerStartupOutcome, stop_kind};
use job::QueuedJob;
use protocol::FifoDiagnosticCause;

type FifoActions<Role, W, P, Source, DiagnosticRoute, Job, WorkerResult, Replies, Lifecycle> = Actions<
    BehaviorAddr<W>,
    Never,
    FifoRequests<
        InterpreterRequests<ObserveChild<<W as Behavior>::Protocol, ChildHead>>,
        InterpreterRequests<InitializeWorker<W, P>>,
        InterpreterRequests<StartWorker<W, P>>,
        <CustomerRoute<BehaviorAddr<W>, Role, Job, WorkerResult, Replies> as DeliveryRoute>::Sends,
        <CancelRoute<BehaviorAddr<W>, Replies> as DeliveryRoute>::Sends,
        SourceActions<AssignWorker<<W as Behavior>::Protocol, Job>>,
        SourceActions<PrepareWorkers<Source, Role, W, P>>,
        SourceActions<ScheduleAfter>,
        InterpreterRequests<ShutdownEstablished<StopOnShutdown<W>, Here>>,
        <Lifecycle as LifecycleRoute<PoolLifecycle<Role>, BehaviorAddr<W>>>::Sends,
        InterpreterRequests<
            DiagnosticAction<
                DiagnosticRoute,
                FifoDiagnostic<Role, W, P, Source, Job, WorkerResult, Replies>,
            >,
        >,
    >,
    Births<StopOnShutdown<W>>,
>;

type CustomerRoute<A, Role, Job, WorkerResult, Replies> =
    <Replies as ReplyRoutes>::Route<MessageProtocol<A, FifoOutcome<Role, Job, WorkerResult>>>;

type CancelRoute<A, Replies> = <Replies as ReplyRoutes>::Route<MessageProtocol<A, FifoCancelReply>>;

struct FifoOperating<Role, W, P, Job, WorkerResult, Replies: ReplyRoutes, Policy>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    Policy: InterruptionPolicy<Job>,
{
    members: Vec<
        Member<
            Role,
            W,
            P,
            Policy::Retained,
            WorkerResult,
            CustomerRoute<BehaviorAddr<W>, Role, Job, WorkerResult, Replies>,
        >,
    >,
    backlog: FairQueue<
        QueuedJob<
            RoleName<Role>,
            Job,
            CustomerRoute<BehaviorAddr<W>, Role, Job, WorkerResult, Replies>,
        >,
    >,
    cursor: usize,
}

enum FifoDispatch<Role, W, Job, WorkerResult, Replies: ReplyRoutes>
where
    W: Behavior,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    BehaviorAddr<W>: EndpointAddress,
{
    Assigned(AssignWorker<W::Protocol, Job>),
    WorkerUnavailable(
        QueuedJob<
            RoleName<Role>,
            Job,
            CustomerRoute<BehaviorAddr<W>, Role, Job, WorkerResult, Replies>,
        >,
    ),
    CorrelationUnavailable(
        QueuedJob<
            RoleName<Role>,
            Job,
            CustomerRoute<BehaviorAddr<W>, Role, Job, WorkerResult, Replies>,
        >,
    ),
}

impl<Role, W, P, Job, WorkerResult, Replies: ReplyRoutes, Policy>
    FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>
where
    W: Behavior + BehaviorBase,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    Policy: InterruptionPolicy<Job>,
{
    fn available_position(&self) -> Option<usize> {
        if self.members.is_empty() {
            return None;
        }
        (0..self.members.len()).find_map(|offset| {
            let position = (self.cursor + offset) % self.members.len();
            match &self.members[position].state {
                MemberState::Worker(Worker {
                    phase: WorkerPhase::Idle,
                    ..
                }) => Some(position),
                MemberState::Creating(_)
                | MemberState::Worker(_)
                | MemberState::Recovering(_)
                | MemberState::Retired => None,
            }
        })
    }

    fn creation_positions(
        &self,
        identities: impl IntoIterator<Item = (behavior::CreationId, CreationKind)>,
    ) -> Option<Vec<usize>> {
        direct_worker::ordered_creation_positions(
            self.members.iter().map(Member::expected_creation),
            identities,
        )
    }

    fn recoverable_position<Source>(&self, recovery: &PoolRecoveryState<Source>) -> Option<usize> {
        self.members.iter().position(|member| match &member.state {
            MemberState::Retired => false,
            MemberState::Worker(Worker {
                phase: WorkerPhase::Stopping { .. },
                ..
            })
            | MemberState::Recovering(_) => match recovery {
                PoolRecoveryState::Permanent { .. } | PoolRecoveryState::Transient { .. } => true,
                PoolRecoveryState::Temporary { .. } => false,
            },
            MemberState::Creating(_) | MemberState::Worker(_) => true,
        })
    }

    fn dispatch(
        &mut self,
        assignments: &mut AssignmentSequence,
        queued: QueuedJob<
            RoleName<Role>,
            Job,
            CustomerRoute<BehaviorAddr<W>, Role, Job, WorkerResult, Replies>,
        >,
    ) -> FifoDispatch<Role, W, Job, WorkerResult, Replies> {
        let Some(position) = self.available_position() else {
            return FifoDispatch::WorkerUnavailable(queued);
        };
        let member = &mut self.members[position];
        let MemberState::Worker(Worker { current, phase }) = &mut member.state else {
            return FifoDispatch::WorkerUnavailable(queued);
        };
        let WorkerPhase::Idle = phase else {
            return FifoDispatch::WorkerUnavailable(queued);
        };
        let QueuedJob {
            customer,
            assigned_role,
        } = queued;
        let CustomerAssignment {
            customer,
            correlation,
            assignment,
        } = match assignments.assign_customer::<Policy, _, _>(&current.attempt, customer) {
            Ok(assigned) => assigned,
            Err(customer) => {
                return FifoDispatch::CorrelationUnavailable(QueuedJob {
                    customer,
                    assigned_role,
                });
            }
        };
        let action = AssignWorker::new(current.recipient(), &correlation, assignment);
        *phase = WorkerPhase::Busy(AssignedJob::new(customer, correlation));
        self.cursor = position + 1;
        FifoDispatch::Assigned(action)
    }

    fn assignment_receipt_position(&self, receipt: &AssignmentReceipt) -> Option<usize> {
        self.members.iter().position(|member| match &member.state {
            MemberState::Worker(Worker {
                phase: WorkerPhase::Busy(assignment),
                ..
            }) => matches!(assignment.compare_receipt(receipt), CorrelationMatch::Exact),
            MemberState::Creating(_)
            | MemberState::Worker(_)
            | MemberState::Recovering(_)
            | MemberState::Retired => false,
        })
    }

    fn completion_position(
        &self,
        completion: &ChildReport<Completion<WorkerResult>>,
    ) -> Option<usize> {
        self.members.iter().position(|member| match &member.state {
            MemberState::Worker(Worker {
                current,
                phase: WorkerPhase::Busy(assignment),
            }) if current.attempt.creation() == completion.child => matches!(
                assignment.compare_completion(completion),
                CorrelationMatch::Exact
            ),
            MemberState::Creating(_)
            | MemberState::Worker(_)
            | MemberState::Recovering(_)
            | MemberState::Retired => false,
        })
    }

    fn worker_position(&self, child: behavior::CreationId) -> Option<usize> {
        self.members.iter().position(|member| match &member.state {
            MemberState::Creating(worker) => worker.attempt.creation() == child,
            MemberState::Worker(Worker { current, phase: _ }) => {
                current.attempt.creation() == child
            }
            MemberState::Recovering(_) | MemberState::Retired => false,
        })
    }

    fn worker_shutdown_position(&self, request: crate::ShutdownId) -> Option<usize> {
        self.members.iter().position(|member| match &member.state {
            MemberState::Worker(Worker {
                phase: WorkerPhase::Stopping { join, .. },
                ..
            }) => join.request() == request,
            MemberState::Creating(_)
            | MemberState::Worker(_)
            | MemberState::Recovering(_)
            | MemberState::Retired => false,
        })
    }

    fn preparation_start_position<Source>(
        &self,
        input: &behavior::ActionItemResult<PrepareWorkers<Source, Role, W, P>>,
    ) -> Option<usize>
    where
        Role: Send + Sync,
        W: Send,
        P: StartupPlan,
        Source: WorkerSource<Role, W, P>,
    {
        self.members.iter().position(|member| match &member.state {
            MemberState::Recovering(direct_worker::RecoveringWorker::Preparing {
                preparation: expected,
                ..
            }) => expected.accepts_issued(input),
            MemberState::Creating(_)
            | MemberState::Worker(_)
            | MemberState::Recovering(_)
            | MemberState::Retired => false,
        })
    }

    fn preparation_return_position<Source>(
        &self,
        input: &WorkerPreparation<Source, Role, W, P>,
    ) -> Option<usize>
    where
        Role: Send + Sync,
        W: Send,
        P: StartupPlan,
        Source: WorkerSource<Role, W, P>,
    {
        self.members.iter().position(|member| match &member.state {
            MemberState::Recovering(direct_worker::RecoveringWorker::Preparing {
                preparation: expected,
                ..
            }) => expected.accepts_return(input),
            MemberState::Creating(_)
            | MemberState::Worker(_)
            | MemberState::Recovering(_)
            | MemberState::Retired => false,
        })
    }

    fn waiting_recovery_position(&self) -> Option<usize> {
        self.members.iter().position(|member| {
            matches!(
                &member.state,
                MemberState::Recovering(direct_worker::RecoveringWorker::WaitingForSource { .. })
            )
        })
    }

    fn restart_schedule_position(
        &self,
        input: &behavior::ActionItemResult<ScheduleAfter>,
    ) -> Option<usize> {
        self.members.iter().position(|member| match &member.state {
            MemberState::Recovering(recovering) => recovering.accepts_restart_schedule(input),
            MemberState::Creating(_) | MemberState::Worker(_) | MemberState::Retired => false,
        })
    }

    fn restart_timer_position(&self, elapsed: &crate::TimerElapsed) -> Option<usize> {
        self.members.iter().position(|member| match &member.state {
            MemberState::Recovering(recovering) => recovering.accepts_restart_timer(elapsed),
            MemberState::Creating(_) | MemberState::Worker(_) | MemberState::Retired => false,
        })
    }
}

impl<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies: ReplyRoutes, Policy, Lifecycle>
    FifoPool<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Policy, Lifecycle>
where
    Role: Send + Sync,
    W: Behavior + BehaviorBase + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    P: StartupPlan,
    Source: WorkerSource<Role, W, P>,
    Diagnostics:
        DiagnosticRoute<FifoDiagnostic<Role, W, P, Source, Job, WorkerResult, Replies>> + Clone,
    Lifecycle: LifecycleRoute<PoolLifecycle<Role>, BehaviorAddr<W>> + Clone,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    Job: Send,
    Policy: InterruptionPolicy<Job>,
    WorkerResult: Send,
{
    fn no_effects()
    -> FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle> {
        Actions::cont()
    }

    fn publish(
        &self,
        role: &RoleName<Role>,
        change: RoleChange,
        actions: &mut FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) {
        publish(
            self.lifecycle.as_ref(),
            || {
                PoolLifecycle::new(PoolLifecycleChange::Role {
                    role: role.clone(),
                    change,
                })
            },
            &mut actions.sends.lifecycle,
        );
    }

    fn accept_submission(
        &mut self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        submission: SubmissionId,
        payload: Job,
        customer: CustomerRoute<BehaviorAddr<W>, Role, Job, WorkerResult, Replies>,
        admission: Admission,
    ) -> (
        FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    )
    where
        CustomerRoute<BehaviorAddr<W>, Role, Job, WorkerResult, Replies>: Clone,
    {
        let mut actions = Self::no_effects();
        match operating.recoverable_position(&self.recovery) {
            Some(_) => {}
            None => {
                actions.sends.customer_outcomes = customer.deliver(FifoOutcome::rejected(
                    submission,
                    payload,
                    AdmissionRejection::NoRecoverableWorkers,
                ));
                return (operating, actions);
            }
        }

        if operating.available_position().is_none() && operating.backlog.room().is_none() {
            actions.sends.customer_outcomes = customer.deliver(FifoOutcome::rejected(
                submission,
                payload,
                AdmissionRejection::BacklogFull,
            ));
            return (operating, actions);
        }

        let Some((job, admitted)) = self.jobs.issue() else {
            actions.sends.customer_outcomes = customer.deliver(FifoOutcome::rejected(
                submission,
                payload,
                AdmissionRejection::JobCorrelationUnavailable,
            ));
            return (operating, actions);
        };
        let admission_customer = customer.clone();
        let queued = QueuedJob {
            customer: CustomerJob {
                id: job.clone(),
                admitted,
                flow: admission.flow,
                expires_at: self.clock.deadline(admission.submitted_at),
                payload,
                customer,
            },
            assigned_role: None,
        };

        if self.clock.has_reached(queued.expires_at()) {
            actions.sends.customer_outcomes =
                admission_customer.deliver(FifoOutcome::accepted(submission, job));
            Self::return_queued(queued, QueuedReturnReason::DwellExceeded, &mut actions);
            return (operating, actions);
        }

        match operating.dispatch(&mut self.assignments, queued) {
            FifoDispatch::Assigned(assignment) => {
                actions.sends.customer_outcomes =
                    admission_customer.deliver(FifoOutcome::accepted(submission, job));
                actions.sends.worker_assignments.send(assignment);
            }
            FifoDispatch::WorkerUnavailable(queued) => {
                actions.sends.customer_outcomes = match operating
                    .backlog
                    .push(admission.flow, queued)
                {
                    Ok(()) => admission_customer.deliver(FifoOutcome::accepted(submission, job)),
                    Err(QueueFull(QueuedJob { customer, .. })) => {
                        customer.customer.deliver(FifoOutcome::rejected(
                            submission,
                            customer.payload,
                            AdmissionRejection::BacklogFull,
                        ))
                    }
                };
            }
            FifoDispatch::CorrelationUnavailable(QueuedJob { customer, .. }) => {
                actions.sends.customer_outcomes = customer.customer.deliver(FifoOutcome::rejected(
                    submission,
                    customer.payload,
                    AdmissionRejection::AssignmentCorrelationUnavailable,
                ));
            }
        }
        (operating, actions)
    }

    fn accept_cancellation(
        &self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        job: JobId,
        reply_to: CancelRoute<BehaviorAddr<W>, Replies>,
    ) -> (
        FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        let mut actions = Self::no_effects();
        match self.jobs.compare(&job) {
            CorrelationMatch::Foreign => {
                actions.sends.cancel_replies = reply_to.deliver(FifoCancelReply::Unknown { job });
                return (operating, actions);
            }
            CorrelationMatch::Exact => {}
        }
        let ordinal = AdmissionOrdinal::from_job(&job);
        match operating
            .backlog
            .get(ordinal)
            .map(|queued| &queued.assigned_role)
        {
            Some(Some(_)) => {
                actions.sends.cancel_replies =
                    reply_to.deliver(FifoCancelReply::AlreadyAssigned { job });
                return (operating, actions);
            }
            Some(None) => {
                if let Some(Queued { item, .. }) = operating.backlog.remove(ordinal) {
                    Self::return_queued(item, QueuedReturnReason::Cancelled, &mut actions);
                }
                actions.sends.cancel_replies = reply_to.deliver(FifoCancelReply::Removed { job });
                return (operating, actions);
            }
            None => {}
        }
        let active_worker = operating.members.iter().find(|member| {
            matches!(
                &member.state,
                MemberState::Worker(Worker {
                    phase: WorkerPhase::Busy(assigned),
                    ..
                }) if assigned.customer.id == job
            )
        });
        let reply = match active_worker {
            Some(_) => FifoCancelReply::AlreadyAssigned { job },
            None => FifoCancelReply::Stale { job },
        };
        actions.sends.cancel_replies = reply_to.deliver(reply);
        (operating, actions)
    }

    /// Return one job that no worker holds to its customer.
    fn return_queued(
        queued: QueuedJob<
            RoleName<Role>,
            Job,
            CustomerRoute<BehaviorAddr<W>, Role, Job, WorkerResult, Replies>,
        >,
        reason: QueuedReturnReason,
        actions: &mut FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) {
        let CustomerJob {
            id,
            payload,
            customer,
            ..
        } = queued.customer;
        actions
            .sends
            .customer_outcomes
            .append(customer.deliver(FifoOutcome::returned_queued(id, payload, reason)));
    }

    /// Return every waiting job whose deadline the pool has seen pass.
    fn return_expired(
        &self,
        operating: &mut FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        actions: &mut FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) {
        if let Some(now) = self.clock.latest() {
            Self::return_due(operating, now, actions);
        }
    }

    /// Return every waiting job whose deadline is at or before `deadline`.
    fn return_due(
        operating: &mut FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        deadline: Instant,
        actions: &mut FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) {
        for queued in operating.backlog.expire(deadline) {
            Self::return_queued(queued, QueuedReturnReason::DwellExceeded, actions);
        }
    }

    fn fill_fifo(
        &mut self,
        operating: &mut FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        actions: &mut FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) {
        loop {
            match operating.available_position() {
                Some(_) => {}
                None => return,
            }
            self.return_expired(operating, actions);
            let Some(Queued { item, .. }) = operating.backlog.pop() else {
                return;
            };
            match operating.dispatch(&mut self.assignments, item) {
                FifoDispatch::Assigned(assignment) => {
                    actions.sends.worker_assignments.send(assignment);
                }
                FifoDispatch::WorkerUnavailable(queued) => {
                    operating.backlog.requeue_front(queued.in_flow());
                    return;
                }
                FifoDispatch::CorrelationUnavailable(queued) => {
                    let CustomerJob {
                        id,
                        payload,
                        customer,
                        ..
                    } = queued.customer;
                    let outcome = match queued.assigned_role {
                        None => FifoOutcome::returned_queued(
                            id,
                            payload,
                            QueuedReturnReason::AssignmentCorrelationUnavailable,
                        ),
                        Some(role) => FifoOutcome::returned_assigned(
                            id,
                            role,
                            payload,
                            AssignedReturnReason::RetryPreparationRejected,
                        ),
                    };
                    actions
                        .sends
                        .customer_outcomes
                        .append(customer.deliver(outcome));
                }
            }
        }
    }

    fn return_unrecoverable_jobs(
        &self,
        operating: &mut FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        actions: &mut FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) {
        if operating.recoverable_position(&self.recovery).is_some() {
            return;
        }
        for queued in operating.backlog.drain_in_admission_order() {
            Self::return_queued(queued, QueuedReturnReason::NoRecoverableWorkers, actions);
        }
    }

    fn request_preparation(
        role: RoleName<Role>,
        recoveries: crate::templates::restart::RecoveryCount,
        previous: crate::worker::WorkerAttempt,
        stopped: crate::ChildStopped<BehaviorAddr<W>>,
        source: Source,
        mut actions: FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) -> (
        Member<
            Role,
            W,
            P,
            Policy::Retained,
            WorkerResult,
            CustomerRoute<BehaviorAddr<W>, Role, Job, WorkerResult, Replies>,
        >,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        let (ticket, request) = PrepareWorkers::new(source, role.clone(), Vec::new());
        actions.sends.worker_preparations.send(request);
        (
            Member {
                role,
                recoveries,
                state: MemberState::Recovering(direct_worker::RecoveringWorker::Preparing {
                    previous,
                    stopped,
                    preparation: WorkerPreparationExpectation::issued(ticket),
                }),
            },
            actions,
        )
    }

    fn prepare_next_waiting(
        &mut self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        actions: FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) -> (
        FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        let Some(position) = operating.waiting_recovery_position() else {
            return (operating, actions);
        };
        let member = operating.members.remove(position);
        let Member {
            role,
            recoveries,
            state:
                MemberState::Recovering(direct_worker::RecoveringWorker::WaitingForSource {
                    previous,
                    stopped,
                }),
        } = member
        else {
            operating.members.insert(position, member);
            return (operating, actions);
        };
        let Some(source) = self.recovery.claim_waiting_source() else {
            operating.members.insert(
                position,
                Member {
                    role,
                    recoveries,
                    state: MemberState::Recovering(
                        direct_worker::RecoveringWorker::WaitingForSource { previous, stopped },
                    ),
                },
            );
            return (operating, actions);
        };
        let (member, actions) =
            Self::request_preparation(role, recoveries, previous, stopped, source, actions);
        operating.members.insert(position, member);
        (operating, actions)
    }

    fn reject_replacement(
        &mut self,
        operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        position: usize,
        role: RoleName<Role>,
        recoveries: crate::templates::restart::RecoveryCount,
        previous: crate::worker::WorkerAttempt,
        stopped: crate::ChildStopped<BehaviorAddr<W>>,
        submission: WorkerSubmission<W, P>,
        returned_source: Option<Source>,
        error: WorkerReplacementError,
        mut actions: FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        actions
            .sends
            .diagnostics
            .append(InterpreterRequests::one(self.diagnostics.action(
                FifoDiagnostic::new(FifoDiagnosticCause::WorkerReplacementFailed {
                    role: role.clone(),
                    previous,
                    stopped,
                    submission,
                    returned_source,
                    error,
                }),
            )));
        self.retire_role_after_error(operating, position, role, recoveries, actions)
    }

    fn reject_preparation(
        &mut self,
        operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        position: usize,
        role: RoleName<Role>,
        recoveries: crate::templates::restart::RecoveryCount,
        previous: crate::worker::WorkerAttempt,
        stopped: crate::ChildStopped<BehaviorAddr<W>>,
        source: Source,
        error: WorkerPreparationError<Source::WorkerRejection, Source::SourceRejection>,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        let (returned_source, error) = match self.recovery.restore_source(source) {
            Ok(()) => (None, error),
            Err(source) => (Some(source), WorkerPreparationError::SourceStateCorrupt),
        };
        let mut actions = Self::no_effects();
        actions
            .sends
            .diagnostics
            .append(InterpreterRequests::one(self.diagnostics.action(
                FifoDiagnostic::new(FifoDiagnosticCause::WorkerPreparationFailed {
                    role: role.clone(),
                    previous,
                    stopped,
                    returned_source,
                    error,
                }),
            )));
        self.retire_role_after_error(operating, position, role, recoveries, actions)
    }

    fn retire_role_after_error(
        &mut self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        position: usize,
        role: RoleName<Role>,
        recoveries: crate::templates::restart::RecoveryCount,
        mut actions: FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        self.publish(&role, RoleChange::Retired, &mut actions);
        operating.members.insert(
            position,
            Member {
                role,
                recoveries,
                state: MemberState::Retired,
            },
        );
        match self.recovery.failure() {
            PoolFailureReaction::RetireRole => {
                let (mut operating, mut actions) = self.prepare_next_waiting(operating, actions);
                self.fill_fifo(&mut operating, &mut actions);
                self.return_unrecoverable_jobs(&mut operating, &mut actions);
                (PoolState::Operating(operating), actions)
            }
            PoolFailureReaction::StopPool => self.begin_shutdown(operating, actions),
        }
    }

    fn return_source_after_failed_replacement(
        &mut self,
        operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        position: usize,
        role: RoleName<Role>,
        recoveries: crate::templates::restart::RecoveryCount,
        previous: crate::worker::WorkerAttempt,
        stopped: crate::ChildStopped<BehaviorAddr<W>>,
        source: Source,
        submission: WorkerSubmission<W, P>,
        error: WorkerReplacementError,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        let (returned_source, error) = match self.recovery.restore_source(source) {
            Ok(()) => (None, error),
            Err(source) => (Some(source), WorkerReplacementError::SourceStateCorrupt),
        };
        self.reject_replacement(
            operating,
            position,
            role,
            recoveries,
            previous,
            stopped,
            submission,
            returned_source,
            error,
            Actions::cont(),
        )
    }

    fn recover_worker(
        &mut self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        position: usize,
        role: RoleName<Role>,
        recoveries: crate::templates::restart::RecoveryCount,
        previous: crate::worker::WorkerAttempt,
        stopped: crate::ChildStopped<BehaviorAddr<W>>,
        mut actions: FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        let stop = stop_kind(&stopped.outcome);
        match self.recovery.decide(stop) {
            WorkerRecoveryDecision::PrepareWorker(source) => {
                let (member, next_actions) =
                    Self::request_preparation(role, recoveries, previous, stopped, source, actions);
                actions = next_actions;
                operating.members.insert(position, member);
                self.fill_fifo(&mut operating, &mut actions);
                (PoolState::Operating(operating), actions)
            }
            WorkerRecoveryDecision::WaitForSource => {
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Recovering(
                            direct_worker::RecoveringWorker::WaitingForSource { previous, stopped },
                        ),
                    },
                );
                self.fill_fifo(&mut operating, &mut actions);
                (PoolState::Operating(operating), actions)
            }
            WorkerRecoveryDecision::RetireRole => {
                self.publish(&role, RoleChange::Retired, &mut actions);
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Retired,
                    },
                );
                self.fill_fifo(&mut operating, &mut actions);
                self.return_unrecoverable_jobs(&mut operating, &mut actions);
                (PoolState::Operating(operating), actions)
            }
            WorkerRecoveryDecision::StopPool => {
                self.publish(&role, RoleChange::Retired, &mut actions);
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Retired,
                    },
                );
                self.begin_shutdown(operating, actions)
            }
        }
    }

    fn continue_after_pre_ready_stop(
        &mut self,
        operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        position: usize,
        role: RoleName<Role>,
        recoveries: crate::templates::restart::RecoveryCount,
        previous: crate::worker::WorkerAttempt,
        stopped: crate::ChildStopped<BehaviorAddr<W>>,
        actions: FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        let (state, mut actions) = self.recover_worker(
            operating, position, role, recoveries, previous, stopped, actions,
        );
        match state {
            PoolState::Operating(mut operating) => {
                self.authorize_waiting(&mut operating, &mut actions);
                (PoolState::Operating(operating), actions)
            }
            state => (state, actions),
        }
    }

    fn continue_after_returned_startup(
        &mut self,
        operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        position: usize,
        role: RoleName<Role>,
        recoveries: crate::templates::restart::RecoveryCount,
        previous: crate::worker::WorkerAttempt,
        stopped: crate::ChildStopped<BehaviorAddr<W>>,
        returned_worker: crate::worker::WorkerAttempt,
        returned_attempt: crate::templates::worker::WorkerStartupGrant<W, P>,
        outcome: WorkerStartupOutcome<W, P>,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        let mut actions = Self::no_effects();
        actions
            .sends
            .diagnostics
            .append(InterpreterRequests::one(self.diagnostics.action(
                FifoDiagnostic::new(FifoDiagnosticCause::WorkerStartupReturned {
                    role: role.clone(),
                    worker: returned_worker,
                    startup: returned_attempt,
                    outcome,
                }),
            )));
        self.continue_after_pre_ready_stop(
            operating, position, role, recoveries, previous, stopped, actions,
        )
    }

    fn accept_worker_preparation_start(
        &mut self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        input: behavior::ActionItemResult<PrepareWorkers<Source, Role, W, P>>,
    ) -> Result<
        (
            PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
            FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
        ),
        (
            FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
            behavior::ActionItemResult<PrepareWorkers<Source, Role, W, P>>,
        ),
    >
    where
        Role: Eq,
    {
        let Some(position) = operating.preparation_start_position(&input) else {
            return Err((operating, input));
        };
        let member = operating.members.remove(position);
        match member.accept_preparation_start(input) {
            Ok(ControlFlow::Continue(member)) => {
                operating.members.insert(position, member);
                Ok((PoolState::Operating(operating), Actions::cont()))
            }
            Ok(ControlFlow::Break(failed)) => {
                let error = match failed.fault {
                    WorkerPreparationStartFault::InterpreterCorrupt(fault) => {
                        WorkerPreparationError::InterpreterCorrupt(fault)
                    }
                    WorkerPreparationStartFault::InterpretationSkipped => {
                        WorkerPreparationError::InterpretationSkipped
                    }
                };
                Ok(self.reject_preparation(
                    operating,
                    position,
                    failed.role,
                    failed.recoveries,
                    failed.previous,
                    failed.stopped,
                    failed.source,
                    error,
                ))
            }
            Err((member, input)) => {
                operating.members.insert(position, member);
                Err((operating, input))
            }
        }
    }

    fn accept_worker_preparation_return(
        &mut self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        input: WorkerPreparation<Source, Role, W, P>,
    ) -> Result<
        (
            PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
            FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
        ),
        (
            FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
            WorkerPreparation<Source, Role, W, P>,
        ),
    >
    where
        Role: Eq,
    {
        let (limit, release) = match &self.recovery {
            PoolRecoveryState::Permanent { limit, release, .. }
            | PoolRecoveryState::Transient { limit, release, .. } => (*limit, *release),
            PoolRecoveryState::Temporary { .. } => return Err((operating, input)),
        };
        let Some(position) = operating.preparation_return_position(&input) else {
            return Err((operating, input));
        };
        let member = operating.members.remove(position);
        let prepared = match member.accept_preparation_return(input) {
            Ok(WorkerRecoveryPreparation::Ready(prepared)) => prepared,
            Ok(WorkerRecoveryPreparation::Failed {
                role,
                recoveries,
                previous,
                stopped,
                source,
                error,
            }) => {
                return Ok(self.reject_preparation(
                    operating, position, role, recoveries, previous, stopped, source, error,
                ));
            }
            Err((member, input)) => {
                operating.members.insert(position, member);
                return Err((operating, input));
            }
        };
        let PreparedReplacement {
            role,
            mut recoveries,
            previous,
            stopped,
            source,
            submission,
        } = prepared;
        let budget = mem::replace(&mut self.restarts, RestartBudget::empty());
        match admit_restart(
            &mut recoveries,
            budget,
            limit,
            release,
            stopped.at,
            NonZeroUsize::MIN,
        ) {
            RestartAdmission::Proposed(proposal) => {
                let release = proposal.release();
                let release = match release {
                    RecoveryRelease::Immediate => match self.creations.issue() {
                        Some(creation) => Ok(WorkerReplacementRelease::Now(creation)),
                        None => Err(WorkerReplacementError::WorkerCreationsExhausted),
                    },
                    RecoveryRelease::Delayed(delay) => match self.issue_restart_timer() {
                        Some(timer) => Ok(WorkerReplacementRelease::After { timer, delay }),
                        None => Err(WorkerReplacementError::RestartTimersExhausted),
                    },
                };
                let release = match release {
                    Ok(release) => release,
                    Err(error) => {
                        self.restarts = proposal.decline();
                        return Ok(self.return_source_after_failed_replacement(
                            operating, position, role, recoveries, previous, stopped, source,
                            submission, error,
                        ));
                    }
                };
                if let Err(source) = self.recovery.restore_source(source) {
                    self.restarts = proposal.decline();
                    return Ok(self.reject_replacement(
                        operating,
                        position,
                        role,
                        recoveries,
                        previous,
                        stopped,
                        submission,
                        Some(source),
                        WorkerReplacementError::SourceStateCorrupt,
                        Actions::cont(),
                    ));
                }
                let recovery = proposal.ordinal();
                self.restarts = proposal.accept();
                let mut actions = Self::no_effects();
                self.publish(
                    &role,
                    RoleChange::RestartAdmitted { recovery },
                    &mut actions,
                );
                match release {
                    WorkerReplacementRelease::Now(creation) => {
                        let prepared = PreparedWorker { role, submission };
                        let (member, worker, observation) = Member::begin_replacement(
                            prepared,
                            recoveries,
                            previous.creation(),
                            creation,
                        );
                        operating.members.insert(position, member);
                        actions.creates.extend([worker]);
                        actions
                            .sends
                            .worker_observations
                            .append(InterpreterRequests::one(observation));
                    }
                    WorkerReplacementRelease::After { timer, delay } => {
                        operating.members.insert(
                            position,
                            Member {
                                role,
                                recoveries,
                                state: MemberState::Recovering(
                                    direct_worker::RecoveringWorker::Scheduling {
                                        previous,
                                        stopped,
                                        submission,
                                        timer,
                                    },
                                ),
                            },
                        );
                        actions.sends.restart_schedules.send(timer.after(delay));
                    }
                }
                let (operating, actions) = self.prepare_next_waiting(operating, actions);
                Ok((PoolState::Operating(operating), actions))
            }
            RestartAdmission::Denied { budget, reason } => {
                self.restarts = budget;
                Ok(self.return_source_after_failed_replacement(
                    operating,
                    position,
                    role,
                    recoveries,
                    previous,
                    stopped,
                    source,
                    submission,
                    WorkerReplacementError::RestartDenied(reason),
                ))
            }
        }
    }

    fn accept_restart_schedule(
        &mut self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        input: behavior::ActionItemResult<ScheduleAfter>,
    ) -> Result<
        (
            PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
            FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
        ),
        (
            FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
            behavior::ActionItemResult<ScheduleAfter>,
        ),
    > {
        let Some(position) = operating.restart_schedule_position(&input) else {
            return Err((operating, input));
        };
        let member = operating.members.remove(position);
        let Member {
            role,
            recoveries,
            state,
        } = member;
        let MemberState::Recovering(worker) = state else {
            operating.members.insert(
                position,
                Member {
                    role,
                    recoveries,
                    state,
                },
            );
            return Err((operating, input));
        };
        match worker.admit_restart_schedule(input) {
            Ok(ControlFlow::Continue(worker)) => {
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Recovering(worker),
                    },
                );
                Ok((PoolState::Operating(operating), Actions::cont()))
            }
            Ok(ControlFlow::Break((replacement, settlement))) => {
                let direct_worker::PendingWorkerReplacement {
                    previous,
                    stopped,
                    submission,
                } = replacement;
                Ok(self.reject_replacement(
                    operating,
                    position,
                    role,
                    recoveries,
                    previous,
                    stopped,
                    submission,
                    None,
                    WorkerReplacementError::RestartScheduleReturned(settlement),
                    Actions::cont(),
                ))
            }
            Err((worker, settlement)) => {
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Recovering(worker),
                    },
                );
                Err((operating, settlement))
            }
        }
    }

    fn accept_restart_timer(
        &mut self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        elapsed: crate::TimerElapsed,
    ) -> Result<
        (
            PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
            FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
        ),
        (
            FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
            crate::TimerElapsed,
        ),
    > {
        let Some(position) = operating.restart_timer_position(&elapsed) else {
            return Err((operating, elapsed));
        };
        let member = operating.members.remove(position);
        let Member {
            role,
            recoveries,
            state,
        } = member;
        let MemberState::Recovering(worker) = state else {
            operating.members.insert(
                position,
                Member {
                    role,
                    recoveries,
                    state,
                },
            );
            return Err((operating, elapsed));
        };
        let replacement = match worker.admit_restart_timer(elapsed) {
            Ok(replacement) => replacement,
            Err((worker, elapsed)) => {
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Recovering(worker),
                    },
                );
                return Err((operating, elapsed));
            }
        };
        let direct_worker::PendingWorkerReplacement {
            previous,
            stopped,
            submission,
        } = replacement;
        let Some(creation) = self.creations.issue() else {
            return Ok(self.reject_replacement(
                operating,
                position,
                role,
                recoveries,
                previous,
                stopped,
                submission,
                None,
                WorkerReplacementError::WorkerCreationsExhausted,
                Actions::cont(),
            ));
        };
        let prepared = PreparedWorker { role, submission };
        let (member, worker, observation) =
            Member::begin_replacement(prepared, recoveries, previous.creation(), creation);
        operating.members.insert(position, member);
        let mut actions = Self::no_effects();
        actions.creates.extend([worker]);
        actions
            .sends
            .worker_observations
            .append(InterpreterRequests::one(observation));
        Ok((PoolState::Operating(operating), actions))
    }

    fn accept_assignment_receipt(
        &mut self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        receipt: AssignmentReceipt,
    ) -> Result<
        (
            PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
            FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
        ),
        (
            FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
            AssignmentReceipt,
        ),
    > {
        let Some(position) = operating.assignment_receipt_position(&receipt) else {
            return Err((operating, receipt));
        };
        let Member {
            role,
            recoveries,
            state,
        } = operating.members.remove(position);
        let MemberState::Worker(Worker {
            current,
            phase: WorkerPhase::Busy(assignment),
        }) = state
        else {
            operating.members.insert(
                position,
                Member {
                    role,
                    recoveries,
                    state,
                },
            );
            return Err((operating, receipt));
        };
        let acceptance = match assignment.accept_receipt(receipt) {
            Ok(acceptance) => acceptance,
            Err((assignment, receipt)) => {
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker {
                            current,
                            phase: WorkerPhase::Busy(assignment),
                        }),
                    },
                );
                return Err((operating, receipt));
            }
        };
        match acceptance {
            AssignmentReceiptOutcome::AwaitingCompletion(assignment) => {
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker {
                            current,
                            phase: WorkerPhase::Busy(assignment),
                        }),
                    },
                );
                Ok((PoolState::Operating(operating), Actions::cont()))
            }
            AssignmentReceiptOutcome::JobCompleted {
                customer,
                result,
                stopped,
            } => Ok(self.complete_assignment(
                operating, position, role, recoveries, current, customer, result, stopped,
            )),
            AssignmentReceiptOutcome::JobInterrupted {
                customer,
                stopped,
                late_completion,
            } => Ok(self.interrupt_assignment(
                operating,
                position,
                role,
                recoveries,
                current,
                customer,
                stopped,
                late_completion,
            )),
        }
    }

    fn accept_completion(
        &mut self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        completion: ChildReport<Completion<WorkerResult>>,
    ) -> Result<
        (
            PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
            FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
        ),
        (
            FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
            ChildReport<Completion<WorkerResult>>,
        ),
    > {
        let Some(position) = operating.completion_position(&completion) else {
            return Err((operating, completion));
        };
        let Member {
            role,
            recoveries,
            state,
        } = operating.members.remove(position);
        let MemberState::Worker(Worker {
            current,
            phase: WorkerPhase::Busy(assignment),
        }) = state
        else {
            operating.members.insert(
                position,
                Member {
                    role,
                    recoveries,
                    state,
                },
            );
            return Err((operating, completion));
        };
        let admission = match assignment.accept_completion(completion) {
            Ok(admission) => admission,
            Err((assignment, completion)) => {
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker {
                            current,
                            phase: WorkerPhase::Busy(assignment),
                        }),
                    },
                );
                return Err((operating, completion));
            }
        };
        match admission {
            WorkerCompletionOutcome::AwaitingReceipt(assignment) => {
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker {
                            current,
                            phase: WorkerPhase::Busy(assignment),
                        }),
                    },
                );
                Ok((PoolState::Operating(operating), Actions::cont()))
            }
            WorkerCompletionOutcome::JobCompleted {
                customer,
                result,
                stopped,
            } => Ok(self.complete_assignment(
                operating, position, role, recoveries, current, customer, result, stopped,
            )),
        }
    }

    fn request_worker_shutdown(
        &self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        position: usize,
        role: RoleName<Role>,
        recoveries: crate::templates::restart::RecoveryCount,
        current: direct_worker::CurrentWorker<W>,
        worker: StoppingWorker,
        shutdown: crate::ShutdownId,
        mut actions: FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) -> (
        FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        actions
            .sends
            .worker_shutdowns
            .append(InterpreterRequests::one(current.shutdown_request(shutdown)));
        operating.members.insert(
            position,
            Member {
                role,
                recoveries,
                state: MemberState::Worker(Worker {
                    current,
                    phase: WorkerPhase::Stopping {
                        worker,
                        join: ShutdownJoin::AwaitingBoth(shutdown),
                    },
                }),
            },
        );
        (operating, actions)
    }

    /// Reserve one shutdown identity for a single worker.
    fn issue_shutdown(&mut self) -> Option<crate::ShutdownId> {
        self.shutdowns
            .reserve(1)
            .and_then(|reserved| reserved.into_iter().next())
    }

    /// Take back a job that no worker received.
    ///
    /// The job returns to its admission position. The worker that refused it
    /// stops, and its role recovers by the pool's policy.
    fn reject_assignment_delivery(
        &mut self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        item: AssignWorker<W::Protocol, Job>,
        refusal: AssignmentRefusal,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        let receipt = item.receipt();
        let Some(position) = operating.assignment_receipt_position(&receipt) else {
            return self.diagnose(
                PoolState::Operating(operating),
                FifoEvent::AssignmentSettled(refusal.settlement(item)),
            );
        };
        let (target, returned, receipt) = item.into_parts();
        let Member {
            role,
            recoveries,
            state,
        } = operating.members.remove(position);
        let MemberState::Worker(Worker {
            current,
            phase: WorkerPhase::Busy(assignment),
        }) = state
        else {
            operating.members.insert(
                position,
                Member {
                    role,
                    recoveries,
                    state,
                },
            );
            return self.diagnose(
                PoolState::Operating(operating),
                FifoEvent::AssignmentSettled(
                    refusal.settlement(AssignWorker::returned(target, returned, receipt)),
                ),
            );
        };
        let rejected = match assignment.accept_rejection(returned) {
            Ok(rejected) => rejected,
            Err((assignment, returned)) => {
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker {
                            current,
                            phase: WorkerPhase::Busy(assignment),
                        }),
                    },
                );
                return self.diagnose(
                    PoolState::Operating(operating),
                    FifoEvent::AssignmentSettled(
                        refusal.settlement(AssignWorker::returned(target, returned, receipt)),
                    ),
                );
            }
        };
        let mut actions = Self::no_effects();
        if let AssignmentRefusal::Corrupt(fault) = refusal {
            actions
                .sends
                .diagnostics
                .append(InterpreterRequests::one(self.diagnostics.action(
                    FifoDiagnostic::new(FifoDiagnosticCause::AssignmentCorrupt {
                        role: role.clone(),
                        fault,
                    }),
                )));
        }
        match rejected {
            AssignmentRejectionOutcome::JobReturned { customer, stopped } => {
                operating.backlog.requeue_front(
                    QueuedJob {
                        customer,
                        assigned_role: Some(role.clone()),
                    }
                    .in_flow(),
                );
                match stopped {
                    None => {
                        let (state, mut actions) = self.stop_refusing_worker(
                            operating, position, role, recoveries, current, actions,
                        );
                        match state {
                            PoolState::Operating(mut operating) => {
                                self.fill_fifo(&mut operating, &mut actions);
                                (PoolState::Operating(operating), actions)
                            }
                            state => (state, actions),
                        }
                    }
                    Some(stopped) => self.recover_worker(
                        operating,
                        position,
                        role,
                        recoveries,
                        current.attempt,
                        stopped,
                        actions,
                    ),
                }
            }
            AssignmentRejectionOutcome::ConflictingCompletion {
                customer,
                completion,
                stopped,
            } => {
                actions.sends.customer_outcomes =
                    customer.customer.deliver(FifoOutcome::returned_assigned(
                        customer.id,
                        role.clone(),
                        customer.payload,
                        AssignedReturnReason::ContradictoryAssignmentSettlement,
                    ));
                actions.sends.diagnostics.append(InterpreterRequests::one(
                    self.diagnostics
                        .action(FifoDiagnostic::new(FifoDiagnosticCause::Unexpected(
                            FifoEvent::WorkerCompleted(completion),
                        ))),
                ));
                let (state, actions) = match stopped {
                    None => self.stop_refusing_worker(
                        operating, position, role, recoveries, current, actions,
                    ),
                    Some(stopped) => self.recover_worker(
                        operating,
                        position,
                        role,
                        recoveries,
                        current.attempt,
                        stopped,
                        actions,
                    ),
                };
                match state {
                    PoolState::Operating(operating) => self.begin_shutdown(operating, actions),
                    state => (state, actions),
                }
            }
        }
    }

    /// Stop a worker that holds no job because it refused one. Without a
    /// shutdown identity for it the whole pool shuts down.
    fn stop_refusing_worker(
        &mut self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        position: usize,
        role: RoleName<Role>,
        recoveries: crate::templates::restart::RecoveryCount,
        current: direct_worker::CurrentWorker<W>,
        actions: FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        match self.issue_shutdown() {
            Some(shutdown) => {
                let (operating, actions) = self.request_worker_shutdown(
                    operating,
                    position,
                    role,
                    recoveries,
                    current,
                    StoppingWorker::Ready,
                    shutdown,
                    actions,
                );
                (PoolState::Operating(operating), actions)
            }
            None => {
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker {
                            current,
                            phase: WorkerPhase::Idle,
                        }),
                    },
                );
                self.begin_shutdown(operating, actions)
            }
        }
    }

    fn accept_worker_stop(
        &mut self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        stopped: crate::ChildStopped<BehaviorAddr<W>>,
    ) -> Result<
        (
            PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
            FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
        ),
        (
            FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
            crate::ChildStopped<BehaviorAddr<W>>,
        ),
    > {
        let Some(position) = operating.worker_position(stopped.child) else {
            return Err((operating, stopped));
        };
        if let Some(early) = operating.members[position].early_stop() {
            return match early {
                Some(_) => Err((operating, stopped)),
                None => {
                    *early = Some(stopped);
                    Ok((PoolState::Operating(operating), Actions::cont()))
                }
            };
        }
        let Member {
            role,
            recoveries,
            state,
        } = operating.members.remove(position);
        let (current, phase) = match state {
            MemberState::Worker(Worker { current, phase }) => (current, phase),
            state @ (MemberState::Creating(_)
            | MemberState::Recovering(_)
            | MemberState::Retired) => {
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state,
                    },
                );
                return Err((operating, stopped));
            }
        };
        match phase {
            WorkerPhase::WaitingForStartup { permit, startup } => {
                let mut actions = Self::no_effects();
                actions.sends.diagnostics.append(InterpreterRequests::one(
                    self.diagnostics.action(FifoDiagnostic::new(
                        FifoDiagnosticCause::UnusedStartup {
                            role: role.clone(),
                            permit: Some(permit),
                            startup,
                        },
                    )),
                ));
                Ok(self.continue_after_pre_ready_stop(
                    operating,
                    position,
                    role,
                    recoveries,
                    current.attempt,
                    stopped,
                    actions,
                ))
            }
            WorkerPhase::Idle => Ok(self.recover_worker(
                operating,
                position,
                role,
                recoveries,
                current.attempt,
                stopped,
                Actions::cont(),
            )),
            WorkerPhase::Busy(assignment) => {
                let admission = match assignment.accept_worker_exit(stopped) {
                    Ok(admission) => admission,
                    Err((assignment, stopped)) => {
                        operating.members.insert(
                            position,
                            Member {
                                role,
                                recoveries,
                                state: MemberState::Worker(Worker {
                                    current,
                                    phase: WorkerPhase::Busy(assignment),
                                }),
                            },
                        );
                        return Err((operating, stopped));
                    }
                };
                match admission {
                    WorkerExitOutcome::AwaitingReceipt(assignment) => {
                        operating.members.insert(
                            position,
                            Member {
                                role,
                                recoveries,
                                state: MemberState::Worker(Worker {
                                    current,
                                    phase: WorkerPhase::Busy(assignment),
                                }),
                            },
                        );
                        Ok((PoolState::Operating(operating), Actions::cont()))
                    }
                    WorkerExitOutcome::JobInterrupted {
                        customer,
                        stopped,
                        late_completion,
                    } => Ok(self.interrupt_assignment(
                        operating,
                        position,
                        role,
                        recoveries,
                        current,
                        customer,
                        stopped,
                        late_completion,
                    )),
                }
            }
            WorkerPhase::Stopping { worker, join } => match join.stopped(stopped, &current.attempt)
            {
                Ok(core::ops::ControlFlow::Continue(join)) => {
                    operating.members.insert(
                        position,
                        Member {
                            role,
                            recoveries,
                            state: MemberState::Worker(Worker {
                                current,
                                phase: WorkerPhase::Stopping { worker, join },
                            }),
                        },
                    );
                    Ok((PoolState::Operating(operating), Actions::cont()))
                }
                Ok(core::ops::ControlFlow::Break((shutdown, stopped))) => Ok(self
                    .finish_worker_shutdown(
                        operating, position, role, recoveries, current, shutdown, stopped,
                    )),
                Err((join, stopped)) => {
                    operating.members.insert(
                        position,
                        Member {
                            role,
                            recoveries,
                            state: MemberState::Worker(Worker {
                                current,
                                phase: WorkerPhase::Stopping { worker, join },
                            }),
                        },
                    );
                    Err((operating, stopped))
                }
            },
            phase @ (WorkerPhase::Initializing { .. }
            | WorkerPhase::StartupRequested { .. }
            | WorkerPhase::Starting { .. }) => {
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker { current, phase }),
                    },
                );
                Err((operating, stopped))
            }
        }
    }

    fn finish_worker_shutdown(
        &mut self,
        operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        position: usize,
        role: RoleName<Role>,
        recoveries: crate::templates::restart::RecoveryCount,
        current: direct_worker::CurrentWorker<W>,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
        stopped: crate::ChildStopped<BehaviorAddr<W>>,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        let mut actions = Self::no_effects();
        match shutdown {
            EstablishedShutdownResolved::Accepted { .. } => {}
            shutdown @ EstablishedShutdownResolved::Rejected { .. } => {
                actions.sends.diagnostics.append(InterpreterRequests::one(
                    self.diagnostics.action(FifoDiagnostic::new(
                        FifoDiagnosticCause::WorkerShutdownRejected {
                            role: role.clone(),
                            shutdown,
                        },
                    )),
                ));
            }
        }
        self.recover_worker(
            operating,
            position,
            role,
            recoveries,
            current.attempt,
            stopped,
            actions,
        )
    }

    fn accept_worker_shutdown(
        &mut self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
    ) -> Result<
        (
            PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
            FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
        ),
        (
            FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
            EstablishedShutdownResolved<W::Protocol>,
        ),
    > {
        let Some(position) = operating.worker_shutdown_position(shutdown.id()) else {
            return Err((operating, shutdown));
        };
        let Member {
            role,
            recoveries,
            state,
        } = operating.members.remove(position);
        let MemberState::Worker(Worker {
            current,
            phase: WorkerPhase::Stopping { worker, join },
        }) = state
        else {
            operating.members.insert(
                position,
                Member {
                    role,
                    recoveries,
                    state,
                },
            );
            return Err((operating, shutdown));
        };
        match join.settled(shutdown) {
            Ok(core::ops::ControlFlow::Continue(join)) => {
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker {
                            current,
                            phase: WorkerPhase::Stopping { worker, join },
                        }),
                    },
                );
                Ok((PoolState::Operating(operating), Actions::cont()))
            }
            Ok(core::ops::ControlFlow::Break((shutdown, stopped))) => Ok(self
                .finish_worker_shutdown(
                    operating, position, role, recoveries, current, shutdown, stopped,
                )),
            Err((join, shutdown)) => {
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker {
                            current,
                            phase: WorkerPhase::Stopping { worker, join },
                        }),
                    },
                );
                Err((operating, shutdown))
            }
        }
    }

    fn complete_assignment(
        &mut self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        position: usize,
        role: RoleName<Role>,
        recoveries: crate::templates::restart::RecoveryCount,
        current: direct_worker::CurrentWorker<W>,
        customer: CustomerJob<
            Policy::Retained,
            CustomerRoute<BehaviorAddr<W>, Role, Job, WorkerResult, Replies>,
        >,
        result: WorkerResult,
        stopped: Option<crate::ChildStopped<BehaviorAddr<W>>>,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        let mut actions = Self::no_effects();
        actions.sends.customer_outcomes =
            customer
                .customer
                .deliver(FifoOutcome::completed(customer.id, role.clone(), result));
        match stopped {
            None => {
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker {
                            current,
                            phase: WorkerPhase::Idle,
                        }),
                    },
                );
                self.fill_fifo(&mut operating, &mut actions);
                (PoolState::Operating(operating), actions)
            }
            Some(stopped) => self.recover_worker(
                operating,
                position,
                role,
                recoveries,
                current.attempt,
                stopped,
                actions,
            ),
        }
    }

    fn interrupt_assignment(
        &mut self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        position: usize,
        role: RoleName<Role>,
        recoveries: crate::templates::restart::RecoveryCount,
        current: direct_worker::CurrentWorker<W>,
        customer: CustomerJob<
            Policy::Retained,
            CustomerRoute<BehaviorAddr<W>, Role, Job, WorkerResult, Replies>,
        >,
        stopped: crate::ChildStopped<BehaviorAddr<W>>,
        late_completion: Option<ChildReport<Completion<WorkerResult>>>,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        let mut actions = Self::no_effects();
        if let Some(completion) = late_completion {
            let input = FifoEvent::WorkerCompleted(completion);
            actions
                .sends
                .diagnostics
                .append(InterpreterRequests::one(self.diagnostics.action(
                    FifoDiagnostic::new(FifoDiagnosticCause::Unexpected(input)),
                )));
        }
        let (customer, retained) = customer.exchange(());
        match Policy::interrupted(retained) {
            Interrupted::Failed => {
                actions.sends.customer_outcomes =
                    customer.customer.deliver(FifoOutcome::assigned_failed(
                        customer.id,
                        role.clone(),
                        AssignedReturnReason::WorkerStopped,
                    ));
            }
            Interrupted::Retry(payload) => {
                let customer = customer.retried(payload, self.clock.renewed_deadline());
                operating.backlog.requeue_front(
                    QueuedJob {
                        customer,
                        assigned_role: Some(role.clone()),
                    }
                    .in_flow(),
                );
            }
        }
        self.recover_worker(
            operating,
            position,
            role,
            recoveries,
            current.attempt,
            stopped,
            actions,
        )
    }

    fn authorize_waiting(
        &mut self,
        operating: &mut FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        actions: &mut FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) {
        let occupied = operating
            .members
            .iter()
            .filter_map(|member| match &member.state {
                MemberState::Worker(Worker {
                    phase: WorkerPhase::StartupRequested { .. } | WorkerPhase::Starting { .. },
                    ..
                }) => Some(()),
                MemberState::Creating(_)
                | MemberState::Worker(_)
                | MemberState::Recovering(_)
                | MemberState::Retired => None,
            })
            .count();
        let available = self.startup.maximum().saturating_sub(occupied);
        for _ in 0..available {
            let position = operating
                .members
                .iter()
                .enumerate()
                .find_map(|(position, member)| match &member.state {
                    MemberState::Worker(Worker {
                        phase: WorkerPhase::WaitingForStartup { .. },
                        ..
                    }) => Some(position),
                    MemberState::Creating(_)
                    | MemberState::Worker(_)
                    | MemberState::Recovering(_)
                    | MemberState::Retired => None,
                });
            let Some(position) = position else {
                return;
            };
            let member = operating.members.remove(position);
            match member.authorize_startup() {
                Ok((member, request)) => {
                    operating.members.insert(position, member);
                    actions
                        .sends
                        .worker_startups
                        .append(InterpreterRequests::one(request));
                }
                Err(member) => {
                    operating.members.insert(position, member);
                    return;
                }
            }
        }
    }

    fn accept_initialization(
        &mut self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        mut input: crate::worker::WorkerInitializationReport<W, P>,
    ) -> Result<
        (
            PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
            FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
        ),
        (
            FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
            crate::worker::WorkerInitializationReport<W, P>,
        ),
    > {
        if let Some(position) = operating
            .members
            .iter()
            .position(|member| member.worker_attempt() == Some(input.worker()))
        {
            let member = operating.members.remove(position);
            match member.admit_initialization(input) {
                Ok(member) => {
                    operating.members.insert(position, member);
                    let mut actions = Actions::cont();
                    self.authorize_waiting(&mut operating, &mut actions);
                    return Ok((PoolState::Operating(operating), actions));
                }
                Err((member, returned)) => {
                    operating.members.insert(position, member);
                    input = returned;
                }
            }
        }
        for position in 0..operating.members.len() {
            let Member {
                role,
                recoveries,
                state,
            } = operating.members.remove(position);
            let MemberState::Worker(Worker {
                current,
                phase:
                    WorkerPhase::Initializing {
                        initialization,
                        stopped,
                    },
            }) = state
            else {
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state,
                    },
                );
                continue;
            };
            if &initialization != input.initialization() {
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker {
                            current,
                            phase: WorkerPhase::Initializing {
                                initialization,
                                stopped,
                            },
                        }),
                    },
                );
                continue;
            }
            match (stopped, input) {
                (
                    None,
                    crate::worker::WorkerInitializationReport::Stopped {
                        startup, stopped, ..
                    },
                ) if stopped.child == current.attempt.creation() => {
                    let mut actions = Self::no_effects();
                    actions.sends.diagnostics.append(InterpreterRequests::one(
                        self.diagnostics.action(FifoDiagnostic::new(
                            FifoDiagnosticCause::UnusedStartup {
                                role: role.clone(),
                                permit: None,
                                startup,
                            },
                        )),
                    ));
                    return Ok(self.continue_after_pre_ready_stop(
                        operating,
                        position,
                        role,
                        recoveries,
                        current.attempt,
                        stopped,
                        actions,
                    ));
                }
                (Some(stopped), returned) => {
                    let mut actions = Self::no_effects();
                    actions.sends.diagnostics.append(InterpreterRequests::one(
                        self.diagnostics.action(FifoDiagnostic::new(
                            FifoDiagnosticCause::Unexpected(FifoEvent::WorkerInitialization(
                                returned,
                            )),
                        )),
                    ));
                    return Ok(self.continue_after_pre_ready_stop(
                        operating,
                        position,
                        role,
                        recoveries,
                        current.attempt,
                        stopped,
                        actions,
                    ));
                }
                (
                    None,
                    returned @ crate::worker::WorkerInitializationReport::EffectsRejected { .. },
                ) => {
                    let mut actions = Self::no_effects();
                    actions.sends.diagnostics.append(InterpreterRequests::one(
                        self.diagnostics.action(FifoDiagnostic::new(
                            FifoDiagnosticCause::Unexpected(FifoEvent::WorkerInitialization(
                                returned,
                            )),
                        )),
                    ));
                    let shutdown = self
                        .shutdowns
                        .reserve(1)
                        .and_then(|reserved| reserved.into_iter().next());
                    let Some(shutdown) = shutdown else {
                        operating.members.insert(
                            position,
                            Member {
                                role,
                                recoveries,
                                state: MemberState::Worker(Worker {
                                    current,
                                    phase: WorkerPhase::Initializing {
                                        initialization,
                                        stopped: None,
                                    },
                                }),
                            },
                        );
                        return Ok(self.begin_shutdown(operating, actions));
                    };
                    let (operating, actions) = self.request_worker_shutdown(
                        operating,
                        position,
                        role,
                        recoveries,
                        current,
                        StoppingWorker::Unready,
                        shutdown,
                        actions,
                    );
                    return Ok((PoolState::Operating(operating), actions));
                }
                (None, returned) => {
                    input = returned;
                    operating.members.insert(
                        position,
                        Member {
                            role,
                            recoveries,
                            state: MemberState::Worker(Worker {
                                current,
                                phase: WorkerPhase::Initializing {
                                    initialization,
                                    stopped: None,
                                },
                            }),
                        },
                    );
                }
            }
        }
        Err((operating, input))
    }

    fn accept_startup(
        &mut self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        mut input: crate::worker::WorkerStartup<W, P>,
    ) -> Result<
        (
            PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
            FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
        ),
        (
            FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
            crate::worker::WorkerStartup<W, P>,
        ),
    > {
        if let Some(position) = operating
            .members
            .iter()
            .position(|member| member.worker_attempt() == Some(&input.worker()))
        {
            let member = operating.members.remove(position);
            match member.admit_startup(input) {
                Ok(admission) => {
                    let mut actions = Actions::cont();
                    match admission {
                        WorkerStartupAdmission::Starting(member) => {
                            operating.members.insert(position, member);
                        }
                        WorkerStartupAdmission::Ready { member, recovery } => {
                            if let Some(recovery) = recovery {
                                self.publish(
                                    &member.role,
                                    RoleChange::Restarted { recovery },
                                    &mut actions,
                                );
                            }
                            operating.members.insert(position, member);
                            self.fill_fifo(&mut operating, &mut actions);
                        }
                    }
                    self.authorize_waiting(&mut operating, &mut actions);
                    return Ok((PoolState::Operating(operating), actions));
                }
                Err((member, returned)) => {
                    operating.members.insert(position, member);
                    input = returned;
                }
            }
        }
        for position in 0..operating.members.len() {
            let Member {
                role,
                recoveries,
                state,
            } = operating.members.remove(position);
            let MemberState::Worker(Worker { current, phase }) = state else {
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state,
                    },
                );
                continue;
            };
            if current.attempt != input.worker() {
                operating.members.insert(
                    position,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker { current, phase }),
                    },
                );
                continue;
            }
            match phase {
                WorkerPhase::StartupRequested {
                    attempt,
                    stopped: None,
                } if &attempt == input.attempt() => {
                    let (returned_worker, returned_attempt, outcome) = input.into_parts();
                    let mut actions = Self::no_effects();
                    actions.sends.diagnostics.append(InterpreterRequests::one(
                        self.diagnostics.action(FifoDiagnostic::new(
                            FifoDiagnosticCause::WorkerStartupReturned {
                                role: role.clone(),
                                worker: returned_worker,
                                startup: returned_attempt,
                                outcome,
                            },
                        )),
                    ));
                    let shutdown = self
                        .shutdowns
                        .reserve(1)
                        .and_then(|reserved| reserved.into_iter().next());
                    let Some(shutdown) = shutdown else {
                        operating.members.insert(
                            position,
                            Member {
                                role,
                                recoveries,
                                state: MemberState::Worker(Worker {
                                    current,
                                    phase: WorkerPhase::StartupRequested {
                                        attempt,
                                        stopped: None,
                                    },
                                }),
                            },
                        );
                        return Ok(self.begin_shutdown(operating, actions));
                    };
                    let (mut operating, mut actions) = self.request_worker_shutdown(
                        operating,
                        position,
                        role,
                        recoveries,
                        current,
                        StoppingWorker::Unready,
                        shutdown,
                        actions,
                    );
                    self.authorize_waiting(&mut operating, &mut actions);
                    return Ok((PoolState::Operating(operating), actions));
                }
                WorkerPhase::Starting {
                    attempt,
                    stopped: None,
                } if &attempt == input.attempt() => {
                    let (returned_worker, returned_attempt, outcome) = input.into_parts();
                    match outcome {
                        WorkerStartupOutcome::Started => {
                            let mut actions = Self::no_effects();
                            actions.sends.diagnostics.append(InterpreterRequests::one(
                                self.diagnostics.action(FifoDiagnostic::new(
                                    FifoDiagnosticCause::WorkerStartupReturned {
                                        role: role.clone(),
                                        worker: returned_worker,
                                        startup: returned_attempt,
                                        outcome: WorkerStartupOutcome::Started,
                                    },
                                )),
                            ));
                            operating.members.insert(
                                position,
                                Member {
                                    role,
                                    recoveries,
                                    state: MemberState::Worker(Worker {
                                        current,
                                        phase: WorkerPhase::Starting {
                                            attempt,
                                            stopped: None,
                                        },
                                    }),
                                },
                            );
                            return Ok((PoolState::Operating(operating), actions));
                        }
                        outcome @ (WorkerStartupOutcome::StartRejected { .. }
                        | WorkerStartupOutcome::Ready { .. }
                        | WorkerStartupOutcome::Rejected(_)) => {
                            let mut actions = Self::no_effects();
                            actions.sends.diagnostics.append(InterpreterRequests::one(
                                self.diagnostics.action(FifoDiagnostic::new(
                                    FifoDiagnosticCause::WorkerStartupReturned {
                                        role: role.clone(),
                                        worker: returned_worker,
                                        startup: returned_attempt,
                                        outcome,
                                    },
                                )),
                            ));
                            let shutdown = self
                                .shutdowns
                                .reserve(1)
                                .and_then(|reserved| reserved.into_iter().next());
                            let Some(shutdown) = shutdown else {
                                operating.members.insert(
                                    position,
                                    Member {
                                        role,
                                        recoveries,
                                        state: MemberState::Worker(Worker {
                                            current,
                                            phase: WorkerPhase::Starting {
                                                attempt,
                                                stopped: None,
                                            },
                                        }),
                                    },
                                );
                                return Ok(self.begin_shutdown(operating, actions));
                            };
                            let (mut operating, mut actions) = self.request_worker_shutdown(
                                operating,
                                position,
                                role,
                                recoveries,
                                current,
                                StoppingWorker::Unready,
                                shutdown,
                                actions,
                            );
                            self.authorize_waiting(&mut operating, &mut actions);
                            return Ok((PoolState::Operating(operating), actions));
                        }
                    }
                }
                WorkerPhase::StartupRequested {
                    attempt,
                    stopped: Some(stopped),
                } if &attempt == input.attempt() => {
                    let (returned_worker, returned_attempt, outcome) = input.into_parts();
                    match outcome {
                        outcome @ (WorkerStartupOutcome::Started
                        | WorkerStartupOutcome::StartRejected { .. }
                        | WorkerStartupOutcome::Ready { .. }
                        | WorkerStartupOutcome::Rejected(_)) => {
                            return Ok(self.continue_after_returned_startup(
                                operating,
                                position,
                                role,
                                recoveries,
                                current.attempt,
                                stopped,
                                returned_worker,
                                returned_attempt,
                                outcome,
                            ));
                        }
                    }
                }
                WorkerPhase::Starting {
                    attempt,
                    stopped: Some(stopped),
                } if &attempt == input.attempt() => {
                    let (returned_worker, returned_attempt, outcome) = input.into_parts();
                    match outcome {
                        WorkerStartupOutcome::Started => {
                            let mut actions = Self::no_effects();
                            actions.sends.diagnostics.append(InterpreterRequests::one(
                                self.diagnostics.action(FifoDiagnostic::new(
                                    FifoDiagnosticCause::WorkerStartupReturned {
                                        role: role.clone(),
                                        worker: returned_worker,
                                        startup: returned_attempt,
                                        outcome: WorkerStartupOutcome::Started,
                                    },
                                )),
                            ));
                            operating.members.insert(
                                position,
                                Member {
                                    role,
                                    recoveries,
                                    state: MemberState::Worker(Worker {
                                        current,
                                        phase: WorkerPhase::Starting {
                                            attempt,
                                            stopped: Some(stopped),
                                        },
                                    }),
                                },
                            );
                            return Ok((PoolState::Operating(operating), actions));
                        }
                        outcome @ (WorkerStartupOutcome::StartRejected { .. }
                        | WorkerStartupOutcome::Ready { .. }
                        | WorkerStartupOutcome::Rejected(_)) => {
                            return Ok(self.continue_after_returned_startup(
                                operating,
                                position,
                                role,
                                recoveries,
                                current.attempt,
                                stopped,
                                returned_worker,
                                returned_attempt,
                                outcome,
                            ));
                        }
                    }
                }
                phase => {
                    operating.members.insert(
                        position,
                        Member {
                            role,
                            recoveries,
                            state: MemberState::Worker(Worker { current, phase }),
                        },
                    );
                }
            }
        }
        Err((operating, input))
    }

    fn reject_creation_batch(
        &mut self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        creations: Creations<CreateChild<BehaviorAddr<W>, StopOnShutdown<W>>>,
        rejection: CreationBatchRejection,
    ) -> Result<
        (
            PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
            FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
        ),
        (
            FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
            CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
        ),
    > {
        let Some(positions) = operating.creation_positions(
            creations
                .iter()
                .map(|creation| (creation.id(), creation.kind())),
        ) else {
            return Err((operating, rejection.settlement(creations)));
        };
        let mut returned: BTreeMap<_, _> = positions.into_iter().zip(creations).collect();
        let mut actions = Self::no_effects();
        while let Some((position, creation)) = returned.pop_first() {
            let Member {
                role,
                recoveries,
                state,
            } = operating.members.remove(position);
            match state {
                MemberState::Creating(worker) => {
                    let (_, returned_worker, _) = creation.into_parts();
                    actions.sends.diagnostics.append(InterpreterRequests::one(
                        self.diagnostics.action(FifoDiagnostic::new(
                            FifoDiagnosticCause::WorkerCreationRejected {
                                role: role.clone(),
                                rejection: rejection.worker(returned_worker.into_inner()),
                                startup: worker.startup,
                                stopped: worker.stopped,
                            },
                        )),
                    ));
                    let (state, retired) = self
                        .retire_role_after_error(operating, position, role, recoveries, actions);
                    match state {
                        PoolState::Operating(resumed) => {
                            operating = resumed;
                            actions = retired;
                        }
                        state if returned.is_empty() => return Ok((state, retired)),
                        state => {
                            let remaining = rejection.settlement(returned.into_values().collect());
                            return Ok(self.settle_remaining_creations(state, remaining, retired));
                        }
                    }
                }
                state => {
                    operating.members.insert(
                        position,
                        Member {
                            role,
                            recoveries,
                            state,
                        },
                    );
                    let workers = rejection.settlement(Creations::one(creation));
                    actions.sends.diagnostics.append(InterpreterRequests::one(
                        self.diagnostics.action(FifoDiagnostic::new(
                            FifoDiagnosticCause::WorkersReturned(workers),
                        )),
                    ));
                }
            }
        }
        Ok((PoolState::Operating(operating), actions))
    }

    /// Settle the rest of a creation batch after one failed role stopped the pool.
    ///
    /// Only the failed role retires. The remaining workers follow the drain that
    /// its failure began, so none of them starts.
    fn settle_remaining_creations(
        &mut self,
        state: PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        remaining: CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
        mut actions: FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        match state {
            PoolState::Draining { members, deadline } => {
                let (state, settled) = self.accept_drain_creations(members, deadline, remaining);
                actions.sends.append(settled.sends);
                actions.creates.extend(settled.creates);
                actions.become_ = settled.become_;
                (state, actions)
            }
            state => {
                let (state, returned) =
                    self.diagnose(state, FifoEvent::WorkerCreationsSettled(remaining));
                actions.sends.append(returned.sends);
                (state, actions)
            }
        }
    }

    fn accept_creations(
        &mut self,
        mut operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        workers: CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    ) -> Result<
        (
            PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
            FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
        ),
        (
            FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
            CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
        ),
    > {
        let settlements = match workers.into_settlement() {
            CreationSettlement::Settled(settlements) => settlements,
            CreationSettlement::Rejected {
                creations,
                reason: _,
            } => {
                return self.reject_creation_batch(
                    operating,
                    creations,
                    CreationBatchRejection::NamespaceExhausted,
                );
            }
            CreationSettlement::Corrupt { creations, fault } => {
                return self.reject_creation_batch(
                    operating,
                    creations,
                    CreationBatchRejection::InterpreterCorrupt(fault),
                );
            }
        };
        let identities = settlements
            .iter()
            .map(creation_identity)
            .collect::<Option<Vec<_>>>();
        let Some(positions) =
            identities.and_then(|identities| operating.creation_positions(identities))
        else {
            return Err((
                operating,
                CreationsSettled::new(CreationSettlement::Settled(settlements)),
            ));
        };
        let mut returned: BTreeMap<_, _> = positions.into_iter().zip(settlements).collect();
        let mut actions = Self::no_effects();
        while let Some((position, settlement)) = returned.pop_first() {
            let member = operating.members.remove(position);
            match member.admit_creation(ChildCreationSettled::new(settlement)) {
                WorkerCreationAdmission::Initializing { member, request } => {
                    operating.members.insert(position, member);
                    actions
                        .sends
                        .worker_initializations
                        .append(InterpreterRequests::one(request));
                }
                WorkerCreationAdmission::Rejected {
                    member: Member { recoveries, .. },
                    role,
                    rejection,
                    startup,
                    stopped,
                } => {
                    actions.sends.diagnostics.append(InterpreterRequests::one(
                        self.diagnostics.action(FifoDiagnostic::new(
                            FifoDiagnosticCause::WorkerCreationRejected {
                                role: role.clone(),
                                rejection,
                                startup,
                                stopped,
                            },
                        )),
                    ));
                    let (state, retired) = self
                        .retire_role_after_error(operating, position, role, recoveries, actions);
                    match state {
                        PoolState::Operating(resumed) => {
                            operating = resumed;
                            actions = retired;
                        }
                        state if returned.is_empty() => return Ok((state, retired)),
                        state => {
                            let remaining = CreationsSettled::new(CreationSettlement::Settled(
                                returned.into_values().collect(),
                            ));
                            return Ok(self.settle_remaining_creations(state, remaining, retired));
                        }
                    }
                }
                WorkerCreationAdmission::Unrelated { member, creation } => {
                    operating.members.insert(position, member);
                    let workers = CreationsSettled::new(CreationSettlement::Settled(
                        Creations::one(creation.into_settlement()),
                    ));
                    actions.sends.diagnostics.append(InterpreterRequests::one(
                        self.diagnostics.action(FifoDiagnostic::new(
                            FifoDiagnosticCause::WorkersReturned(workers),
                        )),
                    ));
                }
            }
        }
        Ok((PoolState::Operating(operating), actions))
    }

    fn issue_restart_timer(&mut self) -> Option<ScheduleKey> {
        ScheduleKey::issue(&mut self.next_restart_timer)
    }

    fn begin_shutdown(
        &mut self,
        operating: FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>,
        mut actions: FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        let FifoOperating {
            members,
            mut backlog,
            cursor: _,
        } = operating;
        for queued in backlog.drain_in_admission_order() {
            Self::return_queued(queued, QueuedReturnReason::PoolShutdown, &mut actions);
        }

        let required = members.iter().filter_map(Member::shutdown_target).count();
        let reserved = self.shutdowns.reserve(required);
        let mut ids = match reserved {
            Some(ids) => Some(ids.into_iter()),
            None => None,
        };
        let mut draining = Vec::with_capacity(members.len());
        for member in members {
            let role = member.role_name();
            let id = match (&mut ids, member.shutdown_target()) {
                (Some(ids), Some(_)) => ids.next(),
                _ => None,
            };
            let direct_worker::MemberRetirement {
                member,
                request,
                custody,
            } = member.shutdown(id);
            if let Some(request) = request {
                actions
                    .sends
                    .worker_shutdowns
                    .append(InterpreterRequests::one(request));
            }
            match custody {
                direct_worker::RetirementReturns::NoTransfer => {}
                direct_worker::RetirementReturns::Assignment(AssignmentShutdown {
                    customer,
                    stopped: _,
                    completion,
                }) => {
                    let (customer, retained) = customer.exchange(());
                    let outcome = match Policy::interrupted(retained) {
                        Interrupted::Failed => FifoOutcome::assigned_failed(
                            customer.id,
                            role,
                            AssignedReturnReason::PoolShutdown,
                        ),
                        Interrupted::Retry(payload) => FifoOutcome::returned_assigned(
                            customer.id,
                            role,
                            payload,
                            AssignedReturnReason::PoolShutdown,
                        ),
                    };
                    actions
                        .sends
                        .customer_outcomes
                        .append(customer.customer.deliver(outcome));
                    if let Some(completion) = completion {
                        let input = FifoEvent::WorkerCompleted(completion);
                        actions.sends.diagnostics.append(InterpreterRequests::one(
                            self.diagnostics.action(FifoDiagnostic::new(
                                FifoDiagnosticCause::Unexpected(input),
                            )),
                        ));
                    }
                }
                direct_worker::RetirementReturns::Replacement(replacement) => {
                    self.retain_cancelled_replacement(
                        role,
                        replacement,
                        WorkerReplacementError::PoolShutdown,
                        &mut actions,
                    );
                }
            }
            draining.push(member);
        }

        match ids {
            None => {
                actions.become_ = behavior::Step::Stop(behavior::Stopped);
                (
                    PoolState::ForcedRetirement {
                        members: draining,
                        cause: ForcedRetirementCause::WorkerShutdownIdsExhausted,
                    },
                    actions,
                )
            }
            Some(_) => match draining.iter().find_map(RetiringWorker::waiting) {
                None => {
                    actions.become_ = behavior::Step::Stop(behavior::Stopped);
                    (PoolState::Stopped, actions)
                }
                Some(_) => {
                    let (deadline, schedule) = ShutdownDeadline::begin(self.actor_drain);
                    if let Some(schedule) = schedule {
                        actions.sends.restart_schedules.send(schedule);
                    }
                    (
                        PoolState::Draining {
                            members: draining,
                            deadline,
                        },
                        actions,
                    )
                }
            },
        }
    }

    fn retain_drained_worker(
        &self,
        worker: WorkerDeparture<Role, W, P>,
        actions: &mut FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) {
        let WorkerDeparture {
            role,
            startup,
            shutdown,
        } = worker;
        match startup {
            Some(direct_worker::WorkerStartupCustody::StartupPlan(startup)) => {
                actions.sends.diagnostics.append(InterpreterRequests::one(
                    self.diagnostics.action(FifoDiagnostic::new(
                        FifoDiagnosticCause::UnusedStartup {
                            role: role.clone(),
                            permit: None,
                            startup,
                        },
                    )),
                ));
            }
            Some(direct_worker::WorkerStartupCustody::StartupPermit { permit, startup }) => {
                actions.sends.diagnostics.append(InterpreterRequests::one(
                    self.diagnostics.action(FifoDiagnostic::new(
                        FifoDiagnosticCause::UnusedStartup {
                            role: role.clone(),
                            permit: Some(permit),
                            startup,
                        },
                    )),
                ));
            }
            Some(
                direct_worker::WorkerStartupCustody::Initializing(_)
                | direct_worker::WorkerStartupCustody::StartupRequested(_)
                | direct_worker::WorkerStartupCustody::Starting(_),
            )
            | None => {}
        }
        match shutdown {
            EstablishedShutdownResolved::Accepted { .. } => {}
            shutdown @ EstablishedShutdownResolved::Rejected { .. } => {
                actions.sends.diagnostics.append(InterpreterRequests::one(
                    self.diagnostics.action(FifoDiagnostic::new(
                        FifoDiagnosticCause::WorkerShutdownRejected { role, shutdown },
                    )),
                ));
            }
        }
    }

    fn retain_worker(
        &mut self,
        custody: WorkerCustody<Role, W, P>,
        workers: &mut Vec<RetiringWorker<Role, W, P>>,
        actions: &mut FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) -> Option<ForcedRetirementCause> {
        match custody {
            WorkerCustody::Running {
                role,
                worker,
                startup,
            } => {
                let reserved = self.shutdowns.reserve(1);
                let shutdown = reserved.and_then(|mut shutdowns| shutdowns.pop());
                let exhausted = match shutdown {
                    Some(_) => None,
                    None => Some(ForcedRetirementCause::WorkerShutdownIdsExhausted),
                };
                let (worker, request) = direct_worker::retire_worker(
                    role,
                    worker,
                    Some(direct_worker::WorkerStartupCustody::StartupPlan(startup)),
                    shutdown,
                );
                workers.push(worker);
                if let Some(request) = request {
                    actions
                        .sends
                        .worker_shutdowns
                        .append(InterpreterRequests::one(request));
                }
                exhausted
            }
            WorkerCustody::Rejected {
                role,
                rejection,
                startup,
                stopped,
            } => {
                actions.sends.diagnostics.append(InterpreterRequests::one(
                    self.diagnostics.action(FifoDiagnostic::new(
                        FifoDiagnosticCause::WorkerCreationRejected {
                            role,
                            rejection,
                            startup,
                            stopped,
                        },
                    )),
                ));
                None
            }
            WorkerCustody::Stopped {
                role,
                worker,
                startup,
                stopped,
            } => {
                actions.sends.diagnostics.append(InterpreterRequests::one(
                    self.diagnostics.action(FifoDiagnostic::new(
                        FifoDiagnosticCause::StoppedWorkerEstablished {
                            role,
                            worker,
                            startup,
                            stopped,
                        },
                    )),
                ));
                None
            }
        }
    }

    fn retain_cancelled_replacement(
        &self,
        role: RoleName<Role>,
        replacement: direct_worker::PendingWorkerReplacement<W, P>,
        error: WorkerReplacementError,
        actions: &mut FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) {
        let direct_worker::PendingWorkerReplacement {
            previous,
            stopped,
            submission,
        } = replacement;
        actions
            .sends
            .diagnostics
            .append(InterpreterRequests::one(self.diagnostics.action(
                FifoDiagnostic::new(FifoDiagnosticCause::WorkerReplacementFailed {
                    role,
                    previous,
                    stopped,
                    submission,
                    returned_source: None,
                    error,
                }),
            )));
    }

    fn reject_drain_creations(
        &mut self,
        mut members: Vec<RetiringWorker<Role, W, P>>,
        deadline: ShutdownDeadline,
        creations: Creations<CreateChild<BehaviorAddr<W>, StopOnShutdown<W>>>,
        rejection: CreationBatchRejection,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        let positions = direct_worker::ordered_creation_positions(
            members.iter().map(RetiringWorker::expected_creation),
            creations
                .iter()
                .map(|creation| (creation.id(), creation.kind())),
        );
        let Some(positions) = positions else {
            return self.diagnose(
                PoolState::Draining { members, deadline },
                FifoEvent::WorkerCreationsSettled(rejection.settlement(creations)),
            );
        };
        let mut returned: BTreeMap<_, _> = positions.into_iter().zip(creations).collect();
        let mut draining = Vec::with_capacity(members.len());
        let mut actions = Self::no_effects();
        let mut forced = None;
        for (position, member) in members.drain(..).enumerate() {
            let Some(creation) = returned.remove(&position) else {
                draining.push(member);
                continue;
            };
            let (id, returned_worker, kind) = creation.into_parts();
            let returned_worker = rejection.worker(returned_worker.into_inner());
            match member.accept_creation_rejection(id, kind, returned_worker) {
                Ok(custody) => {
                    let exhausted = self.retain_worker(custody, &mut draining, &mut actions);
                    forced = forced.or(exhausted);
                }
                Err((member, id, kind, rejection)) => {
                    draining.push(member);
                    actions.sends.diagnostics.append(InterpreterRequests::one(
                        self.diagnostics.action(FifoDiagnostic::new(
                            FifoDiagnosticCause::UnmatchedWorkerReturn {
                                id,
                                kind,
                                rejection,
                            },
                        )),
                    ));
                }
            }
        }
        match forced {
            Some(cause) => {
                actions.become_ = behavior::Step::Stop(behavior::Stopped);
                (
                    PoolState::ForcedRetirement {
                        members: draining,
                        cause,
                    },
                    actions,
                )
            }
            None => self.continue_draining(draining, deadline, actions),
        }
    }

    fn accept_drain_creations(
        &mut self,
        members: Vec<RetiringWorker<Role, W, P>>,
        deadline: ShutdownDeadline,
        workers: CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        let settlements = match workers.into_settlement() {
            CreationSettlement::Rejected {
                creations,
                reason: _,
            } => {
                return self.reject_drain_creations(
                    members,
                    deadline,
                    creations,
                    CreationBatchRejection::NamespaceExhausted,
                );
            }
            CreationSettlement::Corrupt { creations, fault } => {
                return self.reject_drain_creations(
                    members,
                    deadline,
                    creations,
                    CreationBatchRejection::InterpreterCorrupt(fault),
                );
            }
            CreationSettlement::Settled(settlements) => settlements,
        };
        let identities = settlements
            .iter()
            .map(creation_identity)
            .collect::<Option<Vec<_>>>();
        let positions = identities.and_then(|identities| {
            direct_worker::ordered_creation_positions(
                members.iter().map(RetiringWorker::expected_creation),
                identities,
            )
        });
        let Some(positions) = positions else {
            return self.diagnose(
                PoolState::Draining { members, deadline },
                FifoEvent::WorkerCreationsSettled(CreationsSettled::new(
                    CreationSettlement::Settled(settlements),
                )),
            );
        };
        let mut returned: BTreeMap<_, _> = positions.into_iter().zip(settlements).collect();
        let mut draining = Vec::with_capacity(members.len());
        let mut actions = Self::no_effects();
        let mut forced = None;
        for (position, member) in members.into_iter().enumerate() {
            let Some(settlement) = returned.remove(&position) else {
                draining.push(member);
                continue;
            };
            match member.accept_creation(ChildCreationSettled::new(settlement)) {
                Ok(custody) => {
                    let exhausted = self.retain_worker(custody, &mut draining, &mut actions);
                    forced = forced.or(exhausted);
                }
                Err((member, creation)) => {
                    actions.sends.diagnostics.append(InterpreterRequests::one(
                        self.diagnostics.action(FifoDiagnostic::new(
                            FifoDiagnosticCause::WorkersReturned(CreationsSettled::new(
                                CreationSettlement::Settled(Creations::one(
                                    creation.into_settlement(),
                                )),
                            )),
                        )),
                    ));
                    draining.push(member);
                }
            }
        }
        match forced {
            Some(cause) => {
                actions.become_ = behavior::Step::Stop(behavior::Stopped);
                (
                    PoolState::ForcedRetirement {
                        members: draining,
                        cause,
                    },
                    actions,
                )
            }
            None => self.continue_draining(draining, deadline, actions),
        }
    }

    fn accept_drain_initialization(
        &self,
        members: Vec<RetiringWorker<Role, W, P>>,
        deadline: ShutdownDeadline,
        input: crate::worker::WorkerInitializationReport<W, P>,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        match direct_worker::accept_worker_initialization(members, input) {
            RetiringWorkerInitialization::Returned { workers, report } => self.diagnose(
                PoolState::Draining {
                    members: workers,
                    deadline,
                },
                FifoEvent::WorkerInitialization(report),
            ),
            RetiringWorkerInitialization::WorkerStopped {
                workers,
                departure,
                role,
                startup,
            } => {
                let mut actions = Self::no_effects();
                actions.sends.diagnostics.append(InterpreterRequests::one(
                    self.diagnostics.action(FifoDiagnostic::new(
                        FifoDiagnosticCause::UnusedStartup {
                            role,
                            permit: None,
                            startup,
                        },
                    )),
                ));
                if let Some(departure) = departure {
                    self.retain_drained_worker(departure, &mut actions);
                }
                self.continue_draining(workers, deadline, actions)
            }
        }
    }

    fn accept_drain_startup(
        &self,
        members: Vec<RetiringWorker<Role, W, P>>,
        deadline: ShutdownDeadline,
        input: crate::worker::WorkerStartup<W, P>,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        match direct_worker::accept_worker_startup(members, input) {
            RetiringWorkerStartup::Started { workers } => {
                self.continue_draining(workers, deadline, Actions::cont())
            }
            RetiringWorkerStartup::Returned {
                workers,
                role,
                worker,
                startup,
                outcome,
            } => {
                let mut actions = Self::no_effects();
                actions.sends.diagnostics.append(InterpreterRequests::one(
                    self.diagnostics.action(FifoDiagnostic::new(
                        FifoDiagnosticCause::WorkerStartupReturned {
                            role,
                            worker,
                            startup,
                            outcome,
                        },
                    )),
                ));
                self.continue_draining(workers, deadline, actions)
            }
            RetiringWorkerStartup::Unrelated { workers, startup } => self.diagnose(
                PoolState::Draining {
                    members: workers,
                    deadline,
                },
                FifoEvent::WorkerStartupReported(startup),
            ),
        }
    }

    fn accept_drain_preparation_start(
        &mut self,
        members: Vec<RetiringWorker<Role, W, P>>,
        deadline: ShutdownDeadline,
        input: behavior::ActionItemResult<PrepareWorkers<Source, Role, W, P>>,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    )
    where
        Role: Eq,
    {
        let accepted = direct_worker::accept_retiring_worker_preparation_start(members, input);
        match accepted {
            Ok(ControlFlow::Continue(members)) => {
                self.continue_draining(members, deadline, Actions::cont())
            }
            Ok(ControlFlow::Break((members, failed))) => {
                let error = match failed.fault {
                    WorkerPreparationStartFault::InterpreterCorrupt(fault) => {
                        WorkerPreparationError::InterpreterCorrupt(fault)
                    }
                    WorkerPreparationStartFault::InterpretationSkipped => {
                        WorkerPreparationError::InterpretationSkipped
                    }
                };
                let (returned_source, error) = match self.recovery.restore_source(failed.source) {
                    Ok(()) => (None, error),
                    Err(source) => (Some(source), WorkerPreparationError::SourceStateCorrupt),
                };
                let mut actions = Self::no_effects();
                actions.sends.diagnostics.append(InterpreterRequests::one(
                    self.diagnostics.action(FifoDiagnostic::new(
                        FifoDiagnosticCause::WorkerPreparationFailed {
                            role: failed.role,
                            previous: failed.previous,
                            stopped: failed.stopped,
                            returned_source,
                            error,
                        },
                    )),
                ));
                self.continue_draining(members, deadline, actions)
            }
            Err((workers, input)) => self.diagnose(
                PoolState::Draining {
                    members: workers,
                    deadline,
                },
                FifoEvent::WorkerPreparationStarted(input),
            ),
        }
    }

    fn accept_drain_preparation_return(
        &mut self,
        members: Vec<RetiringWorker<Role, W, P>>,
        deadline: ShutdownDeadline,
        input: WorkerPreparation<Source, Role, W, P>,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    )
    where
        Role: Eq,
    {
        let (members, accepted) =
            match direct_worker::accept_retiring_worker_preparation_return(members, input) {
                Ok(accepted) => accepted,
                Err((workers, input)) => {
                    return self.diagnose(
                        PoolState::Draining {
                            members: workers,
                            deadline,
                        },
                        FifoEvent::WorkerPreparationReturned(input),
                    );
                }
            };
        let mut actions = Self::no_effects();
        let diagnostic = match accepted {
            WorkerRecoveryPreparation::Ready(direct_worker::PreparedReplacement {
                role,
                recoveries: _,
                previous,
                stopped,
                source,
                submission,
            }) => {
                let (returned_source, error) = match self.recovery.restore_source(source) {
                    Ok(()) => (None, WorkerReplacementError::PoolShutdown),
                    Err(source) => (Some(source), WorkerReplacementError::SourceStateCorrupt),
                };
                FifoDiagnosticCause::WorkerReplacementFailed {
                    role,
                    previous,
                    stopped,
                    submission,
                    returned_source,
                    error,
                }
            }
            WorkerRecoveryPreparation::Failed {
                role,
                recoveries: _,
                previous,
                stopped,
                source,
                error,
            } => {
                let (returned_source, error) = match self.recovery.restore_source(source) {
                    Ok(()) => (None, error),
                    Err(source) => (Some(source), WorkerPreparationError::SourceStateCorrupt),
                };
                FifoDiagnosticCause::WorkerPreparationFailed {
                    role,
                    previous,
                    stopped,
                    returned_source,
                    error,
                }
            }
        };
        actions.sends.diagnostics.append(InterpreterRequests::one(
            self.diagnostics.action(FifoDiagnostic::new(diagnostic)),
        ));
        self.continue_draining(members, deadline, actions)
    }

    fn continue_draining(
        &self,
        members: Vec<RetiringWorker<Role, W, P>>,
        deadline: ShutdownDeadline,
        mut actions: FifoActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Replies,
            Lifecycle,
        >,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        match deadline {
            ShutdownDeadline::NotScheduled(settlement) => {
                actions.become_ = behavior::Step::Stop(behavior::Stopped);
                (
                    PoolState::ForcedRetirement {
                        members,
                        cause: ForcedRetirementCause::DeadlineNotScheduled(settlement),
                    },
                    actions,
                )
            }
            ShutdownDeadline::Elapsed(elapsed) => {
                actions.become_ = behavior::Step::Stop(behavior::Stopped);
                (
                    PoolState::ForcedRetirement {
                        members,
                        cause: ForcedRetirementCause::DeadlineElapsed(elapsed),
                    },
                    actions,
                )
            }
            deadline @ (ShutdownDeadline::Unlimited
            | ShutdownDeadline::Scheduling(_)
            | ShutdownDeadline::Waiting(_)) => {
                match members.iter().find_map(RetiringWorker::waiting) {
                    Some(_) => (PoolState::Draining { members, deadline }, actions),
                    None => {
                        actions.become_ = behavior::Step::Stop(behavior::Stopped);
                        (PoolState::Stopped, actions)
                    }
                }
            }
        }
    }

    fn accept_drain_stop(
        &self,
        members: Vec<RetiringWorker<Role, W, P>>,
        deadline: ShutdownDeadline,
        stopped: crate::ChildStopped<BehaviorAddr<W>>,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        match direct_worker::accept_worker_exit(members, stopped) {
            Ok(ControlFlow::Continue(members)) => {
                self.continue_draining(members, deadline, Actions::cont())
            }
            Ok(ControlFlow::Break((members, worker))) => {
                let mut actions = Actions::cont();
                self.retain_drained_worker(worker, &mut actions);
                self.continue_draining(members, deadline, actions)
            }
            Err((members, stopped)) => self.diagnose(
                PoolState::Draining { members, deadline },
                FifoEvent::WorkerStopped(stopped),
            ),
        }
    }

    fn accept_drain_shutdown(
        &self,
        members: Vec<RetiringWorker<Role, W, P>>,
        deadline: ShutdownDeadline,
        settled: EstablishedShutdownResolved<W::Protocol>,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        match direct_worker::accept_worker_shutdown(members, settled) {
            Ok(ControlFlow::Continue(members)) => {
                self.continue_draining(members, deadline, Actions::cont())
            }
            Ok(ControlFlow::Break((members, worker))) => {
                let mut actions = Actions::cont();
                self.retain_drained_worker(worker, &mut actions);
                self.continue_draining(members, deadline, actions)
            }
            Err((members, settled)) => self.diagnose(
                PoolState::Draining { members, deadline },
                FifoEvent::WorkerShutdownSettled(settled),
            ),
        }
    }

    fn accept_drain_schedule(
        &self,
        mut members: Vec<RetiringWorker<Role, W, P>>,
        mut deadline: ShutdownDeadline,
        settled: behavior::ActionItemResult<ScheduleAfter>,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        let replacement = members.iter().position(|member| match &member.state {
            direct_worker::RetirementStatus::AwaitingRestartSchedule { timer, .. } => {
                timer.accepts_result(&settled)
            }
            direct_worker::RetirementStatus::AwaitingCreation(_)
            | direct_worker::RetirementStatus::Established { .. }
            | direct_worker::RetirementStatus::AwaitingPreparation { .. }
            | direct_worker::RetirementStatus::Drained => false,
        });
        if let Some(position) = replacement {
            let RetiringWorker { role, state } = members.remove(position);
            let direct_worker::RetirementStatus::AwaitingRestartSchedule {
                replacement,
                timer: _,
            } = state
            else {
                members.insert(position, RetiringWorker { role, state });
                return self.diagnose(
                    PoolState::Draining { members, deadline },
                    FifoEvent::RestartScheduleSettled(settled),
                );
            };
            members.insert(
                position,
                RetiringWorker {
                    role: role.clone(),
                    state: direct_worker::RetirementStatus::Drained,
                },
            );
            let mut actions = Actions::cont();
            self.retain_cancelled_replacement(
                role,
                replacement,
                WorkerReplacementError::RestartScheduleReturned(settled),
                &mut actions,
            );
            return self.continue_draining(members, deadline, actions);
        }
        match deadline.accept_schedule(settled) {
            Ok(()) => self.continue_draining(members, deadline, Actions::cont()),
            Err(settled) => self.diagnose(
                PoolState::Draining { members, deadline },
                FifoEvent::RestartScheduleSettled(settled),
            ),
        }
    }

    fn accept_drain_deadline(
        &self,
        members: Vec<RetiringWorker<Role, W, P>>,
        mut deadline: ShutdownDeadline,
        elapsed: crate::TimerElapsed,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        match deadline.accept_elapsed(elapsed) {
            Ok(()) => self.continue_draining(members, deadline, Actions::cont()),
            Err(elapsed) => self.diagnose(
                PoolState::Draining { members, deadline },
                FifoEvent::RestartElapsed(elapsed),
            ),
        }
    }

    fn diagnose(
        &self,
        state: PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        input: FifoEvent<
            Role,
            W,
            P,
            Job,
            WorkerResult,
            behavior::ActionItemResult<PrepareWorkers<Source, Role, W, P>>,
            WorkerPreparation<Source, Role, W, P>,
            Replies,
        >,
    ) -> (
        PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
        FifoActions<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Lifecycle>,
    ) {
        let mut actions = Self::no_effects();
        actions.sends.diagnostics = InterpreterRequests::one(
            self.diagnostics
                .action(FifoDiagnostic::new(FifoDiagnosticCause::Unexpected(input))),
        );
        (state, actions)
    }
}

impl<
    Role,
    W,
    P,
    Source,
    DiagnosticRoute,
    Job,
    WorkerResult,
    Replies: ReplyRoutes,
    Policy,
    Lifecycle,
> BehaviorBase
    for FifoPool<Role, W, P, Source, DiagnosticRoute, Job, WorkerResult, Replies, Policy, Lifecycle>
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: behavior::Protocol<Msg = Assignment<Job>>,
    P: StartupPlan,
    Source: WorkerSource<Role, W, P>,
    BehaviorAddr<W>: EndpointAddress,
    Job: Send,
    Policy: InterruptionPolicy<Job>,
{
    type Base = Self;

    fn base(&self) -> &Self::Base {
        self
    }
}

enum PoolState<Role, W, P, Job, WorkerResult, Replies: ReplyRoutes, Policy>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    Policy: InterruptionPolicy<Job>,
{
    Constructed(Vec<PreparedWorker<Role, W, P>>),
    Operating(FifoOperating<Role, W, P, Job, WorkerResult, Replies, Policy>),
    Draining {
        members: Vec<RetiringWorker<Role, W, P>>,
        deadline: ShutdownDeadline,
    },
    Stopped,
    ForcedRetirement {
        #[expect(
            dead_code,
            reason = "Bombay's retirement custodian receives every unresolved member"
        )]
        members: Vec<RetiringWorker<Role, W, P>>,
        #[expect(
            dead_code,
            reason = "Bombay's retirement custodian receives the exact forced-retirement cause"
        )]
        cause: ForcedRetirementCause,
    },
}

/// Controlled failure while starting or transitioning one FIFO pool.
#[derive(Debug, Error)]
pub enum FifoError {
    /// Initialization was invoked after the prepared roster had already advanced.
    #[error("FIFO pool initialization is no longer available")]
    InitializationUnavailable,
    /// The pool could not reserve an identifier for every initial worker.
    #[error("FIFO pool worker creation identifiers are exhausted")]
    WorkerCreationsExhausted,
}

impl<Role, W, P, Job, WorkerResult, Replies: ReplyRoutes, Policy>
    PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>
where
    W: Behavior + BehaviorBase,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    Policy: InterruptionPolicy<Job>,
{
    fn start(
        self,
        creations: &mut CreationSequence,
        backlog: BacklogCapacity,
    ) -> Result<
        (
            Self,
            Vec<ObserveChild<W::Protocol, behavior::ChildHead>>,
            Creations<CreateChild<BehaviorAddr<W>, StopOnShutdown<W>>>,
        ),
        (Self, FifoError),
    > {
        let prepared = match self {
            Self::Constructed(prepared) => prepared,
            state => return Err((state, FifoError::InitializationUnavailable)),
        };
        let mut ids = Vec::with_capacity(prepared.len());
        for _ in 0..prepared.len() {
            let Some(id) = creations.issue() else {
                return Err((
                    Self::Constructed(prepared),
                    FifoError::WorkerCreationsExhausted,
                ));
            };
            ids.push(id);
        }

        let mut observations = Vec::with_capacity(prepared.len());
        let mut workers = Creations::empty();
        let members = prepared
            .into_iter()
            .zip(ids)
            .map(|(prepared, creation)| {
                let (member, worker, observation) = Member::begin(prepared, creation);
                workers.extend([worker]);
                observations.push(observation);
                member
            })
            .collect();

        Ok((
            Self::Operating(FifoOperating {
                members,
                backlog: FairQueue::new(backlog),
                cursor: 0,
            }),
            observations,
            workers,
        ))
    }
}

/// A direct-worker FIFO pool with one bounded global backlog.
pub struct FifoPool<
    Role,
    W,
    P,
    Source,
    DiagnosticRoute,
    Job,
    WorkerResult,
    Replies: ReplyRoutes,
    Policy,
    Lifecycle = Infallible,
> where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    Policy: InterruptionPolicy<Job>,
{
    state: PoolState<Role, W, P, Job, WorkerResult, Replies, Policy>,
    startup: StartupLimit,
    recovery: PoolRecoveryState<Source>,
    restarts: crate::templates::restart::RestartBudget,
    backlog: BacklogCapacity,
    interruption: PhantomData<fn() -> Policy>,
    clock: DwellClock,
    actor_drain: ActorDrainPolicy,
    diagnostics: DiagnosticDisposition<DiagnosticRoute>,
    lifecycle: Option<Lifecycle>,
    creations: behavior::CreationSequence,
    jobs: AcceptedJobSequence,
    assignments: AssignmentSequence,
    shutdowns: ShutdownSequence,
    next_restart_timer: u64,
}

impl<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies: ReplyRoutes, Policy, Lifecycle>
    Behavior
    for FifoPool<Role, W, P, Source, Diagnostics, Job, WorkerResult, Replies, Policy, Lifecycle>
where
    Role: Eq + Send + Sync,
    W: Behavior + BehaviorBase + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    P: StartupPlan,
    Source: WorkerSource<Role, W, P>,
    Diagnostics:
        DiagnosticRoute<FifoDiagnostic<Role, W, P, Source, Job, WorkerResult, Replies>> + Clone,
    Lifecycle: LifecycleRoute<PoolLifecycle<Role>, BehaviorAddr<W>> + Clone,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as Address>::Nonce: Send,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    Job: Send,
    Policy: InterruptionPolicy<Job>,
    WorkerResult: Send,
    CustomerRoute<BehaviorAddr<W>, Role, Job, WorkerResult, Replies>: Clone,
    <CustomerRoute<BehaviorAddr<W>, Role, Job, WorkerResult, Replies> as DeliveryRoute>::Sends:
        behavior::SendsFor<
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
            >,
    Lifecycle::Sends: behavior::SendsFor<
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
        >,
    <CancelRoute<BehaviorAddr<W>, Replies> as DeliveryRoute>::Sends: behavior::SendsFor<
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
        >,
{
    type Protocol = MessageProtocol<
        BehaviorAddr<W>,
        FifoCommand<BehaviorAddr<W>, Role, Job, WorkerResult, Replies>,
    >;
    type Event = FifoEvent<
        Role,
        W,
        P,
        Job,
        WorkerResult,
        behavior::ActionItemResult<PrepareWorkers<Source, Role, W, P>>,
        WorkerPreparation<Source, Role, W, P>,
        Replies,
    >;
    type Sends = FifoRequests<
        InterpreterRequests<ObserveChild<W::Protocol, ChildHead>>,
        InterpreterRequests<InitializeWorker<W, P>>,
        InterpreterRequests<StartWorker<W, P>>,
        <CustomerRoute<BehaviorAddr<W>, Role, Job, WorkerResult, Replies> as DeliveryRoute>::Sends,
        <CancelRoute<BehaviorAddr<W>, Replies> as DeliveryRoute>::Sends,
        SourceActions<AssignWorker<W::Protocol, Job>>,
        SourceActions<PrepareWorkers<Source, Role, W, P>>,
        SourceActions<ScheduleAfter>,
        InterpreterRequests<ShutdownEstablished<StopOnShutdown<W>, Here>>,
        <Lifecycle as LifecycleRoute<PoolLifecycle<Role>, BehaviorAddr<W>>>::Sends,
        InterpreterRequests<
            DiagnosticAction<
                Diagnostics,
                FifoDiagnostic<Role, W, P, Source, Job, WorkerResult, Replies>,
            >,
        >,
    >;
    type Ph = Never;
    type Error = FifoError;
    type Birth = Births<StopOnShutdown<W>>;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        let state = mem::replace(&mut self.state, PoolState::Stopped);
        match state.start(&mut self.creations, self.backlog) {
            Ok((state, observations, workers)) => {
                self.state = state;
                let mut sends = FifoRequests::empty();
                sends.worker_observations = InterpreterRequests::new(observations);
                Ok(Actions::new(sends, workers, behavior::Step::Continue))
            }
            Err((state, error)) => {
                self.state = state;
                Err(error)
            }
        }
    }

    fn transition(&mut self, _: ActiveTurn, input: Self::Event) -> BehaviorActed<Self> {
        let stamped = input.stamped_at();
        if let Some(at) = stamped {
            self.clock.show(at);
        }
        let state = mem::replace(&mut self.state, PoolState::Stopped);
        let (state, mut actions) = match (state, input) {
            (
                PoolState::Operating(mut operating),
                FifoEvent::Command(User {
                    message:
                        FifoCommand::Submit {
                            submission,
                            payload,
                            customer,
                            admission,
                        },
                    ..
                }),
            ) => {
                // An expired job must not cost this submission its place. With
                // room for both, it leaves at the next dequeue or timer.
                let mut returned = Self::no_effects();
                if operating.backlog.room().is_none() {
                    self.return_expired(&mut operating, &mut returned);
                }
                let (operating, mut actions) =
                    self.accept_submission(operating, submission, payload, customer, admission);
                returned.sends.append(actions.sends);
                actions.sends = returned.sends;
                (PoolState::Operating(operating), actions)
            }
            (
                PoolState::Operating(operating),
                FifoEvent::Command(User {
                    message: FifoCommand::Cancel { job, reply_to },
                    ..
                }),
            ) => {
                let (operating, actions) = self.accept_cancellation(operating, job, reply_to);
                (PoolState::Operating(operating), actions)
            }
            (
                PoolState::Operating(operating),
                FifoEvent::Command(User {
                    message: FifoCommand::Shutdown,
                    ..
                })
                | FifoEvent::Shutdown(_),
            ) => self.begin_shutdown(operating, Actions::cont()),
            (PoolState::Operating(operating), FifoEvent::WorkerCreationsSettled(workers)) => {
                match self.accept_creations(operating, workers) {
                    Ok(result) => result,
                    Err((operating, workers)) => self.diagnose(
                        PoolState::Operating(operating),
                        FifoEvent::WorkerCreationsSettled(workers),
                    ),
                }
            }
            (PoolState::Operating(operating), FifoEvent::WorkerInitialization(input)) => {
                match self.accept_initialization(operating, input) {
                    Ok(result) => result,
                    Err((operating, input)) => self.diagnose(
                        PoolState::Operating(operating),
                        FifoEvent::WorkerInitialization(input),
                    ),
                }
            }
            (PoolState::Operating(operating), FifoEvent::WorkerStartupReported(input)) => {
                match self.accept_startup(operating, input) {
                    Ok(result) => result,
                    Err((operating, input)) => self.diagnose(
                        PoolState::Operating(operating),
                        FifoEvent::WorkerStartupReported(input),
                    ),
                }
            }
            (PoolState::Operating(operating), FifoEvent::WorkerPreparationStarted(input)) => {
                match self.accept_worker_preparation_start(operating, input) {
                    Ok(result) => result,
                    Err((operating, input)) => self.diagnose(
                        PoolState::Operating(operating),
                        FifoEvent::WorkerPreparationStarted(input),
                    ),
                }
            }
            (PoolState::Operating(operating), FifoEvent::WorkerPreparationReturned(input)) => {
                match self.accept_worker_preparation_return(operating, input) {
                    Ok(result) => result,
                    Err((operating, input)) => self.diagnose(
                        PoolState::Operating(operating),
                        FifoEvent::WorkerPreparationReturned(input),
                    ),
                }
            }
            (PoolState::Operating(mut operating), FifoEvent::RestartScheduleSettled(input)) => {
                match DwellClock::accept_schedule(input) {
                    Ok(()) => (PoolState::Operating(operating), Actions::cont()),
                    Err(input) => match self.clock.take_refused(&input) {
                        Some(deadline) => {
                            let mut returned = Self::no_effects();
                            Self::return_due(&mut operating, deadline, &mut returned);
                            let (state, mut actions) = self.diagnose(
                                PoolState::Operating(operating),
                                FifoEvent::RestartScheduleSettled(input),
                            );
                            actions.sends.append(returned.sends);
                            (state, actions)
                        }
                        None => match self.accept_restart_schedule(operating, input) {
                            Ok(result) => result,
                            Err((operating, input)) => self.diagnose(
                                PoolState::Operating(operating),
                                FifoEvent::RestartScheduleSettled(input),
                            ),
                        },
                    },
                }
            }
            (PoolState::Operating(mut operating), FifoEvent::RestartElapsed(elapsed)) => {
                match self.clock.accept_elapsed(elapsed) {
                    Ok(()) => {
                        let mut actions = Self::no_effects();
                        self.return_expired(&mut operating, &mut actions);
                        (PoolState::Operating(operating), actions)
                    }
                    Err(elapsed) => match self.accept_restart_timer(operating, elapsed) {
                        Ok(result) => result,
                        Err((operating, elapsed)) => self.diagnose(
                            PoolState::Operating(operating),
                            FifoEvent::RestartElapsed(elapsed),
                        ),
                    },
                }
            }
            (PoolState::Operating(operating), FifoEvent::AssignmentSettled(settled)) => {
                match AssignmentSettlement::from(settled) {
                    AssignmentSettlement::Delivered(receipt) => {
                        match self.accept_assignment_receipt(operating, receipt) {
                            Ok(result) => result,
                            Err((operating, receipt)) => self.diagnose(
                                PoolState::Operating(operating),
                                FifoEvent::AssignmentSettled(SettledItem::Attempted(
                                    ItemSettlement::Accepted(receipt),
                                )),
                            ),
                        }
                    }
                    AssignmentSettlement::Refused { item, refusal } => {
                        self.reject_assignment_delivery(operating, item, refusal)
                    }
                }
            }
            (PoolState::Operating(operating), FifoEvent::WorkerCompleted(completion)) => {
                match self.accept_completion(operating, completion) {
                    Ok(result) => result,
                    Err((operating, completion)) => self.diagnose(
                        PoolState::Operating(operating),
                        FifoEvent::WorkerCompleted(completion),
                    ),
                }
            }
            (PoolState::Operating(operating), FifoEvent::WorkerStopped(stopped)) => {
                match self.accept_worker_stop(operating, stopped) {
                    Ok(result) => result,
                    Err((operating, stopped)) => self.diagnose(
                        PoolState::Operating(operating),
                        FifoEvent::WorkerStopped(stopped),
                    ),
                }
            }
            (PoolState::Operating(operating), FifoEvent::WorkerShutdownSettled(shutdown)) => {
                match self.accept_worker_shutdown(operating, shutdown) {
                    Ok(result) => result,
                    Err((operating, shutdown)) => self.diagnose(
                        PoolState::Operating(operating),
                        FifoEvent::WorkerShutdownSettled(shutdown),
                    ),
                }
            }
            (
                PoolState::Draining { members, deadline },
                FifoEvent::Command(User {
                    message:
                        FifoCommand::Submit {
                            submission,
                            payload,
                            customer,
                            admission: _,
                        },
                    ..
                }),
            ) => {
                let mut actions = Self::no_effects();
                actions.sends.customer_outcomes = customer.deliver(FifoOutcome::rejected(
                    submission,
                    payload,
                    AdmissionRejection::ShuttingDown,
                ));
                (PoolState::Draining { members, deadline }, actions)
            }
            (
                PoolState::Draining { members, deadline },
                FifoEvent::Command(User {
                    message: FifoCommand::Cancel { job, reply_to },
                    ..
                }),
            ) => {
                let mut actions = Self::no_effects();
                actions.sends.cancel_replies =
                    reply_to.deliver(FifoCancelReply::ShuttingDown { job });
                (PoolState::Draining { members, deadline }, actions)
            }
            (
                state @ PoolState::Draining { .. },
                FifoEvent::Command(User {
                    message: FifoCommand::Shutdown,
                    ..
                })
                | FifoEvent::Shutdown(_),
            ) => (state, Actions::cont()),
            (
                PoolState::Draining { members, deadline },
                FifoEvent::WorkerCreationsSettled(workers),
            ) => self.accept_drain_creations(members, deadline, workers),
            (PoolState::Draining { members, deadline }, FifoEvent::WorkerStopped(stopped)) => {
                self.accept_drain_stop(members, deadline, stopped)
            }
            (
                PoolState::Draining { members, deadline },
                FifoEvent::WorkerInitialization(initialization),
            ) => self.accept_drain_initialization(members, deadline, initialization),
            (
                PoolState::Draining { members, deadline },
                FifoEvent::WorkerStartupReported(startup),
            ) => self.accept_drain_startup(members, deadline, startup),
            (
                PoolState::Draining { members, deadline },
                FifoEvent::WorkerShutdownSettled(settled),
            ) => self.accept_drain_shutdown(members, deadline, settled),
            (
                PoolState::Draining { members, deadline },
                FifoEvent::WorkerPreparationStarted(started),
            ) => self.accept_drain_preparation_start(members, deadline, started),
            (
                PoolState::Draining { members, deadline },
                FifoEvent::WorkerPreparationReturned(returned),
            ) => self.accept_drain_preparation_return(members, deadline, returned),
            (
                PoolState::Draining { members, deadline },
                FifoEvent::RestartScheduleSettled(settled),
            ) => match DwellClock::accept_schedule(settled) {
                Ok(()) => (PoolState::Draining { members, deadline }, Actions::cont()),
                Err(settled) => self.accept_drain_schedule(members, deadline, settled),
            },
            (PoolState::Draining { members, deadline }, FifoEvent::RestartElapsed(elapsed)) => {
                match self.clock.accept_elapsed(elapsed) {
                    Ok(()) => (PoolState::Draining { members, deadline }, Actions::cont()),
                    Err(elapsed) => self.accept_drain_deadline(members, deadline, elapsed),
                }
            }
            (state @ (PoolState::Stopped | PoolState::ForcedRetirement { .. }), input) => {
                let (state, mut actions) = self.diagnose(state, input);
                actions.become_ = behavior::Step::Stop(behavior::Stopped);
                (state, actions)
            }
            (state, input) => self.diagnose(state, input),
        };
        if let PoolState::Operating(operating) = &state
            && let Some(schedule) = self.clock.rearm(stamped, operating.backlog.next_deadline())
        {
            actions.sends.restart_schedules.send(schedule);
        }
        self.state = state;
        Ok(actions)
    }
}
