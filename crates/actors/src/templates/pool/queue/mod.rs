//! Direct workers with one bounded admission-order backlog.

use core::convert::Infallible;
use core::marker::PhantomData;
use std::mem;
use std::time::Instant;

use behavior::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorAddr, BehaviorBase, Births,
    ChildHead, ChildReport, CreateChild, CreationSequence, Creations, EndpointAddress,
    EstablishedRecipient, Here, InitializationTurn, InjectEvent, InterpreterRequests,
    ItemSettlement, MessageProtocol, Never, Protocol, SendEffects, SettledItem, SourceActions,
    User,
};
use thiserror::Error;

use crate::composition::{LifecycleRoute, publish};
use crate::templates::drain::{ForcedRetirementCause, ShutdownDeadline};
use crate::templates::roster::RoleName;
use crate::worker::{
    InitializeWorker, PrepareWorkers, PreparedWorker, WorkerPreparation, WorkerSource,
};
use crate::{
    CustomerSink, DiagnosticAction, DiagnosticDisposition, DiagnosticRoute, ObserveChild,
    ScheduleAfter, ShutdownEstablished, ShutdownRequested, StopOnShutdown,
};

mod config;
mod event;
mod protocol;
mod requests;

pub use config::{Config, FifoBuilder, FifoConstructionRejected, new};
pub use event::FifoEvent;
pub use protocol::{
    AdmissionRejection, AssignedReturnReason, FifoCommand, FifoDiagnostic, FifoOutcome,
    FifoOutcomeKind, QueuedReturnReason,
};
pub use requests::FifoRequests;

use crate::templates::pool::assignment::{
    AssignedJob, AssignmentReceiptOutcome, AssignmentRefusal, AssignmentRejectionOutcome,
    AssignmentSequence, AssignmentSettlement, AssignmentShutdown, CustomerAssignment, CustomerJob,
    WorkerCompletionOutcome,
};
use crate::templates::pool::fair_queue::QueueFull;
use crate::templates::pool::worker::{
    CurrentWorker, DrainLifecycle, Member, MemberState, PoolCore, PoolProgress, RetiringWorkers,
    SlotDiagnostic, SlotEffects, Worker, WorkerPhase, WorkerSlots, WorkerStopResolution,
};
use crate::templates::pool::{
    Admission, AssignWorker, Assignment, AssignmentReceipt, BacklogCapacity, Completion,
    DwellClock, FairQueue, PoolLifecycle, PoolLifecycleChange, Queued, QueuedWork, RoleChange,
    SubmissionId,
};
use protocol::FifoDiagnosticCause;

type FifoActions<Role, W, Source, DiagnosticRoute, Job, WorkerResult, Lifecycle, Customer> =
    Actions<
        BehaviorAddr<W>,
        Never,
        FifoRequests<
            InterpreterRequests<ObserveChild<<W as Behavior>::Protocol, ChildHead>>,
            InterpreterRequests<InitializeWorker<W>>,
            <Customer as CustomerSink<FifoOutcome<Role, Job, WorkerResult>>>::Sends,
            SourceActions<AssignWorker<<W as Behavior>::Protocol, Job>>,
            SourceActions<PrepareWorkers<Source, Role, W>>,
            SourceActions<ScheduleAfter>,
            InterpreterRequests<ShutdownEstablished<StopOnShutdown<W>, Here>>,
            <Lifecycle as LifecycleRoute<PoolLifecycle<Role>, BehaviorAddr<W>>>::Sends,
            InterpreterRequests<
                DiagnosticAction<
                    DiagnosticRoute,
                    FifoDiagnostic<Role, W, Source, Job, WorkerResult, Customer>,
                >,
            >,
        >,
        Births<StopOnShutdown<W>>,
    >;

struct FifoOperating<Role, W, Job, WorkerResult, Customer>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    slots: WorkerSlots<Role, W, WorkerResult, Customer>,
    backlog: FairQueue<CustomerJob<Job, Customer>>,
    cursor: usize,
}

enum FifoDispatch<W, Job, Customer>
where
    W: Behavior,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    BehaviorAddr<W>: EndpointAddress,
{
    Assigned(AssignWorker<W::Protocol, Job>),
    WorkerUnavailable(CustomerJob<Job, Customer>),
    CorrelationUnavailable(CustomerJob<Job, Customer>),
}

impl<Role, W, Job, WorkerResult, Customer> FifoOperating<Role, W, Job, WorkerResult, Customer>
where
    W: Behavior + BehaviorBase,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
{
    fn dispatch(
        &mut self,
        assignments: &mut AssignmentSequence,
        queued: CustomerJob<Job, Customer>,
    ) -> FifoDispatch<W, Job, Customer> {
        let Some(slot) = self.slots.available_from(self.cursor) else {
            return FifoDispatch::WorkerUnavailable(queued);
        };
        let member = self.slots.take_slot(slot);
        let Member {
            role,
            recoveries,
            state:
                MemberState::Worker(Worker {
                    current,
                    phase: WorkerPhase::Idle,
                }),
        } = member
        else {
            self.slots.put_slot(slot, member);
            return FifoDispatch::WorkerUnavailable(queued);
        };
        let CustomerAssignment {
            customer,
            correlation,
            assignment,
        } = match assignments.assign_customer(&current.attempt, queued) {
            Ok(assigned) => assigned,
            Err(customer) => {
                self.slots.put_slot(
                    slot,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker {
                            current,
                            phase: WorkerPhase::Idle,
                        }),
                    },
                );
                return FifoDispatch::CorrelationUnavailable(customer);
            }
        };
        let action = AssignWorker::new(current.recipient(), &correlation, assignment);
        self.slots.put_slot(
            slot,
            Member {
                role,
                recoveries,
                state: MemberState::Worker(Worker {
                    current,
                    phase: WorkerPhase::Busy(AssignedJob::new(customer, correlation)),
                }),
            },
        );
        self.cursor = slot.checked_add(1).unwrap_or(0);
        FifoDispatch::Assigned(action)
    }
}

impl<Role, W, Source, Diagnostics, Job, WorkerResult, Lifecycle, Customer>
    FifoPool<Role, W, Source, Diagnostics, Job, WorkerResult, Lifecycle, Customer>
where
    Role: Send + Sync,
    W: Behavior + BehaviorBase + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    Diagnostics:
        DiagnosticRoute<FifoDiagnostic<Role, W, Source, Job, WorkerResult, Customer>> + Clone,
    Lifecycle: LifecycleRoute<PoolLifecycle<Role>, BehaviorAddr<W>> + Clone,
    Customer: CustomerSink<FifoOutcome<Role, Job, WorkerResult>>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    Job: Send,
    WorkerResult: Send,
{
    fn no_effects()
    -> FifoActions<Role, W, Source, Diagnostics, Job, WorkerResult, Lifecycle, Customer> {
        Actions::cont()
    }

    fn publish(
        &self,
        role: &RoleName<Role>,
        change: RoleChange,
        actions: &mut FifoActions<
            Role,
            W,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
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

    fn apply_slot_effects(
        &self,
        effects: SlotEffects<Role, W, Source, WorkerResult>,
        actions: &mut FifoActions<
            Role,
            W,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
        >,
    ) {
        actions.creates.extend(effects.creates);
        actions
            .sends
            .worker_observations
            .append(effects.worker_observations);
        actions
            .sends
            .worker_initializations
            .append(effects.worker_initializations);
        actions
            .sends
            .worker_preparations
            .append(effects.worker_preparations);
        actions
            .sends
            .restart_schedules
            .append(effects.restart_schedules);
        actions
            .sends
            .worker_shutdowns
            .append(effects.worker_shutdowns);
        for (role, change) in effects.lifecycle_changes {
            self.publish(&role, change, actions);
        }
        for diagnostic in effects.diagnostics {
            actions
                .sends
                .diagnostics
                .append(InterpreterRequests::one(self.diagnostics.action(
                    FifoDiagnostic::new(FifoDiagnosticCause::from(diagnostic)),
                )));
        }
    }

    fn finish_progress(
        &mut self,
        mut operating: FifoOperating<Role, W, Job, WorkerResult, Customer>,
        progress: PoolProgress<W>,
        effects: SlotEffects<Role, W, Source, WorkerResult>,
        mut actions: FifoActions<
            Role,
            W,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
        >,
    ) -> (
        PoolState<Role, W, Job, WorkerResult, Customer>,
        FifoActions<Role, W, Source, Diagnostics, Job, WorkerResult, Lifecycle, Customer>,
    ) {
        self.apply_slot_effects(effects, &mut actions);
        match progress {
            PoolProgress::Operating {
                retired_roles,
                check_unrecoverable_roles: _,
                ready_slots,
            } => {
                if !ready_slots.is_empty() {
                    self.fill_fifo(&mut operating, &mut actions);
                }
                if !retired_roles.is_empty() {
                    self.return_unrecoverable_jobs(&mut operating, &mut actions);
                }
                (PoolState::Operating(operating), actions)
            }
            PoolProgress::StopPool {
                retired_roles: _,
                remaining_creations,
            } => {
                let (state, mut actions) = self.begin_shutdown(operating, actions);
                match remaining_creations {
                    None => (state, actions),
                    Some(remaining) => match state {
                        PoolState::Draining { members, deadline } => {
                            let (state, settled) =
                                self.accept_drain_creations(members, deadline, remaining);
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
                    },
                }
            }
        }
    }

    fn finish_drain(
        &self,
        lifecycle: DrainLifecycle<Role, W>,
        effects: SlotEffects<Role, W, Source, WorkerResult>,
        mut actions: FifoActions<
            Role,
            W,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
        >,
    ) -> (
        PoolState<Role, W, Job, WorkerResult, Customer>,
        FifoActions<Role, W, Source, Diagnostics, Job, WorkerResult, Lifecycle, Customer>,
    ) {
        self.apply_slot_effects(effects, &mut actions);
        match lifecycle {
            DrainLifecycle::Draining { workers, deadline } => (
                PoolState::Draining {
                    members: workers,
                    deadline,
                },
                actions,
            ),
            DrainLifecycle::Stopped => {
                actions.become_ = behavior::Step::Stop(behavior::Stopped);
                (PoolState::Stopped, actions)
            }
            DrainLifecycle::ForcedRetirement { workers, cause } => {
                actions.become_ = behavior::Step::Stop(behavior::Stopped);
                (
                    PoolState::ForcedRetirement {
                        members: workers,
                        cause,
                    },
                    actions,
                )
            }
        }
    }

    fn accept_submission(
        &mut self,
        mut operating: FifoOperating<Role, W, Job, WorkerResult, Customer>,
        submission: SubmissionId,
        payload: Job,
        customer: Customer,
        admission: Admission,
    ) -> (
        FifoOperating<Role, W, Job, WorkerResult, Customer>,
        FifoActions<Role, W, Source, Diagnostics, Job, WorkerResult, Lifecycle, Customer>,
    ) {
        let mut actions = Self::no_effects();
        if operating
            .slots
            .recoverable_workers(&self.core.recovery)
            .is_none()
        {
            actions.sends.customer_outcomes = customer.deliver_rejected(FifoOutcome::rejected(
                submission,
                payload,
                AdmissionRejection::NoRecoverableWorkers,
            ));
            return (operating, actions);
        }

        if operating.slots.available_from(operating.cursor).is_none()
            && operating.backlog.room().is_none()
        {
            actions.sends.customer_outcomes = customer.deliver_rejected(FifoOutcome::rejected(
                submission,
                payload,
                AdmissionRejection::BacklogFull,
            ));
            return (operating, actions);
        }

        let Some((job, admitted)) = self.core.jobs.issue() else {
            actions.sends.customer_outcomes = customer.deliver_rejected(FifoOutcome::rejected(
                submission,
                payload,
                AdmissionRejection::JobCorrelationUnavailable,
            ));
            return (operating, actions);
        };
        let admission_customer = customer.clone();
        let queued = CustomerJob {
            id: job.clone(),
            admitted,
            flow: admission.flow,
            expires_at: self.core.clock.deadline(admission.submitted_at),
            payload,
            customer,
        };

        if self.core.clock.has_reached(queued.expires_at()) {
            actions.sends.customer_outcomes =
                admission_customer.deliver(FifoOutcome::accepted(submission, job));
            Self::return_queued(queued, QueuedReturnReason::DwellExceeded, &mut actions);
            return (operating, actions);
        }

        match operating.dispatch(&mut self.core.assignments, queued) {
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
                    Err(QueueFull(customer)) => {
                        customer.customer.deliver_rejected(FifoOutcome::rejected(
                            submission,
                            customer.payload,
                            AdmissionRejection::BacklogFull,
                        ))
                    }
                };
            }
            FifoDispatch::CorrelationUnavailable(customer) => {
                actions.sends.customer_outcomes =
                    customer.customer.deliver_rejected(FifoOutcome::rejected(
                        submission,
                        customer.payload,
                        AdmissionRejection::AssignmentCorrelationUnavailable,
                    ));
            }
        }
        (operating, actions)
    }

    fn return_queued(
        queued: CustomerJob<Job, Customer>,
        reason: QueuedReturnReason,
        actions: &mut FifoActions<
            Role,
            W,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
        >,
    ) {
        let CustomerJob {
            id,
            payload,
            customer,
            ..
        } = queued;
        actions
            .sends
            .customer_outcomes
            .append(customer.deliver(FifoOutcome::returned_queued(id, payload, reason)));
    }

    fn return_expired(
        &self,
        operating: &mut FifoOperating<Role, W, Job, WorkerResult, Customer>,
        actions: &mut FifoActions<
            Role,
            W,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
        >,
    ) {
        if let Some(now) = self.core.clock.latest() {
            Self::return_due(operating, now, actions);
        }
    }

    fn return_due(
        operating: &mut FifoOperating<Role, W, Job, WorkerResult, Customer>,
        deadline: Instant,
        actions: &mut FifoActions<
            Role,
            W,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
        >,
    ) {
        for queued in operating.backlog.expire(deadline) {
            Self::return_queued(queued, QueuedReturnReason::DwellExceeded, actions);
        }
    }

    fn fill_fifo(
        &mut self,
        operating: &mut FifoOperating<Role, W, Job, WorkerResult, Customer>,
        actions: &mut FifoActions<
            Role,
            W,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
        >,
    ) {
        loop {
            if operating.slots.available_from(operating.cursor).is_none() {
                return;
            }
            self.return_expired(operating, actions);
            let Some(Queued { item, .. }) = operating.backlog.pop() else {
                return;
            };
            match operating.dispatch(&mut self.core.assignments, item) {
                FifoDispatch::Assigned(assignment) => {
                    actions.sends.worker_assignments.send(assignment);
                }
                FifoDispatch::WorkerUnavailable(queued) => {
                    operating.backlog.requeue_front(queued.in_flow());
                    return;
                }
                FifoDispatch::CorrelationUnavailable(queued) => {
                    Self::return_queued(
                        queued,
                        QueuedReturnReason::AssignmentCorrelationUnavailable,
                        actions,
                    );
                }
            }
        }
    }

    fn return_unrecoverable_jobs(
        &self,
        operating: &mut FifoOperating<Role, W, Job, WorkerResult, Customer>,
        actions: &mut FifoActions<
            Role,
            W,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
        >,
    ) {
        if operating
            .slots
            .recoverable_workers(&self.core.recovery)
            .is_some()
        {
            return;
        }
        for queued in operating.backlog.drain_in_admission_order() {
            Self::return_queued(queued, QueuedReturnReason::NoRecoverableWorkers, actions);
        }
    }

    fn complete_assignment(
        &mut self,
        mut operating: FifoOperating<Role, W, Job, WorkerResult, Customer>,
        slot: usize,
        role: RoleName<Role>,
        recoveries: crate::templates::restart::RecoveryCount,
        current: CurrentWorker<W>,
        customer: CustomerJob<(), Customer>,
        result: WorkerResult,
        stopped: Option<crate::ChildStopped<BehaviorAddr<W>>>,
    ) -> (
        PoolState<Role, W, Job, WorkerResult, Customer>,
        FifoActions<Role, W, Source, Diagnostics, Job, WorkerResult, Lifecycle, Customer>,
    ) {
        let mut actions = Self::no_effects();
        actions.sends.customer_outcomes =
            customer
                .customer
                .deliver(FifoOutcome::completed(customer.id, role.clone(), result));
        match stopped {
            None => {
                operating.slots.put_slot(
                    slot,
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
            Some(stopped) => {
                let mut effects = SlotEffects::new();
                let progress = self.core.recover_worker(
                    &mut operating.slots,
                    slot,
                    role,
                    recoveries,
                    current.attempt,
                    stopped,
                    &mut effects,
                );
                self.finish_progress(operating, progress, effects, actions)
            }
        }
    }

    fn interrupt_assignment(
        &mut self,
        mut operating: FifoOperating<Role, W, Job, WorkerResult, Customer>,
        slot: usize,
        role: RoleName<Role>,
        recoveries: crate::templates::restart::RecoveryCount,
        current: CurrentWorker<W>,
        customer: CustomerJob<(), Customer>,
        stopped: crate::ChildStopped<BehaviorAddr<W>>,
        late_completion: Option<ChildReport<Completion<WorkerResult>>>,
        mut effects: SlotEffects<Role, W, Source, WorkerResult>,
    ) -> (
        PoolState<Role, W, Job, WorkerResult, Customer>,
        FifoActions<Role, W, Source, Diagnostics, Job, WorkerResult, Lifecycle, Customer>,
    ) {
        if let Some(completion) = late_completion {
            effects
                .diagnostics
                .push(SlotDiagnostic::UnexpectedCompletion(completion));
        }
        let mut actions = Self::no_effects();
        actions.sends.customer_outcomes = customer.customer.deliver(FifoOutcome::assigned_failed(
            customer.id,
            role.clone(),
            AssignedReturnReason::WorkerStopped,
        ));
        let progress = self.core.recover_worker(
            &mut operating.slots,
            slot,
            role,
            recoveries,
            current.attempt,
            stopped,
            &mut effects,
        );
        self.finish_progress(operating, progress, effects, actions)
    }

    fn accept_assignment_receipt(
        &mut self,
        mut operating: FifoOperating<Role, W, Job, WorkerResult, Customer>,
        receipt: AssignmentReceipt,
    ) -> Result<
        (
            PoolState<Role, W, Job, WorkerResult, Customer>,
            FifoActions<Role, W, Source, Diagnostics, Job, WorkerResult, Lifecycle, Customer>,
        ),
        (
            FifoOperating<Role, W, Job, WorkerResult, Customer>,
            AssignmentReceipt,
        ),
    > {
        let Some(slot) = operating.slots.creation_slot(receipt.worker().creation()) else {
            return Err((operating, receipt));
        };
        let Member {
            role,
            recoveries,
            state,
        } = operating.slots.take_slot(slot);
        let MemberState::Worker(Worker {
            current,
            phase: WorkerPhase::Busy(assignment),
        }) = state
        else {
            operating.slots.put_slot(
                slot,
                Member {
                    role,
                    recoveries,
                    state,
                },
            );
            return Err((operating, receipt));
        };
        match assignment.accept_receipt(receipt) {
            Ok(AssignmentReceiptOutcome::AwaitingCompletion(assignment)) => {
                operating.slots.put_slot(
                    slot,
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
            Ok(AssignmentReceiptOutcome::JobCompleted {
                customer,
                result,
                stopped,
            }) => Ok(self.complete_assignment(
                operating, slot, role, recoveries, current, customer, result, stopped,
            )),
            Ok(AssignmentReceiptOutcome::JobInterrupted {
                customer,
                stopped,
                late_completion,
            }) => Ok(self.interrupt_assignment(
                operating,
                slot,
                role,
                recoveries,
                current,
                customer,
                stopped,
                late_completion,
                SlotEffects::new(),
            )),
            Err((assignment, receipt)) => {
                operating.slots.put_slot(
                    slot,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker {
                            current,
                            phase: WorkerPhase::Busy(assignment),
                        }),
                    },
                );
                Err((operating, receipt))
            }
        }
    }

    fn accept_completion(
        &mut self,
        mut operating: FifoOperating<Role, W, Job, WorkerResult, Customer>,
        completion: ChildReport<Completion<WorkerResult>>,
    ) -> Result<
        (
            PoolState<Role, W, Job, WorkerResult, Customer>,
            FifoActions<Role, W, Source, Diagnostics, Job, WorkerResult, Lifecycle, Customer>,
        ),
        (
            FifoOperating<Role, W, Job, WorkerResult, Customer>,
            ChildReport<Completion<WorkerResult>>,
        ),
    > {
        let Some(slot) = operating.slots.creation_slot(completion.child) else {
            return Err((operating, completion));
        };
        let Member {
            role,
            recoveries,
            state,
        } = operating.slots.take_slot(slot);
        let MemberState::Worker(Worker {
            current,
            phase: WorkerPhase::Busy(assignment),
        }) = state
        else {
            operating.slots.put_slot(
                slot,
                Member {
                    role,
                    recoveries,
                    state,
                },
            );
            return Err((operating, completion));
        };
        match assignment.accept_completion(completion) {
            Ok(WorkerCompletionOutcome::AwaitingReceipt(assignment)) => {
                operating.slots.put_slot(
                    slot,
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
            Ok(WorkerCompletionOutcome::JobCompleted {
                customer,
                result,
                stopped,
            }) => Ok(self.complete_assignment(
                operating, slot, role, recoveries, current, customer, result, stopped,
            )),
            Err((assignment, completion)) => {
                operating.slots.put_slot(
                    slot,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker {
                            current,
                            phase: WorkerPhase::Busy(assignment),
                        }),
                    },
                );
                Err((operating, completion))
            }
        }
    }

    fn reject_assignment_delivery(
        &mut self,
        mut operating: FifoOperating<Role, W, Job, WorkerResult, Customer>,
        item: AssignWorker<W::Protocol, Job>,
        refusal: AssignmentRefusal,
    ) -> (
        PoolState<Role, W, Job, WorkerResult, Customer>,
        FifoActions<Role, W, Source, Diagnostics, Job, WorkerResult, Lifecycle, Customer>,
    ) {
        let receipt = item.receipt();
        let Some(slot) = operating.slots.creation_slot(receipt.worker().creation()) else {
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
        } = operating.slots.take_slot(slot);
        let MemberState::Worker(Worker {
            current,
            phase: WorkerPhase::Busy(assignment),
        }) = state
        else {
            operating.slots.put_slot(
                slot,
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
                operating.slots.put_slot(
                    slot,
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
        let mut effects = SlotEffects::new();
        if let AssignmentRefusal::Corrupt(fault) = refusal {
            effects.diagnostics.push(SlotDiagnostic::AssignmentCorrupt {
                role: role.clone(),
                fault,
            });
        }
        match rejected {
            AssignmentRejectionOutcome::JobReturned { customer, stopped } => {
                operating.backlog.requeue_front(customer.in_flow());
                let progress = self.core.stop_or_recover_refusing_worker(
                    &mut operating.slots,
                    slot,
                    role,
                    recoveries,
                    current,
                    stopped,
                    &mut effects,
                );
                let (state, mut actions) =
                    self.finish_progress(operating, progress, effects, Self::no_effects());
                if let PoolState::Operating(mut operating) = state {
                    self.fill_fifo(&mut operating, &mut actions);
                    return (PoolState::Operating(operating), actions);
                }
                (state, actions)
            }
            AssignmentRejectionOutcome::ConflictingCompletion {
                customer,
                completion,
                stopped,
            } => {
                let mut actions = Self::no_effects();
                actions.sends.customer_outcomes =
                    customer.customer.deliver(FifoOutcome::returned_assigned(
                        customer.id,
                        role.clone(),
                        customer.payload,
                        AssignedReturnReason::ContradictoryAssignmentSettlement,
                    ));
                effects
                    .diagnostics
                    .push(SlotDiagnostic::UnexpectedCompletion(completion));
                let progress = self.core.stop_or_recover_refusing_worker(
                    &mut operating.slots,
                    slot,
                    role,
                    recoveries,
                    current,
                    stopped,
                    &mut effects,
                );
                let (state, actions) = self.finish_progress(operating, progress, effects, actions);
                match state {
                    PoolState::Operating(operating) => self.begin_shutdown(operating, actions),
                    state => (state, actions),
                }
            }
        }
    }

    fn begin_shutdown(
        &mut self,
        operating: FifoOperating<Role, W, Job, WorkerResult, Customer>,
        mut actions: FifoActions<
            Role,
            W,
            Source,
            Diagnostics,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
        >,
    ) -> (
        PoolState<Role, W, Job, WorkerResult, Customer>,
        FifoActions<Role, W, Source, Diagnostics, Job, WorkerResult, Lifecycle, Customer>,
    ) {
        let FifoOperating {
            slots,
            mut backlog,
            cursor: _,
        } = operating;
        for queued in backlog.drain_in_admission_order() {
            Self::return_queued(queued, QueuedReturnReason::PoolShutdown, &mut actions);
        }

        let mut effects = SlotEffects::new();
        let (lifecycle, interrupted) = self.core.begin_drain(slots, &mut effects);
        for (
            role,
            AssignmentShutdown {
                customer,
                stopped: _,
                completion,
            },
        ) in interrupted
        {
            actions
                .sends
                .customer_outcomes
                .append(customer.customer.deliver(FifoOutcome::assigned_failed(
                    customer.id,
                    role,
                    AssignedReturnReason::PoolShutdown,
                )));
            if let Some(completion) = completion {
                effects
                    .diagnostics
                    .push(SlotDiagnostic::UnexpectedCompletion(completion));
            }
        }

        self.finish_drain(lifecycle, effects, actions)
    }

    fn accept_drain_creations(
        &mut self,
        members: RetiringWorkers<Role, W>,
        deadline: ShutdownDeadline,
        workers: behavior::CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    ) -> (
        PoolState<Role, W, Job, WorkerResult, Customer>,
        FifoActions<Role, W, Source, Diagnostics, Job, WorkerResult, Lifecycle, Customer>,
    ) {
        let mut effects = SlotEffects::new();
        match members.accept_creations(deadline, workers, &mut self.core, &mut effects) {
            Ok(lifecycle) => self.finish_drain(lifecycle, effects, Self::no_effects()),
            Err((members, deadline, workers)) => self.diagnose(
                PoolState::Draining { members, deadline },
                FifoEvent::WorkerCreationsSettled(workers),
            ),
        }
    }

    fn diagnose(
        &self,
        state: PoolState<Role, W, Job, WorkerResult, Customer>,
        input: FifoEvent<
            Role,
            W,
            Job,
            WorkerResult,
            behavior::ActionItemResult<PrepareWorkers<Source, Role, W>>,
            WorkerPreparation<Source, Role, W>,
            Customer,
        >,
    ) -> (
        PoolState<Role, W, Job, WorkerResult, Customer>,
        FifoActions<Role, W, Source, Diagnostics, Job, WorkerResult, Lifecycle, Customer>,
    ) {
        let mut actions = Self::no_effects();
        actions.sends.diagnostics = InterpreterRequests::one(
            self.diagnostics
                .action(FifoDiagnostic::new(FifoDiagnosticCause::Unexpected(input))),
        );
        (state, actions)
    }
}

impl<Role, W, Source, DiagnosticRoute, Job, WorkerResult, Lifecycle, Customer> BehaviorBase
    for FifoPool<Role, W, Source, DiagnosticRoute, Job, WorkerResult, Lifecycle, Customer>
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: behavior::Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    Job: Send,
{
    type Base = Self;

    fn base(&self) -> &Self::Base {
        self
    }
}

enum PoolState<Role, W, Job, WorkerResult, Customer>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    Constructed(Vec<PreparedWorker<Role, W>>),
    Operating(FifoOperating<Role, W, Job, WorkerResult, Customer>),
    Draining {
        members: RetiringWorkers<Role, W>,
        deadline: ShutdownDeadline,
    },
    Stopped,
    ForcedRetirement {
        #[expect(
            dead_code,
            reason = "Bombay's retirement custodian receives every unresolved member"
        )]
        members: RetiringWorkers<Role, W>,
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

impl<Role, W, Job, WorkerResult, Customer> PoolState<Role, W, Job, WorkerResult, Customer>
where
    W: Behavior + BehaviorBase,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
{
    fn start(
        self,
        creations: &mut CreationSequence,
        backlog: BacklogCapacity,
    ) -> Result<
        (
            Self,
            Vec<ObserveChild<W::Protocol, ChildHead>>,
            Creations<CreateChild<BehaviorAddr<W>, StopOnShutdown<W>>>,
        ),
        (Self, FifoError),
    > {
        let prepared = match self {
            Self::Constructed(prepared) => prepared,
            state => return Err((state, FifoError::InitializationUnavailable)),
        };
        let (slots, observations, workers) = match WorkerSlots::begin(prepared, creations) {
            Ok(started) => started,
            Err(prepared) => {
                return Err((
                    Self::Constructed(prepared),
                    FifoError::WorkerCreationsExhausted,
                ));
            }
        };
        Ok((
            Self::Operating(FifoOperating {
                slots,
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
    Source,
    DiagnosticRoute,
    Job,
    WorkerResult,
    Lifecycle = Infallible,
    Customer = EstablishedRecipient<
        MessageProtocol<BehaviorAddr<W>, FifoOutcome<Role, Job, WorkerResult>>,
    >,
> where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    state: PoolState<Role, W, Job, WorkerResult, Customer>,
    core: PoolCore<Source>,
    backlog: BacklogCapacity,
    diagnostics: DiagnosticDisposition<DiagnosticRoute>,
    lifecycle: Option<Lifecycle>,
    customer: PhantomData<fn() -> Customer>,
}

impl<Role, W, Source, Diagnostics, Job, WorkerResult, Lifecycle, Customer> Behavior
    for FifoPool<Role, W, Source, Diagnostics, Job, WorkerResult, Lifecycle, Customer>
where
    Role: Eq + Send + Sync,
    W: Behavior + BehaviorBase + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    Diagnostics:
        DiagnosticRoute<FifoDiagnostic<Role, W, Source, Job, WorkerResult, Customer>> + Clone,
    Lifecycle: LifecycleRoute<PoolLifecycle<Role>, BehaviorAddr<W>> + Clone,
    Customer: CustomerSink<FifoOutcome<Role, Job, WorkerResult>>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as Address>::Nonce: Send,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    Job: Send,
    WorkerResult: Send,
    Customer::Sends: behavior::SendsFor<
            FifoEvent<
                Role,
                W,
                Job,
                WorkerResult,
                behavior::ActionItemResult<PrepareWorkers<Source, Role, W>>,
                WorkerPreparation<Source, Role, W>,
                Customer,
            >,
        >,
    Lifecycle::Sends: behavior::SendsFor<
            FifoEvent<
                Role,
                W,
                Job,
                WorkerResult,
                behavior::ActionItemResult<PrepareWorkers<Source, Role, W>>,
                WorkerPreparation<Source, Role, W>,
                Customer,
            >,
        >,
{
    type Protocol = MessageProtocol<
        BehaviorAddr<W>,
        FifoCommand<BehaviorAddr<W>, Role, Job, WorkerResult, Customer>,
    >;
    type Event = FifoEvent<
        Role,
        W,
        Job,
        WorkerResult,
        behavior::ActionItemResult<PrepareWorkers<Source, Role, W>>,
        WorkerPreparation<Source, Role, W>,
        Customer,
    >;
    type Sends = FifoRequests<
        InterpreterRequests<ObserveChild<W::Protocol, ChildHead>>,
        InterpreterRequests<InitializeWorker<W>>,
        Customer::Sends,
        SourceActions<AssignWorker<W::Protocol, Job>>,
        SourceActions<PrepareWorkers<Source, Role, W>>,
        SourceActions<ScheduleAfter>,
        InterpreterRequests<ShutdownEstablished<StopOnShutdown<W>, Here>>,
        <Lifecycle as LifecycleRoute<PoolLifecycle<Role>, BehaviorAddr<W>>>::Sends,
        InterpreterRequests<
            DiagnosticAction<
                Diagnostics,
                FifoDiagnostic<Role, W, Source, Job, WorkerResult, Customer>,
            >,
        >,
    >;
    type Ph = Never;
    type Error = FifoError;
    type Birth = Births<StopOnShutdown<W>>;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        let state = mem::replace(&mut self.state, PoolState::Stopped);
        match state.start(&mut self.core.creations, self.backlog) {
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
            self.core.clock.show(at);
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
                _,
                FifoEvent::Command(User {
                    message: FifoCommand::__Unreachable(never, _),
                    ..
                }),
            ) => match never {},
            (
                PoolState::Operating(operating),
                FifoEvent::Command(User {
                    message: FifoCommand::Shutdown,
                    ..
                })
                | FifoEvent::Shutdown(_),
            ) => self.begin_shutdown(operating, Actions::cont()),
            (PoolState::Operating(mut operating), FifoEvent::WorkerCreationsSettled(workers)) => {
                let mut effects = SlotEffects::new();
                match self
                    .core
                    .accept_creations(&mut operating.slots, workers, &mut effects)
                {
                    Ok(progress) => {
                        self.finish_progress(operating, progress, effects, Self::no_effects())
                    }
                    Err(workers) => self.diagnose(
                        PoolState::Operating(operating),
                        FifoEvent::WorkerCreationsSettled(workers),
                    ),
                }
            }
            (PoolState::Operating(mut operating), FifoEvent::WorkerInitialization(input)) => {
                let mut effects = SlotEffects::new();
                match self
                    .core
                    .accept_initialization(&mut operating.slots, input, &mut effects)
                {
                    Ok(progress) => {
                        self.finish_progress(operating, progress, effects, Self::no_effects())
                    }
                    Err(input) => self.diagnose(
                        PoolState::Operating(operating),
                        FifoEvent::WorkerInitialization(input),
                    ),
                }
            }
            (PoolState::Operating(mut operating), FifoEvent::WorkerPreparationStarted(input)) => {
                let mut effects = SlotEffects::new();
                match self.core.accept_worker_preparation_start(
                    &mut operating.slots,
                    input,
                    &mut effects,
                ) {
                    Ok(progress) => {
                        self.finish_progress(operating, progress, effects, Self::no_effects())
                    }
                    Err(input) => self.diagnose(
                        PoolState::Operating(operating),
                        FifoEvent::WorkerPreparationStarted(input),
                    ),
                }
            }
            (PoolState::Operating(mut operating), FifoEvent::WorkerPreparationReturned(input)) => {
                let mut effects = SlotEffects::new();
                match self.core.accept_worker_preparation_return(
                    &mut operating.slots,
                    input,
                    &mut effects,
                ) {
                    Ok(progress) => {
                        self.finish_progress(operating, progress, effects, Self::no_effects())
                    }
                    Err(input) => self.diagnose(
                        PoolState::Operating(operating),
                        FifoEvent::WorkerPreparationReturned(input),
                    ),
                }
            }
            (PoolState::Operating(mut operating), FifoEvent::RestartScheduleSettled(input)) => {
                match DwellClock::accept_schedule(input) {
                    Ok(()) => (PoolState::Operating(operating), Actions::cont()),
                    Err(input) => match self.core.clock.take_refused(&input) {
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
                        None => {
                            let mut effects = SlotEffects::new();
                            match self.core.accept_restart_schedule(
                                &mut operating.slots,
                                input,
                                &mut effects,
                            ) {
                                Ok(progress) => self.finish_progress(
                                    operating,
                                    progress,
                                    effects,
                                    Self::no_effects(),
                                ),
                                Err(input) => self.diagnose(
                                    PoolState::Operating(operating),
                                    FifoEvent::RestartScheduleSettled(input),
                                ),
                            }
                        }
                    },
                }
            }
            (PoolState::Operating(mut operating), FifoEvent::RestartElapsed(elapsed)) => match self
                .core
                .clock
                .accept_elapsed(elapsed)
            {
                Ok(()) => {
                    let mut actions = Self::no_effects();
                    self.return_expired(&mut operating, &mut actions);
                    (PoolState::Operating(operating), actions)
                }
                Err(elapsed) => {
                    let mut effects = SlotEffects::new();
                    match self.core.accept_restart_timer(
                        &mut operating.slots,
                        elapsed,
                        &mut effects,
                    ) {
                        Ok(progress) => {
                            self.finish_progress(operating, progress, effects, Self::no_effects())
                        }
                        Err(elapsed) => self.diagnose(
                            PoolState::Operating(operating),
                            FifoEvent::RestartElapsed(elapsed),
                        ),
                    }
                }
            },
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
            (PoolState::Operating(mut operating), FifoEvent::WorkerStopped(stopped)) => {
                let mut effects = SlotEffects::new();
                match self
                    .core
                    .accept_worker_stop(&mut operating.slots, stopped, &mut effects)
                {
                    Ok(WorkerStopResolution::Handled(progress)) => {
                        self.finish_progress(operating, progress, effects, Self::no_effects())
                    }
                    Ok(WorkerStopResolution::JobInterrupted {
                        slot,
                        role,
                        recoveries,
                        current,
                        customer,
                        stopped,
                        late_completion,
                    }) => self.interrupt_assignment(
                        operating,
                        slot,
                        role,
                        recoveries,
                        current,
                        customer,
                        stopped,
                        late_completion,
                        effects,
                    ),
                    Err(stopped) => self.diagnose(
                        PoolState::Operating(operating),
                        FifoEvent::WorkerStopped(stopped),
                    ),
                }
            }
            (PoolState::Operating(mut operating), FifoEvent::WorkerShutdownSettled(shutdown)) => {
                let mut effects = SlotEffects::new();
                match self
                    .core
                    .accept_worker_shutdown(&mut operating.slots, shutdown, &mut effects)
                {
                    Ok(progress) => {
                        self.finish_progress(operating, progress, effects, Self::no_effects())
                    }
                    Err(shutdown) => self.diagnose(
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
                actions.sends.customer_outcomes = customer.deliver_rejected(FifoOutcome::rejected(
                    submission,
                    payload,
                    AdmissionRejection::ShuttingDown,
                ));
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
                let mut effects = SlotEffects::new();
                match members.accept_worker_exit(deadline, stopped, &mut effects) {
                    Ok(lifecycle) => self.finish_drain(lifecycle, effects, Self::no_effects()),
                    Err((members, deadline, stopped)) => self.diagnose(
                        PoolState::Draining { members, deadline },
                        FifoEvent::WorkerStopped(stopped),
                    ),
                }
            }
            (
                PoolState::Draining { members, deadline },
                FifoEvent::WorkerInitialization(initialization),
            ) => {
                let mut effects = SlotEffects::new();
                match members.accept_initialization(deadline, initialization, &mut effects) {
                    Ok(lifecycle) => self.finish_drain(lifecycle, effects, Self::no_effects()),
                    Err((members, deadline, initialization)) => self.diagnose(
                        PoolState::Draining { members, deadline },
                        FifoEvent::WorkerInitialization(initialization),
                    ),
                }
            }
            (
                PoolState::Draining { members, deadline },
                FifoEvent::WorkerShutdownSettled(settled),
            ) => {
                let mut effects = SlotEffects::new();
                match members.accept_worker_shutdown(deadline, settled, &mut effects) {
                    Ok(lifecycle) => self.finish_drain(lifecycle, effects, Self::no_effects()),
                    Err((members, deadline, settled)) => self.diagnose(
                        PoolState::Draining { members, deadline },
                        FifoEvent::WorkerShutdownSettled(settled),
                    ),
                }
            }
            (
                PoolState::Draining { members, deadline },
                FifoEvent::WorkerPreparationStarted(started),
            ) => {
                let mut effects = SlotEffects::new();
                match members.accept_preparation_start(
                    deadline,
                    started,
                    &mut self.core,
                    &mut effects,
                ) {
                    Ok(lifecycle) => self.finish_drain(lifecycle, effects, Self::no_effects()),
                    Err((members, deadline, started)) => self.diagnose(
                        PoolState::Draining { members, deadline },
                        FifoEvent::WorkerPreparationStarted(started),
                    ),
                }
            }
            (
                PoolState::Draining { members, deadline },
                FifoEvent::WorkerPreparationReturned(returned),
            ) => {
                let mut effects = SlotEffects::new();
                match members.accept_preparation_return(
                    deadline,
                    returned,
                    &mut self.core,
                    &mut effects,
                ) {
                    Ok(lifecycle) => self.finish_drain(lifecycle, effects, Self::no_effects()),
                    Err((members, deadline, returned)) => self.diagnose(
                        PoolState::Draining { members, deadline },
                        FifoEvent::WorkerPreparationReturned(returned),
                    ),
                }
            }
            (
                PoolState::Draining { members, deadline },
                FifoEvent::RestartScheduleSettled(settled),
            ) => match DwellClock::accept_schedule(settled) {
                Ok(()) => (PoolState::Draining { members, deadline }, Actions::cont()),
                Err(settled) => {
                    let mut effects = SlotEffects::new();
                    match members.accept_schedule(deadline, settled, &mut effects) {
                        Ok(lifecycle) => self.finish_drain(lifecycle, effects, Self::no_effects()),
                        Err((members, deadline, settled)) => self.diagnose(
                            PoolState::Draining { members, deadline },
                            FifoEvent::RestartScheduleSettled(settled),
                        ),
                    }
                }
            },
            (PoolState::Draining { members, deadline }, FifoEvent::RestartElapsed(elapsed)) => {
                match self.core.clock.accept_elapsed(elapsed) {
                    Ok(()) => (PoolState::Draining { members, deadline }, Actions::cont()),
                    Err(elapsed) => match members.accept_deadline(deadline, elapsed) {
                        Ok(lifecycle) => {
                            self.finish_drain(lifecycle, SlotEffects::new(), Self::no_effects())
                        }
                        Err((members, deadline, elapsed)) => self.diagnose(
                            PoolState::Draining { members, deadline },
                            FifoEvent::RestartElapsed(elapsed),
                        ),
                    },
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
            && let Some(schedule) = self
                .core
                .clock
                .rearm(stamped, operating.backlog.next_deadline())
        {
            actions.sends.restart_schedules.send(schedule);
        }
        self.state = state;
        Ok(actions)
    }
}
