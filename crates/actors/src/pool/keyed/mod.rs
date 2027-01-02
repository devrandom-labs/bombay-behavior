//! Direct workers with per-role queues and generation-exact affinity.

use core::convert::Infallible;
use core::hash::Hash;
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use std::mem;
use std::time::Instant;

use behavior::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorAddr, BehaviorBase, Births,
    ChildHead, ChildReport, CreateChild, CreationSequence, Creations, EndpointAddress, Here,
    InitializationTurn, InjectEvent, InterpreterRequests, ItemSettlement, MessageProtocol, Never,
    Protocol, ReplyRoute, SendEffects, SettledItem, SourceActions, User,
};
use thiserror::Error;

use crate::composition::{LifecycleRoute, publish};
use crate::lifecycle::{ForcedRetirementCause, ShutdownDeadline};
use crate::worker::{
    InitializeWorker, PrepareWorkers, PreparedWorker, RecoveryCount, RoleName, StopKind,
    WorkerPreparation, WorkerSource, stop_kind,
};
use crate::{
    ChildStopped, CustomerSink, DiagnosticAction, DiagnosticDisposition, DiagnosticRoute,
    EstablishedReplies, ObserveChild, ReplyChannel, ReplySink, ScheduleAfter, ShutdownEstablished,
    ShutdownRequested, StopOnShutdown,
};

mod binding;
mod config;
mod protocol;

pub use binding::{
    BindingCapacity, BindingEvidence, BindingExpectation, BindingGeneration, BindingRequestId,
    KeyRetentionPolicy,
};
pub use config::{Config, KeyedBuilder, KeyedConstructionRejected, builder, new};
pub use protocol::{
    BindingCommand, BindingRejection, BindingReply, KeyedAdmissionRejection,
    KeyedAssignedReturnReason, KeyedCommand, KeyedDiagnostic, KeyedEvent, KeyedOutcome,
    KeyedQueuedReturnReason, KeyedRequests, SelectRole,
};

use crate::pool::assignment::{
    AdmissionOrdinal, AssignedJob, AssignmentReceipt, AssignmentReceiptOutcome, AssignmentRefusal,
    AssignmentRejectionOutcome, AssignmentSettlement, AssignmentShutdown, CustomerAssignment,
    CustomerJob, WorkerCompletionOutcome,
};
use crate::pool::worker::{
    CreatingWorker, CurrentWorker, DrainLifecycle, Member, MemberState, PoolCore, PoolProgress,
    RetiringWorkers, ShutdownJoin, SlotDiagnostic, SlotEffects, StoppingWorker, Worker,
    WorkerPhase, WorkerSlots, WorkerStopResolution,
};
use crate::pool::{
    Admission, AssignWorker, Assignment, BacklogCapacity, Completion, DwellClock, FairQueue,
    FlowId, JobId, PoolLifecycle, PoolLifecycleChange, PoolRecoveryState, Queued,
    RecoveryEligibility, RoleChange, SubmissionId,
};
use binding::{
    AdmissionBinding, BindingEntry, BindingReservationRejected, BindingTable, CommittedBinding,
};
use protocol::{BindingChange, KeyedDiagnosticCause, KeyedRequest};

/// One accepted job, or what the pool retains of it while a worker holds it.
type KeyedJob<Held, Role, Customer> = CustomerJob<Held, KeyedCustomer<Role, Customer>>;

type KeyedQueue<Role, Job, Customer> = FairQueue<KeyedJob<Job, Role, Customer>>;

type KeyedReplySink<A, Key, Role, Replies> =
    <Replies as ReplyChannel<A>>::Sink<BindingReply<A, Key, Role, Replies>>;

type KeyedActions<
    Role,
    W,
    Source,
    Diagnostics,
    Key,
    Job,
    WorkerResult,
    Lifecycle,
    Customer,
    Replies,
> = Actions<
    BehaviorAddr<W>,
    Never,
    KeyedRequests<
        InterpreterRequests<ObserveChild<<W as Behavior>::Protocol, ChildHead>>,
        InterpreterRequests<InitializeWorker<W>>,
        <Customer as CustomerSink<KeyedOutcome<Key, Role, Job, WorkerResult>>>::Sends,
        <KeyedReplySink<BehaviorAddr<W>, Key, Role, Replies> as ReplySink<
            BindingReply<BehaviorAddr<W>, Key, Role, Replies>,
        >>::Sends,
        SourceActions<AssignWorker<<W as Behavior>::Protocol, Job>>,
        SourceActions<PrepareWorkers<Source, Role, W>>,
        SourceActions<ScheduleAfter>,
        InterpreterRequests<ShutdownEstablished<StopOnShutdown<W>, Here>>,
        <Lifecycle as LifecycleRoute<PoolLifecycle<Role>, BehaviorAddr<W>>>::Sends,
        InterpreterRequests<
            DiagnosticAction<
                Diagnostics,
                KeyedDiagnostic<Role, W, Source, Key, Job, WorkerResult, Customer, Replies>,
            >,
        >,
    >,
    Births<StopOnShutdown<W>>,
>;

struct KeyedOperating<Role, W, Key, Job, WorkerResult, Customer>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    slots: WorkerSlots<Role, W, WorkerResult, KeyedCustomer<Role, Customer>>,
    queues: Vec<KeyedQueue<Role, Job, Customer>>,
    bindings: BindingTable<Key, Role>,
}

impl<Role, W, Key, Job, WorkerResult, Customer>
    KeyedOperating<Role, W, Key, Job, WorkerResult, Customer>
where
    Role: Eq,
    W: Behavior + BehaviorBase,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
{
    fn binding_expectation(&self, key: &Key) -> BindingExpectation
    where
        Key: Clone + Eq + Hash,
    {
        match self.bindings.binding(key) {
            Some(evidence) => BindingExpectation::Exact(evidence.generation().clone()),
            None => BindingExpectation::Absent,
        }
    }

    fn next_deadline(&self) -> Option<Instant> {
        self.queues
            .iter()
            .filter_map(FairQueue::next_deadline)
            .min()
    }

    fn is_at_a_bound(&self) -> bool
    where
        Key: Clone + Eq + Hash,
    {
        self.bindings.vacancies().is_none()
            || self.queues.iter().any(|queue| queue.room().is_none())
    }
}

enum KeyedPoolState<Role, W, Key, Job, WorkerResult, Customer>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    Constructed(Vec<PreparedWorker<Role, W>>),
    Operating(KeyedOperating<Role, W, Key, Job, WorkerResult, Customer>),
    Retiring {
        workers: RetiringWorkers<Role, W>,
        deadline: ShutdownDeadline,
    },
    Stopped,
    ForcedRetirement {
        #[expect(
            dead_code,
            reason = "Bombay's retirement custodian receives every unresolved worker"
        )]
        workers: RetiringWorkers<Role, W>,
        #[expect(
            dead_code,
            reason = "Bombay's retirement custodian receives the exact retirement reason"
        )]
        cause: ForcedRetirementCause,
    },
}

impl<Role, W, Key, Job, WorkerResult, Customer>
    KeyedPoolState<Role, W, Key, Job, WorkerResult, Customer>
where
    Key: Clone + Eq + Hash,
    W: Behavior + BehaviorBase,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
{
    fn start(
        self,
        creations: &mut CreationSequence,
        backlog: BacklogCapacity,
        binding_capacity: BindingCapacity,
    ) -> Result<
        (
            Self,
            Vec<ObserveChild<W::Protocol, ChildHead>>,
            Creations<CreateChild<BehaviorAddr<W>, StopOnShutdown<W>>>,
        ),
        (Self, KeyedError),
    > {
        let prepared = match self {
            Self::Constructed(prepared) => prepared,
            state => return Err((state, KeyedError::InitializationUnavailable)),
        };
        let (slots, observations, workers) = match WorkerSlots::begin(prepared, creations) {
            Ok(started) => started,
            Err(prepared) => {
                return Err((
                    Self::Constructed(prepared),
                    KeyedError::WorkerCreationsExhausted,
                ));
            }
        };
        let queues = (0..slots.len()).map(|_| FairQueue::new(backlog)).collect();

        Ok((
            Self::Operating(KeyedOperating {
                slots,
                queues,
                bindings: BindingTable::new(binding_capacity),
            }),
            observations,
            workers,
        ))
    }
}

/// Controlled failure while starting or transitioning one keyed pool.
#[derive(Debug, Error)]
pub enum KeyedError {
    /// Initialization was invoked after the prepared roster had already advanced.
    #[error("keyed pool initialization is no longer available")]
    InitializationUnavailable,
    /// The pool could not reserve an identifier for every initial worker.
    #[error("keyed pool worker creation identifiers are exhausted")]
    WorkerCreationsExhausted,
}

/// A direct-worker pool with one bounded queue per semantic role.
pub struct KeyedPool<
    Role,
    W,
    Source,
    Selector,
    Diagnostics,
    Key,
    Job,
    WorkerResult,
    Lifecycle = Infallible,
    Customer = ReplyRoute<
        MessageProtocol<BehaviorAddr<W>, KeyedOutcome<Key, Role, Job, WorkerResult>>,
    >,
    Replies = EstablishedReplies,
> where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    state: KeyedPoolState<Role, W, Key, Job, WorkerResult, Customer>,
    selector: Selector,
    core: PoolCore<Source>,
    backlog: BacklogCapacity,
    binding_capacity: BindingCapacity,
    diagnostics: DiagnosticDisposition<Diagnostics>,
    lifecycle: Option<Lifecycle>,
    channels: PhantomData<fn() -> (Customer, Replies)>,
}

impl<Role, W, Source, Selector, Diagnostics, Key, Job, WorkerResult, Lifecycle, Customer, Replies>
    BehaviorBase
    for KeyedPool<
        Role,
        W,
        Source,
        Selector,
        Diagnostics,
        Key,
        Job,
        WorkerResult,
        Lifecycle,
        Customer,
        Replies,
    >
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    Job: Send,
{
    type Base = Self;

    fn base(&self) -> &Self::Base {
        self
    }
}

impl<Role, W, Source, Selector, Diagnostics, Key, Job, WorkerResult, Lifecycle, Customer, Replies>
    KeyedPool<
        Role,
        W,
        Source,
        Selector,
        Diagnostics,
        Key,
        Job,
        WorkerResult,
        Lifecycle,
        Customer,
        Replies,
    >
where
    Role: Eq + Send + Sync,
    W: Behavior + BehaviorBase + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    Selector: SelectRole<Key, Role>,
    Diagnostics: DiagnosticRoute<KeyedDiagnostic<Role, W, Source, Key, Job, WorkerResult, Customer, Replies>>
        + Clone,
    Lifecycle: LifecycleRoute<PoolLifecycle<Role>, BehaviorAddr<W>> + Clone,
    Customer: CustomerSink<KeyedOutcome<Key, Role, Job, WorkerResult>>,
    Replies: ReplyChannel<BehaviorAddr<W>>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as Address>::Nonce: Send,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    Key: Clone + Eq + Hash + Send,
    Job: Send,
    WorkerResult: Send,
{
    fn no_effects() -> KeyedActions<
        Role,
        W,
        Source,
        Diagnostics,
        Key,
        Job,
        WorkerResult,
        Lifecycle,
        Customer,
        Replies,
    > {
        Actions::cont()
    }

    fn publish(
        &self,
        role: &RoleName<Role>,
        change: RoleChange,
        actions: &mut KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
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
        actions: &mut KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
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
                    KeyedDiagnostic::from(KeyedDiagnosticCause::from(diagnostic)),
                )));
        }
    }

    fn finish_progress(
        &mut self,
        mut operating: KeyedOperating<Role, W, Key, Job, WorkerResult, Customer>,
        progress: PoolProgress<W>,
        effects: SlotEffects<Role, W, Source, WorkerResult>,
        mut actions: KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
    ) -> (
        KeyedPoolState<Role, W, Key, Job, WorkerResult, Customer>,
        KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
    ) {
        self.apply_slot_effects(effects, &mut actions);
        match progress {
            PoolProgress::Operating {
                retired_roles,
                check_unrecoverable_roles,
                ready_slots,
            } => {
                for slot in retired_roles {
                    let role = operating.slots.slot(slot).role.clone();
                    self.close_role(
                        &mut operating.bindings,
                        &role,
                        &mut operating.queues[slot],
                        &mut actions,
                    );
                }
                for slot in check_unrecoverable_roles {
                    self.close_unrecoverable_role(&mut operating, slot, &mut actions);
                }
                for slot in ready_slots {
                    self.fill_role(&mut operating, slot, &mut actions);
                }
                (KeyedPoolState::Operating(operating), actions)
            }
            PoolProgress::StopPool {
                retired_roles,
                remaining_creations,
            } => {
                for slot in retired_roles {
                    let role = operating.slots.slot(slot).role.clone();
                    self.close_role(
                        &mut operating.bindings,
                        &role,
                        &mut operating.queues[slot],
                        &mut actions,
                    );
                }
                let (state, mut actions) = self.begin_retirement(operating, actions);
                match remaining_creations {
                    None => (state, actions),
                    Some(remaining) => match state {
                        KeyedPoolState::Retiring { workers, deadline } => {
                            let (state, settled) =
                                self.accept_worker_creations(workers, deadline, remaining);
                            actions.sends.append(settled.sends);
                            actions.creates.extend(settled.creates);
                            actions.become_ = settled.become_;
                            (state, actions)
                        }
                        state => {
                            let (state, returned) =
                                self.diagnose(state, KeyedEvent::WorkerCreationsSettled(remaining));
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
        mut actions: KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
    ) -> (
        KeyedPoolState<Role, W, Key, Job, WorkerResult, Customer>,
        KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
    ) {
        self.apply_slot_effects(effects, &mut actions);
        match lifecycle {
            DrainLifecycle::Draining { workers, deadline } => {
                (KeyedPoolState::Retiring { workers, deadline }, actions)
            }
            DrainLifecycle::Stopped => {
                actions.become_ = behavior::Step::Stop(behavior::Stopped);
                (KeyedPoolState::Stopped, actions)
            }
            DrainLifecycle::ForcedRetirement { workers, cause } => {
                actions.become_ = behavior::Step::Stop(behavior::Stopped);
                (KeyedPoolState::ForcedRetirement { workers, cause }, actions)
            }
        }
    }

    fn close_unrecoverable_role(
        &self,
        operating: &mut KeyedOperating<Role, W, Key, Job, WorkerResult, Customer>,
        slot: usize,
        actions: &mut KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
    ) {
        let member = operating.slots.slot(slot);
        match classify_management_target(member, &self.core.recovery) {
            ManagementTarget::Bindable => {}
            ManagementTarget::Unavailable => {
                let role = member.role.clone();
                self.close_role(
                    &mut operating.bindings,
                    &role,
                    &mut operating.queues[slot],
                    actions,
                );
            }
        }
    }

    fn close_role(
        &self,
        bindings: &mut BindingTable<Key, Role>,
        role: &RoleName<Role>,
        queue: &mut KeyedQueue<Role, Job, Customer>,
        actions: &mut KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
    ) {
        for queued in queue.drain_in_admission_order() {
            Self::return_queued(
                queued,
                KeyedQueuedReturnReason::RolePermanentlyUnavailable,
                bindings,
                actions,
            );
        }
        for (key, binding) in bindings.retire_role(role.role()) {
            actions
                .sends
                .diagnostics
                .append(InterpreterRequests::one(self.diagnostics.action(
                    KeyedDiagnostic::from(KeyedDiagnosticCause::BindingRemoved { key, binding }),
                )));
        }
    }

    fn reject_submission(
        submission: SubmissionId,
        key: Key,
        payload: Job,
        customer: Customer,
        reason: KeyedAdmissionRejection,
    ) -> KeyedActions<
        Role,
        W,
        Source,
        Diagnostics,
        Key,
        Job,
        WorkerResult,
        Lifecycle,
        Customer,
        Replies,
    > {
        let mut actions = Self::no_effects();
        actions.sends.customer_outcomes = customer.deliver_rejected(KeyedOutcome::Rejected {
            submission,
            key,
            payload,
            reason,
        });
        actions
    }

    fn accept_submission(
        &mut self,
        operating: &mut KeyedOperating<Role, W, Key, Job, WorkerResult, Customer>,
        submission: SubmissionId,
        key: Key,
        payload: Job,
        customer: Customer,
        admission: Admission,
    ) -> KeyedActions<
        Role,
        W,
        Source,
        Diagnostics,
        Key,
        Job,
        WorkerResult,
        Lifecycle,
        Customer,
        Replies,
    > {
        let (slot, proposed) = match operating.bindings.entry(key) {
            BindingEntry::Retained(retained) => {
                let slot = retained.slot();
                match retained.reserve() {
                    Ok(proposed) => (slot, proposed),
                    Err(key) => {
                        return Self::reject_submission(
                            submission,
                            key,
                            payload,
                            customer,
                            KeyedAdmissionRejection::RoleBacklogFull,
                        );
                    }
                }
            }
            BindingEntry::Vacant(vacant) => {
                let selected = self.selector.select(vacant.key());
                let Some(slot) = operating.slots.find_role_slot(&selected) else {
                    return Self::reject_submission(
                        submission,
                        vacant.into_key(),
                        payload,
                        customer,
                        KeyedAdmissionRejection::UnknownSelectedRole,
                    );
                };
                match vacant.reserve(operating.slots.slot(slot).role_name()) {
                    Ok(reserved) => (slot, AdmissionBinding::Reserved(reserved)),
                    Err(rejected) => {
                        let (key, reason) = match rejected {
                            BindingReservationRejected::CapacityExhausted(key) => {
                                (key, KeyedAdmissionRejection::BindingCapacityExhausted)
                            }
                            BindingReservationRejected::GenerationsExhausted(key) => {
                                (key, KeyedAdmissionRejection::BindingGenerationExhausted)
                            }
                        };
                        return Self::reject_submission(submission, key, payload, customer, reason);
                    }
                }
            }
        };

        let target = classify_admission_target(
            operating.slots.slot(slot),
            operating.queues[slot].room(),
            &self.core.recovery,
        );
        let rejection = match target {
            AdmissionTarget::QueueFull => Some(KeyedAdmissionRejection::RoleBacklogFull),
            AdmissionTarget::Unavailable => Some(KeyedAdmissionRejection::RoleUnavailable),
            AdmissionTarget::Assign | AdmissionTarget::Queue => None,
        };
        if let Some(reason) = rejection {
            return Self::reject_submission(
                submission,
                proposed.reject(),
                payload,
                customer,
                reason,
            );
        }

        let Some((job, admitted)) = self.core.jobs.issue() else {
            return Self::reject_submission(
                submission,
                proposed.reject(),
                payload,
                customer,
                KeyedAdmissionRejection::JobCorrelationExhausted,
            );
        };
        let expires_at = self.core.clock.deadline(admission.submitted_at);
        let mut actions = Self::no_effects();

        if self.core.clock.has_reached(expires_at) {
            let expired = self.accept_job(
                proposed,
                submission,
                job,
                admitted,
                expires_at,
                payload,
                customer,
                &mut actions,
            );
            Self::return_queued(
                expired,
                KeyedQueuedReturnReason::DwellExceeded,
                &mut operating.bindings,
                &mut actions,
            );
            return actions;
        }

        match target {
            AdmissionTarget::Assign => {
                let member = operating.slots.take_slot(slot);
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
                    operating.slots.put_slot(slot, member);
                    return Self::reject_submission(
                        submission,
                        proposed.reject(),
                        payload,
                        customer,
                        KeyedAdmissionRejection::RoleUnavailable,
                    );
                };
                let (correlation, assignment) =
                    match self.core.assignments.assign(&current.attempt, payload) {
                        Ok(assigned) => assigned,
                        Err(payload) => {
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
                            return Self::reject_submission(
                                submission,
                                proposed.reject(),
                                payload,
                                customer,
                                KeyedAdmissionRejection::AssignmentCorrelationExhausted,
                            );
                        }
                    };
                let request = AssignWorker::new(current.recipient(), &correlation, assignment);
                let accepted = self.accept_job(
                    proposed,
                    submission,
                    job,
                    admitted,
                    expires_at,
                    (),
                    customer,
                    &mut actions,
                );
                operating.slots.put_slot(
                    slot,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker {
                            current,
                            phase: WorkerPhase::Busy(AssignedJob::new(accepted, correlation)),
                        }),
                    },
                );
                actions.sends.worker_assignments.send(request);
            }
            AdmissionTarget::Queue => {
                let Some(vacancy) = operating.queues[slot].vacancy() else {
                    return Self::reject_submission(
                        submission,
                        proposed.reject(),
                        payload,
                        customer,
                        KeyedAdmissionRejection::RoleBacklogFull,
                    );
                };
                let accepted = self.accept_job(
                    proposed,
                    submission,
                    job,
                    admitted,
                    expires_at,
                    payload,
                    customer,
                    &mut actions,
                );
                vacancy.fill(accepted.in_flow());
            }
            AdmissionTarget::QueueFull | AdmissionTarget::Unavailable => {
                return Self::reject_submission(
                    submission,
                    proposed.reject(),
                    payload,
                    customer,
                    KeyedAdmissionRejection::RoleUnavailable,
                );
            }
        }
        actions
    }

    fn accept_job<Held>(
        &self,
        proposed: AdmissionBinding<'_, Key, Role>,
        submission: SubmissionId,
        id: JobId,
        admitted: AdmissionOrdinal,
        expires_at: Option<Instant>,
        held: Held,
        route: Customer,
        actions: &mut KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
    ) -> KeyedJob<Held, Role, Customer> {
        let CommittedBinding { evidence, evicted } = proposed.commit();
        if let Some(generation) = evicted {
            publish(
                self.lifecycle.as_ref(),
                || PoolLifecycle::new(PoolLifecycleChange::BindingEvicted { generation }),
                &mut actions.sends.lifecycle,
            );
        }
        actions
            .sends
            .customer_outcomes
            .append(route.clone().deliver(KeyedOutcome::Accepted {
                submission,
                job: id.clone(),
                binding: evidence.clone(),
            }));
        CustomerJob {
            id,
            admitted,
            flow: FlowId::new(evidence.generation().get()),
            expires_at,
            payload: held,
            customer: KeyedCustomer {
                binding: evidence,
                route,
            },
        }
    }

    fn return_queued(
        queued: KeyedJob<Job, Role, Customer>,
        reason: KeyedQueuedReturnReason,
        bindings: &mut BindingTable<Key, Role>,
        actions: &mut KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
    ) {
        let CustomerJob {
            id,
            payload,
            customer,
            ..
        } = queued;
        let ReleasedCustomer { binding, route } = customer.release(bindings);
        actions
            .sends
            .customer_outcomes
            .append(route.deliver(KeyedOutcome::ReturnedQueued {
                job: id,
                binding,
                payload,
                reason,
            }));
    }

    fn return_expired(
        &self,
        queue: &mut KeyedQueue<Role, Job, Customer>,
        bindings: &mut BindingTable<Key, Role>,
        actions: &mut KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
    ) {
        if let Some(now) = self.core.clock.latest() {
            Self::return_due(queue, bindings, now, actions);
        }
    }

    fn return_due(
        queue: &mut KeyedQueue<Role, Job, Customer>,
        bindings: &mut BindingTable<Key, Role>,
        deadline: Instant,
        actions: &mut KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
    ) {
        for expired in queue.expire(deadline) {
            Self::return_queued(
                expired,
                KeyedQueuedReturnReason::DwellExceeded,
                bindings,
                actions,
            );
        }
    }

    fn return_every_expired(
        &self,
        operating: &mut KeyedOperating<Role, W, Key, Job, WorkerResult, Customer>,
        actions: &mut KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
    ) {
        let KeyedOperating {
            queues, bindings, ..
        } = operating;
        for queue in queues {
            self.return_expired(queue, bindings, actions);
        }
    }

    fn fill_role(
        &mut self,
        operating: &mut KeyedOperating<Role, W, Key, Job, WorkerResult, Customer>,
        slot: usize,
        actions: &mut KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
    ) {
        if slot >= operating.slots.len() {
            return;
        }
        if !matches!(
            operating.slots.slot(slot).state,
            MemberState::Worker(Worker {
                phase: WorkerPhase::Idle,
                ..
            })
        ) {
            return;
        }
        self.return_expired(
            &mut operating.queues[slot],
            &mut operating.bindings,
            actions,
        );
        let Some(Queued { item, .. }) = operating.queues[slot].pop() else {
            return;
        };
        let member = operating.slots.take_slot(slot);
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
            operating.slots.put_slot(slot, member);
            operating.queues[slot].requeue_front(item.in_flow());
            return;
        };
        match self
            .core
            .assignments
            .assign_customer(&current.attempt, item)
        {
            Ok(CustomerAssignment {
                customer,
                correlation,
                assignment,
            }) => {
                let request = AssignWorker::new(current.recipient(), &correlation, assignment);
                operating.slots.put_slot(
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
                actions.sends.worker_assignments.send(request);
            }
            Err(unassigned) => {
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
                Self::return_queued(
                    unassigned,
                    KeyedQueuedReturnReason::AssignmentCorrelationExhausted,
                    &mut operating.bindings,
                    actions,
                );
            }
        }
    }

    fn complete_assignment(
        &mut self,
        mut operating: KeyedOperating<Role, W, Key, Job, WorkerResult, Customer>,
        slot: usize,
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        current: CurrentWorker<W>,
        customer: KeyedJob<(), Role, Customer>,
        worker_result: WorkerResult,
        stopped: Option<crate::ChildStopped<BehaviorAddr<W>>>,
    ) -> (
        KeyedPoolState<Role, W, Key, Job, WorkerResult, Customer>,
        KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
    ) {
        let CustomerJob { id, customer, .. } = customer;
        let ReleasedCustomer { binding, route } = customer.release(&mut operating.bindings);
        let mut actions = Self::no_effects();
        actions.sends.customer_outcomes = route.deliver(KeyedOutcome::Completed {
            job: id,
            binding,
            worker_result,
        });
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
                self.fill_role(&mut operating, slot, &mut actions);
                (KeyedPoolState::Operating(operating), actions)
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
        mut operating: KeyedOperating<Role, W, Key, Job, WorkerResult, Customer>,
        slot: usize,
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        current: CurrentWorker<W>,
        customer: KeyedJob<(), Role, Customer>,
        stopped: crate::ChildStopped<BehaviorAddr<W>>,
        late_completion: Option<ChildReport<Completion<WorkerResult>>>,
        mut effects: SlotEffects<Role, W, Source, WorkerResult>,
    ) -> (
        KeyedPoolState<Role, W, Key, Job, WorkerResult, Customer>,
        KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
    ) {
        if let Some(completion) = late_completion {
            effects
                .diagnostics
                .push(SlotDiagnostic::UnexpectedCompletion(completion));
        }
        let ReleasedCustomer { binding, route } =
            customer.customer.release(&mut operating.bindings);
        let mut actions = Self::no_effects();
        actions.sends.customer_outcomes = route.deliver(KeyedOutcome::AssignedFailed {
            job: customer.id,
            binding,
            reason: KeyedAssignedReturnReason::WorkerStopped,
        });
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
        mut operating: KeyedOperating<Role, W, Key, Job, WorkerResult, Customer>,
        receipt: AssignmentReceipt,
    ) -> Result<
        (
            KeyedPoolState<Role, W, Key, Job, WorkerResult, Customer>,
            KeyedActions<
                Role,
                W,
                Source,
                Diagnostics,
                Key,
                Job,
                WorkerResult,
                Lifecycle,
                Customer,
                Replies,
            >,
        ),
        (
            KeyedOperating<Role, W, Key, Job, WorkerResult, Customer>,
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
                Ok((KeyedPoolState::Operating(operating), Actions::cont()))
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
        mut operating: KeyedOperating<Role, W, Key, Job, WorkerResult, Customer>,
        completion: ChildReport<Completion<WorkerResult>>,
    ) -> Result<
        (
            KeyedPoolState<Role, W, Key, Job, WorkerResult, Customer>,
            KeyedActions<
                Role,
                W,
                Source,
                Diagnostics,
                Key,
                Job,
                WorkerResult,
                Lifecycle,
                Customer,
                Replies,
            >,
        ),
        (
            KeyedOperating<Role, W, Key, Job, WorkerResult, Customer>,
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
                Ok((KeyedPoolState::Operating(operating), Actions::cont()))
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
        mut operating: KeyedOperating<Role, W, Key, Job, WorkerResult, Customer>,
        item: AssignWorker<W::Protocol, Job>,
        refusal: AssignmentRefusal,
    ) -> (
        KeyedPoolState<Role, W, Key, Job, WorkerResult, Customer>,
        KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
    ) {
        let receipt = item.receipt();
        let Some(slot) = operating.slots.creation_slot(receipt.worker().creation()) else {
            return self.diagnose(
                KeyedPoolState::Operating(operating),
                KeyedEvent::AssignmentSettled(refusal.settlement(item)),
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
                KeyedPoolState::Operating(operating),
                KeyedEvent::AssignmentSettled(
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
                    KeyedPoolState::Operating(operating),
                    KeyedEvent::AssignmentSettled(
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
                operating.queues[slot].requeue_front(customer.in_flow());
                let progress = self.core.stop_or_recover_refusing_worker(
                    &mut operating.slots,
                    slot,
                    role,
                    recoveries,
                    current,
                    stopped,
                    &mut effects,
                );
                self.finish_progress(operating, progress, effects, Self::no_effects())
            }
            AssignmentRejectionOutcome::ConflictingCompletion {
                customer,
                completion,
                stopped,
            } => {
                let mut actions = Self::no_effects();
                let CustomerJob {
                    id,
                    payload,
                    customer,
                    ..
                } = customer;
                let ReleasedCustomer { binding, route } = customer.release(&mut operating.bindings);
                actions.sends.customer_outcomes = route.deliver(KeyedOutcome::ReturnedAssigned {
                    job: id,
                    binding,
                    payload,
                    reason: KeyedAssignedReturnReason::ContradictoryAssignmentSettlement,
                });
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
                    KeyedPoolState::Operating(operating) => {
                        self.begin_retirement(operating, actions)
                    }
                    state => (state, actions),
                }
            }
        }
    }

    fn begin_retirement(
        &mut self,
        operating: KeyedOperating<Role, W, Key, Job, WorkerResult, Customer>,
        mut actions: KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
    ) -> (
        KeyedPoolState<Role, W, Key, Job, WorkerResult, Customer>,
        KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
    ) {
        let KeyedOperating {
            slots,
            queues,
            mut bindings,
        } = operating;
        for (key, binding) in bindings.drain() {
            actions
                .sends
                .diagnostics
                .append(InterpreterRequests::one(self.diagnostics.action(
                    KeyedDiagnostic::from(KeyedDiagnosticCause::BindingRemoved { key, binding }),
                )));
        }

        for mut queue in queues {
            for queued in queue.drain_in_admission_order() {
                Self::return_queued(
                    queued,
                    KeyedQueuedReturnReason::PoolShutdown,
                    &mut bindings,
                    &mut actions,
                );
            }
        }

        let mut effects = SlotEffects::new();
        let (lifecycle, interrupted) = self.core.begin_drain(slots, &mut effects);
        for (
            _role,
            AssignmentShutdown {
                customer,
                stopped: _,
                completion,
            },
        ) in interrupted
        {
            let ReleasedCustomer { binding, route } = customer.customer.release(&mut bindings);
            actions
                .sends
                .customer_outcomes
                .append(route.deliver(KeyedOutcome::AssignedFailed {
                    job: customer.id,
                    binding,
                    reason: KeyedAssignedReturnReason::PoolShutdown,
                }));
            if let Some(completion) = completion {
                effects
                    .diagnostics
                    .push(SlotDiagnostic::UnexpectedCompletion(completion));
            }
        }

        self.finish_drain(lifecycle, effects, actions)
    }

    fn accept_worker_creations(
        &mut self,
        workers: RetiringWorkers<Role, W>,
        deadline: ShutdownDeadline,
        creations: behavior::CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    ) -> (
        KeyedPoolState<Role, W, Key, Job, WorkerResult, Customer>,
        KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
    ) {
        let mut effects = SlotEffects::new();
        match workers.accept_creations(deadline, creations, &mut self.core, &mut effects) {
            Ok(lifecycle) => self.finish_drain(lifecycle, effects, Self::no_effects()),
            Err((workers, deadline, creations)) => self.diagnose(
                KeyedPoolState::Retiring { workers, deadline },
                KeyedEvent::WorkerCreationsSettled(creations),
            ),
        }
    }

    fn reject_binding(
        mut command: BindingCommand<BehaviorAddr<W>, Key, Role, Replies>,
        reason: BindingRejection,
    ) -> Result<
        KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
        BindingCommand<BehaviorAddr<W>, Key, Role, Replies>,
    > {
        let Some(reply) = command.take_reply_retaining_retry() else {
            return Err(command);
        };
        Ok(Self::reply_to_binding(
            reply,
            BindingReply::Rejected { command, reason },
        ))
    }

    fn reply_to_binding(
        reply: KeyedReplySink<BehaviorAddr<W>, Key, Role, Replies>,
        settled: BindingReply<BehaviorAddr<W>, Key, Role, Replies>,
    ) -> KeyedActions<
        Role,
        W,
        Source,
        Diagnostics,
        Key,
        Job,
        WorkerResult,
        Lifecycle,
        Customer,
        Replies,
    > {
        let mut actions = Self::no_effects();
        actions.sends.binding_replies = reply.settle(settled);
        actions
    }

    fn accept_binding(
        &self,
        operating: &mut KeyedOperating<Role, W, Key, Job, WorkerResult, Customer>,
        mut command: BindingCommand<BehaviorAddr<W>, Key, Role, Replies>,
    ) -> Result<
        KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
        BindingCommand<BehaviorAddr<W>, Key, Role, Replies>,
    > {
        if !command.has_reply() {
            return Err(command);
        }
        let actual = operating.binding_expectation(command.key());
        if command.expectation() != &actual {
            return Self::reject_binding(command, BindingRejection::StaleExpectation { actual });
        }

        let target = match command.change() {
            BindingChange::Rebalance(target) => target,
            BindingChange::Unbind => {
                return match operating.bindings.remove(command.key()) {
                    Some((key, removed)) => {
                        let request = command.request();
                        let Some(reply) = command.into_reply() else {
                            unreachable!("verified command reply presence");
                        };
                        Ok(Self::reply_to_binding(
                            reply,
                            BindingReply::Unbound {
                                request,
                                key,
                                removed,
                            },
                        ))
                    }
                    None => {
                        let Some(reply) = command.take_reply_retaining_retry() else {
                            return Err(command);
                        };
                        Ok(Self::reply_to_binding(
                            reply,
                            BindingReply::AlreadyUnbound { command },
                        ))
                    }
                };
            }
        };
        let Some(slot) = operating.slots.find_role_slot(target) else {
            return Self::reject_binding(command, BindingRejection::UnknownTarget);
        };
        let member = operating.slots.slot(slot);
        if let ManagementTarget::Unavailable =
            classify_management_target(member, &self.core.recovery)
        {
            return Self::reject_binding(command, BindingRejection::TargetUnavailable);
        }
        let target = member.role_name();
        let request = command.request();
        let settled = match operating.bindings.entry(command.key().clone()) {
            BindingEntry::Vacant(vacant) => match vacant.reserve_free(target) {
                Ok(reserved) => Ok(BindingReply::Bound {
                    request,
                    current: reserved.commit().evidence,
                }),
                Err(BindingReservationRejected::CapacityExhausted(_)) => {
                    Err(BindingRejection::BindingCapacityExhausted)
                }
                Err(BindingReservationRejected::GenerationsExhausted(_)) => {
                    Err(BindingRejection::GenerationExhausted)
                }
            },
            BindingEntry::Retained(retained) if retained.role() == target.role() => {
                Ok(BindingReply::Unchanged {
                    request,
                    current: retained.into_evidence(),
                })
            }
            BindingEntry::Retained(retained) => match retained.rebind(target) {
                Some((prior, current)) => Ok(BindingReply::Rebalanced {
                    request,
                    prior,
                    current,
                }),
                None => Err(BindingRejection::GenerationExhausted),
            },
        };
        match settled {
            Ok(settled) => {
                let Some(reply) = command.into_reply() else {
                    unreachable!("verified command reply presence");
                };
                Ok(Self::reply_to_binding(reply, settled))
            }
            Err(reason) => Self::reject_binding(command, reason),
        }
    }

    fn diagnose(
        &self,
        state: KeyedPoolState<Role, W, Key, Job, WorkerResult, Customer>,
        input: KeyedEvent<
            Role,
            W,
            Key,
            Job,
            WorkerResult,
            behavior::ActionItemResult<PrepareWorkers<Source, Role, W>>,
            WorkerPreparation<Source, Role, W>,
            Customer,
            Replies,
        >,
    ) -> (
        KeyedPoolState<Role, W, Key, Job, WorkerResult, Customer>,
        KeyedActions<
            Role,
            W,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
            Customer,
            Replies,
        >,
    ) {
        let mut actions = Self::no_effects();
        actions.sends.diagnostics = InterpreterRequests::one(self.diagnostics.action(
            KeyedDiagnostic::from(KeyedDiagnosticCause::Unexpected(input)),
        ));
        (state, actions)
    }
}

impl<Role, W, Source, Selector, Diagnostics, Key, Job, WorkerResult, Lifecycle, Customer, Replies>
    Behavior
    for KeyedPool<
        Role,
        W,
        Source,
        Selector,
        Diagnostics,
        Key,
        Job,
        WorkerResult,
        Lifecycle,
        Customer,
        Replies,
    >
where
    Role: Eq + Send + Sync,
    W: Behavior + BehaviorBase + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    Selector: SelectRole<Key, Role> + Send,
    Diagnostics: DiagnosticRoute<KeyedDiagnostic<Role, W, Source, Key, Job, WorkerResult, Customer, Replies>>
        + Clone,
    Lifecycle: LifecycleRoute<PoolLifecycle<Role>, BehaviorAddr<W>> + Clone,
    Customer: CustomerSink<KeyedOutcome<Key, Role, Job, WorkerResult>>,
    Replies: ReplyChannel<BehaviorAddr<W>>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as Address>::Nonce: Send,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    Key: Clone + Eq + Hash + Send,
    Job: Send,
    WorkerResult: Send,
    Customer::Sends: behavior::SendsFor<
            KeyedEvent<
                Role,
                W,
                Key,
                Job,
                WorkerResult,
                behavior::ActionItemResult<PrepareWorkers<Source, Role, W>>,
                WorkerPreparation<Source, Role, W>,
                Customer,
                Replies,
            >,
        >,
    <KeyedReplySink<BehaviorAddr<W>, Key, Role, Replies> as ReplySink<
        BindingReply<BehaviorAddr<W>, Key, Role, Replies>,
    >>::Sends: behavior::SendsFor<
            KeyedEvent<
                Role,
                W,
                Key,
                Job,
                WorkerResult,
                behavior::ActionItemResult<PrepareWorkers<Source, Role, W>>,
                WorkerPreparation<Source, Role, W>,
                Customer,
                Replies,
            >,
        >,
    Lifecycle::Sends: behavior::SendsFor<
            KeyedEvent<
                Role,
                W,
                Key,
                Job,
                WorkerResult,
                behavior::ActionItemResult<PrepareWorkers<Source, Role, W>>,
                WorkerPreparation<Source, Role, W>,
                Customer,
                Replies,
            >,
        >,
{
    type Protocol = MessageProtocol<
        BehaviorAddr<W>,
        KeyedCommand<BehaviorAddr<W>, Key, Role, Job, WorkerResult, Customer, Replies>,
    >;
    type Event = KeyedEvent<
        Role,
        W,
        Key,
        Job,
        WorkerResult,
        behavior::ActionItemResult<PrepareWorkers<Source, Role, W>>,
        WorkerPreparation<Source, Role, W>,
        Customer,
        Replies,
    >;
    type Sends = KeyedRequests<
        InterpreterRequests<ObserveChild<W::Protocol, ChildHead>>,
        InterpreterRequests<InitializeWorker<W>>,
        Customer::Sends,
        <KeyedReplySink<BehaviorAddr<W>, Key, Role, Replies> as ReplySink<
            BindingReply<BehaviorAddr<W>, Key, Role, Replies>,
        >>::Sends,
        SourceActions<AssignWorker<W::Protocol, Job>>,
        SourceActions<PrepareWorkers<Source, Role, W>>,
        SourceActions<ScheduleAfter>,
        InterpreterRequests<ShutdownEstablished<StopOnShutdown<W>, Here>>,
        <Lifecycle as LifecycleRoute<PoolLifecycle<Role>, BehaviorAddr<W>>>::Sends,
        InterpreterRequests<
            DiagnosticAction<
                Diagnostics,
                KeyedDiagnostic<Role, W, Source, Key, Job, WorkerResult, Customer, Replies>,
            >,
        >,
    >;
    type Ph = Never;
    type Error = KeyedError;
    type Birth = Births<StopOnShutdown<W>>;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        let state = mem::replace(&mut self.state, KeyedPoolState::Stopped);
        match state.start(
            &mut self.core.creations,
            self.backlog,
            self.binding_capacity,
        ) {
            Ok((state, observations, workers)) => {
                self.state = state;
                let mut sends = KeyedRequests::empty();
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
        let state = mem::replace(&mut self.state, KeyedPoolState::Stopped);
        let (state, mut actions) = match (state, input) {
            (state, KeyedEvent::Command(User { from, message })) => {
                match (state, message.into_request()) {
                    (
                        KeyedPoolState::Operating(mut operating),
                        KeyedRequest::Submit {
                            submission,
                            key,
                            payload,
                            customer,
                            admission,
                        },
                    ) => {
                        let mut returned = Self::no_effects();
                        if operating.is_at_a_bound() {
                            self.return_every_expired(&mut operating, &mut returned);
                        }
                        let mut actions = self.accept_submission(
                            &mut operating,
                            submission,
                            key,
                            payload,
                            customer,
                            admission,
                        );
                        returned.sends.append(actions.sends);
                        actions.sends = returned.sends;
                        (KeyedPoolState::Operating(operating), actions)
                    }
                    (KeyedPoolState::Operating(mut operating), KeyedRequest::Binding(command)) => {
                        match self.accept_binding(&mut operating, command) {
                            Ok(actions) => (KeyedPoolState::Operating(operating), actions),
                            Err(command) => self.diagnose(
                                KeyedPoolState::Operating(operating),
                                KeyedEvent::Command(User::new(
                                    from,
                                    KeyedCommand::binding(command),
                                )),
                            ),
                        }
                    }
                    (KeyedPoolState::Operating(operating), KeyedRequest::Shutdown) => {
                        self.begin_retirement(operating, Actions::cont())
                    }
                    (state, request) => self.diagnose(
                        state,
                        KeyedEvent::Command(User::new(from, KeyedCommand::from_request(request))),
                    ),
                }
            }
            (
                KeyedPoolState::Operating(mut operating),
                KeyedEvent::WorkerCreationsSettled(workers),
            ) => {
                let mut effects = SlotEffects::new();
                match self
                    .core
                    .accept_creations(&mut operating.slots, workers, &mut effects)
                {
                    Ok(progress) => {
                        self.finish_progress(operating, progress, effects, Self::no_effects())
                    }
                    Err(workers) => self.diagnose(
                        KeyedPoolState::Operating(operating),
                        KeyedEvent::WorkerCreationsSettled(workers),
                    ),
                }
            }
            (KeyedPoolState::Operating(mut operating), KeyedEvent::WorkerInitialization(input)) => {
                let mut effects = SlotEffects::new();
                match self
                    .core
                    .accept_initialization(&mut operating.slots, input, &mut effects)
                {
                    Ok(progress) => {
                        self.finish_progress(operating, progress, effects, Self::no_effects())
                    }
                    Err(input) => self.diagnose(
                        KeyedPoolState::Operating(operating),
                        KeyedEvent::WorkerInitialization(input),
                    ),
                }
            }
            (KeyedPoolState::Operating(operating), KeyedEvent::AssignmentSettled(settled)) => {
                match AssignmentSettlement::from(settled) {
                    AssignmentSettlement::Delivered(receipt) => {
                        match self.accept_assignment_receipt(operating, receipt) {
                            Ok(result) => result,
                            Err((operating, receipt)) => self.diagnose(
                                KeyedPoolState::Operating(operating),
                                KeyedEvent::AssignmentSettled(SettledItem::Attempted(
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
            (KeyedPoolState::Operating(operating), KeyedEvent::WorkerCompleted(completion)) => {
                match self.accept_completion(operating, completion) {
                    Ok(result) => result,
                    Err((operating, completion)) => self.diagnose(
                        KeyedPoolState::Operating(operating),
                        KeyedEvent::WorkerCompleted(completion),
                    ),
                }
            }
            (KeyedPoolState::Operating(mut operating), KeyedEvent::WorkerStopped(stopped)) => {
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
                        KeyedPoolState::Operating(operating),
                        KeyedEvent::WorkerStopped(stopped),
                    ),
                }
            }
            (
                KeyedPoolState::Operating(mut operating),
                KeyedEvent::WorkerShutdownSettled(settlement),
            ) => {
                let mut effects = SlotEffects::new();
                match self.core.accept_worker_shutdown(
                    &mut operating.slots,
                    settlement,
                    &mut effects,
                ) {
                    Ok(progress) => {
                        self.finish_progress(operating, progress, effects, Self::no_effects())
                    }
                    Err(settlement) => self.diagnose(
                        KeyedPoolState::Operating(operating),
                        KeyedEvent::WorkerShutdownSettled(settlement),
                    ),
                }
            }
            (
                KeyedPoolState::Operating(mut operating),
                KeyedEvent::WorkerPreparationStarted(input),
            ) => {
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
                        KeyedPoolState::Operating(operating),
                        KeyedEvent::WorkerPreparationStarted(input),
                    ),
                }
            }
            (
                KeyedPoolState::Operating(mut operating),
                KeyedEvent::WorkerPreparationReturned(input),
            ) => {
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
                        KeyedPoolState::Operating(operating),
                        KeyedEvent::WorkerPreparationReturned(input),
                    ),
                }
            }
            (
                KeyedPoolState::Operating(mut operating),
                KeyedEvent::RestartScheduleSettled(input),
            ) => match DwellClock::accept_schedule(input) {
                Ok(()) => (KeyedPoolState::Operating(operating), Actions::cont()),
                Err(input) => match self.core.clock.take_refused(&input) {
                    Some(deadline) => {
                        let mut returned = Self::no_effects();
                        let KeyedOperating {
                            queues, bindings, ..
                        } = &mut operating;
                        for queue in queues {
                            Self::return_due(queue, bindings, deadline, &mut returned);
                        }
                        let (state, mut actions) = self.diagnose(
                            KeyedPoolState::Operating(operating),
                            KeyedEvent::RestartScheduleSettled(input),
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
                                KeyedPoolState::Operating(operating),
                                KeyedEvent::RestartScheduleSettled(input),
                            ),
                        }
                    }
                },
            },
            (KeyedPoolState::Operating(mut operating), KeyedEvent::RestartElapsed(elapsed)) => {
                match self.core.clock.accept_elapsed(elapsed) {
                    Ok(()) => {
                        let mut actions = Self::no_effects();
                        self.return_every_expired(&mut operating, &mut actions);
                        (KeyedPoolState::Operating(operating), actions)
                    }
                    Err(elapsed) => {
                        let mut effects = SlotEffects::new();
                        match self.core.accept_restart_timer(
                            &mut operating.slots,
                            elapsed,
                            &mut effects,
                        ) {
                            Ok(progress) => self.finish_progress(
                                operating,
                                progress,
                                effects,
                                Self::no_effects(),
                            ),
                            Err(elapsed) => self.diagnose(
                                KeyedPoolState::Operating(operating),
                                KeyedEvent::RestartElapsed(elapsed),
                            ),
                        }
                    }
                }
            }
            (KeyedPoolState::Operating(operating), KeyedEvent::Shutdown(_)) => {
                self.begin_retirement(operating, Actions::cont())
            }
            (
                KeyedPoolState::Retiring { workers, deadline },
                KeyedEvent::WorkerCreationsSettled(creations),
            ) => self.accept_worker_creations(workers, deadline, creations),
            (
                KeyedPoolState::Retiring { workers, deadline },
                KeyedEvent::WorkerStopped(stopped),
            ) => {
                let mut effects = SlotEffects::new();
                match workers.accept_worker_exit(deadline, stopped, &mut effects) {
                    Ok(lifecycle) => self.finish_drain(lifecycle, effects, Self::no_effects()),
                    Err((workers, deadline, stopped)) => self.diagnose(
                        KeyedPoolState::Retiring { workers, deadline },
                        KeyedEvent::WorkerStopped(stopped),
                    ),
                }
            }
            (
                KeyedPoolState::Retiring { workers, deadline },
                KeyedEvent::WorkerShutdownSettled(settlement),
            ) => {
                let mut effects = SlotEffects::new();
                match workers.accept_worker_shutdown(deadline, settlement, &mut effects) {
                    Ok(lifecycle) => self.finish_drain(lifecycle, effects, Self::no_effects()),
                    Err((workers, deadline, settlement)) => self.diagnose(
                        KeyedPoolState::Retiring { workers, deadline },
                        KeyedEvent::WorkerShutdownSettled(settlement),
                    ),
                }
            }
            (
                KeyedPoolState::Retiring { workers, deadline },
                KeyedEvent::WorkerInitialization(input),
            ) => {
                let mut effects = SlotEffects::new();
                match workers.accept_initialization(deadline, input, &mut effects) {
                    Ok(lifecycle) => self.finish_drain(lifecycle, effects, Self::no_effects()),
                    Err((workers, deadline, input)) => self.diagnose(
                        KeyedPoolState::Retiring { workers, deadline },
                        KeyedEvent::WorkerInitialization(input),
                    ),
                }
            }
            (
                KeyedPoolState::Retiring { workers, deadline },
                KeyedEvent::WorkerPreparationStarted(input),
            ) => {
                let mut effects = SlotEffects::new();
                match workers.accept_preparation_start(
                    deadline,
                    input,
                    &mut self.core,
                    &mut effects,
                ) {
                    Ok(lifecycle) => self.finish_drain(lifecycle, effects, Self::no_effects()),
                    Err((workers, deadline, input)) => self.diagnose(
                        KeyedPoolState::Retiring { workers, deadline },
                        KeyedEvent::WorkerPreparationStarted(input),
                    ),
                }
            }
            (
                KeyedPoolState::Retiring { workers, deadline },
                KeyedEvent::WorkerPreparationReturned(input),
            ) => {
                let mut effects = SlotEffects::new();
                match workers.accept_preparation_return(
                    deadline,
                    input,
                    &mut self.core,
                    &mut effects,
                ) {
                    Ok(lifecycle) => self.finish_drain(lifecycle, effects, Self::no_effects()),
                    Err((workers, deadline, input)) => self.diagnose(
                        KeyedPoolState::Retiring { workers, deadline },
                        KeyedEvent::WorkerPreparationReturned(input),
                    ),
                }
            }
            (
                KeyedPoolState::Retiring { workers, deadline },
                KeyedEvent::RestartScheduleSettled(settlement),
            ) => match DwellClock::accept_schedule(settlement) {
                Ok(()) => (
                    KeyedPoolState::Retiring { workers, deadline },
                    Actions::cont(),
                ),
                Err(settlement) => {
                    let mut effects = SlotEffects::new();
                    match workers.accept_schedule(deadline, settlement, &mut effects) {
                        Ok(lifecycle) => self.finish_drain(lifecycle, effects, Self::no_effects()),
                        Err((workers, deadline, settlement)) => self.diagnose(
                            KeyedPoolState::Retiring { workers, deadline },
                            KeyedEvent::RestartScheduleSettled(settlement),
                        ),
                    }
                }
            },
            (
                KeyedPoolState::Retiring { workers, deadline },
                KeyedEvent::RestartElapsed(elapsed),
            ) => match self.core.clock.accept_elapsed(elapsed) {
                Ok(()) => (
                    KeyedPoolState::Retiring { workers, deadline },
                    Actions::cont(),
                ),
                Err(elapsed) => match workers.accept_deadline(deadline, elapsed) {
                    Ok(lifecycle) => {
                        self.finish_drain(lifecycle, SlotEffects::new(), Self::no_effects())
                    }
                    Err((workers, deadline, elapsed)) => self.diagnose(
                        KeyedPoolState::Retiring { workers, deadline },
                        KeyedEvent::RestartElapsed(elapsed),
                    ),
                },
            },
            (state, input) => self.diagnose(state, input),
        };
        if let KeyedPoolState::Operating(operating) = &state
            && let Some(schedule) = self.core.clock.rearm(stamped, operating.next_deadline())
        {
            actions.sends.restart_schedules.send(schedule);
        }
        self.state = state;
        Ok(actions)
    }
}

/// The customer of one accepted job, counted in its binding's flight.
///
/// The reply route is obtained only by [`Self::release`], so no outcome can
/// reach the customer while the job still counts as work of its binding.
struct KeyedCustomer<Role, Route> {
    binding: BindingEvidence<Role>,
    route: Route,
}

/// What the outcome of one job needs after the job left the pool.
struct ReleasedCustomer<Role, Route> {
    binding: BindingEvidence<Role>,
    route: Route,
}

impl<Role, Route> KeyedCustomer<Role, Route> {
    /// Leave the pool: release this job from its binding's flight.
    fn release<Key>(self, bindings: &mut BindingTable<Key, Role>) -> ReleasedCustomer<Role, Route>
    where
        Key: Clone + Eq + Hash,
    {
        let Self { binding, route } = self;
        bindings.release(binding.generation());
        ReleasedCustomer { binding, route }
    }
}

enum AdmissionTarget {
    Assign,
    Queue,
    QueueFull,
    Unavailable,
}

enum ManagementTarget {
    Bindable,
    Unavailable,
}

/// Classify one role slot for a submission.
///
/// A worker that stopped before it was ready, or whose start failed, keeps its
/// role open only while the recovery policy may replace it.
fn classify_admission_target<Role, W, WorkerResult, Customer, Source>(
    member: &Member<Role, W, WorkerResult, Customer>,
    queue_room: Option<NonZeroUsize>,
    recovery: &PoolRecoveryState<Source>,
) -> AdmissionTarget
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    let queue_target = match queue_room {
        Some(_) => AdmissionTarget::Queue,
        None => AdmissionTarget::QueueFull,
    };
    match &member.state {
        MemberState::Creating(CreatingWorker { stopped, .. })
        | MemberState::Worker(Worker {
            phase: WorkerPhase::Initializing { stopped, .. },
            ..
        }) => match stop_eligibility(stopped.as_ref(), recovery) {
            RecoveryEligibility::Recoverable => queue_target,
            RecoveryEligibility::Ineligible => AdmissionTarget::Unavailable,
        },
        MemberState::Worker(Worker {
            phase:
                WorkerPhase::Stopping {
                    worker: StoppingWorker::Unready,
                    join,
                },
            ..
        }) => match drain_eligibility::<W, Source>(join, recovery) {
            RecoveryEligibility::Recoverable => queue_target,
            RecoveryEligibility::Ineligible => AdmissionTarget::Unavailable,
        },
        MemberState::Worker(Worker {
            phase: WorkerPhase::Idle,
            ..
        }) => AdmissionTarget::Assign,
        MemberState::Worker(Worker {
            phase: WorkerPhase::WaitingForInitialization { .. } | WorkerPhase::Busy(_),
            ..
        })
        | MemberState::Recovering(_) => queue_target,
        MemberState::Worker(Worker {
            phase:
                WorkerPhase::Stopping {
                    worker: StoppingWorker::Ready,
                    ..
                },
            ..
        })
        | MemberState::Retired => AdmissionTarget::Unavailable,
    }
}

/// Classify one role slot as the target of a binding management change.
fn classify_management_target<Role, W, WorkerResult, Customer, Source>(
    member: &Member<Role, W, WorkerResult, Customer>,
    recovery: &PoolRecoveryState<Source>,
) -> ManagementTarget
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    match &member.state {
        MemberState::Creating(CreatingWorker { stopped, .. })
        | MemberState::Worker(Worker {
            phase: WorkerPhase::Initializing { stopped, .. },
            ..
        }) => match stop_eligibility(stopped.as_ref(), recovery) {
            RecoveryEligibility::Recoverable => ManagementTarget::Bindable,
            RecoveryEligibility::Ineligible => ManagementTarget::Unavailable,
        },
        MemberState::Worker(Worker {
            phase:
                WorkerPhase::Stopping {
                    worker: StoppingWorker::Unready,
                    join,
                },
            ..
        }) => match drain_eligibility::<W, Source>(join, recovery) {
            RecoveryEligibility::Recoverable => ManagementTarget::Bindable,
            RecoveryEligibility::Ineligible => ManagementTarget::Unavailable,
        },
        MemberState::Worker(Worker {
            phase:
                WorkerPhase::WaitingForInitialization { .. } | WorkerPhase::Idle | WorkerPhase::Busy(_),
            ..
        })
        | MemberState::Recovering(_) => ManagementTarget::Bindable,
        MemberState::Worker(Worker {
            phase:
                WorkerPhase::Stopping {
                    worker: StoppingWorker::Ready,
                    ..
                },
            ..
        })
        | MemberState::Retired => ManagementTarget::Unavailable,
    }
}

fn stop_eligibility<A, Source>(
    stopped: Option<&ChildStopped<A>>,
    recovery: &PoolRecoveryState<Source>,
) -> RecoveryEligibility
where
    A: behavior::Address,
{
    stopped.map_or(RecoveryEligibility::Recoverable, |stopped| {
        recovery.eligibility(stop_kind(&stopped.outcome))
    })
}

fn drain_eligibility<W, Source>(
    join: &ShutdownJoin<W::Protocol, BehaviorAddr<W>>,
    recovery: &PoolRecoveryState<Source>,
) -> RecoveryEligibility
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    recovery.eligibility(
        join.observed_stop()
            .map_or(StopKind::Abnormal, |stopped| stop_kind(&stopped.outcome)),
    )
}
