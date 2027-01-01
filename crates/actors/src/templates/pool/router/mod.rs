//! Direct workers with per-role queues and generation-exact affinity.

use core::convert::Infallible;
use core::hash::Hash;
use core::marker::PhantomData;
use std::mem;
use std::time::Instant;

use behavior::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorAddr, BehaviorBase, Births,
    CreateChild, CreationKind, CreationSequence, Creations, EndpointAddress, Here,
    InitializationTurn, InjectEvent, InterpreterRequests, ItemSettlement, MessageProtocol, Never,
    Protocol, SendEffects, SettledItem, SourceActions, User,
};
use thiserror::Error;

use crate::composition::{LifecycleRoute, publish};
use crate::{
    DeliveryRoute, DiagnosticAction, DiagnosticDisposition, DiagnosticRoute, ObserveChild,
    ReplyRoute, ScheduleAfter, ShutdownEstablished, ShutdownRequested, StopOnShutdown,
};

use crate::lifecycle::ActorDrainPolicy;
use crate::templates::pool::assignment::{
    AcceptedJobSequence, AdmissionOrdinal, AssignedJob, AssignmentSequence, AssignmentSettlement,
    CustomerAssignment, CustomerJob,
};
use crate::templates::pool::worker as direct_worker;
use crate::templates::pool::worker::{
    Member, MemberState, RetiringWorker, StoppingWorker, Worker, WorkerPhase,
    WorkerStartupAdmission,
};
use crate::templates::pool::{
    Admission, AssignWorker, Assignment, BacklogCapacity, CustomerDelivery, DwellClock, FairQueue,
    FlowId, InterruptionPolicy, JobId, PoolLifecycle, PoolLifecycleChange, PoolRecoveryState,
    Queued, RoleChange, ShutdownSequence, SubmissionId,
};
use crate::templates::restart::RecoveryCount;
use crate::templates::roster::RoleName;
use crate::templates::worker::WorkerStartupOutcome;
use crate::worker::{
    InitializeWorker, PreparedWorker, StartWorker, StartupLimit, StartupPlan, WorkerAttempt,
    WorkerInitializationReport, WorkerStartup,
};
use crate::worker::{PrepareWorkers, WorkerPreparation, WorkerSource};

mod assignment;
mod binding;
mod config;
mod event;
mod job;
mod protocol;
mod recovery;
mod requests;
mod role;
mod selection;
mod shutdown;

pub use binding::{
    BindingCapacity, BindingEvidence, BindingExpectation, BindingGeneration, BindingRequestId,
    KeyRetentionPolicy,
};
pub use config::{Config, KeyedConstructionRejected, new};
pub use event::KeyedEvent;
pub use protocol::{
    BindingCommand, BindingRejection, BindingReply, KeyedAdmissionRejection,
    KeyedAssignedReturnReason, KeyedCommand, KeyedDiagnostic, KeyedOutcome,
    KeyedQueuedReturnReason,
};
pub use requests::KeyedRequests;
pub use selection::SelectRole;

use binding::{
    AdmissionBinding, BindingEntry, BindingReservationRejected, BindingTable, CommittedBinding,
};
use job::{KeyedCustomer, ReleasedCustomer};
use protocol::{BindingChange, KeyedRequest};
use role::{AdmissionTarget, ManagementTarget, RoleCell};

type CustomerRoute<A, Key, Role, Job, WorkerResult> =
    ReplyRoute<MessageProtocol<A, KeyedOutcome<Key, Role, Job, WorkerResult>>>;

/// One accepted job, or what the pool retains of it while a worker holds it.
type KeyedJob<Held, Role, W, Key, Job, WorkerResult> = CustomerJob<
    Held,
    KeyedCustomer<Role, CustomerRoute<BehaviorAddr<W>, Key, Role, Job, WorkerResult>>,
>;

type KeyedQueue<Role, W, Key, Job, WorkerResult> =
    FairQueue<KeyedJob<Job, Role, W, Key, Job, WorkerResult>>;

type ManagementRoute<A, Key, Role> =
    behavior::EstablishedRecipient<MessageProtocol<A, BindingReply<A, Key, Role>>>;

type KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle> = Actions<
    BehaviorAddr<W>,
    Never,
    KeyedRequests<
        InterpreterRequests<ObserveChild<<W as Behavior>::Protocol, behavior::ChildHead>>,
        InterpreterRequests<InitializeWorker<W, P>>,
        InterpreterRequests<StartWorker<W, P>>,
        InterpreterRequests<
            CustomerDelivery<
                MessageProtocol<BehaviorAddr<W>, KeyedOutcome<Key, Role, Job, WorkerResult>>,
            >,
        >,
        <ManagementRoute<BehaviorAddr<W>, Key, Role> as DeliveryRoute>::Sends,
        SourceActions<AssignWorker<<W as Behavior>::Protocol, Job>>,
        SourceActions<PrepareWorkers<Source, Role, W, P>>,
        SourceActions<ScheduleAfter>,
        InterpreterRequests<ShutdownEstablished<StopOnShutdown<W>, Here>>,
        <Lifecycle as LifecycleRoute<PoolLifecycle<Role>, BehaviorAddr<W>>>::Sends,
        InterpreterRequests<
            DiagnosticAction<
                Diagnostics,
                KeyedDiagnostic<Role, W, P, Source, Key, Job, WorkerResult>,
            >,
        >,
    >,
    Births<StopOnShutdown<W>>,
>;

type KeyedRoleCell<Role, W, P, Key, Job, WorkerResult, Policy> = RoleCell<
    Role,
    W,
    P,
    Job,
    WorkerResult,
    CustomerRoute<BehaviorAddr<W>, Key, Role, Job, WorkerResult>,
    Policy,
>;

type KeyedWorker<Role, W, P, Key, Job, WorkerResult, Policy> = Worker<
    W,
    P,
    AssignedJob<
        <Policy as InterruptionPolicy<Job>>::Retained,
        KeyedCustomer<Role, CustomerRoute<BehaviorAddr<W>, Key, Role, Job, WorkerResult>>,
        WorkerResult,
        BehaviorAddr<W>,
    >,
>;

/// Whether a startup report still leaves the worker's final report outstanding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StartupReport {
    Repeated,
    Final,
}

struct KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    Policy: InterruptionPolicy<Job>,
{
    roles: Vec<KeyedRoleCell<Role, W, P, Key, Job, WorkerResult, Policy>>,
    bindings: BindingTable<Key, Role>,
}

impl<Role, W, P, Key, Job, WorkerResult, Policy>
    KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>
where
    Role: Eq,
    W: Behavior + BehaviorBase,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
    Policy: InterruptionPolicy<Job>,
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

    /// The deadline that is reached first in any role's queue.
    fn next_deadline(&self) -> Option<Instant> {
        self.roles
            .iter()
            .filter_map(|cell| cell.queue.next_deadline())
            .min()
    }

    /// Whether some submission would find its role's queue or the binding table
    /// full.
    fn is_at_a_bound(&self) -> bool
    where
        Key: Clone + Eq + Hash,
    {
        self.bindings.vacancies().is_none()
            || self.roles.iter().any(|cell| cell.queue.room().is_none())
    }

    fn role_position(&self, role: &Role) -> Option<usize> {
        self.roles.iter().position(|cell| cell.role() == role)
    }

    fn creation_positions(
        &self,
        identities: impl IntoIterator<Item = (behavior::CreationId, CreationKind)>,
    ) -> Option<Vec<usize>> {
        direct_worker::ordered_creation_positions(
            self.roles
                .iter()
                .map(|cell| cell.member.expected_creation()),
            identities,
        )
    }

    fn worker_position(&self, worker: &WorkerAttempt) -> Option<usize> {
        self.roles
            .iter()
            .position(|cell| cell.member.worker_attempt() == Some(worker))
    }
}

enum KeyedPoolState<Role, W, P, Key, Job, WorkerResult, Policy>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    Policy: InterruptionPolicy<Job>,
{
    Constructed(Vec<PreparedWorker<Role, W, P>>),
    Operating(KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>),
    Retiring {
        workers: Vec<RetiringWorker<Role, W, P>>,
        deadline: crate::templates::drain::ShutdownDeadline,
    },
    Stopped,
    ForcedRetirement {
        #[expect(
            dead_code,
            reason = "Bombay's retirement custodian receives every unresolved worker"
        )]
        workers: Vec<RetiringWorker<Role, W, P>>,
        #[expect(
            dead_code,
            reason = "Bombay's retirement custodian receives the exact retirement reason"
        )]
        cause: crate::templates::drain::ForcedRetirementCause,
    },
}

impl<Role, W, P, Key, Job, WorkerResult, Policy>
    KeyedPoolState<Role, W, P, Key, Job, WorkerResult, Policy>
where
    Key: Clone + Eq + Hash,
    W: Behavior + BehaviorBase,
    P: StartupPlan,
    Policy: InterruptionPolicy<Job>,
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
            Vec<ObserveChild<W::Protocol, behavior::ChildHead>>,
            Creations<CreateChild<BehaviorAddr<W>, StopOnShutdown<W>>>,
        ),
        (Self, KeyedError),
    > {
        let prepared = match self {
            Self::Constructed(prepared) => prepared,
            state => return Err((state, KeyedError::InitializationUnavailable)),
        };
        let mut ids = Vec::with_capacity(prepared.len());
        for _ in 0..prepared.len() {
            let Some(id) = creations.issue() else {
                return Err((
                    Self::Constructed(prepared),
                    KeyedError::WorkerCreationsExhausted,
                ));
            };
            ids.push(id);
        }

        let mut observations = Vec::with_capacity(prepared.len());
        let mut workers = Creations::empty();
        let roles = prepared
            .into_iter()
            .zip(ids)
            .map(|(prepared, creation)| {
                let (member, worker, observation) = Member::begin(prepared, creation);
                workers.extend([worker]);
                observations.push(observation);
                RoleCell::new(member, backlog)
            })
            .collect();

        Ok((
            Self::Operating(KeyedOperating {
                roles,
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
    P,
    Source,
    Selector,
    Diagnostics,
    Key,
    Job,
    WorkerResult,
    Policy,
    Lifecycle = Infallible,
> where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    Policy: InterruptionPolicy<Job>,
{
    state: KeyedPoolState<Role, W, P, Key, Job, WorkerResult, Policy>,
    selector: Selector,
    startup: StartupLimit,
    recovery: PoolRecoveryState<Source>,
    restarts: crate::templates::restart::RestartBudget,
    backlog: BacklogCapacity,
    binding_capacity: BindingCapacity,
    interruption: PhantomData<fn() -> Policy>,
    clock: DwellClock,
    actor_drain: ActorDrainPolicy,
    diagnostics: DiagnosticDisposition<Diagnostics>,
    lifecycle: Option<Lifecycle>,
    creations: CreationSequence,
    jobs: AcceptedJobSequence,
    assignments: AssignmentSequence,
    shutdowns: ShutdownSequence,
    next_restart_timer: u64,
}

impl<Role, W, P, Source, Selector, Diagnostics, Key, Job, WorkerResult, Policy, Lifecycle>
    BehaviorBase
    for KeyedPool<
        Role,
        W,
        P,
        Source,
        Selector,
        Diagnostics,
        Key,
        Job,
        WorkerResult,
        Policy,
        Lifecycle,
    >
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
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

impl<Role, W, P, Source, Selector, Diagnostics, Key, Job, WorkerResult, Policy, Lifecycle>
    KeyedPool<Role, W, P, Source, Selector, Diagnostics, Key, Job, WorkerResult, Policy, Lifecycle>
where
    Role: Eq + Send + Sync,
    W: Behavior + BehaviorBase + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    P: StartupPlan,
    Source: WorkerSource<Role, W, P>,
    Selector: SelectRole<Key, Role>,
    Diagnostics:
        DiagnosticRoute<KeyedDiagnostic<Role, W, P, Source, Key, Job, WorkerResult>> + Clone,
    Lifecycle: LifecycleRoute<PoolLifecycle<Role>, BehaviorAddr<W>> + Clone,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as Address>::Nonce: Send,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    Key: Clone + Eq + Hash + Send,
    Job: Send,
    Policy: InterruptionPolicy<Job>,
    WorkerResult: Send,
{
    fn no_effects()
    -> KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle> {
        Actions::cont()
    }

    fn publish(
        &self,
        role: &RoleName<Role>,
        change: RoleChange,
        actions: &mut KeyedActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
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

    fn reject_submission(
        submission: SubmissionId,
        key: Key,
        payload: Job,
        customer: CustomerRoute<BehaviorAddr<W>, Key, Role, Job, WorkerResult>,
        reason: KeyedAdmissionRejection,
    ) -> KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle> {
        let mut actions = Self::no_effects();
        actions.sends.customer_outcomes = InterpreterRequests::one(CustomerDelivery::rejected(
            customer,
            KeyedOutcome::Rejected {
                submission,
                key,
                payload,
                reason,
            },
        ));
        actions
    }

    fn accept_submission(
        &mut self,
        operating: &mut KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        submission: SubmissionId,
        key: Key,
        payload: Job,
        customer: CustomerRoute<BehaviorAddr<W>, Key, Role, Job, WorkerResult>,
        admission: Admission,
    ) -> KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle> {
        let KeyedOperating { roles, bindings } = operating;
        let (position, proposed) = match bindings.entry(key) {
            BindingEntry::Retained(retained) => {
                let Some(position) = roles.iter().position(|cell| cell.role() == retained.role())
                else {
                    return Self::reject_submission(
                        submission,
                        retained.into_key(),
                        payload,
                        customer,
                        KeyedAdmissionRejection::RoleUnavailable,
                    );
                };
                match retained.reserve() {
                    Ok(proposed) => (position, proposed),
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
                let Some(position) = roles.iter().position(|cell| cell.role() == &selected) else {
                    return Self::reject_submission(
                        submission,
                        vacant.into_key(),
                        payload,
                        customer,
                        KeyedAdmissionRejection::UnknownSelectedRole,
                    );
                };
                match vacant.reserve(roles[position].member.role_name()) {
                    Ok(reserved) => (position, AdmissionBinding::Reserved(reserved)),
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

        let cell = &mut roles[position];
        let target = cell.admission_target(&self.recovery);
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

        let Some((job, admitted)) = self.jobs.issue() else {
            return Self::reject_submission(
                submission,
                proposed.reject(),
                payload,
                customer,
                KeyedAdmissionRejection::JobCorrelationExhausted,
            );
        };
        let expires_at = self.clock.deadline(admission.submitted_at);
        let mut actions = Self::no_effects();

        if self.clock.has_reached(expires_at) {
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
                bindings,
                &mut actions,
            );
            return actions;
        }

        match (target, &mut cell.member.state) {
            (
                AdmissionTarget::Assign,
                MemberState::Worker(Worker {
                    current,
                    phase: phase @ WorkerPhase::Idle,
                }),
            ) => {
                let retained = Policy::retain(&payload);
                let (correlation, assignment) =
                    match self.assignments.assign(&current.attempt, payload) {
                        Ok(assigned) => assigned,
                        Err(payload) => {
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
                    retained,
                    customer,
                    &mut actions,
                );
                *phase = WorkerPhase::Busy(AssignedJob::new(accepted, correlation));
                actions.sends.worker_assignments.send(request);
            }
            (AdmissionTarget::Queue, _) => {
                let Some(vacancy) = cell.queue.vacancy() else {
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
            (
                AdmissionTarget::Assign | AdmissionTarget::QueueFull | AdmissionTarget::Unavailable,
                _,
            ) => {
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

    /// Commit the binding of one accepted job, report an eviction made for it,
    /// and tell its customer. `held` is what the pool keeps of the job.
    fn accept_job<Held>(
        &self,
        proposed: AdmissionBinding<'_, Key, Role>,
        submission: SubmissionId,
        id: JobId,
        admitted: AdmissionOrdinal,
        expires_at: Option<Instant>,
        held: Held,
        route: CustomerRoute<BehaviorAddr<W>, Key, Role, Job, WorkerResult>,
        actions: &mut KeyedActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
        >,
    ) -> KeyedJob<Held, Role, W, Key, Job, WorkerResult> {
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
            .append(InterpreterRequests::one(CustomerDelivery::outcome(
                route.clone(),
                KeyedOutcome::Accepted {
                    submission,
                    job: id.clone(),
                    binding: evidence.clone(),
                },
            )));
        CustomerJob {
            id,
            admitted,
            flow: FlowId::new(evidence.generation().get()),
            expires_at,
            payload: held,
            customer: KeyedCustomer::new(evidence, route),
        }
    }

    /// Return one job that no worker holds to its customer.
    fn return_queued(
        queued: KeyedJob<Job, Role, W, Key, Job, WorkerResult>,
        reason: KeyedQueuedReturnReason,
        bindings: &mut BindingTable<Key, Role>,
        actions: &mut KeyedActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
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
            .append(InterpreterRequests::one(CustomerDelivery::outcome(
                route,
                KeyedOutcome::ReturnedQueued {
                    job: id,
                    binding,
                    payload,
                    reason,
                },
            )));
    }

    /// Return every job of one role's queue whose deadline the pool has seen
    /// pass.
    fn return_expired(
        &self,
        queue: &mut KeyedQueue<Role, W, Key, Job, WorkerResult>,
        bindings: &mut BindingTable<Key, Role>,
        actions: &mut KeyedActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
        >,
    ) {
        if let Some(now) = self.clock.latest() {
            Self::return_due(queue, bindings, now, actions);
        }
    }

    /// Return every job of one role's queue whose deadline is at or before
    /// `deadline`.
    fn return_due(
        queue: &mut KeyedQueue<Role, W, Key, Job, WorkerResult>,
        bindings: &mut BindingTable<Key, Role>,
        deadline: Instant,
        actions: &mut KeyedActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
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

    /// Return every job of any role's queue whose deadline the pool has seen
    /// pass.
    fn return_every_expired(
        &self,
        operating: &mut KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        actions: &mut KeyedActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
        >,
    ) {
        let KeyedOperating { roles, bindings } = operating;
        for cell in roles {
            self.return_expired(&mut cell.queue, bindings, actions);
        }
    }

    fn fill_role(
        &mut self,
        operating: &mut KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        position: usize,
        actions: &mut KeyedActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
        >,
    ) {
        let KeyedOperating { roles, bindings } = operating;
        let Some(cell) = roles.get_mut(position) else {
            return;
        };
        let MemberState::Worker(Worker {
            current,
            phase: phase @ WorkerPhase::Idle,
        }) = &mut cell.member.state
        else {
            return;
        };
        self.return_expired(&mut cell.queue, bindings, actions);
        let Some(Queued { item, .. }) = cell.queue.pop() else {
            return;
        };
        match self
            .assignments
            .assign_customer::<Policy, _, _>(&current.attempt, item)
        {
            Ok(CustomerAssignment {
                customer,
                correlation,
                assignment,
            }) => {
                let request = AssignWorker::new(current.recipient(), &correlation, assignment);
                *phase = WorkerPhase::Busy(AssignedJob::new(customer, correlation));
                actions.sends.worker_assignments.send(request);
            }
            Err(unassigned) => Self::return_queued(
                unassigned,
                KeyedQueuedReturnReason::AssignmentCorrelationExhausted,
                bindings,
                actions,
            ),
        }
    }

    fn authorize_waiting(
        &mut self,
        operating: &mut KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        actions: &mut KeyedActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
        >,
    ) {
        let occupied = operating
            .roles
            .iter()
            .filter_map(|cell| match &cell.member.state {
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
                .roles
                .iter()
                .enumerate()
                .find_map(|(position, cell)| match &cell.member.state {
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
            let RoleCell { member, queue } = operating.roles.remove(position);
            match member.authorize_startup() {
                Ok((member, request)) => {
                    operating.roles.insert(position, RoleCell { member, queue });
                    actions
                        .sends
                        .worker_startups
                        .append(InterpreterRequests::one(request));
                }
                Err(member) => {
                    operating.roles.insert(position, RoleCell { member, queue });
                    return;
                }
            }
        }
    }

    fn accept_initialization(
        &mut self,
        mut operating: KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        input: WorkerInitializationReport<W, P>,
    ) -> Result<
        (
            KeyedPoolState<Role, W, P, Key, Job, WorkerResult, Policy>,
            KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle>,
        ),
        (
            KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
            WorkerInitializationReport<W, P>,
        ),
    > {
        let Some(position) = operating.worker_position(input.worker()) else {
            return Err((operating, input));
        };
        let RoleCell { member, queue } = operating.roles.remove(position);
        match member.admit_initialization(input) {
            Ok(member) => {
                operating.roles.insert(position, RoleCell { member, queue });
                let mut actions = Actions::cont();
                self.authorize_waiting(&mut operating, &mut actions);
                Ok((KeyedPoolState::Operating(operating), actions))
            }
            Err((member, input)) => self.accept_failed_initialization(
                operating,
                position,
                RoleCell { member, queue },
                input,
            ),
        }
    }

    /// Settle an initialization report that did not make its worker ready to
    /// start, or that returned after the worker had already stopped.
    fn accept_failed_initialization(
        &mut self,
        mut operating: KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        position: usize,
        cell: KeyedRoleCell<Role, W, P, Key, Job, WorkerResult, Policy>,
        input: WorkerInitializationReport<W, P>,
    ) -> Result<
        (
            KeyedPoolState<Role, W, P, Key, Job, WorkerResult, Policy>,
            KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle>,
        ),
        (
            KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
            WorkerInitializationReport<W, P>,
        ),
    > {
        let RoleCell {
            member:
                Member {
                    role,
                    recoveries,
                    state,
                },
            queue,
        } = cell;
        let (current, initialization, stopped) = match state {
            MemberState::Worker(Worker {
                current,
                phase:
                    WorkerPhase::Initializing {
                        initialization,
                        stopped,
                    },
            }) => (current, initialization, stopped),
            state => {
                operating.roles.insert(
                    position,
                    RoleCell {
                        member: Member {
                            role,
                            recoveries,
                            state,
                        },
                        queue,
                    },
                );
                return Err((operating, input));
            }
        };
        let mut actions = Self::no_effects();
        match (stopped, input) {
            (
                None,
                WorkerInitializationReport::Stopped {
                    startup, stopped, ..
                },
            ) if stopped.child == current.attempt.creation() => {
                actions.sends.diagnostics.append(InterpreterRequests::one(
                    self.diagnostics.action(KeyedDiagnostic::from(
                        protocol::KeyedDiagnosticCause::UnusedStartup {
                            role: role.clone(),
                            permit: None,
                            startup,
                        },
                    )),
                ));
                Ok(self.recover_unready_worker(
                    operating,
                    position,
                    role,
                    recoveries,
                    current.attempt,
                    stopped,
                    queue,
                    actions,
                ))
            }
            (Some(stopped), returned) => {
                actions.sends.diagnostics.append(InterpreterRequests::one(
                    self.diagnostics.action(KeyedDiagnostic::from(
                        protocol::KeyedDiagnosticCause::Unexpected(
                            KeyedEvent::WorkerInitialization(returned),
                        ),
                    )),
                ));
                Ok(self.recover_unready_worker(
                    operating,
                    position,
                    role,
                    recoveries,
                    current.attempt,
                    stopped,
                    queue,
                    actions,
                ))
            }
            (None, returned @ WorkerInitializationReport::EffectsRejected { .. }) => {
                actions.sends.diagnostics.append(InterpreterRequests::one(
                    self.diagnostics.action(KeyedDiagnostic::from(
                        protocol::KeyedDiagnosticCause::Unexpected(
                            KeyedEvent::WorkerInitialization(returned),
                        ),
                    )),
                ));
                Ok(self.stop_unready_worker(
                    operating,
                    position,
                    role,
                    recoveries,
                    Worker {
                        current,
                        phase: WorkerPhase::Initializing {
                            initialization,
                            stopped: None,
                        },
                    },
                    queue,
                    actions,
                ))
            }
            (None, input) => {
                operating.roles.insert(
                    position,
                    RoleCell {
                        member: Member {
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
                        queue,
                    },
                );
                Err((operating, input))
            }
        }
    }

    /// Reserve one shutdown identity for a single worker.
    fn issue_shutdown(&mut self) -> Option<crate::ShutdownId> {
        self.shutdowns
            .reserve(1)
            .and_then(|reserved| reserved.into_iter().next())
    }

    /// Shut down an installed worker whose start failed.
    ///
    /// The role recovers or retires only after both the shutdown settlement and
    /// the exact stop return. A role that cannot recover returns its jobs and
    /// bindings now. A startup slot is free at once.
    fn stop_unready_worker(
        &mut self,
        mut operating: KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        position: usize,
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        worker: KeyedWorker<Role, W, P, Key, Job, WorkerResult, Policy>,
        queue: KeyedQueue<Role, W, Key, Job, WorkerResult>,
        actions: KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle>,
    ) -> (
        KeyedPoolState<Role, W, P, Key, Job, WorkerResult, Policy>,
        KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle>,
    ) {
        let Some(shutdown) = self.issue_shutdown() else {
            operating.roles.insert(
                position,
                RoleCell {
                    member: Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(worker),
                    },
                    queue,
                },
            );
            return self.begin_retirement(operating, actions);
        };
        let (mut operating, mut actions) = self.quarantine_worker(
            operating,
            position,
            role,
            recoveries,
            worker.current,
            StoppingWorker::Unready,
            shutdown,
            queue,
            actions,
        );
        self.close_unrecoverable_role(&mut operating, position, &mut actions);
        self.authorize_waiting(&mut operating, &mut actions);
        (KeyedPoolState::Operating(operating), actions)
    }

    fn accept_startup(
        &mut self,
        mut operating: KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        input: WorkerStartup<W, P>,
    ) -> Result<
        (
            KeyedPoolState<Role, W, P, Key, Job, WorkerResult, Policy>,
            KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle>,
        ),
        (
            KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
            WorkerStartup<W, P>,
        ),
    > {
        let Some(position) = operating.worker_position(&input.worker()) else {
            return Err((operating, input));
        };
        let RoleCell { member, queue } = operating.roles.remove(position);
        match member.admit_startup(input) {
            Ok(admission) => {
                let mut actions = Actions::cont();
                match admission {
                    WorkerStartupAdmission::Ready { member, recovery } => {
                        if let Some(recovery) = recovery {
                            self.publish(
                                &member.role,
                                RoleChange::Restarted { recovery },
                                &mut actions,
                            );
                        }
                        operating.roles.insert(position, RoleCell { member, queue });
                        self.fill_role(&mut operating, position, &mut actions);
                    }
                    WorkerStartupAdmission::Starting(member) => {
                        operating.roles.insert(position, RoleCell { member, queue });
                    }
                }
                self.authorize_waiting(&mut operating, &mut actions);
                Ok((KeyedPoolState::Operating(operating), actions))
            }
            Err((member, input)) => {
                self.accept_failed_startup(operating, position, RoleCell { member, queue }, input)
            }
        }
    }

    /// Settle a startup report that did not make its worker ready, or that
    /// returned after the worker had already stopped.
    fn accept_failed_startup(
        &mut self,
        mut operating: KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        position: usize,
        cell: KeyedRoleCell<Role, W, P, Key, Job, WorkerResult, Policy>,
        input: WorkerStartup<W, P>,
    ) -> Result<
        (
            KeyedPoolState<Role, W, P, Key, Job, WorkerResult, Policy>,
            KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle>,
        ),
        (
            KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
            WorkerStartup<W, P>,
        ),
    > {
        let RoleCell {
            member:
                Member {
                    role,
                    recoveries,
                    state,
                },
            queue,
        } = cell;
        let Worker { current, phase } = match state {
            MemberState::Worker(worker) if worker.startup() == Some(input.attempt()) => worker,
            state => {
                operating.roles.insert(
                    position,
                    RoleCell {
                        member: Member {
                            role,
                            recoveries,
                            state,
                        },
                        queue,
                    },
                );
                return Err((operating, input));
            }
        };
        let (worker, startup, outcome) = input.into_parts();
        let report = match &outcome {
            WorkerStartupOutcome::Started => StartupReport::Repeated,
            WorkerStartupOutcome::StartRejected { .. }
            | WorkerStartupOutcome::Ready { .. }
            | WorkerStartupOutcome::Rejected(_) => StartupReport::Final,
        };
        let mut actions = Self::no_effects();
        actions
            .sends
            .diagnostics
            .append(InterpreterRequests::one(self.diagnostics.action(
                KeyedDiagnostic::from(protocol::KeyedDiagnosticCause::WorkerStartupReturned {
                    role: role.clone(),
                    worker,
                    startup,
                    outcome,
                }),
            )));
        match (report, phase) {
            (
                StartupReport::Final,
                WorkerPhase::StartupRequested {
                    stopped: Some(stopped),
                    ..
                }
                | WorkerPhase::Starting {
                    stopped: Some(stopped),
                    ..
                },
            ) => Ok(self.recover_unready_worker(
                operating,
                position,
                role,
                recoveries,
                current.attempt,
                stopped,
                queue,
                actions,
            )),
            (StartupReport::Final, phase) => Ok(self.stop_unready_worker(
                operating,
                position,
                role,
                recoveries,
                Worker { current, phase },
                queue,
                actions,
            )),
            (StartupReport::Repeated, phase) => {
                operating.roles.insert(
                    position,
                    RoleCell {
                        member: Member {
                            role,
                            recoveries,
                            state: MemberState::Worker(Worker { current, phase }),
                        },
                        queue,
                    },
                );
                Ok((KeyedPoolState::Operating(operating), actions))
            }
        }
    }

    fn reject_binding(
        command: BindingCommand<BehaviorAddr<W>, Key, Role>,
        reason: BindingRejection,
    ) -> KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle> {
        let target = command.reply().clone();
        Self::reply_to_binding(target, BindingReply::Rejected { command, reason })
    }

    fn reply_to_binding(
        reply: ManagementRoute<BehaviorAddr<W>, Key, Role>,
        settled: BindingReply<BehaviorAddr<W>, Key, Role>,
    ) -> KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle> {
        let mut actions = Self::no_effects();
        actions.sends.binding_replies = reply.deliver(settled);
        actions
    }

    fn accept_binding(
        &self,
        operating: &mut KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        command: BindingCommand<BehaviorAddr<W>, Key, Role>,
    ) -> KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle> {
        let actual = operating.binding_expectation(command.key());
        if command.expectation() != &actual {
            return Self::reject_binding(command, BindingRejection::StaleExpectation { actual });
        }

        let target = match command.change() {
            BindingChange::Rebalance(target) => target,
            BindingChange::Unbind => {
                let reply = command.reply().clone();
                let settled = match operating.bindings.remove(command.key()) {
                    Some((key, removed)) => BindingReply::Unbound {
                        request: command.request(),
                        key,
                        removed,
                    },
                    None => BindingReply::AlreadyUnbound { command },
                };
                return Self::reply_to_binding(reply, settled);
            }
        };
        let Some(position) = operating.role_position(target) else {
            return Self::reject_binding(command, BindingRejection::UnknownTarget);
        };
        let cell = &operating.roles[position];
        if let ManagementTarget::Unavailable = cell.management_target(&self.recovery) {
            return Self::reject_binding(command, BindingRejection::TargetUnavailable);
        }
        let target = cell.member.role_name();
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
            Ok(settled) => Self::reply_to_binding(command.reply().clone(), settled),
            Err(reason) => Self::reject_binding(command, reason),
        }
    }

    fn diagnose(
        &self,
        state: KeyedPoolState<Role, W, P, Key, Job, WorkerResult, Policy>,
        input: KeyedEvent<
            Role,
            W,
            P,
            Key,
            Job,
            WorkerResult,
            behavior::ActionItemResult<PrepareWorkers<Source, Role, W, P>>,
            WorkerPreparation<Source, Role, W, P>,
        >,
    ) -> (
        KeyedPoolState<Role, W, P, Key, Job, WorkerResult, Policy>,
        KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle>,
    ) {
        let mut actions = Self::no_effects();
        actions.sends.diagnostics = InterpreterRequests::one(self.diagnostics.action(
            KeyedDiagnostic::from(protocol::KeyedDiagnosticCause::Unexpected(input)),
        ));
        (state, actions)
    }
}

impl<Role, W, P, Source, Selector, Diagnostics, Key, Job, WorkerResult, Policy, Lifecycle> Behavior
    for KeyedPool<
        Role,
        W,
        P,
        Source,
        Selector,
        Diagnostics,
        Key,
        Job,
        WorkerResult,
        Policy,
        Lifecycle,
    >
where
    Role: Eq + Send + Sync,
    W: Behavior + BehaviorBase + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    P: StartupPlan,
    Source: WorkerSource<Role, W, P>,
    Selector: SelectRole<Key, Role> + Send,
    Diagnostics:
        DiagnosticRoute<KeyedDiagnostic<Role, W, P, Source, Key, Job, WorkerResult>> + Clone,
    Lifecycle: LifecycleRoute<PoolLifecycle<Role>, BehaviorAddr<W>> + Clone,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as Address>::Nonce: Send,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    Key: Clone + Eq + Hash + Send,
    Job: Send,
    Policy: InterruptionPolicy<Job>,
    WorkerResult: Send,
    Lifecycle::Sends: behavior::SendsFor<
            KeyedEvent<
                Role,
                W,
                P,
                Key,
                Job,
                WorkerResult,
                behavior::ActionItemResult<PrepareWorkers<Source, Role, W, P>>,
                WorkerPreparation<Source, Role, W, P>,
            >,
        >,
{
    type Protocol = MessageProtocol<
        BehaviorAddr<W>,
        KeyedCommand<BehaviorAddr<W>, Key, Role, Job, WorkerResult>,
    >;
    type Event = KeyedEvent<
        Role,
        W,
        P,
        Key,
        Job,
        WorkerResult,
        behavior::ActionItemResult<PrepareWorkers<Source, Role, W, P>>,
        WorkerPreparation<Source, Role, W, P>,
    >;
    type Sends = KeyedRequests<
        InterpreterRequests<ObserveChild<W::Protocol, behavior::ChildHead>>,
        InterpreterRequests<InitializeWorker<W, P>>,
        InterpreterRequests<StartWorker<W, P>>,
        InterpreterRequests<
            CustomerDelivery<
                MessageProtocol<BehaviorAddr<W>, KeyedOutcome<Key, Role, Job, WorkerResult>>,
            >,
        >,
        <ManagementRoute<BehaviorAddr<W>, Key, Role> as DeliveryRoute>::Sends,
        SourceActions<AssignWorker<W::Protocol, Job>>,
        SourceActions<PrepareWorkers<Source, Role, W, P>>,
        SourceActions<ScheduleAfter>,
        InterpreterRequests<ShutdownEstablished<StopOnShutdown<W>, Here>>,
        <Lifecycle as LifecycleRoute<PoolLifecycle<Role>, BehaviorAddr<W>>>::Sends,
        InterpreterRequests<
            DiagnosticAction<
                Diagnostics,
                KeyedDiagnostic<Role, W, P, Source, Key, Job, WorkerResult>,
            >,
        >,
    >;
    type Ph = Never;
    type Error = KeyedError;
    type Birth = Births<StopOnShutdown<W>>;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        let state = mem::replace(&mut self.state, KeyedPoolState::Stopped);
        match state.start(&mut self.creations, self.backlog, self.binding_capacity) {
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
            self.clock.show(at);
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
                        // An expired job must not cost this submission its place
                        // or its binding. With room for both, it leaves at the
                        // next dequeue or timer.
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
                        let actions = self.accept_binding(&mut operating, command);
                        (KeyedPoolState::Operating(operating), actions)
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
            (KeyedPoolState::Operating(operating), KeyedEvent::WorkerCreationsSettled(workers)) => {
                match self.accept_creations(operating, workers) {
                    Ok(admission) => admission,
                    Err((operating, workers)) => self.diagnose(
                        KeyedPoolState::Operating(operating),
                        KeyedEvent::WorkerCreationsSettled(workers),
                    ),
                }
            }
            (KeyedPoolState::Operating(operating), KeyedEvent::WorkerInitialization(input)) => {
                match self.accept_initialization(operating, input) {
                    Ok(result) => result,
                    Err((operating, input)) => self.diagnose(
                        KeyedPoolState::Operating(operating),
                        KeyedEvent::WorkerInitialization(input),
                    ),
                }
            }
            (KeyedPoolState::Operating(operating), KeyedEvent::WorkerStartupReported(input)) => {
                match self.accept_startup(operating, input) {
                    Ok(result) => result,
                    Err((operating, input)) => self.diagnose(
                        KeyedPoolState::Operating(operating),
                        KeyedEvent::WorkerStartupReported(input),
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
            (KeyedPoolState::Operating(operating), KeyedEvent::WorkerStopped(stopped)) => {
                match self.accept_worker_stop(operating, stopped) {
                    Ok(result) => result,
                    Err((operating, stopped)) => self.diagnose(
                        KeyedPoolState::Operating(operating),
                        KeyedEvent::WorkerStopped(stopped),
                    ),
                }
            }
            (
                KeyedPoolState::Operating(operating),
                KeyedEvent::WorkerShutdownSettled(settlement),
            ) => match self.accept_quarantine_shutdown(operating, settlement) {
                Ok(result) => result,
                Err((operating, settlement)) => self.diagnose(
                    KeyedPoolState::Operating(operating),
                    KeyedEvent::WorkerShutdownSettled(settlement),
                ),
            },
            (KeyedPoolState::Operating(operating), KeyedEvent::WorkerPreparationStarted(input)) => {
                match self.accept_worker_preparation_start(operating, input) {
                    Ok(result) => result,
                    Err((operating, input)) => self.diagnose(
                        KeyedPoolState::Operating(operating),
                        KeyedEvent::WorkerPreparationStarted(input),
                    ),
                }
            }
            (
                KeyedPoolState::Operating(operating),
                KeyedEvent::WorkerPreparationReturned(input),
            ) => match self.accept_worker_preparation_return(operating, input) {
                Ok(result) => result,
                Err((operating, input)) => self.diagnose(
                    KeyedPoolState::Operating(operating),
                    KeyedEvent::WorkerPreparationReturned(input),
                ),
            },
            (
                KeyedPoolState::Operating(mut operating),
                KeyedEvent::RestartScheduleSettled(input),
            ) => match DwellClock::accept_schedule(input) {
                Ok(()) => (KeyedPoolState::Operating(operating), Actions::cont()),
                Err(input) => match self.clock.take_refused(&input) {
                    Some(deadline) => {
                        let mut returned = Self::no_effects();
                        let KeyedOperating { roles, bindings } = &mut operating;
                        for cell in roles {
                            Self::return_due(&mut cell.queue, bindings, deadline, &mut returned);
                        }
                        let (state, mut actions) = self.diagnose(
                            KeyedPoolState::Operating(operating),
                            KeyedEvent::RestartScheduleSettled(input),
                        );
                        actions.sends.append(returned.sends);
                        (state, actions)
                    }
                    None => match self.accept_restart_schedule(operating, input) {
                        Ok(result) => result,
                        Err((operating, input)) => self.diagnose(
                            KeyedPoolState::Operating(operating),
                            KeyedEvent::RestartScheduleSettled(input),
                        ),
                    },
                },
            },
            (KeyedPoolState::Operating(mut operating), KeyedEvent::RestartElapsed(elapsed)) => {
                match self.clock.accept_elapsed(elapsed) {
                    Ok(()) => {
                        let mut actions = Self::no_effects();
                        self.return_every_expired(&mut operating, &mut actions);
                        (KeyedPoolState::Operating(operating), actions)
                    }
                    Err(elapsed) => match self.accept_restart_timer(operating, elapsed) {
                        Ok(result) => result,
                        Err((operating, elapsed)) => self.diagnose(
                            KeyedPoolState::Operating(operating),
                            KeyedEvent::RestartElapsed(elapsed),
                        ),
                    },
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
            ) => self.accept_worker_exit(workers, deadline, stopped),
            (
                KeyedPoolState::Retiring { workers, deadline },
                KeyedEvent::WorkerShutdownSettled(settlement),
            ) => self.accept_worker_shutdown(workers, deadline, settlement),
            (
                KeyedPoolState::Retiring { workers, deadline },
                KeyedEvent::WorkerInitialization(input),
            ) => self.accept_worker_initialization(workers, deadline, input),
            (
                KeyedPoolState::Retiring { workers, deadline },
                KeyedEvent::WorkerStartupReported(input),
            ) => self.accept_worker_startup(workers, deadline, input),
            (
                KeyedPoolState::Retiring { workers, deadline },
                KeyedEvent::WorkerPreparationStarted(input),
            ) => self.accept_retired_preparation_start(workers, deadline, input),
            (
                KeyedPoolState::Retiring { workers, deadline },
                KeyedEvent::WorkerPreparationReturned(input),
            ) => self.accept_retired_preparation_return(workers, deadline, input),
            (
                KeyedPoolState::Retiring { workers, deadline },
                KeyedEvent::RestartScheduleSettled(settlement),
            ) => match DwellClock::accept_schedule(settlement) {
                Ok(()) => (
                    KeyedPoolState::Retiring { workers, deadline },
                    Actions::cont(),
                ),
                Err(settlement) => self.accept_retirement_schedule(workers, deadline, settlement),
            },
            (
                KeyedPoolState::Retiring { workers, deadline },
                KeyedEvent::RestartElapsed(elapsed),
            ) => match self.clock.accept_elapsed(elapsed) {
                Ok(()) => (
                    KeyedPoolState::Retiring { workers, deadline },
                    Actions::cont(),
                ),
                Err(elapsed) => self.accept_deadline(workers, deadline, elapsed),
            },
            (state, input) => self.diagnose(state, input),
        };
        if let KeyedPoolState::Operating(operating) = &state
            && let Some(schedule) = self.clock.rearm(stamped, operating.next_deadline())
        {
            actions.sends.restart_schedules.send(schedule);
        }
        self.state = state;
        Ok(actions)
    }
}
