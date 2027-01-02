//! Worker capacities, role rosters, restart windows, and shared start contracts.

use core::num::{NonZeroU64, NonZeroUsize};
use core::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use behavior::{
    Actions, Behavior, BehaviorAddr, ChildCreationOutcome, CreationId, CreationKind,
    CreationRejection, EndpointAddress, EstablishedActor, EstablishedRecipient, Here,
    InterpreterFault, InterpreterRequest, ItemSettlement, Never, OwnedItem, ReturnsToEmitter,
    RoutedCreation, SettledItem,
};
use thiserror::Error;

use crate::{ChildStopped, Exit, StopOnShutdown, TerminalOutcome};

mod preparation;
mod restart;

#[cfg(test)]
pub(crate) use restart::RecoveryProposal;
pub(crate) use restart::{
    RecoveryCount, RecoveryOrdinal, RecoveryRelease, RestartAdmission, RestartBudget,
    RestartDenial, admit_restart,
};
pub use restart::{
    RestartLimit, RestartRelease, RestartReleaseError, RestartReleaseFailure, RestartWindowVerdict,
    SlidingRestartWindow,
};

pub use preparation::{
    PendingWorkerPreparation, PrepareWorkers, StartingWorkerPreparation, WorkerPreparation,
    WorkerPreparationStarted, WorkerSource,
};
pub(crate) use preparation::{
    PreparationTicket, WorkerPreparationExpectation, WorkerPreparationOutcome,
    preparation_start_ticket,
};

static NEXT_WORKER_PROVENANCE: AtomicU64 = AtomicU64::new(1);

/// Private unforgeable capability provenance shared across worker attempts,
/// initialization attempts, and worker-preparation tickets.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct WorkerProvenance(NonZeroU64);

impl WorkerProvenance {
    fn issue_from(counter: &AtomicU64) -> Self {
        // Memory ordering: `Relaxed` RMW is sufficient because `WorkerProvenance`
        // publishes no shared memory state; it requires only global uniqueness of
        // each issued `NonZeroU64` capability token across threads.
        let issued = counter
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .unwrap_or_else(|_| panic!("worker provenance counter exhausted"));
        let Some(provenance) = NonZeroU64::new(issued) else {
            panic!("worker provenance counter wrapped to zero");
        };
        Self(provenance)
    }

    fn issue() -> Self {
        Self::issue_from(&NEXT_WORKER_PROVENANCE)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StopKind {
    Normal,
    Abnormal,
}

pub(crate) const fn stop_kind<A>(outcome: &TerminalOutcome<A>) -> StopKind
where
    A: behavior::Address,
{
    match outcome {
        Ok(Exit::Normal | Exit::Collected) => StopKind::Normal,
        Ok(Exit::LinkDied(_) | Exit::SupervisionFailed(_)) | Err(_) => StopKind::Abnormal,
    }
}

/// Initialization actions retained together with an uncommitted worker.
#[doc(hidden)]
pub type HostedInitialization<W> = Actions<
    BehaviorAddr<W>,
    <W as Behavior>::Ph,
    <StopOnShutdown<W> as Behavior>::Sends,
    <W as Behavior>::Birth,
>;

/// An uncommitted worker returned together with initialization actions that
/// the host rejected before interpreting.
#[must_use = "a rejected worker and its initialization actions require custody"]
pub struct WorkerRecovery<W>
where
    W: Behavior,
{
    worker: W,
    initialization: HostedInitialization<W>,
}

impl<W> WorkerRecovery<W>
where
    W: Behavior,
    StopOnShutdown<W>: Behavior<Protocol = W::Protocol, Ph = W::Ph, Birth = W::Birth>,
{
    pub(crate) const fn new(worker: W, initialization: HostedInitialization<W>) -> Self {
        Self {
            worker,
            initialization,
        }
    }

    /// Transfer both affine values to Bombay's terminal custodian.
    #[must_use]
    pub fn into_retirement(self) -> (W, HostedInitialization<W>) {
        (self.worker, self.initialization)
    }
}

impl<W> core::fmt::Debug for WorkerRecovery<W>
where
    W: Behavior,
    StopOnShutdown<W>: Behavior<Protocol = W::Protocol, Ph = W::Ph, Birth = W::Birth>,
{
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_struct("WorkerRecovery")
            .finish_non_exhaustive()
    }
}

/// Complete rejection returned by one worker-creation attempt.
pub enum WorkerCreationRejection<W>
where
    W: Behavior,
{
    /// Creation did not commit and no worker definition survived for return.
    Unavailable { id: CreationId, kind: CreationKind },
    /// Bombay could not route the creator's child creation.
    NamespaceExhausted { worker: W },
    /// The worker's pure initialization transition rejected.
    WorkerRejected { worker: W, error: W::Error },
    /// The worker's pure initialization panicked before host commitment.
    WorkerPanicked { worker: W },
    /// Host establishment rejected after initialization produced actions.
    HostRejected {
        recovery: WorkerRecovery<W>,
        reason: CreationRejection,
    },
    /// The creation capability lawfully rejected and returned the worker.
    CreationRejected {
        worker: W,
        reason: CreationRejection,
    },
    /// The interpreter violated its creation contract and returned the worker.
    InterpreterCorrupt { worker: W, fault: InterpreterFault },
    /// Product traversal stopped before attempting this worker creation.
    InterpretationSkipped { worker: W },
}

impl<W> core::fmt::Debug for WorkerCreationRejection<W>
where
    W: Behavior,
    W::Error: core::fmt::Debug,
{
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Unavailable { id, kind } => formatter
                .debug_struct("Unavailable")
                .field("id", id)
                .field("kind", kind)
                .finish(),
            Self::NamespaceExhausted { .. } => formatter
                .debug_struct("NamespaceExhausted")
                .finish_non_exhaustive(),
            Self::WorkerRejected { error, .. } => formatter
                .debug_struct("WorkerRejected")
                .field("error", error)
                .finish_non_exhaustive(),
            Self::WorkerPanicked { .. } => formatter
                .debug_struct("WorkerPanicked")
                .finish_non_exhaustive(),
            Self::HostRejected { reason, .. } => formatter
                .debug_struct("HostRejected")
                .field("reason", reason)
                .finish_non_exhaustive(),
            Self::CreationRejected { reason, .. } => formatter
                .debug_struct("CreationRejected")
                .field("reason", reason)
                .finish_non_exhaustive(),
            Self::InterpreterCorrupt { fault, .. } => formatter
                .debug_struct("InterpreterCorrupt")
                .field("fault", fault)
                .finish_non_exhaustive(),
            Self::InterpretationSkipped { .. } => formatter
                .debug_struct("InterpretationSkipped")
                .finish_non_exhaustive(),
        }
    }
}

use crate::protocol::ChildCreationSettlement;

pub(crate) enum WorkerCreationOutcome<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>: Behavior<Protocol = W::Protocol>,
{
    Established(EstablishedActor<StopOnShutdown<W>>),
    Rejected(WorkerCreationRejection<W>),
}

pub(crate) fn settle_worker_creation<W>(
    settlement: ChildCreationSettlement<BehaviorAddr<W>, StopOnShutdown<W>>,
) -> WorkerCreationOutcome<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
{
    match settlement {
        SettledItem::Attempted(ItemSettlement::Accepted(created)) => match created {
            ChildCreationOutcome::Unavailable { id, kind } => {
                WorkerCreationOutcome::Rejected(WorkerCreationRejection::Unavailable { id, kind })
            }
            ChildCreationOutcome::Established(child) => {
                WorkerCreationOutcome::Established(child.into_parts().2)
            }
            ChildCreationOutcome::InitializationRejected { creation, error } => {
                WorkerCreationOutcome::Rejected(WorkerCreationRejection::WorkerRejected {
                    worker: recover_worker(creation),
                    error,
                })
            }
            ChildCreationOutcome::InitializationPanicked { creation } => {
                WorkerCreationOutcome::Rejected(WorkerCreationRejection::WorkerPanicked {
                    worker: recover_worker(creation),
                })
            }
            ChildCreationOutcome::HostRejected {
                creation,
                initialization,
                reason,
            } => WorkerCreationOutcome::Rejected(WorkerCreationRejection::HostRejected {
                recovery: WorkerRecovery::new(recover_worker(creation), initialization),
                reason,
            }),
        },
        SettledItem::Attempted(ItemSettlement::Rejected { item, reason }) => {
            WorkerCreationOutcome::Rejected(WorkerCreationRejection::CreationRejected {
                worker: recover_worker(item),
                reason,
            })
        }
        SettledItem::Attempted(ItemSettlement::Blocked {
            item: _,
            prerequisite,
        }) => match prerequisite {},
        SettledItem::Attempted(ItemSettlement::Corrupt { item, fault }) => {
            WorkerCreationOutcome::Rejected(WorkerCreationRejection::InterpreterCorrupt {
                worker: recover_worker(item),
                fault,
            })
        }
        SettledItem::Unattempted(item) => {
            WorkerCreationOutcome::Rejected(WorkerCreationRejection::InterpretationSkipped {
                worker: recover_worker(item),
            })
        }
    }
}

fn recover_worker<W>(creation: RoutedCreation<BehaviorAddr<W>, StopOnShutdown<W>>) -> W
where
    W: Behavior,
{
    let (creation, _) = creation.into_parts();
    let (_, worker, _) = creation.into_parts();
    worker.into_inner()
}

/// Exact non-forgeable evidence for one worker creation attempt.
#[derive(Clone, Eq, PartialEq)]
pub struct WorkerAttempt {
    creation: CreationId,
    provenance: WorkerProvenance,
}

impl WorkerAttempt {
    pub(crate) fn issued(creation: CreationId) -> Self {
        Self {
            creation,
            provenance: WorkerProvenance::issue(),
        }
    }

    /// Creator-local correlation for this worker attempt. This number is not
    /// actor identity or proof that creation committed.
    #[must_use]
    pub const fn creation(&self) -> CreationId {
        self.creation
    }
}

impl core::fmt::Debug for WorkerAttempt {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_struct("WorkerAttempt")
            .field("creation", &self.creation)
            .finish_non_exhaustive()
    }
}

/// Complete affine input for one worker start or replacement.
#[derive(Debug, Eq, PartialEq)]
pub struct WorkerSubmission<W> {
    pub(crate) worker: W,
}

impl<W> WorkerSubmission<W> {
    /// Prepare a worker definition for submission to a proxy, supervisor, or pool.
    #[must_use]
    pub const fn new(worker: W) -> Self {
        Self { worker }
    }

    /// Borrow the prepared worker definition.
    #[must_use]
    pub const fn worker(&self) -> &W {
        &self.worker
    }

    /// Consume the submission and return its worker definition.
    #[must_use]
    pub fn into_worker(self) -> W {
        self.worker
    }
}

/// One semantic role and its complete prepared worker submission.
#[derive(Debug, Eq, PartialEq)]
pub struct PreparedWorker<Role, W> {
    /// Application role owned by this worker relationship.
    pub role: Role,
    /// Worker behavior prepared for the role.
    pub submission: WorkerSubmission<W>,
}

/// Constrain a borrowed-role worker factory closure at construction so it can
/// be cloned across initial roster preparation and automatic recovery without
/// repeating the closure or annotating the borrowed role parameter.
#[must_use]
pub const fn role_factory<Role, Preparation, Factory>(factory: Factory) -> Factory
where
    Factory: FnMut(&Role) -> Preparation,
{
    factory
}

/// Zero cannot bound work that an atomic actor may accept.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
#[error("capacity must be positive")]
pub struct ZeroCapacity;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct PositiveCapacity(NonZeroUsize);

impl PositiveCapacity {
    pub(crate) const fn new(maximum: usize) -> Result<Self, ZeroCapacity> {
        match NonZeroUsize::new(maximum) {
            Some(maximum) => Ok(Self(maximum)),
            None => Err(ZeroCapacity),
        }
    }

    pub(crate) const fn from_non_zero(maximum: NonZeroUsize) -> Self {
        Self(maximum)
    }

    pub(crate) const fn non_zero(self) -> NonZeroUsize {
        self.0
    }

    pub(crate) const fn get(self) -> usize {
        self.0.get()
    }
}

/// Positive maximum for unresolved worker startup authorizations.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StartupLimit {
    maximum: PositiveCapacity,
}

impl StartupLimit {
    /// Select the maximum number of unresolved startup authorizations.
    ///
    /// # Errors
    ///
    /// Returns [`ZeroCapacity`] when `maximum` is zero.
    pub const fn new(maximum: usize) -> Result<Self, ZeroCapacity> {
        match PositiveCapacity::new(maximum) {
            Ok(maximum) => Ok(Self { maximum }),
            Err(zero) => Err(zero),
        }
    }

    /// Construct a startup limit directly from an already-validated positive count.
    #[must_use]
    pub const fn from_non_zero(maximum: NonZeroUsize) -> Self {
        Self {
            maximum: PositiveCapacity::from_non_zero(maximum),
        }
    }

    /// Return the validated positive maximum as [`NonZeroUsize`].
    #[must_use]
    pub const fn get(self) -> NonZeroUsize {
        self.maximum.non_zero()
    }

    /// Return the validated positive maximum.
    #[must_use]
    pub const fn maximum(self) -> usize {
        self.maximum.get()
    }
}

static NEXT_ROLE_PROVENANCE: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct RoleProvenance(NonZeroU64);

impl RoleProvenance {
    fn issue() -> Self {
        // Memory ordering: `Relaxed` RMW is sufficient because `RoleProvenance`
        // publishes no dependent shared state; it requires only global uniqueness
        // of each issued `NonZeroU64` provenance token across threads.
        let issued = NEXT_ROLE_PROVENANCE
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .unwrap_or_else(|_| panic!("role provenance counter exhausted"));
        let Some(provenance) = NonZeroU64::new(issued) else {
            panic!("role provenance counter wrapped to zero");
        };
        Self(provenance)
    }
}

pub(crate) struct RoleName<Role> {
    role: Arc<Role>,
    slot: usize,
    provenance: RoleProvenance,
}

impl<Role> RoleName<Role> {
    #[cfg(test)]
    pub(crate) fn new(role: Role) -> Self {
        Self::indexed(0, role)
    }

    pub(crate) fn indexed(slot: usize, role: Role) -> Self {
        Self {
            role: Arc::new(role),
            slot,
            provenance: RoleProvenance::issue(),
        }
    }

    pub(crate) const fn slot(&self) -> usize {
        self.slot
    }

    pub(crate) fn into_role(self) -> Arc<Role> {
        self.role
    }

    pub(crate) fn role(&self) -> &Role {
        self.role.as_ref()
    }

    /// Whether both names share one declared role.
    pub(crate) fn names_same_role(&self, other: &Self) -> bool {
        self.provenance == other.provenance
    }
}

impl<Role> Clone for RoleName<Role> {
    fn clone(&self) -> Self {
        Self {
            role: Arc::clone(&self.role),
            slot: self.slot,
            provenance: self.provenance,
        }
    }
}

/// A non-empty sequence of distinct application roles in semantic order.
#[derive(Debug, Eq, PartialEq)]
pub struct OrderedRoles<Role> {
    declared: Vec<Role>,
}

/// A repeated role and every role value retained by failed roster validation.
#[derive(Debug, Eq, PartialEq)]
pub struct DuplicateRole<Role> {
    /// Roles accepted before the repetition.
    pub declared: Vec<Role>,
    /// The repeated role.
    pub duplicate: Role,
    /// Roles not examined after the repetition.
    pub remaining: Vec<Role>,
}

impl<Role> OrderedRoles<Role>
where
    Role: Eq,
{
    /// Validate one required first role followed by any number of later roles.
    ///
    /// # Panics
    ///
    /// Role validation itself does not panic; building a supervisor or pool
    /// from the resulting roster panics only if the process-wide `u64` role
    /// provenance counter is exhausted.
    pub fn new(
        first: Role,
        remaining: impl IntoIterator<Item = Role>,
    ) -> Result<Self, DuplicateRole<Role>> {
        let mut declared = vec![first];
        let mut remaining = remaining.into_iter();
        loop {
            let role = match remaining.next() {
                Some(role) => role,
                None => return Ok(Self { declared }),
            };
            match declared.iter().position(|candidate| candidate == &role) {
                Some(_) => {
                    return Err(DuplicateRole {
                        declared,
                        duplicate: role,
                        remaining: remaining.collect(),
                    });
                }
                None => declared.push(role),
            }
        }
    }
}

impl OrderedRoles<usize> {
    /// Construct the roles `0..count` in ascending order.
    ///
    /// Consecutive integers are distinct, so this constructor cannot fail.
    #[must_use]
    pub fn consecutive(count: NonZeroUsize) -> Self {
        Self {
            declared: (0..count.get()).collect(),
        }
    }
}

impl<Role> OrderedRoles<Role> {
    /// Construct a single-role roster without fallible uniqueness validation.
    ///
    /// # Panics
    ///
    /// Roster construction itself does not panic; building a supervisor or pool
    /// from the resulting roster panics only if the process-wide `u64` role
    /// provenance counter is exhausted.
    #[must_use]
    pub fn single(role: Role) -> Self {
        Self {
            declared: vec![role],
        }
    }

    pub(crate) fn into_roles(self) -> Vec<Role> {
        self.declared
    }
}

mod sealed {
    pub trait InitialWorkerPreparation {}
}

/// The owned result of preparing one initial worker.
///
/// Factories may return a [`WorkerSubmission`] directly when preparation cannot
/// fail, or a [`Result`] when it has an actual refusal. The factory's return
/// value determines its worker and exact rejection type.
/// This closed port performs no startup, allocation or actor transition.
///
/// Other factory return values cannot substitute for worker preparation:
///
/// ```compile_fail,E0277
/// fn require_preparation<P: behavior_actors::worker::InitialWorkerPreparation>(_: P) {}
/// require_preparation(String::from("search"));
/// ```
pub trait InitialWorkerPreparation: sealed::InitialWorkerPreparation {
    /// Complete worker definition prepared by the factory.
    type Worker;
    /// Exact preparation refusal; [`Never`] for direct submissions.
    type Rejection;

    /// Transfer the complete submission or its unchanged preparation refusal.
    fn into_submission(self) -> Result<WorkerSubmission<Self::Worker>, Self::Rejection>;
}

impl<Worker> sealed::InitialWorkerPreparation for WorkerSubmission<Worker> {}

impl<Worker> InitialWorkerPreparation for WorkerSubmission<Worker> {
    type Worker = Worker;
    type Rejection = Never;

    fn into_submission(self) -> Result<Self, Never> {
        Ok(self)
    }
}

impl<Worker, Rejection> sealed::InitialWorkerPreparation
    for Result<WorkerSubmission<Worker>, Rejection>
{
}

impl<Worker, Rejection> InitialWorkerPreparation for Result<WorkerSubmission<Worker>, Rejection> {
    type Worker = Worker;
    type Rejection = Rejection;

    fn into_submission(self) -> Self {
        self
    }
}

/// Complete custody when an initial worker is unavailable.
pub struct InitialWorkerRejection<Factory, Role, Worker, Rejection> {
    /// Original construction-only worker function.
    pub factory: Factory,
    /// Roles and worker submissions prepared before rejection.
    pub prepared: Vec<PreparedWorker<Role, Worker>>,
    /// Exact role whose worker was unavailable.
    pub role: Role,
    /// Typed reason returned by the worker function.
    pub reason: Rejection,
    /// Untouched declaration-order suffix.
    pub remaining: Vec<Role>,
}

pub(crate) fn prepare_initial_workers<Factory, Role, Preparation>(
    mut factory: Factory,
    roles: OrderedRoles<Role>,
) -> Result<
    Vec<PreparedWorker<Role, Preparation::Worker>>,
    InitialWorkerRejection<Factory, Role, Preparation::Worker, Preparation::Rejection>,
>
where
    Factory: FnMut(&Role) -> Preparation,
    Preparation: InitialWorkerPreparation,
{
    let mut remaining_roles = roles.into_roles().into_iter();
    let mut prepared = Vec::new();
    for role in remaining_roles.by_ref() {
        match factory(&role).into_submission() {
            Ok(submission) => prepared.push(PreparedWorker { role, submission }),
            Err(rejection) => {
                return Err(InitialWorkerRejection {
                    factory,
                    prepared,
                    role,
                    reason: rejection,
                    remaining: remaining_roles.collect(),
                });
            }
        }
    }
    Ok(prepared)
}

/// Non-reused correlation for one worker's initialization settlement.
#[derive(Clone, Eq, PartialEq)]
pub struct InitializationAttempt {
    worker: WorkerAttempt,
    provenance: WorkerProvenance,
}

impl InitializationAttempt {
    pub(crate) fn issued(worker: &WorkerAttempt) -> Self {
        Self {
            worker: worker.clone(),
            provenance: WorkerProvenance::issue(),
        }
    }
}

impl core::fmt::Debug for InitializationAttempt {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_tuple("InitializationAttempt")
            .field(&self.worker)
            .finish()
    }
}

/// One child-host request querying total initialization settlement of an installed worker.
///
/// ```compile_fail,E0382
/// fn duplicate<W>(request: behavior_actors::worker::InitializeWorker<W>)
/// where
///     W: behavior::Behavior,
///     behavior::BehaviorAddr<W>: behavior::EndpointAddress,
/// {
///     let _accepted = request;
///     let _duplicate = request;
/// }
/// ```
#[must_use = "worker initialization custody must settle or transfer outward"]
pub struct InitializeWorker<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    worker: WorkerAttempt,
    initialization: InitializationAttempt,
    target: EstablishedRecipient<W::Protocol>,
}

impl<W> InitializeWorker<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(crate) const fn new(
        worker: WorkerAttempt,
        initialization: InitializationAttempt,
        target: EstablishedRecipient<W::Protocol>,
    ) -> Self {
        Self {
            worker,
            initialization,
            target,
        }
    }

    /// Exact installed-worker target retained by this request.
    #[must_use]
    pub fn target(&self) -> EstablishedRecipient<W::Protocol> {
        self.target.clone()
    }

    /// Worker-creation correlation retained by the owner.
    #[must_use]
    pub fn worker(&self) -> WorkerAttempt {
        self.worker.clone()
    }

    /// Initialization correlation retained by the owner.
    #[must_use]
    pub fn initialization(&self) -> InitializationAttempt {
        self.initialization.clone()
    }

    /// Resolve the host's initialization outcome into the owner's correlated report.
    #[must_use]
    pub fn resolve(self, result: WorkerInitializationOutcome<W>) -> WorkerInitializationReport<W> {
        let Self {
            worker,
            initialization,
            target: _,
        } = self;
        match result {
            WorkerInitializationOutcome::Ready => WorkerInitializationReport::Ready {
                worker,
                initialization,
            },
            WorkerInitializationOutcome::EffectsRejected(failure) => {
                WorkerInitializationReport::EffectsRejected {
                    worker,
                    initialization,
                    failure,
                }
            }
            WorkerInitializationOutcome::Stopped(stopped) => WorkerInitializationReport::Stopped {
                worker,
                initialization,
                stopped,
            },
        }
    }
}

impl<W> InterpreterRequest for InitializeWorker<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    type ReturnToEmitter = ReturnsToEmitter<WorkerInitializationReport<W>, Here>;
    type LogicalProtocols = behavior::NoBirthProtocols;
}

impl<W> OwnedItem for InitializeWorker<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    EstablishedRecipient<W::Protocol>: Send,
{
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
}

/// Result selected by the child host after total initialization settlement.
pub enum WorkerInitializationOutcome<W>
where
    W: Behavior,
{
    /// Initialization effects settled and the worker is ready to serve traffic.
    Ready,
    /// At least one initialization effect rejected or interpreter traversal corrupted.
    EffectsRejected(WorkerInitializationFailure),
    /// The worker terminated before readiness was established.
    Stopped(ChildStopped<BehaviorAddr<W>>),
}

/// Exact initialization result returned to the worker owner.
pub enum WorkerInitializationReport<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    /// The initialized worker is ready to serve traffic.
    Ready {
        worker: WorkerAttempt,
        initialization: InitializationAttempt,
    },
    /// Initialization effects failed before readiness.
    EffectsRejected {
        worker: WorkerAttempt,
        initialization: InitializationAttempt,
        failure: WorkerInitializationFailure,
    },
    /// The worker stopped before readiness.
    Stopped {
        worker: WorkerAttempt,
        initialization: InitializationAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
    },
}

impl<W> WorkerInitializationReport<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(crate) const fn worker(&self) -> &WorkerAttempt {
        match self {
            Self::Ready { worker, .. }
            | Self::EffectsRejected { worker, .. }
            | Self::Stopped { worker, .. } => worker,
        }
    }

    pub(crate) const fn initialization(&self) -> &InitializationAttempt {
        match self {
            Self::Ready { initialization, .. }
            | Self::EffectsRejected { initialization, .. }
            | Self::Stopped { initialization, .. } => initialization,
        }
    }
}

/// Semantic classification returned after Bombay retains a failed worker
/// initialization settlement in runtime retirement custody.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerInitializationFailure {
    /// At least one initialization item was rejected or dependency-blocked.
    EffectsRejected,
    /// Interpretation corrupted or left an unattempted suffix.
    InterpreterCorrupt,
}

#[cfg(test)]
mod creation_outcome_tests {
    use core::sync::atomic::AtomicU64;
    use std::panic::catch_unwind;

    use behavior::{
        Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorAddr, CreationKind,
        CreationRejection, CreationSequence, EndpointAddress, InterpreterFault, MailAddr, Never,
        NoBirths, NoSends, Protocol, User,
    };

    use super::{
        InitializationAttempt, WorkerAttempt, WorkerCreationOutcome, WorkerCreationRejection,
        WorkerProvenance, WorkerRecovery, WorkerSubmission,
    };
    use crate::StopOnShutdown;

    #[derive(Debug, Eq, PartialEq)]
    struct SampleWorker(u32);

    impl Protocol for SampleWorker {
        type Addr = MailAddr;
        type Msg = Never;
    }

    impl Behavior for SampleWorker {
        type Protocol = Self;
        type Event = User<MailAddr, Never>;
        type Sends = NoSends;
        type Ph = Never;
        type Error = &'static str;
        type Birth = NoBirths;

        fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
            match event.message {}
        }
    }

    #[expect(
        dead_code,
        reason = "compile contract for complete worker creation custody"
    )]
    fn settled_worker_outcome<W>(outcome: WorkerCreationOutcome<W>)
    where
        W: Behavior,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>: Behavior<Protocol = W::Protocol>,
    {
        match outcome {
            WorkerCreationOutcome::Established(_) | WorkerCreationOutcome::Rejected(_) => {}
        }
    }

    #[test]
    fn worker_provenance_issues_unique_tokens_and_refuses_zero_or_exhaustion() {
        let counter = AtomicU64::new(u64::MAX - 1);
        let penultimate = WorkerProvenance::issue_from(&counter);
        assert_eq!(penultimate.0.get(), u64::MAX - 1);

        let exhausted = catch_unwind(|| WorkerProvenance::issue_from(&counter));
        assert!(exhausted.is_err());

        let zero_counter = AtomicU64::new(0);
        let zero = catch_unwind(|| WorkerProvenance::issue_from(&zero_counter));
        assert!(zero.is_err());

        let mut creations = CreationSequence::new();
        let creation = creations.issue().expect("first creation is available");
        let first = WorkerAttempt::issued(creation);
        let second = WorkerAttempt::issued(creation);
        assert_eq!(first.creation(), second.creation());
        assert_eq!(first, first.clone());
        assert_ne!(first, second);
        assert!(format!("{first:?}").contains("WorkerAttempt"));

        let init_attempt = InitializationAttempt::issued(&first);
        assert!(format!("{init_attempt:?}").contains("InitializationAttempt"));

        let submission = WorkerSubmission::new(SampleWorker(9));
        assert_eq!(submission.worker(), &SampleWorker(9));
        let unpacked_worker = submission.into_worker();
        assert_eq!(unpacked_worker, SampleWorker(9));

        let recovery = WorkerRecovery::new(SampleWorker(1), Actions::cont());
        assert!(format!("{recovery:?}").contains("WorkerRecovery"));
        let (recovered_worker, _) = recovery.into_retirement();
        assert_eq!(recovered_worker, SampleWorker(1));

        let rejections: [WorkerCreationRejection<SampleWorker>; 8] = [
            WorkerCreationRejection::Unavailable {
                id: creation,
                kind: CreationKind::Birth,
            },
            WorkerCreationRejection::NamespaceExhausted {
                worker: SampleWorker(2),
            },
            WorkerCreationRejection::WorkerRejected {
                worker: SampleWorker(3),
                error: "invalid config",
            },
            WorkerCreationRejection::WorkerPanicked {
                worker: SampleWorker(4),
            },
            WorkerCreationRejection::HostRejected {
                recovery: WorkerRecovery::new(SampleWorker(5), Actions::cont()),
                reason: CreationRejection::EnvironmentFailed,
            },
            WorkerCreationRejection::CreationRejected {
                worker: SampleWorker(6),
                reason: CreationRejection::EnvironmentFailed,
            },
            WorkerCreationRejection::InterpreterCorrupt {
                worker: SampleWorker(7),
                fault: InterpreterFault::CorruptTraversal,
            },
            WorkerCreationRejection::InterpretationSkipped {
                worker: SampleWorker(8),
            },
        ];
        for rejection in &rejections {
            assert!(!format!("{rejection:?}").is_empty());
        }
    }
}

#[cfg(test)]
mod capacity_tests {
    use super::{PositiveCapacity, ZeroCapacity};
    use crate::pool::keyed::BindingCapacity;
    use crate::supervisor::dynamic::EntryCapacity;
    use crate::worker::StartupLimit;

    #[test]
    fn every_atomic_capacity_rejects_zero() {
        assert_eq!(StartupLimit::new(0), Err(ZeroCapacity));
        assert_eq!(EntryCapacity::new(0), Err(ZeroCapacity));
        assert_eq!(BindingCapacity::new(0), Err(ZeroCapacity));
    }

    #[test]
    fn positive_capacity_preserves_the_validated_maximum() {
        let capacity =
            PositiveCapacity::new(7).unwrap_or_else(|_| panic!("seven is a positive capacity"));
        assert_eq!(capacity.get(), 7);
    }
}

#[cfg(test)]
mod startup_limit_tests {
    use core::num::NonZeroUsize;

    use super::StartupLimit;
    use crate::worker::ZeroCapacity;

    #[test]
    fn startup_limit_validates_positive_counts_and_exposes_exact_getters() {
        assert_eq!(StartupLimit::new(0), Err(ZeroCapacity));

        let checked = StartupLimit::new(4).expect("positive startup limit");
        assert_eq!(checked.get().get(), 4);
        assert_eq!(checked.maximum(), 4);

        let direct = StartupLimit::from_non_zero(NonZeroUsize::new(7).expect("7 > 0"));
        assert_eq!(direct.get().get(), 7);
        assert_eq!(direct.maximum(), 7);
    }
}

#[cfg(test)]
mod roster_tests {
    use core::num::NonZeroUsize;

    use super::{DuplicateRole, OrderedRoles, RoleName};

    #[test]
    fn consecutive_roles_equal_the_validated_ascending_roster() {
        for count in [1, 2, 3, 64] {
            let consecutive =
                OrderedRoles::consecutive(NonZeroUsize::new(count).expect("the count is positive"));
            assert_eq!(OrderedRoles::new(0, 1..count), Ok(consecutive));
        }
    }

    #[test]
    fn role_name_tracks_slot_and_provenance_independently_of_role_value() {
        let first = RoleName::indexed(3, "gateway");
        let cloned = first.clone();
        let distinct = RoleName::indexed(3, "gateway");

        assert_eq!(first.slot(), 3);
        assert_eq!(cloned.slot(), 3);
        assert_eq!(*first.role(), "gateway");
        assert!(first.names_same_role(&cloned));
        assert!(!first.names_same_role(&distinct));
        let distinct_role = distinct.into_role();
        assert_eq!(*distinct_role, "gateway");

        let single = OrderedRoles::single("solo");
        let single_roles = single.into_roles();
        assert_eq!(single_roles, vec!["solo"]);
        assert_eq!(
            OrderedRoles::new("a", ["b", "a", "c"]),
            Err(DuplicateRole {
                declared: vec!["a", "b"],
                duplicate: "a",
                remaining: vec!["c"],
            })
        );
    }
}

#[cfg(test)]
mod initial_preparation_tests {
    use super::prepare_initial_workers;
    use crate::worker::{OrderedRoles, WorkerSubmission};
    use std::collections::VecDeque;

    #[derive(Debug, Eq, PartialEq)]
    enum WorkerRole {
        Primary,
        Replica,
        Archive,
    }

    #[test]
    fn direct_factory_prepares_all_roles_without_an_error_annotation() {
        let primary = Box::<[u8]>::from([3, 5]);
        let replica = Box::<[u8]>::from([7, 11]);
        let allocations = [primary.as_ptr(), replica.as_ptr()];
        let mut definitions = VecDeque::from([primary, replica]);
        let roles = OrderedRoles::new(WorkerRole::Primary, [WorkerRole::Replica])
            .expect("the declared roles are distinct");
        let prepared = prepare_initial_workers(
            move |_: &WorkerRole| {
                WorkerSubmission::new(definitions.pop_front().expect("one definition per role"))
            },
            roles,
        )
        .unwrap_or_else(|rejected| {
            drop(rejected);
            panic!("direct preparation requires no invented error type");
        });
        assert_eq!(prepared.len(), 2);
        assert_eq!(prepared[0].role, WorkerRole::Primary);
        assert_eq!(prepared[1].role, WorkerRole::Replica);
        assert_eq!(prepared[0].submission.worker.as_ref(), [3, 5]);
        assert_eq!(prepared[1].submission.worker.as_ref(), [7, 11]);
        assert_eq!(prepared[0].submission.worker.as_ptr(), allocations[0]);
        assert_eq!(prepared[1].submission.worker.as_ptr(), allocations[1]);
    }

    #[test]
    fn fallible_factory_returns_original_prefix_refusal_suffix_and_factory() {
        let primary = Box::<[u8]>::from([13, 17]);
        let refusal = Box::<[u8]>::from([19, 23]);
        let archive = Box::<[u8]>::from([29, 31]);
        let primary_allocation = primary.as_ptr();
        let refusal_allocation = refusal.as_ptr();
        let archive_allocation = archive.as_ptr();
        let mut definitions = VecDeque::from([
            Ok(WorkerSubmission::new(primary)),
            Err(refusal),
            Ok(WorkerSubmission::new(archive)),
        ]);
        let roles = OrderedRoles::new(
            WorkerRole::Primary,
            [WorkerRole::Replica, WorkerRole::Archive],
        )
        .expect("the declared roles are distinct");
        let result = prepare_initial_workers(
            move |_: &WorkerRole| definitions.pop_front().expect("one preparation per role"),
            roles,
        );
        let Err(mut rejected) = result else {
            panic!("the exact middle preparation refuses");
        };
        assert_eq!(rejected.prepared.len(), 1);
        assert_eq!(rejected.prepared[0].role, WorkerRole::Primary);
        assert_eq!(rejected.prepared[0].submission.worker.as_ref(), [13, 17]);
        assert_eq!(
            rejected.prepared[0].submission.worker.as_ptr(),
            primary_allocation
        );
        assert_eq!(rejected.role, WorkerRole::Replica);
        assert_eq!(rejected.reason.as_ref(), [19, 23]);
        assert_eq!(rejected.reason.as_ptr(), refusal_allocation);
        assert_eq!(rejected.remaining, [WorkerRole::Archive]);
        let untouched = (rejected.factory)(&WorkerRole::Archive)
            .expect("the original factory still owns its unrequested definition");
        assert_eq!(untouched.worker.as_ref(), [29, 31]);
        assert_eq!(untouched.worker.as_ptr(), archive_allocation);
    }
}
