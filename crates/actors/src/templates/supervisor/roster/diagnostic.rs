//! Owned operational diagnostics emitted by one fixed supervisor.

use std::sync::Arc;

use behavior::{
    ActionItemResult, Behavior, BehaviorAddr, EndpointAddress, EstablishedRecipient,
    InterpreterFault, Protocol,
};

use crate::{
    ChildStopped, EstablishedReplies, ProxyOperation, ProxyOutcome, ProxyPhase, ReplyChannel,
    ScheduleAfter, ScheduleAfterRejection, StableProxy, WorkerSubmission,
};

use behavior::ChildInputReason;

use super::restart::RecoveryDenialReason;
use super::{FixedSupervisorEvent, RosterPreparation, WorkerPreparation};
use crate::templates::proxy_creation::StableProxyCreationSettlement;
use crate::templates::roster::RoleName;
use crate::worker::PreparedWorker;
use crate::worker::WorkerSource;

/// One operational diagnostic emitted by a fixed supervisor.
pub enum FixedDiagnostic<Role, Worker, Source, Replies = EstablishedReplies>
where
    Role: Send + Sync,
    Worker: Behavior + Send,
    Source: WorkerSource<Role, Worker>,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    EstablishedRecipient<Worker::Protocol>: Send,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    /// An initial StableProxy creation for one eager role was rejected.
    ProxyCreationRejected(ProxyCreationFailure<Role, Worker>),
    /// The exact initial StableProxy operation could not make its worker ready.
    ProxyOutcomeFailed(ProxyOutcomeFailure<Role, Worker>),
    /// An exact initial or replacement input was rejected and returned complete.
    ProxyInputRejected(ProxyInputFailure<Role, Worker>),
    /// Initial or recovery preparation left a selected role without its worker,
    /// or left a prepared worker without its role.
    WorkerPreparationFailed(
        WorkerPreparationFailure<Role, Worker, Source::WorkerRejection, Source::SourceRejection>,
    ),
    /// An otherwise prepared recovery was denied by restart policy.
    RecoveryDenied(RecoveryDenied<Role, Worker>),
    /// A delayed recovery's exact timer request was rejected.
    RestartScheduleFailed(RestartScheduleFailure<Role>),
    /// A service command reached an exact proxy without a ready worker.
    WorkerUnavailable(WorkerUnavailable<Role, Worker>),
    /// One complete typed input did not belong to the current supervisor state.
    UnexpectedInput {
        /// Complete unexpected input, unchanged.
        input: FixedSupervisorEvent<
            Role,
            Worker,
            ActionItemResult<RosterPreparation<Source, Role, Worker>>,
            WorkerPreparation<Source, Role, Worker>,
            Replies,
        >,
    },
}

/// Complete service command returned by one exact unavailable StableProxy.
pub struct WorkerUnavailable<Role, Worker>
where
    Worker: Behavior,
{
    pub(super) role: RoleName<Role>,
    pub(super) sender: BehaviorAddr<Worker>,
    pub(super) phase: ProxyPhase,
    pub(super) command: <Worker::Protocol as Protocol>::Msg,
}

/// Owned parts of one [`WorkerUnavailable`] command.
pub struct WorkerUnavailableParts<Role, Worker>
where
    Worker: Behavior,
{
    /// Semantic role shared with the supervisor that still declares it.
    pub role: Arc<Role>,
    /// Original command sender.
    pub sender: BehaviorAddr<Worker>,
    /// Exact StableProxy phase that rejected the command.
    pub phase: ProxyPhase,
    /// Complete undelivered service command.
    pub command: <Worker::Protocol as Protocol>::Msg,
}

impl<Role, Worker> WorkerUnavailable<Role, Worker>
where
    Worker: Behavior,
{
    pub(super) const fn new(
        role: RoleName<Role>,
        sender: BehaviorAddr<Worker>,
        phase: ProxyPhase,
        command: <Worker::Protocol as Protocol>::Msg,
    ) -> Self {
        Self {
            role,
            sender,
            phase,
            command,
        }
    }

    /// Transfer every part of the undelivered command to its new owner.
    #[must_use]
    pub fn into_parts(self) -> WorkerUnavailableParts<Role, Worker> {
        WorkerUnavailableParts {
            role: self.role.into_role(),
            sender: self.sender,
            phase: self.phase,
            command: self.command,
        }
    }

    /// Transfer only the complete undelivered service command.
    #[must_use]
    pub fn into_command(self) -> <Worker::Protocol as Protocol>::Msg {
        self.command
    }

    /// Inspect the semantic role whose worker was unavailable.
    #[must_use]
    pub fn role(&self) -> &Role {
        self.role.role()
    }

    /// Inspect the original command sender.
    #[must_use]
    pub const fn sender(&self) -> &BehaviorAddr<Worker> {
        &self.sender
    }

    /// Inspect the exact StableProxy phase that rejected the command.
    #[must_use]
    pub const fn phase(&self) -> ProxyPhase {
        self.phase
    }

    /// Inspect the complete returned service command.
    #[must_use]
    pub const fn command(&self) -> &<Worker::Protocol as Protocol>::Msg {
        &self.command
    }
}

/// Complete initial or replacement input returned by a rejecting StableProxy capability.
pub struct ProxyInputFailure<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    role: RoleName<Role>,
    operation: ProxyOperation<behavior::Here, Worker>,
    reason: ChildInputReason,
}

impl<Role, Worker> ProxyInputFailure<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) const fn new(
        role: RoleName<Role>,
        operation: ProxyOperation<behavior::Here, Worker>,
        reason: ChildInputReason,
    ) -> Self {
        Self {
            role,
            operation,
            reason,
        }
    }

    /// Inspect the semantic role whose initial or replacement input was rejected.
    #[must_use]
    pub fn role(&self) -> &Role {
        self.role.role()
    }

    /// Inspect the complete returned operation.
    #[must_use]
    pub const fn operation(&self) -> &ProxyOperation<behavior::Here, Worker> {
        &self.operation
    }

    /// Inspect the exact capability rejection.
    #[must_use]
    pub const fn reason(&self) -> ChildInputReason {
        self.reason
    }
}

/// Complete rejected StableProxy creation emitted by an eager fixed supervisor.
pub struct ProxyCreationFailure<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    role: RoleName<Role>,
    creation: StableProxyCreationSettlement<Worker>,
}

impl<Role, Worker> ProxyCreationFailure<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) const fn new(
        role: RoleName<Role>,
        creation: StableProxyCreationSettlement<Worker>,
    ) -> Self {
        Self { role, creation }
    }

    pub(super) fn role_name(&self) -> RoleName<Role> {
        self.role.clone()
    }

    /// Inspect the semantic role whose StableProxy creation was rejected.
    #[must_use]
    pub fn role(&self) -> &Role {
        self.role.role()
    }

    /// Inspect the complete rejected StableProxy creation settlement.
    #[must_use]
    pub const fn creation(&self) -> &StableProxyCreationSettlement<Worker> {
        &self.creation
    }
}

/// Exact rejected timer request for one delayed recovery.
pub struct RestartScheduleFailure<Role> {
    trigger: RoleName<Role>,
    request: ScheduleAfter,
    reason: ScheduleAfterRejection,
}

impl<Role> RestartScheduleFailure<Role> {
    pub(super) const fn new(
        trigger: RoleName<Role>,
        request: ScheduleAfter,
        reason: ScheduleAfterRejection,
    ) -> Self {
        Self {
            trigger,
            request,
            reason,
        }
    }

    /// Inspect the recovery-triggering semantic role.
    #[must_use]
    pub fn role(&self) -> &Role {
        self.trigger.role()
    }

    /// Recover the exact rejected timer request.
    #[must_use]
    pub const fn request(&self) -> ScheduleAfter {
        self.request
    }

    /// Inspect the exact timer rejection.
    #[must_use]
    pub const fn reason(&self) -> ScheduleAfterRejection {
        self.reason
    }
}

/// Complete restart-policy denial emitted by a fixed supervisor.
///
/// The triggering role and complete worker stop are borrowed through
/// [`RecoveryDenied::role`] and [`RecoveryDenied::stopped`]. Restart history,
/// the worker source, and roster ownership remain private to the supervisor.
pub struct RecoveryDenied<Role, Worker>
where
    Worker: Behavior,
{
    trigger: RoleName<Role>,
    stopped: ChildStopped<BehaviorAddr<Worker>>,
    reason: RecoveryDenialReason,
}

impl<Role, Worker> RecoveryDenied<Role, Worker>
where
    Worker: Behavior,
{
    pub(super) const fn new(
        trigger: RoleName<Role>,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
        reason: RecoveryDenialReason,
    ) -> Self {
        Self {
            trigger,
            stopped,
            reason,
        }
    }

    /// Inspect the recovery-triggering semantic role.
    #[must_use]
    pub fn role(&self) -> &Role {
        self.trigger.role()
    }

    /// Inspect the complete worker stop that triggered the denied recovery.
    #[must_use]
    pub const fn stopped(&self) -> &ChildStopped<BehaviorAddr<Worker>> {
        &self.stopped
    }

    /// Inspect the exact denial without exposing private restart history.
    #[must_use]
    pub const fn reason(&self) -> &RecoveryDenialReason {
        &self.reason
    }
}

enum PreparationFailureState<Role, WorkerRejection, SourceRejection> {
    WorkerRejected {
        failed_role: RoleName<Role>,
        reason: WorkerRejection,
        remaining: Vec<RoleName<Role>>,
    },
    SourceRejected {
        reason: SourceRejection,
        remaining: Vec<RoleName<Role>>,
    },
    InterpreterFault {
        fault: InterpreterFault,
        remaining: Vec<RoleName<Role>>,
    },
    Unattempted(Vec<RoleName<Role>>),
    ProxyStopped,
}

/// Complete worker-preparation failure emitted by a fixed supervisor.
///
/// The worker source is not stored here. It returns separately to the
/// supervisor's recovery policy. Semantic roles are exposed by reference so
/// they need not implement `Clone`.
pub struct WorkerPreparationFailure<Role, Worker, WorkerRejection, SourceRejection> {
    trigger: RoleName<Role>,
    /// Workers that no stable proxy received, in selection order.
    pub(super) prepared: Vec<PreparedWorker<RoleName<Role>, Worker>>,
    state: PreparationFailureState<Role, WorkerRejection, SourceRejection>,
}

/// Exact borrowed reason for one initial or recovery preparation failure.
pub enum WorkerPreparationFailureReason<'a, Role, WorkerRejection, SourceRejection> {
    /// The source accepted the request but rejected one selected worker.
    WorkerRejected {
        /// Exact semantic role whose worker was rejected.
        role: &'a Role,
        /// Source-selected worker rejection.
        reason: &'a WorkerRejection,
    },
    /// The source rejected the complete request before preparing a worker.
    SourceRejected(&'a SourceRejection),
    /// The interpreter returned the request with controlled corruption evidence.
    InterpreterFault(InterpreterFault),
    /// Product interpretation stopped before attempting the request.
    Unattempted,
    /// The source prepared every selected worker, but the stable proxy of at
    /// least one selected role had already stopped or left the roster after a
    /// refused initial startup.
    ///
    /// [`WorkerPreparationFailure::prepared`] keeps each worker left unused. In
    /// an initial roster those are the workers of the stopped proxies only; a
    /// recovery is refused whole, so all of its workers remain.
    ProxyStopped,
}

impl<Role, Worker, WorkerRejection, SourceRejection>
    WorkerPreparationFailure<Role, Worker, WorkerRejection, SourceRejection>
{
    pub(super) fn worker_rejected(
        trigger: RoleName<Role>,
        prepared: Vec<PreparedWorker<RoleName<Role>, Worker>>,
        failed_role: RoleName<Role>,
        reason: WorkerRejection,
        remaining: Vec<RoleName<Role>>,
    ) -> Self {
        Self {
            trigger,
            prepared,
            state: PreparationFailureState::WorkerRejected {
                failed_role,
                reason,
                remaining,
            },
        }
    }

    pub(super) fn source_rejected(
        trigger: RoleName<Role>,
        reason: SourceRejection,
        remaining: Vec<RoleName<Role>>,
    ) -> Self {
        Self {
            trigger,
            prepared: Vec::new(),
            state: PreparationFailureState::SourceRejected { reason, remaining },
        }
    }

    pub(super) fn interpreter_fault(
        trigger: RoleName<Role>,
        fault: InterpreterFault,
        remaining: Vec<RoleName<Role>>,
    ) -> Self {
        Self {
            trigger,
            prepared: Vec::new(),
            state: PreparationFailureState::InterpreterFault { fault, remaining },
        }
    }

    pub(super) fn unattempted(trigger: RoleName<Role>, remaining: Vec<RoleName<Role>>) -> Self {
        Self {
            trigger,
            prepared: Vec::new(),
            state: PreparationFailureState::Unattempted(remaining),
        }
    }

    pub(super) const fn proxy_stopped(
        trigger: RoleName<Role>,
        prepared: Vec<PreparedWorker<RoleName<Role>, Worker>>,
    ) -> Self {
        Self {
            trigger,
            prepared,
            state: PreparationFailureState::ProxyStopped,
        }
    }

    /// Inspect the recovery trigger, or the first initial role that the failure
    /// left without a started worker.
    #[must_use]
    pub fn role(&self) -> &Role {
        self.trigger.role()
    }

    /// Inspect the exact failure alternative without exposing stored role names.
    #[must_use]
    pub fn reason(
        &self,
    ) -> WorkerPreparationFailureReason<'_, Role, WorkerRejection, SourceRejection> {
        match &self.state {
            PreparationFailureState::WorkerRejected {
                failed_role,
                reason,
                ..
            } => WorkerPreparationFailureReason::WorkerRejected {
                role: failed_role.role(),
                reason,
            },
            PreparationFailureState::SourceRejected { reason, .. } => {
                WorkerPreparationFailureReason::SourceRejected(reason)
            }
            PreparationFailureState::InterpreterFault { fault, .. } => {
                WorkerPreparationFailureReason::InterpreterFault(*fault)
            }
            PreparationFailureState::Unattempted(_) => WorkerPreparationFailureReason::Unattempted,
            PreparationFailureState::ProxyStopped => WorkerPreparationFailureReason::ProxyStopped,
        }
    }

    /// Inspect every prepared worker that was not started, in selection order.
    ///
    /// A deferred roster that retires only its failed members still starts each
    /// prepared worker whose dormant proxy is live. The worker of a role whose
    /// proxy already stopped remains here.
    pub fn prepared(&self) -> impl ExactSizeIterator<Item = (&Role, &WorkerSubmission<Worker>)> {
        self.prepared
            .iter()
            .map(|prepared| (prepared.role.role(), &prepared.submission))
    }

    /// Transfer every worker inspected by [`Self::prepared`] to its new owner.
    pub fn into_prepared(
        self,
    ) -> impl ExactSizeIterator<Item = (Arc<Role>, WorkerSubmission<Worker>)> {
        self.prepared
            .into_iter()
            .map(|prepared| (prepared.role.into_role(), prepared.submission))
    }

    /// Inspect every selected role left untouched after the failure.
    pub fn remaining_roles(&self) -> impl ExactSizeIterator<Item = &Role> {
        let remaining = match &self.state {
            PreparationFailureState::WorkerRejected { remaining, .. }
            | PreparationFailureState::SourceRejected { remaining, .. }
            | PreparationFailureState::InterpreterFault { remaining, .. }
            | PreparationFailureState::Unattempted(remaining) => remaining.as_slice(),
            PreparationFailureState::ProxyStopped => &[],
        };
        remaining.iter().map(RoleName::role)
    }
}

/// Complete role and proxy outcome retained after initial startup failed.
pub struct ProxyOutcomeFailure<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    role: RoleName<Role>,
    outcome: ProxyOutcome<Worker>,
}

impl<Role, Worker> ProxyOutcomeFailure<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) const fn new(role: RoleName<Role>, outcome: ProxyOutcome<Worker>) -> Self {
        Self { role, outcome }
    }

    /// Inspect the semantic role without exposing its private shared storage.
    #[must_use]
    pub fn role(&self) -> &Role {
        self.role.role()
    }

    /// Inspect the complete non-ready proxy outcome.
    #[must_use]
    pub const fn outcome(&self) -> &ProxyOutcome<Worker> {
        &self.outcome
    }
}

#[cfg(test)]
mod tests {
    use super::{WorkerPreparationFailure, WorkerPreparationFailureReason};
    use crate::WorkerSubmission;
    use crate::templates::roster::RoleName;
    use crate::worker::PreparedWorker;
    use behavior::Never;

    const fn submission(worker: u8) -> WorkerSubmission<u8> {
        WorkerSubmission::new(worker)
    }

    #[test]
    fn worker_rejection_preserves_prepared_order_and_untouched_roles() {
        let trigger = RoleName::new(1_u8);
        let failure: WorkerPreparationFailure<u8, u8, u32, Never> =
            WorkerPreparationFailure::worker_rejected(
                trigger.clone(),
                vec![
                    PreparedWorker {
                        role: RoleName::new(2),
                        submission: submission(31),
                    },
                    PreparedWorker {
                        role: RoleName::new(3),
                        submission: submission(37),
                    },
                ],
                RoleName::new(4),
                41,
                vec![RoleName::new(5)],
            );

        assert_eq!(failure.role(), trigger.role());
        let prepared: Vec<_> = failure.prepared().collect();
        assert_eq!(prepared.len(), 2);
        assert_eq!(prepared[0], (&2, &submission(31)));
        assert_eq!(prepared[1], (&3, &submission(37)));
        let WorkerPreparationFailureReason::WorkerRejected { role, reason } = failure.reason()
        else {
            panic!("worker rejection retains its role and reason");
        };
        assert_eq!(role, &4);
        assert_eq!(reason, &41);
        assert_eq!(failure.remaining_roles().collect::<Vec<_>>(), [&5]);
    }
}
