//! Role-slot admission and binding-management target classification.

use core::num::NonZeroUsize;

use behavior::{Behavior, BehaviorAddr, EndpointAddress};

use crate::ChildStopped;
use crate::templates::pool::worker::{
    CreatingWorker, Member, MemberState, ShutdownJoin, StoppingWorker, Worker, WorkerPhase,
};
use crate::templates::pool::{PoolRecoveryState, RecoveryEligibility};
use crate::templates::worker::{StopKind, stop_kind};

pub(super) enum AdmissionTarget {
    Assign,
    Queue,
    QueueFull,
    Unavailable,
}

pub(super) enum ManagementTarget {
    Bindable,
    Unavailable,
}

/// Classify one role slot for a submission.
///
/// A worker that stopped before it was ready, or whose start failed, keeps its
/// role open only while the recovery policy may replace it.
pub(super) fn classify_admission_target<Role, W, WorkerResult, Customer, Source>(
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
pub(super) fn classify_management_target<Role, W, WorkerResult, Customer, Source>(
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
