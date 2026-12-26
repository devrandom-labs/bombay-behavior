//! One semantic role, its direct worker, and its own admission queue.

use std::collections::BTreeMap;

use behavior::{Behavior, BehaviorAddr, EndpointAddress};

use super::job::KeyedCustomer;
use crate::ChildStopped;
use crate::pool::BacklogCapacity;
use crate::templates::pool::assignment::{AdmissionOrdinal, CustomerJob};
use crate::templates::pool::worker::{
    CreatingWorker, Member, MemberState, ShutdownJoin, StoppingWorker, Worker, WorkerPhase,
};
use crate::templates::pool::{PoolRecoveryState, RecoveryEligibility};
use crate::templates::worker::{StopKind, stop_kind};
use crate::worker::StartupPlan;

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

pub(super) struct RoleCell<Role, W, P, Job, WorkerResult, Route>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(super) member: Member<Role, W, P, Job, WorkerResult, KeyedCustomer<Role, Route>>,
    pub(super) queue: BTreeMap<AdmissionOrdinal, CustomerJob<Job, KeyedCustomer<Role, Route>>>,
    pub(super) capacity: BacklogCapacity,
}

impl<Role, W, P, Job, WorkerResult, Route> RoleCell<Role, W, P, Job, WorkerResult, Route>
where
    W: Behavior,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(super) fn new(
        member: Member<Role, W, P, Job, WorkerResult, KeyedCustomer<Role, Route>>,
        capacity: BacklogCapacity,
    ) -> Self {
        Self {
            member,
            queue: BTreeMap::new(),
            capacity,
        }
    }

    pub(super) fn role(&self) -> &Role {
        self.member.role.role()
    }

    /// Classify this role for one submission.
    ///
    /// A worker that stopped before it was ready, or whose start failed, keeps
    /// its role open only while the recovery policy may replace it.
    pub(super) fn admission_target<Source>(
        &self,
        recovery: &PoolRecoveryState<Source>,
    ) -> AdmissionTarget {
        match &self.member.state {
            MemberState::Creating(CreatingWorker { stopped, .. })
            | MemberState::Worker(Worker {
                phase:
                    WorkerPhase::Initializing { stopped, .. }
                    | WorkerPhase::StartupRequested { stopped, .. }
                    | WorkerPhase::Starting { stopped, .. },
                ..
            }) => match Self::eligibility(stopped.as_ref(), recovery) {
                RecoveryEligibility::Recoverable => self.queue_target(),
                RecoveryEligibility::Ineligible => AdmissionTarget::Unavailable,
            },
            MemberState::Worker(Worker {
                phase:
                    WorkerPhase::Stopping {
                        worker: StoppingWorker::Unready,
                        join,
                    },
                ..
            }) => match Self::drain_eligibility(join, recovery) {
                RecoveryEligibility::Recoverable => self.queue_target(),
                RecoveryEligibility::Ineligible => AdmissionTarget::Unavailable,
            },
            MemberState::Worker(Worker {
                phase: WorkerPhase::Idle,
                ..
            }) => AdmissionTarget::Assign,
            MemberState::Worker(Worker {
                phase: WorkerPhase::WaitingForStartup { .. } | WorkerPhase::Busy(_),
                ..
            })
            | MemberState::Recovering(_) => self.queue_target(),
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

    /// Classify this role as the target of one binding change.
    pub(super) fn management_target<Source>(
        &self,
        recovery: &PoolRecoveryState<Source>,
    ) -> ManagementTarget {
        match &self.member.state {
            MemberState::Creating(CreatingWorker { stopped, .. })
            | MemberState::Worker(Worker {
                phase:
                    WorkerPhase::Initializing { stopped, .. }
                    | WorkerPhase::StartupRequested { stopped, .. }
                    | WorkerPhase::Starting { stopped, .. },
                ..
            }) => match Self::eligibility(stopped.as_ref(), recovery) {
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
            }) => match Self::drain_eligibility(join, recovery) {
                RecoveryEligibility::Recoverable => ManagementTarget::Bindable,
                RecoveryEligibility::Ineligible => ManagementTarget::Unavailable,
            },
            MemberState::Worker(Worker {
                phase:
                    WorkerPhase::WaitingForStartup { .. } | WorkerPhase::Idle | WorkerPhase::Busy(_),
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

    fn eligibility<Source>(
        stopped: Option<&ChildStopped<BehaviorAddr<W>>>,
        recovery: &PoolRecoveryState<Source>,
    ) -> RecoveryEligibility {
        stopped.map_or(RecoveryEligibility::Recoverable, |stopped| {
            recovery.eligibility(stop_kind(&stopped.outcome))
        })
    }

    /// Whether recovery may still replace a worker whose start failed.
    ///
    /// Recovery decides by the exact stop. Until that arrives, only a policy
    /// that would not replace even a crashed worker rules a replacement out.
    fn drain_eligibility<Source>(
        join: &ShutdownJoin<W::Protocol, BehaviorAddr<W>>,
        recovery: &PoolRecoveryState<Source>,
    ) -> RecoveryEligibility {
        recovery.eligibility(
            join.observed_stop()
                .map_or(StopKind::Abnormal, |stopped| stop_kind(&stopped.outcome)),
        )
    }

    fn queue_target(&self) -> AdmissionTarget {
        match self.queue.len().cmp(&self.capacity.maximum()) {
            core::cmp::Ordering::Less => AdmissionTarget::Queue,
            core::cmp::Ordering::Equal | core::cmp::Ordering::Greater => AdmissionTarget::QueueFull,
        }
    }
}
