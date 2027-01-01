//! Policies shared by direct-worker pools.

use std::mem;

use super::super::worker::StopKind;
use crate::worker::{RestartLimit, RestartRelease};

/// Maximum number of accepted jobs that may wait in one admission queue.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BacklogCapacity {
    maximum: usize,
}

impl BacklogCapacity {
    /// Select the waiting-job limit. Zero permits only immediate assignment.
    #[must_use]
    pub const fn new(maximum: usize) -> Self {
        Self { maximum }
    }

    /// Return the configured waiting-job limit.
    #[must_use]
    pub const fn get(self) -> usize {
        self.maximum
    }

    /// Return the configured waiting-job limit.
    #[must_use]
    pub const fn maximum(self) -> usize {
        self.maximum
    }
}

/// Pool disposition when one worker role cannot recover.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PoolFailureReaction {
    /// Retire only the unavailable role and keep serving through other workers.
    RetireRole,
    /// Close the complete pool and begin actor-graph retirement.
    StopPool,
}

/// Simultaneous choices for recovering one direct-worker role.
///
/// The worker source and eligibility belong to [`PoolRecovery`]. Construction
/// consumes this product into its existing flat fields, performs no work and
/// changes no restart budget. A pool recovers individual roles; it needs no
/// coordinated restart strategy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecoveryPolicy {
    /// Bound replacement workers admitted in one sliding window.
    pub limit: RestartLimit,
    /// Select when an admitted replacement may be released.
    pub delay: RestartRelease,
    /// Select what happens if preparation or restart admission fails.
    pub failure: PoolFailureReaction,
}

/// Direct-worker eligibility, source, restart policy, and failure reaction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PoolRecovery<Source> {
    /// Recover after normal and abnormal worker stops.
    Permanent {
        /// Typed capability used by Bombay to prepare a replacement worker.
        source: Source,
        /// Sliding-window restart admission limit.
        limit: RestartLimit,
        /// Immediate or delayed release policy.
        release: RestartRelease,
        /// Disposition when preparation or restart admission fails.
        failure: PoolFailureReaction,
    },
    /// Recover only after abnormal worker stops.
    Transient {
        /// Typed capability used by Bombay to prepare a replacement worker.
        source: Source,
        /// Sliding-window restart admission limit.
        limit: RestartLimit,
        /// Immediate or delayed release policy.
        release: RestartRelease,
        /// Disposition when preparation or restart admission fails.
        failure: PoolFailureReaction,
    },
    /// Never create a replacement worker.
    Temporary {
        /// Disposition after the role retires.
        failure: PoolFailureReaction,
    },
}

impl<Source> PoolRecovery<Source> {
    /// Recover after every exact worker stop.
    #[must_use]
    pub const fn permanent(source: Source, policy: RecoveryPolicy) -> Self {
        let RecoveryPolicy {
            limit,
            delay: release,
            failure,
        } = policy;
        Self::Permanent {
            source,
            limit,
            release,
            failure,
        }
    }

    /// Recover only after abnormal worker stops.
    #[must_use]
    pub const fn transient(source: Source, policy: RecoveryPolicy) -> Self {
        let RecoveryPolicy {
            limit,
            delay: release,
            failure,
        } = policy;
        Self::Transient {
            source,
            limit,
            release,
            failure,
        }
    }

    /// Retire stopped workers without requiring a worker source.
    #[must_use]
    pub const fn temporary(failure: PoolFailureReaction) -> Self {
        Self::Temporary { failure }
    }
}

pub(in crate::templates) enum WorkerRecoverySource<Source> {
    Available(Source),
    AwaitingReturn,
}

pub(in crate::templates) enum WorkerRecoveryDecision<Source> {
    PrepareWorker(Source),
    WaitForSource,
    RetireRole,
    StopPool,
}

/// Whether a role gets a replacement after one worker stop.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::templates) enum RecoveryEligibility {
    Recoverable,
    Ineligible,
}

pub(in crate::templates) enum PoolRecoveryState<Source> {
    Permanent {
        source: WorkerRecoverySource<Source>,
        limit: RestartLimit,
        release: RestartRelease,
        failure: PoolFailureReaction,
    },
    Transient {
        source: WorkerRecoverySource<Source>,
        limit: RestartLimit,
        release: RestartRelease,
        failure: PoolFailureReaction,
    },
    Temporary {
        failure: PoolFailureReaction,
    },
}

impl<Source> From<PoolRecovery<Source>> for PoolRecoveryState<Source> {
    fn from(recovery: PoolRecovery<Source>) -> Self {
        match recovery {
            PoolRecovery::Permanent {
                source,
                limit,
                release,
                failure,
            } => Self::Permanent {
                source: WorkerRecoverySource::Available(source),
                limit,
                release,
                failure,
            },
            PoolRecovery::Transient {
                source,
                limit,
                release,
                failure,
            } => Self::Transient {
                source: WorkerRecoverySource::Available(source),
                limit,
                release,
                failure,
            },
            PoolRecovery::Temporary { failure } => Self::Temporary { failure },
        }
    }
}

impl<Source> PoolRecoveryState<Source> {
    pub(in crate::templates) const fn eligibility(&self, stop: StopKind) -> RecoveryEligibility {
        match (self, stop) {
            (Self::Permanent { .. }, _) | (Self::Transient { .. }, StopKind::Abnormal) => {
                RecoveryEligibility::Recoverable
            }
            (Self::Transient { .. }, StopKind::Normal) | (Self::Temporary { .. }, _) => {
                RecoveryEligibility::Ineligible
            }
        }
    }

    pub(in crate::templates) fn decide(
        &mut self,
        stop: StopKind,
    ) -> WorkerRecoveryDecision<Source> {
        match (self, stop) {
            (Self::Permanent { source, .. }, _)
            | (Self::Transient { source, .. }, StopKind::Abnormal) => source.claim(),
            (Self::Transient { failure, .. }, StopKind::Normal)
            | (Self::Temporary { failure }, _) => match failure {
                PoolFailureReaction::RetireRole => WorkerRecoveryDecision::RetireRole,
                PoolFailureReaction::StopPool => WorkerRecoveryDecision::StopPool,
            },
        }
    }

    pub(in crate::templates) const fn failure(&self) -> PoolFailureReaction {
        match self {
            Self::Permanent { failure, .. }
            | Self::Transient { failure, .. }
            | Self::Temporary { failure } => *failure,
        }
    }

    pub(in crate::templates) fn restore_source(&mut self, returned: Source) -> Result<(), Source> {
        let source = match self {
            Self::Permanent { source, .. } | Self::Transient { source, .. } => source,
            Self::Temporary { .. } => return Err(returned),
        };
        match source {
            WorkerRecoverySource::AwaitingReturn => {
                *source = WorkerRecoverySource::Available(returned);
                Ok(())
            }
            WorkerRecoverySource::Available(_) => Err(returned),
        }
    }

    pub(in crate::templates) fn claim_waiting_source(&mut self) -> Option<Source> {
        match self {
            Self::Permanent { source, .. } | Self::Transient { source, .. } => {
                source.claim_source()
            }
            Self::Temporary { .. } => None,
        }
    }
}

impl<Source> WorkerRecoverySource<Source> {
    fn claim(&mut self) -> WorkerRecoveryDecision<Source> {
        match self.claim_source() {
            Some(source) => WorkerRecoveryDecision::PrepareWorker(source),
            None => WorkerRecoveryDecision::WaitForSource,
        }
    }

    fn claim_source(&mut self) -> Option<Source> {
        match mem::replace(self, Self::AwaitingReturn) {
            Self::Available(source) => Some(source),
            Self::AwaitingReturn => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        BacklogCapacity, PoolFailureReaction, PoolRecovery, PoolRecoveryState, RecoveryPolicy,
        WorkerRecoveryDecision,
    };
    use crate::templates::worker::StopKind;
    use crate::worker::{RestartLimit, RestartRelease};

    #[test]
    fn backlog_capacity_and_generic_temporary_recovery_preserve_values() {
        let zero = BacklogCapacity::new(0);
        assert_eq!(zero.get(), 0);
        assert_eq!(zero.maximum(), 0);

        let twelve = BacklogCapacity::new(12);
        assert_eq!(twelve.get(), 12);
        assert_eq!(twelve.maximum(), 12);

        let retire = PoolRecovery::<u32>::temporary(PoolFailureReaction::RetireRole);
        assert_eq!(
            retire,
            PoolRecovery::Temporary {
                failure: PoolFailureReaction::RetireRole,
            }
        );

        let stop = PoolRecovery::<&str>::temporary(PoolFailureReaction::StopPool);
        assert_eq!(
            stop,
            PoolRecovery::Temporary {
                failure: PoolFailureReaction::StopPool,
            }
        );

        let mut permanent = PoolRecoveryState::from(PoolRecovery::permanent(
            99_u32,
            RecoveryPolicy {
                limit: RestartLimit::DEFAULT,
                delay: RestartRelease::default(),
                failure: PoolFailureReaction::RetireRole,
            },
        ));
        assert_eq!(permanent.claim_waiting_source(), Some(99));
        assert_eq!(permanent.claim_waiting_source(), None);
        assert_eq!(permanent.restore_source(99), Ok(()));
        let claimed = permanent.decide(StopKind::Normal);
        assert!(matches!(claimed, WorkerRecoveryDecision::PrepareWorker(99)));
    }
}
