//! Fixed-supervisor naming of shared restart denials and proposals.

use core::num::NonZeroUsize;
use std::time::Instant;

use super::super::RestartLimit;
use super::super::role::MemberRole;
use super::RestartBudget;
use crate::templates::restart::{
    RestartAdmission as SharedRestartAdmission, RestartDenial, RestartProposal, RestartRelease,
    RestartReleaseFailure,
};

/// Exact reason an otherwise prepared fixed-roster recovery was denied.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecoveryDenialReason {
    /// The supervisor cannot issue another non-reused recovery ticket.
    RecoveryTicketsExhausted,
    /// The supervisor cannot issue another non-reused restart-timer identity.
    RestartTimersExhausted,
    /// The active inclusive-window charge plus this request exceeds the limit.
    RestartLimitReached {
        /// Replacement attempts still active inside the configured window.
        active: u32,
        /// Positive replacement count requested by this complete recovery.
        requested: NonZeroUsize,
        /// Configured maximum active replacement count.
        maximum: u32,
    },
    /// The interpreter-authored stop time regressed.
    ///
    /// Workers stop concurrently, so the supervisor accepts their stops in any
    /// order: a stop stamped before the latest accepted one counts from that
    /// later time. The supervisor therefore never reports this reason.
    ClockRegressed {
        /// Latest time accepted by the restart history.
        previous: Instant,
        /// Regressing time carried by the triggering worker stop.
        observed: Instant,
    },
    /// The triggering role's checked lifetime recovery count cannot advance.
    RecoveryCountExhausted {
        /// Greatest admitted recovery count representable by this policy.
        admitted: u32,
    },
    /// Checked release-delay calculation failed.
    ReleaseCalculationFailed(RestartReleaseFailure),
}

pub(in super::super) enum RestartAdmission<'a> {
    Proposed(RestartProposal<'a>),
    Denied {
        budget: RestartBudget,
        reason: RecoveryDenialReason,
    },
}

impl RecoveryDenialReason {
    fn restart(reason: RestartDenial) -> Self {
        match reason {
            RestartDenial::RestartLimitReached {
                active,
                requested,
                maximum,
            } => Self::RestartLimitReached {
                active,
                requested,
                maximum,
            },
            RestartDenial::RecoveryCountExhausted { admitted } => {
                Self::RecoveryCountExhausted { admitted }
            }
            RestartDenial::ReleaseCalculationFailed(reason) => {
                Self::ReleaseCalculationFailed(reason)
            }
        }
    }
}

pub(in super::super) fn admit_restart<'a, Role>(
    role: &'a mut MemberRole<Role>,
    budget: RestartBudget,
    limit: RestartLimit,
    release: RestartRelease,
    observed_at: Instant,
    replacements: NonZeroUsize,
) -> RestartAdmission<'a> {
    match crate::templates::restart::admit_restart(
        role.recovery_count(),
        budget,
        limit,
        release,
        observed_at,
        replacements,
    ) {
        SharedRestartAdmission::Proposed(proposal) => RestartAdmission::Proposed(proposal),
        SharedRestartAdmission::Denied { budget, reason } => RestartAdmission::Denied {
            budget,
            reason: RecoveryDenialReason::restart(reason),
        },
    }
}
