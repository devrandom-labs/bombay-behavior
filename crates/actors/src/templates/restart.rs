//! Checked restart admission shared by fixed supervision and direct pools.

use core::cmp::Ordering;
use core::num::{NonZeroU32, NonZeroUsize};
use core::time::Duration;
use std::collections::VecDeque;
use std::time::Instant;

use thiserror::Error;

/// Sliding-window admission limit for automatic worker replacement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RestartLimit {
    maximum: u32,
    window: Duration,
}

impl RestartLimit {
    /// Default sliding-window allowance: 3 replacements within 5 seconds.
    pub const DEFAULT: Self = Self::new(3, Duration::from_secs(5));

    /// Define the admitted replacement count and inclusive time window.
    #[must_use]
    pub const fn new(maximum: u32, window: Duration) -> Self {
        Self { maximum, window }
    }

    /// Maximum replacements admitted within [`Self::window`].
    #[must_use]
    pub const fn max_restarts(self) -> u32 {
        self.maximum
    }

    /// Inclusive time window over which replacements are counted.
    #[must_use]
    pub const fn window(self) -> Duration {
        self.window
    }

    /// Multiply [`Self::max_restarts`] by a positive `factor`, returning `None`
    /// when `factor` is zero, `factor` exceeds `u32::MAX as usize`, or the
    /// scaled maximum exceeds `u32::MAX`.
    #[must_use]
    pub const fn checked_scale(self, factor: usize) -> Option<Self> {
        if factor == 0 || factor > u32::MAX as usize {
            return None;
        }
        let Some(scaled) = self.maximum.checked_mul(factor as u32) else {
            return None;
        };
        Some(Self::new(scaled, self.window))
    }
}

impl Default for RestartLimit {
    fn default() -> Self {
        Self::DEFAULT
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RestartReleaseSchedule {
    Immediate,
    Constant {
        delay: Duration,
    },
    Linear {
        initial: Duration,
        maximum: Duration,
    },
    Exponential {
        initial: Duration,
        maximum: Duration,
    },
}

/// Checked delay schedule for successive automatic recoveries.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RestartRelease {
    schedule: RestartReleaseSchedule,
}

impl Default for RestartRelease {
    fn default() -> Self {
        Self::immediate()
    }
}

/// Invalid delay configuration rejected before an aggregate exists.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum RestartReleaseError {
    /// A delayed schedule used a zero duration.
    #[error("restart release delay must be positive")]
    ZeroDelay,
    /// A growing schedule capped its delay below the initial duration.
    #[error("restart release maximum must not be below its initial delay")]
    MaximumBelowInitial,
}

/// Exact automatic-release calculation failure.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum RestartReleaseFailure {
    /// Checked delay arithmetic exceeded the representable duration.
    #[error("restart release delay arithmetic overflowed")]
    DurationOverflow,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::templates) enum RecoveryRelease {
    Immediate,
    Delayed(Duration),
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::templates) struct RecoveryCount {
    admitted: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::templates) struct RecoveryOrdinal(NonZeroU32);

pub(in crate::templates) struct ProposedRecovery<'a> {
    count: &'a mut RecoveryCount,
    ordinal: RecoveryOrdinal,
}

pub(in crate::templates) enum RecoveryProposal<'a> {
    Available(ProposedRecovery<'a>),
    Exhausted { admitted: u32 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct RestartCharge {
    observed_at: Instant,
    replacements: NonZeroU32,
}

#[derive(Debug, Eq, PartialEq)]
pub(in crate::templates) struct RestartBudget {
    charges: VecDeque<RestartCharge>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::templates) enum RestartDenial {
    RestartLimitReached {
        active: u32,
        requested: NonZeroUsize,
        maximum: u32,
    },
    RecoveryCountExhausted {
        admitted: u32,
    },
    ReleaseCalculationFailed(RestartReleaseFailure),
}

pub(in crate::templates) enum RestartAdmission<'a> {
    Proposed(RestartProposal<'a>),
    Denied {
        budget: RestartBudget,
        reason: RestartDenial,
    },
}

pub(in crate::templates) struct RestartProposal<'a> {
    recovery: ProposedRecovery<'a>,
    budget: RestartBudget,
    expired: usize,
    charge: RestartCharge,
    release: RecoveryRelease,
}

enum BudgetCheck {
    Admitted {
        expired: usize,
        charge: RestartCharge,
    },
    Denied(RestartDenial),
}

impl RecoveryCount {
    pub(in crate::templates) const fn new() -> Self {
        Self { admitted: 0 }
    }

    pub(in crate::templates) fn propose(&mut self) -> RecoveryProposal<'_> {
        match self.admitted.checked_add(1).and_then(NonZeroU32::new) {
            Some(next) => RecoveryProposal::Available(ProposedRecovery {
                count: self,
                ordinal: RecoveryOrdinal(next),
            }),
            None => RecoveryProposal::Exhausted {
                admitted: self.admitted,
            },
        }
    }

    /// Name the newest admitted recovery, or nothing before the first one.
    ///
    /// Acceptance alone advances this count, and each acceptance leads to one
    /// replacement. A worker that is starting while this is present is therefore
    /// that replacement, and an initial worker starts while it is absent.
    pub(in crate::templates) fn latest(self) -> Option<RecoveryOrdinal> {
        NonZeroU32::new(self.admitted).map(RecoveryOrdinal)
    }

    #[cfg(test)]
    const fn from_admitted(admitted: u32) -> Self {
        Self { admitted }
    }

    #[cfg(test)]
    const fn admitted(self) -> u32 {
        self.admitted
    }
}

impl RecoveryOrdinal {
    pub(in crate::templates) const fn get(self) -> u32 {
        self.0.get()
    }
}

impl From<RecoveryOrdinal> for NonZeroU32 {
    fn from(ordinal: RecoveryOrdinal) -> Self {
        ordinal.0
    }
}

impl ProposedRecovery<'_> {
    pub(in crate::templates) const fn ordinal(&self) -> RecoveryOrdinal {
        self.ordinal
    }

    pub(in crate::templates) fn accept(self) {
        self.count.admitted = self.ordinal.get();
    }

    pub(in crate::templates) fn decline(self) {}
}

impl RestartBudget {
    pub(in crate::templates) const fn empty() -> Self {
        Self {
            charges: VecDeque::new(),
        }
    }

    fn preview(
        &self,
        limit: RestartLimit,
        observed_at: Instant,
        replacements: NonZeroUsize,
    ) -> BudgetCheck {
        // Each worker stamps its own stop, so stops may be reported out of
        // order. One reported after a later stamp is charged at that stamp.
        let observed_at = self
            .charges
            .back()
            .map_or(observed_at, |latest| latest.observed_at.max(observed_at));

        let cutoff = observed_at.checked_sub(limit.window);
        let expired = cutoff.map_or(0, |cutoff| {
            self.charges
                .partition_point(|charge| charge.observed_at < cutoff)
        });
        let active = self
            .charges
            .range(expired..)
            .try_fold(0_u32, |active, charge| {
                active.checked_add(charge.replacements.get())
            })
            .expect("committed restart charges are bounded by their accepted u32 limit");

        let charge = match u32::try_from(replacements.get())
            .ok()
            .and_then(NonZeroU32::new)
        {
            Some(charge) => charge,
            None => {
                return BudgetCheck::Denied(RestartDenial::RestartLimitReached {
                    active,
                    requested: replacements,
                    maximum: limit.maximum,
                });
            }
        };

        let total = match active.checked_add(charge.get()) {
            Some(total) => total,
            None => {
                return BudgetCheck::Denied(RestartDenial::RestartLimitReached {
                    active,
                    requested: replacements,
                    maximum: limit.maximum,
                });
            }
        };
        match total.cmp(&limit.maximum) {
            Ordering::Greater => {
                return BudgetCheck::Denied(RestartDenial::RestartLimitReached {
                    active,
                    requested: replacements,
                    maximum: limit.maximum,
                });
            }
            Ordering::Less | Ordering::Equal => {}
        }

        BudgetCheck::Admitted {
            expired,
            charge: RestartCharge {
                observed_at,
                replacements: charge,
            },
        }
    }

    #[cfg(test)]
    fn latest(&self) -> Option<(Instant, NonZeroU32)> {
        self.charges
            .back()
            .map(|charge| (charge.observed_at, charge.replacements))
    }

    #[cfg(test)]
    fn retained_len(&self) -> usize {
        self.charges.len()
    }
}

/// Verdict of recording one replacement against a [`SlidingRestartWindow`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RestartWindowVerdict {
    /// The replacement fits within the configured [`RestartLimit`] and was recorded.
    WithinLimit,
    /// Recording another replacement at the supplied instant would exceed [`RestartLimit`].
    Exceeded,
}

/// Route-free inclusive-cutoff sliding window for [`RestartLimit`] admission.
///
/// Timestamps older than the latest recorded charge are clamped monotonically
/// to that latest stamp, matching supervisor and pool restart-budget semantics.
#[derive(Debug, Eq, PartialEq)]
pub struct SlidingRestartWindow {
    limit: RestartLimit,
    budget: RestartBudget,
}

impl SlidingRestartWindow {
    /// Construct an empty sliding window governed by `limit`.
    #[must_use]
    pub const fn new(limit: RestartLimit) -> Self {
        Self {
            limit,
            budget: RestartBudget::empty(),
        }
    }

    /// Configured [`RestartLimit`] of this window.
    #[must_use]
    pub const fn limit(&self) -> RestartLimit {
        self.limit
    }

    /// Clear all recorded charges without changing [`Self::limit`].
    pub fn reset(&mut self) {
        self.budget.charges.clear();
    }

    /// Record one replacement at `observed_at` when [`Self::limit`] permits it.
    ///
    /// Expired charges strictly older than `observed_at - limit.window()` are
    /// pruned when admitted; charges on the exact cutoff remain active. When
    /// [`RestartWindowVerdict::Exceeded`] is returned, retained charges are
    /// left unchanged.
    #[must_use]
    pub fn record(&mut self, observed_at: Instant) -> RestartWindowVerdict {
        match self
            .budget
            .preview(self.limit, observed_at, NonZeroUsize::MIN)
        {
            BudgetCheck::Admitted { expired, charge } => {
                for _ in 0..expired {
                    self.budget.charges.pop_front();
                }
                self.budget.charges.push_back(charge);
                RestartWindowVerdict::WithinLimit
            }
            BudgetCheck::Denied(_) => RestartWindowVerdict::Exceeded,
        }
    }
}

impl RestartProposal<'_> {
    pub(in crate::templates) const fn ordinal(&self) -> RecoveryOrdinal {
        self.recovery.ordinal()
    }

    pub(in crate::templates) const fn release(&self) -> RecoveryRelease {
        self.release
    }

    pub(in crate::templates) fn accept(mut self) -> RestartBudget {
        self.recovery.accept();
        for _ in 0..self.expired {
            self.budget.charges.pop_front();
        }
        self.budget.charges.push_back(self.charge);
        self.budget
    }

    pub(in crate::templates) fn decline(self) -> RestartBudget {
        self.recovery.decline();
        self.budget
    }
}

impl RestartRelease {
    /// Release every eligible recovery without a timer prerequisite.
    #[must_use]
    pub const fn immediate() -> Self {
        Self {
            schedule: RestartReleaseSchedule::Immediate,
        }
    }

    /// Use one positive delay for every eligible recovery.
    pub fn constant(delay: Duration) -> Result<Self, RestartReleaseError> {
        let delay = Self::positive(delay)?;
        Ok(Self {
            schedule: RestartReleaseSchedule::Constant { delay },
        })
    }

    /// Increase delay linearly from a positive initial value, capped at a maximum.
    ///
    /// Arithmetic overflow of `initial * ordinal` denies the recovery with
    /// [`RestartReleaseFailure::DurationOverflow`] rather than clamping to `maximum`.
    pub fn linear(initial: Duration, maximum: Duration) -> Result<Self, RestartReleaseError> {
        let (initial, maximum) = Self::growth(initial, maximum)?;
        Ok(Self {
            schedule: RestartReleaseSchedule::Linear { initial, maximum },
        })
    }

    /// Increase delay exponentially from a positive initial value up to a maximum.
    ///
    /// Growth beyond every representable duration also yields the maximum.
    pub fn exponential(initial: Duration, maximum: Duration) -> Result<Self, RestartReleaseError> {
        let (initial, maximum) = Self::growth(initial, maximum)?;
        Ok(Self {
            schedule: RestartReleaseSchedule::Exponential { initial, maximum },
        })
    }

    fn calculate(self, ordinal: RecoveryOrdinal) -> Result<RecoveryRelease, RestartReleaseFailure> {
        let delayed = match self.schedule {
            RestartReleaseSchedule::Immediate => return Ok(RecoveryRelease::Immediate),
            RestartReleaseSchedule::Constant { delay } => delay,
            RestartReleaseSchedule::Linear { initial, maximum } => {
                multiply(initial, ordinal.get().into())?.min(maximum)
            }
            RestartReleaseSchedule::Exponential { initial, maximum } => {
                let shift = ordinal
                    .get()
                    .checked_sub(1)
                    .expect("recovery ordinal is positive");
                1_u128
                    .checked_shl(shift)
                    .and_then(|factor| multiply(initial, factor).ok())
                    .map_or(maximum, |delay| delay.min(maximum))
            }
        };
        Ok(RecoveryRelease::Delayed(delayed))
    }

    fn positive(delay: Duration) -> Result<Duration, RestartReleaseError> {
        match delay.cmp(&Duration::ZERO) {
            Ordering::Equal => Err(RestartReleaseError::ZeroDelay),
            Ordering::Less | Ordering::Greater => Ok(delay),
        }
    }

    fn growth(
        initial: Duration,
        maximum: Duration,
    ) -> Result<(Duration, Duration), RestartReleaseError> {
        let initial = Self::positive(initial)?;
        match maximum.cmp(&initial) {
            Ordering::Less => Err(RestartReleaseError::MaximumBelowInitial),
            Ordering::Equal | Ordering::Greater => Ok((initial, maximum)),
        }
    }
}

pub(in crate::templates) fn admit_restart(
    count: &mut RecoveryCount,
    budget: RestartBudget,
    limit: RestartLimit,
    release: RestartRelease,
    observed_at: Instant,
    replacements: NonZeroUsize,
) -> RestartAdmission<'_> {
    let recovery = match count.propose() {
        RecoveryProposal::Available(proposal) => proposal,
        RecoveryProposal::Exhausted { admitted } => {
            return RestartAdmission::Denied {
                budget,
                reason: RestartDenial::RecoveryCountExhausted { admitted },
            };
        }
    };
    let (expired, charge) = match budget.preview(limit, observed_at, replacements) {
        BudgetCheck::Admitted { expired, charge } => (expired, charge),
        BudgetCheck::Denied(reason) => {
            recovery.decline();
            return RestartAdmission::Denied { budget, reason };
        }
    };
    match release.calculate(recovery.ordinal()) {
        Ok(release) => RestartAdmission::Proposed(RestartProposal {
            recovery,
            budget,
            expired,
            charge,
            release,
        }),
        Err(reason) => {
            recovery.decline();
            RestartAdmission::Denied {
                budget,
                reason: RestartDenial::ReleaseCalculationFailed(reason),
            }
        }
    }
}

fn multiply(duration: Duration, factor: u128) -> Result<Duration, RestartReleaseFailure> {
    let nanoseconds = duration
        .as_nanos()
        .checked_mul(factor)
        .ok_or(RestartReleaseFailure::DurationOverflow)?;
    let seconds = u64::try_from(nanoseconds / 1_000_000_000)
        .map_err(|_| RestartReleaseFailure::DurationOverflow)?;
    let subsecond = u32::try_from(nanoseconds % 1_000_000_000)
        .map_err(|_| RestartReleaseFailure::DurationOverflow)?;
    Ok(Duration::new(seconds, subsecond))
}

#[cfg(test)]
mod tests {
    use core::num::{NonZeroU32, NonZeroUsize};
    use std::time::{Duration, Instant};

    use super::{
        RecoveryCount, RecoveryRelease, RestartAdmission, RestartBudget, RestartDenial,
        RestartLimit, RestartRelease, RestartReleaseFailure, RestartWindowVerdict,
        SlidingRestartWindow, admit_restart,
    };

    fn workers(count: usize) -> NonZeroUsize {
        NonZeroUsize::new(count).expect("test worker count is positive")
    }

    fn charge(count: u32) -> NonZeroU32 {
        NonZeroU32::new(count).expect("test charge is positive")
    }

    /// Release delays of the first `recoveries` admitted restarts.
    fn delays(release: RestartRelease, recoveries: usize) -> Vec<Duration> {
        let observed = Instant::now();
        let mut count = RecoveryCount::new();
        (0..recoveries)
            .map(|_| {
                let RestartAdmission::Proposed(proposal) = admit_restart(
                    &mut count,
                    RestartBudget::empty(),
                    RestartLimit::new(1, Duration::from_secs(10)),
                    release,
                    observed,
                    workers(1),
                ) else {
                    panic!("a restart within an empty budget is proposed")
                };
                let RecoveryRelease::Delayed(delay) = proposal.release() else {
                    panic!("a growing schedule delays every restart")
                };
                proposal.accept();
                delay
            })
            .collect()
    }

    #[test]
    fn linear_release_adds_the_initial_delay_until_the_maximum() {
        let release = RestartRelease::linear(Duration::from_millis(750), Duration::from_secs(3))
            .expect("valid release policy");
        assert_eq!(
            delays(release, 5),
            [750, 1_500, 2_250, 3_000, 3_000].map(Duration::from_millis)
        );
    }

    #[test]
    fn exponential_release_doubles_the_initial_delay_until_the_maximum() {
        let release =
            RestartRelease::exponential(Duration::from_millis(750), Duration::from_secs(5))
                .expect("valid release policy");
        assert_eq!(
            delays(release, 5),
            [750, 1_500, 3_000, 5_000, 5_000].map(Duration::from_millis)
        );
    }

    #[test]
    fn unrepresentable_exponential_growth_releases_at_the_maximum() {
        // One second doubled 64 times exceeds a duration's seconds, and the
        // 129th recovery shifts the factor out of its integer.
        let release = RestartRelease::exponential(Duration::from_secs(1), Duration::from_secs(5))
            .expect("valid release policy");
        let delays = delays(release, 130);
        assert_eq!(delays[..3], [1, 2, 4].map(Duration::from_secs));
        assert_eq!(delays[3..], [Duration::from_secs(5); 127]);
    }

    #[test]
    fn stop_reported_after_a_later_one_is_charged_at_the_later_time() {
        let earlier = Instant::now();
        let later = earlier + Duration::from_secs(10);
        let limit = RestartLimit::new(2, Duration::from_secs(10));
        let mut count = RecoveryCount::new();
        let mut budget = RestartBudget::empty();
        for observed in [later, earlier] {
            let RestartAdmission::Proposed(proposal) = admit_restart(
                &mut count,
                budget,
                limit,
                RestartRelease::immediate(),
                observed,
                workers(1),
            ) else {
                panic!("two restarts within the limit are proposed")
            };
            budget = proposal.accept();
            assert_eq!(budget.latest(), Some((later, charge(1))));
        }
        let RestartAdmission::Denied { reason, .. } = admit_restart(
            &mut count,
            budget,
            limit,
            RestartRelease::immediate(),
            earlier,
            workers(1),
        ) else {
            panic!("the reordered stop still counts against the limit")
        };
        assert_eq!(
            reason,
            RestartDenial::RestartLimitReached {
                active: 2,
                requested: workers(1),
                maximum: 2,
            }
        );
    }

    #[test]
    fn count_budget_and_release_commit_together() {
        let observed = Instant::now();
        let mut count = RecoveryCount::new();
        let RestartAdmission::Proposed(proposal) = admit_restart(
            &mut count,
            RestartBudget::empty(),
            RestartLimit::new(2, Duration::from_secs(10)),
            RestartRelease::immediate(),
            observed,
            workers(2),
        ) else {
            panic!("valid restart is proposed")
        };
        assert_eq!(proposal.ordinal().get(), 1);
        let release = proposal.release();
        assert_eq!(release, RecoveryRelease::Immediate);
        let budget = proposal.accept();
        assert_eq!(count.admitted(), 1);
        assert_eq!(budget.latest(), Some((observed, charge(2))));
    }

    #[test]
    fn denial_preserves_count_and_budget() {
        let observed = Instant::now();
        let mut count = RecoveryCount::new();
        let budget = RestartBudget::empty();
        let RestartAdmission::Denied { budget, reason } = admit_restart(
            &mut count,
            budget,
            RestartLimit::new(0, Duration::from_secs(10)),
            RestartRelease::immediate(),
            observed,
            workers(1),
        ) else {
            panic!("zero maximum denies the restart")
        };
        assert_eq!(count.admitted(), 0);
        assert_eq!(budget.latest(), None);
        assert_eq!(
            reason,
            RestartDenial::RestartLimitReached {
                active: 0,
                requested: NonZeroUsize::MIN,
                maximum: 0,
            }
        );
    }

    #[test]
    fn release_failure_does_not_commit_count_or_budget() {
        let observed = Instant::now();
        let mut count = RecoveryCount::from_admitted(95);
        let release = RestartRelease::linear(Duration::from_secs(u64::MAX / 2), Duration::MAX)
            .expect("valid release policy");
        let RestartAdmission::Denied { budget, reason } = admit_restart(
            &mut count,
            RestartBudget::empty(),
            RestartLimit::new(1, Duration::from_secs(10)),
            release,
            observed,
            workers(1),
        ) else {
            panic!("unrepresentable release is denied")
        };
        assert_eq!(count.admitted(), 95);
        assert_eq!(budget.latest(), None);
        assert_eq!(
            reason,
            RestartDenial::ReleaseCalculationFailed(RestartReleaseFailure::DurationOverflow)
        );
    }

    #[test]
    fn maximum_committed_budget_has_only_proposal_or_denial() {
        let observed = Instant::now();
        let mut count = RecoveryCount::new();
        let budget = match admit_restart(
            &mut count,
            RestartBudget::empty(),
            RestartLimit::new(u32::MAX, Duration::from_secs(10)),
            RestartRelease::immediate(),
            observed,
            workers(u32::MAX as usize),
        ) {
            RestartAdmission::Proposed(proposal) => proposal.accept(),
            RestartAdmission::Denied { .. } => panic!("the maximum charge is representable"),
        };
        assert_eq!(count.admitted(), 1);
        assert_eq!(budget.latest(), Some((observed, charge(u32::MAX))));

        match admit_restart(
            &mut count,
            budget,
            RestartLimit::new(u32::MAX, Duration::from_secs(10)),
            RestartRelease::immediate(),
            observed,
            workers(1),
        ) {
            RestartAdmission::Proposed(_) => panic!("the successor exceeds the maximum"),
            RestartAdmission::Denied { budget, reason } => {
                assert_eq!(count.admitted(), 1);
                assert_eq!(budget.latest(), Some((observed, charge(u32::MAX))));
                assert_eq!(
                    reason,
                    RestartDenial::RestartLimitReached {
                        active: u32::MAX,
                        requested: workers(1),
                        maximum: u32::MAX,
                    }
                );
            }
        }
    }

    #[test]
    fn sliding_window_is_inclusive_at_cutoff_and_pops_expired_front_charges() {
        let start = Instant::now();
        let window = Duration::from_secs(10);
        let limit = RestartLimit::new(3, window);
        let mut count = RecoveryCount::new();

        let RestartAdmission::Proposed(first) = admit_restart(
            &mut count,
            RestartBudget::empty(),
            limit,
            RestartRelease::immediate(),
            start,
            workers(2),
        ) else {
            panic!("first restart within empty budget is proposed")
        };
        let budget = first.accept();
        assert_eq!(budget.retained_len(), 1);

        // At `start + window`, the initial charge is on the inclusive cutoff
        // and still active: 2 + 1 == 3 succeeds and retains both charges.
        let cutoff = start + window;
        let RestartAdmission::Proposed(second) = admit_restart(
            &mut count,
            budget,
            limit,
            RestartRelease::immediate(),
            cutoff,
            workers(1),
        ) else {
            panic!("inclusive window cutoff still admits remaining slot")
        };
        let budget = second.accept();
        assert_eq!(budget.retained_len(), 2);

        // Another restart at `cutoff` must be denied because the `start`
        // charge (weight 2) has not yet expired.
        let RestartAdmission::Denied { budget, reason } = admit_restart(
            &mut count,
            budget,
            limit,
            RestartRelease::immediate(),
            cutoff,
            workers(1),
        ) else {
            panic!("inclusive window cutoff must retain the start charge")
        };
        assert_eq!(
            reason,
            RestartDenial::RestartLimitReached {
                active: 3,
                requested: workers(1),
                maximum: 3,
            }
        );
        assert_eq!(budget.retained_len(), 2);

        // Declining a post-window proposal must leave the existing queue untouched.
        let after_window = cutoff + Duration::from_nanos(1);
        let RestartAdmission::Proposed(declined) = admit_restart(
            &mut count,
            budget,
            limit,
            RestartRelease::immediate(),
            after_window,
            workers(2),
        ) else {
            panic!("one nanosecond past the window expires the start charge")
        };
        let budget = declined.decline();
        assert_eq!(count.admitted(), 2);
        assert_eq!(budget.retained_len(), 2);

        // Accepting pops the expired front charge (`start`) and retains only
        // `cutoff` plus `after_window`.
        let RestartAdmission::Proposed(accepted) = admit_restart(
            &mut count,
            budget,
            limit,
            RestartRelease::immediate(),
            after_window,
            workers(2),
        ) else {
            panic!("expired start charge frees two slots")
        };
        let budget = accepted.accept();
        assert_eq!(count.admitted(), 3);
        assert_eq!(budget.retained_len(), 2);
        assert_eq!(budget.latest(), Some((after_window, charge(2))));
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn oversized_worker_request_is_an_unchanged_limit_denial() {
        let observed = Instant::now();
        let mut count = RecoveryCount::new();
        let requested = workers(u32::MAX as usize + 1);
        match admit_restart(
            &mut count,
            RestartBudget::empty(),
            RestartLimit::new(u32::MAX, Duration::from_secs(10)),
            RestartRelease::immediate(),
            observed,
            requested,
        ) {
            RestartAdmission::Proposed(_) => panic!("the request exceeds the charge width"),
            RestartAdmission::Denied { budget, reason } => {
                assert_eq!(count.admitted(), 0);
                assert_eq!(budget.latest(), None);
                assert_eq!(
                    reason,
                    RestartDenial::RestartLimitReached {
                        active: 0,
                        requested,
                        maximum: u32::MAX,
                    }
                );
            }
        }
    }

    #[test]
    fn restart_limit_defaults_getters_and_checked_scale_cover_all_arithmetic_edges() {
        assert_eq!(
            RestartLimit::DEFAULT,
            RestartLimit::new(3, Duration::from_secs(5))
        );
        assert_eq!(RestartLimit::default(), RestartLimit::DEFAULT);
        assert_eq!(RestartLimit::DEFAULT.max_restarts(), 3);
        assert_eq!(RestartLimit::DEFAULT.window(), Duration::from_secs(5));
        assert_eq!(RestartRelease::default(), RestartRelease::immediate());

        assert_eq!(RestartLimit::DEFAULT.checked_scale(0), None);
        assert_eq!(
            RestartLimit::new(0, Duration::from_secs(2)).checked_scale(0),
            None
        );
        assert_eq!(
            RestartLimit::DEFAULT.checked_scale(4),
            Some(RestartLimit::new(12, Duration::from_secs(5)))
        );

        let unit = RestartLimit::new(1, Duration::from_secs(7));
        assert_eq!(
            unit.checked_scale(u32::MAX as usize),
            Some(RestartLimit::new(u32::MAX, Duration::from_secs(7)))
        );

        let pair = RestartLimit::new(2, Duration::from_secs(7));
        assert_eq!(pair.checked_scale((u32::MAX as usize / 2) + 1), None);

        #[cfg(target_pointer_width = "64")]
        assert_eq!(unit.checked_scale((u32::MAX as usize) + 1), None);
    }

    #[test]
    fn sliding_restart_window_enforces_inclusive_cutoff_pruning_clamping_and_reset() {
        let origin = Instant::now();
        let limit = RestartLimit::new(2, Duration::from_secs(10));
        let mut window = SlidingRestartWindow::new(limit);
        assert_eq!(window.limit(), limit);

        let first = window.record(origin);
        assert_eq!(first, RestartWindowVerdict::WithinLimit);
        assert_eq!(window.budget.retained_len(), 1);

        let later = origin + Duration::from_secs(4);
        let second = window.record(later);
        assert_eq!(second, RestartWindowVerdict::WithinLimit);
        assert_eq!(window.budget.retained_len(), 2);

        // Inclusive cutoff: origin + 10s still counts `origin`.
        let on_cutoff = origin + Duration::from_secs(10);
        let exceeded = window.record(on_cutoff);
        assert_eq!(exceeded, RestartWindowVerdict::Exceeded);
        assert_eq!(window.budget.retained_len(), 2);

        // Strictly past cutoff: origin + 10s + 1ns expires `origin` and pops it.
        let past_cutoff = on_cutoff + Duration::from_nanos(1);
        let third = window.record(past_cutoff);
        assert_eq!(third, RestartWindowVerdict::WithinLimit);
        assert_eq!(window.budget.retained_len(), 2);

        // Out-of-order earlier stamp clamps to latest (`past_cutoff`), where 2 charges remain active.
        let regressed = window.record(origin);
        assert_eq!(regressed, RestartWindowVerdict::Exceeded);

        window.reset();
        assert_eq!(window.budget.retained_len(), 0);
        let after_reset = window.record(origin);
        assert_eq!(after_reset, RestartWindowVerdict::WithinLimit);
        assert_eq!(window.budget.retained_len(), 1);

        let mut zero_limit =
            SlidingRestartWindow::new(RestartLimit::new(0, Duration::from_secs(5)));
        let zero_verdict = zero_limit.record(origin);
        assert_eq!(zero_verdict, RestartWindowVerdict::Exceeded);
    }
}
