//! Bounded multi-flight and partitioned circuit admission with monotonic timer evidence.

mod partitioned;

use core::num::{NonZeroU32, NonZeroUsize};
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};

#[cfg(test)]
use behavior::Recipient;
use behavior::{
    Actions, Address, Behavior, BehaviorActed, BehaviorBase, EventLayer, InterpreterRequests,
    Never, NoBirths, SendEffects, User,
};
use thiserror::Error;

use crate::{DeliveryRoute, ScheduleAfter, TimedEvent, TimerElapsed, TimerGeneration, TimerId};

pub use partitioned::{PartitionedBreakerMessage, PartitionedCircuitBreaker};

/// Identity of one admitted operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BreakerAttempt(pub u64);

/// Time one admitted operation may take before it counts as failed.
///
/// This is an engineering default without an external source.
pub const STANDARD_ATTEMPT_LEASE: Duration = Duration::from_secs(30);

/// First generation reserved for attempt leases. Resets stay below it.
const FIRST_LEASE_GENERATION: u64 = 1 << 63;

/// Closed-state subphase.
pub enum ClosedPhase<Route> {
    /// Zero operations are active in this closed epoch; up to
    /// [`CircuitBreaker::max_in_flight`] operations may be admitted.
    Idle { consecutive_failures: u32 },
    /// Between `1` and [`CircuitBreaker::max_in_flight`] operations are active
    /// in this closed epoch; each entry owns its terminal report capability.
    Awaiting {
        consecutive_failures: u32,
        in_flight: BTreeMap<BreakerAttempt, Route>,
    },
}

impl<Route> ClosedPhase<Route> {
    fn from_in_flight(
        consecutive_failures: u32,
        in_flight: BTreeMap<BreakerAttempt, Route>,
    ) -> Self {
        if in_flight.is_empty() {
            Self::Idle {
                consecutive_failures,
            }
        } else {
            Self::Awaiting {
                consecutive_failures,
                in_flight,
            }
        }
    }
}

/// Half-open probe subphase.
pub enum ProbePhase<Route> {
    /// Exactly one probe may be admitted.
    Available,
    /// The admitted probe owns its terminal report capability.
    Awaiting {
        attempt: BreakerAttempt,
        reply_to: Route,
    },
}

/// Complete circuit-breaker phase sum for the active circuit epoch.
pub enum BreakerPhase<Route> {
    /// Ordinary admission with a consecutive-failure count.
    Closed(ClosedPhase<Route>),
    /// Admission is denied until matching timer evidence arrives.
    Open { generation: TimerGeneration },
    /// One recovery probe is available or in progress.
    Probing {
        generation: TimerGeneration,
        phase: ProbePhase<Route>,
    },
    /// No fresh `2^63` attempt or reset generation remains representable.
    Exhausted,
}

/// Typed construction failure.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum BreakerConfigError {
    /// Reset delay must be non-zero.
    #[error("circuit-breaker reset delay must be non-zero")]
    ZeroResetDelay,
    /// A zero lease would fail every operation as it is admitted.
    #[error("circuit-breaker attempt lease must be non-zero")]
    ZeroAttemptLease,
}

/// Why an admission request was declined.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BreakerRejection {
    /// All concurrent admission slots permitted in the current phase are occupied.
    Busy,
    /// The breaker is open.
    Open { generation: TimerGeneration },
    /// Every partition slot holds non-idle circuit state and cannot be evicted.
    PartitionsExhausted,
    /// Transient: every representable [`TimerId`] in `[base_timer_id..=u64::MAX]` is
    /// currently held by a live attempt lease or open-circuit reset. No phase
    /// changed and no attempt ordinal was consumed; retry once a live timer settles.
    TimerIdsExhausted,
    /// Permanent: numeric `2^63` attempt or reset-generation sequence freshness is
    /// spent.
    Exhausted,
}

/// Outcomes emitted to the recipient supplied with an admission request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BreakerOutcome {
    /// The caller may begin this uniquely identified operation while the
    /// circuit is closed.
    Admitted { attempt: BreakerAttempt },
    /// The caller's request is the single half-open recovery probe: a later
    /// [`BreakerOutcome::Succeeded`] closes the circuit, while a failed
    /// completion reopens it with a fresh timer generation.
    ProbeAdmitted { attempt: BreakerAttempt },
    /// A request was not admitted.
    Rejected(BreakerRejection),
    /// The admitted operation succeeded in the active epoch and closed the
    /// circuit (or reset its closed failure streak to zero).
    Succeeded { attempt: BreakerAttempt },
    /// Failure was recorded in the active closed epoch below threshold
    /// (`1..threshold`). An operation that outlives its lease fails as well,
    /// here and in [`Self::Opened`].
    FailureRecorded {
        attempt: BreakerAttempt,
        consecutive_failures: u32,
    },
    /// Failure reached the threshold (or failed a recovery probe) and opened
    /// the circuit.
    Opened {
        attempt: BreakerAttempt,
        generation: TimerGeneration,
    },
    /// Success of an admitted operation whose closed epoch had already ended before
    /// settlement. Neither the current phase nor its failure streak changed.
    DrainedSucceeded { attempt: BreakerAttempt },
    /// Failure or lease expiry of an admitted operation whose closed epoch had
    /// already ended before settlement. Neither the current phase nor its failure
    /// streak changed.
    DrainedFailed { attempt: BreakerAttempt },
}

/// Complete terminal report submitted for one admitted operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BreakerReport {
    Succeeded { attempt: BreakerAttempt },
    Failed { attempt: BreakerAttempt },
}

impl BreakerReport {
    const fn attempt(self) -> BreakerAttempt {
        match self {
            Self::Succeeded { attempt } | Self::Failed { attempt } => attempt,
        }
    }
}

/// Typed transition failure that retains an unowned completion command.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum BreakerError {
    /// The completion names an attempt this breaker never admitted.
    #[error("completion does not belong to any admitted operation")]
    UnexpectedCompletion(BreakerReport),
}

/// Closed user-command protocol.
pub enum BreakerMessage<Route> {
    /// Request one operation admission.
    Admit { reply_to: Route },
    /// Report successful completion of an admitted operation.
    Succeeded { attempt: BreakerAttempt },
    /// Report failed completion of an admitted operation.
    Failed { attempt: BreakerAttempt },
}

/// Named output lanes for circuit outcomes, reset scheduling and attempt leases.
#[derive(behavior_macros::Sends)]
pub struct BreakerSends<ReplySends, Schedules> {
    /// Admission and completion outcomes.
    pub replies: ReplySends,
    /// Relative reset requests interpreted by Bombay Timers.
    pub schedules: Schedules,
    /// One relative lease request for each admitted operation. Each concurrently
    /// active timer claims the lowest unoccupied [`TimerId`] slot from the
    /// breaker's base [`TimerId`] pool with a generation that no reset and no
    /// other lease uses.
    pub attempt_leases: Schedules,
}

type BreakerEvent<A, Route> = TimedEvent<User<A, BreakerMessage<Route>>>;
type BreakerActions<A, ReplySends> =
    Actions<A, Never, BreakerSends<ReplySends, InterpreterRequests<ScheduleAfter>>, NoBirths>;

/// Timer schedule emitted alongside one [`BreakerOutcome`].
#[derive(Clone, Copy)]
enum ScheduledTimer {
    None,
    AttemptLease {
        timer_id: TimerId,
        attempt: BreakerAttempt,
    },
    OpenReset {
        timer_id: TimerId,
        generation: TimerGeneration,
    },
}

/// Validated circuit-breaker thresholds, durations, and concurrency limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BreakerPolicy {
    threshold: NonZeroU32,
    reset_after: Duration,
    attempt_lease: Duration,
    max_in_flight: NonZeroUsize,
}

impl BreakerPolicy {
    /// Construct a single-flight breaker policy with [`STANDARD_ATTEMPT_LEASE`].
    ///
    /// # Errors
    ///
    /// Returns [`BreakerConfigError::ZeroResetDelay`] when `reset_after` is zero.
    pub const fn new(
        threshold: NonZeroU32,
        reset_after: Duration,
    ) -> Result<Self, BreakerConfigError> {
        if reset_after.is_zero() {
            return Err(BreakerConfigError::ZeroResetDelay);
        }
        Ok(Self {
            threshold,
            reset_after,
            attempt_lease: STANDARD_ATTEMPT_LEASE,
            max_in_flight: NonZeroUsize::MIN,
        })
    }

    /// Select how long one admitted operation may take before it counts as failed.
    ///
    /// # Errors
    ///
    /// Returns [`BreakerConfigError::ZeroAttemptLease`] when `lease` is zero.
    pub const fn with_attempt_lease(self, lease: Duration) -> Result<Self, BreakerConfigError> {
        if lease.is_zero() {
            return Err(BreakerConfigError::ZeroAttemptLease);
        }
        Ok(Self {
            attempt_lease: lease,
            ..self
        })
    }

    /// Allow up to `max_in_flight` concurrent operations while [`BreakerPhase::Closed`].
    #[must_use]
    pub const fn with_max_in_flight(self, max_in_flight: NonZeroUsize) -> Self {
        Self {
            max_in_flight,
            ..self
        }
    }

    /// Consecutive closed-epoch failures required to open the circuit.
    #[must_use]
    pub const fn threshold(&self) -> NonZeroU32 {
        self.threshold
    }

    /// Cooldown duration while [`BreakerPhase::Open`] before entering [`BreakerPhase::Probing`].
    #[must_use]
    pub const fn reset_after(&self) -> Duration {
        self.reset_after
    }

    /// Maximum duration one admitted operation may remain unsettled before failing.
    #[must_use]
    pub const fn attempt_lease(&self) -> Duration {
        self.attempt_lease
    }

    /// Maximum concurrent operations admitted while [`BreakerPhase::Closed`].
    #[must_use]
    pub const fn max_in_flight(&self) -> NonZeroUsize {
        self.max_in_flight
    }

    fn actions<A, Route>(
        &self,
        reply_to: Route,
        outcome: BreakerOutcome,
        scheduled: ScheduledTimer,
    ) -> BreakerActions<A, Route::Sends>
    where
        A: Address,
        Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = BreakerOutcome>>,
    {
        match scheduled {
            ScheduledTimer::None => Actions::send(BreakerSends {
                replies: reply_to.deliver(outcome),
                schedules: InterpreterRequests::empty(),
                attempt_leases: InterpreterRequests::empty(),
            }),
            ScheduledTimer::AttemptLease { timer_id, attempt } => Actions::send(BreakerSends {
                replies: reply_to.deliver(outcome),
                schedules: InterpreterRequests::empty(),
                attempt_leases: InterpreterRequests::one(ScheduleAfter::new(
                    timer_id,
                    BreakerSequence::lease_of(attempt),
                    self.attempt_lease,
                )),
            }),
            ScheduledTimer::OpenReset {
                timer_id,
                generation,
            } => Actions::send(BreakerSends {
                replies: reply_to.deliver(outcome),
                schedules: InterpreterRequests::one(ScheduleAfter::new(
                    timer_id,
                    generation,
                    self.reset_after,
                )),
                attempt_leases: InterpreterRequests::empty(),
            }),
        }
    }
}

/// Deterministic min-slot [`TimerId`] pool starting at `base_timer_id`.
///
/// Named timers in Bombay Timers share an actor-wide replacement namespace keyed
/// solely by [`TimerId`]. Allocating one distinct [`TimerId`] per concurrently
/// live lease or open-circuit reset prevents live timer overwrites, while
/// returning each slot to an ordered set on settlement or reset expiry always
/// reclaims the smallest released slot first.
struct BreakerTimers {
    released: BTreeSet<TimerId>,
    /// Next unissued [`TimerId`] when `released` is empty; `None` once
    /// `TimerId(u64::MAX)` has been issued.
    next_fresh: Option<TimerId>,
}

impl BreakerTimers {
    const fn new(base: TimerId) -> Self {
        Self {
            released: BTreeSet::new(),
            next_fresh: Some(base),
        }
    }

    fn claim(&mut self) -> Option<TimerId> {
        if let Some(reused) = self.released.pop_first() {
            return Some(reused);
        }
        let fresh = self.next_fresh?;
        self.next_fresh = fresh.get().checked_add(1).map(TimerId);
        Some(fresh)
    }

    fn has_slot_available(&self) -> bool {
        !self.released.is_empty() || self.next_fresh.is_some()
    }

    fn release(&mut self, timer: TimerId) {
        self.released.insert(timer);
    }

    /// Return `vacated` to the pool and immediately pop the lowest available
    /// [`TimerId`] slot, retaining the higher slot in `released` when an earlier
    /// released slot is smaller.
    fn exchange(&mut self, vacated: TimerId) -> TimerId {
        self.released.insert(vacated);
        match self.released.pop_first() {
            Some(lowest) => lowest,
            None => vacated,
        }
    }
}

/// Outcome of reserving both a monotonic [`BreakerAttempt`] and a live [`TimerId`] lease slot.
enum AdmissionSlot {
    Issued {
        attempt: BreakerAttempt,
        timer_id: TimerId,
    },
    /// All [`TimerId`]s in `[base_timer_id..=u64::MAX]` are currently held by live timers;
    /// releasing any live timer restores capacity without permanently exhausting the circuit.
    TransientTimerShortage,
    /// Permanent `2^63` attempt-sequence exhaustion.
    SequenceExhausted,
}

/// Disjoint monotonic correlation sequences for attempts (`[0, 2^63)`) and open-circuit
/// reset timers (`[0, 2^63)`), mapping attempt leases into `[2^63, 2^64)`.
struct BreakerSequence {
    next_attempt: u64,
    next_reset_generation: u64,
}

impl BreakerSequence {
    const fn new() -> Self {
        Self {
            next_attempt: 0,
            next_reset_generation: 0,
        }
    }

    /// Name the lease of one admitted operation in `[FIRST_LEASE_GENERATION, u64::MAX]`.
    const fn lease_of(attempt: BreakerAttempt) -> TimerGeneration {
        TimerGeneration(FIRST_LEASE_GENERATION + attempt.0)
    }

    /// Decode a timer generation in `[FIRST_LEASE_GENERATION, u64::MAX]` back into its attempt.
    const fn attempt_of_lease(generation: TimerGeneration) -> Option<BreakerAttempt> {
        match generation.0.checked_sub(FIRST_LEASE_GENERATION) {
            Some(ordinal) => Some(BreakerAttempt(ordinal)),
            None => None,
        }
    }

    const fn has_attempt_remaining(&self) -> bool {
        self.next_attempt < FIRST_LEASE_GENERATION
    }

    /// Check pre-admission sequence or timer-pool shortage without mutating state.
    ///
    /// Permanent `2^63` sequence exhaustion ([`BreakerRejection::Exhausted`])
    /// takes precedence over transient [`BreakerRejection::TimerIdsExhausted`].
    fn shortage(&self, timers: &BreakerTimers) -> Option<BreakerRejection> {
        if !self.has_attempt_remaining() {
            return Some(BreakerRejection::Exhausted);
        }
        if !timers.has_slot_available() {
            return Some(BreakerRejection::TimerIdsExhausted);
        }
        None
    }

    /// Reserve the next attempt ordinal and a lease [`TimerId`] slot together.
    fn issue_with_timer(&mut self, timers: &mut BreakerTimers) -> AdmissionSlot {
        if !self.has_attempt_remaining() {
            return AdmissionSlot::SequenceExhausted;
        }
        let Some(timer_id) = timers.claim() else {
            return AdmissionSlot::TransientTimerShortage;
        };
        let attempt = self.next_attempt;
        self.next_attempt = attempt + 1;
        AdmissionSlot::Issued {
            attempt: BreakerAttempt(attempt),
            timer_id,
        }
    }

    /// Reserve the next monotonic open-circuit reset generation below [`FIRST_LEASE_GENERATION`].
    fn issue_reset_generation(&mut self) -> Option<TimerGeneration> {
        if self.next_reset_generation >= FIRST_LEASE_GENERATION {
            return None;
        }
        let generation = self.next_reset_generation;
        self.next_reset_generation = generation + 1;
        Some(TimerGeneration(generation))
    }

    const fn was_admitted(&self, attempt: BreakerAttempt) -> bool {
        attempt.0 < self.next_attempt
    }
}

/// Priority tier for evicting an idle partition (holding no active caller, no draining
/// pre-open attempt, and no armed timer) from a full partition table.
#[derive(Clone, Copy, PartialEq, Eq)]
enum IdleEvictionTier {
    /// Tier 1: `Closed(Idle { consecutive_failures: 0 })` with zero draining pre-open attempts.
    Healthy,
    /// Tier 2: `Closed(Idle { consecutive_failures > 0 })` with zero draining pre-open attempts.
    SubThresholdFailure,
    /// Tier 3: `Probing { phase: ProbePhase::Available, .. }` with zero draining pre-open attempts.
    IdleProbeAvailable,
}

/// Whether a [`TimerElapsed`] input matched and half-opened an open circuit.
enum OpenResetMatch {
    HalfOpened,
    Unmatched,
}

/// Complete state of one circuit domain: its active phase, any pre-open attempts still
/// draining from an earlier closed epoch, and the sole [`TimerId`] ownership for its timers.
struct CircuitState<Route> {
    phase: BreakerPhase<Route>,
    draining: BTreeMap<BreakerAttempt, Route>,
    lease_timers: BTreeMap<BreakerAttempt, TimerId>,
    open_timer: Option<TimerId>,
}

impl<Route> CircuitState<Route> {
    const fn new() -> Self {
        Self {
            phase: BreakerPhase::Closed(ClosedPhase::Idle {
                consecutive_failures: 0,
            }),
            draining: BTreeMap::new(),
            lease_timers: BTreeMap::new(),
            open_timer: None,
        }
    }

    const fn phase(&self) -> &BreakerPhase<Route> {
        &self.phase
    }

    fn draining_flights(&self) -> usize {
        self.draining.len()
    }

    fn eviction_tier(&self) -> Option<IdleEvictionTier> {
        if !self.draining.is_empty() {
            return None;
        }
        match self.phase {
            BreakerPhase::Closed(ClosedPhase::Idle {
                consecutive_failures: 0,
            }) => Some(IdleEvictionTier::Healthy),
            BreakerPhase::Closed(ClosedPhase::Idle { .. }) => {
                Some(IdleEvictionTier::SubThresholdFailure)
            }
            BreakerPhase::Probing {
                phase: ProbePhase::Available,
                ..
            } => Some(IdleEvictionTier::IdleProbeAvailable),
            BreakerPhase::Closed(ClosedPhase::Awaiting { .. })
            | BreakerPhase::Open { .. }
            | BreakerPhase::Probing {
                phase: ProbePhase::Awaiting { .. },
                ..
            }
            | BreakerPhase::Exhausted => None,
        }
    }

    fn lease_timer_of(&self, attempt: BreakerAttempt) -> Option<TimerId> {
        self.lease_timers.get(&attempt).copied()
    }

    fn admit(
        &mut self,
        policy: &BreakerPolicy,
        sequence: &mut BreakerSequence,
        timers: &mut BreakerTimers,
        reply_to: &Route,
    ) -> (BreakerOutcome, ScheduledTimer)
    where
        Route: Clone,
    {
        match &mut self.phase {
            BreakerPhase::Closed(ClosedPhase::Idle {
                consecutive_failures,
            }) => {
                let failures = *consecutive_failures;
                let (attempt, timer_id) = match sequence.issue_with_timer(timers) {
                    AdmissionSlot::Issued { attempt, timer_id } => (attempt, timer_id),
                    AdmissionSlot::TransientTimerShortage => {
                        return (
                            BreakerOutcome::Rejected(BreakerRejection::TimerIdsExhausted),
                            ScheduledTimer::None,
                        );
                    }
                    AdmissionSlot::SequenceExhausted => {
                        self.phase = BreakerPhase::Exhausted;
                        return (
                            BreakerOutcome::Rejected(BreakerRejection::Exhausted),
                            ScheduledTimer::None,
                        );
                    }
                };
                let mut in_flight = BTreeMap::new();
                in_flight.insert(attempt, reply_to.clone());
                self.lease_timers.insert(attempt, timer_id);
                self.phase = BreakerPhase::Closed(ClosedPhase::Awaiting {
                    consecutive_failures: failures,
                    in_flight,
                });
                (
                    BreakerOutcome::Admitted { attempt },
                    ScheduledTimer::AttemptLease { timer_id, attempt },
                )
            }
            BreakerPhase::Closed(ClosedPhase::Awaiting { in_flight, .. }) => {
                if in_flight.len() == policy.max_in_flight.get() {
                    return (
                        BreakerOutcome::Rejected(BreakerRejection::Busy),
                        ScheduledTimer::None,
                    );
                }
                let (attempt, timer_id) = match sequence.issue_with_timer(timers) {
                    AdmissionSlot::Issued { attempt, timer_id } => (attempt, timer_id),
                    AdmissionSlot::TransientTimerShortage => {
                        return (
                            BreakerOutcome::Rejected(BreakerRejection::TimerIdsExhausted),
                            ScheduledTimer::None,
                        );
                    }
                    AdmissionSlot::SequenceExhausted => {
                        self.draining.append(in_flight);
                        self.phase = BreakerPhase::Exhausted;
                        return (
                            BreakerOutcome::Rejected(BreakerRejection::Exhausted),
                            ScheduledTimer::None,
                        );
                    }
                };
                in_flight.insert(attempt, reply_to.clone());
                self.lease_timers.insert(attempt, timer_id);
                (
                    BreakerOutcome::Admitted { attempt },
                    ScheduledTimer::AttemptLease { timer_id, attempt },
                )
            }
            BreakerPhase::Probing {
                generation,
                phase: ProbePhase::Available,
            } => {
                let generation = *generation;
                let (attempt, timer_id) = match sequence.issue_with_timer(timers) {
                    AdmissionSlot::Issued { attempt, timer_id } => (attempt, timer_id),
                    AdmissionSlot::TransientTimerShortage => {
                        return (
                            BreakerOutcome::Rejected(BreakerRejection::TimerIdsExhausted),
                            ScheduledTimer::None,
                        );
                    }
                    AdmissionSlot::SequenceExhausted => {
                        self.phase = BreakerPhase::Exhausted;
                        return (
                            BreakerOutcome::Rejected(BreakerRejection::Exhausted),
                            ScheduledTimer::None,
                        );
                    }
                };
                self.lease_timers.insert(attempt, timer_id);
                self.phase = BreakerPhase::Probing {
                    generation,
                    phase: ProbePhase::Awaiting {
                        attempt,
                        reply_to: reply_to.clone(),
                    },
                };
                (
                    BreakerOutcome::ProbeAdmitted { attempt },
                    ScheduledTimer::AttemptLease { timer_id, attempt },
                )
            }
            BreakerPhase::Probing {
                phase: ProbePhase::Awaiting { .. },
                ..
            } => (
                BreakerOutcome::Rejected(BreakerRejection::Busy),
                ScheduledTimer::None,
            ),
            BreakerPhase::Open { generation } => (
                BreakerOutcome::Rejected(BreakerRejection::Open {
                    generation: *generation,
                }),
                ScheduledTimer::None,
            ),
            BreakerPhase::Exhausted => (
                BreakerOutcome::Rejected(BreakerRejection::Exhausted),
                ScheduledTimer::None,
            ),
        }
    }

    fn enter_open(
        &mut self,
        sequence: &mut BreakerSequence,
        timers: &mut BreakerTimers,
        attempt: BreakerAttempt,
        vacated_timer: TimerId,
    ) -> (BreakerOutcome, ScheduledTimer) {
        let Some(generation) = sequence.issue_reset_generation() else {
            timers.release(vacated_timer);
            self.phase = BreakerPhase::Exhausted;
            return (
                BreakerOutcome::Rejected(BreakerRejection::Exhausted),
                ScheduledTimer::None,
            );
        };
        let timer_id = timers.exchange(vacated_timer);
        self.open_timer = Some(timer_id);
        self.phase = BreakerPhase::Open { generation };
        (
            BreakerOutcome::Opened {
                attempt,
                generation,
            },
            ScheduledTimer::OpenReset {
                timer_id,
                generation,
            },
        )
    }

    fn settle_owned(
        &mut self,
        policy: &BreakerPolicy,
        sequence: &mut BreakerSequence,
        timers: &mut BreakerTimers,
        completion: BreakerReport,
    ) -> Option<(Route, BreakerOutcome, ScheduledTimer)> {
        let attempt = completion.attempt();
        if let BreakerPhase::Closed(ClosedPhase::Awaiting {
            consecutive_failures,
            in_flight,
        }) = &mut self.phase
            && let Some(reply_to) = in_flight.remove(&attempt)
            && let Some(vacated_timer) = self.lease_timers.remove(&attempt)
        {
            let prior_failures = *consecutive_failures;
            let mut remaining = core::mem::take(in_flight);
            return match completion {
                BreakerReport::Succeeded { attempt } => {
                    timers.release(vacated_timer);
                    self.phase = BreakerPhase::Closed(ClosedPhase::from_in_flight(0, remaining));
                    Some((
                        reply_to,
                        BreakerOutcome::Succeeded { attempt },
                        ScheduledTimer::None,
                    ))
                }
                BreakerReport::Failed { attempt } => {
                    let failures = prior_failures + 1;
                    if failures < policy.threshold.get() {
                        timers.release(vacated_timer);
                        self.phase =
                            BreakerPhase::Closed(ClosedPhase::from_in_flight(failures, remaining));
                        return Some((
                            reply_to,
                            BreakerOutcome::FailureRecorded {
                                attempt,
                                consecutive_failures: failures,
                            },
                            ScheduledTimer::None,
                        ));
                    }
                    self.draining.append(&mut remaining);
                    let (outcome, scheduled) =
                        self.enter_open(sequence, timers, attempt, vacated_timer);
                    Some((reply_to, outcome, scheduled))
                }
            };
        }

        if let BreakerPhase::Probing { phase: probe, .. } = &mut self.phase
            && matches!(
                probe,
                ProbePhase::Awaiting {
                    attempt: current, ..
                } if *current == attempt
            )
            && let ProbePhase::Awaiting { reply_to, .. } =
                core::mem::replace(probe, ProbePhase::Available)
            && let Some(vacated_timer) = self.lease_timers.remove(&attempt)
        {
            return match completion {
                BreakerReport::Succeeded { attempt } => {
                    timers.release(vacated_timer);
                    self.phase = BreakerPhase::Closed(ClosedPhase::Idle {
                        consecutive_failures: 0,
                    });
                    Some((
                        reply_to,
                        BreakerOutcome::Succeeded { attempt },
                        ScheduledTimer::None,
                    ))
                }
                BreakerReport::Failed { attempt } => {
                    let (outcome, scheduled) =
                        self.enter_open(sequence, timers, attempt, vacated_timer);
                    Some((reply_to, outcome, scheduled))
                }
            };
        }

        let reply_to = self.draining.remove(&attempt)?;
        if let Some(vacated_timer) = self.lease_timers.remove(&attempt) {
            timers.release(vacated_timer);
        }
        let outcome = match completion {
            BreakerReport::Succeeded { attempt } => BreakerOutcome::DrainedSucceeded { attempt },
            BreakerReport::Failed { attempt } => BreakerOutcome::DrainedFailed { attempt },
        };
        Some((reply_to, outcome, ScheduledTimer::None))
    }

    fn half_open(&mut self, timers: &mut BreakerTimers, elapsed: TimerElapsed) -> OpenResetMatch {
        if let BreakerPhase::Open { generation } = self.phase
            && generation == elapsed.generation
            && self.open_timer == Some(elapsed.id)
        {
            self.open_timer = None;
            timers.release(elapsed.id);
            self.phase = BreakerPhase::Probing {
                generation,
                phase: ProbePhase::Available,
            };
            return OpenResetMatch::HalfOpened;
        }
        OpenResetMatch::Unmatched
    }
}

/// Pure closed/open/probing circuit-breaker behavior.
///
/// Admission and completion are distinct typed events. While closed, the
/// breaker admits up to [`Self::max_in_flight`] concurrent operations (default
/// `1`, single-flight) and rejects additional requests with
/// [`BreakerRejection::Busy`]. Consecutive closed failures open the circuit at
/// the configured threshold with a strictly monotonic reset generation;
/// matching reset evidence makes at most one recovery probe available,
/// regardless of [`Self::max_in_flight`]. Probe success closes the breaker and
/// probe failure reopens it with a fresh monotonic reset generation.
///
/// When `max_in_flight > 1` and a closed epoch ends (`Closed -> Open` or
/// permanent `Closed -> Exhausted`) while sibling pre-open attempts remain in
/// flight, those attempts enter draining custody ([`Self::draining_flights`]):
/// their first completion or lease expiry settles their `reply_to` once with
/// [`BreakerOutcome::DrainedSucceeded`] or [`BreakerOutcome::DrainedFailed`]
/// without returning [`BreakerError::UnexpectedCompletion`] and without
/// closing, reopening, or altering any later closed epoch's failure streak,
/// while whichever of completion or lease arrives second is consumed as a clean
/// no-op.
///
/// Every admission leases the breaker for a bounded time. Because named timers
/// share an actor-wide replacement namespace keyed by [`TimerId`], the
/// `timer_id` passed to [`Self::new`] serves as the base of a deterministic
/// min-slot [`TimerId`] pool: single-flight (`max_in_flight == 1`) uses only
/// `timer_id`, while multi-flight claims the lowest unoccupied [`TimerId`] `>=
/// timer_id` across active attempt leases, open resets, and `attempt_lease`-bounded
/// draining pre-open flights. If `timer_id` was chosen so close to
/// `TimerId(u64::MAX)` that every representable [`TimerId`] in
/// `[timer_id..=u64::MAX]` is temporarily held by live timers, an additional
/// concurrent admission is rejected with
/// [`BreakerRejection::TimerIdsExhausted`] without altering [`BreakerPhase`] or
/// consuming an attempt ordinal; [`BreakerPhase::Exhausted`] and
/// [`BreakerRejection::Exhausted`] are reserved for permanent `2^63` attempt or
/// reset-generation exhaustion.
///
/// Empty initialization, bounded multi-flight admission, draining settlement,
/// failure counting, reset ordering, and three-tier idle partition eviction are
/// deliberate Bombay policy; timer scheduling and expiration delivery belong to
/// the runtime interpreter. A completion naming an attempt never admitted is
/// returned as [`BreakerError::UnexpectedCompletion`]. Stale or mismatched
/// `(TimerId, TimerGeneration)` evidence is consumed without changing state. No
/// transition panics.
pub struct CircuitBreaker<A, Route>
where
    A: Address,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = BreakerOutcome>>,
{
    policy: BreakerPolicy,
    timers: BreakerTimers,
    sequence: BreakerSequence,
    circuit: CircuitState<Route>,
    marker: core::marker::PhantomData<fn() -> A>,
}

impl<A, Route> CircuitBreaker<A, Route>
where
    A: Address,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = BreakerOutcome>> + Clone,
{
    /// Construct a closed circuit breaker directly from a validated [`BreakerPolicy`].
    #[must_use]
    pub const fn from_policy(policy: BreakerPolicy, timer_id: TimerId) -> Self {
        Self {
            policy,
            timers: BreakerTimers::new(timer_id),
            sequence: BreakerSequence::new(),
            circuit: CircuitState::new(),
            marker: core::marker::PhantomData,
        }
    }

    /// Construct a closed single-flight breaker whose operations are leased for
    /// 30 seconds.
    ///
    /// `timer_id` is the base [`TimerId`] of the breaker's deterministic
    /// min-slot timer pool: single-flight (`max_in_flight == 1`) uses only
    /// `timer_id`, whereas multi-flight (`max_in_flight > 1`) claims the lowest
    /// unoccupied [`TimerId`] `>= timer_id` across active attempt leases, open
    /// resets, and `attempt_lease`-bounded draining pre-open flights.
    ///
    /// # Errors
    ///
    /// Returns [`BreakerConfigError::ZeroResetDelay`] when no positive reset
    /// interval was supplied.
    pub fn new(
        threshold: NonZeroU32,
        reset_after: Duration,
        timer_id: TimerId,
    ) -> Result<Self, BreakerConfigError> {
        Ok(Self::from_policy(
            BreakerPolicy::new(threshold, reset_after)?,
            timer_id,
        ))
    }

    /// Select how long one admitted operation may take before it has failed.
    ///
    /// # Errors
    ///
    /// Returns [`BreakerConfigError::ZeroAttemptLease`] for a zero duration.
    pub fn with_attempt_lease(self, lease: Duration) -> Result<Self, BreakerConfigError> {
        Ok(Self {
            policy: self.policy.with_attempt_lease(lease)?,
            ..self
        })
    }

    /// Allow up to `max_in_flight` concurrent operations while [`BreakerPhase::Closed`].
    ///
    /// [`BreakerPhase::Probing`] always admits at most one canary recovery probe.
    #[must_use]
    pub const fn with_max_in_flight(mut self, max_in_flight: NonZeroUsize) -> Self {
        self.policy = self.policy.with_max_in_flight(max_in_flight);
        self
    }

    /// Configured [`BreakerPolicy`] of this breaker.
    #[must_use]
    pub const fn policy(&self) -> BreakerPolicy {
        self.policy
    }

    /// Consecutive closed-epoch failures required to open the circuit.
    #[must_use]
    pub const fn threshold(&self) -> NonZeroU32 {
        self.policy.threshold
    }

    /// Cooldown duration while [`BreakerPhase::Open`] before entering [`BreakerPhase::Probing`].
    #[must_use]
    pub const fn reset_after(&self) -> Duration {
        self.policy.reset_after
    }

    /// Maximum duration one admitted operation may remain unsettled before failing.
    #[must_use]
    pub const fn attempt_lease(&self) -> Duration {
        self.policy.attempt_lease
    }

    /// Maximum concurrent operations admitted while [`BreakerPhase::Closed`].
    #[must_use]
    pub const fn max_in_flight(&self) -> NonZeroUsize {
        self.policy.max_in_flight
    }

    /// Borrow the active circuit epoch's current phase (`Closed`, `Open`,
    /// `Probing`, or `Exhausted`).
    ///
    /// Any pre-open flights from an earlier closed epoch settle independently
    /// via [`BreakerOutcome::DrainedSucceeded`] or
    /// [`BreakerOutcome::DrainedFailed`]; [`Self::draining_flights`] reports
    /// how many remain unsettled.
    #[must_use]
    pub const fn phase(&self) -> &BreakerPhase<Route> {
        self.circuit.phase()
    }

    /// Number of unsettled pre-open flights whose closed epoch has already ended.
    #[must_use]
    pub fn draining_flights(&self) -> usize {
        self.circuit.draining_flights()
    }

    fn admit(&mut self, reply_to: Route) -> BreakerActions<A, Route::Sends> {
        let (outcome, scheduled) = self.circuit.admit(
            &self.policy,
            &mut self.sequence,
            &mut self.timers,
            &reply_to,
        );
        self.policy.actions(reply_to, outcome, scheduled)
    }

    fn complete(
        &mut self,
        completion: BreakerReport,
    ) -> Result<BreakerActions<A, Route::Sends>, BreakerError> {
        if let Some((reply_to, outcome, scheduled)) = self.circuit.settle_owned(
            &self.policy,
            &mut self.sequence,
            &mut self.timers,
            completion,
        ) {
            return Ok(self.policy.actions(reply_to, outcome, scheduled));
        }
        if self.sequence.was_admitted(completion.attempt()) {
            return Ok(Actions::cont());
        }
        Err(BreakerError::UnexpectedCompletion(completion))
    }

    fn elapse(&mut self, elapsed: TimerElapsed) -> BreakerActions<A, Route::Sends> {
        if let Some(attempt) = BreakerSequence::attempt_of_lease(elapsed.generation) {
            if self.circuit.lease_timer_of(attempt) != Some(elapsed.id) {
                return Actions::cont();
            }
            if let Some((reply_to, outcome, scheduled)) = self.circuit.settle_owned(
                &self.policy,
                &mut self.sequence,
                &mut self.timers,
                BreakerReport::Failed { attempt },
            ) {
                return self.policy.actions(reply_to, outcome, scheduled);
            }
            return Actions::cont();
        }
        let _ = self.circuit.half_open(&mut self.timers, elapsed);
        Actions::cont()
    }
}

impl<A, Route> BehaviorBase for CircuitBreaker<A, Route>
where
    A: Address,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = BreakerOutcome>>,
{
    type Base = Self;
    fn base(&self) -> &Self {
        self
    }
}

impl<A, Route> behavior::Protocol for CircuitBreaker<A, Route>
where
    A: Address,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = BreakerOutcome>>,
{
    type Addr = A;
    type Msg = BreakerMessage<Route>;
}

impl<A, Route> Behavior for CircuitBreaker<A, Route>
where
    A: Address,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = BreakerOutcome>> + Clone,
    Route::Sends: behavior::SendsFor<BreakerEvent<A, Route>>,
{
    type Protocol = Self;
    type Event = BreakerEvent<A, Route>;
    type Sends = BreakerSends<Route::Sends, InterpreterRequests<ScheduleAfter>>;
    type Ph = Never;
    type Error = BreakerError;
    type Birth = NoBirths;

    fn transition(&mut self, _: behavior::ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Inner(event) => match event.message {
                BreakerMessage::Admit { reply_to } => Ok(self.admit(reply_to)),
                BreakerMessage::Succeeded { attempt } => {
                    self.complete(BreakerReport::Succeeded { attempt })
                }
                BreakerMessage::Failed { attempt } => {
                    self.complete(BreakerReport::Failed { attempt })
                }
            },
            EventLayer::Owned(elapsed) => Ok(self.elapse(elapsed)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Activate as _;
    use behavior::MailAddr;

    struct Reply;
    impl behavior::Protocol for Reply {
        type Addr = MailAddr;
        type Msg = BreakerOutcome;
    }

    impl Behavior for Reply {
        type Protocol = Self;
        type Event = User<MailAddr, behavior::BehaviorMessage<Self>>;
        type Sends = Vec<Never>;
        type Ph = Never;
        type Error = Never;
        type Birth = NoBirths;
        fn transition(&mut self, _: behavior::ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
            Ok(Actions::cont())
        }
    }

    /// Faithful replacement-by-`TimerId` wheel matching Bombay Timers' named-timer semantics.
    #[derive(Default)]
    struct ReplacementTimerWheel {
        now: Duration,
        armed: BTreeMap<u64, (Duration, TimerGeneration)>,
    }

    impl ReplacementTimerWheel {
        fn record(&mut self, actions: &BreakerActions<MailAddr, Vec<behavior::Delivery<Reply>>>) {
            for request in actions
                .sends
                .schedules
                .as_slice()
                .iter()
                .chain(actions.sends.attempt_leases.as_slice())
            {
                self.armed
                    .insert(request.id.0, (self.now + request.after, request.generation));
            }
            self.now += Duration::from_millis(1);
        }

        fn pop_earliest(&mut self) -> Option<TimerElapsed> {
            let (&raw_id, &(deadline, generation)) = self
                .armed
                .iter()
                .min_by_key(|(_, (deadline, _))| *deadline)?;
            self.armed.remove(&raw_id);
            self.now = deadline;
            Some(TimerElapsed::new(TimerId(raw_id), generation))
        }
    }

    fn subject() -> crate::Active<CircuitBreaker<MailAddr, Recipient<Reply>>> {
        (CircuitBreaker::new(
            NonZeroU32::new(2).unwrap(),
            Duration::from_secs(1),
            TimerId(8),
        )
        .unwrap())
        .initialize()
        .unwrap()
        .behavior
    }

    fn reply() -> Recipient<Reply> {
        Recipient::global(MailAddr(9))
    }

    fn reply_at(addr: u64) -> Recipient<Reply> {
        Recipient::global(MailAddr(addr))
    }

    fn admit(
        subject: &mut crate::Active<CircuitBreaker<MailAddr, Recipient<Reply>>>,
    ) -> BreakerAttempt {
        let actions = subject
            .receive(MailAddr(0), BreakerMessage::Admit { reply_to: reply() })
            .unwrap();
        match actions.sends.replies[0].message {
            BreakerOutcome::Admitted { attempt } | BreakerOutcome::ProbeAdmitted { attempt } => {
                attempt
            }
            _ => unreachable!("test expected admission"),
        }
    }

    #[test]
    fn zero_reset_delay_and_zero_attempt_lease_are_rejected() {
        let zero_reset = CircuitBreaker::<MailAddr, Recipient<Reply>>::new(
            NonZeroU32::MIN,
            Duration::ZERO,
            TimerId(8),
        );
        assert!(matches!(
            zero_reset,
            Err(BreakerConfigError::ZeroResetDelay)
        ));
        let zero_lease = breaker().with_attempt_lease(Duration::ZERO);
        assert!(matches!(
            zero_lease,
            Err(BreakerConfigError::ZeroAttemptLease)
        ));
    }

    #[test]
    fn default_and_configured_max_in_flight_are_reported() {
        let single = breaker();
        assert_eq!(single.max_in_flight(), NonZeroUsize::MIN);
        assert_eq!(single.draining_flights(), 0);
        let three = NonZeroUsize::new(3).unwrap();
        let multi = single.with_max_in_flight(three);
        assert_eq!(multi.max_in_flight(), three);
    }

    #[test]
    fn threshold_opens_matching_elapsed_allows_one_probe() {
        let mut subject = subject();
        let first = admit(&mut subject);
        let first_failure = subject
            .receive(MailAddr(0), BreakerMessage::Failed { attempt: first })
            .unwrap();
        assert!(matches!(
            first_failure.sends.replies.as_slice(),
            [behavior::Delivery {
                message: BreakerOutcome::FailureRecorded {
                    attempt,
                    consecutive_failures: 1,
                },
                ..
            }] if *attempt == first
        ));
        assert!(first_failure.sends.schedules.is_empty());
        assert!(first_failure.creates.is_empty());
        assert_eq!(first_failure.become_, behavior::Step::Continue);
        let second = admit(&mut subject);
        let opened = subject
            .receive(MailAddr(0), BreakerMessage::Failed { attempt: second })
            .unwrap();
        assert_eq!(opened.sends.schedules.as_slice()[0].id, TimerId(8));
        assert_eq!(
            opened.sends.schedules.as_slice()[0].generation,
            TimerGeneration(0)
        );
        let denied = subject
            .receive(MailAddr(0), BreakerMessage::Admit { reply_to: reply() })
            .unwrap();
        assert!(matches!(
            denied.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::Open { .. })
        ));
        // Wrong TimerId with right reset generation MUST NOT half-open!
        let wrong_reset_id = subject
            .on_path(TimerElapsed::new(TimerId(9), TimerGeneration(0)))
            .unwrap();
        assert!(wrong_reset_id.sends.replies.is_empty());
        assert!(matches!(
            *subject.definition().phase(),
            BreakerPhase::Open {
                generation: TimerGeneration(0),
            }
        ));
        let elapsed = subject
            .on_path(TimerElapsed::new(TimerId(8), TimerGeneration(0)))
            .unwrap();
        assert!(elapsed.sends.replies.is_empty());
        assert!(elapsed.sends.schedules.is_empty());
        assert!(elapsed.creates.is_empty());
        assert_eq!(elapsed.become_, behavior::Step::Continue);
        let probe = admit(&mut subject);
        assert_eq!(probe, BreakerAttempt(2));
        let busy = subject
            .receive(MailAddr(0), BreakerMessage::Admit { reply_to: reply() })
            .unwrap();
        assert!(matches!(
            busy.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::Busy)
        ));
    }

    #[test]
    fn stale_completion_is_returned_while_stale_timer_evidence_is_consumed() {
        let mut subject = subject();
        let attempt = admit(&mut subject);
        let stale = BreakerReport::Succeeded {
            attempt: BreakerAttempt(99),
        };
        let rejection = subject.receive(
            MailAddr(0),
            BreakerMessage::Succeeded {
                attempt: BreakerAttempt(99),
            },
        );
        assert!(matches!(
            rejection,
            Err(BreakerError::UnexpectedCompletion(returned)) if returned == stale
        ));
        let wrong_id = subject
            .on_path(TimerElapsed::new(
                TimerId(99),
                BreakerSequence::lease_of(attempt),
            ))
            .unwrap();
        assert!(wrong_id.sends.replies.is_empty());
        let unadmitted_lease = subject
            .on_path(TimerElapsed::new(
                TimerId(8),
                BreakerSequence::lease_of(BreakerAttempt(99)),
            ))
            .unwrap();
        assert!(unadmitted_lease.sends.replies.is_empty());
        let stale_reset = subject
            .on_path(TimerElapsed::new(TimerId(8), TimerGeneration(7)))
            .unwrap();
        assert!(stale_reset.sends.replies.is_empty());
        let success = subject
            .receive(MailAddr(0), BreakerMessage::Succeeded { attempt })
            .unwrap();
        assert!(matches!(
            success.sends.replies[0].message,
            BreakerOutcome::Succeeded { .. }
        ));
    }

    /// Admit one operation and return it with its lease request.
    fn leased(
        subject: &mut crate::Active<CircuitBreaker<MailAddr, Recipient<Reply>>>,
    ) -> (BreakerAttempt, ScheduleAfter) {
        let actions = subject
            .receive(MailAddr(0), BreakerMessage::Admit { reply_to: reply() })
            .unwrap();
        assert!(actions.sends.schedules.is_empty());
        let (BreakerOutcome::Admitted { attempt } | BreakerOutcome::ProbeAdmitted { attempt }) =
            actions.sends.replies[0].message
        else {
            unreachable!("test expected admission")
        };
        let [lease] = actions.sends.attempt_leases.as_slice() else {
            panic!("one admission has one lease")
        };
        (attempt, *lease)
    }

    fn elapse(
        subject: &mut crate::Active<CircuitBreaker<MailAddr, Recipient<Reply>>>,
        timer: ScheduleAfter,
    ) -> (Vec<BreakerOutcome>, Vec<ScheduleAfter>) {
        let actions = subject
            .on_path(TimerElapsed::new(timer.id, timer.generation))
            .unwrap();
        assert!(actions.sends.attempt_leases.is_empty());
        let outcomes = actions
            .sends
            .replies
            .into_iter()
            .map(|delivery| delivery.message)
            .collect();
        (outcomes, actions.sends.schedules.into_requests())
    }

    #[test]
    fn elapsed_leases_fail_abandoned_operations_until_the_circuit_recovers() {
        let mut subject = breaker()
            .with_attempt_lease(Duration::from_secs(5))
            .unwrap()
            .initialize()
            .unwrap()
            .behavior;
        let (first, lease) = leased(&mut subject);
        assert_eq!(lease.id, TimerId(8));
        assert_eq!(lease.after, Duration::from_secs(5));
        let recorded = elapse(&mut subject, lease);
        assert_eq!(
            recorded,
            (
                vec![BreakerOutcome::FailureRecorded {
                    attempt: first,
                    consecutive_failures: 1,
                }],
                Vec::new(),
            )
        );
        // The same evidence is accepted once.
        let repeated = elapse(&mut subject, lease);
        assert_eq!(repeated, (Vec::new(), Vec::new()));

        let (second, lease) = leased(&mut subject);
        assert_eq!(lease.id, TimerId(8));
        let reset = ScheduleAfter::new(TimerId(8), TimerGeneration(0), Duration::from_secs(1));
        let opened = elapse(&mut subject, lease);
        assert_eq!(
            opened,
            (
                vec![BreakerOutcome::Opened {
                    attempt: second,
                    generation: TimerGeneration(0),
                }],
                vec![reset],
            )
        );
        let half_opened = elapse(&mut subject, reset);
        assert_eq!(half_opened, (Vec::new(), Vec::new()));

        let (probe, lease) = leased(&mut subject);
        assert_eq!(lease.id, TimerId(8));
        let (outcomes, resets) = elapse(&mut subject, lease);
        assert_eq!(
            outcomes,
            [BreakerOutcome::Opened {
                attempt: probe,
                generation: TimerGeneration(1),
            }]
        );
        assert_eq!(resets[0].id, TimerId(8));
        assert_eq!(resets[0].generation, TimerGeneration(1));
    }

    #[test]
    fn elapsed_lease_never_serves_as_the_reset_its_operation_opened() {
        let mut subject = CircuitBreaker::<MailAddr, Recipient<Reply>>::new(
            NonZeroU32::MIN,
            Duration::from_secs(1),
            TimerId(8),
        )
        .unwrap()
        .initialize()
        .unwrap()
        .behavior;
        // Attempt zero opens reset zero, and probe one reopens as reset one.
        for generation in [0, 1].map(TimerGeneration) {
            let (attempt, lease) = leased(&mut subject);
            let failed = subject
                .receive(MailAddr(0), BreakerMessage::Failed { attempt })
                .unwrap();
            let reset = failed.sends.schedules.as_slice()[0];
            assert_eq!(reset.generation, generation);
            let late_lease = elapse(&mut subject, lease);
            assert_eq!(late_lease, (Vec::new(), Vec::new()));
            assert!(matches!(
                *subject.definition().phase(),
                BreakerPhase::Open { generation: open } if open == generation
            ));
            let half_opened = elapse(&mut subject, reset);
            assert_eq!(half_opened, (Vec::new(), Vec::new()));
        }
    }

    #[test]
    fn completion_after_the_lease_changes_nothing() {
        let mut subject = subject();
        let (late, lease) = leased(&mut subject);
        let (outcomes, _) = elapse(&mut subject, lease);
        assert_eq!(outcomes.len(), 1);
        let (current, _) = leased(&mut subject);
        for message in [
            BreakerMessage::Succeeded { attempt: late },
            BreakerMessage::Failed { attempt: late },
        ] {
            let actions = subject.receive(MailAddr(0), message).unwrap();
            assert!(actions.sends.replies.is_empty());
            assert!(actions.sends.schedules.is_empty());
            assert!(actions.sends.attempt_leases.is_empty());
            assert!(matches!(
                *subject.definition().phase(),
                BreakerPhase::Closed(ClosedPhase::Awaiting {
                    consecutive_failures: 1,
                    ref in_flight,
                }) if in_flight.len() == 1 && in_flight.contains_key(&current)
            ));
        }
    }

    fn breaker() -> CircuitBreaker<MailAddr, Recipient<Reply>> {
        CircuitBreaker::new(
            NonZeroU32::new(2).unwrap(),
            Duration::from_secs(1),
            TimerId(8),
        )
        .unwrap()
    }

    #[test]
    fn replayed_reset_timer_from_first_open_epoch_cannot_half_open_second_open_epoch() {
        let mut subject = CircuitBreaker::<MailAddr, Recipient<Reply>>::new(
            NonZeroU32::MIN,
            Duration::from_secs(1),
            TimerId(8),
        )
        .unwrap()
        .initialize()
        .unwrap()
        .behavior;

        let first_attempt = admit(&mut subject);
        let first_opened = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Failed {
                    attempt: first_attempt,
                },
            )
            .unwrap();
        let first_reset = first_opened.sends.schedules.as_slice()[0];
        assert_eq!(first_reset.generation, TimerGeneration(0));

        let half_opened = subject
            .on_path(TimerElapsed::new(first_reset.id, first_reset.generation))
            .unwrap();
        assert!(half_opened.sends.replies.is_empty());
        let probe = admit(&mut subject);
        let closed = subject
            .receive(MailAddr(0), BreakerMessage::Succeeded { attempt: probe })
            .unwrap();
        assert_eq!(
            closed.sends.replies[0].message,
            BreakerOutcome::Succeeded { attempt: probe }
        );

        let second_attempt = admit(&mut subject);
        let second_opened = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Failed {
                    attempt: second_attempt,
                },
            )
            .unwrap();
        let second_reset = second_opened.sends.schedules.as_slice()[0];
        assert_eq!(second_reset.generation, TimerGeneration(1));

        for _ in 0..2 {
            let replayed = subject
                .on_path(TimerElapsed::new(TimerId(8), TimerGeneration(0)))
                .unwrap();
            assert!(replayed.sends.replies.is_empty());
            assert!(replayed.sends.schedules.is_empty());
            assert!(matches!(
                *subject.definition().phase(),
                BreakerPhase::Open {
                    generation: TimerGeneration(1),
                }
            ));
        }
    }

    #[test]
    fn multi_flight_admits_up_to_cap_keeps_single_probe_and_settles_pre_open_draining_attempts() {
        let mut subject = CircuitBreaker::<MailAddr, Recipient<Reply>>::new(
            NonZeroU32::new(2).unwrap(),
            Duration::from_secs(2),
            TimerId(8),
        )
        .unwrap()
        .with_max_in_flight(NonZeroUsize::new(3).unwrap())
        .initialize()
        .unwrap()
        .behavior;

        let a0_actions = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Admit {
                    reply_to: reply_at(10),
                },
            )
            .unwrap();
        let a1_actions = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Admit {
                    reply_to: reply_at(11),
                },
            )
            .unwrap();
        let a2_actions = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Admit {
                    reply_to: reply_at(12),
                },
            )
            .unwrap();
        assert_eq!(a0_actions.sends.attempt_leases.as_slice()[0].id, TimerId(8));
        assert_eq!(a1_actions.sends.attempt_leases.as_slice()[0].id, TimerId(9));
        assert_eq!(
            a2_actions.sends.attempt_leases.as_slice()[0].id,
            TimerId(10)
        );
        let a1_lease = a1_actions.sends.attempt_leases.as_slice()[0];
        let a2_lease = a2_actions.sends.attempt_leases.as_slice()[0];

        // Mismatched (TimerId, TimerGeneration) cross-pairings MUST NOT expire active attempts!
        let swapped = subject
            .on_path(TimerElapsed::new(a1_lease.id, a2_lease.generation))
            .unwrap();
        assert!(swapped.sends.replies.is_empty());

        // 4th concurrent Closed admission is rejected as Busy.
        let busy = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Admit {
                    reply_to: reply_at(13),
                },
            )
            .unwrap();
        assert_eq!(
            busy.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::Busy)
        );
        assert!(busy.sends.attempt_leases.is_empty());

        // A0 fails (1/2): releases TimerId(8) back to min-slot pool.
        let fail0 = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Failed {
                    attempt: BreakerAttempt(0),
                },
            )
            .unwrap();
        assert_eq!(fail0.sends.replies[0].to.address(), MailAddr(10));
        assert_eq!(
            fail0.sends.replies[0].message,
            BreakerOutcome::FailureRecorded {
                attempt: BreakerAttempt(0),
                consecutive_failures: 1,
            }
        );

        // Next admission A3 deterministic min-slot reclaims TimerId(8)!
        let a3_actions = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Admit {
                    reply_to: reply_at(14),
                },
            )
            .unwrap();
        assert_eq!(
            a3_actions.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(3),
            }
        );
        let a3_lease = a3_actions.sends.attempt_leases.as_slice()[0];
        assert_eq!(a3_lease.id, TimerId(8));
        assert_eq!(subject.definition().draining_flights(), 0);

        // A3 fails (2/2): exchanges TimerId(8) into Open(0) while A1 and A2 become 2 draining flights!
        let open_actions = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Failed {
                    attempt: BreakerAttempt(3),
                },
            )
            .unwrap();
        assert_eq!(subject.definition().draining_flights(), 2);
        assert_eq!(open_actions.sends.replies[0].to.address(), MailAddr(14));
        assert_eq!(
            open_actions.sends.replies[0].message,
            BreakerOutcome::Opened {
                attempt: BreakerAttempt(3),
                generation: TimerGeneration(0),
            }
        );
        let open_reset = open_actions.sends.schedules.as_slice()[0];
        assert_eq!(open_reset.id, TimerId(8));
        let late_a3_lease = elapse(&mut subject, a3_lease);
        assert_eq!(late_a3_lease, (Vec::new(), Vec::new()));

        // Draining A1 reports Succeeded while Open(0): emits DrainedSucceeded once and keeps Open(0)!
        let drain_a1 = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Succeeded {
                    attempt: BreakerAttempt(1),
                },
            )
            .unwrap();
        assert_eq!(subject.definition().draining_flights(), 1);
        assert_eq!(drain_a1.sends.replies[0].to.address(), MailAddr(11));
        assert_eq!(
            drain_a1.sends.replies[0].message,
            BreakerOutcome::DrainedSucceeded {
                attempt: BreakerAttempt(1),
            }
        );
        assert!(drain_a1.sends.schedules.is_empty());
        assert!(matches!(
            *subject.definition().phase(),
            BreakerPhase::Open {
                generation: TimerGeneration(0),
            }
        ));
        let second_a1 = elapse(&mut subject, a1_lease);
        assert_eq!(second_a1, (Vec::new(), Vec::new()));

        // Advance Open(0) -> Probing(0); probe claims min-slot TimerId(8).
        let half_open = subject
            .on_path(TimerElapsed::new(open_reset.id, open_reset.generation))
            .unwrap();
        assert!(half_open.sends.replies.is_empty());
        let probe_admit = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Admit {
                    reply_to: reply_at(20),
                },
            )
            .unwrap();
        assert_eq!(
            probe_admit.sends.replies[0].message,
            BreakerOutcome::ProbeAdmitted {
                attempt: BreakerAttempt(4),
            }
        );
        assert_eq!(
            probe_admit.sends.attempt_leases.as_slice()[0].id,
            TimerId(8)
        );
        let probe_busy = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Admit {
                    reply_to: reply_at(21),
                },
            )
            .unwrap();
        assert_eq!(
            probe_busy.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::Busy)
        );

        let probe_ok = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Succeeded {
                    attempt: BreakerAttempt(4),
                },
            )
            .unwrap();
        assert_eq!(
            probe_ok.sends.replies[0].message,
            BreakerOutcome::Succeeded {
                attempt: BreakerAttempt(4),
            }
        );

        let epoch2_a5 = admit(&mut subject);
        let epoch2_fail = subject
            .receive(MailAddr(0), BreakerMessage::Failed { attempt: epoch2_a5 })
            .unwrap();
        assert_eq!(
            epoch2_fail.sends.replies[0].message,
            BreakerOutcome::FailureRecorded {
                attempt: epoch2_a5,
                consecutive_failures: 1,
            }
        );

        // Draining A2 from epoch 1 expires its TimerId(10) lease cleanly as DrainedFailed!
        let a2_expired = subject
            .on_path(TimerElapsed::new(a2_lease.id, a2_lease.generation))
            .unwrap();
        assert_eq!(subject.definition().draining_flights(), 0);
        assert_eq!(a2_expired.sends.replies[0].to.address(), MailAddr(12));
        assert_eq!(
            a2_expired.sends.replies[0].message,
            BreakerOutcome::DrainedFailed {
                attempt: BreakerAttempt(2),
            }
        );
        assert!(matches!(
            *subject.definition().phase(),
            BreakerPhase::Closed(ClosedPhase::Idle {
                consecutive_failures: 1,
            })
        ));

        let late_a2 = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Succeeded {
                    attempt: BreakerAttempt(2),
                },
            )
            .unwrap();
        assert!(late_a2.sends.replies.is_empty());
    }

    #[test]
    fn exchange_on_open_picks_smaller_released_timer_and_retains_vacated_slot_in_pool() {
        // Admits A0 (TimerId(8)) and A1 (TimerId(9)); A0 fails (1/2) releasing TimerId(8);
        // A1 (holding TimerId(9)) fails (2/2) -> exchange(9) MUST arm Open(0) on TimerId(8)
        // AND keep TimerId(9) in `released` for later reuse!
        let mut subject = CircuitBreaker::<MailAddr, Recipient<Reply>>::new(
            NonZeroU32::new(2).unwrap(),
            Duration::from_secs(1),
            TimerId(8),
        )
        .unwrap()
        .with_max_in_flight(NonZeroUsize::new(2).unwrap())
        .initialize()
        .unwrap()
        .behavior;

        let a0 = subject
            .receive(MailAddr(0), BreakerMessage::Admit { reply_to: reply() })
            .unwrap();
        let a1 = subject
            .receive(MailAddr(0), BreakerMessage::Admit { reply_to: reply() })
            .unwrap();
        assert_eq!(a0.sends.attempt_leases.as_slice()[0].id, TimerId(8));
        assert_eq!(a1.sends.attempt_leases.as_slice()[0].id, TimerId(9));

        let fail0 = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Failed {
                    attempt: BreakerAttempt(0),
                },
            )
            .unwrap();
        assert_eq!(
            fail0.sends.replies[0].message,
            BreakerOutcome::FailureRecorded {
                attempt: BreakerAttempt(0),
                consecutive_failures: 1,
            }
        );

        let opened = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Failed {
                    attempt: BreakerAttempt(1),
                },
            )
            .unwrap();
        let reset = opened.sends.schedules.as_slice()[0];
        assert_eq!(reset.id, TimerId(8));

        let half = subject
            .on_path(TimerElapsed::new(reset.id, reset.generation))
            .unwrap();
        assert!(half.sends.replies.is_empty());
        let probe = admit(&mut subject);
        let closed = subject
            .receive(MailAddr(0), BreakerMessage::Succeeded { attempt: probe })
            .unwrap();
        assert_eq!(
            closed.sends.replies[0].message,
            BreakerOutcome::Succeeded { attempt: probe }
        );

        // Both TimerId(8) and TimerId(9) must still be in `released` (no slot leaked to 10!).
        let next0 = subject
            .receive(MailAddr(0), BreakerMessage::Admit { reply_to: reply() })
            .unwrap();
        let next1 = subject
            .receive(MailAddr(0), BreakerMessage::Admit { reply_to: reply() })
            .unwrap();
        assert_eq!(next0.sends.attempt_leases.as_slice()[0].id, TimerId(8));
        assert_eq!(next1.sends.attempt_leases.as_slice()[0].id, TimerId(9));
    }

    #[test]
    fn replacement_timer_wheel_expires_all_concurrent_and_draining_leases_and_open_reset() {
        // 1. Concurrent vanished callers under a real replacement-by-TimerId wheel:
        let mut wheel = ReplacementTimerWheel::default();
        let mut multi = CircuitBreaker::<MailAddr, Recipient<Reply>>::new(
            NonZeroU32::new(3).unwrap(),
            Duration::from_secs(3),
            TimerId(40),
        )
        .unwrap()
        .with_attempt_lease(Duration::from_millis(500))
        .unwrap()
        .with_max_in_flight(NonZeroUsize::new(2).unwrap())
        .initialize()
        .unwrap()
        .behavior;

        let a0 = multi
            .receive(
                MailAddr(0),
                BreakerMessage::Admit {
                    reply_to: reply_at(10),
                },
            )
            .unwrap();
        wheel.record(&a0);
        let a1 = multi
            .receive(
                MailAddr(0),
                BreakerMessage::Admit {
                    reply_to: reply_at(11),
                },
            )
            .unwrap();
        wheel.record(&a1);
        assert_eq!(wheel.armed.len(), 2);

        let mut delivered = Vec::new();
        while let Some(elapsed) = wheel.pop_earliest() {
            let acted = multi.on_path(elapsed).unwrap();
            wheel.record(&acted);
            for item in acted.sends.replies {
                delivered.push((item.to.address(), item.message));
            }
        }
        assert_eq!(
            delivered,
            vec![
                (
                    MailAddr(10),
                    BreakerOutcome::FailureRecorded {
                        attempt: BreakerAttempt(0),
                        consecutive_failures: 1,
                    },
                ),
                (
                    MailAddr(11),
                    BreakerOutcome::FailureRecorded {
                        attempt: BreakerAttempt(1),
                        consecutive_failures: 2,
                    },
                ),
            ]
        );

        // 2. Opening circuit must NOT overwrite sibling draining lease on the replacement wheel:
        let mut wheel = ReplacementTimerWheel::default();
        let mut draining_subject = CircuitBreaker::<MailAddr, Recipient<Reply>>::new(
            NonZeroU32::MIN,
            Duration::from_secs(3),
            TimerId(50),
        )
        .unwrap()
        .with_attempt_lease(Duration::from_millis(500))
        .unwrap()
        .with_max_in_flight(NonZeroUsize::new(2).unwrap())
        .initialize()
        .unwrap()
        .behavior;

        let first = draining_subject
            .receive(
                MailAddr(0),
                BreakerMessage::Admit {
                    reply_to: reply_at(10),
                },
            )
            .unwrap();
        wheel.record(&first);
        let second = draining_subject
            .receive(
                MailAddr(0),
                BreakerMessage::Admit {
                    reply_to: reply_at(11),
                },
            )
            .unwrap();
        wheel.record(&second);
        let opened = draining_subject
            .receive(
                MailAddr(0),
                BreakerMessage::Failed {
                    attempt: BreakerAttempt(0),
                },
            )
            .unwrap();
        wheel.record(&opened);

        let mut post_open_outcomes = Vec::new();
        while let Some(elapsed) = wheel.pop_earliest() {
            let acted = draining_subject.on_path(elapsed).unwrap();
            wheel.record(&acted);
            for item in acted.sends.replies {
                post_open_outcomes.push((item.to.address(), item.message));
            }
        }
        assert_eq!(
            post_open_outcomes,
            vec![(
                MailAddr(11),
                BreakerOutcome::DrainedFailed {
                    attempt: BreakerAttempt(1),
                },
            )]
        );
        assert!(matches!(
            *draining_subject.definition().phase(),
            BreakerPhase::Probing {
                generation: TimerGeneration(0),
                phase: ProbePhase::Available,
            }
        ));
    }

    #[test]
    fn transient_timer_id_ceiling_shortage_returns_timer_ids_exhausted_without_bricking_phase() {
        let mut subject = CircuitBreaker::<MailAddr, Recipient<Reply>>::new(
            NonZeroU32::new(2).unwrap(),
            Duration::from_secs(1),
            TimerId(u64::MAX),
        )
        .unwrap()
        .with_max_in_flight(NonZeroUsize::new(2).unwrap())
        .initialize()
        .unwrap()
        .behavior;

        let first = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Admit {
                    reply_to: reply_at(10),
                },
            )
            .unwrap();
        assert_eq!(
            first.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(0),
            }
        );
        assert_eq!(
            first.sends.attempt_leases.as_slice()[0].id,
            TimerId(u64::MAX)
        );

        // Second concurrent timer slot u64::MAX + 1 overflows -> transient TimerIdsExhausted,
        // keeping Closed(Awaiting { attempt 0 }) intact and burning zero attempt ordinals!
        let second = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Admit {
                    reply_to: reply_at(11),
                },
            )
            .unwrap();
        assert_eq!(
            second.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::TimerIdsExhausted)
        );
        assert!(matches!(
            *subject.definition().phase(),
            BreakerPhase::Closed(ClosedPhase::Awaiting {
                consecutive_failures: 0,
                ref in_flight,
            }) if in_flight.len() == 1 && in_flight.contains_key(&BreakerAttempt(0))
        ));

        // Attempt 1 was NOT issued, so completing attempt 1 must return UnexpectedCompletion!
        let unissued = subject.receive(
            MailAddr(0),
            BreakerMessage::Succeeded {
                attempt: BreakerAttempt(1),
            },
        );
        assert_eq!(
            unissued.err(),
            Some(BreakerError::UnexpectedCompletion(
                BreakerReport::Succeeded {
                    attempt: BreakerAttempt(1),
                }
            ))
        );

        // Failing attempt 0 records consecutive_failures == 1 and releases TimerId(u64::MAX)!
        let fail0 = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Failed {
                    attempt: BreakerAttempt(0),
                },
            )
            .unwrap();
        assert_eq!(fail0.sends.replies[0].to.address(), MailAddr(10));
        assert_eq!(
            fail0.sends.replies[0].message,
            BreakerOutcome::FailureRecorded {
                attempt: BreakerAttempt(0),
                consecutive_failures: 1,
            }
        );
        assert!(matches!(
            *subject.definition().phase(),
            BreakerPhase::Closed(ClosedPhase::Idle {
                consecutive_failures: 1,
            })
        ));

        // Now that TimerId(u64::MAX) is free again, subsequent admission succeeds as attempt 1!
        let recovered = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Admit {
                    reply_to: reply_at(12),
                },
            )
            .unwrap();
        assert_eq!(
            recovered.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(1),
            }
        );
        assert_eq!(
            recovered.sends.attempt_leases.as_slice()[0].id,
            TimerId(u64::MAX)
        );
    }

    #[test]
    fn multi_flight_success_resets_consecutive_failures_while_siblings_remain_in_flight() {
        let mut subject = CircuitBreaker::<MailAddr, Recipient<Reply>>::new(
            NonZeroU32::new(2).unwrap(),
            Duration::from_secs(1),
            TimerId(8),
        )
        .unwrap()
        .with_max_in_flight(NonZeroUsize::new(2).unwrap())
        .initialize()
        .unwrap()
        .behavior;

        let first = admit(&mut subject);
        let second = admit(&mut subject);
        let fail_first = subject
            .receive(MailAddr(0), BreakerMessage::Failed { attempt: first })
            .unwrap();
        assert_eq!(
            fail_first.sends.replies[0].message,
            BreakerOutcome::FailureRecorded {
                attempt: first,
                consecutive_failures: 1,
            }
        );
        let third = admit(&mut subject);
        let ok_second = subject
            .receive(MailAddr(0), BreakerMessage::Succeeded { attempt: second })
            .unwrap();
        assert_eq!(
            ok_second.sends.replies[0].message,
            BreakerOutcome::Succeeded { attempt: second }
        );
        assert!(matches!(
            *subject.definition().phase(),
            BreakerPhase::Closed(ClosedPhase::Awaiting {
                consecutive_failures: 0,
                ref in_flight,
            }) if in_flight.len() == 1 && in_flight.contains_key(&third)
        ));
    }

    #[test]
    fn draining_failed_message_emits_drained_failed_and_preserves_probing_state() {
        let mut subject = CircuitBreaker::<MailAddr, Recipient<Reply>>::new(
            NonZeroU32::new(3).unwrap(),
            Duration::from_secs(1),
            TimerId(8),
        )
        .unwrap()
        .with_max_in_flight(NonZeroUsize::new(2).unwrap())
        .initialize()
        .unwrap()
        .behavior;

        for expected in 1..=2 {
            let attempt = admit(&mut subject);
            let recorded = subject
                .receive(MailAddr(0), BreakerMessage::Failed { attempt })
                .unwrap();
            assert_eq!(
                recorded.sends.replies[0].message,
                BreakerOutcome::FailureRecorded {
                    attempt,
                    consecutive_failures: expected,
                }
            );
        }

        let opener = admit(&mut subject);
        let sibling = admit(&mut subject);
        let opened = subject
            .receive(MailAddr(0), BreakerMessage::Failed { attempt: opener })
            .unwrap();
        assert_eq!(
            opened.sends.replies[0].message,
            BreakerOutcome::Opened {
                attempt: opener,
                generation: TimerGeneration(0),
            }
        );
        let half_open = subject
            .on_path(TimerElapsed::new(TimerId(8), TimerGeneration(0)))
            .unwrap();
        assert!(half_open.sends.replies.is_empty());

        let sibling_failed = subject
            .receive(MailAddr(0), BreakerMessage::Failed { attempt: sibling })
            .unwrap();
        assert_eq!(
            sibling_failed.sends.replies[0].message,
            BreakerOutcome::DrainedFailed { attempt: sibling }
        );
        assert!(sibling_failed.sends.schedules.is_empty());
        assert!(matches!(
            *subject.definition().phase(),
            BreakerPhase::Probing {
                generation: TimerGeneration(0),
                phase: ProbePhase::Available,
            }
        ));
    }

    #[test]
    fn attempt_counter_exhaustion_is_typed_not_wrapped_and_drains_in_flight() {
        // Exact ceiling FIRST_LEASE_GENERATION - 1 at TimerId(u64::MAX) succeeds, then
        // FIRST_LEASE_GENERATION takes precedence over TimerIdsExhausted and transitions to Exhausted!
        let mut ceiling_breaker = CircuitBreaker::<MailAddr, Recipient<Reply>>::new(
            NonZeroU32::new(2).unwrap(),
            Duration::from_secs(1),
            TimerId(u64::MAX),
        )
        .unwrap()
        .with_max_in_flight(NonZeroUsize::new(2).unwrap());
        ceiling_breaker.sequence.next_attempt = FIRST_LEASE_GENERATION - 1;
        let mut subject = ceiling_breaker.initialize().unwrap().behavior;

        let last_valid = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Admit {
                    reply_to: reply_at(31),
                },
            )
            .unwrap();
        let last_attempt = BreakerAttempt(FIRST_LEASE_GENERATION - 1);
        assert_eq!(
            last_valid.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: last_attempt,
            }
        );
        assert_eq!(
            last_valid.sends.attempt_leases.as_slice()[0].generation,
            TimerGeneration(u64::MAX)
        );

        let exhausted = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Admit {
                    reply_to: reply_at(32),
                },
            )
            .unwrap();
        assert!(matches!(
            *subject.definition().phase(),
            BreakerPhase::Exhausted
        ));
        assert_eq!(
            exhausted.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::Exhausted)
        );

        // In-flight sibling from before Exhausted settles as DrainedSucceeded.
        let settled = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Succeeded {
                    attempt: last_attempt,
                },
            )
            .unwrap();
        assert_eq!(settled.sends.replies[0].to.address(), MailAddr(31));
        assert_eq!(
            settled.sends.replies[0].message,
            BreakerOutcome::DrainedSucceeded {
                attempt: last_attempt,
            }
        );

        let still_exhausted = subject
            .receive(MailAddr(0), BreakerMessage::Admit { reply_to: reply() })
            .unwrap();
        assert_eq!(
            still_exhausted.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::Exhausted)
        );

        let mut max_breaker = breaker();
        max_breaker.sequence.next_attempt = u64::MAX;
        let mut max_subject = max_breaker.initialize().unwrap().behavior;
        let max_actions = max_subject
            .receive(MailAddr(0), BreakerMessage::Admit { reply_to: reply() })
            .unwrap();
        assert!(matches!(
            *max_subject.definition().phase(),
            BreakerPhase::Exhausted
        ));
        assert_eq!(
            max_actions.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::Exhausted)
        );

        let mut probing_breaker = breaker();
        probing_breaker.sequence.next_attempt = FIRST_LEASE_GENERATION;
        probing_breaker.circuit.phase = BreakerPhase::Probing {
            generation: TimerGeneration(0),
            phase: ProbePhase::Available,
        };
        let mut probing_subject = probing_breaker.initialize().unwrap().behavior;
        let probing_exhausted = probing_subject
            .receive(MailAddr(0), BreakerMessage::Admit { reply_to: reply() })
            .unwrap();
        assert!(matches!(
            *probing_subject.definition().phase(),
            BreakerPhase::Exhausted
        ));
        assert_eq!(
            probing_exhausted.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::Exhausted)
        );
    }

    #[test]
    fn timer_generation_exhaustion_is_typed_not_wrapped() {
        let mut ceiling_breaker = CircuitBreaker::<MailAddr, Recipient<Reply>>::new(
            NonZeroU32::MIN,
            Duration::from_secs(1),
            TimerId(8),
        )
        .unwrap();
        ceiling_breaker.sequence.next_reset_generation = FIRST_LEASE_GENERATION - 1;
        let mut subject = ceiling_breaker.initialize().unwrap().behavior;
        let attempt = admit(&mut subject);
        let last_open = subject
            .receive(MailAddr(0), BreakerMessage::Failed { attempt })
            .unwrap();
        let last_gen = TimerGeneration(FIRST_LEASE_GENERATION - 1);
        assert_eq!(
            last_open.sends.replies[0].message,
            BreakerOutcome::Opened {
                attempt,
                generation: last_gen,
            }
        );
        let half_open = subject
            .on_path(TimerElapsed::new(TimerId(8), last_gen))
            .unwrap();
        assert!(half_open.sends.replies.is_empty());
        let probe = admit(&mut subject);
        let probe_exhausted = subject
            .receive(MailAddr(0), BreakerMessage::Failed { attempt: probe })
            .unwrap();
        assert!(matches!(
            *subject.definition().phase(),
            BreakerPhase::Exhausted
        ));
        assert_eq!(
            probe_exhausted.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::Exhausted)
        );

        let mut closed_breaker = CircuitBreaker::<MailAddr, Recipient<Reply>>::new(
            NonZeroU32::MIN,
            Duration::from_secs(1),
            TimerId(8),
        )
        .unwrap()
        .with_max_in_flight(NonZeroUsize::new(2).unwrap());
        closed_breaker.sequence.next_reset_generation = u64::MAX;
        let mut closed_subject = closed_breaker.initialize().unwrap().behavior;
        let first = admit(&mut closed_subject);
        let sibling = admit(&mut closed_subject);
        let closed_exhausted = closed_subject
            .receive(MailAddr(0), BreakerMessage::Failed { attempt: first })
            .unwrap();
        assert!(matches!(
            *closed_subject.definition().phase(),
            BreakerPhase::Exhausted
        ));
        assert_eq!(
            closed_exhausted.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::Exhausted)
        );
        let sibling_settled = closed_subject
            .receive(MailAddr(0), BreakerMessage::Succeeded { attempt: sibling })
            .unwrap();
        assert_eq!(
            sibling_settled.sends.replies[0].message,
            BreakerOutcome::DrainedSucceeded { attempt: sibling }
        );
    }

    #[test]
    fn breaker_policy_and_from_policy_expose_exact_thresholds_durations_and_concurrency() {
        assert_eq!(STANDARD_ATTEMPT_LEASE, Duration::from_secs(30));

        let thresh = NonZeroU32::new(4).expect("4 > 0");
        assert_eq!(
            BreakerPolicy::new(thresh, Duration::ZERO),
            Err(BreakerConfigError::ZeroResetDelay)
        );

        let base = BreakerPolicy::new(thresh, Duration::from_secs(7)).expect("valid policy");
        assert_eq!(base.threshold(), thresh);
        assert_eq!(base.reset_after(), Duration::from_secs(7));
        assert_eq!(base.attempt_lease(), STANDARD_ATTEMPT_LEASE);
        assert_eq!(base.max_in_flight(), NonZeroUsize::MIN);

        assert_eq!(
            base.with_attempt_lease(Duration::ZERO),
            Err(BreakerConfigError::ZeroAttemptLease)
        );

        let flights = NonZeroUsize::new(3).expect("3 > 0");
        let custom = base
            .with_attempt_lease(Duration::from_secs(12))
            .expect("valid lease")
            .with_max_in_flight(flights);
        assert_eq!(custom.threshold(), thresh);
        assert_eq!(custom.reset_after(), Duration::from_secs(7));
        assert_eq!(custom.attempt_lease(), Duration::from_secs(12));
        assert_eq!(custom.max_in_flight(), flights);

        let constructed =
            CircuitBreaker::<MailAddr, Recipient<Reply>>::from_policy(custom, TimerId(11));
        assert_eq!(constructed.policy(), custom);
        assert_eq!(constructed.threshold(), thresh);
        assert_eq!(constructed.reset_after(), Duration::from_secs(7));
        assert_eq!(constructed.attempt_lease(), Duration::from_secs(12));
        assert_eq!(constructed.max_in_flight(), flights);
    }
}
