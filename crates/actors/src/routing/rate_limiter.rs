//! Partitioned request admission by the generic cell rate algorithm.

use core::cell::Cell;
use core::hash::Hash;
use core::num::{NonZeroU32, NonZeroUsize};
use core::time::Duration;
use std::collections::HashMap;
use std::time::Instant;

use super::DeliveryOutcomes;

use behavior::{
    Actions, Address, Behavior, BehaviorActed, BehaviorBase, Never, NoBirths, Protocol,
    SendEffects, User,
};
use foldhash::fast::RandomState;
use governor::clock::Clock;
use governor::middleware::NoOpMiddleware;
use governor::nanos::Nanos;
use governor::state::keyed::HashMapStateStore;
use governor::{Quota, RateLimiter as KeyedLimiter};
use thiserror::Error;

use crate::DeliveryRoute;

/// Longest elapsed time and longest full replenishment the limiter represents.
///
/// `governor` counts time in 64-bit nanoseconds and adds a replenishment time
/// to the elapsed time. Bounding each operand by half that range makes the sum
/// representable. The bound is about 292 years.
const LONGEST_SPAN: Duration = Duration::from_nanos(u64::MAX / 2);

/// Fewest acquires between two sweeps of replenished partitions.
const SWEEP_INTERVAL: usize = 1_024;

/// Sustained rate and burst of one partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RatePolicy {
    quota: Quota,
    max_partitions: NonZeroUsize,
}

impl RatePolicy {
    const STANDARD_BURST: NonZeroU32 = NonZeroU32::new(100).unwrap();
    const STANDARD_PARTITIONS: NonZeroUsize = NonZeroUsize::new(65_536).unwrap();

    /// Admit `burst` requests at once and one more every `replenish_one_every`.
    ///
    /// At most 65,536 partitions are tracked until
    /// [`Self::with_max_partitions`] says otherwise.
    ///
    /// # Errors
    ///
    /// Rejects a zero replenish interval, and a burst whose full replenishment
    /// time is not representable (longer than about 292 years).
    pub fn new(
        burst: NonZeroU32,
        replenish_one_every: Duration,
    ) -> Result<Self, RateLimiterConfigError> {
        let quota = Quota::with_period(replenish_one_every)
            .ok_or(RateLimiterConfigError::ZeroReplenishInterval)?
            .allow_burst(burst);
        replenish_one_every
            .checked_mul(burst.get())
            .filter(|full_after| *full_after <= LONGEST_SPAN)
            .ok_or(RateLimiterConfigError::BurstPeriodOverflow { burst })?;
        Ok(Self {
            quota,
            max_partitions: Self::STANDARD_PARTITIONS,
        })
    }

    /// Bound the partitions tracked at once.
    ///
    /// One more distinct partition is refused with
    /// [`RateLimiterOutcome::PartitionsExhausted`] unless an idle partition can
    /// be dropped.
    #[must_use]
    pub const fn with_max_partitions(self, partitions: NonZeroUsize) -> Self {
        Self {
            max_partitions: partitions,
            ..self
        }
    }

    /// Burst 100, one permit every 10 ms, 65,536 partitions.
    ///
    /// These are engineering defaults without an external source.
    #[must_use]
    pub const fn standard() -> Self {
        Self {
            quota: Quota::per_second(Self::STANDARD_BURST),
            max_partitions: Self::STANDARD_PARTITIONS,
        }
    }

    /// Maximum distinct partitions tracked simultaneously before idle eviction or refusal.
    #[must_use]
    pub const fn max_partitions(&self) -> NonZeroUsize {
        self.max_partitions
    }

    /// Maximum permits admitted at once on an idle partition.
    #[must_use]
    pub fn burst(&self) -> NonZeroU32 {
        self.quota.burst_size()
    }

    /// Interval after which one spent permit is replenished.
    #[must_use]
    pub fn replenish_interval(&self) -> Duration {
        self.quota.replenish_interval()
    }
}

impl Default for RatePolicy {
    fn default() -> Self {
        Self::standard()
    }
}

/// Invalid rate-limiter policy.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum RateLimiterConfigError {
    /// A zero interval would replenish without limit.
    #[error("rate-limit replenish interval must be non-zero")]
    ZeroReplenishInterval,
    /// The burst takes longer to replenish than the limiter can represent.
    #[error("rate-limit burst of {burst} cannot be replenished within a representable duration")]
    BurstPeriodOverflow {
        /// Declared burst.
        burst: NonZeroU32,
    },
}

/// Inputs accepted by [`RateLimiter`].
pub enum RateLimiterMessage<Part, T, TargetRoute, ReplyRoute> {
    /// Attempt to spend one permit of a partition and deliver one value.
    Acquire {
        /// Partition whose rate applies.
        partition: Part,
        /// Submission time, stamped by the caller. The behavior reads no clock.
        at: Instant,
        /// Owned value.
        value: T,
        /// Typed destination.
        to: TargetRoute,
        /// Typed outcome recipient.
        reply_to: ReplyRoute,
    },
}

/// Result of one admission request.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum RateLimiterOutcome<T> {
    /// The value was admitted and delivered.
    Admitted,
    /// The value was not admitted; ownership returns with the earliest retry.
    Throttled {
        /// Value that was not admitted.
        value: T,
        /// Exact delay after which this partition admits its next value.
        retry_after: Duration,
    },
    /// The partition is new and every tracked partition is still replenishing.
    ///
    /// This is a capacity refusal rather than a rate refusal, so it carries no
    /// retry delay.
    PartitionsExhausted {
        /// Value that was not admitted.
        value: T,
    },
}

/// Time of the turn being folded: set from the message, read by `governor`.
struct TurnClock(Cell<Nanos>);

impl Clock for TurnClock {
    type Instant = Nanos;

    fn now(&self) -> Nanos {
        self.0.get()
    }
}

/// Route-free deterministic partitioned admission by the generic cell rate algorithm.
///
/// Every partition admits [`RatePolicy::burst`] values at once and then one
/// value per [`RatePolicy::replenish_interval`]. A refused value returns to its
/// caller either with the exact delay until its partition admits again or
/// because the tracker already retains [`RatePolicy::max_partitions`]
/// unreplenished partitions.
///
/// Time arrives exclusively as `at` on [`Self::admit`]; a stamp older than the
/// latest seen counts as zero elapsed time.
pub struct RateTracker<Part: Clone + Eq + Hash> {
    policy: RatePolicy,
    cells:
        KeyedLimiter<Part, HashMapStateStore<Part, RandomState>, TurnClock, NoOpMiddleware<Nanos>>,
    /// First submission time seen; every later one is measured from it.
    origin: Option<Instant>,
    /// Tracked partitions, each with the instant its burst is fully replenished:
    /// the theoretical arrival time that `cells` holds but does not show.
    partitions: HashMap<Part, Nanos, RandomState>,
    /// No tracked partition is fully replenished before this instant; `None`
    /// while no partition is tracked. Spending only postpones a replenishment,
    /// so the bound holds until the next complete pass makes it exact.
    earliest_replenishment: Option<Nanos>,
    acquires_until_sweep: usize,
}

impl<Part: Clone + Eq + Hash> RateTracker<Part> {
    /// Construct a tracker that retains no partition yet.
    #[must_use]
    pub fn new(policy: RatePolicy) -> Self {
        Self {
            policy,
            cells: KeyedLimiter::hashmap_with_clock_and_hasher(
                policy.quota,
                TurnClock(Cell::new(Nanos::from(0))),
                RandomState::default(),
            ),
            origin: None,
            partitions: HashMap::default(),
            earliest_replenishment: None,
            acquires_until_sweep: SWEEP_INTERVAL,
        }
    }

    /// Borrow the configured [`RatePolicy`].
    #[must_use]
    pub const fn policy(&self) -> &RatePolicy {
        &self.policy
    }

    /// Partitions currently tracked, at most [`RatePolicy::max_partitions`].
    #[must_use]
    pub fn partitions(&self) -> usize {
        self.partitions.len()
    }

    /// Advance the turn clock to `at` and return its reading.
    fn show(&mut self, at: Instant) -> Nanos {
        let origin = *self.origin.get_or_insert(at);
        let clock = self.cells.clock();
        let latest = clock.now();
        let now = at.checked_duration_since(origin).map_or(latest, |elapsed| {
            latest.max(Nanos::from(elapsed.min(LONGEST_SPAN)))
        });
        clock.0.set(now);
        now
    }

    /// Drop every partition whose burst is fully replenished at `now`.
    ///
    /// From its theoretical arrival time on, a partition admits exactly what a
    /// new one would, so dropping it changes no answer. Before the earliest
    /// replenishment there is nothing to drop and no partition is visited.
    fn drop_replenished(&mut self, now: Nanos) {
        if self
            .earliest_replenishment
            .is_none_or(|earliest| now < earliest)
        {
            return;
        }
        self.partitions
            .retain(|_, replenished_at| *replenished_at > now);
        self.earliest_replenishment = self.partitions.values().copied().min();
        // `retain_recent` keeps arrival times later than one interval before
        // its clock. Reading one interval ahead makes that bound `now`, so it
        // drops exactly the partitions dropped above.
        let clock = self.cells.clock();
        clock
            .0
            .set(now + Nanos::from(self.policy.quota.replenish_interval()));
        self.cells.retain_recent();
        clock.0.set(now);
    }

    fn sweep_when_due(&mut self, now: Nanos) {
        self.acquires_until_sweep = match self.acquires_until_sweep.checked_sub(1) {
            Some(0) | None => {
                self.drop_replenished(now);
                self.cells.shrink_to_fit();
                self.partitions.shrink_to_fit();
                SWEEP_INTERVAL.max(self.partitions.len())
            }
            Some(remaining) => remaining,
        };
    }

    /// Attempt to spend one permit on `partition` at `at`, returning `Ok(value)`
    /// when admitted or `Err` carrying `value` and its refusal outcome.
    pub fn admit<T>(
        &mut self,
        partition: Part,
        at: Instant,
        value: T,
    ) -> Result<T, RateLimiterOutcome<T>> {
        let now = self.show(at);
        self.sweep_when_due(now);
        let replenished_at = self.partitions.get(&partition).copied();
        if replenished_at.is_none() {
            let limit = self.policy.max_partitions.get();
            if self.partitions.len() >= limit {
                self.drop_replenished(now);
            }
            if self.partitions.len() >= limit {
                return Err(RateLimiterOutcome::PartitionsExhausted { value });
            }
        }
        match self.cells.check_key(&partition) {
            Ok(()) => {
                // At most `now` plus the full burst period, so the sum is
                // representable. A refusal spends nothing and moves nothing.
                let spent_from = replenished_at.map_or(now, |at| at.max(now));
                let replenished_at =
                    spent_from + Nanos::from(self.policy.quota.replenish_interval());
                self.partitions.insert(partition, replenished_at);
                self.earliest_replenishment = Some(
                    self.earliest_replenishment
                        .map_or(replenished_at, |earliest| earliest.min(replenished_at)),
                );
                Ok(value)
            }
            Err(refused) => Err(RateLimiterOutcome::Throttled {
                value,
                retry_after: refused.wait_time_from(now),
            }),
        }
    }
}

/// Deterministic partitioned admission by the generic cell rate algorithm.
///
/// Every partition admits the policy's burst at once and then one value per
/// replenish interval. A refused value returns to its sender, either with the
/// exact delay until its partition admits again or because the limiter already
/// tracks its maximum number of partitions. Partitions never affect each
/// other's rate.
///
/// Time arrives only as [`RateLimiterMessage::Acquire::at`]. A stamp older than
/// the latest one counts as no time passed, which can only make the limiter
/// stricter. Tracking a bounded number of partitions, dropping the ones whose
/// burst is fully replenished, and refusing further partitions are Bombay
/// policy. Initialization is empty, no actors are created, and the behavior
/// never stops by itself.
pub struct RateLimiter<
    A: Address,
    Part: Clone + Eq + Hash,
    T,
    TargetRoute: DeliveryRoute<Protocol: Protocol<Addr = A, Msg = T>>,
    ReplyRoute: DeliveryRoute<Protocol: Protocol<Addr = A, Msg = RateLimiterOutcome<T>>>,
> {
    tracker: RateTracker<Part>,
    marker: core::marker::PhantomData<fn() -> (A, TargetRoute, ReplyRoute)>,
}

type RateActions<A, TargetSends, OutcomeSends> =
    Actions<A, Never, DeliveryOutcomes<TargetSends, OutcomeSends>, NoBirths>;

impl<A, Part, T, TargetRoute, ReplyRoute> RateLimiter<A, Part, T, TargetRoute, ReplyRoute>
where
    A: Address,
    Part: Clone + Eq + Hash,
    TargetRoute: DeliveryRoute<Protocol: Protocol<Addr = A, Msg = T>>,
    ReplyRoute: DeliveryRoute<Protocol: Protocol<Addr = A, Msg = RateLimiterOutcome<T>>>,
{
    /// Construct a limiter that tracks no partition yet.
    #[must_use]
    pub fn new(policy: RatePolicy) -> Self {
        Self {
            tracker: RateTracker::new(policy),
            marker: core::marker::PhantomData,
        }
    }

    /// Borrow the configured [`RatePolicy`].
    #[must_use]
    pub const fn policy(&self) -> &RatePolicy {
        self.tracker.policy()
    }

    /// Partitions currently tracked, at most the policy's maximum.
    #[must_use]
    pub fn partitions(&self) -> usize {
        self.tracker.partitions()
    }
}

impl<A, Part, T, TargetRoute, ReplyRoute> BehaviorBase
    for RateLimiter<A, Part, T, TargetRoute, ReplyRoute>
where
    A: Address,
    Part: Clone + Eq + Hash,
    TargetRoute: DeliveryRoute<Protocol: Protocol<Addr = A, Msg = T>>,
    ReplyRoute: DeliveryRoute<Protocol: Protocol<Addr = A, Msg = RateLimiterOutcome<T>>>,
{
    type Base = Self;
    fn base(&self) -> &Self {
        self
    }
}

impl<A, Part, T, TargetRoute, ReplyRoute> behavior::Protocol
    for RateLimiter<A, Part, T, TargetRoute, ReplyRoute>
where
    A: Address,
    Part: Clone + Eq + Hash,
    TargetRoute: DeliveryRoute<Protocol: Protocol<Addr = A, Msg = T>>,
    ReplyRoute: DeliveryRoute<Protocol: Protocol<Addr = A, Msg = RateLimiterOutcome<T>>>,
{
    type Addr = A;
    type Msg = RateLimiterMessage<Part, T, TargetRoute, ReplyRoute>;
}

impl<A, Part, T, TargetRoute, ReplyRoute> Behavior
    for RateLimiter<A, Part, T, TargetRoute, ReplyRoute>
where
    A: Address,
    Part: Clone + Eq + Hash,
    TargetRoute: DeliveryRoute<Protocol: Protocol<Addr = A, Msg = T>>,
    ReplyRoute: DeliveryRoute<Protocol: Protocol<Addr = A, Msg = RateLimiterOutcome<T>>>,
    TargetRoute::Sends:
        behavior::SendsFor<User<A, RateLimiterMessage<Part, T, TargetRoute, ReplyRoute>>>,
    ReplyRoute::Sends:
        behavior::SendsFor<User<A, RateLimiterMessage<Part, T, TargetRoute, ReplyRoute>>>,
{
    type Protocol = Self;
    type Event = User<A, behavior::BehaviorMessage<Self>>;
    type Sends = DeliveryOutcomes<TargetRoute::Sends, ReplyRoute::Sends>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: behavior::ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let RateLimiterMessage::Acquire {
            partition,
            at,
            value,
            to,
            reply_to,
        } = event.message;
        let (deliveries, outcome) = match self.tracker.admit(partition, at, value) {
            Ok(value) => (to.deliver(value), RateLimiterOutcome::Admitted),
            Err(refused) => (TargetRoute::Sends::empty(), refused),
        };
        let actions: RateActions<A, TargetRoute::Sends, ReplyRoute::Sends> =
            Actions::send(DeliveryOutcomes {
                deliveries,
                outcomes: reply_to.deliver(outcome),
            });
        Ok(actions)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Activate as _, Active};
    use behavior::{MailAddr, MessageProtocol, Recipient};
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    type Target = MessageProtocol<MailAddr, u32>;
    type Reply = MessageProtocol<MailAddr, RateLimiterOutcome<u32>>;
    type Subject = RateLimiter<MailAddr, u8, u32, Recipient<Target>, Recipient<Reply>>;

    const PERIOD: Duration = Duration::from_millis(10);

    fn policy(burst: u32, partitions: usize) -> RatePolicy {
        RatePolicy::new(NonZeroU32::new(burst).expect("positive burst"), PERIOD)
            .expect("test policy is valid")
            .with_max_partitions(NonZeroUsize::new(partitions).expect("positive partitions"))
    }

    fn limiter(policy: RatePolicy) -> Active<Subject> {
        Subject::new(policy)
            .initialize()
            .unwrap_or_else(|never| match never {})
            .behavior
    }

    /// Submit one value and assert that delivery and outcome agree.
    fn acquire(
        limiter: &mut Active<Subject>,
        partition: u8,
        at: Instant,
        value: u32,
    ) -> RateLimiterOutcome<u32> {
        let actions = limiter
            .receive(
                MailAddr(0),
                RateLimiterMessage::Acquire {
                    partition,
                    at,
                    value,
                    to: Recipient::global(MailAddr(1)),
                    reply_to: Recipient::global(MailAddr(2)),
                },
            )
            .unwrap_or_else(|never| match never {});
        assert!(actions.creates.is_empty());
        assert_eq!(actions.become_, behavior::Step::Continue);
        let delivered: Vec<_> = actions
            .sends
            .deliveries
            .into_iter()
            .map(|delivery| (delivery.to.address(), delivery.message))
            .collect();
        let [outcome]: [_; 1] = actions
            .sends
            .outcomes
            .try_into()
            .unwrap_or_else(|_| panic!("one acquire has one outcome"));
        assert_eq!(outcome.to.address(), MailAddr(2));
        let expected = match outcome.message {
            RateLimiterOutcome::Admitted => vec![(MailAddr(1), value)],
            RateLimiterOutcome::Throttled { .. }
            | RateLimiterOutcome::PartitionsExhausted { .. } => Vec::new(),
        };
        assert_eq!(delivered, expected);
        outcome.message
    }

    #[test]
    fn standard_policy_equals_its_declared_numbers() {
        let declared = RatePolicy::new(
            NonZeroU32::new(100).expect("positive burst"),
            Duration::from_millis(10),
        )
        .map(|policy| {
            policy.with_max_partitions(NonZeroUsize::new(65_536).expect("positive partitions"))
        });
        assert_eq!(declared, Ok(RatePolicy::standard()));
        assert_eq!(RatePolicy::default(), RatePolicy::standard());
    }

    #[test]
    fn zero_replenish_interval_is_rejected() {
        assert_eq!(
            RatePolicy::new(NonZeroU32::MIN, Duration::ZERO),
            Err(RateLimiterConfigError::ZeroReplenishInterval)
        );
    }

    #[test]
    fn burst_period_overflow_is_rejected() {
        assert_eq!(
            RatePolicy::new(NonZeroU32::MAX, Duration::MAX),
            Err(RateLimiterConfigError::BurstPeriodOverflow {
                burst: NonZeroU32::MAX
            })
        );
        let half = LONGEST_SPAN / 2;
        let two = NonZeroU32::new(2).expect("positive burst");
        let three = NonZeroU32::new(3).expect("positive burst");
        assert!(RatePolicy::new(two, half).is_ok());
        assert_eq!(
            RatePolicy::new(three, half),
            Err(RateLimiterConfigError::BurstPeriodOverflow { burst: three })
        );
        assert_eq!(
            RatePolicy::new(NonZeroU32::MIN, LONGEST_SPAN + Duration::from_nanos(1)),
            Err(RateLimiterConfigError::BurstPeriodOverflow {
                burst: NonZeroU32::MIN
            })
        );
    }

    #[test]
    fn rate_policy_getters_and_route_free_rate_tracker_preserve_exact_admission() {
        let burst = NonZeroU32::new(2).expect("2 > 0");
        let max_parts = NonZeroUsize::new(1).expect("1 > 0");
        let configured = RatePolicy::new(burst, PERIOD)
            .expect("valid rate policy")
            .with_max_partitions(max_parts);
        assert_eq!(configured.max_partitions(), max_parts);
        assert_eq!(configured.burst(), burst);
        assert_eq!(configured.replenish_interval(), PERIOD);

        let origin = Instant::now();
        let mut tracker = RateTracker::<&'static str>::new(configured);
        assert_eq!(tracker.policy(), &configured);
        assert_eq!(tracker.partitions(), 0);

        let first = tracker.admit("alpha", origin, 10_u32);
        assert_eq!(first, Ok(10));
        assert_eq!(tracker.partitions(), 1);

        let second = tracker.admit("alpha", origin, 20_u32);
        assert_eq!(second, Ok(20));

        let throttled = tracker.admit("alpha", origin, 30_u32);
        assert_eq!(
            throttled,
            Err(RateLimiterOutcome::Throttled {
                value: 30,
                retry_after: PERIOD,
            })
        );

        let exhausted = tracker.admit("beta", origin, 40_u32);
        assert_eq!(
            exhausted,
            Err(RateLimiterOutcome::PartitionsExhausted { value: 40 })
        );

        // Once both permits of "alpha" replenish, "beta" evicts idle "alpha".
        let evicted_admit = tracker.admit("beta", origin + PERIOD * 2, 50_u32);
        assert_eq!(evicted_admit, Ok(50));
        assert_eq!(tracker.partitions(), 1);
    }

    #[test]
    fn longest_representable_policy_admits_and_throttles_without_overflow() {
        let origin = Instant::now();
        let mut subject = limiter(
            RatePolicy::new(NonZeroU32::MIN, LONGEST_SPAN)
                .expect("the longest span is representable")
                .with_max_partitions(NonZeroUsize::MIN),
        );
        let observed = acquire(&mut subject, 0, origin, 1);
        assert_eq!(observed, RateLimiterOutcome::Admitted);
        let observed = acquire(&mut subject, 0, origin + Duration::from_secs(1), 2);
        assert_eq!(
            observed,
            RateLimiterOutcome::Throttled {
                value: 2,
                retry_after: LONGEST_SPAN - Duration::from_secs(1),
            }
        );
        let observed = acquire(&mut subject, 1, origin + Duration::from_secs(1), 3);
        assert_eq!(
            observed,
            RateLimiterOutcome::PartitionsExhausted { value: 3 }
        );
    }

    #[test]
    fn burst_then_exact_retry_after() {
        let origin = Instant::now();
        let mut subject = limiter(policy(3, 4));
        for value in 0..3 {
            let observed = acquire(&mut subject, 0, origin, value);
            assert_eq!(observed, RateLimiterOutcome::Admitted);
        }
        let observed = acquire(&mut subject, 0, origin, 3);
        assert_eq!(
            observed,
            RateLimiterOutcome::Throttled {
                value: 3,
                retry_after: PERIOD
            }
        );
        let observed = acquire(
            &mut subject,
            0,
            origin + PERIOD - Duration::from_nanos(1),
            4,
        );
        assert_eq!(
            observed,
            RateLimiterOutcome::Throttled {
                value: 4,
                retry_after: Duration::from_nanos(1)
            }
        );
        let observed = acquire(&mut subject, 0, origin + PERIOD, 5);
        assert_eq!(observed, RateLimiterOutcome::Admitted);
    }

    #[test]
    fn partitions_are_independent() {
        let origin = Instant::now();
        let mut subject = limiter(policy(1, 4));
        let observed = acquire(&mut subject, 0, origin, 1);
        assert_eq!(observed, RateLimiterOutcome::Admitted);
        let observed = acquire(&mut subject, 0, origin, 2);
        assert_eq!(
            observed,
            RateLimiterOutcome::Throttled {
                value: 2,
                retry_after: PERIOD
            }
        );
        let observed = acquire(&mut subject, 1, origin, 3);
        assert_eq!(observed, RateLimiterOutcome::Admitted);
    }

    #[test]
    fn stale_stamp_never_admits_early() {
        let origin = Instant::now();
        let mut subject = limiter(policy(1, 4));
        let later = origin + PERIOD;
        let observed = acquire(&mut subject, 0, origin, 1);
        assert_eq!(observed, RateLimiterOutcome::Admitted);
        let observed = acquire(&mut subject, 0, later, 2);
        assert_eq!(observed, RateLimiterOutcome::Admitted);
        let observed = acquire(&mut subject, 0, origin, 3);
        assert_eq!(
            observed,
            RateLimiterOutcome::Throttled {
                value: 3,
                retry_after: PERIOD
            }
        );
        let before_origin = origin
            .checked_sub(Duration::from_nanos(1))
            .expect("the process started after the clock's zero");
        let observed = acquire(&mut subject, 0, before_origin, 4);
        assert_eq!(
            observed,
            RateLimiterOutcome::Throttled {
                value: 4,
                retry_after: PERIOD
            }
        );
    }

    #[test]
    fn new_partition_at_capacity_is_refused_with_its_value() {
        let origin = Instant::now();
        let mut subject = limiter(policy(2, 2));
        let observed = acquire(&mut subject, 0, origin, 1);
        assert_eq!(observed, RateLimiterOutcome::Admitted);
        let observed = acquire(&mut subject, 1, origin, 2);
        assert_eq!(observed, RateLimiterOutcome::Admitted);
        let observed = acquire(&mut subject, 2, origin, 3);
        assert_eq!(
            observed,
            RateLimiterOutcome::PartitionsExhausted { value: 3 }
        );
        assert_eq!(subject.definition().partitions(), 2);
    }

    #[test]
    fn tracked_partition_at_capacity_is_still_served() {
        let origin = Instant::now();
        let mut subject = limiter(policy(2, 2));
        let observed = acquire(&mut subject, 0, origin, 1);
        assert_eq!(observed, RateLimiterOutcome::Admitted);
        let observed = acquire(&mut subject, 1, origin, 2);
        assert_eq!(observed, RateLimiterOutcome::Admitted);
        let observed = acquire(&mut subject, 0, origin, 3);
        assert_eq!(observed, RateLimiterOutcome::Admitted);
        let observed = acquire(&mut subject, 0, origin, 4);
        assert_eq!(
            observed,
            RateLimiterOutcome::Throttled {
                value: 4,
                retry_after: PERIOD
            }
        );
    }

    #[test]
    fn idle_partition_makes_room_at_the_boundary() {
        let origin = Instant::now();
        let full_after = PERIOD * 2;
        for (elapsed, expected) in [
            (
                full_after - Duration::from_nanos(1),
                RateLimiterOutcome::PartitionsExhausted { value: 9 },
            ),
            (full_after, RateLimiterOutcome::Admitted),
        ] {
            let mut subject = limiter(policy(2, 1));
            for value in 0..2 {
                let observed = acquire(&mut subject, 0, origin, value);
                assert_eq!(observed, RateLimiterOutcome::Admitted);
            }
            let observed = acquire(&mut subject, 1, origin + elapsed, 9);
            assert_eq!(observed, expected);
            assert_eq!(subject.definition().partitions(), 1);
            assert_eq!(subject.definition().tracker.cells.len(), 1);
        }
    }

    #[test]
    fn idle_partitions_are_collected() {
        let origin = Instant::now();
        let mut subject = limiter(policy(1, 256));
        for partition in 0..=u8::MAX {
            let observed = acquire(&mut subject, partition, origin, 0);
            assert_eq!(observed, RateLimiterOutcome::Admitted);
        }
        assert_eq!(subject.definition().partitions(), 256);
        for turn in 256..SWEEP_INTERVAL {
            assert_eq!(subject.definition().partitions(), 256, "turn {turn}");
            let observed = acquire(
                &mut subject,
                0,
                origin + PERIOD * u32::try_from(turn).expect("small turn"),
                0,
            );
            assert_eq!(observed, RateLimiterOutcome::Admitted);
        }
        assert_eq!(subject.definition().partitions(), 1);
        assert_eq!(subject.definition().tracker.cells.len(), 1);
    }

    /// Independent arithmetic model: one theoretical arrival time per
    /// partition, in nanoseconds since the first stamp.
    struct Arithmetic {
        burst: u128,
        period: u128,
        now: u128,
        arrivals: BTreeMap<u8, u128>,
    }

    impl Arithmetic {
        fn acquire(&mut self, partition: u8, at: u128) -> Option<u128> {
            self.now = self.now.max(at);
            let arrival = self
                .arrivals
                .get(&partition)
                .copied()
                .unwrap_or(0)
                .max(self.now);
            let tolerance = (self.burst - 1) * self.period;
            if arrival - self.now > tolerance {
                return Some(arrival - tolerance - self.now);
            }
            self.arrivals.insert(partition, arrival + self.period);
            None
        }
    }

    fn step() -> impl Strategy<Value = (u8, u64)> {
        let period = u64::try_from(PERIOD.as_nanos()).expect("the period is short");
        (
            0_u8..6,
            prop_oneof![
                Just(0),
                Just(1),
                Just(period - 1),
                Just(period),
                0..period * 5
            ],
        )
    }

    proptest! {
        #[test]
        fn prop_matches_gcra_reference(
            burst in 1_u32..6,
            steps in prop::collection::vec(step(), 1..200),
        ) {
            let origin = Instant::now();
            let mut subject = limiter(policy(burst, 6));
            let mut model = Arithmetic {
                burst: burst.into(),
                period: PERIOD.as_nanos(),
                now: 0,
                arrivals: BTreeMap::new(),
            };
            let mut elapsed = 0;
            for (value, (partition, advance)) in steps.into_iter().enumerate() {
                elapsed += advance;
                let value = u32::try_from(value).expect("short trace");
                let expected = match model.acquire(partition, elapsed.into()) {
                    None => RateLimiterOutcome::Admitted,
                    Some(wait) => RateLimiterOutcome::Throttled {
                        value,
                        retry_after: Duration::from_nanos(u64::try_from(wait).expect("short wait")),
                    },
                };
                let at = origin + Duration::from_nanos(elapsed);
                let observed = acquire(&mut subject, partition, at, value);
                prop_assert_eq!(observed, expected);
            }
        }

        #[test]
        fn dropping_an_idle_partition_changes_no_answer(
            burst in 1_u32..4,
            steps in prop::collection::vec(step(), 1..200),
        ) {
            let origin = Instant::now();
            let mut capped = limiter(policy(burst, 2));
            let mut uncapped = limiter(policy(burst, 6));
            let full_after = PERIOD * burst;
            let mut last_use = BTreeMap::new();
            let mut elapsed = Duration::ZERO;
            for (partition, advance) in steps {
                elapsed += Duration::from_nanos(advance);
                let others = last_use
                    .iter()
                    .filter(|(other, last)| **other != partition && elapsed - **last < full_after)
                    .count();
                if others >= 2 {
                    continue;
                }
                last_use.insert(partition, elapsed);
                let at = origin + elapsed;
                let answer = acquire(&mut capped, partition, at, 7);
                let expected = acquire(&mut uncapped, partition, at, 7);
                prop_assert_eq!(answer, expected);
            }
        }

        #[test]
        fn governor_len_never_exceeds_the_cap(
            burst in 1_u32..4,
            cap in 1_usize..4,
            steps in prop::collection::vec(step(), 1..200),
        ) {
            let mut subject = limiter(policy(burst, cap));
            let mut at = Instant::now();
            for (partition, advance) in steps {
                at += Duration::from_nanos(advance);
                let _outcome = acquire(&mut subject, partition, at, 0);
                let limiter = subject.definition();
                prop_assert!(limiter.tracker.cells.len() <= limiter.partitions());
                prop_assert!(limiter.partitions() <= cap);
            }
        }
    }
}
