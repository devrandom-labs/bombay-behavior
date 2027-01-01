//! Bounded-LRU keyed circuit breaking across runtime-discovered partitions.

use core::hash::Hash;
use core::num::{NonZeroU32, NonZeroUsize};
use core::time::Duration;
use std::collections::HashMap;

use behavior::{
    Actions, Address, Behavior, BehaviorActed, BehaviorBase, EventLayer, InterpreterRequests,
    Never, NoBirths, User,
};
use foldhash::fast::RandomState;
use hashlink::LruCache;

use super::{
    BreakerActions, BreakerAttempt, BreakerConfigError, BreakerError, BreakerOutcome, BreakerPhase,
    BreakerPolicy, BreakerRejection, BreakerReport, BreakerSends, BreakerSequence, BreakerTimers,
    CircuitState, IdleEvictionTier, OpenResetMatch, ScheduledTimer,
};
use crate::{DeliveryRoute, ScheduleAfter, TimedEvent, TimerElapsed, TimerGeneration, TimerId};

/// Closed user-command protocol for [`PartitionedCircuitBreaker`].
pub enum PartitionedBreakerMessage<Part, Route> {
    /// Request one operation admission on `partition`.
    Admit {
        /// Failure domain whose circuit applies.
        partition: Part,
        /// Typed recipient for both admission and terminal outcomes.
        reply_to: Route,
    },
    /// Report successful completion of an admitted operation.
    ///
    /// The unique [`BreakerAttempt`] identifies its owning partition directly,
    /// so callers holding an attempt token never need to clone or carry `Part`.
    Succeeded { attempt: BreakerAttempt },
    /// Report failed completion of an admitted operation.
    Failed { attempt: BreakerAttempt },
}

type PartitionedBreakerEvent<Part, A, Route> =
    TimedEvent<User<A, PartitionedBreakerMessage<Part, Route>>>;

/// Bounded-LRU keyed circuit-breaker behavior.
///
/// Each partition owns an independent closed/open/probing circuit state with up
/// to [`Self::max_in_flight_per_partition`] concurrent closed operations and at
/// most one half-open recovery probe, plus sole ownership of any [`TimerId`]
/// slots currently leased by its active attempts, draining pre-open attempts,
/// or open reset timer. All partitions share one breaker-wide monotonic attempt
/// sequence, one monotonic open-circuit reset-generation sequence, and one
/// deterministic min-slot [`TimerId`] pool starting at the `timer_id` supplied
/// to [`Self::new`], with exact correlation maps from active [`BreakerAttempt`]s
/// and active reset [`TimerGeneration`]s back to their owning `Part`.
/// Completions and timers therefore route without carrying `Part`, without
/// overwriting live timers in Bombay Timers' named-timer replacement namespace,
/// and without generation collisions across partitions or across evicted and
/// recreated partitions.
///
/// An existing partition is promoted to most-recently-used only when
/// [`PartitionedBreakerMessage::Admit`] actually admits an operation
/// ([`BreakerOutcome::Admitted`] or [`BreakerOutcome::ProbeAdmitted`]); rejected
/// admissions (`Busy`, `Open`, `TimerIdsExhausted`, `Exhausted`), completions,
/// and timers leave LRU eviction order undisturbed. When an untracked partition
/// requests admission, the breaker first checks for permanent `2^63` attempt
/// exhaustion ([`BreakerRejection::Exhausted`]) or transient [`TimerId`]-ceiling
/// shortage ([`BreakerRejection::TimerIdsExhausted`]) before evicting or
/// inserting, and then—when [`Self::partitions`] equals
/// [`Self::max_partitions`]—applies three-tier idle LRU eviction across states
/// that hold neither an active caller nor an armed timer:
/// 1. **Tier 1:** Evict the least-recently-admitted partition in `Closed(Idle {
///    consecutive_failures: 0 })` with zero draining pre-open attempts.
/// 2. **Tier 2:** Only when no Tier-1 partition exists, evict the
///    least-recently-admitted partition in `Closed(Idle { consecutive_failures >
///    0 })` with zero draining pre-open attempts.
/// 3. **Tier 3:** Only when neither Tier-1 nor Tier-2 exists, evict the
///    least-recently-admitted partition in `Probing { phase:
///    ProbePhase::Available, .. }` with zero draining pre-open attempts (its
///    open-circuit cooldown already elapsed in full and no probe is running).
///
/// Every protected state (`Open`, `Closed(Awaiting)`, `Probing(Awaiting)`,
/// `!draining.is_empty()`, and permanent `2^63` `Exhausted`) either owns a live
/// caller/timer guaranteeing bounded-time progress or marks permanent sequence
/// exhaustion, and is never evicted; when every slot holds a protected state,
/// the table is left unchanged and the request receives
/// [`BreakerRejection::PartitionsExhausted`].
///
/// Empty initialization, bounded multi-flight admission, draining settlement,
/// failure counting, reset ordering, and three-tier idle partition eviction are
/// deliberate Bombay policy; timer scheduling and expiration delivery belong to
/// the runtime interpreter. No transition panics.
pub struct PartitionedCircuitBreaker<Part, A, Route>
where
    A: Address,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = BreakerOutcome>>,
{
    policy: BreakerPolicy,
    max_partitions: NonZeroUsize,
    timers: BreakerTimers,
    sequence: BreakerSequence,
    partitions: LruCache<Part, CircuitState<Route>, RandomState>,
    active_attempts: HashMap<BreakerAttempt, Part, RandomState>,
    active_resets: HashMap<TimerGeneration, Part, RandomState>,
    marker: core::marker::PhantomData<fn() -> A>,
}

impl<Part, A, Route> PartitionedCircuitBreaker<Part, A, Route>
where
    A: Address,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = BreakerOutcome>>,
{
    /// Construct an empty partitioned breaker directly from a validated [`BreakerPolicy`].
    #[must_use]
    pub fn from_policy(
        policy: BreakerPolicy,
        max_partitions: NonZeroUsize,
        timer_id: TimerId,
    ) -> Self {
        Self {
            policy,
            max_partitions,
            timers: BreakerTimers::new(timer_id),
            sequence: BreakerSequence::new(),
            partitions: LruCache::with_hasher(usize::MAX, RandomState::default()),
            active_attempts: HashMap::default(),
            active_resets: HashMap::default(),
            marker: core::marker::PhantomData,
        }
    }

    /// Construct an empty partitioned breaker bounded to `max_partitions`
    /// tracked circuits, each single-flight while closed and leased for 30
    /// seconds by default.
    ///
    /// `timer_id` is the base [`TimerId`] of the breaker's deterministic
    /// min-slot timer pool: with default single-flight partitions
    /// (`max_in_flight_per_partition == 1`), at most `max_partitions` slots
    /// `[timer_id .. timer_id + max_partitions)` are ever claimed simultaneously;
    /// with `max_in_flight_per_partition > 1`, the breaker claims the lowest
    /// unoccupied [`TimerId`] `>= timer_id` across active attempt leases, open
    /// resets, and `attempt_lease`-bounded draining pre-open flights.
    ///
    /// # Errors
    ///
    /// Returns [`BreakerConfigError::ZeroResetDelay`] when `reset_after` is
    /// zero.
    pub fn new(
        threshold: NonZeroU32,
        reset_after: Duration,
        max_partitions: NonZeroUsize,
        timer_id: TimerId,
    ) -> Result<Self, BreakerConfigError> {
        Ok(Self::from_policy(
            BreakerPolicy::new(threshold, reset_after)?,
            max_partitions,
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

    /// Allow up to `max_in_flight` concurrent operations per partition while
    /// [`BreakerPhase::Closed`].
    ///
    /// [`BreakerPhase::Probing`] always admits at most one canary recovery probe
    /// per partition.
    #[must_use]
    pub const fn with_max_in_flight_per_partition(mut self, max_in_flight: NonZeroUsize) -> Self {
        self.policy = self.policy.with_max_in_flight(max_in_flight);
        self
    }

    /// Configured [`BreakerPolicy`] shared by every partition.
    #[must_use]
    pub const fn policy(&self) -> BreakerPolicy {
        self.policy
    }

    /// Consecutive closed-epoch failures required to open one partition's circuit.
    #[must_use]
    pub const fn threshold(&self) -> NonZeroU32 {
        self.policy.threshold
    }

    /// Cooldown duration while a partition is [`BreakerPhase::Open`].
    #[must_use]
    pub const fn reset_after(&self) -> Duration {
        self.policy.reset_after
    }

    /// Maximum duration one admitted operation may remain unsettled before failing.
    #[must_use]
    pub const fn attempt_lease(&self) -> Duration {
        self.policy.attempt_lease
    }

    /// Maximum number of partitions retained simultaneously.
    #[must_use]
    pub const fn max_partitions(&self) -> NonZeroUsize {
        self.max_partitions
    }

    /// Maximum concurrent operations admitted per partition while
    /// [`BreakerPhase::Closed`].
    #[must_use]
    pub const fn max_in_flight_per_partition(&self) -> NonZeroUsize {
        self.policy.max_in_flight
    }

    /// Number of partitions currently tracked, never exceeding
    /// [`Self::max_partitions`].
    #[must_use]
    pub fn partitions(&self) -> usize {
        self.partitions.len()
    }
}

impl<Part, A, Route> PartitionedCircuitBreaker<Part, A, Route>
where
    Part: Eq + Hash,
    A: Address,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = BreakerOutcome>>,
{
    /// Borrow the active circuit epoch's phase of `partition` without
    /// disturbing LRU order.
    ///
    /// Any pre-open draining flights on `partition` settle independently via
    /// [`BreakerOutcome::DrainedSucceeded`] or
    /// [`BreakerOutcome::DrainedFailed`].
    #[must_use]
    pub fn phase(&self, partition: &Part) -> Option<&BreakerPhase<Route>> {
        self.partitions.peek(partition).map(CircuitState::phase)
    }
}

impl<Part, A, Route> PartitionedCircuitBreaker<Part, A, Route>
where
    Part: Clone + Eq + Hash,
    A: Address,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = BreakerOutcome>> + Clone,
{
    fn evict_idle_lru(&mut self) -> Option<Part> {
        let mut tier_two_fallback: Option<Part> = None;
        let mut tier_three_fallback: Option<Part> = None;
        for (key, circuit) in self.partitions.iter() {
            match circuit.eviction_tier() {
                Some(IdleEvictionTier::Healthy) => {
                    let victim = key.clone();
                    self.partitions.remove(&victim);
                    return Some(victim);
                }
                Some(IdleEvictionTier::SubThresholdFailure) => {
                    if tier_two_fallback.is_none() {
                        tier_two_fallback = Some(key.clone());
                    }
                }
                Some(IdleEvictionTier::IdleProbeAvailable) => {
                    if tier_three_fallback.is_none() {
                        tier_three_fallback = Some(key.clone());
                    }
                }
                None => {}
            }
        }
        let victim = tier_two_fallback.or(tier_three_fallback)?;
        self.partitions.remove(&victim);
        Some(victim)
    }

    fn admit(&mut self, partition: Part, reply_to: Route) -> BreakerActions<A, Route::Sends> {
        if let Some(circuit) = self.partitions.peek_mut(&partition) {
            let (outcome, scheduled) = circuit.admit(
                &self.policy,
                &mut self.sequence,
                &mut self.timers,
                &reply_to,
            );
            if let ScheduledTimer::AttemptLease { attempt, .. } = scheduled {
                // Promote existing partition in LRU order ONLY when admission succeeds.
                self.partitions.get_mut(&partition);
                self.active_attempts.insert(attempt, partition);
            }
            return self.policy.actions(reply_to, outcome, scheduled);
        }

        if let Some(rejection) = self.sequence.shortage(&self.timers) {
            return self.policy.actions(
                reply_to,
                BreakerOutcome::Rejected(rejection),
                ScheduledTimer::None,
            );
        }

        if self.partitions.len() == self.max_partitions.get() && self.evict_idle_lru().is_none() {
            return self.policy.actions(
                reply_to,
                BreakerOutcome::Rejected(BreakerRejection::PartitionsExhausted),
                ScheduledTimer::None,
            );
        }

        let mut circuit = CircuitState::new();
        let (outcome, scheduled) = circuit.admit(
            &self.policy,
            &mut self.sequence,
            &mut self.timers,
            &reply_to,
        );
        if let ScheduledTimer::AttemptLease { attempt, .. } = scheduled {
            self.active_attempts.insert(attempt, partition.clone());
        }
        self.partitions.insert(partition, circuit);
        self.policy.actions(reply_to, outcome, scheduled)
    }

    fn complete(
        &mut self,
        completion: BreakerReport,
    ) -> Result<BreakerActions<A, Route::Sends>, BreakerError> {
        let attempt = completion.attempt();
        if let Some(partition) = self.active_attempts.remove(&attempt)
            && let Some(circuit) = self.partitions.peek_mut(&partition)
            && let Some((reply_to, outcome, scheduled)) = circuit.settle_owned(
                &self.policy,
                &mut self.sequence,
                &mut self.timers,
                completion,
            )
        {
            if let ScheduledTimer::OpenReset { generation, .. } = scheduled {
                self.active_resets.insert(generation, partition);
            }
            return Ok(self.policy.actions(reply_to, outcome, scheduled));
        }

        if self.sequence.was_admitted(attempt) {
            return Ok(Actions::cont());
        }
        Err(BreakerError::UnexpectedCompletion(completion))
    }

    fn elapse(&mut self, elapsed: TimerElapsed) -> BreakerActions<A, Route::Sends> {
        if let Some(attempt) = BreakerSequence::attempt_of_lease(elapsed.generation) {
            let matches_lease = self.active_attempts.get(&attempt).is_some_and(|partition| {
                self.partitions
                    .peek(partition)
                    .and_then(|circuit| circuit.lease_timer_of(attempt))
                    == Some(elapsed.id)
            });
            if !matches_lease {
                return Actions::cont();
            }
            if let Some(partition) = self.active_attempts.remove(&attempt)
                && let Some(circuit) = self.partitions.peek_mut(&partition)
                && let Some((reply_to, outcome, scheduled)) = circuit.settle_owned(
                    &self.policy,
                    &mut self.sequence,
                    &mut self.timers,
                    BreakerReport::Failed { attempt },
                )
            {
                if let ScheduledTimer::OpenReset { generation, .. } = scheduled {
                    self.active_resets.insert(generation, partition);
                }
                return self.policy.actions(reply_to, outcome, scheduled);
            }
            return Actions::cont();
        }

        let Some(partition) = self.active_resets.get(&elapsed.generation).cloned() else {
            return Actions::cont();
        };
        if let Some(circuit) = self.partitions.peek_mut(&partition)
            && matches!(
                circuit.half_open(&mut self.timers, elapsed),
                OpenResetMatch::HalfOpened
            )
        {
            self.active_resets.remove(&elapsed.generation);
        }
        Actions::cont()
    }
}

impl<Part, A, Route> BehaviorBase for PartitionedCircuitBreaker<Part, A, Route>
where
    A: Address,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = BreakerOutcome>>,
{
    type Base = Self;
    fn base(&self) -> &Self {
        self
    }
}

impl<Part, A, Route> behavior::Protocol for PartitionedCircuitBreaker<Part, A, Route>
where
    A: Address,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = BreakerOutcome>>,
{
    type Addr = A;
    type Msg = PartitionedBreakerMessage<Part, Route>;
}

impl<Part, A, Route> Behavior for PartitionedCircuitBreaker<Part, A, Route>
where
    Part: Clone + Eq + Hash,
    A: Address,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = BreakerOutcome>> + Clone,
    Route::Sends: behavior::SendsFor<PartitionedBreakerEvent<Part, A, Route>>,
{
    type Protocol = Self;
    type Event = PartitionedBreakerEvent<Part, A, Route>;
    type Sends = BreakerSends<Route::Sends, InterpreterRequests<ScheduleAfter>>;
    type Ph = Never;
    type Error = BreakerError;
    type Birth = NoBirths;

    fn transition(&mut self, _: behavior::ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Inner(event) => match event.message {
                PartitionedBreakerMessage::Admit {
                    partition,
                    reply_to,
                } => Ok(self.admit(partition, reply_to)),
                PartitionedBreakerMessage::Succeeded { attempt } => {
                    self.complete(BreakerReport::Succeeded { attempt })
                }
                PartitionedBreakerMessage::Failed { attempt } => {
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
    use crate::routing::circuit_breaker::{ClosedPhase, FIRST_LEASE_GENERATION, ProbePhase};
    use behavior::{Delivery, MailAddr, MessageProtocol, Recipient, Step};
    use proptest::prelude::*;
    use std::collections::{BTreeMap, BTreeSet, VecDeque};

    type Reply = MessageProtocol<MailAddr, BreakerOutcome>;
    type Subject = PartitionedCircuitBreaker<u8, MailAddr, Recipient<Reply>>;

    /// Faithful replacement-by-`TimerId` wheel matching Bombay Timers' named-timer semantics.
    #[derive(Default)]
    struct ReplacementTimerWheel {
        now: Duration,
        armed: BTreeMap<u64, (Duration, TimerGeneration)>,
    }

    impl ReplacementTimerWheel {
        fn record(&mut self, actions: &BreakerActions<MailAddr, Vec<Delivery<Reply>>>) {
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

    fn reply_at(addr: u64) -> Recipient<Reply> {
        Recipient::global(MailAddr(addr))
    }

    fn partitioned(
        threshold: u32,
        max_partitions: usize,
        max_in_flight: usize,
    ) -> crate::Active<Subject> {
        Subject::new(
            NonZeroU32::new(threshold).unwrap(),
            Duration::from_secs(2),
            NonZeroUsize::new(max_partitions).unwrap(),
            TimerId(19),
        )
        .unwrap()
        .with_attempt_lease(Duration::from_millis(250))
        .unwrap()
        .with_max_in_flight_per_partition(NonZeroUsize::new(max_in_flight).unwrap())
        .initialize()
        .unwrap()
        .behavior
    }

    #[test]
    fn configuration_validation_and_inspectors_report_declared_bounds() {
        let zero_reset = Subject::new(
            NonZeroU32::MIN,
            Duration::ZERO,
            NonZeroUsize::MIN,
            TimerId(19),
        );
        assert_eq!(zero_reset.err(), Some(BreakerConfigError::ZeroResetDelay));

        let base = Subject::new(
            NonZeroU32::new(2).unwrap(),
            Duration::from_secs(3),
            NonZeroUsize::new(4).unwrap(),
            TimerId(19),
        )
        .unwrap();
        assert_eq!(base.max_partitions(), NonZeroUsize::new(4).unwrap());
        assert_eq!(base.max_in_flight_per_partition(), NonZeroUsize::MIN);
        assert_eq!(base.partitions(), 0);
        assert!(base.phase(&0).is_none());

        let zero_lease = base.with_attempt_lease(Duration::ZERO);
        assert_eq!(zero_lease.err(), Some(BreakerConfigError::ZeroAttemptLease));

        let configured = Subject::new(
            NonZeroU32::new(2).unwrap(),
            Duration::from_secs(3),
            NonZeroUsize::new(5).unwrap(),
            TimerId(19),
        )
        .unwrap()
        .with_attempt_lease(Duration::from_secs(7))
        .unwrap()
        .with_max_in_flight_per_partition(NonZeroUsize::new(3).unwrap());
        assert_eq!(configured.max_partitions(), NonZeroUsize::new(5).unwrap());
        assert_eq!(
            configured.max_in_flight_per_partition(),
            NonZeroUsize::new(3).unwrap()
        );
    }

    #[test]
    fn completions_and_timers_route_by_attempt_and_distinct_timer_ids_across_partitions() {
        let mut subject = partitioned(2, 4, 1);

        let p1_a0 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 1,
                    reply_to: reply_at(101),
                },
            )
            .unwrap();
        assert_eq!(
            p1_a0.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(0),
            }
        );
        let lease_p1_a0 = p1_a0.sends.attempt_leases.as_slice()[0];
        assert_eq!(lease_p1_a0.id, TimerId(19));
        assert_eq!(lease_p1_a0.after, Duration::from_millis(250));

        let p2_a1 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 2,
                    reply_to: reply_at(102),
                },
            )
            .unwrap();
        assert_eq!(
            p2_a1.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(1),
            }
        );
        let lease_p2_a1 = p2_a1.sends.attempt_leases.as_slice()[0];
        assert_eq!(lease_p2_a1.id, TimerId(20));
        assert_eq!(subject.definition().partitions(), 2);

        // Mismatched TimerId MUST NOT expire attempt 0 or disturb active_attempts!
        let mismatched_id = subject
            .on_path(TimerElapsed::new(lease_p2_a1.id, lease_p1_a0.generation))
            .unwrap();
        assert!(mismatched_id.sends.replies.is_empty());

        let expired_p1 = subject
            .on_path(TimerElapsed::new(lease_p1_a0.id, lease_p1_a0.generation))
            .unwrap();
        assert_eq!(expired_p1.sends.replies[0].to.address(), MailAddr(101));
        assert_eq!(
            expired_p1.sends.replies[0].message,
            BreakerOutcome::FailureRecorded {
                attempt: BreakerAttempt(0),
                consecutive_failures: 1,
            }
        );
        assert!(matches!(
            subject.definition().phase(&1),
            Some(BreakerPhase::Closed(ClosedPhase::Idle {
                consecutive_failures: 1,
            }))
        ));
        assert!(matches!(
            subject.definition().phase(&2),
            Some(BreakerPhase::Closed(ClosedPhase::Awaiting { .. }))
        ));

        let p1_a2 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 1,
                    reply_to: reply_at(103),
                },
            )
            .unwrap();
        let lease_p1_a2 = p1_a2.sends.attempt_leases.as_slice()[0];
        assert_eq!(lease_p1_a2.id, TimerId(19));
        let opened_p1 = subject
            .on_path(TimerElapsed::new(lease_p1_a2.id, lease_p1_a2.generation))
            .unwrap();
        assert_eq!(opened_p1.sends.replies[0].to.address(), MailAddr(103));
        assert_eq!(
            opened_p1.sends.replies[0].message,
            BreakerOutcome::Opened {
                attempt: BreakerAttempt(2),
                generation: TimerGeneration(0),
            }
        );
        let reset_p1 = opened_p1.sends.schedules.as_slice()[0];
        assert_eq!(reset_p1.id, TimerId(19));
        assert_eq!(reset_p1.after, Duration::from_secs(2));

        let p2_ok = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Succeeded {
                    attempt: BreakerAttempt(1),
                },
            )
            .unwrap();
        assert_eq!(p2_ok.sends.replies[0].to.address(), MailAddr(102));
        assert_eq!(
            p2_ok.sends.replies[0].message,
            BreakerOutcome::Succeeded {
                attempt: BreakerAttempt(1),
            }
        );

        // Wrong TimerId(20) on reset generation 0 MUST NOT half-open partition 1 or remove active_resets!
        let wrong_reset_id = subject
            .on_path(TimerElapsed::new(TimerId(20), reset_p1.generation))
            .unwrap();
        assert!(wrong_reset_id.sends.replies.is_empty());
        assert!(matches!(
            subject.definition().phase(&1),
            Some(BreakerPhase::Open {
                generation: TimerGeneration(0),
            })
        ));

        let half_open_p1 = subject
            .on_path(TimerElapsed::new(reset_p1.id, reset_p1.generation))
            .unwrap();
        assert!(half_open_p1.sends.replies.is_empty());
        assert!(matches!(
            subject.definition().phase(&1),
            Some(BreakerPhase::Probing {
                generation: TimerGeneration(0),
                phase: ProbePhase::Available,
            })
        ));
        assert!(subject.definition().active_resets.is_empty());
        let replayed_reset = subject
            .on_path(TimerElapsed::new(reset_p1.id, reset_p1.generation))
            .unwrap();
        assert!(replayed_reset.sends.replies.is_empty());
    }

    #[test]
    fn replacement_timer_wheel_preserves_open_partition_resets_and_concurrent_partition_leases() {
        let mut wheel = ReplacementTimerWheel::default();
        let mut subject = partitioned(1, 2, 1);

        let p1_admit = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 1,
                    reply_to: reply_at(10),
                },
            )
            .unwrap();
        wheel.record(&p1_admit);
        let p1_open = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Failed {
                    attempt: BreakerAttempt(0),
                },
            )
            .unwrap();
        wheel.record(&p1_open);

        let p2_admit = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 2,
                    reply_to: reply_at(20),
                },
            )
            .unwrap();
        wheel.record(&p2_admit);
        let p2_ok = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Succeeded {
                    attempt: BreakerAttempt(1),
                },
            )
            .unwrap();
        wheel.record(&p2_ok);

        while let Some(elapsed) = wheel.pop_earliest() {
            let acted = subject.on_path(elapsed).unwrap();
            wheel.record(&acted);
        }
        assert!(matches!(
            subject.definition().phase(&1),
            Some(BreakerPhase::Probing {
                generation: TimerGeneration(0),
                phase: ProbePhase::Available,
            })
        ));

        let mut wheel = ReplacementTimerWheel::default();
        let mut concurrent = partitioned(2, 2, 1);
        let c1 = concurrent
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 1,
                    reply_to: reply_at(10),
                },
            )
            .unwrap();
        wheel.record(&c1);
        let c2 = concurrent
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 2,
                    reply_to: reply_at(20),
                },
            )
            .unwrap();
        wheel.record(&c2);

        let mut expired = Vec::new();
        while let Some(elapsed) = wheel.pop_earliest() {
            let acted = concurrent.on_path(elapsed).unwrap();
            wheel.record(&acted);
            for item in acted.sends.replies {
                expired.push((item.to.address(), item.message));
            }
        }
        assert_eq!(
            expired,
            vec![
                (
                    MailAddr(10),
                    BreakerOutcome::FailureRecorded {
                        attempt: BreakerAttempt(0),
                        consecutive_failures: 1,
                    },
                ),
                (
                    MailAddr(20),
                    BreakerOutcome::FailureRecorded {
                        attempt: BreakerAttempt(1),
                        consecutive_failures: 1,
                    },
                ),
            ]
        );
    }

    #[test]
    fn three_tier_idle_lru_evicts_healthy_before_sub_threshold_oldest_and_never_promotes_on_rejection()
     {
        let mut subject = partitioned(3, 2, 1);

        let p1_a0 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 1,
                    reply_to: reply_at(1),
                },
            )
            .unwrap();
        assert_eq!(
            p1_a0.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(0),
            }
        );
        let p2_a1 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 2,
                    reply_to: reply_at(2),
                },
            )
            .unwrap();
        assert_eq!(
            p2_a1.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(1),
            }
        );

        let rejected_p1 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 1,
                    reply_to: reply_at(99),
                },
            )
            .unwrap();
        assert_eq!(
            rejected_p1.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::Busy)
        );

        let ok_p1 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Succeeded {
                    attempt: BreakerAttempt(0),
                },
            )
            .unwrap();
        assert_eq!(
            ok_p1.sends.replies[0].message,
            BreakerOutcome::Succeeded {
                attempt: BreakerAttempt(0),
            }
        );
        let ok_p2 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Succeeded {
                    attempt: BreakerAttempt(1),
                },
            )
            .unwrap();
        assert_eq!(
            ok_p2.sends.replies[0].message,
            BreakerOutcome::Succeeded {
                attempt: BreakerAttempt(1),
            }
        );
        let p3_a2 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 3,
                    reply_to: reply_at(3),
                },
            )
            .unwrap();
        assert_eq!(
            p3_a2.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(2),
            }
        );
        assert!(subject.definition().phase(&1).is_none());
        assert!(subject.definition().phase(&2).is_some());
        assert!(subject.definition().phase(&3).is_some());

        let ok_p3 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Succeeded {
                    attempt: BreakerAttempt(2),
                },
            )
            .unwrap();
        assert_eq!(
            ok_p3.sends.replies[0].message,
            BreakerOutcome::Succeeded {
                attempt: BreakerAttempt(2),
            }
        );
        let p2_a3 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 2,
                    reply_to: reply_at(2),
                },
            )
            .unwrap();
        assert_eq!(
            p2_a3.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(3),
            }
        );
        let p2_fail = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Failed {
                    attempt: BreakerAttempt(3),
                },
            )
            .unwrap();
        assert_eq!(
            p2_fail.sends.replies[0].message,
            BreakerOutcome::FailureRecorded {
                attempt: BreakerAttempt(3),
                consecutive_failures: 1,
            }
        );
        let p3_a4 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 3,
                    reply_to: reply_at(3),
                },
            )
            .unwrap();
        assert_eq!(
            p3_a4.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(4),
            }
        );
        let p3_ok2 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Succeeded {
                    attempt: BreakerAttempt(4),
                },
            )
            .unwrap();
        assert_eq!(
            p3_ok2.sends.replies[0].message,
            BreakerOutcome::Succeeded {
                attempt: BreakerAttempt(4),
            }
        );

        let p4_a5 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 4,
                    reply_to: reply_at(4),
                },
            )
            .unwrap();
        assert_eq!(
            p4_a5.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(5),
            }
        );
        assert!(subject.definition().phase(&2).is_some());
        assert!(subject.definition().phase(&3).is_none());
        assert!(subject.definition().phase(&4).is_some());

        let p4_fail = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Failed {
                    attempt: BreakerAttempt(5),
                },
            )
            .unwrap();
        assert_eq!(
            p4_fail.sends.replies[0].message,
            BreakerOutcome::FailureRecorded {
                attempt: BreakerAttempt(5),
                consecutive_failures: 1,
            }
        );

        let p5_a6 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 5,
                    reply_to: reply_at(5),
                },
            )
            .unwrap();
        assert_eq!(
            p5_a6.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(6),
            }
        );
        assert!(subject.definition().phase(&2).is_none());
        assert!(subject.definition().phase(&4).is_some());
        assert!(subject.definition().phase(&5).is_some());

        for expected in 2..=3 {
            let p4_next = subject
                .receive(
                    MailAddr(0),
                    PartitionedBreakerMessage::Admit {
                        partition: 4,
                        reply_to: reply_at(4),
                    },
                )
                .unwrap();
            let BreakerOutcome::Admitted { attempt } = p4_next.sends.replies[0].message else {
                panic!("expected P4 admission");
            };
            let failed = subject
                .receive(MailAddr(0), PartitionedBreakerMessage::Failed { attempt })
                .unwrap();
            if expected < 3 {
                assert_eq!(
                    failed.sends.replies[0].message,
                    BreakerOutcome::FailureRecorded {
                        attempt,
                        consecutive_failures: expected,
                    }
                );
            } else {
                assert!(matches!(
                    failed.sends.replies[0].message,
                    BreakerOutcome::Opened { .. }
                ));
            }
        }
        let exhausted = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 6,
                    reply_to: reply_at(6),
                },
            )
            .unwrap();
        assert_eq!(
            exhausted.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::PartitionsExhausted)
        );
        assert!(subject.definition().phase(&6).is_none());
    }

    #[test]
    fn partition_with_draining_pre_open_attempt_after_probe_recovery_is_never_evicted_until_drained()
     {
        let mut subject = partitioned(1, 1, 2);

        let admit_a0 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 1,
                    reply_to: reply_at(10),
                },
            )
            .unwrap();
        assert_eq!(
            admit_a0.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(0),
            }
        );
        let admit_a1 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 1,
                    reply_to: reply_at(11),
                },
            )
            .unwrap();
        assert_eq!(
            admit_a1.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(1),
            }
        );
        let fail_a0 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Failed {
                    attempt: BreakerAttempt(0),
                },
            )
            .unwrap();
        assert_eq!(
            fail_a0.sends.replies[0].message,
            BreakerOutcome::Opened {
                attempt: BreakerAttempt(0),
                generation: TimerGeneration(0),
            }
        );
        let reset_id = fail_a0.sends.schedules.as_slice()[0].id;
        assert_eq!(reset_id, TimerId(19));
        let reset_a0 = subject
            .on_path(TimerElapsed::new(reset_id, TimerGeneration(0)))
            .unwrap();
        assert!(reset_a0.sends.replies.is_empty());
        let probe_a2 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 1,
                    reply_to: reply_at(12),
                },
            )
            .unwrap();
        assert_eq!(
            probe_a2.sends.replies[0].message,
            BreakerOutcome::ProbeAdmitted {
                attempt: BreakerAttempt(2),
            }
        );
        let close_a2 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Succeeded {
                    attempt: BreakerAttempt(2),
                },
            )
            .unwrap();
        assert_eq!(
            close_a2.sends.replies[0].message,
            BreakerOutcome::Succeeded {
                attempt: BreakerAttempt(2),
            }
        );

        assert!(matches!(
            subject.definition().phase(&1),
            Some(BreakerPhase::Closed(ClosedPhase::Idle {
                consecutive_failures: 0,
            }))
        ));
        let premature_evict = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 2,
                    reply_to: reply_at(20),
                },
            )
            .unwrap();
        assert_eq!(
            premature_evict.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::PartitionsExhausted)
        );

        // Settle draining A1 -> reply_at(11) receives DrainedSucceeded(1), and NOW P2 can evict P1!
        let drained = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Succeeded {
                    attempt: BreakerAttempt(1),
                },
            )
            .unwrap();
        assert_eq!(drained.sends.replies[0].to.address(), MailAddr(11));
        assert_eq!(
            drained.sends.replies[0].message,
            BreakerOutcome::DrainedSucceeded {
                attempt: BreakerAttempt(1),
            }
        );

        let p2_admit = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 2,
                    reply_to: reply_at(20),
                },
            )
            .unwrap();
        assert_eq!(
            p2_admit.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(3),
            }
        );
        assert!(subject.definition().phase(&1).is_none());
        assert!(subject.definition().phase(&2).is_some());
    }

    #[test]
    fn three_tier_idle_lru_evicts_abandoned_probe_available_only_as_last_resort_and_protects_running_or_draining()
     {
        let mut subject = partitioned(2, 3, 2);

        for expected_attempt in [0_u64, 1] {
            let admitted = subject
                .receive(
                    MailAddr(0),
                    PartitionedBreakerMessage::Admit {
                        partition: 1,
                        reply_to: reply_at(1),
                    },
                )
                .unwrap();
            assert_eq!(
                admitted.sends.replies[0].message,
                BreakerOutcome::Admitted {
                    attempt: BreakerAttempt(expected_attempt),
                }
            );
            let failed = subject
                .receive(
                    MailAddr(0),
                    PartitionedBreakerMessage::Failed {
                        attempt: BreakerAttempt(expected_attempt),
                    },
                )
                .unwrap();
            if expected_attempt == 1 {
                let reset = failed.sends.schedules.as_slice()[0];
                let half_open = subject
                    .on_path(TimerElapsed::new(reset.id, reset.generation))
                    .unwrap();
                assert!(half_open.sends.replies.is_empty());
            }
        }
        assert!(matches!(
            subject.definition().phase(&1),
            Some(BreakerPhase::Probing {
                generation: TimerGeneration(0),
                phase: ProbePhase::Available,
            })
        ));

        let p2_admit = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 2,
                    reply_to: reply_at(2),
                },
            )
            .unwrap();
        assert_eq!(
            p2_admit.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(2),
            }
        );
        let p2_fail = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Failed {
                    attempt: BreakerAttempt(2),
                },
            )
            .unwrap();
        assert_eq!(
            p2_fail.sends.replies[0].message,
            BreakerOutcome::FailureRecorded {
                attempt: BreakerAttempt(2),
                consecutive_failures: 1,
            }
        );

        let p3_admit = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 3,
                    reply_to: reply_at(3),
                },
            )
            .unwrap();
        assert_eq!(
            p3_admit.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(3),
            }
        );
        let p3_ok = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Succeeded {
                    attempt: BreakerAttempt(3),
                },
            )
            .unwrap();
        assert_eq!(
            p3_ok.sends.replies[0].message,
            BreakerOutcome::Succeeded {
                attempt: BreakerAttempt(3),
            }
        );

        let p4_admit = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 4,
                    reply_to: reply_at(4),
                },
            )
            .unwrap();
        assert_eq!(
            p4_admit.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(4),
            }
        );
        assert!(subject.definition().phase(&1).is_some());
        assert!(subject.definition().phase(&2).is_some());
        assert!(subject.definition().phase(&3).is_none());

        let p4_fail1 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Failed {
                    attempt: BreakerAttempt(4),
                },
            )
            .unwrap();
        assert_eq!(
            p4_fail1.sends.replies[0].message,
            BreakerOutcome::FailureRecorded {
                attempt: BreakerAttempt(4),
                consecutive_failures: 1,
            }
        );
        let p4_admit2 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 4,
                    reply_to: reply_at(4),
                },
            )
            .unwrap();
        let BreakerOutcome::Admitted { attempt: p4_second } = p4_admit2.sends.replies[0].message
        else {
            panic!("expected partition 4 second admission");
        };
        let p4_open = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Failed { attempt: p4_second },
            )
            .unwrap();
        let p4_reset = p4_open.sends.schedules.as_slice()[0];
        let p4_half = subject
            .on_path(TimerElapsed::new(p4_reset.id, p4_reset.generation))
            .unwrap();
        assert!(p4_half.sends.replies.is_empty());

        let p5_admit = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 5,
                    reply_to: reply_at(5),
                },
            )
            .unwrap();
        assert!(matches!(
            p5_admit.sends.replies[0].message,
            BreakerOutcome::Admitted { .. }
        ));
        assert!(subject.definition().phase(&1).is_some());
        assert!(subject.definition().phase(&2).is_none());
        assert!(subject.definition().phase(&4).is_some());

        let p6_admit = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 6,
                    reply_to: reply_at(6),
                },
            )
            .unwrap();
        assert!(matches!(
            p6_admit.sends.replies[0].message,
            BreakerOutcome::Admitted { .. }
        ));
        assert!(subject.definition().phase(&1).is_none());
        assert!(subject.definition().phase(&4).is_some());
        assert!(subject.definition().phase(&5).is_some());
        assert!(subject.definition().phase(&6).is_some());

        let p4_probe = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 4,
                    reply_to: reply_at(4),
                },
            )
            .unwrap();
        assert!(matches!(
            p4_probe.sends.replies[0].message,
            BreakerOutcome::ProbeAdmitted { .. }
        ));
        let p7_refused = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 7,
                    reply_to: reply_at(7),
                },
            )
            .unwrap();
        assert_eq!(
            p7_refused.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::PartitionsExhausted)
        );

        let mut draining_probe = partitioned(1, 1, 2);
        let d0 = draining_probe
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 1,
                    reply_to: reply_at(10),
                },
            )
            .unwrap();
        assert!(matches!(
            d0.sends.replies[0].message,
            BreakerOutcome::Admitted { .. }
        ));
        let d1 = draining_probe
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 1,
                    reply_to: reply_at(11),
                },
            )
            .unwrap();
        assert!(matches!(
            d1.sends.replies[0].message,
            BreakerOutcome::Admitted { .. }
        ));
        let opened = draining_probe
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Failed {
                    attempt: BreakerAttempt(0),
                },
            )
            .unwrap();
        let reset = opened.sends.schedules.as_slice()[0];
        let half = draining_probe
            .on_path(TimerElapsed::new(reset.id, reset.generation))
            .unwrap();
        assert!(half.sends.replies.is_empty());
        let blocked = draining_probe
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 2,
                    reply_to: reply_at(20),
                },
            )
            .unwrap();
        assert_eq!(
            blocked.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::PartitionsExhausted)
        );
    }

    #[test]
    fn transient_timer_ceiling_vs_permanent_sequence_exhaustion_preserve_tracked_and_untracked_invariants()
     {
        // 1. Transient TimerId ceiling (only 1 timer slot: TimerId(u64::MAX), max_partitions = 2, threshold = 2):
        let mut subject = Subject::new(
            NonZeroU32::new(2).unwrap(),
            Duration::from_secs(2),
            NonZeroUsize::new(2).unwrap(),
            TimerId(u64::MAX),
        )
        .unwrap()
        .initialize()
        .unwrap()
        .behavior;

        let p1_a0 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 1,
                    reply_to: reply_at(1),
                },
            )
            .unwrap();
        assert_eq!(
            p1_a0.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(0),
            }
        );
        let p1_fail = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Failed {
                    attempt: BreakerAttempt(0),
                },
            )
            .unwrap();
        assert_eq!(
            p1_fail.sends.replies[0].message,
            BreakerOutcome::FailureRecorded {
                attempt: BreakerAttempt(0),
                consecutive_failures: 1,
            }
        );

        let p2_a1 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 2,
                    reply_to: reply_at(2),
                },
            )
            .unwrap();
        assert_eq!(
            p2_a1.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(1),
            }
        );

        // (a) Tracked `Closed(Idle { consecutive_failures: 1 })` partition 1 asks -> transient TimerIdsExhausted!
        let p1_shortage = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 1,
                    reply_to: reply_at(1),
                },
            )
            .unwrap();
        assert_eq!(
            p1_shortage.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::TimerIdsExhausted)
        );
        assert!(matches!(
            subject.definition().phase(&1),
            Some(BreakerPhase::Closed(ClosedPhase::Idle {
                consecutive_failures: 1,
            }))
        ));

        // (b) Untracked partition 3 asks at full capacity -> transient TimerIdsExhausted WITHOUT evicting partition 1!
        let p3_shortage = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 3,
                    reply_to: reply_at(3),
                },
            )
            .unwrap();
        assert_eq!(
            p3_shortage.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::TimerIdsExhausted)
        );
        assert!(subject.definition().phase(&1).is_some());
        assert!(subject.definition().phase(&3).is_none());

        let p2_done = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Succeeded {
                    attempt: BreakerAttempt(1),
                },
            )
            .unwrap();
        assert_eq!(
            p2_done.sends.replies[0].message,
            BreakerOutcome::Succeeded {
                attempt: BreakerAttempt(1),
            }
        );
        let p1_a2 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 1,
                    reply_to: reply_at(1),
                },
            )
            .unwrap();
        assert_eq!(
            p1_a2.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(2),
            }
        );
        let p1_open = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Failed {
                    attempt: BreakerAttempt(2),
                },
            )
            .unwrap();
        let p1_reset = p1_open.sends.schedules.as_slice()[0];
        let p1_half = subject
            .on_path(TimerElapsed::new(p1_reset.id, p1_reset.generation))
            .unwrap();
        assert!(p1_half.sends.replies.is_empty());

        let p2_hold = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 2,
                    reply_to: reply_at(2),
                },
            )
            .unwrap();
        assert_eq!(
            p2_hold.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(3),
            }
        );
        let p1_probe_shortage = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 1,
                    reply_to: reply_at(1),
                },
            )
            .unwrap();
        assert_eq!(
            p1_probe_shortage.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::TimerIdsExhausted)
        );
        assert!(matches!(
            subject.definition().phase(&1),
            Some(BreakerPhase::Probing {
                generation: TimerGeneration(0),
                phase: ProbePhase::Available,
            })
        ));
        let p2_release = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Succeeded {
                    attempt: BreakerAttempt(3),
                },
            )
            .unwrap();
        assert_eq!(
            p2_release.sends.replies[0].message,
            BreakerOutcome::Succeeded {
                attempt: BreakerAttempt(3),
            }
        );
        let p1_probe_ok = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 1,
                    reply_to: reply_at(1),
                },
            )
            .unwrap();
        assert_eq!(
            p1_probe_ok.sends.replies[0].message,
            BreakerOutcome::ProbeAdmitted {
                attempt: BreakerAttempt(4),
            }
        );

        // 2. Permanent 2^63 sequence exhaustion takes precedence over TimerIdsExhausted on untracked & tracked,
        //    and reset-generation exhaustion in `enter_open` still releases its vacated TimerId slot for neighbors!
        let mut raw_exhaust = Subject::new(
            NonZeroU32::MIN,
            Duration::from_secs(1),
            NonZeroUsize::new(2).unwrap(),
            TimerId(u64::MAX),
        )
        .unwrap();
        raw_exhaust.sequence.next_attempt = FIRST_LEASE_GENERATION - 2;
        raw_exhaust.sequence.next_reset_generation = FIRST_LEASE_GENERATION;
        let mut seq_subject = raw_exhaust.initialize().unwrap().behavior;

        // Partition 1 admits and fails -> next_reset_generation is exhausted, so Partition 1 transitions
        // to Exhausted AND releases TimerId(u64::MAX) back to the pool!
        let p1_last = seq_subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 1,
                    reply_to: reply_at(1),
                },
            )
            .unwrap();
        let BreakerOutcome::Admitted { attempt: a_reset } = p1_last.sends.replies[0].message else {
            panic!("expected admission before reset exhaustion");
        };
        let p1_reset_exhausted = seq_subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Failed { attempt: a_reset },
            )
            .unwrap();
        assert_eq!(
            p1_reset_exhausted.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::Exhausted)
        );
        assert!(matches!(
            seq_subject.definition().phase(&1),
            Some(BreakerPhase::Exhausted)
        ));

        // Because Partition 1 released TimerId(u64::MAX) on reset exhaustion, Partition 2 CAN claim it
        // for the final attempt `FIRST_LEASE_GENERATION - 1`!
        let p2_last_attempt = seq_subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 2,
                    reply_to: reply_at(2),
                },
            )
            .unwrap();
        assert_eq!(
            p2_last_attempt.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(FIRST_LEASE_GENERATION - 1),
            }
        );

        // Now BOTH `next_attempt == FIRST_LEASE_GENERATION` AND `TimerId(u64::MAX)` is held by Partition 2:
        // Untracked Partition 3 MUST receive permanent `Exhausted` (precedence over `TimerIdsExhausted`)!
        let untracked_precedence = seq_subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 3,
                    reply_to: reply_at(3),
                },
            )
            .unwrap();
        assert_eq!(
            untracked_precedence.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::Exhausted)
        );
        assert!(seq_subject.definition().phase(&3).is_none());

        // Settle Partition 2 so TimerId(u64::MAX) is free while `next_attempt == FIRST_LEASE_GENERATION`:
        // Untracked Partition 3 STILL gets `Exhausted` without evicting Partition 2, and tracked Partition 2 transitions to `Exhausted`!
        let p2_settled = seq_subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Succeeded {
                    attempt: BreakerAttempt(FIRST_LEASE_GENERATION - 1),
                },
            )
            .unwrap();
        assert_eq!(
            p2_settled.sends.replies[0].message,
            BreakerOutcome::Succeeded {
                attempt: BreakerAttempt(FIRST_LEASE_GENERATION - 1),
            }
        );
        let untracked_still_exhausted = seq_subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 3,
                    reply_to: reply_at(3),
                },
            )
            .unwrap();
        assert_eq!(
            untracked_still_exhausted.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::Exhausted)
        );
        assert!(seq_subject.definition().phase(&2).is_some());
        assert!(seq_subject.definition().phase(&3).is_none());

        let tracked_exhausted = seq_subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 2,
                    reply_to: reply_at(2),
                },
            )
            .unwrap();
        assert_eq!(
            tracked_exhausted.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::Exhausted)
        );
        assert!(matches!(
            seq_subject.definition().phase(&2),
            Some(BreakerPhase::Exhausted)
        ));
    }

    #[test]
    fn evicted_and_recreated_partitions_never_collide_on_attempts_or_reset_generations() {
        let mut subject = partitioned(1, 1, 1);

        let p1_admit0 = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 1,
                    reply_to: reply_at(1),
                },
            )
            .unwrap();
        assert_eq!(
            p1_admit0.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(0),
            }
        );
        let p1_open = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Failed {
                    attempt: BreakerAttempt(0),
                },
            )
            .unwrap();
        assert_eq!(
            p1_open.sends.schedules.as_slice()[0].generation,
            TimerGeneration(0)
        );
        let p1_reset = subject
            .on_path(TimerElapsed::new(TimerId(19), TimerGeneration(0)))
            .unwrap();
        assert!(p1_reset.sends.replies.is_empty());
        let p1_probe = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 1,
                    reply_to: reply_at(1),
                },
            )
            .unwrap();
        assert_eq!(
            p1_probe.sends.replies[0].message,
            BreakerOutcome::ProbeAdmitted {
                attempt: BreakerAttempt(1),
            }
        );
        let p1_close = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Succeeded {
                    attempt: BreakerAttempt(1),
                },
            )
            .unwrap();
        assert_eq!(
            p1_close.sends.replies[0].message,
            BreakerOutcome::Succeeded {
                attempt: BreakerAttempt(1),
            }
        );

        let p2_admit = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 2,
                    reply_to: reply_at(2),
                },
            )
            .unwrap();
        assert_eq!(
            p2_admit.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(2),
            }
        );
        let p2_close = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Succeeded {
                    attempt: BreakerAttempt(2),
                },
            )
            .unwrap();
        assert_eq!(
            p2_close.sends.replies[0].message,
            BreakerOutcome::Succeeded {
                attempt: BreakerAttempt(2),
            }
        );
        let p1_recreate = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Admit {
                    partition: 1,
                    reply_to: reply_at(1),
                },
            )
            .unwrap();
        assert_eq!(
            p1_recreate.sends.replies[0].message,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(3),
            }
        );
        let recreated_p1_open = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Failed {
                    attempt: BreakerAttempt(3),
                },
            )
            .unwrap();
        assert_eq!(
            recreated_p1_open.sends.schedules.as_slice()[0].generation,
            TimerGeneration(1)
        );

        let stale_timer = subject
            .on_path(TimerElapsed::new(TimerId(19), TimerGeneration(0)))
            .unwrap();
        assert!(stale_timer.sends.replies.is_empty());
        assert!(matches!(
            subject.definition().phase(&1),
            Some(BreakerPhase::Open {
                generation: TimerGeneration(1),
            })
        ));
        let stale_completion = subject
            .receive(
                MailAddr(0),
                PartitionedBreakerMessage::Failed {
                    attempt: BreakerAttempt(0),
                },
            )
            .unwrap();
        assert!(stale_completion.sends.replies.is_empty());

        let never_admitted = subject.receive(
            MailAddr(0),
            PartitionedBreakerMessage::Succeeded {
                attempt: BreakerAttempt(99),
            },
        );
        assert_eq!(
            never_admitted.err(),
            Some(BreakerError::UnexpectedCompletion(
                BreakerReport::Succeeded {
                    attempt: BreakerAttempt(99),
                }
            ))
        );
    }

    #[derive(Clone, Debug)]
    enum ReferenceMode {
        Closed {
            failures: u32,
            active: BTreeMap<u64, (u64, TimerId)>,
        },
        Open {
            reset_gen: u64,
            timer_id: TimerId,
        },
        ProbingIdle {
            reset_gen: u64,
        },
        ProbingBusy {
            reset_gen: u64,
            attempt: u64,
            caller: u64,
            timer_id: TimerId,
        },
    }

    #[derive(Clone, Debug)]
    struct ReferenceSlot {
        mode: ReferenceMode,
        draining: BTreeMap<u64, (u64, TimerId)>,
    }

    impl ReferenceSlot {
        fn fresh() -> Self {
            Self {
                mode: ReferenceMode::Closed {
                    failures: 0,
                    active: BTreeMap::new(),
                },
                draining: BTreeMap::new(),
            }
        }

        fn tier(&self) -> Option<IdleEvictionTier> {
            if !self.draining.is_empty() {
                return None;
            }
            match &self.mode {
                ReferenceMode::Closed {
                    failures: 0,
                    active,
                } if active.is_empty() => Some(IdleEvictionTier::Healthy),
                ReferenceMode::Closed { active, .. } if active.is_empty() => {
                    Some(IdleEvictionTier::SubThresholdFailure)
                }
                ReferenceMode::ProbingIdle { .. } => Some(IdleEvictionTier::IdleProbeAvailable),
                _ => None,
            }
        }
    }

    struct ReferencePartitionedOracle {
        threshold: u32,
        max_partitions: usize,
        max_in_flight: usize,
        next_attempt: u64,
        next_reset: u64,
        order: VecDeque<u8>,
        slots: BTreeMap<u8, ReferenceSlot>,
    }

    impl ReferencePartitionedOracle {
        fn new(threshold: u32, max_partitions: usize, max_in_flight: usize) -> Self {
            Self {
                threshold,
                max_partitions,
                max_in_flight,
                next_attempt: 0,
                next_reset: 0,
                order: VecDeque::new(),
                slots: BTreeMap::new(),
            }
        }

        fn lowest_free_timer(&self) -> TimerId {
            let mut occupied = BTreeSet::new();
            for slot in self.slots.values() {
                match &slot.mode {
                    ReferenceMode::Closed { active, .. } => {
                        for &(_, timer_id) in active.values() {
                            occupied.insert(timer_id.0);
                        }
                    }
                    ReferenceMode::Open { timer_id, .. }
                    | ReferenceMode::ProbingBusy { timer_id, .. } => {
                        occupied.insert(timer_id.0);
                    }
                    ReferenceMode::ProbingIdle { .. } => {}
                }
                for &(_, timer_id) in slot.draining.values() {
                    occupied.insert(timer_id.0);
                }
            }
            let raw = (19_u64..)
                .find(|candidate| !occupied.contains(candidate))
                .expect("test timer space never exhausts");
            TimerId(raw)
        }

        fn promote(&mut self, part: u8) {
            self.order.retain(|&existing| existing != part);
            self.order.push_back(part);
        }

        fn evict_victim(&self) -> Option<u8> {
            self.order
                .iter()
                .copied()
                .find(|part| self.slots[part].tier() == Some(IdleEvictionTier::Healthy))
                .or_else(|| {
                    self.order.iter().copied().find(|part| {
                        self.slots[part].tier() == Some(IdleEvictionTier::SubThresholdFailure)
                    })
                })
                .or_else(|| {
                    self.order.iter().copied().find(|part| {
                        self.slots[part].tier() == Some(IdleEvictionTier::IdleProbeAvailable)
                    })
                })
        }

        fn admit(
            &mut self,
            part: u8,
            caller: u64,
        ) -> (
            Vec<(MailAddr, BreakerOutcome)>,
            Vec<ScheduleAfter>,
            Vec<ScheduleAfter>,
        ) {
            if !self.slots.contains_key(&part) {
                if self.slots.len() == self.max_partitions {
                    let Some(victim) = self.evict_victim() else {
                        return (
                            vec![(
                                MailAddr(caller),
                                BreakerOutcome::Rejected(BreakerRejection::PartitionsExhausted),
                            )],
                            Vec::new(),
                            Vec::new(),
                        );
                    };
                    self.order.retain(|&existing| existing != victim);
                    self.slots.remove(&victim);
                }
                self.slots.insert(part, ReferenceSlot::fresh());
                self.order.push_back(part);
            }

            let timer_id = self.lowest_free_timer();
            let slot = self.slots.get_mut(&part).unwrap();
            match &mut slot.mode {
                ReferenceMode::Closed { active, .. } => {
                    if active.len() == self.max_in_flight {
                        return (
                            vec![(
                                MailAddr(caller),
                                BreakerOutcome::Rejected(BreakerRejection::Busy),
                            )],
                            Vec::new(),
                            Vec::new(),
                        );
                    }
                    let attempt = self.next_attempt;
                    self.next_attempt += 1;
                    active.insert(attempt, (caller, timer_id));
                    self.promote(part);
                    (
                        vec![(
                            MailAddr(caller),
                            BreakerOutcome::Admitted {
                                attempt: BreakerAttempt(attempt),
                            },
                        )],
                        Vec::new(),
                        vec![ScheduleAfter::new(
                            timer_id,
                            TimerGeneration(FIRST_LEASE_GENERATION + attempt),
                            Duration::from_millis(250),
                        )],
                    )
                }
                ReferenceMode::ProbingIdle { reset_gen } => {
                    let reset_gen = *reset_gen;
                    let attempt = self.next_attempt;
                    self.next_attempt += 1;
                    slot.mode = ReferenceMode::ProbingBusy {
                        reset_gen,
                        attempt,
                        caller,
                        timer_id,
                    };
                    self.promote(part);
                    (
                        vec![(
                            MailAddr(caller),
                            BreakerOutcome::ProbeAdmitted {
                                attempt: BreakerAttempt(attempt),
                            },
                        )],
                        Vec::new(),
                        vec![ScheduleAfter::new(
                            timer_id,
                            TimerGeneration(FIRST_LEASE_GENERATION + attempt),
                            Duration::from_millis(250),
                        )],
                    )
                }
                ReferenceMode::ProbingBusy { .. } => (
                    vec![(
                        MailAddr(caller),
                        BreakerOutcome::Rejected(BreakerRejection::Busy),
                    )],
                    Vec::new(),
                    Vec::new(),
                ),
                ReferenceMode::Open { reset_gen, .. } => (
                    vec![(
                        MailAddr(caller),
                        BreakerOutcome::Rejected(BreakerRejection::Open {
                            generation: TimerGeneration(*reset_gen),
                        }),
                    )],
                    Vec::new(),
                    Vec::new(),
                ),
            }
        }

        fn active_lease_timer(&self, attempt: u64) -> Option<TimerId> {
            for slot in self.slots.values() {
                if let ReferenceMode::Closed { active, .. } = &slot.mode
                    && let Some(&(_, timer_id)) = active.get(&attempt)
                {
                    return Some(timer_id);
                }
                if let ReferenceMode::ProbingBusy {
                    attempt: current,
                    timer_id,
                    ..
                } = slot.mode
                    && current == attempt
                {
                    return Some(timer_id);
                }
                if let Some(&(_, timer_id)) = slot.draining.get(&attempt) {
                    return Some(timer_id);
                }
            }
            None
        }

        fn settle_attempt(
            &mut self,
            completion: BreakerReport,
        ) -> Option<(Vec<(MailAddr, BreakerOutcome)>, Vec<ScheduleAfter>)> {
            let attempt = completion.attempt().0;
            let keys: Vec<u8> = self.slots.keys().copied().collect();
            for part in keys {
                enum Found {
                    ClosedActive { caller: u64, failures: u32 },
                    ProbeActive { caller: u64 },
                    Draining { caller: u64 },
                }
                let found = {
                    let slot = self.slots.get_mut(&part).unwrap();
                    if let ReferenceMode::Closed { failures, active } = &mut slot.mode
                        && let Some((caller, _)) = active.remove(&attempt)
                    {
                        Some(Found::ClosedActive {
                            caller,
                            failures: *failures,
                        })
                    } else if let ReferenceMode::ProbingBusy {
                        attempt: current,
                        caller,
                        ..
                    } = slot.mode
                        && current == attempt
                    {
                        slot.mode = ReferenceMode::Closed {
                            failures: 0,
                            active: BTreeMap::new(),
                        };
                        Some(Found::ProbeActive { caller })
                    } else {
                        slot.draining
                            .remove(&attempt)
                            .map(|(caller, _)| Found::Draining { caller })
                    }
                };
                let Some(found) = found else {
                    continue;
                };
                return match found {
                    Found::ClosedActive { caller, failures } => match completion {
                        BreakerReport::Succeeded { attempt } => {
                            if let ReferenceMode::Closed {
                                failures: count, ..
                            } = &mut self.slots.get_mut(&part).unwrap().mode
                            {
                                *count = 0;
                            }
                            Some((
                                vec![(MailAddr(caller), BreakerOutcome::Succeeded { attempt })],
                                Vec::new(),
                            ))
                        }
                        BreakerReport::Failed { attempt } => {
                            let next_failures = failures + 1;
                            if next_failures < self.threshold {
                                if let ReferenceMode::Closed {
                                    failures: count, ..
                                } = &mut self.slots.get_mut(&part).unwrap().mode
                                {
                                    *count = next_failures;
                                }
                                return Some((
                                    vec![(
                                        MailAddr(caller),
                                        BreakerOutcome::FailureRecorded {
                                            attempt,
                                            consecutive_failures: next_failures,
                                        },
                                    )],
                                    Vec::new(),
                                ));
                            }
                            {
                                let slot = self.slots.get_mut(&part).unwrap();
                                if let ReferenceMode::Closed { active, .. } = &mut slot.mode {
                                    slot.draining.append(active);
                                }
                            }
                            let reset_timer = self.lowest_free_timer();
                            let reset_gen = self.next_reset;
                            self.next_reset += 1;
                            self.slots.get_mut(&part).unwrap().mode = ReferenceMode::Open {
                                reset_gen,
                                timer_id: reset_timer,
                            };
                            Some((
                                vec![(
                                    MailAddr(caller),
                                    BreakerOutcome::Opened {
                                        attempt,
                                        generation: TimerGeneration(reset_gen),
                                    },
                                )],
                                vec![ScheduleAfter::new(
                                    reset_timer,
                                    TimerGeneration(reset_gen),
                                    Duration::from_secs(2),
                                )],
                            ))
                        }
                    },
                    Found::ProbeActive { caller } => match completion {
                        BreakerReport::Succeeded { attempt } => Some((
                            vec![(MailAddr(caller), BreakerOutcome::Succeeded { attempt })],
                            Vec::new(),
                        )),
                        BreakerReport::Failed { attempt } => {
                            let reset_timer = self.lowest_free_timer();
                            let reset_gen = self.next_reset;
                            self.next_reset += 1;
                            self.slots.get_mut(&part).unwrap().mode = ReferenceMode::Open {
                                reset_gen,
                                timer_id: reset_timer,
                            };
                            Some((
                                vec![(
                                    MailAddr(caller),
                                    BreakerOutcome::Opened {
                                        attempt,
                                        generation: TimerGeneration(reset_gen),
                                    },
                                )],
                                vec![ScheduleAfter::new(
                                    reset_timer,
                                    TimerGeneration(reset_gen),
                                    Duration::from_secs(2),
                                )],
                            ))
                        }
                    },
                    Found::Draining { caller } => {
                        let outcome = match completion {
                            BreakerReport::Succeeded { attempt } => {
                                BreakerOutcome::DrainedSucceeded { attempt }
                            }
                            BreakerReport::Failed { attempt } => {
                                BreakerOutcome::DrainedFailed { attempt }
                            }
                        };
                        Some((vec![(MailAddr(caller), outcome)], Vec::new()))
                    }
                };
            }
            None
        }

        fn elapse(
            &mut self,
            timer_id: TimerId,
            generation: u64,
        ) -> (Vec<(MailAddr, BreakerOutcome)>, Vec<ScheduleAfter>) {
            if let Some(attempt) = generation.checked_sub(FIRST_LEASE_GENERATION) {
                if self.active_lease_timer(attempt) != Some(timer_id) {
                    return (Vec::new(), Vec::new());
                }
                return self
                    .settle_attempt(BreakerReport::Failed {
                        attempt: BreakerAttempt(attempt),
                    })
                    .unwrap_or_else(|| (Vec::new(), Vec::new()));
            }
            for slot in self.slots.values_mut() {
                if let ReferenceMode::Open {
                    reset_gen,
                    timer_id: expected_id,
                } = slot.mode
                    && reset_gen == generation
                    && expected_id == timer_id
                {
                    slot.mode = ReferenceMode::ProbingIdle { reset_gen };
                    break;
                }
            }
            (Vec::new(), Vec::new())
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum PropOp {
        Admit { partition: u8, caller: u8 },
        Succeeded { ordinal: u8 },
        Failed { ordinal: u8 },
        LeaseTimer { timer_offset: u8, ordinal: u8 },
        ResetTimer { timer_offset: u8, generation: u8 },
    }

    fn prop_ops() -> impl Strategy<Value = Vec<PropOp>> {
        let op = prop_oneof![
            4 => (0_u8..6, 1_u8..20).prop_map(|(partition, caller)| PropOp::Admit { partition, caller }),
            2 => (0_u8..24).prop_map(|ordinal| PropOp::Succeeded { ordinal }),
            2 => (0_u8..24).prop_map(|ordinal| PropOp::Failed { ordinal }),
            2 => (0_u8..6, 0_u8..24).prop_map(|(timer_offset, ordinal)| PropOp::LeaseTimer { timer_offset, ordinal }),
            2 => (0_u8..6, 0_u8..16).prop_map(|(timer_offset, generation)| PropOp::ResetTimer { timer_offset, generation }),
        ];
        prop::collection::vec(op, 1..90)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn partitioned_circuit_breaker_matches_independent_three_tier_lru_and_timer_slot_oracle(
            threshold in 1_u32..=3,
            max_partitions in 1_usize..=4,
            max_in_flight in 1_usize..=3,
            ops in prop_ops(),
        ) {
            let mut subject = partitioned(threshold, max_partitions, max_in_flight);
            let mut oracle = ReferencePartitionedOracle::new(threshold, max_partitions, max_in_flight);

            for op in ops {
                match op {
                    PropOp::Admit { partition, caller } => {
                        let caller_id = u64::from(caller);
                        let expected = oracle.admit(partition, caller_id);
                        let actual = subject
                            .receive(
                                MailAddr(caller_id),
                                PartitionedBreakerMessage::Admit {
                                    partition,
                                    reply_to: reply_at(caller_id),
                                },
                            )
                            .unwrap();
                        let replies: Vec<_> = actual
                            .sends
                            .replies
                            .into_iter()
                            .map(|d| (d.to.address(), d.message))
                            .collect();
                        prop_assert_eq!(replies, expected.0);
                        prop_assert_eq!(actual.sends.schedules.as_slice(), expected.1.as_slice());
                        prop_assert_eq!(
                            actual.sends.attempt_leases.as_slice(),
                            expected.2.as_slice()
                        );
                        prop_assert!(actual.creates.is_empty());
                        prop_assert_eq!(actual.become_, Step::Continue);
                    }
                    PropOp::Succeeded { ordinal } | PropOp::Failed { ordinal } => {
                        let attempt = BreakerAttempt(u64::from(ordinal));
                        let (message, completion) = match op {
                            PropOp::Succeeded { .. } => (
                                PartitionedBreakerMessage::Succeeded { attempt },
                                BreakerReport::Succeeded { attempt },
                            ),
                            PropOp::Failed { .. } => (
                                PartitionedBreakerMessage::Failed { attempt },
                                BreakerReport::Failed { attempt },
                            ),
                            _ => unreachable!(),
                        };
                        if let Some(expected) = oracle.settle_attempt(completion) {
                            let actual = subject.receive(MailAddr(0), message).unwrap();
                            let replies: Vec<_> = actual
                                .sends
                                .replies
                                .into_iter()
                                .map(|d| (d.to.address(), d.message))
                                .collect();
                            prop_assert_eq!(replies, expected.0);
                            prop_assert_eq!(
                                actual.sends.schedules.as_slice(),
                                expected.1.as_slice()
                            );
                            prop_assert!(actual.sends.attempt_leases.is_empty());
                        } else if attempt.0 < oracle.next_attempt {
                            let actual = subject.receive(MailAddr(0), message).unwrap();
                            prop_assert!(actual.sends.replies.is_empty());
                            prop_assert!(actual.sends.schedules.is_empty());
                            prop_assert!(actual.sends.attempt_leases.is_empty());
                        } else {
                            let actual = subject.receive(MailAddr(0), message);
                            prop_assert_eq!(
                                actual.err(),
                                Some(BreakerError::UnexpectedCompletion(completion))
                            );
                        }
                    }
                    PropOp::LeaseTimer {
                        timer_offset,
                        ordinal,
                    } => {
                        let timer_id = TimerId(19 + u64::from(timer_offset));
                        let generation = FIRST_LEASE_GENERATION + u64::from(ordinal);
                        let expected = oracle.elapse(timer_id, generation);
                        let actual = subject
                            .on_path(TimerElapsed::new(timer_id, TimerGeneration(generation)))
                            .unwrap();
                        let replies: Vec<_> = actual
                            .sends
                            .replies
                            .into_iter()
                            .map(|d| (d.to.address(), d.message))
                            .collect();
                        prop_assert_eq!(replies, expected.0);
                        prop_assert_eq!(actual.sends.schedules.as_slice(), expected.1.as_slice());
                        prop_assert!(actual.sends.attempt_leases.is_empty());
                    }
                    PropOp::ResetTimer {
                        timer_offset,
                        generation,
                    } => {
                        let timer_id = TimerId(19 + u64::from(timer_offset));
                        let expected = oracle.elapse(timer_id, u64::from(generation));
                        let actual = subject
                            .on_path(TimerElapsed::new(
                                timer_id,
                                TimerGeneration(u64::from(generation)),
                            ))
                            .unwrap();
                        let replies: Vec<_> = actual
                            .sends
                            .replies
                            .into_iter()
                            .map(|d| (d.to.address(), d.message))
                            .collect();
                        prop_assert_eq!(replies, expected.0);
                        prop_assert_eq!(actual.sends.schedules.as_slice(), expected.1.as_slice());
                        prop_assert!(actual.sends.attempt_leases.is_empty());
                    }
                }

                let tracked = subject.definition().partitions();
                prop_assert!(tracked <= max_partitions);
                prop_assert_eq!(tracked, oracle.slots.len());
                for part in 0_u8..6 {
                    let actual_phase = subject.definition().phase(&part);
                    let expected_slot = oracle.slots.get(&part);
                    prop_assert_eq!(actual_phase.is_some(), expected_slot.is_some());
                    if let (Some(phase), Some(slot)) = (actual_phase, expected_slot) {
                        match (phase, &slot.mode) {
                            (
                                BreakerPhase::Closed(ClosedPhase::Idle {
                                    consecutive_failures,
                                }),
                                ReferenceMode::Closed { failures, active },
                            ) => {
                                prop_assert!(active.is_empty());
                                prop_assert_eq!(*consecutive_failures, *failures);
                            }
                            (
                                BreakerPhase::Closed(ClosedPhase::Awaiting {
                                    consecutive_failures,
                                    in_flight,
                                }),
                                ReferenceMode::Closed { failures, active },
                            ) => {
                                prop_assert!(!in_flight.is_empty());
                                prop_assert!(in_flight.len() <= max_in_flight);
                                prop_assert_eq!(*consecutive_failures, *failures);
                                prop_assert_eq!(in_flight.len(), active.len());
                            }
                            (
                                BreakerPhase::Open { generation },
                                ReferenceMode::Open { reset_gen, .. },
                            ) => {
                                prop_assert_eq!(generation.0, *reset_gen);
                            }
                            (
                                BreakerPhase::Probing {
                                    generation,
                                    phase: ProbePhase::Available,
                                },
                                ReferenceMode::ProbingIdle { reset_gen },
                            ) => {
                                prop_assert_eq!(generation.0, *reset_gen);
                            }
                            (
                                BreakerPhase::Probing {
                                    generation,
                                    phase: ProbePhase::Awaiting { attempt, .. },
                                },
                                ReferenceMode::ProbingBusy {
                                    reset_gen,
                                    attempt: expected_attempt,
                                    ..
                                },
                            ) => {
                                prop_assert_eq!(generation.0, *reset_gen);
                                prop_assert_eq!(attempt.0, *expected_attempt);
                            }
                            _ => prop_assert!(false, "partition phase diverged from oracle"),
                        }
                    }
                }
                let expected_active_attempts: usize = oracle
                    .slots
                    .values()
                    .map(|slot| {
                        let current = match &slot.mode {
                            ReferenceMode::Closed { active, .. } => active.len(),
                            ReferenceMode::ProbingBusy { .. } => 1,
                            _ => 0,
                        };
                        current + slot.draining.len()
                    })
                    .sum();
                let expected_active_resets = oracle
                    .slots
                    .values()
                    .filter(|slot| matches!(slot.mode, ReferenceMode::Open { .. }))
                    .count();
                prop_assert_eq!(
                    subject.definition().active_attempts.len(),
                    expected_active_attempts
                );
                prop_assert_eq!(
                    subject.definition().active_resets.len(),
                    expected_active_resets
                );
            }
        }
    }

    #[test]
    fn partitioned_breaker_from_policy_exposes_exact_policy_getters() {
        let thresh = NonZeroU32::new(5).expect("5 > 0");
        let flights = NonZeroUsize::new(4).expect("4 > 0");
        let max_parts = NonZeroUsize::new(8).expect("8 > 0");
        let custom = BreakerPolicy::new(thresh, Duration::from_secs(9))
            .expect("valid policy")
            .with_attempt_lease(Duration::from_secs(15))
            .expect("valid lease")
            .with_max_in_flight(flights);

        let constructed = Subject::from_policy(custom, max_parts, TimerId(20));
        assert_eq!(constructed.policy(), custom);
        assert_eq!(constructed.threshold(), thresh);
        assert_eq!(constructed.reset_after(), Duration::from_secs(9));
        assert_eq!(constructed.attempt_lease(), Duration::from_secs(15));
        assert_eq!(constructed.max_partitions(), max_parts);
        assert_eq!(constructed.max_in_flight_per_partition(), flights);
    }
}
