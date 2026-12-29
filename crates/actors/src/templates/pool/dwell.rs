//! Queue-dwell limit and the pool's one timer for the earliest deadline.
//!
//! A pure transition reads no clock. Every instant arrives in an event, and
//! the pool keeps the latest one as a lower bound of the present.

use std::time::{Duration, Instant};

use behavior::ActionItemResult;
use thiserror::Error;

use crate::templates::schedule::ScheduleKey;
use crate::{ScheduleAfter, TimerElapsed, TimerGeneration, TimerId};

/// Longest time an accepted job may wait in a pool's queue.
///
/// A job that reaches this limit before a worker receives it returns to its
/// customer as `DwellExceeded`. Running does not count as waiting: a job that is
/// queued again because its worker stopped has the whole limit once more. Every
/// waiting customer is released by a timer, so the limit holds while all workers
/// are busy or stuck.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct QueueDwell(Duration);

/// A zero queue dwell would return every job.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
#[error("a queue dwell must be longer than zero")]
pub struct ZeroDwell;

impl QueueDwell {
    /// Select the limit.
    ///
    /// # Errors
    ///
    /// Rejects a zero duration: it would return every job.
    pub const fn new(limit: Duration) -> Result<Self, ZeroDwell> {
        if limit.is_zero() {
            Err(ZeroDwell)
        } else {
            Ok(Self(limit))
        }
    }

    /// Inspect the limit.
    #[must_use]
    pub const fn limit(self) -> Duration {
        self.0
    }
}

/// The latest instant a pool has been shown.
///
/// It is a lower bound of the present, because every shown instant was read
/// from the monotonic clock before the event carrying it arrived.
#[derive(Clone, Copy)]
struct ShownInstant(Option<Instant>);

impl ShownInstant {
    /// Advance to `at` if it is later. Never moves backwards.
    fn show(&mut self, at: Instant) {
        self.0 = self.0.max(Some(at));
    }

    const fn latest(self) -> Option<Instant> {
        self.0
    }
}

/// The timer that will fire for one deadline.
struct ArmedTimer {
    deadline: Instant,
    timer: ScheduleKey,
}

/// Dwell limit, shown clock, and the one timer of a pool.
pub(in crate::templates) struct DwellClock {
    limit: Option<QueueDwell>,
    shown: ShownInstant,
    armed: Option<ArmedTimer>,
    /// `None` once every generation is issued.
    next_generation: Option<u64>,
}

impl DwellClock {
    /// Restart timers count up from one and never issue the largest name.
    const TIMER: TimerId = TimerId(u64::MAX);

    pub(in crate::templates) const fn new(limit: Option<QueueDwell>) -> Self {
        Self {
            limit,
            shown: ShownInstant(None),
            armed: None,
            next_generation: Some(0),
        }
    }

    pub(in crate::templates) fn show(&mut self, at: Instant) {
        self.shown.show(at);
    }

    pub(in crate::templates) const fn latest(&self) -> Option<Instant> {
        self.shown.latest()
    }

    /// Deadline of a job submitted at `submitted_at`.
    ///
    /// `None` means the job never expires: no limit is configured, or its
    /// deadline is not representable.
    pub(in crate::templates) fn deadline(&self, submitted_at: Instant) -> Option<Instant> {
        self.limit
            .and_then(|dwell| submitted_at.checked_add(dwell.limit()))
    }

    /// Deadline of a job that returns to the queue from a worker now.
    ///
    /// The dwell limits waiting, not execution, so the job waits afresh.
    pub(in crate::templates) fn renewed_deadline(&self) -> Option<Instant> {
        self.latest().and_then(|now| self.deadline(now))
    }

    /// Whether the pool has been shown an instant at or after `deadline`.
    pub(in crate::templates) fn has_reached(&self, deadline: Option<Instant>) -> bool {
        matches!((deadline, self.latest()), (Some(deadline), Some(now)) if deadline <= now)
    }

    /// Arm the timer for `earliest` after a turn whose input was `stamped`.
    ///
    /// The delay runs from the latest shown instant, so it is too long by the
    /// time that has passed since then. An unstamped turn does not know that
    /// time: it keeps a timer that is armed for no later deadline, because
    /// replacing it could postpone the waiting jobs without limit. When the kept
    /// timer fires, it shows its deadline and the next one is armed from there.
    pub(in crate::templates) fn rearm(
        &mut self,
        stamped: Option<Instant>,
        earliest: Option<Instant>,
    ) -> Option<ScheduleAfter> {
        let fires_in_time = self
            .armed
            .as_ref()
            .is_some_and(|armed| earliest.is_none_or(|deadline| armed.deadline <= deadline));
        if stamped.is_none() && fires_in_time {
            return None;
        }
        self.arm(earliest)
    }

    /// Arm the timer for `earliest`, unless it is already armed for it.
    ///
    /// The delay is measured from the latest shown instant, so the timer never
    /// fires before the deadline.
    fn arm(&mut self, earliest: Option<Instant>) -> Option<ScheduleAfter> {
        let Some(deadline) = earliest else {
            self.armed = None;
            return None;
        };
        if self
            .armed
            .as_ref()
            .is_some_and(|armed| armed.deadline == deadline)
        {
            return None;
        }
        let generation = self.next_generation?;
        self.next_generation = generation.checked_add(1);
        let timer = ScheduleKey::new(Self::TIMER, TimerGeneration(generation));
        self.armed = Some(ArmedTimer { deadline, timer });
        let delay = self
            .latest()
            .and_then(|now| deadline.checked_duration_since(now))
            .unwrap_or_default();
        Some(timer.after(delay))
    }

    /// Accept one elapsed dwell timer, or return a timer of another owner.
    ///
    /// The armed deadline has passed when its timer fires, so it is shown. A
    /// superseded generation belongs to this owner and changes nothing.
    pub(in crate::templates) fn accept_elapsed(
        &mut self,
        elapsed: TimerElapsed,
    ) -> Result<(), TimerElapsed> {
        if elapsed.id != Self::TIMER {
            return Err(elapsed);
        }
        if let Some(armed) = self
            .armed
            .take_if(|armed| armed.timer.generation == elapsed.generation)
        {
            self.show(armed.deadline);
        }
        Ok(())
    }

    /// Accept the receipt of one dwell timer, or return any other settlement.
    ///
    /// A refused dwell timer is returned too, so that its owner reports it and
    /// asks [`Self::take_refused`] which deadline lost its timer.
    pub(in crate::templates) fn accept_schedule(
        settled: ActionItemResult<ScheduleAfter>,
    ) -> Result<(), ActionItemResult<ScheduleAfter>> {
        match settled {
            behavior::SettledItem::Attempted(behavior::ItemSettlement::Accepted(scheduled))
                if scheduled.id == Self::TIMER =>
            {
                Ok(())
            }
            settled => Err(settled),
        }
    }

    /// Forget the armed timer if `refused` returned it, and name its deadline.
    ///
    /// Every refusal is permanent for the runtime's timer queue, so requesting
    /// the same deadline again would repeat it. No timer will release the jobs
    /// that wait until this deadline; their owner has to return them. `None`
    /// means a timer of another owner or a superseded generation.
    pub(in crate::templates) fn take_refused(
        &mut self,
        refused: &ActionItemResult<ScheduleAfter>,
    ) -> Option<Instant> {
        self.armed
            .take_if(|armed| armed.timer.accepts_result(refused))
            .map(|armed| armed.deadline)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ScheduleAfterRejection, TimerScheduled};
    use behavior::{ItemSettlement, SettledItem};
    use proptest::prelude::*;

    const DWELL: Duration = Duration::from_millis(50);

    fn clock() -> DwellClock {
        DwellClock::new(Some(QueueDwell(DWELL)))
    }

    #[test]
    fn zero_dwell_is_rejected() {
        assert_eq!(QueueDwell::new(Duration::ZERO), Err(ZeroDwell));
        assert_eq!(
            QueueDwell::new(Duration::from_nanos(1)).map(QueueDwell::limit),
            Ok(Duration::from_nanos(1))
        );
    }

    #[test]
    fn unrepresentable_deadline_never_expires() {
        let clock = DwellClock::new(Some(QueueDwell(Duration::MAX)));
        assert_eq!(clock.deadline(Instant::now()), None);
        assert_eq!(DwellClock::new(None).deadline(Instant::now()), None);
    }

    #[test]
    fn delay_runs_from_the_latest_shown_instant() {
        let origin = Instant::now();
        let mut clock = clock();
        clock.show(origin + Duration::from_millis(20));
        clock.show(origin);
        assert_eq!(
            clock.arm(clock.deadline(origin)),
            Some(ScheduleAfter::new(
                DwellClock::TIMER,
                TimerGeneration(0),
                Duration::from_millis(30)
            ))
        );
        assert_eq!(clock.arm(clock.deadline(origin)), None);
        // A deadline that has already passed fires at once.
        assert_eq!(
            clock.arm(Some(origin)),
            Some(ScheduleAfter::new(
                DwellClock::TIMER,
                TimerGeneration(1),
                Duration::ZERO
            ))
        );
    }

    #[test]
    fn superseded_generation_shows_nothing() {
        let origin = Instant::now();
        let mut clock = clock();
        clock.show(origin);
        assert!(clock.arm(Some(origin + DWELL)).is_some());
        assert!(clock.arm(Some(origin + DWELL * 2)).is_some());
        let fire = |generation| TimerElapsed::new(DwellClock::TIMER, TimerGeneration(generation));
        assert_eq!(clock.accept_elapsed(fire(0)), Ok(()));
        assert_eq!(clock.latest(), Some(origin));
        assert_eq!(clock.accept_elapsed(fire(1)), Ok(()));
        assert_eq!(clock.latest(), Some(origin + DWELL * 2));
        // The timer fired, so the same deadline can be armed again.
        assert!(clock.arm(Some(origin + DWELL * 2)).is_some());
    }

    #[test]
    fn unstamped_turn_never_postpones_the_armed_timer() {
        let origin = Instant::now();
        let mut clock = clock();
        clock.show(origin);
        let after = |generation, delay| {
            Some(ScheduleAfter::new(
                DwellClock::TIMER,
                TimerGeneration(generation),
                delay,
            ))
        };
        assert_eq!(clock.rearm(None, Some(origin + DWELL)), after(0, DWELL));
        assert_eq!(clock.rearm(None, Some(origin + DWELL * 2)), None);
        assert_eq!(clock.rearm(None, None), None);
        // An earlier deadline cannot wait for the armed timer.
        assert_eq!(
            clock.rearm(None, Some(origin + DWELL / 2)),
            after(1, DWELL / 2)
        );
        // A stamped turn knows the present and replaces the timer.
        assert_eq!(
            clock.rearm(Some(origin), Some(origin + DWELL)),
            after(2, DWELL)
        );
    }

    #[test]
    fn refused_timer_names_its_deadline_once() {
        let origin = Instant::now();
        let mut clock = clock();
        clock.show(origin);
        assert!(clock.arm(Some(origin + DWELL)).is_some());
        assert!(clock.arm(Some(origin + DWELL * 2)).is_some());
        let refused = |generation| {
            SettledItem::Attempted(ItemSettlement::Rejected {
                item: ScheduleAfter::new(DwellClock::TIMER, TimerGeneration(generation), DWELL),
                reason: ScheduleAfterRejection::DeadlineOverflow,
            })
        };
        assert_eq!(clock.take_refused(&refused(0)), None);
        assert_eq!(clock.take_refused(&refused(1)), Some(origin + DWELL * 2));
        assert_eq!(clock.take_refused(&refused(1)), None);
        // The refusal showed no instant.
        assert_eq!(clock.latest(), Some(origin));
    }

    #[test]
    fn timers_of_other_owners_are_returned() {
        let mut clock = clock();
        let foreign = TimerElapsed::new(TimerId(1), TimerGeneration(0));
        assert_eq!(clock.accept_elapsed(foreign), Err(foreign));
        let receipt = |id| {
            SettledItem::Attempted(ItemSettlement::Accepted(TimerScheduled {
                id,
                generation: TimerGeneration(0),
            }))
        };
        assert!(DwellClock::accept_schedule(receipt(DwellClock::TIMER)).is_ok());
        assert!(DwellClock::accept_schedule(receipt(TimerId(1))).is_err());
        assert!(
            DwellClock::accept_schedule(SettledItem::Unattempted(ScheduleAfter::new(
                DwellClock::TIMER,
                TimerGeneration(0),
                DWELL
            )))
            .is_err()
        );
    }

    proptest! {
        #[test]
        fn clock_never_moves_backwards(
            stamps in proptest::collection::vec(0_u64..50, 1..100),
        ) {
            let origin = Instant::now();
            let mut clock = clock();
            let mut latest = 0;
            for stamp in stamps {
                clock.show(origin + Duration::from_nanos(stamp));
                latest = latest.max(stamp);
                prop_assert_eq!(
                    clock.latest(),
                    Some(origin + Duration::from_nanos(latest))
                );
            }
        }
    }
}
