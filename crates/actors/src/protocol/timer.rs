//! Typed scheduling products shared by named timers and individual timer owners.
//!
//! Named targets share the actor-local replacement namespace. Here targets the
//! emitting wrapper's exact ingress; outer composition carries that destination.
//! Both retain the same original request, receipt, rejection and generation law.
//! Clock observation and queue operations belong exclusively to the interpreter.

use behavior::{ActionItemResult, Here, ItemSettlement, OwnedItem, SettledItem, SourceAction};
use std::time::{Duration, Instant};

mod targets {
    pub trait Sealed {}
    impl Sealed for super::TimerId {}
    impl Sealed for behavior::Here {}
}

/// The closed choice of a domain timer name or the current timer owner's ingress.
///
/// Ordinary timer constructors supply their ingress; callers provide no marker.
/// The two target types retain distinct concrete request and event protocols.
///
/// Applications cannot add another targeting or replacement rule.
///
/// ```compile_fail,E0277
/// #[derive(Clone, Copy)]
/// struct Target;
/// impl behavior_actors::timer::TimerTarget for Target {}
/// ```
pub trait TimerTarget: targets::Sealed + Copy + Send {}
impl TimerTarget for TimerId {}
impl TimerTarget for Here {}

/// Exact timer correlation accepted by the local scheduler.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimerScheduled<Target: TimerTarget> {
    /// The exact named timer or current-layer ingress capability.
    pub id: Target,
    /// Behavior-owned generation returned without reinterpretation.
    pub generation: TimerGeneration,
}

/// Exact reason an absolute timer request was rejected before scheduling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ScheduleAtRejection {
    /// The timer queue cannot issue another internal generation.
    #[error("timer queue generation exhausted")]
    QueueGenerationExhausted,
    /// The timer queue cannot issue another stable insertion sequence.
    #[error("timer queue insertion sequence exhausted")]
    QueueSequenceExhausted,
}

/// Exact reason a relative timer request was rejected before scheduling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ScheduleAfterRejection {
    /// Adding the delay to the interpreter's current instant overflowed.
    #[error("timer deadline overflowed")]
    DeadlineOverflow,
    /// The timer queue cannot issue another internal generation.
    #[error("timer queue generation exhausted")]
    QueueGenerationExhausted,
    /// The timer queue cannot issue another stable insertion sequence.
    #[error("timer queue insertion sequence exhausted")]
    QueueSequenceExhausted,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TimerId(pub u64);

impl TimerId {
    /// Lowest representable timer identifier (`0`).
    pub const ZERO: Self = Self(0);

    /// Return the underlying `u64` timer identifier.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TimerGeneration(pub u64);

impl TimerGeneration {
    /// Initial timer generation (`0`).
    pub const ZERO: Self = Self(0);

    /// Return the underlying `u64` timer generation.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl From<u64> for TimerId {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

impl From<TimerId> for u64 {
    fn from(value: TimerId) -> Self {
        value.0
    }
}

impl From<u64> for TimerGeneration {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

impl From<TimerGeneration> for u64 {
    fn from(value: TimerGeneration) -> Self {
        value.0
    }
}

/// Request an absolute deadline from the emitting actor's interpreter.
///
/// The target selects either shared named replacement or this wrapper's ingress.
/// Rejection returns this complete request and its exact scheduling reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScheduleAt<Target: TimerTarget> {
    pub id: Target,
    pub generation: TimerGeneration,
    pub at: Instant,
}

impl ScheduleAt<TimerId> {
    /// Request an absolute deadline using an actor-local timer name.
    #[must_use]
    pub const fn new(id: TimerId, generation: TimerGeneration, at: Instant) -> Self {
        Self { id, generation, at }
    }
}

impl ScheduleAt<Here> {
    /// Select this timer owner's exact event occurrence without a caller name.
    #[must_use]
    pub const fn new(generation: TimerGeneration, at: Instant) -> Self {
        Self {
            id: Here,
            generation,
            at,
        }
    }
}

impl<Target: TimerTarget> From<(Target, TimerGeneration, Instant)> for ScheduleAt<Target> {
    fn from((id, generation, at): (Target, TimerGeneration, Instant)) -> Self {
        Self { id, generation, at }
    }
}

impl<Target: TimerTarget> behavior::InterpreterRequest for ScheduleAt<Target> {
    type ReturnToEmitter = behavior::ReturnsToEmitter<TimerElapsed<Target>, Here>;
    type LogicalProtocols = behavior::NoBirthProtocols;
}

impl<Target: TimerTarget> OwnedItem for ScheduleAt<Target> {
    type Accepted = TimerScheduled<Target>;
    type Rejection = ScheduleAtRejection;
    type Prerequisite = behavior::Never;
}

impl<Target: TimerTarget> SourceAction for ScheduleAt<Target> {
    type Source = Self;
    type LogicalProtocols = behavior::NoBirthProtocols;
}

/// Request scheduling relative to the interpreter's clock.
///
/// Constructing this value does not observe a clock. The interpreter resolves
/// `after` only when it interprets the successful transition that emitted the
/// request.
///
/// An interpreter must not deliver the elapsed timer before `after` has passed
/// on the monotonic clock. It may deliver it later. A timer's owner relies on
/// this to conclude that a deadline has been reached without reading a clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScheduleAfter<Target: TimerTarget> {
    pub id: Target,
    pub generation: TimerGeneration,
    pub after: Duration,
}

impl ScheduleAfter<TimerId> {
    /// Request a delay using an actor-local timer name.
    #[must_use]
    pub const fn new(id: TimerId, generation: TimerGeneration, after: Duration) -> Self {
        Self {
            id,
            generation,
            after,
        }
    }
}

impl ScheduleAfter<Here> {
    /// Select this timer owner's exact event occurrence without a caller name.
    #[must_use]
    pub const fn new(generation: TimerGeneration, after: Duration) -> Self {
        Self {
            id: Here,
            generation,
            after,
        }
    }
}

impl<Target: TimerTarget> From<(Target, TimerGeneration, Duration)> for ScheduleAfter<Target> {
    fn from((id, generation, after): (Target, TimerGeneration, Duration)) -> Self {
        Self {
            id,
            generation,
            after,
        }
    }
}

impl<Target: TimerTarget> behavior::InterpreterRequest for ScheduleAfter<Target> {
    type ReturnToEmitter = behavior::ReturnsToEmitter<TimerElapsed<Target>, Here>;
    type LogicalProtocols = behavior::NoBirthProtocols;
}

impl<Target: TimerTarget> OwnedItem for ScheduleAfter<Target> {
    type Accepted = TimerScheduled<Target>;
    type Rejection = ScheduleAfterRejection;
    type Prerequisite = behavior::Never;
}

impl<Target: TimerTarget> SourceAction for ScheduleAfter<Target> {
    type Source = Self;
    type LogicalProtocols = behavior::NoBirthProtocols;
}

/// An elapsed generation returned to the request's exact typed ingress.
///
/// This notification is distinct from scheduling acceptance. Timer wrappers
/// accept their current generation once and ignore stale or duplicate delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimerElapsed<Target: TimerTarget> {
    pub id: Target,
    pub generation: TimerGeneration,
}

impl TimerElapsed<TimerId> {
    /// Report an elapsed generation of the named timer.
    #[must_use]
    pub const fn new(id: TimerId, generation: TimerGeneration) -> Self {
        Self { id, generation }
    }
}

impl TimerElapsed<Here> {
    /// Select this timer owner's exact event occurrence without a caller name.
    #[must_use]
    pub const fn new(generation: TimerGeneration) -> Self {
        Self {
            id: Here,
            generation,
        }
    }
}

impl<Target: TimerTarget> From<(Target, TimerGeneration)> for TimerElapsed<Target> {
    fn from((id, generation): (Target, TimerGeneration)) -> Self {
        Self { id, generation }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ScheduleKey {
    id: TimerId,
    generation: TimerGeneration,
}

impl ScheduleKey {
    pub(crate) const ZERO: Self = Self {
        id: TimerId(0),
        generation: TimerGeneration(0),
    };

    pub(crate) const fn new(id: TimerId, generation: TimerGeneration) -> Self {
        Self { id, generation }
    }

    pub(crate) const fn id(self) -> TimerId {
        self.id
    }

    pub(crate) const fn generation(self) -> TimerGeneration {
        self.generation
    }

    pub(crate) const fn after(self, delay: core::time::Duration) -> crate::ScheduleAfter {
        crate::ScheduleAfter::new(self.id, self.generation, delay)
    }

    pub(crate) fn issue(next: &mut u64) -> Option<Self> {
        let issued = *next;
        *next = issued.checked_add(1)?;
        Some(Self::new(TimerId(issued), TimerGeneration(0)))
    }

    pub(crate) fn admit_result(
        self,
        input: ActionItemResult<crate::ScheduleAfter>,
    ) -> Result<ActionItemResult<crate::ScheduleAfter>, ActionItemResult<crate::ScheduleAfter>>
    {
        if self.accepts_result(&input) {
            Ok(input)
        } else {
            Err(input)
        }
    }

    pub(crate) const fn result_id(input: &ActionItemResult<crate::ScheduleAfter>) -> TimerId {
        match input {
            SettledItem::Attempted(ItemSettlement::Accepted(scheduled)) => scheduled.id,
            SettledItem::Attempted(ItemSettlement::Rejected { item, .. })
            | SettledItem::Attempted(ItemSettlement::Corrupt { item, .. })
            | SettledItem::Unattempted(item) => item.id,
            SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
                match *prerequisite {}
            }
        }
    }

    pub(crate) fn accepts_result(&self, input: &ActionItemResult<crate::ScheduleAfter>) -> bool {
        match input {
            SettledItem::Attempted(ItemSettlement::Accepted(scheduled)) => {
                self.id == scheduled.id && self.generation == scheduled.generation
            }
            SettledItem::Attempted(ItemSettlement::Rejected { item, .. })
            | SettledItem::Attempted(ItemSettlement::Corrupt { item, .. })
            | SettledItem::Unattempted(item) => {
                self.id == item.id && self.generation == item.generation
            }
            SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
                match *prerequisite {}
            }
        }
    }

    pub(crate) fn admit_elapsed(
        self,
        elapsed: crate::TimerElapsed,
    ) -> Result<crate::TimerElapsed, crate::TimerElapsed> {
        match elapsed {
            elapsed if self.id == elapsed.id && self.generation == elapsed.generation => {
                Ok(elapsed)
            }
            elapsed => Err(elapsed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{TimerGeneration, TimerId};

    #[test]
    fn timer_id_and_generation_expose_zero_default_getters_and_total_order() {
        assert_eq!(TimerId::ZERO, TimerId(0));
        assert_eq!(TimerId::default(), TimerId::ZERO);
        assert_eq!(TimerId::ZERO.get(), 0);
        assert_eq!(TimerId(42).get(), 42);
        assert!(TimerId(1) < TimerId(2));

        assert_eq!(TimerGeneration::ZERO, TimerGeneration(0));
        assert_eq!(TimerGeneration::default(), TimerGeneration::ZERO);
        assert_eq!(TimerGeneration::ZERO.get(), 0);
        assert_eq!(TimerGeneration(99).get(), 99);
        assert!(TimerGeneration(3) < TimerGeneration(4));
    }
}
