//! Pure time domains and behavior adapters.
//!
//! Ordinary OneShot, Periodic, Deadline and ReceiveTimeout wrappers own their
//! exact event ingress and generation; callers supply no timer name. Explicit
//! named requests share an actor-wide replacement namespace, even across
//! different event ports. This is deliberate Bombay composition policy. Both
//! forms remain pure requests interpreted by the actor's local clock service.

use std::time::Instant;

use behavior::{Actions, Behavior};

use crate::TimerGeneration;

mod deadline;
mod one_shot;
mod periodic;
mod receive_timeout;

pub use deadline::{Deadline, DeadlineReaction};
pub use one_shot::OneShot;
pub use periodic::Periodic;
pub use receive_timeout::ReceiveTimeout;

/// A timer template owns one elapsed-timer lane in front of the complete event
/// algebra of the behavior it wraps.
pub type TimedEvent<E> = behavior::EventLayer<crate::TimerElapsed, E>;

/// Infallible reaction that may use every action capability of the wrapped behavior.
pub type TimedReaction<B> = fn(
    &mut B,
) -> Actions<
    behavior::BehaviorAddr<B>,
    <B as Behavior>::Ph,
    <B as Behavior>::Sends,
    <B as Behavior>::Birth,
>;

/// Whether one timer arrival consumed the currently armed schedule.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TimerAdmission {
    /// The arrival matched and consumed the current schedule.
    Accepted,
    /// The arrival did not match an armed schedule.
    Ignored,
}

/// Lifecycle of a re-armable generation-tagged timer.
enum TimerLease {
    NeverIssued,
    Armed(TimerGeneration),
    Idle(TimerGeneration),
    Exhausted,
}

impl TimerLease {
    const fn new() -> Self {
        Self::NeverIssued
    }

    #[cfg(test)]
    const fn idle(generation: TimerGeneration) -> Self {
        Self::Idle(generation)
    }

    fn arm(&mut self) -> Option<TimerGeneration> {
        let generation = match *self {
            Self::NeverIssued => TimerGeneration(0),
            Self::Armed(TimerGeneration(previous)) | Self::Idle(TimerGeneration(previous)) => {
                let Some(next) = previous.checked_add(1) else {
                    *self = Self::Exhausted;
                    return None;
                };
                TimerGeneration(next)
            }
            Self::Exhausted => return None,
        };
        *self = Self::Armed(generation);
        Some(generation)
    }

    fn accept(&mut self, generation: TimerGeneration) -> TimerAdmission {
        match *self {
            Self::Armed(live) if live == generation => {
                *self = Self::Idle(live);
                TimerAdmission::Accepted
            }
            Self::NeverIssued | Self::Armed(_) | Self::Idle(_) | Self::Exhausted => {
                TimerAdmission::Ignored
            }
        }
    }

    fn disarm(&mut self) {
        if let Self::Armed(generation) = *self {
            *self = Self::Idle(generation);
        }
    }

    #[cfg(test)]
    const fn live(&self) -> Option<TimerGeneration> {
        match self {
            Self::Armed(generation) => Some(*generation),
            Self::NeverIssued | Self::Idle(_) | Self::Exhausted => None,
        }
    }
}

/// Lifecycle of a one-shot absolute schedule.
enum OneShotSchedule {
    Unscheduled,
    Scheduled {
        generation: TimerGeneration,
        at: Instant,
    },
}

impl OneShotSchedule {
    fn new(at: Option<Instant>) -> Self {
        at.map_or(Self::Unscheduled, |at| Self::Scheduled {
            generation: TimerGeneration(0),
            at,
        })
    }

    const fn request(&self) -> Option<(TimerGeneration, Instant)> {
        match self {
            Self::Unscheduled => None,
            Self::Scheduled { generation, at } => Some((*generation, *at)),
        }
    }

    fn accept(&mut self, generation: TimerGeneration) -> TimerAdmission {
        match self {
            Self::Scheduled {
                generation: expected_generation,
                ..
            } if *expected_generation == generation => {
                *self = Self::Unscheduled;
                TimerAdmission::Accepted
            }
            Self::Unscheduled | Self::Scheduled { .. } => TimerAdmission::Ignored,
        }
    }

    fn cancel(&mut self) {
        *self = Self::Unscheduled;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consumed_generation_cannot_fire_twice() {
        let mut lease = TimerLease::new();
        let generation = lease.arm().unwrap();
        let first = lease.accept(generation);
        let duplicate = lease.accept(generation);
        assert_eq!(first, TimerAdmission::Accepted);
        assert_eq!(duplicate, TimerAdmission::Ignored);
    }

    #[test]
    fn cancelling_a_schedule_removes_its_request_and_prevents_acceptance() {
        let now = Instant::now();
        let mut schedule = OneShotSchedule::new(Some(now));
        assert_eq!(schedule.request(), Some((TimerGeneration(0), now)));
        schedule.cancel();
        assert_eq!(schedule.request(), None);
        let cancelled = schedule.accept(TimerGeneration(0));
        assert_eq!(cancelled, TimerAdmission::Ignored);
    }

    #[test]
    fn foreign_generations_leave_the_current_deadline_available() {
        let now = Instant::now();
        let mut schedule = OneShotSchedule::new(Some(now));
        let foreign_generation = schedule.accept(TimerGeneration(1));
        assert_eq!(foreign_generation, TimerAdmission::Ignored);
        assert_eq!(schedule.request(), Some((TimerGeneration(0), now)));
        let accepted = schedule.accept(TimerGeneration(0));
        let duplicate = schedule.accept(TimerGeneration(0));
        assert_eq!(accepted, TimerAdmission::Accepted);
        assert_eq!(duplicate, TimerAdmission::Ignored);
        assert_eq!(schedule.request(), None);
    }
}
