//! Actor-graph retirement policy shared by atomic actor owners.

use core::time::Duration;

use behavior::{ActionItemResult, ItemSettlement, SettledItem};

use crate::{ScheduleAfter, TimerElapsed, TimerGeneration, TimerId};

use super::schedule::ScheduleKey;

/// Actor-graph retirement policy after aggregate shutdown.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ActorDrainPolicy {
    /// Wait until every owned actor has retired.
    #[default]
    WaitForActorGraph,
    /// Force-transfer unresolved actor ownership after this duration.
    RetireActorGraphAfter {
        /// Duration from drain start to forced actor retirement.
        deadline: Duration,
    },
}

pub(super) enum ShutdownDeadline {
    Unlimited,
    Scheduling(ScheduleKey),
    Waiting(ScheduleKey),
    NotScheduled(ActionItemResult<ScheduleAfter>),
    Elapsed(TimerElapsed),
}

impl ShutdownDeadline {
    const KEY: ScheduleKey = ScheduleKey::new(TimerId(0), TimerGeneration(0));

    pub(super) fn begin(policy: ActorDrainPolicy) -> (Self, Option<ScheduleAfter>) {
        match policy {
            ActorDrainPolicy::WaitForActorGraph => (Self::Unlimited, None),
            ActorDrainPolicy::RetireActorGraphAfter { deadline } => {
                (Self::Scheduling(Self::KEY), Some(Self::KEY.after(deadline)))
            }
        }
    }

    pub(super) fn accept_schedule(
        &mut self,
        input: ActionItemResult<ScheduleAfter>,
    ) -> Result<(), ActionItemResult<ScheduleAfter>> {
        let Self::Scheduling(expected) = self else {
            return Err(input);
        };
        let expected = *expected;
        let input = match expected.admit_result(input) {
            Ok(input) => input,
            Err(input) => return Err(input),
        };
        match input {
            SettledItem::Attempted(ItemSettlement::Accepted(_)) => {
                *self = Self::Waiting(expected);
                Ok(())
            }
            SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
                match prerequisite {}
            }
            input @ (SettledItem::Attempted(
                ItemSettlement::Rejected { .. } | ItemSettlement::Corrupt { .. },
            )
            | SettledItem::Unattempted(_)) => {
                *self = Self::NotScheduled(input);
                Ok(())
            }
        }
    }

    pub(super) fn accept_elapsed(&mut self, elapsed: TimerElapsed) -> Result<(), TimerElapsed> {
        let Self::Waiting(expected) = self else {
            return Err(elapsed);
        };
        let expected = *expected;
        match expected.admit_elapsed(elapsed) {
            Ok(elapsed) => {
                *self = Self::Elapsed(elapsed);
                Ok(())
            }
            Err(elapsed) => Err(elapsed),
        }
    }
}

#[expect(
    dead_code,
    reason = "Bombay's retirement custodian receives the complete cause"
)]
pub(super) enum ForcedRetirementCause {
    WorkerShutdownIdsExhausted,
    DeadlineNotScheduled(ActionItemResult<ScheduleAfter>),
    DeadlineElapsed(TimerElapsed),
}

#[cfg(test)]
mod tests {
    use core::time::Duration;

    use behavior::{ItemSettlement, SettledItem};

    use super::{ActorDrainPolicy, ShutdownDeadline};
    use crate::{TimerElapsed, TimerGeneration, TimerId, TimerScheduled};

    #[test]
    fn actor_drain_policy_defaults_to_wait_for_actor_graph_and_is_root_exported() {
        let default_policy = ActorDrainPolicy::default();
        let root_default = crate::ActorDrainPolicy::default();
        assert_eq!(default_policy, ActorDrainPolicy::WaitForActorGraph);
        assert_eq!(root_default, ActorDrainPolicy::WaitForActorGraph);

        let (mut unlimited, no_schedule) = ShutdownDeadline::begin(ActorDrainPolicy::default());
        assert!(no_schedule.is_none());
        let foreign_elapsed = TimerElapsed::new(TimerId::ZERO, TimerGeneration::ZERO);
        let rejected_elapsed = unlimited.accept_elapsed(foreign_elapsed);
        assert_eq!(rejected_elapsed, Err(foreign_elapsed));

        let (mut timed, scheduled) =
            ShutdownDeadline::begin(ActorDrainPolicy::RetireActorGraphAfter {
                deadline: Duration::from_secs(2),
            });
        let request = scheduled.expect("bounded drain schedules one timer");
        let early_elapsed = timed.accept_elapsed(foreign_elapsed);
        assert_eq!(early_elapsed, Err(foreign_elapsed));

        let wrong_schedule = SettledItem::Attempted(ItemSettlement::Accepted(TimerScheduled {
            id: TimerId(9),
            generation: TimerGeneration::ZERO,
        }));
        let wrong_result = timed.accept_schedule(wrong_schedule);
        assert!(wrong_result.is_err());

        let exact_schedule = SettledItem::Attempted(ItemSettlement::Accepted(TimerScheduled {
            id: request.id,
            generation: request.generation,
        }));
        let accepted_schedule = timed.accept_schedule(exact_schedule);
        assert_eq!(accepted_schedule, Ok(()));

        let duplicate_schedule = SettledItem::Attempted(ItemSettlement::Accepted(TimerScheduled {
            id: request.id,
            generation: request.generation,
        }));
        let duplicate_result = timed.accept_schedule(duplicate_schedule);
        assert!(duplicate_result.is_err());

        let wrong_timer = TimerElapsed::new(TimerId(9), request.generation);
        let wrong_elapsed = timed.accept_elapsed(wrong_timer);
        assert_eq!(wrong_elapsed, Err(wrong_timer));

        let exact_timer = TimerElapsed::new(request.id, request.generation);
        let accepted_elapsed = timed.accept_elapsed(exact_timer);
        assert_eq!(accepted_elapsed, Ok(()));
    }
}
