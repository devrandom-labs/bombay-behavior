//! Independent timer-generation model for the stateful timing catalogue.

use std::time::Duration;

use behavior_actors::{
    Activate as _, Lease, LeaseMessage, LeaseOutcome, LeaseRejection, LeaseRequest, LeaseState,
    TimerElapsed, TimerGeneration, TimerId,
};

use behavior_core::{Actions, Behavior, BehaviorActed, MailAddr, Never, NoBirths, Recipient, User};
use proptest::collection::vec;
use proptest::prelude::*;

struct Reply;
impl behavior_core::Protocol for Reply {
    type Addr = MailAddr;
    type Msg = LeaseOutcome<u8>;
}
impl Behavior for Reply {
    type Protocol = Self;
    type Event = User<MailAddr, LeaseOutcome<u8>>;
    type Sends = Vec<Never>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;
    fn transition(&mut self, _: behavior_core::ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

type Subject = Lease<MailAddr, u8, Recipient<Reply>>;

#[derive(Clone, Copy, Debug)]
enum ElapsedTimer {
    Armed,
    Foreign,
}

#[derive(Clone, Copy, Debug)]
enum LeaseOperation {
    Acquire { holder: u8 },
    Renew { holder: u8, observed: u64 },
    Release { holder: u8, observed: u64 },
    Elapsed { observed: u64, timer: ElapsedTimer },
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 512, max_shrink_iters: 100_000, ..ProptestConfig::default() })]

    #[test]
    fn lease_matches_exclusive_generation_ownership_after_every_event(
        operations in vec(prop_oneof![
            (0_u8..5).prop_map(|holder| LeaseOperation::Acquire { holder }),
            (0_u8..5, 0_u64..24).prop_map(|(holder, observed)| LeaseOperation::Renew { holder, observed }),
            (0_u8..5, 0_u64..24).prop_map(|(holder, observed)| LeaseOperation::Release { holder, observed }),
            (0_u64..24, prop_oneof![Just(ElapsedTimer::Armed), Just(ElapsedTimer::Foreign)])
                .prop_map(|(observed, timer)| LeaseOperation::Elapsed { observed, timer }),
        ], 0..220),
    ) {
        let timer = TimerId(7);
        let mut actual = Subject::new(timer).initialize().unwrap().behavior;
        let mut held: Option<(u8, u64)> = None;
        let mut next = 0_u64;
        let reply = Recipient::global(MailAddr(1));

        for operation in operations {
            let duration = Duration::from_nanos(1);
            let actions = match operation {
                LeaseOperation::Acquire { holder } => actual.receive(MailAddr(9), LeaseMessage::Acquire {
                    holder, duration, reply_to: reply,
                }).unwrap(),
                LeaseOperation::Renew { holder, observed } => actual.receive(MailAddr(9), LeaseMessage::Renew {
                    holder, generation: TimerGeneration(observed),
                    duration, reply_to: reply,
                }).unwrap(),
                LeaseOperation::Release { holder, observed } => actual.receive(MailAddr(9), LeaseMessage::Release {
                    holder, generation: TimerGeneration(observed), reply_to: reply,
                }).unwrap(),
                LeaseOperation::Elapsed { observed, timer: source } => actual.on(TimerElapsed::new(
                    match source {
                        ElapsedTimer::Armed => timer,
                        ElapsedTimer::Foreign => TimerId(8),
                    },
                    TimerGeneration(observed),
                )).unwrap(),
            };

            match operation {
                LeaseOperation::Acquire { holder } => match held {
                    Some((current, _)) => {
                        prop_assert_eq!(&actions.sends.outcomes[0].message,
                            &LeaseOutcome::Rejected {
                                request: LeaseRequest::Acquire { holder, duration },
                                reason: LeaseRejection::Occupied { current },
                            });
                        prop_assert!(actions.sends.schedules.is_empty());
                    }
                    None => {
                        let generation = next;
                        next += 1;
                        held = Some((holder, generation));
                        prop_assert_eq!(&actions.sends.outcomes[0].message,
                            &LeaseOutcome::Acquired { holder, generation: TimerGeneration(generation) });
                        prop_assert_eq!(actions.sends.schedules.as_slice()[0].generation, TimerGeneration(generation));
                    }
                },
                LeaseOperation::Renew { holder, observed } => match held {
                    None => prop_assert_eq!(&actions.sends.outcomes[0].message,
                        &LeaseOutcome::Rejected {
                            request: LeaseRequest::Renew { holder, generation: TimerGeneration(observed), duration },
                            reason: LeaseRejection::Vacant,
                        }),
                    Some((current, _)) if current != holder => prop_assert_eq!(&actions.sends.outcomes[0].message,
                        &LeaseOutcome::Rejected {
                            request: LeaseRequest::Renew { holder, generation: TimerGeneration(observed), duration },
                            reason: LeaseRejection::WrongHolder { current },
                        }),
                    Some((_, generation)) if generation != observed => prop_assert_eq!(&actions.sends.outcomes[0].message,
                        &LeaseOutcome::Rejected {
                            request: LeaseRequest::Renew { holder, generation: TimerGeneration(observed), duration },
                            reason: LeaseRejection::StaleGeneration {
                                observed: TimerGeneration(observed), current: TimerGeneration(generation),
                            },
                        }),
                    Some(_) => {
                        let generation = next;
                        next += 1;
                        held = Some((holder, generation));
                        prop_assert_eq!(&actions.sends.outcomes[0].message,
                            &LeaseOutcome::Renewed { holder, generation: TimerGeneration(generation) });
                        prop_assert_eq!(actions.sends.schedules.as_slice()[0].generation, TimerGeneration(generation));
                    }
                },
                LeaseOperation::Release { holder, observed } => match held {
                    None => prop_assert_eq!(&actions.sends.outcomes[0].message,
                        &LeaseOutcome::Rejected {
                            request: LeaseRequest::Release { holder, generation: TimerGeneration(observed) },
                            reason: LeaseRejection::Vacant,
                        }),
                    Some((current, _)) if current != holder => prop_assert_eq!(&actions.sends.outcomes[0].message,
                        &LeaseOutcome::Rejected {
                            request: LeaseRequest::Release { holder, generation: TimerGeneration(observed) },
                            reason: LeaseRejection::WrongHolder { current },
                        }),
                    Some((_, generation)) if generation != observed => prop_assert_eq!(&actions.sends.outcomes[0].message,
                        &LeaseOutcome::Rejected {
                            request: LeaseRequest::Release { holder, generation: TimerGeneration(observed) },
                            reason: LeaseRejection::StaleGeneration {
                                observed: TimerGeneration(observed), current: TimerGeneration(generation),
                            },
                        }),
                    Some((current, generation)) => {
                        held = None;
                        prop_assert_eq!(&actions.sends.outcomes[0].message,
                            &LeaseOutcome::Released { holder: current, generation: TimerGeneration(generation) });
                    }
                },
                LeaseOperation::Elapsed { observed, timer: source } => match (held, source) {
                    (Some((current, generation)), ElapsedTimer::Armed) if observed == generation => {
                        held = None;
                        prop_assert_eq!(&actions.sends.outcomes[0].message,
                            &LeaseOutcome::Expired { holder: current, generation: TimerGeneration(generation) });
                    }
                    _ => {
                        prop_assert!(actions.sends.outcomes.is_empty());
                        prop_assert!(actions.sends.schedules.is_empty());
                    }
                },
            }

            match (actual.definition().state(), held) {
                (LeaseState::Vacant { .. }, None) => {}
                (LeaseState::Held { holder: actual_holder, generation, .. }, Some((modeled_holder, modeled_generation))) => {
                    prop_assert_eq!(*actual_holder, modeled_holder);
                    prop_assert_eq!(*generation, TimerGeneration(modeled_generation));
                }
                _ => prop_assert!(false, "lease state diverged from independent model"),
            }
        }
    }
}
