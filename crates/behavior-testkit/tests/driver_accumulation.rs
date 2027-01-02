//! Driver-level lossless accumulation: `drive` appends every transition's
//! effect into the trace via `SendEffects::append`. For composed behaviors
//! the sends use named products; this is where "send order and wrapper
//! preservation are lossless under composition" (contract #3) is enforced at
//! the trace level. It also checks the `SendEffects` monoid law itself.

use core::future::{Future, poll_fn};
use core::pin::pin;
use core::task::Poll;
use std::time::{Duration, Instant};

use behavior_actors::{
    ObservePeer, OwnedScheduleAt, OwnedTimerElapsed, OwnedTimerScheduled, PeerObservationRejection,
    PeerStopped, ShutdownRequested, StashRoute, StopOnShutdown, TimerGeneration,
};

use behavior_core::{
    Acted, ActionItem, Actions, Creations, Delivery, EventLayer, Here, Inside, InterpretItem,
    InterpretSends, Interpretation, InterpretationProgress, ItemSettlement, MailAddr, Never,
    Recipient, SendEffects, SettledItem, Step, User,
};
use behavior_testkit::{DriveDisposition, Mailbox, drive};
use proptest::collection::vec;
use proptest::prelude::{ProptestConfig, any};
use proptest::{prop_assert_eq, proptest};

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 128,
        ..ProptestConfig::default()
    })]

    #[test]
    fn send_effect_accumulation_has_identity_and_associativity(
        a in vec(any::<u8>(), 0..32),
        b in vec(any::<u8>(), 0..32),
        c in vec(any::<u8>(), 0..32),
    ) {
        let mut left_id = Vec::empty();
        SendEffects::append(&mut left_id, a.clone());
        prop_assert_eq!(&left_id, &a);
        let mut right_id = a.clone();
        SendEffects::append(&mut right_id, Vec::empty());
        prop_assert_eq!(&right_id, &a);

        let mut left_assoc = a.clone();
        SendEffects::append(&mut left_assoc, b.clone());
        SendEffects::append(&mut left_assoc, c.clone());
        let mut mid = b.clone();
        SendEffects::append(&mut mid, c.clone());
        let mut right_assoc = a.clone();
        SendEffects::append(&mut right_assoc, mid);
        prop_assert_eq!(&left_assoc, &right_assoc);
    }
}

struct EchoingApplication {
    seen: Vec<u64>,
}

#[behavior_core::behavior(addr = MailAddr, message = u64, sends = Vec<Delivery<behavior_testkit::TestRecipient<u64>>>, births = behavior_core::NoBirths, error = Never)]
impl EchoingApplication {
    fn receive(
        &mut self,
        _from: MailAddr,
        message: u64,
    ) -> Acted<
        MailAddr,
        Never,
        Vec<Delivery<behavior_testkit::TestRecipient<u64>>>,
        behavior_core::NoBirths,
        Never,
    > {
        self.seen.push(message);
        Ok(Actions::send(vec![Delivery::new(
            Recipient::global(MailAddr(0)),
            message,
        )]))
    }
}

type FullStackEvent =
    EventLayer<OwnedTimerElapsed, EventLayer<ShutdownRequested, User<MailAddr, u64>>>;
type PeerObservationEvent =
    EventLayer<OwnedTimerElapsed, EventLayer<PeerStopped<MailAddr>, User<MailAddr, u64>>>;

#[derive(Debug, PartialEq, Eq)]
enum FullStackRuntimeEffect {
    EchoDeliveryAccepted(u64),
    TimerScheduleAccepted(OwnedScheduleAt),
}

struct FullStackRuntime {
    effects: Vec<FullStackRuntimeEffect>,
}

impl
    InterpretItem<
        Delivery<behavior_testkit::TestRecipient<u64>>,
        FullStackEvent,
        Inside<Inside<Here>>,
    > for FullStackRuntime
{
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<Delivery<behavior_testkit::TestRecipient<u64>>>,
        received: &'a mut Option<
            <Delivery<behavior_testkit::TestRecipient<u64>> as ActionItem>::Reply,
        >,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        Delivery<behavior_testkit::TestRecipient<u64>>: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            let Some(delivery) = input.take() else {
                return;
            };
            let producer = {
                async move {
                    self.effects
                        .push(FullStackRuntimeEffect::EchoDeliveryAccepted(
                            delivery.message,
                        ));
                    ItemSettlement::Accepted(())
                }
            };
            let mut producer = pin!(producer);
            poll_fn(|context| match producer.as_mut().poll(context) {
                Poll::Ready(settlement) => {
                    *received = Some(settlement);
                    Poll::Ready(())
                }
                Poll::Pending => Poll::Pending,
            })
            .await;
        }
    }
}

impl InterpretItem<OwnedScheduleAt, FullStackEvent, Here> for FullStackRuntime {
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<OwnedScheduleAt>,
        received: &'a mut Option<<OwnedScheduleAt as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        OwnedScheduleAt: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            let Some(schedule) = input.take() else {
                return;
            };
            let producer = {
                async move {
                    self.effects
                        .push(FullStackRuntimeEffect::TimerScheduleAccepted(schedule));
                    ItemSettlement::Accepted(OwnedTimerScheduled {
                        id: schedule.id,
                        generation: schedule.generation,
                    })
                }
            };
            let mut producer = pin!(producer);
            poll_fn(|context| match producer.as_mut().poll(context) {
                Poll::Ready(settlement) => {
                    *received = Some(settlement);
                    Poll::Ready(())
                }
                Poll::Pending => Poll::Pending,
            })
            .await;
        }
    }
}

struct UnknownPeerRuntime;

impl InterpretItem<ObservePeer<MailAddr>, PeerObservationEvent, Inside<Here>>
    for UnknownPeerRuntime
{
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<ObservePeer<MailAddr>>,
        received: &'a mut Option<<ObservePeer<MailAddr> as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        ObservePeer<MailAddr>: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            let Some(observation) = input.take() else {
                return;
            };
            let producer = {
                async move {
                    ItemSettlement::Rejected {
                        item: observation,
                        reason: PeerObservationRejection::UnknownAddress,
                    }
                }
            };
            let mut producer = pin!(producer);
            poll_fn(|context| match producer.as_mut().poll(context) {
                Poll::Ready(settlement) => {
                    *received = Some(settlement);
                    Poll::Ready(())
                }
                Poll::Pending => Poll::Pending,
            })
            .await;
        }
    }
}

#[tokio::test]
async fn driver_full_stack_mixed_lanes_stop_on_shutdown() {
    let due = Instant::now() + Duration::from_secs(1);
    let behavior = behavior_actors::Deadline::new(
        StopOnShutdown::new(behavior_actors::UnlimitedStash::new(
            EchoingApplication { seen: Vec::new() },
            |_, message| match message % 3 {
                2 => StashRoute::Stash,
                _ => StashRoute::Deliver,
            },
        )),
        Some(due),
        |_| Step::Continue,
    );
    let mut mailbox = Mailbox::new([
        EventLayer::Inner(EventLayer::Inner(User::new(MailAddr(9), 1))),
        EventLayer::Inner(EventLayer::Inner(User::new(MailAddr(9), 5))),
        EventLayer::Owned(OwnedTimerElapsed::new(TimerGeneration(0))),
        EventLayer::Inner(EventLayer::Owned(ShutdownRequested)),
        EventLayer::Inner(EventLayer::Inner(User::new(MailAddr(9), 7))),
    ]);
    let trace = drive(behavior, &mut mailbox).unwrap();

    assert_eq!(trace.transitions, 5);
    assert_eq!(trace.pending, 1);
    assert!(matches!(
        trace.disposition,
        DriveDisposition::BehaviorStopped(behavior_core::Stopped)
    ));

    let mut runtime = FullStackRuntime {
        effects: Vec::new(),
    };
    let interpreted = {
        let mut progress = Some(InterpretationProgress::Original(trace.sends));
        <_ as InterpretSends<_, FullStackEvent, Here>>::interpret(&mut progress, &mut runtime)
            .await;
        let Some(InterpretationProgress::Completed(settlement)) = progress else {
            panic!("the recorded effect product must return its exact complete settlement");
        };
        settlement
    };
    assert!(matches!(interpreted, Interpretation::Complete(_)));
    assert_eq!(
        runtime.effects,
        [
            FullStackRuntimeEffect::EchoDeliveryAccepted(1),
            FullStackRuntimeEffect::TimerScheduleAccepted(OwnedScheduleAt::new(
                TimerGeneration(0),
                due
            )),
        ]
    );
}

#[tokio::test]
async fn unknown_peer_observation_returns_the_complete_request() {
    let peer = MailAddr(404);
    let observations = behavior_core::InterpreterRequests::one(ObservePeer::new(peer));
    let mut runtime = UnknownPeerRuntime;

    let interpreted = {
        let mut progress = Some(InterpretationProgress::Original(observations));
        <_ as InterpretSends<_, PeerObservationEvent, Inside<Here>>>::interpret(
            &mut progress,
            &mut runtime,
        )
        .await;
        let Some(InterpretationProgress::Completed(settlement)) = progress else {
            panic!("the recorded effect product must return its exact complete settlement");
        };
        settlement
    };
    let Interpretation::Complete(settlements) = interpreted else {
        panic!("expected a complete logical-peer observation rejection");
    };
    let [SettledItem::Attempted(ItemSettlement::Rejected { item, reason })] =
        settlements.as_slice()
    else {
        panic!("expected exactly one attempted logical-peer observation rejection");
    };

    assert_eq!(item.peer, peer);
    assert_eq!(*reason, PeerObservationRejection::UnknownAddress);
}

#[tokio::test]
#[allow(
    clippy::type_complexity,
    reason = "the fixture exposes the complete typed effect surface"
)]
async fn macro_defined_behavior_drives_like_a_base() {
    struct FnRecorder {
        seen: Vec<u64>,
    }

    #[behavior_core::behavior(addr = MailAddr, message = u64, sends = Vec<Delivery<behavior_testkit::TestRecipient<u64>>>, births = behavior_core::NoBirths, error = Never)]
    impl FnRecorder {
        fn receive(
            &mut self,
            _from: MailAddr,
            message: u64,
        ) -> Acted<
            MailAddr,
            Never,
            Vec<Delivery<behavior_testkit::TestRecipient<u64>>>,
            behavior_core::NoBirths,
            Never,
        > {
            self.seen.push(message);
            Ok(Actions {
                sends: vec![Delivery::new(Recipient::global(MailAddr(0)), message)],
                creates: Creations::empty(),
                become_: if message == 9 {
                    Step::Stop(behavior_core::Stopped)
                } else {
                    Step::Continue
                },
            })
        }
    }

    let behavior = FnRecorder { seen: Vec::new() };
    let mut mailbox = Mailbox::new([
        User::new(MailAddr(1), 3),
        User::new(MailAddr(2), 9),
        User::new(MailAddr(3), 5),
    ]);
    let trace = drive(behavior, &mut mailbox).unwrap();

    assert_eq!(trace.transitions, 3);
    assert_eq!(trace.pending, 1);
    assert!(matches!(
        trace.disposition,
        DriveDisposition::BehaviorStopped(behavior_core::Stopped)
    ));
    let echoes: Vec<u64> = trace.sends.iter().map(|d| d.message).collect();
    assert_eq!(echoes, [3, 9]);
    assert_eq!(trace.behavior.definition().seen, [3, 9]);
}

#[tokio::test]
async fn driver_stash_stop_preserves_held_and_stops() {
    struct StopOnZero {
        seen: Vec<(MailAddr, u64)>,
    }
    #[behavior_core::behavior(addr = MailAddr, message = u64, sends = Vec<Delivery<behavior_testkit::TestRecipient<u64>>>, births = behavior_core::NoBirths, error = Never)]
    impl StopOnZero {
        fn receive(
            &mut self,
            from: MailAddr,
            message: u64,
        ) -> Acted<
            MailAddr,
            Never,
            Vec<Delivery<behavior_testkit::TestRecipient<u64>>>,
            behavior_core::NoBirths,
            Never,
        > {
            self.seen.push((from, message));
            Ok(Actions {
                sends: Vec::new(),
                creates: Creations::empty(),
                become_: if message == 0 {
                    Step::Stop(behavior_core::Stopped)
                } else {
                    Step::Continue
                },
            })
        }
    }

    let behavior = behavior_actors::UnlimitedStash::new(
        StopOnZero { seen: Vec::new() },
        |_, message: &u64| match message {
            0 => StashRoute::Release,
            _ => StashRoute::Stash,
        },
    );
    let mut mailbox = Mailbox::new([User::new(MailAddr(1), 5), User::new(MailAddr(9), 0)]);
    let trace = drive(behavior, &mut mailbox).unwrap();

    assert_eq!(trace.transitions, 3);
    assert_eq!(trace.pending, 0);
    assert!(matches!(
        trace.disposition,
        DriveDisposition::BehaviorStopped(behavior_core::Stopped)
    ));
    assert_eq!(trace.behavior.definition().held(), 1);
    assert_eq!(trace.behavior.base().seen, [(MailAddr(9), 0)]);
}
