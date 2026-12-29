//! The publish/subscribe hub against bounded subscriber mailboxes.
//!
//! These tests close the loop that owner tests cut: every publication is
//! interpreted by the model of [`Offers`] and its settlement returns to the
//! hub.

use core::num::{NonZeroU32, NonZeroUsize};

use behavior_actors::{
    Activate as _, Active, OfferedPublication, PubSub, PubSubLifecycle, PubSubLimits,
    PubSubMessage, PubSubOutcome, Publication, SlowSubscriber,
};
use behavior_core::{
    Behavior, EventIngress, MessageProtocol, Offers, Recipient, ReplyRoute, UserEvent,
};
use behavior_testkit::offers::{BoundedAddr, BoundedInbox, MailboxSpace};
use proptest::prelude::*;

type Feed = MessageProtocol<BoundedAddr, Publication<u8, u32>>;
type Answer = MessageProtocol<BoundedAddr, PubSubOutcome<u8, u32>>;
type Notice = MessageProtocol<BoundedAddr, PubSubLifecycle<u8, BoundedAddr>>;
type Hub = PubSub<u8, Feed, Recipient<Answer>, Recipient<Notice>>;

const HUB_CLIENT: BoundedAddr = BoundedAddr(100);

struct Exchange {
    hub: Active<Hub>,
    space: MailboxSpace<Feed>,
    outcomes: Vec<PubSubOutcome<u8, u32>>,
    lifecycle: Vec<PubSubLifecycle<u8, BoundedAddr>>,
}

impl Exchange {
    fn new(slow_subscriber: SlowSubscriber) -> Self {
        let hub = PubSub::new(PubSubLimits {
            slow_subscriber,
            ..PubSubLimits::standard()
        })
        .publish_lifecycle(Recipient::global(HUB_CLIENT))
        .initialize()
        .unwrap_or_else(|never| match never {})
        .behavior;
        Self {
            hub,
            space: MailboxSpace::default(),
            outcomes: Vec::new(),
            lifecycle: Vec::new(),
        }
    }

    /// Run one event and every settlement it causes.
    fn run(&mut self, event: <Hub as Behavior>::Event) {
        let mut pending = vec![event];
        while let Some(event) = pending.pop() {
            let sends = self
                .hub
                .transition(event)
                .unwrap_or_else(|never| match never {})
                .sends;
            self.outcomes
                .extend(sends.outcomes.into_iter().map(|answer| answer.message));
            self.lifecycle
                .extend(sends.lifecycle.into_iter().map(|notice| notice.message));
            pending.extend(self.space.settle(sends.publications).into_iter().map(
                <<Hub as Behavior>::Event as EventIngress<
                    Offers<Feed, OfferedPublication<u8>>,
                    _,
                >>::ingress,
            ));
        }
    }

    fn command(&mut self, message: PubSubMessage<u8, u32, Feed, Recipient<Answer>>) {
        self.run(UserEvent::user(HUB_CLIENT, message));
    }

    fn subscribe(&mut self, topic: u8, subscriber: ReplyRoute<Feed>) {
        self.command(PubSubMessage::Subscribe {
            topic,
            subscriber,
            reply_to: Recipient::global(HUB_CLIENT),
        });
    }

    fn publish(&mut self, topic: u8, value: u32) {
        self.command(PubSubMessage::Publish {
            topic,
            value,
            reply_to: Recipient::global(HUB_CLIENT),
        });
    }

    fn subscribers(&self, topic: u8) -> Vec<BoundedAddr> {
        self.hub.definition().subscribers(&topic).collect()
    }
}

fn evict_after(refusals: u32) -> SlowSubscriber {
    SlowSubscriber::EvictAfter(NonZeroU32::new(refusals).expect("test limit is positive"))
}

fn received(inbox: &BoundedInbox<Feed>) -> Vec<(u64, u32)> {
    inbox
        .receive()
        .into_iter()
        .map(|publication| (publication.ordinal.get(), publication.value))
        .collect()
}

#[test]
fn full_subscriber_sees_one_gap_and_never_delays_others() {
    let mut exchange = Exchange::new(SlowSubscriber::Skip);
    let slow = exchange.space.install(BoundedAddr(1), 1);
    let quick = exchange.space.install(BoundedAddr(2), 8);
    for address in [1, 2] {
        exchange.subscribe(
            0,
            ReplyRoute::Logical(Recipient::global(BoundedAddr(address))),
        );
    }
    exchange.publish(0, 10);
    exchange.publish(0, 11);
    assert_eq!(received(&slow), [(1, 10)]);
    exchange.publish(0, 12);
    assert_eq!(received(&slow), [(3, 12)]);
    assert_eq!(received(&quick), [(1, 10), (2, 11), (3, 12)]);
    assert!(exchange.lifecycle.is_empty());
}

#[test]
fn stalled_subscriber_is_evicted_and_closed_subscriber_is_pruned() {
    let mut exchange = Exchange::new(evict_after(2));
    let stalled = exchange.space.install(BoundedAddr(1), 0);
    let closing = exchange.space.install(BoundedAddr(2), 8);
    for address in [1, 2] {
        exchange.subscribe(
            0,
            ReplyRoute::Logical(Recipient::global(BoundedAddr(address))),
        );
    }
    exchange.publish(0, 10);
    assert_eq!(exchange.subscribers(0), [BoundedAddr(1), BoundedAddr(2)]);
    closing.close();
    exchange.publish(0, 11);
    assert!(exchange.subscribers(0).is_empty());
    assert_eq!(exchange.lifecycle.len(), 2);
    assert!(matches!(
        exchange.lifecycle[0],
        PubSubLifecycle::Evicted { topic: 0, subscriber: BoundedAddr(1), consecutive_refusals, .. }
            if consecutive_refusals.get() == 2
    ));
    assert_eq!(
        exchange.lifecycle[1],
        PubSubLifecycle::Pruned {
            subscriber: BoundedAddr(2),
            reason: behavior_actors::PruneReason::ClosedRecipient,
        }
    );
    exchange.publish(0, 12);
    let observed = exchange.outcomes.pop();
    assert_eq!(
        observed,
        Some(PubSubOutcome::NoSubscribers {
            topic: 0,
            value: 12
        })
    );
    assert_eq!(received(&closing), [(1, 10)]);
    assert!(received(&stalled).is_empty());
}

#[test]
fn established_subscriber_is_offered_without_a_lookup() {
    let mut exchange = Exchange::new(SlowSubscriber::Skip);
    // Nothing is installed at the address: only the endpoint can admit.
    let (exact, inbox) = MailboxSpace::mailbox(BoundedAddr(1), 8);
    exchange.subscribe(0, ReplyRoute::Established(exact));
    exchange.subscribe(1, ReplyRoute::Logical(Recipient::global(BoundedAddr(2))));
    exchange.publish(0, 10);
    exchange.publish(1, 11);
    assert_eq!(received(&inbox), [(1, 10)]);
    assert_eq!(
        exchange.lifecycle,
        [PubSubLifecycle::Pruned {
            subscriber: BoundedAddr(2),
            reason: behavior_actors::PruneReason::UnknownAddress,
        }]
    );
}

#[test]
fn eviction_releases_the_subscriber_mailbox() {
    let mut exchange = Exchange::new(evict_after(1));
    let (exact, inbox) = MailboxSpace::mailbox(BoundedAddr(1), 0);
    exchange.subscribe(0, ReplyRoute::Established(exact));
    exchange.publish(0, 10);
    assert_eq!(exchange.lifecycle.len(), 1);
    assert_eq!(inbox.holders(), 0);
}

proptest! {
    /// Whatever the subscribers' pace, each receives an increasing subsequence
    /// whose missing ordinals are exactly its refusals, and every publication
    /// is answered once.
    #[test]
    fn ordinal_gaps_equal_the_refused_offers(
        slots in proptest::collection::vec(0_usize..4, 1..5),
        steps in proptest::collection::vec((any::<bool>(), 0_usize..5), 0..80),
    ) {
        let mut exchange = Exchange::new(SlowSubscriber::Skip);
        let inboxes: Vec<_> = (0..)
            .map(BoundedAddr)
            .zip(&slots)
            .map(|(address, slots)| (exchange.space.install(address, *slots), *slots))
            .collect();
        for (address, _) in (0..).map(BoundedAddr).zip(&slots) {
            exchange.subscribe(0, ReplyRoute::Logical(Recipient::global(address)));
        }
        let mut queued = vec![Vec::new(); slots.len()];
        let mut published = 0_u32;
        for (publishes, drained) in steps {
            if publishes {
                published += 1;
                exchange.publish(0, published);
                for (queue, slots) in queued.iter_mut().zip(&slots) {
                    if queue.len() < *slots {
                        queue.push((u64::from(published), published));
                    }
                }
            } else if let Some((inbox, _)) = inboxes.get(drained) {
                let observed = core::mem::take(&mut queued[drained]);
                prop_assert_eq!(received(inbox), observed);
            }
        }
        for ((inbox, _), expected) in inboxes.iter().zip(queued) {
            prop_assert_eq!(received(inbox), expected);
        }
        prop_assert_eq!(
            exchange
                .outcomes
                .iter()
                .filter(|outcome| matches!(
                    outcome,
                    PubSubOutcome::Offered { subscribers, .. }
                        if *subscribers == NonZeroUsize::new(slots.len())
                            .expect("at least one subscriber")
                ))
                .count(),
            usize::try_from(published).expect("test count fits"),
        );
    }
}
