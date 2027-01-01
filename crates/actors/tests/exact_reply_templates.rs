//! Compile-contract matrix for every customer-passing actor template.

mod installed_control;

use behavior::*;
use behavior_actors::*;
use core::marker::PhantomData;
use std::time::Instant;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct RuntimeAddr(u64);

impl Address for RuntimeAddr {
    type Nonce = u64;
}

struct Endpoint<P> {
    id: u64,
    protocol: PhantomData<fn() -> P>,
}

impl<P> Clone for Endpoint<P> {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            protocol: PhantomData,
        }
    }
}

impl<P> PartialEq for Endpoint<P> {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl<P> Eq for Endpoint<P> {}

impl<P> core::fmt::Debug for Endpoint<P> {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter.debug_tuple("Endpoint").field(&self.id).finish()
    }
}

impl EndpointAddress for RuntimeAddr {
    type Established<P>
        = Endpoint<P>
    where
        P: Protocol<Addr = Self>;

    type Installed<B>
        = installed_control::InstalledControl<B, Endpoint<B::Protocol>>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(installed: &Self::Installed<B>) -> Endpoint<B::Protocol>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>,
    {
        installed.endpoint().clone()
    }

    fn address<P>(endpoint: &Endpoint<P>) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        RuntimeAddr(endpoint.id)
    }
}

fn exact<P>(id: u64) -> EstablishedRecipient<P>
where
    P: Protocol<Addr = RuntimeAddr>,
{
    EstablishedRecipient::issued(Endpoint {
        id,
        protocol: PhantomData,
    })
}

struct Target;

impl Protocol for Target {
    type Addr = RuntimeAddr;
    type Msg = u8;
}

fn assert_behavior<B: Behavior>() {}

macro_rules! assert_both_routes {
    ($reply:ty, $exact:ty, $mixed:ty) => {{
        fn assert_reply<P: Protocol<Addr = RuntimeAddr>>() {}
        assert_reply::<$reply>();
        assert_behavior::<$exact>();
        assert_behavior::<$mixed>();
    }};
}

#[test]
fn every_non_owning_customer_seam_accepts_exact_and_mixed_capabilities() {
    type BreakerReply = MessageProtocol<RuntimeAddr, BreakerOutcome>;
    assert_both_routes!(
        BreakerReply,
        CircuitBreaker<RuntimeAddr, EstablishedRecipient<BreakerReply>>,
        CircuitBreaker<RuntimeAddr, ReplyRoute<BreakerReply>>
    );
    assert_both_routes!(
        BreakerReply,
        PartitionedCircuitBreaker<u8, RuntimeAddr, EstablishedRecipient<BreakerReply>>,
        PartitionedCircuitBreaker<u8, RuntimeAddr, ReplyRoute<BreakerReply>>
    );

    type RateReply = MessageProtocol<RuntimeAddr, RateLimiterOutcome<u8>>;
    assert_both_routes!(
        RateReply,
        RateLimiter<RuntimeAddr, u8, u8, Recipient<Target>, EstablishedRecipient<RateReply>>,
        RateLimiter<RuntimeAddr, u8, u8, Recipient<Target>, ReplyRoute<RateReply>>
    );

    type BatchSink = MessageProtocol<RuntimeAddr, Batch<u8, u8>>;
    type BatchReply = MessageProtocol<RuntimeAddr, BatcherOutcome<u8>>;
    assert_both_routes!(
        BatchReply,
        Batcher<u8, u8, EstablishedRecipient<BatchSink>, EstablishedRecipient<BatchReply>>,
        Batcher<u8, u8, ReplyRoute<BatchSink>, ReplyRoute<BatchReply>>
    );
}

#[test]
fn every_payload_and_membership_seam_accepts_exact_capabilities() {
    type RateReply = MessageProtocol<RuntimeAddr, RateLimiterOutcome<u8>>;
    assert_behavior::<
        RateLimiter<RuntimeAddr, u8, u8, EstablishedRecipient<Target>, Recipient<RateReply>>,
    >();

    type Feed = MessageProtocol<RuntimeAddr, Publication<u8, u8>>;
    type FeedReply = MessageProtocol<RuntimeAddr, PubSubOutcome<u8, u8>>;
    assert_both_routes!(
        FeedReply,
        PubSub<u8, Feed, EstablishedRecipient<FeedReply>>,
        PubSub<u8, Feed, ReplyRoute<FeedReply>>
    );
}

#[test]
fn exact_capabilities_survive_every_payload_and_membership_transition() {
    let sender = RuntimeAddr(90);
    let target = exact::<Target>(1);

    type RateReply = MessageProtocol<RuntimeAddr, RateLimiterOutcome<u8>>;
    let mut limiter = RateLimiter::<
        RuntimeAddr,
        u8,
        u8,
        EstablishedRecipient<Target>,
        Recipient<RateReply>,
    >::new(RatePolicy::standard())
    .initialize()
    .unwrap()
    .behavior;
    let admitted = limiter
        .receive(
            sender,
            RateLimiterMessage::Acquire {
                partition: 1,
                at: Instant::now(),
                value: 41,
                to: target.clone(),
                reply_to: Recipient::global(RuntimeAddr(11)),
            },
        )
        .unwrap();
    assert_eq!(admitted.sends.deliveries.len(), 1);
    assert_eq!(admitted.sends.deliveries[0].to, target);
    assert_eq!(admitted.sends.deliveries[0].message, 41);
    assert!(matches!(
        admitted.sends.outcomes[0].message,
        RateLimiterOutcome::Admitted
    ));

    type Feed = MessageProtocol<RuntimeAddr, Publication<u8, u8>>;
    type FeedReply = MessageProtocol<RuntimeAddr, PubSubOutcome<u8, u8>>;
    let subscriber = exact::<Feed>(31);
    let customer = exact::<FeedReply>(32);
    let mut pub_sub =
        PubSub::<u8, Feed, EstablishedRecipient<FeedReply>>::new(PubSubLimits::standard())
            .initialize()
            .unwrap()
            .behavior;
    let subscribed = pub_sub
        .receive(
            sender,
            PubSubMessage::Subscribe {
                topic: 7,
                subscriber: ReplyRoute::Established(subscriber.clone()),
                reply_to: customer.clone(),
            },
        )
        .unwrap();
    assert!(subscribed.creates.is_empty());
    assert_eq!(subscribed.become_, behavior::Step::Continue);
    assert!(subscribed.sends.publications.is_empty());
    assert_eq!(subscribed.sends.outcomes.len(), 1);
    assert_eq!(subscribed.sends.outcomes[0].to, customer);
    let published = pub_sub
        .receive(
            sender,
            PubSubMessage::Publish {
                topic: 7,
                value: 49,
                reply_to: customer,
            },
        )
        .unwrap();
    let [offers]: [_; 1] = published
        .sends
        .publications
        .into_items()
        .try_into()
        .unwrap_or_else(|_| panic!("one publication has one effect"));
    assert_eq!(offers.offers.len(), 1);
    let ReplyRoute::Established(offered) = &offers.offers[0].to else {
        panic!("an exact subscriber keeps its exact route");
    };
    assert_eq!(offered, &subscriber);
    assert_eq!(offers.offers[0].message.value, 49);
}
