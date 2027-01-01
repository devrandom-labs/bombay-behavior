//! Compile-time regression matrix for reply protocols that target their sender's root.

mod installed_control;

use core::num::NonZeroU32;
use core::time::Duration;

use behavior::*;
use behavior_actors::*;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct ExactAddr(u64);

impl Address for ExactAddr {
    type Nonce = u64;
}

impl EndpointAddress for ExactAddr {
    type Established<P>
        = u64
    where
        P: Protocol<Addr = Self>;

    type Installed<B>
        = installed_control::InstalledControl<B, u64>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(installed: &Self::Installed<B>) -> u64
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>,
    {
        *installed.endpoint()
    }

    fn address<P>(endpoint: &u64) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        ExactAddr(*endpoint)
    }
}

struct Target;

impl Protocol for Target {
    type Addr = MailAddr;
    type Msg = u8;
}

impl Behavior for Target {
    type Protocol = Self;
    type Event = User<MailAddr, u8>;
    type Sends = Vec<Never>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

struct NominalBytes;
struct NominalBreakerReply;

impl Protocol for NominalBytes {
    type Addr = MailAddr;
    type Msg = u8;
}

impl Protocol for NominalBreakerReply {
    type Addr = MailAddr;
    type Msg = BreakerOutcome;
}

macro_rules! recursive_reply_case {
    ($module:ident, $input:ty, $subject:ty) => {
        mod $module {
            struct Root;
            struct Reply;
            type Subject = $subject;

            impl super::Protocol for Root {
                type Addr = super::MailAddr;
                type Msg = ();
            }

            impl super::Protocol for Reply {
                type Addr = super::MailAddr;
                type Msg = $input;
            }

            impl super::Behavior for Reply {
                type Protocol = Self;
                type Event = super::User<super::MailAddr, $input>;
                type Sends = Vec<super::Delivery<Root>>;
                type Ph = super::Never;
                type Error = super::Never;
                type Birth = super::NoBirths;

                fn transition(
                    &mut self,
                    _: super::ActiveTurn,
                    _: Self::Event,
                ) -> super::BehaviorActed<Self> {
                    Ok(super::Actions::cont())
                }
            }

            impl super::Behavior for Root {
                type Protocol = Self;
                type Event = super::User<super::MailAddr, ()>;
                type Sends = Vec<super::Delivery<Subject>>;
                type Ph = super::Never;
                type Error = super::Never;
                type Birth = super::NoBirths;

                fn transition(
                    &mut self,
                    _: super::ActiveTurn,
                    _: Self::Event,
                ) -> super::BehaviorActed<Self> {
                    Ok(super::Actions::cont())
                }
            }

            #[test]
            fn root_and_reply_template_form_a_finite_trait_proof() {
                fn assert_behavior<B: super::Behavior>() {}
                assert_behavior::<super::StopOnShutdown<Root>>();
                assert_behavior::<Reply>();
                assert_behavior::<Subject>();
                let root = super::Recipient::<Root>::global(super::MailAddr(1));
                assert_eq!(root.address(), super::MailAddr(1));
            }
        }
    };
}

recursive_reply_case!(
    circuit_breaker,
    super::BreakerOutcome,
    super::CircuitBreaker<super::MailAddr, super::Recipient<Reply>>
);
recursive_reply_case!(
    partitioned_circuit_breaker,
    super::BreakerOutcome,
    super::PartitionedCircuitBreaker<u8, super::MailAddr, super::Recipient<Reply>>
);
recursive_reply_case!(
    rate_limiter,
    super::RateLimiterOutcome<u8>,
    super::RateLimiter<
        super::MailAddr,
        u8,
        u8,
        super::Recipient<super::Target>,
        super::Recipient<Reply>
    >
);

#[test]
fn every_reply_template_accepts_a_pure_message_protocol() {
    fn assert_behavior<B: Behavior>() {}

    type BreakerReply = MessageProtocol<MailAddr, BreakerOutcome>;
    type RateReply = MessageProtocol<MailAddr, RateLimiterOutcome<u8>>;
    type FeedSubscriber = MessageProtocol<ExactAddr, Publication<u8, u8>>;
    type FeedReply = MessageProtocol<ExactAddr, PubSubOutcome<u8, u8>>;
    type BatchSink = MessageProtocol<ExactAddr, Batch<u8, u8>>;
    type BatchReply = MessageProtocol<ExactAddr, BatcherOutcome<u8>>;

    assert_behavior::<CircuitBreaker<MailAddr, Recipient<BreakerReply>>>();
    assert_behavior::<PartitionedCircuitBreaker<u8, MailAddr, Recipient<BreakerReply>>>();
    assert_behavior::<RateLimiter<MailAddr, u8, u8, Recipient<Target>, Recipient<RateReply>>>();
    assert_behavior::<PubSub<u8, FeedSubscriber, Recipient<FeedReply>>>();
    assert_behavior::<Batcher<u8, u8, Recipient<BatchSink>, Recipient<BatchReply>>>();
}

#[test]
fn every_send_only_destination_accepts_an_ordinary_nominal_protocol() {
    fn assert_behavior<B: Behavior>() {}

    type Bytes = NominalBytes;
    type RateReply = MessageProtocol<MailAddr, RateLimiterOutcome<u8>>;

    assert_behavior::<RateLimiter<MailAddr, u8, u8, Recipient<Bytes>, Recipient<RateReply>>>();
}

#[test]
fn standalone_templates_host_the_same_nominal_capability_users_hold() {
    fn nominal<B: Behavior<Protocol = B>>() {}
    fn transparent<B, W>(_: &W)
    where
        B: Behavior,
        W: Behavior<Protocol = B>,
    {
    }

    type BreakerActor = CircuitBreaker<MailAddr, Recipient<NominalBreakerReply>>;
    nominal::<BreakerActor>();

    let breaker_capability = Recipient::<BreakerActor>::global(MailAddr(41));
    assert_eq!(breaker_capability.address(), MailAddr(41));

    let breaker = BreakerActor::new(NonZeroU32::MIN, Duration::from_secs(1), TimerId(1)).unwrap();
    transparent::<BreakerActor, _>(&StopOnShutdown::new(breaker));
}

#[test]
fn protocol_preserving_wrappers_keep_one_public_identity() {
    fn preserves<B, W>()
    where
        B: Behavior,
        W: Behavior<Protocol = B::Protocol>,
    {
    }

    preserves::<RootProtocolProbe, StopOnShutdown<RootProtocolProbe>>();
    preserves::<RootProtocolProbe, UnlimitedStash<RootProtocolProbe>>();
    preserves::<RootProtocolProbe, ReceiveTimeout<RootProtocolProbe>>();
    preserves::<RootProtocolProbe, Deadline<RootProtocolProbe>>();
    preserves::<RootProtocolProbe, Periodic<RootProtocolProbe>>();
    preserves::<RootProtocolProbe, OneShot<RootProtocolProbe>>();
    preserves::<RootProtocolProbe, FinalizeOnShutdown<RootProtocolProbe>>();
}

struct RootProtocolProbe;

impl Protocol for RootProtocolProbe {
    type Addr = MailAddr;
    type Msg = ();
}

impl Behavior for RootProtocolProbe {
    type Protocol = MessageProtocol<MailAddr, ()>;
    type Event = User<MailAddr, ()>;
    type Sends = Vec<Never>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}
