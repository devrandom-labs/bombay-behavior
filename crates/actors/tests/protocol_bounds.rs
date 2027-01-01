mod installed_control;

use behavior::{
    Address, BehaviorBase, EndpointAddress, MailAddr, MessageProtocol, Protocol, Recipient,
};
use behavior_actors::pool::queue::FifoError;
use behavior_actors::{
    Batcher, BatcherMessage, BreakerMessage, BreakerOutcome, CircuitBreaker,
    PartitionedBreakerMessage, PartitionedCircuitBreaker, PubSub, PubSubMessage,
};

struct Key;
struct Value;
struct Publication;
struct Subscription;

#[derive(Clone, Copy, PartialEq, Eq)]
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
        B: behavior::Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(installed: &Self::Installed<B>) -> u64
    where
        B: behavior::Behavior<Protocol: Protocol<Addr = Self>>,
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

type Subscriber = MessageProtocol<ExactAddr, behavior_actors::Publication<Key, Publication>>;
type PubSubProtocol = PubSub<Key, Subscriber, Subscription>;
type BatchSink = Recipient<MessageProtocol<ExactAddr, behavior_actors::Batch<Key, Value>>>;
type BatcherProtocol = Batcher<Key, Value, BatchSink, Subscription>;
type BreakerReply = Recipient<MessageProtocol<MailAddr, BreakerOutcome>>;
type CircuitBreakerProtocol = CircuitBreaker<MailAddr, BreakerReply>;
type PartitionedBreakerProtocol = PartitionedCircuitBreaker<Key, MailAddr, BreakerReply>;

fn accepts_base<B: BehaviorBase<Base = B>>() {}

fn accepts_message<P: Protocol<Addr = MailAddr, Msg = M>, M>() {}

fn accepts_message_at<A: Address, P: Protocol<Addr = A, Msg = M>, M>() {}

#[test]
fn protocol_identity_does_not_require_transition_or_construction_bounds() {
    accepts_message_at::<
        ExactAddr,
        PubSubProtocol,
        PubSubMessage<Key, Publication, Subscriber, Subscription>,
    >();
    accepts_message_at::<ExactAddr, BatcherProtocol, BatcherMessage<Key, Value, Subscription>>();
    accepts_message::<CircuitBreakerProtocol, BreakerMessage<BreakerReply>>();
    accepts_message::<PartitionedBreakerProtocol, PartitionedBreakerMessage<Key, BreakerReply>>();
}

#[test]
fn base_projection_does_not_require_transition_or_construction_bounds() {
    accepts_base::<PubSubProtocol>();
    accepts_base::<BatcherProtocol>();
    accepts_base::<CircuitBreakerProtocol>();
    accepts_base::<PartitionedBreakerProtocol>();
}

#[test]
fn fifo_transition_failures_are_nameable_and_exhaustive_to_callers() {
    fn classify(error: FifoError) -> &'static str {
        match error {
            FifoError::InitializationUnavailable => "initialization already advanced",
            FifoError::WorkerCreationsExhausted => "creation identifiers exhausted",
        }
    }

    assert_eq!(
        classify(FifoError::InitializationUnavailable),
        "initialization already advanced"
    );
    assert_eq!(
        classify(FifoError::WorkerCreationsExhausted),
        "creation identifiers exhausted"
    );
}
