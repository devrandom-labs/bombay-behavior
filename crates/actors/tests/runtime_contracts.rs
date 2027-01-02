//! Compile-time manifest for reusable interpreter-originated inputs.
//!
//! Atomic aggregates own their contracts in their dedicated law suites. This
//! target retains the unrelated timer, observation, shutdown, and local-return
//! contracts shared across the catalogue.

mod installed_control;

use behavior::{
    Actions, Address, Behavior, BehaviorActed, ChildHead, CreationId, CreationSequence,
    EndpointAddress, Here, Ingress, InjectEvent, InterpreterRequest, MailAddr, Never, NoBirths,
    Protocol, Recipient, User,
};
use behavior_actors::{
    Batcher, BreakerOutcome, ChildShutdownRejected, ChildStopped, CircuitBreaker, CreationResolved,
    Deadline, FinalizeOnShutdown, ObserveChild, ObserveCreation, ObservePeer, OneShot,
    OwnedScheduleAfter, OwnedScheduleAt, OwnedTimerElapsed, PartitionedCircuitBreaker, PeerStopped,
    Periodic, PubSub, ReceiveTimeout, ScheduleAfter, ScheduleAt, ShutdownChild, ShutdownRequested,
    StopOnShutdown, TimerElapsed,
};

struct Inert;

impl behavior::Protocol for Inert {
    type Addr = MailAddr;
    type Msg = ();
}

impl Behavior for Inert {
    type Protocol = Self;
    type Event = User<MailAddr, ()>;
    type Sends = Vec<Never>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: behavior::ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

struct BreakerReply;

impl behavior::Protocol for BreakerReply {
    type Addr = MailAddr;
    type Msg = BreakerOutcome;
}

struct BatchSink;

impl behavior::Protocol for BatchSink {
    type Addr = ExactAddr;
    type Msg = behavior_actors::Batch<u8, u8>;
}

struct BatchReply;

impl behavior::Protocol for BatchReply {
    type Addr = ExactAddr;
    type Msg = behavior_actors::BatcherOutcome<u8>;
}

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

struct FeedSubscriber;

impl behavior::Protocol for FeedSubscriber {
    type Addr = ExactAddr;
    type Msg = behavior_actors::Publication<u8, u8>;
}

struct FeedReply;

impl behavior::Protocol for FeedReply {
    type Addr = ExactAddr;
    type Msg = behavior_actors::PubSubOutcome<u8, u8>;
}

fn accepts<B, Input>()
where
    B: Behavior,
    B::Event: InjectEvent<Input, Here>,
{
}

fn first_creation() -> CreationId {
    let mut creations = CreationSequence::new();
    let Some(child) = creations.issue() else {
        panic!("the first creation ID is always available");
    };
    child
}

#[test]
fn timer_templates_accept_timer_elapsed() {
    accepts::<CircuitBreaker<MailAddr, Recipient<BreakerReply>>, TimerElapsed>();
    accepts::<PartitionedCircuitBreaker<u8, MailAddr, Recipient<BreakerReply>>, TimerElapsed>();
    accepts::<Batcher<u8, u8, Recipient<BatchSink>, Recipient<BatchReply>>, TimerElapsed>();
    accepts::<StopOnShutdown<CircuitBreaker<MailAddr, Recipient<BreakerReply>>>, ShutdownRequested>(
    );
    accepts::<
        StopOnShutdown<PartitionedCircuitBreaker<u8, MailAddr, Recipient<BreakerReply>>>,
        ShutdownRequested,
    >();
    accepts::<Deadline<Inert>, OwnedTimerElapsed>();
    accepts::<OneShot<Inert>, OwnedTimerElapsed>();
    accepts::<Periodic<Inert>, OwnedTimerElapsed>();
    accepts::<ReceiveTimeout<Inert>, OwnedTimerElapsed>();
}

#[test]
fn observation_templates_accept_peer_stopped() {
    accepts::<PubSub<u8, FeedSubscriber, Recipient<FeedReply>>, PeerStopped<ExactAddr>>();
}

#[test]
fn shutdown_templates_accept_their_complete_inputs() {
    accepts::<StopOnShutdown<Inert>, ShutdownRequested>();
    accepts::<FinalizeOnShutdown<Inert>, ShutdownRequested>();
}

#[test]
fn local_requests_return_to_the_emitting_actor() {
    fn returns_here<Request, Input>()
    where
        Request: InterpreterRequest<ReturnToEmitter = behavior::ReturnsToEmitter<Input, Here>>,
    {
    }

    returns_here::<ScheduleAt, TimerElapsed>();
    returns_here::<ScheduleAfter, TimerElapsed>();
    returns_here::<OwnedScheduleAt, OwnedTimerElapsed>();
    returns_here::<OwnedScheduleAfter, OwnedTimerElapsed>();
    returns_here::<ObservePeer<MailAddr>, PeerStopped<MailAddr>>();
    returns_here::<ObserveChild<Inert, ChildHead>, ChildStopped<MailAddr>>();
    returns_here::<ObserveCreation<Inert, ChildHead>, CreationResolved<MailAddr>>();

    let shutdown = ShutdownChild::<StopOnShutdown<Inert>, ChildHead>::new(first_creation());
    fn here<Input>(_: Ingress<Input, Here>) {}
    here(shutdown.ingress);
    returns_here::<ShutdownChild<StopOnShutdown<Inert>, ChildHead>, ChildShutdownRejected>();
}
