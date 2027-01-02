//! Fundamental concrete behavior compositions.
//!
//! This module is the stable semantic home used by the Bombay façade for
//! initialization activation, input retention, deferred stash delivery,
//! transferable delivery and reply routing, and optional lifecycle publication.

use core::convert::Infallible;

use behavior::{
    Address, Delivery, EndpointAddress, EstablishedDelivery, EstablishedRecipient, MessageProtocol,
    NoSends, Protocol, Recipient, RecipientAddress, SendEffects, SourceActions,
};

use crate::CustomerSink;

pub use behavior::ReplyRoute;

/// Zero-cost sink that discards an outcome and emits [`NoSends`].
///
/// Callers that deliberately ignore per-command outcomes (for example
/// fire-and-forget [`Batcher`](crate::Batcher), [`PubSub`](crate::PubSub),
/// [`CircuitBreaker`](crate::CircuitBreaker), or direct-worker pool
/// submissions) pass `DiscardOutcome` without allocating an actor address or
/// send vector.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DiscardOutcome;

impl<Outcome> CustomerSink<Outcome> for DiscardOutcome {
    type Sends = NoSends;

    fn deliver(self, _outcome: Outcome) -> Self::Sends {
        NoSends
    }
}

impl<Outcome> ReplySink<Outcome> for DiscardOutcome {
    type Sends = NoSends;

    fn settle(self, _outcome: Outcome) -> Self::Sends {
        NoSends
    }
}

/// Where one command's outcome goes.
///
/// `settle` consumes the sink and the trait requires no `Clone`, so an affine
/// sink answers at most once. `settle` performs nothing: it returns the effect
/// that delivers the answer.
///
/// ```
/// fn answer<Sink: behavior_actors::ReplySink<u8>>(sink: Sink) -> Sink::Sends {
///     sink.settle(1)
/// }
/// ```
///
/// ```compile_fail,E0382
/// fn answer_twice<Sink: behavior_actors::ReplySink<u8>>(sink: Sink) {
///     drop(sink.settle(1));
///     drop(sink.settle(2));
/// }
/// ```
pub trait ReplySink<Outcome>: Sized {
    /// The concrete effect that delivers the answer.
    type Sends: SendEffects;

    /// Consume the sink into the delivery of its one answer.
    fn settle(self, outcome: Outcome) -> Self::Sends;

    /// Retain a retryable copy before settling when the sink supports repeated
    /// delivery ([`EstablishedRecipient`] and logical [`Recipient`] return
    /// `Some`), or return `None` when the sink is consumed on first settlement
    /// (the default for affine single-shot [`ReplyChannel`] sinks and
    /// [`DiscardOutcome`]).
    fn retain_for_retry(&self) -> Option<Self> {
        None
    }
}

impl<P: Protocol> ReplySink<P::Msg> for Recipient<P> {
    type Sends = <Self as DeliveryRoute>::Sends;

    fn settle(self, outcome: P::Msg) -> Self::Sends {
        DeliveryRoute::deliver(self, outcome)
    }

    fn retain_for_retry(&self) -> Option<Self> {
        Some(*self)
    }
}

impl<P: Protocol<Addr: EndpointAddress>> ReplySink<P::Msg> for EstablishedRecipient<P> {
    type Sends = <Self as DeliveryRoute>::Sends;

    fn settle(self, outcome: P::Msg) -> Self::Sends {
        DeliveryRoute::deliver(self, outcome)
    }

    fn retain_for_retry(&self) -> Option<Self> {
        Some(self.clone())
    }
}

/// Unsealed family of one-reply capabilities for management and query commands
/// in address namespace `A`.
///
/// Templates default to [`EstablishedReplies`] so existing actor-to-actor
/// callers require no extra generic annotations, while runtimes may supply an
/// affine one-shot reply channel without allocating a temporary actor address.
pub trait ReplyChannel<A> {
    /// One-reply sink for `Outcome`.
    type Sink<Outcome>: ReplySink<Outcome>;
}

/// Default reply channel using [`EstablishedRecipient`] capabilities.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct EstablishedReplies;

impl<A: EndpointAddress> ReplyChannel<A> for EstablishedReplies {
    type Sink<Outcome> = EstablishedRecipient<MessageProtocol<A, Outcome>>;
}

/// Reply channel using logical [`Recipient`] capabilities.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct LogicalReplies;

impl<A: Address> ReplyChannel<A> for LogicalReplies {
    type Sink<Outcome> = Recipient<MessageProtocol<A, Outcome>>;
}

mod sealed {
    pub trait DeliveryRoute {}
}

/// A statically selected transferable destination capability.
///
/// The associated protocol prevents actor templates from repeating a separate
/// protocol parameter beside the route that already determines it. Logical
/// and established routes select different concrete send products without
/// weakening either capability.
///
/// The owner's address namespace is stated through the associated protocol:
/// `R: DeliveryRoute<Protocol: Protocol<Addr = BehaviorAddr<Owner>>>`.
/// A route for another protocol cannot be substituted merely because its
/// payload has the same Rust type:
///
/// ```compile_fail,E0271
/// type Expected = behavior::MessageProtocol<behavior::MailAddr, u8>;
/// struct Other;
/// impl behavior::Protocol for Other {
///     type Addr = behavior::MailAddr;
///     type Msg = u8;
/// }
/// fn require_expected<R: behavior_actors::DeliveryRoute<Protocol = Expected>>(_: R) {}
/// require_expected(behavior::Recipient::<Other>::global(behavior::MailAddr(1)));
/// ```
/// Creator-local child routes require the owning actor's birth algebra and
/// cannot be substituted for a transferable acquaintance. There is one route
/// interface for these transferable capabilities:
///
/// ```compile_fail,E0405
/// fn require<Owner, Route>()
/// where
///     Owner: behavior::Behavior,
///     Route: behavior_actors::DeliveryRouteFor<Owner>,
/// {}
/// ```
pub trait DeliveryRoute: sealed::DeliveryRoute + Sized {
    /// Protocol selected by this capability.
    type Protocol: Protocol;
    /// The concrete sends product produced by this route.
    type Sends: SendEffects;

    /// Consume the capability into one explicit ordered delivery product.
    fn deliver(self, message: <Self::Protocol as Protocol>::Msg) -> Self::Sends;

    /// Return the destination address without resolving it.
    fn address(&self) -> <Self::Protocol as Protocol>::Addr;
}

/// A destination whose delivery results return to the emitting actor.
///
/// The sends product has one [`SourceActions`] lane per kind of delivery the
/// route can select, so a refused message is an input of the emitter instead of
/// a runtime diagnostic.
#[doc(hidden)]
pub trait SettledDeliveryRoute: DeliveryRoute {
    /// The concrete sends product with returned results.
    type SettledSends: SendEffects;

    /// Consume the capability into one delivery with a returned result.
    fn deliver_settled(self, message: <Self::Protocol as Protocol>::Msg) -> Self::SettledSends;
}

impl<P: Protocol> sealed::DeliveryRoute for Recipient<P> {}
impl<P: Protocol> DeliveryRoute for Recipient<P> {
    type Protocol = P;
    type Sends = Vec<Delivery<P>>;

    fn deliver(self, message: P::Msg) -> Self::Sends {
        vec![Delivery::new(self, message)]
    }

    fn address(&self) -> P::Addr {
        Self::address(*self)
    }
}

impl<P: Protocol<Addr: Send, Msg: Send>> SettledDeliveryRoute for Recipient<P> {
    type SettledSends = SourceActions<Delivery<P>>;

    fn deliver_settled(self, message: P::Msg) -> Self::SettledSends {
        let mut lane = SourceActions::empty();
        lane.send(Delivery::new(self, message));
        lane
    }
}

impl<P> sealed::DeliveryRoute for EstablishedRecipient<P>
where
    P: Protocol,
    P::Addr: EndpointAddress,
{
}
impl<P> DeliveryRoute for EstablishedRecipient<P>
where
    P: Protocol,
    P::Addr: EndpointAddress,
{
    type Protocol = P;
    type Sends = Vec<EstablishedDelivery<P>>;

    fn deliver(self, message: P::Msg) -> Self::Sends {
        vec![EstablishedDelivery::new(self, message)]
    }

    fn address(&self) -> P::Addr {
        Self::address(self)
    }
}

impl<P> SettledDeliveryRoute for EstablishedRecipient<P>
where
    P: Protocol<Addr: EndpointAddress, Msg: Send>,
    <P::Addr as RecipientAddress>::Established<P>: Send,
{
    type SettledSends = SourceActions<EstablishedDelivery<P>>;

    fn deliver_settled(self, message: P::Msg) -> Self::SettledSends {
        let mut lane = SourceActions::empty();
        lane.send(EstablishedDelivery::new(self, message));
        lane
    }
}

/// One delivery whose logical-versus-exact capability remains explicit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplyDelivery<Logical, Established> {
    /// One logical delivery requiring name resolution.
    Logical(Logical),
    /// One exact delivery to a retained installed incarnation.
    Established(Established),
}

/// Unsealed static lifecycle delivery product selected by a configured capability.
///
/// [`Infallible`] is the unconfigured choice: it has no value to deliver
/// through and its lane is [`NoSends`]. Downstream runtimes may implement this
/// trait directly for local observation sinks returning [`behavior::InterpreterRequests`].
pub trait LifecycleRoute<Message, A>: Sized {
    /// Concrete send effect produced when one lifecycle message is published.
    type Sends: SendEffects;

    /// Consume one route clone and stage publication of `message`.
    fn publish(self, message: Message) -> Self::Sends;
}

impl<Message, A> LifecycleRoute<Message, A> for Infallible {
    type Sends = NoSends;

    fn publish(self, _: Message) -> Self::Sends {
        match self {}
    }
}

impl<P: Protocol> LifecycleRoute<P::Msg, P::Addr> for Recipient<P> {
    type Sends = Vec<Delivery<P>>;

    fn publish(self, message: P::Msg) -> Self::Sends {
        DeliveryRoute::deliver(self, message)
    }
}

impl<P: Protocol<Addr: EndpointAddress>> LifecycleRoute<P::Msg, P::Addr>
    for EstablishedRecipient<P>
{
    type Sends = Vec<EstablishedDelivery<P>>;

    fn publish(self, message: P::Msg) -> Self::Sends {
        DeliveryRoute::deliver(self, message)
    }
}

impl<Message, A, Route> LifecycleRoute<Message, A> for Option<Route>
where
    Route: LifecycleRoute<Message, A>,
{
    type Sends = Route::Sends;

    fn publish(self, message: Message) -> Self::Sends {
        match self {
            Some(route) => route.publish(message),
            None => SendEffects::empty(),
        }
    }
}

/// Publish one message through the configured route.
///
/// An unconfigured actor holds no route, so it neither builds the message nor
/// touches its send lane.
pub(crate) fn publish<Message, A, Route>(
    route: Option<&Route>,
    message: impl FnOnce() -> Message,
    lane: &mut Route::Sends,
) where
    Route: LifecycleRoute<Message, A> + Clone,
{
    if let Some(route) = route {
        lane.append(route.clone().publish(message()));
    }
}

pub use crate::activation::{Activate, Active, Initialized};
pub use crate::retention::{InputLimit, InputRetention};
pub use crate::stash::{Stash, StashRoute, StashSends, StashStatus, UnlimitedStash};
