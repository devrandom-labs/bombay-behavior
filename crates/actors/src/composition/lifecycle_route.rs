//! Optional publication of lifecycle messages through one typed route.

use core::convert::Infallible;

use behavior::{
    Delivery, EndpointAddress, EstablishedDelivery, EstablishedRecipient, NoSends, Protocol,
    Recipient, SendEffects,
};

use super::DeliveryRoute;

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
