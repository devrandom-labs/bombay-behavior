//! Optional publication of lifecycle messages through one typed route.

use core::convert::Infallible;

use behavior::{
    Delivery, EndpointAddress, EstablishedDelivery, EstablishedRecipient, NoSends, Protocol,
    Recipient, SendEffects,
};

use super::{DeliveryRoute, ReplyDeliveries, ReplyRoute};

mod sealed {
    pub trait LifecycleRoute<Message, A> {}
}

/// Static lifecycle delivery product selected by the configured capability.
///
/// [`Infallible`] is the unconfigured choice: it has no value to deliver
/// through and its lane is [`NoSends`].
#[doc(hidden)]
pub trait LifecycleRoute<Message, A>: sealed::LifecycleRoute<Message, A> + Sized {
    type Sends: SendEffects;

    fn publish(self, message: Message) -> Self::Sends;
}

impl<Message, A> sealed::LifecycleRoute<Message, A> for Infallible {}

impl<Message, A> LifecycleRoute<Message, A> for Infallible {
    type Sends = NoSends;

    fn publish(self, _: Message) -> Self::Sends {
        match self {}
    }
}

impl<P: Protocol> sealed::LifecycleRoute<P::Msg, P::Addr> for Recipient<P> {}

impl<P: Protocol> LifecycleRoute<P::Msg, P::Addr> for Recipient<P> {
    type Sends = Vec<Delivery<P>>;

    fn publish(self, message: P::Msg) -> Self::Sends {
        DeliveryRoute::deliver(self, message)
    }
}

impl<P: Protocol<Addr: EndpointAddress>> sealed::LifecycleRoute<P::Msg, P::Addr>
    for EstablishedRecipient<P>
{
}

impl<P: Protocol<Addr: EndpointAddress>> LifecycleRoute<P::Msg, P::Addr>
    for EstablishedRecipient<P>
{
    type Sends = Vec<EstablishedDelivery<P>>;

    fn publish(self, message: P::Msg) -> Self::Sends {
        DeliveryRoute::deliver(self, message)
    }
}

impl<P: Protocol<Addr: EndpointAddress>> sealed::LifecycleRoute<P::Msg, P::Addr> for ReplyRoute<P> {}

impl<P: Protocol<Addr: EndpointAddress>> LifecycleRoute<P::Msg, P::Addr> for ReplyRoute<P> {
    type Sends = ReplyDeliveries<Delivery<P>, EstablishedDelivery<P>>;

    fn publish(self, message: P::Msg) -> Self::Sends {
        DeliveryRoute::deliver(self, message)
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
