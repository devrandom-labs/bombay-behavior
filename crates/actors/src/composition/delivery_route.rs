//! Static construction of one concrete delivery effect.

use behavior::{
    Delivery, EndpointAddress, EstablishedDelivery, EstablishedRecipient, Protocol, Recipient,
    RecipientAddress, SendEffects, SourceActions,
};

pub use behavior::ReplyRoute;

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
