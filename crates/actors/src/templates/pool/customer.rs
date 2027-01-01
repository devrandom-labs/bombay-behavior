//! Customer outcome delivery and unsealed pool customer sinks.

use behavior::{
    Delivery, EndpointAddress, EstablishedDelivery, EstablishedRecipient, ExactDeliveryReason,
    InterpreterRequest, InterpreterRequests, LogicalDeliveryReason, NoReturnToEmitter, OwnedItem,
    Protocol, Recipient, SendEffects,
};

use crate::{ReplyDelivery, ReplyRoute};

/// Unsealed destination capability for direct-worker pool customer outcomes.
///
/// A pool clones its customer capability once on job acceptance (delivering the
/// immediate `Accepted` outcome while retaining the capability for the later
/// terminal outcome). Runtimes whose workers already carry direct reply tokens
/// may implement this trait for a lightweight local sink returning
/// [`InterpreterRequests::empty`] on `Accepted` and `Completed`, eliminating
/// intermediate outcome-settler actors.
pub trait CustomerSink<Outcome>: Clone + Sized {
    /// Concrete send effect produced by delivering one pool outcome.
    type Sends: SendEffects;

    /// Stage delivery of an accepted or terminal pool outcome.
    fn deliver(self, outcome: Outcome) -> Self::Sends;

    /// Stage delivery of a synchronously rejected submission outcome.
    ///
    /// Defaults to [`Self::deliver`]. [`ReplyRoute`] overrides this to retain
    /// both the cloned target delivery and original route custody on rejection.
    fn deliver_rejected(self, outcome: Outcome) -> Self::Sends {
        self.deliver(outcome)
    }
}

impl<P> CustomerSink<P::Msg> for EstablishedRecipient<P>
where
    P: Protocol,
    P::Addr: EndpointAddress,
{
    type Sends = Vec<EstablishedDelivery<P>>;

    fn deliver(self, outcome: P::Msg) -> Self::Sends {
        vec![EstablishedDelivery::new(self, outcome)]
    }
}

impl<P> CustomerSink<P::Msg> for Recipient<P>
where
    P: Protocol,
{
    type Sends = Vec<Delivery<P>>;

    fn deliver(self, outcome: P::Msg) -> Self::Sends {
        vec![Delivery::new(self, outcome)]
    }
}

impl<P> CustomerSink<P::Msg> for ReplyRoute<P>
where
    P: Protocol,
    P::Addr: EndpointAddress,
{
    type Sends = InterpreterRequests<CustomerDelivery<P>>;

    fn deliver(self, outcome: P::Msg) -> Self::Sends {
        InterpreterRequests::one(CustomerDelivery::outcome(self, outcome))
    }

    fn deliver_rejected(self, outcome: P::Msg) -> Self::Sends {
        InterpreterRequests::one(CustomerDelivery::rejected(self, outcome))
    }
}

/// One customer outcome and every capability required if delivery rejects.
///
/// Ordinary accepted and terminal outcomes consume their sole customer route
/// as the delivery target. A synchronously rejected keyed submission instead
/// uses a cloned target and retains the original customer route in this action.
/// A rejecting interpreter therefore returns both capabilities together.
#[must_use = "customer delivery must be interpreted or retained"]
pub enum CustomerDelivery<P>
where
    P: Protocol,
    P::Addr: EndpointAddress,
{
    /// One outcome targeting a logical customer.
    Logical {
        /// Concrete logical delivery.
        delivery: Delivery<P>,
    },
    /// One outcome targeting an exact customer.
    Established {
        /// Concrete exact delivery.
        delivery: EstablishedDelivery<P>,
    },
    /// One rejected submission targeting a clone of a logical customer.
    RejectedLogical {
        /// Concrete delivery using the cloned target.
        delivery: Delivery<P>,
        /// Original unchanged customer route.
        customer: ReplyRoute<P>,
    },
    /// One rejected submission targeting a clone of an exact customer.
    RejectedEstablished {
        /// Concrete delivery using the cloned target.
        delivery: EstablishedDelivery<P>,
        /// Original unchanged customer route.
        customer: ReplyRoute<P>,
    },
}

impl<P> CustomerDelivery<P>
where
    P: Protocol,
    P::Addr: EndpointAddress,
{
    pub(in crate::templates) fn outcome(route: ReplyRoute<P>, outcome: P::Msg) -> Self {
        match route {
            ReplyRoute::Logical(to) => Self::Logical {
                delivery: Delivery::new(to, outcome),
            },
            ReplyRoute::Established(to) => Self::Established {
                delivery: EstablishedDelivery::new(to, outcome),
            },
        }
    }

    pub(in crate::templates) fn rejected(route: ReplyRoute<P>, outcome: P::Msg) -> Self {
        match route.clone() {
            ReplyRoute::Logical(to) => Self::RejectedLogical {
                delivery: Delivery::new(to, outcome),
                customer: route,
            },
            ReplyRoute::Established(to) => Self::RejectedEstablished {
                delivery: EstablishedDelivery::new(to, outcome),
                customer: route,
            },
        }
    }
}

impl<P> InterpreterRequest for CustomerDelivery<P>
where
    P: Protocol,
    P::Addr: EndpointAddress,
{
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = behavior::BirthProtocol<P, behavior::NoBirthProtocols>;
}

impl<P> OwnedItem for CustomerDelivery<P>
where
    P: Protocol<Addr: EndpointAddress + Send, Msg: Send>,
    <P::Addr as EndpointAddress>::Established<P>: Send,
{
    type Accepted = ();
    type Rejection = ReplyDelivery<LogicalDeliveryReason, ExactDeliveryReason>;
    type Prerequisite = behavior::Never;
}
