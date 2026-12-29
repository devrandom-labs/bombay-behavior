//! Typed subscription membership and publication.

use behavior::{
    Actions, Address, Behavior, BehaviorActed, BehaviorBase, Never, NoBirths, Protocol,
    SendEffects, User,
};
use thiserror::Error;

use crate::DeliveryRoute;
use crate::diagnostic::{DiagnosticDisposition, DiagnosticIgnore, RejectionDiagnostics};

/// Commands accepted by a [`Topic`].
pub enum TopicMessage<P, Route> {
    /// Add a subscriber if absent.
    Subscribe(Route),
    /// Remove a subscriber if present.
    Unsubscribe(Route),
    /// Publish one owned value to the current membership snapshot.
    Publish(P),
}

/// Publication rejection preserving the unaccepted value.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum TopicError<P> {
    /// No subscriber was present when publication was folded.
    #[error("topic publication rejected because there are no subscribers")]
    NoSubscribers(P),
}

/// Insertion-ordered typed publication behavior.
///
/// Subscription and unsubscription are idempotent and preserve survivor
/// order. Publication snapshots current membership and emits exactly one typed
/// delivery per subscriber in that order. With no subscribers the publication is
/// rejected without failing the topic, because one publisher's timing must not
/// retire an actor that others share. The [`TopicError::NoSubscribers`] holding
/// the owned value is dropped unless [`Self::with_diagnostics`] selects where it
/// goes. Initialization is empty and the topic never terminates
/// itself. Membership order and empty-publication rejection are Bombay policy;
/// endpoint resolution and delivery are Address/Communication capabilities.
/// No method has a semantic panic condition.
pub struct Topic<A: Address, P, Route, Diagnostics = DiagnosticIgnore> {
    subscribers: Vec<Route>,
    diagnostics: Diagnostics,
    marker: core::marker::PhantomData<fn() -> (A, P)>,
}

impl<A: Address, P, Route> Topic<A, P, Route> {
    /// Construct an empty topic definition.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            subscribers: Vec::new(),
            diagnostics: DiagnosticIgnore,
            marker: core::marker::PhantomData,
        }
    }

    /// Return every rejected publication through `diagnostics`.
    #[must_use]
    pub fn with_diagnostics<Rejections>(
        self,
        diagnostics: DiagnosticDisposition<Rejections>,
    ) -> Topic<A, P, Route, DiagnosticDisposition<Rejections>> {
        Topic {
            subscribers: self.subscribers,
            diagnostics,
            marker: self.marker,
        }
    }
}

impl<A: Address, P, Route, Diagnostics> Topic<A, P, Route, Diagnostics> {
    /// Borrow subscribers in publication order.
    #[must_use]
    pub fn subscribers(&self) -> &[Route] {
        &self.subscribers
    }
}

impl<A: Address, P, Route> Default for Topic<A, P, Route> {
    fn default() -> Self {
        Self::new()
    }
}

impl<A, P, Route, Diagnostics> BehaviorBase for Topic<A, P, Route, Diagnostics>
where
    A: Address,
{
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<A: Address, P, Route, Diagnostics> behavior::Protocol for Topic<A, P, Route, Diagnostics> {
    type Addr = A;
    type Msg = TopicMessage<P, Route>;
}

impl<A, P, Route, Diagnostics> Behavior for Topic<A, P, Route, Diagnostics>
where
    A: Address,
    P: Clone,
    Route: DeliveryRoute<Protocol: Protocol<Addr = A, Msg = P>> + Clone + PartialEq,
    Diagnostics: RejectionDiagnostics<Route::Sends, TopicError<P>>,
    Diagnostics::Sends: behavior::SendsFor<User<A, TopicMessage<P, Route>>>,
{
    type Protocol = Self;
    type Event = User<A, behavior::BehaviorMessage<Self>>;
    type Sends = Diagnostics::Sends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: behavior::ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {
            TopicMessage::Subscribe(subscriber) => {
                if !self.subscribers.contains(&subscriber) {
                    self.subscribers.push(subscriber);
                }
                Ok(Actions::cont())
            }
            TopicMessage::Unsubscribe(subscriber) => {
                if let Some(index) = self
                    .subscribers
                    .iter()
                    .position(|current| current == &subscriber)
                {
                    self.subscribers.remove(index);
                }
                Ok(Actions::cont())
            }
            TopicMessage::Publish(value) => {
                if self.subscribers.is_empty() {
                    let rejection = TopicError::NoSubscribers(value);
                    return Ok(Actions::send(self.diagnostics.rejected(rejection)));
                }
                let mut sends = Route::Sends::empty();
                for subscriber in &self.subscribers {
                    sends.append(subscriber.clone().deliver(value.clone()));
                }
                Ok(Actions::send(Diagnostics::delivered(sends)))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Activate as _;
    use crate::diagnostic::DiagnosticAction;
    use behavior::Recipient;
    use behavior::{Delivery, MailAddr, MessageProtocol};

    #[test]
    fn membership_is_idempotent_and_publication_ordered() {
        let one = Recipient::from(MailAddr(1));
        let two = Recipient::from(MailAddr(2));
        let mut topic = Topic::<MailAddr, u8, Recipient<MessageProtocol<MailAddr, u8>>>::new()
            .initialize()
            .unwrap()
            .behavior;
        for subscriber in [one, two, one] {
            let subscribed = topic
                .receive(MailAddr(9), TopicMessage::Subscribe(subscriber))
                .unwrap();
            assert!(subscribed.sends.is_empty());
            assert!(subscribed.creates.is_empty());
            assert_eq!(subscribed.become_, behavior::Step::Continue);
        }
        assert!(topic.definition().subscribers() == [one, two]);
        let published = topic
            .receive(MailAddr(9), TopicMessage::Publish(7))
            .unwrap();
        assert!(published.sends == vec![Delivery::new(one, 7), Delivery::new(two, 7)]);
        let unsubscribed = topic
            .receive(MailAddr(9), TopicMessage::Unsubscribe(one))
            .unwrap();
        assert!(unsubscribed.sends.is_empty());
        assert!(unsubscribed.creates.is_empty());
        assert_eq!(unsubscribed.become_, behavior::Step::Continue);
        assert!(topic.definition().subscribers() == [two]);
    }

    #[test]
    fn empty_publication_leaves_the_topic_serving() {
        let subscriber = Recipient::from(MailAddr(1));
        let mut topic = Topic::<MailAddr, u8, Recipient<MessageProtocol<MailAddr, u8>>>::new()
            .initialize()
            .unwrap()
            .behavior;
        let rejected = topic
            .receive(MailAddr(9), TopicMessage::Publish(7))
            .unwrap();
        assert!(rejected.sends.is_empty());
        assert!(rejected.creates.is_empty());
        assert_eq!(rejected.become_, behavior::Step::Continue);
        let subscribed = topic
            .receive(MailAddr(9), TopicMessage::Subscribe(subscriber))
            .unwrap();
        assert!(subscribed.sends.is_empty());
        let published = topic
            .receive(MailAddr(9), TopicMessage::Publish(8))
            .unwrap();
        assert!(published.sends == [Delivery::new(subscriber, 8)]);
    }

    #[test]
    fn wired_diagnostics_return_the_rejected_publication() {
        let publisher = Recipient::<MessageProtocol<MailAddr, TopicError<u8>>>::global(MailAddr(3));
        let subscriber = Recipient::from(MailAddr(1));
        let mut topic = Topic::<MailAddr, u8, Recipient<MessageProtocol<MailAddr, u8>>>::new()
            .with_diagnostics(DiagnosticDisposition::deliver_to(publisher))
            .initialize()
            .unwrap()
            .behavior;
        let rejected = topic
            .receive(MailAddr(9), TopicMessage::Publish(7))
            .unwrap();
        assert!(rejected.sends.deliveries.is_empty());
        assert!(rejected.creates.is_empty());
        assert_eq!(rejected.become_, behavior::Step::Continue);
        let [DiagnosticAction::Deliver { route, diagnostic }] =
            rejected.sends.diagnostics.as_slice()
        else {
            panic!("one rejection has one routed diagnostic")
        };
        assert_eq!(route.address(), MailAddr(3));
        assert_eq!(*diagnostic, TopicError::NoSubscribers(7));
        let subscribed = topic
            .receive(MailAddr(9), TopicMessage::Subscribe(subscriber))
            .unwrap();
        assert!(subscribed.sends.deliveries.is_empty());
        assert!(subscribed.sends.diagnostics.is_empty());
        let published = topic
            .receive(MailAddr(9), TopicMessage::Publish(8))
            .unwrap();
        assert!(published.sends.deliveries == [Delivery::new(subscriber, 8)]);
        assert!(published.sends.diagnostics.is_empty());
    }
}
