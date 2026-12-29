//! Typed recipient bindings and lookup replies.

#[cfg(test)]
use behavior::Delivery;
use behavior::{
    Actions, Address, Behavior, BehaviorActed, BehaviorBase, Never, NoBirths, Protocol, Recipient,
    User,
};
use thiserror::Error;

use crate::DeliveryRoute;
use crate::diagnostic::{DiagnosticDisposition, DiagnosticIgnore, RejectionDiagnostics};

/// The complete lookup result returned by [`Registry`].
pub enum RegistryResult<K, D: Protocol> {
    /// The key was bound to this typed recipient when the lookup was folded.
    Found { key: K, recipient: Recipient<D> },
    /// No binding existed when the lookup was folded.
    Missing { key: K },
}

impl<K: Clone, D: Protocol> Clone for RegistryResult<K, D> {
    fn clone(&self) -> Self {
        match self {
            Self::Found { key, recipient } => Self::Found {
                key: key.clone(),
                recipient: *recipient,
            },
            Self::Missing { key } => Self::Missing { key: key.clone() },
        }
    }
}

impl<K: PartialEq, D: Protocol> PartialEq for RegistryResult<K, D> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Found {
                    key: left_key,
                    recipient: left_recipient,
                },
                Self::Found {
                    key: right_key,
                    recipient: right_recipient,
                },
            ) => left_key == right_key && left_recipient == right_recipient,
            (Self::Missing { key: left }, Self::Missing { key: right }) => left == right,
            (Self::Found { .. }, Self::Missing { .. })
            | (Self::Missing { .. }, Self::Found { .. }) => false,
        }
    }
}

impl<K: Eq, D: Protocol> Eq for RegistryResult<K, D> {}

/// Commands accepted by a [`Registry`].
///
/// A lookup owns a typed reply recipient; no runtime registry or reply-channel
/// discovery is performed.
pub enum RegistryMessage<K, D: Protocol, Route> {
    /// Establish a previously absent binding.
    Bind { key: K, recipient: Recipient<D> },
    /// Remove a binding only if it still names the supplied recipient.
    Unbind { key: K, recipient: Recipient<D> },
    /// Return the exact current result to `reply_to`.
    Lookup { key: K, reply_to: Route },
}

/// A rejected registry mutation.
#[derive(Error, Clone, PartialEq, Eq)]
pub enum RegistryError<K, D: Protocol> {
    /// A different recipient already owns the key.
    #[error("registry key is already bound")]
    AlreadyBound {
        /// Rejected key.
        key: K,
        /// Exact recipient from the rejected bind command.
        recipient: Recipient<D>,
        /// Recipient that currently owns the key.
        current: Recipient<D>,
    },
    /// Unbinding named an absent key.
    #[error("registry key is not bound")]
    NotBound { key: K, recipient: Recipient<D> },
    /// Unbinding named a recipient other than the current binding.
    #[error("registry unbind is stale")]
    StaleBinding {
        key: K,
        recipient: Recipient<D>,
        current: Recipient<D>,
    },
}

impl<K: core::fmt::Debug, D: Protocol> core::fmt::Debug for RegistryError<K, D> {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::AlreadyBound { key, .. } => formatter
                .debug_struct("AlreadyBound")
                .field("key", key)
                .field("recipient", &"<typed recipient>")
                .field("current", &"<typed recipient>")
                .finish(),
            Self::NotBound { key, .. } => formatter
                .debug_struct("NotBound")
                .field("key", key)
                .field("recipient", &"<typed recipient>")
                .finish(),
            Self::StaleBinding { key, .. } => formatter
                .debug_struct("StaleBinding")
                .field("key", key)
                .field("recipient", &"<typed recipient>")
                .field("current", &"<typed recipient>")
                .finish(),
        }
    }
}

/// Insertion-ordered typed recipient registry.
///
/// State is a sequence of unique key/recipient bindings. Inputs are
/// [`RegistryMessage`] values and lookup outputs are one typed
/// [`behavior::Delivery`]. Initialization is empty. Duplicate bind, absent
/// unbind, and stale unbind leave state unchanged and never fail the registry,
/// because one caller's mistake must not retire an actor that others share.
/// Each such [`RegistryError`] is dropped unless [`Self::with_diagnostics`]
/// selects where the complete rejection goes. Lookups never fail: absence is a factual [`RegistryResult::Missing`]. The
/// actor does not terminate by policy. Ordering and conflict behavior are
/// deliberate Bombay policy; endpoint generation and delivery are interpreted
/// by Bombay Address and Communication.
pub struct Registry<A, K, D, Route, Diagnostics = DiagnosticIgnore>
where
    A: Address,
    D: Protocol<Addr = A>,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = RegistryResult<K, D>>>,
{
    bindings: Vec<(K, Recipient<D>)>,
    diagnostics: Diagnostics,
    address: core::marker::PhantomData<fn() -> (A, Route)>,
}

impl<A, K, D, Route> Registry<A, K, D, Route>
where
    A: Address,
    D: Protocol<Addr = A>,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = RegistryResult<K, D>>>,
{
    /// Construct an empty registry definition.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            bindings: Vec::new(),
            diagnostics: DiagnosticIgnore,
            address: core::marker::PhantomData,
        }
    }

    /// Report every rejected mutation through `diagnostics`.
    #[must_use]
    pub fn with_diagnostics<Rejections>(
        self,
        diagnostics: DiagnosticDisposition<Rejections>,
    ) -> Registry<A, K, D, Route, DiagnosticDisposition<Rejections>> {
        Registry {
            bindings: self.bindings,
            diagnostics,
            address: self.address,
        }
    }
}

impl<A, K, D, Route, Diagnostics> Registry<A, K, D, Route, Diagnostics>
where
    A: Address,
    D: Protocol<Addr = A>,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = RegistryResult<K, D>>>,
{
    /// Current bindings in establishment order.
    #[must_use]
    pub fn bindings(&self) -> &[(K, Recipient<D>)] {
        &self.bindings
    }
}

impl<A, K, D, Route> Default for Registry<A, K, D, Route>
where
    A: Address,
    D: Protocol<Addr = A>,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = RegistryResult<K, D>>>,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<A, K, D, Route, Diagnostics> BehaviorBase for Registry<A, K, D, Route, Diagnostics>
where
    A: Address,
    D: Protocol<Addr = A>,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = RegistryResult<K, D>>>,
{
    type Base = Self;

    fn base(&self) -> &Self::Base {
        self
    }
}

impl<A, K, D, Route, Diagnostics> behavior::Protocol for Registry<A, K, D, Route, Diagnostics>
where
    A: Address,
    D: Protocol<Addr = A>,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = RegistryResult<K, D>>>,
{
    type Addr = A;
    type Msg = RegistryMessage<K, D, Route>;
}

impl<A, K, D, Route, Diagnostics> Behavior for Registry<A, K, D, Route, Diagnostics>
where
    A: Address,
    K: Clone + Eq,
    D: Protocol<Addr = A>,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = RegistryResult<K, D>>>,
    Diagnostics: RejectionDiagnostics<Route::Sends, RegistryError<K, D>>,
    Diagnostics::Sends: behavior::SendsFor<User<A, RegistryMessage<K, D, Route>>>,
{
    type Protocol = Self;
    type Event = User<A, behavior::BehaviorMessage<Self>>;
    type Sends = Diagnostics::Sends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: behavior::ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        Ok(match event.message {
            RegistryMessage::Bind { key, recipient } => {
                if let Some((_, current)) = self.bindings.iter().find(|(bound, _)| *bound == key) {
                    let rejection = RegistryError::AlreadyBound {
                        key,
                        recipient,
                        current: *current,
                    };
                    return Ok(Actions::send(self.diagnostics.rejected(rejection)));
                }
                self.bindings.push((key, recipient));
                Actions::cont()
            }
            RegistryMessage::Unbind { key, recipient } => {
                let Some(index) = self.bindings.iter().position(|(bound, _)| *bound == key) else {
                    let rejection = RegistryError::NotBound { key, recipient };
                    return Ok(Actions::send(self.diagnostics.rejected(rejection)));
                };
                if self.bindings[index].1 != recipient {
                    let rejection = RegistryError::StaleBinding {
                        key,
                        recipient,
                        current: self.bindings[index].1,
                    };
                    return Ok(Actions::send(self.diagnostics.rejected(rejection)));
                }
                self.bindings.remove(index);
                Actions::cont()
            }
            RegistryMessage::Lookup { key, reply_to } => {
                let result = self
                    .bindings
                    .iter()
                    .find(|(bound, _)| *bound == key)
                    .map_or_else(
                        || RegistryResult::Missing { key: key.clone() },
                        |(_, recipient)| RegistryResult::Found {
                            key: key.clone(),
                            recipient: *recipient,
                        },
                    );
                Actions::send(Diagnostics::delivered(reply_to.deliver(result)))
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Activate as _;
    use crate::diagnostic::DiagnosticAction;
    use behavior::{MailAddr, Step};

    #[derive(PartialEq, Eq)]
    struct Destination;
    struct Reply;

    impl behavior::Protocol for Destination {
        type Addr = MailAddr;
        type Msg = u8;
    }

    impl Behavior for Destination {
        type Protocol = Self;
        type Event = User<MailAddr, u8>;
        type Sends = Vec<Never>;
        type Ph = Never;
        type Error = Never;
        type Birth = NoBirths;

        fn transition(&mut self, _: behavior::ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
            Ok(Actions::cont())
        }
    }

    impl behavior::Protocol for Reply {
        type Addr = MailAddr;
        type Msg = RegistryResult<u8, Destination>;
    }

    impl Behavior for Reply {
        type Protocol = Self;
        type Event = User<MailAddr, behavior::BehaviorMessage<Self>>;
        type Sends = Vec<Never>;
        type Ph = Never;
        type Error = Never;
        type Birth = NoBirths;

        fn transition(&mut self, _: behavior::ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
            Ok(Actions::cont())
        }
    }

    type TestRegistry = Registry<MailAddr, u8, Destination, Recipient<Reply>>;

    #[test]
    fn wired_diagnostics_return_each_complete_rejection() {
        let one = Recipient::<Destination>::global(MailAddr(1));
        let two = Recipient::<Destination>::global(MailAddr(2));
        let mut registry = TestRegistry::new()
            .with_diagnostics(DiagnosticDisposition::terminate())
            .initialize()
            .unwrap()
            .behavior;
        for (message, expected) in [
            (
                RegistryMessage::Unbind {
                    key: 4,
                    recipient: one,
                },
                Some(RegistryError::NotBound {
                    key: 4,
                    recipient: one,
                }),
            ),
            (
                RegistryMessage::Bind {
                    key: 4,
                    recipient: one,
                },
                None,
            ),
            (
                RegistryMessage::Bind {
                    key: 4,
                    recipient: two,
                },
                Some(RegistryError::AlreadyBound {
                    key: 4,
                    recipient: two,
                    current: one,
                }),
            ),
            (
                RegistryMessage::Unbind {
                    key: 4,
                    recipient: two,
                },
                Some(RegistryError::StaleBinding {
                    key: 4,
                    recipient: two,
                    current: one,
                }),
            ),
        ] {
            let actions = registry.receive(MailAddr(9), message).unwrap();
            assert!(actions.sends.deliveries.is_empty());
            assert!(actions.creates.is_empty());
            assert_eq!(actions.become_, Step::Continue);
            let rejections: Vec<_> = actions
                .sends
                .diagnostics
                .into_requests()
                .into_iter()
                .map(|action| match action {
                    DiagnosticAction::Terminal { diagnostic } => diagnostic,
                    DiagnosticAction::Deliver { route, .. } => match route {},
                })
                .collect();
            assert!(rejections == Vec::from_iter(expected));
        }
        assert!(registry.definition().bindings() == [(4, one)]);

        let reply = Recipient::<Reply>::global(MailAddr(8));
        let found = registry
            .receive(
                MailAddr(9),
                RegistryMessage::Lookup {
                    key: 4,
                    reply_to: reply,
                },
            )
            .unwrap();
        assert!(found.sends.diagnostics.is_empty());
        assert!(
            found.sends.deliveries
                == [Delivery::new(
                    reply,
                    RegistryResult::Found {
                        key: 4,
                        recipient: one,
                    },
                )]
        );
    }

    #[test]
    fn rejected_mutations_leave_the_registry_unchanged() {
        let one = Recipient::<Destination>::global(MailAddr(1));
        let two = Recipient::<Destination>::global(MailAddr(2));
        let mut registry = (TestRegistry::new()).initialize().unwrap().behavior;

        let bound = registry
            .receive(
                MailAddr(9),
                RegistryMessage::Bind {
                    key: 4,
                    recipient: one,
                },
            )
            .unwrap();
        assert!(bound.sends.is_empty());
        assert!(bound.creates.is_empty());
        assert!(matches!(bound.become_, Step::Continue));

        for rejected in [
            RegistryMessage::Bind {
                key: 4,
                recipient: two,
            },
            RegistryMessage::Unbind {
                key: 4,
                recipient: two,
            },
            RegistryMessage::Unbind {
                key: 5,
                recipient: one,
            },
        ] {
            let actions = registry.receive(MailAddr(9), rejected).unwrap();
            assert!(actions.sends.is_empty());
            assert!(actions.creates.is_empty());
            assert_eq!(actions.become_, Step::Continue);
            assert!(registry.definition().bindings() == [(4, one)]);
        }

        let unbound = registry
            .receive(
                MailAddr(9),
                RegistryMessage::Unbind {
                    key: 4,
                    recipient: one,
                },
            )
            .unwrap();
        assert!(unbound.sends.is_empty());
        assert!(unbound.creates.is_empty());
        assert_eq!(unbound.become_, behavior::Step::Continue);
        assert!(registry.definition().bindings().is_empty());
    }

    #[test]
    fn lookups_reply_with_found_and_missing_results() {
        let destination = Recipient::<Destination>::global(MailAddr(1));
        let reply = Recipient::<Reply>::global(MailAddr(8));
        let mut registry = (TestRegistry::new()).initialize().unwrap().behavior;
        let bound = registry
            .receive(
                MailAddr(9),
                RegistryMessage::Bind {
                    key: 4,
                    recipient: destination,
                },
            )
            .unwrap();
        assert!(bound.sends.is_empty());
        assert!(bound.creates.is_empty());
        assert_eq!(bound.become_, behavior::Step::Continue);

        let found = registry
            .receive(
                MailAddr(9),
                RegistryMessage::Lookup {
                    key: 4,
                    reply_to: reply,
                },
            )
            .unwrap();
        assert!(
            found.sends
                == vec![Delivery::new(
                    reply,
                    RegistryResult::Found {
                        key: 4,
                        recipient: destination,
                    },
                )]
        );
        assert!(found.creates.is_empty());
        assert!(matches!(found.become_, Step::Continue));

        let missing = registry
            .receive(
                MailAddr(9),
                RegistryMessage::Lookup {
                    key: 5,
                    reply_to: reply,
                },
            )
            .unwrap();
        assert!(missing.sends == vec![Delivery::new(reply, RegistryResult::Missing { key: 5 })]);
    }
}
