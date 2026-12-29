//! Bounded mailboxes and a model interpreter of [`Offers`].
//!
//! The interpreter makes exactly one non-waiting admission attempt per offer,
//! in offer order, and drops each route before the next attempt. It has no
//! await point, so [`MailboxSpace::settle`] completes it with a single poll and
//! panics if that is ever insufficient.

use core::future::{Future, ready};
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::collections::BTreeMap;
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use behavior_core::{
    ActionItemResult, Address, Behavior, EndpointAddress, EstablishedRecipient, Here,
    InterpretEstablished, InterpretItem, InterpretSends, Interpretation, InterpretationProgress,
    ItemSettlement, Never, Offer, OfferOutcome, OfferRejection, Offers, OffersSettled, Protocol,
    ReplyRoute, SourceActions,
};

/// Address of one bounded mailbox.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BoundedAddr(pub u64);

impl Address for BoundedAddr {
    type Nonce = u64;
}

/// Whether a mailbox still admits messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Admission {
    Open,
    Closed,
}

struct BoundedMailbox<M> {
    slots: usize,
    admission: Admission,
    messages: Vec<M>,
}

/// Exact endpoint sharing ownership of one bounded mailbox.
pub struct BoundedEndpoint<P: Protocol> {
    address: BoundedAddr,
    mailbox: Arc<Mutex<BoundedMailbox<P::Msg>>>,
}

impl<P: Protocol> Clone for BoundedEndpoint<P> {
    fn clone(&self) -> Self {
        Self {
            address: self.address,
            mailbox: Arc::clone(&self.mailbox),
        }
    }
}

/// Two endpoints are equal exactly when they share one mailbox.
impl<P: Protocol> PartialEq for BoundedEndpoint<P> {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.mailbox, &other.mailbox)
    }
}

impl<P: Protocol> Eq for BoundedEndpoint<P> {}

impl<P: Protocol> BoundedEndpoint<P> {
    fn mailbox(&self) -> MutexGuard<'_, BoundedMailbox<P::Msg>> {
        self.mailbox.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn admit(&self, message: P::Msg) -> Result<(), OfferRejection> {
        let mut mailbox = self.mailbox();
        match mailbox.admission {
            Admission::Closed => Err(OfferRejection::ClosedRecipient),
            Admission::Open if mailbox.messages.len() >= mailbox.slots => {
                Err(OfferRejection::RecipientFull)
            }
            Admission::Open => {
                mailbox.messages.push(message);
                Ok(())
            }
        }
    }
}

/// Installed authority retaining the exact event sum of `B`.
pub struct BoundedActor<B: Behavior> {
    endpoint: BoundedEndpoint<B::Protocol>,
    control: Sender<B::Event>,
}

impl<B: Behavior> Clone for BoundedActor<B> {
    fn clone(&self) -> Self {
        Self {
            endpoint: self.endpoint.clone(),
            control: self.control.clone(),
        }
    }
}

impl EndpointAddress for BoundedAddr {
    type Established<P>
        = BoundedEndpoint<P>
    where
        P: Protocol<Addr = Self>;

    type Installed<B>
        = BoundedActor<B>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(installed: &Self::Installed<B>) -> BoundedEndpoint<B::Protocol>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>,
    {
        installed.endpoint.clone()
    }

    fn address<P>(endpoint: &BoundedEndpoint<P>) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        endpoint.address
    }
}

/// The receiving side of one bounded mailbox.
///
/// It does not keep the mailbox open: a mailbox lives as long as the space or
/// some issued route holds it.
pub struct BoundedInbox<P: Protocol> {
    mailbox: Weak<Mutex<BoundedMailbox<P::Msg>>>,
}

impl<P: Protocol> BoundedInbox<P> {
    /// Take every admitted message in admission order, freeing its slots.
    #[must_use]
    pub fn receive(&self) -> Vec<P::Msg> {
        self.mailbox.upgrade().map_or_else(Vec::new, |mailbox| {
            core::mem::take(
                &mut mailbox
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .messages,
            )
        })
    }

    /// Stop admitting messages.
    pub fn close(&self) {
        if let Some(mailbox) = self.mailbox.upgrade() {
            mailbox
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .admission = Admission::Closed;
        }
    }

    /// Number of routes and installed names that still hold the mailbox.
    #[must_use]
    pub fn holders(&self) -> usize {
        self.mailbox.strong_count()
    }
}

/// Logical names of one protocol, and the model interpreter of its offers.
pub struct MailboxSpace<P: Protocol> {
    installed: BTreeMap<BoundedAddr, BoundedEndpoint<P>>,
}

impl<P: Protocol> Default for MailboxSpace<P> {
    fn default() -> Self {
        Self {
            installed: BTreeMap::new(),
        }
    }
}

struct EndpointTransfer;

impl<P: Protocol<Addr = BoundedAddr>> InterpretEstablished<P> for EndpointTransfer {
    type Output = BoundedEndpoint<P>;

    fn interpret_established(&mut self, endpoint: BoundedEndpoint<P>) -> BoundedEndpoint<P> {
        endpoint
    }
}

impl<P: Protocol<Addr = BoundedAddr>> MailboxSpace<P> {
    /// Create one mailbox with `slots` free slots and no logical name.
    #[must_use]
    pub fn mailbox(
        address: BoundedAddr,
        slots: usize,
    ) -> (EstablishedRecipient<P>, BoundedInbox<P>) {
        let mailbox = Arc::new(Mutex::new(BoundedMailbox {
            slots,
            admission: Admission::Open,
            messages: Vec::new(),
        }));
        let inbox = BoundedInbox {
            mailbox: Arc::downgrade(&mailbox),
        };
        (
            EstablishedRecipient::issued(BoundedEndpoint { address, mailbox }),
            inbox,
        )
    }

    /// Install one mailbox under its logical address.
    pub fn install(&mut self, address: BoundedAddr, slots: usize) -> BoundedInbox<P> {
        let (recipient, inbox) = Self::mailbox(address, slots);
        self.installed
            .insert(address, recipient.interpret(&mut EndpointTransfer));
        inbox
    }

    fn offer(&self, offer: Offer<P>) -> OfferOutcome<P> {
        let to = offer.to.address();
        let result = match offer.to {
            ReplyRoute::Logical(recipient) => self
                .installed
                .get(&recipient.address())
                .ok_or(OfferRejection::UnknownAddress)
                .and_then(|endpoint| endpoint.admit(offer.message)),
            ReplyRoute::Established(recipient) => recipient
                .interpret(&mut EndpointTransfer)
                .admit(offer.message),
        };
        OfferOutcome { to, result }
    }

    /// Interpret one lane and return its results in authored order.
    ///
    /// # Panics
    ///
    /// Panics if interpretation waits, or if a completed lane has no result.
    #[must_use]
    pub fn settle<Tag>(
        &mut self,
        lane: SourceActions<Offers<P, Tag>>,
    ) -> Vec<ActionItemResult<Offers<P, Tag>>>
    where
        P: Send,
        P::Msg: Send,
        Tag: Send,
    {
        let mut progress = Some(InterpretationProgress::Original(lane));
        {
            let mut interpretation = pin!(<SourceActions<Offers<P, Tag>> as InterpretSends<
                Self,
                (),
                Here,
            >>::interpret(&mut progress, self,));
            let Poll::Ready(()) = interpretation
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
            else {
                panic!("an offer waited for its recipient");
            };
        }
        match progress {
            Some(InterpretationProgress::Completed(
                Interpretation::Complete(settled) | Interpretation::Corrupt(settled),
            )) => settled.into_inputs(),
            Some(InterpretationProgress::Original(_) | InterpretationProgress::Interpreting(_))
            | None => panic!("a finished interpretation has no result"),
        }
    }
}

impl<P, Tag, RootEvent, Path> InterpretItem<Offers<P, Tag>, RootEvent, Path> for MailboxSpace<P>
where
    P: Protocol<Addr = BoundedAddr, Msg: Send> + Send,
    Tag: Send,
{
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<Offers<P, Tag>>,
        received: &'a mut Option<
            ItemSettlement<Offers<P, Tag>, OffersSettled<P, Tag>, Never, Never>,
        >,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        Offers<P, Tag>: 'a,
    {
        if let Some(Offers { tag, offers }) = input.take() {
            *received = Some(ItemSettlement::Accepted(OffersSettled {
                tag,
                outcomes: offers.into_iter().map(|offer| self.offer(offer)).collect(),
            }));
        }
        ready(())
    }
}
