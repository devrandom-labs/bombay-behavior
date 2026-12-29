//! Address with exact endpoints, shared by this crate's unit tests.

use std::sync::{Arc, Weak};

use behavior::{Address, Behavior, EndpointAddress, EstablishedRecipient, Protocol};

/// Address of one actor in a unit test.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RuntimeAddr(pub u64);

impl Address for RuntimeAddr {
    type Nonce = u64;
}

/// Exact endpoint that keeps its mailbox open while a clone exists.
#[derive(Clone, Debug)]
pub struct Endpoint {
    address: RuntimeAddr,
    mailbox: Arc<()>,
}

impl PartialEq for Endpoint {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.mailbox, &other.mailbox)
    }
}

impl Eq for Endpoint {}

/// Installed authority retaining the exact event sum of `B`.
pub struct Installed<B: Behavior> {
    endpoint: Endpoint,
    control: std::sync::mpsc::Sender<B::Event>,
}

impl<B: Behavior> Clone for Installed<B> {
    fn clone(&self) -> Self {
        Self {
            endpoint: self.endpoint.clone(),
            control: self.control.clone(),
        }
    }
}

impl EndpointAddress for RuntimeAddr {
    type Established<P>
        = Endpoint
    where
        P: Protocol<Addr = Self>;

    type Installed<B>
        = Installed<B>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(installed: &Self::Installed<B>) -> Endpoint
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>,
    {
        installed.endpoint.clone()
    }

    fn address<P>(endpoint: &Endpoint) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        endpoint.address
    }
}

/// Issue one exact recipient and a probe of its mailbox.
///
/// The probe upgrades exactly while some clone of the recipient exists.
pub fn exact<P>(address: u64) -> (EstablishedRecipient<P>, Weak<()>)
where
    P: Protocol<Addr = RuntimeAddr>,
{
    let mailbox = Arc::new(());
    let probe = Arc::downgrade(&mailbox);
    let recipient = EstablishedRecipient::issued(Endpoint {
        address: RuntimeAddr(address),
        mailbox,
    });
    (recipient, probe)
}
