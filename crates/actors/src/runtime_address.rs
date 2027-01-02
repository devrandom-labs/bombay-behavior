//! Address with exact endpoints, shared by this crate's unit tests.

use core::num::NonZeroU64;
use core::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use behavior::{Address, Behavior, EndpointAddress, EstablishedRecipient, Protocol};

static NEXT_ENDPOINT_PROVENANCE: AtomicU64 = AtomicU64::new(1);

/// Zero-allocation unforgeable provenance token of one exact test endpoint.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct EndpointProvenance(NonZeroU64);

impl EndpointProvenance {
    fn issue() -> Self {
        // Memory ordering: `Relaxed` RMW is sufficient because `EndpointProvenance`
        // publishes no dependent shared state; it requires only global uniqueness
        // of each issued `NonZeroU64` provenance token across threads.
        let issued = NEXT_ENDPOINT_PROVENANCE
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .unwrap_or_else(|_| panic!("endpoint provenance counter exhausted"));
        let Some(provenance) = NonZeroU64::new(issued) else {
            panic!("endpoint provenance counter wrapped to zero");
        };
        Self(provenance)
    }
}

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
    mailbox: Arc<EndpointProvenance>,
}

impl PartialEq for Endpoint {
    fn eq(&self, other: &Self) -> bool {
        *self.mailbox == *other.mailbox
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
pub fn exact<P>(address: u64) -> (EstablishedRecipient<P>, Weak<EndpointProvenance>)
where
    P: Protocol<Addr = RuntimeAddr>,
{
    let mailbox = Arc::new(EndpointProvenance::issue());
    let probe = Arc::downgrade(&mailbox);
    let recipient = EstablishedRecipient::issued(Endpoint {
        address: RuntimeAddr(address),
        mailbox,
    });
    (recipient, probe)
}
