//! Generic construction tests for real catalogue behavior layers.

mod installed_control;

use core::marker::PhantomData;
use std::time::{Duration, Instant};

use behavior_actors::{
    Activate as _, Deadline, EstablishedTerminationMonitor, FinalizeOnShutdown, ObservationId,
    ObserveEstablished, OneShot, Periodic, ReceiveTimeout, ShutdownRequested, StashRoute,
    StopOnShutdown, UnlimitedStash,
};
use behavior_core::{
    Actions, Address, Behavior, BehaviorActed, BehaviorLayer, Delivery, EndpointAddress,
    EstablishedRecipient, MailAddr, MessageProtocol, Never, NoBirths, Protocol, Recipient, Step,
};

fn apply<B, L>(behavior: B, layer: L) -> L::Output
where
    B: Behavior,
    L: BehaviorLayer<B>,
{
    layer.layer(behavior)
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct RuntimeAddr(u64);

impl Address for RuntimeAddr {
    type Nonce = u64;
}

struct Endpoint<P>(PhantomData<fn() -> P>);

impl<P> Clone for Endpoint<P> {
    fn clone(&self) -> Self {
        Self(PhantomData)
    }
}

impl EndpointAddress for RuntimeAddr {
    type Established<P>
        = Endpoint<P>
    where
        P: Protocol<Addr = Self>;

    type Installed<B>
        =
        installed_control::InstalledControl<B, <Self as EndpointAddress>::Established<B::Protocol>>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(
        installed: &Self::Installed<B>,
    ) -> <Self as EndpointAddress>::Established<B::Protocol>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>,
    {
        installed.endpoint().clone()
    }

    fn address<P>(_: &Endpoint<P>) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        RuntimeAddr(0)
    }
}

type EchoReply = MessageProtocol<MailAddr, u16>;

struct Echo;

#[behavior_core::behavior(
    addr = MailAddr,
    message = (u16, Recipient<EchoReply>),
    sends = Vec<Delivery<EchoReply>>,
)]
impl Echo {
    fn receive(
        &mut self,
        _: MailAddr,
        (value, reply_to): (u16, Recipient<EchoReply>),
    ) -> BehaviorActed<Self> {
        Ok(Actions::send(vec![Delivery::new(reply_to, value)]))
    }
}

fn deliver_echo(_: &(u16, Recipient<EchoReply>)) -> StashRoute {
    StashRoute::Deliver
}

fn finalize_echo(
    _: &mut Echo,
    _: ShutdownRequested,
) -> Actions<MailAddr, Never, Vec<Delivery<EchoReply>>, NoBirths> {
    Actions::send(vec![Delivery::new(Recipient::global(MailAddr(31)), 7)])
}

struct ExactPeer;

impl Protocol for ExactPeer {
    type Addr = RuntimeAddr;
    type Msg = ();
}

struct ExactDomain;

#[behavior_core::behavior(addr = RuntimeAddr, message = u8)]
impl ExactDomain {
    fn receive(&mut self, _: RuntimeAddr, _: u8) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

#[test]
fn captured_and_function_layers_preserve_domain_sends_and_outer_shutdown() {
    let stashed = apply(Echo, |inner| {
        UnlimitedStash::new(inner, |_, message| deliver_echo(message))
    });
    let mut root = apply(stashed, StopOnShutdown::new)
        .initialize()
        .unwrap()
        .behavior;

    let stored = root
        .receive(MailAddr(1), (30, Recipient::global(MailAddr(9))))
        .unwrap();
    assert_eq!(stored.sends.inner.len(), 1);
    assert!(stored.creates.is_empty());
    assert!(matches!(stored.become_, Step::Continue));

    let stopped = root.on_path(ShutdownRequested).unwrap();
    assert!(stopped.sends.inner.is_empty());
    assert!(stopped.creates.is_empty());
    assert!(matches!(stopped.become_, Step::Stop(_)));
}

#[test]
fn finalization_layer_preserves_its_complete_transition_before_stopping() {
    let mut root = apply(Echo, |inner| FinalizeOnShutdown::new(inner, finalize_echo))
        .initialize()
        .unwrap()
        .behavior;

    let finalized = root.on_path(ShutdownRequested).unwrap();
    assert_eq!(finalized.sends.inner.len(), 1);
    assert_eq!(finalized.sends.inner[0].to.address(), MailAddr(31));
    assert_eq!(finalized.sends.inner[0].message, 7);
    assert!(finalized.creates.is_empty());
    assert!(matches!(finalized.become_, Step::Stop(_)));
}

#[test]
fn generic_consumer_carries_every_stateless_and_timing_transformation_output() {
    let deadline = apply(Echo, |inner| {
        Deadline::new(inner, Some(Instant::now() + Duration::from_secs(1)), |_| {
            Step::Continue
        })
    })
    .initialize()
    .unwrap();
    assert_eq!(deadline.actions.sends.owned.len(), 1);
    assert!(deadline.actions.sends.inner.is_empty());

    let one_shot = apply(Echo, |inner| {
        OneShot::new(inner, Duration::from_secs(1), |_| Actions::cont())
    })
    .initialize()
    .unwrap();
    assert_eq!(one_shot.actions.sends.owned.len(), 1);
    assert!(one_shot.actions.sends.inner.is_empty());

    let periodic = apply(Echo, |inner| {
        Periodic::new(inner, Duration::from_secs(1), |_| Actions::cont())
    })
    .initialize()
    .unwrap();
    assert_eq!(periodic.actions.sends.owned.len(), 1);
    assert!(periodic.actions.sends.inner.is_empty());

    let timeout = apply(Echo, |inner| {
        ReceiveTimeout::new(inner, Duration::from_secs(1), |_| Actions::cont())
    })
    .initialize()
    .unwrap();
    assert_eq!(timeout.actions.sends.owned.len(), 1);
    assert!(timeout.actions.sends.inner.is_empty());
}

#[test]
fn generic_consumer_carries_exact_observation_transformation_output() {
    let monitor = apply(ExactDomain, |inner| {
        let request = ObserveEstablished::<ExactPeer>::new(
            ObservationId(21),
            EstablishedRecipient::issued(Endpoint(PhantomData)),
        );
        EstablishedTerminationMonitor::established(inner, request, |_, _| Actions::cont())
    })
    .initialize()
    .unwrap();
    assert_eq!(monitor.actions.sends.owned.len(), 1);
    assert!(matches!(
        monitor.actions.sends.inner,
        behavior_core::NoSends
    ));
}
