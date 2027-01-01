mod installed_control;

use behavior::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorAddr, BirthProtocol, Delivery,
    EndpointAddress, LogicalDeliveryProtocols, Never, NoBirthProtocols, NoBirths, Protocol, User,
};
use behavior_actors::proxy::StableProxy;
use behavior_actors::worker::{ImmediateStartup, StartupPlan};

fn accepts_proxy_child<Worker, Plan>()
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    fn accepts_behavior<Actor>()
    where
        Actor: Behavior,
    {
    }

    accepts_behavior::<StableProxy<Worker, Plan>>();
}

#[derive(Clone, Copy, Eq, PartialEq)]
struct RuntimeAddress;

impl Address for RuntimeAddress {
    type Nonce = u16;
}

#[derive(Clone, Copy)]
struct AccountEndpoint;

impl EndpointAddress for RuntimeAddress {
    type Established<P>
        = AccountEndpoint
    where
        P: Protocol<Addr = Self>;

    type Installed<B>
        =
        installed_control::InstalledControl<B, <Self as EndpointAddress>::Established<B::Protocol>>
    where
        B: behavior::Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(
        installed: &Self::Installed<B>,
    ) -> <Self as EndpointAddress>::Established<B::Protocol>
    where
        B: behavior::Behavior<Protocol: Protocol<Addr = Self>>,
    {
        installed.endpoint().clone()
    }

    fn address<P>(_: &AccountEndpoint) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        RuntimeAddress
    }
}

struct AccountWorker;

struct HostedNotice;

impl Protocol for HostedNotice {
    type Addr = RuntimeAddress;
    type Msg = ();
}

impl Protocol for AccountWorker {
    type Addr = RuntimeAddress;
    type Msg = u8;
}

impl Behavior for AccountWorker {
    type Protocol = Self;
    type Event = User<RuntimeAddress, u8>;
    type Sends = Vec<Delivery<HostedNotice>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

#[test]
fn a_proxy_owner_needs_only_the_proxy_behavior_contract() {
    accepts_proxy_child::<AccountWorker, ImmediateStartup>();
}

#[test]
fn worker_and_proxy_sends_project_distinct_logical_destinations() {
    trait Same<T> {}
    impl<T> Same<T> for T {}
    fn exact<Actual: Same<Expected>, Expected>() {}

    exact::<
        <<AccountWorker as Behavior>::Sends as LogicalDeliveryProtocols>::Protocols,
        BirthProtocol<HostedNotice, NoBirthProtocols>,
    >();
    exact::<
        <<StableProxy<AccountWorker, ImmediateStartup> as Behavior>::Sends as LogicalDeliveryProtocols>::Protocols,
        NoBirthProtocols,
    >();
}
