mod installed_control;

use behavior::{
    ActionItem, ActionItemResult, ActiveTurn, Address, Behavior, BehaviorActed, ChildInputReason,
    EndpointAddress, Never, NoBirths, NoSends, Protocol, SourceAction, User,
};
use behavior_actors::proxy::{ProxyInputReceipt, ProxyInputResult, ProxyOperation};
use behavior_actors::worker::ImmediateStartup;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct RuntimeAddr(u64);

impl Address for RuntimeAddr {
    type Nonce = u64;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Endpoint(u64);

impl EndpointAddress for RuntimeAddr {
    type Established<P>
        = Endpoint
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

    fn address<P>(endpoint: &Endpoint) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        RuntimeAddr(endpoint.0)
    }
}

struct Worker;

impl Protocol for Worker {
    type Addr = RuntimeAddr;
    type Msg = Never;
}

impl Behavior for Worker {
    type Protocol = Self;
    type Event = User<RuntimeAddr, Never>;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {}
    }
}

struct Owner;

fn exact_proxy_operation_contract<Item>()
where
    Item: ActionItem<
            Accepted = ProxyInputReceipt<Worker, ImmediateStartup>,
            Rejection = ChildInputReason,
            Prerequisite = Never,
        > + SourceAction<Source = Owner>,
{
}

fn exact_proxy_result(
    result: ProxyInputResult<Owner, Worker, ImmediateStartup>,
) -> ActionItemResult<ProxyOperation<Owner, Worker, ImmediateStartup>> {
    result
}

#[test]
fn proxy_operation_uses_the_generic_source_settlement_contract() {
    exact_proxy_operation_contract::<ProxyOperation<Owner, Worker, ImmediateStartup>>();
    let result = None::<ProxyInputResult<Owner, Worker, ImmediateStartup>>;
    assert!(result.map(exact_proxy_result).is_none());
}
