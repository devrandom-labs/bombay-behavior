use behavior::InterpretationProgress;
use behavior::{
    Behavior, BehaviorAddr, ChildInputReason, CreationId, EndpointAddress, EstablishedActor,
    ItemSettlement, Never,
};
use behavior_actors::proxy::{
    ProxyControl, ProxyControlAdmission, ProxyInputReceipt, ProxyInputResult, ProxyOperation,
    StableProxy,
};

struct ProxyControlHost<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    proxy: Option<EstablishedActor<StableProxy<Worker>>>,
    admitted: Option<(CreationId, ProxyControl<Worker>)>,
}

impl<Worker> ProxyControlAdmission<Worker> for ProxyControlHost<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn admit_proxy_control(
        &mut self,
        creation: CreationId,
        control: ProxyControl<Worker>,
    ) -> ItemSettlement<
        ProxyControl<Worker>,
        EstablishedActor<StableProxy<Worker>>,
        ChildInputReason,
        Never,
    > {
        assert!(
            self.admitted.is_none(),
            "one control is admitted per test host"
        );
        let Some(proxy) = self.proxy.take() else {
            return ItemSettlement::Rejected {
                item: control,
                reason: ChildInputReason::ClosedControlLane,
            };
        };
        self.admitted = Some((creation, control));
        ItemSettlement::Accepted(proxy)
    }
}

/// Settle an actual owner request, retaining its admitted private control for
/// the pure proxy transition exercised by the calling test.
pub fn admit_proxy_operation<Source, Worker>(
    operation: ProxyOperation<Source, Worker>,
    proxy: EstablishedActor<StableProxy<Worker>>,
) -> (CreationId, ProxyControl<Worker>, ProxyInputReceipt<Worker>)
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    let expected_creation = operation.creation();
    let mut host = ProxyControlHost {
        proxy: Some(proxy),
        admitted: None,
    };
    let ItemSettlement::Accepted(receipt) = settle_proxy_operation(operation, &mut host) else {
        panic!("the exact proxy control is admitted")
    };
    let (actual_creation, control) = host
        .admitted
        .take()
        .unwrap_or_else(|| panic!("the admitted control remains owned by the test host"));
    assert_eq!(actual_creation, expected_creation);
    (expected_creation, control, receipt)
}

pub fn refuse_proxy_operation<Source, Worker>(
    operation: ProxyOperation<Source, Worker>,
) -> ProxyInputResult<Source, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    let mut host = ProxyControlHost {
        proxy: None,
        admitted: None,
    };
    let settlement = settle_proxy_operation(operation, &mut host);
    assert!(host.admitted.is_none());
    behavior::SettledItem::Attempted(settlement)
}

fn settle_proxy_operation<Source, Worker>(
    operation: ProxyOperation<Source, Worker>,
    host: &mut ProxyControlHost<Worker>,
) -> ItemSettlement<
    ProxyOperation<Source, Worker>,
    ProxyInputReceipt<Worker>,
    ChildInputReason,
    Never,
>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    let mut progress = Some(InterpretationProgress::Original(operation));
    ProxyOperation::settle(&mut progress, host);
    let Some(InterpretationProgress::Completed(settlement)) = progress else {
        panic!("the actual proxy host must return its complete settlement");
    };
    settlement.into_settlement()
}
