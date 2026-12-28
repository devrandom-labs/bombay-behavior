mod installed_control;

use core::future::Future;

use behavior::{
    ActionItem, Actions, ActiveTurn, Address, Behavior, BehaviorActed, CreationCorrelation,
    CreationId, CreationSequence, EndpointAddress, Here, InterpretItem, InterpretSends,
    Interpretation, InterpretationProgress, InterpreterRequests, ItemSettlement, Never, NoBirths,
    NoSends, Protocol, SendSettlements, SettledItem, User,
};
use behavior_actors::{
    CancelObservation, Exit, InterpretEstablishedObservation, ObservationAuthority, ObservationId,
    ObserveEstablished, ObserveEstablishedCreation, ReportTerminalOutcome,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ProbeAddr(u64);

impl Address for ProbeAddr {
    type Nonce = u64;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ProbeEndpoint(u64);

impl EndpointAddress for ProbeAddr {
    type Established<P>
        = ProbeEndpoint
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

    fn address<P>(endpoint: &ProbeEndpoint) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        ProbeAddr(endpoint.0)
    }
}

struct ProbeProtocol;

impl Protocol for ProbeProtocol {
    type Addr = ProbeAddr;
    type Msg = ();
}

struct ProbeChild;

impl Behavior for ProbeChild {
    type Protocol = ProbeProtocol;
    type Event = User<ProbeAddr, ()>;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::stop())
    }
}

struct ProbeRole;

fn requires_action_item<T: ActionItem>() {}

fn requires_creation_correlation<T>()
where
    T: ActionItem<
            Accepted = (),
            Rejection = Never,
            Prerequisite = CreationCorrelation<ProbeProtocol, ProbeRole>,
        >,
{
}

struct AcceptanceRuntime;

impl InterpretItem<ReportTerminalOutcome<ProbeAddr>, (), Here> for AcceptanceRuntime {
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<ReportTerminalOutcome<ProbeAddr>>,
        received: &'a mut Option<
            ItemSettlement<
                ReportTerminalOutcome<ProbeAddr>,
                (),
                Never,
                <ReportTerminalOutcome<ProbeAddr> as ActionItem>::Prerequisite,
            >,
        >,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        ReportTerminalOutcome<ProbeAddr>: 'a,
    {
        async move {
            if received.is_none() {
                if let Some(_request) = input.take() {
                    *received = Some(ItemSettlement::Accepted(()));
                }
            }
        }
    }
}

impl InterpretItem<ObserveEstablished<ProbeProtocol>, (), Here> for AcceptanceRuntime {
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<ObserveEstablished<ProbeProtocol>>,
        received: &'a mut Option<
            ItemSettlement<
                ObserveEstablished<ProbeProtocol>,
                (),
                Never,
                <ObserveEstablished<ProbeProtocol> as ActionItem>::Prerequisite,
            >,
        >,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        ObserveEstablished<ProbeProtocol>: 'a,
    {
        async move {
            if received.is_none() {
                if let Some(_request) = input.take() {
                    *received = Some(ItemSettlement::Accepted(()));
                }
            }
        }
    }
}

impl InterpretItem<CancelObservation<ProbeProtocol>, (), Here> for AcceptanceRuntime {
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<CancelObservation<ProbeProtocol>>,
        received: &'a mut Option<
            ItemSettlement<
                CancelObservation<ProbeProtocol>,
                (),
                Never,
                <CancelObservation<ProbeProtocol> as ActionItem>::Prerequisite,
            >,
        >,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        CancelObservation<ProbeProtocol>: 'a,
    {
        async move {
            if received.is_none() {
                if let Some(_request) = input.take() {
                    *received = Some(ItemSettlement::Accepted(()));
                }
            }
        }
    }
}

impl InterpretItem<ObserveEstablishedCreation<ProbeChild, ProbeRole>, (), Here>
    for AcceptanceRuntime
{
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<ObserveEstablishedCreation<ProbeChild, ProbeRole>>,
        received: &'a mut Option<
            ItemSettlement<
                ObserveEstablishedCreation<ProbeChild, ProbeRole>,
                (),
                Never,
                <ObserveEstablishedCreation<ProbeChild, ProbeRole> as ActionItem>::Prerequisite,
            >,
        >,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        ObserveEstablishedCreation<ProbeChild, ProbeRole>: 'a,
    {
        async move {
            if received.is_none() {
                if let Some(_request) = input.take() {
                    *received = Some(ItemSettlement::Accepted(()));
                }
            }
        }
    }
}

struct CreationBlockedRuntime;

impl InterpretItem<ObserveEstablishedCreation<ProbeChild, ProbeRole>, (), Here>
    for CreationBlockedRuntime
{
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<ObserveEstablishedCreation<ProbeChild, ProbeRole>>,
        received: &'a mut Option<
            ItemSettlement<
                ObserveEstablishedCreation<ProbeChild, ProbeRole>,
                (),
                Never,
                CreationCorrelation<ProbeProtocol, ProbeRole>,
            >,
        >,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        ObserveEstablishedCreation<ProbeChild, ProbeRole>: 'a,
    {
        async move {
            if received.is_none() {
                if let Some(item) = input.take() {
                    let prerequisite = CreationCorrelation::new(item.creation);
                    *received = Some(ItemSettlement::Blocked { item, prerequisite });
                }
            }
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
enum CapturedObservation {
    Started(ObservationId, ProbeEndpoint),
    Cancelled(ObservationId),
}

struct ObservationCapture;

impl InterpretEstablishedObservation<ProbeProtocol> for ObservationCapture {
    type Output = CapturedObservation;

    fn observe(
        &mut self,
        request: ObserveEstablished<ProbeProtocol>,
        endpoint: ProbeEndpoint,
    ) -> Self::Output {
        let id = request.id();
        drop(request);
        CapturedObservation::Started(id, endpoint)
    }

    fn cancel(&mut self, request: CancelObservation<ProbeProtocol>) -> Self::Output {
        let id = request.id();
        drop(request);
        CapturedObservation::Cancelled(id)
    }
}

#[derive(Default)]
struct ObservationSettlementCapture {
    calls: Vec<CapturedObservation>,
}

impl InterpretEstablishedObservation<ProbeProtocol> for ObservationSettlementCapture {
    type Output = ();

    fn observe(&mut self, request: ObserveEstablished<ProbeProtocol>, endpoint: ProbeEndpoint) {
        let id = request.id();
        drop(request);
        self.calls.push(CapturedObservation::Started(id, endpoint));
    }

    fn cancel(&mut self, request: CancelObservation<ProbeProtocol>) {
        let id = request.id();
        drop(request);
        self.calls.push(CapturedObservation::Cancelled(id));
    }
}

fn creation_id() -> CreationId {
    CreationSequence::new()
        .issue()
        .expect("the test sequence has an initial creation ID")
}

async fn require_accepted_settlement<Item>(item: Item)
where
    Item: ActionItem<Accepted = ()>,
    Item::Custody: Send,
    AcceptanceRuntime: InterpretItem<Item, (), Here>,
{
    let mut progress = Some(InterpretationProgress::Original(InterpreterRequests::one(
        item,
    )));
    <InterpreterRequests<Item> as InterpretSends<AcceptanceRuntime, (), Here>>::interpret(
        &mut progress,
        &mut AcceptanceRuntime,
    )
    .await;
    let Some(InterpretationProgress::Completed(settlement)) = progress else {
        panic!("the accepting interpreter must return its actual complete settlement");
    };

    assert!(matches!(
        settlement,
        Interpretation::Complete(settlements)
            if matches!(
                settlements.as_slice(),
                [SettledItem::Attempted(ItemSettlement::Accepted(()))]
            )
    ));
}

fn recover_unattempted<Item>(item: Item) -> Item
where
    Item: ActionItem,
{
    let mut progress = Some(InterpretationProgress::Original(InterpreterRequests::one(
        item,
    )));
    <InterpreterRequests<Item> as SendSettlements>::unattempted(&mut progress);
    let Some(InterpretationProgress::Completed(settlements)) = progress else {
        panic!("the cold product must return all original unattempted requests");
    };
    let mut settlements = settlements.into_settlement().into_iter();
    let recovered = match settlements.next() {
        Some(SettledItem::Unattempted(item)) => item,
        Some(SettledItem::Attempted(_)) => panic!("an unattempted product attempted its item"),
        None => panic!("the source item was lost"),
    };
    let remaining_settlements = settlements.next();
    assert!(remaining_settlements.is_none());
    recovered
}

#[test]
fn public_interpreter_requests_own_action_item_contracts() {
    requires_action_item::<ReportTerminalOutcome<ProbeAddr>>();
    requires_action_item::<ObserveEstablished<ProbeProtocol>>();
    requires_action_item::<CancelObservation<ProbeProtocol>>();
    requires_action_item::<ObserveEstablishedCreation<ProbeChild, ProbeRole>>();
    requires_creation_correlation::<ObserveEstablishedCreation<ProbeChild, ProbeRole>>();
}

#[tokio::test]
async fn public_interpreter_requests_have_accepted_settlements() {
    require_accepted_settlement(ReportTerminalOutcome::<ProbeAddr>::new(Ok(Exit::Normal))).await;
    require_accepted_settlement(ObserveEstablished::<ProbeProtocol>::new(
        ObservationId(11),
        behavior::EstablishedRecipient::issued(ProbeEndpoint(12)),
    ))
    .await;
    require_accepted_settlement(CancelObservation::<ProbeProtocol>::new(
        ObservationAuthority::issued(ObserveEstablished::new(
            ObservationId(13),
            behavior::EstablishedRecipient::issued(ProbeEndpoint(13)),
        )),
    ))
    .await;
    require_accepted_settlement(ObserveEstablishedCreation::<ProbeChild, ProbeRole>::new(
        creation_id(),
    ))
    .await;
}

#[test]
fn unattempted_settlements_return_each_exact_source_request() {
    let report = recover_unattempted(ReportTerminalOutcome::new(Ok(Exit::LinkDied(ProbeAddr(
        21,
    )))));
    assert_eq!(report.outcome, Ok(Exit::LinkDied(ProbeAddr(21))));

    let observation = recover_unattempted(ObserveEstablished::<ProbeProtocol>::new(
        ObservationId(22),
        behavior::EstablishedRecipient::issued(ProbeEndpoint(23)),
    ));
    let observed = observation.interpret(&mut ObservationCapture);
    assert_eq!(
        observed,
        CapturedObservation::Started(ObservationId(22), ProbeEndpoint(23))
    );

    let cancellation = recover_unattempted(CancelObservation::<ProbeProtocol>::new(
        ObservationAuthority::issued(ObserveEstablished::new(
            ObservationId(24),
            behavior::EstablishedRecipient::issued(ProbeEndpoint(24)),
        )),
    ));
    let cancelled = cancellation.interpret(&mut ObservationCapture);
    assert_eq!(cancelled, CapturedObservation::Cancelled(ObservationId(24)));

    let creation = creation_id();
    let observation = recover_unattempted(
        ObserveEstablishedCreation::<ProbeChild, ProbeRole>::new(creation),
    );
    assert_eq!(observation.creation, creation);
}

#[tokio::test]
async fn established_creation_observation_retains_its_blocking_correlation() {
    let creation = creation_id();
    let mut progress = Some(InterpretationProgress::Original(InterpreterRequests::one(
        ObserveEstablishedCreation::<ProbeChild, ProbeRole>::new(creation),
    )));
    <InterpreterRequests<ObserveEstablishedCreation<ProbeChild, ProbeRole>> as InterpretSends<
        CreationBlockedRuntime,
        (),
        Here,
    >>::interpret(&mut progress, &mut CreationBlockedRuntime)
    .await;
    let Some(InterpretationProgress::Completed(settlement)) = progress else {
        panic!("the blocked interpreter must retain its complete actual correlation");
    };

    assert!(matches!(
        settlement,
        Interpretation::Complete(settlements)
            if matches!(
                settlements.as_slice(),
                [SettledItem::Attempted(ItemSettlement::Blocked {
                    item,
                    prerequisite,
                })] if item.creation == creation && prerequisite.id() == creation
            )
    ));
}

#[test]
fn exact_observation_requests_own_their_accepted_settlement() {
    let mut runtime = ObservationSettlementCapture::default();
    let observed = ObserveEstablished::<ProbeProtocol>::new(
        ObservationId(31),
        behavior::EstablishedRecipient::issued(ProbeEndpoint(32)),
    )
    .settle(&mut runtime);
    let cancelled = CancelObservation::<ProbeProtocol>::new(ObservationAuthority::issued(
        ObserveEstablished::new(
            ObservationId(33),
            behavior::EstablishedRecipient::issued(ProbeEndpoint(33)),
        ),
    ))
    .settle(&mut runtime);

    assert!(matches!(observed, ItemSettlement::Accepted(())));
    assert!(matches!(cancelled, ItemSettlement::Accepted(())));
    assert_eq!(
        runtime.calls,
        [
            CapturedObservation::Started(ObservationId(31), ProbeEndpoint(32)),
            CapturedObservation::Cancelled(ObservationId(33)),
        ]
    );
}
