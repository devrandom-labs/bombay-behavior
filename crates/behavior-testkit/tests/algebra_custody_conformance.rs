//! Independent conformance suite for interpretation custody, creation custody, observation
//! provenance, and the concrete reply routes of the pool and supervisor templates.
//!
//! Every expectation is computed from the published contract by a model that shares no code and
//! no representation with the production lanes:
//!
//! - [`forecast`] walks a flat list of authored slots beside a flat list of verdicts. It knows no
//!   lane, cursor, or progress value.
//! - [`offering_forecast`] decides what one-at-a-time source admission must return from the
//!   authored lane kinds alone.
//! - [`WatchModel`] is three independent answers (is the watch live, was cancellation asked for,
//!   does the subject run) instead of the monitor's single phase.
//! - [`BindingModel`] is an ordered map and a counter.
//!
//! [`ScriptedHost`] is the only interpreter. It obeys one verdict per offered item, and it can
//! halt an interpretation before taking an item (`Decline`, `Stall`) or after (`Swallow`,
//! `Vanish`). Every item carries a serial, and reading the serial back also checks the rest of
//! the item, so a substituted or rebuilt value is as visible as a lost one.
//!
//! `derive(Sends)` accepts named structs only, so an enum of send lanes does not exist. The
//! closed alternatives of the send algebra are covered by `SumSends` and `SumBehaviorSends`.

mod installed_control;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::convert::Infallible;
use std::future::{Future, pending};
use std::pin::pin;
use std::sync::{Arc, Barrier};
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

use behavior_actors::diagnostic::{DiagnosticAccepted, DiagnosticAction, DiagnosticDisposition};
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::queue::{
    self, AssignedReturnReason, FifoCommand, FifoEvent, FifoOutcome, FifoPool, QueuedReturnReason,
};
use behavior_actors::pool::router::{
    self, BindingCapacity, BindingExpectation, BindingRejection, BindingReply, BindingRequestId,
    KeyedCommand, KeyedEvent, KeyedOutcome, KeyedPool,
};
use behavior_actors::pool::{
    Admission, AssignWorker, Assignment, BacklogCapacity, Completion, CustomerDelivery, JobId,
    PoolFailureReaction, PoolRecovery, SubmissionId,
};
use behavior_actors::proxy::StableProxy;
use behavior_actors::supervisor::directory::{
    self, CancelAuthority, CancellationReceipt, DynamicCommand, DynamicLifecycle, DynamicStatus,
    DynamicSupervisor, DynamicSupervisorEvent, EntryCapacity, QueryReply, ReplaceRejection,
    StartRejection, StopRejection, UnexpectedExit, WorkerChangeReceipt, WorkerChangeRejection,
};
use behavior_actors::supervisor::roster::{
    self, CapabilityResult, FailureReaction, FixedCommand, FixedDiagnostic, FixedSnapshot,
    FixedSupervisor, FixedSupervisorEvent, MemberStatus, Recovery, UnavailablePhase,
};
use behavior_actors::worker::{
    OrderedRoles, StartupLimit, WorkerInitializationOutcome, WorkerSubmission,
};
use behavior_actors::{
    Activate as _, Active, CancelObservation, ChildStopped, Crash, DeliveryOutcomes,
    EstablishedObservation, EstablishedTerminationMonitor, Exit, ObservationAuthority,
    ObservationId, ObservationOperation, ObservationRejection, ObservationRelationship,
    ObserveEstablished, ObserveEstablishedCreation, ReplyDelivery, ScheduleAfterRejection,
    ScheduleAtRejection, ShutdownEstablished, ShutdownId, ShutdownRejection, StopOnShutdown,
    TerminationMonitorError, TerminationObservation, TimerGeneration, TimerId, timer,
};
use behavior_core::{
    ActionItemResult, ActionSettlement, ActionSettlements, Actions, ActiveTurn, Address,
    AllocationRejection, Behavior, BehaviorActed, BehaviorBase, Births, ChildCreationOutcome,
    ChildHead, ChildNamespaceExhausted, ChildReport, ClassifySettlement, CommittedChild,
    CreateChild, CreationCorrelation, CreationId, CreationInterpretationCustody, CreationKind,
    CreationRejection, CreationSequence, CreationSettlement, Creations, CreationsSettled, Delivery,
    EndpointAddress, EstablishChild, EstablishedActor, EstablishedDelivery, EstablishedRecipient,
    EventIngress, EventLayer, ExactDeliveryReason, Here, Ingress, InitializationTurn,
    InterpretItem, InterpretSends, Interpretation, InterpretationProgress, InterpreterFault,
    InterpreterRequest, InterpreterRequests, ItemSettlement, LogicalDeliveryReason,
    MessageProtocol, Never, NoBirthProtocols, NoBirths, NoReturnToEmitter, NoSends, Offer,
    OfferOutcome, OfferRejection, Offers, OffersSettled, OwnedItem, ParentReportReason, Protocol,
    Recipient, ReplyRoute, ReportToParent, RoutedCreation, SendEffects, SendLayer, SendSettlements,
    SettledItem, SettlementStatus, SourceAction, SourceActions, SourceAdmission, SourceCustody,
    SourceProgress, SourceSettlementCustody, Step, Stopped, SumBehaviorSends, SumSends, User,
    UserEvent, delegate_transition, initialize,
};
use installed_control::InstalledControl;
use proptest::prelude::*;

// ---------------------------------------------------------------------------------------------
// Addresses, endpoints, and the small actors whose protocols the lanes carry
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Port(u64);

impl Address for Port {
    type Nonce = u64;
}

/// One exact endpoint. `docking` distinguishes two actors that reused one port.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Berth {
    port: u64,
    docking: u64,
}

impl EndpointAddress for Port {
    type Established<P>
        = Berth
    where
        P: Protocol<Addr = Self>;

    type Installed<B>
        = InstalledControl<B, Berth>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(installed: &Self::Installed<B>) -> Berth
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>,
    {
        *installed.endpoint()
    }

    fn address<P>(berth: &Berth) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        Self(berth.port)
    }
}

type Letters = MessageProtocol<Port, String>;

fn letter(serial: u64) -> String {
    format!("letter {serial}")
}

const fn berth(serial: u64) -> Berth {
    Berth {
        port: 500 + serial,
        docking: 900 + serial,
    }
}

fn exact<P: Protocol<Addr = Port>>(serial: u64) -> EstablishedRecipient<P> {
    EstablishedRecipient::issued(berth(serial))
}

fn named<P: Protocol<Addr = Port>>(serial: u64) -> Recipient<P> {
    Recipient::global(Port(700 + serial))
}

/// A child whose cargo is not `Clone`, so a settlement can only return the original.
#[derive(Debug, Eq, PartialEq)]
struct Skiff {
    cargo: String,
}

impl Skiff {
    fn carrying(serial: u64) -> Self {
        Self {
            cargo: format!("skiff {serial}"),
        }
    }
}

impl Behavior for Skiff {
    type Protocol = MessageProtocol<Port, u64>;
    type Event = User<Port, u64>;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::stop())
    }
}

/// The creation correlation that a fresh sequence issues after `serial` earlier ones.
fn creation(serial: u64) -> CreationId {
    let mut sequence = CreationSequence::new();
    for _ in 0..serial {
        sequence.issue().expect("a short sequence is available");
    }
    sequence.issue().expect("a short sequence is available")
}

fn creation_serial(id: CreationId) -> u64 {
    let serial = id.get() - creation(0).get();
    assert_eq!(creation(serial), id);
    serial
}

// ---------------------------------------------------------------------------------------------
// Audited items: what the host may answer, and what each answer must still contain
// ---------------------------------------------------------------------------------------------

/// What an accepted receipt proves about the item it settled.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Receipt {
    Unit,
    Names(u64),
    /// The receipt is itself terminal custody and outlives source settlement.
    Keeps(u64),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Row {
    Accepted(Receipt),
    Refused(u64),
    Blocked(u64),
    Broken(u64),
    Untouched(u64),
}

/// The one lawful non-acceptance an item type can represent.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Obstruction {
    Refused,
    Blocked,
    Unrepresentable,
}

type Reply<Item> = ItemSettlement<
    Item,
    <Item as OwnedItem>::Accepted,
    <Item as OwnedItem>::Rejection,
    <Item as OwnedItem>::Prerequisite,
>;

trait Audited: OwnedItem {
    const OBSTRUCTION: Obstruction;

    fn authored(serial: u64) -> Self;
    /// Read the serial back. Panics when any other part of the item changed.
    fn serial(&self) -> u64;
    fn discharge(self) -> <Self as OwnedItem>::Accepted;
    fn obstruct(self) -> Reply<Self>;
    fn receipt(accepted: &<Self as OwnedItem>::Accepted) -> Receipt;
    fn owed(serial: u64) -> Receipt;
}

fn settlement_row<Item: Audited>(settlement: &Reply<Item>) -> Row {
    match settlement {
        ItemSettlement::Accepted(accepted) => Row::Accepted(Item::receipt(accepted)),
        ItemSettlement::Rejected { item, .. } => Row::Refused(item.serial()),
        ItemSettlement::Blocked { item, .. } => Row::Blocked(item.serial()),
        ItemSettlement::Corrupt { item, fault } => {
            assert_eq!(*fault, InterpreterFault::CorruptTraversal);
            Row::Broken(item.serial())
        }
    }
}

fn row<Item: Audited>(settled: &ActionItemResult<Item>) -> Row {
    match settled {
        SettledItem::Attempted(settlement) => settlement_row::<Item>(settlement),
        SettledItem::Unattempted(item) => Row::Untouched(item.serial()),
    }
}

/// A test-owned item. `LANE` keeps the lanes of one product statically distinct.
struct Parcel<const LANE: u8> {
    serial: u64,
    label: String,
}

struct Signature(u64);
struct ParcelRefused;

impl<const LANE: u8> OwnedItem for Parcel<LANE> {
    type Accepted = Signature;
    type Rejection = ParcelRefused;
    type Prerequisite = Never;
}

impl<const LANE: u8> SourceAction for Parcel<LANE> {
    type Source = Self;
    type LogicalProtocols = NoBirthProtocols;
}

impl<const LANE: u8> InterpreterRequest for Parcel<LANE> {
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

impl<const LANE: u8> Audited for Parcel<LANE> {
    const OBSTRUCTION: Obstruction = Obstruction::Refused;

    fn authored(serial: u64) -> Self {
        Self {
            serial,
            label: format!("lane {LANE} parcel {serial}"),
        }
    }

    fn serial(&self) -> u64 {
        assert_eq!(self.label, format!("lane {LANE} parcel {}", self.serial));
        self.serial
    }

    fn discharge(self) -> Signature {
        Signature(self.serial)
    }

    fn obstruct(self) -> Reply<Self> {
        ItemSettlement::Rejected {
            item: self,
            reason: ParcelRefused,
        }
    }

    fn receipt(accepted: &Signature) -> Receipt {
        Receipt::Names(accepted.0)
    }

    fn owed(serial: u64) -> Receipt {
        Receipt::Names(serial)
    }
}

impl Audited for Delivery<Letters> {
    const OBSTRUCTION: Obstruction = Obstruction::Refused;

    fn authored(serial: u64) -> Self {
        Self::new(named(serial), letter(serial))
    }

    fn serial(&self) -> u64 {
        let serial = self.to.address().0 - 700;
        assert_eq!(self.message, letter(serial));
        serial
    }

    fn discharge(self) {}

    fn obstruct(self) -> Reply<Self> {
        ItemSettlement::Rejected {
            item: self,
            reason: LogicalDeliveryReason::UnknownAddress,
        }
    }

    fn receipt((): &()) -> Receipt {
        Receipt::Unit
    }

    fn owed(_: u64) -> Receipt {
        Receipt::Unit
    }
}

impl Audited for EstablishedDelivery<Letters> {
    const OBSTRUCTION: Obstruction = Obstruction::Refused;

    fn authored(serial: u64) -> Self {
        Self::new(exact(serial), letter(serial))
    }

    fn serial(&self) -> u64 {
        let serial = self.to.address().0 - 500;
        assert_eq!(self.to, exact(serial));
        assert_eq!(self.message, letter(serial));
        serial
    }

    fn discharge(self) {}

    fn obstruct(self) -> Reply<Self> {
        ItemSettlement::Rejected {
            item: self,
            reason: ExactDeliveryReason::ClosedRecipient,
        }
    }

    fn receipt((): &()) -> Receipt {
        Receipt::Unit
    }

    fn owed(_: u64) -> Receipt {
        Receipt::Unit
    }
}

/// A report that is neither `Copy` nor `Clone` and can be read through a shared borrow.
struct Report(String);

impl Audited for ReportToParent<Report> {
    const OBSTRUCTION: Obstruction = Obstruction::Refused;

    fn authored(serial: u64) -> Self {
        Self::new(Report(serial.to_string()))
    }

    fn serial(&self) -> u64 {
        self.report.0.parse().expect("the report is a serial")
    }

    fn discharge(self) {}

    fn obstruct(self) -> Reply<Self> {
        ItemSettlement::Rejected {
            item: self,
            reason: ParentReportReason::ClosedParentControlLane,
        }
    }

    fn receipt((): &()) -> Receipt {
        Receipt::Unit
    }

    fn owed(_: u64) -> Receipt {
        Receipt::Unit
    }
}

const OFFERS_PER_ITEM: u64 = 3;

fn offered(serial: u64, position: u64) -> Offer<Letters> {
    let to = serial * OFFERS_PER_ITEM + position;
    Offer {
        to: match position % 2 {
            0 => ReplyRoute::logical(Recipient::global(Port(to))),
            _ => ReplyRoute::established(EstablishedRecipient::issued(Berth {
                port: to,
                docking: serial,
            })),
        },
        message: letter(to),
    }
}

impl Audited for Offers<Letters, u64> {
    const OBSTRUCTION: Obstruction = Obstruction::Unrepresentable;

    fn authored(serial: u64) -> Self {
        Self {
            tag: serial,
            offers: (0..OFFERS_PER_ITEM)
                .map(|position| offered(serial, position))
                .collect(),
        }
    }

    fn serial(&self) -> u64 {
        assert_eq!(self.offers.len() as u64, OFFERS_PER_ITEM);
        for (offer, position) in self.offers.iter().zip(0..) {
            let authored = offered(self.tag, position);
            assert_eq!(offer.message, authored.message);
            match (&offer.to, &authored.to) {
                (ReplyRoute::Logical(offer), ReplyRoute::Logical(authored)) => {
                    assert_eq!(offer, authored);
                }
                (ReplyRoute::Established(offer), ReplyRoute::Established(authored)) => {
                    assert_eq!(offer, authored);
                }
                _ => panic!("an offer changed the kind of its route"),
            }
        }
        self.tag
    }

    fn discharge(self) -> OffersSettled<Letters, u64> {
        OffersSettled {
            tag: self.tag,
            outcomes: self
                .offers
                .iter()
                .map(|offer| OfferOutcome {
                    to: offer.to.address(),
                    result: Ok(()),
                })
                .collect(),
        }
    }

    fn obstruct(self) -> Reply<Self> {
        ItemSettlement::Accepted(self.discharge())
    }

    fn receipt(accepted: &OffersSettled<Letters, u64>) -> Receipt {
        let admitted: Vec<_> = accepted.admitted().collect();
        let first = accepted.tag * OFFERS_PER_ITEM;
        let authored: Vec<_> = (first..first + OFFERS_PER_ITEM).map(Port).collect();
        assert_eq!(admitted, authored);
        Receipt::Names(accepted.tag)
    }

    fn owed(serial: u64) -> Receipt {
        Receipt::Names(serial)
    }
}

impl Audited for timer::ScheduleAfter<Here> {
    const OBSTRUCTION: Obstruction = Obstruction::Refused;

    fn authored(serial: u64) -> Self {
        timer::ScheduleAfter::<Here>::new(TimerGeneration(serial), Duration::from_secs(serial + 1))
    }

    fn serial(&self) -> u64 {
        assert_eq!(self.after, Duration::from_secs(self.generation.0 + 1));
        self.generation.0
    }

    fn discharge(self) -> timer::TimerScheduled<Here> {
        timer::TimerScheduled {
            id: self.id,
            generation: self.generation,
        }
    }

    fn obstruct(self) -> Reply<Self> {
        ItemSettlement::Rejected {
            item: self,
            reason: ScheduleAfterRejection::DeadlineOverflow,
        }
    }

    fn receipt(accepted: &timer::TimerScheduled<Here>) -> Receipt {
        Receipt::Names(accepted.generation.0)
    }

    fn owed(serial: u64) -> Receipt {
        Receipt::Names(serial)
    }
}

fn deadline(serial: u64) -> TimerId {
    TimerId(serial + 40)
}

impl Audited for timer::ScheduleAt<TimerId> {
    const OBSTRUCTION: Obstruction = Obstruction::Refused;

    fn authored(serial: u64) -> Self {
        timer::ScheduleAt::<TimerId>::new(deadline(serial), TimerGeneration(serial), Instant::now())
    }

    fn serial(&self) -> u64 {
        assert_eq!(self.id, deadline(self.generation.0));
        self.generation.0
    }

    fn discharge(self) -> timer::TimerScheduled<TimerId> {
        timer::TimerScheduled {
            id: self.id,
            generation: self.generation,
        }
    }

    fn obstruct(self) -> Reply<Self> {
        ItemSettlement::Rejected {
            item: self,
            reason: ScheduleAtRejection::QueueSequenceExhausted,
        }
    }

    fn receipt(accepted: &timer::TimerScheduled<TimerId>) -> Receipt {
        assert_eq!(accepted.id, deadline(accepted.generation.0));
        Receipt::Names(accepted.generation.0)
    }

    fn owed(serial: u64) -> Receipt {
        Receipt::Names(serial)
    }
}

impl Audited for ObserveEstablishedCreation<Skiff, ChildHead> {
    const OBSTRUCTION: Obstruction = Obstruction::Blocked;

    fn authored(serial: u64) -> Self {
        Self::new(creation(serial))
    }

    fn serial(&self) -> u64 {
        creation_serial(self.creation)
    }

    fn discharge(self) {}

    fn obstruct(self) -> Reply<Self> {
        ItemSettlement::Blocked {
            prerequisite: CreationCorrelation::new(self.creation),
            item: self,
        }
    }

    fn receipt((): &()) -> Receipt {
        Receipt::Unit
    }

    fn owed(_: u64) -> Receipt {
        Receipt::Unit
    }
}

impl Audited for ObserveEstablished<Letters> {
    const OBSTRUCTION: Obstruction = Obstruction::Unrepresentable;

    fn authored(serial: u64) -> Self {
        Self::new(ObservationId(serial), exact(serial))
    }

    fn serial(&self) -> u64 {
        self.id().0
    }

    fn discharge(self) {
        let (id, recipient) = self.into_inputs();
        assert_eq!(recipient, exact(id.0));
    }

    fn obstruct(self) -> Reply<Self> {
        ItemSettlement::Accepted(self.discharge())
    }

    fn receipt((): &()) -> Receipt {
        Receipt::Unit
    }

    fn owed(_: u64) -> Receipt {
        Receipt::Unit
    }
}

impl Audited for CancelObservation<Letters> {
    const OBSTRUCTION: Obstruction = Obstruction::Unrepresentable;

    fn authored(serial: u64) -> Self {
        Self::new(ObservationAuthority::issued(ObserveEstablished::authored(
            serial,
        )))
    }

    fn serial(&self) -> u64 {
        assert_eq!(self.relationship().id(), self.id());
        self.id().0
    }

    fn discharge(self) {}

    fn obstruct(self) -> Reply<Self> {
        ItemSettlement::Accepted(self.discharge())
    }

    fn receipt((): &()) -> Receipt {
        Receipt::Unit
    }

    fn owed(_: u64) -> Receipt {
        Receipt::Unit
    }
}

type StopSkiff = ShutdownEstablished<StopOnShutdown<Skiff>, Here>;

impl Audited for StopSkiff {
    const OBSTRUCTION: Obstruction = Obstruction::Refused;

    fn authored(serial: u64) -> Self {
        Self::new(
            ShutdownId(serial),
            EstablishedActor::issued(InstalledControl::new(berth(serial))),
            Ingress::new(),
        )
    }

    fn serial(&self) -> u64 {
        assert_eq!(self.actor().recipient(), exact(self.id.0));
        self.id.0
    }

    fn discharge(self) -> ShutdownId {
        self.id
    }

    fn obstruct(self) -> Reply<Self> {
        ItemSettlement::Rejected {
            item: self,
            reason: ShutdownRejection::AlreadyStopping,
        }
    }

    fn receipt(accepted: &ShutdownId) -> Receipt {
        Receipt::Names(accepted.0)
    }

    fn owed(serial: u64) -> Receipt {
        Receipt::Names(serial)
    }
}

impl Audited for CustomerDelivery<Letters> {
    const OBSTRUCTION: Obstruction = Obstruction::Refused;

    fn authored(serial: u64) -> Self {
        match serial % 4 {
            0 => Self::Logical {
                delivery: Delivery::authored(serial),
            },
            1 => Self::Established {
                delivery: EstablishedDelivery::authored(serial),
            },
            2 => Self::RejectedLogical {
                delivery: Delivery::authored(serial),
                customer: named(serial).into(),
            },
            _ => Self::RejectedEstablished {
                delivery: EstablishedDelivery::authored(serial),
                customer: exact(serial).into(),
            },
        }
    }

    fn serial(&self) -> u64 {
        let (serial, kind) = match self {
            Self::Logical { delivery } => (delivery.serial(), 0),
            Self::Established { delivery } => (delivery.serial(), 1),
            Self::RejectedLogical { delivery, customer } => {
                let ReplyRoute::Logical(customer) = customer else {
                    panic!("a logical customer keeps a logical route");
                };
                assert_eq!(*customer, delivery.to);
                (delivery.serial(), 2)
            }
            Self::RejectedEstablished { delivery, customer } => {
                let ReplyRoute::Established(customer) = customer else {
                    panic!("an exact customer keeps an exact route");
                };
                assert_eq!(*customer, delivery.to);
                (delivery.serial(), 3)
            }
        };
        assert_eq!(serial % 4, kind);
        serial
    }

    fn discharge(self) {}

    fn obstruct(self) -> Reply<Self> {
        let reason = match &self {
            Self::Logical { .. } | Self::RejectedLogical { .. } => {
                ReplyDelivery::Logical(LogicalDeliveryReason::ClosedRecipient)
            }
            Self::Established { .. } | Self::RejectedEstablished { .. } => {
                ReplyDelivery::Established(ExactDeliveryReason::ClosedRecipient)
            }
        };
        ItemSettlement::Rejected { item: self, reason }
    }

    fn receipt((): &()) -> Receipt {
        Receipt::Unit
    }

    fn owed(_: u64) -> Receipt {
        Receipt::Unit
    }
}

type Complaint = DiagnosticAction<Recipient<Letters>, String>;

/// Even serials are delivered. Odd serials have no route and stay in terminal custody.
impl Audited for Complaint {
    const OBSTRUCTION: Obstruction = Obstruction::Refused;

    fn authored(serial: u64) -> Self {
        match serial % 2 {
            0 => Self::deliver(named(serial), letter(serial)),
            _ => Self::terminal(letter(serial)),
        }
    }

    fn serial(&self) -> u64 {
        match self {
            Self::Deliver { route, diagnostic } => {
                let serial = route.address().0 - 700;
                assert_eq!(serial % 2, 0);
                assert_eq!(*diagnostic, letter(serial));
                serial
            }
            Self::Terminal { diagnostic } => letter_serial(diagnostic),
        }
    }

    fn discharge(self) -> DiagnosticAccepted<String> {
        match self {
            Self::Deliver { .. } => DiagnosticAccepted::delivered(),
            Self::Terminal { diagnostic } => DiagnosticAccepted::terminal(diagnostic),
        }
    }

    fn obstruct(self) -> Reply<Self> {
        ItemSettlement::Rejected {
            item: self,
            reason: LogicalDeliveryReason::UnknownAddress,
        }
    }

    fn receipt(accepted: &DiagnosticAccepted<String>) -> Receipt {
        match accepted {
            DiagnosticAccepted::Delivered => Receipt::Unit,
            DiagnosticAccepted::Terminal(diagnostic) => Receipt::Keeps(letter_serial(diagnostic)),
        }
    }

    fn owed(serial: u64) -> Receipt {
        match serial % 2 {
            0 => Receipt::Unit,
            _ => Receipt::Keeps(serial),
        }
    }
}

fn letter_serial(text: &str) -> u64 {
    let serial = text
        .strip_prefix("letter ")
        .and_then(|serial| serial.parse().ok())
        .expect("the text is an authored letter");
    assert_eq!(text, letter(serial));
    serial
}

const fn route(serial: u64) -> u64 {
    serial * 10 + 3
}

/// One creation batch is one item. Its serial is the serial of its first child.
impl Audited for Creations<CreateChild<Port, Skiff>> {
    const OBSTRUCTION: Obstruction = Obstruction::Refused;

    fn authored(serial: u64) -> Self {
        fleet(serial, 2)
    }

    fn serial(&self) -> u64 {
        let serials: Vec<_> = self.iter().map(child_serial).collect();
        let first = serials.first().copied().unwrap_or(0);
        let authored: Vec<_> = (first..first + serials.len() as u64).collect();
        assert_eq!(serials, authored);
        first
    }

    fn discharge(self) -> Creations<RoutedCreation<Port, Skiff>> {
        self.into_iter()
            .map(|child| {
                let route = route(child_serial(&child));
                RoutedCreation::new(child, route)
            })
            .collect()
    }

    fn obstruct(self) -> Reply<Self> {
        ItemSettlement::Rejected {
            item: self,
            reason: ChildNamespaceExhausted,
        }
    }

    fn receipt(accepted: &Creations<RoutedCreation<Port, Skiff>>) -> Receipt {
        Receipt::Names(accepted.iter().next().map_or(0, routed_serial))
    }

    fn owed(serial: u64) -> Receipt {
        Receipt::Names(serial)
    }
}

fn fleet(first: u64, size: u64) -> Creations<CreateChild<Port, Skiff>> {
    (first..first + size)
        .map(|serial| CreateChild::birth(creation(serial), Skiff::carrying(serial)))
        .collect()
}

fn child_serial(child: &CreateChild<Port, Skiff>) -> u64 {
    let serial = creation_serial(child.id());
    assert_eq!(child.child().cargo, Skiff::carrying(serial).cargo);
    assert_eq!(
        child.kind(),
        CreateChild::<Port, _>::birth(child.id(), ()).kind()
    );
    serial
}

// ---------------------------------------------------------------------------------------------
// The scripted interpreter
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Verdict {
    Accept,
    Obstruct,
    Corrupt,
    /// Return without taking the item.
    Decline,
    /// Wait forever without taking the item. The caller drops the interpretation.
    Stall,
    /// Take the item and return without a reply.
    Swallow,
    /// Take the item and wait forever. The caller drops the interpretation.
    Vanish,
}

/// Obeys one verdict per offer and accepts everything after its script ends.
struct ScriptedHost {
    script: VecDeque<Verdict>,
    offered: Vec<u64>,
    taken: Vec<u64>,
}

impl ScriptedHost {
    fn obeying(script: impl IntoIterator<Item = Verdict>) -> Self {
        Self {
            script: script.into_iter().collect(),
            offered: Vec::new(),
            taken: Vec::new(),
        }
    }

    fn verdict(&mut self) -> Verdict {
        self.script.pop_front().unwrap_or(Verdict::Accept)
    }
}

impl<Item, RootEvent, Path> InterpretItem<Item, RootEvent, Path> for ScriptedHost
where
    Item: Audited,
{
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<Item>,
        received: &'a mut Option<Reply<Item>>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        Item: 'a,
    {
        async move {
            assert!(received.is_none(), "an answered item was offered again");
            let serial = input
                .as_ref()
                .expect("an item without input was offered")
                .serial();
            self.offered.push(serial);
            let verdict = self.verdict();
            match verdict {
                Verdict::Decline => return,
                Verdict::Stall => pending::<()>().await,
                _ => {}
            }
            let Some(item) = input.take() else { return };
            self.taken.push(serial);
            match verdict {
                Verdict::Obstruct => *received = Some(item.obstruct()),
                Verdict::Corrupt => {
                    *received = Some(ItemSettlement::Corrupt {
                        item,
                        fault: InterpreterFault::CorruptTraversal,
                    });
                }
                Verdict::Swallow => drop(item),
                Verdict::Vanish => pending::<()>().await,
                Verdict::Accept | Verdict::Decline | Verdict::Stall => {
                    *received = Some(ItemSettlement::Accepted(item.discharge()));
                }
            }
        }
    }
}

type Birth<C> = ItemSettlement<
    RoutedCreation<Port, C>,
    ChildCreationOutcome<C, ChildHead>,
    CreationRejection,
    Never,
>;
type SkiffBirth = Birth<Skiff>;

/// Serials of children are offset so that one trace shows births and sends apart.
const BIRTHS: u64 = 1_000;

impl EstablishChild<ChildHead, Skiff> for ScriptedHost {
    async fn establish_child(&mut self, creation: RoutedCreation<Port, Skiff>) -> SkiffBirth {
        let serial = BIRTHS + routed_serial(&creation);
        self.offered.push(serial);
        self.taken.push(serial);
        match self.verdict() {
            Verdict::Obstruct => ItemSettlement::Rejected {
                item: creation,
                reason: CreationRejection::Allocation(AllocationRejection::Exhausted),
            },
            Verdict::Corrupt => ItemSettlement::Corrupt {
                item: creation,
                fault: InterpreterFault::CorruptTraversal,
            },
            Verdict::Stall | Verdict::Vanish => pending().await,
            Verdict::Accept | Verdict::Decline | Verdict::Swallow => {
                let (child, _) = creation.into_parts();
                ItemSettlement::Accepted(committed(child.id(), child.kind()))
            }
        }
    }
}

fn committed<C>(id: CreationId, kind: CreationKind) -> ChildCreationOutcome<C, ChildHead>
where
    C: Behavior<Protocol: Protocol<Addr = Port>>,
{
    ChildCreationOutcome::Established(CommittedChild::new(
        id,
        kind,
        EstablishedActor::issued(InstalledControl::new(berth(creation_serial(id)))),
    ))
}

fn routed_serial(creation: &RoutedCreation<Port, Skiff>) -> u64 {
    let serial = creation_serial(creation.id());
    assert_eq!(creation.route(), route(serial));
    assert_eq!(
        creation.kind(),
        CreateChild::<Port, _>::birth(creation.id(), ()).kind()
    );
    serial
}

fn birth_row(settled: &SettledItem<RoutedCreation<Port, Skiff>, SkiffBirth>) -> Row {
    match settled {
        SettledItem::Attempted(ItemSettlement::Accepted(outcome)) => {
            let ChildCreationOutcome::Established(child) = outcome else {
                panic!("the scripted host commits every accepted child");
            };
            let serial = creation_serial(child.id());
            assert_eq!(child.actor().recipient(), exact(serial));
            Row::Accepted(Receipt::Names(serial))
        }
        SettledItem::Attempted(ItemSettlement::Rejected { item, reason }) => {
            assert_eq!(
                *reason,
                CreationRejection::Allocation(AllocationRejection::Exhausted)
            );
            Row::Refused(routed_serial(item))
        }
        SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
            match *prerequisite {}
        }
        SettledItem::Attempted(ItemSettlement::Corrupt { item, fault }) => {
            assert_eq!(*fault, InterpreterFault::CorruptTraversal);
            Row::Broken(routed_serial(item))
        }
        SettledItem::Unattempted(item) => Row::Untouched(routed_serial(item)),
    }
}

/// Poll once and drop the interpretation, finished or not.
fn poll_once<T>(attempt: impl Future<Output = T>) -> Poll<T> {
    let attempt = pin!(attempt);
    attempt.poll(&mut Context::from_waker(Waker::noop()))
}

// ---------------------------------------------------------------------------------------------
// The reference model
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
struct Slot {
    serial: u64,
    obstruction: Obstruction,
    receipt: Receipt,
    lane: LaneKind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LaneKind {
    /// Every settlement returns to the emitting actor, one at a time.
    Source,
    /// No settlement returns. What is not discharged stays in terminal custody.
    Terminal,
}

/// Authored lanes in interpretation order, and the supply of serials and lane sizes.
struct Cargo {
    sizes: VecDeque<u64>,
    next: u64,
    decks: Vec<Vec<Slot>>,
}

impl Cargo {
    fn sized(sizes: &[u64]) -> Self {
        Self {
            sizes: sizes.iter().copied().collect(),
            next: 0,
            decks: Vec::new(),
        }
    }

    fn deck<Item: Audited>(&mut self, lane: LaneKind) -> Vec<Item> {
        let size = self.sizes.pop_front().expect("every lane has a size");
        let serials = self.next..self.next + size;
        self.next = serials.end;
        self.decks.push(
            serials
                .clone()
                .map(|serial| Slot {
                    serial,
                    obstruction: Item::OBSTRUCTION,
                    receipt: Item::owed(serial),
                    lane,
                })
                .collect(),
        );
        serials.map(Item::authored).collect()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Ending {
    Complete,
    Corrupt,
    Halted,
}

#[derive(Debug, Eq, PartialEq)]
struct Voyage {
    ending: Ending,
    taken: Vec<u64>,
    decks: Vec<Vec<Row>>,
}

/// The contract of one interpretation, stated over a flat list.
///
/// Items are attempted in authored order. A lawful obstruction continues. Corruption stops the
/// traversal and leaves every later item untouched. Any other halt leaves the product open.
fn forecast(decks: &[Vec<Slot>], script: &[Verdict]) -> Voyage {
    let mut verdicts = script
        .iter()
        .copied()
        .chain(std::iter::repeat(Verdict::Accept));
    let mut voyage = Voyage {
        ending: Ending::Complete,
        taken: Vec::new(),
        decks: Vec::new(),
    };
    for deck in decks {
        let mut rows = Vec::new();
        for slot in deck {
            if voyage.ending != Ending::Complete {
                rows.push(Row::Untouched(slot.serial));
                continue;
            }
            let verdict = verdicts.next().expect("the verdicts never end");
            let accepted = Row::Accepted(slot.receipt);
            let attempted = match (verdict, slot.obstruction) {
                (Verdict::Accept, _) | (Verdict::Obstruct, Obstruction::Unrepresentable) => {
                    accepted
                }
                (Verdict::Obstruct, Obstruction::Refused) => Row::Refused(slot.serial),
                (Verdict::Obstruct, Obstruction::Blocked) => Row::Blocked(slot.serial),
                (Verdict::Corrupt, _) => {
                    voyage.ending = Ending::Corrupt;
                    Row::Broken(slot.serial)
                }
                (Verdict::Swallow | Verdict::Vanish, _) => {
                    voyage.ending = Ending::Halted;
                    voyage.taken.push(slot.serial);
                    continue;
                }
                (Verdict::Decline | Verdict::Stall, _) => {
                    voyage.ending = Ending::Halted;
                    rows.push(Row::Untouched(slot.serial));
                    continue;
                }
            };
            voyage.taken.push(slot.serial);
            rows.push(attempted);
        }
        voyage.decks.push(rows);
    }
    voyage
}

/// An untouched item is evidence of a corrupt traversal, even when no broken item is in view.
fn status_of(rows: impl IntoIterator<Item = Row>) -> SettlementStatus {
    let mut severity = SettlementStatus::Accepted;
    for row in rows {
        severity = match (severity, row) {
            (SettlementStatus::Corrupt, _) | (_, Row::Broken(_) | Row::Untouched(_)) => {
                SettlementStatus::Corrupt
            }
            (SettlementStatus::Rejected, _) | (_, Row::Refused(_) | Row::Blocked(_)) => {
                SettlementStatus::Rejected
            }
            (SettlementStatus::Accepted, Row::Accepted(_)) => SettlementStatus::Accepted,
        };
    }
    severity
}

/// Every serial once, in authored order.
fn all_serials(decks: &[Vec<Slot>]) -> Vec<u64> {
    decks.iter().flatten().map(|slot| slot.serial).collect()
}

/// Prefixes mix acceptances with lawful obstructions so that neither can hide the other.
fn prefix(length: usize) -> Vec<Verdict> {
    [Verdict::Accept, Verdict::Obstruct, Verdict::Obstruct]
        .into_iter()
        .cycle()
        .take(length)
        .collect()
}

fn halting(length: usize, halt: Verdict) -> Vec<Verdict> {
    let mut script = prefix(length);
    script.push(halt);
    script
}

// ---------------------------------------------------------------------------------------------
// Lanes under test
// ---------------------------------------------------------------------------------------------

/// A send product that can be authored from cargo and read back from its settlement.
trait Lane: SendSettlements {
    fn load(cargo: &mut Cargo) -> Self;
    /// Append one deck of rows per lane and rebuild the product from its untouched items.
    fn unload(settled: Self::Settlements, decks: &mut Vec<Vec<Row>>) -> Self;
}

type Tray<Item> =
    Option<InterpretationProgress<Item, (Option<Item>, Option<Reply<Item>>), Reply<Item>>>;

/// A lane of one item type, whose halted custody is also read directly.
trait SingleLane: Lane + SendSettlements<InterpretationCustody = Vec<Tray<Self::Item>>> {
    type Item: Audited;

    fn of(items: Vec<Self::Item>) -> Self;
}

fn unload_rows<Item: Audited>(
    settled: Vec<ActionItemResult<Item>>,
    decks: &mut Vec<Vec<Row>>,
) -> Vec<Item> {
    decks.push(settled.iter().map(row::<Item>).collect());
    settled
        .into_iter()
        .filter_map(|settled| match settled {
            SettledItem::Attempted(_) => None,
            SettledItem::Unattempted(item) => Some(item),
        })
        .collect()
}

impl<Item: Audited> Lane for InterpreterRequests<Item> {
    fn load(cargo: &mut Cargo) -> Self {
        Self::new(cargo.deck(LaneKind::Terminal))
    }

    fn unload(settled: Self::Settlements, decks: &mut Vec<Vec<Row>>) -> Self {
        Self::new(unload_rows(settled, decks))
    }
}

impl<Item: Audited> SingleLane for InterpreterRequests<Item> {
    type Item = Item;

    fn of(items: Vec<Item>) -> Self {
        Self::new(items)
    }
}

impl<Item: Audited + SourceAction> Lane for SourceActions<Item> {
    fn load(cargo: &mut Cargo) -> Self {
        source_lane(cargo.deck(LaneKind::Source))
    }

    fn unload(settled: Self::Settlements, decks: &mut Vec<Vec<Row>>) -> Self {
        source_lane(unload_rows(settled.into_inputs(), decks))
    }
}

impl<const LANE: u8> SingleLane for SourceActions<Parcel<LANE>> {
    type Item = Parcel<LANE>;

    fn of(items: Vec<Self::Item>) -> Self {
        source_lane(items)
    }
}

fn source_lane<Item>(items: Vec<Item>) -> SourceActions<Item> {
    let mut lane = SourceActions::empty();
    for item in items {
        lane.send(item);
    }
    lane
}

impl<Item: Audited> Lane for Vec<Item> {
    fn load(cargo: &mut Cargo) -> Self {
        cargo.deck(LaneKind::Terminal)
    }

    fn unload(settled: Self::Settlements, decks: &mut Vec<Vec<Row>>) -> Self {
        unload_rows(settled, decks)
    }
}

impl<Item: Audited> SingleLane for Vec<Item> {
    type Item = Item;

    fn of(items: Self) -> Self {
        items
    }
}

/// Inner effects are interpreted before the wrapper's own.
impl<Owned: Lane, Inner: Lane> Lane for SendLayer<Owned, Inner> {
    fn load(cargo: &mut Cargo) -> Self {
        let inner = Inner::load(cargo);
        Self::new(Owned::load(cargo), inner)
    }

    fn unload(settled: Self::Settlements, decks: &mut Vec<Vec<Row>>) -> Self {
        let inner = Inner::unload(settled.inner, decks);
        Self::new(Owned::unload(settled.owned, decks), inner)
    }
}

impl<Left: Lane, Right: Lane> Lane for SumSends<Left, Right> {
    fn load(cargo: &mut Cargo) -> Self {
        let left = Left::load(cargo);
        Self::new(left, Right::load(cargo))
    }

    fn unload(settled: Self::Settlements, decks: &mut Vec<Vec<Row>>) -> Self {
        let left = Left::unload(settled.left, decks);
        Self::new(left, Right::unload(settled.right, decks))
    }
}

impl<Branches: Lane, Misrouted: Lane> Lane for SumBehaviorSends<Branches, Misrouted> {
    fn load(cargo: &mut Cargo) -> Self {
        Self {
            branches: Branches::load(cargo),
            misrouted: Misrouted::load(cargo),
        }
    }

    fn unload(settled: Self::Settlements, decks: &mut Vec<Vec<Row>>) -> Self {
        Self {
            branches: Branches::unload(settled.branches, decks),
            misrouted: Misrouted::unload(settled.misrouted, decks),
        }
    }
}

impl<Deliveries: Lane, Outcomes: Lane> Lane for DeliveryOutcomes<Deliveries, Outcomes> {
    fn load(cargo: &mut Cargo) -> Self {
        Self {
            deliveries: Deliveries::load(cargo),
            outcomes: Outcomes::load(cargo),
        }
    }

    fn unload(settled: Self::Settlements, decks: &mut Vec<Vec<Row>>) -> Self {
        Self {
            deliveries: Deliveries::unload(settled.deliveries, decks),
            outcomes: Outcomes::unload(settled.outcomes, decks),
        }
    }
}

/// An actor whose four send lanes are one generated product.
struct Harbor;

#[behavior_core::behavior(
    addr = Port,
    message = Cargo,
    sends = {
        parcels: SourceActions<Parcel<1>>,
        letters: Vec<Delivery<Letters>>,
        requests: InterpreterRequests<Parcel<2>>,
        offers: SourceActions<Offers<Letters, u64>>,
    },
)]
impl Harbor {
    fn receive(&mut self, _: Port, mut cargo: Cargo) -> BehaviorActed<Self> {
        Ok(Actions::send(HarborSends::load(&mut cargo)))
    }
}

impl Lane for HarborSends {
    fn load(cargo: &mut Cargo) -> Self {
        Self {
            parcels: Lane::load(cargo),
            letters: Lane::load(cargo),
            requests: Lane::load(cargo),
            offers: Lane::load(cargo),
        }
    }

    fn unload(settled: Self::Settlements, decks: &mut Vec<Vec<Row>>) -> Self {
        Self {
            parcels: Lane::unload(settled.parcels, decks),
            letters: Lane::unload(settled.letters, decks),
            requests: Lane::unload(settled.requests, decks),
            offers: Lane::unload(settled.offers, decks),
        }
    }
}

type Progress<Product> = Option<
    InterpretationProgress<
        Product,
        <Product as SendSettlements>::InterpretationCustody,
        <Product as SendSettlements>::Settlements,
    >,
>;

fn interpret<Product>(progress: &mut Progress<Product>, host: &mut ScriptedHost) -> Poll<()>
where
    Product: InterpretSends<ScriptedHost, Inbox, Here>,
{
    poll_once(Product::interpret(progress, host))
}

/// Read a completed interpretation and keep its untouched items as a new product.
fn land<Product: Lane>(progress: Progress<Product>, taken: Vec<u64>) -> (Voyage, Product) {
    let Some(InterpretationProgress::Completed(interpretation)) = progress else {
        panic!("the interpretation is not complete");
    };
    let status = interpretation.settlement_status();
    let (ending, settled) = match interpretation {
        Interpretation::Complete(settled) => (Ending::Complete, settled),
        Interpretation::Corrupt(settled) => (Ending::Corrupt, settled),
    };
    let mut decks = Vec::new();
    let untouched = Product::unload(settled, &mut decks);
    assert_eq!(status, status_of(decks.iter().flatten().copied()));
    (
        Voyage {
            ending,
            taken,
            decks,
        },
        untouched,
    )
}

/// Interpret a product under one script that lets it finish.
fn sail<Product>(product: Product, script: &[Verdict]) -> (Voyage, Product)
where
    Product: Lane + InterpretSends<ScriptedHost, Inbox, Here>,
{
    let mut host = ScriptedHost::obeying(script.iter().copied());
    let mut progress = Some(InterpretationProgress::Original(product));
    let polled = interpret(&mut progress, &mut host);
    assert_eq!(polled, Poll::Ready(()));
    assert_eq!(host.offered, host.taken);
    land(progress, host.taken)
}

/// Drive one product through every halt before every item.
fn conserve<Product>(sizes: &[u64])
where
    Product: Lane + InterpretSends<ScriptedHost, Inbox, Here>,
{
    let load = || {
        let mut cargo = Cargo::sized(sizes);
        let product = Product::load(&mut cargo);
        assert!(
            cargo.sizes.is_empty(),
            "every authored size belongs to a lane"
        );
        (product, cargo.decks)
    };
    let items = sizes.iter().sum::<u64>() as usize;

    for length in 0..=items {
        corrupt_and_resubmit(load(), length);
        for halt in [Verdict::Decline, Verdict::Stall] {
            for second in length..=items {
                interrupt_twice_and_resume(load(), halt, length, second);
            }
        }
    }
    for length in 0..items {
        for loss in [Verdict::Swallow, Verdict::Vanish] {
            lose_reply(load(), loss, length);
        }
    }

    let (product, decks) = load();
    let mut progress = Some(InterpretationProgress::Original(product));
    Product::unattempted(&mut progress);
    let (voyage, untouched) = land(progress, Vec::new());
    let cold: Vec<Vec<_>> = decks
        .iter()
        .map(|deck| {
            deck.iter()
                .map(|slot| Row::Untouched(slot.serial))
                .collect()
        })
        .collect();
    assert_eq!(voyage.ending, Ending::Complete);
    assert_eq!(voyage.decks, cold);
    let (voyage, _) = sail(untouched, &prefix(items));
    assert_eq!(voyage, forecast(&decks, &prefix(items)));
}

/// A corrupt item ends the traversal. Its untouched suffix is the same items, and submitting
/// them again settles each of them exactly once, in order.
fn corrupt_and_resubmit<Product>((product, decks): (Product, Vec<Vec<Slot>>), length: usize)
where
    Product: Lane + InterpretSends<ScriptedHost, Inbox, Here>,
{
    let script = halting(length, Verdict::Corrupt);
    let (first, untouched) = sail(product, &script);
    let expected = forecast(&decks, &script);
    assert_eq!(first, expected);

    let remaining: Vec<Vec<_>> = decks
        .iter()
        .zip(&expected.decks)
        .map(|(deck, rows)| {
            deck.iter()
                .zip(rows)
                .filter(|(_, row)| matches!(row, Row::Untouched(_)))
                .map(|(slot, _)| *slot)
                .collect()
        })
        .collect();
    let (second, leftover) = sail(untouched, &[]);
    assert_eq!(second, forecast(&remaining, &[]));
    assert_eq!([first.taken, second.taken].concat(), all_serials(&decks));
    let (third, _) = sail(leftover, &[]);
    assert_eq!(third.taken, []);
}

/// Halting before an item was taken loses nothing: the same progress resumes at that item, and no
/// settled item is offered again.
fn interrupt_twice_and_resume<Product>(
    (product, decks): (Product, Vec<Vec<Slot>>),
    halt: Verdict,
    first: usize,
    second: usize,
) where
    Product: Lane + InterpretSends<ScriptedHost, Inbox, Here>,
{
    let serials = all_serials(&decks);
    let mut script = prefix(second);
    script.insert(first, halt);
    script.insert(second + 1, halt);
    let mut host = ScriptedHost::obeying(script);
    let mut progress = Some(InterpretationProgress::Original(product));

    let mut offered = Vec::new();
    for (halted_at, resumed_at) in [(first, 0), (second, first)] {
        if halted_at == serials.len() {
            break;
        }
        let polled = interpret(&mut progress, &mut host);
        assert_eq!(polled.is_pending(), halt == Verdict::Stall);
        offered.extend_from_slice(&serials[resumed_at..=halted_at]);
        assert_eq!(host.offered, offered);
        assert_eq!(host.taken, serials[..halted_at]);
        Product::finish_interpretation(&mut progress);
        Product::prepare_interpretation(&mut progress);
        Product::finish_interpretation(&mut progress);
        assert!(
            matches!(progress, Some(InterpretationProgress::Interpreting(_))),
            "a halted product completed without its remaining items"
        );
    }
    let polled = interpret(&mut progress, &mut host);
    assert_eq!(polled, Poll::Ready(()));
    let (voyage, untouched) = land(progress, host.taken);
    assert_eq!(voyage, forecast(&decks, &prefix(second)));
    let (empty, _) = sail(untouched, &[]);
    assert_eq!(empty.taken, []);
}

/// An item taken without a reply is never invented, never retried, and never passed over.
fn lose_reply<Product>((product, decks): (Product, Vec<Vec<Slot>>), loss: Verdict, length: usize)
where
    Product: Lane + InterpretSends<ScriptedHost, Inbox, Here>,
{
    let serials = all_serials(&decks);
    let mut host = ScriptedHost::obeying(halting(length, loss));
    let mut progress = Some(InterpretationProgress::Original(product));
    let polled = interpret(&mut progress, &mut host);
    assert_eq!(polled.is_pending(), loss == Verdict::Vanish);
    assert_eq!(host.taken, serials[..=length]);
    for _ in 0..2 {
        Product::finish_interpretation(&mut progress);
        let polled = interpret(&mut progress, &mut host);
        assert_eq!(polled, Poll::Ready(()));
        assert!(
            matches!(progress, Some(InterpretationProgress::Interpreting(_))),
            "a lost reply was settled"
        );
    }
    assert_eq!(host.offered, serials[..=length]);
}

/// What one row of halted custody still owns.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Standing {
    Cold(u64),
    Lent(u64),
    Spent,
    Settled(Row),
}

fn standing<Item: Audited>(tray: &Tray<Item>) -> Standing {
    match tray.as_ref().expect("no row loses its progress") {
        InterpretationProgress::Original(item) => Standing::Cold(item.serial()),
        InterpretationProgress::Interpreting((Some(item), None)) => Standing::Lent(item.serial()),
        InterpretationProgress::Interpreting((None, None)) => Standing::Spent,
        InterpretationProgress::Interpreting((_, Some(_))) => {
            panic!("an answered row was not finished")
        }
        InterpretationProgress::Completed(
            Interpretation::Complete(settled) | Interpretation::Corrupt(settled),
        ) => Standing::Settled(settlement_row::<Item>(settled)),
    }
}

/// Read halted custody directly, take every item it still owns, and submit those items again.
fn recover_from_halted_custody<Product>(size: u64)
where
    Product: SingleLane + InterpretSends<ScriptedHost, Inbox, Here>,
{
    for length in 0..size as usize {
        for halt in [
            Verdict::Decline,
            Verdict::Stall,
            Verdict::Swallow,
            Verdict::Vanish,
        ] {
            let mut cargo = Cargo::sized(&[size]);
            let mut progress = Some(InterpretationProgress::Original(Product::load(&mut cargo)));
            let [deck] = cargo.decks.as_slice() else {
                panic!("a single lane has one deck");
            };
            let mut host = ScriptedHost::obeying(halting(length, halt));
            let polled = interpret(&mut progress, &mut host);
            assert_eq!(
                polled.is_pending(),
                matches!(halt, Verdict::Stall | Verdict::Vanish)
            );
            let Some(InterpretationProgress::Interpreting(trays)) = progress else {
                panic!("a halted lane keeps its custody");
            };

            let halted = deck[length].serial;
            let mut expected: Vec<_> = forecast(&cargo.decks, &prefix(length)).decks[0][..length]
                .iter()
                .map(|row| Standing::Settled(*row))
                .collect();
            expected.push(match halt {
                Verdict::Decline | Verdict::Stall => Standing::Lent(halted),
                _ => Standing::Spent,
            });
            expected.extend(
                deck[length + 1..]
                    .iter()
                    .map(|slot| Standing::Cold(slot.serial)),
            );
            let standings: Vec<_> = trays.iter().map(standing).collect();
            assert_eq!(standings, expected);

            let owned = trays
                .into_iter()
                .filter_map(|tray| match tray {
                    Some(
                        InterpretationProgress::Original(item)
                        | InterpretationProgress::Interpreting((Some(item), None)),
                    ) => Some(item),
                    _ => None,
                })
                .collect();
            let (voyage, _) = sail(Product::of(owned), &[]);
            assert_eq!(voyage.ending, Ending::Complete);
            assert_eq!(
                [host.taken, voyage.taken].concat(),
                all_serials(&cargo.decks)
            );
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Source custody: settlements returning to the emitting actor
// ---------------------------------------------------------------------------------------------

/// The emitter's event. It keeps what each admitted settlement contained.
#[derive(Debug, Eq, PartialEq)]
enum Inbox {
    Births(Launch),
    Settled(Row),
}

impl<Source, Item: Audited> EventIngress<Source, ActionItemResult<Item>> for Inbox {
    fn ingress(input: ActionItemResult<Item>) -> Self {
        Self::Settled(row::<Item>(&input))
    }
}

impl<Source> EventIngress<Source, CreationsSettled<Port, Skiff>> for Inbox {
    fn ingress(input: CreationsSettled<Port, Skiff>) -> Self {
        Self::Births(launch(&input.into_settlement()))
    }
}

/// What became of one creation batch.
#[derive(Clone, Debug, Eq, PartialEq)]
enum Launch {
    Settled(Vec<Row>),
    /// The namespace refused the whole batch, which comes back unrouted.
    Turned(Vec<u64>),
    /// Routing corrupted before any child was transferred.
    Lost(Vec<u64>),
}

fn launch(settlement: &BirthSettlements) -> Launch {
    match settlement {
        CreationSettlement::Settled(births) => {
            Launch::Settled(births.iter().map(birth_row).collect())
        }
        CreationSettlement::Rejected { creations, .. } => {
            Launch::Turned(creations.iter().map(child_serial).collect())
        }
        CreationSettlement::Corrupt { creations, fault } => {
            assert_eq!(*fault, InterpreterFault::CorruptTraversal);
            Launch::Lost(creations.iter().map(child_serial).collect())
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Gate {
    Open,
    Shut,
    /// Return without taking the input.
    Busy,
}

/// The lifecycle host of the emitter. An exhausted script leaves the gate open.
struct Quay {
    script: VecDeque<Gate>,
    arrivals: Vec<Inbox>,
}

impl<RootEvent, Source, Input> SourceAdmission<RootEvent, Source, Input> for Quay
where
    RootEvent: EventIngress<Source, Input>,
    Input: Send,
    Inbox: EventIngress<Source, Input>,
{
    async fn admit_source(
        &mut self,
        input: &mut Option<Input>,
        reply: &mut Option<Result<(), Input>>,
    ) {
        assert!(reply.is_none(), "an answered input was offered again");
        match self.script.pop_front().unwrap_or(Gate::Open) {
            Gate::Busy => {}
            Gate::Shut => *reply = input.take().map(Err),
            Gate::Open => {
                let input = input.take().expect("an empty input was offered");
                self.arrivals.push(Inbox::ingress(input));
                *reply = Some(Ok(()));
            }
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
enum Residue {
    Exhausted,
    Retained,
    Closed,
}

#[derive(Debug, Eq, PartialEq)]
struct Homecoming {
    arrivals: Vec<Inbox>,
    residue: Residue,
    decks: Vec<Vec<Row>>,
}

/// Offer one settlement product until it is exhausted, retained, or closed.
fn bring_home<Settlement>(
    settlement: Settlement,
    gates: impl IntoIterator<Item = Gate>,
) -> (Vec<Inbox>, Residue, Settlement)
where
    Settlement: SourceSettlementCustody<Quay, Inbox>,
{
    let mut quay = Quay {
        script: gates.into_iter().collect(),
        arrivals: Vec::new(),
    };
    let mut settlement = settlement;
    for _ in 0..64 {
        let admitted = quay.arrivals.len();
        let mut progress = Some(SourceProgress::Original(settlement));
        Settlement::finish_source(&mut progress);
        Settlement::prepare_source(&mut progress);
        for _ in 0..4 {
            if let Some(SourceProgress::Offering(custody)) = &mut progress {
                let polled = poll_once(Settlement::offer_next_to_source(custody, &mut quay));
                assert_eq!(polled, Poll::Ready(()));
                Settlement::finish_source(&mut progress);
                Settlement::prepare_source(&mut progress);
            }
        }
        let Some(SourceProgress::Completed(custody)) = progress else {
            panic!("the gate was busy for at most three offers");
        };
        let arrived = quay.arrivals.len() - admitted;
        settlement = match custody {
            SourceCustody::Admitted(rest) => {
                assert_eq!(arrived, 1, "one offer admits exactly one input");
                rest
            }
            SourceCustody::Closed(rest) => {
                assert_eq!(arrived, 0);
                return (quay.arrivals, Residue::Closed, rest);
            }
            SourceCustody::Retained(rest) => {
                assert_eq!(arrived, 0);
                return (quay.arrivals, Residue::Retained, rest);
            }
            SourceCustody::Exhausted(rest) => {
                assert_eq!(arrived, 0);
                return (quay.arrivals, Residue::Exhausted, rest);
            }
        };
    }
    panic!("source settlement does not terminate")
}

/// The contract of source settlement, stated over authored lanes and settled rows.
///
/// `admissions` source rows enter before the gate shuts. A terminal lane is swept when an offer
/// passes it, and the sweep drops exactly the receipts that carry no custody.
fn offering_forecast(
    decks: &[Vec<Slot>],
    rows: &[Vec<Row>],
    admissions: Option<usize>,
) -> Homecoming {
    let kind = |deck: &Vec<Slot>| deck.first().map_or(LaneKind::Terminal, |slot| slot.lane);
    let mut remaining = admissions;
    let mut home = Homecoming {
        arrivals: Vec::new(),
        residue: Residue::Exhausted,
        decks: Vec::new(),
    };
    for (deck, rows) in decks.iter().zip(rows) {
        if home.residue == Residue::Closed {
            home.decks.push(rows.clone());
            continue;
        }
        let kept: Vec<_> = match kind(deck) {
            LaneKind::Terminal => rows
                .iter()
                .copied()
                .filter(|row| !matches!(row, Row::Accepted(Receipt::Unit | Receipt::Names(_))))
                .collect(),
            LaneKind::Source => {
                let admitted = remaining.map_or(rows.len(), |gate| gate.min(rows.len()));
                home.arrivals
                    .extend(rows[..admitted].iter().copied().map(Inbox::Settled));
                remaining = remaining.map(|gate| gate - admitted);
                if admitted < rows.len() {
                    home.residue = Residue::Closed;
                }
                rows[admitted..].to_vec()
            }
        };
        home.decks.push(kept);
    }
    if home.residue == Residue::Exhausted && home.decks.iter().any(|deck| !deck.is_empty()) {
        home.residue = Residue::Retained;
    }
    home
}

fn bring_product_home<Product>(
    settlement: Product::Settlements,
    gates: impl IntoIterator<Item = Gate>,
) -> Homecoming
where
    Product: Lane<Settlements: SourceSettlementCustody<Quay, Inbox>>,
{
    let (arrivals, residue, rest) = bring_home(settlement, gates);
    let mut decks = Vec::new();
    Product::unload(rest, &mut decks);
    Homecoming {
        arrivals,
        residue,
        decks,
    }
}

/// Settle a product with every kind of row, then return it home through every gate.
fn return_to_emitter<Product>(sizes: &[u64])
where
    Product: Lane<Settlements: SourceSettlementCustody<Quay, Inbox>>
        + InterpretSends<ScriptedHost, Inbox, Here>,
{
    let items = sizes.iter().sum::<u64>() as usize;
    for corrupt_at in 0..=items {
        let script = halting(corrupt_at, Verdict::Corrupt);
        let settle = || {
            let mut cargo = Cargo::sized(sizes);
            let mut host = ScriptedHost::obeying(script.iter().copied());
            let mut progress = Some(InterpretationProgress::Original(Product::load(&mut cargo)));
            let polled = interpret(&mut progress, &mut host);
            assert_eq!(polled, Poll::Ready(()));
            let Some(InterpretationProgress::Completed(settled)) = progress else {
                panic!("a scripted corruption completes its product");
            };
            (settled.into_settlement(), cargo.decks)
        };
        let (_, decks) = settle();
        let rows = forecast(&decks, &script).decks;
        let source_rows = decks
            .iter()
            .flatten()
            .filter(|slot| slot.lane == LaneKind::Source)
            .count();

        let open = offering_forecast(&decks, &rows, None);
        let home = bring_product_home::<Product>(settle().0, []);
        assert_eq!(home, open);
        let patient = bring_product_home::<Product>(
            settle().0,
            [Gate::Busy, Gate::Open]
                .into_iter()
                .cycle()
                .take(source_rows * 2),
        );
        assert_eq!(patient, open);

        for admissions in 0..source_rows {
            let gates = std::iter::repeat_n(Gate::Open, admissions).chain([Gate::Busy, Gate::Shut]);
            let home = bring_product_home::<Product>(settle().0, gates);
            assert_eq!(home, offering_forecast(&decks, &rows, Some(admissions)));
            assert_eq!(home.residue, Residue::Closed);
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Multi-lane conservation
// ---------------------------------------------------------------------------------------------

/// Two wrappers around a product with a source lane on each side of the terminal lanes.
type Layered = SendLayer<
    InterpreterRequests<timer::ScheduleAfter<Here>>,
    SendLayer<SourceActions<Parcel<5>>, HarborSends>,
>;
type Branched = SumBehaviorSends<
    SumSends<SourceActions<Parcel<6>>, InterpreterRequests<Parcel<7>>>,
    SourceActions<Parcel<8>>,
>;
type Routed = DeliveryOutcomes<Vec<EstablishedDelivery<Letters>>, InterpreterRequests<Complaint>>;

#[test]
fn every_single_lane_conserves_items_at_every_halt() {
    for size in 0..=5 {
        conserve::<SourceActions<Parcel<0>>>(&[size]);
        conserve::<InterpreterRequests<Parcel<0>>>(&[size]);
        conserve::<Vec<Delivery<Letters>>>(&[size]);
        conserve::<Vec<EstablishedDelivery<Letters>>>(&[size]);
    }
}

#[test]
fn a_generated_named_product_conserves_items_at_every_halt() {
    for sizes in [
        [0, 0, 0, 0],
        [2, 1, 2, 1],
        [0, 2, 0, 2],
        [1, 0, 3, 0],
        [3, 2, 1, 0],
    ] {
        conserve::<HarborSends>(&sizes);
    }
}

#[test]
fn nested_wrapper_products_conserve_items_at_every_halt() {
    for sizes in [[1, 1, 1, 1, 2, 1], [0, 2, 0, 1, 0, 2], [2, 0, 1, 0, 1, 0]] {
        conserve::<Layered>(&sizes);
    }
}

#[test]
fn sum_products_conserve_items_at_every_halt() {
    for sizes in [[2, 2, 2], [0, 3, 1], [3, 0, 2], [0, 0, 1], [1, 2, 0]] {
        conserve::<Branched>(&sizes);
    }
    for sizes in [[2, 3], [0, 4], [4, 0]] {
        conserve::<Routed>(&sizes);
    }
}

#[test]
fn halted_custody_still_owns_every_item_it_did_not_lose() {
    recover_from_halted_custody::<SourceActions<Parcel<0>>>(4);
    recover_from_halted_custody::<InterpreterRequests<Parcel<0>>>(4);
    recover_from_halted_custody::<Vec<Delivery<Letters>>>(4);
    recover_from_halted_custody::<Vec<EstablishedDelivery<Letters>>>(4);
}

#[test]
fn settlements_return_to_their_emitter_one_at_a_time_and_closed_admission_loses_none() {
    return_to_emitter::<SourceActions<Parcel<0>>>(&[4]);
    return_to_emitter::<HarborSends>(&[2, 2, 1, 2]);
    return_to_emitter::<Layered>(&[2, 1, 1, 1, 2, 2]);
    return_to_emitter::<Branched>(&[2, 2, 2]);
    return_to_emitter::<Routed>(&[3, 4]);
}

/// An unnamed pair obeys the same order as a named product, also when its later half is a source.
#[test]
fn an_unnamed_pair_of_settlements_returns_like_a_named_product() {
    type Pair = SumSends<InterpreterRequests<Parcel<0>>, SourceActions<Parcel<1>>>;
    let script = prefix(5);
    let settle = || {
        let mut cargo = Cargo::sized(&[3, 2]);
        let mut host = ScriptedHost::obeying(script.iter().copied());
        let mut progress = Some(InterpretationProgress::Original(Pair::load(&mut cargo)));
        let polled = interpret(&mut progress, &mut host);
        assert_eq!(polled, Poll::Ready(()));
        let Some(InterpretationProgress::Completed(settled)) = progress else {
            panic!("no verdict halts this pair");
        };
        let SumSends { left, right } = settled.into_settlement();
        ((left, right), cargo.decks)
    };
    for admissions in [None, Some(0), Some(1)] {
        let (pair, decks) = settle();
        let gates = admissions
            .into_iter()
            .flat_map(|admissions| std::iter::repeat_n(Gate::Open, admissions).chain([Gate::Shut]));
        let (arrivals, residue, (left, right)) = bring_home(pair, gates);
        let mut rows = Vec::new();
        Pair::unload(SumSends::new(left, right), &mut rows);
        let home = Homecoming {
            arrivals,
            residue,
            decks: rows,
        };
        let settled = forecast(&decks, &script).decks;
        assert_eq!(home, offering_forecast(&decks, &settled, admissions));
    }
}

/// A generated actor emits exactly the product that was authored for it.
#[test]
fn a_generated_actor_emits_its_whole_product() {
    let sizes = [1, 2, 1, 1];
    let mut authored = Cargo::sized(&sizes);
    HarborSends::load(&mut authored);
    let acted = Harbor
        .initialize()
        .expect("the harbor initializes")
        .behavior
        .receive(Port(1), Cargo::sized(&sizes))
        .expect("the harbor accepts cargo");
    let (voyage, _) = sail(acted.sends, &prefix(5));
    assert_eq!(voyage, forecast(&authored.decks, &prefix(5)));
}

proptest! {
    #![proptest_config(ProptestConfig { failure_persistence: None, ..ProptestConfig::with_cases(256) })]

    /// Arbitrary lane sizes and arbitrary scripts agree with the flat model, whatever the halt.
    #[test]
    fn arbitrary_scripts_agree_with_the_flat_model(
        sizes in prop::collection::vec(0_u64..=4, 6),
        script in prop::collection::vec(
            prop_oneof![
                6 => Just(Verdict::Accept),
                4 => Just(Verdict::Obstruct),
                1 => Just(Verdict::Corrupt),
                1 => Just(Verdict::Decline),
                1 => Just(Verdict::Swallow),
            ],
            0..=24,
        ),
    ) {
        let mut cargo = Cargo::sized(&sizes);
        let product = Layered::load(&mut cargo);
        let expected = forecast(&cargo.decks, &script);
        let mut host = ScriptedHost::obeying(script);
        let mut progress = Some(InterpretationProgress::Original(product));
        let polled = interpret(&mut progress, &mut host);
        prop_assert_eq!(polled, Poll::Ready(()));
        prop_assert_eq!(&host.taken, &expected.taken);
        match expected.ending {
            Ending::Halted => {
                prop_assert!(matches!(
                    progress,
                    Some(InterpretationProgress::Interpreting(_))
                ));
            }
            Ending::Complete | Ending::Corrupt => {
                let (voyage, _) = land(progress, host.taken);
                prop_assert_eq!(voyage, expected);
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Creations, and whole actions that pair them with sends
// ---------------------------------------------------------------------------------------------

type BirthSettlements = CreationSettlement<
    Creations<CreateChild<Port, Skiff>>,
    Creations<SettledItem<RoutedCreation<Port, Skiff>, SkiffBirth>>,
>;

/// Timers, observations, and a product with offers, emitted by one transition.
type ActionSends = SendLayer<
    InterpreterRequests<timer::ScheduleAfter<Here>>,
    SendLayer<InterpreterRequests<ObserveEstablished<Letters>>, HarborSends>,
>;
type Expedition = Actions<Port, Never, ActionSends, Births<Skiff>>;
type ExpeditionProgress = Option<
    InterpretationProgress<
        Expedition,
        <Expedition as ActionSettlements>::InterpretationCustody,
        <Expedition as ActionSettlements>::Settlements,
    >,
>;

#[derive(Debug, Eq, PartialEq)]
struct ExpeditionLog {
    ending: Ending,
    taken: Vec<u64>,
    launch: Launch,
    decks: Vec<Vec<Row>>,
}

/// The batch is routed first, then each child is established, then sends are interpreted.
///
/// A refused batch or child is lawful and the sends still run. A corrupt batch or child leaves
/// every later child and every send untouched.
fn expedition_forecast(children: u64, decks: &[Vec<Slot>], script: &[Verdict]) -> ExpeditionLog {
    let children: Vec<_> = (0..children).collect();
    let (routing, script) = match script.split_first() {
        Some((routing, script)) => (*routing, script),
        None => (Verdict::Accept, script),
    };
    let mut taken = vec![0];
    let (launch, launched, attempted) = match routing {
        Verdict::Obstruct => (Launch::Turned(children), Ending::Complete, 0),
        Verdict::Corrupt => (Launch::Lost(children), Ending::Corrupt, 0),
        _ => {
            let births = children
                .iter()
                .map(|serial| Slot {
                    serial: *serial,
                    obstruction: Obstruction::Refused,
                    receipt: Receipt::Names(*serial),
                    lane: LaneKind::Source,
                })
                .collect();
            let mut voyage = forecast(&[births], script);
            taken.extend(voyage.taken.iter().map(|serial| BIRTHS + serial));
            let rows = voyage.decks.swap_remove(0);
            (Launch::Settled(rows), voyage.ending, voyage.taken.len())
        }
    };
    let sends = match launched {
        Ending::Complete => forecast(decks, script.get(attempted..).unwrap_or(&[])),
        Ending::Corrupt | Ending::Halted => Voyage {
            ending: Ending::Corrupt,
            taken: Vec::new(),
            decks: decks
                .iter()
                .map(|deck| {
                    deck.iter()
                        .map(|slot| Row::Untouched(slot.serial))
                        .collect()
                })
                .collect(),
        },
    };
    taken.extend(sends.taken);
    ExpeditionLog {
        ending: sends.ending,
        taken,
        launch,
        decks: sends.decks,
    }
}

fn embark(progress: &mut ExpeditionProgress, host: &mut ScriptedHost) -> Poll<()> {
    poll_once(Expedition::interpret::<ScriptedHost, Inbox, Here>(
        progress, host,
    ))
}

fn expedition(
    children: u64,
    sizes: &[u64],
    verdict: Step<Never, Stopped>,
) -> (Expedition, Vec<Vec<Slot>>) {
    let mut cargo = Cargo::sized(sizes);
    let sends = ActionSends::load(&mut cargo);
    (
        Actions::new(sends, fleet(0, children), verdict),
        cargo.decks,
    )
}

/// Read a completed expedition and rebuild the actions that its untouched remainder still asks for.
fn debrief(progress: ExpeditionProgress, taken: Vec<u64>) -> (ExpeditionLog, Expedition) {
    let Some(InterpretationProgress::Completed(interpretation)) = progress else {
        panic!("the expedition is not complete");
    };
    let (ending, settled) = match interpretation {
        Interpretation::Complete(settled) => (Ending::Complete, settled),
        Interpretation::Corrupt(settled) => (Ending::Corrupt, settled),
    };
    let ActionSettlement {
        creations,
        sends,
        become_,
    } = settled;
    let launch = launch(&creations);
    let children = match creations {
        CreationSettlement::Settled(births) => births
            .into_iter()
            .filter_map(|birth| match birth {
                SettledItem::Attempted(_) => None,
                SettledItem::Unattempted(child) => Some(child.into_parts().0),
            })
            .collect(),
        CreationSettlement::Rejected { creations, .. }
        | CreationSettlement::Corrupt { creations, .. } => creations,
    };
    let mut decks = Vec::new();
    let sends = ActionSends::unload(sends, &mut decks);
    (
        ExpeditionLog {
            ending,
            taken,
            launch,
            decks,
        },
        Actions::new(sends, children, become_),
    )
}

const EXPEDITION_SIZES: [[u64; 6]; 4] = [
    [0, 0, 0, 0, 0, 0],
    [1, 1, 1, 1, 1, 1],
    [0, 2, 0, 2, 0, 1],
    [2, 0, 1, 0, 1, 2],
];

/// Corruption at the batch, at every child, and at every send. The untouched children keep their
/// identity, and submitting the remainder completes each child and each send exactly once.
#[test]
fn an_action_halted_in_creations_or_in_sends_conserves_both_legs() {
    for children in 0..=3 {
        for sizes in EXPEDITION_SIZES {
            let items = 1 + children + sizes.iter().sum::<u64>();
            for (position, verdict) in
                (0..=items as usize).zip([Step::Continue, Step::Stop(Stopped)].into_iter().cycle())
            {
                let (actions, decks) = expedition(children, &sizes, verdict.clone());
                let script = halting(position, Verdict::Corrupt);
                let mut host = ScriptedHost::obeying(script.iter().copied());
                let mut progress = Some(InterpretationProgress::Original(actions));
                let polled = embark(&mut progress, &mut host);
                assert_eq!(polled, Poll::Ready(()));
                let (log, remainder) = debrief(progress, host.taken);
                assert_eq!(log, expedition_forecast(children, &decks, &script));
                assert_eq!(remainder.become_, verdict);

                let mut host = ScriptedHost::obeying([]);
                let mut progress = Some(InterpretationProgress::Original(remainder));
                let polled = embark(&mut progress, &mut host);
                assert_eq!(polled, Poll::Ready(()));
                let (rest, nothing) = debrief(progress, host.taken);
                assert_eq!(rest.ending, Ending::Complete);
                let untouched = ActionSends::load(&mut Cargo::sized(&[0; 6]));
                assert!(nothing.creates.is_empty());
                assert_eq!(nothing.sends.owned.len(), untouched.owned.len());

                // Each run routes its batch once; routing is not an item of either leg.
                let mut settled: Vec<_> = log.taken[1..].to_vec();
                settled.extend_from_slice(&rest.taken[1..]);
                let mut authored: Vec<_> = (0..children).map(|child| BIRTHS + child).collect();
                authored.extend(all_serials(&decks));
                assert_eq!(settled, authored);
                assert_eq!(matches!(log.launch, Launch::Lost(_)), position == 0);
            }
        }
    }
}

/// The namespace refuses the batch. Every child comes back unrouted and the sends still run.
#[test]
fn a_refused_batch_returns_every_child_and_does_not_suppress_sends() {
    for children in 0..=3 {
        for sizes in EXPEDITION_SIZES {
            let items = sizes.iter().sum::<u64>() as usize;
            for position in 0..=items {
                let (actions, decks) = expedition(children, &sizes, Step::Continue);
                let mut script = vec![Verdict::Obstruct];
                script.extend(halting(position, Verdict::Corrupt));
                let mut host = ScriptedHost::obeying(script.iter().copied());
                let mut progress = Some(InterpretationProgress::Original(actions));
                let polled = embark(&mut progress, &mut host);
                assert_eq!(polled, Poll::Ready(()));
                let (log, _) = debrief(progress, host.taken);
                assert_eq!(log, expedition_forecast(children, &decks, &script));
                assert_eq!(log.launch, Launch::Turned((0..children).collect()));
            }
        }
    }
}

/// A host that returns without taking an item, before routing or between sends, resumes there.
#[test]
fn an_interrupted_action_resumes_without_repeating_a_birth_or_a_send() {
    let children = 2;
    for sizes in EXPEDITION_SIZES {
        let items = sizes.iter().sum::<u64>() as usize;
        let send_halts = (0..items).map(|send| 1 + children as usize + send);
        for position in std::iter::once(0).chain(send_halts) {
            for halt in [Verdict::Decline, Verdict::Stall] {
                let (actions, decks) = expedition(children, &sizes, Step::Stop(Stopped));
                let mut host = ScriptedHost::obeying(halting(position, halt));
                let mut progress = Some(InterpretationProgress::Original(actions));
                let polled = embark(&mut progress, &mut host);
                assert_eq!(polled.is_pending(), halt == Verdict::Stall);
                Expedition::finish_interpretation(&mut progress);
                Expedition::prepare_interpretation(&mut progress);
                assert!(matches!(
                    progress,
                    Some(InterpretationProgress::Interpreting(_))
                ));
                assert_eq!(host.taken.len(), position);

                let polled = embark(&mut progress, &mut host);
                assert_eq!(polled, Poll::Ready(()));
                let (log, remainder) = debrief(progress, host.taken);
                let expected = expedition_forecast(children, &decks, &prefix(position));
                assert_eq!(log, expected);
                assert_eq!(remainder.become_, Step::Stop(Stopped));
            }
        }
    }
}

/// A child is transferred to its host by value. When that host never answers, the action stays
/// open. Its custody still holds the earlier receipts, the later children, and all sends.
#[test]
fn a_child_host_that_never_answers_keeps_every_other_obligation() {
    let children = 4;
    let sizes = [1, 1, 1, 1, 1, 1];
    for lost in 0..children {
        let (actions, decks) = expedition(children, &sizes, Step::Continue);
        let mut host = ScriptedHost::obeying(halting(1 + lost as usize, Verdict::Stall));
        let mut progress = Some(InterpretationProgress::Original(actions));
        let polled = embark(&mut progress, &mut host);
        assert_eq!(polled, Poll::Pending);
        let settled = host.taken.len();
        for _ in 0..2 {
            let polled = embark(&mut progress, &mut host);
            assert_eq!(polled, Poll::Ready(()));
            Expedition::finish_interpretation(&mut progress);
        }
        assert_eq!(
            host.taken.len(),
            settled,
            "a lost birth was attempted again"
        );

        let Some(InterpretationProgress::Interpreting(((births, sends), become_))) = progress
        else {
            panic!("a lost birth keeps the action open");
        };
        assert_eq!(become_, Step::Continue);
        let Some(InterpretationProgress::Interpreting(CreationInterpretationCustody::Children(
            births,
        ))) = births
        else {
            panic!("a lost birth keeps its siblings in custody");
        };
        let expected = forecast(
            &[(0..children)
                .map(|serial| Slot {
                    serial,
                    obstruction: Obstruction::Refused,
                    receipt: Receipt::Names(serial),
                    lane: LaneKind::Source,
                })
                .collect()],
            &prefix(1 + lost as usize)[1..],
        );
        let mut later = Vec::new();
        for (serial, birth) in (0..children).zip(births) {
            match birth {
                (None, Some(answer)) => {
                    assert!(serial < lost);
                    let answer = birth_row(&SettledItem::Attempted(answer));
                    assert_eq!(answer, expected.decks[0][serial as usize]);
                }
                (None, None) => assert_eq!(serial, lost),
                (Some(child), None) => {
                    assert!(serial > lost);
                    assert_eq!(routed_serial(&child), serial);
                    later.push(child.into_parts().0);
                }
                (Some(_), Some(_)) => panic!("an answered child was not transferred"),
            }
        }
        assert_eq!(later.len() as u64, children - lost - 1);

        let Some(InterpretationProgress::Original(sends)) = sends else {
            panic!("sends wait for every creation");
        };
        let mut host = ScriptedHost::obeying([]);
        let mut progress = Some(InterpretationProgress::Original(Expedition::new(
            sends,
            later.into_iter().collect(),
            become_,
        )));
        let polled = embark(&mut progress, &mut host);
        assert_eq!(polled, Poll::Ready(()));
        let (log, _) = debrief(progress, host.taken);
        assert_eq!(log.ending, Ending::Complete);
        assert_eq!(log.decks, forecast(&decks, &[]).decks);
    }
}

/// The creation batch returns to its creator as one input, before any send settlement.
#[test]
fn an_action_settlement_returns_births_first_and_loses_nothing_when_closed() {
    let sizes = [1, 2, 1, 1, 1, 2];
    let sources = 1 + 2;
    for children in [0, 1, 3] {
        for routing in [Verdict::Accept, Verdict::Obstruct] {
            let mut script = vec![routing];
            script.extend(prefix(12));
            let settle = || {
                let (actions, decks) = expedition(children, &sizes, Step::Stop(Stopped));
                let mut host = ScriptedHost::obeying(script.iter().copied());
                let mut progress = Some(InterpretationProgress::Original(actions));
                let polled = embark(&mut progress, &mut host);
                assert_eq!(polled, Poll::Ready(()));
                let Some(InterpretationProgress::Completed(settled)) = progress else {
                    panic!("no verdict halts this action");
                };
                (settled.into_settlement(), decks)
            };
            let (settlement, decks) = settle();
            let expected = expedition_forecast(children, &decks, &script);
            assert_eq!(launch(&settlement.creations), expected.launch);
            let batches = match &expected.launch {
                Launch::Settled(births) => births.len().min(1),
                Launch::Turned(_) | Launch::Lost(_) => 1,
            };

            for admissions in 0..=batches + sources {
                let gates = std::iter::repeat_n(Gate::Open, admissions).chain([Gate::Shut]);
                let (arrivals, residue, rest) = bring_home(settle().0, gates);
                assert_eq!(rest.become_, Step::Stop(Stopped));
                let mut decks_left = Vec::new();
                ActionSends::unload(rest.sends, &mut decks_left);
                let births_left = launch(&rest.creations);

                if admissions < batches {
                    assert_eq!(residue, Residue::Closed);
                    assert_eq!(arrivals, []);
                    assert_eq!(births_left, expected.launch);
                    assert_eq!(decks_left, expected.decks);
                    continue;
                }
                assert_eq!(births_left, Launch::Settled(Vec::new()));
                let sends = offering_forecast(&decks, &expected.decks, Some(admissions - batches));
                let mut arrived: Vec<_> = std::iter::repeat_n((), batches)
                    .map(|()| Inbox::Births(expected.launch.clone()))
                    .collect();
                arrived.extend(sends.arrivals);
                assert_eq!(arrivals, arrived);
                assert_eq!(residue, sends.residue);
                assert_eq!(decks_left, sends.decks);
            }
        }
    }
}

/// A sequence issues each correlation once, in order, and a replacement is never mistaken for a
/// birth of the same correlation.
#[test]
fn creation_correlations_are_unique_and_keep_their_kind() {
    let mut sequence = CreationSequence::new();
    let issued: Vec<_> = std::iter::from_fn(|| sequence.issue()).take(64).collect();
    let distinct: BTreeSet<_> = issued.iter().map(|id| id.get()).collect();
    assert_eq!(distinct.len(), issued.len());
    for (serial, id) in (0..).zip(&issued) {
        assert_eq!(*id, creation(serial));
    }
    let birth = CreateChild::<Port, _>::birth(issued[1], Skiff::carrying(1));
    let replacement = CreateChild::<Port, _>::replacement(issued[1], issued[0], Skiff::carrying(1));
    assert_eq!(birth.id(), replacement.id());
    assert_ne!(birth.kind(), replacement.kind());
    let routed = RoutedCreation::new(replacement, route(1));
    assert_ne!(routed.kind(), birth.kind());
    let (replacement, route_taken) = routed.into_parts();
    assert_eq!(route_taken, route(1));
    let (id, child, _) = replacement.into_parts();
    assert_eq!(id, issued[1]);
    assert_eq!(child.cargo, Skiff::carrying(1).cargo);
}

// ---------------------------------------------------------------------------------------------
// Move custody of every migrated action type
// ---------------------------------------------------------------------------------------------

/// One item type through each halt of an ordinary request lane.
fn conserve_item<Item: Audited>() {
    for size in [1, 2, 5] {
        conserve::<InterpreterRequests<Item>>(&[size]);
        recover_from_halted_custody::<InterpreterRequests<Item>>(size);
        return_to_emitter::<InterpreterRequests<Item>>(&[size]);
    }
}

#[test]
fn deliveries_and_reports_keep_their_address_and_message() {
    conserve_item::<Delivery<Letters>>();
    conserve_item::<EstablishedDelivery<Letters>>();
    conserve_item::<ReportToParent<Report>>();
    conserve_item::<CustomerDelivery<Letters>>();
}

#[test]
fn observation_and_shutdown_requests_keep_their_exact_target() {
    conserve_item::<ObserveEstablishedCreation<Skiff, ChildHead>>();
    conserve_item::<ObserveEstablished<Letters>>();
    conserve_item::<CancelObservation<Letters>>();
    conserve_item::<StopSkiff>();
}

#[test]
fn timers_and_offers_keep_their_correlation() {
    conserve_item::<timer::ScheduleAfter<Here>>();
    conserve_item::<timer::ScheduleAt<TimerId>>();
    conserve_item::<Offers<Letters, u64>>();
}

#[test]
fn terminal_diagnostics_outlive_settlement_and_delivered_ones_do_not() {
    conserve_item::<Complaint>();
}

/// A creation batch is itself one owned item, also when several batches share a lane.
#[test]
fn creation_batches_keep_every_child() {
    fn batch(first: u64) -> Creations<CreateChild<Port, Skiff>> {
        fleet(first, 3)
    }
    for halted in 0..3_usize {
        for halt in [Verdict::Decline, Verdict::Corrupt] {
            let mut host = ScriptedHost::obeying(halting(halted, halt));
            let mut progress = Some(InterpretationProgress::Original(InterpreterRequests::new(
                vec![batch(0), batch(3), batch(6)],
            )));
            let polled = interpret(&mut progress, &mut host);
            assert_eq!(polled, Poll::Ready(()));
            let polled = interpret(&mut progress, &mut host);
            assert_eq!(polled, Poll::Ready(()));
            let mut decks = Vec::new();
            let Some(InterpretationProgress::Completed(settled)) = progress else {
                panic!("a resumed lane completes");
            };
            let untouched = unload_rows(settled.into_settlement(), &mut decks);
            let children: Vec<_> = untouched
                .iter()
                .flat_map(Creations::iter)
                .map(child_serial)
                .collect();
            let first_untouched = match halt {
                Verdict::Corrupt => 3 * (halted as u64 + 1),
                _ => 9,
            };
            assert_eq!(children, (first_untouched..9).collect::<Vec<_>>());
        }
    }
}

/// What the mailbox of one offered recipient looks like.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Mailbox {
    Free,
    Full,
    Closed,
    Missing,
}

impl Mailbox {
    const ALL: [Self; 4] = [Self::Free, Self::Full, Self::Closed, Self::Missing];

    const fn admission(self) -> Result<(), OfferRejection> {
        match self {
            Self::Free => Ok(()),
            Self::Full => Err(OfferRejection::RecipientFull),
            Self::Closed => Err(OfferRejection::ClosedRecipient),
            Self::Missing => Err(OfferRejection::UnknownAddress),
        }
    }
}

/// Attempts a bounded number of offer sets and leaves the rest of the lane alone.
struct Harbormaster {
    mailboxes: [Mailbox; OFFERS_PER_ITEM as usize],
    patience: usize,
}

impl InterpretItem<Offers<Letters, u64>, Inbox, Here> for Harbormaster {
    async fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<Offers<Letters, u64>>,
        received: &'a mut Option<Reply<Offers<Letters, u64>>>,
    ) where
        Offers<Letters, u64>: 'a,
    {
        let Some(patience) = self.patience.checked_sub(1) else {
            return;
        };
        self.patience = patience;
        let Some(Offers { tag, offers }) = input.take() else {
            return;
        };
        let outcomes = offers
            .iter()
            .zip(self.mailboxes)
            .map(|(offer, mailbox)| OfferOutcome {
                to: offer.to.address(),
                result: mailbox.admission(),
            })
            .collect();
        *received = Some(ItemSettlement::Accepted(OffersSettled { tag, outcomes }));
    }
}

/// Each combination of recipient states, with the host stopping after every number of sets. A
/// refusal is a value inside an accepted settlement and the unattempted sets come back whole.
#[test]
fn partial_offers_partition_exactly_and_unattempted_sets_survive() {
    let sets = 3;
    for first in Mailbox::ALL {
        for second in Mailbox::ALL {
            for third in Mailbox::ALL {
                let mailboxes = [first, second, third];
                for patience in 0..=sets {
                    offer_sets(mailboxes, sets, patience);
                }
            }
        }
    }
}

fn offer_sets(mailboxes: [Mailbox; 3], sets: usize, patience: usize) {
    type Offered = Offers<Letters, u64>;
    let mut harbormaster = Harbormaster {
        mailboxes,
        patience,
    };
    let lane = source_lane((0..sets as u64).map(Offered::authored).collect());
    let mut progress = Some(InterpretationProgress::Original(lane));
    let polled = poll_once(
        <SourceActions<Offered> as InterpretSends<_, Inbox, Here>>::interpret(
            &mut progress,
            &mut harbormaster,
        ),
    );
    assert_eq!(polled, Poll::Ready(()));

    let trays = match progress {
        Some(InterpretationProgress::Interpreting(trays)) => {
            assert!(patience < sets);
            trays
        }
        Some(InterpretationProgress::Completed(Interpretation::Complete(settled))) => {
            assert_eq!(patience, sets);
            settled
                .into_inputs()
                .into_iter()
                .map(|settled| match settled {
                    SettledItem::Attempted(settled) => Some(InterpretationProgress::Completed(
                        Interpretation::Complete(settled),
                    )),
                    SettledItem::Unattempted(_) => panic!("a complete lane attempted every set"),
                })
                .collect()
        }
        _ => panic!("offers never corrupt"),
    };
    assert_eq!(trays.len(), sets);
    for (serial, tray) in (0..).zip(trays) {
        let first = serial * OFFERS_PER_ITEM;
        let asked = mailboxes.into_iter().zip((first..).map(Port));
        match tray {
            Some(InterpretationProgress::Completed(Interpretation::Complete(
                ItemSettlement::Accepted(settled),
            ))) => {
                assert!(serial < patience as u64);
                assert_eq!(settled.tag, serial);
                let outcomes: Vec<_> = settled
                    .outcomes
                    .iter()
                    .map(|outcome| (outcome.to, outcome.result))
                    .collect();
                let authored: Vec<_> = asked
                    .clone()
                    .map(|(mailbox, to)| (to, mailbox.admission()))
                    .collect();
                assert_eq!(outcomes, authored);
                let admitted: Vec<_> = settled.admitted().collect();
                let free: Vec<_> = asked
                    .clone()
                    .filter(|(mailbox, _)| *mailbox == Mailbox::Free)
                    .map(|(_, to)| to)
                    .collect();
                assert_eq!(admitted, free);
                let refused: Vec<_> = settled.refused().collect();
                let busy: Vec<_> = asked
                    .filter_map(|(mailbox, to)| Some((to, mailbox.admission().err()?)))
                    .collect();
                assert_eq!(refused, busy);
            }
            Some(
                InterpretationProgress::Original(offers)
                | InterpretationProgress::Interpreting((Some(offers), None)),
            ) => {
                assert!(serial >= patience as u64);
                assert_eq!(offers.serial(), serial);
            }
            _ => panic!("a set of offers was lost"),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Observation provenance and the lifecycle monitor
// ---------------------------------------------------------------------------------------------

type Relationship = ObservationRelationship<Letters>;

/// A request that names the same ID and the same endpoint as every other one made here.
fn watch_request() -> ObserveEstablished<Letters> {
    ObserveEstablished::new(ObservationId(7), exact(7))
}

fn authorized() -> ObservationAuthority<Letters> {
    ObservationAuthority::issued(watch_request())
}

/// Equality follows the origin of a relationship through clones, through the authority, and
/// through a cancellation. The shared ID and endpoint never create a match.
#[test]
fn a_relationship_matches_only_its_own_clones() {
    let origins: Vec<_> = (0..8).map(|_| authorized()).collect();
    let mut family: Vec<(usize, Relationship)> = Vec::new();
    for (origin, authority) in origins.into_iter().enumerate() {
        let first = authority.relationship().clone();
        let second = first.clone();
        let cancellation = CancelObservation::new(authority);
        family.push((origin, cancellation.relationship().clone()));
        let authority = cancellation.into_authority();
        family.push((origin, authority.into_relationship()));
        family.extend([(origin, second.clone()), (origin, second), (origin, first)]);
    }
    for (left_origin, left) in &family {
        for (right_origin, right) in &family {
            assert_eq!(left.id(), right.id());
            assert_eq!(left == right, left_origin == right_origin);
            assert_eq!(right == left, left == right);
        }
    }
}

/// Requests authored by many threads at once still have pairwise distinct origins.
#[test]
fn concurrently_authored_relationships_never_match() {
    const CREWS: usize = 8;
    const WATCHES: usize = 32;
    let start = Arc::new(Barrier::new(CREWS));
    let crews: Vec<_> = (0..CREWS)
        .map(|_| {
            let start = Arc::clone(&start);
            thread::spawn(move || {
                start.wait();
                (0..WATCHES)
                    .map(|_| authorized().into_relationship())
                    .collect::<Vec<_>>()
            })
        })
        .collect();
    let relationships: Vec<Relationship> = crews
        .into_iter()
        .flat_map(|crew| crew.join().expect("a crew only issues requests"))
        .collect();
    assert_eq!(relationships.len(), CREWS * WATCHES);
    for (left_position, left) in relationships.iter().enumerate() {
        for (right_position, right) in relationships.iter().enumerate() {
            assert_eq!(left == right, left_position == right_position);
        }
    }
}

enum Call {
    Hail(u64),
    Retire,
}

type Calls = MessageProtocol<Port, Call>;
type Fate = Result<Exit<Port>, Crash>;

/// The observed actor's owner. It records each terminal report that its reaction receives.
struct Lookout {
    opening: Step<Never, Stopped>,
    epitaphs: Vec<(Fate, Instant)>,
}

impl Behavior for Lookout {
    type Protocol = Calls;
    type Event = User<Port, Call>;
    type Sends = Vec<Delivery<Letters>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(Actions::new(
            vec![Delivery::new(named(0), letter(0))],
            Creations::empty(),
            self.opening.clone(),
        ))
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        Ok(match event.message {
            Call::Hail(serial) => Actions::send(vec![Delivery::new(named(serial), letter(serial))]),
            Call::Retire => Actions::stop(),
        })
    }
}

/// A crash also stops the owner, so the reaction's own verdict is visible to the test.
fn mourn(
    lookout: &mut Lookout,
    report: EstablishedObservation<Letters>,
) -> Actions<Port, Never, Vec<Delivery<Letters>>, NoBirths> {
    let EstablishedObservation::Stopped { outcome, at, .. } = report else {
        panic!("a reaction receives a terminal report only");
    };
    let verdict = match &outcome {
        Ok(_) => Step::Continue,
        Err(_) => Step::Stop(Stopped),
    };
    lookout.epitaphs.push((outcome, at));
    let count = lookout.epitaphs.len() as u64;
    Actions::new(
        vec![Delivery::new(named(count), letter(count))],
        Creations::empty(),
        verdict,
    )
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Origin {
    Own,
    /// The same ID and endpoint, authored before the monitor's request.
    Elder,
    /// The same ID and endpoint, authored after it.
    Younger,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Signal {
    Started(Origin),
    StartRefused(Origin, ObservationRejection),
    Stopped(Origin),
    Cancelled(Origin),
    CancelRefused(Origin, ObservationRejection),
    /// The owner asks for its one cancellation.
    Ask,
    Hail,
    Retire,
}

const SIGNALS: [Signal; 20] = [
    Signal::Started(Origin::Own),
    Signal::Started(Origin::Elder),
    Signal::Started(Origin::Younger),
    Signal::StartRefused(Origin::Own, ObservationRejection::IdAlreadyBound),
    Signal::StartRefused(Origin::Own, ObservationRejection::NotObserved),
    Signal::StartRefused(Origin::Elder, ObservationRejection::IdAlreadyBound),
    Signal::StartRefused(Origin::Younger, ObservationRejection::IdAlreadyBound),
    Signal::Stopped(Origin::Own),
    Signal::Stopped(Origin::Elder),
    Signal::Stopped(Origin::Younger),
    Signal::Cancelled(Origin::Own),
    Signal::Cancelled(Origin::Elder),
    Signal::Cancelled(Origin::Younger),
    Signal::CancelRefused(Origin::Own, ObservationRejection::NotObserved),
    Signal::CancelRefused(Origin::Own, ObservationRejection::IdAlreadyBound),
    Signal::CancelRefused(Origin::Elder, ObservationRejection::NotObserved),
    Signal::CancelRefused(Origin::Younger, ObservationRejection::NotObserved),
    Signal::Ask,
    Signal::Hail,
    Signal::Retire,
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Watch {
    Awaiting,
    Live,
    Refused,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Withdrawal {
    Unasked,
    Asked,
    Refused,
    Done,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Subject {
    Running,
    Ended,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Admitted {
    Taken,
    Returned,
}

/// Three independent answers about one watch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct WatchModel {
    watch: Watch,
    withdrawal: Withdrawal,
    subject: Subject,
}

impl WatchModel {
    const AWAITING: Self = Self {
        watch: Watch::Awaiting,
        withdrawal: Withdrawal::Unasked,
        subject: Subject::Running,
    };

    fn report(&mut self, signal: Signal) -> Admitted {
        let current = *self;
        match (signal, current.watch, current.withdrawal, current.subject) {
            (Signal::Started(Origin::Own), Watch::Awaiting, _, _) => self.watch = Watch::Live,
            (
                Signal::StartRefused(Origin::Own, ObservationRejection::IdAlreadyBound),
                Watch::Awaiting,
                _,
                _,
            ) => self.watch = Watch::Refused,
            (
                Signal::Stopped(Origin::Own),
                Watch::Live,
                Withdrawal::Unasked | Withdrawal::Asked | Withdrawal::Refused,
                Subject::Running,
            ) => self.subject = Subject::Ended,
            (Signal::Cancelled(Origin::Own), _, Withdrawal::Asked, Subject::Running) => {
                self.withdrawal = Withdrawal::Done;
            }
            (
                Signal::CancelRefused(Origin::Own, ObservationRejection::NotObserved),
                _,
                Withdrawal::Asked,
                _,
            ) => self.withdrawal = Withdrawal::Refused,
            _ => return Admitted::Returned,
        }
        Admitted::Taken
    }

    /// The one grant becomes a cancellation while it is live, unasked, and the subject runs.
    fn ask(&mut self) -> Admitted {
        let granted = Self {
            watch: Watch::Live,
            ..Self::AWAITING
        };
        if *self != granted {
            return Admitted::Returned;
        }
        self.withdrawal = Withdrawal::Asked;
        Admitted::Taken
    }

    const fn observation(self) -> TerminationObservation {
        match (self.watch, self.withdrawal, self.subject) {
            (Watch::Awaiting, _, _) => TerminationObservation::Requested,
            (Watch::Refused, _, _) => TerminationObservation::Rejected {
                operation: ObservationOperation::Start,
                reason: ObservationRejection::IdAlreadyBound,
            },
            (Watch::Live, _, Subject::Ended) => TerminationObservation::Observed,
            (Watch::Live, Withdrawal::Done, Subject::Running) => TerminationObservation::Cancelled,
            (Watch::Live, _, Subject::Running) => TerminationObservation::Observing,
        }
    }
}

/// What the runtime holds after the monitor emitted its request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Registrar {
    /// The watch was registered, so the runtime can hand out an authority.
    Granted,
    /// The watch was not registered, so the runtime still holds the request.
    Holding,
}

struct Watchtower {
    monitor: EstablishedTerminationMonitor<Lookout, Letters>,
    model: WatchModel,
    own: Option<Relationship>,
    request: Option<ObserveEstablished<Letters>>,
    authority: Option<ObservationAuthority<Letters>>,
    withdrawal: Option<CancelObservation<Letters>>,
    elders: Vec<ObserveEstablished<Letters>>,
    epitaphs: Vec<(Fate, Instant)>,
    dawn: Instant,
    hour: u64,
}

fn fate(hour: u64) -> Fate {
    match hour % 3 {
        0 => Ok(Exit::Normal),
        1 => Err(Crash::Panicked),
        _ => Ok(Exit::LinkDied(Port(hour))),
    }
}

impl Watchtower {
    fn raise(registrar: Registrar, opening: Step<Never, Stopped>, length: usize) -> Self {
        let elders = std::iter::repeat_with(watch_request).take(length).collect();
        let lookout = Lookout {
            opening: opening.clone(),
            epitaphs: Vec::new(),
        };
        let mut monitor =
            EstablishedTerminationMonitor::established(lookout, watch_request(), mourn);
        let early = monitor.take_cancellation();
        assert!(early.is_none(), "an unissued watch has no authority");
        let begun = initialize(&mut monitor).unwrap_or_else(|_| panic!("the lookout initializes"));
        assert_eq!(begun.become_, opening);
        let SendLayer { owned, inner } = begun.sends;
        let [request]: [ObserveEstablished<Letters>; 1] = owned
            .into_requests()
            .try_into()
            .unwrap_or_else(|_| panic!("initialization emits the one request"));
        assert_eq!(request.id(), ObservationId(7));
        assert_eq!(mail(inner), [(Port(700), letter(0))]);
        let repeated =
            initialize(&mut monitor).unwrap_or_else(|_| panic!("the lookout initializes"));
        assert!(
            repeated.sends.owned.is_empty(),
            "the request was emitted twice"
        );
        let (own, request, authority) = match registrar {
            Registrar::Granted => {
                let authority = ObservationAuthority::issued(request);
                let own = authority.relationship().clone();
                (Some(own), None, Some(authority))
            }
            Registrar::Holding => (None, Some(request), None),
        };
        Self {
            monitor,
            model: WatchModel::AWAITING,
            own,
            request,
            authority,
            withdrawal: None,
            elders,
            epitaphs: Vec::new(),
            dawn: Instant::now(),
            hour: 0,
        }
    }

    fn stranger(&mut self, origin: Origin) -> ObserveEstablished<Letters> {
        match origin {
            Origin::Elder => self
                .elders
                .pop()
                .expect("one elder per signal was authored"),
            Origin::Own | Origin::Younger => watch_request(),
        }
    }

    fn relationship(&mut self, origin: Origin) -> Option<Relationship> {
        match origin {
            Origin::Own => self.own.clone(),
            Origin::Elder | Origin::Younger => {
                Some(ObservationAuthority::issued(self.stranger(origin)).into_relationship())
            }
        }
    }

    /// Author the report if the runtime can own it now. Authorities and requests are linear, so
    /// the runtime cannot send one that the monitor already holds.
    fn report(&mut self, signal: Signal) -> Option<EstablishedObservation<Letters>> {
        Some(match signal {
            Signal::Started(Origin::Own) => {
                EstablishedObservation::started(match self.authority.take() {
                    Some(authority) => authority,
                    None => self.withdrawal.take()?.into_authority(),
                })
            }
            Signal::Started(origin) => {
                EstablishedObservation::started(ObservationAuthority::issued(self.stranger(origin)))
            }
            Signal::StartRefused(Origin::Own, reason) => {
                EstablishedObservation::observe_rejected(self.request.take()?, reason)
            }
            Signal::StartRefused(origin, reason) => {
                EstablishedObservation::observe_rejected(self.stranger(origin), reason)
            }
            Signal::Stopped(origin) => EstablishedObservation::stopped(
                self.relationship(origin)?,
                fate(self.hour),
                self.dawn + Duration::from_secs(self.hour),
            ),
            Signal::Cancelled(origin) => EstablishedObservation::Cancelled {
                relationship: self.relationship(origin)?,
            },
            Signal::CancelRefused(Origin::Own, reason) => {
                EstablishedObservation::cancel_rejected(self.withdrawal.take()?, reason)
            }
            Signal::CancelRefused(origin, reason) => EstablishedObservation::cancel_rejected(
                CancelObservation::new(ObservationAuthority::issued(self.stranger(origin))),
                reason,
            ),
            Signal::Ask | Signal::Hail | Signal::Retire => return None,
        })
    }

    /// Take back a refused report and check that it is the one that was sent.
    fn returned(&mut self, signal: Signal, report: EstablishedObservation<Letters>) {
        assert_eq!(report.id(), ObservationId(7));
        match (signal, report) {
            (Signal::Started(origin), EstablishedObservation::Started { authority }) => {
                self.recognize(origin, authority.relationship());
                if origin == Origin::Own {
                    self.authority = Some(authority);
                }
            }
            (
                Signal::StartRefused(origin, sent),
                EstablishedObservation::ObserveRejected { request, reason },
            ) => {
                assert_eq!(reason, sent);
                if origin == Origin::Own {
                    self.request = Some(request);
                }
            }
            (
                Signal::Stopped(origin),
                EstablishedObservation::Stopped {
                    relationship,
                    outcome,
                    at,
                },
            ) => {
                self.recognize(origin, &relationship);
                assert_eq!(outcome, fate(self.hour));
                assert_eq!(at, self.dawn + Duration::from_secs(self.hour));
            }
            (Signal::Cancelled(origin), EstablishedObservation::Cancelled { relationship }) => {
                self.recognize(origin, &relationship);
            }
            (
                Signal::CancelRefused(origin, sent),
                EstablishedObservation::CancelRejected { request, reason },
            ) => {
                assert_eq!(reason, sent);
                self.recognize(origin, request.relationship());
                if origin == Origin::Own {
                    self.withdrawal = Some(request);
                }
            }
            (sent, _) => panic!("{sent:?} came back as a different report"),
        }
    }

    fn recognize(&self, origin: Origin, relationship: &Relationship) {
        match origin {
            Origin::Own => assert!(self.own.as_ref() == Some(relationship)),
            Origin::Elder | Origin::Younger => assert!(self.own.as_ref() != Some(relationship)),
        }
    }

    fn witness(&mut self, signal: Signal) {
        self.hour += 1;
        match signal {
            Signal::Ask => {
                let admitted = self.model.ask();
                match self.monitor.take_cancellation() {
                    Some(request) => {
                        assert_eq!(admitted, Admitted::Taken);
                        assert_eq!(request.id(), ObservationId(7));
                        self.recognize(Origin::Own, request.relationship());
                        self.withdrawal = Some(request);
                    }
                    None => assert_eq!(admitted, Admitted::Returned),
                }
            }
            Signal::Hail | Signal::Retire => {
                let (call, expected, verdict) = match signal {
                    Signal::Hail => (
                        Call::Hail(self.hour),
                        vec![(Port(700 + self.hour), letter(self.hour))],
                        Step::Continue,
                    ),
                    _ => (Call::Retire, Vec::new(), Step::Stop(Stopped)),
                };
                let event = EventLayer::Inner(User::user(Port(1), call));
                let acted = delegate_transition(&mut self.monitor, event)
                    .unwrap_or_else(|_| panic!("the owner keeps its own protocol"));
                assert!(acted.sends.owned.is_empty());
                assert_eq!(acted.become_, verdict);
                assert_eq!(mail(acted.sends.inner), expected);
            }
            _ => {
                let Some(report) = self.report(signal) else {
                    return;
                };
                let before = self.model;
                let admitted = self.model.report(signal);
                let acted = delegate_transition(&mut self.monitor, EventLayer::Owned(report));
                match acted {
                    Ok(acted) => {
                        assert_eq!(admitted, Admitted::Taken, "{signal:?} while {before:?}");
                        self.reacted(signal, acted);
                    }
                    Err(TerminationMonitorError::UnexpectedReport {
                        observation,
                        report,
                    }) => {
                        assert_eq!(admitted, Admitted::Returned, "{signal:?} while {before:?}");
                        assert_eq!(observation, before.observation());
                        self.returned(signal, report);
                    }
                    Err(TerminationMonitorError::Inner(never)) => match never {},
                }
            }
        }
        assert_eq!(self.monitor.observation(), self.model.observation());
    }

    fn reacted(
        &mut self,
        signal: Signal,
        acted: Actions<
            Port,
            Never,
            SendLayer<InterpreterRequests<ObserveEstablished<Letters>>, Vec<Delivery<Letters>>>,
            NoBirths,
        >,
    ) {
        assert!(acted.sends.owned.is_empty());
        let (expected, verdict) = match signal {
            Signal::Stopped(_) => {
                let outcome = fate(self.hour);
                let verdict = match &outcome {
                    Ok(_) => Step::Continue,
                    Err(_) => Step::Stop(Stopped),
                };
                self.epitaphs
                    .push((outcome, self.dawn + Duration::from_secs(self.hour)));
                let count = self.epitaphs.len() as u64;
                (vec![(Port(700 + count), letter(count))], verdict)
            }
            _ => (Vec::new(), Step::Continue),
        };
        assert_eq!(mail(acted.sends.inner), expected);
        assert_eq!(acted.become_, verdict);
    }

    /// Retire the monitor. A refused request is the only obligation that it still owns.
    fn strike(self) {
        let (lookout, target) = self.monitor.into_parts();
        assert_eq!(lookout.epitaphs, self.epitaphs);
        assert!(lookout.epitaphs.len() <= 1);
        let target = match target.into_rejected_observe() {
            Ok((request, reason)) => {
                assert_eq!(self.model.watch, Watch::Refused);
                assert_eq!(reason, ObservationRejection::IdAlreadyBound);
                let (id, recipient) = request.into_inputs();
                assert_eq!(id, ObservationId(7));
                assert_eq!(recipient.address(), Port(berth(7).port));
                return;
            }
            Err(target) => target,
        };
        assert_ne!(self.model.watch, Watch::Refused);
        match target.into_rejected_cancel() {
            Ok((request, reason)) => {
                assert_eq!(self.model.withdrawal, Withdrawal::Refused);
                assert_eq!(reason, ObservationRejection::NotObserved);
                assert!(self.own.as_ref() == Some(request.relationship()));
            }
            Err(_) => assert_ne!(self.model.withdrawal, Withdrawal::Refused),
        }
    }
}

fn mail(deliveries: Vec<Delivery<Letters>>) -> Vec<(Port, String)> {
    deliveries
        .into_iter()
        .map(|delivery| (delivery.to.address(), delivery.message))
        .collect()
}

/// The shortest signals that lead to each distinct phase of a watch.
const WATCH_PHASES: [&[Signal]; 9] = {
    const START: Signal = Signal::Started(Origin::Own);
    const END: Signal = Signal::Stopped(Origin::Own);
    const KEEP: Signal = Signal::CancelRefused(Origin::Own, ObservationRejection::NotObserved);
    [
        &[],
        &[START],
        &[START, END],
        &[START, Signal::Ask],
        &[START, Signal::Ask, Signal::Cancelled(Origin::Own)],
        &[START, Signal::Ask, KEEP],
        &[START, Signal::Ask, END],
        &[START, Signal::Ask, END, KEEP],
        &[START, Signal::Ask, KEEP, END],
    ]
};

/// Each phase meets each sequence of three signals, which includes every forged origin, every
/// duplicate, and an owner that stops before or during the watch.
#[test]
fn the_monitor_accepts_only_its_own_reports_in_every_phase() {
    for path in WATCH_PHASES {
        for first in SIGNALS {
            for second in SIGNALS {
                for third in SIGNALS {
                    let mut tower =
                        Watchtower::raise(Registrar::Granted, Step::Continue, path.len() + 3);
                    for signal in path.iter().copied().chain([first, second, third]) {
                        tower.witness(signal);
                    }
                    tower.strike();
                }
            }
        }
    }
}

/// A runtime that never registered the watch can only refuse it, once, with the matching reason.
#[test]
fn a_refused_watch_returns_its_original_request() {
    for first in SIGNALS {
        for second in SIGNALS {
            for third in SIGNALS {
                let mut tower = Watchtower::raise(Registrar::Holding, Step::Continue, 3);
                for signal in [first, second, third] {
                    tower.witness(signal);
                }
                tower.strike();
            }
        }
    }
}

/// The owner stops in its own initialization. Its request and its verdict are both emitted, and
/// reports that were already under way still meet the same rules.
#[test]
fn an_owner_that_stops_at_birth_still_settles_its_watch() {
    for registrar in [Registrar::Granted, Registrar::Holding] {
        for first in SIGNALS {
            for second in SIGNALS {
                let mut tower = Watchtower::raise(registrar, Step::Stop(Stopped), 2);
                tower.witness(first);
                tower.witness(second);
                tower.strike();
            }
        }
    }
}

proptest! {
    #[test]
    fn long_report_sequences_agree_with_the_watch_model(
        registrar in prop_oneof![Just(Registrar::Granted), Just(Registrar::Holding)],
        signals in prop::collection::vec(prop::sample::select(&SIGNALS[..]), 0..40),
    ) {
        let mut tower = Watchtower::raise(registrar, Step::Continue, signals.len());
        for signal in signals {
            tower.witness(signal);
        }
        tower.strike();
    }
}

// ---------------------------------------------------------------------------------------------
// Pools: creation identity and concrete reply routes
// ---------------------------------------------------------------------------------------------

/// One job. It is not `Clone`, so each return is the original.
#[derive(Debug, Eq, PartialEq)]
struct Load(u64);

/// The result that a porter reports for one load.
#[derive(Debug, Eq, PartialEq)]
struct Stowed(u64);

struct Porter;

impl Protocol for Porter {
    type Addr = Port;
    type Msg = Assignment<Load>;
}

impl BehaviorBase for Porter {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for Porter {
    type Protocol = Self;
    type Event = User<Port, Assignment<Load>>;
    type Sends = InterpreterRequests<ReportToParent<Completion<Stowed>>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let result = Stowed(event.message.payload().0);
        Ok(Actions::cont().with_send(event.message.complete(result)))
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Dock {
    North,
    South,
    /// Never declared to any pool.
    Annex,
}

type PorterPlan = Result<WorkerSubmission<Porter>, Never>;
type PorterBirth = CreateChild<Port, StopOnShutdown<Porter>>;
type Queue = FifoPool<Dock, Porter, Never, Infallible, Load, Stowed>;
type Exchange = KeyedPool<Dock, Porter, Never, fn(&u64) -> Dock, Infallible, u64, Load, Stowed>;
type QueueCustomer = MessageProtocol<Port, FifoOutcome<Dock, Load, Stowed>>;
type KeyedCustomer = MessageProtocol<Port, KeyedOutcome<u64, Dock, Load, Stowed>>;
type Bindings = BindingReply<Port, u64, Dock>;

fn hire(_: &Dock) -> PorterPlan {
    Ok(WorkerSubmission::new(Porter))
}

const fn dock_for(key: &u64) -> Dock {
    match *key % 2 {
        0 => Dock::North,
        _ => Dock::South,
    }
}

fn only<Item>(items: impl IntoIterator<Item = Item>) -> Item {
    let mut items = items.into_iter();
    let item = items
        .next()
        .expect("exactly one value was expected, got none");
    let extra = items.count();
    assert_eq!(extra, 0, "exactly one value was expected");
    item
}

fn answered<T>(future: impl Future<Output = T>) -> T {
    match poll_once(future) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("nothing here waits"),
    }
}

/// The settlement row of one worker that its host installed at its own berth.
fn arrived<C>(id: CreationId, kind: CreationKind) -> SettledItem<RoutedCreation<Port, C>, Birth<C>>
where
    C: Behavior<Protocol: Protocol<Addr = Port>>,
{
    SettledItem::Attempted(ItemSettlement::Accepted(committed(id, kind)))
}

/// Interprets one assignment by keeping the exact delivery.
struct Foreman {
    delivery: Option<EstablishedDelivery<Porter>>,
}

impl InterpretItem<EstablishedDelivery<Porter>, (), Here> for Foreman {
    async fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<EstablishedDelivery<Porter>>,
        received: &'a mut Option<Reply<EstablishedDelivery<Porter>>>,
    ) where
        EstablishedDelivery<Porter>: 'a,
    {
        self.delivery = input.take();
        *received = Some(ItemSettlement::Accepted(()));
    }
}

type AssignmentReply = ActionItemResult<AssignWorker<Porter, Load>>;

/// Deliver one assignment. Returns its receipt, the worker's port, and the work.
fn assign(request: AssignWorker<Porter, Load>) -> (AssignmentReply, Port, Assignment<Load>) {
    let mut foreman = Foreman { delivery: None };
    let mut progress = Some(InterpretationProgress::Original(request));
    answered(AssignWorker::<Porter, Load>::settle::<_, (), Here>(
        &mut progress,
        &mut foreman,
    ));
    let Some(InterpretationProgress::Completed(Interpretation::Complete(settlement))) = progress
    else {
        panic!("an admitted assignment settles");
    };
    let Some(EstablishedDelivery { to, message }) = foreman.delivery else {
        panic!("the assignment reached its worker");
    };
    (SettledItem::Attempted(settlement), to.address(), message)
}

fn staff() -> OrderedRoles<Dock> {
    OrderedRoles::new(Dock::North, [Dock::South]).unwrap_or_else(|_| panic!("two distinct docks"))
}

/// A queue whose workers are requested and not yet settled.
fn vacant_queue(roles: OrderedRoles<Dock>) -> (Active<Queue>, Vec<PorterBirth>) {
    let begun = queue::new(
        hire,
        roles,
        queue::Config {
            startup: StartupLimit::new(2).expect("two startups"),
            recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(8),
            dwell: None,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("the factory hires a porter for each dock"))
    .initialize()
    .unwrap_or_else(|_| panic!("the queue initializes"));
    (begun.behavior, begun.actions.creates.into_iter().collect())
}

type Arrivals =
    Vec<SettledItem<RoutedCreation<Port, StopOnShutdown<Porter>>, Birth<StopOnShutdown<Porter>>>>;

/// What the queue did with one creation settlement.
#[derive(Debug, Eq, PartialEq)]
struct Reception {
    initializations: usize,
    diagnostics: usize,
}

fn settle_births(pool: &mut Active<Queue>, arrivals: Arrivals) -> Reception {
    let settlement = CreationSettlement::Settled(arrivals.into_iter().collect());
    let acted = pool
        .transition(FifoEvent::WorkerCreationsSettled(CreationsSettled::new(
            settlement,
        )))
        .unwrap_or_else(|_| panic!("a settlement never fails the queue"));
    assert!(acted.creates.is_empty());
    assert!(acted.sends.customer_outcomes.is_empty());
    Reception {
        initializations: acted.sends.worker_initializations.len(),
        diagnostics: acted.sends.diagnostics.len(),
    }
}

/// A settlement that names a child twice, out of order, of another creator, of another kind, or
/// not at all changes nothing. The complete input becomes one diagnostic and the true settlement
/// is still accepted afterwards, once.
#[test]
fn a_mismatched_creation_settlement_leaves_the_true_one_acceptable() {
    let arrival =
        |serial: u64| arrived::<StopOnShutdown<Porter>>(creation(serial), CreationKind::Birth);
    let usurper = |serial: u64, of: u64| {
        arrived::<StopOnShutdown<Porter>>(
            creation(serial),
            CreateChild::<Port, _>::replacement(creation(serial), creation(of), Porter).kind(),
        )
    };
    let mismatches: Vec<(&str, Arrivals)> = vec![
        ("empty", vec![]),
        ("duplicate", vec![arrival(0), arrival(0)]),
        (
            "duplicate of the last",
            vec![arrival(0), arrival(1), arrival(1)],
        ),
        ("reversed", vec![arrival(1), arrival(0)]),
        ("unknown", vec![arrival(9)]),
        ("known then unknown", vec![arrival(0), arrival(9)]),
        ("unknown then known", vec![arrival(9), arrival(0)]),
        ("wrong kind", vec![usurper(0, 1), arrival(1)]),
        ("wrong kind at the end", vec![arrival(0), usurper(1, 0)]),
    ];
    for (name, mismatch) in mismatches {
        let (mut pool, creations) = vacant_queue(staff());
        let ids: Vec<_> = creations.iter().map(CreateChild::id).collect();
        assert_eq!(ids, [creation(0), creation(1)]);
        let reception = settle_births(&mut pool, mismatch);
        assert_eq!(
            reception,
            Reception {
                initializations: 0,
                diagnostics: 1,
            },
            "{name}"
        );
        let reception = settle_births(&mut pool, vec![arrival(0), arrival(1)]);
        assert_eq!(
            reception,
            Reception {
                initializations: 2,
                diagnostics: 0,
            },
            "the true settlement after {name}"
        );
        let reception = settle_births(&mut pool, vec![arrival(0), arrival(1)]);
        assert_eq!(
            reception,
            Reception {
                initializations: 0,
                diagnostics: 1,
            },
            "the replayed settlement after {name}"
        );
    }
}

/// Within one batch, each child settles on its own row. A row that did not establish its child
/// never counts as established, and never costs the other child its place.
#[test]
fn a_partial_batch_settles_each_child_on_its_own_row() {
    for failed in 0..2_usize {
        for outcome in [Row::Refused(0), Row::Broken(0), Row::Untouched(0)] {
            let (mut pool, creations) = vacant_queue(staff());
            let arrivals = creations
                .into_iter()
                .enumerate()
                .map(|(position, child)| {
                    if position != failed {
                        return arrived(child.id(), child.kind());
                    }
                    let item = RoutedCreation::new(child, 3);
                    match outcome {
                        Row::Untouched(_) => SettledItem::Unattempted(item),
                        Row::Refused(_) => SettledItem::Attempted(ItemSettlement::Rejected {
                            item,
                            reason: CreationRejection::EnvironmentFailed,
                        }),
                        _ => SettledItem::Attempted(ItemSettlement::Corrupt {
                            item,
                            fault: InterpreterFault::CorruptTraversal,
                        }),
                    }
                })
                .collect();
            let reception = settle_births(&mut pool, arrivals);
            assert_eq!(reception.initializations, 1, "{outcome:?} at {failed}");
            assert_eq!(reception.diagnostics, 1, "{outcome:?} at {failed}");
        }
    }
}

/// Bring one requested porter to readiness and return the id of its creation.
macro_rules! ready {
    ($pool:expr, $event:ident, $creation:expr) => {{
        let creation: PorterBirth = $creation;
        let id = creation.id();
        let birth =
            CreationSettlement::Settled([arrived(id, creation.kind())].into_iter().collect());
        let born = $pool
            .transition($event::WorkerCreationsSettled(CreationsSettled::new(birth)))
            .unwrap_or_else(|_| panic!("a true birth is accepted"));
        let initialization = only(born.sends.worker_initializations.into_requests());
        let ready = $pool
            .transition($event::WorkerInitialization(
                initialization.resolve(WorkerInitializationOutcome::Ready),
            ))
            .unwrap_or_else(|_| panic!("an initialization report is accepted"));
        assert!(ready.sends.diagnostics.is_empty());
        id
    }};
}

/// Settle and finish one assignment. Returns the worker, the load, and the next turn.
macro_rules! finish {
    ($pool:expr, $event:ident, $work:expr) => {{
        let (worker, work): (CreationId, Assignment<Load>) = $work;
        let load = work.payload().0;
        let report = work.complete(Stowed(load)).into_inner();
        let acted = $pool
            .transition($event::WorkerCompleted(ChildReport::new(
                worker,
                report,
                Instant::now(),
            )))
            .unwrap_or_else(|_| panic!("a completion is accepted"));
        assert!(acted.sends.diagnostics.is_empty());
        acted
    }};
}

/// Settle one assignment request and find its worker by the port that received it.
macro_rules! deliver_work {
    ($pool:expr, $event:ident, $request:expr) => {{
        let (reply, port, work) = assign($request);
        let settled = $pool
            .transition($event::AssignmentSettled(reply))
            .unwrap_or_else(|_| panic!("an assignment receipt is accepted"));
        assert!(settled.sends.diagnostics.is_empty());
        (port, work)
    }};
}

fn exact_customer<P: Protocol<Addr = Port>>(delivery: CustomerDelivery<P>) -> (Port, P::Msg) {
    match delivery {
        CustomerDelivery::Established { delivery }
        | CustomerDelivery::RejectedEstablished { delivery, .. } => {
            (delivery.to.address(), delivery.message)
        }
        CustomerDelivery::Logical { .. } | CustomerDelivery::RejectedLogical { .. } => {
            panic!("an exact customer is answered at its exact endpoint")
        }
    }
}

fn answer<P: Protocol<Addr = Port>>(
    delivery: EstablishedDelivery<P>,
    recipient: &EstablishedRecipient<P>,
) -> P::Msg {
    assert!(
        delivery.to == *recipient,
        "the reply went to another endpoint"
    );
    delivery.message
}

// --- FIFO interruption & shutdown custody --------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Shift {
    /// The one worker finishes what it holds and takes the next load.
    Finish,
    /// The active worker exits mid-turn without silent re-execution.
    WorkerStop,
    /// Pool shutdown closes admission and drains remaining custody.
    Shutdown,
}

const SHIFTS: [Shift; 3] = [Shift::Finish, Shift::WorkerStop, Shift::Shutdown];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fortune {
    Waiting,
    Held,
    Gone,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum YardGate {
    Open,
    Closed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PorterPresence {
    Active,
    Departed,
}

struct Yard {
    pool: Active<Queue>,
    worker: CreationId,
    jobs: Vec<JobId>,
    held: Option<Assignment<Load>>,
    gate: YardGate,
}

impl Yard {
    /// Three loads, of which the one worker holds the first.
    fn open() -> Self {
        let roles =
            OrderedRoles::new(Dock::North, []).unwrap_or_else(|_| panic!("one dock is unique"));
        let (mut pool, creations) = vacant_queue(roles);
        let worker = ready!(pool, FifoEvent, only(creations));
        let mut yard = Self {
            pool,
            worker,
            jobs: Vec::new(),
            held: None,
            gate: YardGate::Open,
        };
        for load in 0..3 {
            let acted = yard
                .pool
                .receive(
                    Port(1),
                    FifoCommand::submit(
                        SubmissionId::new(70 + load),
                        Load(load),
                        exact::<QueueCustomer>(load),
                        Admission::at(Instant::now()),
                    ),
                )
                .unwrap_or_else(|_| panic!("the queue accepts a load"));
            let EstablishedDelivery { to, message } = only(acted.sends.customer_outcomes);
            assert_eq!(to, exact(load));
            let (submission, job) = message
                .into_accepted()
                .unwrap_or_else(|_| panic!("the backlog has room"));
            assert_eq!(submission, SubmissionId::new(70 + load));
            yard.jobs.push(job);
            let assigned = acted.sends.worker_assignments.into_items();
            assert_eq!(assigned.len(), usize::from(load == 0));
            yard.hold(assigned);
        }
        yard
    }

    fn hold(&mut self, requests: Vec<AssignWorker<Porter, Load>>) {
        for request in requests {
            let (port, work) = deliver_work!(self.pool, FifoEvent, request);
            assert_eq!(port, Port(berth(creation_serial(self.worker)).port));
            let displaced = self.held.replace(work);
            assert!(displaced.is_none(), "one worker holds one load");
        }
    }

    fn stop_worker(
        &mut self,
    ) -> (
        Vec<(Port, JobId, AssignedReturnReason)>,
        Vec<(Port, JobId, Load, QueuedReturnReason)>,
    ) {
        self.held = None;
        let acted = self
            .pool
            .on(ChildStopped::new(
                self.worker,
                Ok(Exit::Normal),
                Instant::now(),
            ))
            .unwrap_or_else(|_| panic!("worker stop settles"));
        assert!(acted.sends.worker_assignments.is_empty());
        let mut failed = Vec::new();
        let mut returned = Vec::new();
        for EstablishedDelivery { to, message } in acted.sends.customer_outcomes {
            match message.into_assigned_failed() {
                Ok((job, reason)) => failed.push((to.address(), job, reason)),
                Err(other) => {
                    let (job, load, reason) = other
                        .into_returned_queued()
                        .unwrap_or_else(|_| panic!("unassigned loads return queued"));
                    returned.push((to.address(), job, load, reason));
                }
            }
        }
        (failed, returned)
    }

    fn shutdown(
        &mut self,
    ) -> (
        Vec<(Port, JobId, AssignedReturnReason)>,
        Vec<(Port, JobId, Load, QueuedReturnReason)>,
    ) {
        self.gate = YardGate::Closed;
        self.held = None;
        let acted = self
            .pool
            .receive(Port(1), FifoCommand::shutdown())
            .unwrap_or_else(|_| panic!("pool shutdown settles"));
        assert!(acted.sends.worker_assignments.is_empty());
        let mut failed = Vec::new();
        let mut returned = Vec::new();
        for EstablishedDelivery { to, message } in acted.sends.customer_outcomes {
            match message.into_assigned_failed() {
                Ok((job, reason)) => failed.push((to.address(), job, reason)),
                Err(other) => {
                    let (job, load, reason) = other
                        .into_returned_queued()
                        .unwrap_or_else(|_| panic!("waiting loads return queued on shutdown"));
                    returned.push((to.address(), job, load, reason));
                }
            }
        }
        (failed, returned)
    }

    fn finish(&mut self) -> Option<u64> {
        if self.gate == YardGate::Closed {
            return None;
        }
        let work = self.held.take()?;
        let load = work.payload().0;
        let acted = finish!(self.pool, FifoEvent, (self.worker, work));
        let EstablishedDelivery { to, message } = only(acted.sends.customer_outcomes);
        assert_eq!(to, exact(load));
        let (job, result) = message
            .into_completed()
            .unwrap_or_else(|_| panic!("a finished load completes"));
        assert_eq!(job, self.jobs[load as usize]);
        assert_eq!(result, Stowed(load));
        self.hold(acted.sends.worker_assignments.into_items());
        Some(load)
    }
}

/// Each sequence of four completions, worker stops, and shutdowns. Per-pool job
/// correlations carry distinct provenance, held work fails once without silent
/// re-execution, and waiting work returns once to its exact customer.
#[test]
fn fifo_interruption_and_shutdown_conserve_every_load_once() {
    let strangers = Yard::open();
    let sequences = SHIFTS.iter().flat_map(|first| {
        SHIFTS.iter().flat_map(move |second| {
            SHIFTS.iter().flat_map(move |third| {
                SHIFTS
                    .iter()
                    .map(move |last| [*first, *second, *third, *last])
            })
        })
    });
    for sequence in sequences {
        let mut yard = Yard::open();
        for load in 0..3 {
            assert_eq!(strangers.jobs[load].get(), yard.jobs[load].get());
            assert_ne!(strangers.jobs[load], yard.jobs[load]);
        }
        let mut fortunes = [Fortune::Held, Fortune::Waiting, Fortune::Waiting];
        let mut porter = PorterPresence::Active;
        let finish = |yard: &mut Yard, fortunes: &mut [Fortune; 3]| {
            let held = (yard.gate == YardGate::Open)
                .then(|| {
                    fortunes
                        .iter()
                        .position(|fortune| *fortune == Fortune::Held)
                })
                .flatten();
            let finished = yard.finish();
            assert_eq!(finished, held.map(|load| load as u64), "{sequence:?}");
            if let Some(load) = held {
                fortunes[load] = Fortune::Gone;
                if let Some(next) = fortunes.iter().position(|next| *next == Fortune::Waiting) {
                    fortunes[next] = Fortune::Held;
                }
            }
            finished
        };
        for shift in sequence {
            match shift {
                Shift::Finish => {
                    finish(&mut yard, &mut fortunes);
                }
                Shift::WorkerStop => {
                    let (failed, returned) = yard.stop_worker();
                    if porter == PorterPresence::Active && yard.gate == YardGate::Open {
                        porter = PorterPresence::Departed;
                        let expected_failed: Vec<_> = fortunes
                            .iter()
                            .enumerate()
                            .filter(|(_, fortune)| **fortune == Fortune::Held)
                            .map(|(load, _)| {
                                (
                                    Port(berth(load as u64).port),
                                    yard.jobs[load].clone(),
                                    AssignedReturnReason::WorkerStopped,
                                )
                            })
                            .collect();
                        let expected_returned: Vec<_> = fortunes
                            .iter()
                            .enumerate()
                            .filter(|(_, fortune)| **fortune == Fortune::Waiting)
                            .map(|(load, _)| {
                                (
                                    Port(berth(load as u64).port),
                                    yard.jobs[load].clone(),
                                    Load(load as u64),
                                    QueuedReturnReason::NoRecoverableWorkers,
                                )
                            })
                            .collect();
                        assert_eq!(failed, expected_failed, "{sequence:?}");
                        assert_eq!(returned, expected_returned, "{sequence:?}");
                        fortunes = [Fortune::Gone; 3];
                    } else {
                        assert_eq!(failed, [], "{sequence:?}");
                        assert_eq!(returned, [], "{sequence:?}");
                    }
                }
                Shift::Shutdown => {
                    let previous_gate = yard.gate;
                    let (failed, returned) = yard.shutdown();
                    if previous_gate == YardGate::Open {
                        let expected_failed: Vec<_> = fortunes
                            .iter()
                            .enumerate()
                            .filter(|(_, fortune)| **fortune == Fortune::Held)
                            .map(|(load, _)| {
                                (
                                    Port(berth(load as u64).port),
                                    yard.jobs[load].clone(),
                                    AssignedReturnReason::PoolShutdown,
                                )
                            })
                            .collect();
                        let expected_returned: Vec<_> = fortunes
                            .iter()
                            .enumerate()
                            .filter(|(_, fortune)| **fortune == Fortune::Waiting)
                            .map(|(load, _)| {
                                (
                                    Port(berth(load as u64).port),
                                    yard.jobs[load].clone(),
                                    Load(load as u64),
                                    QueuedReturnReason::PoolShutdown,
                                )
                            })
                            .collect();
                        assert_eq!(failed, expected_failed, "{sequence:?}");
                        assert_eq!(returned, expected_returned, "{sequence:?}");
                        fortunes = [Fortune::Gone; 3];
                    } else {
                        assert_eq!(failed, [], "{sequence:?}");
                        assert_eq!(returned, [], "{sequence:?}");
                    }
                }
            }
        }
        while finish(&mut yard, &mut fortunes).is_some() {}
        assert_eq!(fortunes, [Fortune::Gone; 3], "{sequence:?}");
    }
}

// --- Keyed bindings ------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Claim {
    Absent,
    /// The evidence that the key has now, or the latest one it had.
    Latest,
    /// The evidence before that one, if there is any.
    Previous,
    /// Evidence of another pool with the same ordinal.
    Foreign,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Order {
    Submit(u64),
    Unbind(u64, Claim),
    Rebalance(u64, Claim, Dock),
}

/// What one binding command asks for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Change {
    MoveTo(Dock),
    Unbind,
}

/// Evidence as an observer may compare it: its ordinal and its dock.
type Seal = (u64, Dock);

#[derive(Clone, Debug, Eq, PartialEq)]
enum BindingAnswer {
    Bound(Seal),
    Rebalanced { prior: Seal, current: Seal },
    Unchanged(Seal),
    Unbound { key: u64, removed: Seal },
    AlreadyUnbound,
    Rejected(BindingRejection),
}

/// What a claim amounts to, without reading the pool.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Standpoint {
    Accurate,
    Outdated,
}

const BINDINGS: usize = 2;

struct BindingModel {
    bound: BTreeMap<u64, Seal>,
    issued: u64,
}

impl BindingModel {
    fn issue(&mut self, key: u64, dock: Dock) -> Seal {
        self.issued += 1;
        let seal = (self.issued, dock);
        self.bound.insert(key, seal);
        seal
    }

    /// The dock and evidence of an accepted submission, or `None` when no binding is free.
    fn submit(&mut self, key: u64) -> Option<Seal> {
        match self.bound.get(&key) {
            Some(seal) => Some(*seal),
            None if self.bound.len() == BINDINGS => None,
            None => Some(self.issue(
                key,
                if key % 2 == 0 {
                    Dock::North
                } else {
                    Dock::South
                },
            )),
        }
    }

    fn unbind(&mut self, key: u64) -> BindingAnswer {
        match self.bound.remove(&key) {
            Some(removed) => BindingAnswer::Unbound { key, removed },
            None => BindingAnswer::AlreadyUnbound,
        }
    }

    fn rebalance(&mut self, key: u64, dock: Dock) -> BindingAnswer {
        if dock == Dock::Annex {
            return BindingAnswer::Rejected(BindingRejection::UnknownTarget);
        }
        match self.bound.get(&key).copied() {
            Some(seal) if seal.1 == dock => BindingAnswer::Unchanged(seal),
            Some(prior) => BindingAnswer::Rebalanced {
                prior,
                current: self.issue(key, dock),
            },
            None if self.bound.len() == BINDINGS => {
                BindingAnswer::Rejected(BindingRejection::BindingCapacityExhausted)
            }
            None => BindingAnswer::Bound(self.issue(key, dock)),
        }
    }
}

fn open_exchange() -> (Active<Exchange>, BTreeMap<Dock, CreationId>) {
    let begun = router::new(
        hire,
        staff(),
        dock_for as fn(&u64) -> Dock,
        router::Config {
            startup: StartupLimit::new(2).expect("two startups"),
            recovery: PoolRecovery::<Never>::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(64),
            dwell: None,
            bindings: BindingCapacity::new(BINDINGS).expect("two bindings"),
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .unwrap_or_else(|_| panic!("the factory hires a porter for each dock"))
    .initialize()
    .unwrap_or_else(|_| panic!("the exchange initializes"));
    let mut pool = begun.behavior;
    let workers = [Dock::North, Dock::South]
        .into_iter()
        .zip(begun.actions.creates)
        .map(|(dock, birth)| (dock, ready!(pool, KeyedEvent, birth)))
        .collect();
    (pool, workers)
}

/// A job that the exchange accepted and did not finish.
#[derive(Debug, Eq, PartialEq)]
struct Ticket {
    job: JobId,
    seal: Seal,
    customer: Port,
}

struct Counter {
    pool: Active<Exchange>,
    workers: BTreeMap<Dock, CreationId>,
    held: BTreeMap<Dock, Assignment<Load>>,
    tickets: BTreeMap<u64, Ticket>,
    model: BindingModel,
    /// Each evidence that the pool issued, by ordinal.
    evidence: BTreeMap<u64, BindingExpectation>,
    history: BTreeMap<u64, Vec<u64>>,
    foreign: Vec<BindingExpectation>,
    turn: u64,
}

/// The first `length` generations of another pool.
fn foreign_evidence(length: u64) -> Vec<BindingExpectation> {
    let (mut pool, _) = open_exchange();
    let recipient = exact::<MessageProtocol<Port, Bindings>>(1);
    (0..length)
        .map(|turn| {
            let bind = KeyedCommand::rebalance(
                BindingRequestId::new(turn),
                5,
                BindingExpectation::Absent,
                Dock::North,
                recipient.clone(),
            );
            let bound = pool
                .receive(Port(1), bind)
                .unwrap_or_else(|_| panic!("binding always has a reply"));
            let BindingReply::Bound { current, .. } =
                answer(only(bound.sends.binding_replies), &recipient)
            else {
                panic!("the key was vacant");
            };
            assert_eq!(current.generation().get(), turn + 1);
            let evidence = BindingExpectation::Exact(current.generation().clone());
            let unbind = KeyedCommand::unbind(
                BindingRequestId::new(turn),
                5,
                evidence.clone(),
                recipient.clone(),
            );
            let unbound = pool
                .receive(Port(1), unbind)
                .unwrap_or_else(|_| panic!("unbinding always has a reply"));
            let reply = answer(only(unbound.sends.binding_replies), &recipient);
            assert!(matches!(reply, BindingReply::Unbound { key: 5, .. }));
            evidence
        })
        .collect()
}

impl Counter {
    fn open(foreign: &[BindingExpectation]) -> Self {
        let (pool, workers) = open_exchange();
        Self {
            pool,
            workers,
            held: BTreeMap::new(),
            tickets: BTreeMap::new(),
            model: BindingModel {
                bound: BTreeMap::new(),
                issued: 0,
            },
            evidence: BTreeMap::new(),
            history: BTreeMap::new(),
            foreign: foreign.to_vec(),
            turn: 0,
        }
    }

    fn observe(&mut self, key: u64, evidence: &router::BindingEvidence<Dock>) -> Seal {
        let ordinal = evidence.generation().get();
        let issued = BindingExpectation::Exact(evidence.generation().clone());
        let known = self
            .evidence
            .entry(ordinal)
            .or_insert_with(|| issued.clone());
        assert_eq!(*known, issued, "one ordinal names one generation");
        let history = self.history.entry(key).or_default();
        if !history.contains(&ordinal) {
            history.push(ordinal);
        }
        (ordinal, *evidence.role())
    }

    fn expectation(&self, key: u64) -> BindingExpectation {
        match self.model.bound.get(&key) {
            Some((ordinal, _)) => self.evidence[ordinal].clone(),
            None => BindingExpectation::Absent,
        }
    }

    fn claim(&self, key: u64, claim: Claim) -> (BindingExpectation, Standpoint) {
        let history = self.history.get(&key).map_or(&[][..], Vec::as_slice);
        let bound = self.model.bound.get(&key).map(|(ordinal, _)| *ordinal);
        let own = |ordinal: Option<&u64>| match ordinal {
            Some(ordinal) => {
                let standpoint = match bound {
                    Some(bound) if bound == *ordinal => Standpoint::Accurate,
                    _ => Standpoint::Outdated,
                };
                (self.evidence[ordinal].clone(), standpoint)
            }
            None => (self.foreign[0].clone(), Standpoint::Outdated),
        };
        match claim {
            Claim::Absent => (
                BindingExpectation::Absent,
                match bound {
                    None => Standpoint::Accurate,
                    Some(_) => Standpoint::Outdated,
                },
            ),
            Claim::Latest => own(history.last()),
            Claim::Previous => own(history.iter().rev().nth(1)),
            Claim::Foreign => {
                let ordinal = bound.unwrap_or(1);
                let position = usize::try_from(ordinal - 1).expect("a short history");
                let foreign = self.foreign[position].clone();
                let BindingExpectation::Exact(generation) = &foreign else {
                    panic!("foreign evidence is exact");
                };
                assert_eq!(generation.get(), ordinal);
                (foreign, Standpoint::Outdated)
            }
        }
    }

    /// Send one binding command and read its one reply and nothing else.
    fn reply(
        &mut self,
        command: KeyedCommand<Port, u64, Dock, Load, Stowed>,
        recipient: &EstablishedRecipient<MessageProtocol<Port, Bindings>>,
    ) -> Bindings {
        let acted = self
            .pool
            .receive(Port(1), command)
            .unwrap_or_else(|_| panic!("binding management always has a reply"));
        assert!(acted.creates.is_empty());
        assert_eq!(acted.become_, Step::Continue);
        let sends = acted.sends;
        assert!(sends.worker_observations.is_empty());
        assert!(sends.worker_initializations.is_empty());
        assert!(sends.customer_outcomes.is_empty());
        assert!(sends.worker_assignments.is_empty());
        assert!(sends.worker_shutdowns.is_empty());
        assert!(sends.diagnostics.is_empty());
        answer(only(sends.binding_replies), recipient)
    }

    fn manage(&mut self, key: u64, claim: Claim, change: Change) -> BindingAnswer {
        let (expected, standpoint) = self.claim(key, claim);
        let forecast = match (standpoint, change) {
            (Standpoint::Outdated, _) => {
                BindingAnswer::Rejected(BindingRejection::StaleExpectation {
                    actual: self.expectation(key),
                })
            }
            (Standpoint::Accurate, Change::MoveTo(dock)) => self.model.rebalance(key, dock),
            (Standpoint::Accurate, Change::Unbind) => self.model.unbind(key),
        };
        let asked = BindingRequestId::new(300 + self.turn);
        let recipient = exact(300 + self.turn);
        let command = match change {
            Change::MoveTo(dock) => {
                KeyedCommand::rebalance(asked, key, expected.clone(), dock, recipient.clone())
            }
            Change::Unbind => KeyedCommand::unbind(asked, key, expected.clone(), recipient.clone()),
        };
        let mut reply = self.reply(command, &recipient);
        // A returned command is complete: sent again, it has the same answer at the same place.
        for _ in 0..2 {
            let (command, settled) = match reply {
                BindingReply::AlreadyUnbound { command } => {
                    (command, BindingAnswer::AlreadyUnbound)
                }
                BindingReply::Rejected { command, reason } => {
                    (command, BindingAnswer::Rejected(reason))
                }
                BindingReply::Bound { request, current } => {
                    assert_eq!(request, asked);
                    let current = self.observe(key, &current);
                    assert_eq!(BindingAnswer::Bound(current), forecast);
                    return forecast;
                }
                BindingReply::Rebalanced {
                    request,
                    prior,
                    current,
                } => {
                    assert_eq!(request, asked);
                    let prior = self.observe(key, &prior);
                    let current = self.observe(key, &current);
                    assert_eq!(BindingAnswer::Rebalanced { prior, current }, forecast);
                    return forecast;
                }
                BindingReply::Unchanged { request, current } => {
                    assert_eq!(request, asked);
                    let current = self.observe(key, &current);
                    assert_eq!(BindingAnswer::Unchanged(current), forecast);
                    return forecast;
                }
                BindingReply::Unbound {
                    request,
                    key: unbound,
                    removed,
                } => {
                    assert_eq!(request, asked);
                    let removed = self.observe(key, &removed);
                    let settled = BindingAnswer::Unbound {
                        key: unbound,
                        removed,
                    };
                    assert_eq!(settled, forecast);
                    return forecast;
                }
            };
            assert_eq!(settled, forecast);
            assert_eq!(command.request(), asked);
            assert_eq!(*command.key(), key);
            assert_eq!(*command.expectation(), expected);
            reply = self.reply(KeyedCommand::binding(command), &recipient);
        }
        forecast
    }

    fn submit(&mut self, key: u64) -> Option<Seal> {
        let load = self.turn;
        let customer = exact::<KeyedCustomer>(100 + load);
        let port = customer.address();
        let acted = self
            .pool
            .receive(
                Port(1),
                KeyedCommand::submit(
                    SubmissionId::new(load),
                    key,
                    Load(load),
                    customer,
                    Admission::at(Instant::now()),
                ),
            )
            .unwrap_or_else(|_| panic!("a submission always has an outcome"));
        assert!(acted.sends.binding_replies.is_empty());
        assert!(acted.sends.diagnostics.is_empty());
        let (to, outcome) = exact_customer(only(acted.sends.customer_outcomes.into_requests()));
        assert_eq!(to, port);
        let forecast = self.model.submit(key);
        match outcome {
            KeyedOutcome::Accepted {
                submission,
                job,
                binding,
            } => {
                assert_eq!(submission, SubmissionId::new(load));
                let seal = self.observe(key, &binding);
                assert_eq!(Some(seal), forecast);
                let ticket = Ticket {
                    job,
                    seal,
                    customer: port,
                };
                let displaced = self.tickets.insert(load, ticket);
                assert_eq!(displaced, None);
            }
            KeyedOutcome::Rejected {
                submission,
                key: returned,
                payload,
                reason,
            } => {
                assert_eq!(forecast, None);
                assert_eq!(submission, SubmissionId::new(load));
                assert_eq!(returned, key);
                assert_eq!(payload, Load(load));
                assert_eq!(
                    reason,
                    router::KeyedAdmissionRejection::BindingCapacityExhausted
                );
            }
            _ => panic!("a submission is accepted or rejected"),
        }
        self.hold(acted.sends.worker_assignments.into_items());
        forecast
    }

    fn hold(&mut self, requests: Vec<AssignWorker<Porter, Load>>) {
        for request in requests {
            let (port, work) = deliver_work!(self.pool, KeyedEvent, request);
            let (dock, _) = self
                .workers
                .iter()
                .find(|(_, worker)| Port(berth(creation_serial(**worker)).port) == port)
                .expect("an assignment reaches a worker of this pool");
            assert_eq!(self.tickets[&work.payload().0].seal.1, *dock);
            let displaced = self.held.insert(*dock, work);
            assert!(displaced.is_none(), "one worker holds one load");
        }
    }

    /// One worker finishes its load. The customer receives the evidence of its admission.
    fn finish(&mut self, dock: Dock) -> Option<u64> {
        let work = self.held.remove(&dock)?;
        let load = work.payload().0;
        let acted = finish!(self.pool, KeyedEvent, (self.workers[&dock], work));
        assert!(acted.sends.binding_replies.is_empty());
        let (to, outcome) = exact_customer(only(acted.sends.customer_outcomes.into_requests()));
        let KeyedOutcome::Completed {
            job,
            binding,
            worker_result,
        } = outcome
        else {
            panic!("a finished load completes");
        };
        assert_eq!(worker_result, Stowed(load));
        let (ordinal, role) = (binding.generation().get(), *binding.role());
        let completed = Ticket {
            job,
            seal: (ordinal, role),
            customer: to,
        };
        let accepted = self.tickets.remove(&load);
        assert_eq!(accepted, Some(completed));
        self.hold(acted.sends.worker_assignments.into_items());
        Some(load)
    }

    fn follow(&mut self, order: Order) {
        match order {
            Order::Submit(key) => {
                self.submit(key);
            }
            Order::Unbind(key, claim) => {
                self.manage(key, claim, Change::Unbind);
            }
            Order::Rebalance(key, claim, dock) => {
                self.manage(key, claim, Change::MoveTo(dock));
            }
        }
        self.turn += 1;
    }

    /// Finish all accepted work. Nothing accepted may remain without an outcome.
    fn close(mut self) {
        for dock in [Dock::South, Dock::North] {
            while self.finish(dock).is_some() {}
        }
        assert!(self.tickets.is_empty(), "lost loads: {:?}", self.tickets);
    }
}

const KEYS: std::ops::RangeInclusive<u64> = 1..=3;
const CLAIMS: [Claim; 4] = [
    Claim::Absent,
    Claim::Latest,
    Claim::Previous,
    Claim::Foreign,
];
const DOCKS: [Dock; 3] = [Dock::North, Dock::South, Dock::Annex];

fn orders() -> Vec<Order> {
    KEYS.flat_map(|key| {
        let claimed = CLAIMS.into_iter().flat_map(move |claim| {
            DOCKS
                .into_iter()
                .map(move |dock| Order::Rebalance(key, claim, dock))
                .chain([Order::Unbind(key, claim)])
        });
        claimed.chain([Order::Submit(key)])
    })
    .collect()
}

/// Each pair of orders, from an empty table, a partly used one, and a full one that was rebound.
#[test]
fn binding_replies_agree_with_an_ordered_map_from_every_start() {
    let foreign = foreign_evidence(8);
    let orders = orders();
    let starts: [&[Order]; 4] = [
        &[],
        &[Order::Submit(2), Order::Submit(2)],
        &[
            Order::Submit(1),
            Order::Submit(2),
            Order::Rebalance(1, Claim::Latest, Dock::North),
        ],
        &[
            Order::Submit(1),
            Order::Submit(1),
            Order::Unbind(1, Claim::Latest),
        ],
    ];
    for start in starts {
        for first in &orders {
            for second in &orders {
                let mut counter = Counter::open(&foreign);
                for order in start.iter().chain([first, second]) {
                    counter.follow(*order);
                }
                counter.close();
            }
        }
    }
}

proptest! {
    #[test]
    fn long_binding_sequences_agree_with_an_ordered_map(
        sequence in prop::collection::vec(prop::sample::select(orders()), 0..30),
    ) {
        let mut counter = Counter::open(&foreign_evidence(32));
        for order in sequence {
            counter.follow(order);
        }
        counter.close();
    }
}

/// Changing or removing a binding never touches the jobs it already admitted, active or queued.
#[test]
fn rebinding_a_key_leaves_its_active_and_queued_jobs_with_their_old_evidence() {
    let mut counter = Counter::open(&foreign_evidence(1));
    // Load 0 is active at South and load 1 waits behind it.
    for _ in 0..2 {
        let seal = counter.submit(1);
        assert_eq!(seal, Some((1, Dock::South)));
        counter.turn += 1;
    }
    let moved = counter.manage(1, Claim::Latest, Change::MoveTo(Dock::North));
    assert_eq!(
        moved,
        BindingAnswer::Rebalanced {
            prior: (1, Dock::South),
            current: (2, Dock::North),
        }
    );
    counter.turn += 1;
    let removed = counter.manage(1, Claim::Latest, Change::Unbind);
    assert_eq!(
        removed,
        BindingAnswer::Unbound {
            key: 1,
            removed: (2, Dock::North),
        }
    );
    counter.turn += 1;
    let repeated = counter.manage(1, Claim::Absent, Change::Unbind);
    assert_eq!(repeated, BindingAnswer::AlreadyUnbound);
    let unknown = counter.manage(3, Claim::Absent, Change::Unbind);
    assert_eq!(unknown, BindingAnswer::AlreadyUnbound);
    counter.turn += 1;
    // The key is selected again and gets evidence that no earlier command can name.
    let load = counter.turn;
    let again = counter.submit(1);
    assert_eq!(again, Some((3, Dock::South)));
    let stale = counter.manage(1, Claim::Previous, Change::Unbind);
    assert_eq!(
        stale,
        BindingAnswer::Rejected(BindingRejection::StaleExpectation {
            actual: counter.expectation(1),
        })
    );
    for expected in [0, 1, load] {
        let finished = counter.finish(Dock::South);
        assert_eq!(finished, Some(expected));
    }
    counter.close();
}

// ---------------------------------------------------------------------------------------------
// Supervisors: creation identity and concrete reply routes
// ---------------------------------------------------------------------------------------------

type Service = <Skiff as Behavior>::Protocol;
type Proxy = StableProxy<Skiff>;
type ProxyBatch = CreationSettlement<
    Creations<CreateChild<Port, Proxy>>,
    Creations<SettledItem<RoutedCreation<Port, Proxy>, Birth<Proxy>>>,
>;
type Findings = MessageProtocol<Port, FixedDiagnostic<Dock, Skiff, Never>>;
type Roster = FixedSupervisor<Dock, Skiff, Never, EstablishedRecipient<Findings>, Infallible>;
type Journal = MessageProtocol<Port, DynamicLifecycle<u64, Skiff>>;
type Directory = DynamicSupervisor<u64, Skiff, EstablishedRecipient<Journal>, Infallible>;
type Receipts<Reason> = MessageProtocol<
    Port,
    Result<WorkerChangeReceipt<u64>, WorkerChangeRejection<u64, Skiff, Reason>>,
>;

fn open_roster() -> (Active<Roster>, Vec<(CreationId, CreationKind)>) {
    let begun = roster::new(
        |dock: &Dock| -> Result<WorkerSubmission<Skiff>, Never> {
            Ok(WorkerSubmission::new(Skiff::carrying(*dock as u64)))
        },
        staff(),
        roster::Config {
            startup: StartupLimit::new(1).expect("one startup"),
            recovery: Recovery::temporary(),
            failure: FailureReaction::StopSupervisor,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(exact::<Findings>(8)),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("the factory supplies a skiff for each dock"))
    .initialize()
    .unwrap_or_else(|_| panic!("the roster initializes"));
    let births = begun
        .actions
        .creates
        .iter()
        .map(|birth| (birth.id(), birth.kind()))
        .collect();
    (begun.behavior, births)
}

const fn phase(status: &MemberStatus<Service>) -> Option<UnavailablePhase> {
    match status {
        MemberStatus::CreatingProxy => Some(UnavailablePhase::CreatingProxy),
        MemberStatus::WaitingForStartup => Some(UnavailablePhase::WaitingForStartup),
        MemberStatus::AwaitingProxy => Some(UnavailablePhase::AwaitingProxy),
        MemberStatus::Ready { .. } => None,
        MemberStatus::Empty => Some(UnavailablePhase::Empty),
        MemberStatus::Recovering => Some(UnavailablePhase::Recovering),
        MemberStatus::Stopping => Some(UnavailablePhase::Stopping),
        MemberStatus::Retired => Some(UnavailablePhase::Retired),
    }
}

/// Ask for the status and for each capability. Each answer has one reply, on its own lane, at
/// the endpoint that asked, and the two kinds of answer agree.
fn survey(roster: &mut Active<Roster>, expected: [UnavailablePhase; 2], asker: u64) {
    let recipient = exact(asker);
    let acted = roster
        .receive(Port(1), FixedCommand::status(recipient.clone()))
        .unwrap_or_else(|_| panic!("a status request always has a reply"));
    assert!(acted.sends.capability_replies.is_empty());
    assert!(acted.sends.proxy_operations.is_empty());
    assert!(acted.sends.diagnostics.is_empty());
    assert!(acted.creates.is_empty());
    let FixedSnapshot { members } = answer(only(acted.sends.status_replies), &recipient);
    let members: Vec<_> = members.iter().map(phase).collect();
    assert_eq!(members, expected.map(Some));

    for (offset, dock) in (1..).zip(DOCKS) {
        let recipient = exact(asker + offset);
        let acted = roster
            .receive(Port(1), FixedCommand::capability(dock, recipient.clone()))
            .unwrap_or_else(|_| panic!("a capability request always has a reply"));
        assert!(acted.sends.status_replies.is_empty());
        assert!(acted.sends.proxy_operations.is_empty());
        assert!(acted.sends.diagnostics.is_empty());
        let reply = answer(only(acted.sends.capability_replies), &recipient);
        match (dock, reply) {
            (Dock::Annex, CapabilityResult::UnknownRole { submitted }) => {
                assert_eq!(submitted, Dock::Annex);
            }
            (Dock::North, CapabilityResult::Unavailable { role, phase }) => {
                assert_eq!((role, phase), (Dock::North, expected[0]));
            }
            (Dock::South, CapabilityResult::Unavailable { role, phase }) => {
                assert_eq!((role, phase), (Dock::South, expected[1]));
            }
            (asked, _) => panic!("{asked:?} has another answer"),
        }
    }
}

fn arrivals<C>(
    births: impl IntoIterator<Item = (CreationId, CreationKind)>,
) -> CreationsSettled<Port, C>
where
    C: Behavior<Protocol: Protocol<Addr = Port>>,
{
    CreationsSettled::new(CreationSettlement::Settled(
        births
            .into_iter()
            .map(|(id, kind)| arrived(id, kind))
            .collect(),
    ))
}

/// The identities in one returned proxy batch, in order.
fn identities(batch: &ProxyBatch) -> Vec<(CreationId, CreationKind)> {
    match batch {
        CreationSettlement::Settled(births) => births
            .iter()
            .map(|birth| match birth {
                SettledItem::Attempted(ItemSettlement::Accepted(
                    ChildCreationOutcome::Established(child),
                )) => (child.id(), child.kind()),
                _ => panic!("each authored row was established"),
            })
            .collect(),
        CreationSettlement::Rejected { creations, .. }
        | CreationSettlement::Corrupt { creations, .. } => creations
            .iter()
            .map(|birth| (birth.id(), birth.kind()))
            .collect(),
    }
}

/// A roster's management replies before and after its proxies exist, with mismatched birth
/// batches returned whole in between.
#[test]
fn a_fixed_roster_answers_each_caller_and_returns_mismatched_births() {
    let birth = CreationKind::Birth;
    let usurper = CreationKind::replacement(creation(0));
    let mismatches = [
        vec![],
        vec![(creation(0), birth)],
        vec![(creation(0), birth), (creation(0), birth)],
        vec![(creation(1), birth), (creation(0), birth)],
        vec![(creation(0), birth), (creation(9), birth)],
        vec![(creation(0), birth), (creation(1), usurper)],
        vec![
            (creation(0), birth),
            (creation(1), birth),
            (creation(1), birth),
        ],
    ];
    for mismatch in mismatches {
        let (mut roster, births) = open_roster();
        assert_eq!(births, [(creation(0), birth), (creation(1), birth)]);
        survey(&mut roster, [UnavailablePhase::CreatingProxy; 2], 10);

        let refused = roster
            .transition(FixedSupervisorEvent::ProxyCreationsSettled(arrivals(
                mismatch.clone(),
            )))
            .unwrap_or_else(|_| panic!("a routed diagnostic keeps the roster running"));
        assert!(refused.sends.proxy_operations.is_empty());
        assert_eq!(refused.become_, Step::Continue);
        let DiagnosticAction::Deliver { route, diagnostic } =
            only(refused.sends.diagnostics.into_requests())
        else {
            panic!("the configured route receives each diagnostic");
        };
        assert!(route == exact(8));
        let FixedDiagnostic::UnexpectedInput {
            input: FixedSupervisorEvent::ProxyCreationsSettled(returned),
        } = diagnostic
        else {
            panic!("{mismatch:?} is diagnosed as the input that it is");
        };
        let returned = returned.into_settlement();
        assert_eq!(identities(&returned), mismatch);
        survey(&mut roster, [UnavailablePhase::CreatingProxy; 2], 20);

        let opened = roster
            .transition(FixedSupervisorEvent::ProxyCreationsSettled(arrivals(
                births,
            )))
            .unwrap_or_else(|_| panic!("the true batch is accepted after {mismatch:?}"));
        assert_eq!(opened.sends.proxy_operations.len(), 1);
        survey(
            &mut roster,
            [
                UnavailablePhase::AwaitingProxy,
                UnavailablePhase::WaitingForStartup,
            ],
            30,
        );
    }
}

fn open_directory() -> Active<Directory> {
    directory::new(directory::Config {
        entries: EntryCapacity::new(2).expect("two entries"),
        startup: StartupLimit::new(1).expect("one startup"),
        exit: UnexpectedExit::KeepEmpty,
        shutdown: ActorDrainPolicy::WaitForActorGraph,
        lifecycle: exact::<Journal>(9),
        diagnostics: DiagnosticDisposition::terminate(),
    })
    .initialize()
    .unwrap_or_else(|_| panic!("the directory initializes"))
    .behavior
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Errand {
    Start(u64),
    Replace(u64),
    Stop(u64),
    Query(u64),
    Cancel(u64),
}

/// One entry whose proxy is not established yet.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Entry {
    Creating { skiff: u64 },
    Stopping,
    Cancelling,
}

/// Every reply lane of one management turn, with the skiffs that came back in it.
#[derive(Debug, Eq, PartialEq)]
enum DirectoryAnswer {
    Started,
    StartRefused(StartRejection, u64),
    ReplaceRefused(ReplaceRejection, u64),
    Stopped(u64),
    StopRefused(StopRejection<u64>),
    Absent(u64),
    Present(u64, Entry),
    Returned(u64),
    AlreadyCancelled,
    Stale,
}

struct Registry {
    directory: Active<Directory>,
    model: BTreeMap<u64, Entry>,
    authorities: BTreeMap<u64, CancelAuthority<u64>>,
    turn: u64,
}

fn submission(serial: u64) -> WorkerSubmission<Skiff> {
    WorkerSubmission::new(Skiff::carrying(serial))
}

/// Count the replies of one turn by lane: start, replace, stop, query, cancel.
macro_rules! reply_lanes {
    ($sends:expr) => {
        [
            $sends.start_replies.len(),
            $sends.replace_replies.len(),
            $sends.stop_replies.len(),
            $sends.query_replies.len(),
            $sends.cancel_replies.len(),
        ]
    };
}

impl Registry {
    fn open() -> Self {
        Self {
            directory: open_directory(),
            model: BTreeMap::new(),
            authorities: BTreeMap::new(),
            turn: 0,
        }
    }

    fn forecast(&mut self, errand: Errand) -> DirectoryAnswer {
        let skiff = self.turn;
        match errand {
            Errand::Start(key) if self.model.contains_key(&key) => {
                DirectoryAnswer::StartRefused(StartRejection::AlreadyExists, skiff)
            }
            Errand::Start(_) if self.model.len() == 2 => {
                DirectoryAnswer::StartRefused(StartRejection::AtCapacity, skiff)
            }
            Errand::Start(key) => {
                self.model.insert(key, Entry::Creating { skiff });
                DirectoryAnswer::Started
            }
            Errand::Replace(key) => DirectoryAnswer::ReplaceRefused(
                match self.model.get(&key) {
                    None => ReplaceRejection::Unknown,
                    Some(_) => ReplaceRejection::Unavailable,
                },
                skiff,
            ),
            Errand::Stop(key) => match self.model.get(&key) {
                None => DirectoryAnswer::StopRefused(StopRejection::Unknown { key }),
                Some(Entry::Creating { .. }) => {
                    self.model.insert(key, Entry::Stopping);
                    DirectoryAnswer::Stopped(key)
                }
                Some(Entry::Stopping) => {
                    DirectoryAnswer::StopRefused(StopRejection::AlreadyStopping { key })
                }
                Some(Entry::Cancelling) => {
                    DirectoryAnswer::StopRefused(StopRejection::Unavailable { key })
                }
            },
            Errand::Query(key) => match self.model.get(&key) {
                None => DirectoryAnswer::Absent(key),
                Some(entry) => DirectoryAnswer::Present(key, *entry),
            },
            Errand::Cancel(key) => match self.model.get(&key).copied() {
                Some(Entry::Creating { skiff }) => {
                    self.model.insert(key, Entry::Cancelling);
                    DirectoryAnswer::Returned(skiff)
                }
                Some(Entry::Cancelling) => DirectoryAnswer::AlreadyCancelled,
                Some(Entry::Stopping) | None => DirectoryAnswer::Stale,
            },
        }
    }

    fn run(&mut self, errand: Errand) {
        // Only an accepted start hands out an authority, and it is linear.
        let authority = match errand {
            Errand::Cancel(key) => match self.authorities.remove(&key) {
                Some(authority) => Some(authority),
                None => return,
            },
            _ => None,
        };
        let forecast = self.forecast(errand);
        let asker = 200 + self.turn;
        let (command, lanes) = match (errand, authority) {
            (Errand::Cancel(_), Some(authority)) => (
                DynamicCommand::Cancel {
                    authority,
                    reply_to: exact(asker),
                },
                [0, 0, 0, 0, 1],
            ),
            (Errand::Start(key), _) => (
                DynamicCommand::Start {
                    key,
                    submission: submission(self.turn),
                    reply_to: exact(asker),
                },
                [1, 0, 0, 0, 0],
            ),
            (Errand::Replace(key), _) => (
                DynamicCommand::Replace {
                    key,
                    submission: submission(self.turn),
                    reply_to: exact(asker),
                },
                [0, 1, 0, 0, 0],
            ),
            (Errand::Stop(key), _) => (
                DynamicCommand::Stop {
                    key,
                    reply_to: exact(asker),
                },
                [0, 0, 1, 0, 0],
            ),
            (Errand::Query(key), _) => (
                DynamicCommand::Query {
                    key,
                    reply_to: exact(asker),
                },
                [0, 0, 0, 1, 0],
            ),
            (Errand::Cancel(_), None) => panic!("a cancellation has its authority"),
        };
        let acted = self
            .directory
            .receive(Port(1), command)
            .unwrap_or_else(|_| panic!("directory management always has a reply"));
        let sends = acted.sends;
        assert_eq!(reply_lanes!(sends), lanes, "{errand:?}");
        assert!(sends.diagnostics.is_empty());
        assert!(sends.proxy_operations.is_empty());
        let births = usize::from(forecast == DirectoryAnswer::Started);
        assert_eq!(acted.creates.len(), births);

        let mut answers = Vec::new();
        for delivery in sends.start_replies {
            answers.push(
                match answer(delivery, &exact::<Receipts<StartRejection>>(asker)) {
                    Ok(WorkerChangeReceipt { key, cancel }) => {
                        assert_eq!(errand, Errand::Start(key));
                        assert_eq!(*cancel.key(), key);
                        self.authorities.insert(key, cancel);
                        DirectoryAnswer::Started
                    }
                    Err(WorkerChangeRejection {
                        key,
                        submission: returned,
                        reason,
                    }) => {
                        assert_eq!(errand, Errand::Start(key));
                        assert_eq!(returned, submission(self.turn));
                        DirectoryAnswer::StartRefused(reason, self.turn)
                    }
                },
            );
        }
        for delivery in sends.replace_replies {
            answers.push(
                match answer(delivery, &exact::<Receipts<ReplaceRejection>>(asker)) {
                    Ok(_) => panic!("no entry is available for replacement"),
                    Err(WorkerChangeRejection {
                        key,
                        submission: returned,
                        reason,
                    }) => {
                        assert_eq!(errand, Errand::Replace(key));
                        assert_eq!(returned, submission(self.turn));
                        DirectoryAnswer::ReplaceRefused(reason, self.turn)
                    }
                },
            );
        }
        for delivery in sends.stop_replies {
            answers.push(match answer(delivery, &exact(asker)) {
                Ok(key) => DirectoryAnswer::Stopped(key),
                Err(refused) => DirectoryAnswer::StopRefused(refused),
            });
        }
        for delivery in sends.query_replies {
            answers.push(match answer(delivery, &exact(asker)) {
                QueryReply::Unknown { key } => DirectoryAnswer::Absent(key),
                QueryReply::Known { key, status } => {
                    let entry = match status {
                        DynamicStatus::CreatingProxy => match self.model.get(&key) {
                            Some(Entry::Creating { skiff }) => Entry::Creating { skiff: *skiff },
                            other => panic!("{key} is creating, and the model has {other:?}"),
                        },
                        DynamicStatus::Stopping => Entry::Stopping,
                        DynamicStatus::Cancelling => Entry::Cancelling,
                        _ => panic!("no proxy was established"),
                    };
                    DirectoryAnswer::Present(key, entry)
                }
            });
        }
        for delivery in sends.cancel_replies {
            let (authority, settled) = match answer(delivery, &exact(asker)) {
                CancellationReceipt::Returned {
                    authority,
                    submission: returned,
                } => {
                    let DirectoryAnswer::Returned(skiff) = forecast else {
                        panic!("{errand:?} returned a submission, not {forecast:?}");
                    };
                    assert_eq!(returned, submission(skiff));
                    (authority, DirectoryAnswer::Returned(skiff))
                }
                CancellationReceipt::Cancelled { authority } => {
                    (authority, DirectoryAnswer::AlreadyCancelled)
                }
                CancellationReceipt::Stale { authority } => (authority, DirectoryAnswer::Stale),
                CancellationReceipt::Pending { .. }
                | CancellationReceipt::Committed { .. }
                | CancellationReceipt::Draining { .. } => panic!("no proxy was established"),
            };
            assert_eq!(errand, Errand::Cancel(*authority.key()));
            self.authorities.insert(*authority.key(), authority);
            answers.push(settled);
        }
        assert_eq!(answers, [forecast], "{errand:?}");
        self.turn += 1;
    }
}

/// Each sequence of four commands over three keys and two places. A command has one reply, at
/// the endpoint that asked, and a refused or cancelled submission is the one that was sent.
#[test]
fn directory_replies_agree_with_an_ordered_map() {
    let errands: Vec<_> = KEYS
        .flat_map(|key| {
            [
                Errand::Start(key),
                Errand::Replace(key),
                Errand::Stop(key),
                Errand::Query(key),
                Errand::Cancel(key),
            ]
        })
        .collect();
    for first in &errands {
        for second in &errands {
            for third in &errands {
                for last in &errands {
                    let mut registry = Registry::open();
                    for errand in [first, second, third, last] {
                        registry.run(*errand);
                    }
                    for key in KEYS {
                        registry.run(Errand::Query(key));
                    }
                }
            }
        }
    }
}

/// A directory settles one proxy at a time and by its correlation. Any other batch comes back
/// whole, the entry still waits, and the true settlement is accepted once.
#[test]
fn a_directory_returns_births_it_did_not_request() {
    fn refused(
        directory: &mut Active<Directory>,
        batch: CreationsSettled<Port, Proxy>,
    ) -> ProxyBatch {
        match directory.transition(DynamicSupervisorEvent::ProxyCreationsSettled(batch)) {
            Err(DynamicSupervisorEvent::ProxyCreationsSettled(batch)) => batch.into_settlement(),
            Err(_) => panic!("the directory returned another input"),
            Ok(_) => panic!("the directory accepted a foreign batch"),
        }
    }

    let birth = CreationKind::Birth;
    let mut registry = Registry::open();
    registry.run(Errand::Start(2));
    registry.run(Errand::Start(1));
    for mismatch in [
        vec![],
        vec![(creation(9), birth)],
        vec![(creation(0), birth), (creation(1), birth)],
        vec![(creation(0), birth), (creation(0), birth)],
    ] {
        let returned = refused(&mut registry.directory, arrivals(mismatch.clone()));
        assert_eq!(identities(&returned), mismatch);
        for key in KEYS {
            registry.run(Errand::Query(key));
        }
    }

    // Births arrive in the opposite order to their requests.
    for (arriving, key, expected) in [(1, 1, 1), (0, 2, 0)] {
        let accepted = registry
            .directory
            .transition(DynamicSupervisorEvent::ProxyCreationsSettled(arrivals([(
                creation(arriving),
                birth,
            )])))
            .unwrap_or_else(|_| panic!("the requested birth is accepted"));
        assert_eq!(accepted.sends.proxy_operations.len(), expected);
        let recipient = exact(key);
        let queried = registry
            .directory
            .receive(
                Port(1),
                DynamicCommand::Query {
                    key,
                    reply_to: recipient.clone(),
                },
            )
            .unwrap_or_else(|_| panic!("a query always has a reply"));
        let QueryReply::Known { key: known, status } =
            answer(only(queried.sends.query_replies), &recipient)
        else {
            panic!("{key} was started");
        };
        assert_eq!(known, key);
        match expected {
            1 => assert!(matches!(status, DynamicStatus::AwaitingProxy)),
            _ => assert!(matches!(status, DynamicStatus::WaitingForStartup)),
        }
        let replayed = refused(
            &mut registry.directory,
            arrivals([(creation(arriving), birth)]),
        );
        assert_eq!(identities(&replayed), [(creation(arriving), birth)]);
    }
}
