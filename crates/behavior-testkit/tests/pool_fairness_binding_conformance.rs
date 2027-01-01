//! Independent conformance suite for pool fairness, queue dwell, direct-worker recovery, key
//! binding, and the unsealed customer, reply, lifecycle and diagnostic sinks.
//!
//! Every expectation is computed from the published contract by a model that shares no code and
//! no representation with the production pools:
//!
//! - [`QueueLaw`] is one admission-ordered line, one list of flows that wait, and one row of
//!   hands. It knows no slot index, no linked map and no deadline set.
//! - [`RosterLaw`] is one standing per berth and one shared yard, walked through every recovery
//!   ending the two pools publish.
//! - [`LedgerLaw`] is an ordered map of keys, a counter, and a list of keys in the order they
//!   fell idle.
//!
//! Both pools are driven through one [`Pier`] so that the same law judges `FifoPool` and
//! `KeyedPool`. Every lifecycle notice travels through [`Gazette`], every diagnostic through
//! [`Logbook`]: the pools under test never use a built-in route for either.
//!
//! The last part reads the sinks themselves. A [`Clerk`] interprets the whole product of a
//! turn and stops at every place in it, once by a fault and once by leaving a request
//! untaken; [`halted_everywhere`] then requires every request of the turn to be taken once or
//! returned whole, in the order the product publishes. The turns come from both pools with a
//! [`Courier`] for a customer, from both supervisors and the hub answering through affine
//! [`Slip`]s, and the built-in routes are held to the same contract beside them.
//!
//! One case reads no pool at all. [`the_pool_documents_name_no_retired_contract`] reads the
//! documents that state the contract of both pools, and fails for as long as they still name
//! the retry-on-interruption policy or FIFO cancellation, which neither pool has.

mod installed_control;

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::ops::ControlFlow;
use std::pin::pin;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use behavior_actors::diagnostic::{
    DiagnosticAccepted, DiagnosticAction, DiagnosticDisposition, DiagnosticRoute,
};
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::queue::{
    self, AdmissionRejection, AssignedReturnReason, FifoCommand, FifoEvent, FifoOutcome,
    FifoOutcomeKind, FifoPool, QueuedReturnReason,
};
use behavior_actors::pool::router::{
    self, BindingCapacity, BindingCommand, BindingEvidence, BindingExpectation, BindingGeneration,
    BindingRejection, BindingReply, BindingRequestId, KeyRetentionPolicy, KeyedAdmissionRejection,
    KeyedAssignedReturnReason, KeyedCommand, KeyedEvent, KeyedOutcome, KeyedPool,
    KeyedQueuedReturnReason,
};
use behavior_actors::pool::{
    Admission, AssignWorker, Assignment, BacklogCapacity, Completion, CustomerDelivery,
    CustomerSink, FlowId, JobId, PoolFailureReaction, PoolLifecycle, PoolLifecycleEvent,
    PoolRecovery, QueueDwell, RecoveryPolicy, SubmissionId,
};
use behavior_actors::proxy::StableProxy;
use behavior_actors::supervisor::directory::{
    self, CancellationReceipt, DynamicCommand, DynamicLifecycle, DynamicSupervisor, EntryCapacity,
    UnexpectedExit,
};
use behavior_actors::supervisor::roster::{
    self, CapabilityResult, FailureReaction, FixedCommand, FixedLifecycle, FixedLifecycleEvent,
    FixedSupervisor, Recovery,
};
use behavior_actors::worker::{
    InitializeWorker, OrderedRoles, PrepareWorkers, RestartLimit, RestartRelease,
    StartingWorkerPreparation, StartupLimit, WorkerInitializationOutcome,
    WorkerInitializationReport, WorkerPreparation, WorkerPreparationStarted, WorkerSource,
    WorkerSubmission,
};
use behavior_actors::{
    Activate as _, Active, ChildStopped, Crash, EstablishedShutdownResolved, Exit, LifecycleRoute,
    ObserveChild, PubSub, PubSubLimits, PubSubMessage, PubSubOutcome, Publication, ReplyChannel,
    ReplyRoute, ReplySink, ScheduleAfter, ScheduleAfterRejection, ShutdownEstablished, ShutdownId,
    StopOnShutdown, TimerElapsed, TimerGeneration, TimerId, TimerScheduled,
};
use behavior_core::{
    ActionItem, ActionItemResult, Actions, ActiveTurn, Address, Behavior, BehaviorActed,
    BehaviorBase, Births, ChildCreationOutcome, ChildHead, ChildReport, CommittedChild,
    CreateChild, CreationId, CreationRejection, CreationSequence, CreationSettlement,
    CreationsSettled, Delivery, EndpointAddress, EstablishedActor, EstablishedDelivery,
    EstablishedRecipient, ExactDeliveryReason, Here, InterpretItem, InterpretSends, Interpretation,
    InterpretationProgress, InterpreterFault, InterpreterRequest, InterpreterRequests,
    ItemSettlement, MessageProtocol, Never, NoBirthProtocols, NoBirths, NoReturnToEmitter,
    OwnedItem, Protocol, Recipient, ReportToParent, RoutedCreation, SendSettlements, SettledItem,
    Step, User,
};
use installed_control::InstalledControl;
use proptest::prelude::*;

// ---------------------------------------------------------------------------------------------
// Quays, crews and cargo
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct Quay(u64);

impl Address for Quay {
    type Nonce = u64;
}

/// One exact endpoint. A customer moors at its ticket, a crew above [`CREW_MOORINGS`].
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Mooring(u64);

const CREW_MOORINGS: u64 = 40_000;

impl EndpointAddress for Quay {
    type Established<P>
        = Mooring
    where
        P: Protocol<Addr = Self>;

    type Installed<B>
        = InstalledControl<B, Mooring>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(installed: &Self::Installed<B>) -> Mooring
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>,
    {
        *installed.endpoint()
    }

    fn address<P>(mooring: &Mooring) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        Self(mooring.0)
    }
}

/// One job. It carries the ticket of its submission, so a swapped payload is visible.
#[derive(Clone, Debug, Eq, PartialEq)]
struct Cargo(u64);

/// What a crew reports for one stowed cargo.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Stowed(u64);

/// One declared role.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct Berth(u8);

struct Stevedore;

impl Protocol for Stevedore {
    type Addr = Quay;
    type Msg = Assignment<Cargo>;
}

impl BehaviorBase for Stevedore {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for Stevedore {
    type Protocol = Self;
    type Event = User<Quay, Assignment<Cargo>>;
    type Sends = InterpreterRequests<ReportToParent<Completion<Stowed>>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let stowed = Stowed(event.message.payload().0);
        Ok(Actions::cont().with_send(event.message.complete(stowed)))
    }
}

/// The one source of replacement crews.
struct Shipyard;

#[derive(Debug, Eq, PartialEq)]
enum Unseaworthy {
    Leaking,
}

#[derive(Debug, Eq, PartialEq)]
enum YardClosed {
    Strike,
}

impl WorkerSource<Berth, Stevedore> for Shipyard {
    type WorkerRejection = Unseaworthy;
    type SourceRejection = YardClosed;
}

type Crew = StopOnShutdown<Stevedore>;
type Hiring = CreateChild<Quay, Crew>;
type Hired = CreationsSettled<Quay, Crew>;
type Work = AssignWorker<Stevedore, Cargo>;
type Induction = InitializeWorker<Stevedore>;
type Refit = PrepareWorkers<Shipyard, Berth, Stevedore>;
type Refitted = WorkerPreparation<Shipyard, Berth, Stevedore>;

// ---------------------------------------------------------------------------------------------
// The unsealed lifecycle and diagnostic routes every pool under test publishes through
// ---------------------------------------------------------------------------------------------

/// A lifecycle route outside the crate. It posts each notice as one interpreter request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Gazette(u64);

#[derive(Debug, Eq, PartialEq)]
struct Bulletin<Notice> {
    channel: u64,
    notice: Notice,
}

impl<Notice> InterpreterRequest for Bulletin<Notice> {
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

impl<Notice: Send> OwnedItem for Bulletin<Notice> {
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
}

impl<Notice, A> LifecycleRoute<Notice, A> for Gazette {
    type Sends = InterpreterRequests<Bulletin<Notice>>;

    fn publish(self, message: Notice) -> Self::Sends {
        InterpreterRequests::one(Bulletin {
            channel: self.0,
            notice: message,
        })
    }
}

/// A diagnostic route outside the crate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Logbook(u64);

impl<Diagnostic> DiagnosticRoute<Diagnostic> for Logbook {
    type Rejection = Never;
    type LogicalProtocols = NoBirthProtocols;
}

const GAZETTE: Gazette = Gazette(61);
const LOGBOOK: Logbook = Logbook(67);

/// What one lifecycle notice said, in the vocabulary of this suite.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Herald {
    Readmitted { berth: u8, round: u32 },
    Returned { berth: u8, round: u32 },
    Retired { berth: u8 },
    Evicted { generation: u64 },
}

fn herald(bulletin: Bulletin<PoolLifecycle<Berth>>) -> Herald {
    assert_eq!(bulletin.channel, GAZETTE.0, "a notice left its route");
    heralded(&bulletin.notice)
}

fn heralded(notice: &PoolLifecycle<Berth>) -> Herald {
    match notice.event() {
        PoolLifecycleEvent::RestartAdmitted { role, recovery } => Herald::Readmitted {
            berth: role.0,
            round: recovery.get(),
        },
        PoolLifecycleEvent::Restarted { role, recovery } => Herald::Returned {
            berth: role.0,
            round: recovery.get(),
        },
        PoolLifecycleEvent::RoleRetired { role } => Herald::Retired { berth: role.0 },
        PoolLifecycleEvent::BindingEvicted { generation } => Herald::Evicted {
            generation: generation.get(),
        },
    }
}

/// Count the diagnostics of one turn. Each must travel the chosen route.
fn logged<Diagnostic>(entries: Vec<DiagnosticAction<Logbook, Diagnostic>>) -> usize {
    for entry in &entries {
        match entry {
            DiagnosticAction::Deliver { route, .. } => {
                assert_eq!(*route, LOGBOOK, "a diagnostic left its route");
            }
            DiagnosticAction::Terminal { .. } => panic!("a routed diagnostic became terminal"),
        }
    }
    entries.len()
}

// ---------------------------------------------------------------------------------------------
// One turn of either pool, and the inputs both pools share
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Course {
    Underway,
    Ended,
}

/// Every lane of one turn, read once.
struct Turn<Outcome, Reply> {
    outcomes: Vec<(Mooring, Outcome)>,
    replies: Vec<Reply>,
    work: Vec<Work>,
    hirings: Vec<Hiring>,
    watches: usize,
    inductions: Vec<Induction>,
    refits: Vec<Refit>,
    schedules: Vec<ScheduleAfter>,
    dismissals: Vec<ShutdownId>,
    heralds: Vec<Herald>,
    complaints: usize,
    course: Course,
}

/// The lanes of a turn that carry no customer outcome and no binding reply.
#[derive(Debug, Eq, PartialEq)]
struct Wake {
    work: usize,
    hirings: usize,
    watches: usize,
    inductions: usize,
    refits: usize,
    schedules: usize,
    dismissals: usize,
    heralds: Vec<Herald>,
    complaints: usize,
    course: Course,
}

impl Wake {
    const fn still() -> Self {
        Self {
            work: 0,
            hirings: 0,
            watches: 0,
            inductions: 0,
            refits: 0,
            schedules: 0,
            dismissals: 0,
            heralds: Vec::new(),
            complaints: 0,
            course: Course::Underway,
        }
    }

    const fn complaining(complaints: usize) -> Self {
        let mut wake = Self::still();
        wake.complaints = complaints;
        wake
    }
}

impl<Outcome, Reply> Turn<Outcome, Reply> {
    fn wake(&self) -> Wake {
        Wake {
            work: self.work.len(),
            hirings: self.hirings.len(),
            watches: self.watches,
            inductions: self.inductions.len(),
            refits: self.refits.len(),
            schedules: self.schedules.len(),
            dismissals: self.dismissals.len(),
            heralds: self.heralds.clone(),
            complaints: self.complaints,
            course: self.course,
        }
    }

    /// A turn that spoke to no customer and answered no binding command.
    fn silent(&self) -> Wake {
        assert!(self.outcomes.is_empty(), "a silent turn told a customer");
        assert!(self.replies.is_empty(), "a silent turn answered a command");
        self.wake()
    }
}

/// The inputs a runtime returns to either pool.
enum Signal {
    Hired(Hired),
    Inducted(WorkerInitializationReport<Stevedore>),
    Stopped(ChildStopped<Quay>),
    Finished(ChildReport<Completion<Stowed>>),
    Delivered(ActionItemResult<Work>),
    RefitStarted(ActionItemResult<Refit>),
    RefitReturned(Refitted),
    Scheduled(ActionItemResult<ScheduleAfter>),
    Elapsed(TimerElapsed),
    Dismissed(EstablishedShutdownResolved<Stevedore>),
}

/// One pool, whichever it is.
trait Pier: Sized {
    type Outcome;
    type Reply;

    /// Open the pool with one first crew requested for each of `berths`.
    fn launch(
        berths: u8,
        recovery: PoolRecovery<Shipyard>,
        drain: ActorDrainPolicy,
    ) -> (Self, Vec<Hiring>);
    /// Open the pool likewise, inducting at most `together` crews at once.
    fn launch_inducting(berths: u8, together: usize) -> (Self, Vec<Hiring>);
    fn signal(&mut self, signal: Signal) -> Turn<Self::Outcome, Self::Reply>;
    fn close(&mut self) -> Turn<Self::Outcome, Self::Reply>;
}

const fn course<Phase, Ending>(step: &Step<Phase, Ending>) -> Course {
    match step {
        Step::Continue => Course::Underway,
        Step::Goto(_) | Step::Stop(_) => Course::Ended,
    }
}

fn crew_mooring(crew: CreationId) -> Mooring {
    Mooring(CREW_MOORINGS + crew.get())
}

/// The settlement row of one crew that its host established at its own mooring.
fn boarded(hiring: Hiring) -> Hired {
    let (crew, _, kind) = hiring.into_parts();
    CreationsSettled::new(CreationSettlement::Settled(
        [SettledItem::Attempted(ItemSettlement::Accepted(
            ChildCreationOutcome::<Crew, ChildHead>::Established(CommittedChild::new(
                crew,
                kind,
                EstablishedActor::issued(InstalledControl::new(crew_mooring(crew))),
            )),
        ))]
        .into_iter()
        .collect(),
    ))
}

/// The settlement row of one crew that its host refused to establish.
fn turned_back(hiring: Hiring) -> Hired {
    CreationsSettled::new(CreationSettlement::Settled(
        [SettledItem::Attempted(ItemSettlement::Rejected {
            item: RoutedCreation::new(hiring, 3),
            reason: CreationRejection::EnvironmentFailed,
        })]
        .into_iter()
        .collect(),
    ))
}

fn only<Item>(items: impl IntoIterator<Item = Item>) -> Item {
    let mut items = items.into_iter();
    let Some(item) = items.next() else {
        panic!("exactly one value was expected, got none");
    };
    let extra = items.count();
    assert_eq!(extra, 0, "exactly one value was expected");
    item
}

fn answered<T>(attempt: impl Future<Output = T>) -> T {
    let attempt = pin!(attempt);
    match attempt.poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("no host of this suite waits"),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Gangway {
    Lowered,
    Raised,
}

/// Interprets one assignment: keeps the exact delivery, or returns it from a closed endpoint.
struct Foreman {
    gangway: Gangway,
    kept: Option<EstablishedDelivery<Stevedore>>,
}

type Handover = ItemSettlement<EstablishedDelivery<Stevedore>, (), ExactDeliveryReason, Never>;

impl InterpretItem<EstablishedDelivery<Stevedore>, (), Here> for Foreman {
    async fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<EstablishedDelivery<Stevedore>>,
        received: &'a mut Option<Handover>,
    ) where
        EstablishedDelivery<Stevedore>: 'a,
    {
        let Some(delivery) = input.take() else {
            return;
        };
        *received = Some(match self.gangway {
            Gangway::Lowered => {
                self.kept = Some(delivery);
                ItemSettlement::Accepted(())
            }
            Gangway::Raised => ItemSettlement::Rejected {
                item: delivery,
                reason: ExactDeliveryReason::ClosedRecipient,
            },
        });
    }
}

/// Offer one assignment to its crew. Returns the settlement owed to the pool, and the crew's
/// mooring with the work it now holds when the gangway was lowered.
fn offer(
    work: Work,
    gangway: Gangway,
) -> (ActionItemResult<Work>, Option<(Mooring, Assignment<Cargo>)>) {
    let mut foreman = Foreman {
        gangway,
        kept: None,
    };
    let mut progress = Some(InterpretationProgress::Original(work));
    answered(Work::settle::<_, (), Here>(&mut progress, &mut foreman));
    let Some(InterpretationProgress::Completed(Interpretation::Complete(settlement))) = progress
    else {
        panic!("an offered assignment settles");
    };
    let held = foreman.kept.map(|EstablishedDelivery { to, message }| {
        let Quay(mooring) = to.address();
        (Mooring(mooring), message)
    });
    (SettledItem::Attempted(settlement), held)
}

// ---------------------------------------------------------------------------------------------
// What a customer was told, in the vocabulary of this suite
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TurnedAway {
    NoCrew,
    LineFull,
    LedgerFull,
    NoSuchBerth,
    BerthGone,
    Closing,
    Elsewhere,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Unserved {
    Overdue,
    Closing,
    NoCrew,
    BerthGone,
    Elsewhere,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Abandoned {
    CrewGone,
    Closing,
    Contradicted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Verdict {
    Admitted,
    TurnedAway(TurnedAway),
    Stowed { berth: u8 },
    Unserved(Unserved),
    Abandoned { berth: u8, cause: Abandoned },
    HandedBack { berth: u8, cause: Abandoned },
}

/// One verdict reaching the customer of one ticket.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Word {
    ticket: u64,
    verdict: Verdict,
}

const fn word(ticket: u64, verdict: Verdict) -> Word {
    Word { ticket, verdict }
}

/// Which ticket each accepted job belongs to, and every word its customer received.
#[derive(Default)]
struct Registry {
    jobs: Vec<(JobId, u64)>,
    told: BTreeMap<u64, Vec<Verdict>>,
}

impl Registry {
    fn enrol(&mut self, job: JobId, ticket: u64) {
        let twins = self
            .jobs
            .iter()
            .filter(|(enrolled, _)| *enrolled == job)
            .count();
        assert_eq!(twins, 0, "one job was accepted twice");
        self.jobs.push((job, ticket));
    }

    fn ticket(&self, job: &JobId) -> u64 {
        let found = self.jobs.iter().find(|(enrolled, _)| enrolled == job);
        let Some((_, ticket)) = found else {
            panic!("an outcome names a job no customer was told about");
        };
        *ticket
    }

    fn record(&mut self, spoken: Word, mooring: Mooring) -> Word {
        assert_eq!(
            mooring,
            Mooring(spoken.ticket),
            "a verdict reached another customer"
        );
        self.told
            .entry(spoken.ticket)
            .or_default()
            .push(spoken.verdict);
        spoken
    }

    /// Every ticket heard one refusal, or one admission followed by at most one ending.
    fn audit(&self, custody: Custody) {
        for (ticket, verdicts) in &self.told {
            match verdicts.as_slice() {
                [Verdict::TurnedAway(_)] => {}
                [Verdict::Admitted] => assert_eq!(
                    custody,
                    Custody::Open,
                    "ticket {ticket} was admitted and never ended"
                ),
                [Verdict::Admitted, ending] => assert!(
                    !matches!(ending, Verdict::Admitted | Verdict::TurnedAway(_)),
                    "ticket {ticket} was admitted and then heard {ending:?}"
                ),
                other => panic!("ticket {ticket} heard {other:?}"),
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Custody {
    /// The pool may still hold admitted work.
    Open,
    /// The pool stopped: every admitted ticket must have ended.
    Settled,
}

// ---------------------------------------------------------------------------------------------
// FifoPool as a pier
// ---------------------------------------------------------------------------------------------

type WharfReport = FifoOutcome<Berth, Cargo, Stowed>;
type WharfCustomer = MessageProtocol<Quay, WharfReport>;
type Wharf = FifoPool<Berth, Stevedore, Shipyard, Logbook, Cargo, Stowed, Gazette>;
type WharfTurn = Turn<WharfReport, Never>;

/// One runtime input as the event of a FIFO pool, whoever its customers are.
fn fifo_event<Customer>(
    signal: Signal,
) -> FifoEvent<Berth, Stevedore, Cargo, Stowed, ActionItemResult<Refit>, Refitted, Customer> {
    match signal {
        Signal::Hired(settled) => FifoEvent::WorkerCreationsSettled(settled),
        Signal::Inducted(report) => FifoEvent::WorkerInitialization(report),
        Signal::Stopped(stopped) => FifoEvent::WorkerStopped(stopped),
        Signal::Finished(report) => FifoEvent::WorkerCompleted(report),
        Signal::Delivered(settled) => FifoEvent::AssignmentSettled(settled),
        Signal::RefitStarted(settled) => FifoEvent::WorkerPreparationStarted(settled),
        Signal::RefitReturned(returned) => FifoEvent::WorkerPreparationReturned(returned),
        Signal::Scheduled(settled) => FifoEvent::RestartScheduleSettled(settled),
        Signal::Elapsed(elapsed) => FifoEvent::RestartElapsed(elapsed),
        Signal::Dismissed(resolved) => FifoEvent::WorkerShutdownSettled(resolved),
    }
}

impl Pier for Active<Wharf> {
    type Outcome = WharfReport;
    type Reply = Never;

    fn launch(
        berths: u8,
        recovery: PoolRecovery<Shipyard>,
        drain: ActorDrainPolicy,
    ) -> (Self, Vec<Hiring>) {
        wharf(berths, usize::from(berths), 4, None, recovery, drain)
    }

    fn launch_inducting(berths: u8, together: usize) -> (Self, Vec<Hiring>) {
        wharf(
            berths,
            together,
            4,
            None,
            PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            ActorDrainPolicy::WaitForActorGraph,
        )
    }

    fn signal(&mut self, signal: Signal) -> WharfTurn {
        let acted = self
            .transition(fifo_event(signal))
            .unwrap_or_else(|error| panic!("a wharf turn failed: {error}"));
        wharf_turn(acted)
    }

    fn close(&mut self) -> WharfTurn {
        let acted = self
            .receive(Quay(1), FifoCommand::shutdown())
            .unwrap_or_else(|error| panic!("a wharf shutdown failed: {error}"));
        wharf_turn(acted)
    }
}

type Acted<Pool> =
    Actions<Quay, <Pool as Behavior>::Ph, <Pool as Behavior>::Sends, <Pool as Behavior>::Birth>;

fn wharf_turn(acted: Acted<Wharf>) -> WharfTurn {
    let Actions {
        sends,
        creates,
        become_,
    } = acted;
    Turn {
        outcomes: sends
            .customer_outcomes
            .into_iter()
            .map(|EstablishedDelivery { to, message }| {
                let Quay(mooring) = to.address();
                (Mooring(mooring), message)
            })
            .collect(),
        replies: Vec::new(),
        work: sends.worker_assignments.into_items(),
        hirings: creates.into_iter().collect(),
        watches: sends.worker_observations.len(),
        inductions: sends.worker_initializations.into_requests(),
        refits: sends.worker_preparations.into_items(),
        schedules: sends.restart_schedules.into_items(),
        dismissals: sends
            .worker_shutdowns
            .into_requests()
            .into_iter()
            .map(|dismissal| dismissal.id)
            .collect(),
        heralds: sends
            .lifecycle
            .into_requests()
            .into_iter()
            .map(herald)
            .collect(),
        complaints: logged(sends.diagnostics.into_requests()),
        course: course(&become_),
    }
}

/// Read one FIFO outcome. Its payload must be the cargo of its own ticket.
fn wharf_word(registry: &mut Registry, mooring: Mooring, report: WharfReport) -> Word {
    let berth = report.role().map(|role| role.0);
    let spoken = match report.kind() {
        FifoOutcomeKind::Accepted => {
            let Ok((submission, job)) = report.into_accepted() else {
                panic!("an accepted outcome is an acceptance");
            };
            registry.enrol(job, submission.get());
            word(submission.get(), Verdict::Admitted)
        }
        FifoOutcomeKind::Rejected => {
            let Ok((submission, cargo, reason)) = report.into_rejected() else {
                panic!("a rejected outcome is a rejection");
            };
            assert_eq!(cargo, Cargo(submission.get()), "a refusal kept the cargo");
            let cause = match reason {
                AdmissionRejection::NoRecoverableWorkers => TurnedAway::NoCrew,
                AdmissionRejection::BacklogFull => TurnedAway::LineFull,
                AdmissionRejection::ShuttingDown => TurnedAway::Closing,
                AdmissionRejection::JobCorrelationUnavailable
                | AdmissionRejection::AssignmentCorrelationUnavailable => TurnedAway::Elsewhere,
            };
            word(submission.get(), Verdict::TurnedAway(cause))
        }
        FifoOutcomeKind::Completed => {
            let Ok((job, stowed)) = report.into_completed() else {
                panic!("a completed outcome is a completion");
            };
            let ticket = registry.ticket(&job);
            assert_eq!(
                stowed,
                Stowed(ticket),
                "a completion carries another result"
            );
            let Some(berth) = berth else {
                panic!("a completion names its role");
            };
            word(ticket, Verdict::Stowed { berth })
        }
        FifoOutcomeKind::ReturnedQueued => {
            let Ok((job, cargo, reason)) = report.into_returned_queued() else {
                panic!("a queued return is a queued return");
            };
            let ticket = registry.ticket(&job);
            assert_eq!(
                cargo,
                Cargo(ticket),
                "a queued return carries another cargo"
            );
            let cause = match reason {
                QueuedReturnReason::DwellExceeded => Unserved::Overdue,
                QueuedReturnReason::PoolShutdown => Unserved::Closing,
                QueuedReturnReason::NoRecoverableWorkers => Unserved::NoCrew,
                _ => Unserved::Elsewhere,
            };
            word(ticket, Verdict::Unserved(cause))
        }
        FifoOutcomeKind::AssignedFailed => {
            let Ok((job, reason)) = report.into_assigned_failed() else {
                panic!("an assigned failure is an assigned failure");
            };
            let Some(berth) = berth else {
                panic!("an assigned failure names its role");
            };
            word(
                registry.ticket(&job),
                Verdict::Abandoned {
                    berth,
                    cause: wharf_abandonment(reason),
                },
            )
        }
        FifoOutcomeKind::ReturnedAssigned => {
            let Ok((job, cargo, reason)) = report.into_returned_assigned() else {
                panic!("an assigned return is an assigned return");
            };
            let ticket = registry.ticket(&job);
            assert_eq!(
                cargo,
                Cargo(ticket),
                "an assigned return carries another cargo"
            );
            let Some(berth) = berth else {
                panic!("an assigned return names its role");
            };
            word(
                ticket,
                Verdict::HandedBack {
                    berth,
                    cause: wharf_abandonment(reason),
                },
            )
        }
    };
    registry.record(spoken, mooring)
}

const fn wharf_abandonment(reason: AssignedReturnReason) -> Abandoned {
    match reason {
        AssignedReturnReason::WorkerStopped => Abandoned::CrewGone,
        AssignedReturnReason::PoolShutdown => Abandoned::Closing,
        AssignedReturnReason::ContradictoryAssignmentSettlement => Abandoned::Contradicted,
    }
}

// ---------------------------------------------------------------------------------------------
// The queue law: one line, the flows that wait, and a row of hands
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Hand {
    Free,
    Carrying(u64),
    /// Stopped while a replacement may still come.
    Refitting,
    /// Dismissed for refusing a delivery, and not yet stopped.
    Quarantined,
    Gone,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Rehire {
    /// A stopped crew is replaced through the yard.
    Always,
    /// A stopped crew retires its berth.
    Never,
}

#[derive(Clone, Copy, Debug)]
struct Waiting {
    ticket: u64,
    flow: u64,
    due: Option<Duration>,
}

/// What one turn must show.
#[derive(Debug, Default, Eq, PartialEq)]
struct Forecast {
    words: Vec<Word>,
    /// Berth and ticket of each assignment, in the order the pool issues them.
    loads: Vec<(u8, u64)>,
    /// Generation and delay of the dwell timer this turn arms.
    alarm: Option<(u64, Duration)>,
}

struct QueueLaw {
    room: usize,
    patience: Option<Duration>,
    rehire: Rehire,
    /// The latest instant the pool was shown.
    shown: Option<Duration>,
    /// Every waiting job, oldest admission first.
    line: Vec<Waiting>,
    /// The flows that wait, next to be served first.
    rota: Vec<u64>,
    hands: Vec<Hand>,
    /// Where the circular search for a free hand starts.
    start: usize,
    alarm: AlarmLaw,
}

impl QueueLaw {
    fn new(crews: usize, room: usize, patience: Option<Duration>, rehire: Rehire) -> Self {
        Self {
            room,
            patience,
            rehire,
            shown: None,
            line: Vec::new(),
            rota: Vec::new(),
            hands: vec![Hand::Free; crews],
            start: 0,
            alarm: AlarmLaw::default(),
        }
    }

    fn show(&mut self, at: Duration) {
        self.shown = self.shown.max(Some(at));
    }

    fn free_hand(&self) -> Option<usize> {
        let crews = self.hands.len();
        (0..crews)
            .map(|step| (self.start + step) % crews)
            .find(|hand| self.hands[*hand] == Hand::Free)
    }

    /// The berths whose crew can serve now or whose replacement can serve later. A dismissed
    /// crew never serves again, so its berth stands only where the yard replaces crews.
    fn standing(&self) -> usize {
        self.hands
            .iter()
            .filter(|hand| match hand {
                Hand::Free | Hand::Carrying(_) | Hand::Refitting => true,
                Hand::Quarantined => self.rehire == Rehire::Always,
                Hand::Gone => false,
            })
            .count()
    }

    fn leave_rota(&mut self) {
        let line = &self.line;
        self.rota
            .retain(|flow| line.iter().any(|waiting| waiting.flow == *flow));
    }

    /// Return every job whose deadline the shown clock reached, earliest deadline first.
    fn overdue(&mut self, forecast: &mut Forecast) {
        let Some(shown) = self.shown else {
            return;
        };
        let mut late: Vec<(Duration, usize)> = self
            .line
            .iter()
            .enumerate()
            .filter_map(|(place, waiting)| {
                waiting
                    .due
                    .filter(|due| *due <= shown)
                    .map(|due| (due, place))
            })
            .collect();
        late.sort_unstable();
        forecast.words.extend(late.iter().map(|(_, place)| {
            word(
                self.line[*place].ticket,
                Verdict::Unserved(Unserved::Overdue),
            )
        }));
        let gone: BTreeSet<usize> = late.into_iter().map(|(_, place)| place).collect();
        let mut place = 0;
        self.line.retain(|_| {
            place += 1;
            !gone.contains(&(place - 1))
        });
        self.leave_rota();
    }

    /// Give each free hand the oldest job of the flow whose turn it is.
    fn serve(&mut self, forecast: &mut Forecast) {
        while let Some(hand) = self.free_hand() {
            self.overdue(forecast);
            let Some(flow) = self.rota.first().copied() else {
                return;
            };
            let Some(place) = self.line.iter().position(|waiting| waiting.flow == flow) else {
                panic!("a flow on the rota has a waiting job");
            };
            let served = self.line.remove(place);
            self.rota.remove(0);
            if self.line.iter().any(|waiting| waiting.flow == flow) {
                self.rota.push(flow);
            }
            self.hands[hand] = Hand::Carrying(served.ticket);
            self.start = hand + 1;
            forecast.loads.push((berth_of(hand), served.ticket));
        }
    }

    fn join_line(&mut self, waiting: Waiting) {
        let place = self
            .line
            .iter()
            .position(|other| other.ticket > waiting.ticket)
            .unwrap_or(self.line.len());
        self.line.insert(place, waiting);
        if !self.rota.contains(&waiting.flow) {
            self.rota.push(waiting.flow);
        }
    }

    fn rearm(&mut self, stamp: Stamp, forecast: &mut Forecast) {
        let earliest = self.line.iter().filter_map(|waiting| waiting.due).min();
        forecast.alarm = self.alarm.rearm(stamp, self.shown, earliest);
    }

    fn submit(&mut self, ticket: u64, flow: u64, at: Duration) -> Forecast {
        let mut forecast = Forecast::default();
        self.show(at);
        if self.line.len() >= self.room {
            self.overdue(&mut forecast);
        }
        let due = self.patience.map(|patience| at + patience);
        let verdicts: &[Verdict] = if self.standing() == 0 {
            &[Verdict::TurnedAway(TurnedAway::NoCrew)]
        } else if self.free_hand().is_none() && self.line.len() >= self.room {
            &[Verdict::TurnedAway(TurnedAway::LineFull)]
        } else if due.is_some_and(|due| self.shown.is_some_and(|shown| due <= shown)) {
            &[Verdict::Admitted, Verdict::Unserved(Unserved::Overdue)]
        } else {
            forecast.words.push(word(ticket, Verdict::Admitted));
            self.join_line(Waiting { ticket, flow, due });
            self.serve(&mut forecast);
            &[]
        };
        forecast
            .words
            .extend(verdicts.iter().map(|verdict| word(ticket, *verdict)));
        self.rearm(Stamp::Present, &mut forecast);
        forecast
    }

    fn finish(&mut self, hand: usize, at: Duration) -> Forecast {
        let mut forecast = Forecast::default();
        self.show(at);
        let Hand::Carrying(ticket) = self.hands[hand] else {
            panic!("only a carrying hand finishes");
        };
        forecast.words.push(word(
            ticket,
            Verdict::Stowed {
                berth: berth_of(hand),
            },
        ));
        self.hands[hand] = Hand::Free;
        self.serve(&mut forecast);
        self.rearm(Stamp::Present, &mut forecast);
        forecast
    }

    /// One crew stops. Its job is lost with it, and its berth follows the recovery choice.
    fn lose(&mut self, hand: usize, at: Duration) -> Forecast {
        let mut forecast = Forecast::default();
        self.show(at);
        if let Hand::Carrying(ticket) = self.hands[hand] {
            forecast.words.push(word(
                ticket,
                Verdict::Abandoned {
                    berth: berth_of(hand),
                    cause: Abandoned::CrewGone,
                },
            ));
        }
        self.hands[hand] = match self.rehire {
            Rehire::Always => Hand::Refitting,
            Rehire::Never => Hand::Gone,
        };
        if self.standing() == 0 {
            forecast.words.extend(
                self.line
                    .drain(..)
                    .map(|waiting| word(waiting.ticket, Verdict::Unserved(Unserved::NoCrew))),
            );
            self.rota.clear();
        }
        self.rearm(Stamp::Present, &mut forecast);
        forecast
    }

    /// The replacement of one stopped crew is ready.
    fn rejoin(&mut self, hand: usize) -> Forecast {
        let mut forecast = Forecast::default();
        assert_eq!(self.hands[hand], Hand::Refitting);
        self.hands[hand] = Hand::Free;
        self.serve(&mut forecast);
        self.rearm(Stamp::Absent, &mut forecast);
        forecast
    }

    /// A dwell timer fires. The armed generation shows its deadline; an older one shows no
    /// instant. Either returns what the shown clock has reached.
    fn ring(&mut self, generation: u64) -> Forecast {
        let mut forecast = Forecast::default();
        if let Some(deadline) = self.alarm.ring(generation) {
            self.show(deadline);
        }
        self.overdue(&mut forecast);
        self.rearm(Stamp::Absent, &mut forecast);
        forecast
    }

    /// A turn that carries no instant and moves no job.
    fn idle_turn(&mut self) -> Forecast {
        let mut forecast = Forecast::default();
        self.rearm(Stamp::Absent, &mut forecast);
        forecast
    }

    /// Shutdown returns the line in admission order, then fails what the hands carry.
    fn close(&mut self) -> Forecast {
        let mut forecast = Forecast::default();
        forecast.words.extend(
            self.line
                .drain(..)
                .map(|waiting| word(waiting.ticket, Verdict::Unserved(Unserved::Closing))),
        );
        self.rota.clear();
        for (hand, state) in self.hands.iter().enumerate() {
            if let Hand::Carrying(ticket) = state {
                forecast.words.push(word(
                    *ticket,
                    Verdict::Abandoned {
                        berth: berth_of(hand),
                        cause: Abandoned::Closing,
                    },
                ));
            }
        }
        forecast
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Stamp {
    Present,
    Absent,
}

/// The one dwell timer of a pool.
#[derive(Default)]
struct AlarmLaw {
    /// The deadline the armed timer stands for.
    armed: Option<Duration>,
    issued: u64,
}

impl AlarmLaw {
    /// Arm the timer after a turn, and name the generation and delay of a new one. A turn that
    /// carried no instant keeps a timer that fires no later than the earliest deadline.
    fn rearm(
        &mut self,
        stamp: Stamp,
        shown: Option<Duration>,
        earliest: Option<Duration>,
    ) -> Option<(u64, Duration)> {
        if stamp == Stamp::Absent
            && self
                .armed
                .is_some_and(|armed| earliest.is_none_or(|deadline| armed <= deadline))
        {
            return None;
        }
        let Some(deadline) = earliest else {
            self.armed = None;
            return None;
        };
        if self.armed == Some(deadline) {
            return None;
        }
        self.armed = Some(deadline);
        let generation = self.issued;
        self.issued += 1;
        // A job can wait past its deadline until a turn sweeps the line. A timer armed for a
        // deadline that has already passed fires at once.
        let delay = deadline
            .checked_sub(shown.unwrap_or_default())
            .unwrap_or(Duration::ZERO);
        Some((generation, delay))
    }

    /// The deadline shown by the elapse of `generation`, when that generation is armed.
    fn ring(&mut self, generation: u64) -> Option<Duration> {
        if self.issued.checked_sub(1) == Some(generation) {
            self.armed.take()
        } else {
            None
        }
    }
}

fn berth_of(hand: usize) -> u8 {
    u8::try_from(hand).unwrap_or_else(|_| panic!("a short roster"))
}

// ---------------------------------------------------------------------------------------------
// A running wharf beside its law
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
struct Layout {
    crews: u8,
    room: usize,
    patience: Option<Duration>,
    rehire: Rehire,
}

fn berths(crews: u8) -> OrderedRoles<Berth> {
    OrderedRoles::new(Berth(0), (1..crews).map(Berth))
        .unwrap_or_else(|_| panic!("distinct berths are a roster"))
}

const fn generous() -> RecoveryPolicy {
    RecoveryPolicy {
        limit: RestartLimit::new(10_000, Duration::from_secs(3_600)),
        delay: RestartRelease::immediate(),
        failure: PoolFailureReaction::RetireRole,
    }
}

fn wharf(
    crews: u8,
    together: usize,
    room: usize,
    patience: Option<Duration>,
    recovery: PoolRecovery<Shipyard>,
    drain: ActorDrainPolicy,
) -> (Active<Wharf>, Vec<Hiring>) {
    let begun = queue::new(
        |_: &Berth| WorkerSubmission::new(Stevedore),
        berths(crews),
        queue::Config {
            startup: StartupLimit::new(together)
                .unwrap_or_else(|_| panic!("a crew is inducted at a time")),
            recovery,
            backlog: BacklogCapacity::new(room),
            dwell: patience.map(|patience| {
                QueueDwell::new(patience).unwrap_or_else(|_| panic!("a positive dwell"))
            }),
            shutdown: drain,
            diagnostics: DiagnosticDisposition::deliver_to(LOGBOOK),
        },
    )
    .publish_lifecycle(GAZETTE)
    .build()
    .unwrap_or_else(|_| panic!("every berth has a first crew"))
    .initialize()
    .unwrap_or_else(|error| panic!("the wharf opens: {error}"));
    let watches = begun.actions.sends.worker_observations.len();
    let hirings: Vec<Hiring> = begun.actions.creates.into_iter().collect();
    assert_eq!(watches, hirings.len(), "each first crew is watched");
    (begun.behavior, hirings)
}

/// Bring one requested crew to readiness. Returns the crew and the turn that made it ready.
fn muster<Dock: Pier>(
    pier: &mut Dock,
    hiring: Hiring,
) -> (CreationId, Turn<Dock::Outcome, Dock::Reply>) {
    let crew = hiring.id();
    let boarding = pier.signal(Signal::Hired(boarded(hiring)));
    let mut wake = boarding.silent();
    assert_eq!(wake.inductions, 1, "an established crew is inducted once");
    wake.inductions = 0;
    assert_eq!(wake, Wake::still());
    let induction = only(boarding.inductions);
    assert_eq!(induction.worker().creation(), crew);
    let ready = pier.signal(Signal::Inducted(
        induction.resolve(WorkerInitializationOutcome::Ready),
    ));
    (crew, ready)
}

/// A wharf whose every crew is ready, beside the law that predicts it.
struct Dockside {
    pool: Active<Wharf>,
    law: QueueLaw,
    origin: Instant,
    now: Duration,
    /// The crew of each berth, while it has one.
    crews: Vec<Option<CreationId>>,
    /// The work each berth holds.
    held: BTreeMap<u8, Assignment<Cargo>>,
    registry: Registry,
    tickets: u64,
    /// Every dwell timer the pool armed: generation and the deadline it stands for.
    alarms: Vec<(TimerGeneration, Duration)>,
}

impl Dockside {
    fn open(layout: Layout) -> Self {
        let recovery = match layout.rehire {
            Rehire::Always => PoolRecovery::permanent(Shipyard, generous()),
            Rehire::Never => PoolRecovery::temporary(PoolFailureReaction::RetireRole),
        };
        let (mut pool, hirings) = wharf(
            layout.crews,
            usize::from(layout.crews),
            layout.room,
            layout.patience,
            recovery,
            ActorDrainPolicy::WaitForActorGraph,
        );
        let mut crews = Vec::new();
        for hiring in hirings {
            let (crew, ready) = muster(&mut pool, hiring);
            assert_eq!(ready.silent(), Wake::still());
            crews.push(Some(crew));
        }
        Self {
            pool,
            law: QueueLaw::new(
                usize::from(layout.crews),
                layout.room,
                layout.patience,
                layout.rehire,
            ),
            origin: Instant::now(),
            now: Duration::ZERO,
            crews,
            held: BTreeMap::new(),
            registry: Registry::default(),
            tickets: 0,
            alarms: Vec::new(),
        }
    }

    fn berth_at(&self, mooring: Mooring) -> u8 {
        let place = self
            .crews
            .iter()
            .position(|crew| crew.is_some_and(|crew| crew_mooring(crew) == mooring));
        let Some(place) = place else {
            panic!("work went to a mooring no current crew holds");
        };
        berth_of(place)
    }

    /// Read one turn against its forecast, deliver its work, and acknowledge its dwell timer.
    fn settle(&mut self, turn: WharfTurn, forecast: &Forecast, mut wake: Wake) -> Vec<(u8, u64)> {
        let mut seen = Forecast::default();
        wake.work = forecast.loads.len();
        wake.schedules = usize::from(forecast.alarm.is_some());
        let observed = turn.wake();
        for (mooring, report) in turn.outcomes {
            seen.words
                .push(wharf_word(&mut self.registry, mooring, report));
        }
        let mut receipts = Vec::new();
        for work in turn.work {
            let (receipt, held) = offer(work, Gangway::Lowered);
            let Some((mooring, assignment)) = held else {
                panic!("a lowered gangway keeps the work");
            };
            let berth = self.berth_at(mooring);
            seen.loads.push((berth, assignment.payload().0));
            let displaced = self.held.insert(berth, assignment);
            assert!(displaced.is_none(), "one crew holds one cargo");
            receipts.push(receipt);
        }
        for schedule in &turn.schedules {
            assert_eq!(
                schedule.id,
                TimerId(u64::MAX),
                "only the dwell timer is armed here"
            );
            seen.alarm = Some((schedule.generation.0, schedule.after));
            let deadline = self.law.alarm.armed.unwrap_or_default();
            self.alarms.push((schedule.generation, deadline));
        }
        assert_eq!(seen, *forecast);
        assert_eq!(observed, wake);
        for receipt in receipts {
            let quiet = self.law.idle_turn();
            assert_eq!(quiet, Forecast::default());
            let receipted = self.pool.signal(Signal::Delivered(receipt));
            assert_eq!(receipted.silent(), Wake::still());
        }
        for schedule in turn.schedules {
            let quiet = self.law.idle_turn();
            assert_eq!(quiet, Forecast::default());
            let acknowledged = self.pool.signal(Signal::Scheduled(SettledItem::Attempted(
                ItemSettlement::Accepted(TimerScheduled {
                    id: schedule.id,
                    generation: schedule.generation,
                }),
            )));
            assert_eq!(acknowledged.silent(), Wake::still());
        }
        seen.loads
    }

    fn submit_stamped(&mut self, flow: u64, at: Duration) -> u64 {
        self.tickets += 1;
        let ticket = self.tickets;
        let forecast = self.law.submit(ticket, flow, at);
        let acted = self
            .pool
            .receive(
                Quay(1),
                FifoCommand::submit(
                    SubmissionId::new(ticket),
                    Cargo(ticket),
                    EstablishedRecipient::<WharfCustomer>::issued(Mooring(ticket)),
                    Admission {
                        submitted_at: self.origin + at,
                        flow: FlowId::new(flow),
                    },
                ),
            )
            .unwrap_or_else(|error| panic!("a submission failed the wharf: {error}"));
        self.settle(wharf_turn(acted), &forecast, Wake::still());
        ticket
    }

    fn submit(&mut self, flow: u64) -> u64 {
        self.submit_stamped(flow, self.now)
    }

    /// The crew at `berth` completes what it holds. Returns the loads the turn issued.
    fn finish(&mut self, berth: u8) -> Vec<(u8, u64)> {
        let Some(assignment) = self.held.remove(&berth) else {
            panic!("berth {berth} holds no cargo");
        };
        let Some(crew) = self.crews[usize::from(berth)] else {
            panic!("berth {berth} has no crew");
        };
        let stowed = Stowed(assignment.payload().0);
        let report = assignment.complete(stowed).into_inner();
        let forecast = self.law.finish(usize::from(berth), self.now);
        let turn = self.pool.signal(Signal::Finished(ChildReport::new(
            crew,
            report,
            self.origin + self.now,
        )));
        self.settle(turn, &forecast, Wake::still())
    }

    /// The crew at `berth` stops abnormally. Under [`Rehire::Always`] the yard replaces it.
    fn lose(&mut self, berth: u8) {
        let Some(crew) = self.crews[usize::from(berth)].take() else {
            panic!("berth {berth} has no crew");
        };
        self.held.retain(|holder, _| *holder != berth);
        let forecast = self.law.lose(usize::from(berth), self.now);
        let mut turn = self.pool.signal(Signal::Stopped(ChildStopped::new(
            crew,
            Err(Crash::Failed),
            self.origin + self.now,
        )));
        let refits = core::mem::take(&mut turn.refits);
        let mut wake = Wake::still();
        match self.law.rehire {
            Rehire::Never => {
                assert!(refits.is_empty(), "a temporary crew is never replaced");
                wake.heralds = vec![Herald::Retired { berth }];
            }
            Rehire::Always => assert_eq!(refits.len(), 1, "a permanent crew is replaced"),
        }
        self.settle(turn, &forecast, wake);
        if self.law.rehire == Rehire::Always {
            self.refit(berth, only(refits));
        }
    }

    /// Walk one replacement from the yard to readiness.
    fn refit(&mut self, berth: u8, refit: Refit) {
        let (receipt, mut starting) = refit.start();
        let (_, role) = starting.source_and_role();
        assert_eq!(*role, Berth(berth), "the yard refits another berth");
        let quiet = self.law.idle_turn();
        let started = self
            .pool
            .signal(Signal::RefitStarted(SettledItem::Attempted(
                ItemSettlement::Accepted(receipt),
            )));
        self.settle(started, &quiet, Wake::still());
        let ControlFlow::Break(refitted) = starting.accept(WorkerSubmission::new(Stevedore)) else {
            panic!("one berth completes one refit");
        };
        let quiet = self.law.idle_turn();
        let mut launched = self.pool.signal(Signal::RefitReturned(refitted));
        let hiring = only(core::mem::take(&mut launched.hirings));
        let mut wake = Wake::still();
        wake.watches = 1;
        assert_eq!(launched.heralds.len(), 1, "one readmission is published");
        wake.heralds.clone_from(&launched.heralds);
        assert!(
            matches!(launched.heralds[0], Herald::Readmitted { berth: named, .. } if named == berth),
            "the readmission names another berth"
        );
        self.settle(launched, &quiet, wake);

        let crew = hiring.id();
        let quiet = self.law.idle_turn();
        let mut boarding = self.pool.signal(Signal::Hired(boarded(hiring)));
        let induction = only(core::mem::take(&mut boarding.inductions));
        self.settle(boarding, &quiet, Wake::still());
        self.crews[usize::from(berth)] = Some(crew);

        let forecast = self.law.rejoin(usize::from(berth));
        let ready = self.pool.signal(Signal::Inducted(
            induction.resolve(WorkerInitializationOutcome::Ready),
        ));
        let mut wake = Wake::still();
        assert_eq!(ready.heralds.len(), 1, "one return is published");
        wake.heralds.clone_from(&ready.heralds);
        assert!(
            matches!(ready.heralds[0], Herald::Returned { berth: named, .. } if named == berth),
            "the return names another berth"
        );
        self.settle(ready, &forecast, wake);
    }

    /// Deliver the elapse of one armed dwell timer.
    fn ring(&mut self, generation: TimerGeneration) {
        let forecast = self.law.ring(generation.0);
        let turn = self.pool.signal(Signal::Elapsed(TimerElapsed::new(
            TimerId(u64::MAX),
            generation,
        )));
        self.settle(turn, &forecast, Wake::still());
    }

    /// Let `pause` pass and fire every dwell timer whose deadline it reached, in order.
    fn pass(&mut self, pause: Duration) {
        self.now += pause;
        while let Some((generation, deadline)) = self.alarms.last().copied() {
            if self.law.alarm.armed != Some(deadline) || deadline > self.now {
                return;
            }
            self.ring(generation);
        }
    }

    /// Shut the wharf and drain every crew. Every admitted ticket must have ended.
    fn close(mut self) {
        let forecast = self.law.close();
        let mut turn = self.pool.close();
        let dismissals = core::mem::take(&mut turn.dismissals);
        let crews: Vec<CreationId> = self.crews.iter().flatten().copied().collect();
        assert_eq!(dismissals.len(), crews.len(), "each live crew is dismissed");
        let mut wake = Wake::still();
        if crews.is_empty() {
            wake.course = Course::Ended;
        }
        self.settle(turn, &forecast, wake);
        let mut course = Course::Underway;
        for (dismissal, crew) in dismissals.into_iter().zip(crews) {
            assert_eq!(
                course,
                Course::Underway,
                "the wharf stopped before its last crew"
            );
            let resolved =
                self.pool
                    .signal(Signal::Dismissed(EstablishedShutdownResolved::accepted(
                        dismissal,
                    )));
            assert_eq!(resolved.silent(), Wake::still());
            let stopped = self.pool.signal(Signal::Stopped(ChildStopped::new(
                crew,
                Ok(Exit::Normal),
                self.origin + self.now,
            )));
            course = stopped.course;
            let mut wake = stopped.silent();
            wake.course = Course::Underway;
            wake.complaints = 0;
            assert_eq!(wake, Wake::still());
        }
        if !self.crews.iter().all(Option::is_none) {
            assert_eq!(course, Course::Ended, "the drained wharf stops");
        }
        self.registry.audit(Custody::Settled);
    }
}

// ---------------------------------------------------------------------------------------------
// Fairness, dwell and overload: named cases
// ---------------------------------------------------------------------------------------------

const PATIENCE: Duration = Duration::from_millis(50);

const fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

/// One flow with a long backlog delays each other flow by one of its jobs, not by all of them.
#[test]
fn a_long_flow_yields_to_each_short_flow_in_turn() {
    let mut dock = Dockside::open(Layout {
        crews: 1,
        room: 16,
        patience: None,
        rehire: Rehire::Never,
    });
    let elephant: Vec<u64> = (0..6).map(|_| dock.submit(9)).collect();
    let mice: Vec<u64> = [2, 3, 4]
        .into_iter()
        .map(|flow| dock.submit(flow))
        .collect();
    let mut served = Vec::new();
    for _ in 0..8 {
        let loads = dock.finish(0);
        served.extend(loads.into_iter().map(|(_, ticket)| ticket));
    }
    assert_eq!(
        served,
        [
            elephant[1],
            mice[0],
            mice[1],
            mice[2],
            elephant[2],
            elephant[3],
            elephant[4],
            elephant[5],
        ]
    );
    let last = dock.finish(0);
    assert!(last.is_empty());
    dock.close();
}

/// A flow that empties leaves the rota and rejoins behind every flow that still waits. A flow
/// that still waits keeps its place when it receives another job.
#[test]
fn a_flow_that_empties_rejoins_behind_the_flows_that_wait() {
    let mut dock = Dockside::open(Layout {
        crews: 1,
        room: 16,
        patience: None,
        rehire: Rehire::Never,
    });
    let held = dock.submit(1);
    let first_a = dock.submit(1);
    let first_b = dock.submit(2);
    let second_b = dock.submit(2);
    // Flow 1 is served and leaves. It returns with a new job behind flow 2.
    let served = dock.finish(0);
    assert_eq!(served, [(0, first_a)]);
    let second_a = dock.submit(1);
    // Flow 2 receives another job while it waits: its place is unchanged.
    let third_b = dock.submit(2);
    let mut order = Vec::new();
    for _ in 0..4 {
        let loads = dock.finish(0);
        order.extend(loads.into_iter().map(|(_, ticket)| ticket));
    }
    assert_eq!(order, [first_b, second_a, second_b, third_b]);
    assert!(held < first_a);
    dock.close();
}

/// A job expires wherever it stands in the line, and the jobs around it keep their order.
#[test]
fn a_job_expires_at_the_front_the_middle_and_the_back_of_the_line() {
    for expiring in 0..3_usize {
        let mut dock = Dockside::open(Layout {
            crews: 1,
            room: 8,
            patience: Some(PATIENCE),
            rehire: Rehire::Never,
        });
        dock.now = ms(40);
        let held = dock.submit(1);
        // Three jobs wait. The one at `expiring` was submitted long before it arrived.
        let waiting: Vec<u64> = (0..3)
            .map(|place| {
                let submitted = if place == expiring { ms(1) } else { ms(40) };
                dock.submit_stamped(1, submitted)
            })
            .collect();
        dock.pass(ms(11));
        let told = dock.registry.told.get(&waiting[expiring]).cloned();
        assert_eq!(
            told,
            Some(vec![
                Verdict::Admitted,
                Verdict::Unserved(Unserved::Overdue)
            ]),
            "the job at {expiring} expired alone"
        );
        let survivors: Vec<u64> = waiting
            .iter()
            .copied()
            .filter(|ticket| *ticket != waiting[expiring])
            .collect();
        let mut order = Vec::new();
        for _ in 0..2 {
            let loads = dock.finish(0);
            order.extend(loads.into_iter().map(|(_, ticket)| ticket));
        }
        assert_eq!(
            order, survivors,
            "the line around {expiring} kept its order"
        );
        assert!(held < waiting[0]);
        dock.close();
    }
}

/// A full line refuses the next job, and a job that left makes room for exactly one more.
#[test]
fn a_full_line_refuses_until_a_job_leaves() {
    let mut dock = Dockside::open(Layout {
        crews: 1,
        room: 2,
        patience: None,
        rehire: Rehire::Never,
    });
    let tickets: Vec<u64> = (0..5).map(|_| dock.submit(1)).collect();
    let refused: Vec<Option<Vec<Verdict>>> = tickets[3..]
        .iter()
        .map(|ticket| dock.registry.told.get(ticket).cloned())
        .collect();
    assert_eq!(
        refused,
        vec![Some(vec![Verdict::TurnedAway(TurnedAway::LineFull)]); 2]
    );
    let served = dock.finish(0);
    assert_eq!(served, [(0, tickets[1])]);
    let admitted = dock.submit(1);
    let turned = dock.submit(1);
    assert_eq!(
        dock.registry.told.get(&admitted),
        Some(&vec![Verdict::Admitted])
    );
    assert_eq!(
        dock.registry.told.get(&turned),
        Some(&vec![Verdict::TurnedAway(TurnedAway::LineFull)])
    );
    dock.close();
}

/// A full line holding an expired job returns it before judging the newcomer, so the newcomer
/// is admitted in its place.
#[test]
fn a_full_line_returns_its_expired_job_before_it_refuses() {
    let mut dock = Dockside::open(Layout {
        crews: 1,
        room: 1,
        patience: Some(PATIENCE),
        rehire: Rehire::Never,
    });
    let held = dock.submit(1);
    let stale = dock.submit(1);
    // The clock moves without its timer firing: the pool learns the hour from the newcomer.
    dock.now = ms(70);
    let newcomer = dock.submit(2);
    assert_eq!(
        dock.registry.told.get(&stale),
        Some(&vec![
            Verdict::Admitted,
            Verdict::Unserved(Unserved::Overdue)
        ])
    );
    assert_eq!(
        dock.registry.told.get(&newcomer),
        Some(&vec![Verdict::Admitted])
    );
    let served = dock.finish(0);
    assert_eq!(served, [(0, newcomer)]);
    assert!(held < stale);
    dock.close();
}

/// A crew that stops mid-assignment fails exactly the job it held. Nothing is run again, and
/// the waiting jobs go to the crews that remain.
#[test]
fn a_crew_that_stops_fails_only_the_job_it_held() {
    let mut dock = Dockside::open(Layout {
        crews: 2,
        room: 8,
        patience: None,
        rehire: Rehire::Never,
    });
    let first = dock.submit(1);
    let second = dock.submit(1);
    let waiting = dock.submit(1);
    dock.lose(0);
    assert_eq!(
        dock.registry.told.get(&first),
        Some(&vec![
            Verdict::Admitted,
            Verdict::Abandoned {
                berth: 0,
                cause: Abandoned::CrewGone
            }
        ])
    );
    let served = dock.finish(1);
    assert_eq!(served, [(1, waiting)]);
    assert_eq!(
        dock.registry.told.get(&second),
        Some(&vec![Verdict::Admitted, Verdict::Stowed { berth: 1 }])
    );
    // The last crew stops: what waits can never be served and returns in admission order.
    let stranded: Vec<u64> = (0..3).map(|_| dock.submit(2)).collect();
    dock.lose(1);
    for ticket in stranded {
        assert_eq!(
            dock.registry.told.get(&ticket),
            Some(&vec![
                Verdict::Admitted,
                Verdict::Unserved(Unserved::NoCrew)
            ])
        );
    }
    let late = dock.submit(1);
    assert_eq!(
        dock.registry.told.get(&late),
        Some(&vec![Verdict::TurnedAway(TurnedAway::NoCrew)])
    );
    dock.close();
}

/// Shutdown returns every waiting job in admission order and fails every assigned job, once.
#[test]
fn shutdown_returns_the_line_in_admission_order_and_fails_what_is_held() {
    let mut dock = Dockside::open(Layout {
        crews: 2,
        room: 8,
        patience: Some(PATIENCE),
        rehire: Rehire::Never,
    });
    for flow in [5, 4, 5, 3, 4, 5] {
        dock.submit(flow);
    }
    dock.close();
}

/// Free crews take work in a circle that starts after the crew served last.
#[test]
fn free_crews_are_chosen_in_a_circle() {
    let mut dock = Dockside::open(Layout {
        crews: 3,
        room: 4,
        patience: None,
        rehire: Rehire::Never,
    });
    let tickets: Vec<u64> = (0..3).map(|_| dock.submit(1)).collect();
    for berth in [1, 0] {
        let idle = dock.finish(berth);
        assert!(idle.is_empty());
    }
    // Berths 0 and 1 are free and berth 2 was served last: the circle restarts at berth 0.
    let next = dock.submit(1);
    assert!(dock.held.contains_key(&0), "the search restarts at berth 0");
    let after = dock.submit(1);
    assert!(dock.held.contains_key(&1));
    for berth in [2, 0] {
        let idle = dock.finish(berth);
        assert!(idle.is_empty());
    }
    // Berth 1 was served last and berths 0 and 2 are free: the circle continues at berth 2.
    let wrapped = dock.submit(1);
    assert_eq!(
        dock.held.get(&2).map(|held| held.payload().0),
        Some(wrapped)
    );
    assert!(tickets[2] < next && next < after);
    // Berth 2 was served last and is free again beside berth 0: the circle moves on to berth 0.
    let idle = dock.finish(2);
    assert!(idle.is_empty());
    let onward = dock.submit(1);
    assert_eq!(dock.held.get(&0).map(|held| held.payload().0), Some(onward));
    dock.close();
}

/// A job that is served no longer has a deadline. The timer armed for it is not kept for a
/// later job: the next job that waits is given a timer for its own deadline.
#[test]
fn a_served_job_leaves_no_deadline_behind() {
    let mut dock = Dockside::open(Layout {
        crews: 1,
        room: 4,
        patience: Some(ms(10)),
        rehire: Rehire::Always,
    });
    let held = dock.submit(0);
    let waiting = dock.submit(0);
    dock.now += ms(1);
    let served = dock.finish(0);
    assert_eq!(served, [(0, waiting)]);
    let later = dock.submit(0);
    assert_eq!(
        dock.alarms,
        [(TimerGeneration(0), ms(10)), (TimerGeneration(1), ms(11))],
        "each job that waited had a timer for its own deadline"
    );
    let served = dock.finish(0);
    assert_eq!(served, [(0, later)]);
    assert!(held < waiting && waiting < later);
    dock.close();
}

/// A crew that finishes after a waiting job's deadline does not take that job. The job is
/// returned as overdue in the same turn, and the crew takes the next job that is still in time.
#[test]
fn a_crew_that_finishes_late_takes_no_overdue_job() {
    let mut dock = Dockside::open(Layout {
        crews: 1,
        room: 4,
        patience: Some(ms(5)),
        rehire: Rehire::Always,
    });
    let held = dock.submit(0);
    let overdue = dock.submit(0);
    dock.now += ms(3);
    let timely = dock.submit(1);
    // No timer fires: the finishing crew's report is the first to show the hour.
    dock.now += ms(3);
    let served = dock.finish(0);
    assert_eq!(served, [(0, timely)]);
    assert_eq!(
        dock.registry.told.get(&overdue),
        Some(&vec![
            Verdict::Admitted,
            Verdict::Unserved(Unserved::Overdue)
        ])
    );
    assert_eq!(
        dock.registry.told.get(&held),
        Some(&vec![Verdict::Admitted, Verdict::Stowed { berth: 0 }])
    );
    dock.close();
}

/// A replacement crew that becomes ready takes the job that waited for it, in the turn that
/// makes it ready. The job its predecessor held is failed once and never run again.
#[test]
fn a_replacement_takes_the_job_that_waited_for_it() {
    let mut dock = Dockside::open(Layout {
        crews: 1,
        room: 4,
        patience: None,
        rehire: Rehire::Always,
    });
    let lost = dock.submit(1);
    let waiting = dock.submit(1);
    dock.lose(0);
    assert_eq!(
        dock.registry.told.get(&lost),
        Some(&vec![
            Verdict::Admitted,
            Verdict::Abandoned {
                berth: 0,
                cause: Abandoned::CrewGone
            }
        ])
    );
    assert_eq!(
        dock.held.get(&0).map(|held| held.payload().0),
        Some(waiting)
    );
    let idle = dock.finish(0);
    assert!(idle.is_empty());
    assert_eq!(
        dock.registry.told.get(&waiting),
        Some(&vec![Verdict::Admitted, Verdict::Stowed { berth: 0 }])
    );
    dock.close();
}

// ---------------------------------------------------------------------------------------------
// Fairness, dwell and overload: generated scripts
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
enum Tide {
    /// Submit one job of a flow, stamped `age` before the present.
    Submit { flow: u64, age: u64 },
    /// A carrying crew finishes.
    Finish { pick: usize },
    /// A crew stops abnormally.
    Lose { pick: usize },
    /// Time passes and every due dwell timer fires.
    Pass { pause: u64 },
    /// Time passes and no timer fires: the pool learns the hour from later inputs.
    Drift { pause: u64 },
    /// A dwell timer that already fired, or was replaced, fires.
    Echo { pick: usize },
}

fn tides() -> impl Strategy<Value = Vec<Tide>> {
    let tide = prop_oneof![
        6 => (0_u64..4, prop_oneof![4 => Just(0_u64), 1 => 0_u64..90]).prop_map(|(flow, age)| Tide::Submit { flow, age }),
        4 => (0_usize..8).prop_map(|pick| Tide::Finish { pick }),
        1 => (0_usize..8).prop_map(|pick| Tide::Lose { pick }),
        2 => (0_u64..70).prop_map(|pause| Tide::Pass { pause }),
        1 => (0_u64..70).prop_map(|pause| Tide::Drift { pause }),
        1 => (0_usize..8).prop_map(|pick| Tide::Echo { pick }),
    ];
    prop::collection::vec(tide, 0..72)
}

fn layouts() -> impl Strategy<Value = Layout> {
    (
        1_u8..4,
        0_usize..5,
        prop_oneof![Just(None), Just(Some(PATIENCE)), Just(Some(ms(1)))],
        prop_oneof![Just(Rehire::Never), Just(Rehire::Always)],
    )
        .prop_map(|(crews, room, patience, rehire)| Layout {
            crews,
            room,
            patience,
            rehire,
        })
}

fn sail(layout: Layout, script: &[Tide]) {
    let mut dock = Dockside::open(layout);
    for tide in script {
        match *tide {
            Tide::Submit { flow, age } => {
                let at = dock.now.checked_sub(ms(age)).unwrap_or(Duration::ZERO);
                dock.submit_stamped(flow, at);
            }
            Tide::Finish { pick } => {
                let carrying: Vec<u8> = dock.held.keys().copied().collect();
                if !carrying.is_empty() {
                    dock.finish(carrying[pick % carrying.len()]);
                }
            }
            Tide::Lose { pick } => {
                let staffed: Vec<u8> = (0..layout.crews)
                    .filter(|berth| dock.crews[usize::from(*berth)].is_some())
                    .collect();
                if !staffed.is_empty() {
                    dock.lose(staffed[pick % staffed.len()]);
                }
            }
            Tide::Pass { pause } => dock.pass(ms(pause)),
            Tide::Drift { pause } => dock.now += ms(pause),
            Tide::Echo { pick } => {
                if !dock.alarms.is_empty() {
                    let (generation, _) = dock.alarms[pick % dock.alarms.len()];
                    dock.ring(generation);
                }
            }
        }
        dock.registry.audit(Custody::Open);
    }
    dock.close();
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 384,
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    /// Whatever the flows, the crews and the clock do, the wharf tells every customer what the
    /// queue law tells them, assigns what the law assigns, and arms the timer the law arms.
    #[test]
    fn the_wharf_follows_the_queue_law(layout in layouts(), script in tides()) {
        sail(layout, &script);
    }
}

// ---------------------------------------------------------------------------------------------
// An affine reply channel outside the crate
// ---------------------------------------------------------------------------------------------

/// A one-shot reply capability. It cannot be cloned, so a settled command keeps no copy of it.
struct Slip<Outcome> {
    serial: u64,
    _answers: [Outcome; 0],
}

impl<Outcome> Slip<Outcome> {
    const fn issue(serial: u64) -> Self {
        Self {
            serial,
            _answers: [],
        }
    }
}

/// One reply, posted as an interpreter request that names the slip it answered.
struct Stamped<Outcome> {
    serial: u64,
    outcome: Outcome,
}

impl<Outcome> InterpreterRequest for Stamped<Outcome> {
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

impl<Outcome: Send> OwnedItem for Stamped<Outcome> {
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
}

impl<Outcome> ReplySink<Outcome> for Slip<Outcome> {
    type Sends = InterpreterRequests<Stamped<Outcome>>;

    fn settle(self, outcome: Outcome) -> Self::Sends {
        InterpreterRequests::one(Stamped {
            serial: self.serial,
            outcome,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct Slips;

impl<A> ReplyChannel<A> for Slips {
    type Sink<Outcome> = Slip<Outcome>;
}

// ---------------------------------------------------------------------------------------------
// KeyedPool as a pier
// ---------------------------------------------------------------------------------------------

type ExchangeReport = KeyedOutcome<u64, Berth, Cargo, Stowed>;
type ExchangeCustomer = MessageProtocol<Quay, ExchangeReport>;
type Exchange = KeyedPool<
    Berth,
    Stevedore,
    Shipyard,
    fn(&u64) -> Berth,
    Logbook,
    u64,
    Cargo,
    Stowed,
    Gazette,
    ReplyRoute<ExchangeCustomer>,
    Slips,
>;
type Pleading = BindingCommand<Quay, u64, Berth, Slips>;
type Pleaded = Stamped<BindingReply<Quay, u64, Berth, Slips>>;
type ExchangeTurn = Turn<ExchangeReport, Pleaded>;

/// One runtime input as the event of a keyed pool, whoever its customers and callers are.
fn keyed_event<Customer, Replies: ReplyChannel<Quay>>(
    signal: Signal,
) -> KeyedEvent<
    Berth,
    Stevedore,
    u64,
    Cargo,
    Stowed,
    ActionItemResult<Refit>,
    Refitted,
    Customer,
    Replies,
> {
    match signal {
        Signal::Hired(settled) => KeyedEvent::WorkerCreationsSettled(settled),
        Signal::Inducted(report) => KeyedEvent::WorkerInitialization(report),
        Signal::Stopped(stopped) => KeyedEvent::WorkerStopped(stopped),
        Signal::Finished(report) => KeyedEvent::WorkerCompleted(report),
        Signal::Delivered(settled) => KeyedEvent::AssignmentSettled(settled),
        Signal::RefitStarted(settled) => KeyedEvent::WorkerPreparationStarted(settled),
        Signal::RefitReturned(returned) => KeyedEvent::WorkerPreparationReturned(returned),
        Signal::Scheduled(settled) => KeyedEvent::RestartScheduleSettled(settled),
        Signal::Elapsed(elapsed) => KeyedEvent::RestartElapsed(elapsed),
        Signal::Dismissed(resolved) => KeyedEvent::WorkerShutdownSettled(resolved),
    }
}

impl Pier for Active<Exchange> {
    type Outcome = ExchangeReport;
    type Reply = Pleaded;

    fn launch(
        berths: u8,
        recovery: PoolRecovery<Shipyard>,
        drain: ActorDrainPolicy,
    ) -> (Self, Vec<Hiring>) {
        let layout = Floorplan {
            berths,
            room: 4,
            patience: None,
            seats: 8,
            eviction: Eviction::Refuse,
            rehire: Rehire::Never,
        };
        exchange(layout, usize::from(berths), recovery, drain)
    }

    fn launch_inducting(berths: u8, together: usize) -> (Self, Vec<Hiring>) {
        exchange(
            floorplan(berths, 8, Eviction::Refuse, Rehire::Never),
            together,
            PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            ActorDrainPolicy::WaitForActorGraph,
        )
    }

    fn signal(&mut self, signal: Signal) -> ExchangeTurn {
        let acted = self
            .transition(keyed_event(signal))
            .unwrap_or_else(|error| panic!("an exchange turn failed: {error}"));
        exchange_turn(acted)
    }

    fn close(&mut self) -> ExchangeTurn {
        let acted = self
            .receive(Quay(1), KeyedCommand::shutdown())
            .unwrap_or_else(|error| panic!("an exchange shutdown failed: {error}"));
        exchange_turn(acted)
    }
}

fn exchange_turn(acted: Acted<Exchange>) -> ExchangeTurn {
    let Actions {
        sends,
        creates,
        become_,
    } = acted;
    Turn {
        outcomes: sends
            .customer_outcomes
            .into_requests()
            .into_iter()
            .map(|delivery| match delivery {
                CustomerDelivery::Established { delivery }
                | CustomerDelivery::RejectedEstablished { delivery, .. } => {
                    let Quay(mooring) = delivery.to.address();
                    (Mooring(mooring), delivery.message)
                }
                CustomerDelivery::Logical { .. } | CustomerDelivery::RejectedLogical { .. } => {
                    panic!("an exact customer is answered at its exact endpoint")
                }
            })
            .collect(),
        replies: sends.binding_replies.into_requests(),
        work: sends.worker_assignments.into_items(),
        hirings: creates.into_iter().collect(),
        watches: sends.worker_observations.len(),
        inductions: sends.worker_initializations.into_requests(),
        refits: sends.worker_preparations.into_items(),
        schedules: sends.restart_schedules.into_items(),
        dismissals: sends
            .worker_shutdowns
            .into_requests()
            .into_iter()
            .map(|dismissal| dismissal.id)
            .collect(),
        heralds: sends
            .lifecycle
            .into_requests()
            .into_iter()
            .map(herald)
            .collect(),
        complaints: logged(sends.diagnostics.into_requests()),
        course: course(&become_),
    }
}

// ---------------------------------------------------------------------------------------------
// The ledger law: pledged keys, the jobs of each epoch, and the keys that rest
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Eviction {
    Refuse,
    OldestIdle,
}

/// One key's affinity. The epoch changes whenever the key is pledged anew.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Pledge {
    berth: u8,
    epoch: u64,
}

#[derive(Clone, Copy, Debug)]
struct Lot {
    ticket: u64,
    epoch: u64,
    due: Option<Duration>,
}

/// What a binding command requires the key's pledge to be.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Expect {
    Absent,
    Epoch(u64),
    /// A generation another pool issued. It matches no pledge of this pool.
    Foreign,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Plea {
    Move { key: u64, expect: Expect, berth: u8 },
    Release { key: u64, expect: Expect },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Refusal {
    Stale { actual: Option<u64> },
    NoSuchBerth,
    BerthGone,
    LedgerFull,
    Elsewhere,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Answer {
    Bound(Pledge),
    Moved { prior: Pledge, current: Pledge },
    Unchanged(Pledge),
    Unbound(Pledge),
    AlreadyUnbound,
    Refused(Refusal),
}

/// What one turn of the exchange must show.
#[derive(Debug, Default, Eq, PartialEq)]
struct Ruling {
    words: Vec<Word>,
    /// The pledge each admission of this turn was sealed with.
    seals: Vec<(u64, Pledge)>,
    loads: Vec<(u8, u64)>,
    alarm: Option<(u64, Duration)>,
    heralds: Vec<Herald>,
    complaints: usize,
    answer: Option<Answer>,
}

struct LedgerLaw {
    room: usize,
    patience: Option<Duration>,
    seats: usize,
    eviction: Eviction,
    rehire: Rehire,
    shown: Option<Duration>,
    pledges: BTreeMap<u64, Pledge>,
    /// How many jobs of each epoch the pool still holds.
    aloft: BTreeMap<u64, usize>,
    /// The pledged keys whose epoch holds no job, resting longest first.
    resting: Vec<u64>,
    epochs: u64,
    /// The waiting jobs of each berth, oldest admission first.
    lines: Vec<Vec<Lot>>,
    /// The epochs that wait at each berth, next to be served first.
    rotas: Vec<Vec<u64>>,
    hands: Vec<Hand>,
    /// The epoch each job in the pool was admitted under.
    sealed: BTreeMap<u64, u64>,
    alarm: AlarmLaw,
}

impl LedgerLaw {
    fn new(layout: Floorplan) -> Self {
        let berths = usize::from(layout.berths);
        Self {
            room: layout.room,
            patience: layout.patience,
            seats: layout.seats,
            eviction: layout.eviction,
            rehire: layout.rehire,
            shown: None,
            pledges: BTreeMap::new(),
            aloft: BTreeMap::new(),
            resting: Vec::new(),
            epochs: 0,
            lines: vec![Vec::new(); berths],
            rotas: vec![Vec::new(); berths],
            hands: vec![Hand::Free; berths],
            sealed: BTreeMap::new(),
            alarm: AlarmLaw::default(),
        }
    }

    fn show(&mut self, at: Duration) {
        self.shown = self.shown.max(Some(at));
    }

    /// The berth the selector names for a key. The residue past the roster is undeclared.
    fn route(&self, key: u64) -> Option<u8> {
        let berths = self.hands.len();
        let residues = u64::try_from(berths + 1)
            .unwrap_or_else(|_| panic!("a roster is counted in sixty-four bits"));
        let berth = usize::try_from(key % residues)
            .unwrap_or_else(|_| panic!("a residue below the roster is a place in it"));
        (berth < berths).then(|| berth_of(berth))
    }

    fn pledge_anew(&mut self, key: u64, berth: u8) -> Pledge {
        self.epochs += 1;
        let pledge = Pledge {
            berth,
            epoch: self.epochs,
        };
        self.pledges.insert(key, pledge);
        pledge
    }

    /// One job left the pool. Its key rests when it was the last job of the key's pledge.
    fn let_go(&mut self, ticket: u64) {
        let Some(epoch) = self.sealed.remove(&ticket) else {
            panic!("a job that leaves was admitted");
        };
        let Some(count) = self.aloft.get_mut(&epoch) else {
            panic!("a job that leaves is counted");
        };
        *count -= 1;
        if *count > 0 {
            return;
        }
        self.aloft.remove(&epoch);
        let rests = self
            .pledges
            .iter()
            .find(|(_, pledge)| pledge.epoch == epoch)
            .map(|(key, _)| *key);
        if let Some(key) = rests {
            self.resting.push(key);
        }
    }

    fn overdue(&mut self, berth: usize, ruling: &mut Ruling) {
        let Some(shown) = self.shown else {
            return;
        };
        let mut late: Vec<(Duration, usize)> = self.lines[berth]
            .iter()
            .enumerate()
            .filter_map(|(place, lot)| lot.due.filter(|due| *due <= shown).map(|due| (due, place)))
            .collect();
        late.sort_unstable();
        let tickets: Vec<u64> = late
            .iter()
            .map(|(_, place)| self.lines[berth][*place].ticket)
            .collect();
        self.lines[berth].retain(|lot| !tickets.contains(&lot.ticket));
        let line = &self.lines[berth];
        self.rotas[berth].retain(|epoch| line.iter().any(|lot| lot.epoch == *epoch));
        for ticket in tickets {
            ruling
                .words
                .push(word(ticket, Verdict::Unserved(Unserved::Overdue)));
            self.let_go(ticket);
        }
    }

    fn overdue_everywhere(&mut self, ruling: &mut Ruling) {
        for berth in 0..self.hands.len() {
            self.overdue(berth, ruling);
        }
    }

    /// A free berth takes the oldest job of the epoch whose turn it is.
    fn serve(&mut self, berth: usize, ruling: &mut Ruling) {
        if self.hands[berth] != Hand::Free {
            return;
        }
        self.overdue(berth, ruling);
        let Some(epoch) = self.rotas[berth].first().copied() else {
            return;
        };
        let Some(place) = self.lines[berth].iter().position(|lot| lot.epoch == epoch) else {
            panic!("an epoch on the rota has a waiting job");
        };
        let served = self.lines[berth].remove(place);
        self.rotas[berth].remove(0);
        if self.lines[berth].iter().any(|lot| lot.epoch == epoch) {
            self.rotas[berth].push(epoch);
        }
        self.hands[berth] = Hand::Carrying(served.ticket);
        ruling.loads.push((berth_of(berth), served.ticket));
    }

    fn rearm(&mut self, stamp: Stamp, ruling: &mut Ruling) {
        let earliest = self.lines.iter().flatten().filter_map(|lot| lot.due).min();
        ruling.alarm = self.alarm.rearm(stamp, self.shown, earliest);
    }

    fn turn_away(ticket: u64, cause: TurnedAway, ruling: &mut Ruling) {
        ruling.words.push(word(ticket, Verdict::TurnedAway(cause)));
    }

    fn admit(&mut self, ticket: u64, key: u64, at: Duration, ruling: &mut Ruling) {
        let retained = self.pledges.get(&key).copied();
        let berth = match retained {
            Some(pledge) => pledge.berth,
            None => {
                let Some(berth) = self.route(key) else {
                    return Self::turn_away(ticket, TurnedAway::NoSuchBerth, ruling);
                };
                if self.pledges.len() >= self.seats
                    && (self.eviction == Eviction::Refuse || self.resting.is_empty())
                {
                    return Self::turn_away(ticket, TurnedAway::LedgerFull, ruling);
                }
                berth
            }
        };
        let place = usize::from(berth);
        match self.hands[place] {
            Hand::Free => {}
            Hand::Carrying(_) | Hand::Refitting => {
                if self.lines[place].len() >= self.room {
                    return Self::turn_away(ticket, TurnedAway::LineFull, ruling);
                }
            }
            // A quarantined berth keeps what it has and takes nothing new.
            Hand::Quarantined | Hand::Gone => {
                return Self::turn_away(ticket, TurnedAway::BerthGone, ruling);
            }
        }
        let pledge = match retained {
            Some(pledge) => pledge,
            None => {
                if self.pledges.len() >= self.seats {
                    let evicted = self.resting.remove(0);
                    let Some(removed) = self.pledges.remove(&evicted) else {
                        panic!("a resting key is pledged");
                    };
                    ruling.heralds.push(Herald::Evicted {
                        generation: removed.epoch,
                    });
                }
                self.pledge_anew(key, berth)
            }
        };
        *self.aloft.entry(pledge.epoch).or_default() += 1;
        self.resting.retain(|resting| *resting != key);
        self.sealed.insert(ticket, pledge.epoch);
        ruling.words.push(word(ticket, Verdict::Admitted));
        ruling.seals.push((ticket, pledge));
        let due = self.patience.map(|patience| at + patience);
        if due.is_some_and(|due| self.shown.is_some_and(|shown| due <= shown)) {
            ruling
                .words
                .push(word(ticket, Verdict::Unserved(Unserved::Overdue)));
            self.let_go(ticket);
            return;
        }
        if self.hands[place] == Hand::Free {
            self.hands[place] = Hand::Carrying(ticket);
            ruling.loads.push((berth, ticket));
            return;
        }
        self.lines[place].push(Lot {
            ticket,
            epoch: pledge.epoch,
            due,
        });
        if !self.rotas[place].contains(&pledge.epoch) {
            self.rotas[place].push(pledge.epoch);
        }
    }

    fn submit(&mut self, ticket: u64, key: u64, at: Duration) -> Ruling {
        let mut ruling = Ruling::default();
        self.show(at);
        // A pool at one of its bounds returns what expired before it judges the newcomer.
        if self.pledges.len() >= self.seats || self.lines.iter().any(|line| line.len() >= self.room)
        {
            self.overdue_everywhere(&mut ruling);
        }
        self.admit(ticket, key, at, &mut ruling);
        self.rearm(Stamp::Present, &mut ruling);
        ruling
    }

    fn finish(&mut self, berth: usize, at: Duration) -> Ruling {
        let mut ruling = Ruling::default();
        self.show(at);
        let Hand::Carrying(ticket) = self.hands[berth] else {
            panic!("only a carrying berth finishes");
        };
        ruling.words.push(word(
            ticket,
            Verdict::Stowed {
                berth: berth_of(berth),
            },
        ));
        self.let_go(ticket);
        self.hands[berth] = Hand::Free;
        self.serve(berth, &mut ruling);
        self.rearm(Stamp::Present, &mut ruling);
        ruling
    }

    /// One crew stops. A berth that is never restaffed returns its line and loses its pledges.
    fn lose(&mut self, berth: usize, at: Duration) -> Ruling {
        let mut ruling = Ruling::default();
        self.show(at);
        if let Hand::Carrying(ticket) = self.hands[berth] {
            ruling.words.push(word(
                ticket,
                Verdict::Abandoned {
                    berth: berth_of(berth),
                    cause: Abandoned::CrewGone,
                },
            ));
            self.let_go(ticket);
        }
        match self.rehire {
            Rehire::Always => self.hands[berth] = Hand::Refitting,
            Rehire::Never => {
                self.hands[berth] = Hand::Gone;
                ruling.heralds.push(Herald::Retired {
                    berth: berth_of(berth),
                });
                let stranded: Vec<u64> =
                    self.lines[berth].drain(..).map(|lot| lot.ticket).collect();
                self.rotas[berth].clear();
                for ticket in stranded {
                    ruling
                        .words
                        .push(word(ticket, Verdict::Unserved(Unserved::BerthGone)));
                    self.let_go(ticket);
                }
                let before = self.pledges.len();
                self.pledges
                    .retain(|_, pledge| usize::from(pledge.berth) != berth);
                ruling.complaints = before - self.pledges.len();
                let pledges = &self.pledges;
                self.resting.retain(|key| pledges.contains_key(key));
            }
        }
        self.rearm(Stamp::Present, &mut ruling);
        ruling
    }

    fn rejoin(&mut self, berth: usize) -> Ruling {
        let mut ruling = Ruling::default();
        assert_eq!(self.hands[berth], Hand::Refitting);
        self.hands[berth] = Hand::Free;
        self.serve(berth, &mut ruling);
        self.rearm(Stamp::Absent, &mut ruling);
        ruling
    }

    fn ring(&mut self, generation: u64) -> Ruling {
        let mut ruling = Ruling::default();
        if let Some(deadline) = self.alarm.ring(generation) {
            self.show(deadline);
        }
        self.overdue_everywhere(&mut ruling);
        self.rearm(Stamp::Absent, &mut ruling);
        ruling
    }

    fn idle_turn(&mut self) -> Ruling {
        let mut ruling = Ruling::default();
        self.rearm(Stamp::Absent, &mut ruling);
        ruling
    }

    /// Shutdown reports every pledge removed, returns each berth's line, then fails what is
    /// carried.
    fn close(&mut self) -> Ruling {
        let mut ruling = Ruling {
            complaints: self.pledges.len(),
            ..Ruling::default()
        };
        self.pledges.clear();
        self.resting.clear();
        for line in &mut self.lines {
            ruling.words.extend(
                line.drain(..)
                    .map(|lot| word(lot.ticket, Verdict::Unserved(Unserved::Closing))),
            );
        }
        for (berth, hand) in self.hands.iter().enumerate() {
            if let Hand::Carrying(ticket) = hand {
                ruling.words.push(word(
                    *ticket,
                    Verdict::Abandoned {
                        berth: berth_of(berth),
                        cause: Abandoned::Closing,
                    },
                ));
            }
        }
        ruling
    }

    fn judge(&mut self, plea: Plea) -> Answer {
        let (Plea::Move { key, expect, .. } | Plea::Release { key, expect }) = plea;
        let retained = self.pledges.get(&key).copied();
        let actual = retained.map(|pledge| pledge.epoch);
        let held = match expect {
            Expect::Absent => None,
            Expect::Epoch(epoch) => Some(epoch),
            // No pledge of this pool is the one another pool issued.
            Expect::Foreign => return Answer::Refused(Refusal::Stale { actual }),
        };
        if held != actual {
            return Answer::Refused(Refusal::Stale { actual });
        }
        let berth = match plea {
            Plea::Move { berth, .. } => berth,
            Plea::Release { .. } => {
                return match self.pledges.remove(&key) {
                    Some(removed) => {
                        self.resting.retain(|resting| *resting != key);
                        Answer::Unbound(removed)
                    }
                    None => Answer::AlreadyUnbound,
                };
            }
        };
        let Some(hand) = self.hands.get(usize::from(berth)) else {
            return Answer::Refused(Refusal::NoSuchBerth);
        };
        if matches!(hand, Hand::Quarantined | Hand::Gone) {
            return Answer::Refused(Refusal::BerthGone);
        }
        match retained {
            None if self.pledges.len() >= self.seats => Answer::Refused(Refusal::LedgerFull),
            None => {
                self.resting.push(key);
                Answer::Bound(self.pledge_anew(key, berth))
            }
            Some(current) if current.berth == berth => Answer::Unchanged(current),
            Some(prior) => {
                self.resting.retain(|resting| *resting != key);
                self.resting.push(key);
                Answer::Moved {
                    prior,
                    current: self.pledge_anew(key, berth),
                }
            }
        }
    }

    fn plead(&mut self, plea: Plea) -> Ruling {
        let mut ruling = Ruling {
            answer: Some(self.judge(plea)),
            ..Ruling::default()
        };
        self.rearm(Stamp::Absent, &mut ruling);
        ruling
    }
}

// ---------------------------------------------------------------------------------------------
// A running exchange beside its law
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
struct Floorplan {
    berths: u8,
    room: usize,
    patience: Option<Duration>,
    seats: usize,
    eviction: Eviction,
    rehire: Rehire,
}

/// The berth the selector names: each key's residue, and one residue past the roster.
fn berth_for_two(key: &u64) -> Berth {
    named_berth(*key % 3, 2)
}

fn berth_for_one(key: &u64) -> Berth {
    named_berth(*key % 2, 1)
}

fn berth_for_three(key: &u64) -> Berth {
    named_berth(*key % 4, 3)
}

/// The berth that no exchange declares.
const ANNEX: Berth = Berth(200);

fn named_berth(residue: u64, berths: u64) -> Berth {
    if residue < berths {
        Berth(u8::try_from(residue).unwrap_or_else(|_| panic!("a short roster")))
    } else {
        ANNEX
    }
}

fn exchange(
    layout: Floorplan,
    together: usize,
    recovery: PoolRecovery<Shipyard>,
    drain: ActorDrainPolicy,
) -> (Active<Exchange>, Vec<Hiring>) {
    let selector: fn(&u64) -> Berth = match layout.berths {
        1 => berth_for_one,
        2 => berth_for_two,
        _ => berth_for_three,
    };
    let retention = match layout.eviction {
        Eviction::Refuse => KeyRetentionPolicy::RejectWhenFull,
        Eviction::OldestIdle => KeyRetentionPolicy::EvictIdleLru,
    };
    let begun = router::builder(
        |_: &Berth| WorkerSubmission::new(Stevedore),
        berths(layout.berths),
        selector,
        router::Config {
            startup: StartupLimit::new(together)
                .unwrap_or_else(|_| panic!("a crew is inducted at a time")),
            recovery,
            backlog: BacklogCapacity::new(layout.room),
            dwell: layout.patience.map(|patience| {
                QueueDwell::new(patience).unwrap_or_else(|_| panic!("a positive dwell"))
            }),
            bindings: BindingCapacity::new(layout.seats)
                .unwrap_or_else(|_| panic!("a positive ledger"))
                .with_retention(retention),
            shutdown: drain,
            diagnostics: DiagnosticDisposition::deliver_to(LOGBOOK),
        },
    )
    .publish_lifecycle(GAZETTE)
    .with_replies::<Slips>()
    .build()
    .unwrap_or_else(|_| panic!("every berth has a first crew"))
    .initialize()
    .unwrap_or_else(|error| panic!("the exchange opens: {error}"));
    let watches = begun.actions.sends.worker_observations.len();
    let hirings: Vec<Hiring> = begun.actions.creates.into_iter().collect();
    assert_eq!(watches, hirings.len(), "each first crew is watched");
    (begun.behavior, hirings)
}

/// How a returned command is sent again.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Mend {
    /// With a new slip attached.
    Resealed,
    /// As it returned: its one slip was spent on the refusal.
    Bare,
}

/// A command a reply returned, with what it asked and the request it named.
struct Shelved {
    command: Pleading,
    plea: Plea,
    request: BindingRequestId,
}

/// One binding command in flight: the slip it carries and exactly what it said.
struct Sent {
    serial: u64,
    plea: Plea,
    request: BindingRequestId,
    expected: BindingExpectation,
}

struct Floor {
    pool: Active<Exchange>,
    law: LedgerLaw,
    origin: Instant,
    now: Duration,
    crews: Vec<Option<CreationId>>,
    held: BTreeMap<u8, Assignment<Cargo>>,
    registry: Registry,
    /// The key and sealed pledge of every admitted ticket.
    keys: BTreeMap<u64, u64>,
    seals: BTreeMap<u64, Pledge>,
    /// Every generation this pool showed, by its ordinal, with the epoch the law knows it by.
    rosetta: BTreeMap<u64, (u64, BindingGeneration)>,
    /// Generations of another pool that carry the same ordinals.
    foreign: Vec<BindingGeneration>,
    shelved: Vec<Shelved>,
    /// The epoch of every pledge the pool evicted, in order.
    evicted: Vec<u64>,
    tickets: u64,
    requests: u64,
    alarms: Vec<(TimerGeneration, Duration)>,
}

/// Three generations issued by a pool of its own.
fn foreign_generations() -> Vec<BindingGeneration> {
    let (mut other, _) = exchange(
        Floorplan {
            berths: 1,
            room: 1,
            patience: None,
            seats: 4,
            eviction: Eviction::Refuse,
            rehire: Rehire::Never,
        },
        1,
        PoolRecovery::temporary(PoolFailureReaction::RetireRole),
        ActorDrainPolicy::WaitForActorGraph,
    );
    (0..3_u64)
        .map(|key| {
            let acted = other
                .receive(
                    Quay(1),
                    KeyedCommand::rebalance(
                        BindingRequestId::new(key),
                        key * 2,
                        BindingExpectation::Absent,
                        Berth(0),
                        Slip::issue(key),
                    ),
                )
                .unwrap_or_else(|error| panic!("the other exchange binds: {error}"));
            let Stamped { outcome, .. } = only(exchange_turn(acted).replies);
            let BindingReply::Bound { current, .. } = outcome else {
                panic!("an absent key is bound");
            };
            current.generation().clone()
        })
        .collect()
}

impl Floor {
    fn open(layout: Floorplan) -> Self {
        let recovery = match layout.rehire {
            Rehire::Always => PoolRecovery::permanent(Shipyard, generous()),
            Rehire::Never => PoolRecovery::temporary(PoolFailureReaction::RetireRole),
        };
        let (mut pool, hirings) = exchange(
            layout,
            usize::from(layout.berths),
            recovery,
            ActorDrainPolicy::WaitForActorGraph,
        );
        let mut crews = Vec::new();
        for hiring in hirings {
            let (crew, ready) = muster(&mut pool, hiring);
            assert_eq!(ready.silent(), Wake::still());
            crews.push(Some(crew));
        }
        Self {
            pool,
            law: LedgerLaw::new(layout),
            origin: Instant::now(),
            now: Duration::ZERO,
            crews,
            held: BTreeMap::new(),
            registry: Registry::default(),
            keys: BTreeMap::new(),
            seals: BTreeMap::new(),
            rosetta: BTreeMap::new(),
            foreign: foreign_generations(),
            shelved: Vec::new(),
            evicted: Vec::new(),
            tickets: 0,
            requests: 0,
            alarms: Vec::new(),
        }
    }

    fn berth_at(&self, mooring: Mooring) -> u8 {
        let place = self
            .crews
            .iter()
            .position(|crew| crew.is_some_and(|crew| crew_mooring(crew) == mooring));
        let Some(place) = place else {
            panic!("work went to a mooring no current crew holds");
        };
        berth_of(place)
    }

    /// The epoch the law knows a generation by. A generation never seen is the next epoch, and
    /// its ordinal is above every ordinal this pool showed before.
    fn epoch_of(&mut self, generation: &BindingGeneration) -> u64 {
        let ordinal = generation.get();
        if let Some((epoch, known)) = self.rosetta.get(&ordinal) {
            assert!(known == generation, "one ordinal names two generations");
            return *epoch;
        }
        let newest = self.rosetta.keys().next_back().copied();
        assert!(
            newest < Some(ordinal),
            "a generation was issued out of order"
        );
        let epoch = u64::try_from(self.rosetta.len())
            .unwrap_or_else(|_| panic!("the epochs shown are counted in sixty-four bits"))
            + 1;
        self.rosetta.insert(ordinal, (epoch, generation.clone()));
        epoch
    }

    fn pledge_of(&mut self, evidence: &BindingEvidence<Berth>) -> Pledge {
        Pledge {
            berth: evidence.role().0,
            epoch: self.epoch_of(evidence.generation()),
        }
    }

    /// The pledge an outcome carries is the one its ticket was admitted under.
    fn same_seal(&mut self, ticket: u64, evidence: &BindingEvidence<Berth>) -> Pledge {
        let pledge = self.pledge_of(evidence);
        assert_eq!(
            self.seals.get(&ticket),
            Some(&pledge),
            "ticket {ticket} ended under another pledge"
        );
        pledge
    }

    fn read(
        &mut self,
        mooring: Mooring,
        report: ExchangeReport,
        seals: &mut Vec<(u64, Pledge)>,
    ) -> Word {
        let spoken = match report {
            KeyedOutcome::Accepted {
                submission,
                job,
                binding,
            } => {
                let ticket = submission.get();
                self.registry.enrol(job, ticket);
                let pledge = self.pledge_of(&binding);
                self.seals.insert(ticket, pledge);
                seals.push((ticket, pledge));
                word(ticket, Verdict::Admitted)
            }
            KeyedOutcome::Rejected {
                submission,
                key,
                payload,
                reason,
            } => {
                let ticket = submission.get();
                assert_eq!(payload, Cargo(ticket), "a refusal kept the cargo");
                assert_eq!(self.keys.get(&ticket), Some(&key), "a refusal kept the key");
                let cause = match reason {
                    KeyedAdmissionRejection::ShuttingDown => TurnedAway::Closing,
                    KeyedAdmissionRejection::BindingCapacityExhausted => TurnedAway::LedgerFull,
                    KeyedAdmissionRejection::UnknownSelectedRole => TurnedAway::NoSuchBerth,
                    KeyedAdmissionRejection::RoleUnavailable => TurnedAway::BerthGone,
                    KeyedAdmissionRejection::RoleBacklogFull => TurnedAway::LineFull,
                    KeyedAdmissionRejection::NoRecoverableWorkers => TurnedAway::NoCrew,
                    KeyedAdmissionRejection::BindingGenerationExhausted
                    | KeyedAdmissionRejection::JobCorrelationExhausted
                    | KeyedAdmissionRejection::AssignmentCorrelationExhausted => {
                        TurnedAway::Elsewhere
                    }
                };
                word(ticket, Verdict::TurnedAway(cause))
            }
            KeyedOutcome::Completed {
                job,
                binding,
                worker_result,
            } => {
                let ticket = self.registry.ticket(&job);
                assert_eq!(
                    worker_result,
                    Stowed(ticket),
                    "a completion carries another result"
                );
                let Pledge { berth, .. } = self.same_seal(ticket, &binding);
                word(ticket, Verdict::Stowed { berth })
            }
            KeyedOutcome::ReturnedQueued {
                job,
                binding,
                payload,
                reason,
            } => {
                let ticket = self.registry.ticket(&job);
                assert_eq!(
                    payload,
                    Cargo(ticket),
                    "a queued return carries another cargo"
                );
                self.same_seal(ticket, &binding);
                let cause = match reason {
                    KeyedQueuedReturnReason::DwellExceeded => Unserved::Overdue,
                    KeyedQueuedReturnReason::PoolShutdown => Unserved::Closing,
                    KeyedQueuedReturnReason::RolePermanentlyUnavailable => Unserved::BerthGone,
                    KeyedQueuedReturnReason::NoRecoverableWorkers => Unserved::NoCrew,
                    _ => Unserved::Elsewhere,
                };
                word(ticket, Verdict::Unserved(cause))
            }
            KeyedOutcome::AssignedFailed {
                job,
                binding,
                reason,
            } => {
                let ticket = self.registry.ticket(&job);
                let Pledge { berth, .. } = self.same_seal(ticket, &binding);
                word(
                    ticket,
                    Verdict::Abandoned {
                        berth,
                        cause: exchange_abandonment(reason),
                    },
                )
            }
            KeyedOutcome::ReturnedAssigned {
                job,
                binding,
                payload,
                reason,
            } => {
                let ticket = self.registry.ticket(&job);
                assert_eq!(
                    payload,
                    Cargo(ticket),
                    "an assigned return carries another cargo"
                );
                let Pledge { berth, .. } = self.same_seal(ticket, &binding);
                word(
                    ticket,
                    Verdict::HandedBack {
                        berth,
                        cause: exchange_abandonment(reason),
                    },
                )
            }
        };
        self.registry.record(spoken, mooring)
    }

    /// Read one binding reply. A returned command must be the command that was sent.
    fn heard(&mut self, reply: Pleaded, sent: Sent) -> Answer {
        let Stamped {
            serial: answered,
            outcome,
        } = reply;
        assert_eq!(answered, sent.serial, "a reply spent another slip");
        let asked = sent.request;
        let (Plea::Move { key, .. } | Plea::Release { key, .. }) = sent.plea;
        match outcome {
            BindingReply::Bound { request, current } => {
                assert_eq!(request, asked);
                Answer::Bound(self.pledge_of(&current))
            }
            BindingReply::Rebalanced {
                request,
                prior,
                current,
            } => {
                assert_eq!(request, asked);
                let prior = self.pledge_of(&prior);
                Answer::Moved {
                    prior,
                    current: self.pledge_of(&current),
                }
            }
            BindingReply::Unchanged { request, current } => {
                assert_eq!(request, asked);
                Answer::Unchanged(self.pledge_of(&current))
            }
            BindingReply::Unbound {
                request,
                key: unbound,
                removed,
            } => {
                assert_eq!(request, asked);
                assert_eq!(unbound, key, "another key was unbound");
                Answer::Unbound(self.pledge_of(&removed))
            }
            BindingReply::AlreadyUnbound { command } => {
                self.shelve(command, sent);
                Answer::AlreadyUnbound
            }
            BindingReply::Rejected { command, reason } => {
                self.shelve(command, sent);
                Answer::Refused(match reason {
                    BindingRejection::StaleExpectation { actual } => Refusal::Stale {
                        actual: match actual {
                            BindingExpectation::Absent => None,
                            BindingExpectation::Exact(generation) => {
                                Some(self.epoch_of(&generation))
                            }
                        },
                    },
                    BindingRejection::UnknownTarget => Refusal::NoSuchBerth,
                    BindingRejection::TargetUnavailable => Refusal::BerthGone,
                    BindingRejection::BindingCapacityExhausted => Refusal::LedgerFull,
                    BindingRejection::GenerationExhausted | BindingRejection::ShuttingDown => {
                        Refusal::Elsewhere
                    }
                })
            }
        }
    }

    /// A returned command is the command that was sent, whole.
    fn shelve(&mut self, command: Pleading, sent: Sent) {
        let (Plea::Move { key, .. } | Plea::Release { key, .. }) = sent.plea;
        assert_eq!(
            command.request(),
            sent.request,
            "a returned command lost its request"
        );
        assert_eq!(*command.key(), key, "a returned command lost its key");
        assert!(
            *command.expectation() == sent.expected,
            "a returned command lost its expectation"
        );
        self.shelved.push(Shelved {
            command,
            plea: sent.plea,
            request: sent.request,
        });
    }

    /// The expectation a command carries. A foreign expectation names the other pool's
    /// generation with the ordinal of the key's own pledge whenever that pool issued one.
    fn expectation(&self, key: u64, expect: Expect) -> BindingExpectation {
        match expect {
            Expect::Absent => BindingExpectation::Absent,
            Expect::Foreign => {
                let twin = self.law.pledges.get(&key).and_then(|pledge| {
                    let own = self
                        .rosetta
                        .iter()
                        .find(|(_, (epoch, _))| *epoch == pledge.epoch);
                    own.and_then(|(ordinal, _)| {
                        self.foreign.iter().find(|other| other.get() == *ordinal)
                    })
                });
                BindingExpectation::Exact(twin.unwrap_or(&self.foreign[0]).clone())
            }
            Expect::Epoch(epoch) => {
                let shown = self.rosetta.values().find(|(known, _)| *known == epoch);
                let Some((_, generation)) = shown else {
                    panic!("an expected epoch was shown before");
                };
                BindingExpectation::Exact(generation.clone())
            }
        }
    }

    /// Read one turn against its ruling, deliver its work, and acknowledge its dwell timer.
    fn settle(
        &mut self,
        turn: ExchangeTurn,
        ruling: &Ruling,
        mut wake: Wake,
        sent: Option<Sent>,
    ) -> Vec<(u8, u64)> {
        let mut seen = Ruling::default();
        wake.work = ruling.loads.len();
        wake.schedules = usize::from(ruling.alarm.is_some());
        wake.complaints += ruling.complaints;
        let mut observed = turn.wake();
        seen.complaints = ruling.complaints;
        let lifecycle = core::mem::take(&mut observed.heralds);
        let mut published = Vec::new();
        for herald in lifecycle {
            match herald {
                Herald::Evicted { generation } => {
                    let Some((epoch, _)) = self.rosetta.get(&generation) else {
                        panic!("an evicted generation was shown before");
                    };
                    seen.heralds.push(Herald::Evicted { generation: *epoch });
                    self.evicted.push(*epoch);
                }
                Herald::Retired { .. } => seen.heralds.push(herald),
                Herald::Readmitted { .. } | Herald::Returned { .. } => published.push(herald),
            }
        }
        observed.heralds = published;
        for (mooring, report) in turn.outcomes {
            let spoken = self.read(mooring, report, &mut seen.seals);
            seen.words.push(spoken);
        }
        let mut replies = turn.replies.into_iter();
        if let Some(reply) = replies.next() {
            let Some(sent) = sent else {
                panic!("a reply answered no command of this turn");
            };
            seen.answer = Some(self.heard(reply, sent));
        }
        let extra = replies.count();
        assert_eq!(extra, 0, "one command has one reply");
        let mut receipts = Vec::new();
        for work in turn.work {
            let (receipt, held) = offer(work, Gangway::Lowered);
            let Some((mooring, assignment)) = held else {
                panic!("a lowered gangway keeps the work");
            };
            let berth = self.berth_at(mooring);
            seen.loads.push((berth, assignment.payload().0));
            let displaced = self.held.insert(berth, assignment);
            assert!(displaced.is_none(), "one crew holds one cargo");
            receipts.push(receipt);
        }
        for schedule in &turn.schedules {
            assert_eq!(
                schedule.id,
                TimerId(u64::MAX),
                "only the dwell timer is armed here"
            );
            seen.alarm = Some((schedule.generation.0, schedule.after));
            let deadline = self.law.alarm.armed.unwrap_or_default();
            self.alarms.push((schedule.generation, deadline));
        }
        assert_eq!(seen, *ruling);
        assert_eq!(observed, wake);
        for receipt in receipts {
            let quiet = self.law.idle_turn();
            assert_eq!(quiet, Ruling::default());
            let receipted = self.pool.signal(Signal::Delivered(receipt));
            assert_eq!(receipted.silent(), Wake::still());
        }
        for schedule in turn.schedules {
            let quiet = self.law.idle_turn();
            assert_eq!(quiet, Ruling::default());
            let acknowledged = self.pool.signal(Signal::Scheduled(SettledItem::Attempted(
                ItemSettlement::Accepted(TimerScheduled {
                    id: schedule.id,
                    generation: schedule.generation,
                }),
            )));
            assert_eq!(acknowledged.silent(), Wake::still());
        }
        seen.loads
    }

    fn submit_stamped(&mut self, key: u64, at: Duration) -> u64 {
        self.tickets += 1;
        let ticket = self.tickets;
        self.keys.insert(ticket, key);
        let ruling = self.law.submit(ticket, key, at);
        let acted = self
            .pool
            .receive(
                Quay(1),
                KeyedCommand::submit(
                    SubmissionId::new(ticket),
                    key,
                    Cargo(ticket),
                    EstablishedRecipient::<ExchangeCustomer>::issued(Mooring(ticket)),
                    Admission {
                        submitted_at: self.origin + at,
                        flow: FlowId::new(ticket),
                    },
                ),
            )
            .unwrap_or_else(|error| panic!("a submission failed the exchange: {error}"));
        self.settle(exchange_turn(acted), &ruling, Wake::still(), None);
        ticket
    }

    fn submit(&mut self, key: u64) -> u64 {
        self.submit_stamped(key, self.now)
    }

    fn finish(&mut self, berth: u8) -> Vec<(u8, u64)> {
        let Some(assignment) = self.held.remove(&berth) else {
            panic!("berth {berth} holds no cargo");
        };
        let Some(crew) = self.crews[usize::from(berth)] else {
            panic!("berth {berth} has no crew");
        };
        let stowed = Stowed(assignment.payload().0);
        let report = assignment.complete(stowed).into_inner();
        let ruling = self.law.finish(usize::from(berth), self.now);
        let turn = self.pool.signal(Signal::Finished(ChildReport::new(
            crew,
            report,
            self.origin + self.now,
        )));
        self.settle(turn, &ruling, Wake::still(), None)
    }

    fn lose(&mut self, berth: u8) {
        let Some(crew) = self.crews[usize::from(berth)].take() else {
            panic!("berth {berth} has no crew");
        };
        self.held.retain(|holder, _| *holder != berth);
        let ruling = self.law.lose(usize::from(berth), self.now);
        let mut turn = self.pool.signal(Signal::Stopped(ChildStopped::new(
            crew,
            Err(Crash::Failed),
            self.origin + self.now,
        )));
        let refits = core::mem::take(&mut turn.refits);
        match self.law.rehire {
            Rehire::Never => assert!(refits.is_empty(), "a temporary crew is never replaced"),
            Rehire::Always => assert_eq!(refits.len(), 1, "a permanent crew is replaced"),
        }
        self.settle(turn, &ruling, Wake::still(), None);
        if self.law.rehire == Rehire::Always {
            self.refit(berth, only(refits));
        }
    }

    fn refit(&mut self, berth: u8, refit: Refit) {
        let (receipt, mut starting) = refit.start();
        let (_, role) = starting.source_and_role();
        assert_eq!(*role, Berth(berth), "the yard refits another berth");
        let quiet = self.law.idle_turn();
        let started = self
            .pool
            .signal(Signal::RefitStarted(SettledItem::Attempted(
                ItemSettlement::Accepted(receipt),
            )));
        self.settle(started, &quiet, Wake::still(), None);
        let ControlFlow::Break(refitted) = starting.accept(WorkerSubmission::new(Stevedore)) else {
            panic!("one berth completes one refit");
        };
        let quiet = self.law.idle_turn();
        let mut launched = self.pool.signal(Signal::RefitReturned(refitted));
        let hiring = only(core::mem::take(&mut launched.hirings));
        let mut wake = Wake::still();
        wake.watches = 1;
        assert!(
            matches!(launched.heralds[..], [Herald::Readmitted { berth: named, .. }] if named == berth),
            "one readmission names the berth"
        );
        wake.heralds.clone_from(&launched.heralds);
        self.settle(launched, &quiet, wake, None);

        let crew = hiring.id();
        let quiet = self.law.idle_turn();
        let mut boarding = self.pool.signal(Signal::Hired(boarded(hiring)));
        let induction = only(core::mem::take(&mut boarding.inductions));
        self.settle(boarding, &quiet, Wake::still(), None);
        self.crews[usize::from(berth)] = Some(crew);

        let ruling = self.law.rejoin(usize::from(berth));
        let ready = self.pool.signal(Signal::Inducted(
            induction.resolve(WorkerInitializationOutcome::Ready),
        ));
        let mut wake = Wake::still();
        assert!(
            matches!(ready.heralds[..], [Herald::Returned { berth: named, .. }] if named == berth),
            "one return names the berth"
        );
        wake.heralds.clone_from(&ready.heralds);
        self.settle(ready, &ruling, wake, None);
    }

    fn ring(&mut self, generation: TimerGeneration) {
        let ruling = self.law.ring(generation.0);
        let turn = self.pool.signal(Signal::Elapsed(TimerElapsed::new(
            TimerId(u64::MAX),
            generation,
        )));
        self.settle(turn, &ruling, Wake::still(), None);
    }

    fn pass(&mut self, pause: Duration) {
        self.now += pause;
        while let Some((generation, deadline)) = self.alarms.last().copied() {
            if self.law.alarm.armed != Some(deadline) || deadline > self.now {
                return;
            }
            self.ring(generation);
        }
    }

    /// Send one binding command with its own slip, and return what the pool answered.
    fn plead(&mut self, plea: Plea) -> Answer {
        self.requests += 1;
        let request = BindingRequestId::new(self.requests);
        let serial = 7_000 + self.requests;
        let (Plea::Move { key, expect, .. } | Plea::Release { key, expect }) = plea;
        let expected = self.expectation(key, expect);
        let command = match plea {
            Plea::Move { berth, .. } => KeyedCommand::rebalance(
                request,
                key,
                expected.clone(),
                if usize::from(berth) < self.crews.len() {
                    Berth(berth)
                } else {
                    ANNEX
                },
                Slip::issue(serial),
            ),
            Plea::Release { .. } => {
                KeyedCommand::unbind(request, key, expected.clone(), Slip::issue(serial))
            }
        };
        let ruling = self.law.plead(plea);
        let acted = self
            .pool
            .receive(Quay(1), command)
            .unwrap_or_else(|error| panic!("a binding command failed the exchange: {error}"));
        self.settle(
            exchange_turn(acted),
            &ruling,
            Wake::still(),
            Some(Sent {
                serial,
                plea,
                request,
                expected,
            }),
        );
        let Some(answer) = ruling.answer else {
            panic!("a binding command is answered");
        };
        answer
    }

    /// What a generated command expects of `key`.
    fn claim(&self, key: u64, claim: Claim) -> Expect {
        match claim {
            Claim::Absent => Expect::Absent,
            Claim::Foreign => Expect::Foreign,
            Claim::Present => self
                .law
                .pledges
                .get(&key)
                .map_or(Expect::Absent, |pledge| Expect::Epoch(pledge.epoch)),
            Claim::Earlier { pick } => match self.law.epochs {
                0 => Expect::Absent,
                issued => Expect::Epoch(1 + pick % issued),
            },
        }
    }

    /// Send a returned command again, and return what the pool answered. Without a new slip it
    /// can reach no caller.
    fn retry(&mut self, pick: usize, mend: Mend) -> Option<Answer> {
        if self.shelved.is_empty() {
            return None;
        }
        let place = pick % self.shelved.len();
        let Shelved {
            command,
            plea,
            request,
        } = self.shelved.remove(place);
        self.requests += 1;
        let serial = 7_000 + self.requests;
        let expected = command.expectation().clone();
        let (command, ruling, wake, sent) = match mend {
            Mend::Bare => (command, self.law.idle_turn(), Wake::complaining(1), None),
            Mend::Resealed => (
                command.with_reply(Slip::issue(serial)),
                self.law.plead(plea),
                Wake::still(),
                Some(Sent {
                    serial,
                    plea,
                    request,
                    expected,
                }),
            ),
        };
        let acted = self
            .pool
            .receive(Quay(1), KeyedCommand::binding(command))
            .unwrap_or_else(|error| panic!("a retried command failed the exchange: {error}"));
        self.settle(exchange_turn(acted), &ruling, wake, sent);
        ruling.answer
    }

    fn close(mut self) {
        let ruling = self.law.close();
        let mut turn = self.pool.close();
        let dismissals = core::mem::take(&mut turn.dismissals);
        let crews: Vec<CreationId> = self.crews.iter().flatten().copied().collect();
        assert_eq!(dismissals.len(), crews.len(), "each live crew is dismissed");
        let mut wake = Wake::still();
        if crews.is_empty() {
            wake.course = Course::Ended;
        }
        self.settle(turn, &ruling, wake, None);
        let mut course = Course::Underway;
        for (dismissal, crew) in dismissals.into_iter().zip(crews) {
            assert_eq!(
                course,
                Course::Underway,
                "the exchange stopped before its last crew"
            );
            let resolved =
                self.pool
                    .signal(Signal::Dismissed(EstablishedShutdownResolved::accepted(
                        dismissal,
                    )));
            assert_eq!(resolved.silent(), Wake::still());
            let stopped = self.pool.signal(Signal::Stopped(ChildStopped::new(
                crew,
                Ok(Exit::Normal),
                self.origin + self.now,
            )));
            course = stopped.course;
            let mut wake = stopped.silent();
            wake.course = Course::Underway;
            wake.complaints = 0;
            assert_eq!(wake, Wake::still());
        }
        if !self.crews.iter().all(Option::is_none) {
            assert_eq!(course, Course::Ended, "the drained exchange stops");
        }
        self.registry.audit(Custody::Settled);
    }
}

const fn exchange_abandonment(reason: KeyedAssignedReturnReason) -> Abandoned {
    match reason {
        KeyedAssignedReturnReason::WorkerStopped => Abandoned::CrewGone,
        KeyedAssignedReturnReason::PoolShutdown => Abandoned::Closing,
        KeyedAssignedReturnReason::ContradictoryAssignmentSettlement => Abandoned::Contradicted,
    }
}

// ---------------------------------------------------------------------------------------------
// Key binding: named cases
// ---------------------------------------------------------------------------------------------

const fn floorplan(berths: u8, seats: usize, eviction: Eviction, rehire: Rehire) -> Floorplan {
    Floorplan {
        berths,
        room: 8,
        patience: None,
        seats,
        eviction,
        rehire,
    }
}

/// A burst for one key runs in order at the key's berth. Another key pledged to the same berth
/// waits behind one job of the burst, not behind all of it, and a key pledged elsewhere is not
/// delayed at all.
#[test]
fn a_burst_for_one_key_runs_in_order_and_shares_its_berth() {
    let mut floor = Floor::open(floorplan(2, 8, Eviction::Refuse, Rehire::Never));
    // Keys 0 and 3 select berth 0. Key 1 selects berth 1.
    let burst: Vec<u64> = (0..5).map(|_| floor.submit(0)).collect();
    let neighbour = floor.submit(3);
    let elsewhere = floor.submit(1);
    assert_eq!(
        floor.held.get(&1).map(|held| held.payload().0),
        Some(elsewhere)
    );
    let mut order = Vec::new();
    for _ in 0..5 {
        let loads = floor.finish(0);
        order.extend(loads.into_iter().map(|(_, ticket)| ticket));
    }
    assert_eq!(order, [burst[1], neighbour, burst[2], burst[3], burst[4]]);
    let sealed: BTreeSet<u64> = burst
        .iter()
        .filter_map(|ticket| floor.seals.get(ticket))
        .map(|pledge| pledge.epoch)
        .collect();
    assert_eq!(
        sealed.len(),
        1,
        "one key keeps one pledge through its burst"
    );
    floor.close();
}

/// Moving a key to the berth it is pledged to keeps its generation. Moving it to another berth
/// issues a new one, and work admitted before the move ends where, and as, it was admitted.
#[test]
fn a_move_to_the_same_berth_keeps_the_pledge_and_a_move_elsewhere_renews_it() {
    let mut floor = Floor::open(floorplan(2, 8, Eviction::Refuse, Rehire::Never));
    let first = Pledge { berth: 0, epoch: 1 };
    let second = Pledge { berth: 1, epoch: 2 };
    let before = floor.submit(0);
    assert_eq!(floor.seals.get(&before), Some(&first));
    let kept = floor.plead(Plea::Move {
        key: 0,
        expect: Expect::Epoch(1),
        berth: 0,
    });
    assert_eq!(kept, Answer::Unchanged(first));
    let moved = floor.plead(Plea::Move {
        key: 0,
        expect: Expect::Epoch(1),
        berth: 1,
    });
    assert_eq!(
        moved,
        Answer::Moved {
            prior: first,
            current: second
        }
    );
    let after = floor.submit(0);
    assert_eq!(floor.seals.get(&after), Some(&second));
    assert_eq!(floor.held.get(&1).map(|held| held.payload().0), Some(after));
    let idle = floor.finish(0);
    assert!(idle.is_empty());
    assert_eq!(
        floor.registry.told.get(&before),
        Some(&vec![Verdict::Admitted, Verdict::Stowed { berth: 0 }])
    );
    // An absent key is bound where the command says, whatever its selector would choose.
    let third = Pledge { berth: 0, epoch: 3 };
    let bound = floor.plead(Plea::Move {
        key: 4,
        expect: Expect::Absent,
        berth: 0,
    });
    assert_eq!(bound, Answer::Bound(third));
    let placed = floor.submit(4);
    assert_eq!(floor.seals.get(&placed), Some(&third));
    assert_eq!(
        floor.held.get(&0).map(|held| held.payload().0),
        Some(placed)
    );
    floor.close();
}

/// A command whose expectation is not the key's present pledge changes nothing: not an older
/// generation, not absence, and not another pool's generation with the very same ordinal.
#[test]
fn a_stale_or_foreign_expectation_changes_no_pledge() {
    let mut floor = Floor::open(floorplan(2, 8, Eviction::Refuse, Rehire::Never));
    let held = floor.submit(0);
    let moved = floor.plead(Plea::Move {
        key: 0,
        expect: Expect::Epoch(1),
        berth: 1,
    });
    let present = Pledge { berth: 1, epoch: 2 };
    assert_eq!(
        moved,
        Answer::Moved {
            prior: Pledge { berth: 0, epoch: 1 },
            current: present
        }
    );
    for expect in [Expect::Epoch(1), Expect::Absent, Expect::Foreign] {
        for plea in [
            Plea::Move {
                key: 0,
                expect,
                berth: 0,
            },
            Plea::Release { key: 0, expect },
        ] {
            let answer = floor.plead(plea);
            assert_eq!(
                answer,
                Answer::Refused(Refusal::Stale { actual: Some(2) }),
                "{plea:?}"
            );
        }
    }
    // An absent key is stale for every exact expectation.
    for expect in [Expect::Epoch(2), Expect::Foreign] {
        let answer = floor.plead(Plea::Release { key: 7, expect });
        assert_eq!(answer, Answer::Refused(Refusal::Stale { actual: None }));
    }
    assert_eq!(floor.shelved.len(), 8, "every refusal returned its command");
    let next = floor.submit(0);
    assert_eq!(floor.seals.get(&next), Some(&present));
    assert!(held < next);
    floor.close();
}

/// A berth outside the roster, or one that retired, takes no pledge from a command or from a
/// selector. Retirement returns the berth's line and removes the pledges made to it.
#[test]
fn an_undeclared_or_retired_berth_takes_no_pledge() {
    let mut floor = Floor::open(floorplan(2, 8, Eviction::Refuse, Rehire::Never));
    let unknown = floor.plead(Plea::Move {
        key: 0,
        expect: Expect::Absent,
        berth: 9,
    });
    assert_eq!(unknown, Answer::Refused(Refusal::NoSuchBerth));
    let unrouted = floor.submit(2);
    assert_eq!(
        floor.registry.told.get(&unrouted),
        Some(&vec![Verdict::TurnedAway(TurnedAway::NoSuchBerth)])
    );
    // Keys 1 and 4 select berth 1: one job is held there and two wait.
    let held = floor.submit(1);
    let waiting = [floor.submit(1), floor.submit(4)];
    floor.lose(1);
    assert_eq!(
        floor.registry.told.get(&held),
        Some(&vec![
            Verdict::Admitted,
            Verdict::Abandoned {
                berth: 1,
                cause: Abandoned::CrewGone
            }
        ])
    );
    for ticket in waiting {
        assert_eq!(
            floor.registry.told.get(&ticket),
            Some(&vec![
                Verdict::Admitted,
                Verdict::Unserved(Unserved::BerthGone)
            ])
        );
    }
    let retired = floor.plead(Plea::Move {
        key: 0,
        expect: Expect::Absent,
        berth: 1,
    });
    assert_eq!(retired, Answer::Refused(Refusal::BerthGone));
    let late = floor.submit(1);
    assert_eq!(
        floor.registry.told.get(&late),
        Some(&vec![Verdict::TurnedAway(TurnedAway::BerthGone)])
    );
    // The pledge to the retired berth is gone: the key is absent and can be bound elsewhere.
    let rebound = floor.plead(Plea::Move {
        key: 1,
        expect: Expect::Absent,
        berth: 0,
    });
    assert_eq!(rebound, Answer::Bound(Pledge { berth: 0, epoch: 3 }));
    floor.close();
}

/// Unbinding a key leaves its work in the pool. That work ends under the pledge it was admitted
/// with, and its leaving never lets the key's next pledge rest while that pledge has work.
#[test]
fn work_admitted_before_an_unbind_ends_under_its_own_pledge() {
    let mut floor = Floor::open(floorplan(2, 1, Eviction::OldestIdle, Rehire::Never));
    let held = floor.submit(0);
    let queued = floor.submit(0);
    let unbound = floor.plead(Plea::Release {
        key: 0,
        expect: Expect::Epoch(1),
    });
    assert_eq!(unbound, Answer::Unbound(Pledge { berth: 0, epoch: 1 }));
    let again = floor.plead(Plea::Release {
        key: 0,
        expect: Expect::Absent,
    });
    assert_eq!(again, Answer::AlreadyUnbound);
    let renewed = floor.submit(0);
    assert_eq!(
        floor.seals.get(&renewed),
        Some(&Pledge { berth: 0, epoch: 2 })
    );
    let served = floor.finish(0);
    assert_eq!(served, [(0, queued)]);
    let served = floor.finish(0);
    assert_eq!(served, [(0, renewed)]);
    for ticket in [held, queued] {
        assert_eq!(
            floor.registry.told.get(&ticket),
            Some(&vec![Verdict::Admitted, Verdict::Stowed { berth: 0 }])
        );
    }
    // The one seat belongs to a pledge with work: a second key finds no seat to evict.
    let crowded = floor.submit(1);
    assert_eq!(
        floor.registry.told.get(&crowded),
        Some(&vec![Verdict::TurnedAway(TurnedAway::LedgerFull)])
    );
    assert!(floor.evicted.is_empty());
    let idle = floor.finish(0);
    assert!(idle.is_empty());
    let admitted = floor.submit(1);
    assert_eq!(
        floor.seals.get(&admitted),
        Some(&Pledge { berth: 1, epoch: 3 })
    );
    assert_eq!(floor.evicted, [2]);
    floor.close();
}

/// A full ledger evicts the key that has rested longest, whenever it was admitted, and never a
/// key with work. A binding command never evicts.
#[test]
fn a_full_ledger_evicts_the_key_that_rested_longest_and_never_one_with_work() {
    let mut floor = Floor::open(floorplan(3, 2, Eviction::OldestIdle, Rehire::Never));
    let first = floor.submit(0);
    let second = floor.submit(1);
    let refused = floor.submit(2);
    assert_eq!(
        floor.registry.told.get(&refused),
        Some(&vec![Verdict::TurnedAway(TurnedAway::LedgerFull)])
    );
    // Key 1 rests first although key 0 was admitted first.
    let idle = floor.finish(1);
    assert!(idle.is_empty());
    let idle = floor.finish(0);
    assert!(idle.is_empty());
    let third = floor.submit(2);
    assert_eq!(
        floor.seals.get(&third),
        Some(&Pledge { berth: 2, epoch: 3 })
    );
    assert_eq!(floor.evicted, [2]);
    // Key 2 has work, so the returning key 1 evicts key 0.
    let fourth = floor.submit(1);
    assert_eq!(
        floor.seals.get(&fourth),
        Some(&Pledge { berth: 1, epoch: 4 })
    );
    assert_eq!(floor.evicted, [2, 1]);
    let idle = floor.finish(2);
    assert!(idle.is_empty());
    let bound = floor.plead(Plea::Move {
        key: 4,
        expect: Expect::Absent,
        berth: 0,
    });
    assert_eq!(bound, Answer::Refused(Refusal::LedgerFull));
    assert_eq!(floor.evicted, [2, 1]);
    assert!(first < second);
    floor.close();
}

/// A ledger that refuses keeps every resting key until a command unbinds it.
#[test]
fn a_ledger_that_refuses_keeps_every_resting_key() {
    let mut floor = Floor::open(floorplan(2, 1, Eviction::Refuse, Rehire::Never));
    let first = floor.submit(0);
    let idle = floor.finish(0);
    assert!(idle.is_empty());
    let refused = floor.submit(1);
    assert_eq!(
        floor.registry.told.get(&refused),
        Some(&vec![Verdict::TurnedAway(TurnedAway::LedgerFull)])
    );
    let unbound = floor.plead(Plea::Release {
        key: 0,
        expect: Expect::Epoch(1),
    });
    assert_eq!(unbound, Answer::Unbound(Pledge { berth: 0, epoch: 1 }));
    let admitted = floor.submit(1);
    assert_eq!(
        floor.seals.get(&admitted),
        Some(&Pledge { berth: 1, epoch: 2 })
    );
    assert!(floor.evicted.is_empty());
    assert!(first < refused);
    floor.close();
}

/// A key that was unbound rests nowhere. A full ledger whose other keys all have work has no
/// seat to evict for a newcomer, and evicts nothing.
#[test]
fn an_unbound_key_leaves_no_seat_to_evict() {
    let mut floor = Floor::open(floorplan(3, 2, Eviction::OldestIdle, Rehire::Never));
    let rested = floor.submit(0);
    let idle = floor.finish(0);
    assert!(idle.is_empty());
    let unbound = floor.plead(Plea::Release {
        key: 0,
        expect: Expect::Epoch(1),
    });
    assert_eq!(unbound, Answer::Unbound(Pledge { berth: 0, epoch: 1 }));
    let first = floor.submit(1);
    let second = floor.submit(2);
    let crowded = floor.submit(4);
    assert_eq!(
        floor.registry.told.get(&crowded),
        Some(&vec![Verdict::TurnedAway(TurnedAway::LedgerFull)])
    );
    assert!(floor.evicted.is_empty());
    assert!(rested < first && first < second);
    floor.close();
}

/// The keys of a berth that retired rest nowhere. A full ledger whose other keys all have work
/// has no seat to evict for a newcomer, and evicts nothing.
#[test]
fn the_keys_of_a_retired_berth_leave_no_seat_to_evict() {
    let mut floor = Floor::open(floorplan(3, 2, Eviction::OldestIdle, Rehire::Never));
    let rested = floor.submit(0);
    let idle = floor.finish(0);
    assert!(idle.is_empty());
    floor.lose(0);
    let first = floor.submit(1);
    let second = floor.submit(2);
    let crowded = floor.submit(5);
    assert_eq!(
        floor.registry.told.get(&crowded),
        Some(&vec![Verdict::TurnedAway(TurnedAway::LedgerFull)])
    );
    assert!(floor.evicted.is_empty());
    assert!(rested < first && first < second);
    floor.close();
}

/// A key moved to another berth rests under its new pledge at once, and rests latest: its old
/// work does not keep the new pledge busy, and a key that rested before the move is evicted
/// before it.
#[test]
fn a_moved_key_rests_latest_under_its_new_pledge() {
    // Moved while its old pledge has work: the new pledge has none and can be evicted.
    let mut floor = Floor::open(floorplan(3, 2, Eviction::OldestIdle, Rehire::Never));
    let held = floor.submit(0);
    let moved = floor.plead(Plea::Move {
        key: 0,
        expect: Expect::Epoch(1),
        berth: 1,
    });
    assert_eq!(
        moved,
        Answer::Moved {
            prior: Pledge { berth: 0, epoch: 1 },
            current: Pledge { berth: 1, epoch: 2 },
        }
    );
    let busy = floor.submit(1);
    assert_eq!(floor.seals.get(&busy), Some(&Pledge { berth: 1, epoch: 3 }));
    let newcomer = floor.submit(2);
    assert_eq!(
        floor.seals.get(&newcomer),
        Some(&Pledge { berth: 2, epoch: 4 })
    );
    assert_eq!(floor.evicted, [2], "the moved key's new pledge rested");
    assert_eq!(floor.seals.get(&held), Some(&Pledge { berth: 0, epoch: 1 }));
    floor.close();

    // Moved while it rests: it now rests later than the key that rested after it.
    let mut floor = Floor::open(floorplan(3, 2, Eviction::OldestIdle, Rehire::Never));
    let earlier = floor.submit(0);
    let later = floor.submit(1);
    for berth in [0, 1] {
        let idle = floor.finish(berth);
        assert!(idle.is_empty());
    }
    let moved = floor.plead(Plea::Move {
        key: 0,
        expect: Expect::Epoch(1),
        berth: 2,
    });
    assert_eq!(
        moved,
        Answer::Moved {
            prior: Pledge { berth: 0, epoch: 1 },
            current: Pledge { berth: 2, epoch: 3 },
        }
    );
    let newcomer = floor.submit(4);
    assert_eq!(
        floor.seals.get(&newcomer),
        Some(&Pledge { berth: 0, epoch: 4 })
    );
    assert_eq!(
        floor.evicted,
        [2],
        "the key that rested before the move left"
    );
    assert!(earlier < later);
    floor.close();
}

/// A berth that finishes after a waiting job's deadline does not take that job. The job is
/// returned as overdue in the same turn, and the berth takes its next job that is still in time.
#[test]
fn a_berth_that_finishes_late_takes_no_overdue_job() {
    let mut floor = Floor::open(Floorplan {
        berths: 1,
        room: 4,
        patience: Some(ms(5)),
        seats: 8,
        eviction: Eviction::Refuse,
        rehire: Rehire::Never,
    });
    let held = floor.submit(0);
    let overdue = floor.submit(0);
    floor.now += ms(3);
    let timely = floor.submit(2);
    // No timer fires: the finishing crew's report is the first to show the hour.
    floor.now += ms(3);
    let served = floor.finish(0);
    assert_eq!(served, [(0, timely)]);
    assert_eq!(
        floor.registry.told.get(&overdue),
        Some(&vec![
            Verdict::Admitted,
            Verdict::Unserved(Unserved::Overdue)
        ])
    );
    assert_eq!(
        floor.registry.told.get(&held),
        Some(&vec![Verdict::Admitted, Verdict::Stowed { berth: 0 }])
    );
    floor.close();
}

/// The slip of a returned command was spent on the reply that returned it. Sent again as it
/// came back, the command can answer nobody: the pool reports it and changes no pledge. With a
/// new slip it is judged again.
#[test]
fn a_returned_command_is_judged_again_only_with_a_new_slip() {
    let mut floor = Floor::open(floorplan(2, 8, Eviction::Refuse, Rehire::Never));
    let held = floor.submit(0);
    let bind_elsewhere = Plea::Move {
        key: 0,
        expect: Expect::Absent,
        berth: 1,
    };
    for _ in 0..2 {
        let stale = floor.plead(bind_elsewhere);
        assert_eq!(stale, Answer::Refused(Refusal::Stale { actual: Some(1) }));
    }
    let unbound = floor.plead(Plea::Release {
        key: 0,
        expect: Expect::Epoch(1),
    });
    assert_eq!(unbound, Answer::Unbound(Pledge { berth: 0, epoch: 1 }));
    // Both returned commands now expect exactly what holds. Only the one with a slip binds.
    let unheard = floor.retry(0, Mend::Bare);
    assert_eq!(unheard, None);
    let heard = floor.retry(0, Mend::Resealed);
    assert_eq!(heard, Some(Answer::Bound(Pledge { berth: 1, epoch: 2 })));
    assert_eq!(floor.shelved.len(), 0);
    let next = floor.submit(0);
    assert_eq!(floor.seals.get(&next), Some(&Pledge { berth: 1, epoch: 2 }));
    assert!(held < next);
    floor.close();
}

// ---------------------------------------------------------------------------------------------
// Key binding: generated scripts
// ---------------------------------------------------------------------------------------------

/// What a generated command expects of its key.
#[derive(Clone, Copy, Debug)]
enum Claim {
    Absent,
    /// The key's pledge as it stands.
    Present,
    /// A generation the pool issued at some earlier point.
    Earlier {
        pick: u64,
    },
    Foreign,
}

#[derive(Clone, Copy, Debug)]
enum Trade {
    Submit { key: u64, age: u64 },
    Finish { pick: usize },
    Lose { pick: usize },
    Pass { pause: u64 },
    Drift { pause: u64 },
    Echo { pick: usize },
    Move { key: u64, claim: Claim, berth: u8 },
    Release { key: u64, claim: Claim },
    Retry { pick: usize, mend: Mend },
}

fn claims() -> impl Strategy<Value = Claim> {
    prop_oneof![
        2 => Just(Claim::Absent),
        5 => Just(Claim::Present),
        2 => (0_u64..64).prop_map(|pick| Claim::Earlier { pick }),
        1 => Just(Claim::Foreign),
    ]
}

fn trades() -> impl Strategy<Value = Vec<Trade>> {
    let trade = prop_oneof![
        8 => (0_u64..9, prop_oneof![4 => Just(0_u64), 1 => 0_u64..90]).prop_map(|(key, age)| Trade::Submit { key, age }),
        5 => (0_usize..8).prop_map(|pick| Trade::Finish { pick }),
        1 => (0_usize..8).prop_map(|pick| Trade::Lose { pick }),
        2 => (0_u64..70).prop_map(|pause| Trade::Pass { pause }),
        1 => (0_u64..70).prop_map(|pause| Trade::Drift { pause }),
        1 => (0_usize..8).prop_map(|pick| Trade::Echo { pick }),
        3 => (0_u64..9, claims(), 0_u8..4).prop_map(|(key, claim, berth)| Trade::Move { key, claim, berth }),
        2 => (0_u64..9, claims()).prop_map(|(key, claim)| Trade::Release { key, claim }),
        2 => (0_usize..8, prop_oneof![Just(Mend::Bare), Just(Mend::Resealed)]).prop_map(|(pick, mend)| Trade::Retry { pick, mend }),
    ];
    prop::collection::vec(trade, 0..80)
}

fn floorplans() -> impl Strategy<Value = Floorplan> {
    (
        1_u8..4,
        0_usize..4,
        prop_oneof![Just(None), Just(Some(PATIENCE)), Just(Some(ms(1)))],
        1_usize..5,
        prop_oneof![Just(Eviction::Refuse), Just(Eviction::OldestIdle)],
        prop_oneof![Just(Rehire::Never), Just(Rehire::Always)],
    )
        .prop_map(
            |(berths, room, patience, seats, eviction, rehire)| Floorplan {
                berths,
                room,
                patience,
                seats,
                eviction,
                rehire,
            },
        )
}

fn trade(layout: Floorplan, script: &[Trade]) {
    let mut floor = Floor::open(layout);
    for step in script {
        match *step {
            Trade::Submit { key, age } => {
                let at = floor.now.checked_sub(ms(age)).unwrap_or(Duration::ZERO);
                floor.submit_stamped(key, at);
            }
            Trade::Finish { pick } => {
                let carrying: Vec<u8> = floor.held.keys().copied().collect();
                if !carrying.is_empty() {
                    floor.finish(carrying[pick % carrying.len()]);
                }
            }
            Trade::Lose { pick } => {
                let staffed: Vec<u8> = (0..layout.berths)
                    .filter(|berth| floor.crews[usize::from(*berth)].is_some())
                    .collect();
                if !staffed.is_empty() {
                    floor.lose(staffed[pick % staffed.len()]);
                }
            }
            Trade::Pass { pause } => floor.pass(ms(pause)),
            Trade::Drift { pause } => floor.now += ms(pause),
            Trade::Echo { pick } => {
                if !floor.alarms.is_empty() {
                    let (generation, _) = floor.alarms[pick % floor.alarms.len()];
                    floor.ring(generation);
                }
            }
            Trade::Move { key, claim, berth } => {
                let expect = floor.claim(key, claim);
                floor.plead(Plea::Move { key, expect, berth });
            }
            Trade::Release { key, claim } => {
                let expect = floor.claim(key, claim);
                floor.plead(Plea::Release { key, expect });
            }
            Trade::Retry { pick, mend } => {
                floor.retry(pick, mend);
            }
        }
        floor.registry.audit(Custody::Open);
    }
    floor.close();
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 384,
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    /// Whatever keys arrive and whatever commands move or unbind them, the exchange tells every
    /// customer and every caller what the ledger law tells them, seals each job with the pledge
    /// the law holds, evicts the key the law evicts, and arms the timer the law arms.
    #[test]
    fn the_exchange_follows_the_ledger_law(layout in floorplans(), script in trades()) {
        trade(layout, &script);
    }
}

// ---------------------------------------------------------------------------------------------
// The roster law: one standing per berth and one shared yard
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Tenure {
    Permanent,
    Transient,
    Temporary,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Reaction {
    RetireBerth,
    ClosePool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Pace {
    Immediate,
    Constant,
    Linear,
    Exponential,
}

const FIRST_PAUSE: Duration = ms(10);
const LONGEST_PAUSE: Duration = ms(35);

/// The recovery choices of one pool, in the vocabulary of this suite.
#[derive(Clone, Copy, Debug)]
struct Charter {
    tenure: Tenure,
    reaction: Reaction,
    pace: Pace,
    /// Replacements the whole pool may admit within `window`.
    allowance: u32,
    window: Duration,
}

/// A pause that no longer fits a duration is longer than the longest pause.
fn capped(pause: Option<Duration>) -> Duration {
    pause.map_or(LONGEST_PAUSE, |pause| pause.min(LONGEST_PAUSE))
}

impl Charter {
    const fn of(tenure: Tenure, reaction: Reaction, pace: Pace) -> Self {
        Self {
            tenure,
            reaction,
            pace,
            allowance: 64,
            window: Duration::from_secs(600),
        }
    }

    fn recovery(self) -> PoolRecovery<Shipyard> {
        let failure = match self.reaction {
            Reaction::RetireBerth => PoolFailureReaction::RetireRole,
            Reaction::ClosePool => PoolFailureReaction::StopPool,
        };
        let delay = match self.pace {
            Pace::Immediate => Ok(RestartRelease::immediate()),
            Pace::Constant => RestartRelease::constant(FIRST_PAUSE),
            Pace::Linear => RestartRelease::linear(FIRST_PAUSE, LONGEST_PAUSE),
            Pace::Exponential => RestartRelease::exponential(FIRST_PAUSE, LONGEST_PAUSE),
        };
        let policy = RecoveryPolicy {
            limit: RestartLimit::new(self.allowance, self.window),
            delay: delay.unwrap_or_else(|error| panic!("a lawful release: {error}")),
            failure,
        };
        match self.tenure {
            Tenure::Permanent => PoolRecovery::permanent(Shipyard, policy),
            Tenure::Transient => PoolRecovery::transient(Shipyard, policy),
            Tenure::Temporary => PoolRecovery::temporary(failure),
        }
    }

    /// The pause before the `round`-th replacement of one berth is created.
    fn pause(self, round: u32) -> Option<Duration> {
        let doubled = round
            .checked_sub(1)
            .and_then(|doublings| 1_u32.checked_shl(doublings));
        match self.pace {
            Pace::Immediate => None,
            Pace::Constant => Some(FIRST_PAUSE),
            Pace::Linear => Some(capped(FIRST_PAUSE.checked_mul(round))),
            Pace::Exponential => Some(capped(
                doubled.and_then(|doubled| FIRST_PAUSE.checked_mul(doubled)),
            )),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Standing {
    Ready,
    /// Stopped, and waiting for the yard another berth occupies.
    AwaitingYard,
    InYard,
    /// Readmitted. The host has not yet accepted its pause.
    Pausing,
    /// Readmitted, and waiting for its accepted pause to pass.
    Paused,
    Hiring,
    Inducting,
    /// Asked to stop by the closing pool.
    Leaving,
    Gone,
}

/// What the host reports for one induction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Induced {
    Ready,
    /// The crew stopped before it was ready.
    Stopped(Ending),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Ending {
    Normal,
    Crash,
}

/// How one refit ends.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Refitting {
    Seaworthy,
    Unseaworthy,
    YardClosed,
    /// The host reports that it corrupted the request.
    Spoiled,
    /// The host never attempted the request.
    Untried,
}

/// What a turn asks the host to do for one berth.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Errand {
    Refit,
    Pause(Duration),
    Hire,
    Induct,
    Dismiss,
    /// The bound on how long the closing pool waits for its crews.
    Deadline(Duration),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Harbour {
    Open,
    Closing,
    Closed,
}

struct RosterLaw {
    charter: Charter,
    standings: Vec<Standing>,
    /// Replacements admitted for each berth.
    rounds: Vec<u32>,
    /// When the crew of each berth last stopped.
    stopped: Vec<Duration>,
    /// The stop of a crew that was not yet ready, held until the host settles what it owes.
    fell: Vec<Option<Ending>>,
    /// How long a closing pool waits for its crews, when that is bounded.
    patience: Option<Duration>,
    /// The stop instant of every replacement the pool admitted.
    charges: Vec<Duration>,
    harbour: Harbour,
    /// The errands of the turn being judged, in the order the pool emits each kind.
    errands: Vec<(u8, Errand)>,
    heralds: Vec<Herald>,
    complaints: usize,
}

impl RosterLaw {
    fn new(charter: Charter, berths: u8) -> Self {
        let berths = usize::from(berths);
        Self {
            charter,
            standings: vec![Standing::Ready; berths],
            rounds: vec![0; berths],
            stopped: vec![Duration::ZERO; berths],
            fell: vec![None; berths],
            patience: None,
            charges: Vec::new(),
            harbour: Harbour::Open,
            errands: Vec::new(),
            heralds: Vec::new(),
            complaints: 0,
        }
    }

    /// Close the books of one turn.
    fn wake(&mut self) -> Wake {
        let errands = core::mem::take(&mut self.errands);
        let tally = |wanted: Errand| {
            errands
                .iter()
                .filter(|(_, errand)| {
                    core::mem::discriminant(errand) == core::mem::discriminant(&wanted)
                })
                .count()
        };
        // A closing pool ends once its crews are gone and the host holds nothing of its own.
        if self.harbour == Harbour::Closing
            && !self.standings.iter().any(|standing| {
                matches!(
                    standing,
                    Standing::Leaving | Standing::InYard | Standing::Hiring | Standing::Pausing
                )
            })
        {
            self.harbour = Harbour::Closed;
        }
        Wake {
            work: 0,
            hirings: tally(Errand::Hire),
            watches: tally(Errand::Hire),
            inductions: tally(Errand::Induct),
            refits: tally(Errand::Refit),
            schedules: tally(Errand::Pause(Duration::ZERO))
                + tally(Errand::Deadline(Duration::ZERO)),
            dismissals: tally(Errand::Dismiss),
            heralds: core::mem::take(&mut self.heralds),
            complaints: core::mem::take(&mut self.complaints),
            course: match self.harbour {
                Harbour::Open | Harbour::Closing => Course::Underway,
                Harbour::Closed => Course::Ended,
            },
        }
    }

    /// The yard takes the lowest berth that waits for it, when it is free.
    fn call_yard(&mut self) {
        if self.harbour != Harbour::Open || self.standings.contains(&Standing::InYard) {
            return;
        }
        if let Some(berth) = self
            .standings
            .iter()
            .position(|standing| *standing == Standing::AwaitingYard)
        {
            self.standings[berth] = Standing::InYard;
            self.errands.push((berth_of(berth), Errand::Refit));
        }
    }

    /// The pool closes: every crew at its berth is dismissed, and nothing new is started.
    fn shut(&mut self) {
        if self.harbour != Harbour::Open {
            return;
        }
        self.harbour = Harbour::Closing;
        for (berth, standing) in self.standings.iter_mut().enumerate() {
            match standing {
                Standing::Ready | Standing::Inducting => {
                    *standing = Standing::Leaving;
                    self.errands.push((berth_of(berth), Errand::Dismiss));
                }
                Standing::AwaitingYard => *standing = Standing::Gone,
                // An accepted pause is abandoned, and the replacement it held is reported.
                Standing::Paused => {
                    *standing = Standing::Gone;
                    self.complaints += 1;
                }
                // What the host still holds comes back before the pool ends.
                Standing::InYard
                | Standing::Pausing
                | Standing::Hiring
                | Standing::Leaving
                | Standing::Gone => {}
            }
        }
        if let Some(patience) = self.patience {
            self.errands.push((0, Errand::Deadline(patience)));
        }
    }

    /// The closing pool stops waiting: its deadline passed, or the host refused to keep it.
    fn give_up(&mut self) {
        assert_eq!(self.harbour, Harbour::Closing);
        self.harbour = Harbour::Closed;
    }

    /// A berth can never be staffed again. The pool reacts as its charter says.
    fn retire(&mut self, berth: usize) {
        self.standings[berth] = Standing::Gone;
        self.heralds.push(Herald::Retired {
            berth: berth_of(berth),
        });
        match self.charter.reaction {
            Reaction::RetireBerth => self.call_yard(),
            Reaction::ClosePool => self.shut(),
        }
    }

    /// A berth lost its crew: it is refitted when its charter allows, and retires otherwise.
    fn fall(&mut self, berth: usize, ending: Ending) {
        match (self.charter.tenure, ending) {
            (Tenure::Permanent, _) | (Tenure::Transient, Ending::Crash) => {
                self.standings[berth] = Standing::AwaitingYard;
                self.call_yard();
            }
            (Tenure::Transient, Ending::Normal) | (Tenure::Temporary, _) => self.retire(berth),
        }
    }

    fn stop(&mut self, berth: usize, ending: Ending, at: Duration) {
        match (self.harbour, self.standings[berth]) {
            (Harbour::Open, Standing::Ready) => {
                self.stopped[berth] = at;
                self.fall(berth, ending);
            }
            // The stop of a crew that is not ready waits for the host to settle its hiring or
            // its induction.
            (Harbour::Open, Standing::Hiring | Standing::Inducting) => {
                self.stopped[berth] = at;
                self.fell[berth] = Some(ending);
            }
            (_, Standing::Leaving) => self.standings[berth] = Standing::Gone,
            (harbour, standing) => panic!("the law has no stop for {standing:?} while {harbour:?}"),
        }
    }

    fn refit(&mut self, berth: usize, refitting: Refitting) {
        assert_eq!(self.standings[berth], Standing::InYard);
        if self.harbour != Harbour::Open {
            // A refit that ends after the pool closed starts nothing and is reported.
            self.standings[berth] = Standing::Gone;
            self.complaints += 1;
            return;
        }
        let horizon = self.stopped[berth];
        let window = self.charter.window;
        match refitting {
            Refitting::Seaworthy => {
                self.charges.retain(|charge| *charge + window >= horizon);
                let allowance = usize::try_from(self.charter.allowance)
                    .unwrap_or_else(|_| panic!("an allowance is a count of replacements"));
                if self.charges.len() < allowance {
                    self.charges.push(horizon);
                    self.rounds[berth] += 1;
                    let round = self.rounds[berth];
                    self.heralds.push(Herald::Readmitted {
                        berth: berth_of(berth),
                        round,
                    });
                    match self.charter.pause(round) {
                        None => {
                            self.standings[berth] = Standing::Hiring;
                            self.errands.push((berth_of(berth), Errand::Hire));
                        }
                        Some(pause) => {
                            self.standings[berth] = Standing::Pausing;
                            self.errands.push((berth_of(berth), Errand::Pause(pause)));
                        }
                    }
                    self.call_yard();
                } else {
                    self.complaints += 1;
                    self.retire(berth);
                }
            }
            Refitting::Unseaworthy
            | Refitting::YardClosed
            | Refitting::Spoiled
            | Refitting::Untried => {
                self.complaints += 1;
                self.retire(berth);
            }
        }
    }

    fn pause_accepted(&mut self, berth: usize) {
        assert_eq!(self.standings[berth], Standing::Pausing);
        if self.harbour == Harbour::Open {
            self.standings[berth] = Standing::Paused;
        } else {
            // The pause of a closed pool is abandoned, and the replacement it held is reported.
            self.standings[berth] = Standing::Gone;
            self.complaints += 1;
        }
    }

    /// The host returns a pause instead of keeping it: the replacement it held is reported and
    /// never created, and an open pool treats the berth as one it can no longer staff.
    fn pause_returned(&mut self, berth: usize) {
        assert_eq!(self.standings[berth], Standing::Pausing);
        self.complaints += 1;
        if self.harbour == Harbour::Open {
            self.retire(berth);
        } else {
            self.standings[berth] = Standing::Gone;
        }
    }

    fn pause_over(&mut self, berth: usize) {
        assert_eq!(self.standings[berth], Standing::Paused);
        self.standings[berth] = Standing::Hiring;
        self.errands.push((berth_of(berth), Errand::Hire));
    }

    fn hired(&mut self, berth: usize) {
        assert_eq!(self.standings[berth], Standing::Hiring);
        match (self.harbour, self.fell[berth].take()) {
            // A crew established for a closed pool is dismissed at once.
            (Harbour::Closing | Harbour::Closed, _) => {
                self.standings[berth] = Standing::Leaving;
                self.errands.push((berth_of(berth), Errand::Dismiss));
            }
            (Harbour::Open, None) => {
                self.standings[berth] = Standing::Inducting;
                self.errands.push((berth_of(berth), Errand::Induct));
            }
            // A crew that stopped before it was established is never inducted.
            (Harbour::Open, Some(ending)) => self.fall(berth, ending),
        }
    }

    /// The host could not create the replacement the pool asked for.
    fn unhired(&mut self, berth: usize) {
        assert_eq!(self.standings[berth], Standing::Hiring);
        self.complaints += 1;
        self.retire(berth);
    }

    fn inducted(&mut self, berth: usize, induced: Induced) {
        if self.standings[berth] == Standing::Leaving {
            // The pool closed meanwhile: the report answers nothing it still awaits.
            self.complaints += 1;
            return;
        }
        assert_eq!(self.standings[berth], Standing::Inducting);
        match (self.fell[berth].take(), induced) {
            (None, Induced::Ready) => {
                self.standings[berth] = Standing::Ready;
                self.heralds.push(Herald::Returned {
                    berth: berth_of(berth),
                    round: self.rounds[berth],
                });
            }
            (None, Induced::Stopped(ending)) => self.fall(berth, ending),
            // A crew known to have stopped cannot be ready: the report is refused.
            (Some(ending), Induced::Ready) => {
                self.complaints += 1;
                self.fall(berth, ending);
            }
            (Some(ending), Induced::Stopped(_)) => self.fall(berth, ending),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Either pool walked beside the roster law
// ---------------------------------------------------------------------------------------------

/// A pool whose every first crew is ready, walked through stops, refits and closing.
struct Roster<Dock: Pier> {
    pier: Dock,
    law: RosterLaw,
    origin: Instant,
    crews: Vec<Option<CreationId>>,
    /// Every crew that stopped, latest last.
    former: Vec<CreationId>,
    refits: BTreeMap<u8, Refit>,
    pauses: BTreeMap<u8, ScheduleAfter>,
    hirings: BTreeMap<u8, Hiring>,
    inductions: BTreeMap<u8, Induction>,
    dismissals: BTreeMap<u8, ShutdownId>,
    deadline: Option<ScheduleAfter>,
}

impl<Dock: Pier> Roster<Dock> {
    fn open(charter: Charter, berths: u8) -> Self {
        Self::open_draining(charter, berths, ActorDrainPolicy::WaitForActorGraph)
    }

    fn open_draining(charter: Charter, berths: u8, drain: ActorDrainPolicy) -> Self {
        let (mut pier, hirings) = Dock::launch(berths, charter.recovery(), drain);
        let mut crews = Vec::new();
        for hiring in hirings {
            let (crew, ready) = muster(&mut pier, hiring);
            assert_eq!(ready.silent(), Wake::still());
            crews.push(Some(crew));
        }
        let mut law = RosterLaw::new(charter, berths);
        law.patience = match drain {
            ActorDrainPolicy::WaitForActorGraph => None,
            ActorDrainPolicy::RetireActorGraphAfter { deadline } => Some(deadline),
        };
        Self {
            pier,
            law,
            origin: Instant::now(),
            crews,
            former: Vec::new(),
            refits: BTreeMap::new(),
            pauses: BTreeMap::new(),
            hirings: BTreeMap::new(),
            inductions: BTreeMap::new(),
            dismissals: BTreeMap::new(),
            deadline: None,
        }
    }

    /// Judge one turn by the law, and keep what it asks the host to do, berth by berth.
    fn absorb(&mut self, mut turn: Turn<Dock::Outcome, Dock::Reply>, step: &str) {
        let errands = self.law.errands.clone();
        let expected = self.law.wake();
        assert_eq!(turn.silent(), expected, "{step}");
        let mut refits = core::mem::take(&mut turn.refits).into_iter();
        let mut pauses = core::mem::take(&mut turn.schedules).into_iter();
        let mut hirings = core::mem::take(&mut turn.hirings).into_iter();
        let mut inductions = core::mem::take(&mut turn.inductions).into_iter();
        let mut dismissals = core::mem::take(&mut turn.dismissals).into_iter();
        for (berth, errand) in errands {
            match errand {
                Errand::Refit => {
                    let displaced = self.refits.insert(berth, only(refits.next()));
                    assert!(displaced.is_none(), "{step}: berth {berth} was asked twice");
                }
                Errand::Pause(pause) => {
                    let schedule = only(pauses.next());
                    assert_eq!(schedule.after, pause, "{step}: the pause of berth {berth}");
                    assert_ne!(
                        schedule.id,
                        TimerId(u64::MAX),
                        "{step}: a pause used the dwell timer"
                    );
                    {
                        let displaced = self.pauses.insert(berth, schedule);
                        assert!(displaced.is_none(), "{step}: berth {berth} was asked twice");
                    }
                }
                Errand::Hire => {
                    let displaced = self.hirings.insert(berth, only(hirings.next()));
                    assert!(displaced.is_none(), "{step}: berth {berth} was asked twice");
                }
                Errand::Induct => {
                    let displaced = self.inductions.insert(berth, only(inductions.next()));
                    assert!(displaced.is_none(), "{step}: berth {berth} was asked twice");
                }
                Errand::Dismiss => {
                    let displaced = self.dismissals.insert(berth, only(dismissals.next()));
                    assert!(displaced.is_none(), "{step}: berth {berth} was asked twice");
                }
                Errand::Deadline(patience) => {
                    let schedule = only(pauses.next());
                    assert_eq!(schedule.after, patience, "{step}: the closing deadline");
                    assert_ne!(
                        schedule.id,
                        TimerId(u64::MAX),
                        "{step}: the deadline used the dwell timer"
                    );
                    self.deadline = Some(schedule);
                }
            }
        }
        let unread = refits.count()
            + pauses.count()
            + hirings.count()
            + inductions.count()
            + dismissals.count();
        assert_eq!(
            unread, 0,
            "{step}: the turn asked for more than the law allows"
        );
    }

    fn stop(&mut self, berth: u8, ending: Ending, at: Duration) {
        let unsettled = self.hirings.get(&berth).map(CreateChild::id);
        let Some(crew) = self.crews[usize::from(berth)].take().or(unsettled) else {
            panic!("berth {berth} has no crew to stop");
        };
        self.former.push(crew);
        let outcome = match ending {
            Ending::Normal => Ok(Exit::Normal),
            Ending::Crash => Err(Crash::Failed),
        };
        let turn = self.pier.signal(Signal::Stopped(ChildStopped::new(
            crew,
            outcome,
            self.origin + at,
        )));
        self.law.stop(usize::from(berth), ending, at);
        self.absorb(turn, "a crew stopped");
    }

    fn refit(&mut self, berth: u8, refitting: Refitting) {
        let Some(refit) = self.refits.remove(&berth) else {
            panic!("berth {berth} has no refit requested");
        };
        let turn = match refitting {
            Refitting::Spoiled => self
                .pier
                .signal(Signal::RefitStarted(SettledItem::Attempted(
                    ItemSettlement::Corrupt {
                        item: refit,
                        fault: InterpreterFault::CorruptTraversal,
                    },
                ))),
            Refitting::Untried => self
                .pier
                .signal(Signal::RefitStarted(SettledItem::Unattempted(refit))),
            Refitting::Seaworthy | Refitting::Unseaworthy | Refitting::YardClosed => {
                let (receipt, mut starting) = refit.start();
                let (_, role) = starting.source_and_role();
                assert_eq!(*role, Berth(berth), "the yard refits another berth");
                let started = self
                    .pier
                    .signal(Signal::RefitStarted(SettledItem::Attempted(
                        ItemSettlement::Accepted(receipt),
                    )));
                assert_eq!(started.silent(), Wake::still(), "a refit started");
                let refitted = match refitting {
                    Refitting::Seaworthy => {
                        let ControlFlow::Break(refitted) =
                            starting.accept(WorkerSubmission::new(Stevedore))
                        else {
                            panic!("one berth completes one refit");
                        };
                        refitted
                    }
                    Refitting::Unseaworthy => starting.reject(Unseaworthy::Leaking),
                    Refitting::YardClosed | Refitting::Spoiled | Refitting::Untried => {
                        starting.reject_source(YardClosed::Strike)
                    }
                };
                self.pier.signal(Signal::RefitReturned(refitted))
            }
        };
        self.law.refit(usize::from(berth), refitting);
        self.absorb(turn, "a refit ended");
    }

    /// The host accepts the pause of one berth.
    fn accept_pause(&mut self, berth: u8) {
        let Some(pause) = self.pauses.get(&berth) else {
            panic!("berth {berth} has no pause");
        };
        let turn = self.pier.signal(Signal::Scheduled(SettledItem::Attempted(
            ItemSettlement::Accepted(TimerScheduled {
                id: pause.id,
                generation: pause.generation,
            }),
        )));
        self.law.pause_accepted(usize::from(berth));
        self.absorb(turn, "a pause was accepted");
    }

    /// The host returns the pause of one berth instead of keeping it.
    fn return_pause(&mut self, berth: u8, unkept: Unkept) {
        let Some(pause) = self.pauses.remove(&berth) else {
            panic!("berth {berth} has no pause");
        };
        let returned = match unkept {
            Unkept::Refused => SettledItem::Attempted(ItemSettlement::Rejected {
                item: pause,
                reason: ScheduleAfterRejection::DeadlineOverflow,
            }),
            Unkept::Spoiled => SettledItem::Attempted(ItemSettlement::Corrupt {
                item: pause,
                fault: InterpreterFault::CorruptTraversal,
            }),
            Unkept::Untried => SettledItem::Unattempted(pause),
        };
        let turn = self.pier.signal(Signal::Scheduled(returned));
        self.law.pause_returned(usize::from(berth));
        self.absorb(turn, "a pause was returned");
    }

    /// The host accepts the pause of one berth and lets it pass.
    fn wait_out(&mut self, berth: u8) {
        self.accept_pause(berth);
        let Some(pause) = self.pauses.remove(&berth) else {
            panic!("berth {berth} has no pause");
        };
        let turn = self.pier.signal(Signal::Elapsed(TimerElapsed::new(
            pause.id,
            pause.generation,
        )));
        self.law.pause_over(usize::from(berth));
        self.absorb(turn, "a pause passed");
    }

    fn hire(&mut self, berth: u8) {
        let Some(hiring) = self.hirings.remove(&berth) else {
            panic!("berth {berth} has no hiring");
        };
        let crew = hiring.id();
        let turn = self.pier.signal(Signal::Hired(boarded(hiring)));
        // A crew that stopped before this settlement never holds the berth.
        if self.law.fell[usize::from(berth)].is_none() {
            self.crews[usize::from(berth)] = Some(crew);
        }
        self.law.hired(usize::from(berth));
        self.absorb(turn, "a crew was hired");
    }

    /// The host reports that it could not create the crew the pool asked for.
    fn refuse_hiring(&mut self, berth: u8) {
        let Some(hiring) = self.hirings.remove(&berth) else {
            panic!("berth {berth} has no hiring");
        };
        let turn = self.pier.signal(Signal::Hired(turned_back(hiring)));
        self.law.unhired(usize::from(berth));
        self.absorb(turn, "a crew could not be created");
    }

    fn induct(&mut self, berth: u8) {
        self.induct_as(berth, Induced::Ready, Duration::ZERO);
    }

    /// The host settles the induction of one berth, as ready or as stopped at `at`.
    fn induct_as(&mut self, berth: u8, induced: Induced, at: Duration) {
        let Some(induction) = self.inductions.remove(&berth) else {
            panic!("berth {berth} has no induction");
        };
        let outcome = match induced {
            Induced::Ready => WorkerInitializationOutcome::Ready,
            Induced::Stopped(ending) => {
                let Some(crew) = self.crews[usize::from(berth)].take() else {
                    panic!("berth {berth} has no crew to report stopped");
                };
                self.former.push(crew);
                self.law.stopped[usize::from(berth)] = at;
                WorkerInitializationOutcome::Stopped(ChildStopped::new(
                    crew,
                    match ending {
                        Ending::Normal => Ok(Exit::Normal),
                        Ending::Crash => Err(Crash::Failed),
                    },
                    self.origin + at,
                ))
            }
        };
        let turn = self
            .pier
            .signal(Signal::Inducted(induction.resolve(outcome)));
        self.law.inducted(usize::from(berth), induced);
        self.absorb(turn, "an induction was settled");
    }

    /// Carry one berth from its stop to readiness again, or to retirement, as the law directs.
    fn recover(&mut self, berth: u8, refitting: Refitting) {
        if self.law.standings[usize::from(berth)] != Standing::InYard {
            return;
        }
        self.refit(berth, refitting);
        if self.law.standings[usize::from(berth)] == Standing::Pausing {
            self.wait_out(berth);
        }
        if self.law.standings[usize::from(berth)] == Standing::Hiring {
            self.hire(berth);
            self.induct(berth);
        }
    }

    /// A value that belongs to no crew, refit or timer of this pool leaves one complaint.
    fn stray(&mut self, signal: Signal, step: &str) {
        let turn = self.pier.signal(signal);
        assert_eq!(turn.silent(), Wake::complaining(1), "{step}");
    }

    /// Every dismissed crew acknowledges and stops. The pool ends with the last of them.
    fn drain(mut self) {
        let leaving: Vec<(u8, ShutdownId)> =
            core::mem::take(&mut self.dismissals).into_iter().collect();
        for (berth, dismissal) in leaving {
            let resolved =
                self.pier
                    .signal(Signal::Dismissed(EstablishedShutdownResolved::accepted(
                        dismissal,
                    )));
            assert_eq!(resolved.silent(), Wake::still(), "a dismissal was accepted");
            self.stop(berth, Ending::Normal, Duration::from_secs(900));
        }
        assert_eq!(
            self.law.harbour,
            Harbour::Closed,
            "the walk ends with a closed pool"
        );
    }

    fn close(mut self) {
        if self.law.harbour == Harbour::Open {
            let turn = self.pier.close();
            self.law.shut();
            self.absorb(turn, "the pool closed");
        }
        self.drain();
    }
}

// ---------------------------------------------------------------------------------------------
// Induction: no more crews at once than the startup limit, the earliest declared berth first
// ---------------------------------------------------------------------------------------------

/// The wake of a turn that asks for one induction and nothing else.
fn one_induction() -> Wake {
    let mut wake = Wake::still();
    wake.inductions = 1;
    wake
}

/// A pool inducts no more crews at once than its startup limit. A crew established while the
/// limit is taken waits and owes no report. Each induction that settles admits the waiting crew
/// of the earliest declared berth, whatever order the crews were established in.
fn crews_are_inducted_within_the_limit_in_berth_order<Dock: Pier>() {
    for together in 1..=3_usize {
        let (mut pier, hirings) = Dock::launch_inducting(3, together);
        let crews: Vec<CreationId> = hirings.iter().map(|hiring| hiring.id()).collect();
        let mut outstanding = Vec::new();
        let mut waiting = BTreeSet::new();
        // The crews are established last berth first.
        for (berth, hiring) in hirings.into_iter().enumerate().rev() {
            let mut boarding = pier.signal(Signal::Hired(boarded(hiring)));
            if outstanding.len() < together {
                assert_eq!(boarding.silent(), one_induction(), "{together} at once");
                let induction = only(core::mem::take(&mut boarding.inductions));
                assert_eq!(induction.worker().creation(), crews[berth]);
                outstanding.push(induction);
            } else {
                assert_eq!(
                    boarding.silent(),
                    Wake::still(),
                    "{together} at once: a crew established while the limit is taken waits"
                );
                waiting.extend([berth]);
            }
        }
        while !outstanding.is_empty() {
            let induction = outstanding.remove(0);
            let mut ready = pier.signal(Signal::Inducted(
                induction.resolve(WorkerInitializationOutcome::Ready),
            ));
            match waiting.pop_first() {
                Some(berth) => {
                    assert_eq!(ready.silent(), one_induction(), "{together} at once");
                    let induction = only(core::mem::take(&mut ready.inductions));
                    assert_eq!(
                        induction.worker().creation(),
                        crews[berth],
                        "{together} at once: the earliest declared berth that waits is next"
                    );
                    outstanding.push(induction);
                }
                None => assert_eq!(ready.silent(), Wake::still(), "{together} at once"),
            }
        }
    }
}

#[test]
fn wharf_crews_are_inducted_within_the_limit_in_berth_order() {
    crews_are_inducted_within_the_limit_in_berth_order::<Active<Wharf>>();
}

#[test]
fn exchange_crews_are_inducted_within_the_limit_in_berth_order() {
    crews_are_inducted_within_the_limit_in_berth_order::<Active<Exchange>>();
}

/// How a pool learns that the crew it is inducting stopped.
#[derive(Clone, Copy, Debug)]
enum Vacated {
    /// The stop is observed while the induction is still out.
    Observed,
    /// The induction itself reports the stop.
    Reported,
}

/// A crew that stops while it is inducted gives up its place at once: the waiting crew of the
/// next berth is inducted in the same turn, whether the stop is observed while the induction is
/// out or reported by the induction itself. A late report that calls the stopped crew ready is
/// refused, restores nothing, and takes no place.
fn a_crew_that_stops_while_inducted_frees_its_place<Dock: Pier>() {
    for vacated in [Vacated::Observed, Vacated::Reported] {
        let (mut pier, hirings) = Dock::launch_inducting(2, 1);
        let crews: Vec<CreationId> = hirings.iter().map(|hiring| hiring.id()).collect();
        let mut hirings = hirings.into_iter();
        let (Some(first), Some(second), None) = (hirings.next(), hirings.next(), hirings.next())
        else {
            panic!("two berths ask for two crews");
        };
        let mut boarding = pier.signal(Signal::Hired(boarded(first)));
        assert_eq!(boarding.silent(), one_induction());
        let induction = only(core::mem::take(&mut boarding.inductions));
        assert_eq!(induction.worker().creation(), crews[0]);
        let waiting = pier.signal(Signal::Hired(boarded(second)));
        assert_eq!(waiting.silent(), Wake::still(), "the only place is taken");

        let stopped = ChildStopped::new(crews[0], Err(Crash::Failed), Instant::now());
        let mut retired = Wake::still();
        retired.heralds = vec![Herald::Retired { berth: 0 }];
        let next = match vacated {
            Vacated::Observed => {
                let mut freed = pier.signal(Signal::Stopped(stopped));
                assert_eq!(
                    freed.silent(),
                    one_induction(),
                    "an observed stop frees the place at once"
                );
                let next = only(core::mem::take(&mut freed.inductions));
                let late = pier.signal(Signal::Inducted(
                    induction.resolve(WorkerInitializationOutcome::Ready),
                ));
                retired.complaints = 1;
                assert_eq!(late.silent(), retired, "a late report restores nothing");
                next
            }
            Vacated::Reported => {
                let mut freed = pier.signal(Signal::Inducted(
                    induction.resolve(WorkerInitializationOutcome::Stopped(stopped)),
                ));
                retired.inductions = 1;
                assert_eq!(
                    freed.silent(),
                    retired,
                    "a reported stop frees the place at once"
                );
                only(core::mem::take(&mut freed.inductions))
            }
        };
        assert_eq!(next.worker().creation(), crews[1], "{vacated:?}");
        let ready = pier.signal(Signal::Inducted(
            next.resolve(WorkerInitializationOutcome::Ready),
        ));
        assert_eq!(ready.silent(), Wake::still(), "{vacated:?}");
    }
}

#[test]
fn a_wharf_crew_that_stops_while_inducted_frees_its_place() {
    a_crew_that_stops_while_inducted_frees_its_place::<Active<Wharf>>();
}

#[test]
fn an_exchange_crew_that_stops_while_inducted_frees_its_place() {
    a_crew_that_stops_while_inducted_frees_its_place::<Active<Exchange>>();
}

// ---------------------------------------------------------------------------------------------
// Recovery: every charter, every stop and every refit ending, on both pools
// ---------------------------------------------------------------------------------------------

const TENURES: [Tenure; 3] = [Tenure::Permanent, Tenure::Transient, Tenure::Temporary];
const REACTIONS: [Reaction; 2] = [Reaction::RetireBerth, Reaction::ClosePool];
const PACES: [Pace; 4] = [
    Pace::Immediate,
    Pace::Constant,
    Pace::Linear,
    Pace::Exponential,
];
const ENDINGS: [Ending; 2] = [Ending::Normal, Ending::Crash];
const REFITTINGS: [Refitting; 5] = [
    Refitting::Seaworthy,
    Refitting::Unseaworthy,
    Refitting::YardClosed,
    Refitting::Spoiled,
    Refitting::Untried,
];

/// One berth of three stops, under every charter and with every refit ending. The other berths
/// are untouched unless the charter closes the pool.
fn one_berth_stops_under_every_charter<Dock: Pier>() {
    for tenure in TENURES {
        for reaction in REACTIONS {
            for pace in PACES {
                for ending in ENDINGS {
                    for refitting in REFITTINGS {
                        let charter = Charter::of(tenure, reaction, pace);
                        let mut roster = Roster::<Dock>::open(charter, 3);
                        roster.stop(1, ending, ms(5));
                        roster.recover(1, refitting);
                        // Only a berth that may be restaffed, and whose refit succeeds, returns.
                        let lawful = match (tenure, ending, refitting) {
                            (Tenure::Permanent, _, Refitting::Seaworthy)
                            | (Tenure::Transient, Ending::Crash, Refitting::Seaworthy) => {
                                Standing::Ready
                            }
                            _ => Standing::Gone,
                        };
                        assert_eq!(roster.law.standings[1], lawful, "{charter:?} {ending:?}");
                        roster.close();
                    }
                }
            }
        }
    }
}

#[test]
fn the_wharf_recovers_one_berth_under_every_charter() {
    one_berth_stops_under_every_charter::<Active<Wharf>>();
}

#[test]
fn the_exchange_recovers_one_berth_under_every_charter() {
    one_berth_stops_under_every_charter::<Active<Exchange>>();
}

/// Several berths stop at once. The one yard refits one berth at a time, in declaration order,
/// and is free again whatever the ending of the refit before.
fn the_yard_refits_one_berth_at_a_time<Dock: Pier>() {
    for first in REFITTINGS {
        let charter = Charter::of(Tenure::Permanent, Reaction::RetireBerth, Pace::Immediate);
        let mut roster = Roster::<Dock>::open(charter, 3);
        roster.stop(2, Ending::Crash, ms(1));
        roster.stop(1, Ending::Crash, ms(2));
        roster.stop(0, Ending::Normal, ms(3));
        assert_eq!(
            roster.refits.keys().copied().collect::<Vec<u8>>(),
            [2],
            "the berth that stopped first holds the yard"
        );
        roster.refit(2, first);
        assert_eq!(
            roster.refits.keys().copied().collect::<Vec<u8>>(),
            [0],
            "after {first:?} the yard serves the first declared berth that waits"
        );
        roster.refit(0, Refitting::Seaworthy);
        assert_eq!(roster.refits.keys().copied().collect::<Vec<u8>>(), [1]);
        roster.refit(1, Refitting::Seaworthy);
        for berth in 0..3 {
            if roster.hirings.contains_key(&berth) {
                roster.hire(berth);
                roster.induct(berth);
            }
        }
        let lawful = match first {
            Refitting::Seaworthy => Standing::Ready,
            Refitting::Unseaworthy
            | Refitting::YardClosed
            | Refitting::Spoiled
            | Refitting::Untried => Standing::Gone,
        };
        assert_eq!(
            roster.law.standings,
            [Standing::Ready, Standing::Ready, lawful]
        );
        roster.close();
    }
}

#[test]
fn the_wharf_yard_refits_one_berth_at_a_time() {
    the_yard_refits_one_berth_at_a_time::<Active<Wharf>>();
}

#[test]
fn the_exchange_yard_refits_one_berth_at_a_time() {
    the_yard_refits_one_berth_at_a_time::<Active<Exchange>>();
}

/// The allowance counts the replacements of the whole pool, and a replacement leaves the window
/// only once the window has fully passed since the stop it answered.
fn the_allowance_is_shared_and_its_window_is_inclusive<Dock: Pier>() {
    for (third_stop, lawful) in [(ms(100), Standing::Gone), (ms(101), Standing::Ready)] {
        let charter = Charter {
            allowance: 2,
            window: ms(100),
            ..Charter::of(Tenure::Permanent, Reaction::RetireBerth, Pace::Immediate)
        };
        let mut roster = Roster::<Dock>::open(charter, 2);
        roster.stop(0, Ending::Crash, ms(0));
        roster.recover(0, Refitting::Seaworthy);
        roster.stop(1, Ending::Crash, ms(40));
        roster.recover(1, Refitting::Seaworthy);
        roster.stop(0, Ending::Crash, third_stop);
        roster.recover(0, Refitting::Seaworthy);
        assert_eq!(
            roster.law.standings,
            [lawful, Standing::Ready],
            "{third_stop:?}"
        );
        assert_eq!(roster.crews[0].is_some(), lawful == Standing::Ready);
        roster.close();
    }
}

#[test]
fn the_wharf_allowance_is_shared_and_its_window_is_inclusive() {
    the_allowance_is_shared_and_its_window_is_inclusive::<Active<Wharf>>();
}

#[test]
fn the_exchange_allowance_is_shared_and_its_window_is_inclusive() {
    the_allowance_is_shared_and_its_window_is_inclusive::<Active<Exchange>>();
}

/// Each berth paces its own replacements: the pause grows with that berth's rounds alone and
/// never passes the longest pause.
fn each_berth_paces_its_own_replacements<Dock: Pier>() {
    let progressions = [
        (Pace::Constant, [10, 10, 10, 10]),
        (Pace::Linear, [10, 20, 30, 35]),
        (Pace::Exponential, [10, 20, 35, 35]),
    ];
    for (pace, pauses) in progressions {
        let charter = Charter::of(Tenure::Permanent, Reaction::RetireBerth, pace);
        let mut roster = Roster::<Dock>::open(charter, 2);
        for (stop, pause) in (1_u64..).zip(pauses) {
            roster.stop(0, Ending::Crash, ms(stop));
            roster.refit(0, Refitting::Seaworthy);
            assert_eq!(
                roster.pauses.get(&0).map(|schedule| schedule.after),
                Some(ms(pause)),
                "{pace:?} at stop {stop}"
            );
            roster.wait_out(0);
            roster.hire(0);
            roster.induct(0);
        }
        roster.stop(1, Ending::Crash, ms(9));
        roster.refit(1, Refitting::Seaworthy);
        assert_eq!(
            roster.pauses.get(&1).map(|schedule| schedule.after),
            Some(ms(10)),
            "{pace:?}: another berth starts its own progression"
        );
        roster.wait_out(1);
        roster.hire(1);
        roster.induct(1);
        roster.close();
    }
}

#[test]
fn each_wharf_berth_paces_its_own_replacements() {
    each_berth_paces_its_own_replacements::<Active<Wharf>>();
}

#[test]
fn each_exchange_berth_paces_its_own_replacements() {
    each_berth_paces_its_own_replacements::<Active<Exchange>>();
}

/// Values that belong to no crew, refit or timer of this pool — a stop repeated, another pool's
/// refit, a timer nobody armed, a settlement replayed, a dismissal nobody issued — each leave
/// one complaint and change nothing: the pool's own recovery goes on exactly as the law says.
fn what_belongs_to_no_crew_refit_or_timer_changes_nothing<Dock: Pier>() {
    let charter = Charter::of(Tenure::Permanent, Reaction::RetireBerth, Pace::Constant);
    let mut roster = Roster::<Dock>::open(charter, 2);
    // A twin pool walks the same road, so its values carry the very same numbers.
    let mut twin = Roster::<Dock>::open(charter, 2);
    let mut other = Roster::<Dock>::open(charter, 2);
    let at = roster.origin + ms(1);
    twin.stop(0, Ending::Crash, ms(1));
    roster.stop(0, Ending::Crash, ms(1));
    let former = roster.former[0];
    roster.stray(
        Signal::Stopped(ChildStopped::new(former, Err(Crash::Failed), at)),
        "a crew stopped twice",
    );

    let Some(foreign) = twin.refits.remove(&0) else {
        panic!("the twin pool asked for a refit");
    };
    let (receipt, starting) = foreign.start();
    roster.stray(
        Signal::RefitStarted(SettledItem::Attempted(ItemSettlement::Accepted(receipt))),
        "another pool's refit started",
    );
    let ControlFlow::Break(refitted) = starting.accept(WorkerSubmission::new(Stevedore)) else {
        panic!("one berth completes one refit");
    };
    roster.stray(
        Signal::RefitReturned(refitted),
        "another pool's refit returned",
    );
    roster.refit(0, Refitting::Seaworthy);

    let Some((armed, generation)) = roster
        .pauses
        .get(&0)
        .map(|pause| (pause.id, pause.generation))
    else {
        panic!("the berth pauses before its replacement");
    };
    let unarmed = TimerId(armed.0 + 17);
    roster.stray(
        Signal::Scheduled(SettledItem::Attempted(ItemSettlement::Accepted(
            TimerScheduled {
                id: unarmed,
                generation,
            },
        ))),
        "a receipt for a timer nobody armed",
    );
    roster.stray(
        Signal::Elapsed(TimerElapsed::new(unarmed, generation)),
        "a timer nobody armed elapsed",
    );
    roster.stray(
        Signal::Elapsed(TimerElapsed::new(armed, TimerGeneration(generation.0 + 1))),
        "another generation of the pause elapsed",
    );
    roster.wait_out(0);
    roster.hire(0);

    // The other pool's second berth is replaced, and its induction is reported here.
    other.stop(1, Ending::Crash, ms(2));
    other.refit(1, Refitting::Seaworthy);
    other.wait_out(1);
    other.hire(1);
    let Some(foreign) = other.inductions.remove(&1) else {
        panic!("the other pool inducts its replacement");
    };
    roster.stray(
        Signal::Inducted(foreign.resolve(WorkerInitializationOutcome::Ready)),
        "another pool's crew was inducted",
    );
    roster.induct(0);

    // The other pool closes. Its dismissals carry the numbers this pool will issue later.
    let closing = other.pier.close();
    for dismissal in closing.dismissals {
        roster.stray(
            Signal::Dismissed(EstablishedShutdownResolved::accepted(dismissal)),
            "a dismissal nobody issued was accepted",
        );
    }
    assert_eq!(
        roster.law.standings,
        [Standing::Ready, Standing::Ready],
        "every berth is staffed"
    );
    roster.close();
}

#[test]
fn what_belongs_to_no_wharf_crew_refit_or_timer_changes_nothing() {
    what_belongs_to_no_crew_refit_or_timer_changes_nothing::<Active<Wharf>>();
}

#[test]
fn what_belongs_to_no_exchange_crew_refit_or_timer_changes_nothing() {
    what_belongs_to_no_crew_refit_or_timer_changes_nothing::<Active<Exchange>>();
}

/// A replacement the host cannot create retires its berth and is reported, and the pool reacts
/// as its charter says. The yard is free for the next berth.
fn a_replacement_that_cannot_be_created_retires_its_berth<Dock: Pier>() {
    for reaction in REACTIONS {
        let charter = Charter::of(Tenure::Permanent, reaction, Pace::Immediate);
        let mut roster = Roster::<Dock>::open(charter, 3);
        roster.stop(0, Ending::Crash, ms(1));
        roster.stop(2, Ending::Crash, ms(2));
        roster.refit(0, Refitting::Seaworthy);
        roster.refuse_hiring(0);
        let lawful = match reaction {
            // Berth 2 holds the yard and is refitted; berth 1 was never touched.
            Reaction::RetireBerth => [Standing::Gone, Standing::Ready, Standing::InYard],
            // The pool closes: berth 1 is dismissed, and the refit of berth 2 is still owed.
            Reaction::ClosePool => [Standing::Gone, Standing::Leaving, Standing::InYard],
        };
        assert_eq!(roster.law.standings, lawful, "{reaction:?}");
        roster.refit(2, Refitting::Seaworthy);
        if roster.hirings.contains_key(&2) {
            roster.hire(2);
            roster.induct(2);
        }
        roster.close();
    }
}

#[test]
fn a_wharf_replacement_that_cannot_be_created_retires_its_berth() {
    a_replacement_that_cannot_be_created_retires_its_berth::<Active<Wharf>>();
}

#[test]
fn an_exchange_replacement_that_cannot_be_created_retires_its_berth() {
    a_replacement_that_cannot_be_created_retires_its_berth::<Active<Exchange>>();
}

/// When a crew stops before it is ready.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Untimely {
    /// Before the host settled its creation.
    BeforeHired,
    /// After its creation and before its induction was settled as ready.
    BeforeInducted,
    /// Reported by the induction itself.
    ByInduction,
}

/// A crew that stops before it is ready never serves: it is neither inducted nor announced as
/// returned, and its berth is refitted or retired by the ending of that stop. A report that
/// calls a stopped crew ready is refused, and a second stop of the same crew changes nothing.
fn a_crew_that_stops_before_it_is_ready_never_serves<Dock: Pier>() {
    for tenure in [Tenure::Permanent, Tenure::Transient] {
        for ending in ENDINGS {
            for untimely in [
                Untimely::BeforeHired,
                Untimely::BeforeInducted,
                Untimely::ByInduction,
            ] {
                let charter = Charter::of(tenure, Reaction::RetireBerth, Pace::Immediate);
                let mut roster = Roster::<Dock>::open(charter, 2);
                roster.stop(0, Ending::Crash, ms(1));
                roster.refit(0, Refitting::Seaworthy);
                match untimely {
                    Untimely::BeforeHired => {
                        roster.stop(0, ending, ms(2));
                        roster.hire(0);
                    }
                    Untimely::BeforeInducted => {
                        roster.hire(0);
                        roster.stop(0, ending, ms(2));
                        roster.induct(0);
                    }
                    Untimely::ByInduction => {
                        roster.hire(0);
                        roster.induct_as(0, Induced::Stopped(ending), ms(2));
                    }
                }
                let lawful = match (tenure, ending) {
                    (Tenure::Permanent, _) | (_, Ending::Crash) => Standing::InYard,
                    (_, Ending::Normal) => Standing::Gone,
                };
                assert_eq!(
                    roster.law.standings,
                    [lawful, Standing::Ready],
                    "{tenure:?} {ending:?} {untimely:?}"
                );
                let Some(fallen) = roster.former.last().copied() else {
                    panic!("the replacement stopped");
                };
                roster.stray(
                    Signal::Stopped(ChildStopped::new(
                        fallen,
                        Err(Crash::Failed),
                        roster.origin + ms(3),
                    )),
                    "the stopped replacement stopped again",
                );
                // The second replacement is the berth's second round, and it serves.
                roster.recover(0, Refitting::Seaworthy);
                roster.close();
            }
        }
    }
}

#[test]
fn a_wharf_crew_that_stops_before_it_is_ready_never_serves() {
    a_crew_that_stops_before_it_is_ready_never_serves::<Active<Wharf>>();
}

#[test]
fn an_exchange_crew_that_stops_before_it_is_ready_never_serves() {
    a_crew_that_stops_before_it_is_ready_never_serves::<Active<Exchange>>();
}

/// What the host still owes a closing pool.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Owed {
    /// The last dismissed crew has yet to stop.
    Crew,
    /// A refit is in the yard.
    Refit,
    /// A pause was requested and not yet accepted.
    Pause,
}

/// A pool that closes while the host holds a refit and an unaccepted pause ends only when both
/// came back and its last crew stopped, in whatever order. Neither starts new work, and each is
/// reported. A berth that only waited for the yard is dropped without a word.
fn a_closing_pool_waits_for_what_the_host_holds<Dock: Pier>() {
    let orders = [
        [Owed::Crew, Owed::Refit, Owed::Pause],
        [Owed::Crew, Owed::Pause, Owed::Refit],
        [Owed::Refit, Owed::Crew, Owed::Pause],
        [Owed::Refit, Owed::Pause, Owed::Crew],
        [Owed::Pause, Owed::Crew, Owed::Refit],
        [Owed::Pause, Owed::Refit, Owed::Crew],
    ];
    for order in orders {
        for returned in REFITTINGS {
            let charter = Charter::of(Tenure::Permanent, Reaction::RetireBerth, Pace::Constant);
            let mut roster = Roster::<Dock>::open(charter, 4);
            roster.stop(0, Ending::Crash, ms(1));
            roster.refit(0, Refitting::Seaworthy);
            roster.stop(1, Ending::Crash, ms(2));
            roster.stop(2, Ending::Crash, ms(3));
            assert_eq!(
                roster.law.standings,
                [
                    Standing::Pausing,
                    Standing::InYard,
                    Standing::AwaitingYard,
                    Standing::Ready
                ]
            );
            let turn = roster.pier.close();
            roster.law.shut();
            roster.absorb(turn, "the pool closed");
            let Some(dismissal) = roster.dismissals.remove(&3) else {
                panic!("the one ready crew is dismissed");
            };
            let resolved =
                roster
                    .pier
                    .signal(Signal::Dismissed(EstablishedShutdownResolved::accepted(
                        dismissal,
                    )));
            assert_eq!(resolved.silent(), Wake::still());
            for owed in order {
                assert_eq!(
                    roster.law.harbour,
                    Harbour::Closing,
                    "{order:?} before {owed:?}"
                );
                match owed {
                    Owed::Crew => roster.stop(3, Ending::Normal, ms(9)),
                    Owed::Refit => roster.refit(1, returned),
                    Owed::Pause => roster.accept_pause(0),
                }
            }
            assert_eq!(roster.law.harbour, Harbour::Closed, "{order:?}");
        }
    }
}

#[test]
fn a_closing_wharf_waits_for_what_the_host_holds() {
    a_closing_pool_waits_for_what_the_host_holds::<Active<Wharf>>();
}

#[test]
fn a_closing_exchange_waits_for_what_the_host_holds() {
    a_closing_pool_waits_for_what_the_host_holds::<Active<Exchange>>();
}

/// A pool that closes while a replacement is being created dismisses that crew as soon as it is
/// established. An accepted pause is abandoned and reported at the close, and its timer is then
/// a stranger. An induction settled after the close answers nothing.
fn a_closing_pool_dismisses_what_arrives_late<Dock: Pier>() {
    let immediate = Charter::of(Tenure::Permanent, Reaction::RetireBerth, Pace::Immediate);
    let mut roster = Roster::<Dock>::open(immediate, 3);
    roster.stop(0, Ending::Crash, ms(1));
    roster.refit(0, Refitting::Seaworthy);
    roster.hire(0);
    roster.stop(1, Ending::Crash, ms(2));
    roster.refit(1, Refitting::Seaworthy);
    assert_eq!(
        roster.law.standings,
        [Standing::Inducting, Standing::Hiring, Standing::Ready]
    );
    let turn = roster.pier.close();
    roster.law.shut();
    roster.absorb(turn, "the pool closed");
    assert_eq!(
        roster.dismissals.keys().copied().collect::<Vec<u8>>(),
        [0, 2],
        "the inducting crew and the ready crew are dismissed"
    );
    roster.induct(0);
    roster.hire(1);
    assert_eq!(
        roster.dismissals.keys().copied().collect::<Vec<u8>>(),
        [0, 1, 2],
        "the late crew is dismissed when it is established"
    );
    roster.drain();

    let paced = Charter::of(Tenure::Permanent, Reaction::RetireBerth, Pace::Constant);
    let mut roster = Roster::<Dock>::open(paced, 2);
    roster.stop(0, Ending::Crash, ms(1));
    roster.refit(0, Refitting::Seaworthy);
    roster.accept_pause(0);
    let Some(pause) = roster.pauses.remove(&0) else {
        panic!("the berth pauses");
    };
    let turn = roster.pier.close();
    roster.law.shut();
    roster.absorb(turn, "the pool closed over an accepted pause");
    roster.stray(
        Signal::Elapsed(TimerElapsed::new(pause.id, pause.generation)),
        "an abandoned pause passed",
    );
    roster.drain();
}

#[test]
fn a_closing_wharf_dismisses_what_arrives_late() {
    a_closing_pool_dismisses_what_arrives_late::<Active<Wharf>>();
}

#[test]
fn a_closing_exchange_dismisses_what_arrives_late() {
    a_closing_pool_dismisses_what_arrives_late::<Active<Exchange>>();
}

/// How the host returns a pause it does not keep.
#[derive(Clone, Copy, Debug)]
enum Unkept {
    /// The timers refuse the pause.
    Refused,
    /// The host reports that it corrupted the request.
    Spoiled,
    /// The host never attempted the request.
    Untried,
}

/// A pause the host returns starts no replacement. While the pool is open the berth is reported
/// once and retires, and the pool reacts as its charter says; the other berth of a pool that
/// goes on still recovers in its own right. After the pool closed the return is reported once
/// and ends the pool's wait. A returned pause is never armed: its passing belongs to no timer.
fn a_pause_the_host_returns_starts_no_replacement<Dock: Pier>() {
    for unkept in [Unkept::Refused, Unkept::Spoiled, Unkept::Untried] {
        for reaction in [Reaction::RetireBerth, Reaction::ClosePool] {
            let charter = Charter::of(Tenure::Permanent, reaction, Pace::Constant);
            let mut roster = Roster::<Dock>::open(charter, 2);
            roster.stop(0, Ending::Crash, ms(1));
            roster.refit(0, Refitting::Seaworthy);
            let Some((armed, generation)) = roster
                .pauses
                .get(&0)
                .map(|pause| (pause.id, pause.generation))
            else {
                panic!("the berth pauses before its replacement");
            };
            roster.return_pause(0, unkept);
            assert_eq!(
                roster.law.standings[0],
                Standing::Gone,
                "{unkept:?} under {reaction:?}"
            );
            roster.stray(
                Signal::Elapsed(TimerElapsed::new(armed, generation)),
                "a returned pause passed",
            );
            match reaction {
                Reaction::RetireBerth => {
                    roster.stop(1, Ending::Crash, ms(2));
                    roster.recover(1, Refitting::Seaworthy);
                    assert_eq!(
                        roster.law.standings,
                        [Standing::Gone, Standing::Ready],
                        "{unkept:?}: the other berth is staffed again"
                    );
                    roster.close();
                }
                Reaction::ClosePool => {
                    assert_eq!(
                        roster.law.harbour,
                        Harbour::Closing,
                        "{unkept:?}: the pool closes over its ready crew"
                    );
                    roster.drain();
                }
            }

            let mut roster = Roster::<Dock>::open(charter, 2);
            roster.stop(0, Ending::Crash, ms(1));
            roster.refit(0, Refitting::Seaworthy);
            let turn = roster.pier.close();
            roster.law.shut();
            roster.absorb(turn, "the pool closed over a pause the host still holds");
            let Some(dismissal) = roster.dismissals.remove(&1) else {
                panic!("the one ready crew is dismissed");
            };
            let resolved =
                roster
                    .pier
                    .signal(Signal::Dismissed(EstablishedShutdownResolved::accepted(
                        dismissal,
                    )));
            assert_eq!(resolved.silent(), Wake::still());
            roster.stop(1, Ending::Normal, ms(9));
            assert_eq!(
                roster.law.harbour,
                Harbour::Closing,
                "{unkept:?}: the pool waits for the pause the host holds"
            );
            roster.return_pause(0, unkept);
            assert_eq!(roster.law.harbour, Harbour::Closed, "{unkept:?}");
        }
    }
}

#[test]
fn a_pause_the_host_returns_starts_no_wharf_replacement() {
    a_pause_the_host_returns_starts_no_replacement::<Active<Wharf>>();
}

#[test]
fn a_pause_the_host_returns_starts_no_exchange_replacement() {
    a_pause_the_host_returns_starts_no_replacement::<Active<Exchange>>();
}

/// How a bounded close ends.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Bound {
    /// The deadline passes while a crew still runs.
    Passes,
    /// The host refuses to keep the deadline.
    Refused,
    /// Every crew stops first.
    Unneeded,
}

/// A pool that may not wait for ever asks for one deadline when it closes. It ends when the
/// deadline passes, at once when the host refuses the deadline, and otherwise with its last
/// crew.
fn a_bounded_close_ends_at_its_deadline_or_with_its_last_crew<Dock: Pier>() {
    for bound in [Bound::Passes, Bound::Refused, Bound::Unneeded] {
        let charter = Charter::of(Tenure::Permanent, Reaction::RetireBerth, Pace::Immediate);
        let patience = Duration::from_secs(2);
        let mut roster = Roster::<Dock>::open_draining(
            charter,
            2,
            ActorDrainPolicy::RetireActorGraphAfter { deadline: patience },
        );
        let turn = roster.pier.close();
        roster.law.shut();
        roster.absorb(turn, "the pool closed with a deadline");
        let Some(deadline) = roster.deadline.take() else {
            panic!("a bounded close asks for its deadline");
        };
        let Some(dismissal) = roster.dismissals.remove(&0) else {
            panic!("the first crew is dismissed");
        };
        let resolved =
            roster
                .pier
                .signal(Signal::Dismissed(EstablishedShutdownResolved::accepted(
                    dismissal,
                )));
        assert_eq!(resolved.silent(), Wake::still());
        match bound {
            Bound::Passes => {
                let accepted = roster.pier.signal(Signal::Scheduled(SettledItem::Attempted(
                    ItemSettlement::Accepted(TimerScheduled {
                        id: deadline.id,
                        generation: deadline.generation,
                    }),
                )));
                assert_eq!(accepted.silent(), Wake::still());
                roster.stop(0, Ending::Normal, ms(5));
                let forced = roster.pier.signal(Signal::Elapsed(TimerElapsed::new(
                    deadline.id,
                    deadline.generation,
                )));
                roster.law.give_up();
                roster.absorb(forced, "the deadline passed");
            }
            Bound::Refused => {
                let forced = roster.pier.signal(Signal::Scheduled(SettledItem::Attempted(
                    ItemSettlement::Rejected {
                        item: deadline,
                        reason: ScheduleAfterRejection::DeadlineOverflow,
                    },
                )));
                roster.law.give_up();
                roster.absorb(forced, "the deadline was refused");
            }
            Bound::Unneeded => {
                roster.stop(0, Ending::Normal, ms(5));
                roster.drain();
            }
        }
    }
}

#[test]
fn a_bounded_wharf_close_ends_at_its_deadline_or_with_its_last_crew() {
    a_bounded_close_ends_at_its_deadline_or_with_its_last_crew::<Active<Wharf>>();
}

#[test]
fn a_bounded_exchange_close_ends_at_its_deadline_or_with_its_last_crew() {
    a_bounded_close_ends_at_its_deadline_or_with_its_last_crew::<Active<Exchange>>();
}

// ---------------------------------------------------------------------------------------------
// Delivery: a refused assignment, and a completion that overtakes its receipt
// ---------------------------------------------------------------------------------------------

impl Dockside {
    /// Submit one job and return its turn unread: nothing is delivered and nothing is judged.
    fn lodge(&mut self, ticket: u64) -> WharfTurn {
        let acted = self
            .pool
            .receive(
                Quay(1),
                FifoCommand::submit(
                    SubmissionId::new(ticket),
                    Cargo(ticket),
                    EstablishedRecipient::<WharfCustomer>::issued(Mooring(ticket)),
                    Admission {
                        submitted_at: self.origin,
                        flow: FlowId::new(1),
                    },
                ),
            )
            .unwrap_or_else(|error| panic!("a submission failed the wharf: {error}"));
        wharf_turn(acted)
    }

    fn lodged(&mut self, ticket: u64) -> (Vec<Word>, WharfTurn) {
        let turn = self.lodge(ticket);
        self.hear(turn)
    }

    fn signalled(&mut self, signal: Signal) -> (Vec<Word>, WharfTurn) {
        let turn = self.pool.signal(signal);
        self.hear(turn)
    }

    /// Read the customer words of one turn, and return its other lanes.
    fn hear(&mut self, mut turn: WharfTurn) -> (Vec<Word>, WharfTurn) {
        let words = core::mem::take(&mut turn.outcomes)
            .into_iter()
            .map(|(mooring, report)| wharf_word(&mut self.registry, mooring, report))
            .collect();
        (words, turn)
    }
}

impl Floor {
    fn lodge(&mut self, ticket: u64, key: u64) -> ExchangeTurn {
        self.keys.insert(ticket, key);
        let acted = self
            .pool
            .receive(
                Quay(1),
                KeyedCommand::submit(
                    SubmissionId::new(ticket),
                    key,
                    Cargo(ticket),
                    EstablishedRecipient::<ExchangeCustomer>::issued(Mooring(ticket)),
                    Admission {
                        submitted_at: self.origin,
                        flow: FlowId::new(ticket),
                    },
                ),
            )
            .unwrap_or_else(|error| panic!("a submission failed the exchange: {error}"));
        exchange_turn(acted)
    }

    fn lodged(&mut self, ticket: u64, key: u64) -> (Vec<Word>, ExchangeTurn) {
        let turn = self.lodge(ticket, key);
        self.hear(turn)
    }

    fn signalled(&mut self, signal: Signal) -> (Vec<Word>, ExchangeTurn) {
        let turn = self.pool.signal(signal);
        self.hear(turn)
    }

    fn hear(&mut self, mut turn: ExchangeTurn) -> (Vec<Word>, ExchangeTurn) {
        let mut seals = Vec::new();
        let words = core::mem::take(&mut turn.outcomes)
            .into_iter()
            .map(|(mooring, report)| self.read(mooring, report, &mut seals))
            .collect();
        (words, turn)
    }
}

/// The wake of a turn that issues one assignment and nothing else.
fn one_load() -> Wake {
    let mut wake = Wake::still();
    wake.work = 1;
    wake
}

/// A crew that refuses a delivery never held the job. The wharf gives the job to another crew
/// in the same turn, dismisses the refuser, and replaces or retires it only once it has both
/// acknowledged the dismissal and stopped. The job is stowed once.
#[test]
fn a_refused_wharf_delivery_moves_the_job_and_quarantines_the_crew() {
    for rehire in [Rehire::Always, Rehire::Never] {
        let mut dock = Dockside::open(Layout {
            crews: 2,
            room: 4,
            patience: None,
            rehire,
        });
        let (words, mut turn) = dock.lodged(1);
        assert_eq!(words, [word(1, Verdict::Admitted)]);
        assert_eq!(turn.wake(), one_load());
        let (refusal, kept) = offer(only(core::mem::take(&mut turn.work)), Gangway::Raised);
        assert!(kept.is_none(), "a raised gangway keeps nothing");

        let (words, mut turn) = dock.signalled(Signal::Delivered(refusal));
        assert_eq!(words, []);
        let mut moved = one_load();
        moved.dismissals = 1;
        assert_eq!(turn.wake(), moved, "{rehire:?}");
        let (receipt, kept) = offer(only(core::mem::take(&mut turn.work)), Gangway::Lowered);
        let Some((mooring, assignment)) = kept else {
            panic!("a lowered gangway keeps the work");
        };
        assert_eq!(dock.berth_at(mooring), 1, "the job moved to the other crew");
        assert_eq!(*assignment.payload(), Cargo(1));
        let receipted = dock.pool.signal(Signal::Delivered(receipt));
        assert_eq!(receipted.silent(), Wake::still());

        // The other crew still serves: a newcomer waits in the line.
        let (words, waiting) = dock.lodged(2);
        assert_eq!(words, [word(2, Verdict::Admitted)]);
        assert_eq!(waiting.wake(), Wake::still());

        let dismissal = only(core::mem::take(&mut turn.dismissals));
        let resolved = dock
            .pool
            .signal(Signal::Dismissed(EstablishedShutdownResolved::accepted(
                dismissal,
            )));
        assert_eq!(
            resolved.silent(),
            Wake::still(),
            "the refuser has yet to stop"
        );
        let Some(refuser) = dock.crews[0].take() else {
            panic!("berth 0 has its first crew");
        };
        let stopped = dock.pool.signal(Signal::Stopped(ChildStopped::new(
            refuser,
            Ok(Exit::Normal),
            dock.origin,
        )));
        let mut lawful = Wake::still();
        match rehire {
            Rehire::Always => lawful.refits = 1,
            Rehire::Never => lawful.heralds = vec![Herald::Retired { berth: 0 }],
        }
        assert_eq!(stopped.silent(), lawful, "{rehire:?}");

        let Some(crew) = dock.crews[1] else {
            panic!("berth 1 has its first crew");
        };
        let report = assignment.complete(Stowed(1)).into_inner();
        let (words, served) = dock.signalled(Signal::Finished(ChildReport::new(
            crew,
            report,
            dock.origin,
        )));
        assert_eq!(words, [word(1, Verdict::Stowed { berth: 1 })]);
        assert_eq!(served.wake(), one_load(), "the newcomer follows");
        dock.registry.audit(Custody::Open);
    }
}

/// A job whose delivery is refused returns to its own place in its flow, ahead of the jobs of
/// that flow admitted after it. With no other crew free it waits there and is served next.
#[test]
fn a_refused_wharf_job_waits_ahead_of_the_later_jobs_of_its_flow() {
    let mut dock = Dockside::open(Layout {
        crews: 2,
        room: 4,
        patience: None,
        rehire: Rehire::Always,
    });
    let (words, mut first) = dock.lodged(1);
    assert_eq!(words, [word(1, Verdict::Admitted)]);
    assert_eq!(first.wake(), one_load());
    let (refusal, kept) = offer(only(core::mem::take(&mut first.work)), Gangway::Raised);
    assert!(kept.is_none(), "a raised gangway keeps nothing");

    let (words, mut second) = dock.lodged(2);
    assert_eq!(words, [word(2, Verdict::Admitted)]);
    assert_eq!(second.wake(), one_load());
    let (receipt, kept) = offer(only(core::mem::take(&mut second.work)), Gangway::Lowered);
    let Some((mooring, assignment)) = kept else {
        panic!("a lowered gangway keeps the work");
    };
    assert_eq!(dock.berth_at(mooring), 1);
    let receipted = dock.pool.signal(Signal::Delivered(receipt));
    assert_eq!(receipted.silent(), Wake::still());
    for ticket in [3, 4] {
        let (words, queued) = dock.lodged(ticket);
        assert_eq!(words, [word(ticket, Verdict::Admitted)]);
        assert_eq!(queued.wake(), Wake::still());
    }

    let (words, refused) = dock.signalled(Signal::Delivered(refusal));
    assert_eq!(words, []);
    let mut dismissed = Wake::still();
    dismissed.dismissals = 1;
    assert_eq!(
        refused.wake(),
        dismissed,
        "no crew is free to take the returned job"
    );

    let Some(crew) = dock.crews[1] else {
        panic!("berth 1 has its first crew");
    };
    let mut carried = (2, assignment);
    for next in [1, 3, 4] {
        let (ticket, assignment) = carried;
        let report = assignment.complete(Stowed(ticket)).into_inner();
        let (words, mut turn) = dock.signalled(Signal::Finished(ChildReport::new(
            crew,
            report,
            dock.origin,
        )));
        assert_eq!(words, [word(ticket, Verdict::Stowed { berth: 1 })]);
        assert_eq!(turn.wake(), one_load());
        let (receipt, kept) = offer(only(core::mem::take(&mut turn.work)), Gangway::Lowered);
        let Some((mooring, assignment)) = kept else {
            panic!("a lowered gangway keeps the work");
        };
        assert_eq!(dock.berth_at(mooring), 1);
        assert_eq!(
            *assignment.payload(),
            Cargo(next),
            "the refused job keeps its place in its flow"
        );
        let receipted = dock.pool.signal(Signal::Delivered(receipt));
        assert_eq!(receipted.silent(), Wake::still());
        carried = (next, assignment);
    }
    dock.registry.audit(Custody::Open);
}

/// A dismissed crew never serves again. Where the yard replaces crews its berth still stands,
/// and a newcomer waits for the replacement. Where it does not, a wharf whose only crew is
/// dismissed has no crew that can serve now or later: it turns the newcomer away at once, and
/// returns the refused job when that crew has stopped.
#[test]
fn a_wharf_whose_only_crew_is_dismissed_stands_only_where_crews_are_replaced() {
    for rehire in [Rehire::Always, Rehire::Never] {
        let mut dock = Dockside::open(Layout {
            crews: 1,
            room: 4,
            patience: None,
            rehire,
        });
        let (words, mut turn) = dock.lodged(1);
        assert_eq!(words, [word(1, Verdict::Admitted)]);
        assert_eq!(turn.wake(), one_load());
        let (refusal, kept) = offer(only(core::mem::take(&mut turn.work)), Gangway::Raised);
        assert!(kept.is_none(), "a raised gangway keeps nothing");
        let (words, mut turn) = dock.signalled(Signal::Delivered(refusal));
        assert_eq!(words, []);
        let mut dismissed = Wake::still();
        dismissed.dismissals = 1;
        assert_eq!(turn.wake(), dismissed, "{rehire:?}");

        let (words, newcomer) = dock.lodged(2);
        let told = match rehire {
            Rehire::Always => Verdict::Admitted,
            Rehire::Never => Verdict::TurnedAway(TurnedAway::NoCrew),
        };
        assert_eq!(words, [word(2, told)], "{rehire:?}");
        assert_eq!(newcomer.wake(), Wake::still());

        let dismissal = only(core::mem::take(&mut turn.dismissals));
        let resolved = dock
            .pool
            .signal(Signal::Dismissed(EstablishedShutdownResolved::accepted(
                dismissal,
            )));
        assert_eq!(
            resolved.silent(),
            Wake::still(),
            "the refuser has yet to stop"
        );
        let Some(refuser) = dock.crews[0].take() else {
            panic!("berth 0 has its first crew");
        };
        let (words, stopped) = dock.signalled(Signal::Stopped(ChildStopped::new(
            refuser,
            Ok(Exit::Normal),
            dock.origin,
        )));
        let mut lawful = Wake::still();
        match rehire {
            Rehire::Always => {
                assert_eq!(words, []);
                lawful.refits = 1;
            }
            Rehire::Never => {
                assert_eq!(words, [word(1, Verdict::Unserved(Unserved::NoCrew))]);
                lawful.heralds = vec![Herald::Retired { berth: 0 }];
            }
        }
        assert_eq!(stopped.wake(), lawful, "{rehire:?}");
        dock.registry.audit(Custody::Open);
    }
}

/// A key's berth keeps its jobs and its pledges while its crew is quarantined, and takes no
/// newcomer and no pledge until that crew has acknowledged its dismissal and stopped. Then the
/// berth is refitted and its replacement serves the returned job, or the berth retires and
/// returns it.
#[test]
fn a_refused_exchange_delivery_keeps_the_job_at_its_quarantined_berth() {
    for rehire in [Rehire::Always, Rehire::Never] {
        let mut floor = Floor::open(floorplan(2, 8, Eviction::Refuse, rehire));
        let (words, mut turn) = floor.lodged(1, 0);
        assert_eq!(words, [word(1, Verdict::Admitted)]);
        let (refusal, kept) = offer(only(core::mem::take(&mut turn.work)), Gangway::Raised);
        assert!(kept.is_none(), "a raised gangway keeps nothing");
        // Two later jobs of the key wait behind the one whose delivery is still out.
        for ticket in [5, 6] {
            let (words, queued) = floor.lodged(ticket, 0);
            assert_eq!(words, [word(ticket, Verdict::Admitted)]);
            assert_eq!(queued.wake(), Wake::still());
        }

        let (words, mut turn) = floor.signalled(Signal::Delivered(refusal));
        assert_eq!(words, []);
        let mut quarantined = Wake::still();
        quarantined.dismissals = 1;
        assert_eq!(turn.wake(), quarantined, "{rehire:?}");
        floor.law.hands[0] = Hand::Quarantined;

        let (words, refused) = floor.lodged(2, 0);
        assert_eq!(words, [word(2, Verdict::TurnedAway(TurnedAway::BerthGone))]);
        assert_eq!(refused.wake(), Wake::still());
        let unpledged = floor.plead(Plea::Move {
            key: 4,
            expect: Expect::Absent,
            berth: 0,
        });
        assert_eq!(unpledged, Answer::Refused(Refusal::BerthGone));

        let dismissal = only(core::mem::take(&mut turn.dismissals));
        let resolved = floor
            .pool
            .signal(Signal::Dismissed(EstablishedShutdownResolved::accepted(
                dismissal,
            )));
        assert_eq!(
            resolved.silent(),
            Wake::still(),
            "the refuser has yet to stop"
        );
        let Some(refuser) = floor.crews[0].take() else {
            panic!("berth 0 has its first crew");
        };
        let (words, mut stopped) = floor.signalled(Signal::Stopped(ChildStopped::new(
            refuser,
            Ok(Exit::Normal),
            floor.origin,
        )));
        match rehire {
            Rehire::Never => {
                assert_eq!(
                    words,
                    [1, 5, 6].map(|ticket| word(ticket, Verdict::Unserved(Unserved::BerthGone)))
                );
                let mut retired = Wake::complaining(1);
                retired.heralds = vec![Herald::Retired { berth: 0 }];
                assert_eq!(stopped.wake(), retired);
            }
            Rehire::Always => {
                assert_eq!(words, []);
                let mut refitting = Wake::still();
                refitting.refits = 1;
                assert_eq!(stopped.wake(), refitting);
                let (receipt, starting) = only(core::mem::take(&mut stopped.refits)).start();
                let started = floor
                    .pool
                    .signal(Signal::RefitStarted(SettledItem::Attempted(
                        ItemSettlement::Accepted(receipt),
                    )));
                assert_eq!(started.silent(), Wake::still());
                let ControlFlow::Break(refitted) =
                    starting.accept(WorkerSubmission::new(Stevedore))
                else {
                    panic!("one berth completes one refit");
                };
                let mut launched = floor.pool.signal(Signal::RefitReturned(refitted));
                let hiring = only(core::mem::take(&mut launched.hirings));
                let (crew, ready) = muster(&mut floor.pool, hiring);
                floor.crews[0] = Some(crew);
                // The replacement is ready: the job its predecessor refused is its first, ahead
                // of the later jobs of its key.
                let (words, mut ready) = floor.hear(ready);
                assert_eq!(words, []);
                let mut returned = one_load();
                returned.heralds = vec![Herald::Returned { berth: 0, round: 1 }];
                assert_eq!(ready.wake(), returned);
                let (receipt, kept) =
                    offer(only(core::mem::take(&mut ready.work)), Gangway::Lowered);
                let Some((mooring, assignment)) = kept else {
                    panic!("a lowered gangway keeps the work");
                };
                assert_eq!(mooring, crew_mooring(crew));
                assert_eq!(*assignment.payload(), Cargo(1));
                let receipted = floor.pool.signal(Signal::Delivered(receipt));
                assert_eq!(receipted.silent(), Wake::still());
                let report = assignment.complete(Stowed(1)).into_inner();
                let (words, mut served) = floor.signalled(Signal::Finished(ChildReport::new(
                    crew,
                    report,
                    floor.origin,
                )));
                assert_eq!(words, [word(1, Verdict::Stowed { berth: 0 })]);
                assert_eq!(served.wake(), one_load(), "the key's next job follows");
                let (receipt, kept) =
                    offer(only(core::mem::take(&mut served.work)), Gangway::Lowered);
                let Some((mooring, assignment)) = kept else {
                    panic!("a lowered gangway keeps the work");
                };
                assert_eq!(mooring, crew_mooring(crew));
                assert_eq!(*assignment.payload(), Cargo(5));
                let receipted = floor.pool.signal(Signal::Delivered(receipt));
                assert_eq!(receipted.silent(), Wake::still());
            }
        }
        floor.registry.audit(Custody::Open);
    }
}

/// A completion that arrives before the receipt of its delivery tells the customer nothing yet.
/// The receipt releases it, once, and only then does the crew take its next job.
#[test]
fn a_wharf_completion_waits_for_the_receipt_of_its_delivery() {
    let mut dock = Dockside::open(Layout {
        crews: 1,
        room: 4,
        patience: None,
        rehire: Rehire::Never,
    });
    let (_, mut turn) = dock.lodged(1);
    let (words, waiting) = dock.lodged(2);
    assert_eq!(words, [word(2, Verdict::Admitted)]);
    assert_eq!(waiting.wake(), Wake::still());
    let (receipt, kept) = offer(only(core::mem::take(&mut turn.work)), Gangway::Lowered);
    let Some((_, assignment)) = kept else {
        panic!("a lowered gangway keeps the work");
    };
    let Some(crew) = dock.crews[0] else {
        panic!("berth 0 has its first crew");
    };
    let report = assignment.complete(Stowed(1)).into_inner();
    let early = dock.pool.signal(Signal::Finished(ChildReport::new(
        crew,
        report,
        dock.origin,
    )));
    assert_eq!(early.silent(), Wake::still(), "the completion waits");
    let (words, released) = dock.signalled(Signal::Delivered(receipt));
    assert_eq!(words, [word(1, Verdict::Stowed { berth: 0 })]);
    assert_eq!(released.wake(), one_load(), "the crew takes its next job");
    dock.registry.audit(Custody::Open);
}

#[test]
fn an_exchange_completion_waits_for_the_receipt_of_its_delivery() {
    let mut floor = Floor::open(floorplan(1, 8, Eviction::Refuse, Rehire::Never));
    let (_, mut turn) = floor.lodged(1, 0);
    let (words, waiting) = floor.lodged(2, 0);
    assert_eq!(words, [word(2, Verdict::Admitted)]);
    assert_eq!(waiting.wake(), Wake::still());
    let (receipt, kept) = offer(only(core::mem::take(&mut turn.work)), Gangway::Lowered);
    let Some((_, assignment)) = kept else {
        panic!("a lowered gangway keeps the work");
    };
    let Some(crew) = floor.crews[0] else {
        panic!("berth 0 has its first crew");
    };
    let report = assignment.complete(Stowed(1)).into_inner();
    let early = floor.pool.signal(Signal::Finished(ChildReport::new(
        crew,
        report,
        floor.origin,
    )));
    assert_eq!(early.silent(), Wake::still(), "the completion waits");
    let (words, released) = floor.signalled(Signal::Delivered(receipt));
    assert_eq!(words, [word(1, Verdict::Stowed { berth: 0 })]);
    assert_eq!(released.wake(), one_load(), "the crew takes its next job");
    floor.registry.audit(Custody::Open);
}

// ---------------------------------------------------------------------------------------------
// Sinks outside the crate, read by a clerk that can stop part-way through one turn
// ---------------------------------------------------------------------------------------------

/// How a pool handed one outcome to its customer capability.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Manner {
    Delivered,
    Refused,
}

/// The kind of one pool outcome.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Tale {
    Admitted,
    TurnedAway,
    Stowed,
    Unserved,
    Abandoned,
    HandedBack,
}

trait Told {
    fn tale(&self) -> Tale;
}

impl Told for WharfReport {
    fn tale(&self) -> Tale {
        match self.kind() {
            FifoOutcomeKind::Accepted => Tale::Admitted,
            FifoOutcomeKind::Rejected => Tale::TurnedAway,
            FifoOutcomeKind::Completed => Tale::Stowed,
            FifoOutcomeKind::ReturnedQueued => Tale::Unserved,
            FifoOutcomeKind::AssignedFailed => Tale::Abandoned,
            FifoOutcomeKind::ReturnedAssigned => Tale::HandedBack,
        }
    }
}

impl Told for ExchangeReport {
    fn tale(&self) -> Tale {
        match self {
            KeyedOutcome::Accepted { .. } => Tale::Admitted,
            KeyedOutcome::Rejected { .. } => Tale::TurnedAway,
            KeyedOutcome::Completed { .. } => Tale::Stowed,
            KeyedOutcome::ReturnedQueued { .. } => Tale::Unserved,
            KeyedOutcome::AssignedFailed { .. } => Tale::Abandoned,
            KeyedOutcome::ReturnedAssigned { .. } => Tale::HandedBack,
        }
    }
}

/// A customer capability outside the crate. It posts each outcome as one interpreter request
/// and records whether the pool handed that outcome over as a refusal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Courier(u64);

#[derive(Debug, Eq, PartialEq)]
struct Parcel<Outcome> {
    customer: u64,
    manner: Manner,
    outcome: Outcome,
}

impl<Outcome> InterpreterRequest for Parcel<Outcome> {
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

impl<Outcome: Send> OwnedItem for Parcel<Outcome> {
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
}

impl<Outcome> CustomerSink<Outcome> for Courier {
    type Sends = InterpreterRequests<Parcel<Outcome>>;

    fn deliver(self, outcome: Outcome) -> Self::Sends {
        InterpreterRequests::one(Parcel {
            customer: self.0,
            manner: Manner::Delivered,
            outcome,
        })
    }

    fn deliver_rejected(self, outcome: Outcome) -> Self::Sends {
        InterpreterRequests::one(Parcel {
            customer: self.0,
            manner: Manner::Refused,
            outcome,
        })
    }
}

/// A customer capability that keeps the published default for a refusal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Porter(u64);

impl<Outcome> CustomerSink<Outcome> for Porter {
    type Sends = InterpreterRequests<Parcel<Outcome>>;

    fn deliver(self, outcome: Outcome) -> Self::Sends {
        InterpreterRequests::one(Parcel {
            customer: self.0,
            manner: Manner::Delivered,
            outcome,
        })
    }
}

/// What a supervisor's lifecycle notice said.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Saga {
    Cancelled,
    Retired,
    Other,
}

/// What one request of a turn is, in the vocabulary of this suite.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Mark {
    Watch,
    Induction,
    Parcel {
        customer: u64,
        tale: Tale,
        manner: Manner,
    },
    Slip(u64),
    Work(Mooring),
    Refit,
    Pause,
    Dismissal,
    Notice(Herald),
    Chronicle(Saga),
    Complaint,
}

const fn parcel(customer: u64, tale: Tale, manner: Manner) -> Mark {
    Mark::Parcel {
        customer,
        tale,
        manner,
    }
}

trait Marked {
    fn mark(&self) -> Mark;
}

/// What acceptance leaves with the host: the work it delivered, the inductions and refits it
/// started.
#[derive(Default)]
struct Shelf {
    loads: Vec<EstablishedDelivery<Stevedore>>,
    inductions: Vec<Induction>,
    overhauls: Vec<Overhaul>,
}

type Overhaul = StartingWorkerPreparation<Shipyard, Berth, Stevedore>;

/// A request the clerk can take: it knows the receipt its acceptance owes.
trait Receipted: OwnedItem + Marked {
    fn receipt(self, shelf: &mut Shelf) -> Self::Accepted;
}

impl Marked for ObserveChild<Stevedore, ChildHead> {
    fn mark(&self) -> Mark {
        Mark::Watch
    }
}

impl Receipted for ObserveChild<Stevedore, ChildHead> {
    fn receipt(self, _: &mut Shelf) {}
}

impl Marked for Induction {
    fn mark(&self) -> Mark {
        Mark::Induction
    }
}

impl Receipted for Induction {
    fn receipt(self, shelf: &mut Shelf) {
        shelf.inductions.push(self);
    }
}

impl<Outcome: Told> Marked for Parcel<Outcome> {
    fn mark(&self) -> Mark {
        parcel(self.customer, self.outcome.tale(), self.manner)
    }
}

impl<Outcome: Told + Send> Receipted for Parcel<Outcome> {
    fn receipt(self, _: &mut Shelf) {}
}

impl<Outcome> Marked for Stamped<Outcome> {
    fn mark(&self) -> Mark {
        Mark::Slip(self.serial)
    }
}

impl<Outcome: Send> Receipted for Stamped<Outcome> {
    fn receipt(self, _: &mut Shelf) {}
}

impl Marked for Work {
    fn mark(&self) -> Mark {
        let Quay(mooring) = self.target().address();
        Mark::Work(Mooring(mooring))
    }
}

impl Marked for EstablishedDelivery<Stevedore> {
    fn mark(&self) -> Mark {
        let Quay(mooring) = self.to.address();
        Mark::Work(Mooring(mooring))
    }
}

impl Marked for Refit {
    fn mark(&self) -> Mark {
        Mark::Refit
    }
}

impl Receipted for Refit {
    fn receipt(self, shelf: &mut Shelf) -> WorkerPreparationStarted {
        let (receipt, overhaul) = self.start();
        shelf.overhauls.push(overhaul);
        receipt
    }
}

impl Marked for ScheduleAfter {
    fn mark(&self) -> Mark {
        Mark::Pause
    }
}

impl Receipted for ScheduleAfter {
    fn receipt(self, _: &mut Shelf) -> TimerScheduled {
        TimerScheduled {
            id: self.id,
            generation: self.generation,
        }
    }
}

impl Marked for ShutdownEstablished<Crew, Here> {
    fn mark(&self) -> Mark {
        Mark::Dismissal
    }
}

impl Receipted for ShutdownEstablished<Crew, Here> {
    fn receipt(self, _: &mut Shelf) -> ShutdownId {
        self.id
    }
}

impl Marked for Bulletin<PoolLifecycle<Berth>> {
    fn mark(&self) -> Mark {
        assert_eq!(self.channel, GAZETTE.0, "a notice left its route");
        Mark::Notice(heralded(&self.notice))
    }
}

impl Marked for Bulletin<DynamicLifecycle<u64, Stevedore>> {
    fn mark(&self) -> Mark {
        assert_eq!(self.channel, GAZETTE.0, "a notice left its route");
        Mark::Chronicle(match self.notice {
            DynamicLifecycle::OperationCancelled { .. } => Saga::Cancelled,
            DynamicLifecycle::EntryRetired { .. } => Saga::Retired,
            _ => Saga::Other,
        })
    }
}

impl Marked for Bulletin<FixedLifecycle<Berth, Stevedore>> {
    fn mark(&self) -> Mark {
        assert_eq!(self.channel, GAZETTE.0, "a notice left its route");
        Mark::Chronicle(match self.notice.event() {
            FixedLifecycleEvent::MemberRetired { .. } => Saga::Retired,
            _ => Saga::Other,
        })
    }
}

impl<Notice: Send> Receipted for Bulletin<Notice>
where
    Self: Marked,
{
    fn receipt(self, _: &mut Shelf) {}
}

impl<Diagnostic> Marked for DiagnosticAction<Logbook, Diagnostic> {
    fn mark(&self) -> Mark {
        match self {
            Self::Deliver { route, .. } => {
                assert_eq!(*route, LOGBOOK, "a diagnostic left its route")
            }
            Self::Terminal { .. } => panic!("a routed diagnostic became terminal"),
        }
        Mark::Complaint
    }
}

impl<Diagnostic: Send> Receipted for DiagnosticAction<Logbook, Diagnostic> {
    fn receipt(self, _: &mut Shelf) -> DiagnosticAccepted<Diagnostic> {
        DiagnosticAccepted::delivered()
    }
}

/// Where the clerk stops. A place counts the requests the clerk took before it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Stop {
    Nowhere,
    /// Take the request at this place and answer with a traversal fault.
    Spoil(usize),
    /// Leave the request at this place untaken.
    Withhold(usize),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Handling {
    Take,
    Spoil,
    Withhold,
}

/// A host that interprets every request of either pool and of both supervisors.
struct Clerk {
    stop: Stop,
    offered: Vec<Mark>,
    taken: Vec<Mark>,
    shelf: Shelf,
}

impl Clerk {
    fn stopping(stop: Stop) -> Self {
        Self {
            stop,
            offered: Vec::new(),
            taken: Vec::new(),
            shelf: Shelf::default(),
        }
    }

    fn handling(&mut self, mark: Mark) -> Handling {
        self.offered.push(mark);
        let place = self.taken.len();
        match self.stop {
            Stop::Spoil(stop) if stop == place => Handling::Spoil,
            Stop::Withhold(stop) if stop == place => Handling::Withhold,
            Stop::Nowhere | Stop::Spoil(_) | Stop::Withhold(_) => Handling::Take,
        }
    }
}

type Settled<Item> = ItemSettlement<
    Item,
    <Item as OwnedItem>::Accepted,
    <Item as OwnedItem>::Rejection,
    <Item as OwnedItem>::Prerequisite,
>;

impl<Item, RootEvent, Path> InterpretItem<Item, RootEvent, Path> for Clerk
where
    Item: Receipted,
{
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<Item>,
        received: &'a mut Option<Settled<Item>>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        Item: 'a,
    {
        async move {
            assert!(received.is_none(), "a settled request was offered again");
            let Some(mark) = input.as_ref().map(Marked::mark) else {
                panic!("a request was offered without its input");
            };
            let handling = self.handling(mark);
            if handling == Handling::Withhold {
                return;
            }
            let Some(item) = input.take() else {
                return;
            };
            *received = Some(match handling {
                Handling::Spoil | Handling::Withhold => ItemSettlement::Corrupt {
                    item,
                    fault: InterpreterFault::CorruptTraversal,
                },
                Handling::Take => {
                    self.taken.push(mark);
                    ItemSettlement::Accepted(item.receipt(&mut self.shelf))
                }
            });
        }
    }
}

impl<RootEvent, Path> InterpretItem<Work, RootEvent, Path> for Clerk {
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<EstablishedDelivery<Stevedore>>,
        received: &'a mut Option<Handover>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        Work: 'a,
    {
        async move {
            assert!(received.is_none(), "a settled assignment was offered again");
            let Some(mark) = input.as_ref().map(Marked::mark) else {
                panic!("an assignment was offered without its delivery");
            };
            let handling = self.handling(mark);
            if handling == Handling::Withhold {
                return;
            }
            let Some(delivery) = input.take() else {
                return;
            };
            *received = Some(match handling {
                Handling::Spoil | Handling::Withhold => ItemSettlement::Corrupt {
                    item: delivery,
                    fault: InterpreterFault::CorruptTraversal,
                },
                Handling::Take => {
                    self.taken.push(mark);
                    self.shelf.loads.push(delivery);
                    ItemSettlement::Accepted(())
                }
            });
        }
    }
}

/// How one request of a turn ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Row {
    /// The clerk took it and owes it nothing more.
    Taken,
    /// The clerk faulted on it and returned it whole.
    Spoiled(Mark),
    /// The clerk never reached it. It returns whole.
    Untouched(Mark),
}

/// Read one lane of a settled turn, in the order the lane was published.
fn read<Item>(settled: &[ActionItemResult<Item>], rows: &mut Vec<Row>)
where
    Item: ActionItem + Marked,
{
    rows.extend(settled.iter().map(|settled| match settled {
        SettledItem::Attempted(ItemSettlement::Accepted(_)) => Row::Taken,
        SettledItem::Attempted(ItemSettlement::Corrupt { item, fault }) => {
            assert_eq!(*fault, InterpreterFault::CorruptTraversal);
            Row::Spoiled(item.mark())
        }
        SettledItem::Attempted(
            ItemSettlement::Rejected { .. } | ItemSettlement::Blocked { .. },
        ) => panic!("this clerk neither rejects nor blocks"),
        SettledItem::Unattempted(item) => Row::Untouched(item.mark()),
    }));
}

fn read_lane<Item>(settled: Vec<ActionItemResult<Item>>) -> Vec<Row>
where
    Item: ActionItem + Marked,
{
    let mut rows = Vec::new();
    read(&settled, &mut rows);
    rows
}

type Progress<Product> = Option<
    InterpretationProgress<
        Product,
        <Product as SendSettlements>::InterpretationCustody,
        <Product as SendSettlements>::Settlements,
    >,
>;

/// Interpret the requests of one turn until the clerk stops or the turn ends.
fn attend<Product>(progress: &mut Progress<Product>, clerk: &mut Clerk)
where
    Product: InterpretSends<Clerk, (), Here>,
{
    answered(Product::interpret(progress, clerk));
}

/// Stop a clerk at every place of one turn, once by a fault and once by leaving the request
/// untaken.
///
/// `stage` builds the same turn afresh for every walk, since no request can be copied.
/// `expected` names every request of the turn in the order the product publishes it.
fn halted_everywhere<Product>(
    stage: impl Fn() -> Product,
    rows: fn(Product::Settlements) -> Vec<Row>,
    expected: &[Mark],
) where
    Product: InterpretSends<Clerk, (), Here>,
{
    let mut clerk = Clerk::stopping(Stop::Nowhere);
    let mut progress = Some(InterpretationProgress::Original(stage()));
    attend(&mut progress, &mut clerk);
    let Some(InterpretationProgress::Completed(Interpretation::Complete(settled))) = progress
    else {
        panic!("a clerk that stops nowhere completes the turn");
    };
    assert_eq!(clerk.taken, expected, "the turn publishes other requests");
    assert_eq!(clerk.offered, expected);
    let settled = rows(settled);
    assert_eq!(settled, vec![Row::Taken; expected.len()]);

    for place in 0..expected.len() {
        let mut clerk = Clerk::stopping(Stop::Spoil(place));
        let mut progress = Some(InterpretationProgress::Original(stage()));
        attend(&mut progress, &mut clerk);
        let Some(InterpretationProgress::Completed(Interpretation::Corrupt(settled))) = progress
        else {
            panic!("a fault at place {place} did not end the turn as corrupt");
        };
        assert_eq!(clerk.taken, expected[..place], "a fault at place {place}");
        assert_eq!(
            clerk.offered,
            expected[..=place],
            "a fault at place {place}"
        );
        let mut forecast = vec![Row::Taken; place];
        forecast.push(Row::Spoiled(expected[place]));
        forecast.extend(expected[place + 1..].iter().copied().map(Row::Untouched));
        let settled = rows(settled);
        assert_eq!(settled, forecast, "a fault at place {place}");

        let mut clerk = Clerk::stopping(Stop::Withhold(place));
        let mut progress = Some(InterpretationProgress::Original(stage()));
        attend(&mut progress, &mut clerk);
        Product::finish_interpretation(&mut progress);
        assert!(
            matches!(progress, Some(InterpretationProgress::Interpreting(_))),
            "a request left untaken at place {place} was settled for the clerk"
        );
        assert_eq!(clerk.taken, expected[..place], "a halt at place {place}");
        assert_eq!(clerk.offered, expected[..=place], "a halt at place {place}");
        clerk.stop = Stop::Nowhere;
        attend(&mut progress, &mut clerk);
        let Some(InterpretationProgress::Completed(Interpretation::Complete(settled))) = progress
        else {
            panic!("a clerk that resumed at place {place} did not complete the turn");
        };
        assert_eq!(
            clerk.taken, expected,
            "a resumed clerk takes each request once"
        );
        let mut offered = expected[..=place].to_vec();
        offered.extend_from_slice(&expected[place..]);
        assert_eq!(
            clerk.offered, offered,
            "only the untaken request is offered again"
        );
        let settled = rows(settled);
        assert_eq!(settled, vec![Row::Taken; expected.len()]);
    }
}

// ---------------------------------------------------------------------------------------------
// Either pool with couriers for customers, run by a clerk
// ---------------------------------------------------------------------------------------------

type Depot = FifoPool<Berth, Stevedore, Shipyard, Logbook, Cargo, Stowed, Gazette, Courier>;
type Bourse = KeyedPool<
    Berth,
    Stevedore,
    Shipyard,
    fn(&u64) -> Berth,
    Logbook,
    u64,
    Cargo,
    Stowed,
    Gazette,
    Courier,
    Slips,
>;

/// One turn of an office: its whole product, unread, beside the crews it asks for.
struct Outturn<Sends> {
    sends: Sends,
    hirings: Vec<Hiring>,
}

fn outturn<Phase, Sends>(acted: Actions<Quay, Phase, Sends, Births<Crew>>) -> Outturn<Sends> {
    let Actions { sends, creates, .. } = acted;
    Outturn {
        sends,
        hirings: creates.into_iter().collect(),
    }
}

type Settlements<Pool> = <<Pool as Behavior>::Sends as SendSettlements>::Settlements;

/// A pool whose customers are couriers, under the names this suite gives its inputs.
trait Office: Behavior<Sends: InterpretSends<Clerk, (), Here>> + Sized {
    fn launch(
        layout: Floorplan,
        recovery: PoolRecovery<Shipyard>,
    ) -> (Active<Self>, Outturn<Self::Sends>);

    fn signal(pool: &mut Active<Self>, signal: Signal) -> Outturn<Self::Sends>;

    fn submit(pool: &mut Active<Self>, ticket: u64, key: u64, at: Instant) -> Outturn<Self::Sends>;

    fn close(pool: &mut Active<Self>) -> Outturn<Self::Sends>;

    /// Read a settled turn in the order its product interprets it, beside what returns to the
    /// pool.
    fn read(settled: Settlements<Self>) -> (Vec<Row>, Vec<Signal>);

    fn rows(settled: Settlements<Self>) -> Vec<Row> {
        let (rows, _) = Self::read(settled);
        rows
    }
}

impl Office for Depot {
    fn launch(
        layout: Floorplan,
        recovery: PoolRecovery<Shipyard>,
    ) -> (Active<Self>, Outturn<Self::Sends>) {
        let begun = queue::new(
            |_: &Berth| WorkerSubmission::new(Stevedore),
            berths(layout.berths),
            queue::Config {
                startup: StartupLimit::new(usize::from(layout.berths))
                    .unwrap_or_else(|_| panic!("a roster has a crew")),
                recovery,
                backlog: BacklogCapacity::new(layout.room),
                dwell: None,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::deliver_to(LOGBOOK),
            },
        )
        .publish_lifecycle(GAZETTE)
        .with_customer::<Courier>()
        .build()
        .unwrap_or_else(|_| panic!("every berth has a first crew"))
        .initialize()
        .unwrap_or_else(|error| panic!("the depot opens: {error}"));
        (begun.behavior, outturn(begun.actions))
    }

    fn signal(pool: &mut Active<Self>, signal: Signal) -> Outturn<Self::Sends> {
        outturn(
            pool.transition(fifo_event(signal))
                .unwrap_or_else(|error| panic!("a depot turn failed: {error}")),
        )
    }

    fn submit(pool: &mut Active<Self>, ticket: u64, _: u64, at: Instant) -> Outturn<Self::Sends> {
        let command = FifoCommand::submit(
            SubmissionId::new(ticket),
            Cargo(ticket),
            Courier(ticket),
            Admission {
                submitted_at: at,
                flow: FlowId::new(ticket),
            },
        );
        outturn(
            pool.receive(Quay(1), command)
                .unwrap_or_else(|error| panic!("a submission failed the depot: {error}")),
        )
    }

    fn close(pool: &mut Active<Self>) -> Outturn<Self::Sends> {
        outturn(
            pool.receive(Quay(1), FifoCommand::shutdown())
                .unwrap_or_else(|error| panic!("a depot shutdown failed: {error}")),
        )
    }

    fn read(settled: Settlements<Self>) -> (Vec<Row>, Vec<Signal>) {
        let mut rows = Vec::new();
        read(&settled.worker_observations, &mut rows);
        read(&settled.worker_initializations, &mut rows);
        read(&settled.customer_outcomes, &mut rows);
        let work = settled.worker_assignments.into_inputs();
        read(&work, &mut rows);
        let refits = settled.worker_preparations.into_inputs();
        read(&refits, &mut rows);
        let pauses = settled.restart_schedules.into_inputs();
        read(&pauses, &mut rows);
        read(&settled.worker_shutdowns, &mut rows);
        read(&settled.lifecycle, &mut rows);
        read(&settled.diagnostics, &mut rows);
        (rows, returned(work, refits, pauses))
    }
}

impl Office for Bourse {
    fn launch(
        layout: Floorplan,
        recovery: PoolRecovery<Shipyard>,
    ) -> (Active<Self>, Outturn<Self::Sends>) {
        let selector: fn(&u64) -> Berth = match layout.berths {
            1 => berth_for_one,
            2 => berth_for_two,
            _ => berth_for_three,
        };
        let begun = router::builder(
            |_: &Berth| WorkerSubmission::new(Stevedore),
            berths(layout.berths),
            selector,
            router::Config {
                startup: StartupLimit::new(usize::from(layout.berths))
                    .unwrap_or_else(|_| panic!("a roster has a crew")),
                recovery,
                backlog: BacklogCapacity::new(layout.room),
                dwell: None,
                bindings: BindingCapacity::new(layout.seats)
                    .unwrap_or_else(|_| panic!("a positive ledger")),
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::deliver_to(LOGBOOK),
            },
        )
        .publish_lifecycle(GAZETTE)
        .with_customer::<Courier>()
        .with_replies::<Slips>()
        .build()
        .unwrap_or_else(|_| panic!("every berth has a first crew"))
        .initialize()
        .unwrap_or_else(|error| panic!("the bourse opens: {error}"));
        (begun.behavior, outturn(begun.actions))
    }

    fn signal(pool: &mut Active<Self>, signal: Signal) -> Outturn<Self::Sends> {
        outturn(
            pool.transition(keyed_event(signal))
                .unwrap_or_else(|error| panic!("a bourse turn failed: {error}")),
        )
    }

    fn submit(pool: &mut Active<Self>, ticket: u64, key: u64, at: Instant) -> Outturn<Self::Sends> {
        let command = KeyedCommand::submit(
            SubmissionId::new(ticket),
            key,
            Cargo(ticket),
            Courier(ticket),
            Admission {
                submitted_at: at,
                flow: FlowId::new(ticket),
            },
        );
        outturn(
            pool.receive(Quay(1), command)
                .unwrap_or_else(|error| panic!("a submission failed the bourse: {error}")),
        )
    }

    fn close(pool: &mut Active<Self>) -> Outturn<Self::Sends> {
        outturn(
            pool.receive(Quay(1), KeyedCommand::shutdown())
                .unwrap_or_else(|error| panic!("a bourse shutdown failed: {error}")),
        )
    }

    fn read(settled: Settlements<Self>) -> (Vec<Row>, Vec<Signal>) {
        let mut rows = Vec::new();
        read(&settled.worker_observations, &mut rows);
        read(&settled.worker_initializations, &mut rows);
        read(&settled.customer_outcomes, &mut rows);
        read(&settled.binding_replies, &mut rows);
        let work = settled.worker_assignments.into_inputs();
        read(&work, &mut rows);
        let refits = settled.worker_preparations.into_inputs();
        read(&refits, &mut rows);
        let pauses = settled.restart_schedules.into_inputs();
        read(&pauses, &mut rows);
        read(&settled.worker_shutdowns, &mut rows);
        read(&settled.lifecycle, &mut rows);
        read(&settled.diagnostics, &mut rows);
        (rows, returned(work, refits, pauses))
    }
}

/// What a settled turn returns to its pool, in the order the pool published it.
fn returned(
    work: Vec<ActionItemResult<Work>>,
    refits: Vec<ActionItemResult<Refit>>,
    pauses: Vec<ActionItemResult<ScheduleAfter>>,
) -> Vec<Signal> {
    work.into_iter()
        .map(Signal::Delivered)
        .chain(refits.into_iter().map(Signal::RefitStarted))
        .chain(pauses.into_iter().map(Signal::Scheduled))
        .collect()
}

/// An office whose every crew is ready. One clerk that stops nowhere interprets each whole turn
/// and hands back what returns to the pool.
struct Desk<Pool: Office> {
    pool: Active<Pool>,
    clerk: Clerk,
    origin: Instant,
    crews: Vec<CreationId>,
}

impl<Pool: Office> Desk<Pool> {
    fn open(layout: Floorplan, recovery: PoolRecovery<Shipyard>) -> Self {
        let (pool, Outturn { sends, hirings }) = Pool::launch(layout, recovery);
        let mut desk = Self {
            pool,
            clerk: Clerk::stopping(Stop::Nowhere),
            origin: Instant::now(),
            crews: Vec::new(),
        };
        let watched = desk.run(sends);
        assert_eq!(
            watched,
            vec![Mark::Watch; hirings.len()],
            "each first crew is watched"
        );
        for hiring in hirings {
            desk.crews.push(hiring.id());
            let boarding = desk.hear(Signal::Hired(boarded(hiring)));
            let inducted = desk.run(boarding);
            assert_eq!(
                inducted,
                [Mark::Induction],
                "an established crew is inducted once"
            );
            let induction = only(core::mem::take(&mut desk.clerk.shelf.inductions));
            let ready = desk.hear(Signal::Inducted(
                induction.resolve(WorkerInitializationOutcome::Ready),
            ));
            let quiet = desk.run(ready);
            assert!(
                quiet.is_empty(),
                "a ready crew with no work asks for nothing"
            );
        }
        desk
    }

    /// The whole product of one turn that asks for no crew.
    fn unread(outturn: Outturn<Pool::Sends>) -> Pool::Sends {
        assert!(
            outturn.hirings.is_empty(),
            "no turn walked here hires a crew"
        );
        outturn.sends
    }

    fn hear(&mut self, signal: Signal) -> Pool::Sends {
        Self::unread(Pool::signal(&mut self.pool, signal))
    }

    /// Interpret one whole turn, hand back what returns to the pool, and name every request
    /// taken, in the order the clerk took it.
    fn run(&mut self, sends: Pool::Sends) -> Vec<Mark> {
        let mut progress = Some(InterpretationProgress::Original(sends));
        attend(&mut progress, &mut self.clerk);
        let Some(InterpretationProgress::Completed(Interpretation::Complete(settled))) = progress
        else {
            panic!("a clerk that stops nowhere completes the turn");
        };
        let marks = core::mem::take(&mut self.clerk.taken);
        self.clerk.offered.clear();
        let (rows, returns) = Pool::read(settled);
        assert_eq!(rows, vec![Row::Taken; marks.len()]);
        for receipt in returns {
            let echo = self.hear(receipt);
            let echoed = self.run(echo);
            assert!(echoed.is_empty(), "a receipt of the clerk woke the pool");
        }
        marks
    }

    fn submit(&mut self, ticket: u64, key: u64) -> Pool::Sends {
        Self::unread(Pool::submit(&mut self.pool, ticket, key, self.origin))
    }

    fn close(&mut self) -> Pool::Sends {
        Self::unread(Pool::close(&mut self.pool))
    }

    fn crash(&mut self, berth: usize) -> Pool::Sends {
        self.hear(Signal::Stopped(ChildStopped::new(
            self.crews[berth],
            Err(Crash::Failed),
            self.origin,
        )))
    }

    /// The yard returns the one refit it started as unseaworthy.
    fn scrap(&mut self) -> Pool::Sends {
        let overhaul = only(core::mem::take(&mut self.clerk.shelf.overhauls));
        self.hear(Signal::RefitReturned(overhaul.reject(Unseaworthy::Leaking)))
    }

    /// The crew at `berth` stows the cargo it holds.
    fn finish(&mut self, berth: usize) -> Pool::Sends {
        let crew = self.crews[berth];
        let held = self
            .clerk
            .shelf
            .loads
            .iter()
            .position(|load| load.mark() == Mark::Work(crew_mooring(crew)));
        let Some(held) = held else {
            panic!("berth {berth} holds no cargo");
        };
        let EstablishedDelivery {
            message: assignment,
            ..
        } = self.clerk.shelf.loads.remove(held);
        let stowed = Stowed(assignment.payload().0);
        let report = assignment.complete(stowed).into_inner();
        self.hear(Signal::Finished(ChildReport::new(
            crew,
            report,
            self.origin,
        )))
    }
}

const fn office(berths: u8, room: usize) -> Floorplan {
    Floorplan {
        berths,
        room,
        patience: None,
        seats: 8,
        eviction: Eviction::Refuse,
        rehire: Rehire::Never,
    }
}

const DELIVERED: Manner = Manner::Delivered;

/// A depot whose only berth retires while two jobs wait: two returns, one notice, one complaint.
fn retiring_depot() -> <Depot as Behavior>::Sends {
    let mut desk = Desk::<Depot>::open(office(1, 2), PoolRecovery::permanent(Shipyard, generous()));
    let crew = crew_mooring(desk.crews[0]);
    let first = desk.submit(1, 0);
    let served = desk.run(first);
    assert_eq!(
        served,
        [parcel(1, Tale::Admitted, DELIVERED), Mark::Work(crew)]
    );
    for ticket in [2, 3] {
        let next = desk.submit(ticket, 0);
        let queued = desk.run(next);
        assert_eq!(queued, [parcel(ticket, Tale::Admitted, DELIVERED)]);
    }
    let surplus = desk.submit(4, 0);
    let refused = desk.run(surplus);
    assert_eq!(refused, [parcel(4, Tale::TurnedAway, Manner::Refused)]);
    let crashed = desk.crash(0);
    let lost = desk.run(crashed);
    assert_eq!(lost, [parcel(1, Tale::Abandoned, DELIVERED), Mark::Refit]);
    desk.scrap()
}

#[test]
fn a_retiring_depot_turn_is_kept_whole_wherever_its_clerk_stops() {
    halted_everywhere(
        retiring_depot,
        Depot::rows,
        &[
            parcel(2, Tale::Unserved, DELIVERED),
            parcel(3, Tale::Unserved, DELIVERED),
            Mark::Notice(Herald::Retired { berth: 0 }),
            Mark::Complaint,
        ],
    );
}

/// A depot that closes with two jobs waiting and two held: the line first, then the crews.
fn closing_depot() -> <Depot as Behavior>::Sends {
    let mut desk = Desk::<Depot>::open(office(2, 2), PoolRecovery::permanent(Shipyard, generous()));
    for (ticket, berth) in [(1, 0), (2, 1)] {
        let next = desk.submit(ticket, 0);
        let served = desk.run(next);
        let crew = crew_mooring(desk.crews[berth]);
        assert_eq!(
            served,
            [parcel(ticket, Tale::Admitted, DELIVERED), Mark::Work(crew)]
        );
    }
    for ticket in [3, 4] {
        let next = desk.submit(ticket, 0);
        let queued = desk.run(next);
        assert_eq!(queued, [parcel(ticket, Tale::Admitted, DELIVERED)]);
    }
    desk.close()
}

#[test]
fn a_closing_depot_turn_is_kept_whole_wherever_its_clerk_stops() {
    halted_everywhere(
        closing_depot,
        Depot::rows,
        &[
            parcel(3, Tale::Unserved, DELIVERED),
            parcel(4, Tale::Unserved, DELIVERED),
            parcel(1, Tale::Abandoned, DELIVERED),
            parcel(2, Tale::Abandoned, DELIVERED),
            Mark::Dismissal,
            Mark::Dismissal,
        ],
    );
}

/// A depot whose one crew stows its cargo while another waits: a completion, then the next
/// assignment, which returns to the pool.
fn serving_depot() -> <Depot as Behavior>::Sends {
    let mut desk = Desk::<Depot>::open(office(1, 2), PoolRecovery::permanent(Shipyard, generous()));
    let crew = crew_mooring(desk.crews[0]);
    let first = desk.submit(1, 0);
    let served = desk.run(first);
    assert_eq!(
        served,
        [parcel(1, Tale::Admitted, DELIVERED), Mark::Work(crew)]
    );
    let second = desk.submit(2, 0);
    let queued = desk.run(second);
    assert_eq!(queued, [parcel(2, Tale::Admitted, DELIVERED)]);
    desk.finish(0)
}

#[test]
fn a_serving_depot_turn_is_kept_whole_wherever_its_clerk_stops() {
    let desk = Desk::<Depot>::open(office(1, 2), PoolRecovery::permanent(Shipyard, generous()));
    let crew = crew_mooring(desk.crews[0]);
    halted_everywhere(
        serving_depot,
        Depot::rows,
        &[parcel(1, Tale::Stowed, DELIVERED), Mark::Work(crew)],
    );
}

/// A bourse of two berths. Keys 0 and 3 are pledged to berth 0, key 1 to berth 1, and key 2
/// names no berth.
fn busy_bourse() -> Desk<Bourse> {
    let mut desk = Desk::<Bourse>::open(
        office(2, 2),
        PoolRecovery::temporary(PoolFailureReaction::RetireRole),
    );
    for (ticket, key, berth) in [(1, 0, Some(0)), (2, 0, None), (3, 3, None), (4, 1, Some(1))] {
        let next = desk.submit(ticket, key);
        let admitted = desk.run(next);
        let mut expected = vec![parcel(ticket, Tale::Admitted, DELIVERED)];
        expected.extend(berth.map(|berth: usize| Mark::Work(crew_mooring(desk.crews[berth]))));
        assert_eq!(admitted, expected);
    }
    let stray = desk.submit(5, 2);
    let refused = desk.run(stray);
    assert_eq!(refused, [parcel(5, Tale::TurnedAway, Manner::Refused)]);
    desk
}

fn retiring_bourse() -> <Bourse as Behavior>::Sends {
    busy_bourse().crash(0)
}

#[test]
fn a_retiring_bourse_turn_is_kept_whole_wherever_its_clerk_stops() {
    halted_everywhere(
        retiring_bourse,
        Bourse::rows,
        &[
            parcel(1, Tale::Abandoned, DELIVERED),
            parcel(2, Tale::Unserved, DELIVERED),
            parcel(3, Tale::Unserved, DELIVERED),
            Mark::Notice(Herald::Retired { berth: 0 }),
            Mark::Complaint,
            Mark::Complaint,
        ],
    );
}

fn closing_bourse() -> <Bourse as Behavior>::Sends {
    busy_bourse().close()
}

#[test]
fn a_closing_bourse_turn_is_kept_whole_wherever_its_clerk_stops() {
    halted_everywhere(
        closing_bourse,
        Bourse::rows,
        &[
            parcel(2, Tale::Unserved, DELIVERED),
            parcel(3, Tale::Unserved, DELIVERED),
            parcel(1, Tale::Abandoned, DELIVERED),
            parcel(4, Tale::Abandoned, DELIVERED),
            Mark::Dismissal,
            Mark::Dismissal,
            Mark::Complaint,
            Mark::Complaint,
            Mark::Complaint,
        ],
    );
}

/// A binding command answered through an affine slip: the one reply is the turn.
fn answering_bourse() -> <Bourse as Behavior>::Sends {
    let mut desk = busy_bourse();
    let command = KeyedCommand::unbind(
        BindingRequestId::new(1),
        9,
        BindingExpectation::Absent,
        Slip::issue(9_001),
    );
    let acted = desk
        .pool
        .receive(Quay(1), command)
        .unwrap_or_else(|error| panic!("a binding command failed the bourse: {error}"));
    Desk::<Bourse>::unread(outturn(acted))
}

#[test]
fn an_answering_bourse_turn_is_kept_whole_wherever_its_clerk_stops() {
    halted_everywhere(answering_bourse, Bourse::rows, &[Mark::Slip(9_001)]);
}

/// A sink that does not say how a refusal travels delivers it as it delivers any outcome.
/// A pool whose last berth is gone turns a newcomer away through its customer's refusal path.
fn a_pool_without_a_berth_refuses_through_the_refusal_path<Pool: Office>() {
    let mut desk = Desk::<Pool>::open(
        office(1, 2),
        PoolRecovery::temporary(PoolFailureReaction::RetireRole),
    );
    let crashed = desk.crash(0);
    let retired = desk.run(crashed);
    assert_eq!(retired, [Mark::Notice(Herald::Retired { berth: 0 })]);
    let late = desk.submit(7, 0);
    let refused = desk.run(late);
    assert_eq!(refused, [parcel(7, Tale::TurnedAway, Manner::Refused)]);
}

#[test]
fn a_depot_without_a_berth_refuses_through_the_refusal_path() {
    a_pool_without_a_berth_refuses_through_the_refusal_path::<Depot>();
}

#[test]
fn a_bourse_without_a_berth_refuses_through_the_refusal_path() {
    a_pool_without_a_berth_refuses_through_the_refusal_path::<Bourse>();
}

#[test]
fn a_customer_sink_without_its_own_refusal_delivers_it() {
    let refused =
        <Porter as CustomerSink<Cargo>>::deliver_rejected(Porter(7), Cargo(70)).into_requests();
    assert_eq!(
        refused,
        [Parcel {
            customer: 7,
            manner: Manner::Delivered,
            outcome: Cargo(70),
        }]
    );
    let delivered = <Porter as CustomerSink<Cargo>>::deliver(Porter(8), Cargo(80)).into_requests();
    assert_eq!(
        delivered,
        [Parcel {
            customer: 8,
            manner: Manner::Delivered,
            outcome: Cargo(80),
        }]
    );
}

// ---------------------------------------------------------------------------------------------
// The sinks the crate supplies
// ---------------------------------------------------------------------------------------------

type Post = MessageProtocol<Quay, u8>;

/// A built-in reply sink answers once at its own recipient and offers a copy for a retry. An
/// affine slip answers once and offers none.
#[test]
fn a_built_in_reply_sink_answers_once_and_alone_offers_a_copy() {
    let exact = EstablishedRecipient::<Post>::issued(Mooring(5));
    let spare = ReplySink::<u8>::retain_for_retry(&exact).map(|spare| spare.address());
    assert_eq!(spare, Some(Quay(5)));
    let answers: Vec<(Quay, u8)> = ReplySink::<u8>::settle(exact, 9)
        .into_iter()
        .map(|EstablishedDelivery { to, message }| (to.address(), message))
        .collect();
    assert_eq!(answers, [(Quay(5), 9)]);

    let named = Recipient::<Post>::global(Quay(6));
    let spare = ReplySink::<u8>::retain_for_retry(&named).map(Recipient::address);
    assert_eq!(spare, Some(Quay(6)));
    let answers: Vec<(Quay, u8)> = ReplySink::<u8>::settle(named, 11)
        .into_iter()
        .map(|Delivery { to, message }| (to.address(), message))
        .collect();
    assert_eq!(answers, [(Quay(6), 11)]);

    let slip = Slip::<u8>::issue(3);
    let spare = slip.retain_for_retry().map(|spare| spare.serial);
    assert_eq!(spare, None);
    let answers: Vec<(u64, u8)> = slip
        .settle(4)
        .into_requests()
        .into_iter()
        .map(|Stamped { serial, outcome }| (serial, outcome))
        .collect();
    assert_eq!(answers, [(3, 4)]);
}

/// A built-in lifecycle route publishes each notice once at its own recipient. An optional
/// route publishes through the route it holds, and nothing when it holds none.
#[test]
fn a_built_in_lifecycle_route_publishes_each_notice_once() {
    let exact = EstablishedRecipient::<Post>::issued(Mooring(5));
    let posted: Vec<(Quay, u8)> =
        <EstablishedRecipient<Post> as LifecycleRoute<u8, Quay>>::publish(exact, 9)
            .into_iter()
            .map(|EstablishedDelivery { to, message }| (to.address(), message))
            .collect();
    assert_eq!(posted, [(Quay(5), 9)]);

    let named = Recipient::<Post>::global(Quay(6));
    let posted: Vec<(Quay, u8)> = <Recipient<Post> as LifecycleRoute<u8, Quay>>::publish(named, 11)
        .into_iter()
        .map(|Delivery { to, message }| (to.address(), message))
        .collect();
    assert_eq!(posted, [(Quay(6), 11)]);

    let chosen =
        <Option<Gazette> as LifecycleRoute<u8, Quay>>::publish(Some(GAZETTE), 13).into_requests();
    assert_eq!(
        chosen,
        [Bulletin {
            channel: GAZETTE.0,
            notice: 13,
        }]
    );
    let unchosen = <Option<Gazette> as LifecycleRoute<u8, Quay>>::publish(None, 13).into_requests();
    assert!(
        unchosen.is_empty(),
        "a route that was never chosen published"
    );
}

/// A delivered diagnostic leaves nothing with its host. A terminal one stays in custody whole.
#[test]
fn only_a_terminal_diagnostic_stays_in_custody() {
    let delivered = <DiagnosticAction<Logbook, Cargo> as OwnedItem>::retain_accepted(
        DiagnosticAccepted::delivered(),
    );
    assert!(delivered.is_none(), "a delivered diagnostic was retained");
    let terminal = <DiagnosticAction<Logbook, Cargo> as OwnedItem>::retain_accepted(
        DiagnosticAccepted::terminal(Cargo(17)),
    );
    let Some(DiagnosticAccepted::Terminal(kept)) = terminal else {
        panic!("a terminal diagnostic left custody");
    };
    assert_eq!(kept, Cargo(17));
}

/// Where a customer delivery is bound.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Lodging {
    Exact(u64),
    Named(u64),
}

/// One delivery through the built-in customer route, and the route a refusal keeps beside it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Carried {
    to: Lodging,
    tale: Tale,
    kept: Option<Lodging>,
}

fn lodging(route: &ReplyRoute<ExchangeCustomer>) -> Lodging {
    match route {
        ReplyRoute::Logical(to) => Lodging::Named(to.address().0),
        ReplyRoute::Established(to) => Lodging::Exact(to.address().0),
    }
}

fn carried(delivery: CustomerDelivery<ExchangeCustomer>) -> Carried {
    match delivery {
        CustomerDelivery::Logical { delivery } => Carried {
            to: Lodging::Named(delivery.to.address().0),
            tale: delivery.message.tale(),
            kept: None,
        },
        CustomerDelivery::Established { delivery } => Carried {
            to: Lodging::Exact(delivery.to.address().0),
            tale: delivery.message.tale(),
            kept: None,
        },
        CustomerDelivery::RejectedLogical { delivery, customer } => Carried {
            to: Lodging::Named(delivery.to.address().0),
            tale: delivery.message.tale(),
            kept: Some(lodging(&customer)),
        },
        CustomerDelivery::RejectedEstablished { delivery, customer } => Carried {
            to: Lodging::Exact(delivery.to.address().0),
            tale: delivery.message.tale(),
            kept: Some(lodging(&customer)),
        },
    }
}

/// Through the built-in customer route an admission spends the route as its target. A refusal
/// is delivered to a copy and keeps the customer's own route beside it, so a host that rejects
/// the delivery returns both. An exact and a named customer are each answered in kind.
#[test]
fn a_refusal_through_the_built_in_route_keeps_the_customers_route() {
    let (mut pool, hirings) = exchange(
        floorplan(2, 8, Eviction::Refuse, Rehire::Never),
        2,
        PoolRecovery::temporary(PoolFailureReaction::RetireRole),
        ActorDrainPolicy::WaitForActorGraph,
    );
    assert_eq!(hirings.len(), 2);
    let origin = Instant::now();
    let exact = |ticket: u64| {
        ReplyRoute::Established(EstablishedRecipient::<ExchangeCustomer>::issued(Mooring(
            ticket,
        )))
    };
    let named =
        |ticket: u64| ReplyRoute::Logical(Recipient::<ExchangeCustomer>::global(Quay(ticket)));
    let walks = [
        (1, 0, exact(1), Lodging::Exact(1), Tale::Admitted, None),
        (
            2,
            2,
            exact(2),
            Lodging::Exact(2),
            Tale::TurnedAway,
            Some(Lodging::Exact(2)),
        ),
        (3, 0, named(3), Lodging::Named(3), Tale::Admitted, None),
        (
            4,
            2,
            named(4),
            Lodging::Named(4),
            Tale::TurnedAway,
            Some(Lodging::Named(4)),
        ),
    ];
    for (ticket, key, route, to, tale, kept) in walks {
        let command = KeyedCommand::submit(
            SubmissionId::new(ticket),
            key,
            Cargo(ticket),
            route,
            Admission {
                submitted_at: origin,
                flow: FlowId::new(ticket),
            },
        );
        let acted = pool
            .receive(Quay(1), command)
            .unwrap_or_else(|error| panic!("a submission failed the exchange: {error}"));
        let told: Vec<Carried> = acted
            .sends
            .customer_outcomes
            .into_requests()
            .into_iter()
            .map(carried)
            .collect();
        assert_eq!(told, [Carried { to, tale, kept }], "ticket {ticket}");
    }
}

type Ferry =
    FifoPool<Berth, Stevedore, Shipyard, Logbook, Cargo, Stowed, Gazette, Recipient<WharfCustomer>>;

/// A wharf whose customers are named, not exact, answers each at its name.
#[test]
fn a_wharf_with_named_customers_answers_each_at_its_name() {
    let begun = queue::new(
        |_: &Berth| WorkerSubmission::new(Stevedore),
        berths(1),
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("a roster has a crew")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(2),
            dwell: None,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(LOGBOOK),
        },
    )
    .publish_lifecycle(GAZETTE)
    .with_customer::<Recipient<WharfCustomer>>()
    .build()
    .unwrap_or_else(|_| panic!("every berth has a first crew"))
    .initialize()
    .unwrap_or_else(|error| panic!("the ferry opens: {error}"));
    let mut pool: Active<Ferry> = begun.behavior;
    let admitted = pool
        .receive(
            Quay(1),
            FifoCommand::submit(
                SubmissionId::new(1),
                Cargo(1),
                Recipient::<WharfCustomer>::global(Quay(31)),
                Admission {
                    submitted_at: Instant::now(),
                    flow: FlowId::new(1),
                },
            ),
        )
        .unwrap_or_else(|error| panic!("a submission failed the ferry: {error}"));
    let told: Vec<(Quay, Tale)> = admitted
        .sends
        .customer_outcomes
        .into_iter()
        .map(|Delivery { to, message }| (to.address(), message.tale()))
        .collect();
    assert_eq!(told, [(Quay(31), Tale::Admitted)]);
    let closed = pool
        .receive(Quay(1), FifoCommand::shutdown())
        .unwrap_or_else(|error| panic!("a ferry shutdown failed: {error}"));
    let told: Vec<(Quay, Tale)> = closed
        .sends
        .customer_outcomes
        .into_iter()
        .map(|Delivery { to, message }| (to.address(), message.tale()))
        .collect();
    assert_eq!(told, [(Quay(31), Tale::Unserved)]);
}

type Counting =
    KeyedPool<Berth, Stevedore, Shipyard, fn(&u64) -> Berth, Logbook, u64, Cargo, Stowed, Gazette>;
type CountingReply = BindingReply<Quay, u64, Berth>;

/// A command returned through a reply that can be copied still holds that reply: sent again
/// as it is, it is judged again and answered at the same recipient. (An affine slip is spent:
/// `a_returned_command_is_judged_again_only_with_a_new_slip`.)
#[test]
fn a_command_returned_through_a_copyable_reply_is_answered_again_as_it_is() {
    let selector: fn(&u64) -> Berth = berth_for_two;
    let begun = router::builder(
        |_: &Berth| WorkerSubmission::new(Stevedore),
        berths(2),
        selector,
        router::Config {
            startup: StartupLimit::new(2).unwrap_or_else(|_| panic!("a roster has a crew")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(2),
            dwell: None,
            bindings: BindingCapacity::new(4).unwrap_or_else(|_| panic!("a positive ledger")),
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(LOGBOOK),
        },
    )
    .publish_lifecycle(GAZETTE)
    .build()
    .unwrap_or_else(|_| panic!("every berth has a first crew"))
    .initialize()
    .unwrap_or_else(|error| panic!("the pool opens: {error}"));
    let mut pool: Active<Counting> = begun.behavior;
    let caller = EstablishedRecipient::<MessageProtocol<Quay, CountingReply>>::issued(Mooring(70));
    let mut command = KeyedCommand::unbind(
        BindingRequestId::new(1),
        9,
        BindingExpectation::Absent,
        caller,
    );
    for round in 1..=3 {
        let acted = pool
            .receive(Quay(1), command)
            .unwrap_or_else(|error| panic!("a binding command failed the pool: {error}"));
        let complaints = logged(acted.sends.diagnostics.into_requests());
        assert_eq!(
            complaints, 0,
            "round {round}: the command had no reply to spend"
        );
        let EstablishedDelivery { to, message } = only(acted.sends.binding_replies);
        assert_eq!(to.address(), Quay(70), "round {round}");
        let BindingReply::AlreadyUnbound { command: returned } = message else {
            panic!("round {round}: an absent key is already unbound");
        };
        assert_eq!(*returned.key(), 9);
        command = KeyedCommand::binding(returned);
    }
}

// ---------------------------------------------------------------------------------------------
// The supervisors and the hub, answering through slips and publishing through the gazette
// ---------------------------------------------------------------------------------------------

type Agency = DynamicSupervisor<u64, Stevedore, Gazette, Logbook, Slips>;
type Feed = MessageProtocol<Quay, Publication<u8, u8>>;

fn agency() -> Active<Agency> {
    directory::new::<u64, Stevedore, _, _>(directory::Config {
        entries: EntryCapacity::new(4).unwrap_or_else(|_| panic!("a positive directory")),
        startup: StartupLimit::new(2).unwrap_or_else(|_| panic!("a positive startup")),
        exit: UnexpectedExit::Retire,
        shutdown: ActorDrainPolicy::WaitForActorGraph,
        lifecycle: GAZETTE,
        diagnostics: DiagnosticDisposition::deliver_to(LOGBOOK),
    })
    .with_replies::<Slips>()
    .initialize()
    .unwrap_or_else(|_| panic!("the agency opens"))
    .behavior
}

/// An agency that accepted one start, with the reply to it and the proxy it asked for.
fn engaged_agency() -> (
    Active<Agency>,
    <Agency as Behavior>::Sends,
    CreateChild<Quay, StableProxy<Stevedore>>,
) {
    let mut agency = agency();
    let acted = agency
        .receive(
            Quay(1),
            DynamicCommand::Start {
                key: 7,
                submission: WorkerSubmission::new(Stevedore),
                reply_to: Slip::issue(802),
            },
        )
        .unwrap_or_else(|_| panic!("a start is answered"));
    let proxy = only(acted.creates);
    (agency, acted.sends, proxy)
}

/// An agency whose one start was cancelled before its proxy existed, with the reply to the
/// cancellation.
fn cancelled_agency() -> (
    Active<Agency>,
    <Agency as Behavior>::Sends,
    CreateChild<Quay, StableProxy<Stevedore>>,
) {
    let (mut agency, started, proxy) = engaged_agency();
    let Stamped { serial, outcome } = only(started.start_replies.into_requests());
    assert_eq!(serial, 802);
    let Ok(receipt) = outcome else {
        panic!("the first start is accepted");
    };
    assert_eq!(receipt.key, 7);
    let acted = agency
        .receive(
            Quay(1),
            DynamicCommand::Cancel {
                authority: receipt.cancel,
                reply_to: Slip::issue(804),
            },
        )
        .unwrap_or_else(|_| panic!("a cancellation is answered"));
    (agency, acted.sends, proxy)
}

/// Every reply lane of the dynamic supervisor, and its lifecycle lane, under a clerk that stops.
#[test]
fn a_directory_reply_or_notice_is_kept_whole_wherever_its_clerk_stops() {
    halted_everywhere(
        || {
            let acted = agency()
                .receive(
                    Quay(1),
                    DynamicCommand::Query {
                        key: 99,
                        reply_to: Slip::issue(801),
                    },
                )
                .unwrap_or_else(|_| panic!("a query is answered"));
            acted.sends.query_replies
        },
        read_lane,
        &[Mark::Slip(801)],
    );
    halted_everywhere(
        || engaged_agency().1.start_replies,
        read_lane,
        &[Mark::Slip(802)],
    );
    halted_everywhere(
        || cancelled_agency().1.cancel_replies,
        read_lane,
        &[Mark::Slip(804)],
    );
    halted_everywhere(
        || {
            let (mut agency, cancelled, proxy) = cancelled_agency();
            let Stamped { outcome, .. } = only(cancelled.cancel_replies.into_requests());
            assert!(
                matches!(outcome, CancellationReceipt::Returned { .. }),
                "a start cancelled before its proxy exists returns its submission"
            );
            let (id, _, kind) = proxy.into_parts();
            let settled = CreationsSettled::new(CreationSettlement::Settled(
                [SettledItem::Attempted(ItemSettlement::Accepted(
                    ChildCreationOutcome::<StableProxy<Stevedore>, ChildHead>::Unavailable {
                        id,
                        kind,
                    },
                ))]
                .into_iter()
                .collect(),
            ));
            let acted = agency
                .on(settled)
                .unwrap_or_else(|_| panic!("a cancelled creation settles"));
            acted.sends.lifecycle
        },
        read_lane,
        &[
            Mark::Chronicle(Saga::Cancelled),
            Mark::Chronicle(Saga::Retired),
        ],
    );
}

type Crewlist = FixedSupervisor<Berth, Stevedore, Never, Logbook, Gazette, Slips>;

fn crewlist() -> (Active<Crewlist>, CreateChild<Quay, StableProxy<Stevedore>>) {
    let begun = roster::new(
        |_: &Berth| WorkerSubmission::new(Stevedore),
        OrderedRoles::single(Berth(0)),
        roster::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("a positive startup")),
            recovery: Recovery::<Never>::temporary(),
            failure: FailureReaction::RetireMember,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(LOGBOOK),
        },
    )
    .publish_lifecycle(GAZETTE)
    .with_replies::<Slips>()
    .build()
    .unwrap_or_else(|_| panic!("the crew list is lawful"))
    .initialize()
    .unwrap_or_else(|_| panic!("the crew list opens"));
    (begun.behavior, only(begun.actions.creates))
}

/// A crew list whose one proxy was established and then stopped: its member retires.
fn retired_crewlist() -> <Crewlist as Behavior>::Sends {
    let (mut crewlist, proxy) = crewlist();
    let (id, _, kind) = proxy.into_parts();
    let settled = CreationsSettled::new(CreationSettlement::Settled(
        [SettledItem::Attempted(ItemSettlement::Accepted(
            ChildCreationOutcome::<StableProxy<Stevedore>, ChildHead>::Established(
                CommittedChild::new(
                    id,
                    kind,
                    EstablishedActor::issued(InstalledControl::new(Mooring(600))),
                ),
            ),
        ))]
        .into_iter()
        .collect(),
    ));
    let established = crewlist
        .on(settled)
        .unwrap_or_else(|_| panic!("an established proxy settles"));
    assert!(
        established.sends.lifecycle.is_empty(),
        "a proxy without a ready worker started nothing"
    );
    let acted = crewlist
        .on(ChildStopped::new(id, Err(Crash::Failed), Instant::now()))
        .unwrap_or_else(|_| panic!("a stopped proxy retires its member"));
    acted.sends
}

/// Every reply lane of the fixed supervisor, its lifecycle lane and its diagnostic lane, under
/// a clerk that stops.
#[test]
fn a_roster_reply_notice_or_diagnostic_is_kept_whole_wherever_its_clerk_stops() {
    halted_everywhere(
        || retired_crewlist().lifecycle,
        read_lane,
        &[Mark::Chronicle(Saga::Retired)],
    );
    halted_everywhere(
        || retired_crewlist().diagnostics,
        read_lane,
        &[Mark::Complaint],
    );
    halted_everywhere(
        || {
            let (mut crewlist, _) = crewlist();
            let acted = crewlist
                .receive(Quay(1), FixedCommand::status(Slip::issue(901)))
                .unwrap_or_else(|_| panic!("a status is answered"));
            acted.sends.status_replies
        },
        read_lane,
        &[Mark::Slip(901)],
    );
    halted_everywhere(
        || {
            let (mut crewlist, _) = crewlist();
            let acted = crewlist
                .receive(
                    Quay(1),
                    FixedCommand::capability(Berth(0), Slip::issue(902)),
                )
                .unwrap_or_else(|_| panic!("a capability is answered"));
            let mut replies = acted.sends.capability_replies.into_requests();
            assert!(
                matches!(
                    replies.first().map(|reply| &reply.outcome),
                    Some(CapabilityResult::Unavailable { role: Berth(0), .. })
                ),
                "a member without a proxy is unavailable"
            );
            InterpreterRequests::new(core::mem::take(&mut replies))
        },
        read_lane,
        &[Mark::Slip(902)],
    );
    halted_everywhere(
        || {
            let (mut crewlist, _) = crewlist();
            let mut strangers = CreationSequence::new();
            let stranger = [strangers.issue(), strangers.issue()]
                .into_iter()
                .flatten()
                .last()
                .unwrap_or_else(|| panic!("a sequence issues two ids"));
            let acted = crewlist
                .on(ChildStopped::new(
                    stranger,
                    Ok(Exit::Normal),
                    Instant::now(),
                ))
                .unwrap_or_else(|_| panic!("a foreign stop is diagnosed"));
            acted.sends.diagnostics
        },
        read_lane,
        &[Mark::Complaint],
    );
}

/// The hub answers a command through the one slip that came with it.
#[test]
fn a_hub_outcome_is_kept_whole_wherever_its_clerk_stops() {
    halted_everywhere(
        || {
            let mut hub =
                PubSub::<u8, Feed, Slip<PubSubOutcome<u8, u8>>>::new(PubSubLimits::standard())
                    .publish_lifecycle(GAZETTE)
                    .initialize()
                    .unwrap_or_else(|_| panic!("the hub opens"))
                    .behavior;
            let acted = hub
                .receive(
                    Quay(1),
                    PubSubMessage::Unsubscribe {
                        topic: 4,
                        subscriber: Quay(9),
                        reply_to: Slip::issue(601),
                    },
                )
                .unwrap_or_else(|_| panic!("the hub answers"));
            let mut outcomes = acted.sends.outcomes.into_requests();
            assert!(
                matches!(
                    outcomes.first().map(|reply| &reply.outcome),
                    Some(PubSubOutcome::NotSubscribed { topic: 4 })
                ),
                "an address that never subscribed is not subscribed"
            );
            InterpreterRequests::new(core::mem::take(&mut outcomes))
        },
        read_lane,
        &[Mark::Slip(601)],
    );
}

// ---------------------------------------------------------------------------------------------
// The documents that state the contract of both pools
// ---------------------------------------------------------------------------------------------

/// The pool documents shipped beside the crates, by their path in the repository.
const POOL_DOCUMENTS: [(&str, &str); 4] = [
    (
        "docs/actor-laws/fifo-pool.md",
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../docs/actor-laws/fifo-pool.md"
        )),
    ),
    (
        "docs/actor-laws/keyed-pool.md",
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../docs/actor-laws/keyed-pool.md"
        )),
    ),
    (
        "docs/fifo-pool.md",
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../docs/fifo-pool.md"
        )),
    ),
    (
        "docs/keyed-pool.md",
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../docs/keyed-pool.md"
        )),
    ),
];

/// The names of two contracts that neither pool has. A crew that stops fails the job it held:
/// no policy retains a copy to run again. No command removes a waiting job, so no lane answers
/// one.
const RETIRED_NAMES: [&str; 9] = [
    "RetryOnInterruption",
    "FailOnInterruption",
    "InterruptionPolicy",
    "interruption polic",
    "RetryPreparationRejected",
    "Cancel { job",
    "DeliverCancelReply",
    "CancelReplyDelivered",
    "cancel_replies",
];

/// A pool document states the contract the pools have. Every line that still names the
/// retry-on-interruption policy or FIFO cancellation is reported by document, line and name.
#[test]
fn the_pool_documents_name_no_retired_contract() {
    let stale: Vec<(&str, usize, &str)> = POOL_DOCUMENTS
        .iter()
        .flat_map(|(document, text)| {
            text.lines().enumerate().flat_map(move |(index, line)| {
                RETIRED_NAMES
                    .iter()
                    .filter(move |name| line.contains(**name))
                    .map(move |name| (*document, index + 1, *name))
            })
        })
        .collect();
    assert_eq!(
        stale,
        Vec::new(),
        "a pool document still states a contract that no pool has"
    );
}
