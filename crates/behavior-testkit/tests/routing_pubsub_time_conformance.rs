//! Independent conformance suite for admission, publication, batching, timers, termination
//! observation, stashing and restart budgets under hostile schedules.
//!
//! Expected results come from the published contracts, never from the transition code. Each
//! reference model uses a representation that production does not have:
//!
//! - [`DebtLedger`] keeps what each partition still owes and drains it as time passes. It has no
//!   arrival times, no sweep and no notion of a tracked partition.
//! - [`HubLedger`] is a flat register of readers. Whether a recipient must be watched is derived
//!   from the readers left at it, so no list of joined topics can go stale.
//! - [`BatchLedger`] keeps one flat item queue per partition and cuts batches from its front.
//! - [`ReplacementClock`] replaces an alarm by name and separates an alarm that rang from its
//!   delivery, so an alarm can ring before its name is claimed again and arrive afterwards.
//! - [`ShelfLedger`] replays a shelf one parcel at a time.
//! - [`CrashLedger`] keeps every admitted crash forever and recounts the window for each new one.

mod installed_control;

use core::fmt::Debug;
use core::future::{Future, ready};
use core::num::{NonZeroU32, NonZeroUsize};
use core::ops::ControlFlow;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::collections::{BTreeMap, VecDeque};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::{Duration, Instant};

use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::queue::{self, FifoEvent, FifoPool};
use behavior_actors::pool::{
    Assignment, BacklogCapacity, Completion, FailOnInterruption, PoolFailureReaction,
    PoolLifecycle, PoolLifecycleEvent, PoolRecovery, RecoveryPolicy,
};
use behavior_actors::worker::{
    OrderedRoles, RestartLimit, RestartRelease, RestartReleaseError, StartupLimit, StartupPlan,
    WorkerInitializationOutcome, WorkerSource, WorkerSubmission,
};
use behavior_actors::{
    Activate as _, Active, Batch, BatchLimits, BatchToken, Batcher, BatcherEvent, BatcherLifecycle,
    BatcherMessage, BatcherOutcome, BatcherRejection, CancelObservation, ChildStopped, Crash,
    Deadline, EstablishedObservation, EstablishedTerminationMonitor, Exit, FlushCause,
    ObservationAuthority, ObservationId, ObservationOperation, ObservationRejection,
    ObservationRelationship, ObserveEstablished, OfferedPublication, OneShot, OwnedScheduleAfter,
    OwnedTimerElapsed, PeerStopped, Periodic, PruneReason, PubSub, PubSubEvent, PubSubLifecycle,
    PubSubLimit, PubSubLimits, PubSubMessage, PubSubOutcome, Publication, RateLimiter,
    RateLimiterConfigError, RateLimiterMessage, RateLimiterOutcome, RatePolicy, ReceiveTimeout,
    ScheduleAfter, ScheduleAfterRejection, SlowSubscriber, Stash, StashRoute, StopOnShutdown,
    TerminationMonitorError, TerminationObservation, TimerElapsed, TimerGeneration, TimerId,
    TimerScheduled,
};
use behavior_core::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase, ChildCreationOutcome,
    ChildHead, CommittedChild, CreateChild, CreationId, CreationSettlement, CreationsSettled,
    Delivery, EndpointAddress, EstablishedActor, EstablishedRecipient, EventIngress, EventLayer,
    InterpreterFault, InterpreterRequests, ItemSettlement, LogicalDeliveryReason, MessageProtocol,
    Never, NoBirths, OfferOutcome, OfferRejection, Offers, OffersSettled, Protocol, Recipient,
    ReplyRoute, ReportToParent, SendLayer, SettledItem, Step, Stopped, User, UserEvent,
};
use behavior_testkit::offers::{BoundedAddr, BoundedInbox, MailboxSpace};
use installed_control::InstalledControl;
use proptest::collection::vec;
use proptest::prelude::*;

const CLIENT: BoundedAddr = BoundedAddr(900);
const DOWNSTREAM: BoundedAddr = BoundedAddr(901);
const JOURNAL: BoundedAddr = BoundedAddr(902);
const REFUSED: BoundedAddr = BoundedAddr(903);

const NANOSECOND: Duration = Duration::from_nanos(1);

fn count(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("a test count is positive")
}

fn times(value: u32) -> NonZeroU32 {
    NonZeroU32::new(value).expect("a test count is positive")
}

/// Compare a value produced by a transition. The transition runs as an argument, never inside an
/// assertion macro.
#[track_caller]
fn expect_same<Found, Wanted>(found: Found, wanted: Wanted)
where
    Found: Debug + PartialEq<Wanted>,
    Wanted: Debug,
{
    assert_eq!(found, wanted);
}

fn only<T>(mut values: Vec<T>) -> T {
    assert_eq!(values.len(), 1);
    values.remove(0)
}

// ---------------------------------------------------------------------------------------------
// Rate limiter
// ---------------------------------------------------------------------------------------------

/// The published bound on elapsed time and on a full replenishment.
const LONGEST_SPAN: Duration = Duration::from_nanos(u64::MAX / 2);

/// The published number of acquires between two sweeps of a small limiter.
const ACQUIRES_PER_SWEEP: u32 = 1_024;

type Target = MessageProtocol<BoundedAddr, u32>;
type Verdicts = MessageProtocol<BoundedAddr, RateLimiterOutcome<u32>>;
type Limiter<Part> = RateLimiter<BoundedAddr, Part, u32, Recipient<Target>, Recipient<Verdicts>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Verdict {
    Admitted,
    Throttled(Duration),
    Crowded,
}

/// One limiter whose every answer is checked for conservation of the submitted value.
struct Gate<Part: Clone + Eq + core::hash::Hash> {
    limiter: Active<Limiter<Part>>,
    opened: Instant,
    submitted: u32,
}

impl<Part: Clone + Eq + core::hash::Hash> Gate<Part> {
    fn new(burst: u32, every: Duration, partitions: usize) -> Self {
        let policy = RatePolicy::new(times(burst), every)
            .expect("the test policy is valid")
            .with_max_partitions(count(partitions));
        Self {
            limiter: RateLimiter::new(policy)
                .initialize()
                .unwrap_or_else(|never| match never {})
                .behavior,
            opened: Instant::now() + Duration::from_secs(3_600),
            submitted: 0,
        }
    }

    fn ask_at(&mut self, partition: Part, at: Instant) -> Verdict {
        self.submitted += 1;
        let submitted = self.submitted;
        let sends = self
            .limiter
            .receive(
                CLIENT,
                RateLimiterMessage::Acquire {
                    partition,
                    at,
                    value: submitted,
                    to: Recipient::global(DOWNSTREAM),
                    reply_to: Recipient::global(CLIENT),
                },
            )
            .unwrap_or_else(|never| match never {})
            .sends;
        let delivered: Vec<_> = sends
            .deliveries
            .into_iter()
            .map(|delivery| (delivery.to.address(), delivery.message))
            .collect();
        let answer = only(sends.outcomes);
        assert_eq!(answer.to.address(), CLIENT);
        match answer.message {
            RateLimiterOutcome::Admitted => {
                assert_eq!(delivered, [(DOWNSTREAM, submitted)]);
                Verdict::Admitted
            }
            RateLimiterOutcome::Throttled { value, retry_after } => {
                assert_eq!((delivered, value), (Vec::new(), submitted));
                Verdict::Throttled(retry_after)
            }
            RateLimiterOutcome::PartitionsExhausted { value } => {
                assert_eq!((delivered, value), (Vec::new(), submitted));
                Verdict::Crowded
            }
        }
    }

    fn ask(&mut self, partition: Part, after: Duration) -> Verdict {
        let at = self.opened + after;
        self.ask_at(partition, at)
    }

    fn partitions(&self) -> usize {
        self.limiter.definition().partitions()
    }
}

/// What every partition still owes, in nanoseconds.
struct DebtLedger {
    burst: u128,
    every: u128,
    most: usize,
    latest: Option<i128>,
    owed: BTreeMap<u8, u128>,
}

impl DebtLedger {
    fn new(burst: u32, every: u64, most: usize) -> Self {
        Self {
            burst: burst.into(),
            every: every.into(),
            most,
            latest: None,
            owed: BTreeMap::new(),
        }
    }

    fn pass_time(&mut self, at: i128) {
        let latest = self.latest.unwrap_or(at).max(at);
        let passed = u128::try_from(latest - self.latest.unwrap_or(at))
            .expect("the later stamp is not earlier");
        self.latest = Some(latest);
        self.owed.retain(|_, owed| match owed.checked_sub(passed) {
            Some(0) | None => false,
            Some(left) => {
                *owed = left;
                true
            }
        });
    }

    fn ask(&mut self, partition: u8, at: i128) -> Verdict {
        self.pass_time(at);
        let owed = self.owed.get(&partition).copied();
        if owed.is_none() && self.owed.len() >= self.most {
            return Verdict::Crowded;
        }
        let asked = owed.unwrap_or(0) + self.every;
        match asked.checked_sub(self.every * self.burst) {
            Some(0) | None => {
                self.owed.insert(partition, asked);
                Verdict::Admitted
            }
            Some(excess) => Verdict::Throttled(Duration::from_nanos(
                u64::try_from(excess).expect("a test debt fits"),
            )),
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    /// Any order of stamps, including stamps older than the first, gives the answers of the
    /// ledger, and no indebted partition ever leaves the limiter.
    #[test]
    fn limiter_agrees_with_the_debt_ledger(
        burst in 1_u32..4,
        every in prop_oneof![Just(1_u64), Just(2), 3_u64..40],
        most in 1_usize..5,
        asks in vec((0_u8..7, -60_i64..90), 1..200),
    ) {
        let mut gate = Gate::new(burst, Duration::from_nanos(every), most);
        let mut ledger = DebtLedger::new(burst, every, most);
        let mut moment = 0_i64;
        for (partition, moved) in asks {
            moment += moved;
            let distance = Duration::from_nanos(moment.unsigned_abs());
            let at = if moment < 0 { gate.opened - distance } else { gate.opened + distance };
            expect_same(
                gate.ask_at(partition, at),
                ledger.ask(partition, moment.into())
            );
            prop_assert!(ledger.owed.len() <= gate.partitions());
            prop_assert!(gate.partitions() <= most);
        }
    }
}

#[test]
fn a_flood_of_new_partitions_never_releases_an_indebted_one() {
    const MOST: u32 = 256;
    let every = Duration::from_millis(1);
    let mut gate = Gate::new(3, every, 256);
    for partition in 0..MOST {
        expect_same(gate.ask(partition, Duration::ZERO), Verdict::Admitted);
    }
    // One debt of a full interval is the smallest debt, and here it is one nanosecond from paid.
    let almost = every - NANOSECOND;
    for stranger in MOST..MOST * 11 {
        expect_same(gate.ask(stranger, almost), Verdict::Crowded);
        assert_eq!(gate.partitions(), 256);
    }
    for partition in 0..MOST {
        expect_same(gate.ask(partition, almost), Verdict::Admitted);
        expect_same(gate.ask(partition, almost), Verdict::Admitted);
        expect_same(gate.ask(partition, almost), Verdict::Throttled(NANOSECOND));
    }
}

#[test]
fn a_partition_makes_room_at_its_replenishment_and_not_a_nanosecond_earlier() {
    let every = Duration::from_nanos(1_000);
    let mut gate = Gate::new(2, every, 2);
    expect_same(gate.ask('a', Duration::ZERO), Verdict::Admitted);
    expect_same(gate.ask('a', Duration::ZERO), Verdict::Admitted);
    expect_same(gate.ask('b', every), Verdict::Admitted);
    let paid = every * 2;
    expect_same(gate.ask('c', paid - NANOSECOND), Verdict::Crowded);
    assert_eq!(gate.partitions(), 2);
    // Both debts end at the same nanosecond, so both partitions leave together.
    expect_same(gate.ask('c', paid), Verdict::Admitted);
    assert_eq!(gate.partitions(), 1);
    expect_same(gate.ask('a', paid), Verdict::Admitted);
    expect_same(gate.ask('a', paid), Verdict::Admitted);
    expect_same(gate.ask('a', paid), Verdict::Throttled(every));
}

#[test]
fn a_throttled_partition_admits_exactly_after_its_stated_delay() {
    let every = Duration::from_nanos(7);
    let mut gate = Gate::new(1, every, 1);
    expect_same(gate.ask('a', Duration::ZERO), Verdict::Admitted);
    for spent in 0..7 {
        let now = Duration::from_nanos(spent);
        expect_same(gate.ask('a', now), Verdict::Throttled(every - now));
    }
    expect_same(gate.ask('a', every), Verdict::Admitted);
}

#[test]
fn stamps_older_than_the_latest_pass_no_time_and_forgive_no_debt() {
    let every = Duration::from_nanos(100);
    let mut gate = Gate::new(1, every, 1);
    let first = gate.opened;
    expect_same(gate.ask_at('a', first), Verdict::Admitted);
    // Older than the first stamp of all.
    expect_same(
        gate.ask_at('a', first - Duration::from_secs(1)),
        Verdict::Throttled(every),
    );
    expect_same(
        gate.ask_at('a', first + Duration::from_nanos(40)),
        Verdict::Throttled(Duration::from_nanos(60)),
    );
    // Older than the latest stamp only, for the indebted partition and for a new one.
    expect_same(
        gate.ask_at('a', first + Duration::from_nanos(10)),
        Verdict::Throttled(Duration::from_nanos(60)),
    );
    expect_same(gate.ask_at('b', first), Verdict::Crowded);
    expect_same(gate.ask_at('a', first + every), Verdict::Admitted);
    // An old stamp after a replenishment is charged at the latest stamp, not at its own.
    expect_same(gate.ask_at('a', first), Verdict::Throttled(every));
}

#[test]
fn the_longest_representable_policy_is_accepted_and_one_nanosecond_more_is_refused() {
    let refused = |burst, every| RatePolicy::new(times(burst), every).err();
    assert_eq!(refused(1, LONGEST_SPAN), None);
    assert_eq!(
        refused(1, LONGEST_SPAN + NANOSECOND),
        Some(RateLimiterConfigError::BurstPeriodOverflow { burst: times(1) })
    );
    let seventh = Duration::from_nanos(u64::MAX / 2 / 7);
    assert_eq!(seventh * 7, LONGEST_SPAN);
    assert_eq!(refused(7, seventh), None);
    assert_eq!(
        refused(7, seventh + NANOSECOND),
        Some(RateLimiterConfigError::BurstPeriodOverflow { burst: times(7) })
    );
    assert_eq!(
        refused(u32::MAX, Duration::MAX),
        Some(RateLimiterConfigError::BurstPeriodOverflow {
            burst: times(u32::MAX)
        })
    );
    assert_eq!(
        refused(1, Duration::ZERO),
        Some(RateLimiterConfigError::ZeroReplenishInterval)
    );
}

#[test]
fn time_ends_at_the_longest_span_without_overflow_or_forgiveness() {
    let mut gate = Gate::new(1, LONGEST_SPAN, 2);
    expect_same(gate.ask('a', Duration::ZERO), Verdict::Admitted);
    expect_same(gate.ask('b', NANOSECOND), Verdict::Admitted);
    expect_same(gate.ask('c', LONGEST_SPAN - NANOSECOND), Verdict::Crowded);
    // `a` is replenished at the last representable instant, `b` one nanosecond after it.
    expect_same(gate.ask('c', LONGEST_SPAN), Verdict::Admitted);
    assert_eq!(gate.partitions(), 2);
    expect_same(gate.ask('b', LONGEST_SPAN), Verdict::Throttled(NANOSECOND));
    // Later stamps read as the last instant, so nothing is ever replenished again.
    for beyond in [LONGEST_SPAN + NANOSECOND, LONGEST_SPAN + LONGEST_SPAN] {
        expect_same(gate.ask('b', beyond), Verdict::Throttled(NANOSECOND));
        expect_same(gate.ask('c', beyond), Verdict::Throttled(LONGEST_SPAN));
        expect_same(gate.ask('a', beyond), Verdict::Crowded);
    }
}

/// The limiter's own copies of a key, read from the key's reference count.
fn retained(partition: &Arc<u32>) -> usize {
    Arc::strong_count(partition) - 1
}

#[test]
fn a_sweep_forgets_replenished_partitions_everywhere_and_keeps_every_debt() {
    const IDLE: u32 = 500;
    let every = Duration::from_micros(1);
    let mut gate = Gate::new(2, every, 4_096);
    let idle: Vec<_> = (0..IDLE).map(Arc::new).collect();
    let busy = Arc::new(IDLE);
    for partition in &idle {
        expect_same(
            gate.ask(Arc::clone(partition), Duration::ZERO),
            Verdict::Admitted,
        );
    }
    let copies = retained(&idle[0]);
    assert!(copies > 0);
    // One nanosecond before the idle partitions are paid, `busy` spends its burst.
    let almost = every - NANOSECOND;
    for _ in 0..2 {
        expect_same(gate.ask(Arc::clone(&busy), almost), Verdict::Admitted);
    }
    for _ in IDLE + 2..ACQUIRES_PER_SWEEP - 1 {
        expect_same(
            gate.ask(Arc::clone(&busy), every),
            Verdict::Throttled(every - NANOSECOND),
        );
    }
    assert_eq!(gate.partitions(), idle.len() + 1);
    // This acquire is the first sweep. The refused answer shows that the debt survived it.
    expect_same(
        gate.ask(Arc::clone(&busy), every),
        Verdict::Throttled(every - NANOSECOND),
    );
    assert_eq!(gate.partitions(), 1);
    assert_eq!(retained(&busy), copies);
    for partition in &idle {
        assert_eq!(retained(partition), 0, "a swept partition is still held");
    }
    // A swept partition comes back with its whole burst and no more.
    expect_same(gate.ask(Arc::clone(&idle[0]), every), Verdict::Admitted);
    expect_same(gate.ask(Arc::clone(&idle[0]), every), Verdict::Admitted);
    expect_same(
        gate.ask(Arc::clone(&idle[0]), every),
        Verdict::Throttled(every),
    );
}

#[test]
fn a_sweep_one_nanosecond_early_keeps_every_partition() {
    let every = Duration::from_micros(1);
    let mut gate = Gate::new(1, every, 4_096);
    let partitions: Vec<_> = (0..ACQUIRES_PER_SWEEP - 1).map(Arc::new).collect();
    for partition in &partitions {
        expect_same(
            gate.ask(Arc::clone(partition), Duration::ZERO),
            Verdict::Admitted,
        );
    }
    let copies = retained(&partitions[0]);
    for partition in &partitions {
        expect_same(
            gate.ask(Arc::clone(partition), every - NANOSECOND),
            Verdict::Throttled(NANOSECOND),
        );
        assert_eq!(retained(partition), copies);
    }
    assert_eq!(gate.partitions(), partitions.len());
}

// ---------------------------------------------------------------------------------------------
// Publish/subscribe hub
// ---------------------------------------------------------------------------------------------

type Feed = MessageProtocol<BoundedAddr, Publication<u8, u32>>;
type Answers = MessageProtocol<BoundedAddr, PubSubOutcome<u8, u32>>;
type HubJournal = MessageProtocol<BoundedAddr, PubSubLifecycle<u8, BoundedAddr>>;
type Hub = PubSub<u8, Feed, Recipient<Answers>, Recipient<HubJournal>>;
type HubInput = <Hub as Behavior>::Event;
type Issue = Offers<Feed, OfferedPublication<u8>>;

/// Everything one hub turn emitted.
struct Bulletin {
    watched: Vec<BoundedAddr>,
    observing: Vec<ObserveEstablished<Feed>>,
    issues: Vec<Issue>,
    outcomes: Vec<PubSubOutcome<u8, u32>>,
    unwatched: Vec<BoundedAddr>,
    cancelled: Vec<u64>,
    lifecycle: Vec<PubSubLifecycle<u8, BoundedAddr>>,
}

impl Bulletin {
    /// Assert that the turn emitted nothing but the returned lifecycle messages.
    fn lifecycle_alone(self) -> Vec<PubSubLifecycle<u8, BoundedAddr>> {
        assert_eq!(self.watched, []);
        assert_eq!(self.observing.len(), 0);
        assert_eq!(self.issues.len(), 0);
        assert_eq!(self.outcomes, []);
        assert_eq!(self.unwatched, []);
        assert_eq!(self.cancelled, [0_u64; 0]);
        self.lifecycle
    }
}

struct Newsroom {
    hub: Active<Hub>,
}

impl Newsroom {
    fn new(topics: usize, readers: usize, slow_subscriber: SlowSubscriber) -> Self {
        let hub = PubSub::new(PubSubLimits {
            topics: count(topics),
            subscribers_per_topic: count(readers),
            slow_subscriber,
        })
        .publish_lifecycle(Recipient::global(JOURNAL))
        .initialize()
        .unwrap_or_else(|never| match never {})
        .behavior;
        Self { hub }
    }

    fn turn(&mut self, input: HubInput) -> Bulletin {
        let actions = self
            .hub
            .transition(input)
            .unwrap_or_else(|never| match never {});
        assert_eq!(actions.become_, Step::Continue);
        let sends = actions.sends;
        Bulletin {
            watched: sends
                .peer_observations
                .iter()
                .map(|request| request.peer)
                .collect(),
            observing: sends.subscriber_observations.into_requests(),
            issues: sends.publications.into_items(),
            outcomes: sends
                .outcomes
                .into_iter()
                .map(|answer| {
                    assert_eq!(answer.to.address(), CLIENT);
                    answer.message
                })
                .collect(),
            unwatched: sends
                .peer_releases
                .iter()
                .map(|request| request.peer)
                .collect(),
            cancelled: sends
                .subscriber_releases
                .iter()
                .map(|request| request.id().0)
                .collect(),
            lifecycle: sends
                .lifecycle
                .into_iter()
                .map(|notice| {
                    assert_eq!(notice.to.address(), JOURNAL);
                    notice.message
                })
                .collect(),
        }
    }

    fn join(&mut self, topic: u8, subscriber: ReplyRoute<Feed>) -> Bulletin {
        self.turn(UserEvent::user(
            CLIENT,
            PubSubMessage::Subscribe {
                topic,
                subscriber,
                reply_to: Recipient::global(CLIENT),
            },
        ))
    }

    fn leave(&mut self, topic: u8, subscriber: BoundedAddr) -> Bulletin {
        self.turn(UserEvent::user(
            CLIENT,
            PubSubMessage::Unsubscribe {
                topic,
                subscriber,
                reply_to: Recipient::global(CLIENT),
            },
        ))
    }

    fn publish(&mut self, topic: u8, value: u32) -> Bulletin {
        self.turn(UserEvent::user(
            CLIENT,
            PubSubMessage::Publish {
                topic,
                value,
                reply_to: Recipient::global(CLIENT),
            },
        ))
    }

    /// Publish once and return the offers that are not settled yet.
    fn issue(&mut self, topic: u8, value: u32) -> Issue {
        only(self.publish(topic, value).issues)
    }

    /// Settle every offer of one publication with one result.
    fn settle(&mut self, issue: Issue, result: Result<(), OfferRejection>) -> Bulletin {
        self.turn(settled_issue(issue, |_| result))
    }

    fn readers(&self, topic: u8) -> Vec<BoundedAddr> {
        self.hub.definition().subscribers(&topic).collect()
    }
}

fn settled_issue(
    issue: Issue,
    result: impl Fn(&ReplyRoute<Feed>) -> Result<(), OfferRejection>,
) -> HubInput {
    PubSubEvent::OffersSettled(SettledItem::Attempted(ItemSettlement::Accepted(
        OffersSettled {
            tag: issue.tag,
            outcomes: issue
                .offers
                .into_iter()
                .map(|offer| OfferOutcome {
                    to: offer.to.address(),
                    result: result(&offer.to),
                })
                .collect(),
        },
    )))
}

fn named(address: u64) -> ReplyRoute<Feed> {
    ReplyRoute::Logical(Recipient::global(BoundedAddr(address)))
}

fn exact(address: u64) -> ReplyRoute<Feed> {
    ReplyRoute::Established(MailboxSpace::mailbox(BoundedAddr(address), 0).0)
}

fn evict_after(refusals: u32) -> SlowSubscriber {
    SlowSubscriber::EvictAfter(times(refusals))
}

/// The route kind a reader subscribed with. `Exact` names one of several endpoints that share
/// an address.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Line {
    Named,
    Exact(usize),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Watching {
    ByName,
    Asked(u64),
    Running(u64),
}

#[derive(Clone, Copy, Debug)]
struct Watch {
    address: u64,
    line: Line,
    progress: Watching,
}

#[derive(Clone, Copy, Debug)]
struct Reader {
    topic: u8,
    address: u64,
    line: Line,
    /// Publications accepted by the hub before this reader joined.
    joined_after: u64,
    offered: u64,
    misses: u32,
}

/// What one turn must emit.
#[derive(Debug, Default, PartialEq)]
struct Expected {
    watched: Vec<u64>,
    observing: Vec<u64>,
    offers: Vec<(u64, Option<usize>, u64, u32)>,
    outcomes: Vec<PubSubOutcome<u8, u32>>,
    unwatched: Vec<u64>,
    cancelled: Vec<u64>,
    lifecycle: Vec<(Option<u64>, u64, Option<PruneReason>)>,
}

struct HubLedger {
    topics: Vec<u8>,
    readers: Vec<Reader>,
    watches: Vec<Watch>,
    accepted: u64,
    asked: u64,
    most_topics: usize,
    most_readers: usize,
    patience: Option<u32>,
}

impl HubLedger {
    fn readers_of(&self, topic: u8) -> Vec<u64> {
        self.readers
            .iter()
            .filter(|reader| reader.topic == topic)
            .map(|reader| reader.address)
            .collect()
    }

    fn join(&mut self, topic: u8, address: u64, line: Line, expected: &mut Expected) {
        let present = self.readers_of(topic);
        let refusal = if present.contains(&address) {
            Some(PubSubOutcome::AlreadySubscribed { topic })
        } else if present.is_empty() && self.topics.len() >= self.most_topics {
            Some(PubSubOutcome::SubscriptionRefused {
                topic,
                limit: PubSubLimit::Topics,
            })
        } else if present.len() >= self.most_readers {
            Some(PubSubOutcome::SubscriptionRefused {
                topic,
                limit: PubSubLimit::SubscribersPerTopic,
            })
        } else {
            None
        };
        if let Some(refusal) = refusal {
            expected.outcomes.push(refusal);
            return;
        }
        if present.is_empty() {
            self.topics.push(topic);
        }
        if !self
            .watches
            .iter()
            .any(|watch| (watch.address, watch.line) == (address, line))
        {
            let progress = match line {
                Line::Named => {
                    expected.watched.push(address);
                    Watching::ByName
                }
                Line::Exact(_) => {
                    let id = self.asked;
                    self.asked += 1;
                    expected.observing.push(id);
                    Watching::Asked(id)
                }
            };
            self.watches.push(Watch {
                address,
                line,
                progress,
            });
        }
        self.readers.push(Reader {
            topic,
            address,
            line,
            joined_after: self.accepted,
            offered: 0,
            misses: 0,
        });
        expected.outcomes.push(PubSubOutcome::Subscribed { topic });
    }

    /// Forget readers, and with them every topic and every watch nobody needs any more.
    fn forget(&mut self, leaves: impl Fn(&Reader) -> Option<()>) -> Vec<Watch> {
        self.readers.retain(|reader| leaves(reader).is_none());
        let readers = &self.readers;
        self.topics
            .retain(|topic| readers.iter().any(|reader| reader.topic == *topic));
        let (needed, released) = self.watches.iter().copied().partition(|watch: &Watch| {
            readers
                .iter()
                .any(|reader| (reader.address, reader.line) == (watch.address, watch.line))
        });
        self.watches = needed;
        released
    }

    fn release(watches: Vec<Watch>, expected: &mut Expected) {
        for watch in watches {
            match watch.progress {
                Watching::ByName => expected.unwatched.push(watch.address),
                Watching::Running(id) => expected.cancelled.push(id),
                Watching::Asked(_) => {}
            }
        }
    }

    fn leave(&mut self, topic: u8, address: u64, expected: &mut Expected) {
        if !self.readers_of(topic).contains(&address) {
            expected
                .outcomes
                .push(PubSubOutcome::NotSubscribed { topic });
            return;
        }
        let released = self
            .forget(|reader| ((reader.topic, reader.address) == (topic, address)).then_some(()));
        Self::release(released, expected);
        expected
            .outcomes
            .push(PubSubOutcome::Unsubscribed { topic });
    }

    /// Return the publication number when somebody is offered the value.
    fn publish(&mut self, topic: u8, value: u32, expected: &mut Expected) -> Option<u64> {
        for reader in self
            .readers
            .iter_mut()
            .filter(|reader| reader.topic == topic)
        {
            reader.offered += 1;
            let endpoint = match reader.line {
                Line::Named => None,
                Line::Exact(endpoint) => Some(endpoint),
            };
            expected
                .offers
                .push((reader.address, endpoint, reader.offered, value));
        }
        if expected.offers.is_empty() {
            expected
                .outcomes
                .push(PubSubOutcome::NoSubscribers { topic, value });
            return None;
        }
        self.accepted += 1;
        Some(self.accepted)
    }

    fn settle(&mut self, issue: &Ticket, moods: [Mood; 4], expected: &mut Expected) {
        for (address, line) in &issue.to {
            let Some(reader) = self.readers.iter_mut().find(|reader| {
                (reader.topic, reader.address) == (issue.topic, *address)
                    && reader.joined_after < issue.number
            }) else {
                continue;
            };
            let reason = match refusal(moods[slot(*address)], *line) {
                Ok(()) => {
                    reader.misses = 0;
                    continue;
                }
                Err(OfferRejection::RecipientFull) => {
                    let Some(patience) = self.patience else {
                        continue;
                    };
                    reader.misses += 1;
                    if reader.misses == patience {
                        let released = self.forget(|reader| {
                            ((reader.topic, reader.address) == (issue.topic, *address))
                                .then_some(())
                        });
                        Self::release(released, expected);
                        expected
                            .lifecycle
                            .push((Some(issue.number), *address, None));
                    }
                    continue;
                }
                Err(OfferRejection::ClosedRecipient) => PruneReason::ClosedRecipient,
                Err(OfferRejection::UnknownAddress) => PruneReason::UnknownAddress,
            };
            let released = self.forget(|reader| (reader.address == *address).then_some(()));
            Self::release(released, expected);
            expected.lifecycle.push((None, *address, Some(reason)));
        }
    }

    fn begin(&mut self, id: u64, expected: &mut Expected) {
        match self
            .watches
            .iter_mut()
            .find(|watch| watch.progress == Watching::Asked(id))
        {
            Some(watch) => watch.progress = Watching::Running(id),
            None => expected.cancelled.push(id),
        }
    }

    fn stop(&mut self, selected: impl Fn(&Watch) -> Option<()>, expected: &mut Expected) {
        let Some(stopped) = self
            .watches
            .iter()
            .copied()
            .find(|watch| selected(watch).is_some())
        else {
            return;
        };
        // A stopped recipient needs no release.
        drop(self.forget(|reader| {
            ((reader.address, reader.line) == (stopped.address, stopped.line)).then_some(())
        }));
        expected
            .lifecycle
            .push((None, stopped.address, Some(PruneReason::PeerStopped)));
    }
}

/// How one address treats the offers it is made.
#[derive(Clone, Copy, Debug)]
enum Mood {
    Ready,
    Jammed,
    Closed,
    Vanished,
}

fn refusal(mood: Mood, line: Line) -> Result<(), OfferRejection> {
    match (mood, line) {
        (Mood::Ready, _) => Ok(()),
        (Mood::Jammed, _) => Err(OfferRejection::RecipientFull),
        // An exact route is never resolved, so its address cannot be unknown.
        (Mood::Closed, _) | (Mood::Vanished, Line::Exact(_)) => {
            Err(OfferRejection::ClosedRecipient)
        }
        (Mood::Vanished, Line::Named) => Err(OfferRejection::UnknownAddress),
    }
}

fn slot(address: u64) -> usize {
    usize::try_from(address).expect("a test address is small")
}

/// One publication whose settlement has not arrived.
struct Ticket {
    topic: u8,
    number: u64,
    to: Vec<(u64, Line)>,
}

#[derive(Clone, Debug)]
enum HubStep {
    Join { topic: u8, address: u64, line: Line },
    Leave { topic: u8, address: u64 },
    Publish { topic: u8 },
    Settle { pick: usize, moods: [Mood; 4] },
    Lose { pick: usize },
    Begin { pick: usize },
    StopNamed { address: u64 },
    StopExact { pick: usize },
}

fn mood() -> impl Strategy<Value = Mood> {
    prop_oneof![
        6 => Just(Mood::Ready),
        10 => Just(Mood::Jammed),
        1 => Just(Mood::Closed),
        1 => Just(Mood::Vanished),
    ]
}

fn hub_step() -> impl Strategy<Value = HubStep> {
    let line = prop_oneof![
        2 => Just(Line::Named),
        1 => Just(Line::Exact(0)),
        1 => Just(Line::Exact(1)),
    ];
    prop_oneof![
        6 => (0_u8..4, 0_u64..4, line)
            .prop_map(|(topic, address, line)| HubStep::Join { topic, address, line }),
        3 => (0_u8..4, 0_u64..4).prop_map(|(topic, address)| HubStep::Leave { topic, address }),
        7 => (0_u8..4).prop_map(|topic| HubStep::Publish { topic }),
        7 => (any::<usize>(), [mood(), mood(), mood(), mood()])
            .prop_map(|(pick, moods)| HubStep::Settle { pick, moods }),
        1 => any::<usize>().prop_map(|pick| HubStep::Lose { pick }),
        3 => any::<usize>().prop_map(|pick| HubStep::Begin { pick }),
        1 => (0_u64..4).prop_map(|address| HubStep::StopNamed { address }),
        1 => any::<usize>().prop_map(|pick| HubStep::StopExact { pick }),
    ]
}

/// Remove one element chosen by an arbitrary number.
fn take_any<T>(values: &mut Vec<T>, pick: usize) -> Option<T> {
    (!values.is_empty()).then(|| values.remove(pick % values.len()))
}

fn journalled(
    message: &PubSubLifecycle<u8, BoundedAddr>,
    patience: Option<u32>,
) -> (Option<u64>, u64, Option<PruneReason>) {
    match message {
        PubSubLifecycle::Evicted {
            subscriber,
            publication,
            consecutive_refusals,
            ..
        } => {
            assert_eq!(Some(consecutive_refusals.get()), patience);
            (Some(publication.get()), subscriber.0, None)
        }
        PubSubLifecycle::Pruned { subscriber, reason } => (None, subscriber.0, Some(*reason)),
    }
}

fn sorted<T: Ord>(mut values: Vec<T>) -> Vec<T> {
    values.sort_unstable();
    values
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1_024))]

    /// Settlements arrive in any order and any number of subscriptions later. Every lane of
    /// every turn equals the flat register's.
    #[test]
    fn hub_agrees_with_the_reader_register(
        patience in prop_oneof![Just(None), (1_u32..4).prop_map(Some)],
        steps in vec(hub_step(), 1..160),
    ) {
        let endpoints: Vec<[EstablishedRecipient<Feed>; 2]> = (0..4)
            .map(|address| {
                [(); 2].map(|()| MailboxSpace::mailbox(BoundedAddr(address), 0).0)
            })
            .collect();
        let mut room = Newsroom::new(3, 3, patience.map_or(SlowSubscriber::Skip, evict_after));
        let mut ledger = HubLedger {
            topics: Vec::new(),
            readers: Vec::new(),
            watches: Vec::new(),
            accepted: 0,
            asked: 0,
            most_topics: 3,
            most_readers: 3,
            patience,
        };
        let mut unsettled: Vec<(Ticket, Issue)> = Vec::new();
        let mut requested: Vec<ObserveEstablished<Feed>> = Vec::new();
        let mut started: Vec<ObservationRelationship<Feed>> = Vec::new();
        let mut value = 0_u32;
        for step in steps {
            let mut expected = Expected::default();
            let mut number = None;
            let bulletin = match step {
                HubStep::Join { topic, address, line } => {
                    ledger.join(topic, address, line, &mut expected);
                    room.join(topic, match line {
                        Line::Named => named(address),
                        Line::Exact(endpoint) =>
                            ReplyRoute::Established(endpoints[slot(address)][endpoint].clone()),
                    })
                }
                HubStep::Leave { topic, address } => {
                    ledger.leave(topic, address, &mut expected);
                    room.leave(topic, BoundedAddr(address))
                }
                HubStep::Publish { topic } => {
                    value += 1;
                    number = ledger.publish(topic, value, &mut expected).map(|number| (topic, number));
                    room.publish(topic, value)
                }
                HubStep::Settle { pick, moods } => {
                    let Some((ticket, issue)) = take_any(&mut unsettled, pick) else { continue };
                    ledger.settle(&ticket, moods, &mut expected);
                    room.turn(settled_issue(issue, |to| refusal(
                        moods[slot(to.address().0)],
                        match to {
                            ReplyRoute::Logical(_) => Line::Named,
                            ReplyRoute::Established(_) => Line::Exact(0),
                        },
                    )))
                }
                HubStep::Lose { pick } => {
                    let Some((_, issue)) = take_any(&mut unsettled, pick) else { continue };
                    room.turn(PubSubEvent::OffersSettled(SettledItem::Unattempted(issue)))
                }
                HubStep::Begin { pick } => {
                    let Some(request) = take_any(&mut requested, pick) else { continue };
                    ledger.begin(request.id().0, &mut expected);
                    let authority = ObservationAuthority::issued(request);
                    started.push(authority.relationship().clone());
                    room.turn(PubSubEvent::Observation(EstablishedObservation::started(authority)))
                }
                HubStep::StopNamed { address } => {
                    ledger.stop(
                        |watch| ((watch.address, watch.line) == (address, Line::Named)).then_some(()),
                        &mut expected,
                    );
                    room.turn(PubSubEvent::PeerStopped(PeerStopped::new(
                        BoundedAddr(address),
                        Ok(Exit::Normal),
                    )))
                }
                HubStep::StopExact { pick } => {
                    let Some(relationship) = take_any(&mut started, pick) else { continue };
                    let id = relationship.id().0;
                    ledger.stop(
                        |watch| (watch.progress == Watching::Running(id)).then_some(()),
                        &mut expected,
                    );
                    room.turn(PubSubEvent::Observation(EstablishedObservation::stopped(
                        relationship,
                        Err(Crash::Failed),
                        Instant::now(),
                    )))
                }
            };
            let Bulletin { watched, observing, issues, outcomes, unwatched, cancelled, lifecycle } =
                bulletin;
            let offers: Vec<_> = issues
                .iter()
                .flat_map(|issue| &issue.offers)
                .map(|offer| {
                    let address = offer.to.address().0;
                    let endpoint = match &offer.to {
                        ReplyRoute::Logical(_) => None,
                        ReplyRoute::Established(to) => endpoints[slot(address)]
                            .iter()
                            .position(|endpoint| endpoint == to),
                    };
                    (address, endpoint, offer.message.ordinal.get(), offer.message.value)
                })
                .collect();
            if let Some((topic, number)) = number {
                let [PubSubOutcome::Offered { topic: answered, publication, subscribers }] =
                    outcomes.as_slice()
                else {
                    panic!("an offered publication has one answer");
                };
                prop_assert_eq!(
                    (*answered, publication.get(), subscribers.get()),
                    (topic, number, offers.len())
                );
                prop_assert_eq!(issues.len(), 1);
                prop_assert_eq!(
                    (issues[0].tag.topic, issues[0].tag.publication),
                    (topic, *publication)
                );
            } else {
                prop_assert_eq!(&outcomes, &expected.outcomes);
                prop_assert_eq!(issues.len(), 0);
            }
            let emitted = Expected {
                watched: watched.into_iter().map(|address| address.0).collect(),
                observing: observing.iter().map(|request| request.id().0).collect(),
                offers,
                outcomes: Vec::new(),
                unwatched: sorted(unwatched.into_iter().map(|address| address.0).collect()),
                cancelled: sorted(cancelled),
                lifecycle: lifecycle
                    .iter()
                    .map(|message| journalled(message, patience))
                    .collect(),
            };
            expected.outcomes.clear();
            expected.unwatched.sort_unstable();
            expected.cancelled.sort_unstable();
            prop_assert_eq!(emitted, expected);
            requested.extend(observing);
            if let Some((topic, number)) = number {
                let to = ledger
                    .readers
                    .iter()
                    .filter(|reader| reader.topic == topic)
                    .map(|reader| (reader.address, reader.line))
                    .collect();
                unsettled.push((Ticket { topic, number, to }, only(issues)));
            }
            let topics: Vec<_> = room.hub.definition().topics().copied().collect();
            prop_assert_eq!(&topics, &ledger.topics);
            for topic in topics {
                let readers: Vec<_> =
                    room.readers(topic).into_iter().map(|address| address.0).collect();
                prop_assert_eq!(readers, ledger.readers_of(topic));
            }
        }
    }
}

/// Settle every publication against real bounded mailboxes, as an interpreter would.
fn run_to_quiet(room: &mut Newsroom, space: &mut MailboxSpace<Feed>, input: HubInput) {
    let mut inputs = vec![input];
    while let Some(input) = inputs.pop() {
        let sends = room
            .hub
            .transition(input)
            .unwrap_or_else(|never| match never {})
            .sends;
        inputs.extend(
            space
                .settle(sends.publications)
                .into_iter()
                .map(<HubInput as EventIngress<Issue, _>>::ingress),
        );
    }
}

fn received(inbox: &BoundedInbox<Feed>) -> Vec<(u8, u64, u32)> {
    inbox
        .receive()
        .into_iter()
        .map(|publication| {
            (
                publication.topic,
                publication.ordinal.get(),
                publication.value,
            )
        })
        .collect()
}

#[derive(Clone, Copy, Debug)]
enum Neighbours {
    Absent,
    Sick,
}

/// What two healthy readers receive, one of them shared with sick neighbours.
fn healthy_mail(
    slow: SlowSubscriber,
    neighbours: Neighbours,
    topics: &[u8],
) -> [Vec<(u8, u64, u32)>; 2] {
    let mut space = MailboxSpace::default();
    let mut room = Newsroom::new(4, 8, slow);
    let healthy = [1, 2].map(|address| space.install(BoundedAddr(address), topics.len()));
    let jammed = space.install(BoundedAddr(3), 0);
    let dead = space.install(BoundedAddr(4), 8);
    dead.close();
    let sick = match neighbours {
        Neighbours::Absent => Vec::new(),
        // 3 is jammed, 4 is closed and 5 was never installed.
        Neighbours::Sick => vec![3, 4, 5],
    };
    for topic in [0, 1] {
        // The sick readers subscribe first, so they are offered every value first.
        for address in sick.iter().copied().chain([1, 2]) {
            expect_same(
                room.join(topic, named(address)).outcomes,
                [PubSubOutcome::Subscribed { topic }],
            );
        }
    }
    for (topic, value) in topics.iter().zip(100..) {
        run_to_quiet(
            &mut room,
            &mut space,
            UserEvent::user(
                CLIENT,
                PubSubMessage::Publish {
                    topic: *topic,
                    value,
                    reply_to: Recipient::global(CLIENT),
                },
            ),
        );
    }
    expect_same(received(&jammed), []);
    expect_same(received(&dead), []);
    healthy.map(|inbox| received(&inbox))
}

proptest! {
    #[test]
    fn sick_neighbours_change_nothing_a_healthy_reader_receives(
        slow in prop_oneof![Just(SlowSubscriber::Skip), (1_u32..5).prop_map(evict_after)],
        topics in vec(0_u8..2, 1..40),
    ) {
        let alone = healthy_mail(slow, Neighbours::Absent, &topics);
        prop_assert_eq!(&healthy_mail(slow, Neighbours::Sick, &topics), &alone);
        let complete: Vec<_> = topics
            .iter()
            .zip(100..)
            .scan([0_u64; 2], |ordinals, (topic, value)| {
                let ordinal = &mut ordinals[usize::from(*topic)];
                *ordinal += 1;
                Some((*topic, *ordinal, value))
            })
            .collect();
        prop_assert_eq!(&alone[0], &complete);
        prop_assert_eq!(&alone[1], &complete);
    }
}

#[test]
fn refusals_from_before_a_resubscription_are_never_charged_to_it() {
    let mut room = Newsroom::new(2, 2, evict_after(2));
    drop(room.join(0, named(1)));
    let before: Vec<_> = (0..3).map(|value| room.issue(0, value)).collect();
    expect_same(
        room.leave(0, BoundedAddr(1)).outcomes,
        [PubSubOutcome::Unsubscribed { topic: 0 }],
    );
    expect_same(
        room.join(0, named(1)).outcomes,
        [PubSubOutcome::Subscribed { topic: 0 }],
    );
    // Three old refusals would evict twice over.
    for issue in before {
        let settled = room.settle(issue, Err(OfferRejection::RecipientFull));
        assert_eq!(settled.lifecycle_alone(), []);
        assert_eq!(room.readers(0), [BoundedAddr(1)]);
    }
    // The first publication of the new subscription is its first refusal, not its fourth.
    let first = room.issue(0, 10);
    assert_eq!(first.offers[0].message.ordinal.get(), 1);
    let settled = room.settle(first, Err(OfferRejection::RecipientFull));
    assert_eq!(settled.lifecycle_alone(), []);
    let second = room.issue(0, 11);
    let publication = second.tag.publication;
    let settled = room.settle(second, Err(OfferRejection::RecipientFull));
    assert_eq!(settled.unwatched, [BoundedAddr(1)]);
    assert_eq!(
        settled.lifecycle,
        [PubSubLifecycle::Evicted {
            topic: 0,
            subscriber: BoundedAddr(1),
            publication,
            consecutive_refusals: times(2),
        }]
    );
}

#[test]
fn an_old_admission_does_not_clear_the_refusals_of_a_new_subscription() {
    let mut room = Newsroom::new(2, 2, evict_after(2));
    drop(room.join(0, named(1)));
    let old = room.issue(0, 1);
    drop(room.leave(0, BoundedAddr(1)));
    drop(room.join(0, named(1)));
    let [first, second] = [2, 3].map(|value| room.issue(0, value));
    drop(room.settle(first, Err(OfferRejection::RecipientFull)));
    expect_same(room.settle(old, Ok(())).lifecycle_alone(), []);
    let settled = room.settle(second, Err(OfferRejection::RecipientFull));
    assert_eq!(settled.lifecycle.len(), 1);
    assert_eq!(room.readers(0), []);
}

#[test]
fn old_closures_do_not_remove_a_new_subscription() {
    for refusal in [
        OfferRejection::ClosedRecipient,
        OfferRejection::UnknownAddress,
    ] {
        let mut room = Newsroom::new(2, 2, SlowSubscriber::Skip);
        drop(room.join(0, named(1)));
        let old = room.issue(0, 1);
        drop(room.leave(0, BoundedAddr(1)));
        drop(room.join(0, exact(1)));
        expect_same(room.settle(old, Err(refusal)).lifecycle_alone(), []);
        assert_eq!(room.readers(0), [BoundedAddr(1)]);
    }
}

#[test]
fn only_an_admitted_offer_interrupts_consecutive_refusals() {
    let mut room = Newsroom::new(1, 1, evict_after(2));
    drop(room.join(0, named(1)));
    let refuse = |room: &mut Newsroom| {
        let issue = room.issue(0, 0);
        room.settle(issue, Err(OfferRejection::RecipientFull))
            .lifecycle
            .len()
    };
    expect_same(refuse(&mut room), 0);
    let admitted = room.issue(0, 0);
    drop(room.settle(admitted, Ok(())));
    expect_same(refuse(&mut room), 0);
    // An interpreter fault observed nobody's refusal and nobody's admission.
    let lost = room.issue(0, 0);
    let lost = room.turn(PubSubEvent::OffersSettled(SettledItem::Attempted(
        ItemSettlement::Corrupt {
            item: lost,
            fault: InterpreterFault::MissingCapability,
        },
    )));
    assert_eq!(lost.lifecycle_alone(), []);
    expect_same(refuse(&mut room), 1);
}

#[test]
fn a_named_and_an_exact_reader_at_one_address_are_watched_and_stopped_apart() {
    let mut room = Newsroom::new(4, 4, SlowSubscriber::Skip);
    expect_same(room.join(0, named(1)).watched, [BoundedAddr(1)]);
    expect_same(room.join(1, named(1)).watched, []);
    let joined = room.join(2, exact(1));
    assert_eq!(joined.watched, []);
    let authority = ObservationAuthority::issued(only(joined.observing));
    let relationship = authority.relationship().clone();
    let begun = room.turn(PubSubEvent::Observation(EstablishedObservation::started(
        authority,
    )));
    assert_eq!(begun.lifecycle_alone(), []);
    // An address holds one seat per topic, whichever route took it.
    expect_same(
        room.join(0, exact(1)).outcomes,
        [PubSubOutcome::AlreadySubscribed { topic: 0 }],
    );
    let stopped = room.turn(PubSubEvent::PeerStopped(PeerStopped::new(
        BoundedAddr(1),
        Ok(Exit::Normal),
    )));
    let pruned = [PubSubLifecycle::Pruned {
        subscriber: BoundedAddr(1),
        reason: PruneReason::PeerStopped,
    }];
    assert_eq!(stopped.lifecycle_alone(), pruned);
    assert_eq!([0, 1, 2].map(|topic| room.readers(topic).len()), [0, 0, 1]);
    let issue = room.issue(2, 5);
    assert!(matches!(issue.offers[0].to, ReplyRoute::Established(_)));
    let stop = |relationship: &ObservationRelationship<Feed>| {
        PubSubEvent::Observation(EstablishedObservation::stopped(
            relationship.clone(),
            Ok(Exit::Normal),
            Instant::now(),
        ))
    };
    expect_same(room.turn(stop(&relationship)).lifecycle_alone(), pruned);
    assert_eq!(room.hub.definition().topics().count(), 0);
    // The same stop again finds nobody, not even a new reader at the address.
    drop(room.join(2, exact(1)));
    expect_same(room.turn(stop(&relationship)).lifecycle_alone(), []);
    assert_eq!(room.readers(2), [BoundedAddr(1)]);
}

#[test]
fn an_observation_ends_exactly_with_the_last_topic_of_its_reader() {
    let mut room = Newsroom::new(4, 4, evict_after(1));
    drop(room.join(0, named(1)));
    drop(room.join(1, named(1)));
    // Eviction from one topic keeps the watch the other topic needs.
    let issue = room.issue(0, 1);
    let evicted = room.settle(issue, Err(OfferRejection::RecipientFull));
    assert_eq!(evicted.lifecycle_alone().len(), 1);
    expect_same(room.leave(1, BoundedAddr(1)).unwatched, [BoundedAddr(1)]);

    let joined = room.join(0, exact(2));
    let authority = ObservationAuthority::issued(only(joined.observing));
    // The reader leaves while its observation is still requested.
    expect_same(room.leave(0, BoundedAddr(2)).cancelled, [0_u64; 0]);
    let late = room.turn(PubSubEvent::Observation(EstablishedObservation::started(
        authority,
    )));
    assert_eq!(late.cancelled, [0]);
}

#[test]
fn ordinals_show_every_missed_publication_as_a_gap() {
    let mut space = MailboxSpace::default();
    let inbox = space.install(BoundedAddr(1), 2);
    let mut room = Newsroom::new(1, 1, SlowSubscriber::Skip);
    drop(room.join(0, named(1)));
    let mut publish = |values: core::ops::Range<u32>| {
        for value in values {
            run_to_quiet(
                &mut room,
                &mut space,
                UserEvent::user(
                    CLIENT,
                    PubSubMessage::Publish {
                        topic: 0,
                        value,
                        reply_to: Recipient::global(CLIENT),
                    },
                ),
            );
        }
    };
    publish(0..5);
    expect_same(received(&inbox), [(0, 1, 0), (0, 2, 1)]);
    publish(5..6);
    expect_same(received(&inbox), [(0, 6, 5)]);
}

#[test]
fn full_limits_refuse_newcomers_and_disturb_nobody() {
    let mut room = Newsroom::new(2, 2, SlowSubscriber::Skip);
    for (topic, address) in [(0, 1), (0, 2), (1, 1)] {
        drop(room.join(topic, named(address)));
    }
    let crowded = room.join(0, exact(3));
    assert_eq!(
        crowded.outcomes,
        [PubSubOutcome::SubscriptionRefused {
            topic: 0,
            limit: PubSubLimit::SubscribersPerTopic
        }]
    );
    // A refused reader is not observed, so nothing would ever release it.
    assert_eq!(crowded.observing.len(), 0);
    let refused = room.join(2, named(3));
    assert_eq!(
        refused.outcomes,
        [PubSubOutcome::SubscriptionRefused {
            topic: 2,
            limit: PubSubLimit::Topics
        }]
    );
    assert_eq!(refused.watched, []);
    assert_eq!(room.readers(0), [BoundedAddr(1), BoundedAddr(2)]);
    // The last reader of a topic gives its place to another topic.
    drop(room.leave(1, BoundedAddr(1)));
    expect_same(
        room.join(2, named(3)).outcomes,
        [PubSubOutcome::Subscribed { topic: 2 }],
    );
}

// ---------------------------------------------------------------------------------------------
// Batcher on a clock that replaces alarms by name
// ---------------------------------------------------------------------------------------------

type Work = MessageProtocol<BoundedAddr, Batch<u8, u32>>;
type Receipts = MessageProtocol<BoundedAddr, BatcherOutcome<u32>>;
type BatchJournal = MessageProtocol<BoundedAddr, BatcherLifecycle<u8, u32>>;
type Packer = Batcher<u8, u32, Recipient<Work>, Recipient<Receipts>, Recipient<BatchJournal>>;
type PackerInput = <Packer as Behavior>::Event;

/// Everything one batcher turn emitted.
struct Shipment {
    watched: usize,
    alarms: Vec<ScheduleAfter>,
    batches: Vec<Delivery<Work>>,
    outcomes: Vec<BatcherOutcome<u32>>,
    lifecycle: Vec<BatcherLifecycle<u8, u32>>,
}

impl Shipment {
    fn cargo(&self) -> Vec<Cargo> {
        self.batches
            .iter()
            .map(|delivery| {
                let batch = &delivery.message;
                Cargo {
                    partition: batch.partition,
                    token: batch.token.get(),
                    items: batch.items.clone(),
                    cause: batch.cause,
                }
            })
            .collect()
    }

    /// Assert that the turn emitted nothing at all.
    fn nothing(self) {
        assert_eq!(self.cargo(), []);
        assert_eq!(self.lifecycle, []);
        assert_eq!(self.outcomes, []);
        assert_eq!(self.alarms, []);
        assert_eq!(self.watched, 0);
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Cargo {
    partition: u8,
    token: u64,
    items: Vec<u32>,
    cause: FlushCause,
}

struct Dock {
    packer: Active<Packer>,
}

impl Dock {
    fn new(items: usize, pending: usize, partitions: usize, linger: Option<Duration>) -> Self {
        let limits = BatchLimits {
            max_items: count(items),
            max_pending: count(pending),
            max_partitions: count(partitions),
            linger,
        };
        Self {
            packer: Batcher::new(limits, Recipient::global(DOWNSTREAM))
                .publish_lifecycle(Recipient::global(JOURNAL))
                .initialize()
                .unwrap_or_else(|never| match never {})
                .behavior,
        }
    }

    fn turn(&mut self, input: PackerInput) -> Shipment {
        let sends = self
            .packer
            .transition(input)
            .unwrap_or_else(|never| match never {})
            .sends;
        for request in sends.observations.iter() {
            assert_eq!(request.peer, DOWNSTREAM);
        }
        let batches = sends.batches.into_items();
        for delivery in &batches {
            assert_eq!(delivery.to.address(), DOWNSTREAM);
        }
        Shipment {
            watched: sends.observations.len(),
            alarms: sends.linger_timers.into_items(),
            batches,
            outcomes: sends
                .outcomes
                .into_iter()
                .map(|receipt| receipt.message)
                .collect(),
            lifecycle: sends
                .lifecycle
                .into_iter()
                .map(|notice| notice.message)
                .collect(),
        }
    }

    fn add(&mut self, partition: u8, item: u32) -> Shipment {
        self.turn(UserEvent::user(
            CLIENT,
            BatcherMessage::Add {
                partition,
                item,
                reply_to: Recipient::global(CLIENT),
            },
        ))
    }

    fn done(&mut self, partition: u8, token: BatchToken) -> Shipment {
        self.turn(UserEvent::user(
            DOWNSTREAM,
            BatcherMessage::Done { partition, token },
        ))
    }

    fn elapse(&mut self, id: TimerId, generation: TimerGeneration) -> Shipment {
        self.turn(BatcherEvent::LingerElapsed(TimerElapsed::new(
            id, generation,
        )))
    }

    fn stop(&mut self, peer: BoundedAddr) -> Shipment {
        self.turn(BatcherEvent::PeerStopped(PeerStopped::new(
            peer,
            Ok(Exit::Normal),
        )))
    }

    fn refuse(&mut self, item: Delivery<Work>, refusal: Refusal) -> Shipment {
        self.turn(BatcherEvent::LogicalBatchSettled(match refusal {
            Refusal::Closed => SettledItem::Attempted(ItemSettlement::Rejected {
                item,
                reason: LogicalDeliveryReason::ClosedRecipient,
            }),
            Refusal::Unknown => SettledItem::Attempted(ItemSettlement::Rejected {
                item,
                reason: LogicalDeliveryReason::UnknownAddress,
            }),
            Refusal::Faulty => SettledItem::Attempted(ItemSettlement::Corrupt {
                item,
                fault: InterpreterFault::CorruptTraversal,
            }),
            Refusal::Skipped => SettledItem::Unattempted(item),
        }))
    }

    fn partitions(&self) -> usize {
        self.packer.definition().partitions()
    }
}

#[derive(Clone, Copy, Debug)]
enum Refusal {
    Closed,
    Unknown,
    Faulty,
    Skipped,
}

/// The first accepted item of a lingering partition names the linger.
type Linger = (u8, u32);

#[derive(Clone, Copy, Debug)]
struct Alarm {
    name: TimerId,
    generation: TimerGeneration,
    due: Duration,
    scheduled: u64,
    linger: Linger,
}

/// A timer queue in which one name holds at most one alarm.
///
/// An alarm that rang is in the mailbox. Scheduling its name again does not retract it.
#[derive(Default)]
struct ReplacementClock {
    now: Duration,
    scheduled: u64,
    alarms: BTreeMap<u64, Alarm>,
    rung: VecDeque<Alarm>,
}

impl ReplacementClock {
    fn schedule(&mut self, request: ScheduleAfter, linger: Linger) {
        self.scheduled += 1;
        self.alarms.insert(
            request.id.0,
            Alarm {
                name: request.id,
                generation: request.generation,
                due: self.now + request.after,
                scheduled: self.scheduled,
                linger,
            },
        );
    }

    fn wait(&mut self, time: Duration) {
        self.now += time;
        let now = self.now;
        let mut due: Vec<_> = self
            .alarms
            .values()
            .copied()
            .filter(|alarm| alarm.due <= now)
            .collect();
        due.sort_by_key(|alarm| (alarm.due, alarm.scheduled));
        self.alarms.retain(|_, alarm| alarm.due > now);
        self.rung.extend(due);
    }
}

#[derive(Default)]
struct Lane {
    /// The token and size of the batch the downstream holds.
    flying: Option<(u64, usize)>,
    /// The item whose arrival started the current linger.
    lingering: Option<u32>,
    /// Waiting items, each with the token of the batch it will leave in.
    queue: VecDeque<(u32, u64)>,
}

/// What the next turn must emit.
#[derive(Debug, Default, PartialEq)]
struct Manifest {
    watched: usize,
    lingers: usize,
    cargo: Vec<Cargo>,
    outcomes: Vec<BatcherOutcome<u32>>,
    abandoned: Vec<(u8, u64, usize)>,
    undelivered: Vec<Cargo>,
    stale: Vec<(u8, u64)>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Watched {
    Yes,
    No,
}

struct BatchLedger {
    items: usize,
    pending: usize,
    partitions: usize,
    linger: Option<Duration>,
    lanes: BTreeMap<u8, Lane>,
    issued: u64,
    downstream: Watched,
}

impl BatchLedger {
    fn token(&mut self) -> u64 {
        self.issued += 1;
        self.issued
    }

    fn send(&mut self, partition: u8, cause: FlushCause, manifest: &mut Manifest) {
        let lane = self.lanes.entry(partition).or_default();
        let size = lane.queue.len().min(self.items);
        let token = lane.queue[0].1;
        lane.lingering = None;
        lane.flying = Some((token, size));
        manifest.cargo.push(Cargo {
            partition,
            token,
            items: lane.queue.drain(..size).map(|(item, _)| item).collect(),
            cause,
        });
        if self.downstream == Watched::No {
            self.downstream = Watched::Yes;
            manifest.watched += 1;
        }
    }

    fn add(&mut self, partition: u8, item: u32, manifest: &mut Manifest) {
        let reason = match self.lanes.get(&partition) {
            None if self.lanes.len() >= self.partitions => {
                Some(BatcherRejection::TooManyPartitions)
            }
            Some(lane) if lane.flying.is_some() && lane.queue.len() >= self.pending => {
                Some(BatcherRejection::PartitionFull)
            }
            Some(_) | None => None,
        };
        if let Some(reason) = reason {
            manifest
                .outcomes
                .push(BatcherOutcome::Rejected { item, reason });
            return;
        }
        manifest.outcomes.push(BatcherOutcome::Accepted);
        let waiting = self
            .lanes
            .get(&partition)
            .map_or(0, |lane| lane.queue.len());
        let token = if waiting % self.items == 0 {
            self.token()
        } else {
            self.lanes[&partition].queue[waiting - 1].1
        };
        let lane = self.lanes.entry(partition).or_default();
        lane.queue.push_back((item, token));
        match (lane.flying, self.linger) {
            (Some(_), _) => {}
            (None, Some(_)) if lane.queue.len() == self.items => {
                self.send(partition, FlushCause::Full, manifest);
            }
            (None, Some(_)) => {
                if lane.lingering.is_none() {
                    lane.lingering = Some(item);
                    manifest.lingers += 1;
                }
            }
            (None, None) => self.send(partition, FlushCause::Idle, manifest),
        }
    }

    /// End the batch in flight when it is the named one, and return its size.
    fn land(
        &mut self,
        partition: u8,
        token: u64,
        cause: FlushCause,
        manifest: &mut Manifest,
    ) -> Option<usize> {
        let lane = self.lanes.get_mut(&partition)?;
        let (_, size) = lane.flying.filter(|(flying, _)| *flying == token)?;
        if lane.queue.is_empty() {
            self.lanes.remove(&partition);
        } else {
            self.send(partition, cause, manifest);
        }
        Some(size)
    }

    fn done(&mut self, partition: u8, token: u64, manifest: &mut Manifest) {
        if self
            .land(partition, token, FlushCause::Completed, manifest)
            .is_none()
        {
            manifest.stale.push((partition, token));
        }
    }

    fn end_linger(&mut self, linger: Linger, cause: FlushCause, manifest: &mut Manifest) {
        let (partition, opening) = linger;
        if self
            .lanes
            .get(&partition)
            .is_some_and(|lane| lane.lingering == Some(opening))
        {
            self.send(partition, cause, manifest);
        }
    }

    fn stop(&mut self, manifest: &mut Manifest) {
        self.downstream = Watched::No;
        let flying: Vec<_> = self
            .lanes
            .iter()
            .filter_map(|(partition, lane)| Some((*partition, lane.flying?.0)))
            .collect();
        for (partition, token) in flying {
            if let Some(size) = self.land(partition, token, FlushCause::Released, manifest) {
                manifest.abandoned.push((partition, token, size));
            }
        }
    }

    fn refuse(&mut self, batch: Cargo, refusal: Refusal, manifest: &mut Manifest) {
        if let Refusal::Unknown = refusal {
            self.downstream = Watched::No;
        }
        // The size was reported when the downstream stopped, if it stopped first.
        if let Some(size) = self.land(batch.partition, batch.token, FlushCause::Released, manifest)
        {
            assert_eq!(size, batch.items.len());
        }
        manifest.undelivered.push(batch);
    }
}

#[derive(Clone, Debug)]
enum DockStep {
    Add {
        partition: u8,
    },
    /// Add one item, and refuse the linger alarm if the item asks for one.
    AddUntimed {
        partition: u8,
        refusal: AlarmRefusal,
    },
    Wait {
        milliseconds: u64,
    },
    Receive,
    Done {
        pick: usize,
    },
    /// Name any batch ever sent, in any partition.
    Spoof {
        pick: usize,
        partition: u8,
    },
    Refuse {
        pick: usize,
        refusal: Refusal,
    },
    Stop,
    StopStranger,
}

#[derive(Clone, Copy, Debug)]
enum AlarmRefusal {
    Overflow,
    Skipped,
}

fn dock_step() -> impl Strategy<Value = DockStep> {
    let refusal = prop_oneof![
        Just(Refusal::Closed),
        Just(Refusal::Unknown),
        Just(Refusal::Faulty),
        Just(Refusal::Skipped)
    ];
    let alarm = prop_oneof![Just(AlarmRefusal::Overflow), Just(AlarmRefusal::Skipped)];
    prop_oneof![
        12 => (0_u8..5).prop_map(|partition| DockStep::Add { partition }),
        1 => (0_u8..5, alarm)
            .prop_map(|(partition, refusal)| DockStep::AddUntimed { partition, refusal }),
        5 => (0_u64..7).prop_map(|milliseconds| DockStep::Wait { milliseconds }),
        5 => Just(DockStep::Receive),
        6 => any::<usize>().prop_map(|pick| DockStep::Done { pick }),
        2 => (any::<usize>(), 0_u8..5)
            .prop_map(|(pick, partition)| DockStep::Spoof { pick, partition }),
        2 => (any::<usize>(), refusal)
            .prop_map(|(pick, refusal)| DockStep::Refuse { pick, refusal }),
        1 => Just(DockStep::Stop),
        1 => Just(DockStep::StopStranger),
    ]
}

fn refused_alarm(alarm: ScheduleAfter, refusal: AlarmRefusal) -> PackerInput {
    BatcherEvent::LingerScheduled(match refusal {
        AlarmRefusal::Overflow => SettledItem::Attempted(ItemSettlement::Rejected {
            item: alarm,
            reason: ScheduleAfterRejection::DeadlineOverflow,
        }),
        AlarmRefusal::Skipped => SettledItem::Unattempted(alarm),
    })
}

/// Production, ledger and clock advanced in lockstep.
struct Harbour {
    dock: Dock,
    ledger: BatchLedger,
    clock: ReplacementClock,
    item: u32,
    /// Every batch ever sent, with the delivery that is not settled yet.
    sent: Vec<Delivery<Work>>,
    accepted: BTreeMap<u8, Vec<u32>>,
    shipped: BTreeMap<u8, Vec<u32>>,
}

impl Harbour {
    fn new(items: usize, pending: usize, partitions: usize, linger: Option<Duration>) -> Self {
        Self {
            dock: Dock::new(items, pending, partitions, linger),
            ledger: BatchLedger {
                items,
                pending,
                partitions,
                linger,
                lanes: BTreeMap::new(),
                issued: 0,
                downstream: Watched::No,
            },
            clock: ReplacementClock::default(),
            item: 0,
            sent: Vec::new(),
            accepted: BTreeMap::new(),
            shipped: BTreeMap::new(),
        }
    }

    /// Compare one complete turn, then hand its batches to the downstream.
    fn check(&mut self, shipment: Shipment, mut manifest: Manifest) -> Vec<ScheduleAfter> {
        let mut cargo = shipment.cargo();
        for batch in &cargo {
            self.shipped
                .entry(batch.partition)
                .or_default()
                .extend(&batch.items);
        }
        let mut emitted = Manifest {
            watched: shipment.watched,
            lingers: shipment.alarms.len(),
            outcomes: shipment.outcomes,
            ..Manifest::default()
        };
        for notice in shipment.lifecycle {
            match notice {
                BatcherLifecycle::Abandoned {
                    partition,
                    token,
                    items,
                } => emitted
                    .abandoned
                    .push((partition, token.get(), items.get())),
                BatcherLifecycle::Undelivered { batch } => emitted.undelivered.push(Cargo {
                    partition: batch.partition,
                    token: batch.token.get(),
                    items: batch.items,
                    cause: batch.cause,
                }),
                BatcherLifecycle::StaleDone { partition, token } => {
                    emitted.stale.push((partition, token.get()));
                }
            }
        }
        // A stop releases many partitions, in an order no contract states.
        cargo.sort_by_key(|batch| batch.token);
        manifest.cargo.sort_by_key(|batch| batch.token);
        emitted.abandoned.sort_unstable();
        manifest.abandoned.sort_unstable();
        emitted.cargo = cargo;
        assert_eq!(emitted, manifest);
        for alarm in &shipment.alarms {
            assert_eq!(Some(alarm.after), self.ledger.linger);
        }
        assert_eq!(self.dock.partitions(), self.ledger.lanes.len());
        self.sent.extend(shipment.batches);
        shipment.alarms
    }

    fn add(&mut self, partition: u8) -> Option<(ScheduleAfter, Linger)> {
        self.item += 1;
        let item = self.item;
        let mut manifest = Manifest::default();
        self.ledger.add(partition, item, &mut manifest);
        if manifest.outcomes == [BatcherOutcome::Accepted] {
            self.accepted.entry(partition).or_default().push(item);
        }
        let shipment = self.dock.add(partition, item);
        self.check(shipment, manifest)
            .pop()
            .map(|alarm| (alarm, (partition, item)))
    }

    fn step(&mut self, step: DockStep) {
        let mut manifest = Manifest::default();
        let shipment = match step {
            DockStep::Add { partition } => {
                if let Some((alarm, linger)) = self.add(partition) {
                    self.clock.schedule(alarm, linger);
                }
                // Outstanding alarms stay bounded although capacity flushes cancel none.
                assert!(self.clock.alarms.len() <= self.ledger.partitions);
                return;
            }
            DockStep::AddUntimed { partition, refusal } => {
                let Some((alarm, linger)) = self.add(partition) else {
                    return;
                };
                self.ledger
                    .end_linger(linger, FlushCause::Idle, &mut manifest);
                self.dock.turn(refused_alarm(alarm, refusal))
            }
            DockStep::Wait { milliseconds } => {
                self.clock.wait(Duration::from_millis(milliseconds));
                return;
            }
            DockStep::Receive => {
                let Some(alarm) = self.clock.rung.pop_front() else {
                    return;
                };
                self.ledger
                    .end_linger(alarm.linger, FlushCause::Lingered, &mut manifest);
                self.dock.elapse(alarm.name, alarm.generation)
            }
            DockStep::Done { pick } => {
                let flying: Vec<_> = self
                    .sent
                    .iter()
                    .map(|delivery| (delivery.message.partition, delivery.message.token))
                    .filter(|(partition, token)| {
                        self.ledger.lanes.get(partition).is_some_and(|lane| {
                            lane.flying.is_some_and(|(flying, _)| flying == token.get())
                        })
                    })
                    .collect();
                if flying.is_empty() {
                    return;
                }
                let (partition, token) = flying[pick % flying.len()];
                self.ledger.done(partition, token.get(), &mut manifest);
                self.dock.done(partition, token)
            }
            DockStep::Spoof { pick, partition } => {
                if self.sent.is_empty() {
                    return;
                }
                let token = self.sent[pick % self.sent.len()].message.token;
                self.ledger.done(partition, token.get(), &mut manifest);
                self.dock.done(partition, token)
            }
            DockStep::Refuse { pick, refusal } => {
                let Some(delivery) = take_any(&mut self.sent, pick) else {
                    return;
                };
                let batch = &delivery.message;
                let cargo = Cargo {
                    partition: batch.partition,
                    token: batch.token.get(),
                    items: batch.items.clone(),
                    cause: batch.cause,
                };
                self.ledger.refuse(cargo, refusal, &mut manifest);
                self.dock.refuse(delivery, refusal)
            }
            DockStep::Stop => {
                self.ledger.stop(&mut manifest);
                self.dock.stop(DOWNSTREAM)
            }
            DockStep::StopStranger => self.dock.stop(CLIENT),
        };
        let alarms = self.check(shipment, manifest);
        assert_eq!(alarms, []);
    }

    /// Let every alarm ring and every batch finish.
    fn finish(&mut self) {
        self.clock.wait(Duration::from_secs(1));
        while !self.clock.rung.is_empty() {
            self.step(DockStep::Receive);
        }
        let lingering = self
            .ledger
            .lanes
            .values()
            .filter(|lane| lane.lingering.is_some())
            .count();
        assert_eq!(lingering, 0, "a linger lost its alarm to another partition");
        while self.dock.partitions() > 0 {
            self.step(DockStep::Done { pick: 0 });
        }
        // Every accepted item left exactly once, in the order of its partition.
        assert_eq!(self.shipped, self.accepted);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1_024))]

    #[test]
    fn batcher_agrees_with_the_flat_item_queues(
        items in 1_usize..4,
        pending in 1_usize..6,
        partitions in 1_usize..5,
        linger in prop_oneof![1 => Just(None), 5 => Just(Some(Duration::from_millis(5)))],
        steps in vec(dock_step(), 1..160),
    ) {
        let mut harbour = Harbour::new(items, pending, partitions, linger);
        for step in steps {
            harbour.step(step);
        }
        harbour.finish();
    }
}

#[test]
fn an_alarm_that_rang_before_a_capacity_flush_does_not_cut_short_the_next_linger() {
    let linger = Duration::from_millis(5);
    let mut dock = Dock::new(2, 2, 4, Some(linger));
    let first = only(dock.add(0, 1).alarms);
    // The alarm rings, but the second item is already ahead of it in the mailbox.
    let full = dock.add(0, 2);
    assert_eq!(full.cargo()[0].items, [1, 2]);
    assert_eq!(full.cargo()[0].cause, FlushCause::Full);
    let second = only(dock.add(1, 3).alarms);
    assert_eq!(second.id, first.id, "the free name is used again");
    assert_ne!(second.generation, first.generation);
    dock.elapse(first.id, first.generation).nothing();
    let lingered = dock.elapse(second.id, second.generation);
    assert_eq!(
        lingered.cargo(),
        [Cargo {
            partition: 1,
            token: 2,
            items: vec![3],
            cause: FlushCause::Lingered
        }]
    );
    dock.elapse(second.id, second.generation).nothing();
}

#[test]
fn concurrent_lingers_hold_distinct_alarms_and_reject_each_others() {
    let mut dock = Dock::new(4, 4, 3, Some(Duration::from_millis(5)));
    let alarms = [0, 1, 2].map(|partition| only(dock.add(partition, partition.into()).alarms));
    for (position, alarm) in alarms.iter().enumerate() {
        for other in &alarms[position + 1..] {
            assert_ne!(alarm.id, other.id);
            // One linger's name with another's generation belongs to nobody.
            dock.elapse(alarm.id, other.generation).nothing();
            dock.elapse(other.id, alarm.generation).nothing();
        }
    }
    dock.elapse(TimerId(u64::MAX), alarms[0].generation)
        .nothing();
    dock.elapse(alarms[0].id, TimerGeneration(u64::MAX))
        .nothing();
    // The alarms may arrive in any order; each ends its own linger only.
    for partition in [2_u8, 0, 1] {
        let alarm = alarms[usize::from(partition)];
        let cargo = dock.elapse(alarm.id, alarm.generation).cargo();
        assert_eq!(cargo.len(), 1);
        assert_eq!(cargo[0].partition, partition);
        assert_eq!(cargo[0].items, [u32::from(partition)]);
    }
}

#[test]
fn a_late_refusal_of_an_old_alarm_does_not_flush_the_linger_that_took_its_name() {
    let mut dock = Dock::new(2, 2, 2, Some(Duration::from_millis(5)));
    let old = only(dock.add(0, 1).alarms);
    drop(dock.add(0, 2));
    let new = only(dock.add(1, 3).alarms);
    assert_eq!(new.id, old.id);
    dock.turn(refused_alarm(old, AlarmRefusal::Overflow))
        .nothing();
    let flushed = dock.turn(refused_alarm(new, AlarmRefusal::Skipped));
    assert_eq!(flushed.cargo()[0].cause, FlushCause::Idle);
}

#[test]
fn completions_for_another_partition_or_an_old_batch_release_nothing() {
    let mut dock = Dock::new(1, 4, 2, None);
    let first = only(dock.add(0, 1).batches).message.token;
    let other = only(dock.add(1, 2).batches).message.token;
    drop(dock.add(0, 3));
    for (partition, token) in [(0, other), (1, first), (7, first)] {
        let spoofed = dock.done(partition, token);
        assert_eq!(spoofed.cargo(), []);
        assert_eq!(
            spoofed.lifecycle,
            [BatcherLifecycle::StaleDone { partition, token }]
        );
    }
    let next = dock.done(0, first);
    assert_eq!(next.cargo()[0].items, [3]);
    assert_eq!(next.cargo()[0].cause, FlushCause::Completed);
    // The same completion again must not release the batch that followed it.
    let repeated = dock.done(0, first);
    assert_eq!(repeated.cargo(), []);
    assert_eq!(
        repeated.lifecycle,
        [BatcherLifecycle::StaleDone {
            partition: 0,
            token: first
        }]
    );
    assert_eq!(dock.partitions(), 2);
}

#[test]
fn a_refusal_after_the_downstream_stopped_returns_its_items_and_releases_nothing_twice() {
    let mut dock = Dock::new(1, 4, 2, None);
    let first = dock.add(0, 1);
    assert_eq!(first.watched, 1);
    let delivery = only(first.batches);
    let token = delivery.message.token;
    for item in [2, 3] {
        expect_same(dock.add(0, item).outcomes, [BatcherOutcome::Accepted]);
    }
    let stopped = dock.stop(DOWNSTREAM);
    assert_eq!(
        stopped.lifecycle,
        [BatcherLifecycle::Abandoned {
            partition: 0,
            token,
            items: count(1)
        }]
    );
    assert_eq!(stopped.cargo()[0].items, [2]);
    assert_eq!(stopped.cargo()[0].cause, FlushCause::Released);
    assert_eq!(stopped.watched, 1, "the successor is observed again");
    let batch = delivery.message.clone();
    let refused = dock.refuse(delivery, Refusal::Closed);
    assert_eq!(refused.cargo(), [], "the next batch is still in flight");
    assert_eq!(refused.lifecycle, [BatcherLifecycle::Undelivered { batch }]);
    assert_eq!(dock.partitions(), 1);
}

#[test]
fn a_linger_outlives_the_downstream_it_has_not_reached() {
    let mut dock = Dock::new(3, 3, 2, Some(Duration::from_millis(5)));
    let alarm = only(dock.add(0, 1).alarms);
    dock.stop(DOWNSTREAM).nothing();
    drop(dock.add(0, 2));
    let lingered = dock.elapse(alarm.id, alarm.generation);
    assert_eq!(lingered.cargo()[0].items, [1, 2]);
    assert_eq!(lingered.watched, 1);
}

// ---------------------------------------------------------------------------------------------
// Timer wrappers
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Note {
    Work,
    Quit,
}

/// An actor that counts its work and the reactions of whatever wraps it.
#[derive(Debug, Default)]
struct Clerk {
    worked: usize,
    reacted: usize,
}

impl Protocol for Clerk {
    type Addr = BoundedAddr;
    type Msg = Note;
}

impl BehaviorBase for Clerk {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for Clerk {
    type Protocol = Self;
    type Event = User<BoundedAddr, Note>;
    type Sends = Vec<Never>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        Ok(match event.message {
            Note::Work => {
                self.worked += 1;
                Actions::cont()
            }
            Note::Quit => Actions::just(Step::Stop(Stopped)),
        })
    }
}

type ClerkActions = Actions<BoundedAddr, Never, Vec<Never>, NoBirths>;

fn react(clerk: &mut Clerk) -> ClerkActions {
    clerk.reacted += 1;
    Actions::cont()
}

fn react_and_stop(clerk: &mut Clerk) -> ClerkActions {
    clerk.reacted += 1;
    Actions::just(Step::Stop(Stopped))
}

/// Which accepted input asks for the next alarm.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Rearming {
    Never,
    OnElapse,
    OnMessage,
}

#[derive(Clone, Copy, Debug)]
enum TimerStep {
    Work,
    Quit,
    /// Deliver the alarm this many generations before the newest one.
    Elapse {
        behind: u64,
    },
    /// Deliver an alarm nobody scheduled yet.
    Premature {
        ahead: u64,
    },
}

fn timer_step() -> impl Strategy<Value = TimerStep> {
    prop_oneof![
        6 => Just(TimerStep::Work),
        1 => Just(TimerStep::Quit),
        8 => (0_u64..4).prop_map(|behind| TimerStep::Elapse { behind }),
        2 => prop_oneof![1_u64..4, Just(u64::MAX / 2)]
            .prop_map(|ahead| TimerStep::Premature { ahead }),
    ]
}

/// Drive one timer wrapper by generation alone: an alarm counts exactly once, only while it is
/// the newest. The run ends with the actor.
fn check_timer<Wrapped>(
    mut wrapped: Wrapped,
    rearming: Rearming,
    after: Duration,
    steps: Vec<TimerStep>,
) where
    Wrapped: Behavior<
            Protocol = Clerk,
            Event = EventLayer<OwnedTimerElapsed, User<BoundedAddr, Note>>,
            Sends = SendLayer<InterpreterRequests<OwnedScheduleAfter>, Vec<Never>>,
            Ph = Never,
            Error = Never,
            Birth = NoBirths,
        > + BehaviorBase<Base = Clerk>,
{
    let initial = behavior_core::initialize(&mut wrapped).unwrap_or_else(|never| match never {});
    let mut newest = only(initial.sends.owned.into_requests()).generation.0;
    let mut pending = Some(newest);
    let (mut worked, mut reacted) = (0, 0);
    for step in steps {
        let (event, stopping, rearms) = match step {
            TimerStep::Work => {
                worked += 1;
                (
                    EventLayer::Inner(User::new(CLIENT, Note::Work)),
                    Step::Continue,
                    (rearming == Rearming::OnMessage).then_some(()),
                )
            }
            TimerStep::Quit => {
                pending = None;
                (
                    EventLayer::Inner(User::new(CLIENT, Note::Quit)),
                    Step::Stop(Stopped),
                    None,
                )
            }
            TimerStep::Elapse { behind } => {
                let Some(generation) = newest.checked_sub(behind) else {
                    continue;
                };
                let counts = pending.filter(|pending| *pending == generation);
                if counts.is_some() {
                    pending = None;
                    reacted += 1;
                }
                (
                    EventLayer::Owned(OwnedTimerElapsed::new(TimerGeneration(generation))),
                    Step::Continue,
                    counts
                        .filter(|_| rearming == Rearming::OnElapse)
                        .map(|_| ()),
                )
            }
            TimerStep::Premature { ahead } => (
                EventLayer::Owned(OwnedTimerElapsed::new(TimerGeneration(newest + ahead))),
                Step::Continue,
                None,
            ),
        };
        let actions = behavior_core::delegate_transition(&mut wrapped, event)
            .unwrap_or_else(|never| match never {});
        assert_eq!(actions.become_, stopping);
        let schedules = actions.sends.owned.into_requests();
        match rearms {
            Some(()) => {
                let schedule = only(schedules);
                assert_eq!(schedule.after, after);
                assert!(schedule.generation.0 > newest, "a generation was reused");
                newest = schedule.generation.0;
                pending = Some(newest);
            }
            None => assert_eq!(schedules, []),
        }
        let clerk = wrapped.base();
        assert_eq!((clerk.worked, clerk.reacted), (worked, reacted));
        if stopping == Step::Stop(Stopped) {
            return;
        }
    }
}

proptest! {
    #[test]
    fn a_one_shot_reacts_to_its_only_generation_once(steps in vec(timer_step(), 0..60)) {
        let after = Duration::from_secs(3);
        check_timer(OneShot::new(Clerk::default(), after, react), Rearming::Never, after, steps);
    }

    #[test]
    fn a_periodic_reacts_to_each_generation_once(steps in vec(timer_step(), 0..60)) {
        let every = Duration::from_secs(3);
        check_timer(Periodic::new(Clerk::default(), every, react), Rearming::OnElapse, every, steps);
    }

    #[test]
    fn a_receive_timeout_reacts_only_to_the_silence_after_the_latest_message(
        steps in vec(timer_step(), 0..60),
    ) {
        let after = Duration::from_secs(3);
        check_timer(
            ReceiveTimeout::new(Clerk::default(), after, react),
            Rearming::OnMessage,
            after,
            steps,
        );
    }
}

/// Stop the actor while its first alarm is pending, deliver that alarm, and count the reactions.
fn reactions_after_a_stop<Wrapped>(mut wrapped: Wrapped) -> usize
where
    Wrapped: Behavior<
            Protocol = Clerk,
            Event = EventLayer<OwnedTimerElapsed, User<BoundedAddr, Note>>,
            Sends = SendLayer<InterpreterRequests<OwnedScheduleAfter>, Vec<Never>>,
            Ph = Never,
            Error = Never,
            Birth = NoBirths,
        > + BehaviorBase<Base = Clerk>,
{
    let initial = behavior_core::initialize(&mut wrapped).unwrap_or_else(|never| match never {});
    let pending = only(initial.sends.owned.into_requests()).generation;
    let quit = behavior_core::delegate_transition(
        &mut wrapped,
        EventLayer::Inner(User::new(CLIENT, Note::Quit)),
    )
    .unwrap_or_else(|never| match never {});
    assert_eq!(quit.become_, Step::Stop(Stopped));
    assert_eq!(quit.sends.owned.len(), 0);
    let late = behavior_core::delegate_transition(
        &mut wrapped,
        EventLayer::Owned(OwnedTimerElapsed::new(pending)),
    )
    .unwrap_or_else(|never| match never {});
    assert_eq!(late.sends.owned.len(), 0);
    wrapped.base().reacted
}

#[test]
fn a_periodic_never_reacts_after_its_actor_stopped() {
    let periodic = Periodic::new(Clerk::default(), Duration::from_secs(1), react);
    assert_eq!(reactions_after_a_stop(periodic), 0);
}

#[test]
fn a_receive_timeout_never_reacts_after_its_actor_stopped() {
    let timeout = ReceiveTimeout::new(Clerk::default(), Duration::from_secs(1), react);
    assert_eq!(reactions_after_a_stop(timeout), 0);
}

#[test]
fn a_one_shot_never_reacts_after_its_actor_stopped() {
    let one_shot = OneShot::new(Clerk::default(), Duration::from_secs(1), react);
    assert_eq!(reactions_after_a_stop(one_shot), 0);
}

#[test]
fn a_periodic_reaction_that_stops_asks_for_no_further_alarm() {
    let mut periodic = Periodic::new(Clerk::default(), Duration::from_secs(1), react_and_stop);
    let initial = behavior_core::initialize(&mut periodic).unwrap_or_else(|never| match never {});
    let alarm = only(initial.sends.owned.into_requests());
    let elapsed = || EventLayer::Owned(OwnedTimerElapsed::new(alarm.generation));
    let stopped = behavior_core::delegate_transition(&mut periodic, elapsed())
        .unwrap_or_else(|never| match never {});
    assert_eq!(stopped.become_, Step::Stop(Stopped));
    assert_eq!(stopped.sends.owned.len(), 0);
    let repeated = behavior_core::delegate_transition(&mut periodic, elapsed())
        .unwrap_or_else(|never| match never {});
    assert_eq!(repeated.become_, Step::Continue);
    assert_eq!(periodic.base().reacted, 1);
}

#[test]
fn a_deadline_is_reached_once_by_its_own_generation_and_never_after_a_stop() {
    let at = Instant::now() + Duration::from_secs(9);
    let open = || {
        let mut deadline = Deadline::new(Clerk::default(), Some(at), |clerk| {
            clerk.reacted += 1;
            Step::Continue
        });
        let initial =
            behavior_core::initialize(&mut deadline).unwrap_or_else(|never| match never {});
        let alarm = only(initial.sends.owned.into_requests());
        assert_eq!(alarm.at, at);
        (deadline, alarm.generation)
    };
    let elapse = |deadline: &mut Deadline<Clerk>, generation| {
        let actions = behavior_core::delegate_transition(
            deadline,
            EventLayer::Owned(OwnedTimerElapsed::new(generation)),
        )
        .unwrap_or_else(|never| match never {});
        assert_eq!(actions.sends.owned.len(), 0);
        assert_eq!(actions.become_, Step::Continue);
        deadline.base().reacted
    };
    let (mut reached, own) = open();
    for foreign in [own.0 + 1, u64::MAX - 1, u64::MAX] {
        expect_same(elapse(&mut reached, TimerGeneration(foreign)), 0);
    }
    expect_same(elapse(&mut reached, own), 1);
    expect_same(elapse(&mut reached, own), 1);

    let (mut stopped, own) = open();
    let quit = behavior_core::delegate_transition(
        &mut stopped,
        EventLayer::Inner(User::new(CLIENT, Note::Quit)),
    )
    .unwrap_or_else(|never| match never {});
    assert_eq!(quit.become_, Step::Stop(Stopped));
    expect_same(elapse(&mut stopped, own), 0);
}

#[test]
fn a_named_alarm_and_the_wrappers_own_alarm_never_answer_for_each_other() {
    // The wrapper's alarm has no name, so only the inner actor can receive a named one. Both
    // generations are numbers, and here the numbers are made to collide.
    let batcher: Packer = Batcher::new(
        BatchLimits {
            max_items: count(4),
            max_pending: count(4),
            max_partitions: count(4),
            linger: Some(Duration::from_millis(5)),
        },
        Recipient::global(DOWNSTREAM),
    )
    .publish_lifecycle(Recipient::global(JOURNAL));
    let mut timed = ReceiveTimeout::new(batcher, Duration::from_secs(1), |_| {
        Actions::just(Step::Stop(Stopped))
    });
    drop(behavior_core::initialize(&mut timed).unwrap_or_else(|never| match never {}));
    let mut turn = |event| {
        let actions = behavior_core::delegate_transition(&mut timed, event)
            .unwrap_or_else(|never| match never {});
        (
            actions.sends.owned.into_requests(),
            actions.sends.inner.linger_timers.into_items(),
            actions.sends.inner.batches.into_items().len(),
            actions.become_,
        )
    };
    let (own, named, _, _) = turn(EventLayer::Inner(UserEvent::user(
        CLIENT,
        BatcherMessage::Add {
            partition: 0,
            item: 1,
            reply_to: Recipient::global(CLIENT),
        },
    )));
    let (own, named) = (only(own), only(named));
    assert_eq!(own.generation, named.generation);
    // A named alarm is no message, so it does not restart the silence either.
    let foreign = turn(EventLayer::Inner(BatcherEvent::LingerElapsed(
        TimerElapsed::new(TimerId(named.id.0 + 1), named.generation),
    )));
    assert_eq!(foreign, (Vec::new(), Vec::new(), 0, Step::Continue));
    let lingered = turn(EventLayer::Inner(BatcherEvent::LingerElapsed(
        TimerElapsed::new(named.id, named.generation),
    )));
    assert_eq!(lingered, (Vec::new(), Vec::new(), 1, Step::Continue));
    let silent = turn(EventLayer::Owned(OwnedTimerElapsed::new(own.generation)));
    assert_eq!(silent, (Vec::new(), Vec::new(), 0, Step::Stop(Stopped)));
}

// ---------------------------------------------------------------------------------------------
// Established termination monitor
// ---------------------------------------------------------------------------------------------

type Peer = MessageProtocol<BoundedAddr, u8>;
type Monitor = EstablishedTerminationMonitor<Clerk, Peer>;
type Report = EstablishedObservation<Peer>;

fn observed_peer() -> EstablishedRecipient<Peer> {
    MailboxSpace::mailbox(BoundedAddr(7), 1).0
}

fn note_termination(clerk: &mut Clerk, report: Report) -> ClerkActions {
    assert!(matches!(report, EstablishedObservation::Stopped { .. }));
    react(clerk)
}

/// Open a monitor and return the request it made.
fn monitor(id: u64) -> (Monitor, ObserveEstablished<Peer>) {
    let mut monitor = EstablishedTerminationMonitor::established(
        Clerk::default(),
        ObserveEstablished::new(ObservationId(id), observed_peer()),
        note_termination,
    );
    let initial = behavior_core::initialize(&mut monitor)
        .unwrap_or_else(|_| panic!("a clerk initializes without failure"));
    assert_eq!(monitor.observation(), TerminationObservation::Requested);
    (monitor, only(initial.sends.owned.into_requests()))
}

fn report(monitor: &mut Monitor, report: Report) -> Result<Step<Never, Stopped>, Report> {
    let before = monitor.observation();
    match behavior_core::delegate_transition(monitor, EventLayer::Owned(report)) {
        Ok(actions) => {
            assert_eq!(actions.sends.owned.len(), 0);
            Ok(actions.become_)
        }
        Err(TerminationMonitorError::UnexpectedReport {
            observation,
            report,
        }) => {
            assert_eq!(observation, before);
            assert_eq!(
                monitor.observation(),
                before,
                "a refused report moved state"
            );
            Err(report)
        }
        Err(TerminationMonitorError::Inner(never)) => match never {},
    }
}

fn accepted(monitor: &mut Monitor, input: Report) {
    expect_same(report(monitor, input).ok(), Some(Step::Continue));
}

fn returned(monitor: &mut Monitor, input: Report) -> Report {
    let Err(report) = report(monitor, input) else {
        panic!("the report does not belong to this phase");
    };
    report
}

fn termination(relationship: &ObservationRelationship<Peer>) -> Report {
    EstablishedObservation::stopped(relationship.clone(), Ok(Exit::Normal), Instant::now())
}

fn cancellation(monitor: &mut Monitor) -> CancelObservation<Peer> {
    monitor
        .take_cancellation()
        .expect("a running observation can be cancelled")
}

fn nothing_to_cancel(monitor: &mut Monitor) {
    let request = monitor.take_cancellation();
    assert!(request.is_none());
}

#[test]
fn a_monitor_refuses_every_report_of_an_observation_it_did_not_request() {
    let (mut monitor, request) = monitor(5);
    // The second foreign observation has the same number as the monitor's own.
    for foreign in [6, 5] {
        let authority = ObservationAuthority::issued(ObserveEstablished::new(
            ObservationId(foreign),
            observed_peer(),
        ));
        let relationship = authority.relationship().clone();
        drop(returned(&mut monitor, termination(&relationship)));
        let EstablishedObservation::Started { authority } =
            returned(&mut monitor, EstablishedObservation::started(authority))
        else {
            panic!("the refused authority returns to its owner");
        };
        assert!(*authority.relationship() == relationship);
        drop(returned(
            &mut monitor,
            EstablishedObservation::observe_rejected(
                ObserveEstablished::new(ObservationId(foreign), observed_peer()),
                ObservationRejection::IdAlreadyBound,
            ),
        ));
    }
    let own = ObservationAuthority::issued(request);
    let relationship = own.relationship().clone();
    accepted(&mut monitor, EstablishedObservation::started(own));
    for foreign in [6, 5] {
        let foreign = ObservationAuthority::issued(ObserveEstablished::new(
            ObservationId(foreign),
            observed_peer(),
        ));
        drop(returned(&mut monitor, termination(foreign.relationship())));
        drop(returned(
            &mut monitor,
            EstablishedObservation::started(foreign),
        ));
    }
    assert_eq!(monitor.base().reacted, 0);
    accepted(&mut monitor, termination(&relationship));
    assert_eq!(monitor.base().reacted, 1);
}

#[test]
fn a_termination_counts_once_and_only_after_the_observation_started() {
    let (mut monitor, request) = monitor(5);
    let authority = ObservationAuthority::issued(request);
    let relationship = authority.relationship().clone();
    drop(returned(&mut monitor, termination(&relationship)));
    assert_eq!(monitor.base().reacted, 0);
    accepted(&mut monitor, EstablishedObservation::started(authority));
    accepted(&mut monitor, termination(&relationship));
    for _ in 0..3 {
        drop(returned(&mut monitor, termination(&relationship)));
    }
    assert_eq!(monitor.base().reacted, 1);
    assert_eq!(monitor.observation(), TerminationObservation::Observed);
    nothing_to_cancel(&mut monitor);
}

#[test]
fn a_cancelled_observation_cannot_be_started_or_terminated_again() {
    let (mut monitor, request) = monitor(5);
    nothing_to_cancel(&mut monitor);
    let authority = ObservationAuthority::issued(request);
    let relationship = authority.relationship().clone();
    accepted(&mut monitor, EstablishedObservation::started(authority));
    // The cancellation returns the one authority, so a duplicate start can now be forged.
    let authority = cancellation(&mut monitor).into_authority();
    nothing_to_cancel(&mut monitor);
    let EstablishedObservation::Started { authority } =
        returned(&mut monitor, EstablishedObservation::started(authority))
    else {
        panic!("the refused authority returns to its owner");
    };
    accepted(
        &mut monitor,
        EstablishedObservation::cancelled(CancelObservation::new(authority)),
    );
    assert_eq!(monitor.observation(), TerminationObservation::Cancelled);
    drop(returned(&mut monitor, termination(&relationship)));
    assert_eq!(monitor.base().reacted, 0);
}

#[test]
fn a_termination_that_overtakes_its_cancellation_still_counts_once() {
    for terminations_first in [1, 0] {
        let (mut monitor, request) = monitor(5);
        let authority = ObservationAuthority::issued(request);
        let relationship = authority.relationship().clone();
        accepted(&mut monitor, EstablishedObservation::started(authority));
        let request = cancellation(&mut monitor);
        for _ in 0..terminations_first {
            accepted(&mut monitor, termination(&relationship));
        }
        // The peer is gone, so only a refused cancellation is lawful.
        let wrong = returned(
            &mut monitor,
            EstablishedObservation::cancel_rejected(request, ObservationRejection::IdAlreadyBound),
        );
        let EstablishedObservation::CancelRejected { request, .. } = wrong else {
            panic!("the refused cancellation returns to its owner");
        };
        accepted(
            &mut monitor,
            EstablishedObservation::cancel_rejected(request, ObservationRejection::NotObserved),
        );
        for _ in terminations_first..1 {
            accepted(&mut monitor, termination(&relationship));
        }
        drop(returned(&mut monitor, termination(&relationship)));
        assert_eq!(monitor.base().reacted, 1);
        assert_eq!(monitor.observation(), TerminationObservation::Observed);
        let (_, target) = monitor.into_parts();
        let Ok((request, reason)) = target.into_rejected_cancel() else {
            panic!("the refused cancellation stays recoverable");
        };
        assert!(*request.relationship() == relationship);
        assert_eq!(reason, ObservationRejection::NotObserved);
    }
}

#[test]
fn a_refused_observation_keeps_its_request_and_accepts_no_later_start() {
    let (mut monitor, request) = monitor(5);
    accepted(
        &mut monitor,
        EstablishedObservation::observe_rejected(request, ObservationRejection::IdAlreadyBound),
    );
    assert_eq!(
        monitor.observation(),
        TerminationObservation::Rejected {
            operation: ObservationOperation::Start,
            reason: ObservationRejection::IdAlreadyBound
        }
    );
    nothing_to_cancel(&mut monitor);
    let (_, target) = monitor.into_parts();
    let Ok((request, _)) = target.into_rejected_observe() else {
        panic!("the refused request stays recoverable");
    };
    assert_eq!(request.id(), ObservationId(5));
}

#[test]
fn an_actor_that_stops_before_its_observation_settles_leaves_nothing_unreleased() {
    let (mut monitor, request) = monitor(5);
    let stopped = behavior_core::delegate_transition(
        &mut monitor,
        EventLayer::Inner(User::new(CLIENT, Note::Quit)),
    )
    .unwrap_or_else(|_| panic!("a clerk quits without failure"));
    assert_eq!(stopped.become_, Step::Stop(Stopped));
    assert_eq!(stopped.sends.owned.len(), 0);
    assert_eq!(monitor.observation(), TerminationObservation::Requested);
    // The late start is still matched to its request, so the owner can cancel it.
    let authority = ObservationAuthority::issued(request);
    let relationship = authority.relationship().clone();
    accepted(&mut monitor, EstablishedObservation::started(authority));
    let request = cancellation(&mut monitor);
    assert!(*request.relationship() == relationship);
    accepted(&mut monitor, EstablishedObservation::cancelled(request));
    assert_eq!(monitor.base().reacted, 0);
}

// ---------------------------------------------------------------------------------------------
// Bounded stash
// ---------------------------------------------------------------------------------------------

/// What a parcel does once it is opened.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Contents {
    Plain,
    /// Advance the day, which ripens other parcels, even in the middle of a replay.
    Dawn,
    Quit,
    /// Release the shelf and stop on the very parcel that released it.
    LastDawn,
}

/// One affine message: it has no `Clone`, so a second copy cannot exist.
#[derive(Debug, Eq, PartialEq)]
struct Parcel {
    serial: u32,
    /// The first day on which the parcel may be opened.
    ripe: u32,
    contents: Contents,
}

/// An actor that opens parcels and remembers each one with its sender.
#[derive(Default)]
struct Porter {
    day: u32,
    opened: Vec<(u64, Parcel)>,
}

impl Protocol for Porter {
    type Addr = BoundedAddr;
    type Msg = Parcel;
}

impl BehaviorBase for Porter {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

type OpenedParcels = MessageProtocol<BoundedAddr, u32>;
type RefusedParcels = MessageProtocol<BoundedAddr, User<BoundedAddr, Parcel>>;
type Shelf = Stash<Porter, Recipient<RefusedParcels>>;

impl Behavior for Porter {
    type Protocol = Self;
    type Event = User<BoundedAddr, Parcel>;
    type Sends = Vec<Delivery<OpenedParcels>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let User { from, message } = event;
        let receipt = Delivery::new(Recipient::global(from), message.serial);
        let next = match message.contents {
            Contents::Plain => Step::Continue,
            Contents::Dawn => {
                self.day += 1;
                Step::Continue
            }
            Contents::Quit | Contents::LastDawn => Step::Stop(Stopped),
        };
        self.opened.push((from.0, message));
        Ok(Actions {
            sends: vec![receipt],
            ..Actions::just(next)
        })
    }
}

fn shelve(porter: &Porter, parcel: &Parcel) -> StashRoute {
    if parcel.ripe > porter.day {
        StashRoute::Stash
    } else {
        match parcel.contents {
            Contents::Dawn | Contents::LastDawn => StashRoute::Release,
            Contents::Plain | Contents::Quit => StashRoute::Deliver,
        }
    }
}

type Tag = (u64, u32, u32, Contents);

fn tag(from: u64, parcel: &Parcel) -> Tag {
    (from, parcel.serial, parcel.ripe, parcel.contents)
}

/// The shelf as a list of tags.
struct ShelfLedger {
    slots: usize,
    day: u32,
    held: Vec<Tag>,
}

impl ShelfLedger {
    fn open(&mut self, parcel: Tag, opened: &mut Vec<Tag>) -> Step<Never, Stopped> {
        opened.push(parcel);
        match parcel.3 {
            Contents::Plain => Step::Continue,
            Contents::Dawn => {
                self.day += 1;
                Step::Continue
            }
            Contents::Quit | Contents::LastDawn => Step::Stop(Stopped),
        }
    }

    /// Return the opened parcels, the refused parcel, and the actor's next step.
    fn receive(&mut self, parcel: Tag) -> (Vec<Tag>, Option<Tag>, Step<Never, Stopped>) {
        let mut opened = Vec::new();
        if parcel.2 > self.day {
            if self.held.len() == self.slots {
                return (opened, Some(parcel), Step::Continue);
            }
            self.held.push(parcel);
            return (opened, None, Step::Continue);
        }
        let mut next = self.open(parcel, &mut opened);
        if parcel.3 == Contents::Dawn {
            // Walk the shelf once. A parcel that is not ripe stays at its place.
            let mut position = 0;
            while next == Step::Continue && position < self.held.len() {
                if self.held[position].2 > self.day {
                    position += 1;
                } else {
                    let ripe = self.held.remove(position);
                    next = self.open(ripe, &mut opened);
                }
            }
        }
        (opened, None, next)
    }
}

fn shelf(slots: usize) -> Shelf {
    Stash::new(Porter::default(), slots, Recipient::global(REFUSED), shelve)
}

/// Deliver one parcel and return the serials opened and the parcel refused.
fn deliver(
    shelf: &mut Shelf,
    from: u64,
    parcel: Parcel,
) -> (Vec<(u64, u32)>, Vec<Tag>, Step<Never, Stopped>) {
    let actions =
        behavior_core::delegate_transition(shelf, UserEvent::user(BoundedAddr(from), parcel))
            .unwrap_or_else(|never| match never {});
    let opened = actions
        .sends
        .actor
        .iter()
        .map(|receipt| (receipt.to.address().0, receipt.message))
        .collect();
    let refused = actions
        .sends
        .refusals
        .iter()
        .map(|refusal| {
            assert_eq!(refusal.to.address(), REFUSED);
            tag(refusal.message.from.0, &refusal.message.message)
        })
        .collect();
    (opened, refused, actions.become_)
}

fn contents() -> impl Strategy<Value = Contents> {
    prop_oneof![
        6 => Just(Contents::Plain),
        4 => Just(Contents::Dawn),
        1 => Just(Contents::Quit),
        1 => Just(Contents::LastDawn),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1_024))]

    /// Every parcel is opened, refused or held, exactly once and with its own sender, also when
    /// a replay ripens, re-holds or stops in the middle of the shelf.
    #[test]
    fn a_full_shelf_loses_no_parcel(
        slots in 0_usize..6,
        parcels in vec((0_u64..3, 0_u32..5, contents()), 1..60),
    ) {
        let mut shelf = shelf(slots);
        drop(behavior_core::initialize(&mut shelf).unwrap_or_else(|never| match never {}));
        let mut ledger = ShelfLedger { slots, day: 0, held: Vec::new() };
        let (mut given, mut settled) = (Vec::new(), Vec::new());
        for (serial, (from, ripe, contents)) in (0..).zip(parcels) {
            let parcel = Parcel { serial, ripe, contents };
            let parcel_tag = tag(from, &parcel);
            given.push(parcel_tag);
            let (opened, refused, next) = ledger.receive(parcel_tag);
            let emitted = deliver(&mut shelf, from, parcel);
            let serials: Vec<_> = opened.iter().map(|opened| (opened.0, opened.1)).collect();
            prop_assert_eq!(&emitted.0, &serials);
            prop_assert_eq!(&emitted.1, &Vec::from_iter(refused));
            prop_assert_eq!(emitted.2, next);
            prop_assert_eq!(shelf.held(), ledger.held.len());
            settled.extend(opened);
            settled.extend(refused);
            if next == Step::Stop(Stopped) {
                break;
            }
        }
        let held: Vec<_> = shelf
            .take()
            .iter()
            .map(|user| tag(user.from.0, &user.message))
            .collect();
        prop_assert_eq!(&held, &ledger.held);
        prop_assert_eq!(shelf.held(), 0);
        settled.extend(held);
        settled.sort_by_key(|parcel| parcel.1);
        prop_assert_eq!(settled, given);
    }
}

#[test]
fn a_shelf_without_room_returns_each_parcel_to_the_refusal_route_and_still_serves() {
    let parcel = |serial, ripe, contents| Parcel {
        serial,
        ripe,
        contents,
    };
    let mut shelf = shelf(1);
    drop(behavior_core::initialize(&mut shelf).unwrap_or_else(|never| match never {}));
    expect_same(
        deliver(&mut shelf, 1, parcel(0, 1, Contents::Plain)),
        (Vec::new(), Vec::new(), Step::Continue),
    );
    for serial in 1..4 {
        expect_same(
            deliver(&mut shelf, 2, parcel(serial, 1, Contents::Plain)),
            (
                Vec::new(),
                vec![(2, serial, 1, Contents::Plain)],
                Step::Continue,
            ),
        );
        assert_eq!(shelf.held(), 1);
    }
    expect_same(
        deliver(&mut shelf, 3, parcel(4, 0, Contents::Dawn)),
        (vec![(3, 4), (1, 0)], Vec::new(), Step::Continue),
    );
}

#[test]
fn a_stop_in_the_middle_of_a_replay_keeps_reheld_parcels_before_unread_ones() {
    let mut shelf = shelf(8);
    drop(behavior_core::initialize(&mut shelf).unwrap_or_else(|never| match never {}));
    let parcels = [
        (1, 9, Contents::Plain),
        (2, 1, Contents::Plain),
        (3, 9, Contents::Quit),
        (4, 1, Contents::Quit),
        (5, 1, Contents::Plain),
        (6, 9, Contents::Plain),
    ];
    for (serial, ripe, contents) in parcels {
        drop(deliver(
            &mut shelf,
            serial.into(),
            Parcel {
                serial,
                ripe,
                contents,
            },
        ));
    }
    let dawn = Parcel {
        serial: 7,
        ripe: 0,
        contents: Contents::Dawn,
    };
    expect_same(
        deliver(&mut shelf, 7, dawn),
        (
            vec![(7, 7), (2, 2), (4, 4)],
            Vec::new(),
            Step::Stop(Stopped),
        ),
    );
    let held: Vec<_> = shelf
        .take()
        .iter()
        .map(|user| user.message.serial)
        .collect();
    assert_eq!(held, [1, 3, 5, 6]);
}

#[test]
fn a_releasing_parcel_that_stops_the_actor_replays_nothing() {
    let mut shelf = shelf(4);
    drop(behavior_core::initialize(&mut shelf).unwrap_or_else(|never| match never {}));
    let parcel = |serial, ripe, contents| Parcel {
        serial,
        ripe,
        contents,
    };
    drop(deliver(&mut shelf, 1, parcel(1, 2, Contents::Plain)));
    drop(deliver(&mut shelf, 2, parcel(2, 1, Contents::Dawn)));
    // Parcel 2 ripens parcel 1 after the replay passed it, so parcel 1 stays held although it
    // would be opened by the next release.
    expect_same(
        deliver(&mut shelf, 3, parcel(3, 0, Contents::Dawn)),
        (vec![(3, 3), (2, 2)], Vec::new(), Step::Continue),
    );
    expect_same(
        deliver(&mut shelf, 4, parcel(4, 0, Contents::LastDawn)),
        (vec![(4, 4)], Vec::new(), Step::Stop(Stopped)),
    );
    let held: Vec<_> = shelf
        .take()
        .iter()
        .map(|user| user.message.serial)
        .collect();
    assert_eq!(held, [1]);
}

// ---------------------------------------------------------------------------------------------
// Restart limit and restart release, through a pool of one worker
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ShopAddr(u64);

impl Address for ShopAddr {
    type Nonce = u64;
}

impl EndpointAddress for ShopAddr {
    type Established<P>
        = ShopAddr
    where
        P: Protocol<Addr = Self>;

    type Installed<B>
        = InstalledControl<B, ShopAddr>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(installed: &Self::Installed<B>) -> ShopAddr
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>,
    {
        *installed.endpoint()
    }

    fn address<P>(endpoint: &ShopAddr) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        *endpoint
    }
}

/// The one role of the pool.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct Bench;

struct Smith;

impl Protocol for Smith {
    type Addr = ShopAddr;
    type Msg = Assignment<u8>;
}

impl BehaviorBase for Smith {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for Smith {
    type Protocol = Self;
    type Event = User<ShopAddr, Assignment<u8>>;
    type Sends = InterpreterRequests<ReportToParent<Completion<u8>>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let result = *event.message.payload();
        Ok(Actions::cont().with_send(event.message.complete(result)))
    }
}

struct LitForge;

impl StartupPlan for LitForge {
    type Ready = ();
    type Rejection = Infallible;

    fn start(self) -> impl Future<Output = Result<(), Infallible>> + Send {
        ready(Ok(()))
    }
}

struct Apprentices;

impl WorkerSource<Bench, Smith, LitForge> for Apprentices {
    type WorkerRejection = Infallible;
    type SourceRejection = Infallible;
}

type ShopJournal = MessageProtocol<ShopAddr, PoolLifecycle<Bench>>;
type Shop = FifoPool<
    Bench,
    Smith,
    LitForge,
    Apprentices,
    Infallible,
    u8,
    u8,
    behavior_actors::composition::replies::MixedReplies,
    FailOnInterruption,
    Recipient<ShopJournal>,
>;

/// What the pool decided about one crash.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Recovery {
    /// Release the replacement in the same turn.
    Immediate {
        ordinal: u32,
    },
    Delayed {
        ordinal: u32,
        after: Duration,
    },
    Retired,
}

/// A pool whose only worker is crashed again and again.
struct Workshop {
    pool: Active<Shop>,
    opened: Instant,
    worker: CreationId,
}

fn completed<T>(future: impl Future<Output = T>) -> T {
    let mut future = pin!(future);
    let Poll::Ready(value) = future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("the test startup never waits");
    };
    value
}

fn smith(_: &Bench) -> WorkerSubmission<Smith, LitForge> {
    WorkerSubmission::with_startup(Smith, LitForge)
}

macro_rules! shop_turn {
    ($pool:expr, $event:expr) => {
        $pool
            .transition($event)
            .unwrap_or_else(|error| panic!("the pool refused a lawful input: {error}"))
    };
}

impl Workshop {
    fn new(limit: RestartLimit, delay: RestartRelease) -> Self {
        let initialized = queue::new(
            smith,
            OrderedRoles::new(Bench, Vec::new()).unwrap_or_else(|_| panic!("one role is unique")),
            queue::Config {
                startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid")),
                recovery: PoolRecovery::permanent(
                    Apprentices,
                    RecoveryPolicy {
                        limit,
                        delay,
                        failure: PoolFailureReaction::RetireRole,
                    },
                ),
                backlog: BacklogCapacity::new(1),
                dwell: None,
                interruption: FailOnInterruption,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::terminate(),
            },
        )
        .publish_lifecycle(Recipient::global(ShopAddr(1)))
        .replies_by_address()
        .build()
        .unwrap_or_else(|_| panic!("the infallible factory constructs the pool"))
        .initialize()
        .unwrap_or_else(|error| panic!("the pool initializes: {error}"));
        let creation = only(initialized.actions.creates.into_iter().collect());
        let mut shop = Self {
            pool: initialized.behavior,
            // Far enough from the clock's own origin that no window reaches past it.
            opened: Instant::now() + Duration::from_secs(1 << 32),
            worker: creation.id(),
        };
        expect_same(shop.start(creation), []);
        shop
    }

    /// Start one created worker and return the lifecycle of the turn that made it ready.
    fn start(&mut self, creation: CreateChild<ShopAddr, StopOnShutdown<Smith>>) -> Vec<ShopNotice> {
        let (id, _, kind) = creation.into_parts();
        self.worker = id;
        let established = ChildCreationOutcome::<StopOnShutdown<Smith>, ChildHead>::Established(
            CommittedChild::new(
                id,
                kind,
                EstablishedActor::issued(InstalledControl::new(ShopAddr(40 + id.get()))),
            ),
        );
        let created = shop_turn!(
            self.pool,
            FifoEvent::WorkerCreationsSettled(CreationsSettled::new(CreationSettlement::Settled(
                [SettledItem::Attempted(ItemSettlement::Accepted(
                    established
                ))]
                .into_iter()
                .collect()
            )))
        );
        let initialization = only(created.sends.worker_initializations.into_requests());
        let initialized = shop_turn!(
            self.pool,
            FifoEvent::WorkerInitialization(
                initialization.resolve(WorkerInitializationOutcome::ReadyForStartup)
            )
        );
        let startup = only(initialized.sends.worker_startups.into_requests());
        drop(shop_turn!(
            self.pool,
            FifoEvent::WorkerStartupReported(startup.started())
        ));
        let started = completed(startup.start(Instant::now));
        let ready = shop_turn!(self.pool, FifoEvent::WorkerStartupReported(started));
        shop_notices(ready.sends.lifecycle)
    }

    /// Crash the current worker, and run its replacement until it is ready.
    fn crash(&mut self, after: Duration) -> Recovery {
        let stopped = shop_turn!(
            self.pool,
            FifoEvent::WorkerStopped(ChildStopped::new(
                self.worker,
                Err(Crash::Failed),
                self.opened + after,
            ))
        );
        let (receipt, starting) = only(stopped.sends.worker_preparations.into_items()).start();
        drop(shop_turn!(
            self.pool,
            FifoEvent::WorkerPreparationStarted(SettledItem::Attempted(ItemSettlement::Accepted(
                receipt
            )))
        ));
        let ControlFlow::Break(prepared) = starting.accept(smith(&Bench)) else {
            panic!("one requested role completes its preparation");
        };
        let decided = shop_turn!(self.pool, FifoEvent::WorkerPreparationReturned(prepared));
        let ordinal = match only(shop_notices(decided.sends.lifecycle)) {
            ShopNotice::Admitted(ordinal) => ordinal,
            ShopNotice::Retired => {
                assert_eq!(decided.creates.len(), 0);
                assert_eq!(decided.sends.restart_schedules.len(), 0);
                return Recovery::Retired;
            }
            ShopNotice::Restarted(_) => panic!("a crash is not answered by a completed restart"),
        };
        let mut creations: Vec<_> = decided.creates.into_iter().collect();
        let recovery = match decided.sends.restart_schedules.into_items().pop() {
            None => Recovery::Immediate { ordinal },
            Some(schedule) => {
                assert_eq!(creations.len(), 0);
                creations = self.ring(schedule);
                Recovery::Delayed {
                    ordinal,
                    after: schedule.after,
                }
            }
        };
        expect_same(
            self.start(only(creations)),
            [ShopNotice::Restarted(ordinal)],
        );
        recovery
    }

    /// Accept one restart alarm and let it ring.
    fn ring(
        &mut self,
        schedule: ScheduleAfter,
    ) -> Vec<CreateChild<ShopAddr, StopOnShutdown<Smith>>> {
        let ScheduleAfter { id, generation, .. } = schedule;
        drop(shop_turn!(
            self.pool,
            FifoEvent::RestartScheduleSettled(SettledItem::Attempted(ItemSettlement::Accepted(
                TimerScheduled { id, generation }
            )))
        ));
        shop_turn!(
            self.pool,
            FifoEvent::RestartElapsed(TimerElapsed::new(id, generation))
        )
        .creates
        .into_iter()
        .collect()
    }
}

/// One lifecycle message of the pool, with its restart number.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ShopNotice {
    Admitted(u32),
    Restarted(u32),
    Retired,
}

fn shop_notices(lifecycle: Vec<Delivery<ShopJournal>>) -> Vec<ShopNotice> {
    lifecycle
        .into_iter()
        .map(|notice| match notice.message.event() {
            PoolLifecycleEvent::RestartAdmitted { recovery, .. } => {
                ShopNotice::Admitted(recovery.get())
            }
            PoolLifecycleEvent::Restarted { recovery, .. } => ShopNotice::Restarted(recovery.get()),
            PoolLifecycleEvent::RoleRetired { .. } => ShopNotice::Retired,
            PoolLifecycleEvent::BindingEvicted { .. } => {
                panic!("a shared queue has no bindings")
            }
        })
        .collect()
}

/// Every admitted crash, recounted from the beginning each time.
struct CrashLedger {
    maximum: u32,
    window: Duration,
    admitted: Vec<Duration>,
}

impl CrashLedger {
    fn crash(&mut self, at: Duration) -> Option<u32> {
        let charged = self.admitted.iter().copied().chain([at]).max()?;
        let counted = self
            .admitted
            .iter()
            .filter(|stamp| charged - **stamp <= self.window)
            .count();
        if u32::try_from(counted).ok()? >= self.maximum {
            return None;
        }
        self.admitted.push(charged);
        u32::try_from(self.admitted.len()).ok()
    }
}

proptest! {
    /// Stamps step across the window by single nanoseconds and sometimes run backwards.
    #[test]
    fn restarts_are_admitted_exactly_while_the_window_has_room(
        maximum in 0_u32..4,
        window in 0_u64..8,
        moves in vec(-3_i64..9, 1..24),
    ) {
        let window = Duration::from_nanos(window);
        let mut shop = Workshop::new(RestartLimit::new(maximum, window), RestartRelease::immediate());
        let mut ledger = CrashLedger { maximum, window, admitted: Vec::new() };
        let mut moment = 1_000_i64;
        for moved in moves {
            moment += moved;
            let at = Duration::from_nanos(moment.unsigned_abs());
            let expected = ledger
                .crash(at)
                .map_or(Recovery::Retired, |ordinal| Recovery::Immediate { ordinal });
            expect_same(shop.crash(at), expected);
            if expected == Recovery::Retired {
                break;
            }
        }
    }
}

#[test]
fn a_restart_counts_through_the_last_nanosecond_of_its_window() {
    let window = Duration::from_secs(10);
    let first = Duration::from_secs(100);
    for (second, expected) in [
        (first + window - NANOSECOND, Recovery::Retired),
        (first + window, Recovery::Retired),
        (
            first + window + NANOSECOND,
            Recovery::Immediate { ordinal: 2 },
        ),
    ] {
        let mut shop = Workshop::new(RestartLimit::new(1, window), RestartRelease::immediate());
        expect_same(shop.crash(first), Recovery::Immediate { ordinal: 1 });
        expect_same(shop.crash(second), expected);
    }
}

#[test]
fn a_window_longer_than_the_clock_never_expires_a_restart() {
    let mut shop = Workshop::new(
        RestartLimit::new(2, Duration::MAX),
        RestartRelease::immediate(),
    );
    expect_same(
        shop.crash(Duration::ZERO),
        Recovery::Immediate { ordinal: 1 },
    );
    let years = Duration::from_secs(1 << 33);
    expect_same(shop.crash(years), Recovery::Immediate { ordinal: 2 });
    expect_same(shop.crash(years * 2), Recovery::Retired);
}

fn release(made: Result<RestartRelease, RestartReleaseError>) -> RestartRelease {
    made.unwrap_or_else(|error| panic!("the test release is valid: {error}"))
}

/// The delays of consecutive restarts, ending early if the role retires.
fn delays(release: RestartRelease, restarts: usize) -> Vec<Duration> {
    let mut shop = Workshop::new(RestartLimit::new(u32::MAX, Duration::ZERO), release);
    (1..)
        .take(restarts)
        .map_while(|expected| match shop.crash(Duration::from_secs(expected)) {
            Recovery::Delayed { ordinal, after } => {
                assert_eq!(u64::from(ordinal), expected);
                Some(after)
            }
            Recovery::Retired => None,
            Recovery::Immediate { .. } => panic!("a positive delay is never skipped"),
        })
        .collect()
}

#[test]
fn restart_delays_follow_their_curve_up_to_the_exact_maximum() {
    let milliseconds =
        |values: &[u64]| -> Vec<_> { values.iter().copied().map(Duration::from_millis).collect() };
    let initial = Duration::from_millis(10);
    assert_eq!(
        delays(release(RestartRelease::constant(initial)), 4),
        milliseconds(&[10, 10, 10, 10])
    );
    assert_eq!(
        delays(
            release(RestartRelease::linear(initial, Duration::from_millis(35))),
            5
        ),
        milliseconds(&[10, 20, 30, 35, 35])
    );
    assert_eq!(
        delays(
            release(RestartRelease::exponential(
                initial,
                Duration::from_millis(75)
            )),
            5
        ),
        milliseconds(&[10, 20, 40, 75, 75])
    );
}

#[test]
fn restart_delays_meet_the_longest_duration_without_wrapping() {
    // The longest duration is odd in nanoseconds, so twice this half is one less than it.
    let half = Duration::MAX / 2;
    let double = Duration::MAX - NANOSECOND;
    assert_eq!(half + half, double);
    // A linear delay that cannot be represented refuses the restart.
    assert_eq!(
        delays(release(RestartRelease::linear(half, Duration::MAX)), 3),
        [half, double]
    );
    let above = half + NANOSECOND;
    assert_eq!(
        delays(release(RestartRelease::linear(above, Duration::MAX)), 3),
        [above]
    );
    // An exponential one stays at its maximum instead.
    assert_eq!(
        delays(release(RestartRelease::exponential(half, Duration::MAX)), 3),
        [half, double, Duration::MAX]
    );
    assert_eq!(
        delays(
            release(RestartRelease::exponential(above, Duration::MAX)),
            2
        ),
        [above, Duration::MAX]
    );
}

#[test]
fn an_exponential_delay_keeps_its_maximum_after_its_factor_overflows() {
    // The 129th restart would double one nanosecond 128 times.
    let maximum = Duration::from_secs(60);
    let delays = delays(
        release(RestartRelease::exponential(NANOSECOND, maximum)),
        131,
    );
    assert_eq!(delays.len(), 131);
    for (restart, delay) in delays.iter().enumerate() {
        let exact = u32::try_from(restart)
            .ok()
            .and_then(|doublings| 1_u64.checked_shl(doublings))
            .map_or(maximum, |nanoseconds| {
                Duration::from_nanos(nanoseconds).min(maximum)
            });
        assert_eq!(*delay, exact, "restart {}", restart + 1);
    }
}

#[test]
fn releases_without_a_positive_or_reachable_delay_cannot_be_made() {
    let second = Duration::from_secs(1);
    let refused = [
        (
            RestartRelease::constant(Duration::ZERO),
            RestartReleaseError::ZeroDelay,
        ),
        (
            RestartRelease::linear(Duration::ZERO, second),
            RestartReleaseError::ZeroDelay,
        ),
        (
            RestartRelease::exponential(Duration::ZERO, second),
            RestartReleaseError::ZeroDelay,
        ),
        (
            RestartRelease::linear(second, second - NANOSECOND),
            RestartReleaseError::MaximumBelowInitial,
        ),
        (
            RestartRelease::exponential(second, second - NANOSECOND),
            RestartReleaseError::MaximumBelowInitial,
        ),
    ];
    for (made, error) in refused {
        assert_eq!(made.err(), Some(error));
    }
}
