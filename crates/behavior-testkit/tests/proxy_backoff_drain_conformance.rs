//! Independent conformance suite for one-stage worker readiness, restart admission and release,
//! actor-graph drain deadlines, and the policy values that applications construct directly.
//!
//! Every expectation is computed from the published contract by a model that shares no code and
//! no representation with the production transitions:
//!
//! - [`StampLedger`] is a flat list of charged nanosecond stamps. It has no deque, no partition
//!   point, and no budget value.
//! - [`release_delay`] is repeated addition and repeated doubling over the recovery ordinal.
//! - [`PaceModel`] keeps one due time per lane and decides admission from it alone.
//! - [`NameWatch`] derives the lowest unoccupied timer name from whoever holds a live timer.
//! - [`Stand`] answers what a stable proxy owes from independent records of what was asked,
//!   born, answered, stopped, and returned for each worker. It has no state sum.
//! - [`Yard`] counts the starts a pool may have in flight from the initializations still owed.
//!
//! The hosts in this file are the only interpreters. Each one returns exactly what the runtime
//! contract lets an interpreter return, and each keeps every request that it has not answered.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::convert::Infallible;
use std::mem;
use std::num::{NonZeroU32, NonZeroUsize};
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use behavior_actors::diagnostic::{DiagnosticAction, DiagnosticDisposition};
use behavior_actors::pool::queue::{self, FifoCommand, FifoEvent, FifoPool};
use behavior_actors::pool::router::{self, BindingCapacity, KeyedCommand, KeyedPool};
use behavior_actors::pool::{
    Assignment, BacklogCapacity, Completion, FailOnInterruption, PoolFailureReaction, PoolRecovery,
    RecoveryPolicy,
};
use behavior_actors::proxy::{
    InitialWorkerOutcome, ProxyControl, ProxyControlAdmission, ProxyDiagnostic, ProxyDrain,
    ProxyInputResult, ProxyOperation, ProxyOutcome, ProxyPhase, ReplacementOutcome, StableProxy,
    WorkerStartResult,
};
use behavior_actors::supervisor::directory::EntryCapacity;
use behavior_actors::supervisor::roster::{
    self, EstablishedRoster, FailureReaction, FixedCommand, FixedDiagnostic, FixedSupervisor,
    FixedSupervisorEvent, Recovery,
};
use behavior_actors::worker::{
    InitializationAttempt, InitializeWorker, OrderedRoles, PrepareWorkers, RestartLimit,
    RestartRelease, RestartReleaseError, RestartWindowVerdict, SlidingRestartWindow, StartupLimit,
    WorkerAttempt, WorkerInitializationFailure, WorkerInitializationOutcome,
    WorkerInitializationReport, WorkerPreparation, WorkerSource, WorkerSubmission,
};
use behavior_actors::{
    Activate as _, Active, ActorDrainPolicy, BreakerAttempt, BreakerConfigError, BreakerError,
    BreakerMessage, BreakerOutcome, BreakerPolicy, BreakerReport, ChildStopped, CircuitBreaker,
    EstablishedShutdownResolved, Exit, PartitionedBreakerMessage, PartitionedCircuitBreaker,
    RateLimiter, RateLimiterMessage, RateLimiterOutcome, RatePolicy, RateTracker,
    STANDARD_ATTEMPT_LEASE, ScheduleAfter, ShutdownId, ShutdownRejection, StopOnShutdown,
    TimerElapsed, TimerGeneration, TimerId, TimerScheduled, WorkerCreationRejection, ZeroCapacity,
};
use behavior_core::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase, ChildCreationOutcome,
    ChildInputReason, ChildNamespaceExhausted, ChildReport, CommittedChild, CreateChild,
    CreationId, CreationKind, CreationSequence, CreationSettlement, CreationsSettled,
    EndpointAddress, EstablishedActor, EstablishedRecipient, Here, InterpretationProgress,
    InterpreterRequests, ItemSettlement, MailAddr, MessageProtocol, Never, NoBirths, NoSends,
    Protocol, Recipient, ReportToParent, SettledItem, Step, User,
};
use proptest::prelude::*;

// ---------------------------------------------------------------------------------------------
// Shared vocabulary
// ---------------------------------------------------------------------------------------------

/// Exactly one value, or a panic that says how many there were.
fn sole<Item>(items: impl IntoIterator<Item = Item>) -> Item {
    let mut items = items.into_iter();
    let first = items.next();
    let surplus = items.count();
    assert_eq!(surplus, 0, "exactly one value was expected");
    first.expect("exactly one value was expected, got none")
}

fn positive(count: usize) -> NonZeroUsize {
    NonZeroUsize::new(count).expect("a positive count")
}

fn times(count: u32) -> NonZeroU32 {
    NonZeroU32::new(count).expect("a positive count")
}

/// A test epoch far enough from the clock's origin that earlier stamps exist.
fn epoch() -> Instant {
    Instant::now() + Duration::from_secs(86_400)
}

fn nanos(count: u64) -> Duration {
    Duration::from_nanos(count)
}

/// Generated cases leave no regression file beside this suite.
fn unpersisted() -> ProptestConfig {
    ProptestConfig {
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

// ---------------------------------------------------------------------------------------------
// Restart limit: the sliding window against a flat ledger of stamps
// ---------------------------------------------------------------------------------------------

/// Every charged replacement as a nanosecond offset from the test epoch.
#[derive(Clone, Debug, Default)]
struct StampLedger {
    charged: Vec<u128>,
}

impl StampLedger {
    /// A replacement is charged no earlier than the latest charge. It is admitted when the
    /// charges still inside the inclusive window, plus itself, do not exceed the allowance.
    fn judge(&mut self, allowance: u32, window: Duration, stamp: u128) -> RestartWindowVerdict {
        let charged_at = self
            .charged
            .iter()
            .copied()
            .max()
            .map_or(stamp, |latest| latest.max(stamp));
        let inside: Vec<u128> = self
            .charged
            .iter()
            .copied()
            .filter(|earlier| {
                earlier
                    .checked_add(window.as_nanos())
                    .expect("test stamps stay representable")
                    >= charged_at
            })
            .collect();
        let occupied = u128::try_from(inside.len()).expect("a short ledger");
        if occupied + 1 > u128::from(allowance) {
            return RestartWindowVerdict::Exceeded;
        }
        self.charged = inside;
        self.charged.push(charged_at);
        RestartWindowVerdict::WithinLimit
    }

    fn clear(&mut self) {
        self.charged.clear();
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WindowStep {
    Record(u64),
    Reset,
}

/// Replay one script through the production window and the ledger, comparing every verdict.
fn replay_window(allowance: u32, window: Duration, script: &[WindowStep]) {
    let limit = RestartLimit::new(allowance, window);
    let opened = epoch();
    let mut subject = SlidingRestartWindow::new(limit);
    let mut ledger = StampLedger::default();
    for (position, step) in script.iter().enumerate() {
        match *step {
            WindowStep::Record(offset) => {
                let observed = subject.record(opened + nanos(offset));
                let expected = ledger.judge(allowance, window, u128::from(offset));
                assert_eq!(
                    observed, expected,
                    "step {position} of {script:?} with {allowance} per {window:?}"
                );
            }
            WindowStep::Reset => {
                subject.reset();
                ledger.clear();
            }
        }
        assert_eq!(subject.limit(), limit);
    }
}

const EDGE_WINDOW: Duration = Duration::from_nanos(10);
const EDGE_STEPS: [WindowStep; 9] = [
    WindowStep::Record(0),
    WindowStep::Record(1),
    WindowStep::Record(9),
    WindowStep::Record(10),
    WindowStep::Record(11),
    WindowStep::Record(20),
    WindowStep::Record(21),
    WindowStep::Record(32),
    WindowStep::Reset,
];

/// Every script of five steps over stamps on, just inside, and just outside the window edge,
/// in every order, including stamps that run backward and stamps that repeat.
#[test]
fn the_sliding_window_agrees_with_the_ledger_on_every_short_script() {
    let choices = EDGE_STEPS.len();
    let scripts = choices.pow(5);
    for allowance in [0, 1, 2, 3] {
        for serial in 0..scripts {
            let mut script = [WindowStep::Reset; 5];
            let mut rest = serial;
            for step in &mut script {
                *step = EDGE_STEPS[rest % choices];
                rest /= choices;
            }
            replay_window(allowance, EDGE_WINDOW, &script);
        }
    }
}

/// A charge made at `t` still counts at exactly `t + window` and no longer at one nanosecond
/// more.
#[test]
fn the_window_edge_is_inclusive_to_the_nanosecond() {
    for window in [
        nanos(1),
        nanos(10),
        Duration::from_secs(5),
        nanos(u64::MAX / 4),
    ] {
        let opened = epoch();
        let mut on_edge = SlidingRestartWindow::new(RestartLimit::new(1, window));
        let first = on_edge.record(opened);
        let second = on_edge.record(opened + window);
        assert_eq!(
            (first, second),
            (
                RestartWindowVerdict::WithinLimit,
                RestartWindowVerdict::Exceeded
            ),
            "a charge is still inside at exactly {window:?}"
        );
        // The refusal left no charge: the next nanosecond is judged against the first charge.
        let after_edge = on_edge.record(opened + window + nanos(1));
        assert_eq!(after_edge, RestartWindowVerdict::WithinLimit);

        let mut past_edge = SlidingRestartWindow::new(RestartLimit::new(1, window));
        let first = past_edge.record(opened);
        let second = past_edge.record(opened + window + nanos(1));
        assert_eq!(
            (first, second),
            (
                RestartWindowVerdict::WithinLimit,
                RestartWindowVerdict::WithinLimit
            ),
            "a charge has left one nanosecond after {window:?}"
        );
    }
}

/// A zero window only counts charges of the same instant, and the longest window never forgets.
#[test]
fn the_shortest_and_longest_windows_are_exact() {
    let opened = epoch();
    let mut instant_only = SlidingRestartWindow::new(RestartLimit::new(2, Duration::ZERO));
    let verdicts = [
        instant_only.record(opened),
        instant_only.record(opened),
        instant_only.record(opened),
        instant_only.record(opened + nanos(1)),
        instant_only.record(opened + nanos(1)),
        instant_only.record(opened + nanos(1)),
    ];
    assert_eq!(
        verdicts,
        [
            RestartWindowVerdict::WithinLimit,
            RestartWindowVerdict::WithinLimit,
            RestartWindowVerdict::Exceeded,
            RestartWindowVerdict::WithinLimit,
            RestartWindowVerdict::WithinLimit,
            RestartWindowVerdict::Exceeded,
        ]
    );

    let mut unforgetting = SlidingRestartWindow::new(RestartLimit::new(2, Duration::MAX));
    let verdicts = [
        unforgetting.record(opened),
        unforgetting.record(opened + Duration::from_secs(1_000_000_000)),
        unforgetting.record(opened + Duration::from_secs(2_000_000_000)),
    ];
    assert_eq!(
        verdicts,
        [
            RestartWindowVerdict::WithinLimit,
            RestartWindowVerdict::WithinLimit,
            RestartWindowVerdict::Exceeded,
        ]
    );
}

/// A stamp older than the latest charge is charged at that latest charge, so it can neither
/// slip under the window nor reopen it.
#[test]
fn a_backward_stamp_is_charged_at_the_latest_charge() {
    let opened = epoch();
    let window = nanos(10);
    let mut subject = SlidingRestartWindow::new(RestartLimit::new(2, window));
    let late = subject.record(opened + nanos(100));
    // Ninety nanoseconds earlier lies far outside the window of the first charge. Clamped to
    // that charge it is the second of two.
    let backward = subject.record(opened + nanos(10));
    let crowded = subject.record(opened + nanos(110));
    let released = subject.record(opened + nanos(111));
    assert_eq!(
        [late, backward, crowded, released],
        [
            RestartWindowVerdict::WithinLimit,
            RestartWindowVerdict::WithinLimit,
            RestartWindowVerdict::Exceeded,
            RestartWindowVerdict::WithinLimit,
        ]
    );
}

/// `reset` forgets every charge, including the stamp that later ones are clamped to, and keeps
/// the limit.
#[test]
fn reset_forgets_every_charge_and_keeps_the_limit() {
    let opened = epoch();
    let limit = RestartLimit::new(1, Duration::from_secs(60));
    let mut subject = SlidingRestartWindow::new(limit);
    let first = subject.record(opened + nanos(500));
    let refused = subject.record(opened + nanos(501));
    subject.reset();
    assert_eq!(subject.limit(), limit);
    assert_eq!(subject, SlidingRestartWindow::new(limit));
    // No charge remains to clamp to: an earlier stamp is charged where it says.
    let earlier = subject.record(opened);
    let within = subject.record(opened + nanos(1));
    assert_eq!(
        [first, refused, earlier, within],
        [
            RestartWindowVerdict::WithinLimit,
            RestartWindowVerdict::Exceeded,
            RestartWindowVerdict::WithinLimit,
            RestartWindowVerdict::Exceeded,
        ]
    );
}

fn window_steps(reach: u64) -> impl Strategy<Value = Vec<WindowStep>> {
    let step = prop_oneof![
        8 => (0..=reach).prop_map(WindowStep::Record),
        1 => Just(WindowStep::Reset),
    ];
    prop::collection::vec(step, 0..40)
}

proptest! {
    #![proptest_config(unpersisted())]
    /// Longer scripts, with allowances and windows that include both ends of their ranges.
    #[test]
    fn the_sliding_window_agrees_with_the_ledger_on_generated_scripts(
        allowance in prop_oneof![Just(0_u32), Just(1), Just(2), 3_u32..6, Just(u32::MAX - 1), Just(u32::MAX)],
        window in prop_oneof![
            Just(Duration::ZERO),
            Just(nanos(1)),
            Just(nanos(7)),
            Just(nanos(64)),
            Just(Duration::MAX),
        ],
        script in window_steps(200),
    ) {
        replay_window(allowance, window, &script);
    }
}

/// The scaled allowance in arithmetic that cannot overflow.
///
/// A multiple counts roles, and a count that a `u32` cannot hold is refused before it is
/// multiplied. That refusal is visible only for a zero allowance, whose product would fit.
fn scaled_allowance(maximum: u32, multiple: usize) -> Option<u32> {
    let multiple = u32::try_from(multiple)
        .ok()
        .filter(|multiple| *multiple > 0)?;
    u32::try_from(u64::from(maximum) * u64::from(multiple)).ok()
}

#[test]
fn restart_limit_reports_what_it_was_built_from() {
    assert_eq!(
        RestartLimit::DEFAULT,
        RestartLimit::new(3, Duration::from_secs(5))
    );
    assert_eq!(RestartLimit::default(), RestartLimit::DEFAULT);
    assert_eq!(RestartLimit::DEFAULT.max_restarts(), 3);
    assert_eq!(RestartLimit::DEFAULT.window(), Duration::from_secs(5));
    for (maximum, window) in [
        (0, Duration::ZERO),
        (1, nanos(1)),
        (u32::MAX - 1, Duration::from_secs(9)),
        (u32::MAX, Duration::MAX),
    ] {
        let limit = RestartLimit::new(maximum, window);
        assert_eq!((limit.max_restarts(), limit.window()), (maximum, window));
    }
}

#[test]
fn restart_limit_scales_exactly_up_to_the_last_representable_allowance() {
    let window = Duration::from_secs(7);
    let widest = usize::try_from(u32::MAX).expect("the platform holds a u32 in a usize");
    let half = widest / 2 + 1;
    let cases: [(u32, usize); 16] = [
        (0, 0),
        (0, 1),
        (0, widest),
        (1, 0),
        (1, 1),
        (1, widest - 1),
        (1, widest),
        (2, half - 1),
        (2, half),
        (3, 5),
        (u32::MAX - 1, 1),
        (u32::MAX, 1),
        (u32::MAX, 2),
        (u32::MAX, widest),
        (65_536, 65_535),
        (65_536, 65_536),
    ];
    for (maximum, multiple) in cases {
        let scaled = RestartLimit::new(maximum, window).checked_scale(multiple);
        let expected =
            scaled_allowance(maximum, multiple).map(|scaled| RestartLimit::new(scaled, window));
        assert_eq!(scaled, expected, "{maximum} scaled by {multiple}");
    }
    // One role more than a `u32` can count is refused whatever the allowance is.
    if let Some(beyond) = widest.checked_add(1) {
        for maximum in [0, 1, u32::MAX] {
            let scaled = RestartLimit::new(maximum, window).checked_scale(beyond);
            assert_eq!(scaled, None);
            let scaled = RestartLimit::new(maximum, window).checked_scale(usize::MAX);
            assert_eq!(scaled, None);
        }
    }
}

proptest! {
    #![proptest_config(unpersisted())]
    #[test]
    fn restart_limit_scaling_matches_wide_arithmetic(
        maximum in prop_oneof![Just(0_u32), Just(1), Just(u32::MAX - 1), Just(u32::MAX), any::<u32>()],
        multiple in prop_oneof![Just(0_usize), Just(1), Just(usize::MAX - 1), Just(usize::MAX), 0_usize..70_000, any::<usize>()],
        window in prop_oneof![Just(Duration::ZERO), Just(Duration::MAX), (1_u64..1_000_000).prop_map(nanos)],
    ) {
        let scaled = RestartLimit::new(maximum, window).checked_scale(multiple);
        let expected =
            scaled_allowance(maximum, multiple).map(|scaled| RestartLimit::new(scaled, window));
        prop_assert_eq!(scaled, expected);
    }
}

#[test]
fn restart_release_refuses_exactly_the_delays_it_cannot_honor() {
    let second = Duration::from_secs(1);
    assert_eq!(RestartRelease::default(), RestartRelease::immediate());
    assert_eq!(
        RestartRelease::constant(Duration::ZERO),
        Err(RestartReleaseError::ZeroDelay)
    );
    assert!(RestartRelease::constant(nanos(1)).is_ok());
    assert!(RestartRelease::constant(Duration::MAX).is_ok());
    type Growth = fn(Duration, Duration) -> Result<RestartRelease, RestartReleaseError>;
    let growths: [Growth; 2] = [RestartRelease::linear, RestartRelease::exponential];
    for growth in growths {
        assert_eq!(
            growth(Duration::ZERO, second),
            Err(RestartReleaseError::ZeroDelay)
        );
        // A zero initial delay is reported before its relation to the maximum.
        assert_eq!(
            growth(Duration::ZERO, Duration::ZERO),
            Err(RestartReleaseError::ZeroDelay)
        );
        assert_eq!(
            growth(second, second - nanos(1)),
            Err(RestartReleaseError::MaximumBelowInitial)
        );
        assert_eq!(
            growth(second, Duration::ZERO),
            Err(RestartReleaseError::MaximumBelowInitial)
        );
        assert!(growth(second, second).is_ok());
        assert!(growth(nanos(1), Duration::MAX).is_ok());
        assert!(growth(Duration::MAX, Duration::MAX).is_ok());
    }
    let linear = RestartRelease::linear(second, second + second);
    let exponential = RestartRelease::exponential(second, second + second);
    assert_ne!(linear, exponential);
    assert_ne!(linear, Ok(RestartRelease::immediate()));
    assert_ne!(RestartRelease::constant(second), linear);
}

// ---------------------------------------------------------------------------------------------
// Capacities, timer names, and the drain policy as values
// ---------------------------------------------------------------------------------------------

const SOLE_STARTUP: StartupLimit = StartupLimit::from_non_zero(NonZeroUsize::MIN);
const NO_STARTUP: Result<StartupLimit, ZeroCapacity> = StartupLimit::new(0);
const SOLE_ENTRY: EntryCapacity = EntryCapacity::from_non_zero(NonZeroUsize::MIN);
const NO_ENTRY: Result<EntryCapacity, ZeroCapacity> = EntryCapacity::new(0);
const SOLE_BINDING: BindingCapacity = BindingCapacity::from_non_zero(NonZeroUsize::MIN);
const NO_BINDING: Result<BindingCapacity, ZeroCapacity> = BindingCapacity::new(0);
const NO_BACKLOG: BacklogCapacity = BacklogCapacity::new(0);
const WIDEST_BACKLOG: usize = BacklogCapacity::new(usize::MAX).get();
const LATEST_TIMER: u64 = TimerId(u64::MAX).get();
const LATEST_GENERATION: u64 = TimerGeneration(u64::MAX).get();
const STOP_THE_POOL: PoolRecovery<Depot> = PoolRecovery::temporary(PoolFailureReaction::StopPool);

/// A worker source that is a real type and is never consulted by a temporary recovery.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Depot;

#[test]
fn capacities_report_the_count_they_were_built_from() {
    assert_eq!(NO_STARTUP, Err(ZeroCapacity));
    assert_eq!(NO_ENTRY, Err(ZeroCapacity));
    assert_eq!(NO_BINDING, Err(ZeroCapacity));
    assert_eq!(SOLE_STARTUP.maximum(), 1);
    assert_eq!(SOLE_ENTRY.maximum(), 1);
    assert_eq!(SOLE_BINDING.maximum(), 1);
    for count in [1, 2, 1_024, usize::MAX - 1, usize::MAX] {
        let exact = positive(count);

        let startup = StartupLimit::new(count).expect("a positive startup limit");
        assert_eq!(startup, StartupLimit::from_non_zero(exact));
        assert_eq!((startup.get(), startup.maximum()), (exact, count));

        let entries = EntryCapacity::new(count).expect("a positive entry capacity");
        assert_eq!(entries, EntryCapacity::from_non_zero(exact));
        assert_eq!((entries.get(), entries.maximum()), (exact, count));

        let bindings = BindingCapacity::new(count).expect("a positive binding capacity");
        assert_eq!(bindings, BindingCapacity::from_non_zero(exact));
        assert_eq!((bindings.get(), bindings.maximum()), (exact, count));
        assert_eq!(bindings.retention(), BindingCapacity::DEFAULT.retention());
    }
    assert_eq!(BindingCapacity::DEFAULT.maximum(), 1_024);
    assert_eq!(BindingCapacity::default(), BindingCapacity::DEFAULT);
    assert_eq!(
        BindingCapacity::DEFAULT,
        BindingCapacity::from_non_zero(positive(1_024))
    );

    assert_eq!((NO_BACKLOG.get(), NO_BACKLOG.maximum()), (0, 0));
    assert_eq!(WIDEST_BACKLOG, usize::MAX);
    for count in [0, 1, 7, usize::MAX] {
        let backlog = BacklogCapacity::new(count);
        assert_eq!((backlog.get(), backlog.maximum()), (count, count));
    }
}

#[test]
fn timer_names_and_generations_order_as_their_numbers() {
    assert_eq!(
        (TimerId::ZERO, TimerId::default()),
        (TimerId(0), TimerId(0))
    );
    assert_eq!(
        (TimerGeneration::ZERO, TimerGeneration::default()),
        (TimerGeneration(0), TimerGeneration(0))
    );
    assert_eq!((LATEST_TIMER, LATEST_GENERATION), (u64::MAX, u64::MAX));
    let numbers = [0, 1, 2, 41, (1 << 63) - 1, 1 << 63, u64::MAX - 1, u64::MAX];
    for left in numbers {
        assert_eq!(TimerId(left).get(), left);
        assert_eq!(TimerGeneration(left).get(), left);
        assert_eq!(u64::from(TimerId::from(left)), left);
        assert_eq!(u64::from(TimerGeneration::from(left)), left);
        for right in numbers {
            assert_eq!(TimerId(left).cmp(&TimerId(right)), left.cmp(&right));
            assert_eq!(
                TimerGeneration(left).cmp(&TimerGeneration(right)),
                left.cmp(&right)
            );
            assert_eq!(
                TimerId(left).partial_cmp(&TimerId(right)),
                Some(left.cmp(&right))
            );
        }
    }
    // An ordered set of names yields them from the lowest up, which is what a pool of released
    // names relies on.
    let released: BTreeSet<TimerId> = numbers.iter().rev().copied().map(TimerId).collect();
    let ascending: Vec<u64> = released.iter().map(|name| name.get()).collect();
    assert_eq!(ascending, numbers);
    let generations: BTreeSet<TimerGeneration> =
        numbers.iter().rev().copied().map(TimerGeneration).collect();
    let ascending: Vec<u64> = generations
        .iter()
        .map(|generation| generation.get())
        .collect();
    assert_eq!(ascending, numbers);
}

#[test]
fn the_default_drain_waits_for_the_actor_graph() {
    assert_eq!(
        ActorDrainPolicy::default(),
        ActorDrainPolicy::WaitForActorGraph
    );
    assert_eq!(
        behavior_actors::lifecycle::ActorDrainPolicy::default(),
        ActorDrainPolicy::WaitForActorGraph
    );
    let bounded = ActorDrainPolicy::RetireActorGraphAfter {
        deadline: Duration::from_secs(2),
    };
    assert_ne!(bounded, ActorDrainPolicy::default());
}

#[test]
fn a_temporary_pool_recovery_names_any_source_and_keeps_only_its_reaction() {
    assert_eq!(
        STOP_THE_POOL,
        PoolRecovery::Temporary {
            failure: PoolFailureReaction::StopPool
        }
    );
    for failure in [
        PoolFailureReaction::RetireRole,
        PoolFailureReaction::StopPool,
    ] {
        let temporary = PoolRecovery::<Depot>::temporary(failure);
        assert_eq!(temporary, PoolRecovery::Temporary { failure });
        let policy = RecoveryPolicy {
            limit: RestartLimit::DEFAULT,
            delay: RestartRelease::default(),
            failure,
        };
        assert_ne!(temporary, PoolRecovery::permanent(Depot, policy));
        assert_ne!(temporary, PoolRecovery::transient(Depot, policy));
        assert_eq!(
            PoolRecovery::permanent(Depot, policy),
            PoolRecovery::Permanent {
                source: Depot,
                limit: RestartLimit::DEFAULT,
                release: RestartRelease::immediate(),
                failure,
            }
        );
        assert_eq!(
            PoolRecovery::transient(Depot, policy),
            PoolRecovery::Transient {
                source: Depot,
                limit: RestartLimit::DEFAULT,
                release: RestartRelease::immediate(),
                failure,
            }
        );
    }
}

// ---------------------------------------------------------------------------------------------
// Rate policy and the route-free tracker beside the limiter actor
// ---------------------------------------------------------------------------------------------

const CALLER: MailAddr = MailAddr(7);
const DOWNSTREAM: MailAddr = MailAddr(9);

type Toll = MessageProtocol<MailAddr, u32>;
type TollVerdicts = MessageProtocol<MailAddr, RateLimiterOutcome<u32>>;
type Tollgate = RateLimiter<MailAddr, u8, u32, Recipient<Toll>, Recipient<TollVerdicts>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Pace {
    Admitted,
    Throttled(Duration),
    Crowded,
}

/// One due time per lane, in nanoseconds since the first stamp.
///
/// A lane's due time is the instant at which its whole burst is available again. A lane is
/// admitted while its due time is no further ahead than the burst allows, and every admission
/// moves the due time one interval on. A lane whose due time has passed is the same as a lane
/// never seen, and only lanes still ahead of the clock occupy a place.
struct PaceModel {
    interval: u128,
    burst: u128,
    places: usize,
    opened: Option<Instant>,
    clock: u128,
    due: BTreeMap<u8, u128>,
}

impl PaceModel {
    fn new(burst: u32, interval: Duration, places: usize) -> Self {
        Self {
            interval: interval.as_nanos(),
            burst: u128::from(burst),
            places,
            opened: None,
            clock: 0,
            due: BTreeMap::new(),
        }
    }

    fn occupied(&self) -> usize {
        self.due.values().filter(|due| **due > self.clock).count()
    }

    fn ask(&mut self, lane: u8, at: Instant) -> Pace {
        let opened = *self.opened.get_or_insert(at);
        let elapsed = at
            .checked_duration_since(opened)
            .map_or(0, |elapsed| elapsed.as_nanos());
        self.clock = self.clock.max(elapsed);
        let now = self.clock;
        let slack = self.interval * (self.burst - 1);
        match self.due.get(&lane).copied().filter(|due| *due > now) {
            None => {
                if self.occupied() >= self.places {
                    return Pace::Crowded;
                }
                self.due.insert(lane, now + self.interval);
                Pace::Admitted
            }
            Some(due) if due <= now + slack => {
                self.due.insert(lane, due + self.interval);
                Pace::Admitted
            }
            Some(due) => {
                let wait = u64::try_from(due - slack - now).expect("a short wait");
                Pace::Throttled(nanos(wait))
            }
        }
    }
}

fn pace_of<Value>(answer: &Result<Value, RateLimiterOutcome<Value>>) -> Pace {
    match answer {
        Ok(_) | Err(RateLimiterOutcome::Admitted) => Pace::Admitted,
        Err(RateLimiterOutcome::Throttled { retry_after, .. }) => Pace::Throttled(*retry_after),
        Err(RateLimiterOutcome::PartitionsExhausted { .. }) => Pace::Crowded,
    }
}

/// The tracker, the limiter actor, and the model, all asked the same question.
struct Crossing {
    policy: RatePolicy,
    tracker: RateTracker<u8>,
    gate: Active<Tollgate>,
    model: PaceModel,
    asked: u32,
}

impl Crossing {
    fn open(burst: u32, interval: Duration, places: usize) -> Self {
        let policy = RatePolicy::new(times(burst), interval)
            .expect("a representable policy")
            .with_max_partitions(positive(places));
        let gate = RateLimiter::new(policy)
            .initialize()
            .unwrap_or_else(|never| match never {})
            .behavior;
        Self {
            policy,
            tracker: RateTracker::new(policy),
            gate,
            model: PaceModel::new(burst, interval, places),
            asked: 0,
        }
    }

    fn ask(&mut self, lane: u8, at: Instant) -> Pace {
        self.asked += 1;
        let value = self.asked;
        let expected = self.model.ask(lane, at);

        let tracked = self.tracker.admit(lane, at, value);
        let tracked_pace = pace_of(&tracked);
        match tracked {
            Ok(returned)
            | Err(
                RateLimiterOutcome::Throttled {
                    value: returned, ..
                }
                | RateLimiterOutcome::PartitionsExhausted { value: returned },
            ) => assert_eq!(
                returned, value,
                "the tracker returns the value it was given"
            ),
            Err(RateLimiterOutcome::Admitted) => {
                panic!("the tracker admits by returning the value")
            }
        }

        let sends = self
            .gate
            .receive(
                CALLER,
                RateLimiterMessage::Acquire {
                    partition: lane,
                    at,
                    value,
                    to: Recipient::global(DOWNSTREAM),
                    reply_to: Recipient::global(CALLER),
                },
            )
            .unwrap_or_else(|never| match never {})
            .sends;
        let delivered: Vec<(MailAddr, u32)> = sends
            .deliveries
            .iter()
            .map(|delivery| (delivery.to.address(), delivery.message))
            .collect();
        let answer = sole(sends.outcomes);
        assert_eq!(answer.to.address(), CALLER);
        let gate_pace = match answer.message {
            RateLimiterOutcome::Admitted => {
                assert_eq!(delivered, [(DOWNSTREAM, value)]);
                Pace::Admitted
            }
            RateLimiterOutcome::Throttled {
                value: returned,
                retry_after,
            } => {
                assert_eq!((delivered, returned), (Vec::new(), value));
                Pace::Throttled(retry_after)
            }
            RateLimiterOutcome::PartitionsExhausted { value: returned } => {
                assert_eq!((delivered, returned), (Vec::new(), value));
                Pace::Crowded
            }
        };

        assert_eq!(
            tracked_pace, gate_pace,
            "the tracker and the limiter disagree"
        );
        assert_eq!(tracked_pace, expected, "lane {lane} on question {value}");
        let tracked_places = self.tracker.partitions();
        assert_eq!(tracked_places, self.gate.definition().partitions());
        let still_due = self.model.occupied();
        assert!(
            still_due <= tracked_places && tracked_places <= self.policy.max_partitions().get(),
            "{tracked_places} tracked lanes with {still_due} still due"
        );
        assert_eq!(self.tracker.policy(), &self.policy);
        assert_eq!(self.gate.definition().policy(), &self.policy);
        expected
    }
}

#[test]
fn rate_policy_reports_what_it_was_built_from() {
    let standard = RatePolicy::standard();
    assert_eq!(RatePolicy::default(), standard);
    assert_eq!(standard.burst(), times(100));
    assert_eq!(standard.replenish_interval(), Duration::from_millis(10));
    assert_eq!(standard.max_partitions(), positive(65_536));
    for (burst, interval) in [
        (1, nanos(1)),
        (1, Duration::from_secs(3)),
        (7, Duration::from_millis(250)),
        (u32::MAX, nanos(1)),
        (2, nanos(u64::MAX / 4)),
    ] {
        let policy = RatePolicy::new(times(burst), interval).expect("a representable policy");
        assert_eq!(policy.burst(), times(burst));
        assert_eq!(policy.replenish_interval(), interval);
        assert_eq!(policy.max_partitions(), standard.max_partitions());
        for places in [1, 2, usize::MAX] {
            let bounded = policy.with_max_partitions(positive(places));
            assert_eq!(bounded.max_partitions(), positive(places));
            assert_eq!(bounded.burst(), times(burst));
            assert_eq!(bounded.replenish_interval(), interval);
            let tracker = RateTracker::<u8>::new(bounded);
            assert_eq!(tracker.policy(), &bounded);
            assert_eq!(tracker.partitions(), 0);
        }
    }
}

/// A burst, its exact replenishment, and the exact retry delay, answered identically by the
/// tracker and the limiter.
#[test]
fn the_tracker_and_the_limiter_answer_a_burst_identically() {
    let interval = Duration::from_millis(100);
    let mut crossing = Crossing::open(3, interval, 2);
    let opened = epoch();
    let paces = [
        crossing.ask(1, opened),
        crossing.ask(1, opened),
        crossing.ask(1, opened),
        crossing.ask(1, opened),
        crossing.ask(1, opened + interval - nanos(1)),
        crossing.ask(1, opened + interval),
        crossing.ask(1, opened + interval),
        // A stamp before the latest one counts as no time passed.
        crossing.ask(1, opened),
        crossing.ask(2, opened + interval),
        // Both lanes are still due, so a third lane finds no place.
        crossing.ask(3, opened + interval),
        // Once lane 2 is wholly replenished its place is free again.
        crossing.ask(3, opened + interval + interval),
    ];
    assert_eq!(
        paces,
        [
            Pace::Admitted,
            Pace::Admitted,
            Pace::Admitted,
            Pace::Throttled(interval),
            Pace::Throttled(nanos(1)),
            Pace::Admitted,
            Pace::Throttled(interval),
            Pace::Throttled(interval),
            Pace::Admitted,
            Pace::Crowded,
            Pace::Admitted,
        ]
    );
}

proptest! {
    #![proptest_config(unpersisted())]
    /// Generated questions over few lanes and few places, with stamps that advance, repeat, and
    /// run backward.
    #[test]
    fn the_tracker_the_limiter_and_the_pace_model_agree(
        burst in 1_u32..5,
        interval in prop_oneof![Just(1_u64), Just(3), Just(10)],
        places in 1_usize..4,
        questions in prop::collection::vec((0_u8..5, 0_u64..60), 1..80),
    ) {
        let mut crossing = Crossing::open(burst, nanos(interval), places);
        let opened = epoch();
        for (lane, offset) in questions {
            crossing.ask(lane, opened + nanos(offset));
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Breaker policy, construction from a policy, and the names of live timers
// ---------------------------------------------------------------------------------------------

const LEASE_FLOOR: u64 = 1 << 63;
const SINGLE_FLIGHT: Result<BreakerPolicy, BreakerConfigError> =
    BreakerPolicy::new(NonZeroU32::MIN, Duration::from_secs(1));
const NO_RESET: Result<BreakerPolicy, BreakerConfigError> =
    BreakerPolicy::new(NonZeroU32::MIN, Duration::ZERO);

type Trip = MessageProtocol<MailAddr, BreakerOutcome>;
type TripRoute = Recipient<Trip>;
type Fuse = CircuitBreaker<MailAddr, TripRoute>;
type FusePanel = PartitionedCircuitBreaker<u8, MailAddr, TripRoute>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Ending {
    Success,
    Failure,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Course {
    Continues,
    Ends,
}

/// All that one breaker transition emitted.
#[derive(Clone, Debug, Eq, PartialEq)]
struct Flash {
    told: Vec<(MailAddr, BreakerOutcome)>,
    resets: Vec<ScheduleAfter>,
    leases: Vec<ScheduleAfter>,
    births: usize,
    course: Course,
}

/// One breaker, sole or partitioned, taking exactly one production transition per call.
trait Tripwire {
    fn admit(&mut self, lane: u8, caller: MailAddr) -> Result<Flash, BreakerError>;
    fn settle(&mut self, attempt: u64, ending: Ending) -> Result<Flash, BreakerError>;
    fn lapse(&mut self, lapsed: TimerElapsed) -> Result<Flash, BreakerError>;
}

macro_rules! flash {
    ($turn:expr) => {
        $turn.map(|turn| Flash {
            told: turn
                .sends
                .replies
                .iter()
                .map(|delivery| (delivery.to.address(), delivery.message))
                .collect(),
            resets: turn.sends.schedules.into_requests(),
            leases: turn.sends.attempt_leases.into_requests(),
            births: turn.creates.len(),
            course: match turn.become_ {
                Step::Continue => Course::Continues,
                Step::Goto(never) => match never {},
                Step::Stop(_) => Course::Ends,
            },
        })
    };
}

impl Tripwire for Active<Fuse> {
    fn admit(&mut self, _: u8, caller: MailAddr) -> Result<Flash, BreakerError> {
        let reply_to = Recipient::global(caller);
        flash!(self.receive(caller, BreakerMessage::Admit { reply_to }))
    }

    fn settle(&mut self, attempt: u64, ending: Ending) -> Result<Flash, BreakerError> {
        let attempt = BreakerAttempt(attempt);
        let message = match ending {
            Ending::Success => BreakerMessage::Succeeded { attempt },
            Ending::Failure => BreakerMessage::Failed { attempt },
        };
        flash!(self.receive(CALLER, message))
    }

    fn lapse(&mut self, lapsed: TimerElapsed) -> Result<Flash, BreakerError> {
        flash!(self.on_path(lapsed))
    }
}

impl Tripwire for Active<FusePanel> {
    fn admit(&mut self, lane: u8, caller: MailAddr) -> Result<Flash, BreakerError> {
        let message = PartitionedBreakerMessage::Admit {
            partition: lane,
            reply_to: Recipient::global(caller),
        };
        flash!(self.receive(caller, message))
    }

    fn settle(&mut self, attempt: u64, ending: Ending) -> Result<Flash, BreakerError> {
        let attempt = BreakerAttempt(attempt);
        let message = match ending {
            Ending::Success => PartitionedBreakerMessage::Succeeded { attempt },
            Ending::Failure => PartitionedBreakerMessage::Failed { attempt },
        };
        flash!(self.receive(CALLER, message))
    }

    fn lapse(&mut self, lapsed: TimerElapsed) -> Result<Flash, BreakerError> {
        flash!(self.on_path(lapsed))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Holder {
    Lease { attempt: u64 },
    Reset { generation: u64 },
}

impl Holder {
    const fn of(generation: TimerGeneration) -> Self {
        let generation = generation.get();
        if generation >= LEASE_FLOOR {
            Self::Lease {
                attempt: generation - LEASE_FLOOR,
            }
        } else {
            Self::Reset { generation }
        }
    }
}

/// Who holds each live timer name. A name is held from the schedule that armed it until the
/// report or the elapse that retires its holder, and a new timer takes the lowest name that
/// nobody holds.
struct NameWatch {
    base: u64,
    held: BTreeMap<u64, Holder>,
}

impl NameWatch {
    const fn new(base: TimerId) -> Self {
        Self {
            base: base.get(),
            held: BTreeMap::new(),
        }
    }

    fn lowest_unheld(&self) -> u64 {
        (self.base..=u64::MAX)
            .find(|name| !self.held.contains_key(name))
            .expect("some name is unheld in a short test")
    }

    fn vacate_lease(&mut self, attempt: u64) {
        self.held
            .retain(|_, holder| *holder != Holder::Lease { attempt });
    }

    fn vacate_lapsed(&mut self, lapsed: TimerElapsed) {
        let name = lapsed.id.get();
        if self.held.get(&name) == Some(&Holder::of(lapsed.generation)) {
            self.held.remove(&name);
        }
    }

    fn arm(&mut self, schedule: ScheduleAfter) {
        let lowest = self.lowest_unheld();
        assert_eq!(
            schedule.id.get(),
            lowest,
            "a new timer takes the lowest unheld name; held: {:?}",
            self.held
        );
        self.held.insert(lowest, Holder::of(schedule.generation));
    }
}

#[derive(Clone, Copy, Debug)]
enum Spark {
    Admit { lane: u8 },
    Settle { pick: usize, ending: Ending },
    LeaseLapse { pick: usize },
    ResetLapse { pick: usize },
}

fn sparks() -> impl Strategy<Value = Vec<Spark>> {
    let ending = prop_oneof![1 => Just(Ending::Success), 3 => Just(Ending::Failure)];
    let spark = prop_oneof![
        5 => (0_u8..3).prop_map(|lane| Spark::Admit { lane }),
        5 => (any::<usize>(), ending).prop_map(|(pick, ending)| Spark::Settle { pick, ending }),
        2 => any::<usize>().prop_map(|pick| Spark::LeaseLapse { pick }),
        3 => any::<usize>().prop_map(|pick| Spark::ResetLapse { pick }),
    ];
    prop::collection::vec(spark, 0..70)
}

/// Drive two breakers built in two ways with one script. Their emissions must be equal, every
/// timer must carry the policy's duration, and every timer name must be the lowest unheld one.
fn run_in_lockstep<Wire: Tripwire>(
    mut chained: Wire,
    mut from_policy: Wire,
    policy: BreakerPolicy,
    base: TimerId,
    script: &[Spark],
) {
    let mut names = NameWatch::new(base);
    let mut attempts: Vec<u64> = Vec::new();
    let mut leases: Vec<ScheduleAfter> = Vec::new();
    let mut resets: Vec<ScheduleAfter> = Vec::new();
    for (position, spark) in script.iter().enumerate() {
        let caller = MailAddr(100 + u64::try_from(position).expect("a short script"));
        let (left, right) = match *spark {
            Spark::Admit { lane } => (chained.admit(lane, caller), from_policy.admit(lane, caller)),
            Spark::Settle { pick, ending } => {
                // One pick past the issued attempts names an attempt nobody was given.
                let choice = pick % (attempts.len() + 1);
                let unissued = u64::try_from(attempts.len()).expect("a short script") + 1_000;
                let issued = attempts.get(choice).copied();
                let attempt = issued.unwrap_or(unissued);
                let left = chained.settle(attempt, ending);
                let right = from_policy.settle(attempt, ending);
                let report = match ending {
                    Ending::Success => BreakerReport::Succeeded {
                        attempt: BreakerAttempt(attempt),
                    },
                    Ending::Failure => BreakerReport::Failed {
                        attempt: BreakerAttempt(attempt),
                    },
                };
                let refusal = Err(BreakerError::UnexpectedCompletion(report));
                match issued {
                    // First, repeated, or drained: the report of an admitted attempt is taken.
                    Some(admitted) => {
                        assert_ne!(left, refusal, "step {position}: an admitted attempt");
                        names.vacate_lease(admitted);
                    }
                    None => assert_eq!(left, refusal, "step {position}: nobody was given it"),
                }
                (left, right)
            }
            Spark::LeaseLapse { pick } | Spark::ResetLapse { pick } => {
                let armed = match spark {
                    Spark::LeaseLapse { .. } => &leases,
                    _ => &resets,
                };
                let Some(schedule) = armed.get(pick % armed.len().max(1)).copied() else {
                    continue;
                };
                let lapsed = TimerElapsed::new(schedule.id, schedule.generation);
                names.vacate_lapsed(lapsed);
                (chained.lapse(lapsed), from_policy.lapse(lapsed))
            }
        };
        assert_eq!(left, right, "step {position}: {spark:?}");
        let Ok(flash) = left else {
            continue;
        };
        assert_eq!((flash.births, flash.course), (0, Course::Continues));
        for (_, outcome) in &flash.told {
            if let BreakerOutcome::Admitted { attempt }
            | BreakerOutcome::ProbeAdmitted { attempt } = outcome
            {
                attempts.push(attempt.0);
            }
        }
        for lease in &flash.leases {
            assert_eq!(lease.after, policy.attempt_lease());
            assert!(lease.generation.get() >= LEASE_FLOOR);
            names.arm(*lease);
            leases.push(*lease);
        }
        for reset in &flash.resets {
            assert_eq!(reset.after, policy.reset_after());
            assert!(reset.generation.get() < LEASE_FLOOR);
            names.arm(*reset);
            resets.push(*reset);
        }
    }
}

#[test]
fn breaker_policy_reports_what_it_was_built_from() {
    assert_eq!(STANDARD_ATTEMPT_LEASE, Duration::from_secs(30));
    assert_eq!(NO_RESET, Err(BreakerConfigError::ZeroResetDelay));
    let single = SINGLE_FLIGHT.expect("a positive reset delay");
    assert_eq!(single.threshold(), NonZeroU32::MIN);
    assert_eq!(single.reset_after(), Duration::from_secs(1));
    assert_eq!(single.attempt_lease(), STANDARD_ATTEMPT_LEASE);
    assert_eq!(single.max_in_flight(), NonZeroUsize::MIN);
    assert_eq!(
        single.with_attempt_lease(Duration::ZERO),
        Err(BreakerConfigError::ZeroAttemptLease)
    );

    for threshold in [1, 2, u32::MAX] {
        for reset_after in [nanos(1), Duration::from_secs(3), Duration::MAX] {
            let policy =
                BreakerPolicy::new(times(threshold), reset_after).expect("a positive reset delay");
            for lease in [nanos(1), Duration::from_millis(700), Duration::MAX] {
                let leased = policy
                    .with_attempt_lease(lease)
                    .expect("a positive attempt lease");
                assert_eq!(
                    (
                        leased.threshold(),
                        leased.reset_after(),
                        leased.attempt_lease(),
                        leased.max_in_flight()
                    ),
                    (times(threshold), reset_after, lease, NonZeroUsize::MIN)
                );
                for flights in [1, 2, usize::MAX] {
                    let wide = leased.with_max_in_flight(positive(flights));
                    assert_eq!(
                        (
                            wide.threshold(),
                            wide.reset_after(),
                            wide.attempt_lease(),
                            wide.max_in_flight()
                        ),
                        (times(threshold), reset_after, lease, positive(flights))
                    );
                    // The order of the two refinements does not matter.
                    let reordered = policy
                        .with_max_in_flight(positive(flights))
                        .with_attempt_lease(lease);
                    assert_eq!(reordered, Ok(wide));
                }
            }
        }
    }
}

#[test]
fn a_breaker_built_from_a_policy_publishes_that_policy() {
    let threshold = times(4);
    let reset_after = Duration::from_secs(3);
    let lease = Duration::from_millis(700);
    let flights = positive(5);
    let places = positive(6);
    let base = TimerId(41);
    let policy = BreakerPolicy::new(threshold, reset_after)
        .and_then(|policy| policy.with_attempt_lease(lease))
        .expect("a valid policy")
        .with_max_in_flight(flights);

    let fuse = Fuse::from_policy(policy, base);
    assert_eq!(fuse.policy(), policy);
    assert_eq!(
        (
            fuse.threshold(),
            fuse.reset_after(),
            fuse.attempt_lease(),
            fuse.max_in_flight()
        ),
        (threshold, reset_after, lease, flights)
    );
    assert_eq!(fuse.draining_flights(), 0);
    let chained = Fuse::new(threshold, reset_after, base)
        .and_then(|fuse| fuse.with_attempt_lease(lease))
        .unwrap_or_else(|_| panic!("a valid breaker"))
        .with_max_in_flight(flights);
    assert_eq!(chained.policy(), policy);
    let plain = Fuse::new(threshold, reset_after, base).unwrap_or_else(|_| panic!("valid"));
    assert_eq!(
        Ok(plain.policy()),
        BreakerPolicy::new(threshold, reset_after)
    );
    assert_eq!(
        Fuse::new(threshold, Duration::ZERO, base).err(),
        Some(BreakerConfigError::ZeroResetDelay)
    );
    assert_eq!(
        Fuse::from_policy(policy, base)
            .with_attempt_lease(Duration::ZERO)
            .err(),
        Some(BreakerConfigError::ZeroAttemptLease)
    );

    let panel = FusePanel::from_policy(policy, places, base);
    assert_eq!(panel.policy(), policy);
    assert_eq!(
        (
            panel.threshold(),
            panel.reset_after(),
            panel.attempt_lease(),
            panel.max_in_flight_per_partition(),
            panel.max_partitions(),
            panel.partitions()
        ),
        (threshold, reset_after, lease, flights, places, 0)
    );
    let chained = FusePanel::new(threshold, reset_after, places, base)
        .and_then(|panel| panel.with_attempt_lease(lease))
        .unwrap_or_else(|_| panic!("a valid breaker"))
        .with_max_in_flight_per_partition(flights);
    assert_eq!(chained.policy(), policy);
    assert_eq!(chained.max_partitions(), places);
    assert_eq!(
        FusePanel::new(threshold, Duration::ZERO, places, base).err(),
        Some(BreakerConfigError::ZeroResetDelay)
    );
}

fn fuses(policy: BreakerPolicy, base: TimerId) -> (Active<Fuse>, Active<Fuse>) {
    let chained = Fuse::new(policy.threshold(), policy.reset_after(), base)
        .and_then(|fuse| fuse.with_attempt_lease(policy.attempt_lease()))
        .unwrap_or_else(|_| panic!("a valid breaker"))
        .with_max_in_flight(policy.max_in_flight())
        .initialize()
        .unwrap_or_else(|_| panic!("a breaker initializes"))
        .behavior;
    let from_policy = Fuse::from_policy(policy, base)
        .initialize()
        .unwrap_or_else(|_| panic!("a breaker initializes"))
        .behavior;
    (chained, from_policy)
}

fn panels(
    policy: BreakerPolicy,
    places: NonZeroUsize,
    base: TimerId,
) -> (Active<FusePanel>, Active<FusePanel>) {
    let chained = FusePanel::new(policy.threshold(), policy.reset_after(), places, base)
        .and_then(|panel| panel.with_attempt_lease(policy.attempt_lease()))
        .unwrap_or_else(|_| panic!("a valid breaker"))
        .with_max_in_flight_per_partition(policy.max_in_flight())
        .initialize()
        .unwrap_or_else(|_| panic!("a breaker initializes"))
        .behavior;
    let from_policy = FusePanel::from_policy(policy, places, base)
        .initialize()
        .unwrap_or_else(|_| panic!("a breaker initializes"))
        .behavior;
    (chained, from_policy)
}

fn trial_policy(threshold: u32, flights: usize) -> BreakerPolicy {
    BreakerPolicy::new(times(threshold), Duration::from_secs(3))
        .and_then(|policy| policy.with_attempt_lease(Duration::from_millis(700)))
        .expect("a valid policy")
        .with_max_in_flight(positive(flights))
}

/// Names released out of order are taken again from the lowest up.
#[test]
fn released_timer_names_are_reused_from_the_lowest_up() {
    let base = TimerId(41);
    let policy = trial_policy(9, 4);
    let (mut fuse, _) = fuses(policy, base);
    let mut armed = Vec::new();
    for caller in 0..4 {
        let flash = fuse.admit(0, MailAddr(caller)).expect("an admission");
        armed.push(sole(flash.leases).id.get());
    }
    assert_eq!(armed, [41, 42, 43, 44]);
    // Attempts 2, 0, and 3 finish in that order and release names 43, 41, and 44.
    for attempt in [2, 0, 3] {
        let flash = fuse.settle(attempt, Ending::Success).expect("a settlement");
        assert_eq!((flash.leases.len(), flash.resets.len()), (0, 0));
    }
    let mut reused = Vec::new();
    for caller in 4..7 {
        let flash = fuse.admit(0, MailAddr(caller)).expect("an admission");
        reused.push(sole(flash.leases).id.get());
    }
    assert_eq!(reused, [41, 43, 44]);
    let crowded = fuse.admit(0, MailAddr(8)).expect("a refusal is an answer");
    assert_eq!(crowded.leases, []);
}

proptest! {
    #![proptest_config(unpersisted())]
    #[test]
    fn a_breaker_from_a_policy_behaves_as_the_chained_breaker(
        threshold in 1_u32..4,
        flights in 1_usize..4,
        base in prop_oneof![Just(0_u64), Just(41), Just(u64::MAX - 40)],
        script in sparks(),
    ) {
        let policy = trial_policy(threshold, flights);
        let base = TimerId(base);
        let (chained, from_policy) = fuses(policy, base);
        run_in_lockstep(chained, from_policy, policy, base, &script);
    }

    #[test]
    fn a_partitioned_breaker_from_a_policy_behaves_as_the_chained_breaker(
        threshold in 1_u32..4,
        flights in 1_usize..3,
        places in 1_usize..4,
        base in prop_oneof![Just(0_u64), Just(41), Just(u64::MAX - 40)],
        script in sparks(),
    ) {
        let policy = trial_policy(threshold, flights);
        let base = TimerId(base);
        let (chained, from_policy) = panels(policy, positive(places), base);
        run_in_lockstep(chained, from_policy, policy, base, &script);
    }
}

// ---------------------------------------------------------------------------------------------
// Stable proxy: addresses, the worker, and the host that answers the proxy's requests
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Quay(u64);

impl Address for Quay {
    type Nonce = u64;
}

/// One exact endpoint. `visit` distinguishes two workers that were moored at one quay.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Mooring {
    quay: u64,
    visit: u64,
}

impl EndpointAddress for Quay {
    type Established<P>
        = Mooring
    where
        P: Protocol<Addr = Self>;

    type Installed<B>
        = Mooring
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(installed: &Mooring) -> Mooring
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>,
    {
        *installed
    }

    fn address<P>(mooring: &Mooring) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        Self(mooring.quay)
    }
}

/// A worker that is not `Clone`, so every place it is returned from holds the original.
#[derive(Debug, Eq, PartialEq)]
struct Clerk {
    serial: u64,
}

impl Behavior for Clerk {
    type Protocol = MessageProtocol<Quay, u64>;
    type Event = User<Quay, u64>;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::stop())
    }
}

type Counter = <Clerk as Behavior>::Protocol;
type Post = StableProxy<Clerk>;
type ClerkBirth = CreateChild<Quay, StopOnShutdown<Clerk>>;

/// The creation correlation that a new sequence issues after `earlier` others.
fn creation_after(earlier: u64) -> CreationId {
    let mut sequence = CreationSequence::new();
    for _ in 0..earlier {
        sequence.issue().expect("a short sequence is available");
    }
    sequence.issue().expect("a short sequence is available")
}

fn moored<B>(id: CreationId, kind: CreationKind, mooring: Mooring) -> CreationsSettled<Quay, B>
where
    B: Behavior<Protocol: Protocol<Addr = Quay>>,
{
    CreationsSettled::new(CreationSettlement::Settled(
        [SettledItem::Attempted(ItemSettlement::Accepted(
            ChildCreationOutcome::Established(CommittedChild::new(
                id,
                kind,
                EstablishedActor::issued(mooring),
            )),
        ))]
        .into_iter()
        .collect(),
    ))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Origin {
    First,
    Successor { replaces: CreationId },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Born {
    Unsettled,
    Moored(Mooring),
    Refused,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Asked {
    NotYet,
    Pending,
    Ready,
    Refused,
    StoppedInside,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Recall {
    Never,
    Pending(ShutdownId),
    Settled(ShutdownId),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Relief {
    Staying,
    Relieved,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Notice {
    Unpublished,
    Published,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Closing {
    Open,
    Requested,
    Done,
}

/// How one worker start ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Verdict {
    Ready,
    BirthRefused {
        serial: u64,
        early_stop: Option<Instant>,
    },
    Rejected {
        recall: Option<ShutdownId>,
        stop: Instant,
    },
    StoppedInside {
        observed: Option<Instant>,
        returned: Instant,
    },
    ReadyAfterStop {
        stop: Instant,
    },
}

/// One owner outcome, reduced to the values that identify it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Told {
    Overlap {
        serial: u64,
        phase: ProxyPhase,
    },
    NotReplaceable {
        serial: u64,
        phase: ProxyPhase,
    },
    Cancelled {
        serial: u64,
        replaces: CreationId,
    },
    FirstRetained,
    NextRetained {
        replaces: CreationId,
    },
    AttemptsExhausted,
    First {
        creation: Option<CreationId>,
        verdict: Verdict,
    },
    Next {
        replaces: CreationId,
        creation: Option<CreationId>,
        verdict: Verdict,
    },
    Stopped {
        creation: CreationId,
        at: Instant,
    },
    Unavailable {
        sender: Quay,
        phase: ProxyPhase,
        command: u64,
    },
}

fn verdict_of(result: &WorkerStartResult<Clerk>) -> (Option<CreationId>, Verdict) {
    match result {
        WorkerStartResult::CreationRejected { rejection, stopped } => {
            let WorkerCreationRejection::NamespaceExhausted { worker } = rejection else {
                panic!("this host refuses a birth only for an exhausted namespace");
            };
            let verdict = Verdict::BirthRefused {
                serial: worker.serial,
                early_stop: stopped.as_ref().map(|stopped| stopped.at),
            };
            (None, verdict)
        }
        WorkerStartResult::Ready { attempt } => (Some(attempt.creation()), Verdict::Ready),
        WorkerStartResult::Unavailable { attempt, drain } => {
            let verdict = match drain {
                ProxyDrain::InitializationRejected {
                    failure,
                    shutdown,
                    stopped,
                } => {
                    assert_eq!(*failure, WorkerInitializationFailure::EffectsRejected);
                    assert_eq!(stopped.child, attempt.creation());
                    Verdict::Rejected {
                        recall: shutdown.as_ref().map(EstablishedShutdownResolved::id),
                        stop: stopped.at,
                    }
                }
                ProxyDrain::InitializationStopped { observed, returned } => {
                    assert_eq!(returned.child, attempt.creation());
                    Verdict::StoppedInside {
                        observed: observed.as_ref().map(|stopped| stopped.at),
                        returned: returned.at,
                    }
                }
                ProxyDrain::InitializationCompleted { stopped } => {
                    assert_eq!(stopped.child, attempt.creation());
                    Verdict::ReadyAfterStop { stop: stopped.at }
                }
            };
            (Some(attempt.creation()), verdict)
        }
    }
}

fn told(outcome: &ProxyOutcome<Clerk>) -> Told {
    match outcome {
        ProxyOutcome::Initial { outcome } => match outcome {
            InitialWorkerOutcome::Overlap { worker, phase } => Told::Overlap {
                serial: worker.serial,
                phase: *phase,
            },
            InitialWorkerOutcome::WorkerAttemptsExhausted { .. } => Told::AttemptsExhausted,
            InitialWorkerOutcome::RetainedByProxy { .. } => Told::FirstRetained,
            InitialWorkerOutcome::Resolved { result } => {
                let (creation, verdict) = verdict_of(result);
                Told::First { creation, verdict }
            }
        },
        ProxyOutcome::Replacement { outcome } => match outcome {
            ReplacementOutcome::NotReplaceable { worker, phase } => Told::NotReplaceable {
                serial: worker.serial,
                phase: *phase,
            },
            ReplacementOutcome::WorkerAttemptsExhausted { .. } => Told::AttemptsExhausted,
            ReplacementOutcome::CancelledBeforeBirth { replaces, worker } => Told::Cancelled {
                serial: worker.serial,
                replaces: replaces.creation(),
            },
            ReplacementOutcome::RetainedByProxy { replaces, .. } => Told::NextRetained {
                replaces: replaces.creation(),
            },
            ReplacementOutcome::Resolved { replaces, result } => {
                let (creation, verdict) = verdict_of(result);
                Told::Next {
                    replaces: replaces.creation(),
                    creation,
                    verdict,
                }
            }
        },
        ProxyOutcome::WorkerStopped { worker, stopped } => {
            assert_eq!(stopped.child, worker.creation());
            Told::Stopped {
                creation: worker.creation(),
                at: stopped.at,
            }
        }
        ProxyOutcome::Unavailable {
            sender,
            phase,
            command,
        } => Told::Unavailable {
            sender: *sender,
            phase: *phase,
            command: *command,
        },
    }
}

/// One worker start as the host and the owner saw it: what was asked, born, answered, stopped,
/// returned, and published. Every answer is recorded on its own; no field here names a phase.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Hand {
    serial: u64,
    creation: CreationId,
    origin: Origin,
    born: Born,
    asked: Asked,
    stop: Option<Instant>,
    recall: Recall,
    relief: Relief,
    verdict: Option<Verdict>,
    notice: Notice,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Move {
    Start,
    Replace,
    Shutdown,
    Service,
    BirthArrives,
    BirthRefused,
    AnswerReady,
    AnswerRefused,
    AnswerStopped,
    WorkerStops,
    RecallAccepted,
    RecallRefused,
    StrayBirth,
    StrayBirthKind,
    StrayStop,
    StrayRecall,
    StrayAnswer,
}

const OWNER_AND_HOST_MOVES: [Move; 12] = [
    Move::Start,
    Move::Replace,
    Move::Shutdown,
    Move::Service,
    Move::BirthArrives,
    Move::BirthRefused,
    Move::AnswerReady,
    Move::AnswerRefused,
    Move::AnswerStopped,
    Move::WorkerStops,
    Move::RecallAccepted,
    Move::RecallRefused,
];

const STRAY_MOVES: [Move; 5] = [
    Move::StrayBirth,
    Move::StrayBirthKind,
    Move::StrayStop,
    Move::StrayRecall,
    Move::StrayAnswer,
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Stray {
    Birth,
    Stop,
    Recall,
    Answer,
}

/// What one transition must emit besides its owner outcomes.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct Owed {
    births: usize,
    questions: usize,
    delivery: Option<(Mooring, u64)>,
    stray: Option<Stray>,
}

/// A stable proxy with the only host it has: the births, questions, and recalls it emitted and
/// the host has not answered, beside the record of every worker start.
struct Stand {
    post: Active<Post>,
    opened: Instant,
    ticks: u64,
    submitted: u64,
    commands: u64,
    returned: BTreeSet<u64>,
    held: Option<u64>,
    closing: Closing,
    hands: Vec<Hand>,
    births: Vec<ClerkBirth>,
    questions: Vec<InitializeWorker<Clerk>>,
    recalls_seen: BTreeSet<u64>,
}

impl Stand {
    fn open() -> Self {
        let begun = Post::new()
            .initialize()
            .unwrap_or_else(|never| match never {});
        let quiet = begun.actions;
        assert_eq!(quiet.creates.len(), 0);
        assert!(quiet.sends.worker_observations.is_empty());
        assert!(quiet.sends.worker_initializations.is_empty());
        assert!(quiet.sends.worker_shutdowns.is_empty());
        assert!(quiet.sends.worker_deliveries.is_empty());
        assert!(quiet.sends.owner_outcomes.is_empty());
        assert!(quiet.sends.diagnostics.is_empty());
        Self {
            post: begun.behavior,
            opened: epoch(),
            ticks: 0,
            submitted: 0,
            commands: 0,
            returned: BTreeSet::new(),
            held: None,
            closing: Closing::Open,
            hands: Vec::new(),
            births: Vec::new(),
            questions: Vec::new(),
            recalls_seen: BTreeSet::new(),
        }
    }

    fn tick(&mut self) -> Instant {
        self.ticks += 1;
        self.opened + nanos(self.ticks)
    }

    fn submit(&mut self) -> u64 {
        self.submitted += 1;
        self.submitted
    }

    fn position(&self, creation: CreationId) -> usize {
        self.hands
            .iter()
            .position(|hand| hand.creation == creation)
            .expect("the host only answers for workers the proxy created")
    }

    /// The one worker that exists or is being created and whose stop the proxy has not seen.
    fn running(&self) -> Option<usize> {
        let running: Vec<usize> = self
            .hands
            .iter()
            .enumerate()
            .filter(|(_, hand)| hand.born != Born::Refused && hand.stop.is_none())
            .map(|(position, _)| position)
            .collect();
        assert!(
            running.len() <= 1,
            "one proxy owns at most one worker: {:?}",
            self.hands
        );
        running.first().copied()
    }

    fn recalled(&self) -> Option<usize> {
        self.hands
            .iter()
            .position(|hand| matches!(hand.recall, Recall::Pending(_)))
    }

    /// The recall still owed for the worker that `hand` replaces.
    fn predecessor_recall_pending(&self, hand: &Hand) -> Option<ShutdownId> {
        let Origin::Successor { replaces } = hand.origin else {
            return None;
        };
        match self.hands[self.position(replaces)].recall {
            Recall::Pending(id) => Some(id),
            Recall::Never | Recall::Settled(_) => None,
        }
    }

    /// The worker that service is routed to: answered ready before any stop, published to the
    /// owner, still running, not being replaced, and the proxy not closing.
    fn serving(&self) -> Option<Mooring> {
        if self.closing != Closing::Open {
            return None;
        }
        let hand = self.hands.last()?;
        match (hand.verdict, hand.notice, hand.stop, hand.relief, hand.born) {
            (
                Some(Verdict::Ready),
                Notice::Published,
                None,
                Relief::Staying,
                Born::Moored(mooring),
            ) => Some(mooring),
            _ => None,
        }
    }

    /// The phase the proxy must publish, derived from the records alone.
    fn phase_owed(&self) -> ProxyPhase {
        match self.closing {
            Closing::Done => return ProxyPhase::Stopped,
            Closing::Requested => return ProxyPhase::ShuttingDown,
            Closing::Open => {}
        }
        if self.held.is_some() {
            return ProxyPhase::Replacing;
        }
        let Some(hand) = self.hands.last() else {
            return ProxyPhase::Dormant;
        };
        match (hand.verdict, hand.notice) {
            (Some(_), Notice::Unpublished) => ProxyPhase::Replacing,
            (Some(Verdict::Ready), Notice::Published) if hand.stop.is_none() => ProxyPhase::Ready,
            (Some(Verdict::BirthRefused { .. }), Notice::Published)
                if hand.origin == Origin::First =>
            {
                ProxyPhase::EmptyInitial
            }
            (Some(_), Notice::Published) => ProxyPhase::EmptyAfter,
            (None, _) => match (hand.born, hand.asked) {
                (Born::Unsettled, _) => ProxyPhase::Creating,
                (_, Asked::Pending) => ProxyPhase::Initializing,
                _ => ProxyPhase::ReturningWorker,
            },
        }
    }

    /// Whether the host may make this move now. A host only answers requests it holds.
    fn permits(&self, step: Move) -> Permit {
        let open = match self.closing {
            Closing::Done => return Permit::Refused,
            Closing::Open | Closing::Requested => Permit::Granted,
        };
        let when = |held: Option<usize>| held.map_or(Permit::Refused, |_| Permit::Granted);
        match step {
            Move::Start
            | Move::Replace
            | Move::Shutdown
            | Move::Service
            | Move::StrayBirth
            | Move::StrayStop
            | Move::StrayRecall
            | Move::StrayAnswer => open,
            Move::BirthArrives | Move::BirthRefused | Move::StrayBirthKind => {
                when(self.births.first().map(|_| 0))
            }
            Move::AnswerReady | Move::AnswerRefused | Move::AnswerStopped => {
                when(self.questions.first().map(|_| 0))
            }
            Move::WorkerStops => when(self.running()),
            Move::RecallAccepted | Move::RecallRefused => when(self.recalled()),
        }
    }

    /// Record that one start ended, and publish it unless a predecessor's recall or the
    /// proxy's own closing still holds it back.
    fn conclude(&mut self, position: usize, verdict: Verdict, owed: &mut Vec<Told>) {
        self.hands[position].verdict = Some(verdict);
        self.publish_when_due(position, owed);
    }

    fn publish_when_due(&mut self, position: usize, owed: &mut Vec<Told>) {
        let hand = self.hands[position];
        let Some(verdict) = hand.verdict else {
            return;
        };
        if hand.notice == Notice::Published {
            return;
        }
        if self.predecessor_recall_pending(&hand).is_some() || self.closing != Closing::Open {
            return;
        }
        self.hands[position].notice = Notice::Published;
        let creation = match verdict {
            Verdict::BirthRefused { .. } => None,
            _ => Some(hand.creation),
        };
        owed.push(match hand.origin {
            Origin::First => Told::First { creation, verdict },
            Origin::Successor { replaces } => Told::Next {
                replaces,
                creation,
                verdict,
            },
        });
        if let (Verdict::Ready, Some(at)) = (verdict, hand.stop) {
            owed.push(Told::Stopped {
                creation: hand.creation,
                at,
            });
        }
    }

    /// Make one move: update the records, forecast the outcomes, take exactly one production
    /// transition, and compare all that it emitted.
    fn play(&mut self, step: Move) -> Vec<Told> {
        let before = self.post.definition().phase();
        assert_eq!(
            before,
            self.phase_owed(),
            "before {step:?}: {:?}",
            self.hands
        );
        let mut owed = Owed::default();
        let mut outcomes: Vec<Told> = Vec::new();
        let turn = match step {
            Move::Start => {
                let serial = self.submit();
                if before == ProxyPhase::Dormant {
                    owed.births = 1;
                } else {
                    self.returned.insert(serial);
                    outcomes.push(Told::Overlap {
                        serial,
                        phase: before,
                    });
                }
                self.post.on(ProxyControl::start(Clerk { serial }))
            }
            Move::Replace => {
                let serial = self.submit();
                match before {
                    ProxyPhase::Ready => {
                        let last = self.hands.len() - 1;
                        self.hands[last].relief = Relief::Relieved;
                        self.held = Some(serial);
                    }
                    ProxyPhase::EmptyAfter => owed.births = 1,
                    _ => {
                        self.returned.insert(serial);
                        outcomes.push(Told::NotReplaceable {
                            serial,
                            phase: before,
                        });
                    }
                }
                self.post.on(ProxyControl::replace(Clerk { serial }))
            }
            Move::Shutdown => {
                if self.closing == Closing::Open {
                    self.closing = Closing::Requested;
                    if let Some(serial) = self.held.take() {
                        self.returned.insert(serial);
                        let replaces = self.hands.last().expect("a predecessor").creation;
                        outcomes.push(Told::Cancelled { serial, replaces });
                    }
                }
                self.post.on(ProxyControl::shutdown())
            }
            Move::Service => {
                self.commands += 1;
                let command = 5_000 + self.commands;
                let sender = Quay(900 + self.commands);
                match self.serving() {
                    Some(mooring) => owed.delivery = Some((mooring, command)),
                    None => outcomes.push(Told::Unavailable {
                        sender,
                        phase: before,
                        command,
                    }),
                }
                self.post.receive(sender, command)
            }
            Move::BirthArrives => {
                let birth = self.births.remove(0);
                let position = self.position(birth.id());
                let mooring = Mooring {
                    quay: 40 + self.hands[position].serial,
                    visit: self.ticks,
                };
                self.hands[position].born = Born::Moored(mooring);
                self.hands[position].asked = Asked::Pending;
                owed.questions = 1;
                self.post.on(moored(birth.id(), birth.kind(), mooring))
            }
            Move::BirthRefused => {
                let birth = self.births.remove(0);
                let position = self.position(birth.id());
                let hand = self.hands[position];
                self.hands[position].born = Born::Refused;
                self.returned.insert(hand.serial);
                let verdict = Verdict::BirthRefused {
                    serial: hand.serial,
                    early_stop: hand.stop,
                };
                self.conclude(position, verdict, &mut outcomes);
                self.post
                    .on(CreationsSettled::new(CreationSettlement::Rejected {
                        creations: [birth].into_iter().collect(),
                        reason: ChildNamespaceExhausted,
                    }))
            }
            Move::AnswerReady => {
                let question = self.questions.remove(0);
                let position = self.position(question.worker().creation());
                self.hands[position].asked = Asked::Ready;
                let verdict = match self.hands[position].stop {
                    None => Verdict::Ready,
                    Some(stop) => Verdict::ReadyAfterStop { stop },
                };
                self.conclude(position, verdict, &mut outcomes);
                self.post
                    .on(question.resolve(WorkerInitializationOutcome::Ready))
            }
            Move::AnswerRefused => {
                let question = self.questions.remove(0);
                let position = self.position(question.worker().creation());
                self.hands[position].asked = Asked::Refused;
                if let Some(stop) = self.hands[position].stop {
                    let verdict = Verdict::Rejected { recall: None, stop };
                    self.conclude(position, verdict, &mut outcomes);
                }
                self.post.on(
                    question.resolve(WorkerInitializationOutcome::EffectsRejected(
                        WorkerInitializationFailure::EffectsRejected,
                    )),
                )
            }
            Move::AnswerStopped => {
                let question = self.questions.remove(0);
                let position = self.position(question.worker().creation());
                let returned = self.tick();
                let observed = self.hands[position].stop;
                self.hands[position].asked = Asked::StoppedInside;
                self.hands[position].stop = observed.or(Some(returned));
                let verdict = Verdict::StoppedInside { observed, returned };
                self.conclude(position, verdict, &mut outcomes);
                let stopped =
                    ChildStopped::new(self.hands[position].creation, Ok(Exit::Normal), returned);
                self.post
                    .on(question.resolve(WorkerInitializationOutcome::Stopped(stopped)))
            }
            Move::WorkerStops => {
                let position = self.running().expect("a permitted move");
                let at = self.tick();
                let hand = self.hands[position];
                self.hands[position].stop = Some(at);
                match (hand.verdict, hand.notice, hand.asked, hand.recall) {
                    (Some(Verdict::Ready), Notice::Published, _, _) => {
                        if self.closing == Closing::Open {
                            outcomes.push(Told::Stopped {
                                creation: hand.creation,
                                at,
                            });
                        }
                        if self.held.take().is_some() {
                            owed.births = 1;
                        }
                    }
                    (None, _, Asked::Refused, Recall::Settled(id)) => {
                        let verdict = Verdict::Rejected {
                            recall: Some(id),
                            stop: at,
                        };
                        self.conclude(position, verdict, &mut outcomes);
                    }
                    _ => {}
                }
                self.post
                    .on(ChildStopped::new(hand.creation, Ok(Exit::Normal), at))
            }
            Move::RecallAccepted | Move::RecallRefused => {
                let position = self.recalled().expect("a permitted move");
                let hand = self.hands[position];
                let Recall::Pending(id) = hand.recall else {
                    panic!("a permitted move");
                };
                self.hands[position].recall = Recall::Settled(id);
                if let (None, Asked::Refused, Some(stop)) = (hand.verdict, hand.asked, hand.stop) {
                    let verdict = Verdict::Rejected {
                        recall: Some(id),
                        stop,
                    };
                    self.conclude(position, verdict, &mut outcomes);
                }
                // A successor whose start already ended was waiting for this recall.
                let last = self.hands.len() - 1;
                if last != position {
                    self.publish_when_due(last, &mut outcomes);
                }
                let resolved = match step {
                    Move::RecallAccepted => EstablishedShutdownResolved::accepted(id),
                    _ => {
                        EstablishedShutdownResolved::rejected(id, ShutdownRejection::AlreadyStopped)
                    }
                };
                self.post.on(resolved)
            }
            Move::StrayBirth => {
                owed.stray = Some(Stray::Birth);
                // A birth that already settled, or one this proxy never asked for.
                let settled = self
                    .hands
                    .iter()
                    .rev()
                    .find(|hand| hand.born != Born::Unsettled)
                    .map_or_else(|| creation_after(60), |hand| hand.creation);
                let mooring = Mooring {
                    quay: 7_000,
                    visit: self.ticks,
                };
                self.post.on(moored(settled, CreationKind::Birth, mooring))
            }
            Move::StrayBirthKind => {
                owed.stray = Some(Stray::Birth);
                // The pending birth's own number, settled under the kind it was not asked with.
                let pending = self.births.first().expect("a permitted stray");
                let (id, kind) = match pending.kind() {
                    CreationKind::Birth => (
                        pending.id(),
                        CreationKind::Replacement {
                            previous: pending.id(),
                        },
                    ),
                    CreationKind::Replacement { .. } => (pending.id(), CreationKind::Birth),
                };
                let mooring = Mooring {
                    quay: 7_001,
                    visit: self.ticks,
                };
                self.post.on(moored(id, kind, mooring))
            }
            Move::StrayStop => {
                owed.stray = Some(Stray::Stop);
                // A worker whose stop was already delivered, or one this proxy never created.
                let stopped = self
                    .hands
                    .iter()
                    .rev()
                    .find(|hand| hand.stop.is_some() || hand.born == Born::Refused)
                    .map_or_else(|| creation_after(61), |hand| hand.creation);
                let at = self.tick();
                self.post
                    .on(ChildStopped::new(stopped, Ok(Exit::Normal), at))
            }
            Move::StrayRecall => {
                owed.stray = Some(Stray::Recall);
                // A recall that already settled, or one this proxy never requested.
                let settled = self
                    .hands
                    .iter()
                    .rev()
                    .find_map(|hand| match hand.recall {
                        Recall::Settled(id) => Some(id),
                        Recall::Never | Recall::Pending(_) => None,
                    })
                    .unwrap_or(ShutdownId(u64::MAX - 7));
                self.post
                    .on(EstablishedShutdownResolved::<Counter>::accepted(settled))
            }
            Move::StrayAnswer => {
                owed.stray = Some(Stray::Answer);
                self.post
                    .on(twin_question().resolve(WorkerInitializationOutcome::Ready))
            }
        }
        .unwrap_or_else(|never| match never {});

        // ---- creations: the worker moves into exactly one creation, with one observation ----
        let observed: Vec<CreationId> = turn
            .sends
            .worker_observations
            .into_requests()
            .iter()
            .map(|observe| observe.child)
            .collect();
        let created: Vec<CreationId> = turn.creates.iter().map(CreateChild::id).collect();
        assert_eq!(created.len(), owed.births, "{step:?} from {before:?}");
        assert_eq!(
            observed, created,
            "each creation is observed in its own action"
        );
        for birth in turn.creates {
            let earlier_running = self.running();
            assert_eq!(
                earlier_running, None,
                "a worker is created only after every earlier one stopped"
            );
            // A successor replaces the latest worker that was committed. A start whose birth
            // was refused never was a worker.
            let committed = self
                .hands
                .iter()
                .rev()
                .find(|hand| matches!(hand.born, Born::Moored(_)));
            let origin = match committed {
                None => Origin::First,
                Some(previous) => Origin::Successor {
                    replaces: previous.creation,
                },
            };
            let kind = match origin {
                Origin::First => CreationKind::Birth,
                Origin::Successor { replaces } => CreationKind::Replacement { previous: replaces },
            };
            assert_eq!(birth.kind(), kind);
            let earlier = u64::try_from(self.hands.len()).expect("a short script");
            assert_eq!(
                birth.id(),
                creation_after(earlier),
                "creations are never reused"
            );
            // The submission that moved into this creation is the latest one neither returned
            // nor created before.
            let serial = (1..=self.submitted)
                .rev()
                .find(|serial| {
                    !self.returned.contains(serial)
                        && self.hands.iter().all(|hand| hand.serial != *serial)
                })
                .expect("a creation carries a submitted worker");
            self.hands.push(Hand {
                serial,
                creation: birth.id(),
                origin,
                born: Born::Unsettled,
                asked: Asked::NotYet,
                stop: None,
                recall: Recall::Never,
                relief: Relief::Staying,
                verdict: None,
                notice: Notice::Unpublished,
            });
            self.births.push(birth);
        }

        // ---- questions: one readiness question per committed birth, at its exact endpoint ----
        let questions = turn.sends.worker_initializations.into_requests();
        assert_eq!(questions.len(), owed.questions, "{step:?} from {before:?}");
        for question in questions {
            let position = self.position(question.worker().creation());
            let Born::Moored(mooring) = self.hands[position].born else {
                panic!("readiness is asked only of a committed worker");
            };
            assert!(question.target() == EstablishedRecipient::issued(mooring));
            self.questions.push(question);
        }

        // ---- recalls: exactly the running worker that must leave, asked once ----
        let recalls: Vec<ShutdownId> = turn
            .sends
            .worker_shutdowns
            .into_requests()
            .iter()
            .map(|recall| recall.id)
            .collect();
        let must_leave = self.running().filter(|position| {
            let hand = self.hands[*position];
            matches!(hand.born, Born::Moored(_))
                && hand.recall == Recall::Never
                && (self.closing != Closing::Open
                    || hand.relief == Relief::Relieved
                    || hand.asked == Asked::Refused)
        });
        match must_leave {
            Some(position) => {
                let id = sole(recalls);
                let earlier = self.recalls_seen.len();
                self.recalls_seen.insert(id.0);
                assert_eq!(
                    self.recalls_seen.len(),
                    earlier + 1,
                    "a recall correlation is never reused"
                );
                self.hands[position].recall = Recall::Pending(id);
            }
            None => assert_eq!(recalls, [], "{step:?} from {before:?}: {:?}", self.hands),
        }

        // ---- service: one exact delivery, or one unavailable outcome ----
        let delivered: Vec<(EstablishedRecipient<Counter>, u64)> = turn
            .sends
            .worker_deliveries
            .into_iter()
            .map(|delivery| (delivery.to, delivery.message))
            .collect();
        match owed.delivery {
            Some((mooring, command)) => {
                let (to, message) = sole(delivered);
                assert!(to == EstablishedRecipient::issued(mooring));
                assert_eq!(message, command);
            }
            None => assert_eq!(delivered.len(), 0, "{step:?} from {before:?}"),
        }

        // ---- diagnostics: exactly the stray input, returned whole, with the phase it met ----
        let diagnosed: Vec<(Stray, ProxyPhase)> = turn
            .sends
            .diagnostics
            .into_requests()
            .iter()
            .map(|report| match &report.report {
                ProxyDiagnostic::UnexpectedWorkerStart { phase, .. } => (Stray::Birth, *phase),
                ProxyDiagnostic::UnexpectedWorkerStop { phase, .. } => (Stray::Stop, *phase),
                ProxyDiagnostic::UnexpectedWorkerInitialization { phase, .. } => {
                    (Stray::Answer, *phase)
                }
                ProxyDiagnostic::UnexpectedWorkerShutdown { phase, .. } => (Stray::Recall, *phase),
            })
            .collect();
        let stray: Vec<(Stray, ProxyPhase)> = owed
            .stray
            .map(|stray| (stray, before))
            .into_iter()
            .collect();
        assert_eq!(
            diagnosed, stray,
            "{step:?} from {before:?}: {:?}",
            self.hands
        );

        // ---- the proxy stops exactly when it is closing and the host owes it no answer ----
        let unanswered = self.births.len()
            + self.questions.len()
            + self.recalled().iter().count()
            + self.running().iter().count();
        let ends = match turn.become_ {
            Step::Continue => Course::Continues,
            Step::Goto(never) => match never {},
            Step::Stop(_) => Course::Ends,
        };
        let must_end = if self.closing == Closing::Requested && unanswered == 0 {
            self.closing = Closing::Done;
            Course::Ends
        } else {
            Course::Continues
        };
        assert_eq!(ends, must_end, "{step:?} from {before:?}: {:?}", self.hands);
        if must_end == Course::Ends {
            self.retire(&mut outcomes);
        }

        // ---- owner outcomes ----
        let heard: Vec<Told> = turn
            .sends
            .owner_outcomes
            .into_requests()
            .iter()
            .map(|report| told(&report.report))
            .collect();
        assert_eq!(
            heard, outcomes,
            "{step:?} from {before:?}: {:?}",
            self.hands
        );
        let after = self.post.definition().phase();
        assert_eq!(after, self.phase_owed(), "after {step:?}: {:?}", self.hands);
        if owed.stray.is_some() {
            assert_eq!(after, before, "a stray input changes no phase");
        }
        heard
    }

    /// What a closing proxy publishes for a start that it never reported: no report for a first
    /// start that its direct owner submitted, and one retained report for a replacement start,
    /// whether or not its predecessor's recall was settled when that start ended.
    fn retire(&self, outcomes: &mut Vec<Told>) {
        assert_eq!(
            self.held, None,
            "a held successor was returned when closing began"
        );
        let retained = self.hands.last().map(|hand| (hand.notice, hand.origin));
        if let Some((Notice::Unpublished, Origin::Successor { replaces })) = retained {
            outcomes.push(Told::NextRetained { replaces });
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Permit {
    Granted,
    Refused,
}

/// A readiness question that another proxy asked of its own first worker. Its creation
/// correlation equals that of every proxy's first worker.
fn twin_question() -> InitializeWorker<Clerk> {
    let mut twin = Post::new()
        .initialize()
        .unwrap_or_else(|never| match never {})
        .behavior;
    let started = twin
        .on(ProxyControl::start(Clerk { serial: 0 }))
        .unwrap_or_else(|never| match never {});
    let birth = sole(started.creates);
    let mooring = Mooring {
        quay: 8_000,
        visit: 0,
    };
    let born = twin
        .on(moored(birth.id(), birth.kind(), mooring))
        .unwrap_or_else(|never| match never {});
    sole(born.sends.worker_initializations.into_requests())
}

/// Replay `script` on a new proxy, then try every permitted move of `palette`, to `depth`.
fn walk(script: &mut Vec<Move>, depth: usize, palette: &[Move], walked: &mut u64) {
    let mut stand = Stand::open();
    for step in script.iter() {
        stand.play(*step);
    }
    *walked += 1;
    if depth == 0 {
        return;
    }
    let permitted: Vec<Move> = palette
        .iter()
        .copied()
        .filter(|step| stand.permits(*step) == Permit::Granted)
        .collect();
    for step in permitted {
        script.push(step);
        walk(script, depth - 1, palette, walked);
        script.pop();
    }
}

/// Every interleaving of owner control, service, and host answers, six moves deep from a
/// dormant proxy.
#[test]
fn a_stable_proxy_keeps_its_register_on_every_short_interleaving() {
    let mut walked = 0;
    walk(&mut Vec::new(), 6, &OWNER_AND_HOST_MOVES, &mut walked);
    assert!(walked > 10_000, "only {walked} scripts were walked");
}

/// The same walk with inputs that belong to no request of this proxy: a settled or unknown
/// birth, the pending birth under the kind it was not requested with, a delivered or unknown
/// stop, a settled or unknown recall, and another proxy's answer.
#[test]
fn a_stable_proxy_returns_every_stray_input_without_moving() {
    let palette: Vec<Move> = OWNER_AND_HOST_MOVES
        .iter()
        .chain(STRAY_MOVES.iter())
        .copied()
        .filter(|step| *step != Move::Service && *step != Move::RecallRefused)
        .collect();
    let mut walked = 0;
    walk(&mut Vec::new(), 5, &palette, &mut walked);
    assert!(walked > 10_000, "only {walked} scripts were walked");
}

/// Scripts that reach each stage of readiness, replacement, and closing, so that a short walk
/// from each covers what a walk from a dormant proxy is too shallow to reach.
fn stations() -> Vec<Vec<Move>> {
    let ready = vec![Move::Start, Move::BirthArrives, Move::AnswerReady];
    let held = [ready.clone(), vec![Move::Replace]].concat();
    let launched_early = [held.clone(), vec![Move::WorkerStops]].concat();
    let launched_late = [held.clone(), vec![Move::RecallAccepted, Move::WorkerStops]].concat();
    let asked_early = [launched_early.clone(), vec![Move::BirthArrives]].concat();
    let ready_early = [asked_early.clone(), vec![Move::AnswerReady]].concat();
    let refused_early = [asked_early.clone(), vec![Move::AnswerRefused]].concat();
    let vacated = [ready.clone(), vec![Move::WorkerStops]].concat();
    let replaced_vacancy = [vacated.clone(), vec![Move::Replace]].concat();
    vec![
        ready.clone(),
        held.clone(),
        launched_early.clone(),
        launched_late,
        asked_early.clone(),
        ready_early.clone(),
        refused_early,
        vec![Move::Start, Move::BirthArrives, Move::AnswerRefused],
        vec![Move::Start, Move::WorkerStops, Move::BirthArrives],
        vacated,
        replaced_vacancy,
        vec![Move::Start, Move::Shutdown],
        vec![Move::Start, Move::BirthArrives, Move::Shutdown],
        [ready, vec![Move::Shutdown]].concat(),
        [held, vec![Move::Shutdown]].concat(),
        [launched_early, vec![Move::Shutdown]].concat(),
        [asked_early, vec![Move::Shutdown]].concat(),
        [ready_early, vec![Move::Shutdown]].concat(),
    ]
}

/// Every interleaving five moves deep from each station, and four moves deep with stray inputs.
#[test]
fn a_stable_proxy_keeps_its_register_from_every_station() {
    let with_strays: Vec<Move> = OWNER_AND_HOST_MOVES
        .iter()
        .chain(STRAY_MOVES.iter())
        .copied()
        .collect();
    let mut walked = 0;
    for mut station in stations() {
        walk(&mut station, 5, &OWNER_AND_HOST_MOVES, &mut walked);
        walk(&mut station, 4, &with_strays, &mut walked);
    }
    assert!(walked > 100_000, "only {walked} scripts were walked");
}

/// The complete disposition of an accepted replacement is exactly one owner outcome. A proxy
/// that stops while it still holds the replacement start reports that start as retained,
/// whether or not the predecessor's recall was still unsettled while the start ended.
///
/// Each script ends a replacement start while the predecessor's recall is outstanding, closes
/// the proxy, and then settles what remains.
#[test]
fn a_closing_proxy_reports_every_replacement_start_it_retains() {
    let replacing = [
        Move::Start,
        Move::BirthArrives,
        Move::AnswerReady,
        Move::Replace,
        Move::WorkerStops,
    ];
    let endings: [&[Move]; 4] = [
        &[Move::Shutdown, Move::BirthRefused, Move::RecallAccepted],
        &[Move::BirthRefused, Move::Shutdown, Move::RecallAccepted],
        &[
            Move::BirthArrives,
            Move::AnswerReady,
            Move::Shutdown,
            Move::RecallAccepted,
            Move::RecallAccepted,
            Move::WorkerStops,
        ],
        &[
            Move::BirthArrives,
            Move::Shutdown,
            Move::AnswerStopped,
            Move::RecallAccepted,
            Move::RecallAccepted,
        ],
    ];
    for ending in endings {
        let mut stand = Stand::open();
        let mut last = Vec::new();
        for step in replacing.iter().chain(ending) {
            last = stand.play(*step);
        }
        assert_eq!(stand.closing, Closing::Done, "{ending:?} closes the proxy");
        assert_eq!(
            last,
            [Told::NextRetained {
                replaces: creation_after(0)
            }],
            "after {ending:?}"
        );
    }
}

/// A proxy holds no service command. Each command is either delivered once to the exact ready
/// worker or returned once to the owner with its sender, and a command returned before
/// readiness is not delivered when readiness arrives.
#[test]
fn every_service_command_is_delivered_once_or_returned_once() {
    let script = [
        Move::Service,
        Move::Start,
        Move::Service,
        Move::BirthArrives,
        Move::Service,
        Move::AnswerReady,
        Move::Service,
        Move::Service,
        Move::Replace,
        Move::Service,
        Move::WorkerStops,
        Move::Service,
        Move::RecallAccepted,
        Move::BirthArrives,
        Move::Service,
        Move::AnswerReady,
        Move::Service,
        Move::WorkerStops,
        Move::Service,
        Move::Shutdown,
    ];
    let mut stand = Stand::open();
    let mut returned = Vec::new();
    for step in script {
        let phase = stand.post.definition().phase();
        for outcome in stand.play(step) {
            if let Told::Unavailable { command, .. } = outcome {
                returned.push((command, phase));
            }
        }
    }
    // `play` compared every delivery. Commands 4 and 5 met the first ready worker and command
    // 9 met its successor; every other command came back with the phase it met.
    assert_eq!(
        returned,
        [
            (5_001, ProxyPhase::Dormant),
            (5_002, ProxyPhase::Creating),
            (5_003, ProxyPhase::Initializing),
            (5_006, ProxyPhase::Replacing),
            (5_007, ProxyPhase::Creating),
            (5_008, ProxyPhase::Initializing),
            (5_010, ProxyPhase::EmptyAfter),
        ]
    );
    assert_eq!(stand.closing, Closing::Done);
}

/// Two proxies each ask their first worker for readiness under the same creation correlation.
/// Neither accepts the other's answer, and each then accepts its own.
#[test]
fn another_proxys_readiness_answer_opens_no_service() {
    let mut stand = Stand::open();
    stand.play(Move::Start);
    stand.play(Move::BirthArrives);
    let own = stand.questions[0].worker();
    let foreign = twin_question();
    assert_eq!(own.creation(), foreign.worker().creation());
    assert!(
        own != foreign.worker(),
        "equal creation correlations of two proxies are different worker attempts"
    );
    assert!(stand.questions[0].initialization() != foreign.initialization());
    stand.play(Move::StrayAnswer);
    stand.play(Move::Service);
    let opened = stand.play(Move::AnswerReady);
    assert_eq!(
        opened,
        [Told::First {
            creation: Some(creation_after(0)),
            verdict: Verdict::Ready
        }]
    );
    stand.play(Move::StrayAnswer);
    stand.play(Move::Service);
}

// ---------------------------------------------------------------------------------------------
// FIFO pool: startup slots, restart admission and release, and the drain deadline
// ---------------------------------------------------------------------------------------------

/// One job. It is not `Clone`, so each return is the original.
#[derive(Debug, Eq, PartialEq)]
struct Parcel(u64);

#[derive(Debug, Eq, PartialEq)]
struct Packed(u64);

struct Packer;

impl Protocol for Packer {
    type Addr = Quay;
    type Msg = Assignment<Parcel>;
}

impl BehaviorBase for Packer {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for Packer {
    type Protocol = Self;
    type Event = User<Quay, Assignment<Parcel>>;
    type Sends = InterpreterRequests<ReportToParent<Completion<Packed>>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let packed = Packed(event.message.payload().0);
        Ok(Actions::cont().with_send(event.message.complete(packed)))
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Bay(u8);

/// A source of replacement packers. The host below answers for it.
struct Agency;

impl WorkerSource<Bay, Packer> for Agency {
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

type Line<Source> = FifoPool<Bay, Packer, Source, Infallible, Parcel, Packed, FailOnInterruption>;
type PackerBirth = CreateChild<Quay, StopOnShutdown<Packer>>;

fn hire(_: &Bay) -> Result<WorkerSubmission<Packer>, Never> {
    Ok(WorkerSubmission::new(Packer))
}

/// All that one pool transition emitted, with each request still whole.
struct Seen<Source: WorkerSource<Bay, Packer>> {
    births: Vec<PackerBirth>,
    observed: Vec<CreationId>,
    questions: Vec<InitializeWorker<Packer>>,
    preparations: Vec<PrepareWorkers<Source, Bay, Packer>>,
    schedules: Vec<ScheduleAfter>,
    recalls: Vec<ShutdownId>,
    assignments: usize,
    diagnostics: usize,
    course: Course,
}

fn seen<Source: WorkerSource<Bay, Packer>>(turn: BehaviorActed<Line<Source>>) -> Seen<Source> {
    let turn = turn.unwrap_or_else(|_| panic!("the pool admits every input of this host"));
    Seen {
        births: turn.creates.into_iter().collect(),
        observed: turn
            .sends
            .worker_observations
            .into_requests()
            .iter()
            .map(|observe| observe.child)
            .collect(),
        questions: turn.sends.worker_initializations.into_requests(),
        preparations: turn.sends.worker_preparations.into_items(),
        schedules: turn.sends.restart_schedules.into_items(),
        recalls: turn
            .sends
            .worker_shutdowns
            .into_requests()
            .iter()
            .map(|recall| recall.id)
            .collect(),
        assignments: turn.sends.worker_assignments.len(),
        diagnostics: turn.sends.diagnostics.len(),
        course: match turn.become_ {
            Step::Continue => Course::Continues,
            Step::Goto(never) => match never {},
            Step::Stop(_) => Course::Ends,
        },
    }
}

/// What one admitted or refused recovery looked like from outside.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Recovered {
    /// A successor was created, after this delay when one was scheduled.
    Replaced { delay: Option<Duration> },
    /// No successor was created and the bay retired.
    Denied,
}

/// A FIFO pool and the only host it has.
struct Floor<Source: WorkerSource<Bay, Packer>> {
    line: Active<Line<Source>>,
    opened: Instant,
    moorings: u64,
    /// The current worker of each bay in declaration order, until the bay retires.
    workers: Vec<Option<CreationId>>,
    timers: Vec<ScheduleAfter>,
}

impl<Source: WorkerSource<Bay, Packer>> Floor<Source> {
    /// A pool whose first workers are requested and not yet settled.
    fn open(
        bays: u8,
        startup: usize,
        recovery: PoolRecovery<Source>,
        shutdown: ActorDrainPolicy,
    ) -> (Self, Vec<PackerBirth>) {
        let roles = OrderedRoles::new(Bay(0), (1..bays).map(Bay))
            .unwrap_or_else(|_| panic!("distinct bays"));
        let begun = queue::new(
            hire,
            roles,
            queue::Config {
                startup: StartupLimit::new(startup).expect("a positive startup limit"),
                recovery,
                backlog: BacklogCapacity::new(4),
                dwell: None,
                interruption: FailOnInterruption,
                shutdown,
                diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
            },
        )
        .build()
        .unwrap_or_else(|_| panic!("the first packers are hired"))
        .initialize()
        .unwrap_or_else(|_| panic!("the pool initializes"));
        let births: Vec<PackerBirth> = begun.actions.creates.into_iter().collect();
        let workers = births.iter().map(|birth| Some(birth.id())).collect();
        let floor = Self {
            line: begun.behavior,
            opened: epoch(),
            moorings: 0,
            workers,
            timers: Vec::new(),
        };
        (floor, births)
    }

    fn mooring(&mut self) -> Mooring {
        self.moorings += 1;
        Mooring {
            quay: 300 + self.moorings,
            visit: self.moorings,
        }
    }

    /// Commit every requested birth in one settlement, as the host returns a creation batch.
    fn moor(&mut self, births: Vec<PackerBirth>) -> Seen<Source> {
        let arrivals = births
            .iter()
            .map(|birth| {
                SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::Established(
                    CommittedChild::new(
                        birth.id(),
                        birth.kind(),
                        EstablishedActor::issued(self.mooring()),
                    ),
                )))
            })
            .collect();
        seen(
            self.line
                .on(CreationsSettled::new(CreationSettlement::Settled(arrivals))),
        )
    }

    fn answer(
        &mut self,
        question: InitializeWorker<Packer>,
        outcome: WorkerInitializationOutcome<Packer>,
    ) -> Seen<Source> {
        seen(self.line.on(question.resolve(outcome)))
    }

    fn stop(&mut self, worker: CreationId, at: Instant) -> Seen<Source> {
        seen(
            self.line
                .on(ChildStopped::new(worker, Ok(Exit::Normal), at)),
        )
    }

    fn bay_of(&self, worker: CreationId) -> usize {
        self.workers
            .iter()
            .position(|current| *current == Some(worker))
            .expect("a current worker")
    }

    /// The bays that `questions` ask, in emission order.
    fn asked(&self, questions: &[InitializeWorker<Packer>]) -> Vec<usize> {
        questions
            .iter()
            .map(|question| self.bay_of(question.worker().creation()))
            .collect()
    }

    /// A pool whose every bay has a ready worker.
    fn staffed(
        bays: u8,
        startup: usize,
        recovery: PoolRecovery<Source>,
        shutdown: ActorDrainPolicy,
    ) -> Self {
        let (mut floor, births) = Self::open(bays, startup, recovery, shutdown);
        let mut questions: VecDeque<InitializeWorker<Packer>> = floor.moor(births).questions.into();
        let mut readied = 0;
        while let Some(question) = questions.pop_front() {
            let ready = floor.answer(question, WorkerInitializationOutcome::Ready);
            assert_eq!((ready.diagnostics, ready.course), (0, Course::Continues));
            questions.extend(ready.questions);
            readied += 1;
        }
        assert_eq!(
            readied,
            usize::from(bays),
            "every bay was asked exactly once"
        );
        floor
    }

    /// Stop the worker of `bay` at `at` and answer the whole recovery that follows: the
    /// preparation, the release timer when one is scheduled, and the successor's readiness.
    fn stop_and_recover(&mut self, bay: usize, at: Instant) -> Recovered {
        let worker = self.workers[bay].expect("a bay with a worker");
        let stopped = self.stop(worker, at);
        assert_eq!(
            (
                stopped.births.len(),
                stopped.schedules.len(),
                stopped.diagnostics
            ),
            (0, 0, 0),
            "a stop only asks for a prepared successor"
        );
        let (receipt, starting) = sole(stopped.preparations).start();
        let begun = seen(self.line.transition(FifoEvent::WorkerPreparationStarted(
            SettledItem::Attempted(ItemSettlement::Accepted(receipt)),
        )));
        assert_eq!((begun.births.len(), begun.diagnostics), (0, 0));
        let ControlFlow::Break(preparation) = starting.accept(WorkerSubmission::new(Packer)) else {
            panic!("one bay is prepared by one submission");
        };
        let returned = seen(
            self.line
                .transition(FifoEvent::WorkerPreparationReturned(preparation)),
        );
        assert_eq!(returned.course, Course::Continues);
        let (delay, created) = match (returned.births.len(), returned.schedules.len()) {
            (1, 0) => (None, returned),
            (0, 1) => {
                let schedule = sole(returned.schedules);
                let reused = self
                    .timers
                    .iter()
                    .filter(|earlier| {
                        (earlier.id, earlier.generation) == (schedule.id, schedule.generation)
                    })
                    .count();
                assert_eq!(
                    reused, 0,
                    "a release timer is never armed under an earlier key"
                );
                assert_ne!(
                    (schedule.id, schedule.generation),
                    (TimerId::ZERO, TimerGeneration::ZERO),
                    "a release timer never takes the drain deadline's key"
                );
                self.timers.push(schedule);
                let armed = seen(self.line.transition(FifoEvent::RestartScheduleSettled(
                    SettledItem::Attempted(ItemSettlement::Accepted(TimerScheduled {
                        id: schedule.id,
                        generation: schedule.generation,
                    })),
                )));
                assert_eq!((armed.births.len(), armed.diagnostics), (0, 0));
                let elapsed = seen(
                    self.line
                        .on(TimerElapsed::new(schedule.id, schedule.generation)),
                );
                (Some(schedule.after), elapsed)
            }
            (0, 0) => {
                assert_eq!(
                    returned.diagnostics, 1,
                    "a refused recovery is diagnosed once"
                );
                assert_eq!(returned.questions.len(), 0);
                self.workers[bay] = None;
                return Recovered::Denied;
            }
            other => panic!("a recovery creates or schedules once, not {other:?}"),
        };
        assert_eq!(created.diagnostics, 0);
        let birth = sole(created.births);
        assert_eq!(created.observed, [birth.id()]);
        assert_eq!(
            birth.kind(),
            CreationKind::Replacement { previous: worker },
            "a successor names the worker it replaces"
        );
        self.workers[bay] = Some(birth.id());
        let moored = self.moor(vec![birth]);
        let ready = self.answer(sole(moored.questions), WorkerInitializationOutcome::Ready);
        assert_eq!((ready.diagnostics, ready.course), (0, Course::Continues));
        Recovered::Replaced { delay }
    }
}

fn permanent(limit: RestartLimit, delay: RestartRelease) -> PoolRecovery<Agency> {
    PoolRecovery::permanent(
        Agency,
        RecoveryPolicy {
            limit,
            delay,
            failure: PoolFailureReaction::RetireRole,
        },
    )
}

// --- startup slots ---------------------------------------------------------------------------

/// How one readiness question of the startup walk is answered.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Reply {
    Ready,
    Refused,
    StoppedInside,
    /// The observer reports the stop first, and the answer then says ready.
    StoppedThenReady,
}

const REPLIES: [Reply; 4] = [
    Reply::Ready,
    Reply::Refused,
    Reply::StoppedInside,
    Reply::StoppedThenReady,
];

/// The starts a pool may have in flight: the bays whose readiness question is unanswered, at
/// most the startup limit, and the bays still waiting for a slot in declaration order.
struct Yard {
    limit: usize,
    asking: Vec<usize>,
    waiting: VecDeque<usize>,
}

impl Yard {
    fn new(limit: usize, bays: usize) -> Self {
        Self {
            limit,
            asking: Vec::new(),
            waiting: (0..bays).collect(),
        }
    }

    /// The bays that must be asked now, in the order they must be asked.
    fn admit(&mut self) -> Vec<usize> {
        let mut admitted = Vec::new();
        while self.asking.len() < self.limit {
            let Some(bay) = self.waiting.pop_front() else {
                break;
            };
            self.asking.push(bay);
            admitted.push(bay);
        }
        admitted
    }

    /// The bay no longer occupies a slot: its question was answered or its worker stopped.
    fn released(&mut self, bay: usize) {
        self.asking.retain(|asking| *asking != bay);
    }
}

/// Every order of every answer for four bays under each startup limit. After each answer the
/// pool must ask exactly the bays that the freed slots admit, in declaration order, and a bay
/// is never asked twice. A stop that precedes its answer frees the slot in its own transition.
#[test]
fn a_pool_asks_at_most_its_startup_limit_and_refills_every_freed_slot() {
    const BAYS: usize = 4;
    for limit in 1..=BAYS + 1 {
        // Which pending question is answered next, and how.
        for plan in 0..REPLIES.len().pow(4) * 2_usize.pow(4) {
            let mut floor: Floor<Never>;
            let births;
            (floor, births) = Floor::open(
                4,
                limit,
                PoolRecovery::temporary(PoolFailureReaction::RetireRole),
                ActorDrainPolicy::WaitForActorGraph,
            );
            let mut yard = Yard::new(limit, BAYS);
            let moored = floor.moor(births);
            let mut pending: Vec<InitializeWorker<Packer>> = Vec::new();
            let mut due = yard.admit();
            let mut emitted = moored.questions;
            let mut choices = plan;
            for _ in 0..BAYS {
                assert_eq!(floor.asked(&emitted), due, "limit {limit}, plan {plan}");
                pending.append(&mut emitted);
                assert!(pending.len() <= limit);

                let pick = (choices % 2).min(pending.len() - 1);
                choices /= 2;
                let reply = REPLIES[choices % REPLIES.len()];
                choices /= REPLIES.len();
                let question = pending.remove(pick);
                let worker = question.worker().creation();
                let bay = floor.bay_of(worker);
                let at = floor.opened + nanos(u64::try_from(bay).expect("a short roster"));
                let stopped = ChildStopped::new(worker, Ok(Exit::Normal), at);
                // The slot is freed once: by an early stop, or else by the answer. A late answer
                // after an early stop therefore finds nothing to refill.
                yard.released(bay);
                let refill = yard.admit();
                let (answered, due_after_answer) = match reply {
                    Reply::Ready => (
                        floor.answer(question, WorkerInitializationOutcome::Ready),
                        refill,
                    ),
                    Reply::Refused => (
                        floor.answer(
                            question,
                            WorkerInitializationOutcome::EffectsRejected(
                                WorkerInitializationFailure::EffectsRejected,
                            ),
                        ),
                        refill,
                    ),
                    Reply::StoppedInside => (
                        floor.answer(question, WorkerInitializationOutcome::Stopped(stopped)),
                        refill,
                    ),
                    Reply::StoppedThenReady => {
                        let early = floor.stop(worker, at);
                        assert_eq!(early.births.len(), 0);
                        assert_eq!(
                            floor.asked(&early.questions),
                            refill,
                            "limit {limit}, plan {plan}: the stop itself refills the slot"
                        );
                        pending.extend(early.questions);
                        (
                            floor.answer(question, WorkerInitializationOutcome::Ready),
                            Vec::new(),
                        )
                    }
                };
                assert_eq!(
                    answered.births.len(),
                    0,
                    "a temporary recovery creates no worker"
                );
                due = due_after_answer;
                emitted = answered.questions;
            }
            assert_eq!(emitted.len(), 0);
            assert_eq!(due, []);
        }
    }
}

/// `docs/actor-laws/fifo-pool.md`: "Stop or forced transfer in `Initializing` releases its
/// occupied slot once." With one startup slot and two bays, the stop of the initializing
/// worker must therefore let the waiting bay be asked in that same transition, and the late
/// answer must not ask anybody again.
#[test]
fn a_stop_during_initialization_releases_the_startup_slot() {
    let (mut floor, births): (Floor<Never>, _) = Floor::open(
        2,
        1,
        PoolRecovery::temporary(PoolFailureReaction::RetireRole),
        ActorDrainPolicy::WaitForActorGraph,
    );
    let first = sole(floor.moor(births).questions);
    let worker = first.worker().creation();
    assert_eq!(floor.bay_of(worker), 0);
    let at = floor.opened;
    let stopped = floor.stop(worker, at);
    assert_eq!(
        floor.asked(&stopped.questions),
        [1],
        "the stop freed the only startup slot"
    );
    let late = floor.answer(first, WorkerInitializationOutcome::Ready);
    assert_eq!(late.questions.len(), 0, "a freed slot is not freed again");
}

/// A worker that stops before it is ready never becomes ready: with a permanent recovery its
/// late answer, whatever it says, begins exactly one recovery.
#[test]
fn readiness_after_a_stop_begins_one_recovery_and_no_service() {
    for reply in [Reply::Ready, Reply::Refused, Reply::StoppedInside] {
        let limit = RestartLimit::new(3, Duration::from_secs(10));
        let (mut floor, births) = Floor::open(
            1,
            1,
            permanent(limit, RestartRelease::immediate()),
            ActorDrainPolicy::WaitForActorGraph,
        );
        let question = sole(floor.moor(births).questions);
        let worker = question.worker().creation();
        let at = floor.opened;
        let early = floor.stop(worker, at);
        assert_eq!(
            (
                early.preparations.len(),
                early.births.len(),
                early.diagnostics
            ),
            (0, 0, 0),
            "the stop waits for the answer that is still owed"
        );
        let outcome = match reply {
            Reply::Ready | Reply::StoppedThenReady => WorkerInitializationOutcome::Ready,
            Reply::Refused => WorkerInitializationOutcome::EffectsRejected(
                WorkerInitializationFailure::EffectsRejected,
            ),
            Reply::StoppedInside => WorkerInitializationOutcome::Stopped(ChildStopped::new(
                worker,
                Ok(Exit::Normal),
                at + nanos(1),
            )),
        };
        let answered = floor.answer(question, outcome);
        assert_eq!(
            (
                answered.preparations.len(),
                answered.recalls.len(),
                answered.assignments,
                answered.course
            ),
            (1, 0, 0, Course::Continues),
            "{reply:?} after a stop"
        );
    }
}

// --- startup slots of both direct-worker pools ------------------------------------------------

type Keyed = KeyedPool<
    Bay,
    Packer,
    Agency,
    fn(&u8) -> Bay,
    Infallible,
    u8,
    Parcel,
    Packed,
    FailOnInterruption,
>;
type PackersMoored = CreationsSettled<Quay, StopOnShutdown<Packer>>;

/// What one pool transition asks of its host while workers start.
struct Startup {
    births: Vec<PackerBirth>,
    questions: Vec<InitializeWorker<Packer>>,
    preparations: usize,
    recalls: Vec<ShutdownId>,
    diagnostics: usize,
    course: Course,
}

/// A direct-worker pool seen only through what its workers report while they start.
trait StartupPool: Sized {
    const NAME: &'static str;

    fn open(bays: u8, limit: usize, recovery: PoolRecovery<Agency>) -> (Self, Startup);
    fn moored(&mut self, births: PackersMoored) -> Startup;
    fn answered(&mut self, report: WorkerInitializationReport<Packer>) -> Startup;
    fn stopped(&mut self, stopped: ChildStopped<Quay>) -> Startup;
    fn recall_settled(&mut self, settled: EstablishedShutdownResolved<Packer>) -> Startup;
    fn close(&mut self) -> Startup;
}

macro_rules! startup {
    ($turn:expr) => {{
        let turn = $turn.unwrap_or_else(|_| panic!("the pool admits every input of this host"));
        Startup {
            births: turn.creates.into_iter().collect(),
            questions: turn.sends.worker_initializations.into_requests(),
            preparations: turn.sends.worker_preparations.len(),
            recalls: turn
                .sends
                .worker_shutdowns
                .into_requests()
                .iter()
                .map(|recall| recall.id)
                .collect(),
            diagnostics: turn.sends.diagnostics.len(),
            course: match turn.become_ {
                Step::Continue => Course::Continues,
                Step::Goto(never) => match never {},
                Step::Stop(_) => Course::Ends,
            },
        }
    }};
}

macro_rules! startup_inputs {
    ($shutdown:expr) => {
        fn moored(&mut self, births: PackersMoored) -> Startup {
            startup!(self.on(births))
        }

        fn answered(&mut self, report: WorkerInitializationReport<Packer>) -> Startup {
            startup!(self.on(report))
        }

        fn stopped(&mut self, stopped: ChildStopped<Quay>) -> Startup {
            startup!(self.on(stopped))
        }

        fn recall_settled(&mut self, settled: EstablishedShutdownResolved<Packer>) -> Startup {
            startup!(self.on(settled))
        }

        fn close(&mut self) -> Startup {
            startup!(self.receive(Quay(1), $shutdown))
        }
    };
}

fn bays(count: u8) -> OrderedRoles<Bay> {
    OrderedRoles::new(Bay(0), (1..count).map(Bay)).unwrap_or_else(|_| panic!("distinct bays"))
}

impl StartupPool for Active<Line<Agency>> {
    const NAME: &'static str = "FifoPool";

    fn open(count: u8, limit: usize, recovery: PoolRecovery<Agency>) -> (Self, Startup) {
        let begun = queue::new(
            hire,
            bays(count),
            queue::Config {
                startup: StartupLimit::new(limit).expect("a positive startup limit"),
                recovery,
                backlog: BacklogCapacity::new(4),
                dwell: None,
                interruption: FailOnInterruption,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
            },
        )
        .build()
        .unwrap_or_else(|_| panic!("the first packers are hired"))
        .initialize()
        .unwrap_or_else(|_| panic!("the pool initializes"));
        let opened = startup!(Ok::<_, Never>(begun.actions));
        (begun.behavior, opened)
    }

    startup_inputs!(FifoCommand::shutdown());
}

impl StartupPool for Active<Keyed> {
    const NAME: &'static str = "KeyedPool";

    fn open(count: u8, limit: usize, recovery: PoolRecovery<Agency>) -> (Self, Startup) {
        let selector: fn(&u8) -> Bay = |key| Bay(*key);
        let begun = router::new(
            hire,
            bays(count),
            selector,
            router::Config {
                startup: StartupLimit::new(limit).expect("a positive startup limit"),
                recovery,
                backlog: BacklogCapacity::new(4),
                bindings: BindingCapacity::new(4).expect("a positive binding capacity"),
                dwell: None,
                interruption: FailOnInterruption,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
            },
        )
        .unwrap_or_else(|_| panic!("the first packers are hired"))
        .initialize()
        .unwrap_or_else(|_| panic!("the pool initializes"));
        let opened = startup!(Ok::<_, Never>(begun.actions));
        (begun.behavior, opened)
    }

    startup_inputs!(KeyedCommand::shutdown());
}

/// One report the host makes about a bay's first worker.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Report {
    Stops,
    Ready,
    Refused,
    StoppedInside,
}

/// What the host already reported about one bay's first worker.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct Reported {
    stop: Option<Instant>,
    answer: Option<Report>,
}

/// A pool of `P` with the questions its host has not answered, beside the yard that says which
/// bays must be asked and the plain record of what was reported for each.
struct Opening<P> {
    pool: P,
    opened: Instant,
    workers: Vec<CreationId>,
    questions: Vec<InitializeWorker<Packer>>,
    reported: Vec<Reported>,
    yard: Yard,
}

impl<P: StartupPool> Opening<P> {
    /// Every first worker is committed in one batch, as the host returns a creation batch.
    fn begin(count: u8, limit: usize, recovery: PoolRecovery<Agency>) -> Self {
        let (mut pool, opened) = P::open(count, limit, recovery);
        let workers: Vec<CreationId> = opened.births.iter().map(CreateChild::id).collect();
        let arrivals = opened
            .births
            .iter()
            .zip(0_u64..)
            .map(|(birth, visit)| {
                SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::Established(
                    CommittedChild::new(
                        birth.id(),
                        birth.kind(),
                        EstablishedActor::issued(Mooring { quay: 600, visit }),
                    ),
                )))
            })
            .collect();
        let moored = pool.moored(CreationsSettled::new(CreationSettlement::Settled(arrivals)));
        let mut opening = Self {
            pool,
            opened: epoch(),
            reported: vec![Reported::default(); workers.len()],
            yard: Yard::new(limit, workers.len()),
            workers,
            questions: Vec::new(),
        };
        opening.admit(moored.questions, &[]);
        opening
    }

    fn bay_of(&self, worker: CreationId) -> usize {
        self.workers
            .iter()
            .position(|known| *known == worker)
            .expect("a first worker of this pool")
    }

    /// The pool must ask exactly the bays that the free slots admit, in declaration order.
    fn admit(&mut self, questions: Vec<InitializeWorker<Packer>>, script: &[(usize, Report)]) {
        let asked: Vec<usize> = questions
            .iter()
            .map(|question| self.bay_of(question.worker().creation()))
            .collect();
        assert_eq!(asked, self.yard.admit(), "{} after {script:?}", P::NAME);
        self.questions.extend(questions);
    }

    /// Whether the host can still make this report: a worker stops once, and only a worker
    /// that was asked has an answer to give.
    fn permits(&self, bay: usize, report: Report) -> Permit {
        let owed = self
            .questions
            .iter()
            .find(|question| question.worker().creation() == self.workers[bay]);
        match (report, self.reported[bay].stop, owed) {
            (Report::Stops, None, _)
            | (Report::Ready | Report::Refused | Report::StoppedInside, _, Some(_)) => {
                Permit::Granted
            }
            (Report::Stops, Some(_), _) | (_, _, None) => Permit::Refused,
        }
    }

    fn take_question(&mut self, bay: usize) -> InitializeWorker<Packer> {
        let position = self
            .questions
            .iter()
            .position(|question| question.worker().creation() == self.workers[bay])
            .expect("a permitted answer");
        self.questions.remove(position)
    }

    fn play(&mut self, script: &[(usize, Report)]) {
        let (bay, report) = *script.last().expect("a script with a last step");
        let worker = self.workers[bay];
        let at = self.opened + nanos(u64::try_from(script.len()).expect("a short script"));
        let before = self.reported[bay];
        let turn = match report {
            Report::Stops => {
                self.reported[bay].stop = Some(at);
                // A waiting worker that stops leaves the line; an asked one frees its slot.
                self.yard.waiting.retain(|waiting| *waiting != bay);
                self.pool
                    .stopped(ChildStopped::new(worker, Ok(Exit::Normal), at))
            }
            Report::Ready | Report::Refused | Report::StoppedInside => {
                let outcome = match report {
                    Report::Refused => WorkerInitializationOutcome::EffectsRejected(
                        WorkerInitializationFailure::EffectsRejected,
                    ),
                    Report::StoppedInside => {
                        self.reported[bay].stop = before.stop.or(Some(at));
                        WorkerInitializationOutcome::Stopped(ChildStopped::new(
                            worker,
                            Ok(Exit::Normal),
                            at,
                        ))
                    }
                    Report::Ready | Report::Stops => WorkerInitializationOutcome::Ready,
                };
                self.reported[bay].answer = Some(report);
                let question = self.take_question(bay);
                self.pool.answered(question.resolve(outcome))
            }
        };
        self.yard.released(bay);
        assert_eq!(turn.births.len(), 0, "{} after {script:?}", P::NAME);
        let recalled = usize::from(report == Report::Refused && before.stop.is_none());
        assert_eq!(
            turn.recalls.len(),
            recalled,
            "{} after {script:?}: only a running worker that was refused is recalled",
            P::NAME
        );
        assert_eq!(turn.course, Course::Continues, "{} {script:?}", P::NAME);
        self.admit(turn.questions, script);
    }
}

fn walk_startup<P: StartupPool>(
    limit: usize,
    script: &mut Vec<(usize, Report)>,
    finished: &mut u64,
) {
    const BAYS: u8 = 3;
    let mut opening = Opening::<P>::begin(
        BAYS,
        limit,
        PoolRecovery::temporary(PoolFailureReaction::RetireRole),
    );
    for played in 1..=script.len() {
        opening.play(&script[..played]);
    }
    let permitted: Vec<(usize, Report)> = (0..usize::from(BAYS))
        .flat_map(|bay| {
            [
                Report::Stops,
                Report::Ready,
                Report::Refused,
                Report::StoppedInside,
            ]
            .map(|report| (bay, report))
        })
        .filter(|(bay, report)| opening.permits(*bay, *report) == Permit::Granted)
        .collect();
    if permitted.is_empty() {
        assert_eq!(opening.questions.len(), 0);
        assert_eq!(opening.yard.waiting, [], "every bay had its turn");
        *finished += 1;
    }
    for step in permitted {
        script.push(step);
        walk_startup::<P>(limit, script, finished);
        script.pop();
    }
}

/// Every interleaving of stops and answers for three bays, to the end, under each startup
/// limit and for both direct-worker pools. A slot is occupied from a bay's question until its
/// answer or its worker's stop, whichever is first, and the waiting bays are asked in
/// declaration order in the very transition that frees a slot.
#[test]
fn both_pools_free_a_startup_slot_once_on_every_order_of_stops_and_answers() {
    for limit in 1..=4 {
        let mut fifo = 0;
        walk_startup::<Active<Line<Agency>>>(limit, &mut Vec::new(), &mut fifo);
        let mut keyed = 0;
        walk_startup::<Active<Keyed>>(limit, &mut Vec::new(), &mut keyed);
        assert!(fifo > 1_000, "only {fifo} scripts reached their end");
        assert_eq!(fifo, keyed, "both pools permit the same reports");
    }
}

fn an_early_stop_refills_the_slot<P: StartupPool>() {
    let limit = RestartLimit::new(3, Duration::from_secs(10));
    let mut opening = Opening::<P>::begin(3, 1, permanent(limit, RestartRelease::immediate()));
    let first = opening.take_question(0);
    let stopped = ChildStopped::new(opening.workers[0], Ok(Exit::Normal), opening.opened);

    let early = opening.pool.stopped(stopped);
    let asked: Vec<CreationId> = early
        .questions
        .iter()
        .map(|question| question.worker().creation())
        .collect();
    assert_eq!(asked, [opening.workers[1]], "{}", P::NAME);
    assert_eq!(
        (early.preparations, early.recalls.len(), early.diagnostics),
        (0, 0, 0),
        "{}: recovery waits for the answer that is still owed",
        P::NAME
    );

    let repeated = opening.pool.stopped(stopped);
    assert_eq!(
        (repeated.questions.len(), repeated.diagnostics),
        (0, 1),
        "{}: one stop frees one slot",
        P::NAME
    );

    let late = opening
        .pool
        .answered(first.resolve(WorkerInitializationOutcome::Ready));
    assert_eq!(
        (
            late.questions.len(),
            late.preparations,
            late.diagnostics,
            late.course
        ),
        (0, 1, 1, Course::Continues),
        "{}: late readiness begins the recovery and asks nobody",
        P::NAME
    );
}

/// The stop of an initializing worker lets the next waiting bay be asked at once, in both
/// pools. Neither a repeated stop nor the late answer frees that slot again.
#[test]
fn both_pools_refill_the_startup_slot_of_a_worker_that_stops_early() {
    an_early_stop_refills_the_slot::<Active<Line<Agency>>>();
    an_early_stop_refills_the_slot::<Active<Keyed>>();
}

/// When the worker's own stop arrives, next to the answer that names another worker's.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum OwnStop {
    BeforeTheAnswer,
    AfterTheAnswer,
}

/// The host answers a bay's only question with the stop of its neighbour. Returns what the
/// pool emitted over the whole script, and the pool once the host owes it nothing for bay 0.
fn misreport<P: StartupPool>(order: OwnStop) -> (Opening<P>, Vec<Startup>) {
    let limit = RestartLimit::new(3, Duration::from_secs(10));
    let mut opening = Opening::<P>::begin(2, 1, permanent(limit, RestartRelease::immediate()));
    let question = opening.take_question(0);
    let own = ChildStopped::new(opening.workers[0], Ok(Exit::Normal), opening.opened);
    let neighbours = ChildStopped::new(opening.workers[1], Ok(Exit::Normal), opening.opened);
    let misreported = question.resolve(WorkerInitializationOutcome::Stopped(neighbours));
    let turns = match order {
        OwnStop::BeforeTheAnswer => {
            let stopped = opening.pool.stopped(own);
            let returned = opening.pool.answered(misreported);
            assert_eq!(
                (returned.diagnostics, returned.course),
                (1, Course::Continues),
                "{}: the contradictory answer is returned once",
                P::NAME
            );
            vec![stopped, returned]
        }
        OwnStop::AfterTheAnswer => {
            let returned = opening.pool.answered(misreported);
            assert_eq!(
                (returned.diagnostics, returned.course),
                (1, Course::Continues),
                "{}: the contradictory answer is returned once",
                P::NAME
            );
            let recalls = returned.recalls.clone();
            let mut turns = vec![returned, opening.pool.stopped(own)];
            for recall in recalls {
                turns.push(
                    opening
                        .pool
                        .recall_settled(EstablishedShutdownResolved::accepted(recall)),
                );
            }
            turns
        }
    };
    (opening, turns)
}

fn a_misreported_stop_leaks_no_slot<P: StartupPool>() {
    for order in [OwnStop::BeforeTheAnswer, OwnStop::AfterTheAnswer] {
        let (opening, turns) = misreport::<P>(order);
        let asked: Vec<CreationId> = turns
            .iter()
            .flat_map(|turn| &turn.questions)
            .map(|question| question.worker().creation())
            .collect();
        assert_eq!(
            asked,
            [opening.workers[1]],
            "{} {order:?}: the slot is freed exactly once",
            P::NAME
        );
    }
}

/// An answer whose stop names another worker is returned whole and is no evidence about that
/// other worker. Whatever the order, the worker's own stop frees its startup slot once.
#[test]
fn an_answer_with_another_workers_stop_leaks_no_startup_slot() {
    a_misreported_stop_leaks_no_slot::<Active<Line<Agency>>>();
    a_misreported_stop_leaks_no_slot::<Active<Keyed>>();
}

fn a_misreported_stop_strands_no_role<P: StartupPool>(order: OwnStop) {
    let (_, turns) = misreport::<P>(order);
    let preparations: usize = turns.iter().map(|turn| turn.preparations).sum();
    assert_eq!(
        preparations,
        1,
        "{} {order:?}: the bay's worker stopped and its one answer returned, so its permanent \
         recovery begins",
        P::NAME
    );
}

/// `docs/keyed-pool.md`: "While the pool still waits for that worker's creation or
/// initialization report, it keeps the stop until the report returns" and "When the report
/// returns, its owned values go to diagnostics and the role recovers or retires as it does
/// after any other stop."
///
/// An `InitializeWorker` is resolved by value and returns one report. Once that report came
/// back, even naming another worker's stop, no later report can arrive, so a worker that
/// stopped must begin its one recovery instead of waiting for an answer nobody owes.
#[test]
fn a_fifo_role_that_stopped_recovers_when_its_answer_names_another_worker() {
    a_misreported_stop_strands_no_role::<Active<Line<Agency>>>(OwnStop::BeforeTheAnswer);
}

/// The same law for `KeyedPool`.
#[test]
fn a_keyed_role_that_stopped_recovers_when_its_answer_names_another_worker() {
    a_misreported_stop_strands_no_role::<Active<Keyed>>(OwnStop::BeforeTheAnswer);
}

/// The same law when the worker's own stop arrives after the contradictory answer.
#[test]
fn a_fifo_role_that_stops_after_an_answer_naming_another_worker_recovers() {
    a_misreported_stop_strands_no_role::<Active<Line<Agency>>>(OwnStop::AfterTheAnswer);
}

/// The same law for `KeyedPool`.
#[test]
fn a_keyed_role_that_stops_after_an_answer_naming_another_worker_recovers() {
    a_misreported_stop_strands_no_role::<Active<Keyed>>(OwnStop::AfterTheAnswer);
}

/// Where a contradictory answer falls in a drain.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Misreport {
    BeforeShutdownAndAfterItsStop,
    BeforeShutdown,
    DuringTheDrain,
}

fn a_misreported_stop_does_not_hold_the_drain<P: StartupPool>(misreport: Misreport) {
    let mut opening = Opening::<P>::begin(
        1,
        1,
        PoolRecovery::temporary(PoolFailureReaction::RetireRole),
    );
    let question = opening.take_question(0);
    let own = ChildStopped::new(opening.workers[0], Ok(Exit::Normal), opening.opened);
    let strangers = ChildStopped::new(creation_after(60), Ok(Exit::Normal), opening.opened);
    let misreported = question.resolve(WorkerInitializationOutcome::Stopped(strangers));
    let context = format!("{} {misreport:?}", P::NAME);
    let (returned, last) = match misreport {
        Misreport::BeforeShutdownAndAfterItsStop => {
            opening.pool.stopped(own);
            let returned = opening.pool.answered(misreported);
            let closing = opening.pool.close();
            assert_eq!(
                closing.recalls,
                [],
                "{context}: a stopped worker is not recalled"
            );
            (returned, closing)
        }
        Misreport::BeforeShutdown | Misreport::DuringTheDrain => {
            let (returned, recall) = if misreport == Misreport::BeforeShutdown {
                let mut returned = opening.pool.answered(misreported);
                let mut recalls = mem::take(&mut returned.recalls);
                recalls.append(&mut opening.pool.close().recalls);
                (returned, sole(recalls))
            } else {
                let recalled = sole(opening.pool.close().recalls);
                (opening.pool.answered(misreported), recalled)
            };
            let settled = opening
                .pool
                .recall_settled(EstablishedShutdownResolved::accepted(recall));
            assert_eq!(settled.course, Course::Continues, "{context}");
            (returned, opening.pool.stopped(own))
        }
    };
    assert_eq!(
        returned.diagnostics, 1,
        "{context}: the contradictory answer is returned once"
    );
    assert_eq!(
        last.course,
        Course::Ends,
        "{context}: the worker stopped and the host owes nothing more"
    );
}

/// A contradictory answer spends the bay's only question. An unbounded drain must still end
/// with the worker's own stop, because nobody owes the pool another answer.
#[test]
fn an_answer_with_another_workers_stop_does_not_hold_the_drain() {
    for misreport in [
        Misreport::BeforeShutdownAndAfterItsStop,
        Misreport::BeforeShutdown,
        Misreport::DuringTheDrain,
    ] {
        a_misreported_stop_does_not_hold_the_drain::<Active<Line<Agency>>>(misreport);
        a_misreported_stop_does_not_hold_the_drain::<Active<Keyed>>(misreport);
    }
}

// --- restart admission -----------------------------------------------------------------------

/// Stop workers at the scripted stamps and compare each recovery with the ledger and with the
/// published sliding window. The budget is the pool's, so any bay's stop is charged to it.
fn replay_pool_restarts(allowance: u32, window: Duration, stamps: &[u64]) {
    let limit = RestartLimit::new(allowance, window);
    let bays = u8::try_from(stamps.len() + 1).expect("a short script");
    let mut floor = Floor::staffed(
        bays,
        1,
        permanent(limit, RestartRelease::immediate()),
        ActorDrainPolicy::WaitForActorGraph,
    );
    let mut ledger = StampLedger::default();
    let mut published = SlidingRestartWindow::new(limit);
    for (position, stamp) in stamps.iter().enumerate() {
        let bay = floor
            .workers
            .iter()
            .position(Option::is_some)
            .expect("more bays than stops");
        let at = floor.opened + nanos(*stamp);
        let recovered = floor.stop_and_recover(bay, at);
        let expected = ledger.judge(allowance, window, u128::from(*stamp));
        let recorded = published.record(at);
        assert_eq!(recorded, expected, "stop {position} of {stamps:?}");
        let admitted = match recovered {
            Recovered::Replaced { delay: None } => RestartWindowVerdict::WithinLimit,
            Recovered::Denied => RestartWindowVerdict::Exceeded,
            Recovered::Replaced { delay: Some(_) } => panic!("an immediate release has no timer"),
        };
        assert_eq!(
            admitted, expected,
            "stop {position} of {stamps:?} with {allowance} per {window:?}"
        );
    }
}

/// Every script of four stops over stamps on, just inside, and just outside the window edge,
/// including stamps that repeat and stamps that run backward.
#[test]
fn a_pool_admits_recoveries_exactly_as_the_sliding_window_does() {
    const STAMPS: [u64; 6] = [0, 1, 10, 11, 20, 21];
    for allowance in [0, 1, 2] {
        for serial in 0..STAMPS.len().pow(4) {
            let mut script = [0; 4];
            let mut rest = serial;
            for stamp in &mut script {
                *stamp = STAMPS[rest % STAMPS.len()];
                rest /= STAMPS.len();
            }
            replay_pool_restarts(allowance, EDGE_WINDOW, &script);
        }
    }
}

/// The pool's window edge, to the nanosecond: a recovery charged at `t` still counts for a
/// stop at `t + window` and no longer for one at `t + window + 1ns`.
#[test]
fn a_pool_counts_a_recovery_up_to_and_including_the_window_edge() {
    let window = Duration::from_secs(5);
    let edge = u64::try_from(window.as_nanos()).expect("five seconds of nanoseconds");
    for (second_stop, verdict) in [
        (edge - 1, Recovered::Denied),
        (edge, Recovered::Denied),
        (edge + 1, Recovered::Replaced { delay: None }),
    ] {
        let mut floor = Floor::staffed(
            2,
            1,
            permanent(RestartLimit::new(1, window), RestartRelease::immediate()),
            ActorDrainPolicy::WaitForActorGraph,
        );
        let opened = floor.opened;
        let first = floor.stop_and_recover(0, opened);
        assert_eq!(first, Recovered::Replaced { delay: None });
        let second = floor.stop_and_recover(0, opened + nanos(second_stop));
        assert_eq!(
            second, verdict,
            "a second stop {second_stop}ns after the first"
        );
    }
}

proptest! {
    #![proptest_config(unpersisted())]
    #[test]
    fn a_pool_and_the_sliding_window_agree_on_generated_stops(
        allowance in prop_oneof![Just(0_u32), Just(1), Just(2), Just(3), Just(u32::MAX)],
        window in prop_oneof![Just(Duration::ZERO), Just(nanos(1)), Just(nanos(7)), Just(Duration::MAX)],
        stamps in prop::collection::vec(0_u64..30, 0..9),
    ) {
        replay_pool_restarts(allowance, window, &stamps);
    }
}

// --- restart release -------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Growth {
    Immediate,
    Constant(Duration),
    Linear {
        initial: Duration,
        maximum: Duration,
    },
    Exponential {
        initial: Duration,
        maximum: Duration,
    },
}

impl Growth {
    fn release(self) -> RestartRelease {
        match self {
            Self::Immediate => RestartRelease::immediate(),
            Self::Constant(delay) => RestartRelease::constant(delay).expect("a positive delay"),
            Self::Linear { initial, maximum } => {
                RestartRelease::linear(initial, maximum).expect("an ordered growth")
            }
            Self::Exponential { initial, maximum } => {
                RestartRelease::exponential(initial, maximum).expect("an ordered growth")
            }
        }
    }
}

fn span(nanoseconds: u128) -> Option<Duration> {
    let seconds = u64::try_from(nanoseconds / 1_000_000_000).ok()?;
    let rest = u32::try_from(nanoseconds % 1_000_000_000).ok()?;
    Some(Duration::new(seconds, rest))
}

/// The recovery a release schedule owes for the `ordinal`-th admitted recovery of one bay,
/// counted from one over the bay's whole life, by repeated addition and repeated doubling.
///
/// A linear delay that no `Duration` can hold is a typed refusal. An exponential delay beyond
/// every representable duration is the maximum.
fn release_delay(growth: Growth, ordinal: u32) -> Recovered {
    let delay = match growth {
        Growth::Immediate => None,
        Growth::Constant(delay) => Some(delay),
        Growth::Linear { initial, maximum } => {
            let mut sum = 0_u128;
            for _ in 0..ordinal {
                sum += initial.as_nanos();
            }
            match span(sum) {
                Some(delay) => Some(delay.min(maximum)),
                None => return Recovered::Denied,
            }
        }
        Growth::Exponential { initial, maximum } => {
            let mut delay = initial;
            for _ in 1..ordinal {
                delay = delay
                    .checked_add(delay)
                    .map_or(maximum, |doubled| doubled.min(maximum));
            }
            Some(delay.min(maximum))
        }
    };
    Recovered::Replaced { delay }
}

/// One bay recovers `streak` times. Each successor becomes ready before it stops again, and no
/// stop is ever refused by the window, so only the release schedule decides each recovery.
fn replay_release_streak(growth: Growth, streak: u32) {
    let limit = RestartLimit::new(u32::MAX, Duration::ZERO);
    let mut floor = Floor::staffed(
        1,
        1,
        permanent(limit, growth.release()),
        ActorDrainPolicy::WaitForActorGraph,
    );
    for ordinal in 1..=streak {
        let at = floor.opened + nanos(u64::from(ordinal));
        let recovered = floor.stop_and_recover(0, at);
        let expected = release_delay(growth, ordinal);
        assert_eq!(recovered, expected, "recovery {ordinal} under {growth:?}");
        if expected == Recovered::Denied {
            return;
        }
    }
}

#[test]
fn immediate_and_constant_releases_never_change_over_a_long_streak() {
    replay_release_streak(Growth::Immediate, 40);
    replay_release_streak(Growth::Constant(nanos(1)), 40);
    replay_release_streak(Growth::Constant(Duration::from_secs(3)), 40);
    replay_release_streak(Growth::Constant(Duration::MAX), 3);
}

#[test]
fn a_linear_release_grows_by_its_initial_delay_up_to_its_maximum() {
    let second = Duration::from_secs(1);
    let capped = Growth::Linear {
        initial: second,
        maximum: Duration::from_millis(4_500),
    };
    let delays: Vec<Recovered> = (1..=6)
        .map(|ordinal| release_delay(capped, ordinal))
        .collect();
    assert_eq!(
        delays,
        [1_000, 2_000, 3_000, 4_000, 4_500, 4_500].map(|millis| Recovered::Replaced {
            delay: Some(Duration::from_millis(millis))
        })
    );
    replay_release_streak(capped, 12);
    replay_release_streak(
        Growth::Linear {
            initial: second,
            maximum: second,
        },
        8,
    );
    replay_release_streak(
        Growth::Linear {
            initial: nanos(1),
            maximum: Duration::MAX,
        },
        60,
    );
}

/// A linear product that no duration can hold is a typed refusal: the bay retires, with no
/// panic and no wrapped delay.
#[test]
fn an_unrepresentable_linear_release_refuses_the_recovery() {
    let widest = Growth::Linear {
        initial: Duration::MAX,
        maximum: Duration::MAX,
    };
    assert_eq!(
        release_delay(widest, 1),
        Recovered::Replaced {
            delay: Some(Duration::MAX)
        }
    );
    assert_eq!(release_delay(widest, 2), Recovered::Denied);
    replay_release_streak(widest, 2);
    let half = Duration::MAX / 2 + nanos(1);
    replay_release_streak(
        Growth::Linear {
            initial: half,
            maximum: Duration::MAX,
        },
        2,
    );
}

/// An exponential release doubles up to its maximum and stays there, through the doublings
/// that leave every duration and the doublings that leave every machine word.
#[test]
fn an_exponential_release_doubles_up_to_its_maximum_without_overflow() {
    let quarter = Duration::from_millis(250);
    let capped = Growth::Exponential {
        initial: quarter,
        maximum: Duration::from_secs(3),
    };
    let delays: Vec<Recovered> = (1..=6)
        .map(|ordinal| release_delay(capped, ordinal))
        .collect();
    assert_eq!(
        delays,
        [250, 500, 1_000, 2_000, 3_000, 3_000].map(|millis| Recovered::Replaced {
            delay: Some(Duration::from_millis(millis))
        })
    );
    replay_release_streak(capped, 10);
    let unbounded = Growth::Exponential {
        initial: nanos(1),
        maximum: Duration::MAX,
    };
    assert_eq!(
        release_delay(unbounded, 64),
        Recovered::Replaced {
            delay: Some(Duration::from_nanos(1 << 63))
        }
    );
    assert_eq!(
        release_delay(unbounded, 140),
        Recovered::Replaced {
            delay: Some(Duration::MAX)
        }
    );
    // Recoveries 96 and later leave every duration, 129 and later every 128-bit multiple.
    replay_release_streak(unbounded, 140);
    replay_release_streak(
        Growth::Exponential {
            initial: Duration::MAX,
            maximum: Duration::MAX,
        },
        4,
    );
}

/// The release ordinal is the bay's lifetime count of admitted recoveries. A successor that
/// became ready, and any amount of quiet time after it, starts no new streak.
#[test]
fn a_ready_successor_does_not_restart_the_release_streak() {
    let growth = Growth::Exponential {
        initial: Duration::from_secs(1),
        maximum: Duration::from_secs(600),
    };
    let limit = RestartLimit::new(1, Duration::from_secs(1));
    let mut floor = Floor::staffed(
        1,
        1,
        permanent(limit, growth.release()),
        ActorDrainPolicy::WaitForActorGraph,
    );
    let mut delays = Vec::new();
    for ordinal in 1..=5_u32 {
        // Each stop comes a day after the last successor became ready.
        let at = floor.opened + Duration::from_secs(86_400 * u64::from(ordinal));
        delays.push(floor.stop_and_recover(0, at));
    }
    assert_eq!(
        delays,
        [1, 2, 4, 8, 16].map(|seconds| Recovered::Replaced {
            delay: Some(Duration::from_secs(seconds))
        })
    );
}

/// An elapse of an earlier release timer, or of a timer nobody armed, creates no successor.
#[test]
fn a_stale_release_timer_creates_no_successor() {
    let growth = Growth::Constant(Duration::from_secs(1));
    let limit = RestartLimit::new(u32::MAX, Duration::ZERO);
    let mut floor = Floor::staffed(
        1,
        1,
        permanent(limit, growth.release()),
        ActorDrainPolicy::WaitForActorGraph,
    );
    let opened = floor.opened;
    let first = floor.stop_and_recover(0, opened);
    assert_eq!(first, release_delay(growth, 1));
    let spent = floor.timers[0];

    // A second recovery, stopped at its armed timer.
    let worker = floor.workers[0].expect("the successor");
    let stopped = floor.stop(worker, opened + nanos(1));
    let (receipt, starting) = sole(stopped.preparations).start();
    seen(
        floor
            .line
            .transition(FifoEvent::WorkerPreparationStarted(SettledItem::Attempted(
                ItemSettlement::Accepted(receipt),
            ))),
    );
    let ControlFlow::Break(preparation) = starting.accept(WorkerSubmission::new(Packer)) else {
        panic!("one bay is prepared by one submission");
    };
    let returned = seen(
        floor
            .line
            .transition(FifoEvent::WorkerPreparationReturned(preparation)),
    );
    let armed = sole(returned.schedules);
    assert_ne!((armed.id, armed.generation), (spent.id, spent.generation));
    // Before the schedule is accepted even its own elapse is not a release.
    let early = seen(floor.line.on(TimerElapsed::new(armed.id, armed.generation)));
    assert_eq!((early.births.len(), early.diagnostics), (0, 1));
    seen(
        floor
            .line
            .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
                ItemSettlement::Accepted(TimerScheduled {
                    id: armed.id,
                    generation: armed.generation,
                }),
            ))),
    );
    let strays = [
        TimerElapsed::new(spent.id, spent.generation),
        TimerElapsed::new(armed.id, TimerGeneration(armed.generation.get() + 1)),
        TimerElapsed::new(TimerId(armed.id.get() + 1), armed.generation),
        TimerElapsed::new(TimerId::ZERO, TimerGeneration::ZERO),
    ];
    for stray in strays {
        let ignored = seen(floor.line.on(stray));
        assert_eq!(
            (ignored.births.len(), ignored.diagnostics, ignored.course),
            (0, 1, Course::Continues),
            "{stray:?} releases no successor"
        );
    }
    let released = seen(floor.line.on(TimerElapsed::new(armed.id, armed.generation)));
    assert_eq!((released.births.len(), released.diagnostics), (1, 0));
    let repeated = seen(floor.line.on(TimerElapsed::new(armed.id, armed.generation)));
    assert_eq!((repeated.births.len(), repeated.diagnostics), (0, 1));
}

// --- a temporary recovery with a real source type --------------------------------------------

/// A temporary recovery never asks its source for a successor, whatever type names the source.
/// `docs/fifo-pool.md`: `RetireRole` "removes that role from future dispatch", and `StopPool`
/// "enters the ordinary pool shutdown path and requests shutdown only from workers that have
/// not already stopped".
#[test]
fn a_temporary_recovery_with_a_named_source_prepares_no_successor() {
    for (failure, recalled) in [
        (PoolFailureReaction::RetireRole, 0),
        (PoolFailureReaction::StopPool, 1),
    ] {
        let mut floor = Floor::staffed(
            2,
            2,
            PoolRecovery::<Agency>::temporary(failure),
            ActorDrainPolicy::WaitForActorGraph,
        );
        let worker = floor.workers[0].expect("a ready worker");
        let survivor = floor.workers[1].expect("a second ready worker");
        let at = floor.opened;
        let stopped = floor.stop(worker, at);
        assert_eq!(
            (
                stopped.preparations.len(),
                stopped.births.len(),
                stopped.schedules.len(),
                stopped.recalls.len(),
                stopped.course
            ),
            (0, 0, 0, recalled, Course::Continues),
            "{failure:?}"
        );
        // Only a pool that is shutting down ends when its last worker has stopped.
        let mut course = Course::Continues;
        for recall in stopped.recalls {
            let settled = seen(floor.line.transition(FifoEvent::WorkerShutdownSettled(
                EstablishedShutdownResolved::accepted(recall),
            )));
            assert_eq!(
                (settled.births.len(), settled.course),
                (0, Course::Continues)
            );
            let last = floor.stop(survivor, at + nanos(1));
            assert_eq!((last.preparations.len(), last.births.len()), (0, 0));
            course = last.course;
        }
        let expected = match failure {
            PoolFailureReaction::RetireRole => Course::Continues,
            PoolFailureReaction::StopPool => Course::Ends,
        };
        assert_eq!(course, expected, "{failure:?}");
    }
}

// --- the drain deadline ----------------------------------------------------------------------

const DRAIN: Duration = Duration::from_millis(2_750);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DrainInput {
    RecallSettled,
    WorkerStopped,
    ScheduleAccepted,
    DeadlineElapsed,
    /// The deadline's name under another generation.
    OtherGeneration,
    /// The deadline's generation under another name.
    OtherName,
}

/// A pool with one ready worker that was asked to shut down, with the requests it emitted.
struct Draining {
    floor: Floor<Never>,
    recall: ShutdownId,
    deadline: Option<ScheduleAfter>,
}

fn draining(policy: ActorDrainPolicy) -> Draining {
    let mut floor: Floor<Never> = Floor::staffed(
        1,
        1,
        PoolRecovery::temporary(PoolFailureReaction::RetireRole),
        policy,
    );
    let asked = seen(floor.line.receive(Quay(7), FifoCommand::shutdown()));
    assert_eq!(
        (asked.births.len(), asked.diagnostics, asked.course),
        (0, 0, Course::Continues)
    );
    let deadline = match policy {
        ActorDrainPolicy::WaitForActorGraph => {
            assert_eq!(asked.schedules, [], "an unbounded drain arms no timer");
            None
        }
        ActorDrainPolicy::RetireActorGraphAfter { deadline } => {
            let schedule = sole(asked.schedules);
            assert_eq!(
                schedule.after, deadline,
                "the deadline is scheduled exactly"
            );
            Some(schedule)
        }
    };
    Draining {
        recall: sole(asked.recalls),
        floor,
        deadline,
    }
}

impl Draining {
    fn feed(&mut self, input: DrainInput) -> Seen<Never> {
        let key = self.deadline;
        let worker = self.floor.workers[0].expect("the ready worker");
        match input {
            DrainInput::RecallSettled => {
                seen(self.floor.line.transition(FifoEvent::WorkerShutdownSettled(
                    EstablishedShutdownResolved::accepted(self.recall),
                )))
            }
            DrainInput::WorkerStopped => {
                let at = self.floor.opened;
                self.floor.stop(worker, at)
            }
            DrainInput::ScheduleAccepted => {
                let key = key.expect("a bounded drain");
                seen(
                    self.floor
                        .line
                        .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
                            ItemSettlement::Accepted(TimerScheduled {
                                id: key.id,
                                generation: key.generation,
                            }),
                        ))),
                )
            }
            DrainInput::DeadlineElapsed => {
                let key = key.expect("a bounded drain");
                seen(
                    self.floor
                        .line
                        .on(TimerElapsed::new(key.id, key.generation)),
                )
            }
            DrainInput::OtherGeneration => {
                let key = key.map_or((TimerId::ZERO, TimerGeneration::ZERO), |key| {
                    (key.id, key.generation)
                });
                seen(
                    self.floor
                        .line
                        .on(TimerElapsed::new(key.0, TimerGeneration(key.1.get() + 1))),
                )
            }
            DrainInput::OtherName => {
                let key = key.map_or((TimerId::ZERO, TimerGeneration::ZERO), |key| {
                    (key.id, key.generation)
                });
                seen(
                    self.floor
                        .line
                        .on(TimerElapsed::new(TimerId(key.0.get() + 1), key.1)),
                )
            }
        }
    }
}

/// An unbounded drain arms no timer in any transition and ends only when the worker has
/// stopped, in either order of the stop and the recall's settlement. No elapse ends it.
#[test]
fn an_unbounded_drain_arms_no_timer_and_waits_for_the_worker() {
    for order in [
        [DrainInput::RecallSettled, DrainInput::WorkerStopped],
        [DrainInput::WorkerStopped, DrainInput::RecallSettled],
    ] {
        let mut drain = draining(ActorDrainPolicy::WaitForActorGraph);
        for stray in [DrainInput::OtherGeneration, DrainInput::OtherName] {
            let ignored = drain.feed(stray);
            assert_eq!(
                (ignored.schedules.len(), ignored.diagnostics, ignored.course),
                (0, 1, Course::Continues),
                "no elapse belongs to an unbounded drain"
            );
        }
        let mut courses = Vec::new();
        for input in order {
            let fed = drain.feed(input);
            assert_eq!((fed.schedules.len(), fed.births.len()), (0, 0));
            courses.push((input, fed.course));
        }
        let stop_seen = courses
            .iter()
            .position(|(input, _)| *input == DrainInput::WorkerStopped)
            .expect("the worker stops in each order");
        for (position, (input, course)) in courses.iter().enumerate() {
            if position < stop_seen {
                assert_eq!(*course, Course::Continues, "{input:?} before the stop");
            }
        }
        assert_eq!(courses[1].1, Course::Ends, "{order:?} drained the pool");
    }
}

/// A bounded drain schedules its exact deadline once. Only the elapse of that exact timer,
/// after its schedule was accepted, retires the unresponsive worker's graph.
#[test]
fn a_bounded_drain_retires_the_graph_only_at_its_exact_deadline() {
    let policy = ActorDrainPolicy::RetireActorGraphAfter { deadline: DRAIN };
    let mut drain = draining(policy);
    // The schedule is not yet accepted: no timer can have elapsed.
    let premature = drain.feed(DrainInput::DeadlineElapsed);
    assert_eq!(
        (premature.diagnostics, premature.course),
        (1, Course::Continues)
    );
    let accepted = drain.feed(DrainInput::ScheduleAccepted);
    assert_eq!(
        (
            accepted.schedules.len(),
            accepted.diagnostics,
            accepted.course
        ),
        (0, 0, Course::Continues)
    );
    for stray in [DrainInput::OtherGeneration, DrainInput::OtherName] {
        let ignored = drain.feed(stray);
        assert_eq!(
            (ignored.diagnostics, ignored.course),
            (1, Course::Continues),
            "{stray:?} is not the deadline"
        );
    }
    let repeated = drain.feed(DrainInput::ScheduleAccepted);
    assert_eq!(
        (repeated.diagnostics, repeated.course),
        (1, Course::Continues),
        "a schedule is accepted once"
    );
    let forced = drain.feed(DrainInput::DeadlineElapsed);
    assert_eq!(
        (forced.births.len(), forced.schedules.len(), forced.course),
        (0, 0, Course::Ends),
        "the deadline retires the graph while the worker still runs"
    );
}

/// A worker that exits before the deadline ends the drain at once, in either order of its stop
/// and its recall's settlement, and the deadline's late elapse is returned as stale.
#[test]
fn a_worker_that_exits_before_the_deadline_ends_the_drain() {
    let policy = ActorDrainPolicy::RetireActorGraphAfter { deadline: DRAIN };
    for order in [
        [DrainInput::RecallSettled, DrainInput::WorkerStopped],
        [DrainInput::WorkerStopped, DrainInput::RecallSettled],
    ] {
        for accepted_first in [DrainInput::ScheduleAccepted, DrainInput::OtherName] {
            let mut drain = draining(policy);
            if accepted_first == DrainInput::ScheduleAccepted {
                drain.feed(DrainInput::ScheduleAccepted);
            }
            let first = drain.feed(order[0]);
            assert_eq!(first.schedules.len(), 0);
            let second = drain.feed(order[1]);
            assert_eq!(
                (second.schedules.len(), second.course),
                (0, Course::Ends),
                "{order:?} drained the pool before its deadline"
            );
            let late = drain.feed(DrainInput::DeadlineElapsed);
            assert_eq!(
                (late.births.len(), late.schedules.len(), late.diagnostics),
                (0, 0, 1),
                "a deadline that outlived its drain is stale"
            );
        }
    }
}

/// A release timer armed for a recovery before the drain began is not the drain deadline.
#[test]
fn an_earlier_release_timer_does_not_end_a_bounded_drain() {
    let policy = ActorDrainPolicy::RetireActorGraphAfter { deadline: DRAIN };
    let limit = RestartLimit::new(u32::MAX, Duration::ZERO);
    let release = RestartRelease::constant(Duration::from_secs(1)).expect("a positive delay");
    let mut floor = Floor::staffed(2, 2, permanent(limit, release), policy);
    let opened = floor.opened;
    let first = floor.stop_and_recover(0, opened);
    assert_eq!(
        first,
        Recovered::Replaced {
            delay: Some(Duration::from_secs(1))
        }
    );
    let spent = floor.timers[0];
    let asked = seen(floor.line.receive(Quay(7), FifoCommand::shutdown()));
    let deadline = sole(asked.schedules);
    assert_eq!(deadline.after, DRAIN);
    assert_ne!(
        (deadline.id, deadline.generation),
        (spent.id, spent.generation),
        "the deadline has a key that no release timer had"
    );
    assert_eq!(asked.recalls.len(), 2);
    seen(
        floor
            .line
            .transition(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
                ItemSettlement::Accepted(TimerScheduled {
                    id: deadline.id,
                    generation: deadline.generation,
                }),
            ))),
    );
    let stale = seen(floor.line.on(TimerElapsed::new(spent.id, spent.generation)));
    assert_eq!((stale.diagnostics, stale.course), (1, Course::Continues));
    let forced = seen(
        floor
            .line
            .on(TimerElapsed::new(deadline.id, deadline.generation)),
    );
    assert_eq!(forced.course, Course::Ends);
}

// ---------------------------------------------------------------------------------------------
// Fixed supervisor: a proxy operation is settled only for the supervisor that issued it
// ---------------------------------------------------------------------------------------------

type Findings = MessageProtocol<Quay, FixedDiagnostic<Bay, Clerk, Agency>>;
type Crew = FixedSupervisor<Bay, Clerk, Agency, EstablishedRecipient<Findings>, Infallible>;
type CrewStart = ProxyOperation<Here, Clerk>;
type CrewStartSettled = ProxyInputResult<Here, Clerk>;
type CrewPreparation = PrepareWorkers<Agency, Bay, Clerk, EstablishedRoster<Bay, Counter>>;

impl WorkerSource<Bay, Clerk> for Agency {
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

/// What the control lane of one stable proxy does with a control it is offered.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Lane {
    Open,
    Closed,
}

/// The host of one stable proxy's control lane. It keeps every control that it admits.
struct Gate {
    proxy: CreationId,
    lane: Lane,
    admitted: Vec<ProxyControl<Clerk>>,
}

impl ProxyControlAdmission<Clerk> for Gate {
    fn admit_proxy_control(
        &mut self,
        creation: CreationId,
        control: ProxyControl<Clerk>,
    ) -> ItemSettlement<
        ProxyControl<Clerk>,
        EstablishedActor<StableProxy<Clerk>>,
        ChildInputReason,
        Never,
    > {
        assert_eq!(
            creation, self.proxy,
            "a control names the proxy it was issued for"
        );
        match self.lane {
            Lane::Open => {
                self.admitted.push(control);
                ItemSettlement::Accepted(EstablishedActor::issued(Mooring {
                    quay: 500,
                    visit: 0,
                }))
            }
            Lane::Closed => ItemSettlement::Rejected {
                item: control,
                reason: ChildInputReason::ClosedControlLane,
            },
        }
    }
}

fn findings() -> EstablishedRecipient<Findings> {
    EstablishedRecipient::issued(Mooring { quay: 8, visit: 0 })
}

/// Settle one proxy operation at a lane of the given kind. Returns the settlement that the
/// supervisor is owed and the control that the lane admitted.
fn settle_at(lane: Lane, operation: CrewStart) -> (CrewStartSettled, Option<ProxyControl<Clerk>>) {
    let mut gate = Gate {
        proxy: operation.creation(),
        lane,
        admitted: Vec::new(),
    };
    let mut progress = Some(InterpretationProgress::Original(operation));
    ProxyOperation::settle(&mut progress, &mut gate);
    let Some(InterpretationProgress::Completed(settlement)) = progress else {
        panic!("the gate settles the operation it was given");
    };
    let admitted = match lane {
        Lane::Open => 1,
        Lane::Closed => 0,
    };
    assert_eq!(gate.admitted.len(), admitted);
    (
        SettledItem::Attempted(settlement.into_settlement()),
        gate.admitted.pop(),
    )
}

/// All that one supervisor transition emitted, with each request still whole.
struct Roused {
    starts: Vec<CrewStart>,
    preparations: Vec<CrewPreparation>,
    /// The bay and proxy of each start that was diagnosed as refused.
    refused: Vec<(Bay, CreationId)>,
    /// Each proxy stop that was returned as an input nobody awaits.
    strange_stops: Vec<ChildStopped<Quay>>,
    /// Every other diagnostic.
    others: usize,
    course: Course,
}

impl Roused {
    /// The proxy each emitted operation is for, in emission order.
    fn named(&self) -> Vec<CreationId> {
        self.starts.iter().map(CrewStart::creation).collect()
    }

    /// Nothing but a course.
    fn silent(&self, context: &str) {
        assert_eq!(self.named(), [], "{context}");
        assert_eq!(self.preparations.len(), 0, "{context}");
        assert_eq!(self.refused, [], "{context}");
        assert_eq!(self.strange_stops, [], "{context}");
        assert_eq!(self.others, 0, "{context}");
    }
}

fn roused(turn: BehaviorActed<Crew>) -> Roused {
    let turn = turn.unwrap_or_else(|_| panic!("no input of this host fails the supervisor"));
    assert_eq!(turn.creates.len(), 0);
    let mut refused = Vec::new();
    let mut strange_stops = Vec::new();
    let mut others = 0;
    for action in turn.sends.diagnostics.into_requests() {
        let DiagnosticAction::Deliver { route, diagnostic } = action else {
            panic!("this supervisor delivers each diagnostic to its route");
        };
        assert!(route == findings());
        match diagnostic {
            FixedDiagnostic::ProxyInputRejected(failure) => {
                assert_eq!(failure.reason(), ChildInputReason::ClosedControlLane);
                refused.push((*failure.role(), failure.operation().creation()));
            }
            FixedDiagnostic::UnexpectedInput {
                input: FixedSupervisorEvent::ProxyStopped(stopped),
            } => strange_stops.push(stopped),
            _ => others += 1,
        }
    }
    Roused {
        starts: turn.sends.proxy_operations.into_items(),
        preparations: turn.sends.worker_preparations.into_items(),
        refused,
        strange_stops,
        others,
        course: match turn.become_ {
            Step::Continue => Course::Continues,
            Step::Goto(never) => match never {},
            Step::Stop(_) => Course::Ends,
        },
    }
}

/// Every stop of a worker is recovered, together with the peers that `strategy` selects.
fn permanently(strategy: roster::Strategy) -> Recovery<Agency> {
    Recovery::permanent(
        Agency,
        roster::RecoveryPolicy {
            strategy,
            limit: RestartLimit::new(5, Duration::from_secs(10)),
            delay: RestartRelease::immediate(),
        },
    )
}

/// A supervisor whose proxies all exist, those proxies in declaration order, and the starts
/// that its startup limit admits.
struct Watch {
    crew: Active<Crew>,
    proxies: Vec<CreationId>,
    starts: VecDeque<CrewStart>,
    opened: Instant,
}

impl Watch {
    fn open(
        count: u8,
        startup: usize,
        recovery: Recovery<Agency>,
        failure: FailureReaction,
    ) -> Self {
        let begun = roster::new(
            |bay: &Bay| -> Result<WorkerSubmission<Clerk>, Never> {
                Ok(WorkerSubmission::new(Clerk {
                    serial: u64::from(bay.0),
                }))
            },
            bays(count),
            roster::Config {
                startup: StartupLimit::new(startup).expect("a positive startup limit"),
                recovery,
                failure,
                shutdown: ActorDrainPolicy::WaitForActorGraph,
                diagnostics: DiagnosticDisposition::deliver_to(findings()),
            },
        )
        .build()
        .unwrap_or_else(|_| panic!("each bay has a clerk"))
        .initialize()
        .unwrap_or_else(|_| panic!("the supervisor initializes"));
        let proxies = begun.actions.creates.iter().map(CreateChild::id).collect();
        let arrivals = begun
            .actions
            .creates
            .iter()
            .zip(0_u64..)
            .map(|(birth, visit)| {
                SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::Established(
                    CommittedChild::new(
                        birth.id(),
                        birth.kind(),
                        EstablishedActor::issued(Mooring { quay: 400, visit }),
                    ),
                )))
            })
            .collect();
        let mut crew = begun.behavior;
        let opened = roused(crew.transition(FixedSupervisorEvent::ProxyCreationsSettled(
            CreationsSettled::new(CreationSettlement::Settled(arrivals)),
        )));
        assert_eq!((opened.refused.len(), opened.others), (0, 0));
        Self {
            crew,
            proxies,
            starts: opened.starts.into(),
            opened: epoch(),
        }
    }

    fn settled(&mut self, settlement: CrewStartSettled) -> Roused {
        roused(
            self.crew
                .transition(FixedSupervisorEvent::ProxyInputSettled(settlement)),
        )
    }

    /// Refuse the next start at a closed control lane.
    fn refuse_next(&mut self) -> Roused {
        let start = self.starts.pop_front().expect("a start to refuse");
        let (refusal, _) = settle_at(Lane::Closed, start);
        self.settled(refusal)
    }

    fn exit_of(&self, proxy: CreationId) -> ChildStopped<Quay> {
        ChildStopped::new(proxy, Ok(Exit::Normal), self.opened)
    }

    fn exited(&mut self, stopped: ChildStopped<Quay>) -> Roused {
        roused(
            self.crew
                .transition(FixedSupervisorEvent::ProxyStopped(stopped)),
        )
    }

    fn told_by(&mut self, proxy: CreationId, outcome: ProxyOutcome<Clerk>) -> Roused {
        roused(
            self.crew
                .transition(FixedSupervisorEvent::ProxyReported(ChildReport::new(
                    proxy,
                    outcome,
                    self.opened,
                ))),
        )
    }

    fn close(&mut self) -> Roused {
        roused(self.crew.receive(Quay(1), FixedCommand::shutdown()))
    }
}

/// A supervisor of two bays whose proxies both exist, with the one start it may issue under a
/// startup limit of one, and that start settled by a lane of the given kind.
fn crew_with_a_settled_start(lane: Lane) -> (Active<Crew>, CreationId, CrewStartSettled) {
    let watch = Watch::open(
        2,
        1,
        permanently(roster::Strategy::OneForOne),
        FailureReaction::RetireMember,
    );
    let start = sole(watch.starts);
    let proxy = start.creation();
    let (settlement, _) = settle_at(lane, start);
    (watch.crew, proxy, settlement)
}

/// What a supervisor made of one settled proxy operation.
enum Taken {
    /// It was the settlement this supervisor was owed.
    AsItsOwn {
        refused_by_the_lane: usize,
        next_starts: usize,
    },
    /// It was returned whole as an input this supervisor does not await.
    AsAStranger(CrewStartSettled),
}

fn offer(crew: &mut Active<Crew>, settled: CrewStartSettled) -> Taken {
    let turn = crew
        .transition(FixedSupervisorEvent::ProxyInputSettled(settled))
        .unwrap_or_else(|_| panic!("a settled proxy operation never fails the supervisor"));
    assert_eq!(turn.creates.len(), 0);
    assert_eq!(turn.become_, Step::Continue);
    let next_starts = turn.sends.proxy_operations.len();
    let mut refused_by_the_lane = 0;
    let mut strangers = Vec::new();
    for action in turn.sends.diagnostics.into_requests() {
        let DiagnosticAction::Deliver { route, diagnostic } = action else {
            panic!("this supervisor delivers each diagnostic to its route");
        };
        assert!(route == findings());
        match diagnostic {
            FixedDiagnostic::ProxyInputRejected(_) => refused_by_the_lane += 1,
            FixedDiagnostic::UnexpectedInput {
                input: FixedSupervisorEvent::ProxyInputSettled(returned),
            } => strangers.push(returned),
            _ => panic!("a settled proxy operation has no other diagnosis"),
        }
    }
    match strangers.pop() {
        Some(returned) => {
            assert_eq!(
                (strangers.len(), refused_by_the_lane, next_starts),
                (0, 0, 0),
                "a stranger's settlement moves no bay"
            );
            Taken::AsAStranger(returned)
        }
        None => Taken::AsItsOwn {
            refused_by_the_lane,
            next_starts,
        },
    }
}

/// Two supervisors name their first proxy alike, so only the operation's own identity tells
/// their settlements apart. Each returns the other's settlement whole, admitted or refused by
/// the lane, and then takes its own, which was not spent by the attempt.
#[test]
fn a_supervisor_takes_only_the_proxy_settlement_it_is_owed() {
    for (north_lane, south_lane) in [
        (Lane::Open, Lane::Open),
        (Lane::Open, Lane::Closed),
        (Lane::Closed, Lane::Open),
        (Lane::Closed, Lane::Closed),
    ] {
        let (mut north, north_proxy, north_settled) = crew_with_a_settled_start(north_lane);
        let (mut south, south_proxy, south_settled) = crew_with_a_settled_start(south_lane);
        assert_eq!(
            north_proxy, south_proxy,
            "both supervisors number their proxies alike"
        );

        let Taken::AsAStranger(north_settled) = offer(&mut south, north_settled) else {
            panic!("{north_lane:?}: south took a settlement that north is owed");
        };
        let Taken::AsAStranger(south_settled) = offer(&mut north, south_settled) else {
            panic!("{south_lane:?}: north took a settlement that south is owed");
        };
        for (crew, settled, lane) in [
            (&mut north, north_settled, north_lane),
            (&mut south, south_settled, south_lane),
        ] {
            let Taken::AsItsOwn {
                refused_by_the_lane,
                next_starts,
            } = offer(crew, settled)
            else {
                panic!("{lane:?}: a supervisor returned the settlement it is owed");
            };
            if lane == Lane::Open {
                assert_eq!(
                    (refused_by_the_lane, next_starts),
                    (0, 0),
                    "an admitted start keeps the only startup slot until its proxy reports"
                );
            }
        }
    }
}

/// `docs/actor-laws/fixed-supervisor.md`, initial operation settlement: "`Rejected` releases the
/// ticket and returns the exact input. It emits one `ProxyInputRejected` diagnostic and applies
/// the configured failure reaction." and "After every transition that releases activation
/// capacity, the supervisor scans waiting roles in declaration order."
///
/// With one startup slot and two bays, the refusal of the first bay's start must therefore be
/// diagnosed once and let the second bay start in that same transition.
#[test]
fn a_refused_first_start_is_diagnosed_and_frees_its_startup_slot() {
    let (mut crew, _, settled) = crew_with_a_settled_start(Lane::Closed);
    let Taken::AsItsOwn {
        refused_by_the_lane,
        next_starts,
    } = offer(&mut crew, settled)
    else {
        panic!("a supervisor returned the settlement it is owed");
    };
    assert_eq!(
        (refused_by_the_lane, next_starts),
        (1, 1),
        "one diagnosis of the refusal, and the waiting bay's start"
    );
}

/// When the exit of an unknown child arrives, next to the exit of the refusing proxy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StrangersExit {
    First,
    Last,
}

/// The proxy whose first start was refused is expected to stop. Its exit retires the bay once
/// and is no stray input; the same exit again, or the exit of a child that this supervisor
/// never created, is returned whole and moves no bay.
#[test]
fn a_proxy_that_refused_its_first_start_retires_quietly_and_once() {
    for strangers_exit in [StrangersExit::First, StrangersExit::Last] {
        let mut watch = Watch::open(
            3,
            1,
            permanently(roster::Strategy::OneForOne),
            FailureReaction::RetireMember,
        );
        let refusal = watch.refuse_next();
        assert_eq!(refusal.refused, [(Bay(0), watch.proxies[0])]);
        assert_eq!(refusal.named(), [watch.proxies[1]]);
        assert_eq!(
            (refusal.strange_stops.len(), refusal.others, refusal.course),
            (0, 0, Course::Continues)
        );
        watch.starts.extend(refusal.starts);

        let stranger = watch.exit_of(creation_after(60));
        if strangers_exit == StrangersExit::First {
            assert_stray_exit(&mut watch, stranger);
        }
        let own = watch.exit_of(watch.proxies[0]);
        let exit = watch.exited(own);
        exit.silent("the exit of the refusing proxy");
        assert_eq!(exit.course, Course::Continues);
        assert_stray_exit(&mut watch, own);
        if strangers_exit == StrangersExit::Last {
            assert_stray_exit(&mut watch, stranger);
        }

        // The bays that were not refused start as if nothing had happened.
        let next = watch.refuse_next();
        assert_eq!(next.refused, [(Bay(1), watch.proxies[1])]);
        assert_eq!(next.named(), [watch.proxies[2]]);
    }
}

fn assert_stray_exit(watch: &mut Watch, stopped: ChildStopped<Quay>) {
    let stray = watch.exited(stopped);
    assert_eq!(stray.strange_stops, [stopped]);
    assert_eq!(
        (stray.named(), stray.refused, stray.others, stray.course),
        (Vec::new(), Vec::new(), 0, Course::Continues)
    );
}

/// One thing the host still owes a closing supervisor of two bays.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Due {
    RefusedBaysShutdown,
    RefusedBaysExit,
    WaitingBaysStart,
    WaitingBaysShutdown,
    WaitingBaysExit,
}

/// Every order of `rest` after `taken`.
fn orders(taken: &mut Vec<Due>, rest: &[Due], found: &mut Vec<Vec<Due>>) {
    if rest.is_empty() {
        found.push(taken.clone());
        return;
    }
    for (position, due) in rest.iter().enumerate() {
        let mut others = rest.to_vec();
        others.remove(position);
        taken.push(*due);
        orders(taken, &others, found);
        taken.pop();
    }
}

/// Shutdown may be requested while the proxy that refused its first start has not stopped
/// yet. That bay drains like every other: in each of the 120 orders in which the host settles
/// the two shutdown requests, the other bay's start, and the two exits, the supervisor stays
/// silent, and it ends exactly when the last of them arrives.
#[test]
fn a_supervisor_closes_around_a_refused_first_start_in_every_order() {
    for reaction in [
        FailureReaction::RetireMember,
        FailureReaction::StopSupervisor,
    ] {
        let mut found = Vec::new();
        orders(
            &mut Vec::new(),
            &[
                Due::RefusedBaysShutdown,
                Due::RefusedBaysExit,
                Due::WaitingBaysStart,
                Due::WaitingBaysShutdown,
                Due::WaitingBaysExit,
            ],
            &mut found,
        );
        assert_eq!(found.len(), 120);
        for order in found {
            let context = format!("{reaction:?} {order:?}");
            // With two slots both starts are in flight when the first one is refused.
            let mut watch = Watch::open(2, 2, permanently(roster::Strategy::OneForOne), reaction);
            assert_eq!(watch.starts.len(), 2);
            let refusal = watch.refuse_next();
            assert_eq!(refusal.refused, [(Bay(0), watch.proxies[0])], "{context}");
            assert_eq!(refusal.course, Course::Continues, "{context}");
            let closing = match reaction {
                FailureReaction::RetireMember => {
                    assert_eq!(refusal.named(), [], "{context}");
                    watch.close()
                }
                // The refusal itself closes the supervisor.
                FailureReaction::StopSupervisor => refusal,
            };
            assert_eq!(closing.named(), watch.proxies, "{context}");
            assert_eq!(closing.course, Course::Continues, "{context}");
            let mut shutdowns: VecDeque<CrewStart> = closing.starts.into();
            let refused_bays = shutdowns.pop_front().expect("one shutdown per proxy");
            let waiting_bays = shutdowns.pop_front().expect("one shutdown per proxy");
            let repeated = watch.close();
            repeated.silent(&context);
            let start = watch.starts.pop_front().expect("the other bay's start");
            let mut lane: BTreeMap<u8, CrewStart> =
                BTreeMap::from([(0, refused_bays), (1, waiting_bays), (2, start)]);
            let mut settle = |watch: &mut Watch, key: u8| {
                let operation = lane.remove(&key).expect("each operation settles once");
                let (settlement, _) = settle_at(Lane::Closed, operation);
                watch.settled(settlement)
            };
            for (position, due) in order.iter().enumerate() {
                let turn = match due {
                    Due::RefusedBaysShutdown => settle(&mut watch, 0),
                    Due::WaitingBaysShutdown => settle(&mut watch, 1),
                    Due::WaitingBaysStart => settle(&mut watch, 2),
                    Due::RefusedBaysExit => {
                        let stopped = watch.exit_of(watch.proxies[0]);
                        watch.exited(stopped)
                    }
                    Due::WaitingBaysExit => {
                        let stopped = watch.exit_of(watch.proxies[1]);
                        watch.exited(stopped)
                    }
                };
                turn.silent(&context);
                let course = if position + 1 == order.len() {
                    Course::Ends
                } else {
                    Course::Continues
                };
                assert_eq!(turn.course, course, "{context} at {position}");
            }
        }
    }
}

/// A real stable proxy that serves one admitted start to readiness, and what it reported.
fn readied(control: ProxyControl<Clerk>) -> (Active<Post>, CreationId, ProxyOutcome<Clerk>) {
    let mut post = Post::new()
        .initialize()
        .unwrap_or_else(|never| match never {})
        .behavior;
    let started = post.on(control).unwrap_or_else(|never| match never {});
    let birth = sole(started.creates);
    let worker = birth.id();
    let mooring = Mooring {
        quay: 700,
        visit: 0,
    };
    let born = post
        .on(moored(worker, birth.kind(), mooring))
        .unwrap_or_else(|never| match never {});
    let question = sole(born.sends.worker_initializations.into_requests());
    let ready = post
        .on(question.resolve(WorkerInitializationOutcome::Ready))
        .unwrap_or_else(|never| match never {});
    let outcome = sole(ready.sends.owner_outcomes.into_requests()).report;
    (post, worker, outcome)
}

/// How a coordinated recovery ends for a peer whose first start was refused meanwhile.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PeerEnding {
    /// The peer's proxy exits while the source still prepares workers.
    ExitsWhilePreparing,
    /// The prepared workers return first.
    WorkersReturnFirst,
}

/// One bay is online and stops; its one-for-all recovery selects the other bay, whose first
/// start is still in flight and is then refused. Returns every transition from the refusal on.
fn refuse_a_selected_peer(ending: PeerEnding) -> (Watch, Vec<Roused>) {
    let mut watch = Watch::open(
        2,
        2,
        permanently(roster::Strategy::OneForAll),
        FailureReaction::RetireMember,
    );
    let first = watch.starts.pop_front().expect("the first bay's start");
    let (admitted, control) = settle_at(Lane::Open, first);
    watch.settled(admitted).silent("the admitted start");
    let (mut post, worker, ready) = readied(control.expect("an open lane admits the control"));
    let online = watch.told_by(watch.proxies[0], ready);
    online.silent("readiness");
    let stopped = ChildStopped::new(worker, Ok(Exit::Normal), watch.opened);
    let left = post.on(stopped).unwrap_or_else(|never| match never {});
    let report = sole(left.sends.owner_outcomes.into_requests()).report;
    let recovering = watch.told_by(watch.proxies[0], report);
    let preparation = sole(recovering.preparations);
    let (receipt, starting) = preparation.start();
    let begun = roused(
        watch
            .crew
            .transition(FixedSupervisorEvent::WorkerPreparationStarted(
                SettledItem::Attempted(ItemSettlement::Accepted(receipt)),
            )),
    );
    begun.silent("the source began");
    let mut turns = vec![watch.refuse_next()];
    let peers_exit = watch.exit_of(watch.proxies[1]);
    if ending == PeerEnding::ExitsWhilePreparing {
        turns.push(watch.exited(peers_exit));
    }
    let ControlFlow::Continue(remaining) =
        starting.accept(WorkerSubmission::new(Clerk { serial: 10 }))
    else {
        panic!("two bays are prepared by two submissions");
    };
    let ControlFlow::Break(prepared) =
        remaining.accept(WorkerSubmission::new(Clerk { serial: 11 }))
    else {
        panic!("two bays are prepared by two submissions");
    };
    turns.push(roused(watch.crew.transition(
        FixedSupervisorEvent::WorkerPreparationReturned(prepared),
    )));
    if ending == PeerEnding::WorkersReturnFirst {
        turns.push(watch.exited(peers_exit));
    }
    (watch, turns)
}

/// `docs/actor-laws/fixed-supervisor.md`: a rejected initial operation "emits one
/// `ProxyInputRejected` diagnostic". A coordinated recovery that selected the bay meanwhile
/// does not change that: whichever of the prepared workers and the proxy's exit comes first,
/// the refusal is diagnosed once.
#[test]
fn a_refused_first_start_is_diagnosed_once_inside_a_coordinated_recovery() {
    for ending in [
        PeerEnding::WorkersReturnFirst,
        PeerEnding::ExitsWhilePreparing,
    ] {
        let (watch, turns) = refuse_a_selected_peer(ending);
        let refused: Vec<(Bay, CreationId)> =
            turns.iter().flat_map(|turn| turn.refused.clone()).collect();
        assert_eq!(refused, [(Bay(1), watch.proxies[1])], "{ending:?}");
    }
}

// ---------------------------------------------------------------------------------------------
// Stable proxy: a start whose only answer names another worker's stop
// ---------------------------------------------------------------------------------------------

/// Whose stop the contradictory answer carries.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum NamedStop {
    /// A child this proxy never created.
    Strangers,
    /// The worker that this start replaces, whose own stop was delivered long ago.
    Predecessors,
}

/// What the host still does once it holds the question that it answers wrongly.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Aftermath {
    Misanswer,
    WorkerStops,
    Shutdown,
    RecallSettles,
    PredecessorsRecallSettles,
}

const AFTERMATHS: [Aftermath; 5] = [
    Aftermath::Misanswer,
    Aftermath::WorkerStops,
    Aftermath::Shutdown,
    Aftermath::RecallSettles,
    Aftermath::PredecessorsRecallSettles,
];

/// Whether the host repeats its spent answer, in every shape, after each later turn.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SpentAnswer {
    NeverRepeated,
    AlwaysRepeated,
}

/// One answer to a readiness question, without the attempts that correlate it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Answer {
    Ready,
    EffectsRejected(WorkerInitializationFailure),
    Stopped(ChildStopped<Quay>),
}

/// One owner outcome of a start that was answered wrongly.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Ended {
    Unavailable {
        replaces: Option<CreationId>,
        creation: CreationId,
        failure: WorkerInitializationFailure,
        recall: Option<ShutdownId>,
        stopped: ChildStopped<Quay>,
    },
    /// A start that stayed with the stopped proxy, and the worker it was to replace.
    Retained { replaces: Option<CreationId> },
}

/// Who submitted a first start. Only a supervisor is told that a closing proxy retained it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Submitter {
    DirectOwner,
    Supervisor,
}

fn ended(outcome: &ProxyOutcome<Clerk>) -> Ended {
    let (replaces, result) = match outcome {
        ProxyOutcome::Initial {
            outcome: InitialWorkerOutcome::Resolved { result },
        } => (None, result),
        ProxyOutcome::Replacement {
            outcome: ReplacementOutcome::Resolved { replaces, result },
        } => (Some(replaces.creation()), result),
        ProxyOutcome::Replacement {
            outcome: ReplacementOutcome::RetainedByProxy { replaces, .. },
        } => {
            return Ended::Retained {
                replaces: Some(replaces.creation()),
            };
        }
        ProxyOutcome::Initial {
            outcome: InitialWorkerOutcome::RetainedByProxy { .. },
        } => return Ended::Retained { replaces: None },
        _ => panic!("a start that was answered wrongly has no other outcome"),
    };
    let WorkerStartResult::Unavailable {
        attempt,
        drain:
            ProxyDrain::InitializationRejected {
                failure,
                shutdown,
                stopped,
            },
    } = result
    else {
        panic!("a start that was answered wrongly is an initialization failure");
    };
    Ended::Unavailable {
        replaces,
        creation: attempt.creation(),
        failure: *failure,
        recall: shutdown.as_ref().map(EstablishedShutdownResolved::id),
        stopped: *stopped,
    }
}

/// The attempts of one question, kept after the question itself was spent.
#[derive(Clone)]
struct Spent {
    worker: WorkerAttempt,
    initialization: InitializationAttempt,
}

impl Spent {
    fn of<W>(question: &InitializeWorker<W>) -> Self
    where
        W: Behavior,
        W::Protocol: Protocol<Addr = Quay>,
    {
        Self {
            worker: question.worker(),
            initialization: question.initialization(),
        }
    }

    /// The same attempts under a new answer. Nobody was asked for it.
    fn forge<W>(&self, answer: Answer) -> WorkerInitializationReport<W>
    where
        W: Behavior,
        W::Protocol: Protocol<Addr = Quay>,
    {
        let worker = self.worker.clone();
        let initialization = self.initialization.clone();
        match answer {
            Answer::Ready => WorkerInitializationReport::Ready {
                worker,
                initialization,
            },
            Answer::EffectsRejected(failure) => WorkerInitializationReport::EffectsRejected {
                worker,
                initialization,
                failure,
            },
            Answer::Stopped(stopped) => WorkerInitializationReport::Stopped {
                worker,
                initialization,
                stopped,
            },
        }
    }

    /// The answer a returned report carries. It must still name these attempts.
    fn read<W>(&self, report: &WorkerInitializationReport<W>) -> Answer
    where
        W: Behavior,
        W::Protocol: Protocol<Addr = Quay>,
    {
        let (worker, initialization, answer) = match report {
            WorkerInitializationReport::Ready {
                worker,
                initialization,
            } => (worker, initialization, Answer::Ready),
            WorkerInitializationReport::EffectsRejected {
                worker,
                initialization,
                failure,
            } => (worker, initialization, Answer::EffectsRejected(*failure)),
            WorkerInitializationReport::Stopped {
                worker,
                initialization,
                stopped,
            } => (worker, initialization, Answer::Stopped(*stopped)),
        };
        assert!(*worker == self.worker);
        assert!(*initialization == self.initialization);
        answer
    }
}

/// Every answer that could be forged from a spent question: the worker's own stop first,
/// because that one would settle a worker if the spent attempt were still awaited.
fn forgeries(own: ChildStopped<Quay>, others: ChildStopped<Quay>) -> [Answer; 5] {
    [
        Answer::Stopped(own),
        Answer::Ready,
        Answer::EffectsRejected(WorkerInitializationFailure::EffectsRejected),
        Answer::EffectsRejected(WorkerInitializationFailure::InterpreterCorrupt),
        Answer::Stopped(others),
    ]
}

/// What one transition of a wrongly answered proxy emitted. It never emits anything else.
#[derive(Debug, Eq, PartialEq)]
struct Emitted {
    recalls: usize,
    returned: Vec<(ProxyPhase, Answer)>,
    outcomes: Vec<Ended>,
    course: Course,
}

/// A proxy that waits for one answer, and the plain record of what its host did since.
struct Misanswered {
    post: Active<Post>,
    question: Option<InitializeWorker<Clerk>>,
    spent: Spent,
    origin: Origin,
    submitter: Submitter,
    opened: Instant,
    named: ChildStopped<Quay>,
    stopped: Option<ChildStopped<Quay>>,
    recall: Recall,
    predecessors_recall: Option<ShutdownId>,
    closing: Closing,
    notice: Notice,
}

impl Misanswered {
    fn reach(station: &[Move], named: NamedStop) -> Self {
        let mut stand = Stand::open();
        for step in station {
            stand.play(*step);
        }
        let hand = *stand.hands.last().expect("the station starts a worker");
        let question = sole(mem::take(&mut stand.questions));
        let other = match (named, hand.origin) {
            (NamedStop::Predecessors, Origin::Successor { replaces }) => replaces,
            (NamedStop::Predecessors, Origin::First) | (NamedStop::Strangers, _) => {
                creation_after(60)
            }
        };
        Self {
            spent: Spent::of(&question),
            question: Some(question),
            origin: hand.origin,
            submitter: Submitter::DirectOwner,
            opened: stand.opened,
            named: ChildStopped::new(other, Ok(Exit::Normal), stand.opened),
            stopped: hand
                .stop
                .map(|at| ChildStopped::new(hand.creation, Ok(Exit::Normal), at)),
            recall: hand.recall,
            predecessors_recall: stand.predecessor_recall_pending(&hand),
            closing: stand.closing,
            notice: hand.notice,
            post: stand.post,
        }
    }

    /// The first start of a proxy whose supervisor submitted it.
    fn supervised() -> Self {
        let watch = Watch::open(
            1,
            1,
            permanently(roster::Strategy::OneForOne),
            FailureReaction::RetireMember,
        );
        let (_, control) = settle_at(Lane::Open, sole(watch.starts));
        let (post, question) = asked(control.expect("an open lane admits the control"));
        let opened = epoch();
        Self {
            spent: Spent::of(&question),
            question: Some(question),
            origin: Origin::First,
            submitter: Submitter::Supervisor,
            opened,
            named: ChildStopped::new(creation_after(60), Ok(Exit::Normal), opened),
            stopped: None,
            recall: Recall::Never,
            predecessors_recall: None,
            closing: Closing::Open,
            notice: Notice::Unpublished,
            post,
        }
    }

    fn permits(&self, step: Aftermath) -> Permit {
        match (step, self.closing) {
            (_, Closing::Done) | (Aftermath::Shutdown, Closing::Requested) => Permit::Refused,
            (Aftermath::Shutdown, Closing::Open) => Permit::Granted,
            (Aftermath::Misanswer, _) => self
                .question
                .as_ref()
                .map_or(Permit::Refused, |_| Permit::Granted),
            (Aftermath::WorkerStops, _) => {
                self.stopped.map_or(Permit::Granted, |_| Permit::Refused)
            }
            (Aftermath::RecallSettles, _) => match self.recall {
                Recall::Pending(_) => Permit::Granted,
                Recall::Never | Recall::Settled(_) => Permit::Refused,
            },
            (Aftermath::PredecessorsRecallSettles, _) => self
                .predecessors_recall
                .map_or(Permit::Refused, |_| Permit::Granted),
        }
    }

    /// The start is over once its answer is spent, its worker stopped, and no recall of that
    /// worker is unsettled. What it ended as follows from those records alone.
    fn verdict(&self) -> Option<Ended> {
        let recall = match self.recall {
            Recall::Pending(_) => return None,
            Recall::Never => None,
            Recall::Settled(id) => Some(id),
        };
        match (&self.question, self.stopped) {
            (None, Some(stopped)) => Some(Ended::Unavailable {
                replaces: match self.origin {
                    Origin::First => None,
                    Origin::Successor { replaces } => Some(replaces),
                },
                creation: self.spent.worker.creation(),
                failure: WorkerInitializationFailure::InterpreterCorrupt,
                recall,
                stopped,
            }),
            (Some(_), _) | (None, None) => None,
        }
    }

    fn phase_owed(&self) -> ProxyPhase {
        match (self.closing, self.notice, self.verdict(), &self.question) {
            (Closing::Done, ..) => ProxyPhase::Stopped,
            (Closing::Requested, ..) => ProxyPhase::ShuttingDown,
            (Closing::Open, Notice::Published, ..) => ProxyPhase::EmptyAfter,
            (Closing::Open, Notice::Unpublished, Some(_), _) => ProxyPhase::Replacing,
            (Closing::Open, Notice::Unpublished, None, Some(_)) => ProxyPhase::Initializing,
            (Closing::Open, Notice::Unpublished, None, None) => ProxyPhase::ReturningWorker,
        }
    }

    fn emitted(&mut self, turn: BehaviorActed<Post>) -> Emitted {
        let turn = turn.unwrap_or_else(|never| match never {});
        assert_eq!(turn.creates.len(), 0);
        assert_eq!(turn.sends.worker_observations.len(), 0);
        assert_eq!(turn.sends.worker_initializations.len(), 0);
        assert_eq!(turn.sends.worker_deliveries.len(), 0);
        let recalls: Vec<ShutdownId> = turn
            .sends
            .worker_shutdowns
            .into_requests()
            .iter()
            .map(|recall| recall.id)
            .collect();
        if let [id] = recalls[..] {
            assert_eq!(self.recall, Recall::Never, "a worker is recalled once");
            self.recall = Recall::Pending(id);
        }
        Emitted {
            recalls: recalls.len(),
            returned: turn
                .sends
                .diagnostics
                .into_requests()
                .iter()
                .map(|report| match &report.report {
                    ProxyDiagnostic::UnexpectedWorkerInitialization {
                        phase,
                        initialization,
                    } => (*phase, self.spent.read(initialization)),
                    _ => panic!("only an answer is returned here"),
                })
                .collect(),
            outcomes: turn
                .sends
                .owner_outcomes
                .into_requests()
                .iter()
                .map(|report| ended(&report.report))
                .collect(),
            course: match turn.become_ {
                Step::Continue => Course::Continues,
                Step::Goto(never) => match never {},
                Step::Stop(_) => Course::Ends,
            },
        }
    }

    /// Take one turn and compare all that the proxy emitted with what the records owe.
    fn play(&mut self, step: Aftermath, context: &str) {
        let before = self.post.definition().phase();
        assert_eq!(before, self.phase_owed(), "{context}");
        let mut returned = Vec::new();
        let turn = match step {
            Aftermath::Misanswer => {
                returned.push((before, Answer::Stopped(self.named)));
                let question = self.question.take().expect("a permitted turn");
                self.post
                    .on(question.resolve(WorkerInitializationOutcome::Stopped(self.named)))
            }
            Aftermath::WorkerStops => {
                let own = self.own_stop();
                self.stopped = Some(own);
                self.post.on(own)
            }
            Aftermath::Shutdown => {
                self.closing = Closing::Requested;
                self.post.on(ProxyControl::shutdown())
            }
            Aftermath::RecallSettles => {
                let Recall::Pending(id) = self.recall else {
                    panic!("a permitted turn");
                };
                self.recall = Recall::Settled(id);
                self.post
                    .on(EstablishedShutdownResolved::<Counter>::accepted(id))
            }
            Aftermath::PredecessorsRecallSettles => {
                let id = self.predecessors_recall.take().expect("a permitted turn");
                self.post
                    .on(EstablishedShutdownResolved::<Counter>::accepted(id))
            }
        };
        // A running worker must leave once its answer is spent or the proxy closes.
        let recalls = match (self.recall, self.stopped, &self.question, self.closing) {
            (Recall::Never, None, None, _) | (Recall::Never, None, _, Closing::Requested) => 1,
            _ => 0,
        };
        let emitted = self.emitted(turn);
        let mut outcomes = Vec::new();
        let mut course = Course::Continues;
        let unpublished = match self.notice {
            Notice::Unpublished => self
                .verdict()
                .filter(|_| self.predecessors_recall.is_none()),
            Notice::Published => None,
        };
        match (self.closing, self.notice, unpublished) {
            (Closing::Open, _, Some(verdict)) => {
                self.notice = Notice::Published;
                outcomes.push(verdict);
            }
            (Closing::Requested, Notice::Unpublished, Some(_)) => {
                match (self.origin, self.submitter) {
                    (Origin::Successor { replaces }, _) => outcomes.push(Ended::Retained {
                        replaces: Some(replaces),
                    }),
                    (Origin::First, Submitter::Supervisor) => {
                        outcomes.push(Ended::Retained { replaces: None });
                    }
                    (Origin::First, Submitter::DirectOwner) => {}
                }
                self.closing = Closing::Done;
                course = Course::Ends;
            }
            (Closing::Requested, Notice::Published, _) => {
                self.closing = Closing::Done;
                course = Course::Ends;
            }
            _ => {}
        }
        assert_eq!(
            emitted,
            Emitted {
                recalls,
                returned,
                outcomes,
                course,
            },
            "{context}"
        );
        assert_eq!(
            self.post.definition().phase(),
            self.phase_owed(),
            "{context}"
        );
    }

    fn own_stop(&self) -> ChildStopped<Quay> {
        let at = self.opened + nanos(1_000);
        self.stopped.unwrap_or_else(|| {
            ChildStopped::new(self.spent.worker.creation(), Ok(Exit::Normal), at)
        })
    }

    /// Each forged repetition of the spent answer comes back whole and moves nothing.
    fn repeat_the_spent_answer(&mut self, context: &str) {
        for forged in forgeries(self.own_stop(), self.named) {
            let phase = self.post.definition().phase();
            let turn = self.post.on(self.spent.forge::<Clerk>(forged));
            assert_eq!(
                self.emitted(turn),
                Emitted {
                    recalls: 0,
                    returned: vec![(phase, forged)],
                    outcomes: Vec::new(),
                    course: Course::Continues,
                },
                "{context}: {forged:?}"
            );
            assert_eq!(
                self.post.definition().phase(),
                phase,
                "{context}: {forged:?}"
            );
        }
    }

    /// A start that failed leaves an empty proxy, which still accepts one replacement.
    fn accept_a_successor(&mut self, context: &str) {
        let replaced = self
            .post
            .on(ProxyControl::replace(Clerk { serial: 77 }))
            .unwrap_or_else(|never| match never {});
        assert_eq!(replaced.sends.owner_outcomes.len(), 0, "{context}");
        let birth = sole(replaced.creates);
        assert_eq!(
            birth.kind(),
            CreationKind::Replacement {
                previous: self.spent.worker.creation()
            },
            "{context}"
        );
    }
}

/// A new proxy that carried out one start control up to its readiness question.
fn asked(control: ProxyControl<Clerk>) -> (Active<Post>, InitializeWorker<Clerk>) {
    let mut post = Post::new()
        .initialize()
        .unwrap_or_else(|never| match never {})
        .behavior;
    let started = post.on(control).unwrap_or_else(|never| match never {});
    let birth = sole(started.creates);
    let mooring = Mooring {
        quay: 710,
        visit: 0,
    };
    let born = post
        .on(moored(birth.id(), birth.kind(), mooring))
        .unwrap_or_else(|never| match never {});
    let question = sole(born.sends.worker_initializations.into_requests());
    (post, question)
}

/// Replay `script` from a fresh proxy, then try every permitted turn, to the end.
fn walk_aftermath<Reach: Fn() -> Misanswered>(
    reach: &Reach,
    station: &str,
    answers: SpentAnswer,
    script: &mut Vec<Aftermath>,
    finished: &mut u64,
) {
    let context = format!("{answers:?} {station}: {script:?}");
    let mut proxy = reach();
    for step in script.iter() {
        proxy.play(*step, &context);
        if answers == SpentAnswer::AlwaysRepeated
            && proxy.question.is_none()
            && proxy.closing != Closing::Done
        {
            proxy.repeat_the_spent_answer(&context);
        }
    }
    let permitted: Vec<Aftermath> = AFTERMATHS
        .into_iter()
        .filter(|step| proxy.permits(*step) == Permit::Granted)
        .collect();
    if permitted.is_empty() {
        assert_eq!(
            proxy.closing,
            Closing::Done,
            "{context}: the host owes nothing more, so the proxy stopped"
        );
        *finished += 1;
    }
    if (proxy.closing, proxy.notice) == (Closing::Open, Notice::Published) {
        proxy.accept_a_successor(&context);
    }
    for step in permitted {
        script.push(step);
        walk_aftermath(reach, station, answers, script, finished);
        script.pop();
    }
}

/// `docs/actor-laws/proxy.md`: an authentic `Stopped` report "whose nested `ChildStopped` names
/// a different child cannot be followed by another report: it emits one
/// `UnexpectedWorkerInitialization` diagnostic, classifies the spent startup as
/// `WorkerInitializationFailure::InterpreterCorrupt`", and "shutdown never waits for a spent
/// `InitializeWorker` request".
///
/// Every order of that answer, the worker's own stop, both recalls, and a shutdown, for a first
/// start and for a replacement whose predecessor's recall is settled or still owed, entered
/// before or after the worker stopped and the proxy began to close. The running worker is
/// recalled once, the owner hears one outcome, and the proxy stops with the last thing it is
/// owed. The same holds when the host repeats its spent answer in every shape after each turn.
#[test]
fn a_start_answered_with_another_workers_stop_settles_in_every_order() {
    let first = vec![Move::Start];
    let settled = vec![
        Move::Start,
        Move::BirthArrives,
        Move::AnswerReady,
        Move::Replace,
        Move::RecallAccepted,
        Move::WorkerStops,
    ];
    let owed = vec![
        Move::Start,
        Move::BirthArrives,
        Move::AnswerReady,
        Move::Replace,
        Move::WorkerStops,
    ];
    let approaches: [&[Move]; 5] = [
        &[],
        &[Move::WorkerStops],
        &[Move::Shutdown],
        &[Move::WorkerStops, Move::Shutdown],
        &[Move::Shutdown, Move::WorkerStops],
    ];
    for (start, named) in [
        (&first, NamedStop::Strangers),
        (&settled, NamedStop::Strangers),
        (&settled, NamedStop::Predecessors),
        (&owed, NamedStop::Strangers),
        (&owed, NamedStop::Predecessors),
    ] {
        for approach in approaches {
            let station = [start.as_slice(), approach, &[Move::BirthArrives]].concat();
            settles_in_every_order(
                &|| Misanswered::reach(&station, named),
                &format!("{named:?} after {station:?}"),
            );
        }
    }
    settles_in_every_order(&Misanswered::supervised, "submitted by a supervisor");
}

fn settles_in_every_order<Reach: Fn() -> Misanswered>(reach: &Reach, station: &str) {
    for answers in [SpentAnswer::NeverRepeated, SpentAnswer::AlwaysRepeated] {
        let mut finished = 0;
        walk_aftermath(reach, station, answers, &mut Vec::new(), &mut finished);
        assert!(finished > 0, "{station} reached no end");
    }
}

// ---------------------------------------------------------------------------------------------
// Direct-worker pools: a spent initialization attempt is never accepted again
// ---------------------------------------------------------------------------------------------

/// When the pool is asked to close, next to the contradictory answer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PoolClosing {
    Never,
    BeforeTheAnswer,
    AfterTheAnswer,
}

/// Which of the two things that end a recalled worker arrives first.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LeavesBy {
    StopThenRecall,
    RecallThenStop,
}

/// Each forgery is one diagnostic and nothing else: no slot, no recall, no recovery, no end.
fn refuse_every_forgery<P: StartupPool>(
    pool: &mut P,
    spent: &Spent,
    own: ChildStopped<Quay>,
    others: ChildStopped<Quay>,
    context: &str,
) {
    for forged in forgeries(own, others) {
        let turn = pool.answered(spent.forge(forged));
        assert_eq!(
            (
                turn.births.len(),
                turn.questions.len(),
                turn.preparations,
                turn.recalls.len(),
                turn.diagnostics,
                turn.course,
            ),
            (0, 0, 0, 0, 1, Course::Continues),
            "{context}: {forged:?}"
        );
    }
}

fn a_spent_answer_stays_spent<P: StartupPool>(closing: PoolClosing, leaves: LeavesBy) {
    let context = format!("{} {closing:?} {leaves:?}", P::NAME);
    let limit = RestartLimit::new(3, Duration::from_secs(10));
    let mut opening = Opening::<P>::begin(1, 1, permanent(limit, RestartRelease::immediate()));
    let question = opening.take_question(0);
    let spent = Spent::of(&question);
    let own = ChildStopped::new(opening.workers[0], Ok(Exit::Normal), opening.opened);
    let others = ChildStopped::new(creation_after(60), Ok(Exit::Normal), opening.opened);
    let pool = &mut opening.pool;

    let mut recalls = Vec::new();
    if closing == PoolClosing::BeforeTheAnswer {
        recalls.append(&mut pool.close().recalls);
    }
    let mut answered =
        pool.answered(question.resolve(WorkerInitializationOutcome::Stopped(others)));
    assert_eq!(
        (answered.diagnostics, answered.preparations, answered.course),
        (1, 0, Course::Continues),
        "{context}: the contradictory answer is returned once"
    );
    recalls.append(&mut answered.recalls);
    refuse_every_forgery(pool, &spent, own, others, &context);
    if closing == PoolClosing::AfterTheAnswer {
        let closed = pool.close();
        assert_eq!(
            (closed.diagnostics, closed.course),
            (0, Course::Continues),
            "{context}"
        );
        recalls.extend(closed.recalls);
        refuse_every_forgery(pool, &spent, own, others, &context);
    }
    let recall = EstablishedShutdownResolved::accepted(sole(recalls));

    let earlier = match leaves {
        LeavesBy::StopThenRecall => pool.stopped(own),
        LeavesBy::RecallThenStop => {
            pool.recall_settled(EstablishedShutdownResolved::accepted(recall.id()))
        }
    };
    assert_eq!(
        (earlier.diagnostics, earlier.preparations, earlier.course),
        (0, 0, Course::Continues),
        "{context}: a recalled worker leaves by its stop and its settled recall"
    );
    refuse_every_forgery(pool, &spent, own, others, &context);
    let last = match leaves {
        LeavesBy::StopThenRecall => pool.recall_settled(recall),
        LeavesBy::RecallThenStop => pool.stopped(own),
    };
    let (preparations, course) = match closing {
        PoolClosing::Never => (1, Course::Continues),
        PoolClosing::BeforeTheAnswer | PoolClosing::AfterTheAnswer => (0, Course::Ends),
    };
    assert_eq!(
        (last.diagnostics, last.preparations, last.course),
        (0, preparations, course),
        "{context}: the last of the two ends the worker"
    );
    if closing == PoolClosing::Never {
        refuse_every_forgery(pool, &spent, own, others, &context);
    }
}

/// `docs/actor-laws/keyed-pool.md`: "an authentic `InitializeWorker` report naming another
/// child's stop consumes that affine request". The attempts that the report names can still be
/// cloned, so a host can forge the answer again. Each forgery is returned once and moves
/// nothing, whether the worker is being recalled, draining, or already gone.
#[test]
fn a_spent_initialization_attempt_is_refused_in_every_phase_of_both_pools() {
    for closing in [
        PoolClosing::Never,
        PoolClosing::BeforeTheAnswer,
        PoolClosing::AfterTheAnswer,
    ] {
        for leaves in [LeavesBy::StopThenRecall, LeavesBy::RecallThenStop] {
            a_spent_answer_stays_spent::<Active<Line<Agency>>>(closing, leaves);
            a_spent_answer_stays_spent::<Active<Keyed>>(closing, leaves);
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Fixed supervisor: every prepared worker of a recovery that lost a peer is returned
// ---------------------------------------------------------------------------------------------

/// A refused recovery: the bay whose stop began it, and each unused worker with its bay.
type ReturnedWorkers = (Bay, Vec<(Bay, Clerk)>);

/// Split the returned preparations from everything else that one transition emitted.
fn roused_with_returns(turn: BehaviorActed<Crew>) -> (Vec<ReturnedWorkers>, Roused) {
    let mut turn = turn.unwrap_or_else(|_| panic!("no input of this host fails the supervisor"));
    let mut returns = Vec::new();
    let mut others = Vec::new();
    for action in mem::replace(
        &mut turn.sends.diagnostics,
        InterpreterRequests::new(Vec::new()),
    )
    .into_requests()
    {
        match action {
            DiagnosticAction::Deliver {
                route,
                diagnostic: FixedDiagnostic::WorkerPreparationFailed(failure),
            } => {
                assert!(route == findings());
                assert!(matches!(
                    failure.reason(),
                    roster::WorkerPreparationFailureReason::ProxyStopped
                ));
                let trigger = *failure.role();
                let workers = failure
                    .into_prepared()
                    .map(|(bay, submission)| (*bay, submission.into_worker()))
                    .collect();
                returns.push((trigger, workers));
            }
            action => others.push(action),
        }
    }
    turn.sends.diagnostics = InterpreterRequests::new(others);
    (returns, roused(Ok(turn)))
}

/// A bay by its place in the roster.
fn bay(place: usize) -> Bay {
    Bay(u8::try_from(place).expect("a small roster"))
}

/// Bring one bay online through a real proxy. Returns the proxy and its worker.
fn bring_online(watch: &mut Watch, place: usize) -> (Active<Post>, CreationId) {
    let start = take_start_of(watch, place);
    let (admitted, control) = settle_at(Lane::Open, start);
    watch.settled(admitted).silent("the admitted start");
    let (post, worker, ready) = readied(control.expect("an open lane admits the control"));
    watch
        .told_by(watch.proxies[place], ready)
        .silent("readiness");
    (post, worker)
}

/// Bring one bay online and stop its worker. Returns what the supervisor then requested.
fn stop_an_online_bay(watch: &mut Watch, place: usize) -> Roused {
    let (mut post, worker) = bring_online(watch, place);
    let stopped = ChildStopped::new(worker, Ok(Exit::Normal), watch.opened);
    let left = post.on(stopped).unwrap_or_else(|never| match never {});
    let report = sole(left.sends.owner_outcomes.into_requests()).report;
    watch.told_by(watch.proxies[place], report)
}

fn take_start_of(watch: &mut Watch, place: usize) -> CrewStart {
    let position = watch
        .starts
        .iter()
        .position(|start| start.creation() == watch.proxies[place])
        .expect("the bay's start is in flight");
    watch.starts.remove(position).expect("the bay's start")
}

fn refuse_start_of(watch: &mut Watch, place: usize) -> Roused {
    let start = take_start_of(watch, place);
    let (refusal, _) = settle_at(Lane::Closed, start);
    watch.settled(refusal)
}

/// Settle one emitted shutdown and deliver its proxy's exit.
fn retire_proxy(watch: &mut Watch, shutdown: CrewStart) -> [Roused; 2] {
    let proxy = shutdown.creation();
    let (settlement, _) = settle_at(Lane::Closed, shutdown);
    let settled = watch.settled(settlement);
    let stopped = watch.exit_of(proxy);
    [settled, watch.exited(stopped)]
}

/// When the prepared workers return, next to the exit of the proxy that refused its start.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkersReturn {
    AfterTheExit,
    BeforeTheExit,
}

/// One recovery of three bays: bay `trigger` was online and stopped, and bay `refused` was
/// selected while its first start was in flight.
#[derive(Clone, Copy, Debug)]
struct LostPeer {
    strategy: roster::Strategy,
    trigger: usize,
    refused: usize,
}

const LOST_PEERS: [LostPeer; 9] = [
    lost_peer(roster::Strategy::OneForAll, 0, 1),
    lost_peer(roster::Strategy::OneForAll, 0, 2),
    lost_peer(roster::Strategy::OneForAll, 1, 0),
    lost_peer(roster::Strategy::OneForAll, 1, 2),
    lost_peer(roster::Strategy::OneForAll, 2, 0),
    lost_peer(roster::Strategy::OneForAll, 2, 1),
    lost_peer(roster::Strategy::RestForOne, 0, 1),
    lost_peer(roster::Strategy::RestForOne, 0, 2),
    lost_peer(roster::Strategy::RestForOne, 1, 2),
];

const fn lost_peer(strategy: roster::Strategy, trigger: usize, refused: usize) -> LostPeer {
    LostPeer {
        strategy,
        trigger,
        refused,
    }
}

impl LostPeer {
    /// The selected bays in declaration order, each with the worker prepared for it.
    fn prepared(self) -> Vec<(Bay, Clerk)> {
        let selected = match self.strategy {
            roster::Strategy::OneForOne => self.trigger..self.trigger + 1,
            roster::Strategy::OneForAll => 0..3,
            roster::Strategy::RestForOne => self.trigger..3,
        };
        selected
            .map(|place| (bay(place), successor_of(bay(place))))
            .collect()
    }

    /// Begin the recovery. Returns the workers that the source prepared for it, in transit.
    fn begin(self, reaction: FailureReaction) -> (Watch, WorkerPreparation<Agency, Bay, Clerk>) {
        let mut watch = Watch::open(3, 3, permanently(self.strategy), reaction);
        assert_eq!(watch.starts.len(), 3, "every first start is in flight");
        let recovering = stop_an_online_bay(&mut watch, self.trigger);
        let (receipt, mut starting) = sole(recovering.preparations).start();
        roused(
            watch
                .crew
                .transition(FixedSupervisorEvent::WorkerPreparationStarted(
                    SettledItem::Attempted(ItemSettlement::Accepted(receipt)),
                )),
        )
        .silent("the source began");
        let first = *starting.source_and_role().1;
        let mut progress = starting.accept(WorkerSubmission::new(successor_of(first)));
        loop {
            match progress {
                ControlFlow::Break(prepared) => return (watch, prepared),
                ControlFlow::Continue(mut pending) => {
                    let next = *pending.source_and_role().1;
                    progress = pending.accept(WorkerSubmission::new(successor_of(next)));
                }
            }
        }
    }
}

/// The worker a source prepares for a bay. Its serial names the bay.
fn successor_of(bay: Bay) -> Clerk {
    Clerk {
        serial: 10 + u64::from(bay.0),
    }
}

fn workers_return(
    watch: &mut Watch,
    prepared: WorkerPreparation<Agency, Bay, Clerk>,
) -> (Vec<ReturnedWorkers>, Roused) {
    roused_with_returns(
        watch
            .crew
            .transition(FixedSupervisorEvent::WorkerPreparationReturned(prepared)),
    )
}

/// `docs/actor-laws/fixed-supervisor.md`: a refused first start "emits one `ProxyInputRejected`
/// diagnostic", the member "leaves any coordinated recovery", and "the returned batch is refused
/// whole and every prepared worker leaves in `WorkerPreparationFailed`".
///
/// For every trigger and refused peer of a roster of three, and in both orders of the exit and
/// the returned workers: the refusal is diagnosed in its own transition, the exit is quiet, and
/// each prepared worker comes back once, for its own bay, in declaration order. Only the
/// trigger's proxy is then recalled. The third bay serves on, and a shutdown ends the supervisor
/// with that bay's exit, so the recovery left nothing owed.
#[test]
fn every_prepared_worker_returns_when_a_selected_peer_refuses_its_first_start() {
    for lost in LOST_PEERS {
        for order in [WorkersReturn::AfterTheExit, WorkersReturn::BeforeTheExit] {
            let context = format!("{lost:?} {order:?}");
            let (mut watch, prepared) = lost.begin(FailureReaction::RetireMember);
            let refusal = refuse_start_of(&mut watch, lost.refused);
            assert_eq!(
                refusal.refused,
                [(bay(lost.refused), watch.proxies[lost.refused])],
                "{context}"
            );
            assert_eq!(
                (
                    refusal.named(),
                    refusal.preparations.len(),
                    refusal.strange_stops.len(),
                    refusal.others,
                    refusal.course
                ),
                (Vec::new(), 0, 0, 0, Course::Continues),
                "{context}"
            );

            let refusers_exit = watch.exit_of(watch.proxies[lost.refused]);
            if order == WorkersReturn::AfterTheExit {
                watch.exited(refusers_exit).silent(&context);
            }
            let (returns, mut turn) = workers_return(&mut watch, prepared);
            assert_eq!(returns, [(bay(lost.trigger), lost.prepared())], "{context}");
            assert_eq!(turn.named(), [watch.proxies[lost.trigger]], "{context}");
            let recall = sole(mem::take(&mut turn.starts));
            turn.silent(&context);
            assert_eq!(turn.course, Course::Continues, "{context}");
            if order == WorkersReturn::BeforeTheExit {
                watch.exited(refusers_exit).silent(&context);
            }
            assert_stray_exit(&mut watch, refusers_exit);

            for settled in retire_proxy(&mut watch, recall) {
                settled.silent(&context);
                assert_eq!(settled.course, Course::Continues, "{context}");
            }
            let bystander = 3 - lost.trigger - lost.refused;
            bring_online(&mut watch, bystander);
            let closing = watch.close();
            assert_eq!(closing.named(), [watch.proxies[bystander]], "{context}");
            let [settled, last] = retire_proxy(&mut watch, sole(closing.starts));
            settled.silent(&context);
            last.silent(&context);
            assert_eq!(
                (settled.course, last.course),
                (Course::Continues, Course::Ends),
                "{context}"
            );
        }
    }
}

/// A selected peer may also lose its first start to its own worker. Its proxy admitted the
/// start and reports that the worker never became ready. That outcome is diagnosed at once, its
/// live proxy is recalled, and every prepared worker still comes back once.
#[test]
fn every_prepared_worker_returns_when_a_selected_peers_first_worker_fails() {
    for lost in LOST_PEERS {
        for order in [WorkersReturn::AfterTheExit, WorkersReturn::BeforeTheExit] {
            let context = format!("{lost:?} {order:?}");
            let (mut watch, prepared) = lost.begin(FailureReaction::RetireMember);
            let peer = watch.proxies[lost.refused];
            let start = take_start_of(&mut watch, lost.refused);
            let (admitted, control) = settle_at(Lane::Open, start);
            watch.settled(admitted).silent(&context);
            let failed = failed_first_start(control.expect("an open lane admits the control"));
            let mut told = watch.told_by(peer, failed);
            assert_eq!(
                told.named(),
                [peer],
                "{context}: its live proxy is recalled"
            );
            assert_eq!(
                (told.refused.len(), told.others, told.course),
                (0, 1, Course::Continues),
                "{context}: the outcome is diagnosed once"
            );
            let mut prepared = Some(prepared);
            let mut returns = Vec::new();
            if order == WorkersReturn::BeforeTheExit {
                let workers = prepared.take().expect("the workers return once");
                returns.push(workers_return(&mut watch, workers));
            }
            for settled in retire_proxy(&mut watch, sole(mem::take(&mut told.starts))) {
                settled.silent(&context);
                assert_eq!(settled.course, Course::Continues, "{context}");
            }
            if let Some(workers) = prepared {
                returns.push(workers_return(&mut watch, workers));
            }
            let (returned, turn) = sole(returns);
            assert_eq!(
                returned,
                [(bay(lost.trigger), lost.prepared())],
                "{context}"
            );
            assert_eq!(turn.named(), [watch.proxies[lost.trigger]], "{context}");
            assert_eq!(turn.others, 0, "{context}");
        }
    }
}

/// What a real proxy reports when its first worker rejected its initialization effects.
fn failed_first_start(control: ProxyControl<Clerk>) -> ProxyOutcome<Clerk> {
    let (mut post, question) = asked(control);
    let worker = question.worker().creation();
    let rejected = post
        .on(
            question.resolve(WorkerInitializationOutcome::EffectsRejected(
                WorkerInitializationFailure::EffectsRejected,
            )),
        )
        .unwrap_or_else(|never| match never {});
    let recall = sole(rejected.sends.worker_shutdowns.into_requests()).id;
    let settled = post
        .on(EstablishedShutdownResolved::<Counter>::accepted(recall))
        .unwrap_or_else(|never| match never {});
    assert_eq!(settled.sends.owner_outcomes.len(), 0);
    let stopped = post
        .on(ChildStopped::new(worker, Ok(Exit::Normal), epoch()))
        .unwrap_or_else(|never| match never {});
    sole(stopped.sends.owner_outcomes.into_requests()).report
}

/// Under `StopSupervisor` the refusal closes the whole roster while the source still prepares.
/// The drain then waits for the prepared workers as well as for every proxy, in either order.
#[test]
fn a_refusal_that_closes_a_preparing_supervisor_still_awaits_the_prepared_workers() {
    for lost in LOST_PEERS {
        for order in [WorkersReturn::AfterTheExit, WorkersReturn::BeforeTheExit] {
            let context = format!("{lost:?} {order:?}");
            let (mut watch, prepared) = lost.begin(FailureReaction::StopSupervisor);
            let mut refusal = refuse_start_of(&mut watch, lost.refused);
            assert_eq!(
                refusal.refused,
                [(bay(lost.refused), watch.proxies[lost.refused])],
                "{context}"
            );
            let recalled = refusal.named();
            assert_eq!(recalled.len(), 3, "{context}");
            for proxy in &watch.proxies {
                assert!(
                    recalled.contains(proxy),
                    "{context}: every proxy is recalled"
                );
            }
            let mut turns = Vec::new();
            let mut in_transit = Some(prepared);
            if order == WorkersReturn::BeforeTheExit {
                let workers = in_transit.take().expect("the workers return once");
                let (returns, turn) = workers_return(&mut watch, workers);
                assert_eq!(returns, [], "{context}: a closing supervisor keeps them");
                turns.push(turn);
            }
            let bystander = 3 - lost.trigger - lost.refused;
            turns.push(refuse_start_of(&mut watch, bystander));
            for shutdown in mem::take(&mut refusal.starts) {
                turns.extend(retire_proxy(&mut watch, shutdown));
            }
            if let Some(workers) = in_transit {
                let (returns, turn) = workers_return(&mut watch, workers);
                assert_eq!(returns, [], "{context}: a closing supervisor keeps them");
                turns.push(turn);
            }
            let last = turns.pop().expect("the last thing owed");
            last.silent(&context);
            assert_eq!(last.course, Course::Ends, "{context}");
            for turn in turns {
                turn.silent(&context);
                assert_eq!(turn.course, Course::Continues, "{context}");
            }
        }
    }
}

// --- a worker that an admitted recovery already paired with a proxy --------------------------

/// A worker that is counted in `aboard` from its preparation until it is destroyed.
struct Porter {
    aboard: Arc<AtomicUsize>,
}

impl Porter {
    fn prepare(aboard: &Arc<AtomicUsize>) -> WorkerSubmission<Self> {
        aboard.fetch_add(1, Ordering::AcqRel);
        WorkerSubmission::new(Self {
            aboard: Arc::clone(aboard),
        })
    }
}

impl Drop for Porter {
    fn drop(&mut self) {
        self.aboard.fetch_sub(1, Ordering::AcqRel);
    }
}

impl Behavior for Porter {
    type Protocol = MessageProtocol<Quay, u64>;
    type Event = User<Quay, u64>;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::stop())
    }
}

impl WorkerSource<Bay, Porter> for Agency {
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

type PorterFindings = MessageProtocol<Quay, FixedDiagnostic<Bay, Porter, Agency>>;
type PorterCrew =
    FixedSupervisor<Bay, Porter, Agency, EstablishedRecipient<PorterFindings>, Infallible>;
type PorterStart = ProxyOperation<Here, Porter>;

/// The control lane of a porter's proxy. What it admits leaves the supervisor for good.
struct PorterGate {
    lane: Lane,
}

impl ProxyControlAdmission<Porter> for PorterGate {
    fn admit_proxy_control(
        &mut self,
        _: CreationId,
        control: ProxyControl<Porter>,
    ) -> ItemSettlement<
        ProxyControl<Porter>,
        EstablishedActor<StableProxy<Porter>>,
        ChildInputReason,
        Never,
    > {
        match self.lane {
            Lane::Open => ItemSettlement::Accepted(EstablishedActor::issued(Mooring {
                quay: 510,
                visit: 0,
            })),
            Lane::Closed => ItemSettlement::Rejected {
                item: control,
                reason: ChildInputReason::ClosedControlLane,
            },
        }
    }
}

fn settle_porter(lane: Lane, operation: PorterStart) -> FixedSupervisorEventOf<PorterCrew> {
    let mut progress = Some(InterpretationProgress::Original(operation));
    ProxyOperation::settle(&mut progress, &mut PorterGate { lane });
    let Some(InterpretationProgress::Completed(settlement)) = progress else {
        panic!("the gate settles the operation it was given");
    };
    FixedSupervisorEvent::ProxyInputSettled(SettledItem::Attempted(settlement.into_settlement()))
}

type FixedSupervisorEventOf<Crew> = <Crew as Behavior>::Event;

/// How the peer leaves the admitted recovery that waits for its first start.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PeerLeaves {
    ByExit,
    ByRefusal,
}

/// Returns how many of the two prepared workers still exist once the peer's bay retired, with
/// everything the supervisor emitted and the supervisor itself still held.
fn prepared_workers_left(leaves: PeerLeaves) -> usize {
    let first_workers = Arc::new(AtomicUsize::new(0));
    let begun = roster::new(
        |_: &Bay| -> Result<WorkerSubmission<Porter>, Never> {
            Ok(Porter::prepare(&first_workers))
        },
        bays(2),
        roster::Config {
            startup: StartupLimit::new(2).expect("a positive startup limit"),
            recovery: permanently(roster::Strategy::OneForAll),
            failure: FailureReaction::RetireMember,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(
                EstablishedRecipient::<PorterFindings>::issued(Mooring { quay: 8, visit: 0 }),
            ),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("each bay has a porter"))
    .initialize()
    .unwrap_or_else(|_| panic!("the supervisor initializes"));
    let mut crew = begun.behavior;
    let proxies: Vec<CreationId> = begun.actions.creates.iter().map(CreateChild::id).collect();
    let arrivals = begun
        .actions
        .creates
        .iter()
        .zip(0_u64..)
        .map(|(birth, visit)| {
            SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::Established(
                CommittedChild::new(
                    birth.id(),
                    birth.kind(),
                    EstablishedActor::issued(Mooring { quay: 410, visit }),
                ),
            )))
        })
        .collect();
    let mut take = |event: FixedSupervisorEventOf<PorterCrew>| {
        crew.transition(event)
            .unwrap_or_else(|_| panic!("no input of this host fails the supervisor"))
    };
    let opened = take(FixedSupervisorEvent::ProxyCreationsSettled(
        CreationsSettled::new(CreationSettlement::Settled(arrivals)),
    ));
    let mut starts: VecDeque<PorterStart> = opened.sends.proxy_operations.into_items().into();
    let first = starts.pop_front().expect("the first bay's start");
    let peers = starts.pop_front().expect("the peer's start");
    let mut held = vec![take(settle_porter(Lane::Open, first))];

    // The worker evidence comes from a real proxy, whose reports name no worker type.
    let question = twin_question();
    let attempt = question.worker();
    let report = |outcome| {
        FixedSupervisorEvent::ProxyReported(ChildReport::new(proxies[0], outcome, epoch()))
    };
    held.push(take(report(ProxyOutcome::Initial {
        outcome: InitialWorkerOutcome::Resolved {
            result: WorkerStartResult::Ready {
                attempt: attempt.clone(),
            },
        },
    })));
    let stopped = ChildStopped::new(attempt.creation(), Ok(Exit::Normal), epoch());
    let recovering = take(report(ProxyOutcome::WorkerStopped {
        worker: attempt,
        stopped,
    }));
    let (receipt, starting) = sole(recovering.sends.worker_preparations.into_items()).start();
    held.push(take(FixedSupervisorEvent::WorkerPreparationStarted(
        SettledItem::Attempted(ItemSettlement::Accepted(receipt)),
    )));
    let prepared = Arc::new(AtomicUsize::new(0));
    let ControlFlow::Continue(pending) = starting.accept(Porter::prepare(&prepared)) else {
        panic!("two bays are prepared by two submissions");
    };
    let ControlFlow::Break(both) = pending.accept(Porter::prepare(&prepared)) else {
        panic!("two bays are prepared by two submissions");
    };
    held.push(take(FixedSupervisorEvent::WorkerPreparationReturned(both)));
    let emitted: Vec<(usize, usize)> = held
        .iter()
        .map(|turn| {
            (
                turn.sends.proxy_operations.len(),
                turn.sends.diagnostics.len(),
            )
        })
        .collect();
    assert_eq!(
        emitted,
        [(0, 0), (0, 0), (0, 0), (1, 0)],
        "the recovery is admitted and replaces only the stopped worker"
    );
    assert_eq!(prepared.load(Ordering::Acquire), 2, "both workers exist");

    if leaves == PeerLeaves::ByRefusal {
        held.push(take(settle_porter(Lane::Closed, peers)));
    }
    held.push(take(FixedSupervisorEvent::ProxyStopped(ChildStopped::new(
        proxies[1],
        Ok(Exit::Normal),
        epoch(),
    ))));
    let left = prepared.load(Ordering::Acquire);
    drop(held);
    drop(crew);
    assert_eq!(
        prepared.load(Ordering::Acquire),
        0,
        "the supervisor and its actions were the only owners"
    );
    left
}

/// `docs/fixed-supervisor.md`: "A worker already paired with a proxy stays with the retired role
/// until the supervisor retires." `docs/actor-laws/fixed-supervisor.md`, ownership table: a
/// prepared replacement is "returned on input rejection or transferred through drain".
///
/// An admitted recovery holds one prepared worker for a peer whose first start is still in
/// flight. However that peer's bay retires, its worker is not destroyed: it is either returned
/// in a diagnostic or kept until the supervisor retires.
#[test]
fn an_admitted_recovery_keeps_the_worker_of_a_peer_that_leaves() {
    for leaves in [PeerLeaves::ByExit, PeerLeaves::ByRefusal] {
        assert_eq!(prepared_workers_left(leaves), 2, "{leaves:?}");
    }
}
