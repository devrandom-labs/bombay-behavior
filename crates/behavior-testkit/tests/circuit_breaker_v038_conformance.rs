//! Independent conformance suite for the v0.38 multi-flight `CircuitBreaker` and the
//! `PartitionedCircuitBreaker`.
//!
//! Expected results come from the published contract, never from the transition code. Two
//! reference models use representations the production circuit does not have:
//!
//! - [`ReferenceCircuit`] stamps every ticket with the epoch that admitted it. A pre-open
//!   attempt is a running ticket of an earlier epoch, so nothing is moved when a circuit opens.
//! - [`ReferencePartitions`] keeps a flat register of open tickets beside residency records
//!   ordered by a logical admission clock, so eviction is a minimum and not a list position.
//!
//! Neither model has a pool of timer names. Each derives the lowest unoccupied name from whoever
//! holds a live timer at that moment, so a name can be neither leaked nor released twice.
//!
//! [`ReplyCustody`] audits every emission of every test without consulting either model. It also
//! decides alone whether a settlement must be reported as drained, and how many attempts drain.
//!
//! Basing a breaker close to `TimerId(u64::MAX)` makes timer names scarce. A shortage answers
//! `TimerIdsExhausted` and changes nothing else, so neither model has a state for it and no input
//! here may ever show `BreakerPhase::Exhausted` or answer `BreakerRejection::Exhausted`. Both
//! need `2^63` inputs and are not covered.

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::hash::{DefaultHasher, Hash, Hasher as _};
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use behavior_actors::{
    Activate as _, Active, BreakerAttempt, BreakerCompletion, BreakerError, BreakerMessage,
    BreakerOutcome, BreakerPhase, BreakerRejection, BreakerSends, CircuitBreaker, ClosedPhase,
    PartitionedBreakerMessage, PartitionedCircuitBreaker, ProbePhase, ScheduleAfter, TimerElapsed,
    TimerGeneration, TimerId,
};
use behavior_core::{
    Actions, Become, Delivery, InterpreterRequests, MailAddr, MessageProtocol, Never, NoBirths,
    Recipient, Step,
};
use proptest::prelude::*;

const TIMER: TimerId = TimerId(41);
const LAST_TIMER: TimerId = TimerId(u64::MAX);
const LEASE_FLOOR: u64 = 1 << 63;
const RESET_AFTER: Duration = Duration::from_secs(3);
const ATTEMPT_LEASE: Duration = Duration::from_millis(700);

type Reply = MessageProtocol<MailAddr, BreakerOutcome>;
type Route = Recipient<Reply>;
type Circuit = Audited<Active<CircuitBreaker<MailAddr, Route>>>;
type Partitions<Key> = Audited<Active<PartitionedCircuitBreaker<Key, MailAddr, Route>>>;
type BreakerTurn = Actions<
    MailAddr,
    Never,
    BreakerSends<Vec<Delivery<Reply>>, InterpreterRequests<ScheduleAfter>>,
    NoBirths,
>;

// ---------------------------------------------------------------------------------------------
// Test vocabulary
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    Success,
    Failure,
}

/// The single circuit guarded by an unpartitioned breaker.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct SoleCircuit;

/// The timer name carried by elapsed evidence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Name {
    /// The name the breaker itself chose when it armed the generation.
    AsArmed,
    Exact(TimerId),
}

impl Name {
    const fn given(self, armed: TimerId) -> TimerId {
        match self {
            Self::AsArmed => armed,
            Self::Exact(timer) => timer,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Input<Target> {
    Admit { target: Target, caller: MailAddr },
    Report { attempt: u64, verdict: Verdict },
    Elapsed { name: Name, generation: u64 },
}

const fn admit(caller: u64) -> Input<SoleCircuit> {
    admit_to(SoleCircuit, caller)
}

const fn admit_to<Target>(target: Target, caller: u64) -> Input<Target> {
    Input::Admit {
        target,
        caller: MailAddr(caller),
    }
}

const fn succeed<Target>(attempt: u64) -> Input<Target> {
    Input::Report {
        attempt,
        verdict: Verdict::Success,
    }
}

const fn fail<Target>(attempt: u64) -> Input<Target> {
    Input::Report {
        attempt,
        verdict: Verdict::Failure,
    }
}

const fn lease_elapses<Target>(attempt: u64) -> Input<Target> {
    reset_elapses(LEASE_FLOOR + attempt)
}

const fn reset_elapses<Target>(generation: u64) -> Input<Target> {
    Input::Elapsed {
        name: Name::AsArmed,
        generation,
    }
}

const fn elapses_under<Target>(timer: TimerId, generation: u64) -> Input<Target> {
    Input::Elapsed {
        name: Name::Exact(timer),
        generation,
    }
}

const fn lease_request(attempt: u64) -> ScheduleAfter {
    ScheduleAfter::new(TIMER, TimerGeneration(LEASE_FLOOR + attempt), ATTEMPT_LEASE)
}

const fn reset_request(generation: u64) -> ScheduleAfter {
    ScheduleAfter::new(TIMER, TimerGeneration(generation), RESET_AFTER)
}

const fn completion(attempt: u64, verdict: Verdict) -> BreakerCompletion {
    let attempt = BreakerAttempt(attempt);
    match verdict {
        Verdict::Success => BreakerCompletion::Succeeded { attempt },
        Verdict::Failure => BreakerCompletion::Failed { attempt },
    }
}

/// Every lane of one successful transition.
///
/// The constructors place timer requests under [`TIMER`]; [`Emission::under`] renames them.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Emission {
    replies: Vec<(MailAddr, BreakerOutcome)>,
    resets: Vec<ScheduleAfter>,
    leases: Vec<ScheduleAfter>,
    births: usize,
    next: Become<Never>,
}

impl Emission {
    const fn silent() -> Self {
        Self {
            replies: Vec::new(),
            resets: Vec::new(),
            leases: Vec::new(),
            births: 0,
            next: Step::Continue,
        }
    }

    fn under(mut self, timer: TimerId) -> Self {
        for request in self.resets.iter_mut().chain(&mut self.leases) {
            request.id = timer;
        }
        self
    }

    fn told(caller: MailAddr, outcome: BreakerOutcome) -> Self {
        Self {
            replies: vec![(caller, outcome)],
            ..Self::silent()
        }
    }

    fn admitted(caller: u64, attempt: u64) -> Self {
        let outcome = BreakerOutcome::Admitted {
            attempt: BreakerAttempt(attempt),
        };
        Self {
            leases: vec![lease_request(attempt)],
            ..Self::told(MailAddr(caller), outcome)
        }
    }

    fn probe_admitted(caller: u64, attempt: u64) -> Self {
        let outcome = BreakerOutcome::ProbeAdmitted {
            attempt: BreakerAttempt(attempt),
        };
        Self {
            leases: vec![lease_request(attempt)],
            ..Self::told(MailAddr(caller), outcome)
        }
    }

    fn rejected(caller: u64, rejection: BreakerRejection) -> Self {
        Self::told(MailAddr(caller), BreakerOutcome::Rejected(rejection))
    }

    fn succeeded(caller: u64, attempt: u64) -> Self {
        let outcome = BreakerOutcome::Succeeded {
            attempt: BreakerAttempt(attempt),
        };
        Self::told(MailAddr(caller), outcome)
    }

    fn failure_recorded(caller: u64, attempt: u64, consecutive_failures: u32) -> Self {
        let outcome = BreakerOutcome::FailureRecorded {
            attempt: BreakerAttempt(attempt),
            consecutive_failures,
        };
        Self::told(MailAddr(caller), outcome)
    }

    fn drained_succeeded(caller: u64, attempt: u64) -> Self {
        let outcome = BreakerOutcome::DrainedSucceeded {
            attempt: BreakerAttempt(attempt),
        };
        Self::told(MailAddr(caller), outcome)
    }

    fn drained_failed(caller: u64, attempt: u64) -> Self {
        let outcome = BreakerOutcome::DrainedFailed {
            attempt: BreakerAttempt(attempt),
        };
        Self::told(MailAddr(caller), outcome)
    }

    fn opened(caller: u64, attempt: u64, generation: u64) -> Self {
        let outcome = BreakerOutcome::Opened {
            attempt: BreakerAttempt(attempt),
            generation: TimerGeneration(generation),
        };
        Self {
            resets: vec![reset_request(generation)],
            ..Self::told(MailAddr(caller), outcome)
        }
    }
}

impl From<BreakerTurn> for Emission {
    fn from(turn: BreakerTurn) -> Self {
        Self {
            replies: turn
                .sends
                .replies
                .into_iter()
                .map(|delivery| (delivery.to.address(), delivery.message))
                .collect(),
            resets: turn.sends.schedules.into_requests(),
            leases: turn.sends.attempt_leases.into_requests(),
            births: turn.creates.len(),
            next: turn.become_,
        }
    }
}

/// Complete visible circuit state, including who owns every running attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
enum ObservedPhase {
    Idle {
        failures: u32,
    },
    Awaiting {
        failures: u32,
        running: BTreeMap<u64, MailAddr>,
    },
    Open {
        generation: u64,
    },
    ProbeAvailable {
        generation: u64,
    },
    ProbeAwaiting {
        generation: u64,
        attempt: u64,
        caller: MailAddr,
    },
    /// Never expected here; observed so that reaching it is a visible mismatch.
    Exhausted,
}

impl ObservedPhase {
    const fn stage(&self) -> Stage {
        match self {
            Self::Idle { failures: 0 } => Stage::Healthy,
            Self::Idle { .. } => Stage::Suspect,
            Self::Awaiting { .. } => Stage::Awaiting,
            Self::Open { .. } => Stage::Open,
            Self::ProbeAvailable { .. } => Stage::ProbeAvailable,
            Self::ProbeAwaiting { .. } => Stage::ProbeAwaiting,
            Self::Exhausted => Stage::Exhausted,
        }
    }
}

/// Phase kinds, used to prove an exploration visited each of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Stage {
    Healthy,
    Suspect,
    Awaiting,
    Open,
    ProbeAvailable,
    ProbeAwaiting,
    Exhausted,
}

/// Every stage a breaker can reach, however scarce its timer names are.
const REACHABLE_STAGES: [Stage; 6] = [
    Stage::Healthy,
    Stage::Suspect,
    Stage::Awaiting,
    Stage::Open,
    Stage::ProbeAvailable,
    Stage::ProbeAwaiting,
];

fn observe(phase: &BreakerPhase<Route>) -> ObservedPhase {
    match phase {
        BreakerPhase::Closed(ClosedPhase::Idle {
            consecutive_failures,
        }) => ObservedPhase::Idle {
            failures: *consecutive_failures,
        },
        BreakerPhase::Closed(ClosedPhase::Awaiting {
            consecutive_failures,
            in_flight,
        }) => ObservedPhase::Awaiting {
            failures: *consecutive_failures,
            running: in_flight
                .iter()
                .map(|(attempt, route)| (attempt.0, route.address()))
                .collect(),
        },
        BreakerPhase::Open { generation } => ObservedPhase::Open {
            generation: generation.0,
        },
        BreakerPhase::Probing {
            generation,
            phase: ProbePhase::Available,
        } => ObservedPhase::ProbeAvailable {
            generation: generation.0,
        },
        BreakerPhase::Probing {
            generation,
            phase: ProbePhase::Awaiting { attempt, reply_to },
        } => ObservedPhase::ProbeAwaiting {
            generation: generation.0,
            attempt: attempt.0,
            caller: reply_to.address(),
        },
        BreakerPhase::Exhausted => ObservedPhase::Exhausted,
    }
}

// ---------------------------------------------------------------------------------------------
// Subjects
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
struct Limits {
    threshold: u32,
    max_in_flight: usize,
    max_partitions: usize,
    base: TimerId,
}

const fn limits(threshold: u32, max_in_flight: usize, max_partitions: usize) -> Limits {
    Limits {
        threshold,
        max_in_flight,
        max_partitions,
        base: TIMER,
    }
}

impl Limits {
    const fn based_at(self, base: TimerId) -> Self {
        Self { base, ..self }
    }
}

fn circuit(threshold: u32, max_in_flight: usize) -> Circuit {
    circuit_within(limits(threshold, max_in_flight, 1))
}

fn circuit_within(limits: Limits) -> Circuit {
    let initialized = CircuitBreaker::new(
        NonZeroU32::new(limits.threshold).expect("positive threshold"),
        RESET_AFTER,
        limits.base,
    )
    .expect("positive reset delay")
    .with_attempt_lease(ATTEMPT_LEASE)
    .expect("positive attempt lease")
    .with_max_in_flight(NonZeroUsize::new(limits.max_in_flight).expect("positive concurrency"))
    .initialize()
    .expect("initialization succeeds");
    let initial = Emission::from(initialized.actions);
    assert_eq!(initial, Emission::silent());
    Audited::new(initialized.behavior, limits)
}

fn partitions<Key: Clone + Eq + Hash>(limits: Limits) -> Partitions<Key> {
    let initialized = PartitionedCircuitBreaker::new(
        NonZeroU32::new(limits.threshold).expect("positive threshold"),
        RESET_AFTER,
        NonZeroUsize::new(limits.max_partitions).expect("positive partition capacity"),
        limits.base,
    )
    .expect("positive reset delay")
    .with_attempt_lease(ATTEMPT_LEASE)
    .expect("positive attempt lease")
    .with_max_in_flight_per_partition(
        NonZeroUsize::new(limits.max_in_flight).expect("positive concurrency"),
    )
    .initialize()
    .expect("initialization succeeds");
    let initial = Emission::from(initialized.actions);
    assert_eq!(initial, Emission::silent());
    Audited::new(initialized.behavior, limits)
}

/// One active breaker that performs exactly one production transition per call.
trait Subject {
    type Target: Hash;

    fn admit(&mut self, target: Self::Target, caller: MailAddr) -> Result<Emission, BreakerError>;
    fn report(&mut self, attempt: u64, verdict: Verdict) -> Result<Emission, BreakerError>;
    fn elapse(&mut self, elapsed: TimerElapsed) -> Result<Emission, BreakerError>;
    /// The published number of draining attempts; a partition table publishes none.
    fn draining(&self) -> Option<usize>;
}

impl Subject for Active<CircuitBreaker<MailAddr, Route>> {
    type Target = SoleCircuit;

    fn admit(&mut self, _: SoleCircuit, caller: MailAddr) -> Result<Emission, BreakerError> {
        let reply_to = Recipient::global(caller);
        self.receive(caller, BreakerMessage::Admit { reply_to })
            .map(Emission::from)
    }

    fn report(&mut self, attempt: u64, verdict: Verdict) -> Result<Emission, BreakerError> {
        let attempt = BreakerAttempt(attempt);
        let message = match verdict {
            Verdict::Success => BreakerMessage::Succeeded { attempt },
            Verdict::Failure => BreakerMessage::Failed { attempt },
        };
        self.receive(MailAddr(0), message).map(Emission::from)
    }

    fn elapse(&mut self, elapsed: TimerElapsed) -> Result<Emission, BreakerError> {
        self.on_path(elapsed).map(Emission::from)
    }

    fn draining(&self) -> Option<usize> {
        Some(self.definition().draining_flights())
    }
}

impl<Key: Clone + Eq + Hash> Subject for Active<PartitionedCircuitBreaker<Key, MailAddr, Route>> {
    type Target = Key;

    fn admit(&mut self, partition: Key, caller: MailAddr) -> Result<Emission, BreakerError> {
        let message = PartitionedBreakerMessage::Admit {
            partition,
            reply_to: Recipient::global(caller),
        };
        self.receive(caller, message).map(Emission::from)
    }

    fn report(&mut self, attempt: u64, verdict: Verdict) -> Result<Emission, BreakerError> {
        let attempt = BreakerAttempt(attempt);
        let message = match verdict {
            Verdict::Success => PartitionedBreakerMessage::Succeeded { attempt },
            Verdict::Failure => PartitionedBreakerMessage::Failed { attempt },
        };
        self.receive(MailAddr(0), message).map(Emission::from)
    }

    fn elapse(&mut self, elapsed: TimerElapsed) -> Result<Emission, BreakerError> {
        self.on_path(elapsed).map(Emission::from)
    }

    fn draining(&self) -> Option<usize> {
        None
    }
}

/// A breaker whose every transition passes the model-free audit.
struct Audited<Breaker> {
    breaker: Breaker,
    custody: ReplyCustody,
}

impl<Breaker: Subject> Audited<Breaker> {
    const fn new(breaker: Breaker, limits: Limits) -> Self {
        Self {
            breaker,
            custody: ReplyCustody::new(limits),
        }
    }

    /// Perform one audited transition; even a returned completion must leave the published
    /// number of draining attempts equal to the audit's own count.
    fn turn(&mut self, input: Input<Breaker::Target>) -> Result<Emission, BreakerError> {
        let emitted = self.transition(input);
        if let Some(draining) = self.breaker.draining() {
            assert_eq!(draining, self.custody.draining());
        }
        emitted
    }

    fn transition(&mut self, input: Input<Breaker::Target>) -> Result<Emission, BreakerError> {
        match input {
            Input::Admit { target, caller } => {
                let domain = FailureDomain::of(&target);
                let emission = self.breaker.admit(target, caller)?;
                self.custody.audit(Some(domain), &emission);
                Ok(emission)
            }
            Input::Report { attempt, verdict } => {
                let emission = self.breaker.report(attempt, verdict)?;
                self.custody.audit(None, &emission);
                Ok(emission)
            }
            Input::Elapsed { name, generation } => {
                let timer = name.given(self.custody.name_of(generation));
                let elapsed = TimerElapsed::new(timer, TimerGeneration(generation));
                let emission = self.breaker.elapse(elapsed)?;
                self.custody.audit_elapsed(timer, generation, &emission);
                Ok(emission)
            }
        }
    }
}

/// Perform one transition and require its complete emission.
///
/// The audit has already required each timer request to carry the lowest unoccupied name, so the
/// expectation adopts it. Use [`expect_under`] to state a name literally.
#[track_caller]
fn expect<S: Subject>(subject: &mut Audited<S>, input: Input<S::Target>, expected: Emission) {
    let emitted = subject.turn(input);
    assert_eq!(emitted, Ok(subject.custody.renamed(expected)));
}

/// Perform one transition whose timer request must carry exactly `timer`.
#[track_caller]
fn expect_under<S: Subject>(
    subject: &mut Audited<S>,
    input: Input<S::Target>,
    expected: Emission,
    timer: u64,
) {
    let emitted = subject.turn(input);
    assert_eq!(emitted, Ok(expected.under(TimerId(timer))));
}

/// Perform one report that names an attempt no admission ever issued.
#[track_caller]
fn expect_unissued<S: Subject>(subject: &mut Audited<S>, attempt: u64, verdict: Verdict) {
    let returned = subject.turn(Input::Report { attempt, verdict });
    let error = BreakerError::UnexpectedCompletion(completion(attempt, verdict));
    assert_eq!(returned, Err(error));
}

fn circuit_phase(subject: &Circuit) -> ObservedPhase {
    observe(subject.breaker.definition().phase())
}

fn partition_phase<Key: Clone + Eq + Hash>(
    subject: &Partitions<Key>,
    partition: &Key,
) -> Option<ObservedPhase> {
    subject.breaker.definition().phase(partition).map(observe)
}

/// Attempt ordinals around every edge of the attempt domain that `issued` has not reached.
fn unissued_ordinals(issued: u64) -> [u64; 6] {
    [
        issued,
        issued + 1,
        999_999,
        LEASE_FLOOR - 1,
        LEASE_FLOOR,
        u64::MAX,
    ]
}

// ---------------------------------------------------------------------------------------------
// Reference model one: epoch-stamped tickets of a single circuit
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Standing {
    Running,
    Settled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Ticket {
    caller: MailAddr,
    epoch: u64,
    timer: TimerId,
    standing: Standing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Regime {
    Counting { failures: u32 },
    Denying { generation: u64, timer: TimerId },
    Trying { generation: u64 },
}

/// The law of one circuit. Every change of regime begins a new epoch, and only a ticket of the
/// current epoch can influence the regime.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct ReferenceCircuit {
    threshold: u32,
    max_in_flight: usize,
    base: TimerId,
    regime: Regime,
    epoch: u64,
    openings: u64,
    tickets: Vec<Ticket>,
}

impl ReferenceCircuit {
    const fn new(limits: Limits) -> Self {
        Self {
            threshold: limits.threshold,
            max_in_flight: limits.max_in_flight,
            base: limits.base,
            regime: Regime::Counting { failures: 0 },
            epoch: 0,
            openings: 0,
            tickets: Vec::new(),
        }
    }

    fn issued(&self) -> u64 {
        self.tickets.len() as u64
    }

    fn current(&self) -> BTreeMap<u64, MailAddr> {
        (0_u64..)
            .zip(&self.tickets)
            .filter(|(_, ticket)| {
                ticket.epoch == self.epoch && ticket.standing == Standing::Running
            })
            .map(|(attempt, ticket)| (attempt, ticket.caller))
            .collect()
    }

    /// Running tickets that an earlier epoch admitted.
    fn draining(&self) -> usize {
        self.tickets
            .iter()
            .filter(|ticket| ticket.epoch != self.epoch && ticket.standing == Standing::Running)
            .count()
    }

    fn phase(&self) -> ObservedPhase {
        let running = self.current();
        match self.regime {
            Regime::Counting { failures } if running.is_empty() => ObservedPhase::Idle { failures },
            Regime::Counting { failures } => ObservedPhase::Awaiting { failures, running },
            Regime::Denying { generation, .. } => ObservedPhase::Open { generation },
            Regime::Trying { generation } => match running.first_key_value() {
                None => ObservedPhase::ProbeAvailable { generation },
                Some((&attempt, &caller)) => ObservedPhase::ProbeAwaiting {
                    generation,
                    attempt,
                    caller,
                },
            },
        }
    }

    /// The lowest name that neither a running ticket of any epoch nor the pending reset holds.
    fn vacant(&self) -> Option<TimerId> {
        let mut occupied: BTreeSet<u64> = self
            .tickets
            .iter()
            .filter(|ticket| ticket.standing == Standing::Running)
            .map(|ticket| ticket.timer.0)
            .collect();
        if let Regime::Denying { timer, .. } = self.regime {
            occupied.insert(timer.0);
        }
        (self.base.0..=u64::MAX)
            .find(|name| !occupied.contains(name))
            .map(TimerId)
    }

    fn begin(&mut self, regime: Regime) {
        self.regime = regime;
        self.epoch += 1;
    }

    fn step(&mut self, input: &Input<SoleCircuit>) -> Result<Emission, BreakerError> {
        match *input {
            Input::Admit { caller, .. } => Ok(self.request(caller)),
            Input::Report { attempt, verdict } if attempt >= self.issued() => Err(
                BreakerError::UnexpectedCompletion(completion(attempt, verdict)),
            ),
            Input::Report { attempt, verdict } => Ok(self.conclude(attempt, verdict)),
            Input::Elapsed { name, generation } => Ok(self.elapse(name, generation)),
        }
    }

    fn request(&mut self, caller: MailAddr) -> Emission {
        let attempt = self.issued();
        let running = self.current().len();
        let admission = match self.regime {
            Regime::Denying { generation, .. } => {
                let generation = TimerGeneration(generation);
                return Emission::rejected(caller.0, BreakerRejection::Open { generation });
            }
            Regime::Counting { .. } if running < self.max_in_flight => {
                Emission::admitted(caller.0, attempt)
            }
            Regime::Trying { .. } if running == 0 => Emission::probe_admitted(caller.0, attempt),
            Regime::Counting { .. } | Regime::Trying { .. } => {
                return Emission::rejected(caller.0, BreakerRejection::Busy);
            }
        };
        let Some(timer) = self.vacant() else {
            return Emission::rejected(caller.0, BreakerRejection::TimerIdsExhausted);
        };
        self.tickets.push(Ticket {
            caller,
            epoch: self.epoch,
            timer,
            standing: Standing::Running,
        });
        admission.under(timer)
    }

    /// Settle an attempt at most once; an unissued or settled attempt says nothing.
    fn conclude(&mut self, attempt: u64, verdict: Verdict) -> Emission {
        let Some(ticket) = usize::try_from(attempt)
            .ok()
            .and_then(|index| self.tickets.get_mut(index))
            .filter(|ticket| ticket.standing == Standing::Running)
        else {
            return Emission::silent();
        };
        ticket.standing = Standing::Settled;
        let Ticket { caller, epoch, .. } = *ticket;
        if epoch != self.epoch {
            return match verdict {
                Verdict::Success => Emission::drained_succeeded(caller.0, attempt),
                Verdict::Failure => Emission::drained_failed(caller.0, attempt),
            };
        }
        match (self.regime, verdict) {
            (Regime::Counting { .. }, Verdict::Success) => {
                self.regime = Regime::Counting { failures: 0 };
                Emission::succeeded(caller.0, attempt)
            }
            (Regime::Counting { failures }, Verdict::Failure) if failures + 1 < self.threshold => {
                self.regime = Regime::Counting {
                    failures: failures + 1,
                };
                Emission::failure_recorded(caller.0, attempt, failures + 1)
            }
            (Regime::Trying { .. }, Verdict::Success) => {
                self.begin(Regime::Counting { failures: 0 });
                Emission::succeeded(caller.0, attempt)
            }
            (Regime::Counting { .. } | Regime::Trying { .. }, Verdict::Failure) => {
                let generation = self.openings;
                self.openings += 1;
                let timer = self
                    .vacant()
                    .expect("the failed attempt vacated its own name");
                self.begin(Regime::Denying { generation, timer });
                Emission::opened(caller.0, attempt, generation).under(timer)
            }
            (Regime::Denying { .. }, _) => unreachable!("an open circuit admits no ticket"),
        }
    }

    /// Evidence counts only under the very name its live timer holds.
    fn elapse(&mut self, name: Name, generation: u64) -> Emission {
        if let Some(attempt) = generation.checked_sub(LEASE_FLOOR) {
            let holder = usize::try_from(attempt)
                .ok()
                .and_then(|index| self.tickets.get(index))
                .filter(|ticket| name.given(ticket.timer) == ticket.timer);
            return match holder {
                Some(_) => self.conclude(attempt, Verdict::Failure),
                None => Emission::silent(),
            };
        }
        match self.regime {
            Regime::Denying {
                generation: pending,
                timer,
            } if pending == generation && name.given(timer) == timer => {
                self.begin(Regime::Trying { generation });
            }
            _ => {}
        }
        Emission::silent()
    }
}

// ---------------------------------------------------------------------------------------------
// Reference model two: open-ticket register beside clocked residencies
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Health {
    Streak(u32),
    Tripped { generation: u64, timer: TimerId },
    Trial(u64),
}

/// How readily a residency gives its slot to an untracked partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Tenure {
    Clean,
    Blemished,
    /// Its probe is on offer and nobody has come for it.
    Abandoned,
    Protected,
}

/// One stay of a partition in the table. A partition that returns after eviction begins another.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Residency {
    partition: u8,
    last_admit: u64,
    health: Health,
    /// Attempts admitted under the current health and still running.
    counted: BTreeSet<u64>,
}

/// The complete debt one running attempt represents.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct OpenTicket {
    partition: u8,
    caller: u64,
    timer: TimerId,
}

/// The law of the partition table: attempts and resets are looked up breaker-wide, and only a
/// granted admission advances the clock that orders eviction.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct ReferencePartitions {
    threshold: u32,
    max_in_flight: usize,
    max_partitions: usize,
    base: TimerId,
    clock: u64,
    issued: u64,
    openings: u64,
    residencies: Vec<Residency>,
    open_tickets: BTreeMap<u64, OpenTicket>,
}

impl ReferencePartitions {
    const fn new(limits: Limits) -> Self {
        Self {
            threshold: limits.threshold,
            max_in_flight: limits.max_in_flight,
            max_partitions: limits.max_partitions,
            base: limits.base,
            clock: 0,
            issued: 0,
            openings: 0,
            residencies: Vec::new(),
            open_tickets: BTreeMap::new(),
        }
    }

    fn tenure(&self, residency: &Residency) -> Tenure {
        let owed = self
            .open_tickets
            .values()
            .filter(|ticket| ticket.partition == residency.partition)
            .count();
        match (residency.health, owed) {
            (Health::Streak(0), 0) => Tenure::Clean,
            (Health::Streak(_), 0) => Tenure::Blemished,
            (Health::Trial(_), 0) => Tenure::Abandoned,
            (Health::Tripped { .. }, _) | (_, 1..) => Tenure::Protected,
        }
    }

    /// The first name from the base upwards that breaks the run of occupied names.
    fn vacant(&self) -> Option<TimerId> {
        let resets = self
            .residencies
            .iter()
            .filter_map(|residency| match residency.health {
                Health::Tripped { timer, .. } => Some(timer),
                Health::Streak(_) | Health::Trial(_) => None,
            });
        let mut occupied: Vec<TimerId> = self
            .open_tickets
            .values()
            .map(|ticket| ticket.timer)
            .chain(resets)
            .collect();
        occupied.sort_unstable_by_key(|timer| timer.0);
        let mut unbroken = occupied.into_iter();
        (self.base.0..=u64::MAX)
            .map(TimerId)
            .find(|name| unbroken.next() != Some(*name))
    }

    fn phases(&self) -> BTreeMap<u8, ObservedPhase> {
        self.residencies
            .iter()
            .map(|residency| (residency.partition, self.phase(residency)))
            .collect()
    }

    fn phase(&self, residency: &Residency) -> ObservedPhase {
        let running: BTreeMap<u64, MailAddr> = residency
            .counted
            .iter()
            .map(|attempt| (*attempt, MailAddr(self.open_tickets[attempt].caller)))
            .collect();
        match (residency.health, running.first_key_value()) {
            (Health::Streak(failures), None) => ObservedPhase::Idle { failures },
            (Health::Streak(failures), Some(_)) => ObservedPhase::Awaiting { failures, running },
            (Health::Tripped { generation, .. }, _) => ObservedPhase::Open { generation },
            (Health::Trial(generation), None) => ObservedPhase::ProbeAvailable { generation },
            (Health::Trial(generation), Some((&attempt, &caller))) => {
                ObservedPhase::ProbeAwaiting {
                    generation,
                    attempt,
                    caller,
                }
            }
        }
    }

    fn step(&mut self, input: &Input<u8>) -> Result<Emission, BreakerError> {
        match *input {
            Input::Admit { target, caller } => Ok(self.request(target, caller.0)),
            Input::Report { attempt, verdict } if attempt >= self.issued => Err(
                BreakerError::UnexpectedCompletion(completion(attempt, verdict)),
            ),
            Input::Report { attempt, verdict } => Ok(self.conclude(attempt, verdict)),
            Input::Elapsed { name, generation } => Ok(self.elapse(name, generation)),
        }
    }

    fn request(&mut self, partition: u8, caller: u64) -> Emission {
        let resident = self
            .residencies
            .iter()
            .position(|residency| residency.partition == partition);
        let name = self.vacant();
        let slot = match resident {
            Some(slot) => slot,
            None if name.is_none() => {
                return Emission::rejected(caller, BreakerRejection::TimerIdsExhausted);
            }
            None => {
                if self.residencies.len() == self.max_partitions {
                    let victim = (0..self.residencies.len())
                        .map(|slot| (self.tenure(&self.residencies[slot]), slot))
                        .filter(|(tenure, _)| *tenure != Tenure::Protected)
                        .min_by_key(|(tenure, slot)| (*tenure, self.residencies[*slot].last_admit));
                    let Some((_, victim)) = victim else {
                        return Emission::rejected(caller, BreakerRejection::PartitionsExhausted);
                    };
                    self.residencies.remove(victim);
                }
                self.residencies.push(Residency {
                    partition,
                    last_admit: 0,
                    health: Health::Streak(0),
                    counted: BTreeSet::new(),
                });
                self.residencies.len() - 1
            }
        };
        let attempt = self.issued;
        let residency = &mut self.residencies[slot];
        let admission = match (residency.health, residency.counted.len()) {
            (Health::Streak(_), running) if running < self.max_in_flight => {
                Emission::admitted(caller, attempt)
            }
            (Health::Trial(_), 0) => Emission::probe_admitted(caller, attempt),
            (Health::Streak(_) | Health::Trial(_), _) => {
                return Emission::rejected(caller, BreakerRejection::Busy);
            }
            (Health::Tripped { generation, .. }, _) => {
                let generation = TimerGeneration(generation);
                return Emission::rejected(caller, BreakerRejection::Open { generation });
            }
        };
        let Some(timer) = name else {
            return Emission::rejected(caller, BreakerRejection::TimerIdsExhausted);
        };
        self.clock += 1;
        residency.last_admit = self.clock;
        residency.counted.insert(attempt);
        let ticket = OpenTicket {
            partition,
            caller,
            timer,
        };
        self.open_tickets.insert(attempt, ticket);
        self.issued += 1;
        admission.under(timer)
    }

    fn conclude(&mut self, attempt: u64, verdict: Verdict) -> Emission {
        let Some(OpenTicket { caller, .. }) = self.open_tickets.remove(&attempt) else {
            return Emission::silent();
        };
        let vacated = self.vacant();
        let counting = self
            .residencies
            .iter_mut()
            .find(|residency| residency.counted.contains(&attempt));
        let Some(residency) = counting else {
            return match verdict {
                Verdict::Success => Emission::drained_succeeded(caller, attempt),
                Verdict::Failure => Emission::drained_failed(caller, attempt),
            };
        };
        residency.counted.remove(&attempt);
        let failures = match (verdict, residency.health) {
            (Verdict::Success, _) => {
                residency.health = Health::Streak(0);
                return Emission::succeeded(caller, attempt);
            }
            (Verdict::Failure, Health::Streak(failures)) => failures + 1,
            (Verdict::Failure, Health::Trial(_) | Health::Tripped { .. }) => self.threshold,
        };
        if failures < self.threshold {
            residency.health = Health::Streak(failures);
            return Emission::failure_recorded(caller, attempt, failures);
        }
        let generation = self.openings;
        self.openings += 1;
        let timer = vacated.expect("the failed attempt vacated its own name");
        residency.health = Health::Tripped { generation, timer };
        residency.counted.clear();
        Emission::opened(caller, attempt, generation).under(timer)
    }

    fn elapse(&mut self, name: Name, generation: u64) -> Emission {
        if let Some(attempt) = generation.checked_sub(LEASE_FLOOR) {
            return match self.open_tickets.get(&attempt) {
                Some(ticket) if name.given(ticket.timer) == ticket.timer => {
                    self.conclude(attempt, Verdict::Failure)
                }
                _ => Emission::silent(),
            };
        }
        for residency in &mut self.residencies {
            if let Health::Tripped {
                generation: pending,
                timer,
            } = residency.health
                && (pending, timer) == (generation, name.given(timer))
            {
                residency.health = Health::Trial(generation);
            }
        }
        Emission::silent()
    }
}

// ---------------------------------------------------------------------------------------------
// Model-free audit
// ---------------------------------------------------------------------------------------------

/// Fingerprint of the circuit an admission addressed. Keeping the key itself would hide whether
/// the breaker still retains it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FailureDomain(u64);

impl FailureDomain {
    fn of<Target: Hash>(target: &Target) -> Self {
        let mut hasher = DefaultHasher::new();
        target.hash(&mut hasher);
        Self(hasher.finish())
    }
}

/// Whether the epoch that admitted an attempt still lasts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AdmittingEpoch {
    Current,
    Ended,
}

/// One admitted caller that has not heard its terminal outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Debt {
    caller: MailAddr,
    domain: FailureDomain,
    epoch: AdmittingEpoch,
}

/// Double-entry record of reply capabilities and timer names, built only from what the breaker
/// emitted and from the evidence it was given.
struct ReplyCustody {
    base: TimerId,
    threshold: u32,
    issued: u64,
    openings: u64,
    held: BTreeMap<u64, Debt>,
    discharged: Vec<u64>,
    /// The name of every generation ever armed.
    armed: BTreeMap<u64, TimerId>,
    /// The name of every generation whose attempt still runs or whose reset is still awaited.
    live: BTreeMap<u64, TimerId>,
}

impl ReplyCustody {
    const fn new(limits: Limits) -> Self {
        Self {
            base: limits.base,
            threshold: limits.threshold,
            issued: 0,
            openings: 0,
            held: BTreeMap::new(),
            discharged: Vec::new(),
            armed: BTreeMap::new(),
            live: BTreeMap::new(),
        }
    }

    fn vacant(&self) -> Option<TimerId> {
        (self.base.0..=u64::MAX)
            .map(TimerId)
            .find(|name| self.live.values().all(|occupied| occupied != name))
    }

    fn draining(&self) -> usize {
        self.held
            .values()
            .filter(|debt| debt.epoch == AdmittingEpoch::Ended)
            .count()
    }

    /// The name `generation` was armed under, or the base for one that never was.
    fn name_of(&self, generation: u64) -> TimerId {
        self.armed.get(&generation).copied().unwrap_or(self.base)
    }

    fn renamed(&self, mut emission: Emission) -> Emission {
        for request in emission.resets.iter_mut().chain(&mut emission.leases) {
            request.id = self.name_of(request.generation.0);
        }
        emission
    }

    fn occupy(&mut self, generation: u64) -> TimerId {
        let name = self.vacant().expect("a granted timer has a vacant name");
        self.live.insert(generation, name);
        self.armed.insert(generation, name);
        name
    }

    /// Evidence that is not exactly one live timer is silent; a genuine lease answers its caller
    /// and a genuine reset answers nobody.
    fn audit_elapsed(&mut self, timer: TimerId, generation: u64, emission: &Emission) {
        let answers = match self.live.get(&generation).copied() {
            Some(name) if name == timer && generation >= LEASE_FLOOR => 1,
            Some(name) if name == timer => {
                self.live.remove(&generation);
                0
            }
            _ => 0,
        };
        assert_eq!(emission.replies.len(), answers);
        self.audit(None, emission);
    }

    /// Attempts are dense and leased once, resets rise strictly below every lease, each admitted
    /// caller hears exactly one terminal outcome, and every request takes the lowest vacant name.
    ///
    /// An opening ends the epoch of every attempt its domain still runs. Those attempts, and no
    /// others, settle as drained; a recorded failure is always short of the threshold. A lack of
    /// names is reported only while none is vacant, and the end of a sequence only at its end.
    fn audit(&mut self, requested: Option<FailureDomain>, emission: &Emission) {
        assert_eq!(emission.births, 0);
        assert_eq!(emission.next, Step::Continue);
        let (mut leases, mut resets) = (Vec::new(), Vec::new());
        for (caller, outcome) in &emission.replies {
            let (settled, epoch) = match *outcome {
                BreakerOutcome::Admitted { attempt }
                | BreakerOutcome::ProbeAdmitted { attempt } => {
                    assert_eq!(attempt.0, self.issued);
                    let mut lease = lease_request(attempt.0);
                    lease.id = self.occupy(lease.generation.0);
                    leases.push(lease);
                    self.issued += 1;
                    let debt = Debt {
                        caller: *caller,
                        domain: requested.expect("only a request is admitted"),
                        epoch: AdmittingEpoch::Current,
                    };
                    self.held.insert(attempt.0, debt);
                    continue;
                }
                BreakerOutcome::Rejected(BreakerRejection::TimerIdsExhausted) => {
                    assert_eq!(self.vacant(), None);
                    continue;
                }
                BreakerOutcome::Rejected(BreakerRejection::Exhausted) => {
                    assert_eq!(self.issued.max(self.openings), LEASE_FLOOR);
                    continue;
                }
                BreakerOutcome::Rejected(
                    BreakerRejection::Busy
                    | BreakerRejection::Open { .. }
                    | BreakerRejection::PartitionsExhausted,
                ) => continue,
                BreakerOutcome::FailureRecorded {
                    attempt,
                    consecutive_failures,
                } => {
                    assert!((1..self.threshold).contains(&consecutive_failures));
                    (attempt.0, AdmittingEpoch::Current)
                }
                BreakerOutcome::Succeeded { attempt } | BreakerOutcome::Opened { attempt, .. } => {
                    (attempt.0, AdmittingEpoch::Current)
                }
                BreakerOutcome::DrainedSucceeded { attempt }
                | BreakerOutcome::DrainedFailed { attempt } => (attempt.0, AdmittingEpoch::Ended),
            };
            let debt = self
                .held
                .remove(&settled)
                .expect("only an unsettled attempt settles");
            assert_eq!(
                (debt.caller, debt.epoch),
                (*caller, epoch),
                "attempt {settled} settled its caller as its epoch demands"
            );
            self.live.remove(&(LEASE_FLOOR + settled));
            self.discharged.push(settled);
            if let BreakerOutcome::Opened { generation, .. } = *outcome {
                assert_eq!(generation.0, self.openings);
                assert!(generation.0 < LEASE_FLOOR);
                let mut reset = reset_request(generation.0);
                reset.id = self.occupy(generation.0);
                resets.push(reset);
                self.openings += 1;
                for sibling in self.held.values_mut() {
                    if sibling.domain == debt.domain {
                        sibling.epoch = AdmittingEpoch::Ended;
                    }
                }
            }
        }
        assert_eq!(emission.leases, leases);
        assert_eq!(emission.resets, resets);
    }

    /// Every live generation paired with every name that is not its own: the names of all other
    /// live timers and the next vacant one.
    fn confusions<Target>(&self) -> Vec<Input<Target>> {
        let names: BTreeSet<u64> = self
            .live
            .values()
            .copied()
            .chain(self.vacant())
            .map(|name| name.0)
            .collect();
        self.live
            .iter()
            .flat_map(|(&generation, own)| {
                names
                    .iter()
                    .filter(|name| **name != own.0)
                    .map(move |name| elapses_under(TimerId(*name), generation))
            })
            .collect()
    }
}

// ---------------------------------------------------------------------------------------------
// Lockstep benches
// ---------------------------------------------------------------------------------------------

/// A production breaker advancing beside its reference model.
trait Lockstep: Sized {
    type Target: Clone;
    type Configuration: Eq + Hash;

    fn start(limits: Limits) -> Self;
    /// Perform one input on both sides and compare emissions, phases and audits.
    fn advance(&mut self, input: &Input<Self::Target>);
    fn custody(&self) -> &ReplyCustody;
    fn configuration(&self) -> Self::Configuration;
    fn stages(&self) -> Vec<Stage>;
    fn targets() -> Vec<Self::Target>;
    /// Expose state that phases do not show by driving the breaker to rest. Equal references can
    /// be reached by different production paths, so every reset, attempt and eviction is exercised.
    fn expose_hidden_state(self);
}

struct CircuitBench {
    subject: Circuit,
    reference: ReferenceCircuit,
}

impl Lockstep for CircuitBench {
    type Target = SoleCircuit;
    type Configuration = ReferenceCircuit;

    fn start(limits: Limits) -> Self {
        Self {
            subject: circuit_within(limits),
            reference: ReferenceCircuit::new(limits),
        }
    }

    fn advance(&mut self, input: &Input<SoleCircuit>) {
        let emitted = self.subject.turn(input.clone());
        let expected = self.reference.step(input);
        assert_eq!(emitted, expected, "after {input:?}");
        let phase = circuit_phase(&self.subject);
        assert_eq!(phase, self.reference.phase(), "after {input:?}");
        let draining = self.subject.breaker.definition().draining_flights();
        assert_eq!(draining, self.reference.draining(), "after {input:?}");
        if let ObservedPhase::Awaiting { running, .. } = &phase {
            assert!((1..=self.reference.max_in_flight).contains(&running.len()));
        }
    }

    fn custody(&self) -> &ReplyCustody {
        &self.subject.custody
    }

    fn configuration(&self) -> ReferenceCircuit {
        self.reference.clone()
    }

    fn stages(&self) -> Vec<Stage> {
        vec![circuit_phase(&self.subject).stage()]
    }

    fn targets() -> Vec<SoleCircuit> {
        vec![SoleCircuit]
    }

    fn expose_hidden_state(mut self) {
        for generation in 0..self.custody().openings {
            self.advance(&reset_elapses(generation));
        }
        for attempt in (0..self.custody().issued).rev() {
            self.advance(&lease_elapses(attempt));
        }
        // A probe that failed above left one more reset to await.
        while let Some((&generation, _)) = self.custody().live.first_key_value() {
            self.advance(&reset_elapses(generation));
        }
        assert_eq!(self.custody().held, BTreeMap::new());
        // With nothing live, the audit accepts only the base name for this lease.
        self.advance(&admit(900));
    }
}

struct PartitionBench {
    subject: Partitions<u8>,
    reference: ReferencePartitions,
}

/// Partitions the generated and exhaustive inputs address.
const ADDRESSED: std::ops::Range<u8> = 0..6;
/// Partitions no generated input addresses, used to reveal the eviction order.
const NEWCOMERS: std::ops::Range<u8> = 200..206;

impl Lockstep for PartitionBench {
    type Target = u8;
    type Configuration = ReferencePartitions;

    fn start(limits: Limits) -> Self {
        Self {
            subject: partitions(limits),
            reference: ReferencePartitions::new(limits),
        }
    }

    fn advance(&mut self, input: &Input<u8>) {
        let emitted = self.subject.turn(input.clone());
        let expected = self.reference.step(input);
        assert_eq!(emitted, expected, "after {input:?}");
        let crowded = BreakerOutcome::Rejected(BreakerRejection::PartitionsExhausted);
        let mut outcomes = emitted.iter().flat_map(|emission| &emission.replies);
        if outcomes.any(|(_, outcome)| *outcome == crowded) {
            // Every protected partition owes its protection to a timer that will elapse.
            assert!(self.custody().live.len() >= self.reference.max_partitions);
        }
        let phases: BTreeMap<u8, ObservedPhase> = ADDRESSED
            .chain(NEWCOMERS)
            .filter_map(|partition| {
                partition_phase(&self.subject, &partition).map(|phase| (partition, phase))
            })
            .collect();
        assert_eq!(phases, self.reference.phases(), "after {input:?}");
        let tracked = self.subject.breaker.definition().partitions();
        assert_eq!(tracked, phases.len());
        assert!(tracked <= self.reference.max_partitions);
        if self.reference.max_in_flight == 1 {
            // The documented range of a single-flight table is one name per partition.
            assert!(self.custody().live.len() <= self.reference.max_partitions);
        }
    }

    fn custody(&self) -> &ReplyCustody {
        &self.subject.custody
    }

    fn configuration(&self) -> ReferencePartitions {
        self.reference.clone()
    }

    fn stages(&self) -> Vec<Stage> {
        self.reference
            .phases()
            .values()
            .map(ObservedPhase::stage)
            .collect()
    }

    /// Three partitions suffice to overflow a table of two.
    fn targets() -> Vec<u8> {
        vec![0, 1, 2]
    }

    fn expose_hidden_state(mut self) {
        for generation in 0..self.custody().openings {
            self.advance(&reset_elapses(generation));
        }
        for attempt in (0..self.custody().issued).rev() {
            self.advance(&succeed(attempt));
        }
        assert_eq!(self.custody().held, BTreeMap::new());
        assert_eq!(self.custody().live, BTreeMap::new());
        // With nothing live, the audit accepts only consecutive names from the base upwards.
        for newcomer in NEWCOMERS {
            self.advance(&admit_to(newcomer, 900 + u64::from(newcomer)));
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Generated sequences
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
enum AttemptPick {
    Running(usize),
    Settled(usize),
    NeverIssued(usize),
}

#[derive(Clone, Copy, Debug)]
enum ResetPick {
    /// Counted back from the most recent opening.
    Issued(u64),
    NeverIssued,
}

#[derive(Clone, Copy, Debug)]
enum GenerationPick {
    Lease(AttemptPick),
    Reset(ResetPick),
}

#[derive(Clone, Copy, Debug)]
enum NamePick {
    AsArmed,
    /// The name some live timer holds, which may or may not be the picked generation's own.
    Live(usize),
    Arbitrary(u64),
}

#[derive(Clone, Copy, Debug)]
enum Move {
    Admit(u8),
    Report(AttemptPick, Verdict),
    Elapsed(GenerationPick, NamePick),
}

impl ReplyCustody {
    /// Resolve a pick against what was really issued, falling back to an unissued ordinal.
    fn attempt(&self, pick: AttemptPick) -> u64 {
        let ordinals = unissued_ordinals(self.issued);
        match pick {
            AttemptPick::Running(index) => index
                .checked_rem(self.held.len())
                .and_then(|index| self.held.keys().nth(index))
                .copied()
                .unwrap_or(self.issued),
            AttemptPick::Settled(index) => index
                .checked_rem(self.discharged.len())
                .map_or(self.issued, |index| self.discharged[index]),
            AttemptPick::NeverIssued(index) => ordinals[index % ordinals.len()],
        }
    }

    fn lease(&self, pick: AttemptPick) -> u64 {
        LEASE_FLOOR
            .checked_add(self.attempt(pick))
            .unwrap_or(u64::MAX)
    }

    fn reset(&self, pick: ResetPick) -> u64 {
        match pick {
            ResetPick::Issued(age) => age
                .checked_rem(self.openings)
                .map_or(self.openings, |age| self.openings - 1 - age),
            ResetPick::NeverIssued => self.openings,
        }
    }

    fn resolve<Target>(&self, chosen: Move, target: Target, caller: u64) -> Input<Target> {
        match chosen {
            Move::Admit(_) => admit_to(target, caller),
            Move::Report(pick, verdict) => Input::Report {
                attempt: self.attempt(pick),
                verdict,
            },
            Move::Elapsed(generation, name) => Input::Elapsed {
                name: self.name(name),
                generation: match generation {
                    GenerationPick::Lease(pick) => self.lease(pick),
                    GenerationPick::Reset(pick) => self.reset(pick),
                },
            },
        }
    }

    fn name(&self, pick: NamePick) -> Name {
        match pick {
            NamePick::AsArmed => Name::AsArmed,
            NamePick::Live(index) => index
                .checked_rem(self.live.len())
                .and_then(|index| self.live.values().nth(index))
                .map_or(Name::AsArmed, |name| Name::Exact(*name)),
            NamePick::Arbitrary(name) => Name::Exact(TimerId(name)),
        }
    }
}

fn attempt_picks() -> impl Strategy<Value = AttemptPick> {
    prop_oneof![
        8 => (0_usize..16).prop_map(AttemptPick::Running),
        2 => (0_usize..80).prop_map(AttemptPick::Settled),
        1 => (0_usize..6).prop_map(AttemptPick::NeverIssued),
    ]
}

fn reset_picks() -> impl Strategy<Value = ResetPick> {
    prop_oneof![
        4 => Just(ResetPick::Issued(0)),
        3 => (0_u64..8).prop_map(ResetPick::Issued),
        1 => Just(ResetPick::NeverIssued),
    ]
}

fn name_picks() -> impl Strategy<Value = NamePick> {
    prop_oneof![
        6 => Just(NamePick::AsArmed),
        3 => (0_usize..8).prop_map(NamePick::Live),
        1 => prop_oneof![Just(0), Just(1), Just(TIMER.0), Just(u64::MAX - 1), Just(u64::MAX)]
            .prop_map(NamePick::Arbitrary),
    ]
}

/// Plentiful names, the lowest possible base, and a base that leaves only one to six names.
fn bases() -> impl Strategy<Value = TimerId> {
    prop_oneof![
        3 => Just(TIMER),
        1 => Just(TimerId(0)),
        4 => (0_u64..6).prop_map(|spare| TimerId(u64::MAX - spare)),
    ]
}

fn moves() -> impl Strategy<Value = Vec<Move>> {
    let verdicts = prop_oneof![2 => Just(Verdict::Success), 3 => Just(Verdict::Failure)];
    let chosen = prop_oneof![
        10 => ADDRESSED.prop_map(Move::Admit),
        7 => (attempt_picks(), verdicts).prop_map(|(pick, verdict)| Move::Report(pick, verdict)),
        4 => (attempt_picks(), name_picks())
            .prop_map(|(pick, name)| Move::Elapsed(GenerationPick::Lease(pick), name)),
        5 => (reset_picks(), name_picks())
            .prop_map(|(pick, name)| Move::Elapsed(GenerationPick::Reset(pick), name)),
    ];
    proptest::collection::vec(chosen, 80)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn generated_circuit_sequences_match_the_epoch_reference(
        threshold in 1_u32..=4,
        max_in_flight in 1_usize..=8,
        base in bases(),
        sequence in moves(),
    ) {
        let mut bench =
            CircuitBench::start(limits(threshold, max_in_flight, 1).based_at(base));
        for (caller, chosen) in (1_000_u64..).zip(sequence) {
            let input = bench.custody().resolve(chosen, SoleCircuit, caller);
            bench.advance(&input);
        }
        bench.expose_hidden_state();
    }

    #[test]
    fn generated_partition_sequences_match_the_residency_reference(
        threshold in 1_u32..=3,
        max_in_flight in 1_usize..=3,
        max_partitions in 1_usize..=4,
        base in bases(),
        sequence in moves(),
    ) {
        let limits = limits(threshold, max_in_flight, max_partitions).based_at(base);
        let mut bench = PartitionBench::start(limits);
        for (caller, chosen) in (1_000_u64..).zip(sequence) {
            let target = match chosen {
                Move::Admit(partition) => partition,
                _ => 0,
            };
            let input = bench.custody().resolve(chosen, target, caller);
            bench.advance(&input);
        }
        bench.expose_hidden_state();
    }
}

// ---------------------------------------------------------------------------------------------
// Exhaustive exploration
// ---------------------------------------------------------------------------------------------

/// What one exhaustive exploration covered. The expected counts are measured coverage pins: they
/// keep an exploration from shrinking silently and are not themselves a law of the breaker.
#[derive(Debug, PartialEq, Eq)]
struct Census {
    configurations: usize,
    transitions: usize,
    stages: BTreeSet<Stage>,
}

/// Every distinguishable input: each issued identity, the first unissued one, and every live
/// generation under every name that belongs to another live timer or to none.
fn alphabet<Bench: Lockstep>(bench: &Bench) -> Vec<Input<Bench::Target>> {
    let custody = bench.custody();
    let mut inputs: Vec<_> = Bench::targets()
        .into_iter()
        .map(|target| admit_to(target, 100 + custody.issued))
        .collect();
    for attempt in 0..=custody.issued {
        inputs.extend([succeed(attempt), fail(attempt), lease_elapses(attempt)]);
    }
    inputs.extend((0..=custody.openings).map(reset_elapses));
    inputs.extend(custody.confusions());
    inputs
}

fn replay<Bench: Lockstep>(limits: Limits, path: &[Input<Bench::Target>]) -> Bench {
    let mut bench = Bench::start(limits);
    for input in path {
        bench.advance(input);
    }
    bench
}

/// Breadth-first search from the configuration `prefix` reaches. Each transition runs on a fresh
/// production breaker, and each result is then driven to rest to expose its hidden state.
fn explore<Bench: Lockstep>(
    limits: Limits,
    prefix: &[Input<Bench::Target>],
    depth: usize,
) -> Census {
    let root: Bench = replay(limits, prefix);
    let mut stages: BTreeSet<Stage> = root.stages().into_iter().collect();
    let mut seen = HashSet::from([root.configuration()]);
    let mut frontier = vec![prefix.to_vec()];
    let mut transitions = 0;
    for _ in 0..depth {
        let mut discovered = Vec::new();
        for path in &frontier {
            let inputs = alphabet(&replay::<Bench>(limits, path));
            for input in inputs {
                let mut bench: Bench = replay(limits, path);
                bench.advance(&input);
                transitions += 1;
                stages.extend(bench.stages());
                if seen.insert(bench.configuration()) {
                    let mut extended = path.clone();
                    extended.push(input);
                    discovered.push(extended);
                }
                bench.expose_hidden_state();
            }
        }
        frontier = discovered;
    }
    Census {
        configurations: seen.len(),
        transitions,
        stages,
    }
}

/// Open a circuit of threshold two while attempt one is still running.
fn open_with_a_running_sibling<Target: Clone>(target: Target) -> [Input<Target>; 5] {
    [
        admit_to(target.clone(), 100),
        admit_to(target.clone(), 101),
        fail(0),
        admit_to(target, 102),
        fail(2),
    ]
}

#[test]
fn every_circuit_configuration_within_twelve_inputs_obeys_the_reference() {
    let census = explore::<CircuitBench>(limits(2, 2, 1), &[], 12);
    assert_eq!(
        census,
        Census {
            configurations: 1807,
            transitions: 24_227,
            stages: BTreeSet::from(REACHABLE_STAGES),
        }
    );
}

#[test]
fn every_circuit_configuration_within_twelve_inputs_of_an_open_draining_circuit_obeys_the_reference()
 {
    let prefix = open_with_a_running_sibling(SoleCircuit);
    let census = explore::<CircuitBench>(limits(2, 2, 1), &prefix, 12);
    assert_eq!(
        census,
        Census {
            configurations: 1214,
            transitions: 22_020,
            stages: BTreeSet::from(REACHABLE_STAGES),
        }
    );
}

#[test]
fn every_partition_configuration_within_six_inputs_obeys_the_reference() {
    let census = explore::<PartitionBench>(limits(2, 2, 2), &[], 6);
    assert_eq!(
        census,
        Census {
            configurations: 4408,
            transitions: 29_731,
            stages: BTreeSet::from(REACHABLE_STAGES),
        }
    );
}

#[test]
fn every_partition_configuration_within_six_inputs_of_an_open_draining_partition_obeys_the_reference()
 {
    let prefix = open_with_a_running_sibling(0_u8);
    let census = explore::<PartitionBench>(limits(2, 2, 2), &prefix, 6);
    assert_eq!(
        census,
        Census {
            configurations: 1757,
            transitions: 19_044,
            stages: BTreeSet::from(REACHABLE_STAGES),
        }
    );
}

/// Leave both slots of a table of threshold two to abandoned probes, one attempt at a time.
const fn two_abandoned_probes() -> [Input<u8>; 10] {
    [
        admit_to(0, 100),
        fail(0),
        admit_to(0, 101),
        fail(1),
        reset_elapses(0),
        admit_to(1, 102),
        fail(2),
        admit_to(1, 103),
        fail(3),
        reset_elapses(1),
    ]
}

#[test]
fn every_partition_configuration_within_six_inputs_of_two_abandoned_probes_obeys_the_reference() {
    let prefix = two_abandoned_probes();
    let censuses = [TIMER, LAST_TIMER]
        .map(|base| explore::<PartitionBench>(limits(2, 2, 2).based_at(base), &prefix, 6));
    let expected = [(2_347, 25_518), (185, 2_655)].map(|(configurations, transitions)| Census {
        configurations,
        transitions,
        stages: BTreeSet::from(REACHABLE_STAGES),
    });
    assert_eq!(censuses, expected);
}

#[test]
fn every_circuit_configuration_with_one_or_two_timer_names_obeys_the_reference() {
    let censuses = [(LAST_TIMER, 14), (TimerId(u64::MAX - 1), 12)]
        .map(|(base, depth)| explore::<CircuitBench>(limits(2, 2, 1).based_at(base), &[], depth));
    let expected = [(121, 1_884), (1_679, 22_463)].map(|(configurations, transitions)| Census {
        configurations,
        transitions,
        stages: BTreeSet::from(REACHABLE_STAGES),
    });
    assert_eq!(censuses, expected);
}

#[test]
fn every_partition_configuration_with_one_or_two_timer_names_obeys_the_reference() {
    let censuses = [(LAST_TIMER, 9), (TimerId(u64::MAX - 1), 7)]
        .map(|(base, depth)| explore::<PartitionBench>(limits(2, 2, 2).based_at(base), &[], depth));
    let expected = [(1_084, 12_271), (2_983, 26_695)].map(|(configurations, transitions)| Census {
        configurations,
        transitions,
        stages: BTreeSet::from(REACHABLE_STAGES),
    });
    assert_eq!(censuses, expected);
}

// ---------------------------------------------------------------------------------------------
// Reset generations and stale timers
// ---------------------------------------------------------------------------------------------

/// Require every listed input to leave the circuit silent and its phase untouched.
#[track_caller]
fn expect_inert(subject: &mut Circuit, inputs: &[Input<SoleCircuit>]) {
    let before = circuit_phase(subject);
    for input in inputs {
        expect(subject, input.clone(), Emission::silent());
        assert_eq!(circuit_phase(subject), before, "after {input:?}");
    }
}

#[test]
fn reset_generations_rise_strictly_and_superseded_timers_are_inert_in_every_phase() {
    let mut subject = circuit(1, 1);

    // Closed -> Open(0) -> Probing(0) -> Closed.
    expect(&mut subject, admit(10), Emission::admitted(10, 0));
    expect_inert(&mut subject, &[reset_elapses(0), reset_elapses(1)]);
    expect(&mut subject, fail(0), Emission::opened(10, 0, 0));
    expect(&mut subject, reset_elapses(0), Emission::silent());
    expect(&mut subject, admit(11), Emission::probe_admitted(11, 1));
    expect(&mut subject, succeed(1), Emission::succeeded(11, 1));

    // Closed -> Open(1) -> Probing(1) -> Open(2).
    expect(&mut subject, admit(12), Emission::admitted(12, 2));
    expect(&mut subject, fail(2), Emission::opened(12, 2, 1));
    expect_inert(&mut subject, &[reset_elapses(0), reset_elapses(2)]);
    expect(&mut subject, reset_elapses(1), Emission::silent());
    expect(&mut subject, admit(13), Emission::probe_admitted(13, 3));
    expect(&mut subject, fail(3), Emission::opened(13, 3, 2));

    let superseded = [
        reset_elapses(0),
        reset_elapses(1),
        reset_elapses(1),
        reset_elapses(0),
        lease_elapses(0),
        lease_elapses(1),
        lease_elapses(2),
        lease_elapses(3),
    ];
    assert_eq!(
        circuit_phase(&subject),
        ObservedPhase::Open { generation: 2 }
    );
    expect_inert(&mut subject, &superseded);

    expect(&mut subject, reset_elapses(2), Emission::silent());
    assert_eq!(
        circuit_phase(&subject),
        ObservedPhase::ProbeAvailable { generation: 2 }
    );
    expect_inert(&mut subject, &superseded);
    expect_inert(&mut subject, &[reset_elapses(2)]);

    expect(&mut subject, admit(14), Emission::probe_admitted(14, 4));
    expect_inert(&mut subject, &superseded);
    expect_inert(&mut subject, &[reset_elapses(2)]);

    expect(&mut subject, succeed(4), Emission::succeeded(14, 4));
    assert_eq!(circuit_phase(&subject), ObservedPhase::Idle { failures: 0 });
    expect_inert(&mut subject, &superseded);
    expect_inert(&mut subject, &[reset_elapses(2), lease_elapses(4)]);
}

#[test]
fn lease_and_reset_generations_with_equal_ordinals_never_stand_in_for_each_other() {
    let mut subject = circuit(1, 2);
    expect(&mut subject, admit(10), Emission::admitted(10, 0));
    expect(&mut subject, admit(11), Emission::admitted(11, 1));

    // Generations 0 and 1 are the attempts' ordinals, but only resets live below the floor.
    expect_inert(&mut subject, &[reset_elapses(0), reset_elapses(1)]);
    expect_inert(&mut subject, &[reset_elapses(LEASE_FLOOR - 1)]);

    // The lease of attempt 0 opens reset 0 and cannot then serve as that reset.
    expect(&mut subject, lease_elapses(0), Emission::opened(10, 0, 0));
    expect_inert(&mut subject, &[lease_elapses(0), reset_elapses(u64::MAX)]);
    assert_eq!(
        circuit_phase(&subject),
        ObservedPhase::Open { generation: 0 }
    );
    // The reset holds the first name and lease 1 the second; neither answers to the other's.
    let crossed = [
        elapses_under(TimerId(42), 0),
        elapses_under(TimerId(41), LEASE_FLOOR + 1),
    ];
    expect_inert(&mut subject, &crossed);
    expect(
        &mut subject,
        lease_elapses(1),
        Emission::drained_failed(11, 1),
    );
}

#[test]
fn whichever_of_completion_and_lease_arrives_second_is_inert() {
    let orders: [(Input<SoleCircuit>, Emission); 3] = [
        (succeed(0), Emission::succeeded(10, 0)),
        (fail(0), Emission::failure_recorded(10, 0, 1)),
        (lease_elapses(0), Emission::failure_recorded(10, 0, 1)),
    ];
    for (first, settled) in orders {
        let mut subject = circuit(3, 2);
        expect(&mut subject, admit(10), Emission::admitted(10, 0));
        expect(&mut subject, admit(11), Emission::admitted(11, 1));
        expect(&mut subject, first, settled);
        expect_inert(&mut subject, &[lease_elapses(0), succeed(0), fail(0)]);
        expect_inert(&mut subject, &[lease_elapses(0), succeed(0), fail(0)]);
        expect(&mut subject, succeed(1), Emission::succeeded(11, 1));
    }
}

// ---------------------------------------------------------------------------------------------
// Bounded multi-flight and pre-open settlement
// ---------------------------------------------------------------------------------------------

#[test]
fn each_capacity_admits_exactly_its_bound_and_settles_in_any_order() {
    for capacity in 1..=8_u64 {
        let max_in_flight = usize::try_from(capacity).expect("small capacity");
        let mut subject = circuit(u32::MAX, max_in_flight);
        for attempt in 0..capacity {
            let caller = 10 + attempt;
            expect(
                &mut subject,
                admit(caller),
                Emission::admitted(caller, attempt),
            );
        }
        for _ in 0..2 {
            expect(
                &mut subject,
                admit(99),
                Emission::rejected(99, BreakerRejection::Busy),
            );
        }

        // Newest first, rotating over the three ways an attempt can end.
        let mut failures = 0;
        for attempt in (0..capacity).rev() {
            let caller = 10 + attempt;
            let (input, settled) = match attempt % 3 {
                0 => {
                    failures = 0;
                    (succeed(attempt), Emission::succeeded(caller, attempt))
                }
                1 => {
                    failures += 1;
                    let recorded = Emission::failure_recorded(caller, attempt, failures);
                    (fail(attempt), recorded)
                }
                _ => {
                    failures += 1;
                    let recorded = Emission::failure_recorded(caller, attempt, failures);
                    (lease_elapses(attempt), recorded)
                }
            };
            expect(&mut subject, input, settled);
        }
        // Attempt zero settles last and succeeds.
        assert_eq!(circuit_phase(&subject), ObservedPhase::Idle { failures: 0 });

        // A single released slot admits a single successor.
        for attempt in capacity..2 * capacity {
            expect(&mut subject, admit(50), Emission::admitted(50, attempt));
        }
        expect(
            &mut subject,
            succeed(capacity),
            Emission::succeeded(50, capacity),
        );
        expect(
            &mut subject,
            admit(51),
            Emission::admitted(51, 2 * capacity),
        );
        expect(
            &mut subject,
            admit(52),
            Emission::rejected(52, BreakerRejection::Busy),
        );
    }
}

#[test]
fn pre_open_attempts_settle_their_callers_without_touching_any_later_epoch() {
    for threshold in 1..=3_u32 {
        let mut subject = circuit(threshold, 4);
        // Bring the streak one failure short of the threshold.
        let base = u64::from(threshold) - 1;
        for (attempt, failures) in (0..base).zip(1_u32..) {
            expect(&mut subject, admit(9), Emission::admitted(9, attempt));
            expect(
                &mut subject,
                fail(attempt),
                Emission::failure_recorded(9, attempt, failures),
            );
        }
        let [a0, a1, a2, a3, a4] = [0, 1, 2, 3, 4].map(|offset| base + offset);
        for (caller, attempt) in [(20, a0), (21, a1), (22, a2), (23, a3)] {
            expect(
                &mut subject,
                admit(caller),
                Emission::admitted(caller, attempt),
            );
        }

        expect(&mut subject, fail(a1), Emission::opened(21, a1, 0));
        expect(&mut subject, reset_elapses(0), Emission::silent());
        expect(&mut subject, admit(24), Emission::probe_admitted(24, a4));
        let probing = ObservedPhase::ProbeAwaiting {
            generation: 0,
            attempt: a4,
            caller: MailAddr(24),
        };

        // A pre-open success does not close the circuit, a pre-open failure does not reopen it.
        expect(
            &mut subject,
            succeed(a0),
            Emission::drained_succeeded(20, a0),
        );
        assert_eq!(circuit_phase(&subject), probing);
        expect(&mut subject, fail(a2), Emission::drained_failed(22, a2));
        assert_eq!(circuit_phase(&subject), probing);

        expect(&mut subject, succeed(a4), Emission::succeeded(24, a4));
        assert_eq!(circuit_phase(&subject), ObservedPhase::Idle { failures: 0 });

        // The last pre-open lease elapses inside the new closed epoch.
        expect(
            &mut subject,
            lease_elapses(a3),
            Emission::drained_failed(23, a3),
        );
        assert_eq!(circuit_phase(&subject), ObservedPhase::Idle { failures: 0 });
        expect_inert(&mut subject, &[succeed(a3), fail(a0), lease_elapses(a2)]);

        // The new epoch still tolerates its complete threshold.
        for (attempt, failures) in (a4 + 1..).zip(1..threshold) {
            expect(&mut subject, admit(30), Emission::admitted(30, attempt));
            expect(
                &mut subject,
                fail(attempt),
                Emission::failure_recorded(30, attempt, failures),
            );
        }
        let last = a4 + u64::from(threshold);
        expect(&mut subject, admit(31), Emission::admitted(31, last));
        expect(&mut subject, fail(last), Emission::opened(31, last, 1));
    }
}

#[test]
fn attempts_of_two_pre_open_epochs_drain_side_by_side() {
    let mut subject = circuit(1, 2);
    expect(&mut subject, admit(10), Emission::admitted(10, 0));
    expect(&mut subject, admit(11), Emission::admitted(11, 1));
    expect(&mut subject, fail(0), Emission::opened(10, 0, 0));
    expect(&mut subject, reset_elapses(0), Emission::silent());
    expect(&mut subject, admit(12), Emission::probe_admitted(12, 2));
    expect(&mut subject, succeed(2), Emission::succeeded(12, 2));

    // A running pre-open attempt takes no slot of the new epoch.
    expect(&mut subject, admit(13), Emission::admitted(13, 3));
    expect(&mut subject, admit(14), Emission::admitted(14, 4));
    expect(
        &mut subject,
        admit(15),
        Emission::rejected(15, BreakerRejection::Busy),
    );
    expect(&mut subject, fail(4), Emission::opened(14, 4, 1));

    expect(&mut subject, succeed(3), Emission::drained_succeeded(13, 3));
    expect(&mut subject, fail(1), Emission::drained_failed(11, 1));
    assert_eq!(
        circuit_phase(&subject),
        ObservedPhase::Open { generation: 1 }
    );
}

/// Each count was derived by hand: attempts of ended epochs that nobody has settled yet.
#[test]
fn draining_flights_counts_the_unsettled_attempts_of_ended_epochs_and_nothing_else() {
    let mut subject = circuit(1, 3);
    let busy = Emission::rejected(99, BreakerRejection::Busy);
    let generation = TimerGeneration(2);
    let open = Emission::rejected(99, BreakerRejection::Open { generation });
    let steps = [
        (admit(10), Emission::admitted(10, 0), 0),
        (admit(11), Emission::admitted(11, 1), 0),
        (admit(12), Emission::admitted(12, 2), 0),
        // The attempt that opens the circuit is settled; its two siblings drain.
        (fail(0), Emission::opened(10, 0, 0), 2),
        (reset_elapses(0), Emission::silent(), 2),
        // A probe belongs to the current epoch, whether it runs, fails or succeeds.
        (admit(13), Emission::probe_admitted(13, 3), 2),
        (fail(3), Emission::opened(13, 3, 1), 2),
        (reset_elapses(1), Emission::silent(), 2),
        (admit(14), Emission::probe_admitted(14, 4), 2),
        (succeed(4), Emission::succeeded(14, 4), 2),
        // So do the attempts of the next closed epoch, until it ends as well.
        (admit(15), Emission::admitted(15, 5), 2),
        (admit(16), Emission::admitted(16, 6), 2),
        (admit(17), Emission::admitted(17, 7), 2),
        (admit(99), busy, 2),
        (succeed(5), Emission::succeeded(15, 5), 2),
        (fail(6), Emission::opened(16, 6, 2), 3),
        // Each of the three endings settles one attempt, and repeating it settles nothing.
        (succeed(7), Emission::drained_succeeded(17, 7), 2),
        (fail(7), Emission::silent(), 2),
        (fail(1), Emission::drained_failed(11, 1), 1),
        (lease_elapses(1), Emission::silent(), 1),
        (admit(99), open, 1),
        (lease_elapses(2), Emission::drained_failed(12, 2), 0),
        (succeed(2), Emission::silent(), 0),
    ];
    assert_eq!(subject.breaker.definition().draining_flights(), 0);
    for (input, expected, draining) in steps {
        expect(&mut subject, input.clone(), expected);
        let counted = subject.breaker.definition().draining_flights();
        assert_eq!(counted, draining, "after {input:?}");
    }
}

/// The same ending reported in the same closed epoch: only the admitting epoch tells the two
/// callers apart, and the drained ending leaves the streak that the counted one produced.
#[test]
fn equal_endings_in_one_epoch_are_named_after_the_epoch_that_admitted_them() {
    let endings = [
        (
            succeed as fn(u64) -> Input<SoleCircuit>,
            Emission::drained_succeeded(101, 1),
            Emission::succeeded(21, 4),
            0,
        ),
        (
            fail,
            Emission::drained_failed(101, 1),
            Emission::failure_recorded(21, 4, 1),
            1,
        ),
        (
            lease_elapses,
            Emission::drained_failed(101, 1),
            Emission::failure_recorded(21, 4, 1),
            1,
        ),
    ];
    for (ending, drained, counted, failures) in endings {
        let mut subject = circuit(2, 2);
        for input in open_with_a_running_sibling(SoleCircuit) {
            let emitted = subject.turn(input);
            assert!(emitted.is_ok());
        }
        expect(&mut subject, reset_elapses(0), Emission::silent());
        expect(&mut subject, admit(20), Emission::probe_admitted(20, 3));
        expect(&mut subject, succeed(3), Emission::succeeded(20, 3));
        expect(&mut subject, admit(21), Emission::admitted(21, 4));

        expect(&mut subject, ending(4), counted);
        assert_eq!(circuit_phase(&subject), ObservedPhase::Idle { failures });
        expect(&mut subject, ending(1), drained);
        assert_eq!(circuit_phase(&subject), ObservedPhase::Idle { failures });
    }
}

#[test]
fn a_success_restarts_the_streak_that_remaining_attempts_then_extend() {
    let mut subject = circuit(3, 5);
    for attempt in 0..5 {
        let caller = 10 + attempt;
        expect(
            &mut subject,
            admit(caller),
            Emission::admitted(caller, attempt),
        );
    }
    expect(&mut subject, fail(0), Emission::failure_recorded(10, 0, 1));
    expect(&mut subject, fail(1), Emission::failure_recorded(11, 1, 2));

    // Settlement order alone defines "consecutive": the oldest failures are forgotten although
    // the attempts still running were admitted before the success was reported.
    expect(&mut subject, succeed(4), Emission::succeeded(14, 4));
    let running = BTreeMap::from([(2, MailAddr(12)), (3, MailAddr(13))]);
    assert_eq!(
        circuit_phase(&subject),
        ObservedPhase::Awaiting {
            failures: 0,
            running,
        }
    );
    expect(&mut subject, fail(2), Emission::failure_recorded(12, 2, 1));
    expect(
        &mut subject,
        lease_elapses(3),
        Emission::failure_recorded(13, 3, 2),
    );
    assert_eq!(circuit_phase(&subject), ObservedPhase::Idle { failures: 2 });
    expect(&mut subject, admit(15), Emission::admitted(15, 5));
    expect(&mut subject, fail(5), Emission::opened(15, 5, 0));
}

#[test]
fn completions_of_unissued_attempts_are_returned_and_leave_both_breakers_intact() {
    let mut sole = circuit(2, 2);
    let mut table = partitions::<u8>(limits(2, 2, 1));
    expect(&mut sole, admit(10), Emission::admitted(10, 0));
    expect(&mut table, admit_to(7, 10), Emission::admitted(10, 0));
    let before = circuit_phase(&sole);

    for attempt in unissued_ordinals(1) {
        for verdict in [Verdict::Success, Verdict::Failure] {
            expect_unissued(&mut sole, attempt, verdict);
            expect_unissued(&mut table, attempt, verdict);
            assert_eq!(circuit_phase(&sole), before);
            assert_eq!(partition_phase(&table, &7), Some(before.clone()));
            assert_eq!(table.breaker.definition().partitions(), 1);
        }
    }

    // A premature completion does not settle the attempt that later receives its ordinal.
    expect(&mut sole, admit(11), Emission::admitted(11, 1));
    expect(&mut table, admit_to(7, 11), Emission::admitted(11, 1));
    expect(&mut sole, succeed(1), Emission::succeeded(11, 1));
    expect(&mut table, succeed(1), Emission::succeeded(11, 1));
}

// ---------------------------------------------------------------------------------------------
// Partition table
// ---------------------------------------------------------------------------------------------

#[test]
fn a_flood_of_fresh_keys_evicts_no_protected_partition_until_it_heals() {
    // Threshold two, two in flight: one slot per protected standing and one abandoned probe.
    let mut subject = partitions::<u16>(limits(2, 2, 7));
    let refused = |caller| Emission::rejected(caller, BreakerRejection::PartitionsExhausted);

    // Partition 0 recovers to a clean closed circuit while pre-open attempt 1 still runs.
    for input in open_with_a_running_sibling(0) {
        let emitted = subject.turn(input);
        assert!(emitted.is_ok());
    }
    expect(&mut subject, reset_elapses(0), Emission::silent());
    expect(
        &mut subject,
        admit_to(0, 10),
        Emission::probe_admitted(10, 3),
    );
    expect(&mut subject, succeed(3), Emission::succeeded(10, 3));

    // Partition 1 opens and stays open.
    expect(&mut subject, admit_to(1, 20), Emission::admitted(20, 4));
    expect(&mut subject, admit_to(1, 20), Emission::admitted(20, 5));
    expect(&mut subject, fail(4), Emission::failure_recorded(20, 4, 1));
    expect(&mut subject, fail(5), Emission::opened(20, 5, 1));

    // Partition 2 offers its probe while pre-open attempt 7 still runs.
    expect(&mut subject, admit_to(2, 21), Emission::admitted(21, 6));
    expect(&mut subject, admit_to(2, 22), Emission::admitted(22, 7));
    expect(&mut subject, fail(6), Emission::failure_recorded(21, 6, 1));
    expect(&mut subject, admit_to(2, 23), Emission::admitted(23, 8));
    expect(&mut subject, fail(8), Emission::opened(23, 8, 2));
    expect(&mut subject, reset_elapses(2), Emission::silent());

    // Partition 3 runs its probe.
    expect(&mut subject, admit_to(3, 20), Emission::admitted(20, 9));
    expect(&mut subject, admit_to(3, 20), Emission::admitted(20, 10));
    expect(&mut subject, fail(9), Emission::failure_recorded(20, 9, 1));
    expect(&mut subject, fail(10), Emission::opened(20, 10, 3));
    expect(&mut subject, reset_elapses(3), Emission::silent());
    expect(
        &mut subject,
        admit_to(3, 30),
        Emission::probe_admitted(30, 11),
    );

    // Partition 4 runs an attempt and partition 5 runs one after a recorded failure.
    expect(&mut subject, admit_to(4, 40), Emission::admitted(40, 12));
    expect(&mut subject, admit_to(5, 50), Emission::admitted(50, 13));
    let recorded = Emission::failure_recorded(50, 13, 1);
    expect(&mut subject, fail(13), recorded);
    expect(&mut subject, admit_to(5, 51), Emission::admitted(51, 14));

    // Partition 6 offers its probe and nothing of it runs.
    expect(&mut subject, admit_to(6, 60), Emission::admitted(60, 15));
    expect(&mut subject, admit_to(6, 60), Emission::admitted(60, 16));
    let recorded = Emission::failure_recorded(60, 15, 1);
    expect(&mut subject, fail(15), recorded);
    expect(&mut subject, fail(16), Emission::opened(60, 16, 4));
    expect(&mut subject, reset_elapses(4), Emission::silent());

    let protected = [
        ObservedPhase::Idle { failures: 0 },
        ObservedPhase::Open { generation: 1 },
        ObservedPhase::ProbeAvailable { generation: 2 },
        ObservedPhase::ProbeAwaiting {
            generation: 3,
            attempt: 11,
            caller: MailAddr(30),
        },
        ObservedPhase::Awaiting {
            failures: 0,
            running: BTreeMap::from([(12, MailAddr(40))]),
        },
        ObservedPhase::Awaiting {
            failures: 1,
            running: BTreeMap::from([(14, MailAddr(51))]),
        },
    ]
    .map(Some);
    let phases = |subject: &Partitions<u16>| {
        [0, 1, 2, 3, 4, 5].map(|partition| partition_phase(subject, &partition))
    };

    // A thousand visitors pass through the abandoned slot and no other.
    for (visitor, attempt) in (1_000..2_000).zip(17_u64..) {
        let admitted = Emission::admitted(70, attempt);
        expect(&mut subject, admit_to(visitor, 70), admitted);
        assert_eq!(partition_phase(&subject, &6), None);
        let observed = phases(&subject);
        assert_eq!(observed, protected);
        let succeeded = Emission::succeeded(70, attempt);
        expect(&mut subject, succeed(attempt), succeeded);
    }
    // Once a running visitor holds that slot, a thousand more are refused.
    expect(
        &mut subject,
        admit_to(2_000, 71),
        Emission::admitted(71, 1_017),
    );
    for intruder in 3_000..4_000 {
        expect(&mut subject, admit_to(intruder, 99), refused(99));
        assert_eq!(partition_phase(&subject, &intruder), None);
        let observed = phases(&subject);
        assert_eq!(observed, protected);
    }

    // Heal without admitting: partitions 4, 3 and 0 become evictable in that settlement order,
    // yet leave in the order of their last admission: 0, 3, 4.
    expect(&mut subject, succeed(12), Emission::succeeded(40, 12));
    expect(&mut subject, succeed(11), Emission::succeeded(30, 11));
    expect(
        &mut subject,
        succeed(1),
        Emission::drained_succeeded(101, 1),
    );
    for (newcomer, attempt, victim) in [(80, 1_018, 0), (81, 1_019, 3), (82, 1_020, 4)] {
        let admitted = Emission::admitted(80, attempt);
        expect(&mut subject, admit_to(newcomer, 80), admitted);
        assert_eq!(partition_phase(&subject, &victim), None);
        assert_eq!(subject.breaker.definition().partitions(), 7);
    }
    expect(&mut subject, admit_to(83, 99), refused(99));

    // The offered probe loses its protection with its last pre-open attempt.
    let drained = Emission::drained_failed(22, 7);
    expect(&mut subject, lease_elapses(7), drained);
    let admitted = Emission::admitted(83, 1_021);
    expect(&mut subject, admit_to(83, 83), admitted);
    assert_eq!(partition_phase(&subject, &2), None);
    expect(&mut subject, admit_to(84, 99), refused(99));

    // The open partition loses its protection with its cooldown.
    expect(&mut subject, reset_elapses(1), Emission::silent());
    let admitted = Emission::admitted(84, 1_022);
    expect(&mut subject, admit_to(84, 84), admitted);
    assert_eq!(partition_phase(&subject, &1), None);
    expect(&mut subject, admit_to(85, 99), refused(99));
}

#[test]
fn settlements_and_timers_never_promote_a_partition() {
    let mut subject = partitions::<u8>(limits(1, 2, 3));
    // Partition 1 recovers with pre-open attempt 1 running; partitions 2 and 3 follow it.
    expect(&mut subject, admit_to(1, 10), Emission::admitted(10, 0));
    expect(&mut subject, admit_to(1, 11), Emission::admitted(11, 1));
    expect(&mut subject, fail(0), Emission::opened(10, 0, 0));
    expect(&mut subject, reset_elapses(0), Emission::silent());
    expect(
        &mut subject,
        admit_to(1, 12),
        Emission::probe_admitted(12, 2),
    );
    expect(&mut subject, admit_to(2, 20), Emission::admitted(20, 3));
    expect(&mut subject, admit_to(3, 30), Emission::admitted(30, 4));

    // The latest events all belong to the partitions admitted earliest.
    expect(&mut subject, succeed(4), Emission::succeeded(30, 4));
    expect(&mut subject, succeed(3), Emission::succeeded(20, 3));
    expect(&mut subject, succeed(2), Emission::succeeded(12, 2));
    expect(
        &mut subject,
        lease_elapses(1),
        Emission::drained_failed(11, 1),
    );

    for (newcomer, attempt, victim) in [(4, 5, 1), (5, 6, 2), (6, 7, 3)] {
        let admitted = Emission::admitted(40, attempt);
        expect(&mut subject, admit_to(newcomer, 40), admitted);
        assert_eq!(partition_phase(&subject, &victim), None);
    }
}

/// Partition 1 is admitted before partition 2 and stays the older of the two however often it is
/// refused, whether its slot is taken by an ordinary attempt or by its probe.
#[test]
fn refused_admissions_never_promote_a_partition() {
    let mut subject = partitions::<u8>(limits(1, 1, 3));
    let busy = |caller| Emission::rejected(caller, BreakerRejection::Busy);

    // Partition 3 opens and is hammered throughout; it must neither move nor move the others.
    expect(&mut subject, admit_to(3, 30), Emission::admitted(30, 0));
    expect(&mut subject, fail(0), Emission::opened(30, 0, 0));
    let open = BreakerRejection::Open {
        generation: TimerGeneration(0),
    };

    expect(&mut subject, admit_to(1, 10), Emission::admitted(10, 1));
    expect(&mut subject, admit_to(2, 20), Emission::admitted(20, 2));
    for _ in 0..64 {
        expect(&mut subject, admit_to(1, 11), busy(11));
        expect(&mut subject, admit_to(3, 31), Emission::rejected(31, open));
        let refused = Emission::rejected(99, BreakerRejection::PartitionsExhausted);
        expect(&mut subject, admit_to(99, 99), refused);
    }
    expect(&mut subject, succeed(2), Emission::succeeded(20, 2));
    expect(&mut subject, succeed(1), Emission::succeeded(10, 1));
    expect(&mut subject, admit_to(4, 40), Emission::admitted(40, 3));
    assert_eq!(partition_phase(&subject, &1), None);
    let clean = Some(ObservedPhase::Idle { failures: 0 });
    assert_eq!(partition_phase(&subject, &2), clean);
    expect(&mut subject, succeed(3), Emission::succeeded(40, 3));

    // The same law for a refusal during a probe: 3 probes, 2 is admitted later, 3 is hammered.
    expect(&mut subject, reset_elapses(0), Emission::silent());
    expect(
        &mut subject,
        admit_to(3, 32),
        Emission::probe_admitted(32, 4),
    );
    expect(&mut subject, admit_to(2, 21), Emission::admitted(21, 5));
    expect(&mut subject, admit_to(4, 41), Emission::admitted(41, 6));
    for _ in 0..64 {
        expect(&mut subject, admit_to(3, 33), busy(33));
    }
    for (attempt, caller) in [(6, 41), (5, 21), (4, 32)] {
        let succeeded = Emission::succeeded(caller, attempt);
        expect(&mut subject, succeed(attempt), succeeded);
    }
    for (newcomer, attempt, victim) in [(5, 7, 3), (6, 8, 2), (7, 9, 4)] {
        let admitted = Emission::admitted(50, attempt);
        expect(&mut subject, admit_to(newcomer, 50), admitted);
        assert_eq!(partition_phase(&subject, &victim), None);
    }
}

#[test]
fn clean_partitions_leave_before_older_blemished_ones_and_each_tier_leaves_oldest_first() {
    let mut subject = partitions::<u8>(limits(3, 1, 5));
    // Admitted in the order 1 to 5; 1, 3 and 4 fail, once, twice and once.
    let rounds = [
        (1, Verdict::Failure),
        (2, Verdict::Success),
        (3, Verdict::Failure),
        (3, Verdict::Failure),
        (4, Verdict::Failure),
        (5, Verdict::Success),
    ];
    for (attempt, (partition, verdict)) in (0_u64..).zip(rounds) {
        expect(
            &mut subject,
            admit_to(partition, 10),
            Emission::admitted(10, attempt),
        );
        let settled = match (partition, attempt, verdict) {
            (_, _, Verdict::Success) => Emission::succeeded(10, attempt),
            (3, 3, Verdict::Failure) => Emission::failure_recorded(10, attempt, 2),
            (_, _, Verdict::Failure) => Emission::failure_recorded(10, attempt, 1),
        };
        expect(&mut subject, Input::Report { attempt, verdict }, settled);
    }

    // Both clean partitions precede all three blemished ones, and the streak length is no rank.
    for (newcomer, attempt, victim) in [(11, 6, 2), (12, 7, 5), (13, 8, 1), (14, 9, 3), (15, 10, 4)]
    {
        let admitted = Emission::admitted(20, attempt);
        expect(&mut subject, admit_to(newcomer, 20), admitted);
        assert_eq!(partition_phase(&subject, &victim), None);
        assert_eq!(subject.breaker.definition().partitions(), 5);
    }
    // Every newcomer still runs its attempt.
    let refused = Emission::rejected(20, BreakerRejection::PartitionsExhausted);
    expect(&mut subject, admit_to(16, 20), refused);
}

/// Tier decides before age, and age within a tier is the last granted admission: not the order in
/// which partitions settled, opened or finished their cooldown, all of which are reversed here.
#[test]
fn an_abandoned_probe_leaves_last_and_the_oldest_abandoned_probe_first() {
    let mut subject = partitions::<u8>(limits(2, 1, 6));
    let recorded = |attempt| Emission::failure_recorded(10, attempt, 1);
    let mut admit_next = (0_u64..).zip([1, 2, 1, 2, 3, 4, 5, 6]);
    let mut enter = |subject: &mut Partitions<u8>, count| {
        for (attempt, partition) in admit_next.by_ref().take(count) {
            let admitted = Emission::admitted(10, attempt);
            expect(subject, admit_to(partition, 10), admitted);
        }
    };
    // Partitions 1 and 2 are the oldest and abandon their probes.
    enter(&mut subject, 2);
    expect(&mut subject, fail(1), recorded(1));
    expect(&mut subject, fail(0), recorded(0));
    enter(&mut subject, 2);
    expect(&mut subject, fail(3), Emission::opened(10, 3, 0));
    expect(&mut subject, fail(2), Emission::opened(10, 2, 1));
    expect(&mut subject, reset_elapses(0), Emission::silent());
    expect(&mut subject, reset_elapses(1), Emission::silent());
    // Partitions 3 and 4 fail once; partitions 5 and 6 are the newest and clean.
    enter(&mut subject, 4);
    expect(&mut subject, succeed(7), Emission::succeeded(10, 7));
    expect(&mut subject, succeed(6), Emission::succeeded(10, 6));
    expect(&mut subject, fail(5), recorded(5));
    expect(&mut subject, fail(4), recorded(4));

    let mut remaining = BTreeSet::from([1, 2, 3, 4, 5, 6]);
    for ((newcomer, attempt), victim) in (11..).zip(8_u64..).zip([5, 6, 3, 4, 1, 2]) {
        let admitted = Emission::admitted(20, attempt);
        expect(&mut subject, admit_to(newcomer, 20), admitted);
        remaining.remove(&victim);
        let tracked: BTreeSet<u8> = (1..=6)
            .filter(|partition| partition_phase(&subject, partition).is_some())
            .collect();
        assert_eq!(tracked, remaining);
    }
    let refused = Emission::rejected(20, BreakerRejection::PartitionsExhausted);
    expect(&mut subject, admit_to(17, 20), refused);
}

/// The Loop-2 counterexample: four keys fail up to the threshold and never return.
#[test]
fn four_abandoned_probes_cannot_keep_a_thousand_honest_keys_out() {
    let mut clocked = Clocked::new(partitions::<u16>(limits(2, 1, 4)));
    let refused = || Emission::rejected(99, BreakerRejection::PartitionsExhausted);
    for (key, generation) in (0..4_u16).zip(0_u64..) {
        let [first, second] = [2 * generation, 2 * generation + 1];
        clocked.perform(admit_to(key, 10), Emission::admitted(10, first));
        clocked.perform(fail(first), Emission::failure_recorded(10, first, 1));
        clocked.perform(admit_to(key, 10), Emission::admitted(10, second));
        clocked.perform(fail(second), Emission::opened(10, second, generation));
    }
    // Every cooldown still runs, so nobody loses a slot yet.
    for honest in 1_000..2_000 {
        clocked.perform(admit_to(honest, 99), refused());
    }
    let heard = clocked.run_out();
    assert_eq!(heard, []);
    expect_live(&clocked.subject, &[]);
    let phases = [0, 1, 2, 3].map(|key| partition_phase(&clocked.subject, &key));
    let offered = |generation| Some(ObservedPhase::ProbeAvailable { generation });
    assert_eq!(phases, [0, 1, 2, 3].map(offered));

    // Waves of four honest keys run side by side, so the first wave needs all four slots.
    let honest: Vec<(u16, u64)> = (1_000..2_000).zip(8..).collect();
    for wave in honest.chunks(4) {
        for &(key, attempt) in wave {
            clocked.perform(admit_to(key, 20), Emission::admitted(20, attempt));
        }
        let phases = [0, 1, 2, 3].map(|key| partition_phase(&clocked.subject, &key));
        assert_eq!(phases, [None, None, None, None]);
        clocked.perform(admit_to(5_000, 99), refused());
        for &(_, attempt) in wave {
            clocked.perform(succeed(attempt), Emission::succeeded(20, attempt));
        }
    }
}

/// A key that lost its offered probe is a stranger: it starts closed with a complete threshold,
/// the table forgets it entirely, and evidence of its earlier residency says nothing.
#[test]
fn a_key_that_lost_its_abandoned_probe_returns_closed() {
    let key: Arc<str> = Arc::from("tenant");
    let other: Arc<str> = Arc::from("other");
    let mut subject = partitions::<Arc<str>>(limits(2, 1, 1));
    let enter = || admit_to(Arc::clone(&key), 10);
    expect(&mut subject, enter(), Emission::admitted(10, 0));
    expect(&mut subject, fail(0), Emission::failure_recorded(10, 0, 1));
    expect(&mut subject, enter(), Emission::admitted(10, 1));
    expect(&mut subject, fail(1), Emission::opened(10, 1, 0));
    expect(&mut subject, reset_elapses(0), Emission::silent());

    let visit = admit_to(Arc::clone(&other), 20);
    expect(&mut subject, visit, Emission::admitted(20, 2));
    assert_eq!(Arc::strong_count(&key), 1);
    expect(&mut subject, succeed(2), Emission::succeeded(20, 2));

    expect(&mut subject, enter(), Emission::admitted(10, 3));
    let awaiting = partition_phase(&subject, &key);
    for input in [reset_elapses(0), lease_elapses(1), fail(1), succeed(0)] {
        expect(&mut subject, input, Emission::silent());
        assert_eq!(partition_phase(&subject, &key), awaiting);
    }
    expect(&mut subject, fail(3), Emission::failure_recorded(10, 3, 1));
    expect(&mut subject, enter(), Emission::admitted(10, 4));
    expect(&mut subject, fail(4), Emission::opened(10, 4, 1));
}

#[test]
fn keys_that_fail_once_and_never_return_cannot_keep_an_honest_key_out() {
    let mut subject = partitions::<u16>(limits(2, 1, 4));
    // Honest key 0 opens and is awaiting recovery while 256 throwaway keys pass through.
    expect(&mut subject, admit_to(0, 1), Emission::admitted(1, 0));
    expect(&mut subject, fail(0), Emission::failure_recorded(1, 0, 1));
    expect(&mut subject, admit_to(0, 1), Emission::admitted(1, 1));
    expect(&mut subject, fail(1), Emission::opened(1, 1, 0));
    for (throwaway, attempt) in (1_000_u16..1_256).zip(2_u64..) {
        expect(
            &mut subject,
            admit_to(throwaway, 9),
            Emission::admitted(9, attempt),
        );
        expect(
            &mut subject,
            fail(attempt),
            Emission::failure_recorded(9, attempt, 1),
        );
        assert_eq!(
            partition_phase(&subject, &0),
            Some(ObservedPhase::Open { generation: 0 })
        );
    }
    // The three survivors are the latest throwaways, and a second honest key takes the oldest.
    expect(&mut subject, admit_to(7, 70), Emission::admitted(70, 258));
    let tracked = [1_253, 1_254, 1_255].map(|key| partition_phase(&subject, &key));
    let blemished = Some(ObservedPhase::Idle { failures: 1 });
    assert_eq!(tracked, [None, blemished.clone(), blemished]);

    // A key that returns after losing its slot starts a new streak.
    expect(&mut subject, admit_to(1_000, 9), Emission::admitted(9, 259));
    expect(
        &mut subject,
        fail(259),
        Emission::failure_recorded(9, 259, 1),
    );
}

#[test]
fn identities_of_an_evicted_residency_are_inert_and_never_reissued() {
    let mut subject = partitions::<u8>(limits(1, 1, 1));
    expect(&mut subject, admit_to(1, 10), Emission::admitted(10, 0));
    expect(&mut subject, fail(0), Emission::opened(10, 0, 0));
    expect(&mut subject, reset_elapses(0), Emission::silent());
    expect(
        &mut subject,
        admit_to(1, 11),
        Emission::probe_admitted(11, 1),
    );
    expect(&mut subject, succeed(1), Emission::succeeded(11, 1));

    // Partition 2 evicts partition 1, which then returns and opens again.
    expect(&mut subject, admit_to(2, 20), Emission::admitted(20, 2));
    expect(&mut subject, succeed(2), Emission::succeeded(20, 2));
    expect(&mut subject, admit_to(1, 12), Emission::admitted(12, 3));
    let awaiting = partition_phase(&subject, &1);
    let historical = [
        succeed(0),
        fail(1),
        succeed(2),
        lease_elapses(0),
        lease_elapses(1),
        lease_elapses(2),
        reset_elapses(0),
    ];
    for input in historical.clone() {
        expect(&mut subject, input, Emission::silent());
        assert_eq!(partition_phase(&subject, &1), awaiting);
        assert_eq!(partition_phase(&subject, &2), None);
    }
    expect_unissued(&mut subject, 4, Verdict::Success);

    expect(&mut subject, fail(3), Emission::opened(12, 3, 1));
    for input in historical {
        expect(&mut subject, input, Emission::silent());
        assert_eq!(
            partition_phase(&subject, &1),
            Some(ObservedPhase::Open { generation: 1 })
        );
    }
}

#[test]
fn settled_partitions_retain_no_keys_and_evicted_partitions_retain_none_at_all() {
    let key: Arc<str> = Arc::from("tenant");
    let mut subject = partitions::<Arc<str>>(limits(1, 2, 1));
    let mut retained = Vec::new();
    for cycle in 0..32_u64 {
        let first = 3 * cycle;
        let enter = || admit_to(Arc::clone(&key), 10);
        expect(&mut subject, enter(), Emission::admitted(10, first));
        expect(&mut subject, enter(), Emission::admitted(10, first + 1));
        expect(
            &mut subject,
            fail(first),
            Emission::opened(10, first, cycle),
        );
        expect(&mut subject, reset_elapses(cycle), Emission::silent());
        expect(
            &mut subject,
            enter(),
            Emission::probe_admitted(10, first + 2),
        );
        expect(
            &mut subject,
            succeed(first + 2),
            Emission::succeeded(10, first + 2),
        );
        expect(
            &mut subject,
            lease_elapses(first + 1),
            Emission::drained_failed(10, first + 1),
        );
        retained.push(Arc::strong_count(&key));
    }
    // This test holds one key and the table holds the other.
    assert_eq!(retained, vec![2; 32]);

    let other: Arc<str> = Arc::from("other");
    expect(
        &mut subject,
        admit_to(other, 20),
        Emission::admitted(20, 96),
    );
    assert_eq!(Arc::strong_count(&key), 1);
}

// ---------------------------------------------------------------------------------------------
// Timer requests under the documented replacement law
// ---------------------------------------------------------------------------------------------

/// The actor's clock service for named timers.
///
/// `behavior_actors` documents that "explicit named requests share an actor-wide replacement
/// namespace": arming a `TimerId` replaces whatever that name had armed, whatever its generation.
#[derive(Default)]
struct NamedTimers {
    now: Duration,
    armed: BTreeMap<u64, (Duration, u64)>,
    /// Evidence that has left the clock but has not reached the breaker.
    mailbox: VecDeque<(u64, u64)>,
}

impl NamedTimers {
    fn arm(&mut self, emission: &Emission) {
        for request in emission.resets.iter().chain(&emission.leases) {
            let armed = (self.now + request.after, request.generation.0);
            self.armed.insert(request.id.0, armed);
        }
    }

    /// Advance the clock to the earliest armed deadline and post its evidence.
    fn fire(&mut self) {
        let earliest = self
            .armed
            .iter()
            .min_by_key(|(_, (deadline, _))| *deadline)
            .map(|(&name, &(deadline, generation))| (name, deadline, generation));
        if let Some((name, deadline, generation)) = earliest {
            self.armed.remove(&name);
            self.now = self.now.max(deadline);
            self.mailbox.push_back((name, generation));
        }
    }
}

/// A breaker whose emitted timer requests are really scheduled.
struct Clocked<S> {
    subject: Audited<S>,
    timers: NamedTimers,
}

impl<S: Subject> Clocked<S> {
    fn new(subject: Audited<S>) -> Self {
        Self {
            subject,
            timers: NamedTimers::default(),
        }
    }

    /// Perform one input, schedule what it requests, and require that no live timer was erased.
    fn turn(&mut self, input: Input<S::Target>) -> Result<Emission, BreakerError> {
        let emission = self.subject.turn(input)?;
        self.timers.arm(&emission);
        self.timers.now += Duration::from_millis(1);
        for (&generation, name) in &self.subject.custody.live {
            let armed = self.timers.armed.get(&name.0);
            let scheduled = armed
                .map(|(_, generation)| (name.0, *generation))
                .into_iter()
                .chain(self.timers.mailbox.iter().copied())
                .find(|evidence| *evidence == (name.0, generation));
            assert_eq!(scheduled, Some((name.0, generation)), "timer was erased");
        }
        Ok(emission)
    }

    #[track_caller]
    fn perform(&mut self, input: Input<S::Target>, expected: Emission) {
        let emitted = self.turn(input);
        assert_eq!(emitted, Ok(self.subject.custody.renamed(expected)));
    }

    /// Hand the oldest posted evidence to the breaker.
    fn deliver(&mut self) -> Vec<(MailAddr, BreakerOutcome)> {
        let Some((name, generation)) = self.timers.mailbox.pop_front() else {
            return Vec::new();
        };
        self.turn(elapses_under(TimerId(name), generation))
            .expect("timers are never refused")
            .replies
    }

    /// Deliver every armed timer and collect what the callers hear.
    fn run_out(&mut self) -> Vec<(MailAddr, BreakerOutcome)> {
        let mut heard = Vec::new();
        while !(self.timers.armed.is_empty() && self.timers.mailbox.is_empty()) {
            self.timers.fire();
            heard.extend(self.deliver());
        }
        heard
    }
}

fn recorded(caller: u64, attempt: u64, failures: u32) -> (MailAddr, BreakerOutcome) {
    let outcome = BreakerOutcome::FailureRecorded {
        attempt: BreakerAttempt(attempt),
        consecutive_failures: failures,
    };
    (MailAddr(caller), outcome)
}

/// Control: with one attempt at a time a single timer name suffices.
#[test]
fn a_single_flight_circuit_recovers_from_a_vanished_caller() {
    let mut clocked = Clocked::new(circuit(1, 1));
    clocked.perform(admit(10), Emission::admitted(10, 0));
    let heard = clocked.run_out();
    let opened = BreakerOutcome::Opened {
        attempt: BreakerAttempt(0),
        generation: TimerGeneration(0),
    };
    assert_eq!(heard, [(MailAddr(10), opened)]);
    assert_eq!(
        circuit_phase(&clocked.subject),
        ObservedPhase::ProbeAvailable { generation: 0 }
    );
}

/// "A caller that vanishes cannot keep a slot occupied", so each concurrent lease must elapse.
#[test]
fn every_concurrent_lease_elapses_when_its_caller_vanishes() {
    let mut clocked = Clocked::new(circuit(3, 2));
    clocked.perform(admit(10), Emission::admitted(10, 0));
    clocked.perform(admit(11), Emission::admitted(11, 1));
    let heard = clocked.run_out();
    assert_eq!(heard, [recorded(10, 0, 1), recorded(11, 1, 2)]);
    assert_eq!(
        circuit_phase(&clocked.subject),
        ObservedPhase::Idle { failures: 2 }
    );
}

/// Opening a circuit must not disarm the lease that bounds a pre-open sibling.
#[test]
fn a_pre_open_lease_elapses_after_a_sibling_opens_the_circuit() {
    let mut clocked = Clocked::new(circuit(1, 2));
    clocked.perform(admit(10), Emission::admitted(10, 0));
    clocked.perform(admit(11), Emission::admitted(11, 1));
    clocked.perform(fail(0), Emission::opened(10, 0, 0));
    let heard = clocked.run_out();
    let drained = BreakerOutcome::DrainedFailed {
        attempt: BreakerAttempt(1),
    };
    assert_eq!(heard, [(MailAddr(11), drained)]);
}

/// An admission on one partition must not disarm the reset that recovers another.
#[test]
fn an_open_partition_offers_its_probe_while_other_partitions_admit() {
    let mut clocked = Clocked::new(partitions::<u8>(limits(1, 1, 2)));
    clocked.perform(admit_to(1, 10), Emission::admitted(10, 0));
    clocked.perform(fail(0), Emission::opened(10, 0, 0));
    clocked.perform(admit_to(2, 20), Emission::admitted(20, 1));
    clocked.perform(succeed(1), Emission::succeeded(20, 1));
    let heard = clocked.run_out();
    assert_eq!(heard, []);
    assert_eq!(
        partition_phase(&clocked.subject, &1),
        Some(ObservedPhase::ProbeAvailable { generation: 0 })
    );
}

/// Even single-flight partitions run concurrently with each other.
#[test]
fn abandoned_attempts_of_separate_partitions_each_expire() {
    let mut clocked = Clocked::new(partitions::<u8>(limits(2, 1, 2)));
    clocked.perform(admit_to(1, 10), Emission::admitted(10, 0));
    clocked.perform(admit_to(2, 20), Emission::admitted(20, 1));
    let heard = clocked.run_out();
    assert_eq!(heard, [recorded(10, 0, 1), recorded(20, 1, 1)]);
}

#[derive(Clone, Copy, Debug)]
enum ClockMove {
    Admit(u8),
    Report(AttemptPick, Verdict),
    /// The next deadline passes and its evidence waits in the mailbox.
    Fire,
    /// The oldest waiting evidence reaches the breaker, which may have moved on meanwhile.
    Deliver,
}

fn clock_moves() -> impl Strategy<Value = Vec<ClockMove>> {
    let verdicts = prop_oneof![1 => Just(Verdict::Success), 1 => Just(Verdict::Failure)];
    let chosen = prop_oneof![
        6 => ADDRESSED.prop_map(ClockMove::Admit),
        4 => (attempt_picks(), verdicts)
            .prop_map(|(pick, verdict)| ClockMove::Report(pick, verdict)),
        3 => Just(ClockMove::Fire),
        3 => Just(ClockMove::Deliver),
    ];
    proptest::collection::vec(chosen, 80)
}

/// Run a clocked breaker through `sequence` and then to rest. Every caller must have heard its
/// terminal outcome and every name must be vacant again.
fn run_clocked<S: Subject>(
    clocked: &mut Clocked<S>,
    sequence: Vec<ClockMove>,
    target: impl Fn(u8) -> S::Target,
) {
    for (caller, chosen) in (1_000_u64..).zip(sequence) {
        match chosen {
            ClockMove::Admit(partition) => {
                let admission = clocked.turn(admit_to(target(partition), caller));
                assert!(admission.is_ok());
            }
            ClockMove::Report(pick, verdict) => {
                let attempt = clocked.subject.custody.attempt(pick);
                let issued = clocked.subject.custody.issued;
                let reported = clocked.turn(Input::Report { attempt, verdict });
                assert_eq!(reported.is_ok(), attempt < issued);
            }
            ClockMove::Fire => clocked.timers.fire(),
            ClockMove::Deliver => {
                clocked.deliver();
            }
        }
    }
    clocked.run_out();
    assert_eq!(clocked.subject.custody.held, BTreeMap::new());
    assert_eq!(clocked.subject.custody.live, BTreeMap::new());
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn generated_clocked_circuits_erase_no_live_timer_and_abandon_no_caller(
        threshold in 1_u32..=3,
        max_in_flight in 1_usize..=5,
        base in bases(),
        sequence in clock_moves(),
    ) {
        let limits = limits(threshold, max_in_flight, 1).based_at(base);
        let mut clocked = Clocked::new(circuit_within(limits));
        run_clocked(&mut clocked, sequence, |_| SoleCircuit);
        let stage = circuit_phase(&clocked.subject).stage();
        prop_assert!(matches!(
            stage,
            Stage::Healthy | Stage::Suspect | Stage::ProbeAvailable
        ));
        // At rest every name is vacant, so the next caller is served whatever came before.
        let issued = clocked.subject.custody.issued;
        let served = clocked.turn(admit(1));
        prop_assert!(served.is_ok());
        prop_assert_eq!(clocked.subject.custody.issued, issued + 1);
    }

    #[test]
    fn generated_clocked_partitions_erase_no_live_timer_and_abandon_no_caller(
        threshold in 1_u32..=3,
        max_in_flight in 1_usize..=3,
        max_partitions in 1_usize..=4,
        base in bases(),
        sequence in clock_moves(),
    ) {
        let limits = limits(threshold, max_in_flight, max_partitions).based_at(base);
        let mut clocked = Clocked::new(partitions::<u8>(limits));
        run_clocked(&mut clocked, sequence, |partition| partition);
        let resting = ADDRESSED.filter_map(|key| partition_phase(&clocked.subject, &key));
        for phase in resting {
            prop_assert!(matches!(
                phase.stage(),
                Stage::Healthy | Stage::Suspect | Stage::ProbeAvailable
            ));
        }
        // At rest nothing is protected: strangers enter until slots or names run out.
        let issued = clocked.subject.custody.issued;
        let slots = limits.max_partitions as u64;
        let granted = (slots - 1).min(u64::MAX - base.0) + 1;
        for (stranger, attempt) in (100_u8..).zip(issued..issued + granted) {
            let admitted = Emission::admitted(1, attempt);
            clocked.perform(admit_to(stranger, 1), admitted);
        }
        let refusal = match clocked.subject.custody.vacant() {
            Some(_) => BreakerRejection::PartitionsExhausted,
            None => BreakerRejection::TimerIdsExhausted,
        };
        clocked.perform(admit_to(255, 1), Emission::rejected(1, refusal));
    }
}

// ---------------------------------------------------------------------------------------------
// Confusion of simultaneously live timers
// ---------------------------------------------------------------------------------------------

/// Which live timers a scenario must hold, as `(generation, name)` pairs.
#[track_caller]
fn expect_live<S>(subject: &Audited<S>, expected: &[(u64, u64)]) {
    let live: Vec<(u64, u64)> = subject
        .custody
        .live
        .iter()
        .map(|(&generation, name)| (generation, name.0))
        .collect();
    assert_eq!(live, expected);
}

/// Deliver every live generation under every other live name, twice, and require silence.
#[track_caller]
fn expect_confusions_inert<S: Subject>(subject: &mut Audited<S>, count: usize) {
    let live = subject.custody.live.clone();
    for _ in 0..2 {
        let confusions = subject.custody.confusions();
        assert_eq!(confusions.len(), count);
        for input in confusions {
            expect(subject, input, Emission::silent());
        }
    }
    assert_eq!(subject.custody.live, live);
}

#[test]
fn two_leases_never_answer_to_each_others_names() {
    let mut subject = circuit(3, 2);
    expect_under(&mut subject, admit(10), Emission::admitted(10, 0), 41);
    expect_under(&mut subject, admit(11), Emission::admitted(11, 1), 42);
    expect_live(&subject, &[(LEASE_FLOOR, 41), (LEASE_FLOOR + 1, 42)]);
    let before = circuit_phase(&subject);
    // Each of two generations meets the other's name and the vacant 43.
    expect_confusions_inert(&mut subject, 4);
    assert_eq!(circuit_phase(&subject), before);

    // Both leases still elapse, and both names return.
    let lease = |attempt, name| elapses_under(TimerId(name), LEASE_FLOOR + attempt);
    let second = Emission::failure_recorded(11, 1, 1);
    expect(&mut subject, lease(1, 42), second);
    let first = Emission::failure_recorded(10, 0, 2);
    expect(&mut subject, lease(0, 41), first);
    expect_under(&mut subject, admit(12), Emission::admitted(12, 2), 41);
    expect_under(&mut subject, admit(13), Emission::admitted(13, 3), 42);
}

#[test]
fn two_open_partitions_never_answer_to_each_others_names() {
    let mut subject = partitions::<u8>(limits(1, 1, 3));
    expect_under(&mut subject, admit_to(1, 10), Emission::admitted(10, 0), 41);
    expect_under(&mut subject, admit_to(2, 20), Emission::admitted(20, 1), 42);
    expect_under(&mut subject, fail(1), Emission::opened(20, 1, 0), 42);
    expect_under(&mut subject, fail(0), Emission::opened(10, 0, 1), 41);
    expect_live(&subject, &[(0, 42), (1, 41)]);
    let phases = |subject: &Partitions<u8>| [1, 2].map(|key| partition_phase(subject, &key));
    let open = |generation| Some(ObservedPhase::Open { generation });
    let ready = |generation| Some(ObservedPhase::ProbeAvailable { generation });
    expect_confusions_inert(&mut subject, 4);
    let observed = phases(&subject);
    assert_eq!(observed, [open(1), open(0)]);

    // Each reset recovers its own partition only.
    let exact = elapses_under(TimerId(41), 1);
    expect(&mut subject, exact, Emission::silent());
    let observed = phases(&subject);
    assert_eq!(observed, [ready(1), open(0)]);
    // The name that just became vacant belongs to nobody, so it cannot recover partition 2.
    let vacated = elapses_under(TimerId(41), 0);
    expect(&mut subject, vacated, Emission::silent());
    let observed = phases(&subject);
    assert_eq!(observed, [ready(1), open(0)]);
    let exact = elapses_under(TimerId(42), 0);
    expect(&mut subject, exact, Emission::silent());
    let observed = phases(&subject);
    assert_eq!(observed, [ready(1), ready(0)]);
    expect_live(&subject, &[]);
    expect_under(&mut subject, admit_to(3, 30), Emission::admitted(30, 2), 41);
}

#[test]
fn a_lease_and_an_open_reset_never_answer_to_each_others_names() {
    // Within one circuit the lease belongs to a pre-open attempt.
    let mut sole = circuit(1, 2);
    expect_under(&mut sole, admit(10), Emission::admitted(10, 0), 41);
    expect_under(&mut sole, admit(11), Emission::admitted(11, 1), 42);
    expect_under(&mut sole, fail(1), Emission::opened(11, 1, 0), 42);
    expect_live(&sole, &[(0, 42), (LEASE_FLOOR, 41)]);
    expect_confusions_inert(&mut sole, 4);
    assert_eq!(circuit_phase(&sole), ObservedPhase::Open { generation: 0 });
    let lease = elapses_under(TimerId(41), LEASE_FLOOR);
    expect(&mut sole, lease, Emission::drained_failed(10, 0));
    let reset = elapses_under(TimerId(42), 0);
    expect(&mut sole, reset, Emission::silent());
    expect_under(&mut sole, admit(12), Emission::probe_admitted(12, 2), 41);

    // Across partitions the lease is a probe's and the reset is a neighbour's.
    let mut table = partitions::<u8>(limits(1, 1, 2));
    expect_under(&mut table, admit_to(1, 10), Emission::admitted(10, 0), 41);
    expect_under(&mut table, fail(0), Emission::opened(10, 0, 0), 41);
    expect_under(&mut table, admit_to(2, 20), Emission::admitted(20, 1), 42);
    expect_under(&mut table, fail(1), Emission::opened(20, 1, 1), 42);
    expect(&mut table, reset_elapses(0), Emission::silent());
    let probe = Emission::probe_admitted(11, 2);
    expect_under(&mut table, admit_to(1, 11), probe, 41);
    expect_live(&table, &[(1, 42), (LEASE_FLOOR + 2, 41)]);
    expect_confusions_inert(&mut table, 4);
    let lease = elapses_under(TimerId(41), LEASE_FLOOR + 2);
    expect_under(&mut table, lease, Emission::opened(11, 2, 2), 41);
    assert_eq!(
        partition_phase(&table, &2),
        Some(ObservedPhase::Open { generation: 1 })
    );
}

/// Evidence may leave the clock before a completion and arrive after its name was reissued.
#[test]
fn evidence_overtaken_in_the_mailbox_cannot_settle_the_next_holder_of_its_name() {
    let mut clocked = Clocked::new(circuit(1, 1));
    clocked.perform(admit(10), Emission::admitted(10, 0));
    clocked.timers.fire();
    clocked.perform(succeed(0), Emission::succeeded(10, 0));
    clocked.perform(admit(11), Emission::admitted(11, 1));
    expect_live(&clocked.subject, &[(LEASE_FLOOR + 1, 41)]);
    let heard = clocked.deliver();
    assert_eq!(heard, []);
    expect_live(&clocked.subject, &[(LEASE_FLOOR + 1, 41)]);

    // The same race once more, with the name passing from the lease to a reset.
    clocked.timers.fire();
    clocked.perform(fail(1), Emission::opened(11, 1, 0));
    let heard = clocked.deliver();
    assert_eq!(heard, []);
    expect_live(&clocked.subject, &[(0, 41)]);
    let heard = clocked.run_out();
    assert_eq!(heard, []);
    assert_eq!(
        circuit_phase(&clocked.subject),
        ObservedPhase::ProbeAvailable { generation: 0 }
    );
}

// ---------------------------------------------------------------------------------------------
// Reuse of timer names
// ---------------------------------------------------------------------------------------------

/// Each literal name was derived by hand from the lowest-unoccupied law.
#[test]
fn names_return_in_order_through_draining_probing_and_reopening() {
    let mut subject = circuit(1, 3);
    expect_under(&mut subject, admit(10), Emission::admitted(10, 0), 41);
    expect_under(&mut subject, admit(11), Emission::admitted(11, 1), 42);
    expect_under(&mut subject, admit(12), Emission::admitted(12, 2), 43);

    // The failing attempt hands its own name to the reset, then to the probe, then to the
    // next reset, while attempts 0 and 2 keep theirs.
    expect_under(&mut subject, fail(1), Emission::opened(11, 1, 0), 42);
    expect(&mut subject, reset_elapses(0), Emission::silent());
    expect_under(&mut subject, admit(13), Emission::probe_admitted(13, 3), 42);
    expect_under(&mut subject, fail(3), Emission::opened(13, 3, 1), 42);

    // A lower name vacated by a draining attempt is preferred at the next claim.
    expect(&mut subject, succeed(0), Emission::drained_succeeded(10, 0));
    expect(&mut subject, reset_elapses(1), Emission::silent());
    expect_under(&mut subject, admit(14), Emission::probe_admitted(14, 4), 41);
    expect(&mut subject, succeed(4), Emission::succeeded(14, 4));

    // The new epoch runs beside attempt 2, which drains under 43 across two openings.
    expect_under(&mut subject, admit(15), Emission::admitted(15, 5), 41);
    expect_under(&mut subject, admit(16), Emission::admitted(16, 6), 42);
    expect_under(&mut subject, admit(17), Emission::admitted(17, 7), 44);
    let drained = Emission::drained_failed(12, 2);
    expect(&mut subject, lease_elapses(2), drained);
    expect_under(
        &mut subject,
        lease_elapses(7),
        Emission::opened(17, 7, 2),
        43,
    );
    expect_live(
        &subject,
        &[(2, 43), (LEASE_FLOOR + 5, 41), (LEASE_FLOOR + 6, 42)],
    );

    // Everything comes to rest and the base is claimed again.
    expect(&mut subject, fail(6), Emission::drained_failed(16, 6));
    expect(&mut subject, succeed(5), Emission::drained_succeeded(15, 5));
    expect(&mut subject, reset_elapses(2), Emission::silent());
    expect_live(&subject, &[]);
    expect_under(&mut subject, admit(18), Emission::probe_admitted(18, 8), 41);
    expect(&mut subject, succeed(8), Emission::succeeded(18, 8));
    expect_under(&mut subject, admit(19), Emission::admitted(19, 9), 41);
}

/// Every way a name can be given back, repeated over evicted and recreated partitions.
#[test]
fn no_name_leaks_over_many_cycles_of_eviction_and_recovery() {
    let mut subject = partitions::<u64>(limits(1, 2, 2));
    for cycle in 0..64_u64 {
        let [a, b, c, d, e] = [0, 1, 2, 3, 4].map(|offset| 5 * cycle + offset);
        let (opening, reopening) = (2 * cycle, 2 * cycle + 1);
        // Two fresh keys per cycle, so each cycle evicts the two before it.
        let (left, right) = (2 * cycle, 2 * cycle + 1);
        expect_under(
            &mut subject,
            admit_to(left, 1),
            Emission::admitted(1, a),
            41,
        );
        expect_under(
            &mut subject,
            admit_to(left, 2),
            Emission::admitted(2, b),
            42,
        );
        expect_under(
            &mut subject,
            admit_to(right, 3),
            Emission::admitted(3, c),
            43,
        );
        expect_under(
            &mut subject,
            lease_elapses(a),
            Emission::opened(1, a, opening),
            41,
        );
        expect(&mut subject, succeed(c), Emission::succeeded(3, c));
        expect(&mut subject, reset_elapses(opening), Emission::silent());
        let probe = Emission::probe_admitted(4, d);
        expect_under(&mut subject, admit_to(left, 4), probe, 41);
        let reopened = Emission::opened(4, d, reopening);
        expect_under(&mut subject, fail(d), reopened, 41);
        let drained = Emission::drained_failed(2, b);
        expect(&mut subject, lease_elapses(b), drained);
        expect(&mut subject, reset_elapses(reopening), Emission::silent());
        let probe = Emission::probe_admitted(5, e);
        expect_under(&mut subject, admit_to(left, 5), probe, 41);
        expect(&mut subject, succeed(e), Emission::succeeded(5, e));
        expect_live(&subject, &[]);
        assert_eq!(subject.breaker.definition().partitions(), 2);
    }
}

// ---------------------------------------------------------------------------------------------
// The end of the timer-name domain
// ---------------------------------------------------------------------------------------------

#[test]
fn the_last_timer_name_serves_a_single_flight_circuit_forever() {
    let mut subject = circuit_within(limits(1, 1, 1).based_at(LAST_TIMER));
    for cycle in 0..64_u64 {
        let [first, failing, healing] = [0, 1, 2].map(|offset| 3 * cycle + offset);
        let (opening, reopening) = (2 * cycle, 2 * cycle + 1);
        let last = u64::MAX;
        expect_under(&mut subject, admit(10), Emission::admitted(10, first), last);
        // At capacity the answer is `Busy`: no second name was needed.
        let busy = Emission::rejected(11, BreakerRejection::Busy);
        expect(&mut subject, admit(11), busy);
        let opened = Emission::opened(10, first, opening);
        expect_under(&mut subject, fail(first), opened, last);
        expect(&mut subject, reset_elapses(opening), Emission::silent());
        let probe = Emission::probe_admitted(12, failing);
        expect_under(&mut subject, admit(12), probe, last);
        let reopened = Emission::opened(12, failing, reopening);
        expect_under(&mut subject, lease_elapses(failing), reopened, last);
        expect(&mut subject, reset_elapses(reopening), Emission::silent());
        let probe = Emission::probe_admitted(13, healing);
        expect_under(&mut subject, admit(13), probe, last);
        let succeeded = Emission::succeeded(13, healing);
        expect(&mut subject, succeed(healing), succeeded);
        expect_live(&subject, &[]);
        assert_eq!(circuit_phase(&subject), ObservedPhase::Idle { failures: 0 });
    }
}

/// A circuit alone is short of names only while its own attempts hold them all.
#[test]
fn a_shortage_leaves_a_closed_circuit_running_and_ends_with_its_first_attempt() {
    let endings = [
        (succeed(0), Emission::succeeded(10, 0), 0),
        (fail(0), Emission::failure_recorded(10, 0, 1), 1),
        (lease_elapses(0), Emission::failure_recorded(10, 0, 1), 1),
    ];
    for (ending, settled, failures) in endings {
        let mut subject = circuit_within(limits(2, 2, 1).based_at(LAST_TIMER));
        let admitted = Emission::admitted(10, 0);
        expect_under(&mut subject, admit(10), admitted, u64::MAX);
        let before = circuit_phase(&subject);
        let short = Emission::rejected(11, BreakerRejection::TimerIdsExhausted);
        for _ in 0..64 {
            expect(&mut subject, admit(11), short.clone());
            assert_eq!(circuit_phase(&subject), before);
        }
        expect_live(&subject, &[(LEASE_FLOOR, u64::MAX)]);
        // The refused requests consumed no attempt.
        expect_unissued(&mut subject, 1, Verdict::Success);
        let wrapped = [0, 41, u64::MAX - 1].map(|name| elapses_under(TimerId(name), LEASE_FLOOR));
        expect_inert(&mut subject, &wrapped);

        expect(&mut subject, ending, settled);
        assert_eq!(circuit_phase(&subject), ObservedPhase::Idle { failures });
        expect_inert(&mut subject, &[succeed(0), fail(0), lease_elapses(0)]);
        let admitted = Emission::admitted(12, 1);
        expect_under(&mut subject, admit(12), admitted, u64::MAX);
    }
}

#[test]
fn two_last_names_serve_two_flights_around_a_draining_attempt() {
    let mut subject = circuit_within(limits(1, 2, 1).based_at(TimerId(u64::MAX - 1)));
    let (low, high) = (u64::MAX - 1, u64::MAX);
    expect_under(&mut subject, admit(10), Emission::admitted(10, 0), low);
    expect_under(&mut subject, admit(11), Emission::admitted(11, 1), high);
    let busy = |caller| Emission::rejected(caller, BreakerRejection::Busy);
    expect(&mut subject, admit(12), busy(12));

    // Opening, recovering and reopening all fit beside the draining attempt.
    expect_under(&mut subject, fail(1), Emission::opened(11, 1, 0), high);
    expect(&mut subject, reset_elapses(0), Emission::silent());
    let probe = Emission::probe_admitted(13, 2);
    expect_under(&mut subject, admit(13), probe, high);
    expect(&mut subject, succeed(2), Emission::succeeded(13, 2));
    expect_under(&mut subject, admit(14), Emission::admitted(14, 3), high);

    // The new epoch has capacity for another attempt, but no name is left for its lease.
    let before = circuit_phase(&subject);
    let short = Emission::rejected(15, BreakerRejection::TimerIdsExhausted);
    expect(&mut subject, admit(15), short);
    assert_eq!(circuit_phase(&subject), before);
    expect_live(&subject, &[(LEASE_FLOOR, low), (LEASE_FLOOR + 3, high)]);

    // The draining attempt gives its name to the very next admission.
    let drained = Emission::drained_failed(10, 0);
    expect(&mut subject, lease_elapses(0), drained);
    expect_under(&mut subject, admit(16), Emission::admitted(16, 4), low);
    expect(&mut subject, admit(17), busy(17));
    expect(&mut subject, succeed(3), Emission::succeeded(14, 3));
    expect_under(&mut subject, admit(18), Emission::admitted(18, 5), high);
}

/// One name serves a table whose partitions stand in every state that can ask for a name.
/// Capacity four is full; capacity five has a slot that a refused stranger must not take.
#[test]
fn a_shortage_changes_no_partition_and_evicts_nobody() {
    let last = u64::MAX;
    let endings = [
        (succeed(4), Emission::succeeded(40, 4)),
        (fail(4), Emission::failure_recorded(40, 4, 1)),
        (lease_elapses(4), Emission::failure_recorded(40, 4, 1)),
    ];
    let clean = Some(ObservedPhase::Idle { failures: 0 });
    for ((ending, settled), (capacity, clean_after_visit)) in endings
        .into_iter()
        .flat_map(|ending| [(ending.clone(), (4, None)), (ending, (5, clean.clone()))])
    {
        let mut subject = partitions::<u16>(limits(2, 2, capacity).based_at(LAST_TIMER));
        let short = |caller| Emission::rejected(caller, BreakerRejection::TimerIdsExhausted);
        // Partition 1 failed once, 2 offers its probe, 3 is clean, and 4 holds the only name.
        for (attempt, partition, verdict) in [
            (0, 1, Verdict::Failure),
            (1, 2, Verdict::Failure),
            (2, 2, Verdict::Failure),
            (3, 3, Verdict::Success),
        ] {
            let admitted = Emission::admitted(10, attempt);
            expect_under(&mut subject, admit_to(partition, 10), admitted, last);
            let settled = subject.turn(Input::Report { attempt, verdict });
            assert!(settled.is_ok());
            // Partition 2 opens with attempt 2 and must give the name back.
            expect(&mut subject, reset_elapses(0), Emission::silent());
        }
        let admitted = Emission::admitted(40, 4);
        expect_under(&mut subject, admit_to(4, 40), admitted, last);

        let running = BTreeMap::from([(4, MailAddr(40))]);
        let before = [
            ObservedPhase::Idle { failures: 1 },
            ObservedPhase::ProbeAvailable { generation: 0 },
            ObservedPhase::Idle { failures: 0 },
            ObservedPhase::Awaiting {
                failures: 0,
                running,
            },
        ]
        .map(Some);
        for stranger in 1_000..2_000 {
            expect(&mut subject, admit_to(stranger, 99), short(99));
            assert_eq!(partition_phase(&subject, &stranger), None);
            for resident in 1..=4 {
                expect(&mut subject, admit_to(resident, 98), short(98));
            }
            let phases = [1, 2, 3, 4].map(|partition| partition_phase(&subject, &partition));
            assert_eq!(phases, before);
            assert_eq!(subject.breaker.definition().partitions(), 4);
        }
        expect_unissued(&mut subject, 5, Verdict::Success);

        // The vacated name serves partition 1 at once, whose streak survived the shortage.
        expect(&mut subject, ending, settled);
        let admitted = Emission::admitted(11, 5);
        expect_under(&mut subject, admit_to(1, 11), admitted, last);
        expect(&mut subject, admit_to(2, 21), short(21));
        expect_under(&mut subject, fail(5), Emission::opened(11, 5, 1), last);
        // A pending reset holds the name as firmly as an attempt does.
        expect(&mut subject, admit_to(2, 21), short(21));
        expect(&mut subject, admit_to(1_000, 99), short(99));
        expect(&mut subject, reset_elapses(1), Emission::silent());
        // The offer of partition 2 survived as well.
        let probe = Emission::probe_admitted(22, 6);
        expect_under(&mut subject, admit_to(2, 22), probe, last);
        expect(&mut subject, succeed(6), Emission::succeeded(22, 6));

        // Clean partition 3 is the oldest of its tier, if a slot is needed at all.
        let admitted = Emission::admitted(30, 7);
        expect_under(&mut subject, admit_to(1_000, 30), admitted, last);
        assert_eq!(partition_phase(&subject, &3), clean_after_visit);
    }
}

/// Partition 1 is refused far more often than its younger equals and still leaves first, in each
/// of the three tiers.
#[test]
fn refusals_for_want_of_a_name_never_promote_a_partition() {
    let resting = [
        (2, Verdict::Success, Stage::Healthy),
        (2, Verdict::Failure, Stage::Suspect),
        (1, Verdict::Failure, Stage::ProbeAvailable),
    ];
    for (threshold, verdict, stage) in resting {
        let mut subject = partitions::<u8>(limits(threshold, 1, 3).based_at(LAST_TIMER));
        for (attempt, partition) in [(0, 1), (1, 2), (2, 3)] {
            let admitted = Emission::admitted(10, attempt);
            expect(&mut subject, admit_to(partition, 10), admitted);
            if partition == 3 {
                for _ in 0..64 {
                    let short = Emission::rejected(11, BreakerRejection::TimerIdsExhausted);
                    expect(&mut subject, admit_to(1, 11), short);
                }
            }
            let settled = subject.turn(Input::Report { attempt, verdict });
            assert!(settled.is_ok());
            // At threshold one this is the cooldown; otherwise the generation was never issued.
            expect(&mut subject, reset_elapses(attempt), Emission::silent());
        }
        expect(&mut subject, admit_to(4, 40), Emission::admitted(40, 3));
        let stages = [1, 2, 3]
            .map(|partition| partition_phase(&subject, &partition).map(|phase| phase.stage()));
        assert_eq!(stages, [None, Some(stage), Some(stage)]);
    }
}

/// Nobody reports anything: the clock alone returns the only name, twice.
#[test]
fn a_shortage_ends_by_the_clock_alone() {
    let mut clocked = Clocked::new(partitions::<u8>(limits(1, 1, 2).based_at(LAST_TIMER)));
    let short = |caller| Emission::rejected(caller, BreakerRejection::TimerIdsExhausted);
    clocked.perform(admit_to(1, 10), Emission::admitted(10, 0));
    clocked.perform(admit_to(2, 20), short(20));
    clocked.timers.fire();
    let opened = BreakerOutcome::Opened {
        attempt: BreakerAttempt(0),
        generation: TimerGeneration(0),
    };
    let heard = clocked.deliver();
    assert_eq!(heard, [(MailAddr(10), opened)]);
    clocked.perform(admit_to(2, 20), short(20));
    clocked.timers.fire();
    let heard = clocked.deliver();
    assert_eq!(heard, []);
    clocked.perform(admit_to(2, 20), Emission::admitted(20, 1));
    clocked.perform(succeed(1), Emission::succeeded(20, 1));
    clocked.perform(admit_to(1, 11), Emission::probe_admitted(11, 2));
}
