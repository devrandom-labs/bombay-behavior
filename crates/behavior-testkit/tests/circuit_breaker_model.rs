use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU32, NonZeroUsize};
use std::time::Duration;

use behavior_actors::{
    Activate as _, BreakerAttempt, BreakerCompletion, BreakerError, BreakerMessage, BreakerOutcome,
    BreakerPhase, BreakerRejection, CircuitBreaker, ClosedPhase, PartitionedBreakerMessage,
    PartitionedCircuitBreaker, ProbePhase, ReceiveTimeout, ScheduleAfter, StopOnShutdown,
    TimerElapsed, TimerGeneration, TimerId,
};
use behavior_core::{Actions, MailAddr, Protocol, Recipient, Step};
use proptest::prelude::*;

const BASE_TIMER: u64 = 8;
const FIRST_LEASE_GENERATION: u64 = 1_u64 << 63;

struct Reply;

impl Protocol for Reply {
    type Addr = MailAddr;
    type Msg = BreakerOutcome;
}

#[derive(Clone, Copy, Debug)]
enum CompletionKind {
    Success,
    Failure,
}

#[derive(Clone, Copy, Debug)]
enum Instruction {
    Admit(u8),
    CompleteActive { slot: usize, kind: CompletionKind },
    CompleteDraining { slot: usize, kind: CompletionKind },
    CompleteSettled(CompletionKind),
    CompleteForeign(CompletionKind),
    ExpireActiveLease(usize),
    ExpireDrainingLease(usize),
    ElapsedCurrentReset,
    ElapsedPreviousReset,
    ElapsedStaleReset,
    ElapsedForeignTimer,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum CircuitStage {
    Free {
        failures: u32,
    },
    Running {
        failures: u32,
        active: BTreeMap<BreakerAttempt, (MailAddr, TimerId)>,
    },
    Cooling {
        generation: TimerGeneration,
        timer_id: TimerId,
    },
    TrialAvailable {
        generation: TimerGeneration,
    },
    TrialRunning {
        generation: TimerGeneration,
        attempt: BreakerAttempt,
        owner: MailAddr,
        timer_id: TimerId,
    },
    Exhausted,
}

#[derive(Clone, Copy, Debug)]
enum CircuitInput {
    Admit(MailAddr),
    Complete(BreakerCompletion),
    Elapsed(TimerElapsed),
}

#[derive(Debug, PartialEq, Eq)]
struct CircuitEffects {
    replies: Vec<(MailAddr, BreakerOutcome)>,
    schedules: Vec<ScheduleAfter>,
    leases: Vec<ScheduleAfter>,
}

impl CircuitEffects {
    fn empty() -> Self {
        Self {
            replies: Vec::new(),
            schedules: Vec::new(),
            leases: Vec::new(),
        }
    }

    fn reply(owner: MailAddr, outcome: BreakerOutcome) -> Self {
        Self {
            replies: vec![(owner, outcome)],
            schedules: Vec::new(),
            leases: Vec::new(),
        }
    }

    fn leased(
        owner: MailAddr,
        timer_id: TimerId,
        attempt: BreakerAttempt,
        outcome: BreakerOutcome,
    ) -> Self {
        Self {
            replies: vec![(owner, outcome)],
            schedules: Vec::new(),
            leases: vec![ScheduleAfter::new(
                timer_id,
                TimerGeneration(FIRST_LEASE_GENERATION + attempt.0),
                Duration::from_millis(500),
            )],
        }
    }
}

struct CircuitOracle {
    threshold: u32,
    max_in_flight: usize,
    stage: CircuitStage,
    draining: BTreeMap<BreakerAttempt, (MailAddr, TimerId)>,
    next_attempt: u64,
    next_reset_generation: u64,
    last_settled: Option<BreakerAttempt>,
}

impl CircuitOracle {
    fn new(threshold: u32, max_in_flight: usize) -> Self {
        Self {
            threshold,
            max_in_flight,
            stage: CircuitStage::Free { failures: 0 },
            draining: BTreeMap::new(),
            next_attempt: 0,
            next_reset_generation: 0,
            last_settled: None,
        }
    }

    /// Independently compute the lowest free `TimerId >= BASE_TIMER` not currently
    /// held by any active attempt, draining attempt, or open reset.
    fn lowest_free_timer(&self) -> TimerId {
        let mut occupied = BTreeSet::new();
        match &self.stage {
            CircuitStage::Running { active, .. } => {
                for &(_, timer_id) in active.values() {
                    occupied.insert(timer_id.0);
                }
            }
            CircuitStage::Cooling { timer_id, .. }
            | CircuitStage::TrialRunning { timer_id, .. } => {
                occupied.insert(timer_id.0);
            }
            CircuitStage::Free { .. }
            | CircuitStage::TrialAvailable { .. }
            | CircuitStage::Exhausted => {}
        }
        for &(_, timer_id) in self.draining.values() {
            occupied.insert(timer_id.0);
        }
        let raw = (BASE_TIMER..)
            .find(|candidate| !occupied.contains(candidate))
            .expect("test timer space never exhausts");
        TimerId(raw)
    }

    fn active_entry(&self, slot: usize) -> Option<(BreakerAttempt, TimerId)> {
        match &self.stage {
            CircuitStage::Running { active, .. } => {
                let index = slot % active.len();
                active
                    .iter()
                    .nth(index)
                    .map(|(&attempt, &(_, timer_id))| (attempt, timer_id))
            }
            CircuitStage::TrialRunning {
                attempt, timer_id, ..
            } => Some((*attempt, *timer_id)),
            CircuitStage::Free { .. }
            | CircuitStage::Cooling { .. }
            | CircuitStage::TrialAvailable { .. }
            | CircuitStage::Exhausted => None,
        }
    }

    fn draining_entry(&self, slot: usize) -> Option<(BreakerAttempt, TimerId)> {
        if self.draining.is_empty() {
            return None;
        }
        let index = slot % self.draining.len();
        self.draining
            .iter()
            .nth(index)
            .map(|(&attempt, &(_, timer_id))| (attempt, timer_id))
    }

    fn active_lease_timer(&self, attempt: BreakerAttempt) -> Option<TimerId> {
        match &self.stage {
            CircuitStage::Running { active, .. } => {
                if let Some(&(_, timer_id)) = active.get(&attempt) {
                    return Some(timer_id);
                }
            }
            CircuitStage::TrialRunning {
                attempt: current,
                timer_id,
                ..
            } if *current == attempt => {
                return Some(*timer_id);
            }
            _ => {}
        }
        self.draining.get(&attempt).map(|&(_, timer_id)| timer_id)
    }

    fn wrap_completion(attempt: BreakerAttempt, kind: CompletionKind) -> BreakerCompletion {
        match kind {
            CompletionKind::Success => BreakerCompletion::Succeeded { attempt },
            CompletionKind::Failure => BreakerCompletion::Failed { attempt },
        }
    }

    fn instruction(&self, instruction: Instruction) -> CircuitInput {
        match instruction {
            Instruction::Admit(owner) => CircuitInput::Admit(MailAddr(u64::from(owner))),
            Instruction::CompleteActive { slot, kind } => {
                let attempt = self
                    .active_entry(slot)
                    .map_or(BreakerAttempt(999), |(attempt, _)| attempt);
                CircuitInput::Complete(Self::wrap_completion(attempt, kind))
            }
            Instruction::CompleteDraining { slot, kind } => {
                let attempt = self
                    .draining_entry(slot)
                    .map_or(BreakerAttempt(998), |(attempt, _)| attempt);
                CircuitInput::Complete(Self::wrap_completion(attempt, kind))
            }
            Instruction::CompleteSettled(kind) => {
                let attempt = self.last_settled.unwrap_or(BreakerAttempt(997));
                CircuitInput::Complete(Self::wrap_completion(attempt, kind))
            }
            Instruction::CompleteForeign(kind) => {
                CircuitInput::Complete(Self::wrap_completion(BreakerAttempt(999), kind))
            }
            Instruction::ExpireActiveLease(slot) => {
                let (attempt, timer_id) = self
                    .active_entry(slot)
                    .unwrap_or((BreakerAttempt(999), TimerId(BASE_TIMER)));
                CircuitInput::Elapsed(TimerElapsed::new(
                    timer_id,
                    TimerGeneration(FIRST_LEASE_GENERATION + attempt.0),
                ))
            }
            Instruction::ExpireDrainingLease(slot) => {
                let (attempt, timer_id) = self
                    .draining_entry(slot)
                    .unwrap_or((BreakerAttempt(998), TimerId(BASE_TIMER)));
                CircuitInput::Elapsed(TimerElapsed::new(
                    timer_id,
                    TimerGeneration(FIRST_LEASE_GENERATION + attempt.0),
                ))
            }
            Instruction::ElapsedCurrentReset => {
                let (timer_id, generation) = match self.stage {
                    CircuitStage::Cooling {
                        generation,
                        timer_id,
                    } => (timer_id, generation),
                    _ => (TimerId(BASE_TIMER), TimerGeneration(999)),
                };
                CircuitInput::Elapsed(TimerElapsed::new(timer_id, generation))
            }
            Instruction::ElapsedPreviousReset => {
                let generation = TimerGeneration(self.next_reset_generation.saturating_sub(2));
                CircuitInput::Elapsed(TimerElapsed::new(TimerId(BASE_TIMER), generation))
            }
            Instruction::ElapsedStaleReset => {
                let generation = TimerGeneration(self.next_reset_generation + 5);
                CircuitInput::Elapsed(TimerElapsed::new(TimerId(BASE_TIMER), generation))
            }
            Instruction::ElapsedForeignTimer => {
                CircuitInput::Elapsed(TimerElapsed::new(TimerId(99), TimerGeneration(0)))
            }
        }
    }

    fn apply(&mut self, input: CircuitInput) -> Result<CircuitEffects, BreakerCompletion> {
        match input {
            CircuitInput::Admit(owner) => Ok(self.admit(owner)),
            CircuitInput::Complete(completion) => self.complete(completion),
            CircuitInput::Elapsed(elapsed) => Ok(self.elapse(elapsed)),
        }
    }

    fn admit(&mut self, owner: MailAddr) -> CircuitEffects {
        let timer_id = self.lowest_free_timer();
        let attempt = BreakerAttempt(self.next_attempt);
        match &mut self.stage {
            CircuitStage::Free { failures } => {
                if self.next_attempt >= FIRST_LEASE_GENERATION {
                    self.stage = CircuitStage::Exhausted;
                    return CircuitEffects::reply(
                        owner,
                        BreakerOutcome::Rejected(BreakerRejection::Exhausted),
                    );
                }
                let failures = *failures;
                self.next_attempt += 1;
                let mut active = BTreeMap::new();
                active.insert(attempt, (owner, timer_id));
                self.stage = CircuitStage::Running { failures, active };
                CircuitEffects::leased(
                    owner,
                    timer_id,
                    attempt,
                    BreakerOutcome::Admitted { attempt },
                )
            }
            CircuitStage::Running { active, .. } => {
                if active.len() == self.max_in_flight {
                    return CircuitEffects::reply(
                        owner,
                        BreakerOutcome::Rejected(BreakerRejection::Busy),
                    );
                }
                if self.next_attempt >= FIRST_LEASE_GENERATION {
                    self.draining.append(active);
                    self.stage = CircuitStage::Exhausted;
                    return CircuitEffects::reply(
                        owner,
                        BreakerOutcome::Rejected(BreakerRejection::Exhausted),
                    );
                }
                self.next_attempt += 1;
                active.insert(attempt, (owner, timer_id));
                CircuitEffects::leased(
                    owner,
                    timer_id,
                    attempt,
                    BreakerOutcome::Admitted { attempt },
                )
            }
            CircuitStage::TrialAvailable { generation } => {
                if self.next_attempt >= FIRST_LEASE_GENERATION {
                    self.stage = CircuitStage::Exhausted;
                    return CircuitEffects::reply(
                        owner,
                        BreakerOutcome::Rejected(BreakerRejection::Exhausted),
                    );
                }
                let generation = *generation;
                self.next_attempt += 1;
                self.stage = CircuitStage::TrialRunning {
                    generation,
                    attempt,
                    owner,
                    timer_id,
                };
                CircuitEffects::leased(
                    owner,
                    timer_id,
                    attempt,
                    BreakerOutcome::ProbeAdmitted { attempt },
                )
            }
            CircuitStage::Cooling { generation, .. } => CircuitEffects::reply(
                owner,
                BreakerOutcome::Rejected(BreakerRejection::Open {
                    generation: *generation,
                }),
            ),
            CircuitStage::TrialRunning { .. } => {
                CircuitEffects::reply(owner, BreakerOutcome::Rejected(BreakerRejection::Busy))
            }
            CircuitStage::Exhausted => {
                CircuitEffects::reply(owner, BreakerOutcome::Rejected(BreakerRejection::Exhausted))
            }
        }
    }

    fn settle_known(&mut self, completion: BreakerCompletion) -> Option<CircuitEffects> {
        let reported = match completion {
            BreakerCompletion::Succeeded { attempt } | BreakerCompletion::Failed { attempt } => {
                attempt
            }
        };
        if let CircuitStage::Running { failures, active } = &mut self.stage
            && let Some((owner, _)) = active.remove(&reported)
        {
            self.last_settled = Some(reported);
            let prior_failures = *failures;
            let mut remaining = core::mem::take(active);
            return match completion {
                BreakerCompletion::Succeeded { attempt } => {
                    self.stage = if remaining.is_empty() {
                        CircuitStage::Free { failures: 0 }
                    } else {
                        CircuitStage::Running {
                            failures: 0,
                            active: remaining,
                        }
                    };
                    Some(CircuitEffects::reply(
                        owner,
                        BreakerOutcome::Succeeded { attempt },
                    ))
                }
                BreakerCompletion::Failed { attempt } => {
                    let count = prior_failures + 1;
                    if count < self.threshold {
                        self.stage = if remaining.is_empty() {
                            CircuitStage::Free { failures: count }
                        } else {
                            CircuitStage::Running {
                                failures: count,
                                active: remaining,
                            }
                        };
                        return Some(CircuitEffects::reply(
                            owner,
                            BreakerOutcome::FailureRecorded {
                                attempt,
                                consecutive_failures: count,
                            },
                        ));
                    }
                    self.draining.append(&mut remaining);
                    // Temporarily clear stage before scanning `lowest_free_timer()` so the
                    // just-settled attempt's timer_id is eligible for reuse!
                    self.stage = CircuitStage::Free { failures: 0 };
                    if self.next_reset_generation >= FIRST_LEASE_GENERATION {
                        self.stage = CircuitStage::Exhausted;
                        return Some(CircuitEffects::reply(
                            owner,
                            BreakerOutcome::Rejected(BreakerRejection::Exhausted),
                        ));
                    }
                    let reset_timer = self.lowest_free_timer();
                    let generation = TimerGeneration(self.next_reset_generation);
                    self.next_reset_generation += 1;
                    self.stage = CircuitStage::Cooling {
                        generation,
                        timer_id: reset_timer,
                    };
                    Some(CircuitEffects {
                        replies: vec![(
                            owner,
                            BreakerOutcome::Opened {
                                attempt,
                                generation,
                            },
                        )],
                        schedules: vec![ScheduleAfter::new(
                            reset_timer,
                            generation,
                            Duration::from_secs(1),
                        )],
                        leases: Vec::new(),
                    })
                }
            };
        }

        if let CircuitStage::TrialRunning { owner, attempt, .. } = self.stage
            && attempt == reported
        {
            self.last_settled = Some(reported);
            self.stage = CircuitStage::Free { failures: 0 };
            return match completion {
                BreakerCompletion::Succeeded { attempt } => Some(CircuitEffects::reply(
                    owner,
                    BreakerOutcome::Succeeded { attempt },
                )),
                BreakerCompletion::Failed { attempt } => {
                    if self.next_reset_generation >= FIRST_LEASE_GENERATION {
                        self.stage = CircuitStage::Exhausted;
                        return Some(CircuitEffects::reply(
                            owner,
                            BreakerOutcome::Rejected(BreakerRejection::Exhausted),
                        ));
                    }
                    let reset_timer = self.lowest_free_timer();
                    let generation = TimerGeneration(self.next_reset_generation);
                    self.next_reset_generation += 1;
                    self.stage = CircuitStage::Cooling {
                        generation,
                        timer_id: reset_timer,
                    };
                    Some(CircuitEffects {
                        replies: vec![(
                            owner,
                            BreakerOutcome::Opened {
                                attempt,
                                generation,
                            },
                        )],
                        schedules: vec![ScheduleAfter::new(
                            reset_timer,
                            generation,
                            Duration::from_secs(1),
                        )],
                        leases: Vec::new(),
                    })
                }
            };
        }

        if let Some((owner, _)) = self.draining.remove(&reported) {
            self.last_settled = Some(reported);
            let outcome = match completion {
                BreakerCompletion::Succeeded { attempt } => {
                    BreakerOutcome::DrainedSucceeded { attempt }
                }
                BreakerCompletion::Failed { attempt } => BreakerOutcome::DrainedFailed { attempt },
            };
            return Some(CircuitEffects::reply(owner, outcome));
        }

        None
    }

    fn complete(
        &mut self,
        completion: BreakerCompletion,
    ) -> Result<CircuitEffects, BreakerCompletion> {
        if let Some(effects) = self.settle_known(completion) {
            return Ok(effects);
        }
        let attempt = match completion {
            BreakerCompletion::Succeeded { attempt } | BreakerCompletion::Failed { attempt } => {
                attempt
            }
        };
        if attempt.0 < self.next_attempt {
            return Ok(CircuitEffects::empty());
        }
        Err(completion)
    }

    fn elapse(&mut self, elapsed: TimerElapsed) -> CircuitEffects {
        if let Some(ordinal) = elapsed.generation.0.checked_sub(FIRST_LEASE_GENERATION) {
            let attempt = BreakerAttempt(ordinal);
            if self.active_lease_timer(attempt) != Some(elapsed.id) {
                return CircuitEffects::empty();
            }
            return self
                .settle_known(BreakerCompletion::Failed { attempt })
                .unwrap_or_else(CircuitEffects::empty);
        }
        if let CircuitStage::Cooling {
            generation,
            timer_id,
        } = self.stage
            && elapsed.generation == generation
            && elapsed.id == timer_id
        {
            self.stage = CircuitStage::TrialAvailable { generation };
        }
        CircuitEffects::empty()
    }
}

fn assert_stage(actual: &BreakerPhase<Recipient<Reply>>, expected: &CircuitStage) {
    match (actual, expected) {
        (
            BreakerPhase::Closed(ClosedPhase::Idle {
                consecutive_failures,
            }),
            CircuitStage::Free { failures },
        ) => assert_eq!(*consecutive_failures, *failures),
        (
            BreakerPhase::Closed(ClosedPhase::Awaiting {
                consecutive_failures,
                in_flight,
            }),
            CircuitStage::Running { failures, active },
        ) => {
            assert!(!in_flight.is_empty());
            assert_eq!(*consecutive_failures, *failures);
            let actual_entries: BTreeMap<BreakerAttempt, MailAddr> = in_flight
                .iter()
                .map(|(&attempt, route)| (attempt, route.address()))
                .collect();
            let expected_entries: BTreeMap<BreakerAttempt, MailAddr> = active
                .iter()
                .map(|(&attempt, &(owner, _))| (attempt, owner))
                .collect();
            assert_eq!(actual_entries, expected_entries);
        }
        (
            BreakerPhase::Open { generation },
            CircuitStage::Cooling {
                generation: expected_generation,
                ..
            },
        ) => assert_eq!(*generation, *expected_generation),
        (
            BreakerPhase::Probing {
                generation,
                phase: ProbePhase::Available,
            },
            CircuitStage::TrialAvailable {
                generation: expected_generation,
            },
        ) => assert_eq!(*generation, *expected_generation),
        (
            BreakerPhase::Probing {
                generation,
                phase: ProbePhase::Awaiting { attempt, reply_to },
            },
            CircuitStage::TrialRunning {
                generation: expected_generation,
                attempt: expected_attempt,
                owner,
                ..
            },
        ) => {
            assert_eq!(*generation, *expected_generation);
            assert_eq!(*attempt, *expected_attempt);
            assert_eq!(reply_to.address(), *owner);
        }
        (BreakerPhase::Exhausted, CircuitStage::Exhausted) => {}
        _ => panic!("circuit phase differs from its independent expected trace"),
    }
}

fn exercise(threshold: u32, max_in_flight: usize, instructions: Vec<Instruction>) {
    let initialized = CircuitBreaker::<MailAddr, Recipient<Reply>>::new(
        NonZeroU32::new(threshold).expect("positive threshold"),
        Duration::from_secs(1),
        TimerId(BASE_TIMER),
    )
    .expect("positive reset delay")
    .with_attempt_lease(Duration::from_millis(500))
    .expect("positive lease")
    .with_max_in_flight(NonZeroUsize::new(max_in_flight).expect("positive max_in_flight"))
    .initialize()
    .expect("empty initialization succeeds");
    assert!(initialized.actions.sends.replies.is_empty());
    assert!(initialized.actions.sends.schedules.is_empty());
    assert!(initialized.actions.sends.attempt_leases.is_empty());
    assert!(initialized.actions.creates.is_empty());
    assert_eq!(initialized.actions.become_, Step::Continue);
    let mut breaker = initialized.behavior;
    let mut oracle = CircuitOracle::new(threshold, max_in_flight);

    for instruction in instructions {
        let input = oracle.instruction(instruction);
        let expected = oracle.apply(input);
        let actual = match input {
            CircuitInput::Admit(owner) => breaker.receive(
                MailAddr(0),
                BreakerMessage::Admit {
                    reply_to: Recipient::global(owner),
                },
            ),
            CircuitInput::Complete(BreakerCompletion::Succeeded { attempt }) => {
                breaker.receive(MailAddr(0), BreakerMessage::Succeeded { attempt })
            }
            CircuitInput::Complete(BreakerCompletion::Failed { attempt }) => {
                breaker.receive(MailAddr(0), BreakerMessage::Failed { attempt })
            }
            CircuitInput::Elapsed(elapsed) => breaker.on_path(elapsed),
        };
        match (expected, actual) {
            (Ok(expected), Ok(actions)) => {
                let replies = actions
                    .sends
                    .replies
                    .into_iter()
                    .map(|delivery| (delivery.to.address(), delivery.message))
                    .collect::<Vec<_>>();
                assert_eq!(replies, expected.replies);
                assert_eq!(actions.sends.schedules.as_slice(), expected.schedules);
                assert_eq!(actions.sends.attempt_leases.as_slice(), expected.leases);
                assert!(actions.creates.is_empty());
                assert_eq!(actions.become_, Step::Continue);
            }
            (Err(completion), Err(error)) => {
                assert_eq!(error, BreakerError::UnexpectedCompletion(completion));
            }
            _ => panic!("circuit command acceptance differs from the expected trace"),
        }
        assert_stage(breaker.definition().phase(), &oracle.stage);
    }
}

fn instructions() -> impl Strategy<Value = Vec<Instruction>> {
    let completion = prop_oneof![Just(CompletionKind::Success), Just(CompletionKind::Failure)];
    let instruction = prop_oneof![
        5 => (1_u8..8).prop_map(Instruction::Admit),
        3 => (0_usize..4, completion.clone())
            .prop_map(|(slot, kind)| Instruction::CompleteActive { slot, kind }),
        2 => (0_usize..4, completion.clone())
            .prop_map(|(slot, kind)| Instruction::CompleteDraining { slot, kind }),
        1 => completion.clone().prop_map(Instruction::CompleteSettled),
        1 => completion.prop_map(Instruction::CompleteForeign),
        2 => (0_usize..4).prop_map(Instruction::ExpireActiveLease),
        2 => (0_usize..4).prop_map(Instruction::ExpireDrainingLease),
        2 => Just(Instruction::ElapsedCurrentReset),
        2 => Just(Instruction::ElapsedPreviousReset),
        1 => Just(Instruction::ElapsedStaleReset),
        1 => Just(Instruction::ElapsedForeignTimer),
    ];
    proptest::collection::vec(instruction, 1..90)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn generated_circuit_commands_match_multi_flight_draining_and_monotonic_reset_policy(
        threshold in 1_u32..=3,
        max_in_flight in 1_usize..=4,
        trace in instructions(),
    ) {
        exercise(threshold, max_in_flight, trace);
    }
}

#[test]
fn opening_recovering_and_reopening_use_strictly_monotonic_timer_generations() {
    exercise(
        2,
        2,
        vec![
            Instruction::Admit(1),
            Instruction::Admit(2),
            Instruction::CompleteActive {
                slot: 0,
                kind: CompletionKind::Failure,
            },
            Instruction::Admit(3),
            Instruction::CompleteActive {
                slot: 0,
                kind: CompletionKind::Failure,
            },
            Instruction::CompleteDraining {
                slot: 0,
                kind: CompletionKind::Success,
            },
            Instruction::ElapsedCurrentReset,
            Instruction::Admit(4),
            Instruction::CompleteActive {
                slot: 0,
                kind: CompletionKind::Success,
            },
            Instruction::Admit(5),
            Instruction::CompleteActive {
                slot: 0,
                kind: CompletionKind::Failure,
            },
            Instruction::Admit(6),
            Instruction::CompleteActive {
                slot: 0,
                kind: CompletionKind::Failure,
            },
            Instruction::ElapsedPreviousReset,
            Instruction::Admit(7),
            Instruction::ElapsedCurrentReset,
            Instruction::Admit(8),
            Instruction::CompleteActive {
                slot: 0,
                kind: CompletionKind::Success,
            },
        ],
    );
}

#[test]
fn wrapper_orders_compose_over_circuit_breaker_without_dropping_effects() {
    let mut order_one = StopOnShutdown::new(ReceiveTimeout::new(
        CircuitBreaker::<MailAddr, Recipient<Reply>>::new(
            NonZeroU32::MIN,
            Duration::from_secs(1),
            TimerId(BASE_TIMER),
        )
        .unwrap()
        .with_max_in_flight(NonZeroUsize::new(2).unwrap()),
        Duration::from_secs(5),
        |_| Actions::cont(),
    ))
    .initialize()
    .unwrap()
    .behavior;

    let admitted_one = order_one
        .receive(
            MailAddr(1),
            BreakerMessage::Admit {
                reply_to: Recipient::global(MailAddr(11)),
            },
        )
        .unwrap();
    assert_eq!(admitted_one.sends.inner.inner.replies.len(), 1);
    assert_eq!(admitted_one.sends.inner.inner.attempt_leases.len(), 1);

    let mut order_two = ReceiveTimeout::new(
        StopOnShutdown::new(
            CircuitBreaker::<MailAddr, Recipient<Reply>>::new(
                NonZeroU32::MIN,
                Duration::from_secs(1),
                TimerId(BASE_TIMER),
            )
            .unwrap()
            .with_max_in_flight(NonZeroUsize::new(2).unwrap()),
        ),
        Duration::from_secs(5),
        |_| Actions::cont(),
    )
    .initialize()
    .unwrap()
    .behavior;

    let admitted_two = order_two
        .receive(
            MailAddr(2),
            BreakerMessage::Admit {
                reply_to: Recipient::global(MailAddr(12)),
            },
        )
        .unwrap();
    assert_eq!(admitted_two.sends.inner.inner.replies.len(), 1);
    assert_eq!(admitted_two.sends.inner.inner.attempt_leases.len(), 1);

    let mut part_one = StopOnShutdown::new(ReceiveTimeout::new(
        PartitionedCircuitBreaker::<u8, MailAddr, Recipient<Reply>>::new(
            NonZeroU32::MIN,
            Duration::from_secs(1),
            NonZeroUsize::new(4).unwrap(),
            TimerId(BASE_TIMER),
        )
        .unwrap()
        .with_max_in_flight_per_partition(NonZeroUsize::new(2).unwrap()),
        Duration::from_secs(5),
        |_| Actions::cont(),
    ))
    .initialize()
    .unwrap()
    .behavior;
    let part_admitted_one = part_one
        .receive(
            MailAddr(3),
            PartitionedBreakerMessage::Admit {
                partition: 7,
                reply_to: Recipient::global(MailAddr(13)),
            },
        )
        .unwrap();
    assert_eq!(part_admitted_one.sends.inner.inner.replies.len(), 1);
    assert_eq!(part_admitted_one.sends.inner.inner.attempt_leases.len(), 1);

    let mut part_two = ReceiveTimeout::new(
        StopOnShutdown::new(
            PartitionedCircuitBreaker::<u8, MailAddr, Recipient<Reply>>::new(
                NonZeroU32::MIN,
                Duration::from_secs(1),
                NonZeroUsize::new(4).unwrap(),
                TimerId(BASE_TIMER),
            )
            .unwrap()
            .with_max_in_flight_per_partition(NonZeroUsize::new(2).unwrap()),
        ),
        Duration::from_secs(5),
        |_| Actions::cont(),
    )
    .initialize()
    .unwrap()
    .behavior;
    let part_admitted_two = part_two
        .receive(
            MailAddr(4),
            PartitionedBreakerMessage::Admit {
                partition: 7,
                reply_to: Recipient::global(MailAddr(14)),
            },
        )
        .unwrap();
    assert_eq!(part_admitted_two.sends.inner.inner.replies.len(), 1);
    assert_eq!(part_admitted_two.sends.inner.inner.attempt_leases.len(), 1);
}
