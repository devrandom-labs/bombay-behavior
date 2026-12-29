//! Single-flight circuit admission with explicit reset-timer evidence.

use std::{num::NonZeroU32, time::Duration};

#[cfg(test)]
use behavior::Recipient;
use behavior::{
    Actions, Address, Behavior, BehaviorActed, BehaviorBase, EventLayer, InterpreterRequests,
    Never, NoBirths, SendEffects, User,
};
use thiserror::Error;

use crate::{DeliveryRoute, ScheduleAfter, TimedEvent, TimerElapsed, TimerGeneration, TimerId};

/// Identity of one admitted operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BreakerAttempt(pub u64);

/// Time one admitted operation may take before it counts as failed.
///
/// This is an engineering default without an external source.
const STANDARD_ATTEMPT_LEASE: Duration = Duration::from_secs(30);

/// First generation reserved for attempt leases. Resets stay below it.
const FIRST_LEASE_GENERATION: u64 = 1 << 63;

/// Closed-state subphase; only one operation may own the breaker at a time.
pub enum ClosedPhase<Route> {
    /// The breaker may admit one operation.
    Idle { consecutive_failures: u32 },
    /// One admitted operation owns its terminal report capability.
    Awaiting {
        consecutive_failures: u32,
        attempt: BreakerAttempt,
        reply_to: Route,
    },
}

/// Half-open probe subphase.
pub enum ProbePhase<Route> {
    /// Exactly one probe may be admitted.
    Available,
    /// The admitted probe owns its terminal report capability.
    Awaiting {
        attempt: BreakerAttempt,
        reply_to: Route,
    },
}

/// Complete circuit-breaker phase sum.
pub enum BreakerPhase<Route> {
    /// Ordinary admission with a consecutive-failure count.
    Closed(ClosedPhase<Route>),
    /// Admission is denied until matching timer evidence arrives.
    Open { generation: TimerGeneration },
    /// One recovery probe is available or in progress.
    Probing {
        generation: TimerGeneration,
        phase: ProbePhase<Route>,
    },
    /// No fresh attempt or timer generation remains representable.
    Exhausted,
}

/// Typed construction failure.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum BreakerConfigError {
    /// Reset delay must be non-zero.
    #[error("circuit-breaker reset delay must be non-zero")]
    ZeroResetDelay,
    /// A zero lease would fail every operation as it is admitted.
    #[error("circuit-breaker attempt lease must be non-zero")]
    ZeroAttemptLease,
}

/// Why an admission request was declined.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BreakerRejection {
    /// A previously admitted operation has not reported a result.
    Busy,
    /// The breaker is open.
    Open { generation: TimerGeneration },
    /// Numeric freshness is exhausted.
    Exhausted,
}

/// Facts emitted to the recipient supplied with an admission request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BreakerOutcome {
    /// The caller may begin this uniquely identified operation while the
    /// circuit is closed.
    Admitted { attempt: BreakerAttempt },
    /// The caller's request is the single half-open recovery probe: a later
    /// [`BreakerOutcome::Succeeded`] closes the circuit, while a failed
    /// completion reopens it with a fresh timer generation.
    ProbeAdmitted { attempt: BreakerAttempt },
    /// A request was not admitted.
    Rejected(BreakerRejection),
    /// The admitted operation succeeded and closed the circuit.
    Succeeded { attempt: BreakerAttempt },
    /// Failure was recorded while the circuit remained closed. An operation
    /// that outlives its lease fails as well, here and in [`Self::Opened`].
    FailureRecorded {
        attempt: BreakerAttempt,
        consecutive_failures: u32,
    },
    /// Failure reached the threshold and opened the circuit.
    Opened {
        attempt: BreakerAttempt,
        generation: TimerGeneration,
    },
}

/// Complete terminal fact submitted for one admitted operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BreakerCompletion {
    Succeeded { attempt: BreakerAttempt },
    Failed { attempt: BreakerAttempt },
}

impl BreakerCompletion {
    const fn attempt(self) -> BreakerAttempt {
        match self {
            Self::Succeeded { attempt } | Self::Failed { attempt } => attempt,
        }
    }
}

/// Typed transition failure that retains an unowned completion command.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum BreakerError {
    /// The completion names an attempt this breaker never admitted.
    #[error("completion does not belong to any admitted operation")]
    UnexpectedCompletion(BreakerCompletion),
}

/// Closed user-command protocol.
pub enum BreakerMessage<Route> {
    /// Request one operation admission.
    Admit { reply_to: Route },
    /// Report successful completion of an admitted operation.
    Succeeded { attempt: BreakerAttempt },
    /// Report failed completion of an admitted operation.
    Failed { attempt: BreakerAttempt },
}

/// Named output lanes for circuit facts, reset scheduling and attempt leases.
#[derive(behavior_macros::Sends)]
pub struct BreakerSends<ReplySends, Schedules> {
    /// Admission and completion facts.
    pub replies: ReplySends,
    /// Relative reset requests interpreted by Bombay Timers.
    pub schedules: Schedules,
    /// One relative lease request for each admitted operation. It carries the
    /// breaker's timer identity with a generation that no reset and no other
    /// lease uses.
    pub attempt_leases: Schedules,
}

type BreakerEvent<A, Route> = TimedEvent<User<A, BreakerMessage<Route>>>;
type BreakerActions<A, ReplySends> =
    Actions<A, Never, BreakerSends<ReplySends, InterpreterRequests<ScheduleAfter>>, NoBirths>;

/// Pure single-flight closed/open/probing circuit-breaker fold.
///
/// Admission and completion are distinct typed events. Closed and probing
/// phases admit at most one operation, so a completion cannot be attributed by
/// timing or adjacency. Consecutive closed failures open the circuit at the
/// configured threshold; matching reset evidence makes exactly one probe
/// available. Probe success closes the breaker and probe failure reopens it
/// with a fresh generation.
///
/// Every admission leases the breaker for a bounded time. If the lease elapses
/// first, the operation has failed exactly as if its caller had reported it, so
/// a caller that vanishes cannot keep the breaker busy. The completion of an
/// operation that already ended is consumed without effect, because its caller
/// may lose that race; a completion naming an attempt never admitted is returned
/// as [`BreakerError::UnexpectedCompletion`]. Stale timer evidence is
/// consumed as correlation evidence without changing state. Empty
/// initialization, single-flight policy, failure counting, and reset ordering
/// are Bombay policy. Timer scheduling is interpreted by Bombay Timers; the
/// protected operation remains ordinary domain behavior. No transition panics.
pub struct CircuitBreaker<A, Route>
where
    A: Address,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = BreakerOutcome>>,
{
    threshold: NonZeroU32,
    reset_after: Duration,
    attempt_lease: Duration,
    timer_id: TimerId,
    next_attempt: u64,
    phase: BreakerPhase<Route>,
    marker: core::marker::PhantomData<fn() -> A>,
}

impl<A, Route> CircuitBreaker<A, Route>
where
    A: Address,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = BreakerOutcome>> + Clone,
{
    /// Construct a closed breaker whose operations are leased for 30 seconds.
    ///
    /// # Errors
    ///
    /// Returns [`BreakerConfigError::ZeroResetDelay`] when no positive reset
    /// interval was supplied.
    pub fn new(
        threshold: NonZeroU32,
        reset_after: Duration,
        timer_id: TimerId,
    ) -> Result<Self, BreakerConfigError> {
        if reset_after.is_zero() {
            return Err(BreakerConfigError::ZeroResetDelay);
        }
        Ok(Self {
            threshold,
            reset_after,
            attempt_lease: STANDARD_ATTEMPT_LEASE,
            timer_id,
            next_attempt: 0,
            phase: BreakerPhase::Closed(ClosedPhase::Idle {
                consecutive_failures: 0,
            }),
            marker: core::marker::PhantomData,
        })
    }

    /// Select how long one admitted operation may take before it has failed.
    ///
    /// # Errors
    ///
    /// Returns [`BreakerConfigError::ZeroAttemptLease`] for a zero duration.
    pub fn with_attempt_lease(self, lease: Duration) -> Result<Self, BreakerConfigError> {
        if lease.is_zero() {
            return Err(BreakerConfigError::ZeroAttemptLease);
        }
        Ok(Self {
            attempt_lease: lease,
            ..self
        })
    }

    /// Borrow the complete current phase.
    #[must_use]
    pub const fn phase(&self) -> &BreakerPhase<Route> {
        &self.phase
    }

    fn reply(reply_to: Route, outcome: BreakerOutcome) -> BreakerActions<A, Route::Sends> {
        Actions::send(BreakerSends {
            replies: reply_to.deliver(outcome),
            schedules: InterpreterRequests::empty(),
            attempt_leases: InterpreterRequests::empty(),
        })
    }

    /// Name the lease of one awaited operation.
    ///
    /// The lease shares its timer identity with resets, and either may elapse
    /// after the breaker stopped waiting for it. Every lease therefore owns a
    /// generation at or above [`FIRST_LEASE_GENERATION`], where no reset
    /// reaches, and no two attempts share one.
    const fn lease_of(attempt: BreakerAttempt) -> TimerGeneration {
        TimerGeneration(FIRST_LEASE_GENERATION | attempt.0)
    }

    /// Reserve the next attempt while it still names a lease of its own.
    fn issue_attempt(&mut self) -> Option<BreakerAttempt> {
        let attempt = self.next_attempt;
        let next = attempt
            .checked_add(1)
            .filter(|next| *next <= FIRST_LEASE_GENERATION)?;
        self.next_attempt = next;
        Some(BreakerAttempt(attempt))
    }

    /// Admit the awaited operation for no longer than its lease.
    fn lease(
        &self,
        reply_to: Route,
        attempt: BreakerAttempt,
        outcome: BreakerOutcome,
    ) -> BreakerActions<A, Route::Sends> {
        Actions::send(BreakerSends {
            replies: reply_to.deliver(outcome),
            schedules: InterpreterRequests::empty(),
            attempt_leases: InterpreterRequests::one(ScheduleAfter::new(
                self.timer_id,
                Self::lease_of(attempt),
                self.attempt_lease,
            )),
        })
    }

    const fn awaited(&self) -> Option<BreakerAttempt> {
        match &self.phase {
            BreakerPhase::Closed(ClosedPhase::Awaiting { attempt, .. })
            | BreakerPhase::Probing {
                phase: ProbePhase::Awaiting { attempt, .. },
                ..
            } => Some(*attempt),
            BreakerPhase::Closed(ClosedPhase::Idle { .. })
            | BreakerPhase::Probing {
                phase: ProbePhase::Available,
                ..
            }
            | BreakerPhase::Open { .. }
            | BreakerPhase::Exhausted => None,
        }
    }

    fn elapse(
        &mut self,
        elapsed: TimerElapsed,
    ) -> Result<BreakerActions<A, Route::Sends>, BreakerError> {
        if elapsed.id != self.timer_id {
            return Ok(Actions::cont());
        }
        if let Some(attempt) = self.awaited() {
            return if elapsed.generation == Self::lease_of(attempt) {
                self.complete(BreakerCompletion::Failed { attempt })
            } else {
                Ok(Actions::cont())
            };
        }
        if let BreakerPhase::Open { generation } = self.phase
            && elapsed.generation == generation
        {
            self.phase = BreakerPhase::Probing {
                generation,
                phase: ProbePhase::Available,
            };
        }
        Ok(Actions::cont())
    }

    fn admit(&mut self, reply_to: Route) -> BreakerActions<A, Route::Sends> {
        match &self.phase {
            BreakerPhase::Closed(ClosedPhase::Idle {
                consecutive_failures,
            }) => {
                let failures = *consecutive_failures;
                let Some(attempt) = self.issue_attempt() else {
                    self.phase = BreakerPhase::Exhausted;
                    return Self::reply(
                        reply_to,
                        BreakerOutcome::Rejected(BreakerRejection::Exhausted),
                    );
                };
                self.phase = BreakerPhase::Closed(ClosedPhase::Awaiting {
                    consecutive_failures: failures,
                    attempt,
                    reply_to: reply_to.clone(),
                });
                self.lease(reply_to, attempt, BreakerOutcome::Admitted { attempt })
            }
            BreakerPhase::Probing {
                generation,
                phase: ProbePhase::Available,
            } => {
                let generation = *generation;
                let Some(attempt) = self.issue_attempt() else {
                    self.phase = BreakerPhase::Exhausted;
                    return Self::reply(
                        reply_to,
                        BreakerOutcome::Rejected(BreakerRejection::Exhausted),
                    );
                };
                self.phase = BreakerPhase::Probing {
                    generation,
                    phase: ProbePhase::Awaiting {
                        attempt,
                        reply_to: reply_to.clone(),
                    },
                };
                self.lease(reply_to, attempt, BreakerOutcome::ProbeAdmitted { attempt })
            }
            BreakerPhase::Open { generation } => Self::reply(
                reply_to,
                BreakerOutcome::Rejected(BreakerRejection::Open {
                    generation: *generation,
                }),
            ),
            BreakerPhase::Exhausted => Self::reply(
                reply_to,
                BreakerOutcome::Rejected(BreakerRejection::Exhausted),
            ),
            _ => Self::reply(reply_to, BreakerOutcome::Rejected(BreakerRejection::Busy)),
        }
    }

    fn complete(
        &mut self,
        completion: BreakerCompletion,
    ) -> Result<BreakerActions<A, Route::Sends>, BreakerError> {
        let attempt = completion.attempt();
        let ownership = match &self.phase {
            BreakerPhase::Closed(ClosedPhase::Awaiting {
                consecutive_failures,
                attempt: current,
                reply_to,
            }) if *current == attempt => Some((reply_to.clone(), *consecutive_failures, None)),
            BreakerPhase::Probing {
                generation,
                phase:
                    ProbePhase::Awaiting {
                        attempt: current,
                        reply_to,
                    },
            } if *current == attempt => Some((reply_to.clone(), 0, Some(*generation))),
            _ => None,
        };
        let Some((reply_to, failures, probe_generation)) = ownership else {
            if attempt.0 < self.next_attempt {
                return Ok(Actions::cont());
            }
            return Err(BreakerError::UnexpectedCompletion(completion));
        };
        if matches!(completion, BreakerCompletion::Succeeded { .. }) {
            self.phase = BreakerPhase::Closed(ClosedPhase::Idle {
                consecutive_failures: 0,
            });
            return Ok(Self::reply(reply_to, BreakerOutcome::Succeeded { attempt }));
        }
        let failures = failures.saturating_add(1);
        if probe_generation.is_none() && failures < self.threshold.get() {
            self.phase = BreakerPhase::Closed(ClosedPhase::Idle {
                consecutive_failures: failures,
            });
            return Ok(Self::reply(
                reply_to,
                BreakerOutcome::FailureRecorded {
                    attempt,
                    consecutive_failures: failures,
                },
            ));
        }
        let next_generation = match probe_generation {
            Some(generation) => generation
                .0
                .checked_add(1)
                .filter(|next| *next < FIRST_LEASE_GENERATION)
                .map(TimerGeneration),
            None => Some(TimerGeneration(0)),
        };
        let Some(generation) = next_generation else {
            self.phase = BreakerPhase::Exhausted;
            return Ok(Self::reply(
                reply_to,
                BreakerOutcome::Rejected(BreakerRejection::Exhausted),
            ));
        };
        self.phase = BreakerPhase::Open { generation };
        Ok(Actions::send(BreakerSends {
            replies: reply_to.deliver(BreakerOutcome::Opened {
                attempt,
                generation,
            }),
            schedules: InterpreterRequests::one(ScheduleAfter::new(
                self.timer_id,
                generation,
                self.reset_after,
            )),
            attempt_leases: InterpreterRequests::empty(),
        }))
    }
}

impl<A, Route> BehaviorBase for CircuitBreaker<A, Route>
where
    A: Address,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = BreakerOutcome>>,
{
    type Base = Self;
    fn base(&self) -> &Self {
        self
    }
}

impl<A, Route> behavior::Protocol for CircuitBreaker<A, Route>
where
    A: Address,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = BreakerOutcome>>,
{
    type Addr = A;
    type Msg = BreakerMessage<Route>;
}

impl<A, Route> Behavior for CircuitBreaker<A, Route>
where
    A: Address,
    Route: DeliveryRoute<Protocol: behavior::Protocol<Addr = A, Msg = BreakerOutcome>> + Clone,
    Route::Sends: behavior::SendsFor<BreakerEvent<A, Route>>,
{
    type Protocol = Self;
    type Event = BreakerEvent<A, Route>;
    type Sends = BreakerSends<Route::Sends, InterpreterRequests<ScheduleAfter>>;
    type Ph = Never;
    type Error = BreakerError;
    type Birth = NoBirths;
    fn transition(&mut self, _: behavior::ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Inner(event) => match event.message {
                BreakerMessage::Admit { reply_to } => Ok(self.admit(reply_to)),
                BreakerMessage::Succeeded { attempt } => {
                    self.complete(BreakerCompletion::Succeeded { attempt })
                }
                BreakerMessage::Failed { attempt } => {
                    self.complete(BreakerCompletion::Failed { attempt })
                }
            },
            EventLayer::Owned(elapsed) => self.elapse(elapsed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Activate as _;
    use behavior::MailAddr;

    struct Reply;
    impl behavior::Protocol for Reply {
        type Addr = MailAddr;
        type Msg = BreakerOutcome;
    }

    impl Behavior for Reply {
        type Protocol = Self;
        type Event = User<MailAddr, behavior::BehaviorMessage<Self>>;
        type Sends = Vec<Never>;
        type Ph = Never;
        type Error = Never;
        type Birth = NoBirths;
        fn transition(&mut self, _: behavior::ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
            Ok(Actions::cont())
        }
    }

    fn subject() -> crate::Active<CircuitBreaker<MailAddr, Recipient<Reply>>> {
        (CircuitBreaker::new(
            NonZeroU32::new(2).unwrap(),
            Duration::from_secs(1),
            TimerId(8),
        )
        .unwrap())
        .initialize()
        .unwrap()
        .behavior
    }
    fn reply() -> Recipient<Reply> {
        Recipient::global(MailAddr(9))
    }
    fn admit(
        subject: &mut crate::Active<CircuitBreaker<MailAddr, Recipient<Reply>>>,
    ) -> BreakerAttempt {
        let actions = subject
            .receive(MailAddr(0), BreakerMessage::Admit { reply_to: reply() })
            .unwrap();
        match actions.sends.replies[0].message {
            BreakerOutcome::Admitted { attempt } | BreakerOutcome::ProbeAdmitted { attempt } => {
                attempt
            }
            _ => unreachable!("test expected admission"),
        }
    }

    #[test]
    fn threshold_opens_matching_elapsed_allows_one_probe() {
        let mut subject = subject();
        let first = admit(&mut subject);
        let first_failure = subject
            .receive(MailAddr(0), BreakerMessage::Failed { attempt: first })
            .unwrap();
        assert!(matches!(
            first_failure.sends.replies.as_slice(),
            [behavior::Delivery {
                message: BreakerOutcome::FailureRecorded {
                    attempt,
                    consecutive_failures: 1,
                },
                ..
            }] if *attempt == first
        ));
        assert!(first_failure.sends.schedules.is_empty());
        assert!(first_failure.creates.is_empty());
        assert_eq!(first_failure.become_, behavior::Step::Continue);
        let second = admit(&mut subject);
        let opened = subject
            .receive(MailAddr(0), BreakerMessage::Failed { attempt: second })
            .unwrap();
        assert_eq!(
            opened.sends.schedules.as_slice()[0].generation,
            TimerGeneration(0)
        );
        let denied = subject
            .receive(MailAddr(0), BreakerMessage::Admit { reply_to: reply() })
            .unwrap();
        assert!(matches!(
            denied.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::Open { .. })
        ));
        let elapsed = subject
            .on_path(TimerElapsed::new(TimerId(8), TimerGeneration(0)))
            .unwrap();
        assert!(elapsed.sends.replies.is_empty());
        assert!(elapsed.sends.schedules.is_empty());
        assert!(elapsed.creates.is_empty());
        assert_eq!(elapsed.become_, behavior::Step::Continue);
        let probe = admit(&mut subject);
        assert_eq!(probe, BreakerAttempt(2));
        let busy = subject
            .receive(MailAddr(0), BreakerMessage::Admit { reply_to: reply() })
            .unwrap();
        assert!(matches!(
            busy.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::Busy)
        ));
    }

    #[test]
    fn stale_completion_is_returned_while_stale_timer_evidence_is_consumed() {
        let mut subject = subject();
        let attempt = admit(&mut subject);
        let stale = BreakerCompletion::Succeeded {
            attempt: BreakerAttempt(99),
        };
        let rejection = subject.receive(
            MailAddr(0),
            BreakerMessage::Succeeded {
                attempt: BreakerAttempt(99),
            },
        );
        assert!(matches!(
            rejection,
            Err(BreakerError::UnexpectedCompletion(returned)) if returned == stale
        ));
        assert!(
            subject
                .on_path(TimerElapsed::new(TimerId(8), TimerGeneration(7)))
                .unwrap()
                .sends
                .replies
                .is_empty()
        );
        let success = subject
            .receive(MailAddr(0), BreakerMessage::Succeeded { attempt })
            .unwrap();
        assert!(matches!(
            success.sends.replies[0].message,
            BreakerOutcome::Succeeded { .. }
        ));
    }

    /// Admit one operation and return it with its lease request.
    fn leased(
        subject: &mut crate::Active<CircuitBreaker<MailAddr, Recipient<Reply>>>,
    ) -> (BreakerAttempt, ScheduleAfter) {
        let actions = subject
            .receive(MailAddr(0), BreakerMessage::Admit { reply_to: reply() })
            .unwrap();
        assert!(actions.sends.schedules.is_empty());
        let (BreakerOutcome::Admitted { attempt } | BreakerOutcome::ProbeAdmitted { attempt }) =
            actions.sends.replies[0].message
        else {
            unreachable!("test expected admission")
        };
        let [lease] = actions.sends.attempt_leases.as_slice() else {
            panic!("one admission has one lease")
        };
        (attempt, *lease)
    }

    fn elapse(
        subject: &mut crate::Active<CircuitBreaker<MailAddr, Recipient<Reply>>>,
        timer: ScheduleAfter,
    ) -> (Vec<BreakerOutcome>, Vec<ScheduleAfter>) {
        let actions = subject
            .on_path(TimerElapsed::new(timer.id, timer.generation))
            .unwrap();
        assert!(actions.sends.attempt_leases.is_empty());
        let outcomes = actions
            .sends
            .replies
            .into_iter()
            .map(|delivery| delivery.message)
            .collect();
        (outcomes, actions.sends.schedules.into_requests())
    }

    #[test]
    fn elapsed_leases_fail_abandoned_operations_until_the_circuit_recovers() {
        let mut subject = breaker()
            .with_attempt_lease(Duration::from_secs(5))
            .unwrap()
            .initialize()
            .unwrap()
            .behavior;
        let (first, lease) = leased(&mut subject);
        assert_eq!(lease.after, Duration::from_secs(5));
        let recorded = elapse(&mut subject, lease);
        assert_eq!(
            recorded,
            (
                vec![BreakerOutcome::FailureRecorded {
                    attempt: first,
                    consecutive_failures: 1,
                }],
                Vec::new(),
            )
        );
        // The same evidence is accepted once.
        let repeated = elapse(&mut subject, lease);
        assert_eq!(repeated, (Vec::new(), Vec::new()));

        let (second, lease) = leased(&mut subject);
        let reset = ScheduleAfter::new(TimerId(8), TimerGeneration(0), Duration::from_secs(1));
        let opened = elapse(&mut subject, lease);
        assert_eq!(
            opened,
            (
                vec![BreakerOutcome::Opened {
                    attempt: second,
                    generation: TimerGeneration(0),
                }],
                vec![reset],
            )
        );
        let half_opened = elapse(&mut subject, reset);
        assert_eq!(half_opened, (Vec::new(), Vec::new()));

        let (probe, lease) = leased(&mut subject);
        let (outcomes, resets) = elapse(&mut subject, lease);
        assert_eq!(
            outcomes,
            [BreakerOutcome::Opened {
                attempt: probe,
                generation: TimerGeneration(1),
            }]
        );
        assert_eq!(resets[0].generation, TimerGeneration(1));
    }

    #[test]
    fn elapsed_lease_never_serves_as_the_reset_its_operation_opened() {
        let mut subject = CircuitBreaker::<MailAddr, Recipient<Reply>>::new(
            NonZeroU32::MIN,
            Duration::from_secs(1),
            TimerId(8),
        )
        .unwrap()
        .initialize()
        .unwrap()
        .behavior;
        // Attempt zero opens reset zero, and probe one reopens as reset one.
        for generation in [0, 1].map(TimerGeneration) {
            let (attempt, lease) = leased(&mut subject);
            let failed = subject
                .receive(MailAddr(0), BreakerMessage::Failed { attempt })
                .unwrap();
            let reset = failed.sends.schedules.as_slice()[0];
            assert_eq!(reset.generation, generation);
            let late_lease = elapse(&mut subject, lease);
            assert_eq!(late_lease, (Vec::new(), Vec::new()));
            assert!(matches!(
                *subject.definition().phase(),
                BreakerPhase::Open { generation: open } if open == generation
            ));
            let half_opened = elapse(&mut subject, reset);
            assert_eq!(half_opened, (Vec::new(), Vec::new()));
        }
    }

    #[test]
    fn completion_after_the_lease_changes_nothing() {
        let mut subject = subject();
        let (late, lease) = leased(&mut subject);
        let (outcomes, _) = elapse(&mut subject, lease);
        assert_eq!(outcomes.len(), 1);
        let (current, _) = leased(&mut subject);
        for message in [
            BreakerMessage::Succeeded { attempt: late },
            BreakerMessage::Failed { attempt: late },
        ] {
            let actions = subject.receive(MailAddr(0), message).unwrap();
            assert!(actions.sends.replies.is_empty());
            assert!(actions.sends.schedules.is_empty());
            assert!(actions.sends.attempt_leases.is_empty());
            assert!(matches!(
                *subject.definition().phase(),
                BreakerPhase::Closed(ClosedPhase::Awaiting {
                    consecutive_failures: 1,
                    attempt,
                    ..
                }) if attempt == current
            ));
        }
    }

    #[test]
    fn zero_attempt_lease_is_rejected() {
        assert!(matches!(
            breaker().with_attempt_lease(Duration::ZERO),
            Err(BreakerConfigError::ZeroAttemptLease)
        ));
    }

    fn breaker() -> CircuitBreaker<MailAddr, Recipient<Reply>> {
        CircuitBreaker::new(
            NonZeroU32::new(2).unwrap(),
            Duration::from_secs(1),
            TimerId(8),
        )
        .unwrap()
    }

    #[test]
    fn attempt_counter_exhaustion_is_typed_not_wrapped() {
        let mut breaker = breaker();
        breaker.next_attempt = u64::MAX;
        let mut subject = (breaker).initialize().unwrap().behavior;
        let actions = subject
            .receive(MailAddr(0), BreakerMessage::Admit { reply_to: reply() })
            .unwrap();
        assert!(matches!(
            *subject.definition().phase(),
            BreakerPhase::Exhausted
        ));
        assert!(matches!(
            actions.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::Exhausted)
        ));
    }

    #[test]
    fn timer_generation_exhaustion_is_typed_not_wrapped() {
        let mut breaker = breaker();
        breaker.phase = BreakerPhase::Probing {
            generation: TimerGeneration(u64::MAX),
            phase: ProbePhase::Awaiting {
                attempt: BreakerAttempt(0),
                reply_to: reply(),
            },
        };
        let mut subject = (breaker).initialize().unwrap().behavior;
        let actions = subject
            .receive(
                MailAddr(0),
                BreakerMessage::Failed {
                    attempt: BreakerAttempt(0),
                },
            )
            .unwrap();
        assert!(matches!(
            *subject.definition().phase(),
            BreakerPhase::Exhausted
        ));
        assert!(matches!(
            actions.sends.replies[0].message,
            BreakerOutcome::Rejected(BreakerRejection::Exhausted)
        ));
    }
}
