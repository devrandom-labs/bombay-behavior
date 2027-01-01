//! Shared per-role worker-slot lifecycle, `O(1)` correlation indices, and retirement engine.

use core::num::NonZeroUsize;
use core::ops::ControlFlow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::mem;

use behavior::{
    ActionItemResult, Behavior, BehaviorAddr, BehaviorBase, ChildCreationOutcome,
    ChildCreationSettled, ChildHead, ChildNamespaceExhausted, ChildReport, CreateChild, CreationId,
    CreationKind, CreationSequence, CreationSettlement, Creations, CreationsSettled,
    EndpointAddress, EstablishedActor, EstablishedRecipient, Here, Ingress, InjectEvent,
    InterpreterFault, InterpreterRequests, ItemSettlement, SendEffects, SettledItem, SourceActions,
};
use foldhash::fast::RandomState;

use crate::lifecycle::ActorDrainPolicy;
use crate::templates::drain::{ForcedRetirementCause, ShutdownDeadline};
use crate::templates::roster::RoleName;
use crate::worker::{
    InitializationAttempt, InitializeWorker, PrepareWorkers, PreparedWorker, StartupLimit,
    WorkerAttempt, WorkerCreationRejection, WorkerInitializationReport, WorkerPreparation,
    WorkerSource, WorkerSubmission,
};
use crate::{
    ChildStopped, EstablishedShutdownResolved, ObserveChild, ScheduleAfter, ShutdownEstablished,
    ShutdownId, ShutdownRequested, StopOnShutdown, TimerElapsed, TimerId,
};

use super::super::restart::{
    RecoveryCount, RecoveryOrdinal, RecoveryRelease, RestartAdmission, RestartBudget,
    RestartDenial, admit_restart,
};
use super::super::schedule::ScheduleKey;
use super::super::worker::{
    PreparationTicket, WorkerCreationOutcome, WorkerCreationSettlement,
    WorkerPreparationExpectation, WorkerPreparationOutcome, preparation_start_ticket,
    settle_worker_creation, stop_kind,
};
use super::assignment::{AcceptedJobSequence, AssignedJob, AssignmentSequence, AssignmentShutdown};
use super::{
    Completion, DwellClock, PoolFailureReaction, PoolRecovery, PoolRecoveryState, QueueDwell,
    RoleChange, ShutdownSequence, WorkerRecoveryDecision,
};

#[derive(Clone, Copy)]
pub(in crate::templates) enum CreationBatchRejection {
    NamespaceExhausted,
    InterpreterCorrupt(InterpreterFault),
}

impl CreationBatchRejection {
    pub(in crate::templates) fn worker<W>(self, worker: W) -> WorkerCreationRejection<W>
    where
        W: Behavior,
    {
        match self {
            Self::NamespaceExhausted => WorkerCreationRejection::NamespaceExhausted { worker },
            Self::InterpreterCorrupt(fault) => {
                WorkerCreationRejection::InterpreterCorrupt { worker, fault }
            }
        }
    }

    pub(in crate::templates) fn settlement<W>(
        self,
        creations: Creations<CreateChild<BehaviorAddr<W>, StopOnShutdown<W>>>,
    ) -> CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>
    where
        W: Behavior + BehaviorBase,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    {
        match self {
            Self::NamespaceExhausted => CreationsSettled::new(CreationSettlement::Rejected {
                creations,
                reason: ChildNamespaceExhausted,
            }),
            Self::InterpreterCorrupt(fault) => {
                CreationsSettled::new(CreationSettlement::Corrupt { creations, fault })
            }
        }
    }
}

#[expect(
    dead_code,
    reason = "the emitted diagnostic retains the exact preparation failure"
)]
pub(in crate::templates) enum WorkerPreparationError<WorkerRejection, SourceRejection> {
    WorkerRejected(WorkerRejection),
    SourceRejected(SourceRejection),
    InterpreterCorrupt(InterpreterFault),
    InterpretationSkipped,
    SourceStateCorrupt,
}

pub(in crate::templates) struct CurrentWorker<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(in crate::templates) attempt: WorkerAttempt,
    actor: EstablishedActor<StopOnShutdown<W>>,
}

impl<W> CurrentWorker<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>: Behavior<Protocol = W::Protocol>,
{
    pub(in crate::templates) const fn new(
        attempt: WorkerAttempt,
        actor: EstablishedActor<StopOnShutdown<W>>,
    ) -> Self {
        Self { attempt, actor }
    }

    pub(in crate::templates) fn recipient(&self) -> EstablishedRecipient<W::Protocol> {
        self.actor.recipient()
    }

    pub(in crate::templates) fn shutdown_request(
        &self,
        id: ShutdownId,
    ) -> ShutdownEstablished<StopOnShutdown<W>, Here>
    where
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        ShutdownEstablished::new(id, self.actor.clone(), Ingress::new())
    }
}

pub(in crate::templates) struct CreatingWorker<W>
where
    W: Behavior,
{
    pub(in crate::templates) attempt: WorkerAttempt,
    pub(in crate::templates) initialization: InitializationAttempt,
    pub(in crate::templates) kind: CreationKind,
    pub(in crate::templates) stopped: Option<ChildStopped<BehaviorAddr<W>>>,
}

pub(in crate::templates) enum WorkerPhase<W, Assigned>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    WaitingForInitialization {
        initialization: InitializationAttempt,
    },
    Initializing {
        initialization: InitializationAttempt,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
    },
    Idle,
    Busy(Assigned),
    Stopping {
        worker: StoppingWorker,
        join: ShutdownJoin<W::Protocol, BehaviorAddr<W>>,
    },
}

/// Worker that an operating pool shuts down.
///
/// A keyed role stays open while an unready worker drains, provided recovery
/// may replace it. It takes no new work while a ready worker drains.
#[derive(Clone, Copy)]
pub(in crate::templates) enum StoppingWorker {
    /// Its start failed.
    Unready,
    /// It was ready and then refused a job delivery.
    Ready,
}

pub(in crate::templates) struct Worker<W, Assigned>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(in crate::templates) current: CurrentWorker<W>,
    pub(in crate::templates) phase: WorkerPhase<W, Assigned>,
}

pub(in crate::templates) enum RecoveringWorker<W>
where
    W: Behavior,
{
    WaitingForSource {
        previous: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
    },
    Preparing {
        previous: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
        preparation: WorkerPreparationExpectation,
    },
    Scheduling {
        previous: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
        submission: WorkerSubmission<W>,
        timer: ScheduleKey,
    },
    WaitingForTimer {
        previous: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
        submission: WorkerSubmission<W>,
        timer: ScheduleKey,
    },
}

pub(in crate::templates) struct PreparedReplacement<Role, W, Source>
where
    W: Behavior,
{
    pub(in crate::templates) role: RoleName<Role>,
    pub(in crate::templates) recoveries: RecoveryCount,
    pub(in crate::templates) previous: WorkerAttempt,
    pub(in crate::templates) stopped: ChildStopped<BehaviorAddr<W>>,
    pub(in crate::templates) source: Source,
    pub(in crate::templates) submission: WorkerSubmission<W>,
}

#[expect(
    dead_code,
    reason = "the emitted pool diagnostic retains the exact replacement failure"
)]
pub(in crate::templates) enum WorkerReplacementError {
    PoolShutdown,
    RestartDenied(RestartDenial),
    WorkerCreationsExhausted,
    RestartTimersExhausted,
    RestartScheduleReturned(ActionItemResult<ScheduleAfter>),
    SourceStateCorrupt,
}

pub(in crate::templates) enum WorkerReplacementRelease {
    Now(CreationId),
    After {
        timer: ScheduleKey,
        delay: core::time::Duration,
    },
}

pub(in crate::templates) struct PendingWorkerReplacement<W>
where
    W: Behavior,
{
    pub(in crate::templates) previous: WorkerAttempt,
    pub(in crate::templates) stopped: ChildStopped<BehaviorAddr<W>>,
    pub(in crate::templates) submission: WorkerSubmission<W>,
}

pub(in crate::templates) enum WorkerRecoveryPreparation<Role, W, Source>
where
    Role: Send + Sync,
    W: Behavior + Send,
    BehaviorAddr<W>: EndpointAddress,
    Source: WorkerSource<Role, W>,
{
    Ready(PreparedReplacement<Role, W, Source>),
    Failed {
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        previous: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
        source: Source,
        error: WorkerPreparationError<Source::WorkerRejection, Source::SourceRejection>,
    },
}

pub(in crate::templates) enum WorkerPreparationStartFault {
    InterpreterCorrupt(InterpreterFault),
    InterpretationSkipped,
}

pub(in crate::templates) struct FailedWorkerPreparation<Role, W, Source>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(in crate::templates) role: RoleName<Role>,
    pub(in crate::templates) recoveries: RecoveryCount,
    pub(in crate::templates) previous: WorkerAttempt,
    pub(in crate::templates) stopped: ChildStopped<BehaviorAddr<W>>,
    pub(in crate::templates) source: Source,
    pub(in crate::templates) fault: WorkerPreparationStartFault,
}

impl<W> RecoveringWorker<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(in crate::templates) fn admit_restart_schedule(
        self,
        input: ActionItemResult<ScheduleAfter>,
    ) -> Result<
        ControlFlow<(PendingWorkerReplacement<W>, ActionItemResult<ScheduleAfter>), Self>,
        (Self, ActionItemResult<ScheduleAfter>),
    > {
        let Self::Scheduling {
            previous,
            stopped,
            submission,
            timer,
        } = self
        else {
            return Err((self, input));
        };
        let input = match timer.admit_result(input) {
            Ok(input) => input,
            Err(input) => {
                return Err((
                    Self::Scheduling {
                        previous,
                        stopped,
                        submission,
                        timer,
                    },
                    input,
                ));
            }
        };
        match input {
            SettledItem::Attempted(ItemSettlement::Accepted(_)) => {
                Ok(ControlFlow::Continue(Self::WaitingForTimer {
                    previous,
                    stopped,
                    submission,
                    timer,
                }))
            }
            SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
                match prerequisite {}
            }
            input @ (SettledItem::Attempted(
                ItemSettlement::Rejected { .. } | ItemSettlement::Corrupt { .. },
            )
            | SettledItem::Unattempted(_)) => Ok(ControlFlow::Break((
                PendingWorkerReplacement {
                    previous,
                    stopped,
                    submission,
                },
                input,
            ))),
        }
    }

    pub(in crate::templates) fn admit_restart_timer(
        self,
        elapsed: TimerElapsed,
    ) -> Result<PendingWorkerReplacement<W>, (RecoveringWorker<W>, TimerElapsed)> {
        let Self::WaitingForTimer {
            previous,
            stopped,
            submission,
            timer,
        } = self
        else {
            return Err((self, elapsed));
        };
        match timer.admit_elapsed(elapsed) {
            Ok(_) => Ok(PendingWorkerReplacement {
                previous,
                stopped,
                submission,
            }),
            Err(elapsed) => Err((
                Self::WaitingForTimer {
                    previous,
                    stopped,
                    submission,
                    timer,
                },
                elapsed,
            )),
        }
    }

    pub(in crate::templates) fn accept_preparation_start<Source, Role>(
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        previous: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
        expected: WorkerPreparationExpectation,
        input: ActionItemResult<PrepareWorkers<Source, Role, W>>,
    ) -> Result<
        ControlFlow<
            FailedWorkerPreparation<Role, W, Source>,
            (
                RoleName<Role>,
                RecoveryCount,
                WorkerAttempt,
                ChildStopped<BehaviorAddr<W>>,
                WorkerPreparationExpectation,
            ),
        >,
        (
            RoleName<Role>,
            RecoveryCount,
            WorkerAttempt,
            ChildStopped<BehaviorAddr<W>>,
            WorkerPreparationExpectation,
            ActionItemResult<PrepareWorkers<Source, Role, W>>,
        ),
    >
    where
        Role: Send + Sync,
        W: Send,
        Source: WorkerSource<Role, W>,
    {
        if !expected.accepts_issued(&input) {
            return Err((role, recoveries, previous, stopped, expected, input));
        }
        match input {
            SettledItem::Attempted(ItemSettlement::Accepted(started)) => {
                match expected.accept_start(&started) {
                    Ok(expected) => Ok(ControlFlow::Continue((
                        role, recoveries, previous, stopped, expected,
                    ))),
                    Err(expected) => Err((
                        role,
                        recoveries,
                        previous,
                        stopped,
                        expected,
                        SettledItem::Attempted(ItemSettlement::Accepted(started)),
                    )),
                }
            }
            SettledItem::Attempted(ItemSettlement::Corrupt { item, fault }) => {
                let (source, _, _) = item.into_parts();
                Ok(ControlFlow::Break(FailedWorkerPreparation {
                    role,
                    recoveries,
                    previous,
                    stopped,
                    source,
                    fault: WorkerPreparationStartFault::InterpreterCorrupt(fault),
                }))
            }
            SettledItem::Unattempted(item) => {
                let (source, _, _) = item.into_parts();
                Ok(ControlFlow::Break(FailedWorkerPreparation {
                    role,
                    recoveries,
                    previous,
                    stopped,
                    source,
                    fault: WorkerPreparationStartFault::InterpretationSkipped,
                }))
            }
            SettledItem::Attempted(ItemSettlement::Rejected { reason, .. }) => match reason {},
            SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
                match prerequisite {}
            }
        }
    }

    pub(in crate::templates) fn accept_preparation_return<Source, Role>(
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        previous: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
        expected: WorkerPreparationExpectation,
        returned: WorkerPreparation<Source, Role, W>,
    ) -> Result<
        WorkerRecoveryPreparation<Role, W, Source>,
        (
            RoleName<Role>,
            RecoveryCount,
            WorkerAttempt,
            ChildStopped<BehaviorAddr<W>>,
            WorkerPreparationExpectation,
            WorkerPreparation<Source, Role, W>,
        ),
    >
    where
        Role: Send + Sync,
        W: Send,
        Source: WorkerSource<Role, W>,
    {
        if !expected.accepts_return(&returned) {
            return Err((role, recoveries, previous, stopped, expected, returned));
        }
        let (ticket, outcome) = returned.into_parts();
        match outcome {
            WorkerPreparationOutcome::Prepared {
                source,
                mut members,
            } => match members.pop() {
                Some(prepared) => Ok(WorkerRecoveryPreparation::Ready(PreparedReplacement {
                    role,
                    recoveries,
                    previous,
                    stopped,
                    source,
                    submission: prepared.submission,
                })),
                None => Err((
                    role,
                    recoveries,
                    previous,
                    stopped,
                    expected,
                    WorkerPreparation::from_parts(
                        ticket,
                        WorkerPreparationOutcome::Prepared { source, members },
                    ),
                )),
            },
            WorkerPreparationOutcome::WorkerRejected { source, reason, .. } => {
                Ok(WorkerRecoveryPreparation::Failed {
                    role,
                    recoveries,
                    previous,
                    stopped,
                    source,
                    error: WorkerPreparationError::WorkerRejected(reason),
                })
            }
            WorkerPreparationOutcome::SourceRejected { source, reason, .. } => {
                Ok(WorkerRecoveryPreparation::Failed {
                    role,
                    recoveries,
                    previous,
                    stopped,
                    source,
                    error: WorkerPreparationError::SourceRejected(reason),
                })
            }
        }
    }
}

pub(in crate::templates) enum ShutdownJoin<P, A>
where
    P: behavior::Protocol,
    A: behavior::Address,
{
    AwaitingBoth(ShutdownId),
    AwaitingStop(EstablishedShutdownResolved<P>),
    AwaitingSettlement {
        request: ShutdownId,
        stopped: ChildStopped<A>,
    },
}

impl<P, A> ShutdownJoin<P, A>
where
    P: behavior::Protocol,
    A: behavior::Address,
{
    pub(in crate::templates) const fn request(&self) -> ShutdownId {
        match self {
            Self::AwaitingBoth(request) | Self::AwaitingSettlement { request, .. } => *request,
            Self::AwaitingStop(settlement) => settlement.id(),
        }
    }

    /// Worker stop that arrived before the shutdown settlement.
    pub(in crate::templates) const fn observed_stop(&self) -> Option<&ChildStopped<A>> {
        match self {
            Self::AwaitingBoth(_) | Self::AwaitingStop(_) => None,
            Self::AwaitingSettlement { stopped, .. } => Some(stopped),
        }
    }

    pub(in crate::templates) fn settled(
        self,
        settlement: EstablishedShutdownResolved<P>,
    ) -> Result<
        ControlFlow<(EstablishedShutdownResolved<P>, ChildStopped<A>), Self>,
        (Self, EstablishedShutdownResolved<P>),
    > {
        match self {
            Self::AwaitingBoth(expected) if settlement.id() == expected => {
                Ok(ControlFlow::Continue(Self::AwaitingStop(settlement)))
            }
            Self::AwaitingSettlement { request, stopped } if settlement.id() == request => {
                Ok(ControlFlow::Break((settlement, stopped)))
            }
            current => Err((current, settlement)),
        }
    }

    pub(in crate::templates) fn stopped(
        self,
        stopped: ChildStopped<A>,
        worker: &WorkerAttempt,
    ) -> Result<
        ControlFlow<(EstablishedShutdownResolved<P>, ChildStopped<A>), Self>,
        (Self, ChildStopped<A>),
    > {
        if stopped.child != worker.creation() {
            return Err((self, stopped));
        }
        match self {
            Self::AwaitingBoth(request) => Ok(ControlFlow::Continue(Self::AwaitingSettlement {
                request,
                stopped,
            })),
            Self::AwaitingStop(settlement) => Ok(ControlFlow::Break((settlement, stopped))),
            current @ Self::AwaitingSettlement { .. } => Err((current, stopped)),
        }
    }
}

pub(in crate::templates) enum MemberState<W, WorkerResult, Customer>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    Creating(CreatingWorker<W>),
    Worker(Worker<W, AssignedJob<Customer, WorkerResult, BehaviorAddr<W>>>),
    Recovering(RecoveringWorker<W>),
    Retired,
}

pub(in crate::templates) struct Member<Role, W, WorkerResult, Customer>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(in crate::templates) role: RoleName<Role>,
    pub(in crate::templates) recoveries: RecoveryCount,
    pub(in crate::templates) state: MemberState<W, WorkerResult, Customer>,
}

pub(in crate::templates) enum WorkerShutdownStatus<P, A>
where
    P: behavior::Protocol,
    A: behavior::Address,
{
    NotRequested,
    Waiting(ShutdownJoin<P, A>),
}

pub(in crate::templates) enum RetirementStatus<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    AwaitingCreation(CreatingWorker<W>),
    Established {
        current: CurrentWorker<W>,
        initialization: Option<InitializationAttempt>,
        shutdown: WorkerShutdownStatus<W::Protocol, BehaviorAddr<W>>,
    },
    AwaitingPreparation {
        recoveries: RecoveryCount,
        previous: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
        preparation: WorkerPreparationExpectation,
    },
    AwaitingRestartSchedule {
        replacement: PendingWorkerReplacement<W>,
        timer: ScheduleKey,
    },
    Drained,
}

pub(in crate::templates) struct RetiringWorker<Role, W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(in crate::templates) role: RoleName<Role>,
    pub(in crate::templates) state: RetirementStatus<W>,
}

pub(in crate::templates) struct WorkerDeparture<Role, W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(in crate::templates) role: RoleName<Role>,
    pub(in crate::templates) shutdown: EstablishedShutdownResolved<W::Protocol>,
}

pub(in crate::templates) enum WorkerCustody<Role, W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    Running {
        role: RoleName<Role>,
        worker: CurrentWorker<W>,
    },
    Rejected {
        role: RoleName<Role>,
        rejection: WorkerCreationRejection<W>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
    },
    Stopped {
        role: RoleName<Role>,
        worker: CurrentWorker<W>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    },
}

impl<Role, W> RetiringWorker<Role, W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    fn matches_initialization(&self, report: &WorkerInitializationReport<W>) -> bool {
        match &self.state {
            RetirementStatus::Established {
                current,
                initialization: Some(initialization),
                ..
            } => current.attempt == *report.worker() && initialization == report.initialization(),
            _ => false,
        }
    }

    pub(in crate::templates) fn expected_creation(&self) -> Option<(CreationId, CreationKind)> {
        match &self.state {
            RetirementStatus::AwaitingCreation(worker) => {
                Some((worker.attempt.creation(), worker.kind))
            }
            RetirementStatus::Established { .. }
            | RetirementStatus::AwaitingPreparation { .. }
            | RetirementStatus::AwaitingRestartSchedule { .. }
            | RetirementStatus::Drained => None,
        }
    }

    pub(in crate::templates) fn accept_exit(
        self,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> Result<ControlFlow<WorkerDeparture<Role, W>, Self>, (Self, ChildStopped<BehaviorAddr<W>>)>
    {
        let Self { role, state } = self;
        match state {
            RetirementStatus::AwaitingCreation(mut worker)
                if worker.attempt.creation() == stopped.child =>
            {
                match worker.stopped {
                    None => {
                        worker.stopped = Some(stopped);
                        Ok(ControlFlow::Continue(Self {
                            role,
                            state: RetirementStatus::AwaitingCreation(worker),
                        }))
                    }
                    Some(_) => Err((
                        Self {
                            role,
                            state: RetirementStatus::AwaitingCreation(worker),
                        },
                        stopped,
                    )),
                }
            }
            RetirementStatus::Established {
                current,
                initialization,
                shutdown: WorkerShutdownStatus::Waiting(join),
            } => match join.stopped(stopped, &current.attempt) {
                Ok(ControlFlow::Continue(join)) => Ok(ControlFlow::Continue(Self {
                    role,
                    state: RetirementStatus::Established {
                        current,
                        initialization,
                        shutdown: WorkerShutdownStatus::Waiting(join),
                    },
                })),
                Ok(ControlFlow::Break((shutdown, _))) => {
                    Ok(ControlFlow::Break(WorkerDeparture { role, shutdown }))
                }
                Err((join, stopped)) => Err((
                    Self {
                        role,
                        state: RetirementStatus::Established {
                            current,
                            initialization,
                            shutdown: WorkerShutdownStatus::Waiting(join),
                        },
                    },
                    stopped,
                )),
            },
            state => Err((Self { role, state }, stopped)),
        }
    }

    pub(in crate::templates) fn accept_creation(
        self,
        creation: ChildCreationSettled<StopOnShutdown<W>, ChildHead>,
    ) -> Result<WorkerCustody<Role, W>, (Self, ChildCreationSettled<StopOnShutdown<W>, ChildHead>)>
    where
        W: BehaviorBase,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let Self { role, state } = self;
        let RetirementStatus::AwaitingCreation(worker) = state else {
            return Err((Self { role, state }, creation));
        };
        let settlement = creation.into_settlement();
        if creation_identity(&settlement) != Some((worker.attempt.creation(), worker.kind)) {
            return Err((
                Self {
                    role,
                    state: RetirementStatus::AwaitingCreation(worker),
                },
                ChildCreationSettled::new(settlement),
            ));
        }
        match settle_worker_creation(settlement) {
            WorkerCreationOutcome::Established(actor) => {
                let current = CurrentWorker::new(worker.attempt, actor);
                match worker.stopped {
                    Some(stopped) => Ok(WorkerCustody::Stopped {
                        role,
                        worker: current,
                        stopped,
                    }),
                    None => Ok(WorkerCustody::Running {
                        role,
                        worker: current,
                    }),
                }
            }
            WorkerCreationOutcome::Rejected(rejection) => Ok(WorkerCustody::Rejected {
                role,
                rejection,
                stopped: worker.stopped,
            }),
        }
    }

    pub(in crate::templates) fn accept_creation_rejection(
        self,
        id: CreationId,
        kind: CreationKind,
        rejection: WorkerCreationRejection<W>,
    ) -> Result<WorkerCustody<Role, W>, (Self, CreationId, CreationKind, WorkerCreationRejection<W>)>
    {
        let Self { role, state } = self;
        let RetirementStatus::AwaitingCreation(worker) = state else {
            return Err((Self { role, state }, id, kind, rejection));
        };
        if (id, kind) != (worker.attempt.creation(), worker.kind) {
            return Err((
                Self {
                    role,
                    state: RetirementStatus::AwaitingCreation(worker),
                },
                id,
                kind,
                rejection,
            ));
        }
        Ok(WorkerCustody::Rejected {
            role,
            rejection,
            stopped: worker.stopped,
        })
    }

    pub(in crate::templates) fn accept_shutdown_settlement(
        self,
        settlement: EstablishedShutdownResolved<W::Protocol>,
    ) -> Result<
        ControlFlow<WorkerDeparture<Role, W>, Self>,
        (Self, EstablishedShutdownResolved<W::Protocol>),
    > {
        let Self { role, state } = self;
        let RetirementStatus::Established {
            current,
            initialization,
            shutdown: WorkerShutdownStatus::Waiting(join),
        } = state
        else {
            return Err((Self { role, state }, settlement));
        };
        match join.settled(settlement) {
            Ok(ControlFlow::Continue(join)) => Ok(ControlFlow::Continue(Self {
                role,
                state: RetirementStatus::Established {
                    current,
                    initialization,
                    shutdown: WorkerShutdownStatus::Waiting(join),
                },
            })),
            Ok(ControlFlow::Break((shutdown, _))) => {
                Ok(ControlFlow::Break(WorkerDeparture { role, shutdown }))
            }
            Err((join, settlement)) => Err((
                Self {
                    role,
                    state: RetirementStatus::Established {
                        current,
                        initialization,
                        shutdown: WorkerShutdownStatus::Waiting(join),
                    },
                },
                settlement,
            )),
        }
    }
}

pub(in crate::templates) struct MemberRetirement<Role, W, Customer, WorkerResult>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(in crate::templates) member: RetiringWorker<Role, W>,
    pub(in crate::templates) request: Option<ShutdownEstablished<StopOnShutdown<W>, Here>>,
    pub(in crate::templates) custody: RetirementReturns<W, Customer, WorkerResult>,
}

pub(in crate::templates) enum RetirementReturns<W, Customer, WorkerResult>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    NoTransfer,
    Assignment(AssignmentShutdown<Customer, WorkerResult, BehaviorAddr<W>>),
    Replacement(PendingWorkerReplacement<W>),
}

pub(in crate::templates) enum WorkerCreationAdmission<Role, W, WorkerResult, Customer>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    WaitingForInitialization {
        member: Member<Role, W, WorkerResult, Customer>,
    },
    StoppedBeforeInitialization {
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        previous: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
    },
    Rejected {
        member: Member<Role, W, WorkerResult, Customer>,
        role: RoleName<Role>,
        rejection: WorkerCreationRejection<W>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
    },
    Unrelated {
        member: Member<Role, W, WorkerResult, Customer>,
        creation: ChildCreationSettled<StopOnShutdown<W>, ChildHead>,
    },
}

/// Progress of one member after an exact initialization report.
pub(in crate::templates) struct ReadyMember<Role, W, WorkerResult, Customer>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(in crate::templates) member: Member<Role, W, WorkerResult, Customer>,
    /// Recovery that admitted this worker; absent for an initial worker.
    pub(in crate::templates) recovery: Option<RecoveryOrdinal>,
}

impl<Role, W, WorkerResult, Customer> Member<Role, W, WorkerResult, Customer>
where
    W: Behavior + BehaviorBase,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
{
    pub(in crate::templates) fn role_name(&self) -> RoleName<Role> {
        self.role.clone()
    }

    pub(in crate::templates) fn worker_attempt(&self) -> Option<&WorkerAttempt> {
        match &self.state {
            MemberState::Worker(worker) => Some(&worker.current.attempt),
            MemberState::Creating(_) | MemberState::Recovering(_) | MemberState::Retired => None,
        }
    }

    /// Borrow where this member keeps a stop that arrives before it is ready.
    pub(in crate::templates) fn early_stop(
        &mut self,
    ) -> Option<&mut Option<ChildStopped<BehaviorAddr<W>>>> {
        match &mut self.state {
            MemberState::Creating(CreatingWorker { stopped, .. })
            | MemberState::Worker(Worker {
                phase: WorkerPhase::Initializing { stopped, .. },
                ..
            }) => Some(stopped),
            MemberState::Worker(Worker {
                phase:
                    WorkerPhase::WaitingForInitialization { .. }
                    | WorkerPhase::Idle
                    | WorkerPhase::Busy(_)
                    | WorkerPhase::Stopping { .. },
                ..
            })
            | MemberState::Recovering(_)
            | MemberState::Retired => None,
        }
    }

    pub(in crate::templates) fn authorize_initialization(
        self,
    ) -> Result<(Self, InitializeWorker<W>), Self> {
        let Self {
            role,
            recoveries,
            state,
        } = self;
        match state {
            MemberState::Worker(Worker {
                current,
                phase: WorkerPhase::WaitingForInitialization { initialization },
            }) => {
                let request = InitializeWorker::new(
                    current.attempt.clone(),
                    initialization.clone(),
                    current.recipient(),
                );
                Ok((
                    Self {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker {
                            current,
                            phase: WorkerPhase::Initializing {
                                initialization,
                                stopped: None,
                            },
                        }),
                    },
                    request,
                ))
            }
            state => Err(Self {
                role,
                recoveries,
                state,
            }),
        }
    }

    pub(in crate::templates) fn accept_preparation_start<Source>(
        self,
        input: ActionItemResult<PrepareWorkers<Source, Role, W>>,
    ) -> Result<
        ControlFlow<FailedWorkerPreparation<Role, W, Source>, Self>,
        (Self, ActionItemResult<PrepareWorkers<Source, Role, W>>),
    >
    where
        Role: Eq + Send + Sync,
        W: Send,
        Source: WorkerSource<Role, W>,
    {
        let Self {
            role,
            recoveries,
            state,
        } = self;
        match state {
            MemberState::Recovering(RecoveringWorker::Preparing {
                previous,
                stopped,
                preparation: expected,
            }) => match RecoveringWorker::accept_preparation_start(
                role, recoveries, previous, stopped, expected, input,
            ) {
                Ok(ControlFlow::Continue((role, recoveries, previous, stopped, preparation))) => {
                    Ok(ControlFlow::Continue(Self {
                        role,
                        recoveries,
                        state: MemberState::Recovering(RecoveringWorker::Preparing {
                            previous,
                            stopped,
                            preparation,
                        }),
                    }))
                }
                Ok(ControlFlow::Break(failed)) => Ok(ControlFlow::Break(failed)),
                Err((role, recoveries, previous, stopped, preparation, input)) => Err((
                    Self {
                        role,
                        recoveries,
                        state: MemberState::Recovering(RecoveringWorker::Preparing {
                            previous,
                            stopped,
                            preparation,
                        }),
                    },
                    input,
                )),
            },
            state => Err((
                Self {
                    role,
                    recoveries,
                    state,
                },
                input,
            )),
        }
    }

    pub(in crate::templates) fn accept_preparation_return<Source>(
        self,
        returned: WorkerPreparation<Source, Role, W>,
    ) -> Result<
        WorkerRecoveryPreparation<Role, W, Source>,
        (Self, WorkerPreparation<Source, Role, W>),
    >
    where
        Role: Eq + Send + Sync,
        W: Send,
        Source: WorkerSource<Role, W>,
    {
        let Self {
            role,
            recoveries,
            state,
        } = self;
        match state {
            MemberState::Recovering(RecoveringWorker::Preparing {
                previous,
                stopped,
                preparation,
            }) => match RecoveringWorker::accept_preparation_return(
                role,
                recoveries,
                previous,
                stopped,
                preparation,
                returned,
            ) {
                Ok(accepted) => Ok(accepted),
                Err((role, recoveries, previous, stopped, preparation, returned)) => Err((
                    Self {
                        role,
                        recoveries,
                        state: MemberState::Recovering(RecoveringWorker::Preparing {
                            previous,
                            stopped,
                            preparation,
                        }),
                    },
                    returned,
                )),
            },
            state => Err((
                Self {
                    role,
                    recoveries,
                    state,
                },
                returned,
            )),
        }
    }

    pub(in crate::templates) fn expected_creation(&self) -> Option<(CreationId, CreationKind)> {
        match &self.state {
            MemberState::Creating(worker) => Some((worker.attempt.creation(), worker.kind)),
            MemberState::Worker(_) | MemberState::Recovering(_) | MemberState::Retired => None,
        }
    }

    pub(in crate::templates) fn shutdown_target(&self) -> Option<&CurrentWorker<W>> {
        let MemberState::Worker(worker) = &self.state else {
            return None;
        };
        match &worker.phase {
            WorkerPhase::WaitingForInitialization { .. }
            | WorkerPhase::Initializing { stopped: None, .. }
            | WorkerPhase::Idle => Some(&worker.current),
            WorkerPhase::Busy(assignment) => match assignment.observed_stop() {
                Some(_) => None,
                None => Some(&worker.current),
            },
            WorkerPhase::Initializing {
                stopped: Some(_), ..
            }
            | WorkerPhase::Stopping { .. } => None,
        }
    }

    pub(in crate::templates) fn begin_indexed(
        slot: usize,
        prepared: PreparedWorker<Role, W>,
        creation: CreationId,
    ) -> (
        Self,
        CreateChild<BehaviorAddr<W>, StopOnShutdown<W>>,
        ObserveChild<W::Protocol, ChildHead>,
    ) {
        let PreparedWorker { role, submission } = prepared;
        let WorkerSubmission { worker } = submission;
        let request = CreateChild::birth(creation, StopOnShutdown::new(worker));
        Self::start(RoleName::indexed(slot, role), RecoveryCount::new(), request)
    }

    pub(in crate::templates) fn begin_replacement(
        prepared: PreparedWorker<RoleName<Role>, W>,
        recoveries: RecoveryCount,
        previous: CreationId,
        creation: CreationId,
    ) -> (
        Self,
        CreateChild<BehaviorAddr<W>, StopOnShutdown<W>>,
        ObserveChild<W::Protocol, ChildHead>,
    ) {
        let PreparedWorker { role, submission } = prepared;
        let WorkerSubmission { worker } = submission;
        let request = CreateChild::replacement(creation, previous, StopOnShutdown::new(worker));
        Self::start(role, recoveries, request)
    }

    fn start(
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        request: CreateChild<BehaviorAddr<W>, StopOnShutdown<W>>,
    ) -> (
        Self,
        CreateChild<BehaviorAddr<W>, StopOnShutdown<W>>,
        ObserveChild<W::Protocol, ChildHead>,
    ) {
        let creation = request.id();
        let kind = request.kind();
        let attempt = WorkerAttempt::issued(creation);
        let initialization = InitializationAttempt::issued(&attempt);
        (
            Self {
                role,
                recoveries,
                state: MemberState::Creating(CreatingWorker {
                    attempt,
                    initialization,
                    kind,
                    stopped: None,
                }),
            },
            request,
            ObserveChild::new(creation),
        )
    }

    pub(in crate::templates) fn admit_creation(
        self,
        creation: ChildCreationSettled<StopOnShutdown<W>, ChildHead>,
    ) -> WorkerCreationAdmission<Role, W, WorkerResult, Customer> {
        let Self {
            role,
            recoveries,
            state,
        } = self;
        let MemberState::Creating(starting) = state else {
            return WorkerCreationAdmission::Unrelated {
                member: Self {
                    role,
                    recoveries,
                    state,
                },
                creation,
            };
        };
        let settlement = creation.into_settlement();
        if creation_identity(&settlement) != Some((starting.attempt.creation(), starting.kind)) {
            return WorkerCreationAdmission::Unrelated {
                member: Self {
                    role,
                    recoveries,
                    state: MemberState::Creating(starting),
                },
                creation: ChildCreationSettled::new(settlement),
            };
        }

        match settle_worker_creation(settlement) {
            WorkerCreationOutcome::Established(actor) => match starting.stopped {
                Some(stopped) => {
                    drop(actor);
                    WorkerCreationAdmission::StoppedBeforeInitialization {
                        role,
                        recoveries,
                        previous: starting.attempt,
                        stopped,
                    }
                }
                None => WorkerCreationAdmission::WaitingForInitialization {
                    member: Self {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker {
                            current: CurrentWorker::new(starting.attempt, actor),
                            phase: WorkerPhase::WaitingForInitialization {
                                initialization: starting.initialization,
                            },
                        }),
                    },
                },
            },
            WorkerCreationOutcome::Rejected(rejection) => WorkerCreationAdmission::Rejected {
                member: Self {
                    role: role.clone(),
                    recoveries,
                    state: MemberState::Retired,
                },
                role,
                rejection,
                stopped: starting.stopped,
            },
        }
    }

    pub(in crate::templates) fn admit_initialization(
        self,
        input: WorkerInitializationReport<W>,
    ) -> Result<ReadyMember<Role, W, WorkerResult, Customer>, (Self, WorkerInitializationReport<W>)>
    {
        let Self {
            role,
            recoveries,
            state,
        } = self;
        let MemberState::Worker(Worker {
            current,
            phase:
                WorkerPhase::Initializing {
                    initialization,
                    stopped: None,
                },
        }) = state
        else {
            return Err((
                Self {
                    role,
                    recoveries,
                    state,
                },
                input,
            ));
        };
        match input {
            WorkerInitializationReport::Ready {
                worker: reported_worker,
                initialization: reported_initialization,
            } if reported_worker == current.attempt
                && reported_initialization == initialization =>
            {
                let recovery = recoveries.latest();
                Ok(ReadyMember {
                    member: Self {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker {
                            current,
                            phase: WorkerPhase::Idle,
                        }),
                    },
                    recovery,
                })
            }
            input => Err((
                Self {
                    role,
                    recoveries,
                    state: MemberState::Worker(Worker {
                        current,
                        phase: WorkerPhase::Initializing {
                            initialization,
                            stopped: None,
                        },
                    }),
                },
                input,
            )),
        }
    }

    pub(in crate::templates) fn shutdown(
        self,
        shutdown: Option<ShutdownId>,
    ) -> MemberRetirement<Role, W, Customer, WorkerResult>
    where
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let Self {
            role,
            recoveries,
            state,
        } = self;
        match state {
            MemberState::Creating(worker) => MemberRetirement {
                member: RetiringWorker {
                    role,
                    state: RetirementStatus::AwaitingCreation(worker),
                },
                request: None,
                custody: RetirementReturns::NoTransfer,
            },
            MemberState::Worker(Worker { current, phase }) => match phase {
                WorkerPhase::WaitingForInitialization { .. } | WorkerPhase::Idle => {
                    let (member, request) = retire_worker(role, current, None, shutdown);
                    MemberRetirement {
                        member,
                        request,
                        custody: RetirementReturns::NoTransfer,
                    }
                }
                WorkerPhase::Initializing {
                    initialization,
                    stopped: None,
                } => {
                    let (member, request) =
                        retire_worker(role, current, Some(initialization), shutdown);
                    MemberRetirement {
                        member,
                        request,
                        custody: RetirementReturns::NoTransfer,
                    }
                }
                WorkerPhase::Busy(assignment) => {
                    let assignment = assignment.shutdown();
                    match assignment.stopped {
                        Some(_) => MemberRetirement {
                            member: RetiringWorker {
                                role,
                                state: RetirementStatus::Drained,
                            },
                            request: None,
                            custody: RetirementReturns::Assignment(assignment),
                        },
                        None => {
                            let (member, request) = retire_worker(role, current, None, shutdown);
                            MemberRetirement {
                                member,
                                request,
                                custody: RetirementReturns::Assignment(assignment),
                            }
                        }
                    }
                }
                WorkerPhase::Stopping {
                    join: join @ (ShutdownJoin::AwaitingBoth(_) | ShutdownJoin::AwaitingStop(_)),
                    ..
                } => MemberRetirement {
                    member: RetiringWorker {
                        role,
                        state: RetirementStatus::Established {
                            current,
                            initialization: None,
                            shutdown: WorkerShutdownStatus::Waiting(join),
                        },
                    },
                    request: None,
                    custody: RetirementReturns::NoTransfer,
                },
                WorkerPhase::Initializing {
                    stopped: Some(_), ..
                }
                | WorkerPhase::Stopping {
                    join: ShutdownJoin::AwaitingSettlement { .. },
                    ..
                } => MemberRetirement {
                    member: RetiringWorker {
                        role,
                        state: RetirementStatus::Drained,
                    },
                    request: None,
                    custody: RetirementReturns::NoTransfer,
                },
            },
            MemberState::Recovering(RecoveringWorker::Preparing {
                previous,
                stopped,
                preparation,
            }) => MemberRetirement {
                member: RetiringWorker {
                    role,
                    state: RetirementStatus::AwaitingPreparation {
                        recoveries,
                        previous,
                        stopped,
                        preparation,
                    },
                },
                request: None,
                custody: RetirementReturns::NoTransfer,
            },
            MemberState::Recovering(RecoveringWorker::Scheduling {
                previous,
                stopped,
                submission,
                timer,
            }) => MemberRetirement {
                member: RetiringWorker {
                    role,
                    state: RetirementStatus::AwaitingRestartSchedule {
                        replacement: PendingWorkerReplacement {
                            previous,
                            stopped,
                            submission,
                        },
                        timer,
                    },
                },
                request: None,
                custody: RetirementReturns::NoTransfer,
            },
            MemberState::Recovering(RecoveringWorker::WaitingForTimer {
                previous,
                stopped,
                submission,
                timer: _,
            }) => MemberRetirement {
                member: RetiringWorker {
                    role,
                    state: RetirementStatus::Drained,
                },
                request: None,
                custody: RetirementReturns::Replacement(PendingWorkerReplacement {
                    previous,
                    stopped,
                    submission,
                }),
            },
            MemberState::Recovering(RecoveringWorker::WaitingForSource { .. })
            | MemberState::Retired => MemberRetirement {
                member: RetiringWorker {
                    role,
                    state: RetirementStatus::Drained,
                },
                request: None,
                custody: RetirementReturns::NoTransfer,
            },
        }
    }
}

pub(in crate::templates) fn retire_worker<Role, W>(
    role: RoleName<Role>,
    current: CurrentWorker<W>,
    initialization: Option<InitializationAttempt>,
    shutdown: Option<ShutdownId>,
) -> (
    RetiringWorker<Role, W>,
    Option<ShutdownEstablished<StopOnShutdown<W>, Here>>,
)
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>: Behavior<Protocol = W::Protocol>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
{
    match shutdown {
        Some(shutdown) => {
            let request = current.shutdown_request(shutdown);
            (
                RetiringWorker {
                    role,
                    state: RetirementStatus::Established {
                        current,
                        initialization,
                        shutdown: WorkerShutdownStatus::Waiting(ShutdownJoin::AwaitingBoth(
                            shutdown,
                        )),
                    },
                },
                Some(request),
            )
        }
        None => (
            RetiringWorker {
                role,
                state: RetirementStatus::Established {
                    current,
                    initialization,
                    shutdown: WorkerShutdownStatus::NotRequested,
                },
            },
            None,
        ),
    }
}

pub(in crate::templates) fn creation_identity<W>(
    settlement: &WorkerCreationSettlement<W>,
) -> Option<(CreationId, CreationKind)>
where
    W: Behavior + BehaviorBase,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>: Behavior<Protocol = W::Protocol>,
{
    match settlement {
        SettledItem::Attempted(ItemSettlement::Accepted(created)) => match created {
            ChildCreationOutcome::Established(child) => Some((child.id(), child.kind())),
            ChildCreationOutcome::Unavailable { id, kind } => Some((*id, *kind)),
            ChildCreationOutcome::InitializationRejected { creation, .. }
            | ChildCreationOutcome::InitializationPanicked { creation }
            | ChildCreationOutcome::HostRejected { creation, .. } => {
                Some((creation.id(), creation.kind()))
            }
        },
        SettledItem::Attempted(ItemSettlement::Rejected { item, .. })
        | SettledItem::Attempted(ItemSettlement::Corrupt { item, .. })
        | SettledItem::Unattempted(item) => Some((item.id(), item.kind())),
        SettledItem::Attempted(ItemSettlement::Blocked { .. }) => None,
    }
}

/// Shared worker-slot diagnostic cause emitted by `PoolCore` and `RetiringWorkers`.
pub(in crate::templates) enum SlotDiagnostic<Role, W, Source, WorkerResult>
where
    Role: Send + Sync,
    W: Behavior + Send,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
{
    WorkerCreationRejected {
        role: RoleName<Role>,
        rejection: WorkerCreationRejection<W>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
    },
    StoppedWorkerEstablished {
        role: RoleName<Role>,
        worker: CurrentWorker<W>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    },
    UnmatchedWorkerReturn {
        id: CreationId,
        kind: CreationKind,
        rejection: WorkerCreationRejection<W>,
    },
    WorkersReturned(CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>),
    AssignmentCorrupt {
        role: RoleName<Role>,
        fault: InterpreterFault,
    },
    WorkerShutdownRejected {
        role: RoleName<Role>,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
    },
    WorkerPreparationFailed {
        role: RoleName<Role>,
        previous: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
        returned_source: Option<Source>,
        error: WorkerPreparationError<Source::WorkerRejection, Source::SourceRejection>,
    },
    WorkerReplacementFailed {
        role: RoleName<Role>,
        previous: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
        submission: WorkerSubmission<W>,
        returned_source: Option<Source>,
        error: WorkerReplacementError,
    },
    UnexpectedInitialization(WorkerInitializationReport<W>),
    UnexpectedCompletion(ChildReport<Completion<WorkerResult>>),
}

/// Shared worker-slot effects accumulated during one lifecycle turn.
pub(in crate::templates) struct SlotEffects<Role, W, Source, WorkerResult>
where
    Role: Send + Sync,
    W: Behavior + BehaviorBase + Send,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
{
    pub(in crate::templates) creates: Creations<CreateChild<BehaviorAddr<W>, StopOnShutdown<W>>>,
    pub(in crate::templates) worker_observations:
        InterpreterRequests<ObserveChild<W::Protocol, ChildHead>>,
    pub(in crate::templates) worker_initializations: InterpreterRequests<InitializeWorker<W>>,
    pub(in crate::templates) worker_preparations: SourceActions<PrepareWorkers<Source, Role, W>>,
    pub(in crate::templates) restart_schedules: SourceActions<ScheduleAfter>,
    pub(in crate::templates) worker_shutdowns:
        InterpreterRequests<ShutdownEstablished<StopOnShutdown<W>, Here>>,
    pub(in crate::templates) lifecycle_changes: Vec<(RoleName<Role>, RoleChange)>,
    pub(in crate::templates) diagnostics: Vec<SlotDiagnostic<Role, W, Source, WorkerResult>>,
}

impl<Role, W, Source, WorkerResult> SlotEffects<Role, W, Source, WorkerResult>
where
    Role: Send + Sync,
    W: Behavior + BehaviorBase + Send,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
{
    pub(in crate::templates) fn new() -> Self {
        Self {
            creates: Creations::empty(),
            worker_observations: InterpreterRequests::empty(),
            worker_initializations: InterpreterRequests::empty(),
            worker_preparations: SourceActions::empty(),
            restart_schedules: SourceActions::empty(),
            worker_shutdowns: InterpreterRequests::empty(),
            lifecycle_changes: Vec::new(),
            diagnostics: Vec::new(),
        }
    }
}

/// Lifecycle continuation after a shared slot transition.
pub(in crate::templates) enum PoolProgress<W>
where
    W: Behavior + BehaviorBase,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
{
    Operating {
        retired_roles: Vec<usize>,
        check_unrecoverable_roles: Vec<usize>,
        ready_slots: Vec<usize>,
    },
    StopPool {
        retired_roles: Vec<usize>,
        remaining_creations: Option<CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>>,
    },
}

impl<W> PoolProgress<W>
where
    W: Behavior + BehaviorBase,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
{
    pub(in crate::templates) const fn operating() -> Self {
        Self::Operating {
            retired_roles: Vec::new(),
            check_unrecoverable_roles: Vec::new(),
            ready_slots: Vec::new(),
        }
    }
}

/// Resolution of an operating `ChildStopped` input against `WorkerSlots`.
pub(in crate::templates) enum WorkerStopResolution<Role, W, Customer, WorkerResult>
where
    W: Behavior + BehaviorBase,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
{
    Handled(PoolProgress<W>),
    JobInterrupted {
        slot: usize,
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        current: CurrentWorker<W>,
        customer: super::assignment::CustomerJob<(), Customer>,
        stopped: ChildStopped<BehaviorAddr<W>>,
        late_completion: Option<ChildReport<Completion<WorkerResult>>>,
    },
}

/// `O(1)`-indexed dense `0..N` role-slot table shared by `FifoPool` and `KeyedPool`.
pub(in crate::templates) struct WorkerSlots<Role, W, WorkerResult, Customer>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    members: Vec<Member<Role, W, WorkerResult, Customer>>,
    creations_to_slot: HashMap<CreationId, usize, RandomState>,
    shutdowns_to_slot: HashMap<ShutdownId, usize, RandomState>,
    timers_to_slot: HashMap<TimerId, usize, RandomState>,
    preparations_to_slot: HashMap<PreparationTicket, usize, RandomState>,
    idle_slots: BTreeSet<usize>,
    waiting_initialization: BTreeSet<usize>,
    waiting_source: BTreeSet<usize>,
    initializing_live: usize,
    non_retired_count: usize,
    temporarily_recoverable_count: usize,
}

impl<Role, W, WorkerResult, Customer> WorkerSlots<Role, W, WorkerResult, Customer>
where
    W: Behavior + BehaviorBase,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
{
    pub(in crate::templates) fn begin(
        prepared: Vec<PreparedWorker<Role, W>>,
        creations: &mut CreationSequence,
    ) -> Result<
        (
            Self,
            Vec<ObserveChild<W::Protocol, ChildHead>>,
            Creations<CreateChild<BehaviorAddr<W>, StopOnShutdown<W>>>,
        ),
        Vec<PreparedWorker<Role, W>>,
    > {
        let mut ids = Vec::with_capacity(prepared.len());
        for _ in 0..prepared.len() {
            let Some(id) = creations.issue() else {
                return Err(prepared);
            };
            ids.push(id);
        }

        let mut observations = Vec::with_capacity(prepared.len());
        let mut workers = Creations::empty();
        let members = prepared
            .into_iter()
            .zip(ids)
            .enumerate()
            .map(|(slot, (prepared, creation))| {
                let (member, worker, observation) = Member::begin_indexed(slot, prepared, creation);
                workers.extend([worker]);
                observations.push(observation);
                member
            })
            .collect();

        Ok((Self::from_members(members), observations, workers))
    }

    pub(in crate::templates) fn from_members(
        members: Vec<Member<Role, W, WorkerResult, Customer>>,
    ) -> Self {
        let count = members.len();
        let mut slots = Self {
            members,
            creations_to_slot: HashMap::with_capacity_and_hasher(count, RandomState::default()),
            shutdowns_to_slot: HashMap::with_hasher(RandomState::default()),
            timers_to_slot: HashMap::with_hasher(RandomState::default()),
            preparations_to_slot: HashMap::with_hasher(RandomState::default()),
            idle_slots: BTreeSet::new(),
            waiting_initialization: BTreeSet::new(),
            waiting_source: BTreeSet::new(),
            initializing_live: 0,
            non_retired_count: 0,
            temporarily_recoverable_count: 0,
        };
        for slot in 0..count {
            slots.index_slot(slot);
        }
        slots
    }

    pub(in crate::templates) fn len(&self) -> usize {
        self.members.len()
    }

    pub(in crate::templates) fn slot(
        &self,
        slot: usize,
    ) -> &Member<Role, W, WorkerResult, Customer> {
        &self.members[slot]
    }

    #[cfg(test)]
    pub(in crate::templates) fn iter(
        &self,
    ) -> core::slice::Iter<'_, Member<Role, W, WorkerResult, Customer>> {
        self.members.iter()
    }

    pub(in crate::templates) fn into_members(self) -> Vec<Member<Role, W, WorkerResult, Customer>> {
        self.members
    }

    pub(in crate::templates) fn find_role_slot(&self, role: &Role) -> Option<usize>
    where
        Role: Eq,
    {
        self.members
            .iter()
            .position(|member| member.role.role() == role)
    }

    pub(in crate::templates) fn available_from(&self, cursor: usize) -> Option<usize> {
        self.idle_slots
            .range(cursor..)
            .next()
            .or_else(|| self.idle_slots.first())
            .copied()
    }

    pub(in crate::templates) fn recoverable_workers<Source>(
        &self,
        recovery: &PoolRecoveryState<Source>,
    ) -> Option<NonZeroUsize> {
        let count = match recovery {
            PoolRecoveryState::Permanent { .. } | PoolRecoveryState::Transient { .. } => {
                self.non_retired_count
            }
            PoolRecoveryState::Temporary { .. } => self.temporarily_recoverable_count,
        };
        NonZeroUsize::new(count)
    }

    pub(in crate::templates) fn creation_slot(&self, child: CreationId) -> Option<usize> {
        self.creations_to_slot.get(&child).copied()
    }

    pub(in crate::templates) fn shutdown_slot(&self, request: ShutdownId) -> Option<usize> {
        self.shutdowns_to_slot.get(&request).copied()
    }

    pub(in crate::templates) fn timer_slot(&self, timer: TimerId) -> Option<usize> {
        self.timers_to_slot.get(&timer).copied()
    }

    pub(in crate::templates) fn preparation_slot(
        &self,
        ticket: PreparationTicket,
    ) -> Option<usize> {
        self.preparations_to_slot.get(&ticket).copied()
    }

    pub(in crate::templates) fn creation_positions(
        &self,
        identities: impl IntoIterator<Item = (CreationId, CreationKind)>,
    ) -> Option<Vec<usize>> {
        distinct_ascending_creation_slots(identities, |id, kind| {
            let slot = self.creation_slot(id)?;
            (self.members[slot].expected_creation() == Some((id, kind))).then_some(slot)
        })
    }

    pub(in crate::templates) fn take_slot(
        &mut self,
        slot: usize,
    ) -> Member<Role, W, WorkerResult, Customer> {
        self.unindex_slot(slot);
        let state = mem::replace(&mut self.members[slot].state, MemberState::Retired);
        Member {
            role: self.members[slot].role.clone(),
            recoveries: self.members[slot].recoveries,
            state,
        }
    }

    pub(in crate::templates) fn put_slot(
        &mut self,
        slot: usize,
        member: Member<Role, W, WorkerResult, Customer>,
    ) {
        self.unindex_slot(slot);
        self.members[slot] = member;
        self.index_slot(slot);
    }

    fn index_slot(&mut self, slot: usize) {
        match &self.members[slot].state {
            MemberState::Creating(worker) => {
                self.creations_to_slot
                    .insert(worker.attempt.creation(), slot);
                self.non_retired_count = self
                    .non_retired_count
                    .checked_add(1)
                    .expect("slot count fits usize");
                self.temporarily_recoverable_count = self
                    .temporarily_recoverable_count
                    .checked_add(1)
                    .expect("slot count fits usize");
            }
            MemberState::Worker(Worker { current, phase }) => {
                self.creations_to_slot
                    .insert(current.attempt.creation(), slot);
                self.non_retired_count = self
                    .non_retired_count
                    .checked_add(1)
                    .expect("slot count fits usize");
                match phase {
                    WorkerPhase::WaitingForInitialization { .. } => {
                        self.waiting_initialization.insert(slot);
                        self.temporarily_recoverable_count = self
                            .temporarily_recoverable_count
                            .checked_add(1)
                            .expect("slot count fits usize");
                    }
                    WorkerPhase::Initializing { stopped, .. } => {
                        if stopped.is_none() {
                            self.initializing_live = self
                                .initializing_live
                                .checked_add(1)
                                .expect("slot count fits usize");
                        }
                        self.temporarily_recoverable_count = self
                            .temporarily_recoverable_count
                            .checked_add(1)
                            .expect("slot count fits usize");
                    }
                    WorkerPhase::Idle => {
                        self.idle_slots.insert(slot);
                        self.temporarily_recoverable_count = self
                            .temporarily_recoverable_count
                            .checked_add(1)
                            .expect("slot count fits usize");
                    }
                    WorkerPhase::Busy(_) => {
                        self.temporarily_recoverable_count = self
                            .temporarily_recoverable_count
                            .checked_add(1)
                            .expect("slot count fits usize");
                    }
                    WorkerPhase::Stopping { join, .. } => {
                        self.shutdowns_to_slot.insert(join.request(), slot);
                    }
                }
            }
            MemberState::Recovering(recovering) => {
                self.non_retired_count = self
                    .non_retired_count
                    .checked_add(1)
                    .expect("slot count fits usize");
                match recovering {
                    RecoveringWorker::WaitingForSource { .. } => {
                        self.waiting_source.insert(slot);
                    }
                    RecoveringWorker::Preparing { preparation, .. } => {
                        self.preparations_to_slot.insert(preparation.ticket(), slot);
                    }
                    RecoveringWorker::Scheduling { timer, .. }
                    | RecoveringWorker::WaitingForTimer { timer, .. } => {
                        self.timers_to_slot.insert(timer.id, slot);
                    }
                }
            }
            MemberState::Retired => {}
        }
    }

    fn unindex_slot(&mut self, slot: usize) {
        match &self.members[slot].state {
            MemberState::Creating(worker) => {
                self.creations_to_slot.remove(&worker.attempt.creation());
                self.non_retired_count = self
                    .non_retired_count
                    .checked_sub(1)
                    .expect("indexed slot was counted");
                self.temporarily_recoverable_count = self
                    .temporarily_recoverable_count
                    .checked_sub(1)
                    .expect("indexed slot was counted");
            }
            MemberState::Worker(Worker { current, phase }) => {
                self.creations_to_slot.remove(&current.attempt.creation());
                self.non_retired_count = self
                    .non_retired_count
                    .checked_sub(1)
                    .expect("indexed slot was counted");
                match phase {
                    WorkerPhase::WaitingForInitialization { .. } => {
                        self.waiting_initialization.remove(&slot);
                        self.temporarily_recoverable_count = self
                            .temporarily_recoverable_count
                            .checked_sub(1)
                            .expect("indexed slot was counted");
                    }
                    WorkerPhase::Initializing { stopped, .. } => {
                        if stopped.is_none() {
                            self.initializing_live = self
                                .initializing_live
                                .checked_sub(1)
                                .expect("indexed slot was counted");
                        }
                        self.temporarily_recoverable_count = self
                            .temporarily_recoverable_count
                            .checked_sub(1)
                            .expect("indexed slot was counted");
                    }
                    WorkerPhase::Idle => {
                        self.idle_slots.remove(&slot);
                        self.temporarily_recoverable_count = self
                            .temporarily_recoverable_count
                            .checked_sub(1)
                            .expect("indexed slot was counted");
                    }
                    WorkerPhase::Busy(_) => {
                        self.temporarily_recoverable_count = self
                            .temporarily_recoverable_count
                            .checked_sub(1)
                            .expect("indexed slot was counted");
                    }
                    WorkerPhase::Stopping { join, .. } => {
                        self.shutdowns_to_slot.remove(&join.request());
                    }
                }
            }
            MemberState::Recovering(recovering) => {
                self.non_retired_count = self
                    .non_retired_count
                    .checked_sub(1)
                    .expect("indexed slot was counted");
                match recovering {
                    RecoveringWorker::WaitingForSource { .. } => {
                        self.waiting_source.remove(&slot);
                    }
                    RecoveringWorker::Preparing { preparation, .. } => {
                        self.preparations_to_slot.remove(&preparation.ticket());
                    }
                    RecoveringWorker::Scheduling { timer, .. }
                    | RecoveringWorker::WaitingForTimer { timer, .. } => {
                        self.timers_to_slot.remove(&timer.id);
                    }
                }
            }
            MemberState::Retired => {}
        }
    }
}

/// Shared pool configuration and monotonic correlation sequences.
pub(in crate::templates) struct PoolCore<Source> {
    pub(in crate::templates) startup: StartupLimit,
    pub(in crate::templates) recovery: PoolRecoveryState<Source>,
    pub(in crate::templates) restarts: RestartBudget,
    pub(in crate::templates) clock: DwellClock,
    pub(in crate::templates) actor_drain: ActorDrainPolicy,
    pub(in crate::templates) creations: CreationSequence,
    pub(in crate::templates) jobs: AcceptedJobSequence,
    pub(in crate::templates) assignments: AssignmentSequence,
    pub(in crate::templates) shutdowns: ShutdownSequence,
    pub(in crate::templates) next_restart_timer: u64,
}

impl<Source> PoolCore<Source> {
    pub(in crate::templates) fn new(
        startup: StartupLimit,
        recovery: PoolRecovery<Source>,
        dwell: Option<QueueDwell>,
        actor_drain: ActorDrainPolicy,
    ) -> Self {
        Self {
            startup,
            recovery: recovery.into(),
            restarts: RestartBudget::empty(),
            clock: DwellClock::new(dwell),
            actor_drain,
            creations: CreationSequence::new(),
            jobs: AcceptedJobSequence::new(),
            assignments: AssignmentSequence::new(),
            shutdowns: ShutdownSequence::new(),
            next_restart_timer: 1,
        }
    }

    pub(in crate::templates) fn issue_shutdown(&mut self) -> Option<ShutdownId> {
        self.shutdowns
            .reserve(1)
            .and_then(|reserved| reserved.into_iter().next())
    }

    pub(in crate::templates) fn issue_restart_timer(&mut self) -> Option<ScheduleKey> {
        ScheduleKey::issue(&mut self.next_restart_timer)
    }

    pub(in crate::templates) fn authorize_waiting<Role, W, WorkerResult, Customer>(
        &self,
        slots: &mut WorkerSlots<Role, W, WorkerResult, Customer>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) where
        Role: Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let Some(available) = self.startup.maximum().checked_sub(slots.initializing_live) else {
            return;
        };
        for _ in 0..available {
            let Some(slot) = slots.waiting_initialization.first().copied() else {
                return;
            };
            let member = slots.take_slot(slot);
            match member.authorize_initialization() {
                Ok((member, request)) => {
                    slots.put_slot(slot, member);
                    effects
                        .worker_initializations
                        .append(InterpreterRequests::one(request));
                }
                Err(member) => {
                    slots.put_slot(slot, member);
                    return;
                }
            }
        }
    }

    pub(in crate::templates) fn prepare_next_waiting<Role, W, WorkerResult, Customer>(
        &mut self,
        slots: &mut WorkerSlots<Role, W, WorkerResult, Customer>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) where
        Role: Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let Some(slot) = slots.waiting_source.first().copied() else {
            return;
        };
        let Some(source) = self.recovery.claim_waiting_source() else {
            return;
        };
        let Member {
            role,
            recoveries,
            state: MemberState::Recovering(RecoveringWorker::WaitingForSource { previous, stopped }),
        } = slots.take_slot(slot)
        else {
            unreachable!("waiting_source index tracks WaitingForSource slots");
        };
        let next = Self::request_preparation(role, recoveries, previous, stopped, source, effects);
        slots.put_slot(slot, next);
    }

    fn request_preparation<Role, W, WorkerResult, Customer>(
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        previous: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
        source: Source,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> Member<Role, W, WorkerResult, Customer>
    where
        Role: Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let (ticket, request) = PrepareWorkers::new(source, role.clone(), Vec::new());
        effects.worker_preparations.send(request);
        Member {
            role,
            recoveries,
            state: MemberState::Recovering(RecoveringWorker::Preparing {
                previous,
                stopped,
                preparation: WorkerPreparationExpectation::issued(ticket),
            }),
        }
    }

    pub(in crate::templates) fn retire_role_after_error<Role, W, WorkerResult, Customer>(
        &mut self,
        slots: &mut WorkerSlots<Role, W, WorkerResult, Customer>,
        slot: usize,
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> PoolProgress<W>
    where
        Role: Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        effects
            .lifecycle_changes
            .push((role.clone(), RoleChange::Retired));
        slots.put_slot(
            slot,
            Member {
                role,
                recoveries,
                state: MemberState::Retired,
            },
        );
        match self.recovery.failure() {
            PoolFailureReaction::RetireRole => {
                self.prepare_next_waiting(slots, effects);
                PoolProgress::Operating {
                    retired_roles: vec![slot],
                    check_unrecoverable_roles: Vec::new(),
                    ready_slots: Vec::new(),
                }
            }
            PoolFailureReaction::StopPool => PoolProgress::StopPool {
                retired_roles: Vec::new(),
                remaining_creations: None,
            },
        }
    }

    pub(in crate::templates) fn recover_worker<Role, W, WorkerResult, Customer>(
        &mut self,
        slots: &mut WorkerSlots<Role, W, WorkerResult, Customer>,
        slot: usize,
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        previous: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> PoolProgress<W>
    where
        Role: Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        match self.recovery.decide(stop_kind(&stopped.outcome)) {
            WorkerRecoveryDecision::PrepareWorker(source) => {
                let member =
                    Self::request_preparation(role, recoveries, previous, stopped, source, effects);
                slots.put_slot(slot, member);
                PoolProgress::operating()
            }
            WorkerRecoveryDecision::WaitForSource => {
                slots.put_slot(
                    slot,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Recovering(RecoveringWorker::WaitingForSource {
                            previous,
                            stopped,
                        }),
                    },
                );
                PoolProgress::operating()
            }
            WorkerRecoveryDecision::RetireRole => {
                effects
                    .lifecycle_changes
                    .push((role.clone(), RoleChange::Retired));
                slots.put_slot(
                    slot,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Retired,
                    },
                );
                PoolProgress::Operating {
                    retired_roles: vec![slot],
                    check_unrecoverable_roles: Vec::new(),
                    ready_slots: Vec::new(),
                }
            }
            WorkerRecoveryDecision::StopPool => {
                effects
                    .lifecycle_changes
                    .push((role.clone(), RoleChange::Retired));
                slots.put_slot(
                    slot,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Retired,
                    },
                );
                PoolProgress::StopPool {
                    retired_roles: Vec::new(),
                    remaining_creations: None,
                }
            }
        }
    }

    pub(in crate::templates) fn continue_after_pre_ready_stop<Role, W, WorkerResult, Customer>(
        &mut self,
        slots: &mut WorkerSlots<Role, W, WorkerResult, Customer>,
        slot: usize,
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        previous: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> PoolProgress<W>
    where
        Role: Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let progress =
            self.recover_worker(slots, slot, role, recoveries, previous, stopped, effects);
        if matches!(progress, PoolProgress::Operating { .. }) {
            self.authorize_waiting(slots, effects);
        }
        progress
    }

    fn reject_replacement<Role, W, WorkerResult, Customer>(
        &mut self,
        slots: &mut WorkerSlots<Role, W, WorkerResult, Customer>,
        slot: usize,
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        previous: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
        submission: WorkerSubmission<W>,
        returned_source: Option<Source>,
        error: WorkerReplacementError,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> PoolProgress<W>
    where
        Role: Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        effects
            .diagnostics
            .push(SlotDiagnostic::WorkerReplacementFailed {
                role: role.clone(),
                previous,
                stopped,
                submission,
                returned_source,
                error,
            });
        self.retire_role_after_error(slots, slot, role, recoveries, effects)
    }

    fn return_source_after_failed_replacement<Role, W, WorkerResult, Customer>(
        &mut self,
        slots: &mut WorkerSlots<Role, W, WorkerResult, Customer>,
        slot: usize,
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        previous: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
        source: Source,
        submission: WorkerSubmission<W>,
        error: WorkerReplacementError,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> PoolProgress<W>
    where
        Role: Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let (returned_source, error) = match self.recovery.restore_source(source) {
            Ok(()) => (None, error),
            Err(source) => (Some(source), WorkerReplacementError::SourceStateCorrupt),
        };
        self.reject_replacement(
            slots,
            slot,
            role,
            recoveries,
            previous,
            stopped,
            submission,
            returned_source,
            error,
            effects,
        )
    }

    fn reject_preparation<Role, W, WorkerResult, Customer>(
        &mut self,
        slots: &mut WorkerSlots<Role, W, WorkerResult, Customer>,
        slot: usize,
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        previous: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
        source: Source,
        error: WorkerPreparationError<Source::WorkerRejection, Source::SourceRejection>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> PoolProgress<W>
    where
        Role: Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let (returned_source, error) = match self.recovery.restore_source(source) {
            Ok(()) => (None, error),
            Err(source) => (Some(source), WorkerPreparationError::SourceStateCorrupt),
        };
        effects
            .diagnostics
            .push(SlotDiagnostic::WorkerPreparationFailed {
                role: role.clone(),
                previous,
                stopped,
                returned_source,
                error,
            });
        self.retire_role_after_error(slots, slot, role, recoveries, effects)
    }

    pub(in crate::templates) fn quarantine_worker<Role, W, WorkerResult, Customer>(
        slots: &mut WorkerSlots<Role, W, WorkerResult, Customer>,
        slot: usize,
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        current: CurrentWorker<W>,
        worker: StoppingWorker,
        shutdown: ShutdownId,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) where
        Role: Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        effects
            .worker_shutdowns
            .append(InterpreterRequests::one(current.shutdown_request(shutdown)));
        slots.put_slot(
            slot,
            Member {
                role,
                recoveries,
                state: MemberState::Worker(Worker {
                    current,
                    phase: WorkerPhase::Stopping {
                        worker,
                        join: ShutdownJoin::AwaitingBoth(shutdown),
                    },
                }),
            },
        );
    }

    pub(in crate::templates) fn stop_or_recover_refusing_worker<Role, W, WorkerResult, Customer>(
        &mut self,
        slots: &mut WorkerSlots<Role, W, WorkerResult, Customer>,
        slot: usize,
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        current: CurrentWorker<W>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> PoolProgress<W>
    where
        Role: Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        if let Some(stopped) = stopped {
            return self.recover_worker(
                slots,
                slot,
                role,
                recoveries,
                current.attempt,
                stopped,
                effects,
            );
        }
        match self.issue_shutdown() {
            Some(shutdown) => {
                Self::quarantine_worker(
                    slots,
                    slot,
                    role,
                    recoveries,
                    current,
                    StoppingWorker::Ready,
                    shutdown,
                    effects,
                );
                PoolProgress::operating()
            }
            None => {
                slots.put_slot(
                    slot,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker {
                            current,
                            phase: WorkerPhase::Idle,
                        }),
                    },
                );
                PoolProgress::StopPool {
                    retired_roles: Vec::new(),
                    remaining_creations: None,
                }
            }
        }
    }

    pub(in crate::templates) fn accept_creations<Role, W, WorkerResult, Customer>(
        &mut self,
        slots: &mut WorkerSlots<Role, W, WorkerResult, Customer>,
        workers: CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> Result<PoolProgress<W>, CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>>
    where
        Role: Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let settlements = match workers.into_settlement() {
            CreationSettlement::Settled(settlements) => settlements,
            CreationSettlement::Rejected {
                creations,
                reason: _,
            } => {
                return self.reject_creation_batch(
                    slots,
                    creations,
                    CreationBatchRejection::NamespaceExhausted,
                    effects,
                );
            }
            CreationSettlement::Corrupt { creations, fault } => {
                return self.reject_creation_batch(
                    slots,
                    creations,
                    CreationBatchRejection::InterpreterCorrupt(fault),
                    effects,
                );
            }
        };
        let identities = settlements
            .iter()
            .map(creation_identity)
            .collect::<Option<Vec<_>>>();
        let Some(positions) =
            identities.and_then(|identities| slots.creation_positions(identities))
        else {
            return Err(CreationsSettled::new(CreationSettlement::Settled(
                settlements,
            )));
        };
        let mut returned: BTreeMap<_, _> = positions.into_iter().zip(settlements).collect();
        let mut retired_roles = Vec::new();
        while let Some((slot, settlement)) = returned.pop_first() {
            let member = slots.take_slot(slot);
            match member.admit_creation(ChildCreationSettled::new(settlement)) {
                WorkerCreationAdmission::WaitingForInitialization { member } => {
                    slots.put_slot(slot, member);
                    self.authorize_waiting(slots, effects);
                }
                WorkerCreationAdmission::StoppedBeforeInitialization {
                    role,
                    recoveries,
                    previous,
                    stopped,
                } => {
                    match self
                        .recover_worker(slots, slot, role, recoveries, previous, stopped, effects)
                    {
                        PoolProgress::Operating {
                            retired_roles: mut newly_retired,
                            ..
                        } => {
                            retired_roles.append(&mut newly_retired);
                        }
                        PoolProgress::StopPool { .. } => {
                            let remaining_creations = (!returned.is_empty()).then(|| {
                                CreationsSettled::new(CreationSettlement::Settled(
                                    returned.into_values().collect(),
                                ))
                            });
                            return Ok(PoolProgress::StopPool {
                                retired_roles,
                                remaining_creations,
                            });
                        }
                    }
                }
                WorkerCreationAdmission::Rejected {
                    member: Member { recoveries, .. },
                    role,
                    rejection,
                    stopped,
                } => {
                    effects
                        .diagnostics
                        .push(SlotDiagnostic::WorkerCreationRejected {
                            role: role.clone(),
                            rejection,
                            stopped,
                        });
                    match self.retire_role_after_error(slots, slot, role, recoveries, effects) {
                        PoolProgress::Operating {
                            retired_roles: mut newly_retired,
                            ..
                        } => {
                            retired_roles.append(&mut newly_retired);
                        }
                        PoolProgress::StopPool { .. } => {
                            let remaining_creations = (!returned.is_empty()).then(|| {
                                CreationsSettled::new(CreationSettlement::Settled(
                                    returned.into_values().collect(),
                                ))
                            });
                            return Ok(PoolProgress::StopPool {
                                retired_roles,
                                remaining_creations,
                            });
                        }
                    }
                }
                WorkerCreationAdmission::Unrelated { member, creation } => {
                    slots.put_slot(slot, member);
                    let returned_workers = CreationsSettled::new(CreationSettlement::Settled(
                        Creations::one(creation.into_settlement()),
                    ));
                    effects
                        .diagnostics
                        .push(SlotDiagnostic::WorkersReturned(returned_workers));
                }
            }
        }
        Ok(PoolProgress::Operating {
            retired_roles,
            check_unrecoverable_roles: Vec::new(),
            ready_slots: Vec::new(),
        })
    }

    fn reject_creation_batch<Role, W, WorkerResult, Customer>(
        &mut self,
        slots: &mut WorkerSlots<Role, W, WorkerResult, Customer>,
        creations: Creations<CreateChild<BehaviorAddr<W>, StopOnShutdown<W>>>,
        rejection: CreationBatchRejection,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> Result<PoolProgress<W>, CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>>
    where
        Role: Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let Some(positions) = slots.creation_positions(
            creations
                .iter()
                .map(|creation| (creation.id(), creation.kind())),
        ) else {
            return Err(rejection.settlement(creations));
        };
        let mut returned: BTreeMap<_, _> = positions.into_iter().zip(creations).collect();
        let mut retired_roles = Vec::new();
        while let Some((slot, creation)) = returned.pop_first() {
            let Member {
                role,
                recoveries,
                state,
            } = slots.take_slot(slot);
            match state {
                MemberState::Creating(worker) => {
                    let (_, returned_worker, _) = creation.into_parts();
                    effects
                        .diagnostics
                        .push(SlotDiagnostic::WorkerCreationRejected {
                            role: role.clone(),
                            rejection: rejection.worker(returned_worker.into_inner()),
                            stopped: worker.stopped,
                        });
                    match self.retire_role_after_error(slots, slot, role, recoveries, effects) {
                        PoolProgress::Operating {
                            retired_roles: mut newly_retired,
                            ..
                        } => {
                            retired_roles.append(&mut newly_retired);
                        }
                        PoolProgress::StopPool { .. } => {
                            let remaining_creations = (!returned.is_empty())
                                .then(|| rejection.settlement(returned.into_values().collect()));
                            return Ok(PoolProgress::StopPool {
                                retired_roles,
                                remaining_creations,
                            });
                        }
                    }
                }
                state => {
                    slots.put_slot(
                        slot,
                        Member {
                            role,
                            recoveries,
                            state,
                        },
                    );
                    let returned_workers = rejection.settlement(Creations::one(creation));
                    effects
                        .diagnostics
                        .push(SlotDiagnostic::WorkersReturned(returned_workers));
                }
            }
        }
        Ok(PoolProgress::Operating {
            retired_roles,
            check_unrecoverable_roles: Vec::new(),
            ready_slots: Vec::new(),
        })
    }

    pub(in crate::templates) fn accept_initialization<Role, W, WorkerResult, Customer>(
        &mut self,
        slots: &mut WorkerSlots<Role, W, WorkerResult, Customer>,
        input: WorkerInitializationReport<W>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> Result<PoolProgress<W>, WorkerInitializationReport<W>>
    where
        Role: Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let Some(slot) = slots.creation_slot(input.worker().creation()) else {
            return Err(input);
        };
        if slots.slot(slot).worker_attempt() != Some(input.worker()) {
            return Err(input);
        }
        let member = slots.take_slot(slot);
        match member.admit_initialization(input) {
            Ok(ReadyMember { member, recovery }) => {
                if let Some(recovery) = recovery {
                    effects
                        .lifecycle_changes
                        .push((member.role.clone(), RoleChange::Restarted { recovery }));
                }
                slots.put_slot(slot, member);
                self.authorize_waiting(slots, effects);
                Ok(PoolProgress::Operating {
                    retired_roles: Vec::new(),
                    check_unrecoverable_roles: Vec::new(),
                    ready_slots: vec![slot],
                })
            }
            Err((member, input)) => {
                let Member {
                    role,
                    recoveries,
                    state,
                } = member;
                let (current, initialization, stopped) = match state {
                    MemberState::Worker(Worker {
                        current,
                        phase:
                            WorkerPhase::Initializing {
                                initialization,
                                stopped,
                            },
                    }) if &current.attempt == input.worker()
                        && &initialization == input.initialization() =>
                    {
                        (current, initialization, stopped)
                    }
                    state => {
                        slots.put_slot(
                            slot,
                            Member {
                                role,
                                recoveries,
                                state,
                            },
                        );
                        return Err(input);
                    }
                };
                match (stopped, input) {
                    (None, WorkerInitializationReport::Stopped { stopped, .. })
                        if stopped.child == current.attempt.creation() =>
                    {
                        Ok(self.continue_after_pre_ready_stop(
                            slots,
                            slot,
                            role,
                            recoveries,
                            current.attempt,
                            stopped,
                            effects,
                        ))
                    }
                    (Some(stopped), returned) => {
                        effects
                            .diagnostics
                            .push(SlotDiagnostic::UnexpectedInitialization(returned));
                        Ok(self.continue_after_pre_ready_stop(
                            slots,
                            slot,
                            role,
                            recoveries,
                            current.attempt,
                            stopped,
                            effects,
                        ))
                    }
                    (
                        None,
                        returned @ (WorkerInitializationReport::EffectsRejected { .. }
                        | WorkerInitializationReport::Stopped { .. }),
                    ) => {
                        effects
                            .diagnostics
                            .push(SlotDiagnostic::UnexpectedInitialization(returned));
                        let Some(shutdown) = self.issue_shutdown() else {
                            slots.put_slot(
                                slot,
                                Member {
                                    role,
                                    recoveries,
                                    state: MemberState::Worker(Worker {
                                        current,
                                        phase: WorkerPhase::Initializing {
                                            initialization,
                                            stopped: None,
                                        },
                                    }),
                                },
                            );
                            return Ok(PoolProgress::StopPool {
                                retired_roles: Vec::new(),
                                remaining_creations: None,
                            });
                        };
                        Self::quarantine_worker(
                            slots,
                            slot,
                            role,
                            recoveries,
                            current,
                            StoppingWorker::Unready,
                            shutdown,
                            effects,
                        );
                        self.authorize_waiting(slots, effects);
                        Ok(PoolProgress::Operating {
                            retired_roles: Vec::new(),
                            check_unrecoverable_roles: vec![slot],
                            ready_slots: Vec::new(),
                        })
                    }
                    (None, WorkerInitializationReport::Ready { .. }) => {
                        unreachable!(
                            "exact readiness was admitted before failed-initialization handling"
                        )
                    }
                }
            }
        }
    }

    pub(in crate::templates) fn accept_worker_preparation_start<Role, W, WorkerResult, Customer>(
        &mut self,
        slots: &mut WorkerSlots<Role, W, WorkerResult, Customer>,
        input: ActionItemResult<PrepareWorkers<Source, Role, W>>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> Result<PoolProgress<W>, ActionItemResult<PrepareWorkers<Source, Role, W>>>
    where
        Role: Eq + Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let Some(slot) = slots.preparation_slot(preparation_start_ticket(&input)) else {
            return Err(input);
        };
        let member = slots.take_slot(slot);
        match member.accept_preparation_start(input) {
            Ok(ControlFlow::Continue(member)) => {
                slots.put_slot(slot, member);
                Ok(PoolProgress::operating())
            }
            Ok(ControlFlow::Break(failed)) => {
                let error = match failed.fault {
                    WorkerPreparationStartFault::InterpreterCorrupt(fault) => {
                        WorkerPreparationError::InterpreterCorrupt(fault)
                    }
                    WorkerPreparationStartFault::InterpretationSkipped => {
                        WorkerPreparationError::InterpretationSkipped
                    }
                };
                Ok(self.reject_preparation(
                    slots,
                    slot,
                    failed.role,
                    failed.recoveries,
                    failed.previous,
                    failed.stopped,
                    failed.source,
                    error,
                    effects,
                ))
            }
            Err((member, input)) => {
                slots.put_slot(slot, member);
                Err(input)
            }
        }
    }

    pub(in crate::templates) fn accept_worker_preparation_return<Role, W, WorkerResult, Customer>(
        &mut self,
        slots: &mut WorkerSlots<Role, W, WorkerResult, Customer>,
        input: WorkerPreparation<Source, Role, W>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> Result<PoolProgress<W>, WorkerPreparation<Source, Role, W>>
    where
        Role: Eq + Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let (limit, release) = match &self.recovery {
            PoolRecoveryState::Permanent { limit, release, .. }
            | PoolRecoveryState::Transient { limit, release, .. } => (*limit, *release),
            PoolRecoveryState::Temporary { .. } => return Err(input),
        };
        let Some(slot) = slots.preparation_slot(input.ticket()) else {
            return Err(input);
        };
        let member = slots.take_slot(slot);
        let prepared = match member.accept_preparation_return(input) {
            Ok(WorkerRecoveryPreparation::Ready(prepared)) => prepared,
            Ok(WorkerRecoveryPreparation::Failed {
                role,
                recoveries,
                previous,
                stopped,
                source,
                error,
            }) => {
                return Ok(self.reject_preparation(
                    slots, slot, role, recoveries, previous, stopped, source, error, effects,
                ));
            }
            Err((member, input)) => {
                slots.put_slot(slot, member);
                return Err(input);
            }
        };
        let PreparedReplacement {
            role,
            mut recoveries,
            previous,
            stopped,
            source,
            submission,
        } = prepared;
        let budget = mem::replace(&mut self.restarts, RestartBudget::empty());
        match admit_restart(
            &mut recoveries,
            budget,
            limit,
            release,
            stopped.at,
            NonZeroUsize::MIN,
        ) {
            RestartAdmission::Proposed(proposal) => {
                let release = match proposal.release() {
                    RecoveryRelease::Immediate => match self.creations.issue() {
                        Some(creation) => Ok(WorkerReplacementRelease::Now(creation)),
                        None => Err(WorkerReplacementError::WorkerCreationsExhausted),
                    },
                    RecoveryRelease::Delayed(delay) => match self.issue_restart_timer() {
                        Some(timer) => Ok(WorkerReplacementRelease::After { timer, delay }),
                        None => Err(WorkerReplacementError::RestartTimersExhausted),
                    },
                };
                let release = match release {
                    Ok(release) => release,
                    Err(error) => {
                        self.restarts = proposal.decline();
                        return Ok(self.return_source_after_failed_replacement(
                            slots, slot, role, recoveries, previous, stopped, source, submission,
                            error, effects,
                        ));
                    }
                };
                if let Err(source) = self.recovery.restore_source(source) {
                    self.restarts = proposal.decline();
                    return Ok(self.reject_replacement(
                        slots,
                        slot,
                        role,
                        recoveries,
                        previous,
                        stopped,
                        submission,
                        Some(source),
                        WorkerReplacementError::SourceStateCorrupt,
                        effects,
                    ));
                }
                let recovery = proposal.ordinal();
                self.restarts = proposal.accept();
                effects
                    .lifecycle_changes
                    .push((role.clone(), RoleChange::RestartAdmitted { recovery }));
                match release {
                    WorkerReplacementRelease::Now(creation) => {
                        let prepared = PreparedWorker { role, submission };
                        let (member, worker, observation) = Member::begin_replacement(
                            prepared,
                            recoveries,
                            previous.creation(),
                            creation,
                        );
                        slots.put_slot(slot, member);
                        effects.creates.extend([worker]);
                        effects
                            .worker_observations
                            .append(InterpreterRequests::one(observation));
                    }
                    WorkerReplacementRelease::After { timer, delay } => {
                        slots.put_slot(
                            slot,
                            Member {
                                role,
                                recoveries,
                                state: MemberState::Recovering(RecoveringWorker::Scheduling {
                                    previous,
                                    stopped,
                                    submission,
                                    timer,
                                }),
                            },
                        );
                        effects.restart_schedules.send(timer.after(delay));
                    }
                }
                self.prepare_next_waiting(slots, effects);
                Ok(PoolProgress::operating())
            }
            RestartAdmission::Denied { budget, reason } => {
                self.restarts = budget;
                Ok(self.return_source_after_failed_replacement(
                    slots,
                    slot,
                    role,
                    recoveries,
                    previous,
                    stopped,
                    source,
                    submission,
                    WorkerReplacementError::RestartDenied(reason),
                    effects,
                ))
            }
        }
    }

    pub(in crate::templates) fn accept_restart_schedule<Role, W, WorkerResult, Customer>(
        &mut self,
        slots: &mut WorkerSlots<Role, W, WorkerResult, Customer>,
        input: ActionItemResult<ScheduleAfter>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> Result<PoolProgress<W>, ActionItemResult<ScheduleAfter>>
    where
        Role: Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let Some(slot) = slots.timer_slot(ScheduleKey::result_id(&input)) else {
            return Err(input);
        };
        let Member {
            role,
            recoveries,
            state,
        } = slots.take_slot(slot);
        let MemberState::Recovering(worker) = state else {
            slots.put_slot(
                slot,
                Member {
                    role,
                    recoveries,
                    state,
                },
            );
            return Err(input);
        };
        match worker.admit_restart_schedule(input) {
            Ok(ControlFlow::Continue(worker)) => {
                slots.put_slot(
                    slot,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Recovering(worker),
                    },
                );
                Ok(PoolProgress::operating())
            }
            Ok(ControlFlow::Break((replacement, settlement))) => {
                let PendingWorkerReplacement {
                    previous,
                    stopped,
                    submission,
                } = replacement;
                Ok(self.reject_replacement(
                    slots,
                    slot,
                    role,
                    recoveries,
                    previous,
                    stopped,
                    submission,
                    None,
                    WorkerReplacementError::RestartScheduleReturned(settlement),
                    effects,
                ))
            }
            Err((worker, settlement)) => {
                slots.put_slot(
                    slot,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Recovering(worker),
                    },
                );
                Err(settlement)
            }
        }
    }

    pub(in crate::templates) fn accept_restart_timer<Role, W, WorkerResult, Customer>(
        &mut self,
        slots: &mut WorkerSlots<Role, W, WorkerResult, Customer>,
        elapsed: TimerElapsed,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> Result<PoolProgress<W>, TimerElapsed>
    where
        Role: Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let Some(slot) = slots.timer_slot(elapsed.id) else {
            return Err(elapsed);
        };
        let Member {
            role,
            recoveries,
            state,
        } = slots.take_slot(slot);
        let MemberState::Recovering(worker) = state else {
            slots.put_slot(
                slot,
                Member {
                    role,
                    recoveries,
                    state,
                },
            );
            return Err(elapsed);
        };
        let replacement = match worker.admit_restart_timer(elapsed) {
            Ok(replacement) => replacement,
            Err((worker, elapsed)) => {
                slots.put_slot(
                    slot,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Recovering(worker),
                    },
                );
                return Err(elapsed);
            }
        };
        let PendingWorkerReplacement {
            previous,
            stopped,
            submission,
        } = replacement;
        let Some(creation) = self.creations.issue() else {
            return Ok(self.reject_replacement(
                slots,
                slot,
                role,
                recoveries,
                previous,
                stopped,
                submission,
                None,
                WorkerReplacementError::WorkerCreationsExhausted,
                effects,
            ));
        };
        let prepared = PreparedWorker { role, submission };
        let (member, worker, observation) =
            Member::begin_replacement(prepared, recoveries, previous.creation(), creation);
        slots.put_slot(slot, member);
        effects.creates.extend([worker]);
        effects
            .worker_observations
            .append(InterpreterRequests::one(observation));
        Ok(PoolProgress::operating())
    }

    fn finish_worker_shutdown<Role, W, WorkerResult, Customer>(
        &mut self,
        slots: &mut WorkerSlots<Role, W, WorkerResult, Customer>,
        slot: usize,
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        current: CurrentWorker<W>,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
        stopped: ChildStopped<BehaviorAddr<W>>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> PoolProgress<W>
    where
        Role: Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        match shutdown {
            EstablishedShutdownResolved::Accepted { .. } => {}
            shutdown @ EstablishedShutdownResolved::Rejected { .. } => {
                effects
                    .diagnostics
                    .push(SlotDiagnostic::WorkerShutdownRejected {
                        role: role.clone(),
                        shutdown,
                    });
            }
        }
        self.recover_worker(
            slots,
            slot,
            role,
            recoveries,
            current.attempt,
            stopped,
            effects,
        )
    }

    pub(in crate::templates) fn accept_worker_shutdown<Role, W, WorkerResult, Customer>(
        &mut self,
        slots: &mut WorkerSlots<Role, W, WorkerResult, Customer>,
        settlement: EstablishedShutdownResolved<W::Protocol>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> Result<PoolProgress<W>, EstablishedShutdownResolved<W::Protocol>>
    where
        Role: Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let Some(slot) = slots.shutdown_slot(settlement.id()) else {
            return Err(settlement);
        };
        let Member {
            role,
            recoveries,
            state,
        } = slots.take_slot(slot);
        let MemberState::Worker(Worker {
            current,
            phase: WorkerPhase::Stopping { worker, join },
        }) = state
        else {
            slots.put_slot(
                slot,
                Member {
                    role,
                    recoveries,
                    state,
                },
            );
            return Err(settlement);
        };
        match join.settled(settlement) {
            Ok(ControlFlow::Continue(join)) => {
                slots.put_slot(
                    slot,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker {
                            current,
                            phase: WorkerPhase::Stopping { worker, join },
                        }),
                    },
                );
                Ok(PoolProgress::operating())
            }
            Ok(ControlFlow::Break((shutdown, stopped))) => Ok(self.finish_worker_shutdown(
                slots, slot, role, recoveries, current, shutdown, stopped, effects,
            )),
            Err((join, settlement)) => {
                slots.put_slot(
                    slot,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker {
                            current,
                            phase: WorkerPhase::Stopping { worker, join },
                        }),
                    },
                );
                Err(settlement)
            }
        }
    }

    pub(in crate::templates) fn accept_worker_stop<Role, W, WorkerResult, Customer>(
        &mut self,
        slots: &mut WorkerSlots<Role, W, WorkerResult, Customer>,
        stopped: ChildStopped<BehaviorAddr<W>>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> Result<WorkerStopResolution<Role, W, Customer, WorkerResult>, ChildStopped<BehaviorAddr<W>>>
    where
        Role: Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let Some(slot) = slots.creation_slot(stopped.child) else {
            return Err(stopped);
        };
        let mut member = slots.take_slot(slot);
        if let Some(early) = member.early_stop() {
            return match early {
                Some(_) => {
                    slots.put_slot(slot, member);
                    Err(stopped)
                }
                None => {
                    *early = Some(stopped);
                    slots.put_slot(slot, member);
                    self.authorize_waiting(slots, effects);
                    Ok(WorkerStopResolution::Handled(PoolProgress::Operating {
                        retired_roles: Vec::new(),
                        check_unrecoverable_roles: vec![slot],
                        ready_slots: Vec::new(),
                    }))
                }
            };
        }
        let Member {
            role,
            recoveries,
            state,
        } = member;
        let MemberState::Worker(Worker { current, phase }) = state else {
            slots.put_slot(
                slot,
                Member {
                    role,
                    recoveries,
                    state,
                },
            );
            return Err(stopped);
        };
        match phase {
            WorkerPhase::WaitingForInitialization { .. } => Ok(WorkerStopResolution::Handled(
                self.continue_after_pre_ready_stop(
                    slots,
                    slot,
                    role,
                    recoveries,
                    current.attempt,
                    stopped,
                    effects,
                ),
            )),
            WorkerPhase::Idle => Ok(WorkerStopResolution::Handled(self.recover_worker(
                slots,
                slot,
                role,
                recoveries,
                current.attempt,
                stopped,
                effects,
            ))),
            WorkerPhase::Busy(assignment) => match assignment.accept_worker_exit(stopped) {
                Ok(super::assignment::WorkerExitOutcome::AwaitingReceipt(assignment)) => {
                    slots.put_slot(
                        slot,
                        Member {
                            role,
                            recoveries,
                            state: MemberState::Worker(Worker {
                                current,
                                phase: WorkerPhase::Busy(assignment),
                            }),
                        },
                    );
                    Ok(WorkerStopResolution::Handled(PoolProgress::operating()))
                }
                Ok(super::assignment::WorkerExitOutcome::JobInterrupted {
                    customer,
                    stopped,
                    late_completion,
                }) => Ok(WorkerStopResolution::JobInterrupted {
                    slot,
                    role,
                    recoveries,
                    current,
                    customer,
                    stopped,
                    late_completion,
                }),
                Err((assignment, stopped)) => {
                    slots.put_slot(
                        slot,
                        Member {
                            role,
                            recoveries,
                            state: MemberState::Worker(Worker {
                                current,
                                phase: WorkerPhase::Busy(assignment),
                            }),
                        },
                    );
                    Err(stopped)
                }
            },
            WorkerPhase::Stopping { worker, join } => match join.stopped(stopped, &current.attempt)
            {
                Ok(ControlFlow::Continue(join)) => {
                    slots.put_slot(
                        slot,
                        Member {
                            role,
                            recoveries,
                            state: MemberState::Worker(Worker {
                                current,
                                phase: WorkerPhase::Stopping { worker, join },
                            }),
                        },
                    );
                    let check_unrecoverable_roles = match worker {
                        StoppingWorker::Unready => vec![slot],
                        StoppingWorker::Ready => Vec::new(),
                    };
                    Ok(WorkerStopResolution::Handled(PoolProgress::Operating {
                        retired_roles: Vec::new(),
                        check_unrecoverable_roles,
                        ready_slots: Vec::new(),
                    }))
                }
                Ok(ControlFlow::Break((shutdown, stopped))) => {
                    Ok(WorkerStopResolution::Handled(self.finish_worker_shutdown(
                        slots, slot, role, recoveries, current, shutdown, stopped, effects,
                    )))
                }
                Err((join, stopped)) => {
                    slots.put_slot(
                        slot,
                        Member {
                            role,
                            recoveries,
                            state: MemberState::Worker(Worker {
                                current,
                                phase: WorkerPhase::Stopping { worker, join },
                            }),
                        },
                    );
                    Err(stopped)
                }
            },
            phase @ WorkerPhase::Initializing { .. } => {
                slots.put_slot(
                    slot,
                    Member {
                        role,
                        recoveries,
                        state: MemberState::Worker(Worker { current, phase }),
                    },
                );
                Err(stopped)
            }
        }
    }

    pub(in crate::templates) fn begin_drain<Role, W, WorkerResult, Customer>(
        &mut self,
        slots: WorkerSlots<Role, W, WorkerResult, Customer>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> (
        DrainLifecycle<Role, W>,
        Vec<(
            RoleName<Role>,
            AssignmentShutdown<Customer, WorkerResult, BehaviorAddr<W>>,
        )>,
    )
    where
        Role: Send + Sync,
        W: Behavior + BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let members = slots.into_members();
        let required = members.iter().filter_map(Member::shutdown_target).count();
        let reserved = self.shutdowns.reserve(required);
        let mut ids = reserved.map(Vec::into_iter);
        let mut retiring = Vec::with_capacity(members.len());
        let mut interrupted_assignments = Vec::new();

        for member in members {
            let role = member.role_name();
            let id = match (&mut ids, member.shutdown_target()) {
                (Some(ids), Some(_)) => ids.next(),
                _ => None,
            };
            let MemberRetirement {
                member,
                request,
                custody,
            } = member.shutdown(id);
            if let Some(request) = request {
                effects
                    .worker_shutdowns
                    .append(InterpreterRequests::one(request));
            }
            match custody {
                RetirementReturns::NoTransfer => {}
                RetirementReturns::Assignment(assignment) => {
                    interrupted_assignments.push((role, assignment));
                }
                RetirementReturns::Replacement(PendingWorkerReplacement {
                    previous,
                    stopped,
                    submission,
                }) => {
                    effects
                        .diagnostics
                        .push(SlotDiagnostic::WorkerReplacementFailed {
                            role,
                            previous,
                            stopped,
                            submission,
                            returned_source: None,
                            error: WorkerReplacementError::PoolShutdown,
                        });
                }
            }
            retiring.push(member);
        }

        let workers = RetiringWorkers::from_workers(retiring);
        let lifecycle = match ids {
            None => DrainLifecycle::ForcedRetirement {
                workers,
                cause: ForcedRetirementCause::WorkerShutdownIdsExhausted,
            },
            Some(_) => match workers.pending_count() {
                None => DrainLifecycle::Stopped,
                Some(_) => {
                    let (deadline, schedule) = ShutdownDeadline::begin(self.actor_drain);
                    if let Some(schedule) = schedule {
                        effects.restart_schedules.send(schedule);
                    }
                    DrainLifecycle::Draining { workers, deadline }
                }
            },
        };
        (lifecycle, interrupted_assignments)
    }
}

/// Shared pool retirement state after admission closes.
pub(in crate::templates) enum DrainLifecycle<Role, W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    Draining {
        workers: RetiringWorkers<Role, W>,
        deadline: ShutdownDeadline,
    },
    Stopped,
    ForcedRetirement {
        workers: RetiringWorkers<Role, W>,
        cause: ForcedRetirementCause,
    },
}

/// `O(1)`-indexed retiring worker table shared by `FifoPool` and `KeyedPool`.
pub(in crate::templates) struct RetiringWorkers<Role, W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    workers: Vec<RetiringWorker<Role, W>>,
    creations_to_slot: HashMap<CreationId, usize, RandomState>,
    shutdowns_to_slot: HashMap<ShutdownId, usize, RandomState>,
    timers_to_slot: HashMap<TimerId, usize, RandomState>,
    preparations_to_slot: HashMap<PreparationTicket, usize, RandomState>,
    waiting_count: usize,
}

impl<Role, W> RetiringWorkers<Role, W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(in crate::templates) fn from_workers(workers: Vec<RetiringWorker<Role, W>>) -> Self {
        let count = workers.len();
        let mut table = Self {
            workers,
            creations_to_slot: HashMap::with_hasher(RandomState::default()),
            shutdowns_to_slot: HashMap::with_hasher(RandomState::default()),
            timers_to_slot: HashMap::with_hasher(RandomState::default()),
            preparations_to_slot: HashMap::with_hasher(RandomState::default()),
            waiting_count: 0,
        };
        for slot in 0..count {
            table.index_slot(slot);
        }
        table
    }

    #[cfg(test)]
    pub(in crate::templates) fn as_slice(&self) -> &[RetiringWorker<Role, W>] {
        &self.workers
    }

    pub(in crate::templates) fn pending_count(&self) -> Option<NonZeroUsize> {
        NonZeroUsize::new(self.waiting_count)
    }

    fn creation_positions(
        &self,
        identities: impl IntoIterator<Item = (CreationId, CreationKind)>,
    ) -> Option<Vec<usize>> {
        distinct_ascending_creation_slots(identities, |id, kind| {
            let &slot = self.creations_to_slot.get(&id)?;
            (self.workers[slot].expected_creation() == Some((id, kind))).then_some(slot)
        })
    }

    fn take_slot(&mut self, slot: usize) -> RetiringWorker<Role, W> {
        self.unindex_slot(slot);
        let state = mem::replace(&mut self.workers[slot].state, RetirementStatus::Drained);
        RetiringWorker {
            role: self.workers[slot].role.clone(),
            state,
        }
    }

    fn put_slot(&mut self, slot: usize, worker: RetiringWorker<Role, W>) {
        self.unindex_slot(slot);
        self.workers[slot] = worker;
        self.index_slot(slot);
    }

    fn index_slot(&mut self, slot: usize) {
        match &self.workers[slot].state {
            RetirementStatus::AwaitingCreation(worker) => {
                self.creations_to_slot
                    .insert(worker.attempt.creation(), slot);
                self.waiting_count = self
                    .waiting_count
                    .checked_add(1)
                    .expect("slot count fits usize");
            }
            RetirementStatus::Established {
                current, shutdown, ..
            } => {
                self.creations_to_slot
                    .insert(current.attempt.creation(), slot);
                if let WorkerShutdownStatus::Waiting(join) = shutdown {
                    self.shutdowns_to_slot.insert(join.request(), slot);
                }
                self.waiting_count = self
                    .waiting_count
                    .checked_add(1)
                    .expect("slot count fits usize");
            }
            RetirementStatus::AwaitingPreparation { preparation, .. } => {
                self.preparations_to_slot.insert(preparation.ticket(), slot);
                self.waiting_count = self
                    .waiting_count
                    .checked_add(1)
                    .expect("slot count fits usize");
            }
            RetirementStatus::AwaitingRestartSchedule { timer, .. } => {
                self.timers_to_slot.insert(timer.id, slot);
                self.waiting_count = self
                    .waiting_count
                    .checked_add(1)
                    .expect("slot count fits usize");
            }
            RetirementStatus::Drained => {}
        }
    }

    fn unindex_slot(&mut self, slot: usize) {
        match &self.workers[slot].state {
            RetirementStatus::AwaitingCreation(worker) => {
                self.creations_to_slot.remove(&worker.attempt.creation());
                self.waiting_count = self
                    .waiting_count
                    .checked_sub(1)
                    .expect("indexed slot was counted");
            }
            RetirementStatus::Established {
                current, shutdown, ..
            } => {
                self.creations_to_slot.remove(&current.attempt.creation());
                if let WorkerShutdownStatus::Waiting(join) = shutdown {
                    self.shutdowns_to_slot.remove(&join.request());
                }
                self.waiting_count = self
                    .waiting_count
                    .checked_sub(1)
                    .expect("indexed slot was counted");
            }
            RetirementStatus::AwaitingPreparation { preparation, .. } => {
                self.preparations_to_slot.remove(&preparation.ticket());
                self.waiting_count = self
                    .waiting_count
                    .checked_sub(1)
                    .expect("indexed slot was counted");
            }
            RetirementStatus::AwaitingRestartSchedule { timer, .. } => {
                self.timers_to_slot.remove(&timer.id);
                self.waiting_count = self
                    .waiting_count
                    .checked_sub(1)
                    .expect("indexed slot was counted");
            }
            RetirementStatus::Drained => {}
        }
    }

    fn continue_with(self, deadline: ShutdownDeadline) -> DrainLifecycle<Role, W> {
        match deadline {
            ShutdownDeadline::NotScheduled(settlement) => DrainLifecycle::ForcedRetirement {
                workers: self,
                cause: ForcedRetirementCause::DeadlineNotScheduled(settlement),
            },
            ShutdownDeadline::Elapsed(elapsed) => DrainLifecycle::ForcedRetirement {
                workers: self,
                cause: ForcedRetirementCause::DeadlineElapsed(elapsed),
            },
            deadline @ (ShutdownDeadline::Unlimited
            | ShutdownDeadline::Scheduling(_)
            | ShutdownDeadline::Waiting(_)) => match self.pending_count() {
                Some(_) => DrainLifecycle::Draining {
                    workers: self,
                    deadline,
                },
                None => DrainLifecycle::Stopped,
            },
        }
    }

    fn retain_custody<Source, WorkerResult>(
        &mut self,
        slot: usize,
        custody: WorkerCustody<Role, W>,
        core: &mut PoolCore<Source>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> Option<ForcedRetirementCause>
    where
        Role: Send + Sync,
        W: BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        match custody {
            WorkerCustody::Running { role, worker } => {
                let shutdown = core.issue_shutdown();
                let exhausted = match shutdown {
                    Some(_) => None,
                    None => Some(ForcedRetirementCause::WorkerShutdownIdsExhausted),
                };
                let (retiring, request) = retire_worker(role, worker, None, shutdown);
                self.put_slot(slot, retiring);
                if let Some(request) = request {
                    effects
                        .worker_shutdowns
                        .append(InterpreterRequests::one(request));
                }
                exhausted
            }
            WorkerCustody::Rejected {
                role,
                rejection,
                stopped,
            } => {
                self.put_slot(
                    slot,
                    RetiringWorker {
                        role: role.clone(),
                        state: RetirementStatus::Drained,
                    },
                );
                effects
                    .diagnostics
                    .push(SlotDiagnostic::WorkerCreationRejected {
                        role,
                        rejection,
                        stopped,
                    });
                None
            }
            WorkerCustody::Stopped {
                role,
                worker,
                stopped,
            } => {
                self.put_slot(
                    slot,
                    RetiringWorker {
                        role: role.clone(),
                        state: RetirementStatus::Drained,
                    },
                );
                effects
                    .diagnostics
                    .push(SlotDiagnostic::StoppedWorkerEstablished {
                        role,
                        worker,
                        stopped,
                    });
                None
            }
        }
    }

    fn record_departure<Source, WorkerResult>(
        departure: WorkerDeparture<Role, W>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) where
        Role: Send + Sync,
        W: BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let WorkerDeparture { role, shutdown } = departure;
        match shutdown {
            EstablishedShutdownResolved::Accepted { .. } => {}
            shutdown @ EstablishedShutdownResolved::Rejected { .. } => {
                effects
                    .diagnostics
                    .push(SlotDiagnostic::WorkerShutdownRejected { role, shutdown });
            }
        }
    }

    pub(in crate::templates) fn accept_creations<Source, WorkerResult>(
        mut self,
        deadline: ShutdownDeadline,
        creations: CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
        core: &mut PoolCore<Source>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> Result<
        DrainLifecycle<Role, W>,
        (
            Self,
            ShutdownDeadline,
            CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
        ),
    >
    where
        Role: Send + Sync,
        W: BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let settlements = match creations.into_settlement() {
            CreationSettlement::Settled(settlements) => settlements,
            CreationSettlement::Rejected {
                creations,
                reason: _,
            } => {
                return self.reject_creation_batch(
                    deadline,
                    creations,
                    CreationBatchRejection::NamespaceExhausted,
                    core,
                    effects,
                );
            }
            CreationSettlement::Corrupt { creations, fault } => {
                return self.reject_creation_batch(
                    deadline,
                    creations,
                    CreationBatchRejection::InterpreterCorrupt(fault),
                    core,
                    effects,
                );
            }
        };
        let identities = settlements
            .iter()
            .map(creation_identity)
            .collect::<Option<Vec<_>>>();
        let Some(positions) = identities.and_then(|identities| self.creation_positions(identities))
        else {
            return Err((
                self,
                deadline,
                CreationsSettled::new(CreationSettlement::Settled(settlements)),
            ));
        };
        let mut received: BTreeMap<_, _> = positions.into_iter().zip(settlements).collect();
        let mut forced = None;
        while let Some((slot, settlement)) = received.pop_first() {
            let worker = self.take_slot(slot);
            match worker.accept_creation(ChildCreationSettled::new(settlement)) {
                Ok(custody) => {
                    let exhausted = self.retain_custody(slot, custody, core, effects);
                    forced = forced.or(exhausted);
                }
                Err((worker, creation)) => {
                    self.put_slot(slot, worker);
                    effects.diagnostics.push(SlotDiagnostic::WorkersReturned(
                        CreationsSettled::new(CreationSettlement::Settled(Creations::one(
                            creation.into_settlement(),
                        ))),
                    ));
                }
            }
        }
        match forced {
            Some(cause) => Ok(DrainLifecycle::ForcedRetirement {
                workers: self,
                cause,
            }),
            None => Ok(self.continue_with(deadline)),
        }
    }

    fn reject_creation_batch<Source, WorkerResult>(
        mut self,
        deadline: ShutdownDeadline,
        creations: Creations<CreateChild<BehaviorAddr<W>, StopOnShutdown<W>>>,
        rejection: CreationBatchRejection,
        core: &mut PoolCore<Source>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> Result<
        DrainLifecycle<Role, W>,
        (
            Self,
            ShutdownDeadline,
            CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
        ),
    >
    where
        Role: Send + Sync,
        W: BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let Some(positions) = self.creation_positions(
            creations
                .iter()
                .map(|creation| (creation.id(), creation.kind())),
        ) else {
            return Err((self, deadline, rejection.settlement(creations)));
        };
        let mut received: BTreeMap<_, _> = positions.into_iter().zip(creations).collect();
        let mut forced = None;
        while let Some((slot, creation)) = received.pop_first() {
            let (id, returned_worker, kind) = creation.into_parts();
            let returned_worker = rejection.worker(returned_worker.into_inner());
            let worker = self.take_slot(slot);
            match worker.accept_creation_rejection(id, kind, returned_worker) {
                Ok(custody) => {
                    let exhausted = self.retain_custody(slot, custody, core, effects);
                    forced = forced.or(exhausted);
                }
                Err((worker, id, kind, rejection)) => {
                    self.put_slot(slot, worker);
                    effects
                        .diagnostics
                        .push(SlotDiagnostic::UnmatchedWorkerReturn {
                            id,
                            kind,
                            rejection,
                        });
                }
            }
        }
        match forced {
            Some(cause) => Ok(DrainLifecycle::ForcedRetirement {
                workers: self,
                cause,
            }),
            None => Ok(self.continue_with(deadline)),
        }
    }

    pub(in crate::templates) fn accept_initialization<Source, WorkerResult>(
        mut self,
        deadline: ShutdownDeadline,
        report: WorkerInitializationReport<W>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> Result<DrainLifecycle<Role, W>, (Self, ShutdownDeadline, WorkerInitializationReport<W>)>
    where
        Role: Send + Sync,
        W: BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let Some(&slot) = self.creations_to_slot.get(&report.worker().creation()) else {
            return Err((self, deadline, report));
        };
        if !self.workers[slot].matches_initialization(&report) {
            return Err((self, deadline, report));
        }
        let RetiringWorker { role, state } = self.take_slot(slot);
        let RetirementStatus::Established {
            current,
            initialization: Some(_),
            shutdown: WorkerShutdownStatus::Waiting(join),
        } = state
        else {
            self.put_slot(slot, RetiringWorker { role, state });
            return Err((self, deadline, report));
        };
        match report {
            WorkerInitializationReport::Stopped {
                worker,
                initialization,
                stopped,
            } => match join.stopped(stopped, &current.attempt) {
                Ok(ControlFlow::Continue(join)) => {
                    self.put_slot(
                        slot,
                        RetiringWorker {
                            role,
                            state: RetirementStatus::Established {
                                current,
                                initialization: None,
                                shutdown: WorkerShutdownStatus::Waiting(join),
                            },
                        },
                    );
                    Ok(self.continue_with(deadline))
                }
                Ok(ControlFlow::Break((shutdown, _))) => {
                    self.put_slot(
                        slot,
                        RetiringWorker {
                            role: role.clone(),
                            state: RetirementStatus::Drained,
                        },
                    );
                    Self::record_departure(WorkerDeparture { role, shutdown }, effects);
                    Ok(self.continue_with(deadline))
                }
                Err((join, stopped)) => {
                    self.put_slot(
                        slot,
                        RetiringWorker {
                            role,
                            state: RetirementStatus::Established {
                                current,
                                initialization: None,
                                shutdown: WorkerShutdownStatus::Waiting(join),
                            },
                        },
                    );
                    Err((
                        self,
                        deadline,
                        WorkerInitializationReport::Stopped {
                            worker,
                            initialization,
                            stopped,
                        },
                    ))
                }
            },
            report => {
                self.put_slot(
                    slot,
                    RetiringWorker {
                        role,
                        state: RetirementStatus::Established {
                            current,
                            initialization: None,
                            shutdown: WorkerShutdownStatus::Waiting(join),
                        },
                    },
                );
                Err((self, deadline, report))
            }
        }
    }

    pub(in crate::templates) fn accept_preparation_start<Source, WorkerResult>(
        mut self,
        deadline: ShutdownDeadline,
        input: ActionItemResult<PrepareWorkers<Source, Role, W>>,
        core: &mut PoolCore<Source>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> Result<
        DrainLifecycle<Role, W>,
        (
            Self,
            ShutdownDeadline,
            ActionItemResult<PrepareWorkers<Source, Role, W>>,
        ),
    >
    where
        Role: Send + Sync,
        W: BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let Some(&slot) = self
            .preparations_to_slot
            .get(&preparation_start_ticket(&input))
        else {
            return Err((self, deadline, input));
        };
        let RetiringWorker { role, state } = self.take_slot(slot);
        let RetirementStatus::AwaitingPreparation {
            recoveries,
            previous,
            stopped,
            preparation,
        } = state
        else {
            self.put_slot(slot, RetiringWorker { role, state });
            return Err((self, deadline, input));
        };
        let drained_role = role.clone();
        match RecoveringWorker::<W>::accept_preparation_start(
            role,
            recoveries,
            previous,
            stopped,
            preparation,
            input,
        ) {
            Ok(ControlFlow::Continue((role, recoveries, previous, stopped, preparation))) => {
                self.put_slot(
                    slot,
                    RetiringWorker {
                        role,
                        state: RetirementStatus::AwaitingPreparation {
                            recoveries,
                            previous,
                            stopped,
                            preparation,
                        },
                    },
                );
                Ok(self.continue_with(deadline))
            }
            Ok(ControlFlow::Break(failed)) => {
                self.put_slot(
                    slot,
                    RetiringWorker {
                        role: drained_role,
                        state: RetirementStatus::Drained,
                    },
                );
                let error = match failed.fault {
                    WorkerPreparationStartFault::InterpreterCorrupt(fault) => {
                        WorkerPreparationError::InterpreterCorrupt(fault)
                    }
                    WorkerPreparationStartFault::InterpretationSkipped => {
                        WorkerPreparationError::InterpretationSkipped
                    }
                };
                let (returned_source, error) = match core.recovery.restore_source(failed.source) {
                    Ok(()) => (None, error),
                    Err(source) => (Some(source), WorkerPreparationError::SourceStateCorrupt),
                };
                effects
                    .diagnostics
                    .push(SlotDiagnostic::WorkerPreparationFailed {
                        role: failed.role,
                        previous: failed.previous,
                        stopped: failed.stopped,
                        returned_source,
                        error,
                    });
                Ok(self.continue_with(deadline))
            }
            Err((role, recoveries, previous, stopped, preparation, input)) => {
                self.put_slot(
                    slot,
                    RetiringWorker {
                        role,
                        state: RetirementStatus::AwaitingPreparation {
                            recoveries,
                            previous,
                            stopped,
                            preparation,
                        },
                    },
                );
                Err((self, deadline, input))
            }
        }
    }

    pub(in crate::templates) fn accept_preparation_return<Source, WorkerResult>(
        mut self,
        deadline: ShutdownDeadline,
        returned: WorkerPreparation<Source, Role, W>,
        core: &mut PoolCore<Source>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> Result<DrainLifecycle<Role, W>, (Self, ShutdownDeadline, WorkerPreparation<Source, Role, W>)>
    where
        Role: Send + Sync,
        W: BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let Some(&slot) = self.preparations_to_slot.get(&returned.ticket()) else {
            return Err((self, deadline, returned));
        };
        let RetiringWorker { role, state } = self.take_slot(slot);
        let RetirementStatus::AwaitingPreparation {
            recoveries,
            previous,
            stopped,
            preparation,
        } = state
        else {
            self.put_slot(slot, RetiringWorker { role, state });
            return Err((self, deadline, returned));
        };
        let drained_role = role.clone();
        let accepted = match RecoveringWorker::<W>::accept_preparation_return(
            role,
            recoveries,
            previous,
            stopped,
            preparation,
            returned,
        ) {
            Ok(accepted) => accepted,
            Err((role, recoveries, previous, stopped, preparation, returned)) => {
                self.put_slot(
                    slot,
                    RetiringWorker {
                        role,
                        state: RetirementStatus::AwaitingPreparation {
                            recoveries,
                            previous,
                            stopped,
                            preparation,
                        },
                    },
                );
                return Err((self, deadline, returned));
            }
        };
        self.put_slot(
            slot,
            RetiringWorker {
                role: drained_role,
                state: RetirementStatus::Drained,
            },
        );
        let diagnostic = match accepted {
            WorkerRecoveryPreparation::Ready(PreparedReplacement {
                role,
                recoveries: _,
                previous,
                stopped,
                source,
                submission,
            }) => {
                let (returned_source, error) = match core.recovery.restore_source(source) {
                    Ok(()) => (None, WorkerReplacementError::PoolShutdown),
                    Err(source) => (Some(source), WorkerReplacementError::SourceStateCorrupt),
                };
                SlotDiagnostic::WorkerReplacementFailed {
                    role,
                    previous,
                    stopped,
                    submission,
                    returned_source,
                    error,
                }
            }
            WorkerRecoveryPreparation::Failed {
                role,
                recoveries: _,
                previous,
                stopped,
                source,
                error,
            } => {
                let (returned_source, error) = match core.recovery.restore_source(source) {
                    Ok(()) => (None, error),
                    Err(source) => (Some(source), WorkerPreparationError::SourceStateCorrupt),
                };
                SlotDiagnostic::WorkerPreparationFailed {
                    role,
                    previous,
                    stopped,
                    returned_source,
                    error,
                }
            }
        };
        effects.diagnostics.push(diagnostic);
        Ok(self.continue_with(deadline))
    }

    pub(in crate::templates) fn accept_worker_exit<Source, WorkerResult>(
        mut self,
        deadline: ShutdownDeadline,
        stopped: ChildStopped<BehaviorAddr<W>>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> Result<DrainLifecycle<Role, W>, (Self, ShutdownDeadline, ChildStopped<BehaviorAddr<W>>)>
    where
        Role: Send + Sync,
        W: BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let Some(&slot) = self.creations_to_slot.get(&stopped.child) else {
            return Err((self, deadline, stopped));
        };
        let worker = self.take_slot(slot);
        match worker.accept_exit(stopped) {
            Ok(ControlFlow::Continue(worker)) => {
                self.put_slot(slot, worker);
                Ok(self.continue_with(deadline))
            }
            Ok(ControlFlow::Break(departure)) => {
                self.put_slot(
                    slot,
                    RetiringWorker {
                        role: departure.role.clone(),
                        state: RetirementStatus::Drained,
                    },
                );
                Self::record_departure(departure, effects);
                Ok(self.continue_with(deadline))
            }
            Err((worker, stopped)) => {
                self.put_slot(slot, worker);
                Err((self, deadline, stopped))
            }
        }
    }

    pub(in crate::templates) fn accept_worker_shutdown<Source, WorkerResult>(
        mut self,
        deadline: ShutdownDeadline,
        settlement: EstablishedShutdownResolved<W::Protocol>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> Result<
        DrainLifecycle<Role, W>,
        (
            Self,
            ShutdownDeadline,
            EstablishedShutdownResolved<W::Protocol>,
        ),
    >
    where
        Role: Send + Sync,
        W: BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let Some(&slot) = self.shutdowns_to_slot.get(&settlement.id()) else {
            return Err((self, deadline, settlement));
        };
        let worker = self.take_slot(slot);
        match worker.accept_shutdown_settlement(settlement) {
            Ok(ControlFlow::Continue(worker)) => {
                self.put_slot(slot, worker);
                Ok(self.continue_with(deadline))
            }
            Ok(ControlFlow::Break(departure)) => {
                self.put_slot(
                    slot,
                    RetiringWorker {
                        role: departure.role.clone(),
                        state: RetirementStatus::Drained,
                    },
                );
                Self::record_departure(departure, effects);
                Ok(self.continue_with(deadline))
            }
            Err((worker, settlement)) => {
                self.put_slot(slot, worker);
                Err((self, deadline, settlement))
            }
        }
    }

    pub(in crate::templates) fn accept_schedule<Source, WorkerResult>(
        mut self,
        mut deadline: ShutdownDeadline,
        settlement: ActionItemResult<ScheduleAfter>,
        effects: &mut SlotEffects<Role, W, Source, WorkerResult>,
    ) -> Result<DrainLifecycle<Role, W>, (Self, ShutdownDeadline, ActionItemResult<ScheduleAfter>)>
    where
        Role: Send + Sync,
        W: BehaviorBase + Send,
        Source: WorkerSource<Role, W>,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        if let Some(&slot) = self
            .timers_to_slot
            .get(&ScheduleKey::result_id(&settlement))
        {
            let RetiringWorker { role, state } = self.take_slot(slot);
            if let RetirementStatus::AwaitingRestartSchedule { replacement, timer } = state {
                if timer.accepts_result(&settlement) {
                    self.put_slot(
                        slot,
                        RetiringWorker {
                            role: role.clone(),
                            state: RetirementStatus::Drained,
                        },
                    );
                    let PendingWorkerReplacement {
                        previous,
                        stopped,
                        submission,
                    } = replacement;
                    effects
                        .diagnostics
                        .push(SlotDiagnostic::WorkerReplacementFailed {
                            role,
                            previous,
                            stopped,
                            submission,
                            returned_source: None,
                            error: WorkerReplacementError::RestartScheduleReturned(settlement),
                        });
                    return Ok(self.continue_with(deadline));
                }
                self.put_slot(
                    slot,
                    RetiringWorker {
                        role,
                        state: RetirementStatus::AwaitingRestartSchedule { replacement, timer },
                    },
                );
            } else {
                self.put_slot(slot, RetiringWorker { role, state });
            }
        }
        match deadline.accept_schedule(settlement) {
            Ok(()) => Ok(self.continue_with(deadline)),
            Err(settlement) => Err((self, deadline, settlement)),
        }
    }

    pub(in crate::templates) fn accept_deadline(
        self,
        mut deadline: ShutdownDeadline,
        elapsed: TimerElapsed,
    ) -> Result<DrainLifecycle<Role, W>, (Self, ShutdownDeadline, TimerElapsed)> {
        match deadline.accept_elapsed(elapsed) {
            Ok(()) => Ok(self.continue_with(deadline)),
            Err(elapsed) => Err((self, deadline, elapsed)),
        }
    }
}

fn distinct_ascending_creation_slots<F>(
    identities: impl IntoIterator<Item = (CreationId, CreationKind)>,
    mut resolve: F,
) -> Option<Vec<usize>>
where
    F: FnMut(CreationId, CreationKind) -> Option<usize>,
{
    let mut positions = Vec::new();
    for (id, kind) in identities {
        let slot = resolve(id, kind)?;
        if let Some(&previous) = positions.last()
            && slot <= previous
        {
            return None;
        }
        positions.push(slot);
    }
    (!positions.is_empty()).then_some(positions)
}

#[cfg(test)]
mod initialization_correlation {
    use std::sync::Arc;

    use behavior::{
        ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase, CreationSequence,
        EndpointAddress, EstablishedActor, EstablishedRecipient, MessageProtocol, Never, NoBirths,
        NoSends, Protocol, User,
    };

    use super::{CurrentWorker, Member, MemberState, RecoveryCount, RoleName, Worker, WorkerPhase};
    use crate::StopOnShutdown;
    use crate::worker::{
        InitializationAttempt, InitializeWorker, WorkerAttempt, WorkerInitializationOutcome,
        WorkerInitializationReport,
    };

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct StartupAddress(u64);

    impl Address for StartupAddress {
        type Nonce = u64;
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct StartupEndpoint(u64);

    impl EndpointAddress for StartupAddress {
        type Established<P>
            = StartupEndpoint
        where
            P: Protocol<Addr = Self>;
        type Installed<B>
            = StartupEndpoint
        where
            B: Behavior<Protocol: Protocol<Addr = Self>>;

        fn recipient<B>(installed: &Self::Installed<B>) -> Self::Established<B::Protocol>
        where
            B: Behavior<Protocol: Protocol<Addr = Self>>,
        {
            *installed
        }

        fn address<P>(endpoint: &StartupEndpoint) -> Self
        where
            P: Protocol<Addr = Self>,
        {
            StartupAddress(endpoint.0)
        }
    }

    struct StartupWorker;

    impl BehaviorBase for StartupWorker {
        type Base = Self;
        fn base(&self) -> &Self::Base {
            self
        }
    }

    impl Behavior for StartupWorker {
        type Protocol = MessageProtocol<StartupAddress, Never>;
        type Event = User<StartupAddress, Never>;
        type Sends = NoSends;
        type Ph = Never;
        type Error = Never;
        type Birth = NoBirths;

        fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
            match event.message {}
        }
    }

    fn issue_initialization(
        worker: WorkerAttempt,
        target: EstablishedRecipient<MessageProtocol<StartupAddress, Never>>,
    ) -> (InitializationAttempt, InitializeWorker<StartupWorker>) {
        let initialization = InitializationAttempt::issued(&worker);
        let request = InitializeWorker::new(worker, initialization.clone(), target);
        (initialization, request)
    }

    #[test]
    fn live_member_returns_a_same_worker_ready_from_another_initialization_attempt() {
        let mut creations = CreationSequence::new();
        let creation = creations
            .issue()
            .expect("one real creation correlation is available");
        let worker = WorkerAttempt::issued(creation);
        let actor = EstablishedActor::<StopOnShutdown<StartupWorker>>::issued(StartupEndpoint(29));
        let expected_actor = actor.clone();
        let (expected_initialization, _original) =
            issue_initialization(worker.clone(), actor.recipient());
        let (foreign_initialization, foreign_request) =
            issue_initialization(worker.clone(), actor.recipient());
        assert_ne!(expected_initialization, foreign_initialization);
        let role = RoleName::new(31_u64);
        let expected_role = role.clone().into_role();
        let member: Member<u64, StartupWorker, Never, Never> = Member {
            role,
            recoveries: RecoveryCount::default(),
            state: MemberState::Worker(Worker {
                current: CurrentWorker::new(worker.clone(), actor),
                phase: WorkerPhase::Initializing {
                    initialization: expected_initialization.clone(),
                    stopped: None,
                },
            }),
        };
        let input = foreign_request.resolve(WorkerInitializationOutcome::Ready);
        let admission = member.admit_initialization(input);
        let Err((returned_member, returned_input)) = admission else {
            panic!("same worker identity cannot substitute a different initialization attempt")
        };
        let Member {
            role,
            recoveries,
            state,
        } = returned_member;
        let MemberState::Worker(Worker { current, phase }) = state else {
            panic!("rejected initialization preserves the complete worker state")
        };
        let WorkerPhase::Initializing {
            initialization,
            stopped,
        } = phase
        else {
            panic!("foreign Ready must not make the original initialization idle")
        };
        let returned_role = role.into_role();
        assert!(Arc::ptr_eq(&returned_role, &expected_role));
        assert_eq!(*returned_role, 31);
        assert_eq!(recoveries, RecoveryCount::default());
        assert_eq!(current.attempt, worker);
        assert_eq!(current.actor, expected_actor);
        assert_eq!(initialization, expected_initialization);
        assert!(stopped.is_none());
        assert_eq!(returned_input.worker(), &worker);
        assert_eq!(returned_input.initialization(), &foreign_initialization);
        assert!(matches!(
            returned_input,
            WorkerInitializationReport::Ready { .. }
        ));
    }
}

#[cfg(test)]
mod preparation_correlation {
    use std::ops::ControlFlow;
    use std::time::Instant;

    use behavior::{
        ChildCreationOutcome, ChildHead, CommittedChild, CreateChild, CreationId, CreationKind,
        CreationSequence, CreationSettlement, Creations, CreationsSettled, EstablishedActor,
        ItemSettlement, MessageProtocol, Never, SettledItem,
    };

    use super::startup_pool_correlation::{StartupAddress, StartupEndpoint, StartupWorker};
    use super::{
        CreatingWorker, CurrentWorker, DrainLifecycle, PoolCore, PoolFailureReaction, PoolProgress,
        PoolRecovery, PreparedWorker, RecoveryCount, RetirementStatus, RetiringWorker,
        RetiringWorkers, RoleName, ShutdownDeadline, ShutdownJoin, SlotDiagnostic, SlotEffects,
        WorkerPreparationExpectation, WorkerReplacementError, WorkerShutdownStatus, WorkerSlots,
    };
    use crate::lifecycle::ActorDrainPolicy;
    use crate::pool::{Assignment, ShutdownSequence};
    use crate::worker::{
        InitializationAttempt, PrepareWorkers, StartupLimit, WorkerAttempt,
        WorkerInitializationOutcome, WorkerInitializationReport, WorkerPreparation, WorkerSource,
        WorkerSubmission,
    };
    use crate::{ChildStopped, EstablishedShutdownResolved, Exit, ShutdownId, StopOnShutdown};

    struct StartupSource;

    impl WorkerSource<u64, StartupWorker> for StartupSource {
        type WorkerRejection = Never;
        type SourceRejection = Never;
    }

    fn retiring_worker(
        role: u64,
        creation: CreationId,
    ) -> (
        RetiringWorker<u64, StartupWorker>,
        WorkerPreparation<StartupSource, u64, StartupWorker>,
    ) {
        let role = RoleName::new(role);
        let (ticket, request) = PrepareWorkers::new(StartupSource, role.clone(), Vec::new());
        let (receipt, starting) = request.start();
        let Ok(preparation) = WorkerPreparationExpectation::issued(ticket).accept_start(&receipt)
        else {
            panic!("the receipt starts its own preparation")
        };
        let ControlFlow::Break(returned) = starting.accept(WorkerSubmission::new(StartupWorker))
        else {
            panic!("one role completes its preparation")
        };
        let worker = RetiringWorker {
            role,
            state: RetirementStatus::AwaitingPreparation {
                recoveries: RecoveryCount::default(),
                previous: WorkerAttempt::issued(creation),
                stopped: ChildStopped::new(creation, Ok(Exit::Normal), Instant::now()),
                preparation,
            },
        };
        (worker, returned)
    }

    #[test]
    fn returned_preparation_drains_only_its_own_worker() {
        let mut creations = CreationSequence::new();
        let first = creations.issue().expect("a first creation is available");
        let second = creations.issue().expect("a second creation is available");
        let (first, _) = retiring_worker(31, first);
        let (second, returned) = retiring_worker(47, second);

        let mut core = PoolCore::new(
            StartupLimit::new(1).expect("one startup slot"),
            PoolRecovery::<StartupSource>::temporary(PoolFailureReaction::RetireRole),
            None,
            ActorDrainPolicy::WaitForActorGraph,
        );
        let mut effects = SlotEffects::<u64, StartupWorker, StartupSource, u16>::new();
        let table = RetiringWorkers::from_workers(vec![first, second]);
        let (deadline, _) = ShutdownDeadline::begin(ActorDrainPolicy::WaitForActorGraph);

        let Ok(DrainLifecycle::Draining { workers, .. }) =
            table.accept_preparation_return(deadline, returned, &mut core, &mut effects)
        else {
            panic!("the second worker accepts its own returned preparation")
        };

        assert_eq!(effects.diagnostics.len(), 1);
        assert!(matches!(
            &effects.diagnostics[0],
            SlotDiagnostic::WorkerReplacementFailed {
                role,
                error: WorkerReplacementError::SourceStateCorrupt,
                ..
            } if role.role() == &47
        ));
        assert!(matches!(
            workers.as_slice(),
            [
                RetiringWorker {
                    state: RetirementStatus::AwaitingPreparation { .. },
                    ..
                },
                RetiringWorker {
                    state: RetirementStatus::Drained,
                    ..
                },
            ]
        ));
    }

    #[test]
    fn shutdown_join_and_retiring_worker_reject_mismatched_identities() {
        let mut shutdowns = ShutdownSequence::new();
        let reserved = shutdowns.reserve(2).expect("two shutdown ids");
        let (first_id, second_id): (ShutdownId, ShutdownId) = (reserved[0], reserved[1]);
        let mut creations = CreationSequence::new();
        let expected_creation = creations.issue().expect("expected creation");
        let foreign_creation = creations.issue().expect("foreign creation");
        let stopped = ChildStopped::new(expected_creation, Ok(Exit::Normal), Instant::now());

        // 1. `ShutdownJoin::AwaitingBoth` rejects a foreign `ShutdownId`.
        let join_both = ShutdownJoin::<
            MessageProtocol<StartupAddress, Assignment<u8>>,
            StartupAddress,
        >::AwaitingBoth(first_id);
        let foreign_settlement = EstablishedShutdownResolved::accepted(second_id);
        let Err((returned_both, returned_foreign)) = join_both.settled(foreign_settlement) else {
            panic!("AwaitingBoth must reject foreign shutdown settlement id")
        };
        assert_eq!(returned_both.request(), first_id);
        assert_eq!(returned_foreign.id(), second_id);
        let Ok(ControlFlow::Continue(awaiting_stop)) =
            returned_both.settled(EstablishedShutdownResolved::accepted(first_id))
        else {
            panic!("AwaitingBoth accepts matching shutdown settlement id")
        };
        assert_eq!(awaiting_stop.request(), first_id);

        // 2. `ShutdownJoin::AwaitingSettlement` rejects a foreign `ShutdownId`.
        let join_settlement = ShutdownJoin::<
            MessageProtocol<StartupAddress, Assignment<u8>>,
            StartupAddress,
        >::AwaitingSettlement {
            request: first_id,
            stopped: stopped.clone(),
        };
        let Err((returned_waiting, _)) =
            join_settlement.settled(EstablishedShutdownResolved::accepted(second_id))
        else {
            panic!("AwaitingSettlement must reject foreign shutdown settlement id")
        };
        let Ok(ControlFlow::Break((matched_settlement, matched_stop))) =
            returned_waiting.settled(EstablishedShutdownResolved::accepted(first_id))
        else {
            panic!("AwaitingSettlement completes when matching shutdown settlement arrives")
        };
        assert_eq!(matched_settlement.id(), first_id);
        assert_eq!(matched_stop, stopped);

        // 3. `RetiringWorker::accept_exit` in `AwaitingCreation` rejects a foreign `ChildStopped`.
        let birth_kind = CreateChild::<StartupAddress, StopOnShutdown<StartupWorker>>::birth(
            expected_creation,
            StopOnShutdown::new(StartupWorker),
        )
        .kind();
        let expected_attempt = WorkerAttempt::issued(expected_creation);
        let awaiting_creation = RetiringWorker::<u64, StartupWorker> {
            role: RoleName::new(7),
            state: RetirementStatus::AwaitingCreation(CreatingWorker {
                initialization: InitializationAttempt::issued(&expected_attempt),
                attempt: expected_attempt,
                kind: birth_kind,
                stopped: None,
            }),
        };
        let foreign_stop = ChildStopped::new(foreign_creation, Ok(Exit::Normal), Instant::now());
        let Err((unchanged, rejected_stop)) = awaiting_creation.accept_exit(foreign_stop) else {
            panic!("AwaitingCreation must reject foreign ChildStopped")
        };
        assert_eq!(rejected_stop.child, foreign_creation);
        let Ok(ControlFlow::Continue(recorded)) = unchanged.accept_exit(stopped) else {
            panic!("AwaitingCreation records its own early ChildStopped")
        };
        assert!(matches!(
            recorded.state,
            RetirementStatus::AwaitingCreation(CreatingWorker {
                stopped: Some(_),
                ..
            })
        ));
    }

    #[test]
    fn retiring_workers_reject_foreign_initialization_attempt_for_same_worker() {
        let mut creations = CreationSequence::new();
        let creation = creations.issue().expect("creation id");
        let mut shutdowns = ShutdownSequence::new();
        let shutdown_id = shutdowns.reserve(1).expect("shutdown id")[0];
        let attempt = WorkerAttempt::issued(creation);
        let expected_init = InitializationAttempt::issued(&attempt);
        let foreign_init = InitializationAttempt::issued(&attempt);
        let actor: EstablishedActor<StopOnShutdown<StartupWorker>> =
            EstablishedActor::issued(StartupEndpoint(77));
        let target = actor.recipient();
        let current = CurrentWorker::new(attempt.clone(), actor);

        let retiring = RetiringWorker {
            role: RoleName::new(11_u64),
            state: RetirementStatus::Established {
                current,
                initialization: Some(expected_init.clone()),
                shutdown: WorkerShutdownStatus::Waiting(ShutdownJoin::AwaitingBoth(shutdown_id)),
            },
        };
        let table = RetiringWorkers::from_workers(vec![retiring]);
        let (deadline, _) = ShutdownDeadline::begin(ActorDrainPolicy::WaitForActorGraph);
        let mut effects = SlotEffects::<u64, StartupWorker, StartupSource, u16>::new();

        // Same `WorkerAttempt` (`current.attempt == *report.worker()`), different `InitializationAttempt`!
        let foreign_request =
            crate::worker::InitializeWorker::new(attempt.clone(), foreign_init, target.clone());
        let foreign_report: WorkerInitializationReport<StartupWorker> =
            foreign_request.resolve(WorkerInitializationOutcome::Stopped(ChildStopped::new(
                creation,
                Ok(Exit::Normal),
                Instant::now(),
            )));
        let Err((table, deadline, _)) =
            table.accept_initialization(deadline, foreign_report, &mut effects)
        else {
            panic!("foreign InitializationAttempt for the same WorkerAttempt must be rejected")
        };
        assert!(matches!(
            table.as_slice(),
            [RetiringWorker {
                state: RetirementStatus::Established {
                    initialization: Some(retained),
                    ..
                },
                ..
            }] if retained == &expected_init
        ));

        // Exact `InitializationAttempt` is accepted and records the worker stop!
        let exact_request = crate::worker::InitializeWorker::new(attempt, expected_init, target);
        let exact_report = exact_request.resolve(WorkerInitializationOutcome::Stopped(
            ChildStopped::new(creation, Ok(Exit::Normal), Instant::now()),
        ));
        let Ok(DrainLifecycle::Draining { workers, .. }) =
            table.accept_initialization(deadline, exact_report, &mut effects)
        else {
            panic!("exact InitializationAttempt is accepted during retirement")
        };
        assert!(matches!(
            workers.as_slice(),
            [RetiringWorker {
                state: RetirementStatus::Established {
                    initialization: None,
                    shutdown: WorkerShutdownStatus::Waiting(
                        ShutdownJoin::AwaitingSettlement { .. }
                    ),
                    ..
                },
                ..
            }]
        ));
    }

    #[test]
    fn stopped_before_initialization_under_stop_pool_preserves_remaining_batch_creations_iff_non_empty()
     {
        let settle_item = |id: CreationId, kind: CreationKind, endpoint: u64| {
            SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::<
                StopOnShutdown<StartupWorker>,
                ChildHead,
            >::Established(
                CommittedChild::new(
                    id,
                    kind,
                    EstablishedActor::issued(StartupEndpoint(endpoint)),
                ),
            )))
        };

        // 1. Two-worker batch where slot 0 stopped before creation settled -> `remaining_creations`
        //    MUST be `Some([slot 1])`, AND `RetiringWorkers::accept_creations` accepts multi-worker batches!
        let mut creations = CreationSequence::new();
        let prepared = vec![
            PreparedWorker {
                role: 10_u64,
                submission: WorkerSubmission::new(StartupWorker),
            },
            PreparedWorker {
                role: 20_u64,
                submission: WorkerSubmission::new(StartupWorker),
            },
        ];
        let (mut slots, _, batch) =
            WorkerSlots::<u64, StartupWorker, u16, ()>::begin(prepared, &mut creations)
                .unwrap_or_else(|_| panic!("two initial workers start"));
        let created_ids: Vec<(CreationId, CreationKind)> =
            batch.iter().map(|c| (c.id(), c.kind())).collect();
        let mut core = PoolCore::new(
            StartupLimit::new(2).expect("two startup slots"),
            PoolRecovery::<StartupSource>::temporary(PoolFailureReaction::StopPool),
            None,
            ActorDrainPolicy::WaitForActorGraph,
        );
        let mut effects = SlotEffects::<u64, StartupWorker, StartupSource, u16>::new();
        let early_stop = ChildStopped::new(created_ids[0].0, Ok(Exit::Normal), Instant::now());
        let _ = core
            .accept_worker_stop(&mut slots, early_stop, &mut effects)
            .unwrap_or_else(|_| panic!("early stop recorded on slot 0"));

        let settled_two = CreationsSettled::new(CreationSettlement::Settled(
            [
                settle_item(created_ids[0].0, created_ids[0].1, 100),
                settle_item(created_ids[1].0, created_ids[1].1, 200),
            ]
            .into_iter()
            .collect(),
        ));
        let Ok(PoolProgress::StopPool {
            retired_roles,
            remaining_creations,
        }) = core.accept_creations(&mut slots, settled_two, &mut effects)
        else {
            panic!("slot 0 early stop under temporary(StopPool) stops the pool")
        };
        assert!(retired_roles.is_empty());
        let Some(remaining_batch) = remaining_creations else {
            panic!("remaining creation for slot 1 must be preserved")
        };
        let CreationSettlement::Settled(remaining_items) = remaining_batch.into_settlement() else {
            panic!("remaining batch is settled")
        };
        assert_eq!(remaining_items.len(), 1);

        // 2. One-worker batch where slot 0 stopped before creation settled -> `remaining_creations`
        //    MUST be `None`!
        let mut single_creations = CreationSequence::new();
        let single_prepared = vec![PreparedWorker {
            role: 10_u64,
            submission: WorkerSubmission::new(StartupWorker),
        }];
        let (mut single_slots, _, single_batch) =
            WorkerSlots::<u64, StartupWorker, u16, ()>::begin(
                single_prepared,
                &mut single_creations,
            )
            .unwrap_or_else(|_| panic!("single worker starts"));
        let single_req = single_batch.iter().next().expect("one creation");
        let (single_id, single_kind) = (single_req.id(), single_req.kind());
        let mut single_core = PoolCore::new(
            StartupLimit::new(1).expect("one startup slot"),
            PoolRecovery::<StartupSource>::temporary(PoolFailureReaction::StopPool),
            None,
            ActorDrainPolicy::WaitForActorGraph,
        );
        let mut single_effects = SlotEffects::<u64, StartupWorker, StartupSource, u16>::new();
        let _ = single_core
            .accept_worker_stop(
                &mut single_slots,
                ChildStopped::new(single_id, Ok(Exit::Normal), Instant::now()),
                &mut single_effects,
            )
            .unwrap_or_else(|_| panic!("single early stop recorded"));
        let settled_one = CreationsSettled::new(CreationSettlement::Settled(Creations::one(
            settle_item(single_id, single_kind, 300),
        )));
        let Ok(PoolProgress::StopPool {
            remaining_creations: single_remaining,
            ..
        }) = single_core.accept_creations(&mut single_slots, settled_one, &mut single_effects)
        else {
            panic!("single early stop under temporary(StopPool) stops the pool")
        };
        assert!(single_remaining.is_none());
    }
}

#[cfg(test)]
pub(in crate::templates) mod startup_pool_correlation {
    use super::CurrentWorker;
    use crate::StopOnShutdown;
    use crate::pool::{Assignment, Completion};
    use crate::worker::{InitializationAttempt, InitializeWorker, WorkerAttempt};
    use behavior::{
        Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase, EndpointAddress,
        EstablishedActor, EstablishedRecipient, InterpreterRequests, MessageProtocol, Never,
        NoBirths, Protocol, ReportToParent, User,
    };

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub(in crate::templates) struct StartupAddress(pub(in crate::templates) u64);
    impl Address for StartupAddress {
        type Nonce = u64;
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub(in crate::templates) struct StartupEndpoint(pub(in crate::templates) u64);
    impl EndpointAddress for StartupAddress {
        type Established<P>
            = StartupEndpoint
        where
            P: Protocol<Addr = Self>;
        type Installed<B>
            = StartupEndpoint
        where
            B: Behavior<Protocol: Protocol<Addr = Self>>;
        fn recipient<B>(installed: &Self::Installed<B>) -> Self::Established<B::Protocol>
        where
            B: Behavior<Protocol: Protocol<Addr = Self>>,
        {
            *installed
        }

        fn address<P>(endpoint: &StartupEndpoint) -> Self
        where
            P: Protocol<Addr = Self>,
        {
            StartupAddress(endpoint.0)
        }
    }

    pub(in crate::templates) struct StartupWorker;
    impl BehaviorBase for StartupWorker {
        type Base = Self;
        fn base(&self) -> &Self::Base {
            self
        }
    }
    impl Behavior for StartupWorker {
        type Protocol = MessageProtocol<StartupAddress, Assignment<u8>>;
        type Event = User<StartupAddress, Assignment<u8>>;
        type Sends = InterpreterRequests<ReportToParent<Completion<u16>>>;
        type Ph = Never;
        type Error = Never;
        type Birth = NoBirths;
        fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
            let result = u16::from(*event.message.payload());
            Ok(Actions::cont().with_send(event.message.complete(result)))
        }
    }

    pub(in crate::templates) fn issue_initialization(
        worker: WorkerAttempt,
        target: EstablishedRecipient<MessageProtocol<StartupAddress, Assignment<u8>>>,
    ) -> (InitializationAttempt, InitializeWorker<StartupWorker>) {
        let initialization = InitializationAttempt::issued(&worker);
        let request = InitializeWorker::new(worker, initialization.clone(), target);
        (initialization, request)
    }

    pub(in crate::templates) fn assert_current_worker(
        current: &CurrentWorker<StartupWorker>,
        worker: &WorkerAttempt,
        actor: &EstablishedActor<StopOnShutdown<StartupWorker>>,
    ) {
        assert_eq!(&current.attempt, worker);
        assert_eq!(&current.actor, actor);
    }
}
