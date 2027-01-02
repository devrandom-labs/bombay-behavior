//! Closed StableProxy lifecycle states, exact worker custody, and proxy creation resolution.

use core::ops::ControlFlow;

use behavior::{
    Address, Behavior, BehaviorAddr, ChildCreationOutcome, CreateChild, CreationId, CreationKind,
    CreationSequence, CreationSettlement, CreationsSettled, EndpointAddress, EstablishedActor,
    Here, Ingress, InjectEvent, ItemSettlement, SettledItem,
};

use crate::protocol::ChildCreationSettlement;
use crate::worker::{
    InitializationAttempt, WorkerAttempt, WorkerCreationOutcome, WorkerCreationRejection,
    WorkerInitializationFailure, WorkerInitializationReport, settle_worker_creation,
};
use crate::{
    ChildStopped, EstablishedShutdownResolved, ShutdownEstablished, ShutdownId, ShutdownRequested,
    StopOnShutdown,
};

use super::{ProxyDrain, ProxyPhase, StableProxy};

pub(super) enum WorkerStartKind {
    Initial(super::protocol::InitialOwner),
    Replacement {
        replaces: WorkerAttempt,
        predecessor_shutdown: PredecessorShutdown,
    },
}

pub(super) enum PredecessorShutdown {
    Settled,
    Awaiting { id: ShutdownId },
}

pub(super) enum ReplacementCompletion<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    Ready {
        worker: CurrentWorker<W>,
        result: WorkerStartResult<W>,
    },
    ReadyAfterStop {
        worker: WorkerAttempt,
        result: WorkerStartResult<W>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    },
    Empty {
        worker: WorkerAttempt,
        result: WorkerStartResult<W>,
    },
}

pub(super) enum ProxyReplacement<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    ReturningPredecessor {
        departure: WorkerStopping<W>,
        successor: PendingWorker,
        creation: CreateChild<BehaviorAddr<StopOnShutdown<W>>, StopOnShutdown<W>>,
    },
    SuccessorResultAwaitingShutdown {
        replaces: WorkerAttempt,
        shutdown: ShutdownId,
        completion: ReplacementCompletion<W>,
    },
}

pub(super) enum WorkerStartPhase<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    Creating {
        worker: PendingWorker,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
    },
    Initializing {
        worker: CurrentWorker<W>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
    },
    ReturningWorker {
        departure: WorkerStopping<W>,
        failure: WorkerInitializationFailure,
    },
}

pub(super) struct WorkerStart<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(super) kind: WorkerStartKind,
    pub(super) phase: WorkerStartPhase<W>,
}

pub(super) enum WorkerInitializationShutdown<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    Departing {
        initialization: Option<WorkerInitializationRetirement<W>>,
        departure: WorkerStopping<W>,
    },
    WaitingForInitialization {
        worker: CurrentWorker<W>,
        shutdown: Option<EstablishedShutdownResolved<W::Protocol>>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    },
}

#[expect(
    dead_code,
    reason = "Bombay retirement custody moves the complete stopped StableProxy"
)]
pub(super) enum WorkerInitializationRetirement<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    Initialized,
    EffectsRejected {
        failure: WorkerInitializationFailure,
    },
    Stopped {
        initialization_stop: Option<ChildStopped<BehaviorAddr<W>>>,
    },
}

#[expect(
    dead_code,
    reason = "Bombay retirement custody moves the complete stopped StableProxy"
)]
pub(super) enum WorkerStartRetirement<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    Result(WorkerStartResult<W>),
    Initialization {
        initialization: WorkerInitializationRetirement<W>,
        worker: CurrentWorker<W>,
        shutdown: Option<EstablishedShutdownResolved<W::Protocol>>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    },
    ReadyWorker {
        result: WorkerStartResult<W>,
        departure: StoppedWorker<W>,
    },
    ReplacementCompletion(ReplacementCompletion<W>),
}

#[expect(
    dead_code,
    reason = "Bombay retirement custody moves the complete stopped StableProxy"
)]
pub(super) enum ProxyRetirement<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    Empty {
        previous: Option<WorkerAttempt>,
    },
    ReplacementCancelled {
        replaces: WorkerAttempt,
        successor: WorkerAttempt,
        predecessor: StoppedWorker<W>,
    },
    Worker(StoppedWorker<W>),
    WorkerStart {
        replaces: Option<WorkerAttempt>,
        retirement: WorkerStartRetirement<W>,
    },
    ReplacementAfterPredecessor {
        replaces: WorkerAttempt,
        predecessor: EstablishedShutdownResolved<W::Protocol>,
        retirement: WorkerStartRetirement<W>,
    },
}

pub(super) enum ProxyShutdown<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    WaitingForCreation(WorkerStart<W>),
    ReturningWorker(WorkerStopping<W>),
    ReturningWorkerStart {
        kind: WorkerStartKind,
        departure: WorkerStopping<W>,
        failure: WorkerInitializationFailure,
    },
    ReturningPredecessor {
        departure: WorkerStopping<W>,
        replaces: WorkerAttempt,
        successor: WorkerAttempt,
    },
    ReturningSuccessor {
        replaces: WorkerAttempt,
        predecessor: PredecessorReturn<W>,
        departure: WorkerStopping<W>,
        result: WorkerStartResult<W>,
    },
    Initializing {
        kind: WorkerStartKind,
        initialization: WorkerInitializationShutdown<W>,
    },
    WaitingForPredecessor {
        replaces: WorkerAttempt,
        shutdown: ShutdownId,
        retirement: WorkerStartRetirement<W>,
    },
}

impl<W> ProxyShutdown<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    /// Settle the predecessor's shutdown if `resolved` names it and the
    /// successor is still starting.
    ///
    /// Once the successor has a result, [`Self::ReturningSuccessor`] and
    /// [`Self::WaitingForPredecessor`] keep the resolution themselves.
    pub(super) fn settle_predecessor(self, resolved: ShutdownId) -> Result<Self, Self> {
        let settle = |kind| match kind {
            WorkerStartKind::Replacement {
                replaces,
                predecessor_shutdown: PredecessorShutdown::Awaiting { id },
            } if id == resolved => Ok(WorkerStartKind::Replacement {
                replaces,
                predecessor_shutdown: PredecessorShutdown::Settled,
            }),
            kind => Err(kind),
        };
        match self {
            Self::WaitingForCreation(WorkerStart { kind, phase }) => match settle(kind) {
                Ok(kind) => Ok(Self::WaitingForCreation(WorkerStart { kind, phase })),
                Err(kind) => Err(Self::WaitingForCreation(WorkerStart { kind, phase })),
            },
            Self::ReturningWorkerStart {
                kind,
                departure,
                failure,
            } => match settle(kind) {
                Ok(kind) => Ok(Self::ReturningWorkerStart {
                    kind,
                    departure,
                    failure,
                }),
                Err(kind) => Err(Self::ReturningWorkerStart {
                    kind,
                    departure,
                    failure,
                }),
            },
            Self::Initializing {
                kind,
                initialization,
            } => match settle(kind) {
                Ok(kind) => Ok(Self::Initializing {
                    kind,
                    initialization,
                }),
                Err(kind) => Err(Self::Initializing {
                    kind,
                    initialization,
                }),
            },
            shutdown @ (Self::ReturningWorker(_)
            | Self::ReturningPredecessor { .. }
            | Self::ReturningSuccessor { .. }
            | Self::WaitingForPredecessor { .. }) => Err(shutdown),
        }
    }
}

pub(super) enum PredecessorReturn<W>
where
    W: Behavior,
{
    Awaiting {
        shutdown: ShutdownId,
    },
    Returned {
        resolution: EstablishedShutdownResolved<W::Protocol>,
    },
}

pub(super) enum ProxyState<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    Dormant,
    Starting(WorkerStart<W>),
    Ready { worker: CurrentWorker<W> },
    EmptyInitial,
    EmptyAfter { previous: WorkerAttempt },
    Replacing(ProxyReplacement<W>),
    ShuttingDown(ProxyShutdown<W>),
    Stopped(ProxyRetirement<W>),
}

impl<W> ProxyState<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(super) const fn phase(&self) -> ProxyPhase {
        match self {
            Self::Dormant => ProxyPhase::Dormant,
            Self::Starting(start) => match &start.phase {
                WorkerStartPhase::Creating { .. } => ProxyPhase::Creating,
                WorkerStartPhase::Initializing { .. } => ProxyPhase::Initializing,
                WorkerStartPhase::ReturningWorker { .. } => ProxyPhase::ReturningWorker,
            },
            Self::Ready { .. } => ProxyPhase::Ready,
            Self::EmptyInitial => ProxyPhase::EmptyInitial,
            Self::EmptyAfter { .. } => ProxyPhase::EmptyAfter,
            Self::Replacing(_) => ProxyPhase::Replacing,
            Self::ShuttingDown(_) => ProxyPhase::ShuttingDown,
            Self::Stopped(_) => ProxyPhase::Stopped,
        }
    }
}

/// Complete result of one owner-submitted worker start.
pub enum WorkerStartResult<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>: Behavior<Protocol = W::Protocol, Ph = W::Ph, Birth = W::Birth>,
{
    /// Worker creation rejected before a worker was committed.
    CreationRejected {
        rejection: WorkerCreationRejection<W>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
    },
    /// The committed worker became ready and may receive service commands.
    Ready { attempt: WorkerAttempt },
    /// A committed worker could not become available.
    Unavailable {
        attempt: WorkerAttempt,
        drain: ProxyDrain<W>,
    },
}

pub(super) struct PendingWorker {
    attempt: WorkerAttempt,
    initialization: InitializationAttempt,
    kind: CreationKind,
}

impl PendingWorker {
    pub(super) fn birth<W>(
        creations: &mut CreationSequence,
        worker: W,
    ) -> Result<
        (
            Self,
            CreateChild<BehaviorAddr<StopOnShutdown<W>>, StopOnShutdown<W>>,
        ),
        W,
    >
    where
        W: Behavior,
    {
        let Some(creation) = creations.issue() else {
            return Err(worker);
        };
        let request = CreateChild::birth(creation, StopOnShutdown::new(worker));
        Ok(Self::await_creation(request))
    }

    pub(super) fn replacement<W>(
        creations: &mut CreationSequence,
        previous: CreationId,
        worker: W,
    ) -> Result<
        (
            Self,
            CreateChild<BehaviorAddr<StopOnShutdown<W>>, StopOnShutdown<W>>,
        ),
        W,
    >
    where
        W: Behavior,
    {
        let Some(creation) = creations.issue() else {
            return Err(worker);
        };
        let request = CreateChild::replacement(creation, previous, StopOnShutdown::new(worker));
        Ok(Self::await_creation(request))
    }

    fn await_creation<W>(
        request: CreateChild<BehaviorAddr<StopOnShutdown<W>>, StopOnShutdown<W>>,
    ) -> (
        Self,
        CreateChild<BehaviorAddr<StopOnShutdown<W>>, StopOnShutdown<W>>,
    )
    where
        W: Behavior,
    {
        let creation = request.id();
        let kind = request.kind();
        let attempt = WorkerAttempt::issued(creation);
        let initialization = InitializationAttempt::issued(&attempt);
        (
            Self {
                attempt,
                initialization,
                kind,
            },
            request,
        )
    }

    pub(super) const fn creation(&self) -> CreationId {
        self.attempt.creation()
    }

    pub(super) fn cancel<W>(
        self,
        creation: CreateChild<BehaviorAddr<StopOnShutdown<W>>, StopOnShutdown<W>>,
    ) -> (WorkerAttempt, W)
    where
        W: Behavior,
    {
        let (_, worker, _) = creation.into_parts();
        (self.attempt, worker.into_inner())
    }

    pub(super) fn admit_stop<A>(
        &self,
        stopped: ChildStopped<A>,
    ) -> Result<ChildStopped<A>, ChildStopped<A>>
    where
        A: Address,
    {
        if stopped.child == self.attempt.creation() {
            Ok(stopped)
        } else {
            Err(stopped)
        }
    }

    fn admit_creation<W>(
        &self,
        settlement: ChildCreationSettlement<BehaviorAddr<W>, StopOnShutdown<W>>,
    ) -> Result<
        ChildCreationSettlement<BehaviorAddr<W>, StopOnShutdown<W>>,
        ChildCreationSettlement<BehaviorAddr<W>, StopOnShutdown<W>>,
    >
    where
        W: Behavior,
        BehaviorAddr<W>: EndpointAddress,
    {
        let received = match &settlement {
            SettledItem::Unattempted(creation) => (creation.id(), creation.kind()),
            SettledItem::Attempted(ItemSettlement::Rejected { item, .. })
            | SettledItem::Attempted(ItemSettlement::Blocked { item, .. })
            | SettledItem::Attempted(ItemSettlement::Corrupt { item, .. }) => {
                (item.id(), item.kind())
            }
            SettledItem::Attempted(ItemSettlement::Accepted(creation)) => match creation {
                ChildCreationOutcome::Established(child) => (child.id(), child.kind()),
                ChildCreationOutcome::Unavailable { id, kind } => (*id, *kind),
                ChildCreationOutcome::InitializationRejected { creation, .. }
                | ChildCreationOutcome::InitializationPanicked { creation }
                | ChildCreationOutcome::HostRejected { creation, .. } => {
                    (creation.id(), creation.kind())
                }
            },
        };
        if received == (self.attempt.creation(), self.kind) {
            Ok(settlement)
        } else {
            Err(settlement)
        }
    }
}

enum WorkerShutdown<P>
where
    P: behavior::Protocol,
{
    Requested(ShutdownId),
    Settled(EstablishedShutdownResolved<P>),
}

pub(super) struct WorkerStopping<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    worker: CurrentWorker<W>,
    shutdown: WorkerShutdown<W::Protocol>,
    stopped: Option<ChildStopped<BehaviorAddr<W>>>,
}

pub(super) struct StoppedWorker<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(super) worker: CurrentWorker<W>,
    pub(super) shutdown: EstablishedShutdownResolved<W::Protocol>,
    pub(super) stopped: ChildStopped<BehaviorAddr<W>>,
}

impl<W> WorkerStopping<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(super) const fn worker(&self) -> &CurrentWorker<W> {
        &self.worker
    }

    pub(super) const fn stopped(&self) -> Option<&ChildStopped<BehaviorAddr<W>>> {
        self.stopped.as_ref()
    }

    pub(super) fn begin(
        worker: CurrentWorker<W>,
    ) -> (Self, ShutdownEstablished<StopOnShutdown<W>, Here>)
    where
        StopOnShutdown<W>: Behavior<Protocol = W::Protocol>,
        <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    {
        let shutdown = ShutdownEstablished::new(
            ShutdownId(worker.attempt.creation().get()),
            worker.actor.clone(),
            Ingress::new(),
        );
        (
            Self {
                worker,
                shutdown: WorkerShutdown::Requested(shutdown.id),
                stopped: None,
            },
            shutdown,
        )
    }

    pub(super) fn shutdown_resolved(
        self,
        input: EstablishedShutdownResolved<W::Protocol>,
    ) -> Result<ControlFlow<StoppedWorker<W>, Self>, (Self, EstablishedShutdownResolved<W::Protocol>)>
    {
        let Self {
            worker,
            shutdown,
            stopped,
        } = self;
        match shutdown {
            WorkerShutdown::Requested(expected) if input.id() == expected => Ok(Self {
                worker,
                shutdown: WorkerShutdown::Settled(input),
                stopped,
            }
            .complete()),
            shutdown => Err((
                Self {
                    worker,
                    shutdown,
                    stopped,
                },
                input,
            )),
        }
    }

    pub(super) fn worker_stopped(
        self,
        input: ChildStopped<BehaviorAddr<W>>,
    ) -> Result<ControlFlow<StoppedWorker<W>, Self>, (Self, ChildStopped<BehaviorAddr<W>>)> {
        let Self {
            worker,
            shutdown,
            stopped,
        } = self;
        match stopped {
            None => match worker.admit_stop(input) {
                Ok(stopped) => Ok(Self {
                    worker,
                    shutdown,
                    stopped: Some(stopped),
                }
                .complete()),
                Err(input) => Err((
                    Self {
                        worker,
                        shutdown,
                        stopped: None,
                    },
                    input,
                )),
            },
            Some(stopped) => Err((
                Self {
                    worker,
                    shutdown,
                    stopped: Some(stopped),
                },
                input,
            )),
        }
    }

    pub(super) fn into_stopped_before_shutdown(
        self,
    ) -> Result<(CurrentWorker<W>, ShutdownId, ChildStopped<BehaviorAddr<W>>), Self> {
        match (self.shutdown, self.stopped) {
            (WorkerShutdown::Requested(shutdown), Some(stopped)) => {
                Ok((self.worker, shutdown, stopped))
            }
            (shutdown, stopped) => Err(Self {
                worker: self.worker,
                shutdown,
                stopped,
            }),
        }
    }

    fn complete(self) -> ControlFlow<StoppedWorker<W>, Self> {
        match (self.shutdown, self.stopped) {
            (WorkerShutdown::Settled(shutdown), Some(stopped)) => {
                ControlFlow::Break(StoppedWorker {
                    worker: self.worker,
                    shutdown,
                    stopped,
                })
            }
            (shutdown, stopped) => ControlFlow::Continue(Self {
                worker: self.worker,
                shutdown,
                stopped,
            }),
        }
    }
}

pub(super) struct CurrentWorker<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(super) attempt: WorkerAttempt,
    pub(super) initialization: InitializationAttempt,
    pub(super) actor: EstablishedActor<StopOnShutdown<W>>,
}

impl<W> CurrentWorker<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(super) fn admit_stop(
        &self,
        stopped: ChildStopped<BehaviorAddr<W>>,
    ) -> Result<ChildStopped<BehaviorAddr<W>>, ChildStopped<BehaviorAddr<W>>> {
        if stopped.child == self.attempt.creation() {
            Ok(stopped)
        } else {
            Err(stopped)
        }
    }

    pub(super) fn admit_initialization(
        &self,
        input: WorkerInitializationReport<W>,
    ) -> Result<WorkerInitializationReport<W>, WorkerInitializationReport<W>> {
        match (input.worker(), input.initialization()) {
            (worker, initialization)
                if worker == &self.attempt && initialization == &self.initialization =>
            {
                Ok(input)
            }
            _ => Err(input),
        }
    }
}

pub(super) enum WorkerCreation<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    Initializing {
        worker: CurrentWorker<W>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
    },
    Rejected {
        rejection: WorkerCreationRejection<W>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
    },
    Unexpected {
        worker: PendingWorker,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
        workers: CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    },
}

impl PendingWorker {
    pub(super) fn created<W>(
        self,
        workers: CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
    ) -> WorkerCreation<W>
    where
        W: Behavior,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    {
        match workers.into_settlement() {
            CreationSettlement::Rejected { creations, reason } => {
                let creation = match creations.into_one() {
                    Ok(creation) => creation,
                    Err(creations) => {
                        return WorkerCreation::Unexpected {
                            worker: self,
                            stopped,
                            workers: CreationsSettled::new(CreationSettlement::Rejected {
                                creations,
                                reason,
                            }),
                        };
                    }
                };
                if (creation.id(), creation.kind()) != (self.creation(), self.kind) {
                    return WorkerCreation::Unexpected {
                        worker: self,
                        stopped,
                        workers: CreationsSettled::new(CreationSettlement::Rejected {
                            creations: behavior::Creations::one(creation),
                            reason,
                        }),
                    };
                }
                let (_, worker, _) = creation.into_parts();
                WorkerCreation::Rejected {
                    rejection: WorkerCreationRejection::NamespaceExhausted {
                        worker: worker.into_inner(),
                    },
                    stopped,
                }
            }
            CreationSettlement::Settled(settlements) => {
                let settlement = match settlements.into_one() {
                    Ok(settlement) => settlement,
                    Err(settlements) => {
                        return WorkerCreation::Unexpected {
                            worker: self,
                            stopped,
                            workers: CreationsSettled::new(CreationSettlement::Settled(
                                settlements,
                            )),
                        };
                    }
                };
                self.created_one(settlement, stopped)
            }
            settlement @ CreationSettlement::Corrupt { .. } => WorkerCreation::Unexpected {
                worker: self,
                stopped,
                workers: CreationsSettled::new(settlement),
            },
        }
    }

    fn created_one<W>(
        self,
        worker: ChildCreationSettlement<BehaviorAddr<W>, StopOnShutdown<W>>,
        stopped: Option<ChildStopped<BehaviorAddr<W>>>,
    ) -> WorkerCreation<W>
    where
        W: Behavior,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>:
            Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    {
        match self.admit_creation(worker) {
            Ok(settlement) => match settle_worker_creation(settlement) {
                WorkerCreationOutcome::Established(actor) => WorkerCreation::Initializing {
                    worker: CurrentWorker {
                        attempt: self.attempt,
                        initialization: self.initialization,
                        actor,
                    },
                    stopped,
                },
                WorkerCreationOutcome::Rejected(rejection) => {
                    WorkerCreation::Rejected { rejection, stopped }
                }
            },
            Err(settlement) => WorkerCreation::Unexpected {
                worker: self,
                stopped,
                workers: CreationsSettled::new(CreationSettlement::Settled(
                    behavior::Creations::one(settlement),
                )),
            },
        }
    }
}

pub(crate) enum StableProxyCreation<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Committed(EstablishedActor<StableProxy<Worker>>),
    Rejected(ChildCreationSettlement<BehaviorAddr<Worker>, StableProxy<Worker>>),
}

pub(crate) fn proxy_creation_identity<Worker>(
    settlement: &ChildCreationSettlement<BehaviorAddr<Worker>, StableProxy<Worker>>,
) -> (CreationId, CreationKind)
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    match settlement {
        SettledItem::Attempted(ItemSettlement::Accepted(created)) => match created {
            ChildCreationOutcome::Established(child) => (child.id(), child.kind()),
            ChildCreationOutcome::Unavailable { id, kind } => (*id, *kind),
            ChildCreationOutcome::InitializationRejected { creation, .. }
            | ChildCreationOutcome::InitializationPanicked { creation }
            | ChildCreationOutcome::HostRejected { creation, .. } => {
                (creation.id(), creation.kind())
            }
        },
        SettledItem::Attempted(ItemSettlement::Rejected { item, .. })
        | SettledItem::Attempted(ItemSettlement::Corrupt { item, .. })
        | SettledItem::Unattempted(item) => (item.id(), item.kind()),
        SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
            match *prerequisite {}
        }
    }
}

pub(crate) fn resolve_proxy_creation<Worker>(
    settlement: ChildCreationSettlement<BehaviorAddr<Worker>, StableProxy<Worker>>,
) -> StableProxyCreation<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    let (_, kind) = proxy_creation_identity(&settlement);
    match kind {
        CreationKind::Birth => match settlement {
            SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::Established(child),
            )) => StableProxyCreation::Committed(child.into_parts().2),
            settlement => StableProxyCreation::Rejected(settlement),
        },
        CreationKind::Replacement { .. } => StableProxyCreation::Rejected(settlement),
    }
}

#[cfg(test)]
mod direct_stop_presence_contract {
    use super::WorkerStartPhase;
    use super::{WorkerInitializationRetirement, WorkerInitializationShutdown};
    use behavior::{Behavior, BehaviorAddr, EndpointAddress};

    #[expect(dead_code, reason = "compile contract for the private state product")]
    fn creation<W>(phase: WorkerStartPhase<W>)
    where
        W: Behavior,
        BehaviorAddr<W>: EndpointAddress,
    {
        if let WorkerStartPhase::Creating {
            worker: _,
            stopped: _,
        } = phase
        {}
    }

    #[expect(dead_code, reason = "compile contract for the private state product")]
    fn initialization<W>(phase: WorkerStartPhase<W>)
    where
        W: Behavior,
        BehaviorAddr<W>: EndpointAddress,
    {
        if let WorkerStartPhase::Initializing {
            worker: _,
            stopped: _,
        } = phase
        {}
    }

    #[expect(dead_code, reason = "compile contract for exact optional return")]
    fn shutdown<W>(shutdown: WorkerInitializationShutdown<W>)
    where
        W: Behavior,
        BehaviorAddr<W>: EndpointAddress,
    {
        if let WorkerInitializationShutdown::Departing { initialization, .. } = shutdown {
            let _: Option<WorkerInitializationRetirement<W>> = initialization;
        }
    }
}

#[cfg(test)]
mod terminal_ownership_contract {
    use behavior::{Behavior, BehaviorAddr, EndpointAddress};

    use crate::{ChildStopped, EstablishedShutdownResolved};

    use super::{WorkerInitializationRetirement, WorkerStartRetirement};

    #[expect(
        dead_code,
        reason = "compile contract for initialization stop ownership"
    )]
    fn initialization_stop<W>(retired: WorkerInitializationRetirement<W>)
    where
        W: Behavior,
        BehaviorAddr<W>: EndpointAddress,
    {
        if let WorkerInitializationRetirement::Stopped {
            initialization_stop,
        } = retired
        {
            let _: Option<ChildStopped<BehaviorAddr<W>>> = initialization_stop;
        }
    }

    #[expect(dead_code, reason = "compile contract for terminal worker ownership")]
    fn shutdown<W>(
        retired: WorkerStartRetirement<W>,
    ) -> Option<EstablishedShutdownResolved<W::Protocol>>
    where
        W: Behavior,
        BehaviorAddr<W>: EndpointAddress,
    {
        match retired {
            WorkerStartRetirement::Initialization { shutdown, .. } => shutdown,
            _ => None,
        }
    }
}

#[cfg(test)]
mod direct_worker_admission_contract {
    use behavior::{Behavior, BehaviorAddr, EndpointAddress};

    use crate::{ChildStopped, StopOnShutdown};

    use super::{ChildCreationSettlement, CurrentWorker, PendingWorker};
    use crate::worker::WorkerInitializationReport;

    #[expect(dead_code, reason = "compile contract for exact worker input")]
    fn current_stop<W>(
        worker: &CurrentWorker<W>,
        input: ChildStopped<BehaviorAddr<W>>,
    ) -> Result<ChildStopped<BehaviorAddr<W>>, ChildStopped<BehaviorAddr<W>>>
    where
        W: Behavior,
        BehaviorAddr<W>: EndpointAddress,
    {
        worker.admit_stop(input)
    }

    #[expect(dead_code, reason = "compile contract for exact worker input")]
    fn current_initialization<W>(
        worker: &CurrentWorker<W>,
        input: WorkerInitializationReport<W>,
    ) -> Result<WorkerInitializationReport<W>, WorkerInitializationReport<W>>
    where
        W: Behavior,
        BehaviorAddr<W>: EndpointAddress,
    {
        worker.admit_initialization(input)
    }

    #[expect(dead_code, reason = "compile contract for exact worker input")]
    fn pending_stop<W>(
        worker: &PendingWorker,
        input: ChildStopped<BehaviorAddr<W>>,
    ) -> Result<ChildStopped<BehaviorAddr<W>>, ChildStopped<BehaviorAddr<W>>>
    where
        W: Behavior,
        BehaviorAddr<W>: EndpointAddress,
    {
        worker.admit_stop(input)
    }

    #[expect(dead_code, reason = "compile contract for exact worker input")]
    fn pending_creation<W>(
        worker: &PendingWorker,
        input: ChildCreationSettlement<BehaviorAddr<W>, StopOnShutdown<W>>,
    ) -> Result<
        ChildCreationSettlement<BehaviorAddr<W>, StopOnShutdown<W>>,
        ChildCreationSettlement<BehaviorAddr<W>, StopOnShutdown<W>>,
    >
    where
        W: Behavior,
        BehaviorAddr<W>: EndpointAddress,
    {
        worker.admit_creation(input)
    }
}
