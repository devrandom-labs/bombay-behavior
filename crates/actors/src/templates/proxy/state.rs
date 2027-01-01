//! Closed StableProxy lifecycle states and the values owned by each phase.

use behavior::{Behavior, BehaviorAddr, CreateChild, EndpointAddress};

use crate::{ChildStopped, EstablishedShutdownResolved, ShutdownId, StopOnShutdown};

use super::WorkerStopping;
use super::worker::PendingWorker;
use super::{
    CurrentWorker, ProxyPhase, StoppedWorker, WorkerAttempt, WorkerInitializationFailure,
    WorkerStartResult,
};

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
