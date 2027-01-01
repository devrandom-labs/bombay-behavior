//! Worker initialization and its exact returned input shared by atomic owners.

use behavior::{
    Behavior, BehaviorAddr, EndpointAddress, EstablishedRecipient, Here, InterpreterRequest, Never,
    OwnedItem, ReturnsToEmitter,
};

use crate::ChildStopped;

use super::{WorkerAttempt, WorkerProvenance};

/// Non-reused correlation for one worker's initialization settlement.
#[derive(Clone, Eq, PartialEq)]
pub struct InitializationAttempt {
    worker: WorkerAttempt,
    provenance: WorkerProvenance,
}

impl InitializationAttempt {
    pub(in crate::templates) fn issued(worker: &WorkerAttempt) -> Self {
        Self {
            worker: worker.clone(),
            provenance: WorkerProvenance::issue(),
        }
    }
}

impl core::fmt::Debug for InitializationAttempt {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_tuple("InitializationAttempt")
            .field(&self.worker)
            .finish()
    }
}

/// One child-host request querying total initialization settlement of an installed worker.
///
/// ```compile_fail,E0382
/// fn duplicate<W>(request: behavior_actors::worker::InitializeWorker<W>)
/// where
///     W: behavior::Behavior,
///     behavior::BehaviorAddr<W>: behavior::EndpointAddress,
/// {
///     let _accepted = request;
///     let _duplicate = request;
/// }
/// ```
#[must_use = "worker initialization custody must settle or transfer outward"]
pub struct InitializeWorker<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    worker: WorkerAttempt,
    initialization: InitializationAttempt,
    target: EstablishedRecipient<W::Protocol>,
}

impl<W> InitializeWorker<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(in crate::templates) const fn new(
        worker: WorkerAttempt,
        initialization: InitializationAttempt,
        target: EstablishedRecipient<W::Protocol>,
    ) -> Self {
        Self {
            worker,
            initialization,
            target,
        }
    }

    /// Exact installed-worker target retained by this request.
    #[must_use]
    pub fn target(&self) -> EstablishedRecipient<W::Protocol> {
        self.target.clone()
    }

    /// Worker-creation correlation retained by the owner.
    #[must_use]
    pub fn worker(&self) -> WorkerAttempt {
        self.worker.clone()
    }

    /// Initialization correlation retained by the owner.
    #[must_use]
    pub fn initialization(&self) -> InitializationAttempt {
        self.initialization.clone()
    }

    /// Resolve the host's initialization outcome into the owner's correlated report.
    #[must_use]
    pub fn resolve(self, result: WorkerInitializationOutcome<W>) -> WorkerInitializationReport<W> {
        let Self {
            worker,
            initialization,
            target: _,
        } = self;
        match result {
            WorkerInitializationOutcome::Ready => WorkerInitializationReport::Ready {
                worker,
                initialization,
            },
            WorkerInitializationOutcome::EffectsRejected(failure) => {
                WorkerInitializationReport::EffectsRejected {
                    worker,
                    initialization,
                    failure,
                }
            }
            WorkerInitializationOutcome::Stopped(stopped) => WorkerInitializationReport::Stopped {
                worker,
                initialization,
                stopped,
            },
        }
    }
}

impl<W> InterpreterRequest for InitializeWorker<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    type ReturnToEmitter = ReturnsToEmitter<WorkerInitializationReport<W>, Here>;
    type LogicalProtocols = behavior::NoBirthProtocols;
}

impl<W> OwnedItem for InitializeWorker<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    EstablishedRecipient<W::Protocol>: Send,
{
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
}

/// Result selected by the child host after total initialization settlement.
pub enum WorkerInitializationOutcome<W>
where
    W: Behavior,
{
    /// Initialization effects settled and the worker is ready to serve traffic.
    Ready,
    /// At least one initialization effect rejected or interpreter traversal corrupted.
    EffectsRejected(WorkerInitializationFailure),
    /// The worker terminated before readiness was established.
    Stopped(ChildStopped<BehaviorAddr<W>>),
}

/// Exact initialization result returned to the worker owner.
pub enum WorkerInitializationReport<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    /// The initialized worker is ready to serve traffic.
    Ready {
        worker: WorkerAttempt,
        initialization: InitializationAttempt,
    },
    /// Initialization effects failed before readiness.
    EffectsRejected {
        worker: WorkerAttempt,
        initialization: InitializationAttempt,
        failure: WorkerInitializationFailure,
    },
    /// The worker stopped before readiness.
    Stopped {
        worker: WorkerAttempt,
        initialization: InitializationAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
    },
}

impl<W> WorkerInitializationReport<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    pub(in crate::templates) const fn worker(&self) -> &WorkerAttempt {
        match self {
            Self::Ready { worker, .. }
            | Self::EffectsRejected { worker, .. }
            | Self::Stopped { worker, .. } => worker,
        }
    }

    pub(in crate::templates) const fn initialization(&self) -> &InitializationAttempt {
        match self {
            Self::Ready { initialization, .. }
            | Self::EffectsRejected { initialization, .. }
            | Self::Stopped { initialization, .. } => initialization,
        }
    }
}

/// Semantic classification returned after Bombay retains a failed worker
/// initialization settlement in runtime retirement custody.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerInitializationFailure {
    /// At least one initialization item was rejected or dependency-blocked.
    EffectsRejected,
    /// Interpretation corrupted or left an unattempted suffix.
    InterpreterCorrupt,
}
