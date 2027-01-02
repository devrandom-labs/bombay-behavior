//! StableProxy owner control, outcomes, and diagnostics.

use behavior::{
    Behavior, BehaviorAddr, Births, ChildInputIngress, CreationsSettled, EndpointAddress,
    EventIngress, Here, InjectEvent, Protocol, RecoverEvent, User, UserEvent,
};

use crate::worker::WorkerInitializationFailure;
use crate::worker::WorkerSubmission;
use crate::{ChildStopped, EstablishedShutdownResolved, StopOnShutdown};

use super::{StableProxy, WorkerAttempt, WorkerInitializationReport, WorkerStartResult};

/// Owner-only operation accepted by [`super::StableProxy`].
pub struct ProxyControl<W> {
    pub(super) command: ProxyCommand<W>,
}

pub(super) enum ProxyCommand<W> {
    Start(WorkerSubmission<W>, InitialOwner),
    Replace(WorkerSubmission<W>),
    Shutdown,
}

pub(super) enum InitialOwner {
    Direct,
    Supervisor,
}

impl<W> ProxyControl<W> {
    /// Start an initial worker.
    #[must_use]
    pub const fn start(worker: W) -> Self {
        Self {
            command: ProxyCommand::Start(WorkerSubmission::new(worker), InitialOwner::Direct),
        }
    }

    /// Replace the current worker with a successor.
    #[must_use]
    pub const fn replace(worker: W) -> Self {
        Self {
            command: ProxyCommand::Replace(WorkerSubmission::new(worker)),
        }
    }

    /// Shut down the proxy without an unused worker input.
    #[must_use]
    pub const fn shutdown() -> Self {
        Self {
            command: ProxyCommand::Shutdown,
        }
    }

    pub(super) const fn supervised_start(submission: WorkerSubmission<W>) -> Self {
        Self {
            command: ProxyCommand::Start(submission, InitialOwner::Supervisor),
        }
    }

    pub(super) const fn supervised_replace(submission: WorkerSubmission<W>) -> Self {
        Self {
            command: ProxyCommand::Replace(submission),
        }
    }

    #[cfg(test)]
    pub(crate) const fn submitted_worker(&self) -> Option<&W> {
        match &self.command {
            ProxyCommand::Start(submission, _) | ProxyCommand::Replace(submission) => {
                Some(submission.worker())
            }
            ProxyCommand::Shutdown => None,
        }
    }
}

/// Observable lifecycle phase carried by proxy rejections and diagnostics.
///
/// This value grants no transition or routing authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProxyPhase {
    Dormant,
    Creating,
    Initializing,
    Ready,
    EmptyInitial,
    EmptyAfter,
    Replacing,
    ReturningWorker,
    ShuttingDown,
    Stopped,
}

/// Complete disposition of one initial worker submission.
pub enum InitialWorkerOutcome<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>: Behavior<Protocol = W::Protocol, Ph = W::Ph, Birth = W::Birth>,
{
    /// Another initial submission already owns the proxy.
    Overlap { worker: W, phase: ProxyPhase },
    /// The proxy cannot reserve another non-reused worker attempt.
    WorkerAttemptsExhausted { worker: W },
    /// The stopped proxy retains the original worker start in its terminal state.
    #[non_exhaustive]
    RetainedByProxy {},
    /// The worker-start operation reached one complete semantic result.
    Resolved { result: WorkerStartResult<W> },
}

/// Complete disposition of one submitted replacement worker.
pub enum ReplacementOutcome<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>: Behavior<Protocol = W::Protocol, Ph = W::Ph, Birth = W::Birth>,
{
    /// The current proxy phase cannot accept another replacement.
    NotReplaceable { worker: W, phase: ProxyPhase },
    /// The proxy cannot reserve another non-reused worker attempt.
    WorkerAttemptsExhausted { replaces: WorkerAttempt, worker: W },
    /// Owner shutdown returned a successor before its creation was emitted.
    CancelledBeforeBirth { replaces: WorkerAttempt, worker: W },
    /// The stopped proxy retains the original replacement start in its terminal state.
    #[non_exhaustive]
    RetainedByProxy { replaces: WorkerAttempt },
    /// The successor start produced one complete result.
    Resolved {
        replaces: WorkerAttempt,
        result: WorkerStartResult<W>,
    },
}

/// Lifecycle input returned without changing the current proxy state.
pub enum ProxyDiagnostic<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    /// A worker-creation settlement did not belong to the current start.
    UnexpectedWorkerStart {
        phase: ProxyPhase,
        workers: CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    },
    /// A worker stop did not belong to the worker expected by this phase.
    UnexpectedWorkerStop {
        phase: ProxyPhase,
        stopped: ChildStopped<BehaviorAddr<W>>,
    },
    /// A child-host result did not belong to the worker expected by this phase.
    UnexpectedWorkerInitialization {
        phase: ProxyPhase,
        initialization: WorkerInitializationReport<W>,
    },
    /// An exact shutdown resolution did not belong to the current worker drain.
    UnexpectedWorkerShutdown {
        phase: ProxyPhase,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
    },
}

/// Complete report emitted to the structural owner of a stable proxy.
pub enum ProxyOutcome<W>
where
    W: Behavior,
    StopOnShutdown<W>: Behavior<Protocol = W::Protocol, Ph = W::Ph, Birth = W::Birth>,
    <W::Protocol as Protocol>::Addr: EndpointAddress,
{
    /// Result of the first submitted worker.
    Initial { outcome: InitialWorkerOutcome<W> },
    /// Result of one submitted replacement worker.
    Replacement { outcome: ReplacementOutcome<W> },
    /// The exact ready worker stopped and left the stable service unavailable.
    WorkerStopped {
        worker: WorkerAttempt,
        stopped: ChildStopped<BehaviorAddr<W>>,
    },
    /// A service command arrived while no worker was ready.
    Unavailable {
        sender: BehaviorAddr<W>,
        phase: ProxyPhase,
        command: <W::Protocol as Protocol>::Msg,
    },
}

/// Complete retained values proving how one unavailable worker was returned.
#[must_use = "a proxy return retains affine worker lifecycle values"]
pub enum ProxyDrain<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    /// Pure initialization rejected after the worker was committed.
    InitializationRejected {
        failure: WorkerInitializationFailure,
        shutdown: Option<EstablishedShutdownResolved<W::Protocol>>,
        stopped: ChildStopped<BehaviorAddr<W>>,
    },
    /// Initialization stopped after the worker was committed.
    InitializationStopped {
        observed: Option<ChildStopped<BehaviorAddr<W>>>,
        returned: ChildStopped<BehaviorAddr<W>>,
    },
    /// Initialization completed after an exact worker stop prevented readiness.
    InitializationCompleted {
        stopped: ChildStopped<BehaviorAddr<W>>,
    },
}

#[doc(hidden)]
pub enum ProxyEvent<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    Service(User<BehaviorAddr<W>, <W::Protocol as Protocol>::Msg>),
    Owner(ProxyControl<W>),
    WorkerCreationsSettled(CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>),
    WorkerInitialization(WorkerInitializationReport<W>),
    WorkerShutdownResolved(EstablishedShutdownResolved<W::Protocol>),
    WorkerStopped(ChildStopped<BehaviorAddr<W>>),
}

impl<W>
    EventIngress<Births<StopOnShutdown<W>>, CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>>
    for ProxyEvent<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    fn ingress(input: CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>) -> Self {
        Self::WorkerCreationsSettled(input)
    }
}

impl<W> InjectEvent<CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>, Here> for ProxyEvent<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    fn inject_at(input: CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>) -> Self {
        Self::WorkerCreationsSettled(input)
    }
}

impl<W> UserEvent for ProxyEvent<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    type Addr = BehaviorAddr<W>;
    type Message = <W::Protocol as Protocol>::Msg;

    fn user(from: Self::Addr, message: Self::Message) -> Self {
        Self::Service(User::new(from, message))
    }

    fn into_user(self) -> Result<User<Self::Addr, Self::Message>, Self> {
        match self {
            Self::Service(service) => Ok(service),
            other => Err(other),
        }
    }
}

impl<W> InjectEvent<ProxyControl<W>, Here> for ProxyEvent<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    fn inject_at(input: ProxyControl<W>) -> Self {
        Self::Owner(input)
    }
}

impl<W> ChildInputIngress<StableProxy<W>, ProxyControl<W>> for ProxyEvent<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    fn child_input(input: ProxyControl<W>) -> Self {
        Self::Owner(input)
    }

    fn recover_child_input(event: Self) -> Result<ProxyControl<W>, Self> {
        <Self as RecoverEvent<ProxyControl<W>, Here>>::recover(event)
    }
}

impl<W> RecoverEvent<ProxyControl<W>, Here> for ProxyEvent<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    fn recover(event: Self) -> Result<ProxyControl<W>, Self> {
        match event {
            Self::Owner(control) => Ok(control),
            other => Err(other),
        }
    }
}

impl<W> RecoverEvent<CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>, Here> for ProxyEvent<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    fn recover(event: Self) -> Result<CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>, Self> {
        match event {
            Self::WorkerCreationsSettled(workers) => Ok(workers),
            other => Err(other),
        }
    }
}

impl<W> InjectEvent<ChildStopped<BehaviorAddr<W>>, Here> for ProxyEvent<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    fn inject_at(input: ChildStopped<BehaviorAddr<W>>) -> Self {
        Self::WorkerStopped(input)
    }
}

impl<W> RecoverEvent<ChildStopped<BehaviorAddr<W>>, Here> for ProxyEvent<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    fn recover(event: Self) -> Result<ChildStopped<BehaviorAddr<W>>, Self> {
        match event {
            Self::WorkerStopped(stopped) => Ok(stopped),
            other => Err(other),
        }
    }
}

impl<W> InjectEvent<WorkerInitializationReport<W>, Here> for ProxyEvent<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    fn inject_at(input: WorkerInitializationReport<W>) -> Self {
        Self::WorkerInitialization(input)
    }
}

impl<W> RecoverEvent<WorkerInitializationReport<W>, Here> for ProxyEvent<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    fn recover(event: Self) -> Result<WorkerInitializationReport<W>, Self> {
        match event {
            Self::WorkerInitialization(initialization) => Ok(initialization),
            other => Err(other),
        }
    }
}

impl<W> InjectEvent<EstablishedShutdownResolved<W::Protocol>, Here> for ProxyEvent<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    fn inject_at(input: EstablishedShutdownResolved<W::Protocol>) -> Self {
        Self::WorkerShutdownResolved(input)
    }
}

impl<W> RecoverEvent<EstablishedShutdownResolved<W::Protocol>, Here> for ProxyEvent<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
{
    fn recover(event: Self) -> Result<EstablishedShutdownResolved<W::Protocol>, Self> {
        match event {
            Self::WorkerShutdownResolved(shutdown) => Ok(shutdown),
            other => Err(other),
        }
    }
}

/// Named worker lifecycle, delivery, owner-outcome, and diagnostic lanes.
#[doc(hidden)]
#[derive(behavior_macros::Sends)]
pub struct ProxyEffects<
    WorkerObservations,
    WorkerInitializations,
    WorkerShutdowns,
    WorkerDeliveries,
    OwnerOutcomes,
    Diagnostics,
> {
    pub worker_observations: WorkerObservations,
    pub worker_initializations: WorkerInitializations,
    pub worker_shutdowns: WorkerShutdowns,
    pub worker_deliveries: WorkerDeliveries,
    pub owner_outcomes: OwnerOutcomes,
    pub diagnostics: Diagnostics,
}
