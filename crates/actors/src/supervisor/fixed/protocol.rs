//! FixedSupervisor requests, commands, replies, events, lifecycle, and diagnostics.

use core::num::NonZeroU64;
use std::sync::Arc;

use behavior::{
    ActionItemResult, Address, Behavior, BehaviorAddr, Births, ChildInputReason, ChildReport,
    CreationsSettled, EndpointAddress, EstablishedActor, EstablishedRecipient, EventIngress,
    InjectEvent, InterpreterFault, Protocol, RecoverEvent, SendEffects, User, UserEvent,
};

use crate::composition::LifecycleRoute;
use crate::protocol::ChildCreationSettlement;
use crate::proxy::ProxyDiagnostic;
use crate::proxy::{ProxyInputResult, ProxyOperation, ProxyOutcome, ProxyPhase, StableProxy};
use crate::worker::WorkerSubmission;
use crate::worker::{PreparedWorker, RoleName, WorkerPreparation, WorkerSource};
use crate::{
    ChildStopped, EstablishedReplies, ReplyChannel, ScheduleAfter, ScheduleAfterRejection,
    TimerElapsed,
};

use super::RosterPreparation;
use super::config::RecoveryDenialReason;

/// Named request lanes in their declared interpretation order.
#[doc(hidden)]
#[derive(behavior_macros::Sends)]
pub struct FixedSupervisorRequests<
    ProxyObservations,
    WorkerPreparations,
    ProxyOperations,
    RestartSchedules,
    Lifecycle,
    StatusReplies,
    CapabilityReplies,
    Diagnostics,
> {
    pub proxy_observations: ProxyObservations,
    pub worker_preparations: WorkerPreparations,
    pub proxy_operations: ProxyOperations,
    pub restart_schedules: RestartSchedules,
    pub lifecycle: Lifecycle,
    pub status_replies: StatusReplies,
    pub capability_replies: CapabilityReplies,
    pub diagnostics: Diagnostics,
}

/// Read-only phase of one fixed roster member.
pub enum MemberStatus<Service>
where
    Service: Protocol,
    Service::Addr: EndpointAddress,
{
    /// The stable proxy is not committed yet.
    CreatingProxy,
    /// The proxy is waiting for global startup capacity.
    WaitingForStartup,
    /// Initial or replacement input is awaiting its atomic proxy outcome.
    AwaitingProxy,
    /// The stable proxy is ready to accept service messages.
    Ready {
        /// Exact capability of the ready stable proxy, never its worker.
        proxy: EstablishedRecipient<Service>,
    },
    /// The stable proxy has no current worker.
    Empty,
    /// The role belongs to one coordinated recovery.
    Recovering,
    /// The stable proxy is retiring.
    Stopping,
    /// The role no longer owns a stable proxy.
    Retired,
}

/// Fixed roster status in the original declaration order.
pub struct FixedSnapshot<Service>
where
    Service: Protocol,
    Service::Addr: EndpointAddress,
{
    /// One status per declared role, in semantic roster order.
    pub members: Vec<MemberStatus<Service>>,
}

/// Non-ready phase returned by an exact capability query.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UnavailablePhase {
    /// The stable proxy is not committed yet.
    CreatingProxy,
    /// The proxy is waiting for global startup capacity.
    WaitingForStartup,
    /// Initial or replacement input is awaiting its atomic proxy outcome.
    AwaitingProxy,
    /// The stable proxy has no current worker.
    Empty,
    /// The role belongs to one coordinated recovery.
    Recovering,
    /// The stable proxy is retiring.
    Stopping,
    /// The role no longer owns a stable proxy.
    Retired,
}

impl UnavailablePhase {
    pub(super) fn status<Service>(self) -> MemberStatus<Service>
    where
        Service: Protocol,
        Service::Addr: EndpointAddress,
    {
        match self {
            Self::CreatingProxy => MemberStatus::CreatingProxy,
            Self::WaitingForStartup => MemberStatus::WaitingForStartup,
            Self::AwaitingProxy => MemberStatus::AwaitingProxy,
            Self::Empty => MemberStatus::Empty,
            Self::Recovering => MemberStatus::Recovering,
            Self::Stopping => MemberStatus::Stopping,
            Self::Retired => MemberStatus::Retired,
        }
    }
}

/// Result of querying one submitted semantic role.
pub enum CapabilityResult<Role, Service>
where
    Service: Protocol,
    Service::Addr: EndpointAddress,
{
    /// The role is ready through its stable proxy.
    Ready {
        /// Exact submitted role value.
        role: Role,
        /// Exact stable proxy capability.
        proxy: EstablishedRecipient<Service>,
    },
    /// The role exists but is not ready.
    Unavailable {
        /// Exact submitted role value.
        role: Role,
        /// Current non-ready phase.
        phase: UnavailablePhase,
    },
    /// No declared role equals the submitted value.
    UnknownRole {
        /// Exact submitted role returned unchanged.
        submitted: Role,
    },
}

/// Management input accepted by one fixed supervisor.
///
/// A recipient for another reply protocol cannot be substituted:
///
/// ```compile_fail,E0271
/// #[derive(Clone, Copy, Eq, PartialEq)]
/// struct RuntimeAddress;
/// impl behavior::Address for RuntimeAddress { type Nonce = u64; }
/// #[derive(Clone)]
/// struct Endpoint;
/// struct Installed<B: behavior::Behavior>(Endpoint, std::sync::mpsc::Sender<B::Event>);
/// impl<B: behavior::Behavior> Clone for Installed<B> {
///     fn clone(&self) -> Self { Self(self.0.clone(), self.1.clone()) }
/// }
/// impl behavior::EndpointAddress for RuntimeAddress {
///     type Established<P> = Endpoint where P: behavior::Protocol<Addr = Self>;
///     type Installed<B> = Installed<B>
///         where B: behavior::Behavior<Protocol: behavior::Protocol<Addr = Self>>;
///     fn recipient<B>(installed: &Self::Installed<B>) -> Endpoint
///     where B: behavior::Behavior<Protocol: behavior::Protocol<Addr = Self>> {
///         installed.0.clone()
///     }
///     fn address<P>(_: &Endpoint) -> Self
///     where
///         P: behavior::Protocol<Addr = Self>,
///     {
///         RuntimeAddress
///     }
/// }
/// struct Service;
/// impl behavior::Protocol for Service {
///     type Addr = RuntimeAddress;
///     type Msg = u8;
/// }
/// let wrong = behavior::EstablishedRecipient::<
///     behavior::MessageProtocol<RuntimeAddress, u8>
/// >::issued(Endpoint);
/// let _: behavior_actors::supervisor::fixed::FixedCommand<RuntimeAddress, u16, Service> =
///     behavior_actors::supervisor::fixed::FixedCommand::status(wrong);
/// ```
pub enum FixedCommand<A, Role, Service, Replies = EstablishedReplies>
where
    A: Address + EndpointAddress,
    Service: Protocol<Addr = A>,
    Replies: ReplyChannel<A>,
{
    /// Query every member status in declaration order.
    Status {
        /// Temporary status reply capability.
        reply_to: Replies::Sink<FixedSnapshot<Service>>,
    },
    /// Query the stable service capability for one semantic role.
    Capability {
        /// Submitted role value, returned in every capability result.
        role: Role,
        /// Temporary capability-result reply capability.
        reply_to: Replies::Sink<CapabilityResult<Role, Service>>,
    },
    /// Close recovery admission and retire the complete owned actor graph.
    Shutdown,
}

impl<A, Role, Service, Replies> FixedCommand<A, Role, Service, Replies>
where
    A: Address + EndpointAddress,
    Service: Protocol<Addr = A>,
    Replies: ReplyChannel<A>,
{
    /// Construct a declaration-ordered status query.
    #[must_use]
    pub const fn status(reply_to: Replies::Sink<FixedSnapshot<Service>>) -> Self {
        Self::Status { reply_to }
    }

    /// Construct one semantic-role capability query.
    #[must_use]
    pub const fn capability(
        role: Role,
        reply_to: Replies::Sink<CapabilityResult<Role, Service>>,
    ) -> Self {
        Self::Capability { role, reply_to }
    }

    /// Construct shutdown without a reply placeholder.
    #[must_use]
    pub const fn shutdown() -> Self {
        Self::Shutdown
    }
}

enum FixedLifecycleChange<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Started {
        proxy: EstablishedActor<StableProxy<Worker>>,
    },
    Restarted {
        proxy: EstablishedActor<StableProxy<Worker>>,
        recovery: NonZeroU64,
    },
    WorkerStoppedIneligible {
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    },
    WorkerStoppedAfterAdmission {
        stopped: ChildStopped<BehaviorAddr<Worker>>,
        recovery: NonZeroU64,
    },
    Unavailable {
        sender: BehaviorAddr<Worker>,
        phase: ProxyPhase,
        command: <Worker::Protocol as Protocol>::Msg,
    },
    MemberRetired,
}

/// One lifecycle message published by a fixed supervisor.
///
/// The role is stored once even though the lifecycle change is exhaustive.
/// [`FixedLifecycle::event`] exposes a borrowed application view without
/// requiring `Role: Clone`.
pub struct FixedLifecycle<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    role: RoleName<Role>,
    change: FixedLifecycleChange<Worker>,
}

/// Borrowed exhaustive view of one fixed-supervisor lifecycle message.
pub enum FixedLifecycleEvent<'a, Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    /// One fixed role's first worker became ready.
    Started {
        role: &'a Role,
        proxy: &'a EstablishedActor<StableProxy<Worker>>,
    },
    /// A replacement worker became ready after its predecessor stopped.
    Restarted {
        role: &'a Role,
        proxy: &'a EstablishedActor<StableProxy<Worker>>,
        recovery: NonZeroU64,
    },
    /// A worker stopped without automatic recovery.
    WorkerStoppedIneligible {
        role: &'a Role,
        stopped: &'a ChildStopped<BehaviorAddr<Worker>>,
    },
    /// A worker stop entered one admitted recovery.
    WorkerStoppedAfterAdmission {
        role: &'a Role,
        stopped: &'a ChildStopped<BehaviorAddr<Worker>>,
        recovery: NonZeroU64,
    },
    /// A service command arrived while the role had no ready worker.
    Unavailable {
        role: &'a Role,
        sender: &'a BehaviorAddr<Worker>,
        phase: ProxyPhase,
        command: &'a <Worker::Protocol as Protocol>::Msg,
    },
    /// The role no longer belongs to the live supervisor topology.
    MemberRetired { role: &'a Role },
}

impl<Role, Worker> FixedLifecycle<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) const fn started(
        role: RoleName<Role>,
        proxy: EstablishedActor<StableProxy<Worker>>,
    ) -> Self {
        Self {
            role,
            change: FixedLifecycleChange::Started { proxy },
        }
    }

    pub(super) const fn restarted(
        role: RoleName<Role>,
        proxy: EstablishedActor<StableProxy<Worker>>,
        recovery: NonZeroU64,
    ) -> Self {
        Self {
            role,
            change: FixedLifecycleChange::Restarted { proxy, recovery },
        }
    }

    pub(super) const fn worker_stopped_ineligible(
        role: RoleName<Role>,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    ) -> Self {
        Self {
            role,
            change: FixedLifecycleChange::WorkerStoppedIneligible { stopped },
        }
    }

    pub(super) const fn worker_stopped_after_admission(
        role: RoleName<Role>,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
        recovery: NonZeroU64,
    ) -> Self {
        Self {
            role,
            change: FixedLifecycleChange::WorkerStoppedAfterAdmission { stopped, recovery },
        }
    }

    pub(super) fn unavailable(unavailable: WorkerUnavailable<Role, Worker>) -> Self {
        let WorkerUnavailable {
            role,
            sender,
            phase,
            command,
        } = unavailable;
        Self {
            role,
            change: FixedLifecycleChange::Unavailable {
                sender,
                phase,
                command,
            },
        }
    }

    pub(super) const fn member_retired(role: RoleName<Role>) -> Self {
        Self {
            role,
            change: FixedLifecycleChange::MemberRetired,
        }
    }

    /// Take the undelivered service command, or return any other message whole.
    pub fn into_unavailable(self) -> Result<WorkerUnavailable<Role, Worker>, Self> {
        match self.change {
            FixedLifecycleChange::Unavailable {
                sender,
                phase,
                command,
            } => Ok(WorkerUnavailable::new(self.role, sender, phase, command)),
            change => Err(Self {
                role: self.role,
                change,
            }),
        }
    }

    /// Inspect the complete lifecycle change while borrowing its role and
    /// affine payloads.
    #[must_use]
    pub fn event(&self) -> FixedLifecycleEvent<'_, Role, Worker> {
        let role = self.role.role();
        match &self.change {
            FixedLifecycleChange::Started { proxy } => FixedLifecycleEvent::Started { role, proxy },
            FixedLifecycleChange::Restarted { proxy, recovery } => FixedLifecycleEvent::Restarted {
                role,
                proxy,
                recovery: *recovery,
            },
            FixedLifecycleChange::WorkerStoppedIneligible { stopped } => {
                FixedLifecycleEvent::WorkerStoppedIneligible { role, stopped }
            }
            FixedLifecycleChange::WorkerStoppedAfterAdmission { stopped, recovery } => {
                FixedLifecycleEvent::WorkerStoppedAfterAdmission {
                    role,
                    stopped,
                    recovery: *recovery,
                }
            }
            FixedLifecycleChange::Unavailable {
                sender,
                phase,
                command,
            } => FixedLifecycleEvent::Unavailable {
                role,
                sender,
                phase: *phase,
                command,
            },
            FixedLifecycleChange::MemberRetired => FixedLifecycleEvent::MemberRetired { role },
        }
    }
}

/// Unsealed static lifecycle delivery product selected by a configured capability.
///
/// Blanket-implemented for every [`LifecycleRoute`] accepting
/// [`FixedLifecycle<Role, Worker>`].
pub trait FixedLifecycleRoute<Role, Worker>: Sized
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    /// Concrete send effect produced when one lifecycle message is published.
    type Sends: SendEffects;

    /// Stage delivery of one fixed-supervisor lifecycle message.
    fn deliver(self, lifecycle: FixedLifecycle<Role, Worker>) -> Self::Sends;
}

impl<Role, Worker, Route> FixedLifecycleRoute<Role, Worker> for Route
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Route: LifecycleRoute<FixedLifecycle<Role, Worker>, BehaviorAddr<Worker>>,
{
    type Sends = Route::Sends;

    fn deliver(self, lifecycle: FixedLifecycle<Role, Worker>) -> Self::Sends {
        self.publish(lifecycle)
    }
}

/// Closed application and child-runtime input sum for one fixed supervisor.
#[doc(hidden)]
pub enum FixedSupervisorEvent<
    Role,
    Worker,
    PreparationStart,
    PreparationReturn,
    Replies = EstablishedReplies,
> where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    Command(
        User<
            BehaviorAddr<Worker>,
            FixedCommand<BehaviorAddr<Worker>, Role, Worker::Protocol, Replies>,
        >,
    ),
    ProxyCreationsSettled(CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>),
    ProxyInputSettled(ProxyInputResult<behavior::Here, Worker>),
    ProxyReported(ChildReport<ProxyOutcome<Worker>>),
    ProxyDiagnosed(ChildReport<ProxyDiagnostic<Worker>>),
    ProxyStopped(ChildStopped<BehaviorAddr<Worker>>),
    WorkerPreparationStarted(PreparationStart),
    WorkerPreparationReturned(PreparationReturn),
    RestartScheduleSettled(ActionItemResult<ScheduleAfter>),
    RestartElapsed(TimerElapsed),
}

impl<Role, Worker, PreparationStart, PreparationReturn, Replies>
    EventIngress<ScheduleAfter, ActionItemResult<ScheduleAfter>>
    for FixedSupervisorEvent<Role, Worker, PreparationStart, PreparationReturn, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn ingress(input: ActionItemResult<ScheduleAfter>) -> Self {
        Self::RestartScheduleSettled(input)
    }
}

impl<Role, Worker, PreparationStart, PreparationReturn, Replies>
    InjectEvent<TimerElapsed, behavior::Here>
    for FixedSupervisorEvent<Role, Worker, PreparationStart, PreparationReturn, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn inject_at(input: TimerElapsed) -> Self {
        Self::RestartElapsed(input)
    }
}

impl<Role, Worker, PreparationStart, PreparationReturn, Replies>
    RecoverEvent<TimerElapsed, behavior::Here>
    for FixedSupervisorEvent<Role, Worker, PreparationStart, PreparationReturn, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn recover(event: Self) -> Result<TimerElapsed, Self> {
        match event {
            Self::RestartElapsed(elapsed) => Ok(elapsed),
            input => Err(input),
        }
    }
}

impl<Role, Worker, PreparationStart, PreparationReturn, Replies>
    EventIngress<Births<StableProxy<Worker>>, ChildReport<ProxyOutcome<Worker>>>
    for FixedSupervisorEvent<Role, Worker, PreparationStart, PreparationReturn, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn ingress(input: ChildReport<ProxyOutcome<Worker>>) -> Self {
        Self::ProxyReported(input)
    }
}

impl<Role, Worker, PreparationStart, PreparationReturn, Replies>
    EventIngress<Births<StableProxy<Worker>>, ChildReport<ProxyDiagnostic<Worker>>>
    for FixedSupervisorEvent<Role, Worker, PreparationStart, PreparationReturn, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn ingress(input: ChildReport<ProxyDiagnostic<Worker>>) -> Self {
        Self::ProxyDiagnosed(input)
    }
}

impl<Role, Worker, PreparationStart, PreparationReturn, Replies>
    InjectEvent<ChildReport<ProxyDiagnostic<Worker>>, behavior::Here>
    for FixedSupervisorEvent<Role, Worker, PreparationStart, PreparationReturn, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn inject_at(input: ChildReport<ProxyDiagnostic<Worker>>) -> Self {
        Self::ProxyDiagnosed(input)
    }
}

impl<Role, Worker, PreparationStart, PreparationReturn, Replies>
    RecoverEvent<ChildReport<ProxyDiagnostic<Worker>>, behavior::Here>
    for FixedSupervisorEvent<Role, Worker, PreparationStart, PreparationReturn, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn recover(event: Self) -> Result<ChildReport<ProxyDiagnostic<Worker>>, Self> {
        match event {
            Self::ProxyDiagnosed(report) => Ok(report),
            input => Err(input),
        }
    }
}

impl<Role, Worker, PreparationStart, PreparationReturn, Replies>
    InjectEvent<ChildReport<ProxyOutcome<Worker>>, behavior::Here>
    for FixedSupervisorEvent<Role, Worker, PreparationStart, PreparationReturn, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn inject_at(input: ChildReport<ProxyOutcome<Worker>>) -> Self {
        Self::ProxyReported(input)
    }
}

impl<Role, Worker, PreparationStart, PreparationReturn, Replies>
    RecoverEvent<ChildReport<ProxyOutcome<Worker>>, behavior::Here>
    for FixedSupervisorEvent<Role, Worker, PreparationStart, PreparationReturn, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn recover(event: Self) -> Result<ChildReport<ProxyOutcome<Worker>>, Self> {
        match event {
            Self::ProxyReported(report) => Ok(report),
            input => Err(input),
        }
    }
}

impl<Role, Worker, PreparationStart, PreparationReturn, Replies>
    EventIngress<behavior::Here, ProxyInputResult<behavior::Here, Worker>>
    for FixedSupervisorEvent<Role, Worker, PreparationStart, PreparationReturn, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn ingress(input: ProxyInputResult<behavior::Here, Worker>) -> Self {
        Self::ProxyInputSettled(input)
    }
}

impl<Role, Worker, PreparationStart, PreparationReturn, Replies>
    InjectEvent<ProxyInputResult<behavior::Here, Worker>, behavior::Here>
    for FixedSupervisorEvent<Role, Worker, PreparationStart, PreparationReturn, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn inject_at(input: ProxyInputResult<behavior::Here, Worker>) -> Self {
        Self::ProxyInputSettled(input)
    }
}

impl<Role, Worker, Source, Replies>
    EventIngress<
        RosterPreparation<Source, Role, Worker>,
        ActionItemResult<RosterPreparation<Source, Role, Worker>>,
    >
    for FixedSupervisorEvent<
        Role,
        Worker,
        ActionItemResult<RosterPreparation<Source, Role, Worker>>,
        WorkerPreparation<Source, Role, Worker>,
        Replies,
    >
where
    Role: Send + Sync,
    Worker: Behavior + Send,
    Source: WorkerSource<Role, Worker>,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    EstablishedRecipient<Worker::Protocol>: Send,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn ingress(input: ActionItemResult<RosterPreparation<Source, Role, Worker>>) -> Self {
        Self::WorkerPreparationStarted(input)
    }
}

impl<Role, Worker, Source, Replies>
    InjectEvent<WorkerPreparation<Source, Role, Worker>, behavior::Here>
    for FixedSupervisorEvent<
        Role,
        Worker,
        ActionItemResult<RosterPreparation<Source, Role, Worker>>,
        WorkerPreparation<Source, Role, Worker>,
        Replies,
    >
where
    Role: Send + Sync,
    Worker: Behavior + Send,
    Source: WorkerSource<Role, Worker>,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    EstablishedRecipient<Worker::Protocol>: Send,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn inject_at(returned: WorkerPreparation<Source, Role, Worker>) -> Self {
        Self::WorkerPreparationReturned(returned)
    }
}

impl<Role, Worker, Source, Replies>
    RecoverEvent<WorkerPreparation<Source, Role, Worker>, behavior::Here>
    for FixedSupervisorEvent<
        Role,
        Worker,
        ActionItemResult<RosterPreparation<Source, Role, Worker>>,
        WorkerPreparation<Source, Role, Worker>,
        Replies,
    >
where
    Role: Send + Sync,
    Worker: Behavior + Send,
    Source: WorkerSource<Role, Worker>,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    EstablishedRecipient<Worker::Protocol>: Send,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn recover(event: Self) -> Result<WorkerPreparation<Source, Role, Worker>, Self> {
        match event {
            Self::WorkerPreparationReturned(returned) => Ok(returned),
            event => Err(event),
        }
    }
}

impl<Role, Worker, PreparationStart, PreparationReturn, Replies> UserEvent
    for FixedSupervisorEvent<Role, Worker, PreparationStart, PreparationReturn, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    type Addr = BehaviorAddr<Worker>;
    type Message = FixedCommand<BehaviorAddr<Worker>, Role, Worker::Protocol, Replies>;

    fn user(from: Self::Addr, message: Self::Message) -> Self {
        Self::Command(User::new(from, message))
    }

    fn into_user(self) -> Result<User<Self::Addr, Self::Message>, Self> {
        match self {
            Self::Command(command) => Ok(command),
            input => Err(input),
        }
    }
}

impl<Role, Worker, PreparationStart, PreparationReturn, Replies>
    EventIngress<
        Births<StableProxy<Worker>>,
        CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>,
    > for FixedSupervisorEvent<Role, Worker, PreparationStart, PreparationReturn, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn ingress(input: CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>) -> Self {
        Self::ProxyCreationsSettled(input)
    }
}

impl<Role, Worker, PreparationStart, PreparationReturn, Replies>
    InjectEvent<CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>, behavior::Here>
    for FixedSupervisorEvent<Role, Worker, PreparationStart, PreparationReturn, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn inject_at(input: CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>) -> Self {
        Self::ProxyCreationsSettled(input)
    }
}

impl<Role, Worker, PreparationStart, PreparationReturn, Replies>
    RecoverEvent<CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>, behavior::Here>
    for FixedSupervisorEvent<Role, Worker, PreparationStart, PreparationReturn, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn recover(
        event: Self,
    ) -> Result<CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>, Self> {
        match event {
            Self::ProxyCreationsSettled(proxies) => Ok(proxies),
            input => Err(input),
        }
    }
}

impl<Role, Worker, PreparationStart, PreparationReturn, Replies>
    InjectEvent<ChildStopped<BehaviorAddr<Worker>>, behavior::Here>
    for FixedSupervisorEvent<Role, Worker, PreparationStart, PreparationReturn, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn inject_at(input: ChildStopped<BehaviorAddr<Worker>>) -> Self {
        Self::ProxyStopped(input)
    }
}

impl<Role, Worker, PreparationStart, PreparationReturn, Replies>
    RecoverEvent<ChildStopped<BehaviorAddr<Worker>>, behavior::Here>
    for FixedSupervisorEvent<Role, Worker, PreparationStart, PreparationReturn, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    fn recover(event: Self) -> Result<ChildStopped<BehaviorAddr<Worker>>, Self> {
        match event {
            Self::ProxyStopped(stopped) => Ok(stopped),
            input => Err(input),
        }
    }
}

/// One operational diagnostic emitted by a fixed supervisor.
pub enum FixedDiagnostic<Role, Worker, Source, Replies = EstablishedReplies>
where
    Role: Send + Sync,
    Worker: Behavior + Send,
    Source: WorkerSource<Role, Worker>,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    EstablishedRecipient<Worker::Protocol>: Send,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
{
    /// An initial StableProxy creation for one eager role was rejected.
    ProxyCreationRejected(ProxyCreationFailure<Role, Worker>),
    /// The exact initial StableProxy operation could not make its worker ready.
    ProxyOutcomeFailed(ProxyOutcomeFailure<Role, Worker>),
    /// An exact initial or replacement input was rejected and returned complete.
    ProxyInputRejected(ProxyInputFailure<Role, Worker>),
    /// Initial or recovery preparation left a selected role without its worker,
    /// or left a prepared worker without its role.
    WorkerPreparationFailed(
        WorkerPreparationFailure<Role, Worker, Source::WorkerRejection, Source::SourceRejection>,
    ),
    /// An otherwise prepared recovery was denied by restart policy.
    RecoveryDenied(RecoveryDenied<Role, Worker>),
    /// A delayed recovery's exact timer request was rejected.
    RestartScheduleFailed(RestartScheduleFailure<Role>),
    /// A service command reached an exact proxy without a ready worker.
    WorkerUnavailable(WorkerUnavailable<Role, Worker>),
    /// One complete typed input did not belong to the current supervisor state.
    UnexpectedInput {
        /// Complete unexpected input, unchanged.
        input: FixedSupervisorEvent<
            Role,
            Worker,
            ActionItemResult<RosterPreparation<Source, Role, Worker>>,
            WorkerPreparation<Source, Role, Worker>,
            Replies,
        >,
    },
}

/// Complete service command returned by one exact unavailable StableProxy.
pub struct WorkerUnavailable<Role, Worker>
where
    Worker: Behavior,
{
    pub(super) role: RoleName<Role>,
    pub(super) sender: BehaviorAddr<Worker>,
    pub(super) phase: ProxyPhase,
    pub(super) command: <Worker::Protocol as Protocol>::Msg,
}

/// Owned parts of one [`WorkerUnavailable`] command.
pub struct WorkerUnavailableParts<Role, Worker>
where
    Worker: Behavior,
{
    /// Semantic role shared with the supervisor that still declares it.
    pub role: Arc<Role>,
    /// Original command sender.
    pub sender: BehaviorAddr<Worker>,
    /// Exact StableProxy phase that rejected the command.
    pub phase: ProxyPhase,
    /// Complete undelivered service command.
    pub command: <Worker::Protocol as Protocol>::Msg,
}

impl<Role, Worker> WorkerUnavailable<Role, Worker>
where
    Worker: Behavior,
{
    pub(super) const fn new(
        role: RoleName<Role>,
        sender: BehaviorAddr<Worker>,
        phase: ProxyPhase,
        command: <Worker::Protocol as Protocol>::Msg,
    ) -> Self {
        Self {
            role,
            sender,
            phase,
            command,
        }
    }

    /// Transfer every part of the undelivered command to its new owner.
    #[must_use]
    pub fn into_parts(self) -> WorkerUnavailableParts<Role, Worker> {
        WorkerUnavailableParts {
            role: self.role.into_role(),
            sender: self.sender,
            phase: self.phase,
            command: self.command,
        }
    }

    /// Transfer only the complete undelivered service command.
    #[must_use]
    pub fn into_command(self) -> <Worker::Protocol as Protocol>::Msg {
        self.command
    }

    /// Inspect the semantic role whose worker was unavailable.
    #[must_use]
    pub fn role(&self) -> &Role {
        self.role.role()
    }

    /// Inspect the original command sender.
    #[must_use]
    pub const fn sender(&self) -> &BehaviorAddr<Worker> {
        &self.sender
    }

    /// Inspect the exact StableProxy phase that rejected the command.
    #[must_use]
    pub const fn phase(&self) -> ProxyPhase {
        self.phase
    }

    /// Inspect the complete returned service command.
    #[must_use]
    pub const fn command(&self) -> &<Worker::Protocol as Protocol>::Msg {
        &self.command
    }
}

/// Complete initial or replacement input returned by a rejecting StableProxy capability.
pub struct ProxyInputFailure<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    role: RoleName<Role>,
    operation: ProxyOperation<behavior::Here, Worker>,
    reason: ChildInputReason,
}

impl<Role, Worker> ProxyInputFailure<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) const fn new(
        role: RoleName<Role>,
        operation: ProxyOperation<behavior::Here, Worker>,
        reason: ChildInputReason,
    ) -> Self {
        Self {
            role,
            operation,
            reason,
        }
    }

    /// Inspect the semantic role whose initial or replacement input was rejected.
    #[must_use]
    pub fn role(&self) -> &Role {
        self.role.role()
    }

    /// Inspect the complete returned operation.
    #[must_use]
    pub const fn operation(&self) -> &ProxyOperation<behavior::Here, Worker> {
        &self.operation
    }

    /// Inspect the exact capability rejection.
    #[must_use]
    pub const fn reason(&self) -> ChildInputReason {
        self.reason
    }
}

/// Complete rejected StableProxy creation emitted by an eager fixed supervisor.
pub struct ProxyCreationFailure<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    role: RoleName<Role>,
    creation: ChildCreationSettlement<BehaviorAddr<Worker>, StableProxy<Worker>>,
}

impl<Role, Worker> ProxyCreationFailure<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) const fn new(
        role: RoleName<Role>,
        creation: ChildCreationSettlement<BehaviorAddr<Worker>, StableProxy<Worker>>,
    ) -> Self {
        Self { role, creation }
    }

    pub(super) fn role_name(&self) -> RoleName<Role> {
        self.role.clone()
    }

    /// Inspect the semantic role whose StableProxy creation was rejected.
    #[must_use]
    pub fn role(&self) -> &Role {
        self.role.role()
    }

    /// Inspect the complete rejected StableProxy creation settlement.
    #[must_use]
    pub const fn creation(
        &self,
    ) -> &ChildCreationSettlement<BehaviorAddr<Worker>, StableProxy<Worker>> {
        &self.creation
    }
}

/// Exact rejected timer request for one delayed recovery.
pub struct RestartScheduleFailure<Role> {
    trigger: RoleName<Role>,
    request: ScheduleAfter,
    reason: ScheduleAfterRejection,
}

impl<Role> RestartScheduleFailure<Role> {
    pub(super) const fn new(
        trigger: RoleName<Role>,
        request: ScheduleAfter,
        reason: ScheduleAfterRejection,
    ) -> Self {
        Self {
            trigger,
            request,
            reason,
        }
    }

    /// Inspect the recovery-triggering semantic role.
    #[must_use]
    pub fn role(&self) -> &Role {
        self.trigger.role()
    }

    /// Recover the exact rejected timer request.
    #[must_use]
    pub const fn request(&self) -> ScheduleAfter {
        self.request
    }

    /// Inspect the exact timer rejection.
    #[must_use]
    pub const fn reason(&self) -> ScheduleAfterRejection {
        self.reason
    }
}

/// Complete restart-policy denial emitted by a fixed supervisor.
///
/// The triggering role and complete worker stop are borrowed through
/// [`RecoveryDenied::role`] and [`RecoveryDenied::stopped`]. Restart history,
/// the worker source, and roster ownership remain private to the supervisor.
pub struct RecoveryDenied<Role, Worker>
where
    Worker: Behavior,
{
    trigger: RoleName<Role>,
    stopped: ChildStopped<BehaviorAddr<Worker>>,
    reason: RecoveryDenialReason,
}

impl<Role, Worker> RecoveryDenied<Role, Worker>
where
    Worker: Behavior,
{
    pub(super) const fn new(
        trigger: RoleName<Role>,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
        reason: RecoveryDenialReason,
    ) -> Self {
        Self {
            trigger,
            stopped,
            reason,
        }
    }

    /// Inspect the recovery-triggering semantic role.
    #[must_use]
    pub fn role(&self) -> &Role {
        self.trigger.role()
    }

    /// Inspect the complete worker stop that triggered the denied recovery.
    #[must_use]
    pub const fn stopped(&self) -> &ChildStopped<BehaviorAddr<Worker>> {
        &self.stopped
    }

    /// Inspect the exact denial without exposing private restart history.
    #[must_use]
    pub const fn reason(&self) -> &RecoveryDenialReason {
        &self.reason
    }
}

enum PreparationFailureState<Role, WorkerRejection, SourceRejection> {
    WorkerRejected {
        failed_role: RoleName<Role>,
        reason: WorkerRejection,
        remaining: Vec<RoleName<Role>>,
    },
    SourceRejected {
        reason: SourceRejection,
        remaining: Vec<RoleName<Role>>,
    },
    InterpreterFault {
        fault: InterpreterFault,
        remaining: Vec<RoleName<Role>>,
    },
    Unattempted(Vec<RoleName<Role>>),
    ProxyStopped,
}

/// Complete worker-preparation failure emitted by a fixed supervisor.
///
/// The worker source is not stored here. It returns separately to the
/// supervisor's recovery policy. Semantic roles are exposed by reference so
/// they need not implement `Clone`.
pub struct WorkerPreparationFailure<Role, Worker, WorkerRejection, SourceRejection> {
    trigger: RoleName<Role>,
    /// Workers that no stable proxy received, in selection order.
    pub(super) prepared: Vec<PreparedWorker<RoleName<Role>, Worker>>,
    state: PreparationFailureState<Role, WorkerRejection, SourceRejection>,
}

/// Exact borrowed reason for one initial or recovery preparation failure.
pub enum WorkerPreparationFailureReason<'a, Role, WorkerRejection, SourceRejection> {
    /// The source accepted the request but rejected one selected worker.
    WorkerRejected {
        /// Exact semantic role whose worker was rejected.
        role: &'a Role,
        /// Source-selected worker rejection.
        reason: &'a WorkerRejection,
    },
    /// The source rejected the complete request before preparing a worker.
    SourceRejected(&'a SourceRejection),
    /// The interpreter returned the request with controlled corruption evidence.
    InterpreterFault(InterpreterFault),
    /// Product interpretation stopped before attempting the request.
    Unattempted,
    /// The source prepared every selected worker, but the stable proxy of at
    /// least one selected role had already stopped or left the roster after a
    /// refused initial startup.
    ///
    /// [`WorkerPreparationFailure::prepared`] keeps each worker left unused. In
    /// an initial roster those are the workers of the stopped proxies only; a
    /// recovery is refused whole, so all of its workers remain.
    ProxyStopped,
}

impl<Role, Worker, WorkerRejection, SourceRejection>
    WorkerPreparationFailure<Role, Worker, WorkerRejection, SourceRejection>
{
    pub(super) fn worker_rejected(
        trigger: RoleName<Role>,
        prepared: Vec<PreparedWorker<RoleName<Role>, Worker>>,
        failed_role: RoleName<Role>,
        reason: WorkerRejection,
        remaining: Vec<RoleName<Role>>,
    ) -> Self {
        Self {
            trigger,
            prepared,
            state: PreparationFailureState::WorkerRejected {
                failed_role,
                reason,
                remaining,
            },
        }
    }

    pub(super) fn source_rejected(
        trigger: RoleName<Role>,
        reason: SourceRejection,
        remaining: Vec<RoleName<Role>>,
    ) -> Self {
        Self {
            trigger,
            prepared: Vec::new(),
            state: PreparationFailureState::SourceRejected { reason, remaining },
        }
    }

    pub(super) fn interpreter_fault(
        trigger: RoleName<Role>,
        fault: InterpreterFault,
        remaining: Vec<RoleName<Role>>,
    ) -> Self {
        Self {
            trigger,
            prepared: Vec::new(),
            state: PreparationFailureState::InterpreterFault { fault, remaining },
        }
    }

    pub(super) fn unattempted(trigger: RoleName<Role>, remaining: Vec<RoleName<Role>>) -> Self {
        Self {
            trigger,
            prepared: Vec::new(),
            state: PreparationFailureState::Unattempted(remaining),
        }
    }

    pub(super) const fn proxy_stopped(
        trigger: RoleName<Role>,
        prepared: Vec<PreparedWorker<RoleName<Role>, Worker>>,
    ) -> Self {
        Self {
            trigger,
            prepared,
            state: PreparationFailureState::ProxyStopped,
        }
    }

    /// Inspect the recovery trigger, or the first initial role that the failure
    /// left without a started worker.
    #[must_use]
    pub fn role(&self) -> &Role {
        self.trigger.role()
    }

    /// Inspect the exact failure alternative without exposing stored role names.
    #[must_use]
    pub fn reason(
        &self,
    ) -> WorkerPreparationFailureReason<'_, Role, WorkerRejection, SourceRejection> {
        match &self.state {
            PreparationFailureState::WorkerRejected {
                failed_role,
                reason,
                ..
            } => WorkerPreparationFailureReason::WorkerRejected {
                role: failed_role.role(),
                reason,
            },
            PreparationFailureState::SourceRejected { reason, .. } => {
                WorkerPreparationFailureReason::SourceRejected(reason)
            }
            PreparationFailureState::InterpreterFault { fault, .. } => {
                WorkerPreparationFailureReason::InterpreterFault(*fault)
            }
            PreparationFailureState::Unattempted(_) => WorkerPreparationFailureReason::Unattempted,
            PreparationFailureState::ProxyStopped => WorkerPreparationFailureReason::ProxyStopped,
        }
    }

    /// Inspect every prepared worker that was not started, in selection order.
    ///
    /// A deferred roster that retires only its failed members still starts each
    /// prepared worker whose dormant proxy is live. The worker of a role whose
    /// proxy already stopped remains here.
    pub fn prepared(&self) -> impl ExactSizeIterator<Item = (&Role, &WorkerSubmission<Worker>)> {
        self.prepared
            .iter()
            .map(|prepared| (prepared.role.role(), &prepared.submission))
    }

    /// Transfer every worker inspected by [`Self::prepared`] to its new owner.
    pub fn into_prepared(
        self,
    ) -> impl ExactSizeIterator<Item = (Arc<Role>, WorkerSubmission<Worker>)> {
        self.prepared
            .into_iter()
            .map(|prepared| (prepared.role.into_role(), prepared.submission))
    }

    /// Inspect every selected role left untouched after the failure.
    pub fn remaining_roles(&self) -> impl ExactSizeIterator<Item = &Role> {
        let remaining = match &self.state {
            PreparationFailureState::WorkerRejected { remaining, .. }
            | PreparationFailureState::SourceRejected { remaining, .. }
            | PreparationFailureState::InterpreterFault { remaining, .. }
            | PreparationFailureState::Unattempted(remaining) => remaining.as_slice(),
            PreparationFailureState::ProxyStopped => &[],
        };
        remaining.iter().map(RoleName::role)
    }
}

/// Complete role and proxy outcome retained after initial startup failed.
pub struct ProxyOutcomeFailure<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    role: RoleName<Role>,
    outcome: ProxyOutcome<Worker>,
}

impl<Role, Worker> ProxyOutcomeFailure<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) const fn new(role: RoleName<Role>, outcome: ProxyOutcome<Worker>) -> Self {
        Self { role, outcome }
    }

    /// Inspect the semantic role without exposing its private shared storage.
    #[must_use]
    pub fn role(&self) -> &Role {
        self.role.role()
    }

    /// Inspect the complete non-ready proxy outcome.
    #[must_use]
    pub const fn outcome(&self) -> &ProxyOutcome<Worker> {
        &self.outcome
    }
}

#[cfg(test)]
mod tests {
    use super::{WorkerPreparationFailure, WorkerPreparationFailureReason};
    use crate::worker::PreparedWorker;
    use crate::worker::RoleName;
    use crate::worker::WorkerSubmission;
    use behavior::Never;

    const fn submission(worker: u8) -> WorkerSubmission<u8> {
        WorkerSubmission::new(worker)
    }

    #[test]
    fn worker_rejection_preserves_prepared_order_and_untouched_roles() {
        let trigger = RoleName::new(1_u8);
        let failure: WorkerPreparationFailure<u8, u8, u32, Never> =
            WorkerPreparationFailure::worker_rejected(
                trigger.clone(),
                vec![
                    PreparedWorker {
                        role: RoleName::new(2),
                        submission: submission(31),
                    },
                    PreparedWorker {
                        role: RoleName::new(3),
                        submission: submission(37),
                    },
                ],
                RoleName::new(4),
                41,
                vec![RoleName::new(5)],
            );

        assert_eq!(failure.role(), trigger.role());
        let prepared: Vec<_> = failure.prepared().collect();
        assert_eq!(prepared.len(), 2);
        assert_eq!(prepared[0], (&2, &submission(31)));
        assert_eq!(prepared[1], (&3, &submission(37)));
        let WorkerPreparationFailureReason::WorkerRejected { role, reason } = failure.reason()
        else {
            panic!("worker rejection retains its role and reason");
        };
        assert_eq!(role, &4);
        assert_eq!(reason, &41);
        assert_eq!(failure.remaining_roles().collect::<Vec<_>>(), [&5]);
    }
}
