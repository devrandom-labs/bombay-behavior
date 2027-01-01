//! Closed FixedSupervisor application and child-runtime inputs.

use behavior::{
    ActionItemResult, Behavior, BehaviorAddr, Births, ChildReport, CreationsSettled,
    EndpointAddress, EstablishedRecipient, EventIngress, InjectEvent, RecoverEvent, User,
    UserEvent,
};

use crate::proxy::ProxyDiagnostic;
use crate::{
    ChildStopped, EstablishedReplies, ProxyInputResult, ProxyOutcome, ReplyChannel, ScheduleAfter,
    StableProxy, TimerElapsed,
};

use super::{FixedCommand, RosterPreparation, WorkerPreparation, WorkerSource};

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
