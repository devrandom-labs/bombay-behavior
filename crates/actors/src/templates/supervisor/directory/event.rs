//! Closed application and StableProxy inputs for one dynamic supervisor.

use behavior::{
    ActionItemResult, Behavior, BehaviorAddr, Births, ChildReport, CreationsSettled,
    EndpointAddress, EventIngress, InjectEvent, RecoverEvent, User, UserEvent,
};

use crate::proxy::ProxyDiagnostic;
use crate::{
    ChildStopped, ProxyInputResult, ProxyOutcome, ScheduleAfter, ShutdownRequested, StableProxy,
    TimerElapsed,
};

use super::DynamicCommand;

/// Complete typed input sum for one dynamic supervisor.
#[doc(hidden)]
pub enum DynamicSupervisorEvent<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Command(User<BehaviorAddr<Worker>, DynamicCommand<Key, Worker>>),
    ProxyCreationsSettled(CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>),
    ProxyInputSettled(ProxyInputResult<behavior::Here, Worker>),
    ProxyReported(ChildReport<ProxyOutcome<Worker>>),
    ProxyDiagnosed(ChildReport<ProxyDiagnostic<Worker>>),
    ProxyStopped(ChildStopped<BehaviorAddr<Worker>>),
    Shutdown(ShutdownRequested),
    ShutdownScheduleSettled(ActionItemResult<ScheduleAfter>),
    ShutdownElapsed(TimerElapsed),
}

impl<Key, Worker> InjectEvent<ShutdownRequested, behavior::Here>
    for DynamicSupervisorEvent<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn inject_at(input: ShutdownRequested) -> Self {
        Self::Shutdown(input)
    }
}

impl<Key, Worker> EventIngress<ScheduleAfter, ActionItemResult<ScheduleAfter>>
    for DynamicSupervisorEvent<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn ingress(input: ActionItemResult<ScheduleAfter>) -> Self {
        Self::ShutdownScheduleSettled(input)
    }
}

impl<Key, Worker> InjectEvent<TimerElapsed, behavior::Here> for DynamicSupervisorEvent<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn inject_at(input: TimerElapsed) -> Self {
        Self::ShutdownElapsed(input)
    }
}

impl<Key, Worker> RecoverEvent<TimerElapsed, behavior::Here> for DynamicSupervisorEvent<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn recover(event: Self) -> Result<TimerElapsed, Self> {
        match event {
            Self::ShutdownElapsed(elapsed) => Ok(elapsed),
            input => Err(input),
        }
    }
}

impl<Key, Worker> UserEvent for DynamicSupervisorEvent<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    type Addr = BehaviorAddr<Worker>;
    type Message = DynamicCommand<Key, Worker>;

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

impl<Key, Worker>
    EventIngress<
        Births<StableProxy<Worker>>,
        CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>,
    > for DynamicSupervisorEvent<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn ingress(input: CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>) -> Self {
        Self::ProxyCreationsSettled(input)
    }
}

impl<Key, Worker>
    InjectEvent<CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>, behavior::Here>
    for DynamicSupervisorEvent<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn inject_at(input: CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>) -> Self {
        Self::ProxyCreationsSettled(input)
    }
}

impl<Key, Worker> EventIngress<behavior::Here, ProxyInputResult<behavior::Here, Worker>>
    for DynamicSupervisorEvent<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn ingress(input: ProxyInputResult<behavior::Here, Worker>) -> Self {
        Self::ProxyInputSettled(input)
    }
}

impl<Key, Worker> InjectEvent<ProxyInputResult<behavior::Here, Worker>, behavior::Here>
    for DynamicSupervisorEvent<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn inject_at(input: ProxyInputResult<behavior::Here, Worker>) -> Self {
        Self::ProxyInputSettled(input)
    }
}

impl<Key, Worker> EventIngress<Births<StableProxy<Worker>>, ChildReport<ProxyOutcome<Worker>>>
    for DynamicSupervisorEvent<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn ingress(input: ChildReport<ProxyOutcome<Worker>>) -> Self {
        Self::ProxyReported(input)
    }
}

impl<Key, Worker> EventIngress<Births<StableProxy<Worker>>, ChildReport<ProxyDiagnostic<Worker>>>
    for DynamicSupervisorEvent<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn ingress(input: ChildReport<ProxyDiagnostic<Worker>>) -> Self {
        Self::ProxyDiagnosed(input)
    }
}

impl<Key, Worker> InjectEvent<ChildReport<ProxyDiagnostic<Worker>>, behavior::Here>
    for DynamicSupervisorEvent<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn inject_at(input: ChildReport<ProxyDiagnostic<Worker>>) -> Self {
        Self::ProxyDiagnosed(input)
    }
}

impl<Key, Worker> RecoverEvent<ChildReport<ProxyDiagnostic<Worker>>, behavior::Here>
    for DynamicSupervisorEvent<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn recover(event: Self) -> Result<ChildReport<ProxyDiagnostic<Worker>>, Self> {
        match event {
            Self::ProxyDiagnosed(report) => Ok(report),
            input => Err(input),
        }
    }
}

impl<Key, Worker> InjectEvent<ChildReport<ProxyOutcome<Worker>>, behavior::Here>
    for DynamicSupervisorEvent<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn inject_at(input: ChildReport<ProxyOutcome<Worker>>) -> Self {
        Self::ProxyReported(input)
    }
}

impl<Key, Worker> InjectEvent<ChildStopped<BehaviorAddr<Worker>>, behavior::Here>
    for DynamicSupervisorEvent<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn inject_at(input: ChildStopped<BehaviorAddr<Worker>>) -> Self {
        Self::ProxyStopped(input)
    }
}
