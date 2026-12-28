//! Closed application and worker-runtime inputs for one keyed pool.

use std::time::Instant;

use behavior::{
    ActionItemResult, Behavior, BehaviorAddr, Births, ChildReport, CreationsSettled,
    EndpointAddress, EventIngress, InjectEvent, Protocol, RecoverEvent, User, UserEvent,
};

use crate::{
    ChildStopped, EstablishedShutdownResolved, ScheduleAfter, ShutdownRequested, StopOnShutdown,
    TimerElapsed,
};

use super::KeyedCommand;
use crate::templates::pool::{AssignWorker, Assignment, Completion};
use crate::worker::{PrepareWorkers, WorkerPreparation, WorkerSource};
use crate::worker::{StartupPlan, WorkerInitializationReport, WorkerStartup};

/// Every typed input accepted by one keyed pool.
#[doc(hidden)]
pub enum KeyedEvent<Role, W, P, Key, Job, WorkerResult, PreparationStart, PreparationReturn>
where
    W: Behavior,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    Command(User<BehaviorAddr<W>, KeyedCommand<BehaviorAddr<W>, Key, Role, Job, WorkerResult>>),
    WorkerCreationsSettled(CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>),
    WorkerInitialization(WorkerInitializationReport<W, P>),
    WorkerStartupReported(WorkerStartup<W, P>),
    WorkerStopped(ChildStopped<BehaviorAddr<W>>),
    WorkerCompleted(ChildReport<Completion<WorkerResult>>),
    AssignmentSettled(ActionItemResult<AssignWorker<W::Protocol, Job>>),
    WorkerPreparationStarted(PreparationStart),
    WorkerPreparationReturned(PreparationReturn),
    RestartScheduleSettled(ActionItemResult<ScheduleAfter>),
    RestartElapsed(TimerElapsed),
    WorkerShutdownSettled(EstablishedShutdownResolved<W::Protocol>),
    Shutdown(ShutdownRequested),
}

impl<Role, W, P, Key, Job, WorkerResult, PreparationStart, PreparationReturn>
    KeyedEvent<Role, W, P, Key, Job, WorkerResult, PreparationStart, PreparationReturn>
where
    W: Behavior,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    /// The instant stamped into this input, if it carries one.
    pub(super) const fn stamped_at(&self) -> Option<Instant> {
        match self {
            Self::Command(User { message, .. }) => message.submitted_at(),
            Self::WorkerInitialization(WorkerInitializationReport::Stopped { stopped, .. })
            | Self::WorkerStopped(stopped) => Some(stopped.at),
            Self::WorkerStartupReported(startup) => startup.ready_at(),
            Self::WorkerCompleted(completion) => Some(completion.at),
            Self::WorkerCreationsSettled(_)
            | Self::WorkerInitialization(_)
            | Self::AssignmentSettled(_)
            | Self::WorkerPreparationStarted(_)
            | Self::WorkerPreparationReturned(_)
            | Self::RestartScheduleSettled(_)
            | Self::RestartElapsed(_)
            | Self::WorkerShutdownSettled(_)
            | Self::Shutdown(_) => None,
        }
    }
}

impl<Role, W, P, Key, Job, WorkerResult, PreparationStart, PreparationReturn> UserEvent
    for KeyedEvent<Role, W, P, Key, Job, WorkerResult, PreparationStart, PreparationReturn>
where
    W: Behavior,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    type Addr = BehaviorAddr<W>;
    type Message = KeyedCommand<BehaviorAddr<W>, Key, Role, Job, WorkerResult>;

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

macro_rules! injected_keyed_input {
    ($input:ty, $variant:ident) => {
        impl<Role, W, P, Key, Job, WorkerResult, PreparationStart, PreparationReturn>
            InjectEvent<$input, behavior::Here>
            for KeyedEvent<Role, W, P, Key, Job, WorkerResult, PreparationStart, PreparationReturn>
        where
            W: Behavior,
            W::Protocol: Protocol<Msg = Assignment<Job>>,
            P: StartupPlan,
            BehaviorAddr<W>: EndpointAddress,
            <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
            Job: Send,
        {
            fn inject_at(input: $input) -> Self {
                Self::$variant(input)
            }
        }

        impl<Role, W, P, Key, Job, WorkerResult, PreparationStart, PreparationReturn>
            RecoverEvent<$input, behavior::Here>
            for KeyedEvent<Role, W, P, Key, Job, WorkerResult, PreparationStart, PreparationReturn>
        where
            W: Behavior,
            W::Protocol: Protocol<Msg = Assignment<Job>>,
            P: StartupPlan,
            BehaviorAddr<W>: EndpointAddress,
            <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
            Job: Send,
        {
            fn recover(event: Self) -> Result<$input, Self> {
                match event {
                    Self::$variant(input) => Ok(input),
                    input => Err(input),
                }
            }
        }
    };
}

macro_rules! returned_keyed_input {
    ($request:ty, $input:ty, $variant:ident) => {
        impl<Role, W, P, Key, Job, WorkerResult, PreparationStart, PreparationReturn>
            EventIngress<$request, $input>
            for KeyedEvent<Role, W, P, Key, Job, WorkerResult, PreparationStart, PreparationReturn>
        where
            W: Behavior,
            W::Protocol: Protocol<Msg = Assignment<Job>>,
            P: StartupPlan,
            BehaviorAddr<W>: EndpointAddress,
            <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
            Job: Send,
        {
            fn ingress(input: $input) -> Self {
                Self::$variant(input)
            }
        }
    };
}

injected_keyed_input!(
    CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    WorkerCreationsSettled
);
injected_keyed_input!(WorkerInitializationReport<W, P>, WorkerInitialization);
injected_keyed_input!(WorkerStartup<W, P>, WorkerStartupReported);
injected_keyed_input!(ChildStopped<BehaviorAddr<W>>, WorkerStopped);
injected_keyed_input!(ChildReport<Completion<WorkerResult>>, WorkerCompleted);
injected_keyed_input!(TimerElapsed, RestartElapsed);
injected_keyed_input!(
    EstablishedShutdownResolved<W::Protocol>,
    WorkerShutdownSettled
);
injected_keyed_input!(ShutdownRequested, Shutdown);

returned_keyed_input!(
    Births<StopOnShutdown<W>>,
    CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    WorkerCreationsSettled
);
returned_keyed_input!(
    Births<StopOnShutdown<W>>,
    ChildReport<Completion<WorkerResult>>,
    WorkerCompleted
);
returned_keyed_input!(
    AssignWorker<W::Protocol, Job>,
    ActionItemResult<AssignWorker<W::Protocol, Job>>,
    AssignmentSettled
);
returned_keyed_input!(
    ScheduleAfter,
    ActionItemResult<ScheduleAfter>,
    RestartScheduleSettled
);

impl<Role, W, P, Source, Key, Job, WorkerResult>
    EventIngress<
        PrepareWorkers<Source, Role, W, P>,
        ActionItemResult<PrepareWorkers<Source, Role, W, P>>,
    >
    for KeyedEvent<
        Role,
        W,
        P,
        Key,
        Job,
        WorkerResult,
        ActionItemResult<PrepareWorkers<Source, Role, W, P>>,
        WorkerPreparation<Source, Role, W, P>,
    >
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    P: StartupPlan,
    Source: WorkerSource<Role, W, P>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    fn ingress(input: ActionItemResult<PrepareWorkers<Source, Role, W, P>>) -> Self {
        Self::WorkerPreparationStarted(input)
    }
}

impl<Role, W, P, Source, Key, Job, WorkerResult>
    InjectEvent<WorkerPreparation<Source, Role, W, P>, behavior::Here>
    for KeyedEvent<
        Role,
        W,
        P,
        Key,
        Job,
        WorkerResult,
        ActionItemResult<PrepareWorkers<Source, Role, W, P>>,
        WorkerPreparation<Source, Role, W, P>,
    >
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    P: StartupPlan,
    Source: WorkerSource<Role, W, P>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    fn inject_at(returned: WorkerPreparation<Source, Role, W, P>) -> Self {
        Self::WorkerPreparationReturned(returned)
    }
}

impl<Role, W, P, Source, Key, Job, WorkerResult>
    RecoverEvent<WorkerPreparation<Source, Role, W, P>, behavior::Here>
    for KeyedEvent<
        Role,
        W,
        P,
        Key,
        Job,
        WorkerResult,
        ActionItemResult<PrepareWorkers<Source, Role, W, P>>,
        WorkerPreparation<Source, Role, W, P>,
    >
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    P: StartupPlan,
    Source: WorkerSource<Role, W, P>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    fn recover(event: Self) -> Result<WorkerPreparation<Source, Role, W, P>, Self> {
        match event {
            Self::WorkerPreparationReturned(returned) => Ok(returned),
            event => Err(event),
        }
    }
}
