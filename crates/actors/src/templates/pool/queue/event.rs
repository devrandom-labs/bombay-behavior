//! Closed application and worker-runtime inputs for one FIFO pool.

use std::time::Instant;

use behavior::{
    ActionItemResult, Behavior, BehaviorAddr, Births, ChildReport, CreationsSettled,
    EndpointAddress, EstablishedRecipient, EventIngress, InjectEvent, MessageProtocol, Protocol,
    RecoverEvent, User, UserEvent,
};

use crate::{
    ChildStopped, EstablishedShutdownResolved, ScheduleAfter, ShutdownRequested, StopOnShutdown,
    TimerElapsed,
};

use super::{AssignWorker, Completion, FifoCommand, FifoOutcome};
use crate::worker::{PrepareWorkers, WorkerInitializationReport, WorkerPreparation, WorkerSource};

/// Every typed input accepted by one FIFO pool.
#[doc(hidden)]
pub enum FifoEvent<
    Role,
    W,
    Job,
    WorkerResult,
    PreparationStart,
    PreparationReturn,
    Customer = EstablishedRecipient<
        MessageProtocol<BehaviorAddr<W>, FifoOutcome<Role, Job, WorkerResult>>,
    >,
> where
    W: Behavior,
    W::Protocol: Protocol<Msg = super::Assignment<Job>>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    Command(User<BehaviorAddr<W>, FifoCommand<BehaviorAddr<W>, Role, Job, WorkerResult, Customer>>),
    WorkerCreationsSettled(CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>),
    WorkerInitialization(WorkerInitializationReport<W>),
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

impl<Role, W, Job, WorkerResult, PreparationStart, PreparationReturn, Customer> UserEvent
    for FifoEvent<Role, W, Job, WorkerResult, PreparationStart, PreparationReturn, Customer>
where
    W: Behavior,
    W::Protocol: Protocol<Msg = super::Assignment<Job>>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    type Addr = BehaviorAddr<W>;
    type Message = FifoCommand<BehaviorAddr<W>, Role, Job, WorkerResult, Customer>;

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

impl<Role, W, Job, WorkerResult, PreparationStart, PreparationReturn, Customer>
    FifoEvent<Role, W, Job, WorkerResult, PreparationStart, PreparationReturn, Customer>
where
    W: Behavior,
    W::Protocol: Protocol<Msg = super::Assignment<Job>>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    /// The instant this input was stamped with, if its source reads a clock.
    pub(super) const fn stamped_at(&self) -> Option<Instant> {
        match self {
            Self::Command(User {
                message: FifoCommand::Submit { admission, .. },
                ..
            }) => Some(admission.submitted_at),
            Self::WorkerInitialization(WorkerInitializationReport::Stopped { stopped, .. })
            | Self::WorkerStopped(stopped) => Some(stopped.at),
            Self::WorkerCompleted(completion) => Some(completion.at),
            Self::Command(_)
            | Self::WorkerCreationsSettled(_)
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

macro_rules! injected_fifo_input {
    ($input:ty, $variant:ident) => {
        impl<Role, W, Job, WorkerResult, PreparationStart, PreparationReturn, Customer>
            InjectEvent<$input, behavior::Here>
            for FifoEvent<Role, W, Job, WorkerResult, PreparationStart, PreparationReturn, Customer>
        where
            W: Behavior,
            W::Protocol: Protocol<Msg = super::Assignment<Job>>,
            BehaviorAddr<W>: EndpointAddress,
            <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
            Job: Send,
        {
            fn inject_at(input: $input) -> Self {
                Self::$variant(input)
            }
        }

        impl<Role, W, Job, WorkerResult, PreparationStart, PreparationReturn, Customer>
            RecoverEvent<$input, behavior::Here>
            for FifoEvent<Role, W, Job, WorkerResult, PreparationStart, PreparationReturn, Customer>
        where
            W: Behavior,
            W::Protocol: Protocol<Msg = super::Assignment<Job>>,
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

macro_rules! returned_fifo_input {
    ($request:ty, $input:ty, $variant:ident) => {
        impl<Role, W, Job, WorkerResult, PreparationStart, PreparationReturn, Customer>
            EventIngress<$request, $input>
            for FifoEvent<Role, W, Job, WorkerResult, PreparationStart, PreparationReturn, Customer>
        where
            W: Behavior,
            W::Protocol: Protocol<Msg = super::Assignment<Job>>,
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

injected_fifo_input!(
    CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    WorkerCreationsSettled
);
injected_fifo_input!(WorkerInitializationReport<W>, WorkerInitialization);
injected_fifo_input!(ChildStopped<BehaviorAddr<W>>, WorkerStopped);
injected_fifo_input!(ChildReport<Completion<WorkerResult>>, WorkerCompleted);
injected_fifo_input!(TimerElapsed, RestartElapsed);
injected_fifo_input!(
    EstablishedShutdownResolved<W::Protocol>,
    WorkerShutdownSettled
);
injected_fifo_input!(ShutdownRequested, Shutdown);

returned_fifo_input!(
    Births<StopOnShutdown<W>>,
    CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    WorkerCreationsSettled
);
returned_fifo_input!(
    Births<StopOnShutdown<W>>,
    ChildReport<Completion<WorkerResult>>,
    WorkerCompleted
);
returned_fifo_input!(
    AssignWorker<W::Protocol, Job>,
    ActionItemResult<AssignWorker<W::Protocol, Job>>,
    AssignmentSettled
);
returned_fifo_input!(
    ScheduleAfter,
    ActionItemResult<ScheduleAfter>,
    RestartScheduleSettled
);

impl<Role, W, Source, Job, WorkerResult, Customer>
    EventIngress<PrepareWorkers<Source, Role, W>, ActionItemResult<PrepareWorkers<Source, Role, W>>>
    for FifoEvent<
        Role,
        W,
        Job,
        WorkerResult,
        ActionItemResult<PrepareWorkers<Source, Role, W>>,
        WorkerPreparation<Source, Role, W>,
        Customer,
    >
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = super::Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    fn ingress(input: ActionItemResult<PrepareWorkers<Source, Role, W>>) -> Self {
        Self::WorkerPreparationStarted(input)
    }
}

impl<Role, W, Source, Job, WorkerResult, Customer>
    InjectEvent<WorkerPreparation<Source, Role, W>, behavior::Here>
    for FifoEvent<
        Role,
        W,
        Job,
        WorkerResult,
        ActionItemResult<PrepareWorkers<Source, Role, W>>,
        WorkerPreparation<Source, Role, W>,
        Customer,
    >
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = super::Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    fn inject_at(returned: WorkerPreparation<Source, Role, W>) -> Self {
        Self::WorkerPreparationReturned(returned)
    }
}

impl<Role, W, Source, Job, WorkerResult, Customer>
    RecoverEvent<WorkerPreparation<Source, Role, W>, behavior::Here>
    for FifoEvent<
        Role,
        W,
        Job,
        WorkerResult,
        ActionItemResult<PrepareWorkers<Source, Role, W>>,
        WorkerPreparation<Source, Role, W>,
        Customer,
    >
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = super::Assignment<Job>>,
    Source: WorkerSource<Role, W>,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    fn recover(event: Self) -> Result<WorkerPreparation<Source, Role, W>, Self> {
        match event {
            Self::WorkerPreparationReturned(returned) => Ok(returned),
            event => Err(event),
        }
    }
}
