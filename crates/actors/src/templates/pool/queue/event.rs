//! Closed application and worker-runtime inputs for one FIFO pool.

use crate::composition::replies::ReplyRoutes;

use std::time::Instant;

use behavior::{
    ActionItemResult, Behavior, BehaviorAddr, Births, ChildReport, CreationsSettled,
    EndpointAddress, EventIngress, InjectEvent, Protocol, RecoverEvent, User, UserEvent,
};

use crate::{
    ChildStopped, EstablishedShutdownResolved, ScheduleAfter, ShutdownRequested, StopOnShutdown,
    TimerElapsed,
};

use super::{AssignWorker, Completion, FifoCommand};
use crate::worker::{PrepareWorkers, WorkerPreparation, WorkerSource};
use crate::worker::{StartupPlan, WorkerInitializationReport, WorkerStartup};

/// Every typed input accepted by one FIFO pool.
#[doc(hidden)]
pub enum FifoEvent<
    Role,
    W,
    P,
    Job,
    WorkerResult,
    PreparationStart,
    PreparationReturn,
    Replies: ReplyRoutes,
> where
    W: Behavior,
    W::Protocol: Protocol<Msg = super::Assignment<Job>>,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    Command(User<BehaviorAddr<W>, FifoCommand<BehaviorAddr<W>, Role, Job, WorkerResult, Replies>>),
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

impl<Role, W, P, Job, WorkerResult, PreparationStart, PreparationReturn, Replies: ReplyRoutes>
    UserEvent
    for FifoEvent<Role, W, P, Job, WorkerResult, PreparationStart, PreparationReturn, Replies>
where
    W: Behavior,
    W::Protocol: Protocol<Msg = super::Assignment<Job>>,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    Job: Send,
{
    type Addr = BehaviorAddr<W>;
    type Message = FifoCommand<BehaviorAddr<W>, Role, Job, WorkerResult, Replies>;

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

impl<Role, W, P, Job, WorkerResult, PreparationStart, PreparationReturn, Replies: ReplyRoutes>
    FifoEvent<Role, W, P, Job, WorkerResult, PreparationStart, PreparationReturn, Replies>
where
    W: Behavior,
    W::Protocol: Protocol<Msg = super::Assignment<Job>>,
    P: StartupPlan,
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
            Self::WorkerStartupReported(startup) => startup.ready_at(),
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
        impl<
            Role,
            W,
            P,
            Job,
            WorkerResult,
            PreparationStart,
            PreparationReturn,
            Replies: ReplyRoutes,
        > InjectEvent<$input, behavior::Here>
            for FifoEvent<
                Role,
                W,
                P,
                Job,
                WorkerResult,
                PreparationStart,
                PreparationReturn,
                Replies,
            >
        where
            W: Behavior,
            W::Protocol: Protocol<Msg = super::Assignment<Job>>,
            P: StartupPlan,
            BehaviorAddr<W>: EndpointAddress,
            <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
            Job: Send,
        {
            fn inject_at(input: $input) -> Self {
                Self::$variant(input)
            }
        }

        impl<
            Role,
            W,
            P,
            Job,
            WorkerResult,
            PreparationStart,
            PreparationReturn,
            Replies: ReplyRoutes,
        > RecoverEvent<$input, behavior::Here>
            for FifoEvent<
                Role,
                W,
                P,
                Job,
                WorkerResult,
                PreparationStart,
                PreparationReturn,
                Replies,
            >
        where
            W: Behavior,
            W::Protocol: Protocol<Msg = super::Assignment<Job>>,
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

macro_rules! returned_fifo_input {
    ($request:ty, $input:ty, $variant:ident) => {
        impl<
            Role,
            W,
            P,
            Job,
            WorkerResult,
            PreparationStart,
            PreparationReturn,
            Replies: ReplyRoutes,
        > EventIngress<$request, $input>
            for FifoEvent<
                Role,
                W,
                P,
                Job,
                WorkerResult,
                PreparationStart,
                PreparationReturn,
                Replies,
            >
        where
            W: Behavior,
            W::Protocol: Protocol<Msg = super::Assignment<Job>>,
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

injected_fifo_input!(
    CreationsSettled<BehaviorAddr<W>, StopOnShutdown<W>>,
    WorkerCreationsSettled
);
injected_fifo_input!(WorkerInitializationReport<W, P>, WorkerInitialization);
injected_fifo_input!(WorkerStartup<W, P>, WorkerStartupReported);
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

impl<Role, W, P, Source, Job, WorkerResult, Replies: ReplyRoutes>
    EventIngress<
        PrepareWorkers<Source, Role, W, P>,
        ActionItemResult<PrepareWorkers<Source, Role, W, P>>,
    >
    for FifoEvent<
        Role,
        W,
        P,
        Job,
        WorkerResult,
        ActionItemResult<PrepareWorkers<Source, Role, W, P>>,
        WorkerPreparation<Source, Role, W, P>,
        Replies,
    >
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = super::Assignment<Job>>,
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

impl<Role, W, P, Source, Job, WorkerResult, Replies: ReplyRoutes>
    InjectEvent<WorkerPreparation<Source, Role, W, P>, behavior::Here>
    for FifoEvent<
        Role,
        W,
        P,
        Job,
        WorkerResult,
        ActionItemResult<PrepareWorkers<Source, Role, W, P>>,
        WorkerPreparation<Source, Role, W, P>,
        Replies,
    >
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = super::Assignment<Job>>,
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

impl<Role, W, P, Source, Job, WorkerResult, Replies: ReplyRoutes>
    RecoverEvent<WorkerPreparation<Source, Role, W, P>, behavior::Here>
    for FifoEvent<
        Role,
        W,
        P,
        Job,
        WorkerResult,
        ActionItemResult<PrepareWorkers<Source, Role, W, P>>,
        WorkerPreparation<Source, Role, W, P>,
        Replies,
    >
where
    Role: Send + Sync,
    W: Behavior + Send,
    W::Protocol: Protocol<Msg = super::Assignment<Job>>,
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
