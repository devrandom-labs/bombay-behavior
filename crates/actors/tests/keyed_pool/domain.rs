use super::installed_control::InstalledControl;
use behavior::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase, EndpointAddress,
    InterpreterRequests, Never, NoBirths, Protocol, ReportToParent, User,
};
use behavior_actors::pool::{Assignment, Completion};
use behavior_actors::worker::{ImmediateStartup, WorkerSubmission};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct RuntimeAddr(pub(super) u64);

impl Address for RuntimeAddr {
    type Nonce = u64;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Endpoint(pub(super) u64);

impl EndpointAddress for RuntimeAddr {
    type Established<P>
        = Endpoint
    where
        P: Protocol<Addr = Self>;

    type Installed<B>
        = InstalledControl<B, Endpoint>
    where
        B: behavior::Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(installed: &Self::Installed<B>) -> Endpoint
    where
        B: behavior::Behavior<Protocol: Protocol<Addr = Self>>,
    {
        *installed.endpoint()
    }

    fn address<P>(endpoint: &Endpoint) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        RuntimeAddr(endpoint.0)
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum SearchRole {
    Primary,
    Replica,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(super) struct Account(pub(super) u64);

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct SearchJob(pub(super) u8);

#[derive(Debug, Eq, PartialEq)]
pub(super) struct SearchResult(pub(super) u16);

pub(super) struct SearchWorker;

impl SearchWorker {
    fn process(&mut self, job: &SearchJob) -> SearchResult {
        SearchResult(u16::from(job.0) + 100)
    }
}

impl Protocol for SearchWorker {
    type Addr = RuntimeAddr;
    type Msg = Assignment<SearchJob>;
}

impl BehaviorBase for SearchWorker {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for SearchWorker {
    type Protocol = Self;
    type Event = User<RuntimeAddr, Assignment<SearchJob>>;
    type Sends = InterpreterRequests<ReportToParent<Completion<SearchResult>>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let result = self.process(event.message.payload());
        Ok(Actions::cont().with_send(event.message.complete(result)))
    }
}

pub(super) fn prepare_worker(
    _: &SearchRole,
) -> Result<WorkerSubmission<SearchWorker, ImmediateStartup>, Never> {
    Ok(WorkerSubmission::immediate(SearchWorker))
}
