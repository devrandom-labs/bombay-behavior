use super::installed_control::InstalledControl;
use behavior::{Actions, Address, EndpointAddress, Never, Protocol};
use behavior_actors::pool::{Assignment, pool_worker};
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

#[pool_worker(addr = RuntimeAddr, result = SearchResult)]
impl SearchWorker {
    fn process(&mut self, job: &SearchJob) -> SearchResult {
        SearchResult(u16::from(job.0) + 100)
    }

    fn transition(&mut self, assignment: Assignment<SearchJob>) -> WorkerActed<Self> {
        let result = self.process(assignment.payload());
        Ok(Actions::cont().with_send(assignment.complete(result)))
    }
}

pub(super) fn prepare_worker(
    _: &SearchRole,
) -> Result<WorkerSubmission<SearchWorker, ImmediateStartup>, Never> {
    Ok(WorkerSubmission::immediate(SearchWorker))
}
