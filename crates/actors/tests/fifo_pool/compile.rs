use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, InterpreterRequests, Never,
    NoBirths, Protocol, ReportToParent, User,
};
use behavior_actors::Activate as _;
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::queue;
use behavior_actors::pool::{
    Assignment, BacklogCapacity, Completion, PoolFailureReaction, PoolRecovery, RetryOnInterruption,
};
use behavior_actors::worker::{ImmediateStartup, OrderedRoles, StartupLimit, WorkerSubmission};

use super::RuntimeAddr;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SearchRole {
    Primary,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct SearchJob(u8);

#[derive(Debug, Eq, PartialEq)]
struct SearchResult(u16);

struct SearchWorker;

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

fn prepare_worker(
    _: &SearchRole,
) -> Result<WorkerSubmission<SearchWorker, ImmediateStartup>, Never> {
    Ok(WorkerSubmission::immediate(SearchWorker))
}

#[test]
fn canonical_fifo_worker_and_constructor_need_no_structural_types() {
    let roles = OrderedRoles::new(SearchRole::Primary, core::iter::empty())
        .unwrap_or_else(|_| panic!("one role is a valid roster"));
    let pool = queue::new(
        prepare_worker,
        roles,
        queue::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(8),
            dwell: None,
            interruption: RetryOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .replies_by_address()
    .build()
    .unwrap_or_else(|_| panic!("the infallible worker declaration constructs a pool"));

    let initialized = pool
        .initialize()
        .unwrap_or_else(|_| panic!("FIFO initialization is pure"));
    assert_eq!(initialized.actions.creates.len(), 1);
}

fn accepts_timed_pool_worker<W, Path>(_: W)
where
    W: behavior::Behavior + behavior::BehaviorBase,
    W::Protocol: behavior::Protocol<Addr = RuntimeAddr, Msg = Assignment<SearchJob>>,
    W::Sends: behavior::SendInput<
            behavior::ReportToParent<behavior_actors::pool::Completion<SearchResult>>,
            Path,
        > + behavior::SendSettlements,
{
}

#[test]
fn actual_timer_wrappers_preserve_completion_in_both_orders() {
    accepts_timed_pool_worker(behavior_actors::ReceiveTimeout::new(
        behavior_actors::Deadline::new(SearchWorker, None, |_| {
            behavior::Step::Stop(behavior::Stopped)
        }),
        std::time::Duration::from_secs(5),
        |_| Actions::stop(),
    ));
    accepts_timed_pool_worker(behavior_actors::Deadline::new(
        behavior_actors::ReceiveTimeout::new(
            SearchWorker,
            std::time::Duration::from_secs(5),
            |_| Actions::stop(),
        ),
        None,
        |_| behavior::Step::Stop(behavior::Stopped),
    ));
}
