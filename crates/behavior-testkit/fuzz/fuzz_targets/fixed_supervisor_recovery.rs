//! Actual stopped search-service setup shared by recovery sequence targets.

use core::convert::Infallible;
use std::time::Instant;

use behavior_actors::composition::replies::MixedReplies;
use behavior_actors::proxy::{ProxyOutcome, StableProxy};
use behavior_actors::supervisor::roster::{
    CapabilityResult, EstablishedRoster, FixedCommand, FixedSupervisor, Recovery,
};
use behavior_actors::worker::{ImmediateStartup, WorkerAttempt};
use behavior_actors::worker::{PrepareWorkers, WorkerSource};
use behavior_actors::{Active, ReplyDelivery};
use behavior_core::{
    ActionItemResult, Behavior, ChildReport, MessageProtocol, NoSends, Recipient, SettledItem, Step,
};

use crate::fixed_supervisor::{Role, ready_supervisor};
use crate::stable_proxy::{RuntimeAddress, Worker, worker_stopped};

pub(crate) struct SearchRecovery<Source>
where
    Source: WorkerSource<Role, Worker, ImmediateStartup>,
{
    pub(crate) supervisor: Active<
        FixedSupervisor<
            Role,
            Worker,
            ImmediateStartup,
            Source,
            Infallible,
            Infallible,
            MixedReplies,
            MixedReplies,
        >,
    >,
    pub(crate) proxy: Active<StableProxy<Worker, ImmediateStartup>>,
    pub(crate) proxy_id: behavior_core::CreationId,
    pub(crate) previous: WorkerAttempt,
    pub(crate) preparation: PrepareWorkers<
        Source,
        Role,
        Worker,
        ImmediateStartup,
        EstablishedRoster<Role, <Worker as Behavior>::Protocol>,
    >,
}

pub(crate) fn search_recovery<Source>(recovery: Recovery<Source>) -> SearchRecovery<Source>
where
    Source: WorkerSource<Role, Worker, ImmediateStartup>,
{
    let ready = ready_supervisor(recovery);
    let mut supervisor = ready.supervisor;
    let mut proxy = ready.proxy;
    let proxy_id = ready.proxy_id;
    let previous = ready.worker;
    let stopped = proxy
        .on(worker_stopped(previous.creation()))
        .expect("the actual worker stop reaches its stable proxy");
    let stop_report = stopped
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("the stable proxy reports its exact worker stop")
        .into_inner();
    assert!(matches!(stop_report, ProxyOutcome::WorkerStopped { .. }));
    let preparing = supervisor
        .on(ChildReport::new(proxy_id, stop_report, Instant::now()))
        .unwrap_or_else(|_| panic!("the exact eligible stop begins preparation"));
    let preparation = match preparing
        .sends
        .worker_preparations
        .into_items()
        .into_iter()
        .map(ActionItemResult::<_>::Unattempted)
        .collect::<Vec<_>>()
        .pop()
        .expect("one-role recovery emits one preparation")
    {
        SettledItem::Unattempted(preparation) => preparation,
        SettledItem::Attempted(_) => panic!("the preparation has not been interpreted"),
    };

    SearchRecovery {
        supervisor,
        proxy,
        proxy_id,
        previous,
        preparation,
    }
}

pub(crate) fn search_capability<Source>(
    supervisor: &mut Active<
        FixedSupervisor<
            Role,
            Worker,
            ImmediateStartup,
            Source,
            Infallible,
            Infallible,
            MixedReplies,
            MixedReplies,
        >,
    >,
) -> CapabilityResult<Role, Worker>
where
    Source: WorkerSource<Role, Worker, ImmediateStartup>,
{
    let queried = supervisor
        .receive(
            RuntimeAddress,
            FixedCommand::capability(
                Role::Search,
                Recipient::<MessageProtocol<RuntimeAddress, CapabilityResult<Role, Worker>>>::global(
                    RuntimeAddress,
                ),
            ),
        )
        .unwrap_or_else(|_| panic!("capability query observes the search service"));
    assert!(queried.creates.is_empty());
    assert!(queried.sends.proxy_observations.is_empty());
    let preparations = queried
        .sends
        .worker_preparations
        .into_items()
        .into_iter()
        .map(ActionItemResult::<_>::Unattempted)
        .collect::<Vec<_>>();
    assert!(preparations.is_empty());
    let operations = queried
        .sends
        .proxy_operations
        .into_items()
        .into_iter()
        .map(ActionItemResult::<_>::Unattempted)
        .collect::<Vec<_>>();
    assert!(operations.is_empty());
    let schedules = queried
        .sends
        .restart_schedules
        .into_items()
        .into_iter()
        .map(ActionItemResult::<_>::Unattempted)
        .collect::<Vec<_>>();
    assert!(schedules.is_empty());
    let NoSends = queried.sends.lifecycle;
    assert!(queried.sends.status_replies.as_slice().is_empty());
    assert!(queried.sends.diagnostics.is_empty());
    assert!(matches!(queried.become_, Step::Continue));
    let reply = queried
        .sends
        .capability_replies
        .into_deliveries()
        .pop()
        .expect("one capability reply is emitted");
    let ReplyDelivery::Logical(delivery) = reply else {
        panic!("the logical capability recipient remains logical")
    };
    delivery.message
}
