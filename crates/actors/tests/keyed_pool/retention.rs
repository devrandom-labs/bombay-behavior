use std::convert::Infallible;
use std::time::Instant;

use behavior::{
    Behavior, ChildCreationOutcome, ChildHead, ChildReport, CommittedChild, CreateChild,
    CreationId, CreationSettlement, CreationsSettled, EstablishedActor, ItemSettlement,
    MessageProtocol, Recipient, SettledItem, Step,
};
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::router::{
    self, BindingCapacity, BindingRequestId, KeyRetentionPolicy, KeyedAdmissionRejection,
    KeyedCommand, KeyedEvent, KeyedOutcome, KeyedPool,
};
use behavior_actors::pool::{
    Admission, AssignWorker, BacklogCapacity, CustomerDelivery, FailOnInterruption,
    PoolFailureReaction, PoolRecovery, SubmissionId,
};
use behavior_actors::worker::{
    ImmediateStartup, OrderedRoles, StartupLimit, WorkerInitializationOutcome,
};
use behavior_actors::{Activate as _, Active, StopOnShutdown};

use super::assignment_delivery::accepted_assignment;
use super::domain::{
    Account, Endpoint, RuntimeAddr, SearchJob, SearchResult, SearchRole, SearchWorker,
    prepare_worker,
};
use super::installed_control::InstalledControl;

type Assign = AssignWorker<<SearchWorker as Behavior>::Protocol, SearchJob>;
type Pool = Active<
    KeyedPool<
        SearchRole,
        SearchWorker,
        ImmediateStartup,
        behavior::Never,
        fn(&Account) -> SearchRole,
        Infallible,
        Account,
        SearchJob,
        SearchResult,
        FailOnInterruption,
    >,
>;

fn commit_worker(
    creation: CreateChild<RuntimeAddr, StopOnShutdown<SearchWorker>>,
) -> CreationsSettled<RuntimeAddr, StopOnShutdown<SearchWorker>> {
    let (worker, _, kind) = creation.into_parts();
    CreationsSettled::new(CreationSettlement::Settled(
        [SettledItem::Attempted(ItemSettlement::Accepted(
            ChildCreationOutcome::<StopOnShutdown<SearchWorker>, ChildHead>::Established(
                CommittedChild::new(
                    worker,
                    kind,
                    EstablishedActor::issued(InstalledControl::new(Endpoint(40))),
                ),
            ),
        ))]
        .into_iter()
        .collect(),
    ))
}

/// Start one ready worker behind a table that evicts idle keys.
async fn evicting_pool(bindings: usize) -> (Pool, CreationId) {
    let selector: fn(&Account) -> SearchRole = |_| SearchRole::Primary;
    let bindings = BindingCapacity::new(bindings)
        .unwrap_or_else(|_| panic!("a positive binding capacity is valid"))
        .with_retention(KeyRetentionPolicy::EvictIdleLru);
    let initialized = router::new(
        prepare_worker,
        OrderedRoles::new(SearchRole::Primary, []).unwrap_or_else(|_| panic!("one role is valid")),
        selector,
        router::Config {
            startup: StartupLimit::new(1).unwrap_or_else(|_| panic!("one startup is valid")),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(4),
            bindings,
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .unwrap_or_else(|_| panic!("the infallible factory constructs the pool"))
    .initialize()
    .unwrap_or_else(|error| panic!("initialization failed: {error}"));
    let mut pool = initialized.behavior;
    let [creation] = initialized
        .actions
        .creates
        .into_iter()
        .collect::<Vec<_>>()
        .try_into()
        .unwrap_or_else(|_| panic!("one role creates one worker"));
    let worker = CreateChild::id(&creation);
    let created = pool
        .on(commit_worker(creation))
        .unwrap_or_else(|error| panic!("worker creation failed: {error}"));
    let [initialization] = created
        .sends
        .worker_initializations
        .into_requests()
        .try_into()
        .unwrap_or_else(|_| panic!("the created worker initializes once"));
    let initialized = pool
        .on(initialization.resolve(WorkerInitializationOutcome::ReadyForStartup))
        .unwrap_or_else(|error| panic!("worker initialization failed: {error}"));
    let [startup] = initialized
        .sends
        .worker_startups
        .into_requests()
        .try_into()
        .unwrap_or_else(|_| panic!("the initialized worker starts once"));
    let started = pool
        .on(startup.started())
        .unwrap_or_else(|error| panic!("worker start failed: {error}"));
    assert!(matches!(started.become_, Step::Continue));
    let ready = pool
        .on(startup.start(Instant::now).await)
        .unwrap_or_else(|error| panic!("worker readiness failed: {error}"));
    assert!(matches!(ready.become_, Step::Continue));
    (pool, worker)
}

enum Submitted {
    Assigned(Assign),
    Queued,
    Rejected(KeyedAdmissionRejection),
}

fn submit(pool: &mut Pool, submission: u64, account: u64) -> Submitted {
    let customer = Recipient::<
        MessageProtocol<RuntimeAddr, KeyedOutcome<Account, SearchRole, SearchJob, SearchResult>>,
    >::global(RuntimeAddr(90));
    let actions = pool
        .receive(
            RuntimeAddr(7),
            KeyedCommand::submit(
                SubmissionId::new(submission),
                Account(account),
                SearchJob(1),
                customer,
                Admission::at(Instant::now()),
            ),
        )
        .unwrap_or_else(|error| panic!("submission failed: {error}"));
    let [outcome] = actions
        .sends
        .customer_outcomes
        .into_requests()
        .try_into()
        .unwrap_or_else(|_| panic!("one submission has one outcome"));
    match outcome {
        CustomerDelivery::RejectedLogical { delivery, .. } => match delivery.message {
            KeyedOutcome::Rejected { reason, .. } => Submitted::Rejected(reason),
            _ => panic!("a rejected delivery carries a rejection"),
        },
        CustomerDelivery::Logical { .. } => {
            match actions.sends.worker_assignments.into_items().pop() {
                Some(assignment) => Submitted::Assigned(assignment),
                None => Submitted::Queued,
            }
        }
        CustomerDelivery::Established { .. } | CustomerDelivery::RejectedEstablished { .. } => {
            panic!("the customer chose a logical route")
        }
    }
}

fn complete(pool: &mut Pool, worker: CreationId, assignment: Assign) {
    let (receipt, delivery) = accepted_assignment(assignment);
    let assigned = pool
        .transition(KeyedEvent::AssignmentSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(receipt),
        )))
        .unwrap_or_else(|error| panic!("assignment receipt failed: {error}"));
    assert!(assigned.sends.customer_outcomes.is_empty());
    let completion = delivery.message.complete(SearchResult(101)).into_inner();
    let completed = pool
        .on(ChildReport::new(worker, completion, Instant::now()))
        .unwrap_or_else(|error| panic!("completion failed: {error}"));
    assert_eq!(completed.sends.customer_outcomes.len(), 1);
}

#[tokio::test]
async fn an_idle_key_is_evicted_for_a_smaller_new_key() {
    let (mut pool, worker) = evicting_pool(1).await;
    let Submitted::Assigned(assignment) = submit(&mut pool, 1, 5) else {
        panic!("the idle worker takes the first job")
    };
    complete(&mut pool, worker, assignment);

    let Submitted::Assigned(assignment) = submit(&mut pool, 2, 3) else {
        panic!("the idle key makes room for the new key")
    };
    complete(&mut pool, worker, assignment);
}

#[tokio::test]
async fn a_key_with_a_busy_job_is_not_evicted() {
    let (mut pool, _) = evicting_pool(1).await;
    let Submitted::Assigned(_assignment) = submit(&mut pool, 1, 5) else {
        panic!("the idle worker takes the first job")
    };

    let Submitted::Rejected(reason) = submit(&mut pool, 2, 3) else {
        panic!("the busy key keeps the only binding")
    };
    assert_eq!(reason, KeyedAdmissionRejection::BindingCapacityExhausted);
}

#[tokio::test]
async fn a_key_with_a_queued_job_is_not_evicted() {
    let (mut pool, _) = evicting_pool(2).await;
    let Submitted::Assigned(_assignment) = submit(&mut pool, 1, 5) else {
        panic!("the idle worker takes the first job")
    };
    let Submitted::Queued = submit(&mut pool, 2, 6) else {
        panic!("the busy worker queues the second key's job")
    };

    let Submitted::Rejected(reason) = submit(&mut pool, 3, 7) else {
        panic!("the busy key and the queued key keep both bindings")
    };
    assert_eq!(reason, KeyedAdmissionRejection::BindingCapacityExhausted);
}

#[test]
fn a_binding_request_returns_its_authored_value() {
    assert_eq!(BindingRequestId::new(47).get(), 47);
}
