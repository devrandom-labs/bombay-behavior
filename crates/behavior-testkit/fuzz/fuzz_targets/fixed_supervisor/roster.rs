//! Ready three-role FixedSupervisor setup backed by actual StableProxy actors.

use core::convert::Infallible;
use std::time::Instant;

use behavior_actors::composition::replies::MixedReplies;
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::proxy::{InitialWorkerOutcome, ProxyOutcome, StableProxy, WorkerStartResult};
use behavior_actors::supervisor::roster;
use behavior_actors::supervisor::roster::{
    FailureReaction, FixedDiagnostic, FixedSupervisor, Recovery,
};
use behavior_actors::worker::WorkerSource;
use behavior_actors::worker::{
    ImmediateStartup, OrderedRoles, StartupLimit, WorkerAttempt, WorkerSubmission,
};
use behavior_actors::{Activate as _, Active};
use behavior_core::{
    ActionItemResult, ChildCreationOutcome, ChildReport, CreateChild, CreationId,
    CreationSettlement, Creations, CreationsSettled, EstablishedActor, EstablishedRecipient,
    ItemSettlement, MessageProtocol, SettledItem, Step,
};

use crate::proxy_control::admit_proxy_operation;
use crate::stable_proxy::{RuntimeAddress, Worker, WorkerEndpoint, drive_ready_proxy};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum Role {
    Search,
    Index,
    Spellcheck,
}

pub(crate) struct ReadyMember {
    pub(crate) role: Role,
    pub(crate) proxy: Active<StableProxy<Worker, ImmediateStartup>>,
    pub(crate) proxy_id: CreationId,
    pub(crate) worker: WorkerAttempt,
}

pub(crate) struct ReadyRoster<Source>
where
    Source: WorkerSource<Role, Worker, ImmediateStartup>,
{
    pub(crate) supervisor: Active<
        FixedSupervisor<
            Role,
            Worker,
            ImmediateStartup,
            Source,
            EstablishedRecipient<
                MessageProtocol<
                    RuntimeAddress,
                    FixedDiagnostic<
                        Role,
                        Worker,
                        ImmediateStartup,
                        Source,
                        MixedReplies,
                        MixedReplies,
                    >,
                >,
            >,
            Infallible,
            MixedReplies,
            MixedReplies,
        >,
    >,
    pub(crate) members: Vec<ReadyMember>,
}

fn initial_worker(role: &Role) -> WorkerSubmission<Worker, ImmediateStartup> {
    let worker = match role {
        Role::Search => Worker::new(1),
        Role::Index => Worker::new(2),
        Role::Spellcheck => Worker::new(3),
    };
    WorkerSubmission::immediate(worker)
}

fn committed_proxies(
    creations: Creations<CreateChild<RuntimeAddress, StableProxy<Worker, ImmediateStartup>>>,
) -> CreationsSettled<RuntimeAddress, StableProxy<Worker, ImmediateStartup>> {
    CreationsSettled::new(CreationSettlement::Settled(
        creations
            .into_iter()
            .map(|creation| {
                let (proxy, actor, kind) = creation.into_parts();
                drop(actor);
                SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::Established(
                    behavior_core::CommittedChild::new(
                        proxy,
                        kind,
                        behavior_core::EstablishedActor::issued(
                            crate::stable_proxy::installed_control::InstalledControl::new(
                                WorkerEndpoint,
                            ),
                        ),
                    ),
                )))
            })
            .collect(),
    ))
}

pub(crate) fn ready_three_role_roster<Source>(recovery: Recovery<Source>) -> ReadyRoster<Source>
where
    Source: WorkerSource<Role, Worker, ImmediateStartup>,
{
    let initialized = roster::new(
        initial_worker,
        OrderedRoles::new(Role::Search, [Role::Index, Role::Spellcheck])
            .expect("three distinct roles form one fixed roster"),
        roster::Config {
            startup: StartupLimit::new(3).expect("three workers may activate together"),
            recovery: recovery,
            failure: FailureReaction::StopSupervisor,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(EstablishedRecipient::issued(
                WorkerEndpoint,
            )),
        },
    )
    .status_by_address()
    .capabilities_by_address()
    .build()
    .unwrap_or_else(|_| panic!("each declared role has an initial worker"))
    .initialize()
    .unwrap_or_else(|_| panic!("fixed-supervisor initialization is pure"));
    let mut supervisor = initialized.behavior;
    let proxy_created = supervisor
        .on(committed_proxies(initialized.actions.creates))
        .unwrap_or_else(|_| panic!("the committed proxies receive their initial inputs"));
    let operations = proxy_created
        .sends
        .proxy_operations
        .into_items()
        .into_iter()
        .map(ActionItemResult::<_>::Unattempted)
        .collect::<Vec<_>>();
    assert_eq!(operations.len(), 3);
    let mut members = Vec::with_capacity(3);

    for (role, operation) in [Role::Search, Role::Index, Role::Spellcheck]
        .into_iter()
        .zip(operations)
    {
        let operation = match operation {
            SettledItem::Unattempted(operation) => operation,
            SettledItem::Attempted(_) => {
                panic!("the fixture intercepts each uninterpreted initial operation")
            }
        };
        let (proxy_id, control, receipt) = admit_proxy_operation(
            operation,
            EstablishedActor::<StableProxy<Worker, ImmediateStartup>>::issued(
                crate::stable_proxy::installed_control::InstalledControl::new(WorkerEndpoint),
            ),
        );
        let (proxy, _, outcome) = drive_ready_proxy(StableProxy::immediate(), control);
        let worker = match &outcome {
            ProxyOutcome::Initial {
                outcome:
                    InitialWorkerOutcome::Resolved {
                        result: WorkerStartResult::Ready { attempt, .. },
                    },
            } => attempt.clone(),
            ProxyOutcome::Initial { .. }
            | ProxyOutcome::Replacement { .. }
            | ProxyOutcome::WorkerStopped { .. }
            | ProxyOutcome::Unavailable { .. } => panic!("each initial proxy reaches ready"),
        };
        let accepted = supervisor
            .on(SettledItem::Attempted(ItemSettlement::Accepted(receipt)))
            .unwrap_or_else(|_| panic!("the exact initial proxy input is accepted"));
        assert!(matches!(accepted.become_, Step::Continue));
        let opened = supervisor
            .on(ChildReport::new(proxy_id, outcome, Instant::now()))
            .unwrap_or_else(|_| panic!("the exact proxy outcome opens its role"));
        assert!(matches!(opened.become_, Step::Continue));
        members.push(ReadyMember {
            role,
            proxy,
            proxy_id,
            worker,
        });
    }

    ReadyRoster {
        supervisor,
        members,
    }
}
