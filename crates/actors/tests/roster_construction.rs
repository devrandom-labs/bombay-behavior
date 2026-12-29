use behavior::InterpretationProgress;
mod installed_control;

use core::marker::PhantomData;
use core::time::Duration;
use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;

use behavior::{
    ActiveTurn, Address, Behavior, BehaviorActed, ChildCreationOutcome, ChildInputReason,
    CreationId, CreationKind, CreationSettlement, CreationsSettled, EndpointAddress,
    EstablishedActor, ItemSettlement, MessageProtocol, Never, NoBirths, NoSends, Protocol,
    SettledItem, User,
};
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::proxy::{
    ProxyControl, ProxyControlAdmission, ProxyOperation, ProxyPhase, StableProxy,
};
use behavior_actors::supervisor::roster;
use behavior_actors::supervisor::roster::{FailureReaction, Recovery, RecoveryPolicy, Strategy};
use behavior_actors::worker::{
    InitialWorkerPreparation, OrderedRoles, RestartLimit, RestartRelease, StartupLimit,
    StartupPlan, WorkerSource, WorkerSubmission, role_factory,
};
use behavior_actors::{Activate, Active};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct RuntimeAddr(u64);

impl Address for RuntimeAddr {
    type Nonce = u64;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Endpoint(u64);

impl EndpointAddress for RuntimeAddr {
    type Established<P>
        = Endpoint
    where
        P: Protocol<Addr = Self>;

    type Installed<B>
        =
        installed_control::InstalledControl<B, <Self as EndpointAddress>::Established<B::Protocol>>
    where
        B: behavior::Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(
        installed: &Self::Installed<B>,
    ) -> <Self as EndpointAddress>::Established<B::Protocol>
    where
        B: behavior::Behavior<Protocol: Protocol<Addr = Self>>,
    {
        installed.endpoint().clone()
    }

    fn address<P>(endpoint: &Endpoint) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        RuntimeAddr(endpoint.0)
    }
}

#[derive(Debug, Eq, PartialEq)]
enum SearchRole {
    Search,
    Index,
    Spellcheck,
}

#[derive(Debug, Eq, PartialEq)]
enum SearchWorker {
    Search,
    Index,
    Spellcheck,
}

impl Behavior for SearchWorker {
    type Protocol = MessageProtocol<RuntimeAddr, Never>;
    type Event = User<RuntimeAddr, Never>;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {}
    }
}

#[derive(Debug, Eq, PartialEq)]
struct SearchStartup(SearchWorker);

impl StartupPlan for SearchStartup {
    type Ready = ();
    type Rejection = Never;

    fn start(
        self,
    ) -> impl core::future::Future<Output = Result<Self::Ready, Self::Rejection>> + Send {
        core::future::ready(Ok(()))
    }
}

#[derive(Debug, Eq, PartialEq)]
enum PreparationRejection {
    IndexUnavailable,
}

#[derive(Debug, Eq, PartialEq)]
struct DiagnosticRoute;

#[derive(Debug, Eq, PartialEq)]
struct LifecycleRoute;

#[derive(Debug, Eq, PartialEq)]
struct SearchWorkerSource {
    authority: u8,
}

impl WorkerSource<SearchRole, SearchWorker, SearchStartup> for SearchWorkerSource {
    type WorkerRejection = PreparationRejection;
    type SourceRejection = Never;
}

fn worker_for(role: &SearchRole) -> SearchWorker {
    match role {
        SearchRole::Search => SearchWorker::Search,
        SearchRole::Index => SearchWorker::Index,
        SearchRole::Spellcheck => SearchWorker::Spellcheck,
    }
}

fn submission_for(role: &SearchRole) -> WorkerSubmission<SearchWorker, SearchStartup> {
    let worker = worker_for(role);
    WorkerSubmission::with_startup(worker, SearchStartup(worker_for(role)))
}

fn restart_limit() -> RestartLimit {
    RestartLimit::new(3, Duration::from_secs(60))
}

fn recovery() -> Recovery<SearchWorkerSource> {
    Recovery::permanent(
        SearchWorkerSource { authority: 17 },
        RecoveryPolicy {
            strategy: Strategy::RestForOne,
            limit: restart_limit(),
            delay: RestartRelease::linear(Duration::from_secs(2), Duration::from_secs(30))
                .expect("release durations are ordered and positive"),
        },
    )
}

#[test]
fn canonical_construction_prepares_every_declared_role() {
    let prepared = Rc::new(Cell::new(0_usize));
    let observed = Rc::clone(&prepared);
    let roles = OrderedRoles::new(
        SearchRole::Search,
        [SearchRole::Index, SearchRole::Spellcheck],
    )
    .expect("search roles are unique");
    let startup = StartupLimit::new(2).expect("startup capacity is positive");

    let declaration = roster::new(
        move |role| {
            observed.set(observed.get() + 1);
            Ok::<_, PreparationRejection>(submission_for(role))
        },
        roles,
        roster::Config {
            startup: startup,
            recovery: recovery(),
            failure: FailureReaction::StopSupervisor,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(DiagnosticRoute),
        },
    );
    assert_eq!(prepared.get(), 0);
    let _supervisor = declaration
        .publish_lifecycle(LifecycleRoute)
        .build()
        .unwrap_or_else(|_| panic!("every initial worker prepares"));

    assert_eq!(prepared.get(), 3);
}

#[test]
fn route_free_diagnostic_termination_needs_no_annotation() {
    let roles = OrderedRoles::new(SearchRole::Search, []).expect("one role is non-empty");

    let _supervisor = roster::new(
        |_| WorkerSubmission::immediate(SearchWorker::Search),
        roles,
        roster::Config {
            startup: StartupLimit::new(1).expect("startup capacity is positive"),
            recovery: Recovery::temporary(),
            failure: FailureReaction::RetireMember,
            shutdown: ActorDrainPolicy::RetireActorGraphAfter {
                deadline: Duration::ZERO,
            },
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("the worker prepares"));
}

#[test]
fn transient_recovery_infers_its_worker_source() {
    let roles = OrderedRoles::new(SearchRole::Search, []).expect("one role is non-empty");

    let _supervisor = roster::new(
        |role: &SearchRole| Ok::<_, PreparationRejection>(submission_for(role)),
        roles,
        roster::Config {
            startup: StartupLimit::new(1).expect("startup capacity is positive"),
            recovery: Recovery::transient(
                SearchWorkerSource { authority: 29 },
                RecoveryPolicy {
                    strategy: Strategy::OneForOne,
                    limit: restart_limit(),
                    delay: RestartRelease::immediate(),
                },
            ),
            failure: FailureReaction::RetireMember,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("the worker prepares"));
}

struct SearchProxyHost {
    creation: CreationId,
    proxy: Active<StableProxy<SearchWorker, SearchStartup>>,
    worker_creations: usize,
}

impl ProxyControlAdmission<SearchWorker, SearchStartup> for SearchProxyHost {
    fn admit_proxy_control(
        &mut self,
        creation: CreationId,
        control: ProxyControl<SearchWorker, SearchStartup>,
    ) -> ItemSettlement<
        ProxyControl<SearchWorker, SearchStartup>,
        EstablishedActor<StableProxy<SearchWorker, SearchStartup>>,
        ChildInputReason,
        Never,
    > {
        if creation != self.creation {
            return ItemSettlement::Rejected {
                item: control,
                reason: ChildInputReason::MissingBinding,
            };
        }
        let actions = self
            .proxy
            .on(control)
            .unwrap_or_else(|_| panic!("the exact proxy accepts its initial control"));
        self.worker_creations += actions.creates.len();
        ItemSettlement::Accepted(EstablishedActor::issued(
            installed_control::InstalledControl::new(Endpoint(100)),
        ))
    }
}

#[test]
fn initialization_creates_and_admits_one_ordered_proxy_batch() {
    let roles = OrderedRoles::new(SearchRole::Search, [SearchRole::Index])
        .expect("search roles are unique");
    let supervisor = roster::new(
        |role: &SearchRole| Ok::<_, PreparationRejection>(submission_for(role)),
        roles,
        roster::Config {
            startup: StartupLimit::new(1).expect("startup capacity is positive"),
            recovery: Recovery::temporary(),
            failure: FailureReaction::RetireMember,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("both workers prepare"));
    let initialized = supervisor
        .initialize()
        .unwrap_or_else(|_| panic!("initialization emits one proxy batch"));
    assert_eq!(initialized.actions.creates.len(), 2);
    assert_eq!(initialized.actions.sends.proxy_observations.len(), 2);
    let creation_ids: Vec<_> = initialized
        .actions
        .creates
        .iter()
        .map(|creation| creation.id().get())
        .collect();
    assert_eq!(creation_ids, [1, 2]);
    assert!(
        initialized
            .actions
            .creates
            .iter()
            .all(|creation| creation.kind() == CreationKind::Birth
                && creation.child().phase() == ProxyPhase::Dormant)
    );
    let observed_ids: Vec<_> = initialized
        .actions
        .sends
        .proxy_observations
        .iter()
        .map(|observation| observation.child.get())
        .collect();
    assert_eq!(observed_ids, creation_ids);

    let settlements = initialized
        .actions
        .creates
        .into_iter()
        .enumerate()
        .map(|(position, creation)| {
            let (id, proxy, kind) = creation.into_parts();
            drop(proxy);
            SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::Established(
                behavior::CommittedChild::new(
                    id,
                    kind,
                    behavior::EstablishedActor::issued(installed_control::InstalledControl::new(
                        Endpoint(100 + position as u64),
                    )),
                ),
            )))
        })
        .collect();
    let mut supervisor = initialized.behavior;
    let actions = supervisor
        .on(CreationsSettled::new(CreationSettlement::Settled(
            settlements,
        )))
        .unwrap_or_else(|_| panic!("the exact ordered proxy batch is admitted"));

    assert_eq!(actions.sends.proxy_operations.len(), 1);
    assert_eq!(actions.creates.len(), 0);

    let operation = actions
        .sends
        .proxy_operations
        .into_items()
        .pop()
        .unwrap_or_else(|| panic!("the first proxy operation is issued"));
    let proxy = StableProxy::new()
        .initialize()
        .unwrap_or_else(|_| panic!("proxy initialization is pure"))
        .behavior;
    let mut host = SearchProxyHost {
        creation: operation.creation(),
        proxy,
        worker_creations: 0,
    };
    let settlement = {
        let mut progress = Some(InterpretationProgress::Original(operation));
        ProxyOperation::settle(&mut progress, &mut host);
        let Some(InterpretationProgress::Completed(settlement)) = progress else {
            panic!("the actual proxy host must return its complete settlement");
        };
        settlement.into_settlement()
    };
    assert!(matches!(settlement, ItemSettlement::Accepted(_)));
    assert_eq!(host.worker_creations, 1);
    let settled = supervisor
        .on(SettledItem::Attempted(settlement))
        .unwrap_or_else(|_| panic!("the fixed supervisor accepts its exact proxy receipt"));
    assert_eq!(settled.sends.proxy_operations.len(), 0);
}

#[test]
fn preparation_rejection_returns_every_owned_input() {
    let roles = OrderedRoles::new(
        SearchRole::Search,
        [SearchRole::Index, SearchRole::Spellcheck],
    )
    .expect("search roles are unique");
    let startup = StartupLimit::new(2).expect("startup capacity is positive");

    let route = Box::new(vec![173_u8, 179]);
    let route_address = core::ptr::from_ref(route.as_ref());

    let mut rejection = match roster::new(
        |role| match role {
            SearchRole::Index => Err(PreparationRejection::IndexUnavailable),
            SearchRole::Search | SearchRole::Spellcheck => Ok(submission_for(role)),
        },
        roles,
        roster::Config {
            startup: startup,
            recovery: recovery(),
            failure: FailureReaction::StopSupervisor,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(route),
        },
    )
    .build()
    {
        Ok(_) => panic!("index preparation must be rejected"),
        Err(rejection) => rejection,
    };

    assert_eq!(rejection.workers.prepared.len(), 1);
    assert_eq!(rejection.workers.prepared[0].role, SearchRole::Search);
    assert_eq!(
        rejection.workers.prepared[0].submission,
        WorkerSubmission::with_startup(SearchWorker::Search, SearchStartup(SearchWorker::Search))
    );
    assert_eq!(rejection.workers.role, SearchRole::Index);
    assert_eq!(
        rejection.workers.reason,
        PreparationRejection::IndexUnavailable
    );
    assert_eq!(rejection.workers.remaining, [SearchRole::Spellcheck]);
    assert_eq!(rejection.config.startup, startup);
    assert_eq!(rejection.config.recovery, recovery());
    assert_eq!(rejection.config.failure, FailureReaction::StopSupervisor);
    assert_eq!(
        rejection.config.shutdown,
        ActorDrainPolicy::WaitForActorGraph
    );
    let DiagnosticDisposition::DeliverTo(route) = rejection.config.diagnostics else {
        panic!("construction returns the original diagnostic route");
    };
    assert_eq!(core::ptr::from_ref(route.as_ref()), route_address);
    assert_eq!(*route, [173_u8, 179]);
    assert_eq!(rejection.lifecycle, None);
    let returned = (rejection.workers.factory)(&SearchRole::Spellcheck);
    assert_eq!(
        returned,
        Ok(WorkerSubmission::with_startup(
            SearchWorker::Spellcheck,
            SearchStartup(SearchWorker::Spellcheck)
        ))
    );
}

#[derive(Debug)]
struct NonEqSingleRole(
    #[expect(dead_code, reason = "proves OrderedRoles::single needs no Eq")] f64,
);

struct ClonedFixedSource<Role, Factory, Preparation> {
    #[expect(dead_code, reason = "test source mirrors Bombay WorkerFactory storage")]
    factory: Factory,
    role: PhantomData<fn(&Role) -> Preparation>,
}

impl<Role, Factory, Preparation> ClonedFixedSource<Role, Factory, Preparation> {
    const fn new(factory: Factory) -> Self {
        Self {
            factory,
            role: PhantomData,
        }
    }
}

impl<Role, Factory, Preparation> WorkerSource<Role, SearchWorker, SearchStartup>
    for ClonedFixedSource<Role, Factory, Preparation>
where
    Factory: FnMut(&Role) -> Preparation + Send,
    Preparation: InitialWorkerPreparation<Worker = SearchWorker, Plan = SearchStartup>,
    Preparation::Rejection: Send,
{
    type WorkerRejection = Preparation::Rejection;
    type SourceRejection = Never;
}

#[test]
fn single_role_and_cloned_role_factory_construct_fixed_roster_without_eq_or_duplicate_closure() {
    let shared = Arc::new(42_u8);
    let factory = role_factory(move |role: &NonEqSingleRole| {
        let _ = (role, *shared);
        WorkerSubmission::with_startup(SearchWorker::Search, SearchStartup(SearchWorker::Search))
    });
    let second_shared = Arc::new(99_u8);
    let unannotated = role_factory(move |role| {
        let _ = *second_shared;
        submission_for(role)
    });
    let _single_non_eq = roster::new(
        factory.clone(),
        OrderedRoles::single(NonEqSingleRole(1.0)),
        roster::Config {
            startup: StartupLimit::new(1).expect("startup capacity is positive"),
            recovery: Recovery::permanent(
                ClonedFixedSource::new(factory),
                RecoveryPolicy {
                    strategy: Strategy::OneForOne,
                    limit: restart_limit(),
                    delay: RestartRelease::immediate(),
                },
            ),
            failure: FailureReaction::StopSupervisor,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("single non-Eq role prepares"));

    let _unannotated_roster = roster::new(
        unannotated.clone(),
        OrderedRoles::single(SearchRole::Search),
        roster::Config {
            startup: StartupLimit::new(1).expect("startup capacity is positive"),
            recovery: Recovery::transient(
                ClonedFixedSource::new(unannotated),
                RecoveryPolicy {
                    strategy: Strategy::OneForOne,
                    limit: restart_limit(),
                    delay: RestartRelease::immediate(),
                },
            ),
            failure: FailureReaction::StopSupervisor,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("unannotated borrowed-role closure clones and builds"));
}
