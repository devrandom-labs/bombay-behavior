#![deny(
    clippy::needless_pass_by_value,
    clippy::unnecessary_wraps,
    clippy::unused_self
)]

use core::convert::Infallible;
use core::marker::PhantomData;
use core::time::Duration;
use std::cell::Cell;
use std::sync::Arc;

use behavior::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase, CreationKind,
    EndpointAddress, InterpreterRequests, Never, NoBirths, Protocol, ReportToParent, User,
};
mod installed_control;
use behavior_actors::Activate as _;
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::queue;
use behavior_actors::pool::{
    Assignment, BacklogCapacity, Completion, PoolFailureReaction, PoolRecovery, RecoveryPolicy,
    RetryOnInterruption,
};
use behavior_actors::worker::{
    ImmediateStartup, InitialWorkerPreparation, OrderedRoles, RestartLimit, RestartRelease,
    StartupLimit, WorkerSource, WorkerSubmission, role_factory,
};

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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SearchRole {
    Primary,
    Secondary,
    Reserve,
}

#[derive(Debug, Eq, PartialEq)]
struct SearchWorker;

impl Protocol for SearchWorker {
    type Addr = RuntimeAddr;
    type Msg = Assignment<u8>;
}

impl BehaviorBase for SearchWorker {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for SearchWorker {
    type Protocol = Self;
    type Event = User<RuntimeAddr, Assignment<u8>>;
    type Sends = InterpreterRequests<ReportToParent<Completion<u16>>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let result = u16::from(*event.message.payload());
        Ok(Actions::cont().with_send(event.message.complete(result)))
    }
}

struct ClonedPoolSource<Role, Factory, Preparation> {
    #[expect(dead_code, reason = "test source mirrors Bombay WorkerFactory storage")]
    factory: Factory,
    role: PhantomData<fn(&Role) -> Preparation>,
}

impl<Role, Factory, Preparation> ClonedPoolSource<Role, Factory, Preparation> {
    const fn new(factory: Factory) -> Self {
        Self {
            factory,
            role: PhantomData,
        }
    }
}

impl<Role, Factory, Preparation> WorkerSource<Role, SearchWorker, ImmediateStartup>
    for ClonedPoolSource<Role, Factory, Preparation>
where
    Factory: FnMut(&Role) -> Preparation + Send,
    Preparation: InitialWorkerPreparation<Worker = SearchWorker, Plan = ImmediateStartup>,
    Preparation::Rejection: Send,
{
    type WorkerRejection = Preparation::Rejection;
    type SourceRejection = Never;
}

#[test]
fn initial_workers_preserve_roster_order_and_fresh_creation() {
    let prepared = Cell::new(0_usize);
    let declaration = queue::new(
        |_| {
            prepared.set(prepared.get() + 1);
            WorkerSubmission::immediate(SearchWorker)
        },
        OrderedRoles::new(SearchRole::Primary, [SearchRole::Reserve])
            .expect("two distinct search roles"),
        queue::Config {
            startup: StartupLimit::new(1).expect("one activation"),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(4),
            dwell: None,
            interruption: RetryOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    );
    assert_eq!(prepared.get(), 0);
    let pool = declaration
        .build()
        .unwrap_or_else(|_| panic!("both workers are prepared"));
    assert_eq!(prepared.get(), 2);
    let initialized = pool
        .initialize()
        .unwrap_or_else(|_| panic!("initialization emits the complete creation batch"));
    assert_eq!(initialized.actions.creates.len(), 2);
    assert_eq!(initialized.actions.sends.worker_observations.len(), 2);
    assert!(
        initialized
            .actions
            .creates
            .iter()
            .all(|creation| creation.kind() == CreationKind::Birth)
    );
    let creations: Vec<_> = initialized
        .actions
        .creates
        .iter()
        .map(|creation| creation.id())
        .collect();
    let observations: Vec<_> = initialized
        .actions
        .sends
        .worker_observations
        .iter()
        .map(|observation| observation.child)
        .collect();
    assert_eq!(creations, observations);
}

#[test]
fn preparation_refusal_returns_all_workers_and_original_configuration() {
    let route = Box::new(vec![173_u8, 179]);
    let route_address = core::ptr::from_ref(route.as_ref());
    let activation = StartupLimit::new(2).expect("two activations");
    let mut rejection = match queue::new(
        |role| match role {
            SearchRole::Primary | SearchRole::Reserve => {
                Ok(WorkerSubmission::immediate(SearchWorker))
            }
            SearchRole::Secondary => Err(Box::new(vec![181_u8, 191])),
        },
        OrderedRoles::new(
            SearchRole::Primary,
            [SearchRole::Secondary, SearchRole::Reserve],
        )
        .expect("three distinct search roles"),
        queue::Config {
            startup: activation,
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(4),
            dwell: None,
            interruption: RetryOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::deliver_to(route),
        },
    )
    .build()
    {
        Ok(_) => panic!("secondary preparation must return its refusal"),
        Err(rejection) => rejection,
    };
    assert_eq!(rejection.workers.prepared.len(), 1);
    assert_eq!(rejection.workers.prepared[0].role, SearchRole::Primary);
    assert_eq!(
        rejection.workers.prepared[0].submission,
        WorkerSubmission::immediate(SearchWorker)
    );
    assert_eq!(rejection.workers.role, SearchRole::Secondary);
    assert_eq!(*rejection.workers.reason, [181_u8, 191]);
    assert_eq!(rejection.workers.remaining, [SearchRole::Reserve]);
    assert_eq!(rejection.config.startup, activation);
    assert_eq!(
        rejection.config.recovery,
        PoolRecovery::temporary(PoolFailureReaction::RetireRole)
    );
    assert_eq!(rejection.config.backlog, BacklogCapacity::new(4));
    assert_eq!(rejection.config.interruption, RetryOnInterruption);
    assert_eq!(
        rejection.config.shutdown,
        ActorDrainPolicy::WaitForActorGraph
    );
    let DiagnosticDisposition::DeliverTo(route) = rejection.config.diagnostics else {
        panic!("the complete owned diagnostic route is returned");
    };
    assert_eq!(core::ptr::from_ref(route.as_ref()), route_address);
    assert_eq!(*route, [173_u8, 179]);
    let returned = (rejection.workers.factory)(&SearchRole::Reserve);
    assert_eq!(returned, Ok(WorkerSubmission::immediate(SearchWorker)));
}

#[test]
fn single_role_and_cloned_role_factory_infer_borrowed_role_without_duplicate_closure() {
    let tag = Arc::new(7_u8);
    let factory = role_factory(move |role| {
        let _ = (*role, *tag);
        WorkerSubmission::immediate(SearchWorker)
    });
    let pool = queue::new(
        factory.clone(),
        OrderedRoles::single(SearchRole::Primary),
        queue::Config {
            startup: StartupLimit::new(1).expect("one activation"),
            recovery: PoolRecovery::permanent(
                ClonedPoolSource::new(factory),
                RecoveryPolicy {
                    limit: RestartLimit::new(2, Duration::from_secs(30)),
                    delay: RestartRelease::immediate(),
                    failure: PoolFailureReaction::RetireRole,
                },
            ),
            backlog: BacklogCapacity::new(2),
            dwell: None,
            interruption: RetryOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("single role pool builds with cloned factory"));
    let initialized = pool
        .initialize()
        .unwrap_or_else(|_| panic!("single role pool initializes"));
    assert_eq!(initialized.actions.creates.len(), 1);
}
