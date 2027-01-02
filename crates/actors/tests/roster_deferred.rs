//! Deferred initial preparation: every stable proxy exists before any worker.

mod installed_control;

#[path = "support/proxy_control.rs"]
mod proxy_control;

use core::convert::Infallible;
use core::ops::ControlFlow;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use behavior::{
    ActionItemResult, Actions, ActiveTurn, Address, Behavior, BehaviorActed, ChildCreationOutcome,
    ChildNamespaceExhausted, ChildReport, CommittedChild, CreateChild, CreationId, CreationKind,
    CreationRejection, CreationSettlement, Creations, CreationsSettled, EndpointAddress,
    EstablishedActor, EstablishedRecipient, Here, InterpreterFault, ItemSettlement,
    MessageProtocol, Never, NoBirths, NoSends, Protocol, RoutedCreation, SendEffects as _,
    SettledItem, SourceActions, Step, User,
};
use behavior_actors::diagnostic::{DiagnosticAction, DiagnosticDisposition, DiagnosticRoute};
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::proxy::{
    InitialWorkerOutcome, ProxyControl, ProxyInputResult, ProxyOperation, ProxyOutcome, ProxyPhase,
    ReplacementOutcome, StableProxy, WorkerStartResult,
};
use behavior_actors::supervisor::roster;
use behavior_actors::supervisor::roster::{
    CapabilityResult, DeferredRecovery, EstablishedRoster, FailureReaction, FixedCommand,
    FixedDiagnostic, FixedLifecycle, FixedLifecycleEvent, FixedSnapshot, FixedSupervisor,
    FixedSupervisorError, FixedSupervisorEvent, InitialSource, MemberStatus, Recovery,
    RecoveryPolicy, Strategy, UnavailablePhase, WorkerPreparationFailureReason,
    WorkerUnavailableParts,
};
use behavior_actors::worker::{
    OrderedRoles, PrepareWorkers, RestartLimit, RestartRelease, StartingWorkerPreparation,
    StartupLimit, WorkerAttempt, WorkerInitializationOutcome, WorkerPreparation, WorkerSource,
    WorkerSubmission,
};
use behavior_actors::{
    Activate as _, Active, ChildStopped, Crash, Exit, ScheduleAfter, ScheduleAfterRejection,
    TimerElapsed, TimerScheduled,
};

use proxy_control::{admit_proxy_operation, refuse_proxy_operation};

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
        B: Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(
        installed: &Self::Installed<B>,
    ) -> <Self as EndpointAddress>::Established<B::Protocol>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>,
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

/// One bookshop service. `Audit` is never declared in a roster.
#[derive(Debug, Eq, PartialEq)]
enum Shop {
    Gateway,
    Catalog,
    Ledger,
    Audit,
}

/// Undelivered work. It is deliberately not `Clone`.
#[derive(Debug, Eq, PartialEq)]
struct Order {
    title: String,
}

/// Counts the drop of the one worker that owns it.
#[derive(Debug)]
struct DropCount(Arc<AtomicUsize>);

impl PartialEq for DropCount {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for DropCount {}

impl Drop for DropCount {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// A service worker built with the exact proxies of its peers.
#[derive(Debug, Eq, PartialEq)]
struct ShopWorker {
    peers: Vec<EstablishedRecipient<Service>>,
    drops: Option<DropCount>,
}

type Service = MessageProtocol<RuntimeAddr, Order>;

impl Behavior for ShopWorker {
    type Protocol = Service;
    type Event = User<RuntimeAddr, Order>;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

#[derive(Debug, Eq, PartialEq)]
enum WorkerRefused {
    MissingStock,
}

#[derive(Debug, Eq, PartialEq)]
enum SourceRefused {
    Closed,
}

/// The one affine worker source. Its drop count exposes a lost or copied source.
struct Workshop {
    drops: Arc<AtomicUsize>,
}

impl Drop for Workshop {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

impl WorkerSource<Shop, ShopWorker> for Workshop {
    type WorkerRejection = WorkerRefused;
    type SourceRejection = SourceRefused;
}

type Proxy = StableProxy<ShopWorker>;
type Outcome = ProxyOutcome<ShopWorker>;
type Operation = ProxyOperation<Here, ShopWorker>;
type Peers = EstablishedRoster<Shop, Service>;
type Request = PrepareWorkers<Workshop, Shop, ShopWorker, Peers>;
type Starting = StartingWorkerPreparation<Workshop, Shop, ShopWorker, Peers>;
type Prepared = WorkerPreparation<Workshop, Shop, ShopWorker>;
type Event = FixedSupervisorEvent<Shop, ShopWorker, ActionItemResult<Request>, Prepared>;
type Diagnostic = FixedDiagnostic<Shop, ShopWorker, Workshop>;
type Lifecycle = FixedLifecycle<Shop, ShopWorker>;
type Supervisor<Route, LifecycleRoute = EstablishedRecipient<LifecycleInbox>> =
    FixedSupervisor<Shop, ShopWorker, Workshop, Route, LifecycleRoute>;
type DiagnosticRecipient = EstablishedRecipient<DiagnosticInbox>;
type ProxyBirths = Creations<CreateChild<RuntimeAddr, Proxy>>;
type Acted<Route> =
    Actions<RuntimeAddr, Never, <Supervisor<Route> as Behavior>::Sends, behavior::Births<Proxy>>;

struct LifecycleInbox;

impl Protocol for LifecycleInbox {
    type Addr = RuntimeAddr;
    type Msg = Lifecycle;
}

struct DiagnosticInbox;

impl Protocol for DiagnosticInbox {
    type Addr = RuntimeAddr;
    type Msg = Diagnostic;
}

/// Either diagnostic choice accepted by the shared fixtures.
trait Diagnostics: DiagnosticRoute<Diagnostic> + Clone {}

impl<Route> Diagnostics for Route where Route: DiagnosticRoute<Diagnostic> + Clone {}

fn deliver() -> DiagnosticDisposition<DiagnosticRecipient> {
    DiagnosticDisposition::deliver_to(EstablishedRecipient::issued(Endpoint(900)))
}

const THREE: usize = 3;

fn config<Recurrent, Route>(
    recovery: Recovery<Recurrent>,
    startup: usize,
    failure: FailureReaction,
    diagnostics: DiagnosticDisposition<Route>,
) -> roster::Config<Recurrent, Route> {
    roster::Config {
        startup: StartupLimit::new(startup).expect("startup capacity is positive"),
        recovery,
        failure,
        shutdown: ActorDrainPolicy::WaitForActorGraph,
        diagnostics,
    }
}

fn policy(strategy: Strategy) -> RecoveryPolicy {
    RecoveryPolicy {
        strategy,
        limit: RestartLimit::new(5, Duration::from_secs(60)),
        delay: RestartRelease::immediate(),
    }
}

fn shops() -> OrderedRoles<Shop> {
    OrderedRoles::new(Shop::Gateway, [Shop::Catalog, Shop::Ledger]).expect("the roles are unique")
}

/// Initialize a deferred supervisor and return its uninterpreted proxy births.
fn begin<Recurrent, Route>(
    config: roster::Config<Recurrent, Route>,
) -> (Active<Supervisor<Route>>, ProxyBirths, Arc<AtomicUsize>)
where
    Recurrent: DeferredRecovery,
    Route: Diagnostics,
{
    let drops = Arc::new(AtomicUsize::new(0));
    let source = Workshop {
        drops: Arc::clone(&drops),
    };
    let initialized = roster::deferred(source, shops(), config)
        .publish_lifecycle(EstablishedRecipient::<LifecycleInbox>::issued(Endpoint(
            901,
        )))
        .build_deferred::<ShopWorker>()
        .initialize()
        .unwrap_or_else(|_| panic!("deferred initialization emits only proxies"));
    let actions = initialized.actions;
    assert_eq!(actions.creates.len(), THREE);
    assert_eq!(actions.sends.proxy_observations.len(), THREE);
    assert!(actions.sends.worker_preparations.is_empty());
    assert!(actions.sends.proxy_operations.is_empty());
    assert!(actions.sends.diagnostics.is_empty());
    assert!(matches!(actions.become_, Step::Continue));
    (initialized.behavior, actions.creates, drops)
}

/// The endpoint this fixture installs for one proxy creation.
fn installed_at(creation: CreationId) -> EstablishedActor<Proxy> {
    EstablishedActor::issued(installed_control::InstalledControl::new(Endpoint(
        creation.get() + 100,
    )))
}

fn endpoints(creations: &[CreationId]) -> Vec<EstablishedRecipient<Service>> {
    creations
        .iter()
        .map(|creation| installed_at(*creation).recipient())
        .collect()
}

fn ids(births: &ProxyBirths) -> Vec<CreationId> {
    births.iter().map(CreateChild::id).collect()
}

fn establish(
    births: impl IntoIterator<Item = CreateChild<RuntimeAddr, Proxy>>,
) -> CreationsSettled<RuntimeAddr, Proxy> {
    let settlements = births
        .into_iter()
        .map(|birth| {
            SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::Established(
                CommittedChild::new(birth.id(), birth.kind(), installed_at(birth.id())),
            )))
        })
        .collect();
    CreationsSettled::new(CreationSettlement::Settled(settlements))
}

/// Commit every proxy and return the one preparation request that follows.
fn commit<Route: Diagnostics>(
    supervisor: &mut Active<Supervisor<Route>>,
    births: ProxyBirths,
) -> (Request, Vec<CreationId>) {
    let proxies = ids(&births);
    let committed = supervisor
        .on(establish(births))
        .unwrap_or_else(|_| panic!("the complete proxy batch commits"));
    assert!(committed.creates.is_empty());
    assert!(committed.sends.proxy_operations.is_empty());
    assert!(committed.sends.lifecycle.is_empty());
    assert!(committed.sends.diagnostics.is_empty());
    assert!(matches!(committed.become_, Step::Continue));
    (only_request(committed), proxies)
}

/// Reach the phase in which the source owns the initial preparation request.
fn preparing<Recurrent, Route>(
    config: roster::Config<Recurrent, Route>,
) -> (
    Active<Supervisor<Route>>,
    Request,
    Vec<CreationId>,
    Arc<AtomicUsize>,
)
where
    Recurrent: DeferredRecovery,
    Route: Diagnostics,
{
    let (mut supervisor, births, drops) = begin(config);
    let (request, proxies) = commit(&mut supervisor, births);
    (supervisor, request, proxies, drops)
}

fn only_request<Route: Diagnostics>(actions: Acted<Route>) -> Request {
    let [request]: [Request; 1] = actions
        .sends
        .worker_preparations
        .into_items()
        .into_iter()
        .collect::<Vec<_>>()
        .try_into()
        .unwrap_or_else(|_| panic!("exactly one preparation request is emitted"));
    request
}

fn operations<Route: Diagnostics>(actions: Acted<Route>) -> Vec<Operation> {
    actions
        .sends
        .proxy_operations
        .into_items()
        .into_iter()
        .collect()
}

/// Take the proxy operations and leave every other lane in place.
fn take_operations<Route: Diagnostics>(actions: &mut Acted<Route>) -> Vec<Operation> {
    core::mem::replace(&mut actions.sends.proxy_operations, SourceActions::empty())
        .into_items()
        .into_iter()
        .collect()
}

fn start<Route: Diagnostics>(
    supervisor: &mut Active<Supervisor<Route>>,
    request: Request,
) -> Starting {
    let (receipt, starting) = request.start();
    let started = supervisor
        .transition(Event::WorkerPreparationStarted(SettledItem::Attempted(
            ItemSettlement::Accepted(receipt),
        )))
        .unwrap_or_else(|_| panic!("the exact start receipt is accepted"));
    assert_quiet(&started);
    starting
}

/// No lane carries a request and the supervisor continues.
fn assert_quiet<Route: Diagnostics>(actions: &Acted<Route>) {
    assert!(actions.creates.is_empty());
    assert!(actions.sends.proxy_observations.is_empty());
    assert!(actions.sends.worker_preparations.is_empty());
    assert!(actions.sends.proxy_operations.is_empty());
    assert!(actions.sends.restart_schedules.is_empty());
    assert!(actions.sends.lifecycle.is_empty());
    assert!(actions.sends.status_replies.is_empty());
    assert!(actions.sends.capability_replies.is_empty());
    assert!(actions.sends.diagnostics.is_empty());
    assert!(matches!(actions.become_, Step::Continue));
}

fn peers(roster: &Peers) -> Vec<EstablishedRecipient<Service>> {
    roster.iter().map(|(_, proxy)| proxy.clone()).collect()
}

fn roles(roster: &Peers) -> Vec<&Shop> {
    roster.iter().map(|(role, _)| role).collect()
}

/// Prepare every selected worker from the context its request carries.
fn prepare_all(starting: Starting) -> (Prepared, Vec<Vec<EstablishedRecipient<Service>>>) {
    let mut offered = vec![peers(starting.context())];
    let mut progress = starting.accept(submission(&offered[0]));
    loop {
        match progress {
            ControlFlow::Break(prepared) => return (prepared, offered),
            ControlFlow::Continue(pending) => {
                offered.push(peers(pending.context()));
                let next = submission(&offered[offered.len() - 1]);
                progress = pending.accept(next);
            }
        }
    }
}

fn submission(peers: &[EstablishedRecipient<Service>]) -> WorkerSubmission<ShopWorker> {
    WorkerSubmission::new(ShopWorker {
        peers: peers.to_vec(),
        drops: None,
    })
}

/// Prepare every initial worker and return the operations first authorized.
fn prepare<Route: Diagnostics>(
    supervisor: &mut Active<Supervisor<Route>>,
    request: Request,
) -> Vec<Operation> {
    let starting = start(supervisor, request);
    let (prepared, _) = prepare_all(starting);
    let returned = supervisor
        .on(prepared)
        .unwrap_or_else(|_| panic!("the exact preparation is accepted"));
    assert!(returned.sends.worker_preparations.is_empty());
    assert!(returned.sends.diagnostics.is_empty());
    assert!(returned.sends.lifecycle.is_empty());
    operations(returned)
}

/// Prepare every initial worker after some selected roles lost their proxies.
///
/// Returns the operations first authorized. Every worker of a lost role must
/// come back, in selection order, in one diagnostic.
fn prepare_without(
    supervisor: &mut Active<Supervisor<DiagnosticRecipient>>,
    request: Request,
    lost: &[&Shop],
) -> Vec<Operation> {
    let starting = start(supervisor, request);
    let (prepared, _) = prepare_all(starting);
    let mut returned = supervisor
        .on(prepared)
        .unwrap_or_else(|_| panic!("the exact preparation is accepted"));
    assert!(returned.sends.worker_preparations.is_empty());
    assert!(returned.sends.lifecycle.is_empty());
    let issued = take_operations(&mut returned);
    let diagnostic = delivered(returned);
    assert_stopped_proxies(&diagnostic, lost[0], lost);
    issued
}

/// Assert that a complete preparation kept the workers of stopped proxies.
fn assert_stopped_proxies(diagnostic: &Diagnostic, role: &Shop, kept: &[&Shop]) {
    let FixedDiagnostic::WorkerPreparationFailed(failure) = diagnostic else {
        panic!("the unused workers are reported")
    };
    assert!(matches!(
        failure.reason(),
        WorkerPreparationFailureReason::ProxyStopped
    ));
    assert_eq!(failure.role(), role);
    let prepared: Vec<_> = failure.prepared().map(|(role, _)| role).collect();
    assert_eq!(prepared, kept);
    assert_eq!(failure.remaining_roles().len(), 0);
}

fn dormant_proxy() -> Active<Proxy> {
    StableProxy::new()
        .initialize()
        .unwrap_or_else(|_| panic!("proxy initialization is pure"))
        .behavior
}

/// What a real dormant proxy does with one supervisor operation.
#[derive(Debug, Eq, PartialEq)]
enum DormantReply {
    CreatesWorker(ShopWorker),
    Stops,
}

fn dormant_reply(operation: Operation) -> (CreationId, DormantReply) {
    let creation = operation.creation();
    let (_, control, _receipt) = admit_proxy_operation(operation, installed_at(creation));
    let replied = dormant_proxy()
        .on(control)
        .unwrap_or_else(|_| panic!("a dormant proxy accepts its owner"));
    let mut created = replied
        .creates
        .into_iter()
        .map(|birth| birth.into_parts().1.into_inner());
    let reply = match (created.next(), replied.become_) {
        (Some(worker), Step::Continue) => DormantReply::CreatesWorker(worker),
        (None, Step::Stop(_)) => DormantReply::Stops,
        _ => panic!("a dormant proxy either starts one worker or stops"),
    };
    (creation, reply)
}

fn replies(operations: Vec<Operation>) -> Vec<(CreationId, DormantReply)> {
    operations.into_iter().map(dormant_reply).collect()
}

fn stops(proxies: &[CreationId]) -> Vec<(CreationId, DormantReply)> {
    proxies
        .iter()
        .map(|proxy| (*proxy, DormantReply::Stops))
        .collect()
}

struct Member {
    proxy: CreationId,
    worker: WorkerAttempt,
}

/// Drive a real proxy from its initial control until its worker is ready.
fn ready_outcome(control: ProxyControl<ShopWorker>) -> (Outcome, WorkerAttempt) {
    let mut proxy = dormant_proxy();
    let creating = proxy
        .on(control)
        .unwrap_or_else(|_| panic!("the initial control creates one worker"));
    let settlements = creating
        .creates
        .into_iter()
        .map(|birth| {
            SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::Established(
                CommittedChild::new(
                    birth.id(),
                    birth.kind(),
                    EstablishedActor::issued(installed_control::InstalledControl::new(Endpoint(
                        800,
                    ))),
                ),
            )))
        })
        .collect();
    let initializing = proxy
        .on(CreationsSettled::new(CreationSettlement::Settled(
            settlements,
        )))
        .unwrap_or_else(|_| panic!("the committed worker initializes"));
    let initialization = initializing
        .sends
        .worker_initializations
        .into_requests()
        .pop()
        .expect("one initialization is requested");
    let ready = proxy
        .on(initialization.resolve(WorkerInitializationOutcome::Ready))
        .unwrap_or_else(|_| panic!("the initialized worker is ready"));
    let outcome = ready
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("the ready proxy reports once")
        .into_inner();
    let Outcome::Initial {
        outcome:
            InitialWorkerOutcome::Resolved {
                result: WorkerStartResult::Ready { attempt },
            },
    } = &outcome
    else {
        panic!("the proxy reports its ready worker")
    };
    let attempt = attempt.clone();
    (outcome, attempt)
}

/// Settle one initial operation through a real proxy and publish readiness.
fn come_online<Route: Diagnostics>(
    supervisor: &mut Active<Supervisor<Route>>,
    operation: Operation,
) -> (Member, Vec<Operation>) {
    let endpoint = installed_at(operation.creation());
    let (proxy, control, receipt) = admit_proxy_operation(operation, endpoint);
    let (outcome, worker) = ready_outcome(control);
    let settled = supervisor
        .on(SettledItem::<Operation, _>::Attempted(
            ItemSettlement::Accepted(receipt),
        ))
        .unwrap_or_else(|_| panic!("the initial operation settles"));
    assert_quiet(&settled);
    let opened = supervisor
        .on(ChildReport::new(proxy, outcome, Instant::now()))
        .unwrap_or_else(|_| panic!("the ready worker enters service"));
    assert_eq!(opened.sends.lifecycle.len(), 1);
    assert!(matches!(
        opened.sends.lifecycle[0].message.event(),
        FixedLifecycleEvent::Started { .. }
    ));
    (Member { proxy, worker }, operations(opened))
}

/// Bring every role online and return the members in declaration order.
fn online<Route: Diagnostics>(
    supervisor: &mut Active<Supervisor<Route>>,
    initial: Vec<Operation>,
) -> Vec<Member> {
    let mut waiting = VecDeque::from(initial);
    let mut members = Vec::new();
    while let Some(operation) = waiting.pop_front() {
        let (member, authorized) = come_online(supervisor, operation);
        members.push(member);
        waiting.extend(authorized);
    }
    members
}

fn worker_stopped(
    member: &Member,
    outcome: Result<Exit<RuntimeAddr>, Crash>,
) -> ChildReport<Outcome> {
    ChildReport::new(
        member.proxy,
        Outcome::WorkerStopped {
            worker: member.worker.clone(),
            stopped: ChildStopped::new(member.worker.creation(), outcome, Instant::now()),
        },
        Instant::now(),
    )
}

fn proxy_exit(proxy: CreationId) -> ChildStopped<RuntimeAddr> {
    ChildStopped::new(proxy, Err(Crash::Panicked), Instant::now())
}

#[derive(Debug, Eq, PartialEq)]
enum Phase {
    Ready(EstablishedRecipient<Service>),
    Unavailable(UnavailablePhase),
}

fn phases(snapshot: FixedSnapshot<Service>) -> Vec<Phase> {
    snapshot
        .members
        .into_iter()
        .map(|status| {
            Phase::Unavailable(match status {
                MemberStatus::Ready { proxy } => return Phase::Ready(proxy),
                MemberStatus::CreatingProxy => UnavailablePhase::CreatingProxy,
                MemberStatus::WaitingForStartup => UnavailablePhase::WaitingForStartup,
                MemberStatus::AwaitingProxy => UnavailablePhase::AwaitingProxy,
                MemberStatus::Empty => UnavailablePhase::Empty,
                MemberStatus::Recovering => UnavailablePhase::Recovering,
                MemberStatus::Stopping => UnavailablePhase::Stopping,
                MemberStatus::Retired => UnavailablePhase::Retired,
            })
        })
        .collect()
}

fn status<Route: Diagnostics>(supervisor: &mut Active<Supervisor<Route>>) -> Vec<Phase> {
    let queried = supervisor
        .receive(
            RuntimeAddr(1),
            FixedCommand::status(EstablishedRecipient::issued(Endpoint(902))),
        )
        .unwrap_or_else(|_| panic!("status is admissible"));
    let [reply]: [_; 1] = queried
        .sends
        .status_replies
        .try_into()
        .unwrap_or_else(|_| panic!("one status reply is emitted"));
    phases(reply.message)
}

fn unavailable(phases: [UnavailablePhase; THREE]) -> Vec<Phase> {
    phases.into_iter().map(Phase::Unavailable).collect()
}

fn capability<Route: Diagnostics>(
    supervisor: &mut Active<Supervisor<Route>>,
    role: Shop,
) -> CapabilityResult<Shop, Service> {
    let queried = supervisor
        .receive(
            RuntimeAddr(1),
            FixedCommand::capability(role, EstablishedRecipient::issued(Endpoint(903))),
        )
        .unwrap_or_else(|_| panic!("a capability query is admissible"));
    let [reply]: [_; 1] = queried
        .sends
        .capability_replies
        .try_into()
        .unwrap_or_else(|_| panic!("one capability reply is emitted"));
    reply.message
}

fn shutdown<Route: Diagnostics>(supervisor: &mut Active<Supervisor<Route>>) -> Acted<Route> {
    supervisor
        .receive(RuntimeAddr(1), FixedCommand::shutdown())
        .unwrap_or_else(|_| panic!("shutdown is admissible"))
}

/// Settle one proxy shutdown and its exit; return the final decision.
fn retire<Route: Diagnostics>(
    supervisor: &mut Active<Supervisor<Route>>,
    operation: Operation,
) -> Acted<Route> {
    let proxy = operation.creation();
    let (_, _control, receipt) = admit_proxy_operation(operation, installed_at(proxy));
    let settled = supervisor
        .on(SettledItem::<Operation, _>::Attempted(
            ItemSettlement::Accepted(receipt),
        ))
        .unwrap_or_else(|_| panic!("the exact shutdown receipt settles"));
    assert_quiet(&settled);
    supervisor
        .on(ChildStopped::new(proxy, Ok(Exit::Normal), Instant::now()))
        .unwrap_or_else(|_| panic!("the exact proxy exit is accepted"))
}

fn delivered(actions: Acted<DiagnosticRecipient>) -> Diagnostic {
    let [action]: [_; 1] = actions
        .sends
        .diagnostics
        .into_requests()
        .try_into()
        .unwrap_or_else(|_| panic!("exactly one diagnostic is emitted"));
    match action {
        DiagnosticAction::Deliver { route, diagnostic } => {
            assert_eq!(route, EstablishedRecipient::issued(Endpoint(900)));
            diagnostic
        }
        DiagnosticAction::Terminal { .. } => panic!("the configured route receives the diagnostic"),
    }
}

fn terminal(actions: Acted<Infallible>) -> Diagnostic {
    assert!(matches!(actions.become_, Step::Stop(_)));
    let [action]: [_; 1] = actions
        .sends
        .diagnostics
        .into_requests()
        .try_into()
        .unwrap_or_else(|_| panic!("exactly one diagnostic is emitted"));
    match action {
        DiagnosticAction::Terminal { diagnostic } => diagnostic,
        DiagnosticAction::Deliver { route, .. } => match route {},
    }
}

fn unexpected(diagnostic: Diagnostic) -> Event {
    let FixedDiagnostic::UnexpectedInput { input } = diagnostic else {
        panic!("the input returns as unexpected")
    };
    input
}

fn retired_roles(messages: &[behavior::EstablishedDelivery<LifecycleInbox>]) -> Vec<&Shop> {
    messages
        .iter()
        .map(|delivery| match delivery.message.event() {
            FixedLifecycleEvent::MemberRetired { role } => role,
            _ => panic!("only member retirement is published"),
        })
        .collect()
}

#[test]
fn initial_preparation_carries_every_exact_proxy_in_declaration_order() {
    let (mut supervisor, mut request, proxies, drops) = preparing(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));

    let established = request.context().clone();
    assert_eq!(established.len(), THREE);
    assert!(!established.is_empty());
    assert_eq!(
        roles(&established),
        [&Shop::Gateway, &Shop::Catalog, &Shop::Ledger]
    );
    let expected = endpoints(&proxies);
    assert_eq!(peers(&established), expected);
    assert_eq!(established.get(&Shop::Catalog), Some(&expected[1]));
    assert_eq!(established.get(&Shop::Audit), None);

    {
        let (_, first) = request.source_and_role();
        assert_eq!(first, &Shop::Gateway);
        let (_, first, context) = request.source_role_and_context();
        assert_eq!(first, &Shop::Gateway);
        assert_eq!(peers(context), expected);
    }

    let mut starting = start(&mut supervisor, request);
    {
        let (_, first, context) = starting.source_role_and_context();
        assert_eq!(first, &Shop::Gateway);
        assert_eq!(peers(context), expected);
    }
    let ControlFlow::Continue(mut pending) = starting.accept(submission(&expected)) else {
        panic!("two roles still wait for their workers")
    };
    {
        let (_, second, context) = pending.source_role_and_context();
        assert_eq!(second, &Shop::Catalog);
        assert_eq!(peers(context), expected);
        assert_eq!(peers(pending.context()), expected);
        let remaining: Vec<_> = pending.remaining_roles().collect();
        assert_eq!(remaining, [&Shop::Ledger]);
    }
    let ControlFlow::Continue(pending) = pending.accept(submission(&expected)) else {
        panic!("the last role still waits for its worker")
    };
    let ControlFlow::Break(prepared) = pending.accept(submission(&expected)) else {
        panic!("the last worker completes the request")
    };

    let returned = supervisor
        .on(prepared)
        .unwrap_or_else(|_| panic!("the exact preparation is accepted"));
    assert!(returned.sends.lifecycle.is_empty());
    assert!(returned.sends.diagnostics.is_empty());
    let started: Vec<_> = proxies
        .iter()
        .map(|proxy| {
            let worker = ShopWorker {
                peers: expected.clone(),
                drops: None,
            };
            (*proxy, DormantReply::CreatesWorker(worker))
        })
        .collect();
    let answered = replies(operations(returned));
    assert_eq!(answered, started);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
}

#[test]
fn startup_limit_bounds_deferred_workers_in_declaration_order() {
    for limit in [1, 2, THREE, usize::MAX] {
        let (mut supervisor, request, proxies, _) = preparing(config(
            Recovery::temporary(),
            limit,
            FailureReaction::RetireMember,
            deliver(),
        ));
        let mut waiting = VecDeque::from(prepare(&mut supervisor, request));
        let issued: Vec<_> = waiting.iter().map(Operation::creation).collect();
        let admitted = limit.min(THREE);
        assert_eq!(issued, proxies[..admitted]);
        let expected: Vec<_> = (0..THREE)
            .map(|position| {
                Phase::Unavailable(if position < admitted {
                    UnavailablePhase::AwaitingProxy
                } else {
                    UnavailablePhase::WaitingForStartup
                })
            })
            .collect();
        let current = status(&mut supervisor);
        assert_eq!(current, expected);

        let mut order = Vec::new();
        while let Some(operation) = waiting.pop_front() {
            order.push(operation.creation());
            let (_, released) = come_online(&mut supervisor, operation);
            assert_eq!(
                released.len(),
                usize::from(order.len() + admitted <= THREE),
                "one resolved startup releases at most one waiting role"
            );
            waiting.extend(released);
        }
        assert_eq!(order, proxies);
        let ready: Vec<_> = endpoints(&proxies).into_iter().map(Phase::Ready).collect();
        let current = status(&mut supervisor);
        assert_eq!(current, ready);
    }
}

#[test]
fn queries_answer_in_both_deferred_phases() {
    let (mut supervisor, births, _) = begin(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let assert_phase = |supervisor: &mut Active<Supervisor<DiagnosticRecipient>>, phase| {
        let current = status(supervisor);
        assert_eq!(current, unavailable([phase; THREE]));
        for role in [Shop::Gateway, Shop::Catalog, Shop::Ledger] {
            let answered = capability(supervisor, role);
            assert!(matches!(
                answered,
                CapabilityResult::Unavailable { phase: current, .. } if current == phase
            ));
        }
        let unknown = capability(supervisor, Shop::Audit);
        assert!(matches!(
            unknown,
            CapabilityResult::UnknownRole {
                submitted: Shop::Audit
            }
        ));
    };

    assert_phase(&mut supervisor, UnavailablePhase::CreatingProxy);
    let (request, _) = commit(&mut supervisor, births);
    assert_phase(&mut supervisor, UnavailablePhase::WaitingForStartup);
    let _starting = start(&mut supervisor, request);
    assert_phase(&mut supervisor, UnavailablePhase::WaitingForStartup);
}

/// Let one real dormant proxy return the command it cannot serve.
fn undeliverable(proxy: CreationId, title: &str) -> (ChildReport<Outcome>, *const u8) {
    let order = Order {
        title: title.to_owned(),
    };
    let allocation = order.title.as_ptr();
    let returned = dormant_proxy()
        .receive(RuntimeAddr(71), order)
        .unwrap_or_else(|_| panic!("a dormant proxy returns its command"));
    let report = returned
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("the dormant proxy reports one undelivered command")
        .into_inner();
    (ChildReport::new(proxy, report, Instant::now()), allocation)
}

#[test]
fn a_dormant_proxy_returns_its_affine_command_through_the_lifecycle_route() {
    let (mut supervisor, request, proxies, _) = preparing(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    for (position, role) in [Shop::Gateway, Shop::Catalog, Shop::Ledger]
        .into_iter()
        .enumerate()
    {
        let (report, allocation) = undeliverable(proxies[position], "The Dispossessed");
        let mut reported = supervisor
            .on(report)
            .unwrap_or_else(|_| panic!("a live dormant proxy may return a command"));
        assert!(reported.sends.diagnostics.is_empty());
        assert!(matches!(reported.become_, Step::Continue));
        let message = reported
            .sends
            .lifecycle
            .pop()
            .expect("one lifecycle message is published")
            .message;
        assert!(reported.sends.lifecycle.is_empty());
        let Ok(undelivered) = message.into_unavailable() else {
            panic!("the lifecycle message owns the undelivered command")
        };
        assert_eq!(undelivered.role(), &role);
        let WorkerUnavailableParts {
            role: returned_role,
            sender,
            phase,
            command,
        } = undelivered.into_parts();
        assert_eq!(*returned_role, role);
        assert_eq!(sender, RuntimeAddr(71));
        assert_eq!(phase, ProxyPhase::Dormant);
        assert_eq!(command.title, "The Dispossessed");
        assert_eq!(command.title.as_ptr(), allocation);
    }

    let started = prepare(&mut supervisor, request);
    assert_eq!(started.len(), THREE);
}

#[test]
fn a_lifecycle_message_without_a_command_returns_whole() {
    let (mut supervisor, request, _, _) = preparing(config(
        Recovery::temporary(),
        1,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let operation = prepare(&mut supervisor, request)
        .pop()
        .expect("one operation is authorized");
    let creation = operation.creation();
    let (_, control, receipt) = admit_proxy_operation(operation, installed_at(creation));
    let (outcome, _) = ready_outcome(control);
    let settled = supervisor
        .on(SettledItem::<Operation, _>::Attempted(
            ItemSettlement::Accepted(receipt),
        ))
        .unwrap_or_else(|_| panic!("the initial operation settles"));
    assert_quiet(&settled);
    let mut opened = supervisor
        .on(ChildReport::new(creation, outcome, Instant::now()))
        .unwrap_or_else(|_| panic!("the ready worker enters service"));
    let message = opened
        .sends
        .lifecycle
        .pop()
        .expect("readiness is published")
        .message;
    let Err(message) = message.into_unavailable() else {
        panic!("a started worker carries no undelivered command")
    };
    let FixedLifecycleEvent::Started { role, proxy } = message.event() else {
        panic!("the started message returns unchanged")
    };
    assert_eq!(role, &Shop::Gateway);
    assert_eq!(proxy.recipient(), installed_at(creation).recipient());
}

#[test]
fn a_dormant_proxy_returns_its_command_as_a_diagnostic_without_a_lifecycle_route() {
    let drops = Arc::new(AtomicUsize::new(0));
    let initialized = roster::deferred(
        Workshop {
            drops: Arc::clone(&drops),
        },
        shops(),
        config(
            Recovery::temporary(),
            THREE,
            FailureReaction::RetireMember,
            deliver(),
        ),
    )
    .build_deferred::<ShopWorker>()
    .initialize()
    .unwrap_or_else(|_| panic!("deferred initialization emits only proxies"));
    let mut supervisor: Active<Supervisor<DiagnosticRecipient, Infallible>> = initialized.behavior;
    let proxies = ids(&initialized.actions.creates);
    let committed = supervisor
        .on(establish(initialized.actions.creates))
        .unwrap_or_else(|_| panic!("the complete proxy batch commits"));
    assert_eq!(committed.sends.worker_preparations.len(), 1);

    let (report, allocation) = undeliverable(proxies[2], "Solaris");
    let reported = supervisor
        .on(report)
        .unwrap_or_else(|_| panic!("a live dormant proxy may return a command"));
    let NoSends = reported.sends.lifecycle;
    assert!(matches!(reported.become_, Step::Continue));
    let [
        DiagnosticAction::Deliver {
            diagnostic: FixedDiagnostic::WorkerUnavailable(undelivered),
            ..
        },
    ]: [_; 1] = reported
        .sends
        .diagnostics
        .into_requests()
        .try_into()
        .unwrap_or_else(|_| panic!("exactly one diagnostic is emitted"))
    else {
        panic!("the diagnostic owns the undelivered command")
    };
    assert_eq!(undelivered.role(), &Shop::Ledger);
    assert_eq!(undelivered.phase(), ProxyPhase::Dormant);
    let command = undelivered.into_command();
    assert_eq!(command.title, "Solaris");
    assert_eq!(command.title.as_ptr(), allocation);
}

#[test]
fn a_command_from_an_unestablished_or_foreign_proxy_returns_complete() {
    let (mut supervisor, births, _) = begin(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let first = ids(&births)[0];
    let mut foreign_ids = behavior::CreationSequence::new();
    let foreign = (0..=THREE)
        .map(|_| foreign_ids.issue().expect("the test IDs are fresh"))
        .last()
        .expect("one ID lies past the roster");
    let assert_returned = |supervisor: &mut Active<Supervisor<DiagnosticRecipient>>, child| {
        let (report, allocation) = undeliverable(child, "Roadside Picnic");
        let returned = supervisor
            .on(report)
            .unwrap_or_else(|_| panic!("the report becomes one diagnostic"));
        assert!(returned.sends.lifecycle.is_empty());
        let Event::ProxyReported(ChildReport {
            child: reported,
            report: Outcome::Unavailable { command, .. },
            ..
        }) = unexpected(delivered(returned))
        else {
            panic!("the complete report returns")
        };
        assert_eq!(reported, child);
        assert_eq!(command.title.as_ptr(), allocation);
    };

    assert_returned(&mut supervisor, first);
    let (_request, _) = commit(&mut supervisor, births);
    assert_returned(&mut supervisor, foreign);
}

#[test]
fn shutdown_while_proxies_are_created_never_asks_the_source() {
    let (mut supervisor, births, drops) = begin(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let proxies = ids(&births);
    let stopping = shutdown(&mut supervisor);
    assert_quiet(&stopping);
    let current = status(&mut supervisor);
    assert_eq!(current, unavailable([UnavailablePhase::Stopping; THREE]));

    let committed = supervisor
        .on(establish(births))
        .unwrap_or_else(|_| panic!("the late proxy batch is accepted"));
    assert!(committed.sends.worker_preparations.is_empty());
    assert!(matches!(committed.become_, Step::Continue));
    let mut retiring = operations(committed);
    let order: Vec<_> = retiring.iter().map(Operation::creation).collect();
    assert_eq!(order, proxies);

    let last = retiring.pop().expect("three proxies retire");
    for operation in retiring {
        let retired = retire(&mut supervisor, operation);
        assert_quiet(&retired);
    }
    let stopped = retire(&mut supervisor, last);
    assert!(matches!(stopped.become_, Step::Stop(_)));
    assert!(stopped.sends.worker_preparations.is_empty());
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(supervisor);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn shutdown_retires_only_the_proxies_that_were_established() {
    let (mut supervisor, births, drops) = begin(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let proxies = ids(&births);
    let stopping = shutdown(&mut supervisor);
    assert_quiet(&stopping);
    let committed = supervisor
        .on(settle_with_one_rejection(births, 1))
        .unwrap_or_else(|_| panic!("the late mixed batch is accepted"));
    let retiring = operations(committed);
    let order: Vec<_> = retiring.iter().map(Operation::creation).collect();
    assert_eq!(order, [proxies[0], proxies[2]]);
    let current = status(&mut supervisor);
    assert_eq!(
        current,
        unavailable([
            UnavailablePhase::Stopping,
            UnavailablePhase::Retired,
            UnavailablePhase::Stopping,
        ])
    );
    let decisions: Vec<_> = retiring
        .into_iter()
        .map(|operation| matches!(retire(&mut supervisor, operation).become_, Step::Stop(_)))
        .collect();
    assert_eq!(decisions, [false, true]);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
}

#[test]
fn shutdown_ends_when_the_whole_proxy_batch_is_refused() {
    let refusals: [fn(ProxyBirths) -> CreationsSettled<RuntimeAddr, Proxy>; 2] = [
        |creations| {
            CreationsSettled::new(CreationSettlement::Rejected {
                creations,
                reason: ChildNamespaceExhausted,
            })
        },
        |creations| {
            CreationsSettled::new(CreationSettlement::Corrupt {
                creations,
                fault: InterpreterFault::CorruptTraversal,
            })
        },
    ];
    for refuse in refusals {
        let (mut supervisor, births, drops) = begin(config(
            Recovery::temporary(),
            THREE,
            FailureReaction::RetireMember,
            deliver(),
        ));
        let stopping = shutdown(&mut supervisor);
        assert_quiet(&stopping);
        let stopped = supervisor
            .on(refuse(births))
            .unwrap_or_else(|_| panic!("the exact refused batch is accepted"));
        assert!(matches!(stopped.become_, Step::Stop(_)));
        assert!(stopped.sends.proxy_operations.is_empty());
        assert!(stopped.sends.worker_preparations.is_empty());
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        drop(supervisor);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }
}

fn settle_with_one_rejection(
    births: ProxyBirths,
    rejected: usize,
) -> CreationsSettled<RuntimeAddr, Proxy> {
    let settlements = births
        .into_iter()
        .enumerate()
        .map(|(position, birth)| {
            let route = birth.id().get();
            if position == rejected {
                SettledItem::Attempted(ItemSettlement::Rejected {
                    item: RoutedCreation::new(birth, route),
                    reason: CreationRejection::EnvironmentFailed,
                })
            } else {
                SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::Established(
                    CommittedChild::new(birth.id(), birth.kind(), installed_at(birth.id())),
                )))
            }
        })
        .collect();
    CreationsSettled::new(CreationSettlement::Settled(settlements))
}

#[test]
fn one_missing_proxy_returns_the_complete_batch_before_any_preparation() {
    for rejected in 0..THREE {
        let (mut supervisor, births, drops) = begin(config(
            Recovery::temporary(),
            THREE,
            FailureReaction::RetireMember,
            deliver(),
        ));
        let Err(FixedSupervisorError::ProxyCreationRejected { proxies }) =
            supervisor.on(settle_with_one_rejection(births, rejected))
        else {
            panic!("an incomplete proxy batch is refused")
        };
        let CreationSettlement::Settled(settlements) = proxies.into_settlement() else {
            panic!("the batch keeps its settled meaning")
        };
        let missing: Vec<_> = settlements
            .iter()
            .map(|settlement| {
                matches!(
                    settlement,
                    SettledItem::Attempted(ItemSettlement::Rejected {
                        reason: CreationRejection::EnvironmentFailed,
                        ..
                    })
                )
            })
            .collect();
        let expected: Vec<_> = (0..THREE).map(|position| position == rejected).collect();
        assert_eq!(missing, expected);
        let current = status(&mut supervisor);
        assert_eq!(
            current,
            unavailable([UnavailablePhase::CreatingProxy; THREE])
        );
        assert_eq!(drops.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn a_refused_or_mismatched_proxy_batch_leaves_the_deferred_roster_unchanged() {
    let (mut refused, births, _) = begin(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let Err(FixedSupervisorError::ProxyCreationRejected { proxies }) =
        refused.on(CreationsSettled::new(CreationSettlement::Rejected {
            creations: births,
            reason: ChildNamespaceExhausted,
        }))
    else {
        panic!("the exhausted namespace refuses the batch")
    };
    let CreationSettlement::Rejected { creations, .. } = proxies.into_settlement() else {
        panic!("the batch keeps its rejected meaning")
    };
    assert_eq!(creations.len(), THREE);

    let mismatches: [fn(
        Vec<CreateChild<RuntimeAddr, Proxy>>,
    ) -> CreationsSettled<RuntimeAddr, Proxy>; 3] = [
        |mut births| {
            births.rotate_left(1);
            establish(births)
        },
        |mut births| {
            births.truncate(2);
            establish(births)
        },
        |births| {
            let settlements = births
                .into_iter()
                .map(|birth| {
                    let id = birth.id();
                    SettledItem::Attempted(ItemSettlement::Accepted(
                        ChildCreationOutcome::Established(CommittedChild::new(
                            id,
                            CreationKind::replacement(id),
                            installed_at(id),
                        )),
                    ))
                })
                .collect();
            CreationsSettled::new(CreationSettlement::Settled(settlements))
        },
    ];
    for mismatch in mismatches {
        let (mut supervisor, births, _) = begin(config(
            Recovery::temporary(),
            THREE,
            FailureReaction::RetireMember,
            deliver(),
        ));
        let returned = supervisor
            .on(mismatch(births.into_iter().collect()))
            .unwrap_or_else(|_| panic!("the mismatched batch becomes one diagnostic"));
        assert!(returned.sends.worker_preparations.is_empty());
        let input = unexpected(delivered(returned));
        assert!(matches!(input, Event::ProxyCreationsSettled(_)));
        let current = status(&mut supervisor);
        assert_eq!(
            current,
            unavailable([UnavailablePhase::CreatingProxy; THREE])
        );
    }
}

#[test]
fn a_second_proxy_batch_returns_unchanged_while_workers_are_prepared() {
    let (mut supervisor, request, proxies, _) = preparing(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let duplicate = proxies
        .iter()
        .map(|proxy| CreateChild::birth(*proxy, StableProxy::new()));
    let returned = supervisor
        .on(establish(duplicate))
        .unwrap_or_else(|_| panic!("the duplicate batch becomes one diagnostic"));
    let input = unexpected(delivered(returned));
    assert!(matches!(input, Event::ProxyCreationsSettled(_)));
    let started = prepare(&mut supervisor, request);
    assert_eq!(started.len(), THREE);
}

/// How the initial source request settles once shutdown has begun.
#[derive(Clone, Copy, Debug)]
enum SourceReturn {
    Prepared,
    WorkerRejected,
    SourceRejected,
    Unattempted,
    Corrupt,
}

const SOURCE_RETURNS: [SourceReturn; 5] = [
    SourceReturn::Prepared,
    SourceReturn::WorkerRejected,
    SourceReturn::SourceRejected,
    SourceReturn::Unattempted,
    SourceReturn::Corrupt,
];

fn settle_source<Route: Diagnostics>(
    supervisor: &mut Active<Supervisor<Route>>,
    request: Request,
    source: SourceReturn,
) -> Acted<Route> {
    let prepared = match source {
        SourceReturn::Unattempted => {
            return supervisor
                .transition(Event::WorkerPreparationStarted(SettledItem::Unattempted(
                    request,
                )))
                .unwrap_or_else(|_| panic!("the unattempted request returns"));
        }
        SourceReturn::Corrupt => {
            return supervisor
                .transition(Event::WorkerPreparationStarted(SettledItem::Attempted(
                    ItemSettlement::Corrupt {
                        item: request,
                        fault: InterpreterFault::CorruptTraversal,
                    },
                )))
                .unwrap_or_else(|_| panic!("the corrupt request returns"));
        }
        SourceReturn::Prepared => prepare_all(start(supervisor, request)).0,
        SourceReturn::WorkerRejected => reject_catalog(start(supervisor, request)),
        SourceReturn::SourceRejected => {
            start(supervisor, request).reject_source(SourceRefused::Closed)
        }
    };
    supervisor
        .on(prepared)
        .unwrap_or_else(|_| panic!("the exact source result returns"))
}

/// Prepare `Gateway`, then refuse `Catalog` and leave `Ledger` untouched.
fn reject_catalog(starting: Starting) -> Prepared {
    let expected = peers(starting.context());
    let ControlFlow::Continue(pending) = starting.accept(submission(&expected)) else {
        panic!("two roles still wait for their workers")
    };
    pending.reject(WorkerRefused::MissingStock)
}

#[test]
fn shutdown_while_workers_are_prepared_waits_for_the_exact_source() {
    for source in SOURCE_RETURNS {
        let (mut supervisor, request, proxies, drops) = preparing(config(
            Recovery::permanent(InitialSource, policy(Strategy::OneForAll)),
            THREE,
            FailureReaction::RetireMember,
            deliver(),
        ));
        let stopping = shutdown(&mut supervisor);
        assert!(matches!(stopping.become_, Step::Continue));
        let retiring = operations(stopping);
        let order: Vec<_> = retiring.iter().map(Operation::creation).collect();
        assert_eq!(order, proxies);
        let repeated = shutdown(&mut supervisor);
        assert_quiet(&repeated);
        for operation in retiring {
            let retired = retire(&mut supervisor, operation);
            assert_quiet(&retired);
        }
        let current = status(&mut supervisor);
        assert_eq!(current, unavailable([UnavailablePhase::Retired; THREE]));

        let stopped = settle_source(&mut supervisor, request, source);
        assert!(matches!(stopped.become_, Step::Stop(_)), "{source:?}");
        assert!(stopped.sends.proxy_operations.is_empty());
        assert!(stopped.sends.diagnostics.is_empty());
        assert_eq!(drops.load(Ordering::SeqCst), 0, "{source:?}");
        drop(supervisor);
        assert_eq!(drops.load(Ordering::SeqCst), 1, "{source:?}");
    }
}

#[test]
fn a_source_that_returns_first_leaves_shutdown_waiting_for_its_proxies() {
    for source in SOURCE_RETURNS {
        let (mut supervisor, request, _, drops) = preparing(config(
            Recovery::temporary(),
            THREE,
            FailureReaction::RetireMember,
            deliver(),
        ));
        let retiring = operations(shutdown(&mut supervisor));
        let returned = settle_source(&mut supervisor, request, source);
        assert_quiet(&returned);
        let decisions: Vec<_> = retiring
            .into_iter()
            .map(|operation| matches!(retire(&mut supervisor, operation).become_, Step::Stop(_)))
            .collect();
        assert_eq!(decisions, [false, false, true], "{source:?}");
        assert_eq!(drops.load(Ordering::SeqCst), 0, "{source:?}");
    }
}

#[test]
fn shutdown_ends_only_after_the_last_owned_input_in_every_order() {
    const START: usize = 0;
    const RETURN: usize = 1;
    const INPUTS: usize = 2 + 2 * THREE;

    fn arrive(order: &[usize]) {
        let (mut supervisor, request, proxies, drops) = preparing(config(
            Recovery::temporary(),
            THREE,
            FailureReaction::RetireMember,
            deliver(),
        ));
        let mut retiring: Vec<_> = operations(shutdown(&mut supervisor))
            .into_iter()
            .map(Some)
            .collect();
        let mut request = Some(request);
        let mut starting = None;
        for (arrival, input) in order.iter().enumerate() {
            let acted = match *input {
                START => {
                    let (receipt, begun) = request.take().expect("the source starts once").start();
                    starting = Some(begun);
                    supervisor.transition(Event::WorkerPreparationStarted(SettledItem::Attempted(
                        ItemSettlement::Accepted(receipt),
                    )))
                }
                RETURN => {
                    let begun = starting.take().expect("a started source returns once");
                    supervisor.on(prepare_all(begun).0)
                }
                proxy if proxy < 2 + THREE => {
                    let operation = retiring[proxy - 2].take().expect("one receipt per proxy");
                    let endpoint = installed_at(operation.creation());
                    let (_, _control, receipt) = admit_proxy_operation(operation, endpoint);
                    supervisor.on(SettledItem::<Operation, _>::Attempted(
                        ItemSettlement::Accepted(receipt),
                    ))
                }
                proxy => supervisor.on(proxy_exit(proxies[proxy - 2 - THREE])),
            }
            .unwrap_or_else(|_| panic!("every owned input is accepted"));
            assert!(acted.sends.diagnostics.is_empty(), "{order:?}");
            assert_eq!(
                matches!(acted.become_, Step::Stop(_)),
                arrival + 1 == INPUTS,
                "{order:?} at {arrival}"
            );
        }
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        drop(supervisor);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }

    fn explore(order: &mut Vec<usize>, visited: &mut usize) {
        if order.len() == INPUTS {
            arrive(order);
            *visited += 1;
            return;
        }
        for input in 0..INPUTS {
            if order.contains(&input) || (input == RETURN && !order.contains(&START)) {
                continue;
            }
            order.push(input);
            explore(order, visited);
            order.pop();
        }
    }

    let mut visited = 0;
    explore(&mut Vec::new(), &mut visited);
    assert_eq!(visited, (1..=INPUTS).product::<usize>() / 2);
}

/// Assert one failed initial preparation and its untouched roles.
fn assert_failure(diagnostic: &Diagnostic, source: SourceReturn, prepared: &[&Shop]) {
    let FixedDiagnostic::WorkerPreparationFailed(failure) = diagnostic else {
        panic!("the failed preparation is reported")
    };
    let kept: Vec<_> = failure.prepared().map(|(role, _)| role).collect();
    assert_eq!(kept, prepared);
    let untouched: Vec<_> = failure.remaining_roles().collect();
    let all = [&Shop::Gateway, &Shop::Catalog, &Shop::Ledger];
    match (source, failure.reason()) {
        (
            SourceReturn::WorkerRejected,
            WorkerPreparationFailureReason::WorkerRejected { role, reason },
        ) => {
            assert_eq!(failure.role(), &Shop::Catalog);
            assert_eq!(role, &Shop::Catalog);
            assert_eq!(reason, &WorkerRefused::MissingStock);
            assert_eq!(untouched, [&Shop::Ledger]);
        }
        (
            SourceReturn::SourceRejected,
            WorkerPreparationFailureReason::SourceRejected(SourceRefused::Closed),
        )
        | (SourceReturn::Unattempted, WorkerPreparationFailureReason::Unattempted)
        | (
            SourceReturn::Corrupt,
            WorkerPreparationFailureReason::InterpreterFault(InterpreterFault::CorruptTraversal),
        ) => {
            assert_eq!(failure.role(), &Shop::Gateway);
            assert_eq!(untouched, all);
        }
        _ => panic!("the failure keeps the reason of {source:?}"),
    }
}

const SOURCE_FAILURES: [SourceReturn; 4] = [
    SourceReturn::WorkerRejected,
    SourceReturn::SourceRejected,
    SourceReturn::Unattempted,
    SourceReturn::Corrupt,
];

fn prepared_before(source: SourceReturn) -> &'static [&'static Shop] {
    match source {
        SourceReturn::WorkerRejected => &[&Shop::Gateway],
        SourceReturn::Prepared
        | SourceReturn::SourceRejected
        | SourceReturn::Unattempted
        | SourceReturn::Corrupt => &[],
    }
}

#[test]
fn a_failed_initial_preparation_terminates_with_its_source() {
    for source in SOURCE_FAILURES {
        for failure in [
            FailureReaction::RetireMember,
            FailureReaction::StopSupervisor,
        ] {
            let (mut supervisor, request, _, drops) = preparing(config(
                Recovery::temporary(),
                THREE,
                failure,
                DiagnosticDisposition::terminate(),
            ));
            let failed = settle_source(&mut supervisor, request, source);
            assert!(failed.sends.proxy_operations.is_empty());
            assert!(failed.sends.lifecycle.is_empty());
            let diagnostic = terminal(failed);
            assert_failure(&diagnostic, source, prepared_before(source));
            assert_eq!(drops.load(Ordering::SeqCst), 0, "{source:?}");
            drop(supervisor);
            assert_eq!(drops.load(Ordering::SeqCst), 1, "{source:?}");
        }
    }
}

#[test]
fn a_failed_initial_preparation_stops_every_dormant_proxy() {
    for source in SOURCE_FAILURES {
        let (mut supervisor, request, proxies, drops) = preparing(config(
            Recovery::temporary(),
            THREE,
            FailureReaction::StopSupervisor,
            deliver(),
        ));
        let mut failed = settle_source(&mut supervisor, request, source);
        assert!(matches!(failed.become_, Step::Continue));
        assert!(failed.sends.restart_schedules.is_empty());
        let retiring = take_operations(&mut failed);
        let diagnostic = delivered(failed);
        assert_failure(&diagnostic, source, prepared_before(source));
        let order: Vec<_> = retiring.iter().map(Operation::creation).collect();
        assert_eq!(order, proxies);
        let current = status(&mut supervisor);
        assert_eq!(current, unavailable([UnavailablePhase::Stopping; THREE]));
        let decisions: Vec<_> = retiring
            .into_iter()
            .map(|operation| matches!(retire(&mut supervisor, operation).become_, Step::Stop(_)))
            .collect();
        assert_eq!(decisions, [false, false, true], "{source:?}");
        assert_eq!(drops.load(Ordering::SeqCst), 0, "{source:?}");
    }
}

#[test]
fn a_failed_initial_preparation_starts_its_prepared_prefix_and_retires_the_rest() {
    for source in SOURCE_FAILURES {
        let (mut supervisor, request, proxies, drops) = preparing(config(
            Recovery::temporary(),
            THREE,
            FailureReaction::RetireMember,
            deliver(),
        ));
        let mut failed = settle_source(&mut supervisor, request, source);
        assert!(matches!(failed.become_, Step::Continue));
        assert!(failed.sends.lifecycle.is_empty());
        let issued = take_operations(&mut failed);
        let diagnostic = delivered(failed);
        assert_failure(&diagnostic, source, &[]);

        let started = prepared_before(source).len();
        let retired: Vec<_> = proxies[started..].to_vec();
        let mut issued = issued.into_iter();
        let starting: Vec<_> = issued.by_ref().take(started).collect();
        let retiring: Vec<_> = issued.collect();
        let order: Vec<_> = retiring.iter().map(Operation::creation).collect();
        assert_eq!(order, retired);
        for operation in retiring {
            let role = match operation.creation() {
                proxy if proxy == proxies[0] => Shop::Gateway,
                proxy if proxy == proxies[1] => Shop::Catalog,
                _ => Shop::Ledger,
            };
            let left = retire(&mut supervisor, operation);
            assert_eq!(retired_roles(&left.sends.lifecycle), [&role]);
            assert!(matches!(left.become_, Step::Continue));
        }
        let first = match starting.len() {
            0 => UnavailablePhase::Retired,
            _ => UnavailablePhase::AwaitingProxy,
        };
        let current = status(&mut supervisor);
        assert_eq!(
            current,
            unavailable([first, UnavailablePhase::Retired, UnavailablePhase::Retired])
        );
        let online = online(&mut supervisor, starting);
        assert_eq!(online.len(), started);
        assert_eq!(drops.load(Ordering::SeqCst), 0, "{source:?}");
    }
}

#[test]
fn retired_roles_receive_real_proxy_shutdowns_and_the_prefix_a_real_worker() {
    let (mut supervisor, request, proxies, _) = preparing(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let failed = settle_source(&mut supervisor, request, SourceReturn::WorkerRejected);
    let mut expected = vec![(
        proxies[0],
        DormantReply::CreatesWorker(ShopWorker {
            peers: endpoints(&proxies),
            drops: None,
        }),
    )];
    expected.extend(stops(&proxies[1..]));
    let answered = replies(operations(failed));
    assert_eq!(answered, expected);

    let (mut stopping, request, proxies, _) = preparing(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::StopSupervisor,
        deliver(),
    ));
    let failed = settle_source(&mut stopping, request, SourceReturn::WorkerRejected);
    let answered = replies(operations(failed));
    assert_eq!(answered, stops(&proxies));
}

#[test]
fn an_early_proxy_exit_terminates_with_its_exact_input() {
    let (mut supervisor, _request, proxies, _) = preparing(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::RetireMember,
        DiagnosticDisposition::terminate(),
    ));
    let exit = proxy_exit(proxies[1]);
    let stopped = supervisor
        .on(exit)
        .unwrap_or_else(|_| panic!("the early exit is diagnosed"));
    assert!(stopped.sends.proxy_operations.is_empty());
    assert!(stopped.sends.lifecycle.is_empty());
    let Event::ProxyStopped(returned) = unexpected(terminal(stopped)) else {
        panic!("the diagnostic keeps the complete exit")
    };
    assert_eq!(returned, exit);
    let current = status(&mut supervisor);
    assert_eq!(
        current,
        unavailable([
            UnavailablePhase::WaitingForStartup,
            UnavailablePhase::Retired,
            UnavailablePhase::WaitingForStartup,
        ])
    );
}

#[test]
fn an_early_proxy_exit_retires_only_its_role_and_wastes_only_its_worker() {
    for lost in 0..THREE {
        let (mut supervisor, request, proxies, drops) = preparing(config(
            Recovery::temporary(),
            THREE,
            FailureReaction::RetireMember,
            deliver(),
        ));
        let exit = proxy_exit(proxies[lost]);
        let retired = supervisor
            .on(exit)
            .unwrap_or_else(|_| panic!("the early exit retires its role"));
        let role = [&Shop::Gateway, &Shop::Catalog, &Shop::Ledger][lost];
        assert_eq!(retired_roles(&retired.sends.lifecycle), [role]);
        assert!(retired.sends.proxy_operations.is_empty());
        assert!(matches!(retired.become_, Step::Continue));
        let Event::ProxyStopped(returned) = unexpected(delivered(retired)) else {
            panic!("the diagnostic keeps the complete exit")
        };
        assert_eq!(returned, exit);

        let repeated = supervisor
            .on(exit)
            .unwrap_or_else(|_| panic!("the repeated exit is diagnosed"));
        assert!(repeated.sends.lifecycle.is_empty());
        let input = unexpected(delivered(repeated));
        assert!(matches!(
            input,
            Event::ProxyStopped(returned) if returned == exit
        ));

        let survivors: Vec<_> = proxies
            .iter()
            .copied()
            .filter(|proxy| *proxy != proxies[lost])
            .collect();
        let started = prepare_without(&mut supervisor, request, &[role]);
        let order: Vec<_> = started.iter().map(Operation::creation).collect();
        assert_eq!(order, survivors);
        let members = online(&mut supervisor, started);
        assert_eq!(members.len(), 2);
        let expected: Vec<_> = proxies
            .iter()
            .enumerate()
            .map(|(position, proxy)| {
                if position == lost {
                    Phase::Unavailable(UnavailablePhase::Retired)
                } else {
                    Phase::Ready(installed_at(*proxy).recipient())
                }
            })
            .collect();
        let current = status(&mut supervisor);
        assert_eq!(current, expected);
        assert_eq!(drops.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn an_early_proxy_exit_stops_the_supervisor_only_after_its_source_returns() {
    for lost in 0..THREE {
        let (mut supervisor, request, proxies, drops) = preparing(config(
            Recovery::permanent(InitialSource, policy(Strategy::OneForOne)),
            THREE,
            FailureReaction::StopSupervisor,
            deliver(),
        ));
        let exit = proxy_exit(proxies[lost]);
        let mut stopping = supervisor
            .on(exit)
            .unwrap_or_else(|_| panic!("the early exit stops the supervisor"));
        assert!(matches!(stopping.become_, Step::Continue));
        assert!(stopping.sends.restart_schedules.is_empty());
        assert!(stopping.sends.lifecycle.is_empty());
        let retiring = take_operations(&mut stopping);
        let input = unexpected(delivered(stopping));
        assert!(matches!(
            input,
            Event::ProxyStopped(returned) if returned == exit
        ));
        let order: Vec<_> = retiring.iter().map(Operation::creation).collect();
        let survivors: Vec<_> = proxies
            .iter()
            .copied()
            .filter(|proxy| *proxy != proxies[lost])
            .collect();
        assert_eq!(order, survivors);
        for operation in retiring {
            let retired = retire(&mut supervisor, operation);
            assert_quiet(&retired);
        }
        let stopped = settle_source(&mut supervisor, request, SourceReturn::Prepared);
        assert!(matches!(stopped.become_, Step::Stop(_)));
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        drop(supervisor);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn a_foreign_proxy_exit_leaves_the_preparation_untouched() {
    let (mut supervisor, request, proxies, _) = preparing(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::StopSupervisor,
        deliver(),
    ));
    let mut foreign_ids = behavior::CreationSequence::new();
    let foreign = (0..=THREE)
        .map(|_| foreign_ids.issue().expect("the test IDs are fresh"))
        .find(|creation| !proxies.contains(creation))
        .expect("one ID lies past the roster");
    let exit = proxy_exit(foreign);
    let returned = supervisor
        .on(exit)
        .unwrap_or_else(|_| panic!("the foreign exit is diagnosed"));
    assert!(returned.sends.proxy_operations.is_empty());
    let input = unexpected(delivered(returned));
    assert!(matches!(
        input,
        Event::ProxyStopped(stopped) if stopped == exit
    ));
    let current = status(&mut supervisor);
    assert_eq!(
        current,
        unavailable([UnavailablePhase::WaitingForStartup; THREE])
    );
    let started = prepare(&mut supervisor, request);
    assert_eq!(started.len(), THREE);
}

#[test]
fn a_drain_deadline_is_scheduled_by_every_deferred_shutdown() {
    #[derive(Clone, Copy, Debug)]
    enum Cause {
        CommandWhileCreating,
        CommandWhilePreparing,
        EarlyExit,
        FailedPreparation,
    }

    let deadline = Duration::from_secs(9);
    for cause in [
        Cause::CommandWhileCreating,
        Cause::CommandWhilePreparing,
        Cause::EarlyExit,
        Cause::FailedPreparation,
    ] {
        let (mut supervisor, births, drops) = begin(roster::Config {
            shutdown: ActorDrainPolicy::RetireActorGraphAfter { deadline },
            ..config(
                Recovery::temporary(),
                THREE,
                FailureReaction::StopSupervisor,
                deliver(),
            )
        });
        let stopping = match cause {
            Cause::CommandWhileCreating => shutdown(&mut supervisor),
            Cause::CommandWhilePreparing => {
                let (_request, _) = commit(&mut supervisor, births);
                shutdown(&mut supervisor)
            }
            Cause::EarlyExit => {
                let (_request, proxies) = commit(&mut supervisor, births);
                supervisor
                    .on(proxy_exit(proxies[0]))
                    .unwrap_or_else(|_| panic!("the early exit stops the supervisor"))
            }
            Cause::FailedPreparation => {
                let (request, _) = commit(&mut supervisor, births);
                settle_source(&mut supervisor, request, SourceReturn::SourceRejected)
            }
        };
        let [schedule]: [ScheduleAfter; 1] = stopping
            .sends
            .restart_schedules
            .into_items()
            .into_iter()
            .collect::<Vec<_>>()
            .try_into()
            .unwrap_or_else(|_| panic!("{cause:?} schedules one deadline"));
        assert_eq!(schedule.after, deadline, "{cause:?}");
        assert!(matches!(stopping.become_, Step::Continue));

        let forced = supervisor
            .transition(Event::RestartScheduleSettled(SettledItem::Unattempted(
                schedule,
            )))
            .unwrap_or_else(|_| panic!("the returned schedule forces retirement"));
        assert!(matches!(forced.become_, Step::Stop(_)), "{cause:?}");
        drop(supervisor);
        assert_eq!(drops.load(Ordering::SeqCst), 1, "{cause:?}");
    }
}

#[test]
fn preparation_inputs_need_their_exact_request_and_order() {
    let fixture = || {
        preparing(config(
            Recovery::temporary(),
            THREE,
            FailureReaction::RetireMember,
            deliver(),
        ))
    };
    let (mut supervisor, request, _, _) = fixture();
    let (_other, foreign, _, _) = fixture();

    let (foreign_receipt, foreign_starting) = foreign.start();
    let returned = supervisor
        .transition(Event::WorkerPreparationStarted(SettledItem::Attempted(
            ItemSettlement::Accepted(foreign_receipt),
        )))
        .unwrap_or_else(|_| panic!("the foreign receipt is diagnosed"));
    let input = unexpected(delivered(returned));
    assert!(matches!(
        input,
        Event::WorkerPreparationStarted(SettledItem::Attempted(ItemSettlement::Accepted(_)))
    ));

    let (receipt, starting) = request.start();
    let (early, _) = prepare_all(starting);
    let returned = supervisor
        .on(early)
        .unwrap_or_else(|_| panic!("a result before its start is diagnosed"));
    let Event::WorkerPreparationReturned(early) = unexpected(delivered(returned)) else {
        panic!("the complete early result returns")
    };

    let started = supervisor
        .transition(Event::WorkerPreparationStarted(SettledItem::Attempted(
            ItemSettlement::Accepted(receipt),
        )))
        .unwrap_or_else(|_| panic!("the exact receipt is still accepted"));
    assert_quiet(&started);

    let (foreign_prepared, _) = prepare_all(foreign_starting);
    let returned = supervisor
        .on(foreign_prepared)
        .unwrap_or_else(|_| panic!("the foreign result is diagnosed"));
    let input = unexpected(delivered(returned));
    assert!(matches!(input, Event::WorkerPreparationReturned(_)));
    let current = status(&mut supervisor);
    assert_eq!(
        current,
        unavailable([UnavailablePhase::WaitingForStartup; THREE])
    );

    let accepted = supervisor
        .on(early)
        .unwrap_or_else(|_| panic!("the returned result is accepted after its start"));
    assert_eq!(accepted.sends.proxy_operations.len(), THREE);
    assert!(accepted.sends.diagnostics.is_empty());
}

#[test]
fn proxy_settlements_cannot_arrive_before_the_first_worker() {
    let (mut supervisor, request, proxies, _) = preparing(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let (mut other, other_request, _, _) = preparing(config(
        Recovery::temporary(),
        1,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let foreign = prepare(&mut other, other_request)
        .pop()
        .expect("one operation is authorized");
    let endpoint = installed_at(foreign.creation());
    let (_, control, receipt) = admit_proxy_operation(foreign, endpoint);
    let returned = supervisor
        .on(SettledItem::<Operation, _>::Attempted(
            ItemSettlement::Accepted(receipt),
        ))
        .unwrap_or_else(|_| panic!("the foreign settlement is diagnosed"));
    let input = unexpected(delivered(returned));
    assert!(matches!(
        input,
        Event::ProxyInputSettled(SettledItem::Attempted(ItemSettlement::Accepted(_)))
    ));

    let (outcome, worker) = ready_outcome(control);
    let returned = supervisor
        .on(ChildReport::new(proxies[0], outcome, Instant::now()))
        .unwrap_or_else(|_| panic!("readiness without a worker is diagnosed"));
    let Event::ProxyReported(ChildReport {
        child,
        report:
            Outcome::Initial {
                outcome:
                    InitialWorkerOutcome::Resolved {
                        result: WorkerStartResult::Ready { attempt, .. },
                    },
            },
        ..
    }) = unexpected(delivered(returned))
    else {
        panic!("the complete readiness report returns")
    };
    assert_eq!((child, attempt), (proxies[0], worker));
    let started = prepare(&mut supervisor, request);
    assert_eq!(started.len(), THREE);
}

#[test]
fn shutdown_stops_a_proxy_whose_first_input_was_refused() {
    let (mut supervisor, request, proxies, _) = preparing(config(
        Recovery::temporary(),
        1,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let operation = prepare(&mut supervisor, request)
        .pop()
        .expect("one operation is authorized");
    assert_eq!(operation.creation(), proxies[0]);
    let parked = supervisor
        .on(refuse_proxy_operation(operation))
        .unwrap_or_else(|_| panic!("the exact refusal settles"));
    assert!(parked.sends.worker_preparations.is_empty());
    let order: Vec<_> = operations(shutdown(&mut supervisor))
        .iter()
        .map(Operation::creation)
        .collect();
    assert_eq!(order, proxies);
}

#[test]
fn a_refused_first_input_starts_no_other_worker_when_failure_stops_the_supervisor() {
    let (mut supervisor, request, _, _) = preparing(config(
        Recovery::temporary(),
        1,
        FailureReaction::StopSupervisor,
        deliver(),
    ));
    let operation = prepare(&mut supervisor, request)
        .pop()
        .expect("one operation is authorized");
    let refused = supervisor
        .on(refuse_proxy_operation(operation))
        .unwrap_or_else(|_| panic!("the exact refusal settles"));
    let started = replies(operations(refused))
        .into_iter()
        .filter(|(_, reply)| matches!(reply, DormantReply::CreatesWorker(_)))
        .count();
    assert_eq!(started, 0);
}

#[test]
fn first_reports_may_arrive_against_declaration_order() {
    let (mut supervisor, request, proxies, _) = preparing(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let mut starting = prepare(&mut supervisor, request);
    for expected in proxies.iter().rev() {
        let operation = starting.pop().expect("every role is starting");
        let (member, authorized) = come_online(&mut supervisor, operation);
        assert_eq!(member.proxy, *expected);
        assert_eq!(authorized.len(), 0);
    }
    let ready: Vec<_> = endpoints(&proxies).into_iter().map(Phase::Ready).collect();
    let current = status(&mut supervisor);
    assert_eq!(current, ready);
}

/// Accept one worker stop that selects a recovery and return its request.
fn recover<Route: Diagnostics>(
    supervisor: &mut Active<Supervisor<Route>>,
    stop: ChildReport<Outcome>,
) -> Request {
    let selected = supervisor
        .on(stop)
        .unwrap_or_else(|_| panic!("the exact worker stop is accepted"));
    assert!(selected.sends.proxy_operations.is_empty());
    assert!(selected.sends.lifecycle.is_empty());
    assert!(selected.sends.diagnostics.is_empty());
    only_request(selected)
}

/// Retire Catalog's dormant proxy, then bring Gateway and Ledger online.
fn without_catalog(
    strategy: Strategy,
) -> (
    Active<Supervisor<DiagnosticRecipient>>,
    Vec<Member>,
    Vec<CreationId>,
    Arc<AtomicUsize>,
) {
    let (mut supervisor, request, proxies, drops) = preparing(config(
        Recovery::permanent(InitialSource, policy(strategy)),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let retired = supervisor
        .on(proxy_exit(proxies[1]))
        .unwrap_or_else(|_| panic!("the early exit retires Catalog"));
    assert_eq!(retired_roles(&retired.sends.lifecycle), [&Shop::Catalog]);
    let initial = prepare_without(&mut supervisor, request, &[&Shop::Catalog]);
    let members = online(&mut supervisor, initial);
    assert_eq!(members.len(), 2);
    (supervisor, members, proxies, drops)
}

#[test]
fn recovery_after_a_retired_role_names_only_live_proxies() {
    for (strategy, trigger) in [
        (Strategy::OneForOne, 0),
        (Strategy::OneForOne, 1),
        (Strategy::RestForOne, 1),
    ] {
        let (mut supervisor, members, proxies, drops) = without_catalog(strategy);
        let request = recover(
            &mut supervisor,
            worker_stopped(&members[trigger], Ok(Exit::Normal)),
        );
        assert_eq!(roles(request.context()), [&Shop::Gateway, &Shop::Ledger]);
        let live = endpoints(&[proxies[0], proxies[2]]);
        assert_eq!(peers(request.context()), live);
        assert_eq!(request.context().get(&Shop::Catalog), None);

        let starting = start(&mut supervisor, request);
        let (prepared, offered) = prepare_all(starting);
        assert_eq!(offered, [live], "{strategy:?}");
        let admitted = supervisor
            .on(prepared)
            .unwrap_or_else(|_| panic!("the recovery is admitted"));
        assert!(admitted.sends.diagnostics.is_empty());
        let replaced: Vec<_> = operations(admitted)
            .iter()
            .map(Operation::creation)
            .collect();
        assert_eq!(replaced, [members[trigger].proxy], "{strategy:?}");
        assert_eq!(drops.load(Ordering::SeqCst), 0);
    }
}

/// Coordinated selection is one transaction: a retired role refuses it whole.
#[test]
fn a_coordinated_recovery_that_needs_a_retired_role_returns_the_exact_stop() {
    for strategy in [Strategy::OneForAll, Strategy::RestForOne] {
        let (mut supervisor, members, proxies, drops) = without_catalog(strategy);
        let before = status(&mut supervisor);
        let refused = supervisor
            .on(worker_stopped(&members[0], Ok(Exit::Normal)))
            .unwrap_or_else(|_| panic!("the refused stop returns as a diagnostic"));
        assert!(refused.sends.worker_preparations.is_empty());
        assert!(refused.sends.proxy_operations.is_empty());
        assert!(refused.sends.lifecycle.is_empty());
        let Event::ProxyReported(ChildReport {
            child,
            report: Outcome::WorkerStopped { worker, .. },
            ..
        }) = unexpected(delivered(refused))
        else {
            panic!("the exact worker stop returns")
        };
        assert_eq!(child, proxies[0]);
        assert_eq!(worker, members[0].worker);
        let current = status(&mut supervisor);
        let mut expected = before;
        expected[0] = Phase::Unavailable(UnavailablePhase::Empty);
        assert_eq!(current, expected);
        assert_eq!(drops.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn worker_stop_reports_require_matching_child_creation_across_all_roster_phases() {
    let (mut supervisor, request, proxies, _drops) = preparing(config(
        Recovery::permanent(InitialSource, policy(Strategy::OneForAll)),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let initial = prepare(&mut supervisor, request);
    let members = online(&mut supervisor, initial);
    let wrong_child = proxies[2];
    assert_ne!(wrong_child, members[0].worker.creation());
    assert_ne!(wrong_child, members[1].worker.creation());

    // 1. Online member rejects a `WorkerStopped` whose `stopped.child` mismatches `worker.creation()`.
    let before_online = status(&mut supervisor);
    let rejected_online = supervisor
        .on(ChildReport::new(
            members[0].proxy,
            Outcome::WorkerStopped {
                worker: members[0].worker.clone(),
                stopped: ChildStopped::new(wrong_child, Ok(Exit::Normal), Instant::now()),
            },
            Instant::now(),
        ))
        .unwrap_or_else(|_| panic!("mismatched child stop on online member is diagnosed"));
    assert!(rejected_online.sends.worker_preparations.is_empty());
    let returned_online = unexpected(delivered(rejected_online));
    assert!(matches!(returned_online, Event::ProxyReported(_)));
    let after_online = status(&mut supervisor);
    assert_eq!(after_online, before_online);

    // 2. Preparing recovery rejects a `WorkerStopped` on a selected online peer when `stopped.child` mismatches.
    let recovery_request = recover(
        &mut supervisor,
        worker_stopped(&members[0], Ok(Exit::Normal)),
    );
    let rejected_preparing = supervisor
        .on(ChildReport::new(
            members[1].proxy,
            Outcome::WorkerStopped {
                worker: members[1].worker.clone(),
                stopped: ChildStopped::new(wrong_child, Ok(Exit::Normal), Instant::now()),
            },
            Instant::now(),
        ))
        .unwrap_or_else(|_| panic!("mismatched child stop during preparation is diagnosed"));
    let returned_preparing = unexpected(delivered(rejected_preparing));
    assert!(matches!(returned_preparing, Event::ProxyReported(_)));

    // 3. Admitted replacing member rejects a predecessor `WorkerStopped` when `stopped.child` mismatches.
    let starting = start(&mut supervisor, recovery_request);
    let (prepared, _) = prepare_all(starting);
    let admitted = supervisor
        .on(prepared)
        .unwrap_or_else(|_| panic!("recovery admitted"));
    assert_eq!(admitted.sends.proxy_operations.len(), THREE);
    let rejected_replacing = supervisor
        .on(ChildReport::new(
            members[1].proxy,
            Outcome::WorkerStopped {
                worker: members[1].worker.clone(),
                stopped: ChildStopped::new(wrong_child, Ok(Exit::Normal), Instant::now()),
            },
            Instant::now(),
        ))
        .unwrap_or_else(|_| panic!("mismatched child stop during replacement is diagnosed"));
    let returned_replacing = unexpected(delivered(rejected_replacing));
    assert!(matches!(returned_replacing, Event::ProxyReported(_)));

    // 4. Shutting-down ready member rejects a `WorkerStopped` when `stopped.child` mismatches, and accepts the exact one.
    let (mut closing, close_req, close_proxies, _) = preparing(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let close_initial = prepare(&mut closing, close_req);
    let close_members = online(&mut closing, close_initial);
    let _shut = shutdown(&mut closing);
    let wrong_close_child = close_proxies[2];
    assert_ne!(wrong_close_child, close_members[0].worker.creation());
    let rejected_shutdown = closing
        .on(ChildReport::new(
            close_members[0].proxy,
            Outcome::WorkerStopped {
                worker: close_members[0].worker.clone(),
                stopped: ChildStopped::new(wrong_close_child, Ok(Exit::Normal), Instant::now()),
            },
            Instant::now(),
        ))
        .unwrap_or_else(|_| panic!("mismatched child stop during shutdown is diagnosed"));
    let returned_shutdown = unexpected(delivered(rejected_shutdown));
    assert!(matches!(returned_shutdown, Event::ProxyReported(_)));

    let accepted_shutdown = closing
        .on(worker_stopped(&close_members[0], Ok(Exit::Normal)))
        .unwrap_or_else(|_| panic!("exact child stop during shutdown is accepted"));
    assert!(accepted_shutdown.sends.diagnostics.is_empty());
}

#[test]
fn a_refused_coordinated_recovery_leaves_the_source_for_the_next_one() {
    let (mut supervisor, members, _, drops) = without_catalog(Strategy::RestForOne);
    let refused = supervisor
        .on(worker_stopped(&members[0], Ok(Exit::Normal)))
        .unwrap_or_else(|_| panic!("the refused stop returns as a diagnostic"));
    assert!(refused.sends.worker_preparations.is_empty());
    assert_eq!(refused.sends.diagnostics.len(), 1);

    let request = recover(
        &mut supervisor,
        worker_stopped(&members[1], Ok(Exit::Normal)),
    );
    assert_eq!(roles(request.context()), [&Shop::Gateway, &Shop::Ledger]);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
}

#[test]
fn recovery_after_a_failed_preparation_names_no_stopping_proxy() {
    let (mut supervisor, request, proxies, _) = preparing(config(
        Recovery::permanent(InitialSource, policy(Strategy::OneForOne)),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let failed = settle_source(&mut supervisor, request, SourceReturn::WorkerRejected);
    let mut issued = operations(failed);
    let (gateway, _) = come_online(&mut supervisor, issued.remove(0));
    let current = status(&mut supervisor);
    assert_eq!(
        current,
        [
            Phase::Ready(installed_at(proxies[0]).recipient()),
            Phase::Unavailable(UnavailablePhase::Stopping),
            Phase::Unavailable(UnavailablePhase::Stopping),
        ]
    );

    let request = recover(&mut supervisor, worker_stopped(&gateway, Ok(Exit::Normal)));
    assert_eq!(roles(request.context()), [&Shop::Gateway]);
    assert_eq!(peers(request.context()), endpoints(&proxies[..1]));
}

#[test]
fn recovery_names_starting_empty_and_recovering_proxies() {
    let (mut supervisor, request, proxies, _) = preparing(config(
        Recovery::permanent(InitialSource, policy(Strategy::OneForOne)),
        1,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let first = prepare(&mut supervisor, request)
        .pop()
        .expect("one operation is authorized");
    let (gateway, _waiting) = come_online(&mut supervisor, first);
    let request = recover(&mut supervisor, worker_stopped(&gateway, Ok(Exit::Normal)));
    assert_eq!(peers(request.context()), endpoints(&proxies));

    let (mut supervisor, request, proxies, _) = preparing(config(
        Recovery::transient(InitialSource, policy(Strategy::OneForOne)),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let initial = prepare(&mut supervisor, request);
    let members = online(&mut supervisor, initial);
    let emptied = supervisor
        .on(worker_stopped(&members[2], Ok(Exit::Normal)))
        .unwrap_or_else(|_| panic!("a normal stop is ineligible"));
    assert!(emptied.sends.worker_preparations.is_empty());
    assert!(matches!(
        emptied.sends.lifecycle[0].message.event(),
        FixedLifecycleEvent::WorkerStoppedIneligible {
            role: Shop::Ledger,
            ..
        }
    ));
    let request = recover(
        &mut supervisor,
        worker_stopped(&members[1], Err(Crash::Failed)),
    );
    assert_eq!(peers(request.context()), endpoints(&proxies));
    let starting = start(&mut supervisor, request);
    let (prepared, _) = prepare_all(starting);
    let admitted = supervisor
        .on(prepared)
        .unwrap_or_else(|_| panic!("the first recovery is admitted"));
    assert_eq!(admitted.sends.proxy_operations.len(), 1);

    let request = recover(
        &mut supervisor,
        worker_stopped(&members[0], Err(Crash::Failed)),
    );
    assert_eq!(
        roles(request.context()),
        [&Shop::Gateway, &Shop::Catalog, &Shop::Ledger]
    );
    assert_eq!(peers(request.context()), endpoints(&proxies));
}

#[test]
fn a_failed_recovery_returns_the_shared_source_for_the_next_one() {
    let (mut supervisor, request, proxies, drops) = preparing(config(
        Recovery::permanent(InitialSource, policy(Strategy::OneForOne)),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let initial = prepare(&mut supervisor, request);
    let members = online(&mut supervisor, initial);
    let request = recover(
        &mut supervisor,
        worker_stopped(&members[0], Ok(Exit::Normal)),
    );
    let starting = start(&mut supervisor, request);
    let failed = supervisor
        .on(starting.reject_source(SourceRefused::Closed))
        .unwrap_or_else(|_| panic!("the refused recovery is diagnosed"));
    assert_eq!(failed.sends.proxy_operations.len(), 1);
    let diagnostic = delivered(failed);
    assert!(matches!(
        diagnostic,
        FixedDiagnostic::WorkerPreparationFailed(_)
    ));

    let request = recover(
        &mut supervisor,
        worker_stopped(&members[1], Ok(Exit::Normal)),
    );
    assert_eq!(roles(request.context()), [&Shop::Catalog, &Shop::Ledger]);
    assert_eq!(peers(request.context()), endpoints(&proxies[1..]));
    assert_eq!(drops.load(Ordering::SeqCst), 0);
}

#[test]
fn temporary_recovery_uses_its_source_only_for_the_initial_roster() {
    let (mut supervisor, request, _, drops) = preparing(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let initial = prepare(&mut supervisor, request);
    let members = online(&mut supervisor, initial);
    let emptied = supervisor
        .on(worker_stopped(&members[1], Err(Crash::Failed)))
        .unwrap_or_else(|_| panic!("a temporary worker leaves its role empty"));
    assert!(emptied.sends.worker_preparations.is_empty());
    assert!(emptied.sends.diagnostics.is_empty());
    assert_eq!(drops.load(Ordering::SeqCst), 0);

    let retiring = operations(shutdown(&mut supervisor));
    let decisions: Vec<_> = retiring
        .into_iter()
        .map(|operation| matches!(retire(&mut supervisor, operation).become_, Step::Stop(_)))
        .collect();
    assert_eq!(decisions, [false, false, true]);
    drop(supervisor);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn a_deferred_roster_answers_queries_before_proxies_commit() {
    let source = Workshop {
        drops: Arc::new(AtomicUsize::new(0)),
    };
    let initialized = roster::deferred(
        source,
        OrderedRoles::single(Shop::Gateway),
        config(
            Recovery::temporary(),
            1,
            FailureReaction::RetireMember,
            DiagnosticDisposition::terminate(),
        ),
    )
    .build_deferred::<ShopWorker>()
    .initialize()
    .unwrap_or_else(|_| panic!("deferred initialization emits only proxies"));
    let mut supervisor: Active<
        FixedSupervisor<Shop, ShopWorker, Workshop, Infallible, Infallible>,
    > = initialized.behavior;
    let mut queried = supervisor
        .receive(
            RuntimeAddr(1),
            FixedCommand::status(EstablishedRecipient::issued(Endpoint(2))),
        )
        .unwrap_or_else(|_| panic!("status is admissible"));
    let Some(reply) = queried.sends.status_replies.pop() else {
        panic!("the status reply uses the submitted endpoint")
    };
    let current = phases(reply.message);
    assert_eq!(
        current,
        [Phase::Unavailable(UnavailablePhase::CreatingProxy)]
    );
    let mut queried = supervisor
        .receive(
            RuntimeAddr(1),
            FixedCommand::capability(Shop::Gateway, EstablishedRecipient::issued(Endpoint(2))),
        )
        .unwrap_or_else(|_| panic!("a capability query is admissible"));
    let Some(reply) = queried.sends.capability_replies.pop() else {
        panic!("the capability reply uses the submitted endpoint")
    };
    assert!(matches!(
        reply.message,
        CapabilityResult::Unavailable {
            role: Shop::Gateway,
            phase: UnavailablePhase::CreatingProxy
        }
    ));
}

/// A preparation request that belongs to another supervisor.
fn foreign_request() -> Request {
    let (_supervisor, request, _, _) = preparing(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    request
}

#[test]
fn an_unattempted_foreign_request_returns_whole_in_every_preparing_phase() {
    let refuse = |supervisor: &mut Active<Supervisor<DiagnosticRecipient>>| {
        let returned = supervisor
            .transition(Event::WorkerPreparationStarted(SettledItem::Unattempted(
                foreign_request(),
            )))
            .unwrap_or_else(|_| panic!("the foreign request is diagnosed"));
        assert!(returned.sends.proxy_operations.is_empty());
        let Event::WorkerPreparationStarted(SettledItem::Unattempted(request)) =
            unexpected(delivered(returned))
        else {
            panic!("the complete foreign request returns")
        };
        assert_eq!(
            roles(request.context()),
            [&Shop::Gateway, &Shop::Catalog, &Shop::Ledger]
        );
    };

    let (mut supervisor, request, _, _) = preparing(config(
        Recovery::permanent(InitialSource, policy(Strategy::OneForOne)),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    refuse(&mut supervisor);
    let initial = prepare(&mut supervisor, request);
    let members = online(&mut supervisor, initial);
    let request = recover(
        &mut supervisor,
        worker_stopped(&members[0], Ok(Exit::Normal)),
    );
    refuse(&mut supervisor);
    let replacing = prepare(&mut supervisor, request);
    assert_eq!(replacing.len(), 1);
    assert_eq!(replacing[0].creation(), members[0].proxy);
}

#[test]
fn shutdown_returns_a_foreign_preparation_and_keeps_waiting_for_its_own() {
    let (mut supervisor, request, _, drops) = preparing(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let retiring = operations(shutdown(&mut supervisor));
    let starting = start(&mut supervisor, request);
    for operation in retiring {
        let retired = retire(&mut supervisor, operation);
        assert_quiet(&retired);
    }

    let (_receipt, foreign) = foreign_request().start();
    let returned = supervisor
        .on(foreign.reject_source(SourceRefused::Closed))
        .unwrap_or_else(|_| panic!("the foreign return is diagnosed"));
    assert!(matches!(returned.become_, Step::Continue));
    let input = unexpected(delivered(returned));
    assert!(matches!(input, Event::WorkerPreparationReturned(_)));

    let (prepared, _) = prepare_all(starting);
    let stopped = supervisor
        .on(prepared)
        .unwrap_or_else(|_| panic!("the exact preparation ends shutdown"));
    assert!(matches!(stopped.become_, Step::Stop(_)));
    assert_eq!(drops.load(Ordering::SeqCst), 0);
}

/// Stop Gateway while the first workers of the other roles are still starting.
///
/// Returns the recovery request and the still unsettled initial operations.
fn recovering_with_unfinished_starts(
    startup: usize,
) -> (
    Active<Supervisor<DiagnosticRecipient>>,
    Request,
    Vec<Operation>,
    Vec<CreationId>,
) {
    let (mut supervisor, request, proxies, _) = preparing(config(
        Recovery::permanent(InitialSource, policy(Strategy::OneForAll)),
        startup,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let mut starting = prepare(&mut supervisor, request);
    let (gateway, authorized) = come_online(&mut supervisor, starting.remove(0));
    starting.extend(authorized);
    let request = recover(&mut supervisor, worker_stopped(&gateway, Ok(Exit::Normal)));
    (supervisor, request, starting, proxies)
}

/// Settle one initial operation and report its real ready worker.
fn finish_start(
    supervisor: &mut Active<Supervisor<DiagnosticRecipient>>,
    operation: Operation,
) -> Acted<DiagnosticRecipient> {
    let endpoint = installed_at(operation.creation());
    let (proxy, control, receipt) = admit_proxy_operation(operation, endpoint);
    let settled = supervisor
        .on(SettledItem::<Operation, _>::Attempted(
            ItemSettlement::Accepted(receipt),
        ))
        .unwrap_or_else(|_| panic!("the initial operation settles inside the recovery"));
    assert_quiet(&settled);
    let (outcome, _) = ready_outcome(control);
    supervisor
        .on(ChildReport::new(proxy, outcome, Instant::now()))
        .unwrap_or_else(|_| panic!("the ready worker reports inside the recovery"))
}

#[test]
fn a_recovery_waits_for_the_startup_slot_of_an_unfinished_first_worker() {
    let (mut supervisor, request, mut starting, proxies) = recovering_with_unfinished_starts(2);
    assert_eq!(starting.len(), 2);
    let catalog = starting.remove(0);
    assert_eq!(catalog.creation(), proxies[1]);
    let waiting = prepare(&mut supervisor, request);
    assert_eq!(waiting.len(), 0);

    let released = operations(finish_start(&mut supervisor, catalog));
    let creations: Vec<_> = released.iter().map(Operation::creation).collect();
    assert_eq!(creations, [proxies[0]]);
}

#[test]
fn a_recovery_attributes_each_first_report_to_its_exact_proxy() {
    let (mut supervisor, _request, mut starting, proxies) =
        recovering_with_unfinished_starts(THREE);
    let ledger = starting.pop().expect("Ledger is starting");
    let catalog = starting.pop().expect("Catalog is starting");
    assert_eq!(
        [catalog.creation(), ledger.creation()],
        [proxies[1], proxies[2]]
    );
    let reported = finish_start(&mut supervisor, ledger);
    assert!(reported.sends.diagnostics.is_empty());
    let reported = finish_start(&mut supervisor, catalog);
    assert!(reported.sends.diagnostics.is_empty());
}

#[test]
fn a_refused_first_input_leaves_an_admitted_recovery() {
    let (mut supervisor, request, mut starting, _) = recovering_with_unfinished_starts(THREE);
    let replacing = prepare(&mut supervisor, request);
    assert_eq!(replacing.len(), 1);
    let recovering = status(&mut supervisor);
    let ledger = starting.pop().expect("Ledger is starting");
    let refused = supervisor
        .on(refuse_proxy_operation(ledger))
        .unwrap_or_else(|_| panic!("the exact refusal settles"));
    assert!(refused.sends.proxy_operations.is_empty());
    let left = status(&mut supervisor);
    assert_eq!(left[..2], recovering[..2]);
    assert_ne!(left[2], recovering[2]);
}

#[test]
fn a_coordinated_recovery_refuses_a_role_whose_first_input_was_refused() {
    let (mut supervisor, request, _, _) = preparing(config(
        Recovery::permanent(InitialSource, policy(Strategy::OneForAll)),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let mut starting = prepare(&mut supervisor, request);
    let (gateway, _) = come_online(&mut supervisor, starting.remove(0));
    let parked = supervisor
        .on(refuse_proxy_operation(starting.remove(0)))
        .unwrap_or_else(|_| panic!("the exact refusal settles"));
    assert!(parked.sends.worker_preparations.is_empty());
    let refused = supervisor
        .on(worker_stopped(&gateway, Ok(Exit::Normal)))
        .unwrap_or_else(|_| panic!("the refused stop returns as a diagnostic"));
    assert!(refused.sends.worker_preparations.is_empty());
    let input = unexpected(delivered(refused));
    assert!(matches!(
        input,
        Event::ProxyReported(ChildReport {
            child,
            report: Outcome::WorkerStopped { .. }, .. }) if child == gateway.proxy
    ));
}

const SHOPS: [&Shop; THREE] = [&Shop::Gateway, &Shop::Catalog, &Shop::Ledger];

/// The phase of every role after the listed ones retired.
fn retired_among(lost: &[usize], others: UnavailablePhase) -> Vec<Phase> {
    (0..THREE)
        .map(|position| {
            Phase::Unavailable(if lost.contains(&position) {
                UnavailablePhase::Retired
            } else {
                others
            })
        })
        .collect()
}

fn survivors(proxies: &[CreationId], lost: &[usize]) -> Vec<CreationId> {
    proxies
        .iter()
        .enumerate()
        .filter(|(position, _)| !lost.contains(position))
        .map(|(_, proxy)| *proxy)
        .collect()
}

/// Every nonempty set of roles, each in declaration order.
fn role_sets() -> Vec<Vec<usize>> {
    (1..1_usize << THREE)
        .map(|set| {
            (0..THREE)
                .filter(|position| set & (1 << position) != 0)
                .collect()
        })
        .collect()
}

/// Accept one proxy exit nobody asked for and return its remaining effects.
///
/// The exit is diagnosed whole and, unless the supervisor stops, its role is
/// published as retired.
fn lose_proxy(
    supervisor: &mut Active<Supervisor<DiagnosticRecipient>>,
    proxy: CreationId,
    role: &Shop,
) -> Vec<Operation> {
    lose_with_exit(supervisor, proxy_exit(proxy), role)
}

/// Accept this exact exit in the way [`lose_proxy`] describes.
fn lose_with_exit(
    supervisor: &mut Active<Supervisor<DiagnosticRecipient>>,
    exit: ChildStopped<RuntimeAddr>,
    role: &Shop,
) -> Vec<Operation> {
    let mut lost = supervisor
        .on(exit)
        .unwrap_or_else(|_| panic!("the unrequested exit is accepted"));
    assert_eq!(retired_roles(&lost.sends.lifecycle), [role]);
    assert!(lost.sends.worker_preparations.is_empty());
    assert!(lost.sends.restart_schedules.is_empty());
    assert!(matches!(lost.become_, Step::Continue));
    let issued = take_operations(&mut lost);
    let Event::ProxyStopped(returned) = unexpected(delivered(lost)) else {
        panic!("the diagnostic keeps the complete exit")
    };
    assert_eq!(returned, exit);
    issued
}

type Counts = [Arc<AtomicUsize>; THREE];

fn counted(
    peers: &[EstablishedRecipient<Service>],
    drops: &Arc<AtomicUsize>,
) -> WorkerSubmission<ShopWorker> {
    WorkerSubmission::new(ShopWorker {
        peers: peers.to_vec(),
        drops: Some(DropCount(Arc::clone(drops))),
    })
}

/// Prepare a counted worker for each role before `refused`, then refuse it.
fn prepare_counted(starting: Starting, refused: Option<usize>) -> (Prepared, Counts) {
    let counts = Counts::default();
    let known = peers(starting.context());
    let mut progress = starting.accept(counted(&known, &counts[0]));
    for (position, drops) in counts.iter().enumerate().skip(1) {
        let ControlFlow::Continue(pending) = progress else {
            panic!("{position} still waits for its worker")
        };
        if refused == Some(position) {
            return (pending.reject(WorkerRefused::MissingStock), counts);
        }
        progress = pending.accept(counted(&known, drops));
    }
    let ControlFlow::Break(prepared) = progress else {
        panic!("the last worker completes the request")
    };
    (prepared, counts)
}

fn dropped(counts: &Counts) -> [usize; THREE] {
    [0, 1, 2].map(|position: usize| counts[position].load(Ordering::SeqCst))
}

/// Take each unused worker and prove by its drop that it is the exact one.
fn assert_exact_workers(diagnostic: Diagnostic, counts: &Counts, kept: &[usize]) {
    let FixedDiagnostic::WorkerPreparationFailed(failure) = diagnostic else {
        panic!("the unused workers are reported")
    };
    assert_eq!(dropped(counts), [0; THREE]);
    let returned: Vec<_> = failure.into_prepared().collect();
    assert_eq!(dropped(counts), [0; THREE]);
    assert_eq!(returned.len(), kept.len());
    let mut expected = [0; THREE];
    for ((role, submission), position) in returned.into_iter().zip(kept) {
        assert_eq!(*role, *SHOPS[*position]);
        drop(submission);
        expected[*position] = 1;
        assert_eq!(dropped(counts), expected);
    }
}

#[test]
fn a_complete_preparation_returns_the_exact_worker_of_each_retired_role() {
    for lost in role_sets() {
        let (mut supervisor, request, proxies, _) = preparing(config(
            Recovery::temporary(),
            THREE,
            FailureReaction::RetireMember,
            deliver(),
        ));
        for position in &lost {
            let issued = lose_proxy(&mut supervisor, proxies[*position], SHOPS[*position]);
            assert!(issued.is_empty());
        }
        let starting = start(&mut supervisor, request);
        let (prepared, counts) = prepare_counted(starting, None);
        let mut returned = supervisor
            .on(prepared)
            .unwrap_or_else(|_| panic!("the exact preparation is accepted"));
        let started = take_operations(&mut returned);
        let order: Vec<_> = started.iter().map(Operation::creation).collect();
        assert_eq!(order, survivors(&proxies, &lost));
        assert!(matches!(returned.become_, Step::Continue));
        let kept: Vec<_> = lost.iter().map(|position| SHOPS[*position]).collect();
        let diagnostic = delivered(returned);
        assert_stopped_proxies(&diagnostic, kept[0], &kept);
        assert_exact_workers(diagnostic, &counts, &lost);

        // Each live proxy received the worker prepared for its own role.
        let mut expected = [0; THREE];
        for position in &lost {
            expected[*position] = 1;
        }
        for operation in started {
            let position = proxies
                .iter()
                .position(|proxy| *proxy == operation.creation())
                .expect("the operation names a declared proxy");
            drop(operation);
            expected[position] = 1;
            assert_eq!(dropped(&counts), expected);
        }
    }
}

#[test]
fn a_refused_preparation_returns_the_exact_worker_of_each_retired_role() {
    for refused in 1..THREE {
        for lost in role_sets() {
            let (mut supervisor, request, proxies, _) = preparing(config(
                Recovery::temporary(),
                THREE,
                FailureReaction::RetireMember,
                deliver(),
            ));
            for position in &lost {
                let issued = lose_proxy(&mut supervisor, proxies[*position], SHOPS[*position]);
                assert!(issued.is_empty());
            }
            let starting = start(&mut supervisor, request);
            let (prepared, counts) = prepare_counted(starting, Some(refused));
            let mut returned = supervisor
                .on(prepared)
                .unwrap_or_else(|_| panic!("the exact refusal is accepted"));
            let issued = take_operations(&mut returned);
            let order: Vec<_> = issued.iter().map(Operation::creation).collect();
            assert_eq!(order, survivors(&proxies, &lost));
            let diagnostic = delivered(returned);
            let FixedDiagnostic::WorkerPreparationFailed(failure) = &diagnostic else {
                panic!("the refused worker is reported")
            };
            assert_eq!(failure.role(), SHOPS[refused]);
            assert!(matches!(
                failure.reason(),
                WorkerPreparationFailureReason::WorkerRejected {
                    role,
                    reason: WorkerRefused::MissingStock,
                } if role == SHOPS[refused]
            ));
            let kept: Vec<_> = lost
                .iter()
                .copied()
                .filter(|position| *position < refused)
                .collect();
            assert_exact_workers(diagnostic, &counts, &kept);

            let started: Vec<_> = replies(issued)
                .into_iter()
                .filter(|(_, reply)| matches!(reply, DormantReply::CreatesWorker(_)))
                .map(|(proxy, _)| proxy)
                .collect();
            assert_eq!(started, survivors(&proxies[..refused], &lost));
        }
    }
}

/// Record proxy exits that arrive before the supervisor learns of any birth.
fn exit_before_birth(
    supervisor: &mut Active<Supervisor<DiagnosticRecipient>>,
    proxies: &[CreationId],
    lost: &[usize],
) {
    let before = status(supervisor);
    for position in lost {
        let exit = proxy_exit(proxies[*position]);
        let retained = supervisor
            .on(exit)
            .unwrap_or_else(|_| panic!("the early exit waits for its birth"));
        assert_quiet(&retained);
        let repeated = supervisor
            .on(exit)
            .unwrap_or_else(|_| panic!("the repeated exit is diagnosed"));
        let Event::ProxyStopped(returned) = unexpected(delivered(repeated)) else {
            panic!("the diagnostic keeps the complete exit")
        };
        assert_eq!(returned, exit);
    }
    let after = status(supervisor);
    assert_eq!(after, before);
}

/// Take the exact exits diagnosed by one transition.
fn diagnosed_exits(actions: Acted<DiagnosticRecipient>) -> Vec<CreationId> {
    actions
        .sends
        .diagnostics
        .into_requests()
        .into_iter()
        .map(|action| {
            let DiagnosticAction::Deliver { diagnostic, .. } = action else {
                panic!("the configured route receives the diagnostic")
            };
            let Event::ProxyStopped(stopped) = unexpected(diagnostic) else {
                panic!("the diagnostic keeps the complete exit")
            };
            stopped.child
        })
        .collect()
}

#[test]
fn a_proxy_that_stops_before_its_birth_never_enters_the_established_roster() {
    for lost in role_sets() {
        let (mut supervisor, births, drops) = begin(config(
            Recovery::temporary(),
            THREE,
            FailureReaction::RetireMember,
            deliver(),
        ));
        let proxies = ids(&births);
        exit_before_birth(&mut supervisor, &proxies, &lost);

        let mut committed = supervisor
            .on(establish(births))
            .unwrap_or_else(|_| panic!("the complete proxy batch commits"));
        assert!(committed.sends.proxy_operations.is_empty());
        assert!(matches!(committed.become_, Step::Continue));
        let kept: Vec<_> = lost.iter().map(|position| SHOPS[*position]).collect();
        assert_eq!(retired_roles(&committed.sends.lifecycle), kept);
        let requests: Vec<_> = core::mem::replace(
            &mut committed.sends.worker_preparations,
            SourceActions::empty(),
        )
        .into_items()
        .into_iter()
        .collect();
        let exits = diagnosed_exits(committed);
        let expected: Vec<_> = lost.iter().map(|position| proxies[*position]).collect();
        assert_eq!(exits, expected);
        let current = status(&mut supervisor);
        assert_eq!(
            current,
            retired_among(&lost, UnavailablePhase::WaitingForStartup)
        );

        let live = survivors(&proxies, &lost);
        assert_eq!(requests.len(), usize::from(!live.is_empty()));
        for request in requests {
            assert_eq!(peers(request.context()), endpoints(&live));
            // The lost roles were never selected, so no worker is wasted.
            let starting = start(&mut supervisor, request);
            let (prepared, offered) = prepare_all(starting);
            assert_eq!(offered.len(), live.len());
            let returned = supervisor
                .on(prepared)
                .unwrap_or_else(|_| panic!("the exact preparation is accepted"));
            assert!(returned.sends.diagnostics.is_empty());
            let order: Vec<_> = operations(returned)
                .iter()
                .map(Operation::creation)
                .collect();
            assert_eq!(order, live);
        }
        assert_eq!(drops.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn a_roster_that_lost_every_proxy_before_birth_still_shuts_down() {
    let (mut supervisor, births, drops) = begin(config(
        Recovery::permanent(InitialSource, policy(Strategy::OneForAll)),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let proxies = ids(&births);
    exit_before_birth(&mut supervisor, &proxies, &[0, 1, 2]);
    let committed = supervisor
        .on(establish(births))
        .unwrap_or_else(|_| panic!("the complete proxy batch commits"));
    assert!(committed.sends.worker_preparations.is_empty());
    assert_eq!(drops.load(Ordering::SeqCst), 0);

    let stopped = shutdown(&mut supervisor);
    assert!(matches!(stopped.become_, Step::Stop(_)));
    assert!(stopped.sends.proxy_operations.is_empty());
    drop(supervisor);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn an_exit_before_birth_stops_the_supervisor_without_asking_its_source() {
    for lost in role_sets() {
        let (mut supervisor, births, drops) = begin(config(
            Recovery::temporary(),
            THREE,
            FailureReaction::StopSupervisor,
            deliver(),
        ));
        let proxies = ids(&births);
        exit_before_birth(&mut supervisor, &proxies, &lost);
        let mut committed = supervisor
            .on(establish(births))
            .unwrap_or_else(|_| panic!("the complete proxy batch commits"));
        assert!(committed.sends.worker_preparations.is_empty());
        assert!(committed.sends.lifecycle.is_empty());
        let live = survivors(&proxies, &lost);
        assert_eq!(matches!(committed.become_, Step::Stop(_)), live.is_empty());
        let retiring = take_operations(&mut committed);
        let exits = diagnosed_exits(committed);
        assert_eq!(exits.len(), lost.len());
        assert_retires(&mut supervisor, retiring, &live);
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        drop(supervisor);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }
}

/// Retire exactly the live proxies; only the last one ends the supervisor.
fn assert_retires(
    supervisor: &mut Active<Supervisor<DiagnosticRecipient>>,
    retiring: Vec<Operation>,
    live: &[CreationId],
) {
    let order: Vec<_> = retiring.iter().map(Operation::creation).collect();
    assert_eq!(order, live);
    let decisions: Vec<_> = retiring
        .into_iter()
        .map(|operation| matches!(retire(supervisor, operation).become_, Step::Stop(_)))
        .collect();
    let expected: Vec<_> = (1..=live.len())
        .map(|retired| retired == live.len())
        .collect();
    assert_eq!(decisions, expected);
}

#[test]
fn an_exit_before_birth_terminates_with_its_exact_input() {
    let (mut supervisor, births, drops) = begin(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::RetireMember,
        DiagnosticDisposition::terminate(),
    ));
    let exit = proxy_exit(ids(&births)[1]);
    let retained = supervisor
        .on(exit)
        .unwrap_or_else(|_| panic!("the early exit waits for its birth"));
    assert_quiet(&retained);
    let stopped = supervisor
        .on(establish(births))
        .unwrap_or_else(|_| panic!("the complete proxy batch commits"));
    assert!(stopped.sends.worker_preparations.is_empty());
    assert!(stopped.sends.lifecycle.is_empty());
    let Event::ProxyStopped(returned) = unexpected(terminal(stopped)) else {
        panic!("the diagnostic keeps the complete exit")
    };
    assert_eq!(returned, exit);
    let current = status(&mut supervisor);
    assert_eq!(
        current,
        retired_among(&[1], UnavailablePhase::WaitingForStartup)
    );
    drop(supervisor);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

/// Whether the early exit reaches the supervisor before or after its shutdown.
#[derive(Clone, Copy, Debug)]
enum ExitArrival {
    BeforeShutdown,
    AfterShutdown,
}

fn shut_down_with_early_exits(
    lost: &[usize],
    arrival: ExitArrival,
) -> (
    Active<Supervisor<DiagnosticRecipient>>,
    ProxyBirths,
    Vec<CreationId>,
) {
    let (mut supervisor, births, _) = begin(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let proxies = ids(&births);
    match arrival {
        ExitArrival::BeforeShutdown => {
            exit_before_birth(&mut supervisor, &proxies, lost);
            let stopping = shutdown(&mut supervisor);
            assert_quiet(&stopping);
        }
        ExitArrival::AfterShutdown => {
            let stopping = shutdown(&mut supervisor);
            assert_quiet(&stopping);
            exit_before_birth(&mut supervisor, &proxies, lost);
        }
    }
    (supervisor, births, proxies)
}

#[test]
fn shutdown_joins_an_exit_that_arrives_before_the_birth_settles() {
    for arrival in [ExitArrival::BeforeShutdown, ExitArrival::AfterShutdown] {
        for lost in role_sets() {
            let (mut supervisor, births, proxies) = shut_down_with_early_exits(&lost, arrival);
            let committed = supervisor
                .on(establish(births))
                .unwrap_or_else(|_| panic!("the late proxy batch is accepted"));
            assert!(committed.sends.diagnostics.is_empty());
            assert!(committed.sends.worker_preparations.is_empty());
            let live = survivors(&proxies, &lost);
            assert_eq!(
                matches!(committed.become_, Step::Stop(_)),
                live.is_empty(),
                "{arrival:?} {lost:?}"
            );
            let retiring = operations(committed);
            let current = status(&mut supervisor);
            assert_eq!(current, retired_among(&lost, UnavailablePhase::Stopping));
            assert_retires(&mut supervisor, retiring, &live);
        }
    }
}

#[test]
fn shutdown_ends_when_an_exited_proxy_was_never_established() {
    for arrival in [ExitArrival::BeforeShutdown, ExitArrival::AfterShutdown] {
        let (mut supervisor, births, proxies) = shut_down_with_early_exits(&[1], arrival);
        let committed = supervisor
            .on(settle_with_one_rejection(births, 1))
            .unwrap_or_else(|_| panic!("the late mixed batch is accepted"));
        let retiring = operations(committed);
        assert_retires(&mut supervisor, retiring, &survivors(&proxies, &[1]));

        let (mut supervisor, births, _) = shut_down_with_early_exits(&[0, 2], arrival);
        let stopped = supervisor
            .on(CreationsSettled::new(CreationSettlement::Rejected {
                creations: births,
                reason: ChildNamespaceExhausted,
            }))
            .unwrap_or_else(|_| panic!("the refused batch is accepted"));
        assert!(matches!(stopped.become_, Step::Stop(_)), "{arrival:?}");
        assert!(stopped.sends.proxy_operations.is_empty());
    }
}

/// Initialize a roster whose first workers were prepared before its proxies.
fn eager(failure: FailureReaction) -> (Active<Supervisor<DiagnosticRecipient>>, ProxyBirths) {
    let source = Workshop {
        drops: Arc::new(AtomicUsize::new(0)),
    };
    let initialized = roster::new(
        |_: &Shop| submission(&[]),
        shops(),
        config(
            Recovery::permanent(source, policy(Strategy::OneForOne)),
            1,
            failure,
            deliver(),
        ),
    )
    .publish_lifecycle(EstablishedRecipient::<LifecycleInbox>::issued(Endpoint(
        901,
    )))
    .build()
    .unwrap_or_else(|_| panic!("every initial worker prepares"))
    .initialize()
    .unwrap_or_else(|_| panic!("initialization emits only proxies"));
    (initialized.behavior, initialized.actions.creates)
}

#[test]
fn an_eager_roster_starts_no_worker_in_a_proxy_that_already_stopped() {
    let (mut supervisor, births) = eager(FailureReaction::RetireMember);
    let proxies = ids(&births);
    exit_before_birth(&mut supervisor, &proxies, &[0]);
    let mut committed = supervisor
        .on(establish(births))
        .unwrap_or_else(|_| panic!("the complete proxy batch commits"));
    assert_eq!(retired_roles(&committed.sends.lifecycle), [&Shop::Gateway]);
    let issued: Vec<_> = take_operations(&mut committed)
        .iter()
        .map(Operation::creation)
        .collect();
    assert_eq!(issued, [proxies[1]]);
    let exits = diagnosed_exits(committed);
    assert_eq!(exits, [proxies[0]]);

    let (mut supervisor, births) = eager(FailureReaction::StopSupervisor);
    let proxies = ids(&births);
    exit_before_birth(&mut supervisor, &proxies, &[0]);
    let mut committed = supervisor
        .on(establish(births))
        .unwrap_or_else(|_| panic!("the complete proxy batch commits"));
    let retiring = take_operations(&mut committed);
    let exits = diagnosed_exits(committed);
    assert_eq!(exits, [proxies[0]]);
    assert_retires(&mut supervisor, retiring, &proxies[1..]);
}

#[test]
fn an_exit_of_a_proxy_that_was_never_established_is_diagnosed_once() {
    let (mut supervisor, births) = eager(FailureReaction::RetireMember);
    let proxies = ids(&births);
    exit_before_birth(&mut supervisor, &proxies, &[1]);
    let mut committed = supervisor
        .on(settle_with_one_rejection(births, 1))
        .unwrap_or_else(|_| panic!("an eager roster keeps its rejected birth"));
    assert_eq!(retired_roles(&committed.sends.lifecycle), [&Shop::Catalog]);
    assert!(matches!(committed.become_, Step::Continue));
    let started = replies(take_operations(&mut committed));
    assert!(matches!(
        started.as_slice(),
        [(proxy, DormantReply::CreatesWorker(_))] if *proxy == proxies[0]
    ));
    let diagnostics = committed.sends.diagnostics.into_requests();
    assert_eq!(diagnostics.len(), 2);
    match &diagnostics[0] {
        DiagnosticAction::Deliver {
            diagnostic: FixedDiagnostic::ProxyCreationRejected(failure),
            ..
        } => assert_eq!(failure.role(), &Shop::Catalog),
        _ => panic!("the rejected birth is diagnosed once"),
    }
    match &diagnostics[1] {
        DiagnosticAction::Deliver {
            diagnostic:
                FixedDiagnostic::UnexpectedInput {
                    input: Event::ProxyStopped(stopped),
                },
            ..
        } => assert_eq!(stopped.child, proxies[1]),
        _ => panic!("the early exit is diagnosed once"),
    }

    let (mut supervisor, births) = eager(FailureReaction::StopSupervisor);
    let proxies = ids(&births);
    exit_before_birth(&mut supervisor, &proxies, &[1]);
    let mut committed = supervisor
        .on(settle_with_one_rejection(births, 1))
        .unwrap_or_else(|_| panic!("an eager roster drains its surviving proxies"));
    assert!(committed.sends.lifecycle.is_empty());
    let retiring = take_operations(&mut committed);
    let diagnostics = committed.sends.diagnostics.into_requests();
    assert_eq!(diagnostics.len(), 2);
    assert_retires(&mut supervisor, retiring, &[proxies[0], proxies[2]]);
}

#[test]
fn a_waiting_proxy_that_stops_is_absent_from_every_later_recovery() {
    let (mut supervisor, request, proxies, _) = preparing(config(
        Recovery::permanent(InitialSource, policy(Strategy::OneForOne)),
        1,
        FailureReaction::RetireMember,
        deliver(),
    ));
    let first = prepare(&mut supervisor, request)
        .pop()
        .expect("one operation is authorized");
    let current = status(&mut supervisor);
    assert_eq!(
        current[1],
        Phase::Unavailable(UnavailablePhase::WaitingForStartup)
    );
    let issued = lose_proxy(&mut supervisor, proxies[1], &Shop::Catalog);
    assert!(issued.is_empty());

    let (gateway, authorized) = come_online(&mut supervisor, first);
    let order: Vec<_> = authorized.iter().map(Operation::creation).collect();
    assert_eq!(order, [proxies[2]]);
    let request = recover(&mut supervisor, worker_stopped(&gateway, Ok(Exit::Normal)));
    assert_eq!(roles(request.context()), [&Shop::Gateway, &Shop::Ledger]);
    assert_eq!(request.context().get(&Shop::Catalog), None);
    assert_eq!(
        peers(request.context()),
        endpoints(&[proxies[0], proxies[2]])
    );
}

/// The state of `Catalog` when its proxy stops without a request.
#[derive(Clone, Copy, Debug)]
enum Losing {
    Initial,
    Online,
    Empty,
}

/// Reach `state` with `Gateway` online, then return its member.
fn before_losing(
    state: Losing,
    failure: FailureReaction,
) -> (
    Active<Supervisor<DiagnosticRecipient>>,
    Member,
    Vec<CreationId>,
) {
    let (mut supervisor, request, proxies, _) = preparing(config(
        Recovery::transient(InitialSource, policy(Strategy::OneForOne)),
        THREE,
        failure,
        deliver(),
    ));
    let mut starting = prepare(&mut supervisor, request);
    let (gateway, _) = come_online(&mut supervisor, starting.remove(0));
    match state {
        Losing::Initial => {}
        Losing::Online | Losing::Empty => {
            let (catalog, _) = come_online(&mut supervisor, starting.remove(0));
            if matches!(state, Losing::Empty) {
                let emptied = supervisor
                    .on(worker_stopped(&catalog, Ok(Exit::Normal)))
                    .unwrap_or_else(|_| panic!("a normal stop is ineligible"));
                assert!(emptied.sends.worker_preparations.is_empty());
            }
        }
    }
    let phase = match state {
        Losing::Initial => Phase::Unavailable(UnavailablePhase::AwaitingProxy),
        Losing::Online => Phase::Ready(installed_at(proxies[1]).recipient()),
        Losing::Empty => Phase::Unavailable(UnavailablePhase::Empty),
    };
    let current = status(&mut supervisor);
    assert_eq!(current[1], phase);
    (supervisor, gateway, proxies)
}

#[test]
fn a_started_proxy_that_stops_is_retired_and_never_offered_again() {
    for state in [Losing::Initial, Losing::Online, Losing::Empty] {
        let (mut supervisor, gateway, proxies) =
            before_losing(state, FailureReaction::RetireMember);
        let issued = lose_proxy(&mut supervisor, proxies[1], &Shop::Catalog);
        assert!(issued.is_empty(), "{state:?}");
        let current = status(&mut supervisor);
        assert_eq!(current[1], Phase::Unavailable(UnavailablePhase::Retired));
        let queried = capability(&mut supervisor, Shop::Catalog);
        assert!(matches!(
            queried,
            CapabilityResult::Unavailable {
                phase: UnavailablePhase::Retired,
                ..
            }
        ));

        let request = recover(
            &mut supervisor,
            worker_stopped(&gateway, Err(Crash::Failed)),
        );
        assert_eq!(roles(request.context()), [&Shop::Gateway, &Shop::Ledger]);

        let retiring = operations(shutdown(&mut supervisor));
        let order: Vec<_> = retiring.iter().map(Operation::creation).collect();
        assert_eq!(order, [proxies[0], proxies[2]], "{state:?}");
    }
}

#[test]
fn a_started_proxy_that_stops_may_stop_the_supervisor() {
    for state in [Losing::Initial, Losing::Online, Losing::Empty] {
        let (mut supervisor, _, proxies) = before_losing(state, FailureReaction::StopSupervisor);
        let mut lost = supervisor
            .on(proxy_exit(proxies[1]))
            .unwrap_or_else(|_| panic!("the unrequested exit is accepted"));
        assert!(lost.sends.lifecycle.is_empty());
        assert!(matches!(lost.become_, Step::Continue));
        let order: Vec<_> = take_operations(&mut lost)
            .iter()
            .map(Operation::creation)
            .collect();
        assert_eq!(order, [proxies[0], proxies[2]], "{state:?}");
        let exits = diagnosed_exits(lost);
        assert_eq!(exits, [proxies[1]]);
        let current = status(&mut supervisor);
        assert_eq!(current, retired_among(&[1], UnavailablePhase::Stopping));
    }
}

#[test]
fn a_started_proxy_that_stops_terminates_a_supervisor_without_a_route() {
    let (mut supervisor, request, proxies, _) = preparing(config(
        Recovery::temporary(),
        THREE,
        FailureReaction::RetireMember,
        DiagnosticDisposition::terminate(),
    ));
    let initial = prepare(&mut supervisor, request);
    let members = online(&mut supervisor, initial);
    assert_eq!(members.len(), THREE);
    let exit = proxy_exit(proxies[1]);
    let stopped = supervisor
        .on(exit)
        .unwrap_or_else(|_| panic!("the unrequested exit is diagnosed"));
    assert!(stopped.sends.proxy_operations.is_empty());
    assert!(stopped.sends.lifecycle.is_empty());
    let Event::ProxyStopped(returned) = unexpected(terminal(stopped)) else {
        panic!("the diagnostic keeps the complete exit")
    };
    assert_eq!(returned, exit);
}

/// Bring every role online, then stop the worker of `trigger`.
fn recovering(
    trigger: usize,
    strategy: Strategy,
    delay: RestartRelease,
    failure: FailureReaction,
) -> (
    Active<Supervisor<DiagnosticRecipient>>,
    Request,
    Vec<Member>,
    Vec<CreationId>,
) {
    let (mut supervisor, request, proxies, _) = preparing(config(
        Recovery::permanent(
            InitialSource,
            RecoveryPolicy {
                delay,
                ..policy(strategy)
            },
        ),
        THREE,
        failure,
        deliver(),
    ));
    let initial = prepare(&mut supervisor, request);
    let members = online(&mut supervisor, initial);
    let request = recover(
        &mut supervisor,
        worker_stopped(&members[trigger], Ok(Exit::Normal)),
    );
    (supervisor, request, members, proxies)
}

#[test]
fn a_recovery_that_loses_a_proxy_while_preparing_returns_every_worker() {
    for lost in 0..THREE {
        let (mut supervisor, request, _, proxies) = recovering(
            1,
            Strategy::OneForAll,
            RestartRelease::immediate(),
            FailureReaction::RetireMember,
        );
        let starting = start(&mut supervisor, request);
        let issued = lose_proxy(&mut supervisor, proxies[lost], SHOPS[lost]);
        assert!(issued.is_empty());
        let current = status(&mut supervisor);
        assert_eq!(
            current,
            retired_among(&[lost], UnavailablePhase::Recovering)
        );

        let (prepared, counts) = prepare_counted(starting, None);
        let mut refused = supervisor
            .on(prepared)
            .unwrap_or_else(|_| panic!("the exact preparation is accepted"));
        assert!(refused.sends.restart_schedules.is_empty());
        // The trigger is retired as well, unless its proxy is the lost one.
        let retiring: Vec<_> = take_operations(&mut refused)
            .iter()
            .map(Operation::creation)
            .collect();
        let expected: Vec<_> = (lost != 1).then_some(proxies[1]).into_iter().collect();
        assert_eq!(retiring, expected);
        let diagnostic = delivered(refused);
        assert_stopped_proxies(&diagnostic, &Shop::Catalog, &SHOPS);
        assert_exact_workers(diagnostic, &counts, &[0, 1, 2]);

        let current = status(&mut supervisor);
        for (position, phase) in current.into_iter().enumerate() {
            let expected = match position {
                retired if retired == lost => Phase::Unavailable(UnavailablePhase::Retired),
                1 => Phase::Unavailable(UnavailablePhase::Stopping),
                live => Phase::Ready(installed_at(proxies[live]).recipient()),
            };
            assert_eq!(phase, expected, "{lost} at {position}");
        }
    }
}

#[test]
fn every_failed_source_result_survives_the_loss_of_the_recovering_proxy() {
    for source in SOURCE_FAILURES {
        let (mut supervisor, request, members, proxies) = recovering(
            1,
            Strategy::OneForAll,
            RestartRelease::immediate(),
            FailureReaction::RetireMember,
        );
        let issued = lose_proxy(&mut supervisor, proxies[1], &Shop::Catalog);
        assert!(issued.is_empty());
        let failed = settle_source(&mut supervisor, request, source);
        assert!(failed.sends.proxy_operations.is_empty(), "{source:?}");
        let FixedDiagnostic::WorkerPreparationFailed(failure) = delivered(failed) else {
            panic!("the failed preparation is reported")
        };
        assert_eq!(failure.role(), &Shop::Catalog);
        let kept: Vec<_> = failure.prepared().map(|(role, _)| role).collect();
        assert_eq!(kept, prepared_before(source));
        let current = status(&mut supervisor);
        assert_eq!(
            current,
            [
                Phase::Ready(installed_at(proxies[0]).recipient()),
                Phase::Unavailable(UnavailablePhase::Retired),
                Phase::Ready(installed_at(proxies[2]).recipient()),
            ]
        );
        assert_eq!(members.len(), THREE);
    }
}

#[test]
fn a_recovery_that_loses_its_only_role_returns_the_source_for_the_next_one() {
    let (mut supervisor, request, members, proxies) = recovering(
        0,
        Strategy::OneForOne,
        RestartRelease::immediate(),
        FailureReaction::RetireMember,
    );
    let issued = lose_proxy(&mut supervisor, proxies[0], &Shop::Gateway);
    assert!(issued.is_empty());
    let issued = prepare_without(&mut supervisor, request, &[&Shop::Gateway]);
    assert!(issued.is_empty());
    let request = recover(
        &mut supervisor,
        worker_stopped(&members[2], Ok(Exit::Normal)),
    );
    assert_eq!(roles(request.context()), [&Shop::Catalog, &Shop::Ledger]);
}

#[test]
fn an_admitted_recovery_continues_with_its_remaining_roles() {
    for lost in 0..THREE {
        let (mut supervisor, request, _, proxies) = recovering(
            1,
            Strategy::OneForAll,
            RestartRelease::immediate(),
            FailureReaction::RetireMember,
        );
        let replacing = prepare(&mut supervisor, request);
        assert_eq!(replacing.len(), THREE);
        let issued = lose_proxy(&mut supervisor, proxies[lost], SHOPS[lost]);
        assert!(issued.is_empty());
        let current = status(&mut supervisor);
        assert_eq!(
            current,
            retired_among(&[lost], UnavailablePhase::Recovering)
        );

        let stopping = shutdown(&mut supervisor);
        assert!(matches!(stopping.become_, Step::Continue));
        let order: Vec<_> = operations(stopping)
            .iter()
            .map(Operation::creation)
            .collect();
        assert_eq!(order, survivors(&proxies, &[lost]));
    }
}

/// Admit a delayed recovery and return its one schedule request.
fn admitted_with_delay(
    trigger: usize,
    strategy: Strategy,
    failure: FailureReaction,
) -> (
    Active<Supervisor<DiagnosticRecipient>>,
    ScheduleAfter,
    Vec<CreationId>,
) {
    let delay = Duration::from_secs(3);
    let release = RestartRelease::exponential(delay, delay).expect("the delay is ordered");
    let (mut supervisor, request, _, proxies) = recovering(trigger, strategy, release, failure);
    let starting = start(&mut supervisor, request);
    let (prepared, _) = prepare_all(starting);
    let admitted = supervisor
        .on(prepared)
        .unwrap_or_else(|_| panic!("the recovery is admitted"));
    assert!(admitted.sends.proxy_operations.is_empty());
    let [schedule]: [ScheduleAfter; 1] = admitted
        .sends
        .restart_schedules
        .into_items()
        .into_iter()
        .collect::<Vec<_>>()
        .try_into()
        .unwrap_or_else(|_| panic!("one restart is scheduled"));
    (supervisor, schedule, proxies)
}

#[test]
fn a_refused_schedule_retires_the_trigger_only_while_its_proxy_lives() {
    for lost in 0..THREE {
        let (mut supervisor, schedule, proxies) =
            admitted_with_delay(1, Strategy::OneForAll, FailureReaction::RetireMember);
        let issued = lose_proxy(&mut supervisor, proxies[lost], SHOPS[lost]);
        assert!(issued.is_empty());
        let mut refused = supervisor
            .transition(Event::RestartScheduleSettled(SettledItem::Attempted(
                ItemSettlement::Rejected {
                    item: schedule,
                    reason: ScheduleAfterRejection::DeadlineOverflow,
                },
            )))
            .unwrap_or_else(|_| panic!("the exact refusal settles"));
        let retiring: Vec<_> = take_operations(&mut refused)
            .iter()
            .map(Operation::creation)
            .collect();
        let expected: Vec<_> = (lost != 1).then_some(proxies[1]).into_iter().collect();
        assert_eq!(retiring, expected);
        let FixedDiagnostic::RestartScheduleFailed(failure) = delivered(refused) else {
            panic!("the refused schedule is reported")
        };
        assert_eq!(failure.role(), &Shop::Catalog);
        assert_eq!(failure.request(), schedule);
        let current = status(&mut supervisor);
        assert_eq!(current[lost], Phase::Unavailable(UnavailablePhase::Retired));
        for live in [0, 2] {
            if live != lost {
                let proxy = installed_at(proxies[live]).recipient();
                assert_eq!(current[live], Phase::Ready(proxy));
            }
        }
    }
}

/// Every way Bombay can return one restart schedule.
fn schedule_results(schedule: ScheduleAfter) -> [ActionItemResult<ScheduleAfter>; 4] {
    [
        accepted_schedule(schedule),
        SettledItem::Attempted(ItemSettlement::Rejected {
            item: schedule,
            reason: ScheduleAfterRejection::DeadlineOverflow,
        }),
        SettledItem::Attempted(ItemSettlement::Corrupt {
            item: schedule,
            fault: InterpreterFault::CorruptTraversal,
        }),
        SettledItem::Unattempted(schedule),
    ]
}

fn accepted_schedule(schedule: ScheduleAfter) -> ActionItemResult<ScheduleAfter> {
    SettledItem::Attempted(ItemSettlement::Accepted(TimerScheduled {
        id: schedule.id,
        generation: schedule.generation,
    }))
}

/// Admit a delayed recovery of `Ledger`, then lose its only participant.
fn emptied_schedule() -> (
    Active<Supervisor<DiagnosticRecipient>>,
    ScheduleAfter,
    Vec<CreationId>,
) {
    let (mut supervisor, schedule, proxies) =
        admitted_with_delay(2, Strategy::OneForOne, FailureReaction::RetireMember);
    let issued = lose_proxy(&mut supervisor, proxies[2], &Shop::Ledger);
    assert!(issued.is_empty());
    (supervisor, schedule, proxies)
}

#[test]
fn shutdown_joins_the_schedule_of_a_recovery_that_lost_its_last_role() {
    for result in 0..4 {
        let (mut supervisor, schedule, proxies) = emptied_schedule();
        let stopping = shutdown(&mut supervisor);
        assert!(matches!(stopping.become_, Step::Continue));
        let retiring = operations(stopping);
        let order: Vec<_> = retiring.iter().map(Operation::creation).collect();
        assert_eq!(order, proxies[..2]);
        for operation in retiring {
            let retired = retire(&mut supervisor, operation);
            assert_quiet(&retired);
        }
        let [accepted, rejected, corrupt, unattempted] = schedule_results(schedule);
        let settlement = match result {
            0 => accepted,
            1 => rejected,
            2 => corrupt,
            _ => unattempted,
        };
        let settled = supervisor
            .transition(Event::RestartScheduleSettled(settlement))
            .unwrap_or_else(|_| panic!("the cancelled schedule settles"));
        assert!(settled.sends.diagnostics.is_empty(), "{result}");
        assert!(matches!(settled.become_, Step::Stop(_)), "{result}");
    }
}

#[test]
fn an_accepted_schedule_outlives_its_last_role_until_the_timer_elapses() {
    let elapse = |supervisor: &mut Active<Supervisor<DiagnosticRecipient>>,
                  schedule: ScheduleAfter| {
        supervisor
            .transition(Event::RestartElapsed(TimerElapsed {
                id: schedule.id,
                generation: schedule.generation,
            }))
            .unwrap_or_else(|_| panic!("a timer input is never fatal"))
    };
    let (mut supervisor, schedule, proxies) = emptied_schedule();
    let accepted = supervisor
        .transition(Event::RestartScheduleSettled(accepted_schedule(schedule)))
        .unwrap_or_else(|_| panic!("the exact schedule settles"));
    assert_quiet(&accepted);
    let elapsed = elapse(&mut supervisor, schedule);
    assert_quiet(&elapsed);
    let repeated = elapse(&mut supervisor, schedule);
    let Event::RestartElapsed(returned) = unexpected(delivered(repeated)) else {
        panic!("a second elapse belongs to no recovery")
    };
    assert_eq!(returned.id, schedule.id);
    let retiring = operations(shutdown(&mut supervisor));
    assert_retires(&mut supervisor, retiring, &proxies[..2]);

    // An armed timer issues no work, so shutdown does not wait for it.
    let (mut supervisor, schedule, proxies) = emptied_schedule();
    let accepted = supervisor
        .transition(Event::RestartScheduleSettled(accepted_schedule(schedule)))
        .unwrap_or_else(|_| panic!("the exact schedule settles"));
    assert_quiet(&accepted);
    let retiring = operations(shutdown(&mut supervisor));
    assert_retires(&mut supervisor, retiring, &proxies[..2]);
}

#[test]
fn an_unarmed_schedule_ends_the_recovery_that_lost_its_last_role() {
    let (_, schedule, _) = emptied_schedule();
    for position in 1..schedule_results(schedule).len() {
        let (mut supervisor, schedule, proxies) = emptied_schedule();
        let settle = |supervisor: &mut Active<Supervisor<DiagnosticRecipient>>| {
            let result = Vec::from(schedule_results(schedule)).swap_remove(position);
            supervisor
                .transition(Event::RestartScheduleSettled(result))
                .unwrap_or_else(|_| panic!("a schedule result is never fatal"))
        };
        let settled = settle(&mut supervisor);
        assert_quiet(&settled);
        let repeated = settle(&mut supervisor);
        let input = unexpected(delivered(repeated));
        assert!(matches!(input, Event::RestartScheduleSettled(_)));
        let retiring = operations(shutdown(&mut supervisor));
        assert_retires(&mut supervisor, retiring, &proxies[..2]);
    }
}

#[test]
fn a_supervisor_that_stops_with_a_scheduled_recovery_joins_its_settlement() {
    let (mut supervisor, schedule, proxies) =
        admitted_with_delay(2, Strategy::OneForOne, FailureReaction::StopSupervisor);
    let mut lost = supervisor
        .on(proxy_exit(proxies[2]))
        .unwrap_or_else(|_| panic!("the unrequested exit is accepted"));
    assert!(matches!(lost.become_, Step::Continue));
    let retiring = take_operations(&mut lost);
    let exits = diagnosed_exits(lost);
    assert_eq!(exits, [proxies[2]]);
    let order: Vec<_> = retiring.iter().map(Operation::creation).collect();
    assert_eq!(order, proxies[..2]);
    for operation in retiring {
        let retired = retire(&mut supervisor, operation);
        assert_quiet(&retired);
    }
    let settled = supervisor
        .transition(Event::RestartScheduleSettled(SettledItem::Unattempted(
            schedule,
        )))
        .unwrap_or_else(|_| panic!("the cancelled schedule settles"));
    assert!(settled.sends.diagnostics.is_empty());
    assert!(matches!(settled.become_, Step::Stop(_)));
}

#[test]
fn only_the_exact_late_input_settles_a_retired_role() {
    let one_operation = || {
        let (mut supervisor, request, proxies, _) = preparing(config(
            Recovery::temporary(),
            1,
            FailureReaction::RetireMember,
            deliver(),
        ));
        let operation = prepare(&mut supervisor, request)
            .pop()
            .expect("one operation is authorized");
        (supervisor, operation, proxies)
    };
    let (_, foreign, _) = one_operation();
    let (mut supervisor, operation, proxies) = one_operation();
    let issued: Vec<_> = lose_proxy(&mut supervisor, proxies[0], &Shop::Gateway)
        .iter()
        .map(Operation::creation)
        .collect();
    assert_eq!(issued, [proxies[1]]);
    let returned = supervisor
        .on(refuse_proxy_operation(foreign))
        .unwrap_or_else(|_| panic!("the foreign settlement is diagnosed"));
    let Event::ProxyInputSettled(SettledItem::Attempted(ItemSettlement::Rejected { item, .. })) =
        unexpected(delivered(returned))
    else {
        panic!("the complete settlement returns")
    };
    assert_eq!(item.creation(), proxies[0]);
    let settled = supervisor
        .on(refuse_proxy_operation(operation))
        .unwrap_or_else(|_| panic!("the exact settlement is accepted"));
    assert_quiet(&settled);
}

/// The proxy input that is still unsettled when `Ledger` loses its proxy.
#[derive(Clone, Copy, Debug)]
enum Outstanding {
    Initial,
    Replacement,
}

type InputResult = ProxyInputResult<Here, ShopWorker>;

fn accept_input(operation: Operation) -> InputResult {
    let endpoint = installed_at(operation.creation());
    let (_, _control, receipt) = admit_proxy_operation(operation, endpoint);
    SettledItem::Attempted(ItemSettlement::Accepted(receipt))
}

/// Whether Bombay accepted or refused the outstanding input.
const INPUT_RESULTS: [fn(Operation) -> InputResult; 2] = [accept_input, refuse_proxy_operation];

/// Bring `Gateway` and `Catalog` online while `Ledger` awaits one proxy input.
///
/// Also returns the report its proxy owes for that input.
fn outstanding(
    work: Outstanding,
    failure: FailureReaction,
) -> (
    Active<Supervisor<DiagnosticRecipient>>,
    Operation,
    ChildReport<Outcome>,
    Vec<CreationId>,
) {
    let (mut supervisor, request, proxies, _) = preparing(config(
        Recovery::permanent(InitialSource, policy(Strategy::OneForOne)),
        THREE,
        failure,
        deliver(),
    ));
    let mut initial = prepare(&mut supervisor, request);
    let ledger = initial.pop().expect("Ledger is starting");
    let members = online(&mut supervisor, initial);
    assert_eq!(members.len(), 2);
    let worker = ShopWorker {
        peers: Vec::new(),
        drops: None,
    };
    let (operation, outcome) = match work {
        Outstanding::Initial => (
            ledger,
            Outcome::Initial {
                outcome: InitialWorkerOutcome::WorkerAttemptsExhausted { worker },
            },
        ),
        Outstanding::Replacement => {
            let (member, _) = come_online(&mut supervisor, ledger);
            let request = recover(&mut supervisor, worker_stopped(&member, Ok(Exit::Normal)));
            let replacement = prepare(&mut supervisor, request)
                .pop()
                .expect("the replacement is authorized");
            (
                replacement,
                Outcome::Replacement {
                    outcome: ReplacementOutcome::CancelledBeforeBirth {
                        replaces: member.worker,
                        worker,
                    },
                },
            )
        }
    };
    let report = ChildReport::new(operation.creation(), outcome, Instant::now());
    assert_eq!(report.child, proxies[2]);
    (supervisor, operation, report, proxies)
}

#[test]
fn shutdown_waits_for_the_outstanding_input_of_a_lost_proxy() {
    for work in [Outstanding::Initial, Outstanding::Replacement] {
        for failure in [
            FailureReaction::RetireMember,
            FailureReaction::StopSupervisor,
        ] {
            for settle in INPUT_RESULTS {
                let (mut supervisor, operation, _, proxies) = outstanding(work, failure);
                let mut stopping = match failure {
                    FailureReaction::RetireMember => {
                        let issued = lose_proxy(&mut supervisor, proxies[2], &Shop::Ledger);
                        assert!(issued.is_empty());
                        shutdown(&mut supervisor)
                    }
                    FailureReaction::StopSupervisor => supervisor
                        .on(proxy_exit(proxies[2]))
                        .unwrap_or_else(|_| panic!("the unrequested exit is accepted")),
                };
                assert!(matches!(stopping.become_, Step::Continue));
                let retiring = take_operations(&mut stopping);
                let order: Vec<_> = retiring.iter().map(Operation::creation).collect();
                assert_eq!(order, proxies[..2]);
                for operation in retiring {
                    let retired = retire(&mut supervisor, operation);
                    assert_quiet(&retired);
                }
                let settled = supervisor
                    .on(settle(operation))
                    .unwrap_or_else(|_| panic!("the exact input settles"));
                assert!(settled.sends.diagnostics.is_empty(), "{work:?} {failure:?}");
                assert!(
                    matches!(settled.become_, Step::Stop(_)),
                    "{work:?} {failure:?}"
                );
            }
        }
    }
}

#[test]
fn a_lost_proxy_settles_its_outstanding_input_before_shutdown() {
    for work in [Outstanding::Initial, Outstanding::Replacement] {
        for settle in INPUT_RESULTS {
            let (mut supervisor, operation, _, proxies) =
                outstanding(work, FailureReaction::RetireMember);
            let issued = lose_proxy(&mut supervisor, proxies[2], &Shop::Ledger);
            assert!(issued.is_empty());
            let settled = supervisor
                .on(settle(operation))
                .unwrap_or_else(|_| panic!("the exact input settles"));
            assert_quiet(&settled);
            let current = status(&mut supervisor);
            assert_eq!(current[2], Phase::Unavailable(UnavailablePhase::Retired));

            let retiring = operations(shutdown(&mut supervisor));
            assert_retires(&mut supervisor, retiring, &proxies[..2]);
        }
    }
}

/// When the report of an orderly stopped proxy arrives.
#[derive(Clone, Copy, Debug)]
enum ReportArrival {
    BeforeSettlement,
    AfterSettlement,
    DuringShutdown,
}

#[test]
fn an_orderly_proxy_exit_still_owes_its_report() {
    for work in [Outstanding::Initial, Outstanding::Replacement] {
        for arrival in [
            ReportArrival::BeforeSettlement,
            ReportArrival::AfterSettlement,
            ReportArrival::DuringShutdown,
        ] {
            let (mut supervisor, operation, report, proxies) =
                outstanding(work, FailureReaction::RetireMember);
            let exit = ChildStopped::new(proxies[2], Ok(Exit::Normal), Instant::now());
            let issued = lose_with_exit(&mut supervisor, exit, &Shop::Ledger);
            assert!(issued.is_empty());
            let deliver_report = |supervisor: &mut Active<Supervisor<DiagnosticRecipient>>,
                                  report: ChildReport<Outcome>| {
                supervisor
                    .on(report)
                    .unwrap_or_else(|_| panic!("the exact report is accepted"))
            };
            let settle_input = |supervisor: &mut Active<Supervisor<DiagnosticRecipient>>| {
                let settled = supervisor
                    .on(accept_input(operation))
                    .unwrap_or_else(|_| panic!("the exact input settles"));
                assert_quiet(&settled);
            };
            match arrival {
                ReportArrival::BeforeSettlement => {
                    let reported = deliver_report(&mut supervisor, report);
                    assert_quiet(&reported);
                    settle_input(&mut supervisor);
                }
                ReportArrival::AfterSettlement => {
                    settle_input(&mut supervisor);
                    let reported = deliver_report(&mut supervisor, report);
                    assert_quiet(&reported);
                }
                ReportArrival::DuringShutdown => {
                    settle_input(&mut supervisor);
                    for operation in operations(shutdown(&mut supervisor)) {
                        let retired = retire(&mut supervisor, operation);
                        assert_quiet(&retired);
                    }
                    let reported = deliver_report(&mut supervisor, report);
                    assert!(reported.sends.diagnostics.is_empty(), "{work:?}");
                    assert!(matches!(reported.become_, Step::Stop(_)), "{work:?}");
                    continue;
                }
            }
            let retiring = operations(shutdown(&mut supervisor));
            assert_retires(&mut supervisor, retiring, &proxies[..2]);
        }
    }
}

#[test]
fn a_report_that_a_retired_role_does_not_owe_returns_whole() {
    let (mut supervisor, _, report, proxies) =
        outstanding(Outstanding::Initial, FailureReaction::RetireMember);
    // `Catalog` retires first and owes nothing, so only `Ledger` may accept.
    for lost in [1, 2] {
        let issued = lose_proxy(&mut supervisor, proxies[lost], SHOPS[lost]);
        assert!(issued.is_empty());
    }
    let reported = supervisor
        .on(report)
        .unwrap_or_else(|_| panic!("the exact report is accepted"));
    assert_quiet(&reported);
    // Another role is live, and the retired role already received its report.
    for child in [proxies[0], proxies[2]] {
        let foreign = ChildReport::new(
            child,
            Outcome::Initial {
                outcome: InitialWorkerOutcome::WorkerAttemptsExhausted {
                    worker: ShopWorker {
                        peers: Vec::new(),
                        drops: None,
                    },
                },
            },
            Instant::now(),
        );
        let returned = supervisor
            .on(foreign)
            .unwrap_or_else(|_| panic!("the foreign report is diagnosed"));
        let Event::ProxyReported(report) = unexpected(delivered(returned)) else {
            panic!("the complete report returns")
        };
        assert_eq!(report.child, child);
    }
}

#[cfg(feature = "serde")]
#[test]
fn a_recovery_strategy_round_trips_through_json() {
    for (strategy, json) in [
        (Strategy::OneForOne, "\"OneForOne\""),
        (Strategy::OneForAll, "\"OneForAll\""),
        (Strategy::RestForOne, "\"RestForOne\""),
    ] {
        let encoded = serde_json::to_string(&strategy).expect("a strategy encodes");
        assert_eq!(encoded, json);
        let decoded: Strategy = serde_json::from_str(&encoded).expect("a strategy decodes");
        assert_eq!(decoded, strategy);
    }
    let unknown = serde_json::from_str::<Strategy>("\"OneForNone\"");
    assert!(unknown.is_err());
}
