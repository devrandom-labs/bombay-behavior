#![allow(
    clippy::needless_pass_by_value,
    clippy::no_effect_underscore_binding,
    clippy::unnecessary_wraps,
    clippy::unused_self,
    reason = "fixture methods intentionally match the fallible behavior macro contract"
)]

use core::future::{Future, poll_fn};
use core::pin::pin;
use core::task::Poll;
use std::time::Duration;

use behavior::{
    Acted, ActionItem, Actions, Become, Behavior, BehaviorBase, Births, CreateChild, CreationKind,
    CreationSequence, Creations, Delivery, EventLayer, Here, InjectEvent, Inside, InterpretItem,
    InterpretSends, Interpretation, InterpretationProgress, InterpreterRequests, ItemSettlement,
    LogicalDeliveryProtocols, MailAddr, Never, NoBirthProtocols, NoBirths, Recipient,
    RetirementBirths, SendEffects, Step, User, UserEvent,
};
use behavior_actors::{
    Activate, Crash, Exit, Machine, Move, ObserveChild, OwnedScheduleAt, OwnedTimerElapsed,
    OwnedTimerScheduled, PeerStopped, ShutdownEvent, ShutdownRequested, StashRoute, TimerElapsed,
    TimerGeneration, Watch, stop_on_abnormal_death,
};
use std::time::Instant;

macro_rules! assert_no_vec_effects {
    ($actions:expr, $become:pat_param) => {{
        let actions = &$actions;
        assert!(actions.sends.is_empty());
        assert!(actions.creates.is_empty());
        assert!(matches!(&actions.become_, $become));
    }};
}

struct Quiet;

struct BehaviorSends {
    deliveries: Vec<Delivery<Quiet>>,
    markers: Vec<u8>,
}

#[derive(Debug, PartialEq, Eq)]
struct Rejected(u64);

struct DelegatingCounter {
    transitions: usize,
    creations: CreationSequence,
}

#[behavior::behavior(addr = MailAddr, message = u64, sends = Vec<Delivery<Quiet>>, births = Births<Quiet>, creation_settlements = retain_for_retirement, error = Rejected)]
impl DelegatingCounter {
    fn receive(
        &mut self,
        from: MailAddr,
        message: u64,
    ) -> Acted<MailAddr, Never, Vec<Delivery<Quiet>>, RetirementBirths<Quiet>, Rejected> {
        self.transitions += 1;
        if message == 0 {
            return Err(Rejected(message));
        }
        let creation = self.creations.issue().ok_or(Rejected(message))?;
        Ok(Actions::new(
            vec![Delivery::new(Recipient::global(from), message)],
            Creations::one(CreateChild::birth(creation, Quiet)),
            Step::Stop(behavior::Stopped),
        ))
    }
}

struct ExplicitInitialization {
    received: Vec<u64>,
    creations: CreationSequence,
}

#[behavior::behavior(addr = MailAddr, message = u64, sends = BehaviorSends, births = Births<Quiet>, creation_settlements = retain_for_retirement, error = Never)]
impl ExplicitInitialization {
    fn init(&mut self) -> Acted<MailAddr, Never, BehaviorSends, RetirementBirths<Quiet>, Never> {
        self.received.push(1);
        let mut sends = BehaviorSends::empty();
        sends.markers.push(7);
        let creation = self.creations.issue().expect("fixture has one creation ID");
        Ok(Actions::new(
            sends,
            Creations::one(CreateChild::birth(creation, Quiet)),
            Step::Continue,
        ))
    }

    fn receive(
        &mut self,
        _from: MailAddr,
        message: u64,
    ) -> Acted<MailAddr, Never, BehaviorSends, RetirementBirths<Quiet>, Never> {
        self.received.push(message);
        Ok(Actions::new(
            BehaviorSends {
                deliveries: vec![Delivery::new(Recipient::global(MailAddr(9)), message)],
                markers: Vec::new(),
            },
            Creations::empty(),
            Step::Stop(behavior::Stopped),
        ))
    }
}

struct InitializationCounter(u8);

#[behavior::behavior(addr = MailAddr, message = u8, sends = Vec<Delivery<U8Sink>>, error = Never)]
impl InitializationCounter {
    fn init(&mut self) -> Acted<MailAddr, Never, Vec<Delivery<U8Sink>>, NoBirths, Never> {
        self.0 += 1;
        Ok(Actions::new(
            vec![Delivery::new(Recipient::global(MailAddr(4)), self.0)],
            Creations::empty(),
            Step::Continue,
        ))
    }

    fn receive(
        &mut self,
        _from: MailAddr,
        message: u8,
    ) -> Acted<MailAddr, Never, Vec<Delivery<U8Sink>>, NoBirths, Never> {
        self.0 += message;
        Ok(Actions::cont())
    }
}

impl SendEffects for BehaviorSends {
    fn empty() -> Self {
        Self {
            deliveries: Vec::new(),
            markers: Vec::new(),
        }
    }

    fn append(&mut self, mut other: Self) {
        self.deliveries.append(&mut other.deliveries);
        self.markers.append(&mut other.markers);
    }
}

impl LogicalDeliveryProtocols for BehaviorSends {
    type Protocols = behavior::BirthProtocol<Quiet, NoBirthProtocols>;
}

impl<Event> behavior::SendsFor<Event> for BehaviorSends {}

struct U8Sink;

impl behavior::Protocol for U8Sink {
    type Addr = MailAddr;
    type Msg = u8;
}

impl Behavior for U8Sink {
    type Protocol = Self;
    type Event = User<MailAddr, u8>;
    type Sends = Vec<Never>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn init(&mut self, _: behavior::InitializationTurn) -> behavior::BehaviorActed<Self> {
        Ok(Actions::cont())
    }

    fn transition(
        &mut self,
        _: behavior::ActiveTurn,
        _: Self::Event,
    ) -> behavior::BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

fn requires_no_births<B: Behavior<Birth = NoBirths>>(_behavior: &B) {}

#[test]
fn deliveries_and_interpreter_requests_have_disjoint_static_dispatch() {
    trait RouteSends<A: behavior::Address> {}

    impl<P> RouteSends<MailAddr> for Vec<Delivery<P>> where P: behavior::Protocol<Addr = MailAddr> {}
    impl<P> RouteSends<MailAddr> for InterpreterRequests<ObserveChild<P, behavior::ChildHead>> where
        P: behavior::Protocol<Addr = MailAddr>
    {
    }

    fn requires_route_sends<A: behavior::Address, S: RouteSends<A>>() {}

    requires_route_sends::<MailAddr, Vec<Delivery<Quiet>>>();
    requires_route_sends::<MailAddr, InterpreterRequests<ObserveChild<U8Sink, behavior::ChildHead>>>(
    );
}

fn requires_retirement_births<B, C>(_behavior: &B)
where
    B: Behavior<Birth = RetirementBirths<C>>,
{
}

#[behavior::behavior(addr = MailAddr, message = u64, sends = Vec<Never>, error = Never)]
impl Quiet {
    fn receive(
        &mut self,
        _from: MailAddr,
        _message: u64,
    ) -> Acted<MailAddr, Never, Vec<Never>, NoBirths, Never> {
        Ok(Actions::cont())
    }
}

struct ShutdownParent(CreationSequence);

#[behavior::behavior(addr = MailAddr, message = u64, sends = Vec<Delivery<Quiet>>, births = Births<Quiet>, creation_settlements = retain_for_retirement, error = Never)]
impl ShutdownParent {
    fn receive(
        &mut self,
        _from: MailAddr,
        _message: u64,
    ) -> Acted<MailAddr, Never, Vec<Delivery<Quiet>>, RetirementBirths<Quiet>, Never> {
        let creation = self.0.issue().expect("fixture has one creation ID");
        Ok(Actions::create(Creations::one(CreateChild::birth(
            creation, Quiet,
        ))))
    }
}

fn finalize_parent(
    behavior: &mut ShutdownParent,
    _request: ShutdownRequested,
) -> Actions<MailAddr, Never, Vec<Delivery<Quiet>>, RetirementBirths<Quiet>> {
    let creation = behavior
        .0
        .issue()
        .expect("fixture has one final creation ID");
    Actions {
        sends: vec![Delivery::new(Recipient::global(MailAddr(9)), 42)],
        creates: Creations::one(CreateChild::birth(creation, Quiet)),
        become_: Step::Continue,
    }
}

#[test]
fn actions_expose_the_typed_actor_transition_effects() {
    let mut actions: Actions<MailAddr, Never, Vec<Delivery<Quiet>>, NoBirths> = Actions::cont();
    actions
        .sends
        .push(Delivery::new(Recipient::global(MailAddr(9)), 42));

    assert_eq!(actions.sends[0].to.address(), MailAddr(9));
    assert_eq!(actions.sends[0].message, 42);
    assert!(actions.creates.is_empty());
    assert!(matches!(actions.become_, Step::Continue));
}

#[test]
fn active_behavior_runs_one_transition_and_preserves_actions() {
    let initialized = DelegatingCounter {
        transitions: 0,
        creations: CreationSequence::new(),
    }
    .initialize()
    .unwrap();
    let mut behavior = initialized.behavior;
    let actions = behavior.transition(User::new(MailAddr(7), 11)).unwrap();

    assert_eq!(behavior.base().transitions, 1);
    assert_eq!(actions.sends.len(), 1);
    assert_eq!(actions.sends[0].to.address(), MailAddr(7));
    assert_eq!(actions.sends[0].message, 11);
    assert_eq!(actions.creates.len(), 1);
    let creation_kind = actions.creates.iter().next().unwrap().kind();
    assert_eq!(creation_kind, CreationKind::Birth);
    assert!(matches!(actions.become_, Step::Stop(behavior::Stopped)));

    let rejected = behavior.transition(User::new(MailAddr(7), 0));
    assert!(matches!(rejected, Err(Rejected(0))));
    assert_eq!(behavior.base().transitions, 2);
}

#[test]
fn direct_behavior_preserves_explicit_initialization_and_transition_actions() {
    let behavior = ExplicitInitialization {
        received: Vec::new(),
        creations: CreationSequence::new(),
    };

    let initialized = behavior.initialize().unwrap();
    let initial = initialized.actions;
    let mut behavior = initialized.behavior;
    assert_eq!(initial.sends.markers, [7]);
    assert_eq!(initial.creates.len(), 1);
    assert!(matches!(initial.become_, Step::Continue));

    let transitioned = behavior.receive(MailAddr(3), 5).unwrap();
    assert_eq!(transitioned.sends.deliveries[0].message, 5);
    assert!(transitioned.creates.is_empty());
    assert!(matches!(
        transitioned.become_,
        Step::Stop(behavior::Stopped)
    ));
    assert_eq!(behavior.base().received, [1, 5]);
}

#[test]
fn custom_send_product_owner_projects_delivery_without_classifying_custom_markers() {
    type Actual = <ExplicitInitialization as behavior::LogicalHostRequirements>::LogicalHosts;
    type Expected = behavior::BirthProtocol<Quiet, NoBirthProtocols>;

    trait Same<T> {}
    impl<T> Same<T> for T {}
    fn exact<T: Same<Expected>, Expected>() {}

    exact::<Actual, Expected>();
}

#[tokio::test]
async fn direct_behavior_composes_with_existing_wrappers_and_init_order() {
    type InitializationEvent = ShutdownEvent<EventLayer<OwnedTimerElapsed, User<MailAddr, u8>>>;

    #[derive(PartialEq, Eq)]
    enum AcceptedInitializationRequest {
        Message(Delivery<U8Sink>),
        AbsoluteTimer(OwnedScheduleAt),
    }

    struct InitializationInterpreter {
        accepted: Vec<AcceptedInitializationRequest>,
    }

    impl InterpretItem<Delivery<U8Sink>, InitializationEvent, Inside<Inside<Here>>>
        for InitializationInterpreter
    {
        fn interpret_item<'a>(
            &'a mut self,
            input: &'a mut Option<Delivery<U8Sink>>,
            received: &'a mut Option<<Delivery<U8Sink> as ActionItem>::Reply>,
        ) -> impl Future<Output = ()> + Send + 'a
        where
            Delivery<U8Sink>: 'a,
        {
            async move {
                if received.is_some() {
                    return;
                }
                let Some(request) = input.take() else {
                    return;
                };
                let producer = {
                    async move {
                        self.accepted
                            .push(AcceptedInitializationRequest::Message(request));
                        ItemSettlement::Accepted(())
                    }
                };
                let mut producer = pin!(producer);
                poll_fn(|context| match producer.as_mut().poll(context) {
                    Poll::Ready(settlement) => {
                        *received = Some(settlement);
                        Poll::Ready(())
                    }
                    Poll::Pending => Poll::Pending,
                })
                .await;
            }
        }
    }

    impl InterpretItem<OwnedScheduleAt, InitializationEvent, Inside<Here>>
        for InitializationInterpreter
    {
        fn interpret_item<'a>(
            &'a mut self,
            input: &'a mut Option<OwnedScheduleAt>,
            received: &'a mut Option<<OwnedScheduleAt as ActionItem>::Reply>,
        ) -> impl Future<Output = ()> + Send + 'a
        where
            OwnedScheduleAt: 'a,
        {
            async move {
                if received.is_some() {
                    return;
                }
                let Some(request) = input.take() else {
                    return;
                };
                let producer = {
                    let scheduled = OwnedTimerScheduled {
                        id: request.id,
                        generation: request.generation,
                    };
                    async move {
                        self.accepted
                            .push(AcceptedInitializationRequest::AbsoluteTimer(request));
                        ItemSettlement::Accepted(scheduled)
                    }
                };
                let mut producer = pin!(producer);
                poll_fn(|context| match producer.as_mut().poll(context) {
                    Poll::Ready(settlement) => {
                        *received = Some(settlement);
                        Poll::Ready(())
                    }
                    Poll::Pending => Poll::Pending,
                })
                .await;
            }
        }
    }

    let due = Instant::now();
    let behavior = behavior_actors::StopOnShutdown::new(behavior_actors::Deadline::new(
        InitializationCounter(0),
        Some(due),
        |_| Step::Continue,
    ));

    let initialized = behavior.initialize().unwrap();
    let initial = initialized.actions;
    let mut behavior = initialized.behavior;
    let mut runtime = InitializationInterpreter {
        accepted: Vec::new(),
    };
    let interpreted = {
        let mut progress = Some(InterpretationProgress::Original(initial.sends));
        <_ as InterpretSends<_, InitializationEvent, Here>>::interpret(&mut progress, &mut runtime)
            .await;
        let Some(InterpretationProgress::Completed(settlement)) = progress else {
            panic!("the exact template product must retain its complete settlement");
        };
        settlement
    };
    assert!(matches!(interpreted, Interpretation::Complete(_)));
    assert!(
        runtime.accepted
            == [
                AcceptedInitializationRequest::Message(Delivery::new(
                    Recipient::global(MailAddr(4)),
                    1,
                )),
                AcceptedInitializationRequest::AbsoluteTimer(OwnedScheduleAt::new(
                    TimerGeneration(0),
                    due,
                )),
            ]
    );

    let received = behavior.receive(MailAddr(2), 4).unwrap();
    let accepted_after_initialization = runtime.accepted.len();
    let interpreted = {
        let mut progress = Some(InterpretationProgress::Original(received.sends));
        <_ as InterpretSends<_, InitializationEvent, Here>>::interpret(&mut progress, &mut runtime)
            .await;
        let Some(InterpretationProgress::Completed(settlement)) = progress else {
            panic!("the exact template product must retain its complete settlement");
        };
        settlement
    };
    assert!(matches!(interpreted, Interpretation::Complete(_)));
    assert_eq!(runtime.accepted.len(), accepted_after_initialization);
    assert!(received.creates.is_empty());
    assert!(matches!(received.become_, Step::Continue));
    assert_eq!(behavior.base().0, 5);
}

#[tokio::test]
async fn typed_shutdown_stops_normally_without_running_the_inner_behavior() {
    let behavior = behavior_actors::StopOnShutdown::new(Quiet);
    let initialized = behavior.initialize().unwrap();
    let mut behavior = initialized.behavior;
    let event = <_ as InjectEvent<ShutdownRequested, Here>>::inject_at(ShutdownRequested);
    let actions = behavior.transition(event).unwrap();

    assert!(actions.sends.inner.is_empty());
    assert!(actions.creates.is_empty());
    assert!(matches!(actions.become_, Step::Stop(behavior::Stopped)));
}

#[tokio::test]
async fn final_shutdown_transition_preserves_effects_and_forces_normal_stop() {
    let behavior = behavior_actors::FinalizeOnShutdown::new(
        ShutdownParent(CreationSequence::new()),
        finalize_parent,
    );
    let initialized = behavior.initialize().unwrap();
    let mut behavior = initialized.behavior;
    let event = <_ as InjectEvent<ShutdownRequested, Here>>::inject_at(ShutdownRequested);
    let actions = behavior.transition(event).unwrap();

    assert_eq!(actions.sends.inner.len(), 1);
    assert_eq!(actions.sends.inner[0].message, 42);
    assert_eq!(actions.creates.len(), 1);
    let creation_kind = actions.creates.iter().next().unwrap().kind();
    assert_eq!(creation_kind, CreationKind::Birth);
    assert!(matches!(actions.become_, Step::Stop(behavior::Stopped)));
}

#[tokio::test]
async fn outer_combinators_preserve_the_shutdown_lane() {
    let behavior = behavior_actors::Watch::new(
        behavior_actors::Deadline::new(behavior_actors::StopOnShutdown::new(Quiet), None, |_| {
            Step::Continue
        }),
        MailAddr(8),
        stop_on_abnormal_death,
    );
    let initialized = behavior.initialize().unwrap();
    let mut behavior = initialized.behavior;
    let event =
        <_ as InjectEvent<ShutdownRequested, Inside<Inside<Here>>>>::inject_at(ShutdownRequested);
    let actions = behavior.transition(event).unwrap();

    assert!(matches!(actions.become_, Step::Stop(behavior::Stopped)));
}

#[tokio::test]
async fn shutdown_over_two_deadlines_preserves_both_exact_local_continuations() {
    type RootEvent = ShutdownEvent<
        EventLayer<OwnedTimerElapsed, EventLayer<OwnedTimerElapsed, User<MailAddr, u64>>>,
    >;

    struct TimerInterpreter {
        schedules: Vec<OwnedScheduleAt>,
        pending: Vec<RootEvent>,
    }

    impl InterpretItem<OwnedScheduleAt, RootEvent, Inside<Here>> for TimerInterpreter {
        fn interpret_item<'a>(
            &'a mut self,
            input: &'a mut Option<OwnedScheduleAt>,
            received: &'a mut Option<<OwnedScheduleAt as ActionItem>::Reply>,
        ) -> impl Future<Output = ()> + Send + 'a
        where
            OwnedScheduleAt: 'a,
        {
            async move {
                if received.is_some() {
                    return;
                }
                let Some(request) = input.take() else {
                    return;
                };
                let producer = {
                    let scheduled = OwnedTimerScheduled {
                        id: request.id,
                        generation: request.generation,
                    };
                    async move {
                        self.schedules.push(request);
                        self.pending.push(<RootEvent as InjectEvent<
                            OwnedTimerElapsed,
                            Inside<Here>,
                        >>::inject_at(
                            OwnedTimerElapsed {
                                id: request.id,
                                generation: request.generation,
                            },
                        ));
                        ItemSettlement::Accepted(scheduled)
                    }
                };
                let mut producer = pin!(producer);
                poll_fn(|context| match producer.as_mut().poll(context) {
                    Poll::Ready(settlement) => {
                        *received = Some(settlement);
                        Poll::Ready(())
                    }
                    Poll::Pending => Poll::Pending,
                })
                .await;
            }
        }
    }

    impl InterpretItem<OwnedScheduleAt, RootEvent, Inside<Inside<Here>>> for TimerInterpreter {
        fn interpret_item<'a>(
            &'a mut self,
            input: &'a mut Option<OwnedScheduleAt>,
            received: &'a mut Option<<OwnedScheduleAt as ActionItem>::Reply>,
        ) -> impl Future<Output = ()> + Send + 'a
        where
            OwnedScheduleAt: 'a,
        {
            async move {
                if received.is_some() {
                    return;
                }
                let Some(request) = input.take() else {
                    return;
                };
                let producer = {
                    let scheduled = OwnedTimerScheduled {
                        id: request.id,
                        generation: request.generation,
                    };
                    async move {
                        self.schedules.push(request);
                        self.pending.push(<RootEvent as InjectEvent<
                            OwnedTimerElapsed,
                            Inside<Inside<Here>>,
                        >>::inject_at(
                            OwnedTimerElapsed {
                                id: request.id,
                                generation: request.generation,
                            },
                        ));
                        ItemSettlement::Accepted(scheduled)
                    }
                };
                let mut producer = pin!(producer);
                poll_fn(|context| match producer.as_mut().poll(context) {
                    Poll::Ready(settlement) => {
                        *received = Some(settlement);
                        Poll::Ready(())
                    }
                    Poll::Pending => Poll::Pending,
                })
                .await;
            }
        }
    }

    let inner_due = Instant::now() + Duration::from_secs(1);
    let outer_due = inner_due + Duration::from_secs(1);
    let initialized = behavior_actors::StopOnShutdown::new(behavior_actors::Deadline::new(
        behavior_actors::Deadline::new(Quiet, Some(inner_due), |_| Step::Stop(behavior::Stopped)),
        Some(outer_due),
        |_| Step::Continue,
    ))
    .initialize()
    .unwrap();

    let mut timers = TimerInterpreter {
        schedules: Vec::new(),
        pending: Vec::new(),
    };
    let interpreted = {
        let mut progress = Some(InterpretationProgress::Original(initialized.actions.sends));
        <_ as InterpretSends<_, RootEvent, Here>>::interpret(&mut progress, &mut timers).await;
        let Some(InterpretationProgress::Completed(settlement)) = progress else {
            panic!("the exact template product must retain its complete settlement");
        };
        settlement
    };
    assert!(matches!(interpreted, Interpretation::Complete(_)));
    assert_eq!(
        timers.schedules,
        [
            OwnedScheduleAt::new(TimerGeneration(0), inner_due),
            OwnedScheduleAt::new(TimerGeneration(0), outer_due),
        ]
    );
    assert_eq!(timers.pending.len(), 2);

    let mut active = initialized.behavior;
    // Traversal records the inner deadline first. Popping completes the two
    // same-generation requests in reverse order: outer, then inner.
    let outer = timers.pending.pop().unwrap();
    let outer_actions = active.transition(outer).unwrap();
    assert_eq!(outer_actions.become_, Step::Continue);

    let inner = timers.pending.pop().unwrap();
    let inner_actions = active.transition(inner).unwrap();
    assert_eq!(inner_actions.become_, Step::Stop(behavior::Stopped));
}

#[tokio::test]
async fn at_is_a_typed_clock_actor_protocol() {
    let now = Instant::now();
    let behavior = behavior_actors::Deadline::new(Quiet, Some(now), |_| Step::Continue);

    let initialized = behavior.initialize().unwrap();
    let initial = initialized.actions;
    let mut behavior = initialized.behavior;
    assert!(initial.sends.inner.is_empty());
    assert_eq!(initial.sends.owned.len(), 1);
    assert_eq!(initial.sends.owned[0].at, now);

    let fired = behavior
        .on_path(OwnedTimerElapsed::new(TimerGeneration(0)))
        .unwrap();
    assert!(fired.sends.owned.is_empty());
}

#[tokio::test]
async fn watching_registers_and_reacts_through_messages() {
    let peer = MailAddr(7);
    let behavior = behavior_actors::Watch::new(Quiet, peer, stop_on_abnormal_death);
    let initialized = behavior.initialize().unwrap();
    let initial = initialized.actions;
    let mut behavior = initialized.behavior;
    assert_eq!(initial.sends.owned[0].peer, peer);

    let stopped = EventLayer::Owned(PeerStopped {
        peer,
        outcome: Err(Crash::Failed),
    });
    let actions = behavior.transition(stopped).unwrap();
    assert!(matches!(actions.become_, Step::Stop(behavior::Stopped)));
}

#[tokio::test]
async fn stashing_is_local_state_and_replay() {
    struct Seen(Vec<u64>);
    #[behavior::behavior(addr = MailAddr, message = u64, sends = Vec<Never>, error = Never)]
    impl Seen {
        fn receive(
            &mut self,
            _from: MailAddr,
            message: u64,
        ) -> Acted<MailAddr, Never, Vec<Never>, NoBirths, Never> {
            self.0.push(message);
            Ok(Actions::cont())
        }
    }
    let behavior =
        behavior_actors::UnlimitedStash::new(Seen(Vec::new()), |_, message| match message {
            0 => StashRoute::Release,
            1 => StashRoute::Stash,
            _ => StashRoute::Deliver,
        });
    let initialized = behavior.initialize().unwrap();
    let mut behavior = initialized.behavior;
    let stashed = behavior.transition(User::user(MailAddr(1), 1)).unwrap();
    assert_no_vec_effects!(stashed, Step::Continue);
    let released = behavior.transition(User::user(MailAddr(1), 0)).unwrap();
    assert_no_vec_effects!(released, Step::Continue);
    assert_eq!(behavior.base().0, vec![0]);
    assert_eq!(behavior.definition().held(), 1);
}

#[tokio::test]
async fn fsm_is_receive_plus_become_policy() {
    #[derive(Clone, Copy, PartialEq)]
    enum Phase {
        Loading,
        Ready,
    }
    #[derive(Clone)]
    enum Message {
        Work(u64),
        Ready,
    }
    let machine = Machine::new(
        Vec::new(),
        Phase::Loading,
        |phase, seen: &mut Vec<u64>, message| {
            Ok::<Move<Phase>, Never>(match (phase, message) {
                (Phase::Loading, Message::Work(_)) => Move::Defer,
                (_, Message::Work(value)) => {
                    seen.push(*value);
                    Move::Stay
                }
                (_, Message::Ready) => Move::Goto(Phase::Ready),
            })
        },
    );
    let initialized = machine.initialize().unwrap();
    let mut machine = initialized.behavior;
    let deferred = machine
        .transition(User::user(MailAddr(0), Message::Work(3)))
        .unwrap();
    assert_no_vec_effects!(deferred, Step::Continue);
    let ready = machine
        .transition(User::user(MailAddr(0), Message::Ready))
        .unwrap();
    assert_no_vec_effects!(ready, Step::Continue);
    assert_eq!(machine.definition().state(), &[3]);
}

#[derive(Debug, PartialEq, Eq)]
enum StashAdmission {
    Holding,
    Accepting,
}

#[test]
fn stash_accepts_an_infallible_machine_and_preserves_both_queues() {
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Phase {
        Closed,
        Open,
    }

    #[derive(Clone)]
    enum Parcel {
        Direct(u64),
        Held(u64),
        Release,
    }

    let machine = Machine::new(
        Vec::new(),
        Phase::Closed,
        |phase, received: &mut Vec<u64>, parcel| {
            Ok::<_, Never>(match (phase, parcel) {
                (Phase::Closed, Parcel::Direct(_)) => Move::Defer,
                (_, Parcel::Direct(value) | Parcel::Held(value)) => {
                    received.push(*value);
                    Move::Stay
                }
                (_, Parcel::Release) => Move::Goto(Phase::Open),
            })
        },
    );
    let stash = behavior_actors::UnlimitedStash::new(machine, |machine, parcel| match parcel {
        Parcel::Held(_) if machine.phase() == Phase::Closed => StashRoute::Stash,
        Parcel::Release => StashRoute::Release,
        Parcel::Direct(_) | Parcel::Held(_) => StashRoute::Deliver,
    });
    let initialized = stash.initialize().expect("infallible machine starts");
    assert_no_vec_effects!(initialized.actions, Step::Continue);
    let mut stash = initialized.behavior;
    for parcel in [Parcel::Direct(3), Parcel::Held(5), Parcel::Held(7)] {
        let actions = stash
            .transition(User::user(MailAddr(1), parcel))
            .expect("both owners retain their own work");
        assert_no_vec_effects!(actions, Step::Continue);
    }
    assert_eq!(stash.definition().held(), 2);
    assert_eq!(stash.base().held(), 1);
    assert_eq!(stash.base().phase(), Phase::Closed);
    assert_eq!(stash.base().state(), &[]);
    let released = stash
        .transition(User::user(MailAddr(2), Parcel::Release))
        .expect("both owned queues replay without failure");
    assert_no_vec_effects!(released, Step::Continue);
    assert_eq!(stash.definition().held(), 0);
    assert_eq!(stash.base().held(), 0);
    assert_eq!(stash.base().phase(), Phase::Open);
    assert_eq!(stash.base().state(), &[3, 5, 7]);
}

struct StashRecording {
    admission: StashAdmission,
    received: Vec<u64>,
}

fn recording_stash_route(behavior: &StashRecording, message: &u64) -> StashRoute {
    match (message, &behavior.admission) {
        (2, _) => StashRoute::Release,
        (4, _) | (_, StashAdmission::Holding) => StashRoute::Stash,
        (_, StashAdmission::Accepting) => StashRoute::Deliver,
    }
}

#[behavior::behavior(addr = MailAddr, message = u64, sends = Vec<Never>, error = Never)]
impl StashRecording {
    fn receive(
        &mut self,
        _from: MailAddr,
        message: u64,
    ) -> Acted<MailAddr, Never, Vec<Never>, NoBirths, Never> {
        self.received.push(message);
        if message == 2 {
            self.admission = StashAdmission::Accepting;
        }
        if message == 0 {
            Ok(Actions::stop())
        } else {
            Ok(Actions::cont())
        }
    }
}

#[test]
fn finite_stash_preserves_initial_effects_and_a_stopping_release_trigger() {
    for skipped in [0, 2] {
        let mut expected_sequence = CreationSequence::new();
        let mut wrapped_sequence = CreationSequence::new();
        for _ in 0..skipped {
            let _ = expected_sequence
                .issue()
                .expect("advance the bare creator's valid correlation state");
            let _ = wrapped_sequence
                .issue()
                .expect("advance the wrapped creator's equal correlation state");
        }
        let mut bare = ExplicitInitialization {
            received: Vec::new(),
            creations: expected_sequence,
        };
        let expected =
            behavior::initialize(&mut bare).expect("observe the actual bare initialization");
        assert!(expected.sends.deliveries.is_empty());
        assert_eq!(expected.sends.markers, [7]);
        assert_eq!(expected.become_, Step::Continue);
        let (expected_id, Quiet, expected_kind) = expected
            .creates
            .into_one()
            .unwrap_or_else(|_| panic!("the bare actor emits one creation"))
            .into_parts();
        assert_eq!(expected_kind, CreationKind::Birth);
        assert_eq!(bare.received, [1]);
        let refused = Recipient::<behavior::MessageProtocol<MailAddr, User<MailAddr, u64>>>::global(
            MailAddr(31),
        );
        let mut stash = behavior_actors::Stash::new(
            ExplicitInitialization {
                received: Vec::new(),
                creations: wrapped_sequence,
            },
            1,
            refused,
            |_, message| {
                if *message == 99 {
                    StashRoute::Release
                } else {
                    StashRoute::Stash
                }
            },
        );
        assert!(stash.base().received.is_empty());
        let initialized =
            behavior::initialize(&mut stash).expect("only initialization creates a child");
        let behavior_actors::StashSends { actor, refusals } = initialized.sends;
        assert!(actor.deliveries.is_empty());
        assert_eq!(actor.markers, [7]);
        assert!(refusals.is_empty());
        assert_eq!(initialized.become_, Step::Continue);
        let creation = initialized
            .creates
            .into_one()
            .unwrap_or_else(|_| panic!("the original creation survives"));
        let (id, Quiet, kind) = creation.into_parts();
        assert_eq!(id, expected_id);
        assert_eq!(kind, expected_kind);
        assert_eq!(stash.base().received, [1]);
        let held = behavior::delegate_transition(&mut stash, User::user(MailAddr(7), 5))
            .expect("holding does not initialize or deliver again");
        let behavior_actors::StashSends { actor, refusals } = held.sends;
        assert!(actor.deliveries.is_empty());
        assert!(actor.markers.is_empty());
        assert!(refusals.is_empty());
        assert!(held.creates.is_empty());
        assert_eq!(held.become_, Step::Continue);
        let overflow = behavior::delegate_transition(&mut stash, User::user(MailAddr(13), 9))
            .expect("the configured refusal recipient owns the original overflowing input");
        let behavior_actors::StashSends {
            actor,
            mut refusals,
        } = overflow.sends;
        assert!(actor.deliveries.is_empty());
        assert!(actor.markers.is_empty());
        assert!(overflow.creates.is_empty());
        assert_eq!(overflow.become_, Step::Continue);
        assert_eq!(refusals.len(), 1);
        let delivery = refusals.pop().expect("one exact original input");
        assert_eq!(delivery.to, refused);
        assert_eq!(delivery.message, User::user(MailAddr(13), 9));
        let stopped = behavior::delegate_transition(&mut stash, User::user(MailAddr(19), 99))
            .expect("a stopping release trigger leaves the held FIFO untouched");
        let behavior_actors::StashSends { actor, refusals } = stopped.sends;
        let expected_deliveries = [Delivery::new(Recipient::global(MailAddr(9)), 99)];
        assert!(actor.deliveries == expected_deliveries);
        assert!(actor.markers.is_empty());
        assert!(refusals.is_empty());
        assert!(stopped.creates.is_empty());
        assert_eq!(stopped.become_, Step::Stop(behavior::Stopped));
        assert_eq!(stash.base().received, [1, 99]);
        assert_eq!(stash.held(), 1);
        let held: Vec<_> = stash.take().into_iter().collect();
        assert_eq!(held, [User::user(MailAddr(7), 5)]);
        assert_eq!(stash.held(), 0);
    }
}

#[test]
fn finite_stash_keeps_replayed_effects_before_stop_and_the_untouched_suffix() {
    let after = Duration::from_secs(3);
    let refused =
        Recipient::<behavior::MessageProtocol<MailAddr, User<MailAddr, u64>>>::global(MailAddr(31));
    let mut stash = behavior_actors::Stash::new(
        behavior_actors::ReceiveTimeout::new(
            StashRecording {
                admission: StashAdmission::Holding,
                received: Vec::new(),
            },
            after,
            |_| Actions::stop(),
        ),
        3,
        refused,
        |timer, message| recording_stash_route(timer.base(), message),
    );
    let initialized = behavior::initialize(&mut stash).expect("the inner timeout initializes once");
    let behavior_actors::StashSends { actor, refusals } = initialized.sends;
    assert_eq!(
        actor.owned.as_slice(),
        [behavior_actors::OwnedScheduleAfter::new(
            TimerGeneration(0),
            after
        )]
    );
    assert!(actor.inner.is_empty());
    assert!(refusals.is_empty());
    assert!(initialized.creates.is_empty());
    assert_eq!(initialized.become_, Step::Continue);
    for (sender, message) in [(MailAddr(7), 1), (MailAddr(13), 0), (MailAddr(19), 3)] {
        let held = behavior::delegate_transition(&mut stash, UserEvent::user(sender, message))
            .expect("holding does not rearm the inner inactivity timer");
        let behavior_actors::StashSends { actor, refusals } = held.sends;
        assert!(actor.owned.is_empty());
        assert!(actor.inner.is_empty());
        assert!(refusals.is_empty());
        assert!(held.creates.is_empty());
        assert_eq!(held.become_, Step::Continue);
    }
    let overflow = behavior::delegate_transition(&mut stash, UserEvent::user(MailAddr(23), 9))
        .expect("overflow returns its original input without rearming the inner timer");
    let behavior_actors::StashSends {
        actor,
        mut refusals,
    } = overflow.sends;
    assert!(actor.owned.is_empty());
    assert!(actor.inner.is_empty());
    assert!(overflow.creates.is_empty());
    assert_eq!(overflow.become_, Step::Continue);
    assert_eq!(refusals.len(), 1);
    let delivery = refusals.pop().expect("one complete refusal");
    assert_eq!(delivery.to, refused);
    assert_eq!(delivery.message, User::user(MailAddr(23), 9));
    assert_eq!(stash.held(), 3);
    assert!(stash.base().received.is_empty());
    let stopped = behavior::delegate_transition(&mut stash, UserEvent::user(MailAddr(29), 2))
        .expect("release keeps its successful replay prefix when the next input stops");
    let behavior_actors::StashSends { actor, refusals } = stopped.sends;
    assert_eq!(
        actor.owned.as_slice(),
        [
            behavior_actors::OwnedScheduleAfter::new(TimerGeneration(1), after),
            behavior_actors::OwnedScheduleAfter::new(TimerGeneration(2), after),
        ]
    );
    assert!(actor.inner.is_empty());
    assert!(refusals.is_empty());
    assert!(stopped.creates.is_empty());
    assert_eq!(stopped.become_, Step::Stop(behavior::Stopped));
    assert_eq!(stash.base().received, [2, 1, 0]);
    assert_eq!(stash.base().admission, StashAdmission::Accepting);
    assert_eq!(stash.held(), 1);
    let held: Vec<_> = stash.take().into_iter().collect();
    assert_eq!(held, [User::user(MailAddr(19), 3)]);
    assert_eq!(stash.held(), 0);
}

#[tokio::test]
async fn stash_release_delivers_the_trigger_then_drains_the_held_fifo() {
    let behavior = behavior_actors::UnlimitedStash::new(
        StashRecording {
            admission: StashAdmission::Holding,
            received: Vec::new(),
        },
        recording_stash_route,
    );
    let initialized = behavior.initialize().unwrap();
    assert_no_vec_effects!(initialized.actions, Step::Continue);
    let mut behavior = initialized.behavior;
    let stashed = behavior.transition(User::user(MailAddr(0), 1)).unwrap();
    assert_no_vec_effects!(stashed, Step::Continue);
    let released = behavior.transition(User::user(MailAddr(0), 2)).unwrap();
    assert_no_vec_effects!(released, Step::Continue);
    assert_eq!(behavior.base().received, [2, 1]);
    assert_eq!(behavior.base().admission, StashAdmission::Accepting);
    assert_eq!(behavior.definition().held(), 0);
}

#[tokio::test]
async fn stash_replay_preserves_fifo_and_selectively_retains_ineligible_input() {
    let behavior = behavior_actors::UnlimitedStash::new(
        StashRecording {
            admission: StashAdmission::Holding,
            received: Vec::new(),
        },
        recording_stash_route,
    );
    let initialized = behavior.initialize().unwrap();
    assert_no_vec_effects!(initialized.actions, Step::Continue);
    let mut behavior = initialized.behavior;
    for message in [1, 4, 3] {
        let stashed = behavior
            .transition(User::user(MailAddr(0), message))
            .unwrap();
        assert_no_vec_effects!(stashed, Step::Continue);
    }
    let released = behavior.transition(User::user(MailAddr(0), 2)).unwrap();
    assert_no_vec_effects!(released, Step::Continue);
    assert_eq!(behavior.base().received, [2, 1, 3]);
    assert_eq!(behavior.base().admission, StashAdmission::Accepting);
    assert_eq!(behavior.definition().held(), 1);
    let replayed = behavior.transition(User::user(MailAddr(0), 2)).unwrap();
    assert_no_vec_effects!(replayed, Step::Continue);
    assert_eq!(behavior.base().received, [2, 1, 3, 2]);
    assert_eq!(behavior.definition().held(), 1);
}

#[tokio::test]
async fn stash_replay_stop_preserves_the_unread_held_tail() {
    let behavior = behavior_actors::UnlimitedStash::new(
        StashRecording {
            admission: StashAdmission::Holding,
            received: Vec::new(),
        },
        recording_stash_route,
    );
    let initialized = behavior.initialize().unwrap();
    assert_no_vec_effects!(initialized.actions, Step::Continue);
    let mut behavior = initialized.behavior;
    for message in [1, 0, 3] {
        let stashed = behavior
            .transition(User::user(MailAddr(0), message))
            .unwrap();
        assert_no_vec_effects!(stashed, Step::Continue);
    }
    let stopped = behavior.transition(User::user(MailAddr(0), 2)).unwrap();
    assert_no_vec_effects!(stopped, Step::Stop(_));
    assert_eq!(behavior.base().received, [2, 1, 0]);
    assert_eq!(behavior.base().admission, StashAdmission::Accepting);
    assert_eq!(behavior.definition().held(), 1);
}

fn continue_on_death(
    _behavior: &mut Watch<Quiet>,
    _peer: MailAddr,
    _outcome: &Result<Exit<MailAddr>, Crash>,
) -> Become {
    Step::Continue
}

#[tokio::test]
async fn nested_watch_receives_the_selected_peer_stop() {
    let behavior = behavior_actors::Watch::new(
        behavior_actors::Watch::new(Quiet, MailAddr(1), stop_on_abnormal_death),
        MailAddr(2),
        continue_on_death,
    );
    let initialized = behavior.initialize().unwrap();
    let mut behavior = initialized.behavior;
    let actions = behavior
        .transition(EventLayer::Inner(EventLayer::Owned(PeerStopped {
            peer: MailAddr(1),
            outcome: Err(Crash::Failed),
        })))
        .unwrap();
    assert!(matches!(actions.become_, Step::Stop(behavior::Stopped)));
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MutationPhase {
    Initial,
}

#[derive(Clone, Copy)]
enum MutationMessage {
    Deferred,
    Stay,
    Stop,
}

#[tokio::test]
async fn fsm_preserves_direct_stop_and_does_not_drain_on_stay() {
    let machine = Machine::new(
        0_u8,
        MutationPhase::Initial,
        |_, visits, message| -> Result<Move<MutationPhase>, Never> {
            match message {
                MutationMessage::Deferred => {
                    *visits += 1;
                    Ok(Move::Defer)
                }
                MutationMessage::Stay => Ok(Move::Stay),
                MutationMessage::Stop => Ok(Move::Stop),
            }
        },
    );
    let initialized = machine.initialize().unwrap();
    let mut machine = initialized.behavior;
    let deferred = machine
        .transition(User::user(MailAddr(0), MutationMessage::Deferred))
        .unwrap();
    assert_no_vec_effects!(deferred, Step::Continue);
    let stayed = machine
        .transition(User::user(MailAddr(0), MutationMessage::Stay))
        .unwrap();
    assert_no_vec_effects!(stayed, Step::Continue);
    assert_eq!(*machine.definition().state(), 1);
    assert_eq!(machine.definition().held(), 1);
    let stopped = machine
        .transition(User::user(MailAddr(0), MutationMessage::Stop))
        .unwrap();
    assert!(matches!(stopped.become_, Step::Stop(behavior::Stopped)));
}

#[tokio::test]
async fn receive_timeout_keeps_inner_deadline_separate() {
    let behavior = behavior_actors::ReceiveTimeout::new(
        behavior_actors::Deadline::new(Quiet, Some(Instant::now()), |_| {
            Step::Stop(behavior::Stopped)
        }),
        Duration::from_secs(1),
        |_| Actions::stop(),
    );
    let initialized = behavior.initialize().unwrap();
    let mut behavior = initialized.behavior;
    let inner_deadline = behavior
        .transition(behavior::EventLayer::Inner(behavior::EventLayer::Owned(
            OwnedTimerElapsed::new(TimerGeneration(0)),
        )))
        .unwrap();
    assert!(matches!(
        inner_deadline.become_,
        Step::Stop(behavior::Stopped)
    ));
    let matching_behavior = behavior_actors::ReceiveTimeout::new(
        behavior_actors::Deadline::new(Quiet, Some(Instant::now()), |_| {
            Step::Stop(behavior::Stopped)
        }),
        Duration::from_secs(1),
        |_| Actions::stop(),
    );
    let initialized = matching_behavior.initialize().unwrap();
    let matching_generation = initialized.actions.sends.owned[0].generation;
    let mut matching_behavior = initialized.behavior;
    let matching = matching_behavior
        .transition(behavior::EventLayer::Owned(OwnedTimerElapsed::new(
            matching_generation,
        )))
        .unwrap();
    assert!(matches!(matching.become_, Step::Stop(behavior::Stopped)));
}

#[derive(Clone)]
enum TimerAwareEvent {
    User(User<MailAddr, u64>),
    Time(TimerElapsed),
}

impl UserEvent for TimerAwareEvent {
    type Addr = MailAddr;
    type Message = u64;

    fn user(from: MailAddr, message: u64) -> Self {
        Self::User(User { from, message })
    }

    fn into_user(self) -> Result<User<MailAddr, u64>, Self> {
        match self {
            Self::User(user) => Ok(user),
            event @ Self::Time(_) => Err(event),
        }
    }
}

impl InjectEvent<TimerElapsed, Here> for TimerAwareEvent {
    fn inject_at(event: TimerElapsed) -> Self {
        Self::Time(event)
    }
}

struct TimerAware;

impl behavior::Protocol for TimerAware {
    type Addr = MailAddr;
    type Msg = u64;
}

impl Behavior for TimerAware {
    type Protocol = Self;
    type Event = TimerAwareEvent;
    type Sends = Vec<Never>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn init(
        &mut self,
        _: behavior::InitializationTurn,
    ) -> Result<Actions<MailAddr, Never, Self::Sends, NoBirths>, Never> {
        Ok(Actions::cont())
    }

    fn transition(
        &mut self,
        _: behavior::ActiveTurn,
        event: Self::Event,
    ) -> Result<Actions<MailAddr, Never, Self::Sends, NoBirths>, Never> {
        match event {
            TimerAwareEvent::Time(_elapsed) => Ok(Actions::stop()),
            TimerAwareEvent::User(_) => Ok(Actions::cont()),
        }
    }
}

#[tokio::test]
async fn a_stale_local_receive_timeout_is_consumed_not_forwarded() {
    let behavior = behavior_actors::ReceiveTimeout::new(TimerAware, Duration::from_secs(1), |_| {
        Actions::stop()
    });
    let initialized = behavior.initialize().unwrap();
    let mut behavior = initialized.behavior;
    let stale = behavior
        .transition(behavior::EventLayer::Owned(OwnedTimerElapsed::new(
            TimerGeneration(99),
        )))
        .unwrap();
    assert!(matches!(stale.become_, Step::Continue));
}

#[test]
fn birth_modes_are_disjoint_and_wrappers_forward_them() {
    requires_no_births((Quiet).base());

    let creator = behavior_actors::Watch::new(
        behavior_actors::UnlimitedStash::new(
            behavior_actors::Deadline::new(
                ExplicitInitialization {
                    received: Vec::new(),
                    creations: CreationSequence::new(),
                },
                None,
                |_| Step::Continue,
            ),
            |_, _| StashRoute::Deliver,
        ),
        MailAddr(4),
        stop_on_abnormal_death,
    );
    requires_retirement_births::<_, Quiet>(&creator);
}

#[tokio::test]
async fn stale_time_events_do_not_fire_or_reschedule() {
    let due = Instant::now() + Duration::from_secs(2);
    let behavior =
        behavior_actors::Deadline::new(Quiet, Some(due), |_| Step::Stop(behavior::Stopped));
    let initialized = behavior.initialize().unwrap();
    let mut behavior = initialized.behavior;
    let stale = EventLayer::Owned(OwnedTimerElapsed::new(TimerGeneration(1)));
    let ignored = behavior.transition(stale).unwrap();
    assert!(matches!(ignored.become_, Step::Continue));

    let fired = behavior
        .transition(EventLayer::Owned(OwnedTimerElapsed::new(TimerGeneration(
            0,
        ))))
        .unwrap();
    assert!(matches!(fired.become_, Step::Stop(behavior::Stopped)));

    let duplicate = behavior
        .transition(EventLayer::Owned(OwnedTimerElapsed::new(TimerGeneration(
            0,
        ))))
        .unwrap();
    assert!(matches!(duplicate.become_, Step::Continue));
}
