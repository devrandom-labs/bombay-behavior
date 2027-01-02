//! Composition routing attacks: every wrapper ordering preserves its own
//! initialization protocol at the exact nesting depth; non-user lanes
//! (time, shutdown) bypass a stash buffer while user messages are
//! intercepted.

use std::time::{Duration, Instant};

use behavior_actors::{
    Activate, OneShot, OwnedTimerElapsed, ShutdownRequested, StashRoute, StopOnShutdown,
    TimerGeneration,
};
use behavior_core::EventLayer;
use behavior_core::{
    Acted, Actions, Behavior, CreateChild, CreationSequence, Creations, Delivery, MailAddr, Never,
    Recipient, SendEffects, Step, User,
};

struct Sink;

impl behavior_core::Protocol for Sink {
    type Addr = MailAddr;
    type Msg = u8;
}

impl Behavior for Sink {
    type Protocol = Self;
    type Event = User<MailAddr, u8>;
    type Sends = Vec<Never>;
    type Ph = Never;
    type Error = Never;
    type Birth = behavior_core::NoBirths;

    fn init(&mut self, _: behavior_core::InitializationTurn) -> behavior_core::BehaviorActed<Self> {
        Ok(Actions::cont())
    }

    fn transition(
        &mut self,
        _: behavior_core::ActiveTurn,
        _: Self::Event,
    ) -> behavior_core::BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

#[derive(Default)]
struct Recorder {
    seen: Vec<(MailAddr, u8)>,
}

#[behavior_core::behavior(addr = MailAddr, message = u8, sends = Vec<Delivery<Sink>>, error = Never)]
impl Recorder {
    fn receive(
        &mut self,
        from: MailAddr,
        message: u8,
    ) -> Acted<MailAddr, Never, Vec<Delivery<Sink>>, behavior_core::NoBirths, Never> {
        self.seen.push((from, message));
        Ok(Actions {
            sends: vec![Delivery::new(Recipient::global(from), message)],
            creates: Creations::empty(),
            become_: Step::Continue,
        })
    }
}

const ONESHOT_DELAY: Duration = Duration::from_secs(7);

fn at<T: Behavior>(behavior: T, when: Instant) -> behavior_actors::Deadline<T> {
    behavior_actors::Deadline::new(behavior, Some(when), |_| Step::Continue)
}

struct GeneratedBase {
    creations: CreationSequence,
}

#[behavior_core::behavior(
    addr = MailAddr,
    message = u8,
    sends = {
        replies: Vec<Delivery<Sink>>,
    },
    births = {
        recorder: Recorder,
    },
    creation_settlements = retain_for_retirement,
)]
impl GeneratedBase {
    fn new() -> Self {
        Self {
            creations: CreationSequence::new(),
        }
    }

    fn init(&mut self) -> behavior_core::BehaviorActed<Self> {
        let mut sends = GeneratedBaseSends::empty();
        sends
            .send::<_, GeneratedBaseSendsReplies>(Delivery::new(Recipient::global(MailAddr(9)), 7));
        let id = self
            .creations
            .issue()
            .expect("the generated child ID exists");
        let creates = Creations::one(CreateChild::birth(id, Recorder::default()));
        Ok(Actions::new(sends, creates, Step::Continue))
    }

    fn receive(&mut self, _: MailAddr, _: u8) -> behavior_core::BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

#[test]
fn generated_creation_owner_preserves_logical_host_order() {
    type Direct = <GeneratedBaseSends as behavior_core::LogicalDeliveryProtocols>::Protocols;
    type InnerFirst = <behavior_core::SendLayer<GeneratedBaseSends, Vec<Delivery<Recorder>>>
        as behavior_core::LogicalDeliveryProtocols>::Protocols;
    type OwnedFirst = <behavior_core::SendLayer<Vec<Delivery<Recorder>>, GeneratedBaseSends>
        as behavior_core::LogicalDeliveryProtocols>::Protocols;

    let _: core::marker::PhantomData<
        behavior_core::BirthProtocol<Sink, behavior_core::NoBirthProtocols>,
    > = core::marker::PhantomData::<Direct>;
    let _: core::marker::PhantomData<
        behavior_core::BirthProtocol<
            Recorder,
            behavior_core::BirthProtocol<Sink, behavior_core::NoBirthProtocols>,
        >,
    > = core::marker::PhantomData::<InnerFirst>;
    let _: core::marker::PhantomData<
        behavior_core::BirthProtocol<
            Sink,
            behavior_core::BirthProtocol<Recorder, behavior_core::NoBirthProtocols>,
        >,
    > = core::marker::PhantomData::<OwnedFirst>;
}

fn assert_generated_base_effects(sends: &GeneratedBaseSends, creates: usize) {
    assert_eq!(sends.replies.len(), 1);
    assert_eq!(sends.replies[0].message, 7);
    assert_eq!(creates, 1);
}

#[test]
fn generated_products_compose_through_every_sound_three_wrapper_order() {
    let due = Instant::now() + Duration::from_secs(1);

    let first = at(
        StopOnShutdown::new(behavior_actors::UnlimitedStash::new(
            GeneratedBase::new(),
            |_, _| StashRoute::Deliver,
        )),
        due,
    )
    .initialize()
    .unwrap()
    .actions;
    assert_generated_base_effects(&first.sends.inner.inner, first.creates.len());

    let second = StopOnShutdown::new(at(
        behavior_actors::UnlimitedStash::new(GeneratedBase::new(), |_, _| StashRoute::Deliver),
        due,
    ))
    .initialize()
    .unwrap()
    .actions;
    assert_generated_base_effects(&second.sends.inner.inner, second.creates.len());

    let third = StopOnShutdown::new(behavior_actors::UnlimitedStash::new(
        at(GeneratedBase::new(), due),
        |_, _| StashRoute::Deliver,
    ))
    .initialize()
    .unwrap()
    .actions;
    assert_generated_base_effects(&third.sends.inner.inner, third.creates.len());
}

#[test]
fn all_wrapper_permutations_preserve_init_protocol_nesting() {
    let first = Instant::now() + Duration::from_secs(1);
    let second = first + Duration::from_secs(1);

    let c1 = behavior_actors::Deadline::new(
        OneShot::new(at(Recorder::default(), first), ONESHOT_DELAY, |_| {
            Actions::cont()
        }),
        Some(second),
        |_| Step::Continue,
    );
    let initialized = c1.initialize().unwrap();
    let i1 = initialized.actions;
    let _c1 = initialized.behavior;
    assert_eq!(i1.sends.owned[0].at, second);
    assert_eq!(i1.sends.inner.owned[0].after, ONESHOT_DELAY);
    assert_eq!(i1.sends.inner.inner.owned[0].at, first);

    let c2 = OneShot::new(
        behavior_actors::Deadline::new(at(Recorder::default(), first), Some(second), |_| {
            Step::Continue
        }),
        ONESHOT_DELAY,
        |_| Actions::cont(),
    );
    let initialized = c2.initialize().unwrap();
    let i2 = initialized.actions;
    let _c2 = initialized.behavior;
    assert_eq!(i2.sends.owned[0].after, ONESHOT_DELAY);
    assert_eq!(i2.sends.inner.owned[0].at, second);
    assert_eq!(i2.sends.inner.inner.owned[0].at, first);

    let c3 = behavior_actors::Deadline::new(
        behavior_actors::Deadline::new(
            OneShot::new(Recorder::default(), ONESHOT_DELAY, |_| Actions::cont()),
            Some(first),
            |_| Step::Continue,
        ),
        Some(second),
        |_| Step::Continue,
    );
    let initialized = c3.initialize().unwrap();
    let i3 = initialized.actions;
    let _c3 = initialized.behavior;
    assert_eq!(i3.sends.owned[0].at, second);
    assert_eq!(i3.sends.inner.owned[0].at, first);
    assert_eq!(i3.sends.inner.inner.owned[0].after, ONESHOT_DELAY);

    let c4 = OneShot::new(
        behavior_actors::Deadline::new(at(Recorder::default(), second), Some(first), |_| {
            Step::Continue
        }),
        ONESHOT_DELAY,
        |_| Actions::cont(),
    );
    let initialized = c4.initialize().unwrap();
    let i4 = initialized.actions;
    let _c4 = initialized.behavior;
    assert_eq!(i4.sends.owned[0].after, ONESHOT_DELAY);
    assert_eq!(i4.sends.inner.owned[0].at, first);
    assert_eq!(i4.sends.inner.inner.owned[0].at, second);

    let c5 = behavior_actors::Deadline::new(
        OneShot::new(at(Recorder::default(), second), ONESHOT_DELAY, |_| {
            Actions::cont()
        }),
        Some(first),
        |_| Step::Continue,
    );
    let initialized = c5.initialize().unwrap();
    let i5 = initialized.actions;
    let _c5 = initialized.behavior;
    assert_eq!(i5.sends.owned[0].at, first);
    assert_eq!(i5.sends.inner.owned[0].after, ONESHOT_DELAY);
    assert_eq!(i5.sends.inner.inner.owned[0].at, second);

    let c6 = behavior_actors::Deadline::new(
        behavior_actors::Deadline::new(
            OneShot::new(Recorder::default(), ONESHOT_DELAY, |_| Actions::cont()),
            Some(second),
            |_| Step::Continue,
        ),
        Some(first),
        |_| Step::Continue,
    );
    let initialized = c6.initialize().unwrap();
    let i6 = initialized.actions;
    let _c6 = initialized.behavior;
    assert_eq!(i6.sends.owned[0].at, first);
    assert_eq!(i6.sends.inner.owned[0].at, second);
    assert_eq!(i6.sends.inner.inner.owned[0].after, ONESHOT_DELAY);
}

#[test]
fn nested_deadlines_at_the_same_instant_route_to_the_selected_occurrence() {
    let due = Instant::now() + Duration::from_secs(1);
    let deadline = behavior_actors::Deadline::new(
        behavior_actors::Deadline::new(Recorder::default(), Some(due), |_| {
            Step::Stop(behavior_core::Stopped)
        }),
        Some(due),
        |_| Step::Continue,
    );
    let mut deadline = deadline.initialize().unwrap().behavior;

    let actions = deadline
        .transition(EventLayer::Inner(EventLayer::Owned(
            OwnedTimerElapsed::new(TimerGeneration(0)),
        )))
        .unwrap();

    assert!(matches!(actions.become_, Step::Stop(_)));
}

#[test]
fn nested_deadlines_remain_separately_addressable() {
    let due = Instant::now() + Duration::from_secs(1);
    let deadline = behavior_actors::Deadline::new(
        behavior_actors::Deadline::new(Recorder::default(), Some(due), |_| {
            Step::Stop(behavior_core::Stopped)
        }),
        Some(due),
        |_| Step::Continue,
    );
    let mut deadline = deadline.initialize().unwrap().behavior;

    let outer = deadline
        .transition(EventLayer::Owned(OwnedTimerElapsed::new(TimerGeneration(
            0,
        ))))
        .unwrap();
    assert!(matches!(outer.become_, Step::Continue));

    let inner = deadline
        .transition(EventLayer::Inner(EventLayer::Owned(
            OwnedTimerElapsed::new(TimerGeneration(0)),
        )))
        .unwrap();
    assert!(matches!(inner.become_, Step::Stop(_)));
}

/// In a Deadline∘StopOnShutdown∘Stash stack, only the user lane enters the
/// stash buffer: timer and shutdown events pass through to their layer untouched.
#[test]
fn environment_lanes_bypass_stash_while_user_lane_is_intercepted() {
    let due = Instant::now() + Duration::from_secs(1);
    let behavior = behavior_actors::Deadline::new(
        StopOnShutdown::new(behavior_actors::UnlimitedStash::new(
            Recorder::default(),
            |_, _| StashRoute::Stash,
        )),
        Some(due),
        |_| Step::Continue,
    );
    let initialized = behavior.initialize().unwrap();
    let mut behavior = initialized.behavior;

    // Time lane: fires through the stash layer, nothing stashed.
    let reached = EventLayer::Owned(OwnedTimerElapsed::new(TimerGeneration(0)));
    let fired = behavior.transition(reached).unwrap();
    assert!(matches!(fired.become_, Step::Continue));
    assert_eq!(behavior.stashed(), 0);

    // User lane: intercepted by the stash buffer.
    let user = User::new(MailAddr(7), 3);
    let stashed = behavior
        .transition(EventLayer::Inner(EventLayer::Inner(user)))
        .unwrap();
    assert!(stashed.creates.is_empty());
    assert!(matches!(stashed.become_, Step::Continue));
    assert_eq!(behavior.stashed(), 1);
    assert!(behavior.base().seen.is_empty());

    // Shutdown lane: stops the behavior without draining the stash.
    let stopped = behavior
        .transition(EventLayer::Inner(EventLayer::Owned(ShutdownRequested)))
        .unwrap();
    assert!(matches!(
        stopped.become_,
        Step::Stop(behavior_core::Stopped)
    ));
    assert_eq!(behavior.stashed(), 1);
}

/// A `Deadline` constructed with `None` schedules nothing and is inert to every
/// Reached event: the reaction never fires.
#[test]
fn unscheduled_at_is_inert_to_reached_events() {
    let behavior = behavior_actors::Deadline::new(Recorder::default(), None, |_| {
        Step::Stop(behavior_core::Stopped)
    });
    let initialized = behavior.initialize().unwrap();
    let initial = initialized.actions;
    let mut behavior = initialized.behavior;
    assert!(initial.sends.owned.is_empty());

    for generation in [TimerGeneration(0), TimerGeneration(1)] {
        let actions = behavior
            .transition(EventLayer::Owned(OwnedTimerElapsed::new(generation)))
            .unwrap();
        assert_eq!(actions.become_, Step::Continue);
    }
}
