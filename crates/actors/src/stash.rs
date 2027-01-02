//! Pure message holding, finite admission, and ordered replay.

use std::collections::VecDeque;

use behavior::{
    Actions, Address, Behavior, BehaviorActed, BehaviorAddr, BehaviorMessage, BirthMode, Creations,
    Never, Protocol, SendEffects, SendsFor, Step, User, UserEvent,
};

use crate::composition::DeliveryRoute;
use crate::retention::{InputLimit, InputRetention as _};

struct HeldInputs<'a, A: Address, M> {
    held: &'a mut VecDeque<User<A, M>>,
    unread: VecDeque<User<A, M>>,
}

impl<A: Address, M> Drop for HeldInputs<'_, A, M> {
    fn drop(&mut self) {
        self.held.append(&mut self.unread);
    }
}

/// Inner actor effects followed by complete original inputs refused by a full stash.
///
/// Both lanes retain the actor's existing event algebra. Interpretation exhausts
/// `actor` before `refusals`, preserving each lane's order and terminal custody.
#[derive(behavior_macros::Sends)]
pub struct StashSends<ActorSends, Refusals> {
    pub actor: ActorSends,
    pub refusals: Refusals,
}

/// A finite FIFO of original mailbox inputs around an infallible actor.
///
/// Only inputs selected by [`StashRoute::Stash`] occupy slots. When full, the
/// original [`User`] moves to the configured refusal recipient through Actions;
/// the inner actor and held FIFO stay unchanged and this actor continues.
/// Zero refuses every newly selected held input. Deliver, release and non-user
/// events remain available at capacity. Replay preserves successful effects
/// before the first stop and retains the untouched suffix. On an unwinding
/// replay panic, previously held originals not yet delegated remain available
/// through [`Self::take`]; inner mutations and consumed inputs are not rolled back.
///
/// The limit counts held inputs, not bytes, allocation capacity, runtime mailbox
/// entries or queues owned by an inner actor. The selector is pure. The inner
/// actor must have a closed phase and statically uninhabited transition error:
/// replay cannot undo effects from earlier inputs. Construction performs no
/// initialization, transition or runtime operation.
pub struct Stash<B: Behavior, R> {
    queue: UnlimitedStash<B>,
    limit: InputLimit<R>,
}

impl<B: Behavior, R> Stash<B, R> {
    /// Move all held original inputs out in FIFO order, leaving the stash empty.
    ///
    /// The inner actor, selector, limit and refusal recipient remain unchanged.
    /// This does not replay inputs, clone messages, emit effects or take unread
    /// runtime mailbox entries. Repeating the operation returns an empty queue.
    #[must_use]
    pub fn take(&mut self) -> VecDeque<User<BehaviorAddr<B>, BehaviorMessage<B>>> {
        self.queue.take()
    }
}

impl<B: Behavior<Ph = Never>, R> Stash<B, R> {
    /// Start an empty finite stash with an explicit refusal recipient.
    ///
    /// The recipient receives the complete original User, including its sender.
    /// Its capability is cloned for repeatable delivery; inputs and the actor
    /// need no Clone implementation. This is not a conversion of a populated
    /// queue. Use [`UnlimitedStash::new`] for deliberate unbounded retention.
    #[must_use]
    pub fn new(
        inner: B,
        limit: usize,
        refusals: R,
        route: fn(&B, &BehaviorMessage<B>) -> StashRoute,
    ) -> Self
    where
        B::Error: StaticallyInfallible,
        R: DeliveryRoute + Clone,
        R::Protocol:
            Protocol<Addr = BehaviorAddr<B>, Msg = User<BehaviorAddr<B>, BehaviorMessage<B>>>,
        R::Sends: SendsFor<B::Event>,
    {
        Self {
            queue: UnlimitedStash::new(inner, route),
            limit: InputLimit::new(limit, refusals),
        }
    }

    /// Number of original inputs currently held by this stash.
    #[must_use]
    pub fn held(&self) -> usize {
        self.queue.held()
    }
}

impl<B: Behavior<Ph = Never>, R> StashStatus for Stash<B, R> {
    fn stashed_messages(&self) -> usize {
        self.held()
    }
}

impl<B: Behavior<Ph = Never> + behavior::BehaviorBase, R> behavior::BehaviorBase for Stash<B, R> {
    type Base = B::Base;

    fn base(&self) -> &Self::Base {
        self.queue.base()
    }
}

impl<B, R> Behavior for Stash<B, R>
where
    B: Behavior<Ph = Never>,
    B::Error: StaticallyInfallible,
    R: DeliveryRoute + Clone,
    R::Protocol: Protocol<Addr = BehaviorAddr<B>, Msg = User<BehaviorAddr<B>, BehaviorMessage<B>>>,
    R::Sends: SendsFor<B::Event>,
{
    type Protocol = B::Protocol;
    type Event = B::Event;
    type Sends = StashSends<B::Sends, R::Sends>;
    type Ph = Never;
    type Error = B::Error;
    type Birth = B::Birth;

    fn init(&mut self, _: behavior::InitializationTurn) -> BehaviorActed<Self> {
        let actions = behavior::initialize(&mut self.queue)?;
        Ok(actions.map_sends(|actor| StashSends {
            actor,
            refusals: R::Sends::empty(),
        }))
    }

    fn transition(&mut self, _: behavior::ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let actions = match event.into_user() {
            Ok(user) => {
                let route = self.queue.route(&user.message);
                if matches!(route, StashRoute::Stash) {
                    return Ok(Actions::new(
                        StashSends {
                            actor: B::Sends::empty(),
                            refusals: self.limit.hold(&mut self.queue.held, user),
                        },
                        Creations::empty(),
                        Step::Continue,
                    ));
                }
                self.queue.receive(user, route)
            }
            Err(other) => behavior::delegate_transition(&mut self.queue, other),
        }?;
        Ok(actions.map_sends(|actor| StashSends {
            actor,
            refusals: R::Sends::empty(),
        }))
    }
}

mod sealed {
    pub trait StaticallyInfallible {}
}

/// Statically proven uninhabited transition error accepted by both stash policies.
///
/// The trait is sealed: replay safety depends on the error being genuinely
/// impossible, so downstream code cannot assert the capability for an
/// inhabited type.
#[diagnostic::on_unimplemented(
    message = "stash replay requires an infallible inner behavior",
    label = "this error type is not supported for infallible replay",
    note = "use Never for the inner transition error; replay cannot undo actions from earlier messages"
)]
pub trait StaticallyInfallible: sealed::StaticallyInfallible {}

impl sealed::StaticallyInfallible for Never {}
impl StaticallyInfallible for Never {}

/// What a stash does with one arriving message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StashRoute {
    /// Hold the message behind every message that is already held.
    Stash,
    /// Hand the message to the inner behavior and hold nothing more or less.
    Deliver,
    /// Hand the message to the inner behavior first, then replay the held
    /// messages in arrival order.
    ///
    /// Each replayed message is routed again, so it can return to the stash. If
    /// the inner behavior stops on the releasing message, nothing is replayed.
    Release,
}

/// Semantic observation of the outermost composed stash, independent of its
/// structural nesting depth.
pub trait StashStatus {
    fn stashed_messages(&self) -> usize;
}

/// Deliberately unbounded FIFO holding for an infallible inner fold.
///
/// Prefer [`Stash`] when original-input retention must be finite. This
/// explicit policy needs no refusal recipient, including for Never protocols
/// and compositions whose selector never holds an input.
///
/// Releasing one command may replay several retained mailbox inputs in one
/// transition. Because [`behavior::Actions`] has no rollback effect, a
/// fallible inner fold could reject after earlier replayed inputs had already
/// produced unreturnable actions. Such an inner behavior is therefore not a
/// valid `UnlimitedStash` composition:
///
/// ```compile_fail,E0277
/// struct Fallible;
/// impl behavior::Protocol for Fallible { type Addr = behavior::MailAddr; type Msg = (); }
/// impl behavior::Behavior for Fallible {
///     type Protocol = Self;
///     type Event = behavior::User<behavior::MailAddr, ()>;
///     type Sends = Vec<behavior::Never>;
///     type Ph = behavior::Never;
///     type Error = u8;
///     type Birth = behavior::NoBirths;
///     fn transition(&mut self, _: behavior::ActiveTurn, _: Self::Event) -> behavior::BehaviorActed<Self> {
///         Err(1)
///     }
/// }
/// fn route(_: &()) -> behavior_actors::StashRoute { behavior_actors::StashRoute::Release }
/// let _ = behavior_actors::UnlimitedStash::new(Fallible, |_, message| route(message));
/// ```
pub struct UnlimitedStash<B: Behavior> {
    inner: B,
    route: fn(&B, &behavior::BehaviorMessage<B>) -> StashRoute,
    held: VecDeque<User<behavior::BehaviorAddr<B>, behavior::BehaviorMessage<B>>>,
}

impl<B: Behavior> UnlimitedStash<B> {
    /// Take all held messages in arrival order, leaving this stash empty.
    ///
    /// Original senders and messages move to the caller without cloning.
    /// The inner behavior and routing policy stay unchanged. This operation
    /// does not replay messages or produce actor effects.
    ///
    /// Messages still in a runtime mailbox belong to that mailbox, not this
    /// stash. A second call returns an empty queue.
    ///
    /// With unwinding panics, a replay selector retains its borrowed original;
    /// inner execution retains only originals not yet delegated to it. Neither
    /// case rolls back inner mutations or recovers consumed inputs or Actions
    /// that the panicking transition never returned. Aborts are not recoverable.
    #[must_use]
    pub fn take(
        &mut self,
    ) -> VecDeque<User<behavior::BehaviorAddr<B>, behavior::BehaviorMessage<B>>> {
        core::mem::take(&mut self.held)
    }
}

impl<B: Behavior<Ph = Never>> UnlimitedStash<B> {
    /// Wrap `inner` with `route`, a pure decision over the actual inner state and message.
    ///
    /// Stashed messages retain FIFO order and ownership until a later
    /// [`StashRoute::Release`]. Each replay borrows the state returned by the
    /// preceding inner transition; the route must perform no effect.
    /// Construction performs no transition or runtime
    /// operation.
    #[must_use]
    pub fn new(inner: B, route: fn(&B, &behavior::BehaviorMessage<B>) -> StashRoute) -> Self
    where
        B::Error: StaticallyInfallible,
    {
        Self {
            inner,
            route,
            held: VecDeque::new(),
        }
    }

    #[must_use]
    pub fn held(&self) -> usize {
        self.held.len()
    }

    fn route(&self, message: &behavior::BehaviorMessage<B>) -> StashRoute {
        (self.route)(&self.inner, message)
    }
}

impl<B: Behavior<Ph = Never>> StashStatus for UnlimitedStash<B> {
    fn stashed_messages(&self) -> usize {
        self.held()
    }
}

impl<B> behavior::BehaviorBase for UnlimitedStash<B>
where
    B: Behavior<Ph = Never> + behavior::BehaviorBase,
{
    type Base = B::Base;

    fn base(&self) -> &Self::Base {
        self.inner.base()
    }
}

impl<B, A, Sends, Br> UnlimitedStash<B>
where
    A: Address,
    Sends: SendEffects + behavior::SendsFor<B::Event>,
    Br: BirthMode,
    B: Behavior<Ph = Never, Sends = Sends, Birth = Br>,
    B::Error: StaticallyInfallible,
    B::Protocol: behavior::Protocol<Addr = A>,
{
    fn receive(
        &mut self,
        user: User<behavior::BehaviorAddr<B>, behavior::BehaviorMessage<B>>,
        route: StashRoute,
    ) -> Result<Actions<behavior::BehaviorAddr<B>, Never, B::Sends, B::Birth>, B::Error> {
        match route {
            StashRoute::Stash => {
                self.held.push_back(user);
                Ok(Actions::cont())
            }
            StashRoute::Deliver => behavior::delegate_transition(
                &mut self.inner,
                B::Event::user(user.from, user.message),
            ),
            StashRoute::Release => {
                let mut actions = behavior::delegate_transition(
                    &mut self.inner,
                    B::Event::user(user.from, user.message),
                )?;
                if !matches!(actions.become_, Step::Stop(_)) {
                    self.drain_into(&mut actions)?;
                }
                Ok(actions)
            }
        }
    }

    fn drain_into(
        &mut self,
        acc: &mut Actions<behavior::BehaviorAddr<B>, Never, B::Sends, B::Birth>,
    ) -> Result<(), B::Error> {
        let mut inputs = HeldInputs {
            unread: core::mem::take(&mut self.held),
            held: &mut self.held,
        };
        while let Some(user) = inputs.unread.front() {
            let route = (self.route)(&self.inner, &user.message);
            let Some(user) = inputs.unread.pop_front() else {
                break;
            };
            match route {
                StashRoute::Stash => inputs.held.push_back(user),
                StashRoute::Deliver | StashRoute::Release => {
                    let actions = behavior::delegate_transition(
                        &mut self.inner,
                        B::Event::user(user.from, user.message),
                    )?;
                    acc.sends.append(actions.sends);
                    acc.creates.extend(actions.creates);
                    if let Step::Stop(exit) = actions.become_ {
                        acc.become_ = Step::Stop(exit);
                        return Ok(());
                    }
                }
            }
        }
        Ok(())
    }
}

impl<B, A, Sends, Br> Behavior for UnlimitedStash<B>
where
    A: Address,
    Sends: SendEffects + behavior::SendsFor<B::Event>,
    Br: BirthMode,
    B: Behavior<Ph = Never, Sends = Sends, Birth = Br>,
    B::Error: StaticallyInfallible,
    B::Protocol: behavior::Protocol<Addr = A>,
{
    type Protocol = B::Protocol;
    type Event = B::Event;
    type Sends = Sends;
    type Ph = Never;
    type Error = B::Error;
    type Birth = Br;

    fn init(
        &mut self,
        _: behavior::InitializationTurn,
    ) -> Result<Actions<A, Never, Sends, Br>, Self::Error> {
        behavior::initialize(&mut self.inner)
    }

    fn transition(
        &mut self,
        _: behavior::ActiveTurn,
        event: B::Event,
    ) -> Result<Actions<A, Never, Sends, Br>, Self::Error> {
        let user = match event.into_user() {
            Ok(user) => user,
            Err(other) => return behavior::delegate_transition(&mut self.inner, other),
        };
        let route = self.route(&user.message);
        self.receive(user, route)
    }
}
