//! Direct, consuming behavior activation.

use behavior::Actions;
use behavior::Behavior;
use behavior::BehaviorBase;
use behavior::{BehaviorActed, Here, InjectEvent, UserEvent, delegate_transition};

/// An initialized behavior and the effects that must be interpreted before
/// its first mailbox turn.
pub struct Initialized<B: Behavior> {
    /// The activated behavior; only this value can fold mailbox events.
    pub behavior: Active<B>,
    /// Ordered initialization effects that the Driver interprets before the
    /// first mailbox event.
    pub actions: Actions<behavior::BehaviorAddr<B>, B::Ph, B::Sends, B::Birth>,
}

/// A behavior whose initialization fold has completed exactly once.
///
/// `Active<B>` does not implement [`Behavior`], so initialization cannot be
/// repeated through the public API:
///
/// ```compile_fail,E0277
/// struct Counter;
/// impl behavior::Protocol for Counter {
///     type Addr = behavior::MailAddr;
///     type Msg = u8;
/// }
/// impl behavior::Behavior for Counter {
///     type Protocol = Self;
///     type Event = behavior::User<behavior::MailAddr, u8>;
///     type Sends = behavior::NoSends;
///     type Ph = behavior::Never;
///     type Error = behavior::Never;
///     type Birth = behavior::NoBirths;
///     fn transition(
///         &mut self,
///         _: behavior::ActiveTurn,
///         _: Self::Event,
///     ) -> behavior::BehaviorActed<Self> {
///         Ok(behavior::Actions::cont())
///     }
/// }
/// let active = behavior_actors::Activate::initialize(Counter).unwrap().behavior;
/// behavior_actors::Activate::initialize(active);
/// ```
pub struct Active<B: Behavior> {
    behavior: B,
}

impl<B: Behavior> Active<B> {
    #[cfg(test)]
    pub(crate) const fn uninitialized_for_test(behavior: B) -> Self {
        Self { behavior }
    }

    /// Borrow the activated definition.
    ///
    /// The borrow is read-only: folding still goes through
    /// [`Self::transition`], [`Self::receive`], [`Self::on`] and
    /// [`Self::on_path`].
    #[must_use]
    pub const fn definition(&self) -> &B {
        &self.behavior
    }

    /// Inspect the authored base behavior through any wrapper depth.
    #[must_use]
    pub fn base(&self) -> &B::Base
    where
        B: BehaviorBase,
    {
        self.behavior.base()
    }

    /// Return the number of messages held by a composed stash layer.
    #[must_use]
    pub fn stashed(&self) -> usize
    where
        B: crate::StashStatus,
    {
        self.behavior.stashed_messages()
    }

    /// Fold exactly one event after initialization.
    ///
    /// # Errors
    ///
    /// Returns the behavior's declared controlled transition failure.
    pub fn transition(&mut self, event: B::Event) -> BehaviorActed<B> {
        delegate_transition(&mut self.behavior, event)
    }

    /// Fold one user communication after initialization.
    ///
    /// # Errors
    ///
    /// Returns the behavior's declared controlled transition failure.
    pub fn receive(
        &mut self,
        from: behavior::BehaviorAddr<B>,
        message: behavior::BehaviorMessage<B>,
    ) -> BehaviorActed<B> {
        self.transition(B::Event::user(from, message))
    }

    /// Fold one statically supported semantic input after initialization.
    ///
    /// # Errors
    ///
    /// Returns the behavior's declared controlled transition failure.
    pub fn on<Input>(&mut self, input: Input) -> BehaviorActed<B>
    where
        B::Event: InjectEvent<Input, Here>,
    {
        self.transition(B::Event::inject_at(input))
    }

    /// Fold one semantic input through an explicitly proven structural path.
    pub fn on_path<Input, Path>(&mut self, input: Input) -> BehaviorActed<B>
    where
        B::Event: InjectEvent<Input, Path>,
    {
        self.transition(B::Event::inject_at(input))
    }
}

/// Consuming initialization for any concrete behavior definition.
///
/// This trait makes standalone catalogue templates directly usable without a
/// wrapper construction. Initialization is a lifecycle transition, not a
/// wrapper transformation.
///
/// A raw definition cannot use the active mailbox API:
///
/// ```compile_fail,E0599
/// struct Counter;
/// impl behavior::Protocol for Counter {
///     type Addr = behavior::MailAddr;
///     type Msg = u8;
/// }
/// impl behavior::Behavior for Counter {
///     type Protocol = Self;
///     type Event = behavior::User<behavior::MailAddr, u8>;
///     type Sends = behavior::NoSends;
///     type Ph = behavior::Never;
///     type Error = behavior::Never;
///     type Birth = behavior::NoBirths;
///     fn transition(
///         &mut self,
///         _: behavior::ActiveTurn,
///         _: Self::Event,
///     ) -> behavior::BehaviorActed<Self> {
///         Ok(behavior::Actions::cont())
///     }
/// }
/// let mut definition = Counter;
/// definition.receive(behavior::MailAddr(0), 1_u8);
/// ```
pub trait Activate: Behavior + Sized {
    /// Consume this definition, perform its one initialization fold, and
    /// return the active behavior together with the ordered initialization
    /// effects.
    ///
    /// # Errors
    ///
    /// Returns the behavior's controlled initialization failure. A failed
    /// definition is consumed and cannot be activated or retried.
    fn initialize(self) -> Result<Initialized<Self>, Self::Error> {
        let mut behavior = self;
        let actions = behavior::initialize(&mut behavior)?;
        Ok(Initialized {
            behavior: Active { behavior },
            actions,
        })
    }
}

impl<B: Behavior> Activate for B {}
