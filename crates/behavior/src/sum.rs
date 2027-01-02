//! Binary sum of two behaviors that share one address namespace.
//!
//! An actor processes one communication at a time and designates the behavior
//! for the next one. [`SumBehavior`] is a derived Bombay construction over that
//! law: exactly one branch is live, every event of the live branch is folded by
//! that branch alone, and the branch's own [`Actions`] become the sum's actions
//! with its sends placed in the matching [`SumSends`] lane. The sum adds no
//! scheduling, lookup, or hidden effect.
//!
//! An event addressed to the branch that is not live is settled as a typed
//! interpreter request carrying the complete event. The actor never fails or
//! stops because of it. That disposition is a deliberate Bombay policy; the
//! actor model does not determine it.

use crate::actor::{NoBirthProtocols, NoBirths};
use crate::effects::{
    Actions, InterpreterRequest, InterpreterRequests, NoReturnToEmitter, OwnedItem, SendEffects,
    SumSends,
};
use crate::transition::Never;
use crate::transition::{
    ActiveTurn, Behavior, BehaviorActed, BehaviorAddr, InitializationTurn, MessageProtocol,
    Protocol, delegate_transition, initialize,
};
use crate::user_event::SumEvent;

/// Public message algebra of a [`SumBehavior`]: one branch's message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SumMessage<L, R> {
    /// A message for the left branch.
    Left(L),
    /// A message for the right branch.
    Right(R),
}

/// Stable public protocol of a [`SumBehavior`] over branch protocols `L` and
/// `R`: the shared address namespace of `L` and the message sum
/// [`SumMessage`] of both branch messages.
///
/// This is the existing zero-state [`MessageProtocol`] identity, not a second
/// nominal protocol. [`SumBehavior`] separately requires `R` to use the same
/// address namespace as `L`.
pub type SumProtocol<L, R> =
    MessageProtocol<<L as Protocol>::Addr, SumMessage<<L as Protocol>::Msg, <R as Protocol>::Msg>>;

/// Controlled failure of the live branch of a [`SumBehavior`].
///
/// A misrouted event is not an error; it is settled through
/// [`MisroutedSumEvent`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SumError<L, R> {
    /// The live left branch rejected its initialization or event.
    #[error("left branch failed")]
    Left(#[source] L),
    /// The live right branch rejected its initialization or event.
    #[error("right branch failed")]
    Right(#[source] R),
}

/// One complete event that arrived for the branch that is not live.
///
/// The request transfers custody of the exact event to the local interpreter,
/// which must accept it; nothing returns to the emitting actor. The variant
/// names the branch the event was addressed to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MisroutedSumEvent<L, R> {
    /// A left-branch event arrived while the right branch was live.
    Left(L),
    /// A right-branch event arrived while the left branch was live.
    Right(R),
}

impl<L, R> InterpreterRequest for MisroutedSumEvent<L, R> {
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

impl<L: Send, R: Send> OwnedItem for MisroutedSumEvent<L, R> {
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
}

/// Complete send product of a [`SumBehavior`].
///
/// `branches` holds the live branch's effects at their branch paths, and
/// `misrouted` holds settlement requests for events addressed to the branch
/// that is not live. Both lanes are interpreted at the sum's own event path,
/// `branches` first. A sum has no enclosing [`EventLayer`](crate::EventLayer),
/// so its own lane cannot use [`SendLayer`](crate::SendLayer), which descends
/// one `Inside` step to its inner effects.
#[derive(Debug, Clone, PartialEq, Eq, behavior_macros::Sends)]
pub struct SumBehaviorSends<Branches, Misrouted> {
    pub branches: Branches,
    pub misrouted: Misrouted,
}

/// Exactly one live behavior out of two that share an address namespace.
///
/// Events for the live branch are delegated to it unchanged, and its sends,
/// creations, termination, and error are preserved exactly. An event for the
/// other branch yields `Actions::cont()` carrying one [`MisroutedSumEvent`]
/// with the complete event. Initialization initializes the live branch only.
///
/// Branches are restricted to `Ph = Never` and `Birth = NoBirths`, which are
/// also the sum's phase and birth algebras.
///
/// ```
/// struct Count(u8);
/// impl behavior::Behavior for Count {
///     type Protocol = behavior::MessageProtocol<behavior::MailAddr, u8>;
///     type Event = behavior::User<behavior::MailAddr, u8>;
///     type Sends = Vec<u8>;
///     type Ph = behavior::Never;
///     type Error = behavior::Never;
///     type Birth = behavior::NoBirths;
///     fn transition(&mut self, _: behavior::ActiveTurn, event: Self::Event)
///         -> behavior::BehaviorActed<Self>
///     {
///         self.0 += event.message;
///         Ok(behavior::Actions::send(vec![self.0]))
///     }
/// }
/// let mut sum = behavior::SumBehavior::<Count, Count>::Left(Count(0));
/// let actions = behavior::delegate_transition(
///     &mut sum,
///     behavior::SumEvent::Left(behavior::User::new(behavior::MailAddr(1), 2)),
/// )
/// .unwrap();
/// assert_eq!(actions.sends.branches.left, [2]);
/// assert!(actions.sends.misrouted.is_empty());
/// ```
#[derive(Debug)]
pub enum SumBehavior<L, R> {
    /// The left branch is live.
    Left(L),
    /// The right branch is live.
    Right(R),
}

impl<L, R> Behavior for SumBehavior<L, R>
where
    L: Behavior<Ph = Never, Birth = NoBirths>,
    R: Behavior<Ph = Never, Birth = NoBirths>,
    R::Protocol: Protocol<Addr = BehaviorAddr<L>>,
{
    type Protocol = SumProtocol<L::Protocol, R::Protocol>;
    type Event = SumEvent<L::Event, R::Event>;
    type Sends = SumBehaviorSends<
        SumSends<L::Sends, R::Sends>,
        InterpreterRequests<MisroutedSumEvent<L::Event, R::Event>>,
    >;
    type Ph = Never;
    type Error = SumError<L::Error, R::Error>;
    type Birth = NoBirths;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        match self {
            Self::Left(left) => initialize(left)
                .map(|actions| actions.map_sends(|sends| live::<L, R>(SumSends::left(sends))))
                .map_err(SumError::Left),
            Self::Right(right) => initialize(right)
                .map(|actions| actions.map_sends(|sends| live::<L, R>(SumSends::right(sends))))
                .map_err(SumError::Right),
        }
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match (self, event) {
            (Self::Left(left), SumEvent::Left(event)) => delegate_transition(left, event)
                .map(|actions| actions.map_sends(|sends| live::<L, R>(SumSends::left(sends))))
                .map_err(SumError::Left),
            (Self::Right(right), SumEvent::Right(event)) => delegate_transition(right, event)
                .map(|actions| actions.map_sends(|sends| live::<L, R>(SumSends::right(sends))))
                .map_err(SumError::Right),
            (Self::Right(_), SumEvent::Left(event)) => Ok(Actions::send(misrouted::<L, R>(
                MisroutedSumEvent::Left(event),
            ))),
            (Self::Left(_), SumEvent::Right(event)) => Ok(Actions::send(misrouted::<L, R>(
                MisroutedSumEvent::Right(event),
            ))),
        }
    }
}

fn live<L, R>(
    branches: SumSends<L::Sends, R::Sends>,
) -> SumBehaviorSends<
    SumSends<L::Sends, R::Sends>,
    InterpreterRequests<MisroutedSumEvent<L::Event, R::Event>>,
>
where
    L: Behavior,
    R: Behavior,
{
    SumBehaviorSends {
        branches,
        misrouted: InterpreterRequests::empty(),
    }
}

fn misrouted<L, R>(
    event: MisroutedSumEvent<L::Event, R::Event>,
) -> SumBehaviorSends<
    SumSends<L::Sends, R::Sends>,
    InterpreterRequests<MisroutedSumEvent<L::Event, R::Event>>,
>
where
    L: Behavior,
    R: Behavior,
{
    SumBehaviorSends {
        branches: SumSends::empty(),
        misrouted: InterpreterRequests::one(event),
    }
}
