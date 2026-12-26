//! Lifecycle messages published by one direct-worker pool.

use core::convert::Infallible;
use core::fmt;
use core::num::NonZeroU32;

use behavior::{
    Delivery, EndpointAddress, EstablishedDelivery, EstablishedRecipient, NoSends, Protocol,
    Recipient, SendEffects,
};

use crate::templates::restart::RecoveryOrdinal;
use crate::templates::roster::RoleName;
use crate::{DeliveryRoute, ReplyDeliveries, ReplyRoute};

mod sealed {
    pub trait PoolLifecycleRoute<Role, A> {}
}

pub(in crate::templates) enum PoolLifecycleChange {
    RestartAdmitted { recovery: RecoveryOrdinal },
    Restarted { recovery: RecoveryOrdinal },
    RoleRetired,
}

/// One lifecycle message published by a direct-worker pool.
///
/// The pool publishes one message for each of three transitions while it
/// operates. An initial worker start publishes nothing, and neither does a
/// worker that finishes a job and becomes ready for the next one.
///
/// [`PoolLifecycle::event`] exposes a borrowed application view without
/// requiring `Role: Clone`. Two messages are equal when their views are, and
/// `Debug` prints that view.
pub struct PoolLifecycle<Role> {
    role: RoleName<Role>,
    change: PoolLifecycleChange,
}

/// Borrowed exhaustive view of one pool lifecycle message.
///
/// `recovery` counts the replacements admitted for that role since the pool
/// started, beginning at one. It never restarts when the restart window moves.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PoolLifecycleEvent<'a, Role> {
    /// The restart limit accepted one prepared replacement worker.
    ///
    /// The replacement can still fail before it is ready, and pool shutdown can
    /// cancel it. [`Restarted`](Self::Restarted) is therefore not guaranteed to
    /// follow.
    RestartAdmitted {
        /// Role whose worker stopped.
        role: &'a Role,
        /// Position of this replacement among the role's admitted replacements.
        recovery: NonZeroU32,
    },
    /// An admitted replacement worker finished startup and became ready.
    ///
    /// A replacement that stops before it is ready never publishes this event,
    /// even when its readiness report arrives after the stop. Its role recovers
    /// again, which is a new admission, or retires.
    Restarted {
        /// Role that is ready again.
        role: &'a Role,
        /// The same value its [`RestartAdmitted`](Self::RestartAdmitted) carried.
        recovery: NonZeroU32,
    },
    /// The pool permanently gave up on one role while it was operating.
    ///
    /// This covers a stop that is not eligible for recovery, a refused restart,
    /// and a failed worker preparation, creation, or restart schedule. A worker
    /// whose start failed is shut down first. Its role then recovers or retires
    /// on that stop, as its recovery policy decides for any other stop.
    /// When one creation result fails several roles under
    /// [`StopPool`](super::PoolFailureReaction::StopPool), only the first of
    /// them in declaration order publishes this event. It is
    /// published for the failed role under both
    /// [`PoolFailureReaction`](super::PoolFailureReaction) choices. Pool
    /// shutdown itself, requested or caused by
    /// [`StopPool`](super::PoolFailureReaction::StopPool), drains the remaining
    /// roles and publishes nothing for them.
    RoleRetired {
        /// Role that no longer accepts work.
        role: &'a Role,
    },
}

impl<Role> PoolLifecycle<Role> {
    /// Inspect the complete lifecycle change while borrowing its role.
    #[must_use]
    pub fn event(&self) -> PoolLifecycleEvent<'_, Role> {
        let role = self.role.role();
        match self.change {
            PoolLifecycleChange::RestartAdmitted { recovery } => {
                PoolLifecycleEvent::RestartAdmitted {
                    role,
                    recovery: recovery.into(),
                }
            }
            PoolLifecycleChange::Restarted { recovery } => PoolLifecycleEvent::Restarted {
                role,
                recovery: recovery.into(),
            },
            PoolLifecycleChange::RoleRetired => PoolLifecycleEvent::RoleRetired { role },
        }
    }
}

impl<Role: fmt::Debug> fmt::Debug for PoolLifecycle<Role> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("PoolLifecycle")
            .field(&self.event())
            .finish()
    }
}

impl<Role: PartialEq> PartialEq for PoolLifecycle<Role> {
    fn eq(&self, other: &Self) -> bool {
        self.event() == other.event()
    }
}

impl<Role: Eq> Eq for PoolLifecycle<Role> {}

/// Publish one change through the configured route.
///
/// An unconfigured pool holds no route, so it neither clones the role nor
/// touches its send lane.
pub(in crate::templates) fn publish<Role, A, Route>(
    route: Option<&Route>,
    role: &RoleName<Role>,
    change: PoolLifecycleChange,
    lane: &mut Route::Sends,
) where
    Route: PoolLifecycleRoute<Role, A> + Clone,
{
    if let Some(route) = route {
        lane.append(route.clone().deliver(PoolLifecycle {
            role: role.clone(),
            change,
        }));
    }
}

/// Static lifecycle delivery product selected by the configured capability.
///
/// [`Infallible`] is the unconfigured choice: it has no value to deliver
/// through and its lane is [`NoSends`].
#[doc(hidden)]
pub trait PoolLifecycleRoute<Role, A>: sealed::PoolLifecycleRoute<Role, A> + Sized {
    type Sends: SendEffects;

    fn deliver(self, lifecycle: PoolLifecycle<Role>) -> Self::Sends;
}

impl<Role, A> sealed::PoolLifecycleRoute<Role, A> for Infallible {}

impl<Role, A> PoolLifecycleRoute<Role, A> for Infallible {
    type Sends = NoSends;

    fn deliver(self, _: PoolLifecycle<Role>) -> Self::Sends {
        match self {}
    }
}

impl<Role, P> sealed::PoolLifecycleRoute<Role, P::Addr> for Recipient<P> where
    P: Protocol<Msg = PoolLifecycle<Role>>
{
}

impl<Role, P> PoolLifecycleRoute<Role, P::Addr> for Recipient<P>
where
    P: Protocol<Msg = PoolLifecycle<Role>>,
{
    type Sends = Vec<Delivery<P>>;

    fn deliver(self, lifecycle: PoolLifecycle<Role>) -> Self::Sends {
        DeliveryRoute::deliver(self, lifecycle)
    }
}

impl<Role, P> sealed::PoolLifecycleRoute<Role, P::Addr> for EstablishedRecipient<P>
where
    P: Protocol<Msg = PoolLifecycle<Role>>,
    P::Addr: EndpointAddress,
{
}

impl<Role, P> PoolLifecycleRoute<Role, P::Addr> for EstablishedRecipient<P>
where
    P: Protocol<Msg = PoolLifecycle<Role>>,
    P::Addr: EndpointAddress,
{
    type Sends = Vec<EstablishedDelivery<P>>;

    fn deliver(self, lifecycle: PoolLifecycle<Role>) -> Self::Sends {
        DeliveryRoute::deliver(self, lifecycle)
    }
}

impl<Role, P> sealed::PoolLifecycleRoute<Role, P::Addr> for ReplyRoute<P>
where
    P: Protocol<Msg = PoolLifecycle<Role>>,
    P::Addr: EndpointAddress,
{
}

impl<Role, P> PoolLifecycleRoute<Role, P::Addr> for ReplyRoute<P>
where
    P: Protocol<Msg = PoolLifecycle<Role>>,
    P::Addr: EndpointAddress,
{
    type Sends = ReplyDeliveries<Delivery<P>, EstablishedDelivery<P>>;

    fn deliver(self, lifecycle: PoolLifecycle<Role>) -> Self::Sends {
        DeliveryRoute::deliver(self, lifecycle)
    }
}

#[cfg(test)]
mod tests {
    use super::{PoolLifecycle, PoolLifecycleChange};
    use crate::templates::restart::{RecoveryCount, RecoveryOrdinal, RecoveryProposal};
    use crate::templates::roster::RoleName;

    #[derive(Clone, Copy)]
    enum Change {
        Admitted(u32),
        Restarted(u32),
        Retired,
    }

    fn recovery(position: u32) -> RecoveryOrdinal {
        let mut count = RecoveryCount::new();
        for _ in 0..position {
            match count.propose() {
                RecoveryProposal::Available(proposal) => proposal.accept(),
                RecoveryProposal::Exhausted { .. } => panic!("a small recovery count is available"),
            }
        }
        count
            .latest()
            .unwrap_or_else(|| panic!("recoveries begin at one"))
    }

    /// Build a message with its own role allocation, as separate pools do.
    fn message(role: &'static str, change: Change) -> PoolLifecycle<&'static str> {
        PoolLifecycle {
            role: RoleName::new(role),
            change: match change {
                Change::Admitted(position) => PoolLifecycleChange::RestartAdmitted {
                    recovery: recovery(position),
                },
                Change::Restarted(position) => PoolLifecycleChange::Restarted {
                    recovery: recovery(position),
                },
                Change::Retired => PoolLifecycleChange::RoleRetired,
            },
        }
    }

    const DISTINCT: [(&str, Change); 7] = [
        ("search", Change::Admitted(1)),
        ("search", Change::Admitted(2)),
        ("search", Change::Restarted(1)),
        ("search", Change::Restarted(2)),
        ("search", Change::Retired),
        ("index", Change::Admitted(1)),
        ("index", Change::Retired),
    ];

    /// Compare two messages, requiring total equality of the message type.
    fn same<Message: Eq>(left: &Message, right: &Message) -> bool {
        left == right
    }

    #[test]
    fn messages_are_equal_exactly_when_role_change_and_recovery_agree() {
        for (left, (left_role, left_change)) in DISTINCT.into_iter().enumerate() {
            for (right, (right_role, right_change)) in DISTINCT.into_iter().enumerate() {
                let equal = same(
                    &message(left_role, left_change),
                    &message(right_role, right_change),
                );
                assert_eq!(equal, left == right, "messages {left} and {right}");
            }
        }
    }

    #[test]
    fn debug_prints_the_public_view() {
        let printed = [
            message("search", Change::Admitted(2)),
            message("search", Change::Restarted(2)),
            message("index", Change::Retired),
        ]
        .map(|message| format!("{message:?}"));
        assert_eq!(
            printed,
            [
                "PoolLifecycle(RestartAdmitted { role: \"search\", recovery: 2 })",
                "PoolLifecycle(Restarted { role: \"search\", recovery: 2 })",
                "PoolLifecycle(RoleRetired { role: \"index\" })",
            ]
        );
    }
}
