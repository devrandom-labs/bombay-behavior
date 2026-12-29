//! Lifecycle messages published by one direct-worker pool.

use core::fmt;
use core::num::NonZeroU32;

use super::router::BindingGeneration;
use crate::templates::restart::RecoveryOrdinal;
use crate::templates::roster::RoleName;

/// What changed for one role.
pub(in crate::templates) enum RoleChange {
    RestartAdmitted { recovery: RecoveryOrdinal },
    Restarted { recovery: RecoveryOrdinal },
    Retired,
}

pub(in crate::templates) enum PoolLifecycleChange<Role> {
    Role {
        role: RoleName<Role>,
        change: RoleChange,
    },
    BindingEvicted {
        generation: BindingGeneration,
    },
}

/// One lifecycle message published by a direct-worker pool.
///
/// The pool publishes one message for each of three role transitions while it
/// operates, and a keyed pool one for each binding it evicts to make room. An
/// initial worker start publishes nothing, and neither does a worker that
/// finishes a job and becomes ready for the next one.
///
/// [`PoolLifecycle::event`] exposes a borrowed application view without
/// requiring `Role: Clone`. Two messages are equal when their views are, and
/// `Debug` prints that view.
pub struct PoolLifecycle<Role> {
    change: PoolLifecycleChange<Role>,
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
    /// A keyed pool at binding capacity gave an idle binding's place to a new
    /// key.
    ///
    /// The evicted binding had no work in the pool. Its key is bound again, with
    /// a new generation, when it next submits.
    BindingEvicted {
        /// Generation of the removed binding.
        generation: &'a BindingGeneration,
    },
}

impl<Role> PoolLifecycle<Role> {
    pub(in crate::templates) const fn new(change: PoolLifecycleChange<Role>) -> Self {
        Self { change }
    }

    /// Inspect the complete lifecycle change while borrowing its values.
    #[must_use]
    pub fn event(&self) -> PoolLifecycleEvent<'_, Role> {
        match &self.change {
            PoolLifecycleChange::Role {
                role,
                change: RoleChange::RestartAdmitted { recovery },
            } => PoolLifecycleEvent::RestartAdmitted {
                role: role.role(),
                recovery: (*recovery).into(),
            },
            PoolLifecycleChange::Role {
                role,
                change: RoleChange::Restarted { recovery },
            } => PoolLifecycleEvent::Restarted {
                role: role.role(),
                recovery: (*recovery).into(),
            },
            PoolLifecycleChange::Role {
                role,
                change: RoleChange::Retired,
            } => PoolLifecycleEvent::RoleRetired { role: role.role() },
            PoolLifecycleChange::BindingEvicted { generation } => {
                PoolLifecycleEvent::BindingEvicted { generation }
            }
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

#[cfg(test)]
mod tests {
    use super::{PoolLifecycle, PoolLifecycleChange, RoleChange};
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
        PoolLifecycle::new(PoolLifecycleChange::Role {
            role: RoleName::new(role),
            change: match change {
                Change::Admitted(position) => RoleChange::RestartAdmitted {
                    recovery: recovery(position),
                },
                Change::Restarted(position) => RoleChange::Restarted {
                    recovery: recovery(position),
                },
                Change::Retired => RoleChange::Retired,
            },
        })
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
