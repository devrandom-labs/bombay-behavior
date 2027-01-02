//! Semantic values and policies shared by direct-worker pools.

use core::fmt;
use core::num::{NonZeroU32, NonZeroU64};
use core::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use behavior::{
    Delivery, EndpointAddress, EstablishedDelivery, EstablishedRecipient, ExactDeliveryReason,
    InterpreterRequest, InterpreterRequests, LogicalDeliveryReason, NoReturnToEmitter, OwnedItem,
    Protocol, Recipient, SendEffects,
};

use crate::worker::{RecoveryOrdinal, RoleName};
use crate::{ReplyDelivery, ReplyRoute, ShutdownId};

#[cfg(test)]
pub(crate) mod assignment;
#[cfg(not(test))]
mod assignment;
mod fair_queue;
pub mod fifo;
pub mod keyed;
mod policy;
mod worker;

#[cfg(test)]
pub(crate) use worker::startup_pool_correlation;

pub use assignment::{
    AssignWorker, Assignment, AssignmentReceipt, Completion, JobId, SubmissionId,
};
use fair_queue::{DwellClock, FairQueue, Queued, QueuedWork};
pub use fair_queue::{QueueDwell, ZeroDwell};
use keyed::BindingGeneration;
pub use policy::{BacklogCapacity, PoolFailureReaction, PoolRecovery, RecoveryPolicy};
use policy::{PoolRecoveryState, RecoveryEligibility, WorkerRecoveryDecision};

static NEXT_POOL_PROVENANCE: AtomicU64 = AtomicU64::new(1);

/// Zero-allocation unforgeable provenance token shared across pool job,
/// completion, and binding-generation authorities.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct PoolProvenance(NonZeroU64);

impl PoolProvenance {
    fn issue() -> Self {
        // Memory ordering: `Relaxed` RMW is sufficient because `PoolProvenance`
        // publishes no dependent shared state; it requires only global uniqueness
        // of each issued `NonZeroU64` provenance token across threads.
        let issued = NEXT_POOL_PROVENANCE
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .unwrap_or_else(|_| panic!("pool provenance counter exhausted"));
        let Some(provenance) = NonZeroU64::new(issued) else {
            panic!("pool provenance counter wrapped to zero");
        };
        Self(provenance)
    }
}

/// Scheduling flow of one job. Jobs of one flow stay first-in, first-out.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct FlowId(u64);

impl FlowId {
    /// The single flow of an unfair queue.
    pub const SHARED: Self = Self(0);

    /// Name one flow. Equal names share one turn in the service order.
    #[must_use]
    pub const fn new(raw: u64) -> Self {
        Self(raw)
    }
}

/// Submission instant and scheduling flow, stamped where the caller submits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Admission {
    /// When the caller submitted. A queue dwell measured from here covers the
    /// wait in the pool's own mailbox.
    ///
    /// The instant must have been read from the monotonic clock; a later one
    /// than the present would return waiting jobs early.
    pub submitted_at: Instant,
    /// Scheduling flow within a FIFO pool; [`FlowId::SHARED`] keeps one order
    /// for all jobs. A keyed pool ignores it and serves one flow per binding.
    pub flow: FlowId,
}

impl Admission {
    /// Submit at `submitted_at` in the one shared flow.
    #[must_use]
    pub const fn at(submitted_at: Instant) -> Self {
        Self {
            submitted_at,
            flow: FlowId::SHARED,
        }
    }
}

/// Unsealed destination capability for direct-worker pool customer outcomes.
///
/// A pool clones its customer capability once on job acceptance (delivering the
/// immediate `Accepted` outcome while retaining the capability for the later
/// terminal outcome). Runtimes whose workers already carry direct reply tokens
/// may implement this trait for a lightweight local sink returning
/// [`InterpreterRequests::empty`] on `Accepted` and `Completed`, eliminating
/// intermediate outcome-settler actors.
pub trait CustomerSink<Outcome>: Clone + Sized {
    /// Concrete send effect produced by delivering one pool outcome.
    type Sends: SendEffects;

    /// Stage delivery of an accepted or terminal pool outcome.
    fn deliver(self, outcome: Outcome) -> Self::Sends;

    /// Stage delivery of a synchronously rejected submission outcome.
    ///
    /// Defaults to [`Self::deliver`]. [`ReplyRoute`] overrides this to retain
    /// both the cloned target delivery and original route custody on rejection.
    fn deliver_rejected(self, outcome: Outcome) -> Self::Sends {
        self.deliver(outcome)
    }
}

impl<P> CustomerSink<P::Msg> for EstablishedRecipient<P>
where
    P: Protocol,
    P::Addr: EndpointAddress,
{
    type Sends = Vec<EstablishedDelivery<P>>;

    fn deliver(self, outcome: P::Msg) -> Self::Sends {
        vec![EstablishedDelivery::new(self, outcome)]
    }
}

impl<P> CustomerSink<P::Msg> for Recipient<P>
where
    P: Protocol,
{
    type Sends = Vec<Delivery<P>>;

    fn deliver(self, outcome: P::Msg) -> Self::Sends {
        vec![Delivery::new(self, outcome)]
    }
}

impl<P> CustomerSink<P::Msg> for ReplyRoute<P>
where
    P: Protocol,
    P::Addr: EndpointAddress,
{
    type Sends = InterpreterRequests<CustomerDelivery<P>>;

    fn deliver(self, outcome: P::Msg) -> Self::Sends {
        InterpreterRequests::one(CustomerDelivery::outcome(self, outcome))
    }

    fn deliver_rejected(self, outcome: P::Msg) -> Self::Sends {
        InterpreterRequests::one(CustomerDelivery::rejected(self, outcome))
    }
}

/// One customer outcome and every capability required if delivery rejects.
///
/// Ordinary accepted and terminal outcomes consume their sole customer route
/// as the delivery target. A synchronously rejected keyed submission instead
/// uses a cloned target and retains the original customer route in this action.
/// A rejecting interpreter therefore returns both capabilities together.
#[must_use = "customer delivery must be interpreted or retained"]
pub enum CustomerDelivery<P>
where
    P: Protocol,
    P::Addr: EndpointAddress,
{
    /// One outcome targeting a logical customer.
    Logical {
        /// Concrete logical delivery.
        delivery: Delivery<P>,
    },
    /// One outcome targeting an exact customer.
    Established {
        /// Concrete exact delivery.
        delivery: EstablishedDelivery<P>,
    },
    /// One rejected submission targeting a clone of a logical customer.
    RejectedLogical {
        /// Concrete delivery using the cloned target.
        delivery: Delivery<P>,
        /// Original unchanged customer route.
        customer: ReplyRoute<P>,
    },
    /// One rejected submission targeting a clone of an exact customer.
    RejectedEstablished {
        /// Concrete delivery using the cloned target.
        delivery: EstablishedDelivery<P>,
        /// Original unchanged customer route.
        customer: ReplyRoute<P>,
    },
}

impl<P> CustomerDelivery<P>
where
    P: Protocol,
    P::Addr: EndpointAddress,
{
    fn outcome(route: ReplyRoute<P>, outcome: P::Msg) -> Self {
        match route {
            ReplyRoute::Logical(to) => Self::Logical {
                delivery: Delivery::new(to, outcome),
            },
            ReplyRoute::Established(to) => Self::Established {
                delivery: EstablishedDelivery::new(to, outcome),
            },
        }
    }

    fn rejected(route: ReplyRoute<P>, outcome: P::Msg) -> Self {
        match route.clone() {
            ReplyRoute::Logical(to) => Self::RejectedLogical {
                delivery: Delivery::new(to, outcome),
                customer: route,
            },
            ReplyRoute::Established(to) => Self::RejectedEstablished {
                delivery: EstablishedDelivery::new(to, outcome),
                customer: route,
            },
        }
    }
}

impl<P> InterpreterRequest for CustomerDelivery<P>
where
    P: Protocol,
    P::Addr: EndpointAddress,
{
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = behavior::BirthProtocol<P, behavior::NoBirthProtocols>;
}

impl<P> OwnedItem for CustomerDelivery<P>
where
    P: Protocol<Addr: EndpointAddress + Send, Msg: Send>,
    <P::Addr as EndpointAddress>::Established<P>: Send,
{
    type Accepted = ();
    type Rejection = ReplyDelivery<LogicalDeliveryReason, ExactDeliveryReason>;
    type Prerequisite = behavior::Never;
}

/// What changed for one role.
enum RoleChange {
    RestartAdmitted { recovery: RecoveryOrdinal },
    Restarted { recovery: RecoveryOrdinal },
    Retired,
}

enum PoolLifecycleChange<Role> {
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
    /// [`StopPool`](PoolFailureReaction::StopPool), only the first of
    /// them in declaration order publishes this event. It is
    /// published for the failed role under both
    /// [`PoolFailureReaction`] choices. Pool
    /// shutdown itself, requested or caused by
    /// [`StopPool`](PoolFailureReaction::StopPool), drains the remaining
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
    const fn new(change: PoolLifecycleChange<Role>) -> Self {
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
mod lifecycle_tests {
    use super::{PoolLifecycle, PoolLifecycleChange, RoleChange};
    use crate::worker::RoleName;
    use crate::worker::{RecoveryCount, RecoveryOrdinal, RecoveryProposal};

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

/// Checked worker-shutdown correlation shared by direct-worker pools.
struct ShutdownSequence {
    next: Option<u64>,
}

impl ShutdownSequence {
    const fn new() -> Self {
        Self { next: Some(0) }
    }

    fn reserve(&mut self, count: usize) -> Option<Vec<ShutdownId>> {
        let mut next = self.next;
        let mut reserved = Vec::with_capacity(count);
        for _ in 0..count {
            let id = next?;
            reserved.push(ShutdownId(id));
            next = id.checked_add(1);
        }
        self.next = next;
        Some(reserved)
    }
}

#[cfg(test)]
mod shutdown_tests {
    use crate::ShutdownId;

    use super::ShutdownSequence;

    #[test]
    fn reserves_ordered_nonreused_batches() {
        let mut shutdowns = ShutdownSequence::new();

        let empty_batch = shutdowns.reserve(0);
        assert_eq!(empty_batch, Some(Vec::new()));
        let first_batch = shutdowns.reserve(3);
        assert_eq!(
            first_batch,
            Some(vec![ShutdownId(0), ShutdownId(1), ShutdownId(2)])
        );
        let second_batch = shutdowns.reserve(1);
        assert_eq!(second_batch, Some(vec![ShutdownId(3)]));
    }

    #[test]
    fn rejected_batch_preserves_the_next_id() {
        let mut shutdowns = ShutdownSequence {
            next: Some(u64::MAX),
        };

        let oversized_batch = shutdowns.reserve(2);
        assert_eq!(oversized_batch, None);
        let final_batch = shutdowns.reserve(1);
        assert_eq!(final_batch, Some(vec![ShutdownId(u64::MAX)]));
        let exhausted_batch = shutdowns.reserve(1);
        assert_eq!(exhausted_batch, None);
    }
}
