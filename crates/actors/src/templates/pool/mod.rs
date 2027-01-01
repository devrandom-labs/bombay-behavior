//! Semantic values shared only by direct-worker pools.

use core::num::NonZeroU64;
use core::sync::atomic::{AtomicU64, Ordering};

mod admission;
pub(in crate::templates) mod assignment;
mod customer;
mod dwell;
mod fair_queue;
mod lifecycle;
mod policy;
pub mod queue;
pub mod router;
mod shutdown;
pub(in crate::templates) mod worker;

pub use admission::{Admission, FlowId};
pub use assignment::{AssignWorker, AssignmentReceipt};
pub use assignment::{Assignment, Completion, JobId, SubmissionId};
#[doc(hidden)]
pub use customer::CustomerDelivery;
pub use customer::CustomerSink;
pub(in crate::templates) use dwell::DwellClock;
pub use dwell::{QueueDwell, ZeroDwell};
pub(in crate::templates) use fair_queue::{FairQueue, Queued, QueuedWork};
pub use lifecycle::{PoolLifecycle, PoolLifecycleEvent};
pub(in crate::templates) use lifecycle::{PoolLifecycleChange, RoleChange};
pub use policy::{BacklogCapacity, PoolFailureReaction, PoolRecovery, RecoveryPolicy};
pub(in crate::templates) use policy::{
    PoolRecoveryState, RecoveryEligibility, WorkerRecoveryDecision,
};
pub(in crate::templates) use shutdown::ShutdownSequence;

static NEXT_POOL_PROVENANCE: AtomicU64 = AtomicU64::new(1);

/// Zero-allocation unforgeable provenance token shared across pool job,
/// completion, and binding-generation authorities.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(in crate::templates) struct PoolProvenance(NonZeroU64);

impl PoolProvenance {
    pub(in crate::templates) fn issue() -> Self {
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
