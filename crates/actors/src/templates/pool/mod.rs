//! Semantic values shared only by direct-worker pools.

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
pub(in crate::templates) use dwell::DwellClock;
pub use dwell::{QueueDwell, ZeroDwell};
pub(in crate::templates) use fair_queue::{FairQueue, Queued, QueuedWork};
pub use lifecycle::{PoolLifecycle, PoolLifecycleEvent};
pub(in crate::templates) use lifecycle::{PoolLifecycleChange, RoleChange};
pub use policy::{
    BacklogCapacity, FailOnInterruption, Interrupted, InterruptionPolicy, PoolFailureReaction,
    PoolRecovery, RecoveryPolicy, RetryOnInterruption,
};
pub(in crate::templates) use policy::{
    PoolRecoveryState, RecoveryEligibility, WorkerRecoveryDecision,
};
pub(in crate::templates) use shutdown::ShutdownSequence;
