//! What the submitting edge states about one job.

use std::time::Instant;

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
