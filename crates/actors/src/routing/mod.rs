//! Deterministic recipient selection and delivery-policy behaviors.
//!
//! Routing policies in this module select typed [`behavior::Recipient`]
//! values. Endpoint resolution, mailbox admission, delivery, and physical
//! backpressure remain runtime capabilities.

/// Ordered target deliveries followed by ordered factual outcomes.
///
/// Routing templates use this product when these are their complete and
/// semantically distinct effect lanes. Interpretation always exhausts
/// `deliveries` before beginning `outcomes`.
/// Unique typed requests can be appended with `Actions::with_send` through
/// generic products and behavior layers. Insertion changes only the selected
/// lane and preserves its prefix; it does not interpret or settle any effect.
///
/// An absent request capability remains unavailable:
///
/// ```compile_fail,E0277
/// let mut sends = behavior_actors::DeliveryOutcomes {
///     deliveries: Vec::<u8>::new(),
///     outcomes: Vec::<u32>::new(),
/// };
/// behavior::SendEffects::send(&mut sends, 7_u16);
/// ```
///
/// Repeated capabilities require an explicit static selection; inference does
/// not select the first matching field:
///
/// ```compile_fail,E0283
/// let mut sends = behavior_actors::DeliveryOutcomes {
///     deliveries: Vec::<u8>::new(),
///     outcomes: Vec::<u8>::new(),
/// };
/// behavior::SendEffects::send(&mut sends, 7_u8);
/// ```
///
/// A type alias does not establish a separate capability:
///
/// ```compile_fail,E0283
/// type Notices = Vec<u8>;
/// let mut sends = behavior_actors::DeliveryOutcomes {
///     deliveries: Notices::new(),
///     outcomes: Vec::<u8>::new(),
/// };
/// behavior::SendEffects::send(&mut sends, 7_u8);
/// ```
#[derive(behavior_macros::Sends)]
pub struct DeliveryOutcomes<Deliveries, OutcomeSends> {
    pub deliveries: Deliveries,
    pub outcomes: OutcomeSends,
}

mod batcher;
mod circuit_breaker;
mod rate_limiter;

pub use crate::composition::DiscardOutcome;
pub use batcher::{
    Batch, BatchLimits, BatchToken, Batcher, BatcherEvent, BatcherLifecycle, BatcherMessage,
    BatcherOutcome, BatcherRejection, BatcherSends, FlushCause,
};
pub use circuit_breaker::{
    BreakerAttempt, BreakerConfigError, BreakerError, BreakerMessage, BreakerOutcome, BreakerPhase,
    BreakerPolicy, BreakerRejection, BreakerReport, BreakerSends, CircuitBreaker, ClosedPhase,
    PartitionedBreakerMessage, PartitionedCircuitBreaker, ProbePhase, STANDARD_ATTEMPT_LEASE,
};
pub use rate_limiter::{
    RateLimiter, RateLimiterConfigError, RateLimiterMessage, RateLimiterOutcome, RatePolicy,
    RateTracker,
};
