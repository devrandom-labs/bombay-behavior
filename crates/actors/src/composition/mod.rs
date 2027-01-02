//! Fundamental concrete behavior compositions.
//!
//! This module is the stable semantic home used by the Bombay façade. The
//! implementations remain split by construction so initialization composition,
//! delivery routing, and deferred delivery do not form a dumping ground.

mod delivery_route;
mod lifecycle_route;

pub use crate::activation::{Activate, Active, Initialized};
pub use crate::retention::{InputLimit, InputRetention};
pub use crate::stash::{Stash, StashRoute, StashSends, StashStatus, UnlimitedStash};
pub use delivery_route::{
    DeliveryRoute, DiscardOutcome, EstablishedReplies, LogicalReplies, ReplyChannel, ReplyDelivery,
    ReplyRoute, ReplySink, SettledDeliveryRoute,
};
pub use lifecycle_route::LifecycleRoute;
pub(crate) use lifecycle_route::publish;
