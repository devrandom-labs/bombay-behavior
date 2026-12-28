//! Fundamental concrete behavior compositions.
//!
//! This module is the stable semantic home used by the Bombay façade. The
//! implementations remain split by construction so finite-state transitions,
//! initialization composition, forwarding, and deferred delivery do not form
//! a dumping ground.

mod delivery_route;
mod lifecycle_route;
mod message_adapter;
pub mod replies;

pub use crate::activation::{Activate, Active, Initialized};
pub use crate::machine::{Machine, Move};
pub use crate::retention::{InputLimit, InputRetention};
pub use crate::stash::{Stash, StashRoute, StashSends, StashStatus, UnlimitedStash};
pub use delivery_route::{
    DeliveryRoute, ReplyDeliveries, ReplyDelivery, ReplyRoute, SettledDeliveryRoute,
    SettledReplySends,
};
pub use lifecycle_route::LifecycleRoute;
pub(crate) use lifecycle_route::publish;
pub use message_adapter::MessageAdapter;
