//! Typed topic subscription and fanout publication behaviors.
//!
//! These folds own application-visible subscription policy. Bombay Address
//! retains endpoint registration, generation authority, and physical
//! resolution.

mod pub_sub;

pub use pub_sub::{
    OfferedPublication, PruneReason, PubSub, PubSubEvent, PubSubLifecycle, PubSubLimit,
    PubSubLimits, PubSubMessage, PubSubOutcome, PubSubSends, Publication, PublicationId, ReplySink,
    SlowSubscriber,
};
