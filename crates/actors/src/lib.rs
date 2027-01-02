//! Reusable, pure actors and behavior compositions built on [`mod@behavior`].
//!
//! The public owners include [`supervisor`], [`pool`], [`proxy`], [`worker`], [`composition`],
//! [`lifecycle`], [`routing`], [`discovery`], and [`time`]. Every template is a
//! deterministic fold from one concrete event sum to explicit typed
//! [`behavior::Actions`]. It performs no scheduling, delivery, allocation, observation,
//! persistence, or I/O itself. Those effects remain inputs and named output
//! lanes for Bombay's one universal Driver and statically selected Environment
//! interpreters.
//!
//! Public [`behavior::Protocol`] identity remains orthogonal to those internal event and
//! effect algebras. Concrete actor templates declare their protocol; transparent
//! wrappers preserve `B::Protocol` and do not become new recipient identities.
//! [`behavior::LogicalDeliveryProtocols`] projects intentional logical
//! destinations from each concrete sends algebra, preserving repeated
//! occurrences and excluding exact, creator-local, and interpreter-owned lanes;
//! it is static proof metadata, not a host registry or runtime lookup.
//!
//! Catalogue values and wrappers are constructed directly through their public
//! owning-type constructors. [`Activate`] consumes any concrete definition
//! into its one initialized [`Active`] state. Rust can infer wrapper stacks at
//! construction and spawn call sites.
//! Correctness-sensitive cross-family orders use ordinary typed nesting and
//! actor communication. The repository's composition guide records their
//! construction, error, initialization, and effect-preservation laws.
//!
//! The top-level Bombay package is the ordinary application façade. Direct use
//! of this component crate is intended for interpreter implementation,
//! component tests, and advanced framework extension.
//!
//! Timer wrappers expose their shared event and reaction equations directly;
//! template-specific aliases do not create nominal distinctions.
//!
//! ```
//! fn accepts_timer_reactions<B: behavior::Behavior>(
//!     _: behavior_actors::TimedReaction<B>,
//!     _: behavior_actors::DeadlineReaction<B>,
//! ) {
//! }
//! ```
//!
//! Foundational algebra stays owned by the `bombay-behavior` package.
//!
//! ```compile_fail,E0425
//! fn unavailable(_: behavior_actors::Actions<
//!     behavior::MailAddr,
//!     behavior::Never,
//!     behavior::NoSends,
//!     behavior::NoBirths,
//! >) {}
//! ```

mod activation;
pub mod composition;
pub mod diagnostic;
pub mod discovery;
pub mod lifecycle;
pub mod pool;
mod protocol;
pub mod proxy;
mod retention;
pub mod routing;
#[cfg(test)]
mod runtime_address;
mod stash;
pub mod supervisor;
mod termination;
pub mod time;
pub mod worker;

pub use activation::{Activate, Active, Initialized};
pub use composition::{
    DeliveryRoute, DiscardOutcome, EstablishedReplies, LifecycleRoute, LogicalReplies,
    ReplyChannel, ReplyDelivery, ReplyRoute, ReplySink,
};
pub use diagnostic::{
    DiagnosticAccepted, DiagnosticAction, DiagnosticDisposition, DiagnosticRoute,
};
pub use discovery::{
    OfferedPublication, PruneReason, PubSub, PubSubEvent, PubSubLifecycle, PubSubLimit,
    PubSubLimits, PubSubMessage, PubSubOutcome, PubSubSends, Publication, PublicationId,
    SlowSubscriber,
};
pub use lifecycle::{
    ActorDrainPolicy, EstablishedTerminationMonitor, EstablishedTerminationReaction,
    EstablishedTerminationTarget, FinalizeOnShutdown, ShutdownEvent, ShutdownReaction,
    StopOnShutdown, TerminationMonitorError, TerminationObservation,
};
pub use pool::CustomerSink;
pub use protocol::timer;
pub use protocol::{
    CancelObservation, ChildShutdownRejected, ChildShutdownRejection, ChildStopped,
    CreationResolved, EstablishedObservation, EstablishedShutdownResolved,
    InterpretEstablishedObservation, InterpretEstablishedShutdown, ObservationAuthority,
    ObservationId, ObservationOperation, ObservationRejection, ObservationRelationship,
    ObserveChild, ObserveCreation, ObserveEstablished, ObserveEstablishedCreation, ObservePeer,
    OwnedScheduleAfter, OwnedScheduleAt, OwnedTimerElapsed, OwnedTimerScheduled,
    PeerObservationRejection, PeerStopped, ScheduleAfter, ScheduleAfterRejection, ScheduleAt,
    ScheduleAtRejection, ShutdownChild, ShutdownEstablished, ShutdownId, ShutdownRejection,
    ShutdownRequested, TimerElapsed, TimerGeneration, TimerId, TimerScheduled, UnwatchPeer,
};
pub(crate) use proxy::{
    InitialWorkerOutcome, ProxyDrain, ProxyInputReceipt, ProxyInputResult, ProxyOperation,
    ProxyOperationId, ProxyOutcome, ProxyPhase, ReplacementOutcome, StableProxy, WorkerStartResult,
};
pub use retention::{InputLimit, InputRetention};
pub use routing::{
    Batch, BatchLimits, BatchToken, Batcher, BatcherEvent, BatcherLifecycle, BatcherMessage,
    BatcherOutcome, BatcherRejection, BatcherSends, BreakerAttempt, BreakerConfigError,
    BreakerError, BreakerMessage, BreakerOutcome, BreakerPhase, BreakerPolicy, BreakerRejection,
    BreakerReport, BreakerSends, CircuitBreaker, ClosedPhase, DeliveryOutcomes, FlushCause,
    PartitionedBreakerMessage, PartitionedCircuitBreaker, ProbePhase, RateLimiter,
    RateLimiterConfigError, RateLimiterMessage, RateLimiterOutcome, RatePolicy, RateTracker,
    STANDARD_ATTEMPT_LEASE,
};
pub use stash::{Stash, StashRoute, StashSends, StashStatus, StaticallyInfallible, UnlimitedStash};
pub(crate) use supervisor::dynamic::{InterruptedWorker, WorkerChange};
pub use termination::{
    Crash, Exit, ReportTerminalOutcome, RestartDenial, SupervisionFailureReason, TerminalOutcome,
};
pub use time::{
    Deadline, DeadlineReaction, OneShot, Periodic, ReceiveTimeout, TimedEvent, TimedReaction,
};
pub(crate) use worker::{RestartReleaseFailure, WorkerAttempt, WorkerSubmission};
pub use worker::{WorkerCreationRejection, ZeroCapacity};

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
mod crate_readme {}
