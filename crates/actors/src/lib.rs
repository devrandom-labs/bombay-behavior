//! Reusable, pure actors and behavior compositions built on [`mod@behavior`].
//!
//! The public owners include [`supervisor`], [`pool`], [`proxy`], [`worker`], [`composition`],
//! [`lifecycle`], [`routing`], [`discovery`], [`time`],
//! [`persistence`], [`workflow`], and [`operations`]. Every template is a
//! deterministic fold from one concrete event sum to explicit typed
//! [`behavior::Actions`]. It performs no scheduling, delivery, allocation, observation,
//! persistence, or I/O itself. Those effects remain inputs and named output
//! lanes for Bombay's one universal Driver and statically selected Environment
//! interpreters.
//!
//! Public [`behavior::Protocol`] identity remains orthogonal to those internal event and
//! effect algebras. Concrete actor templates declare their protocol; transparent
//! wrappers preserve `B::Protocol` and do not become new recipient identities.
//! [`behavior::BirthProtocols`] projects each template's own protocol and
//! complete transitive staged-birth protocols into one closed structural
//! product. Delivery-only external protocols do not enter that product.
//! [`behavior::LogicalHostRequirements`] separately derives every intentional logical
//! destination from the concrete sends algebra and every transitive birth.
//! The projection preserves repeated occurrences and excludes exact,
//! creator-local, and interpreter-owned lanes; it is static proof metadata,
//! not a host registry or runtime lookup.
//!
//! Catalogue values and wrappers are constructed directly through their public
//! owning-type constructors. [`Activate`] consumes any concrete definition
//! into its one initialized [`Active`] state. Rust can infer wrapper stacks at
//! construction and spawn call sites; applications do not need to name types
//! such as deadlines around stashed state machines.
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
mod inputs;
mod retention;
#[cfg(test)]
mod runtime_address;
mod templates;
pub use templates::{ZeroCapacity, diagnostic, pool, proxy, supervisor, worker};
pub mod composition;
pub mod discovery;
pub mod lifecycle;
mod machine;
pub mod operations;
pub mod persistence;
mod protocol;
mod requirements;
pub mod routing;
mod shutdown;
mod stash;
mod termination;
pub mod time;
mod watch;
pub mod workflow;

pub use activation::{Activate, Active, Initialized};
pub use composition::{DeliveryRoute, MessageAdapter, ReplyDeliveries, ReplyDelivery, ReplyRoute};
pub(crate) use diagnostic::{DiagnosticAction, DiagnosticDisposition, DiagnosticRoute};
pub use discovery::{
    OfferedPublication, Presence, PresenceEntry, PresenceError, PresenceMessage, PresenceOutcome,
    PresencePhase, PresenceReply, PresenceReport, PresenceSends, PresenceVersion, PruneReason,
    PubSub, PubSubEvent, PubSubLifecycle, PubSubLimit, PubSubLimits, PubSubMessage, PubSubOutcome,
    PubSubSends, Publication, PublicationId, Registry, RegistryError, RegistryMessage,
    RegistryResult, ReplySink, Resolution, Resolver, ResolverConfigError, ResolverMessage,
    SlowSubscriber, Topic, TopicError, TopicMessage,
};
pub(crate) use lifecycle::ActorDrainPolicy;
pub use lifecycle::{
    BeginShutdownPhases, ChildCreationExpectation, ChildShutdownPhases, ChildShutdownPlanError,
    ChildTermination, DeclareShutdownPhase, EstablishedTerminationMonitor,
    EstablishedTerminationReaction, EstablishedTerminationTarget, FinishShutdownPhases,
    HeterogeneousShutdownCoordinator, HeterogeneousShutdownPlan, HeterogeneousShutdownSends,
    InstallShutdownPlan, LogicalTerminationTarget, NoShutdownTargets, PeerTermination,
    PropagateTermination, ReportShutdownPlan, ShutdownChoice, ShutdownCoordinator,
    ShutdownCoordinatorError, ShutdownCoordinatorEvent, ShutdownPlan, ShutdownPlanError,
    ShutdownState, ShutdownTargetAt, ShutdownTree, ShutdownTreeError, Task, TaskError, TaskMessage,
    TaskResult, TaskState, TerminalDisposition, TerminalPropagationPolicy,
    TerminalPropagationSends, TerminalPropagationState, TerminationMonitor,
    TerminationMonitorError, TerminationMonitorWith, TerminationObservation,
    TerminationObservationTarget, TerminationPropagationError, TerminationReaction,
    TerminationTarget, propagate_abnormal, propagate_all, shutdown_after_children, shutdown_target,
};
pub use machine::{Machine, MachineError, Move};
pub use operations::{
    ComponentHealth, ComponentHealthState, Configuration, ConfigurationError, ConfigurationMessage,
    ConfigurationState, ConfigurationVersion, DependencyReadiness, Feature, FeatureSet,
    FeatureStatus, Health, HealthError, HealthEvidence, HealthMessage, HealthReport, HealthStatus,
    ObservationVersion, Readiness, ReadinessError, ReadinessEvidence, ReadinessMessage,
    ReadinessReport, ReadinessStatus,
};
pub use persistence::{
    Cache, CacheConfigError, CacheConfiguration, CacheEntry, CacheMessage, CacheResult, CacheState,
};
pub use protocol::timer;
pub use protocol::{
    CancelObservation, ChildShutdownRejected, ChildShutdownRejection, ChildStopped,
    CreationResolved, EstablishedChild, EstablishedObservation, EstablishedShutdownResolved,
    InterpretEstablishedObservation, InterpretEstablishedShutdown, ObservationAuthority,
    ObservationId, ObservationOperation, ObservationRejection, ObservationRelationship,
    ObserveChild, ObserveCreation, ObserveEstablished, ObserveEstablishedCreation, ObservePeer,
    OwnedScheduleAfter, OwnedScheduleAt, OwnedTimerElapsed, OwnedTimerScheduled,
    PeerObservationRejection, PeerStopped, ScheduleAfter, ScheduleAfterRejection, ScheduleAt,
    ScheduleAtRejection, ShutdownChild, ShutdownEstablished, ShutdownId, ShutdownRejection,
    ShutdownRequested, TimerElapsed, TimerGeneration, TimerId, TimerScheduled, UnwatchPeer,
    established_child,
};
pub(crate) use proxy::{
    InitialWorkerOutcome, ProxyDrain, ProxyInputReceipt, ProxyInputResult, ProxyOperation,
    ProxyOperationId, ProxyOutcome, ProxyPhase, ReplacementOutcome, StableProxy, WorkerStartResult,
};
pub use retention::{InputLimit, InputRetention};
pub use routing::{
    AcknowledgementError, AcknowledgementInput, AcknowledgementMessage, AcknowledgementOutcome,
    AcknowledgementRecord, AcknowledgementState, Acknowledgements, Batch, BatchLimits, BatchToken,
    Batcher, BatcherEvent, BatcherLifecycle, BatcherMessage, BatcherOutcome, BatcherRejection,
    BatcherSends, BreakerAttempt, BreakerCompletion, BreakerConfigError, BreakerError,
    BreakerMessage, BreakerOutcome, BreakerPhase, BreakerRejection, BreakerSends, Buffer,
    BufferConfigError, BufferConfiguration, BufferMessage, BufferOutcome, BufferRejection,
    BufferState, Buffered, CircuitBreaker, ClosedPhase, ConsistentHash, CorrelationResult,
    CorrelationState, Correlator, CorrelatorError, CorrelatorMessage, Deduplicator,
    DeduplicatorConfigError, DeduplicatorMessage, DeduplicatorOutcome, DeduplicatorState,
    DeliveryOutcomes, FlushCause, LeastLoaded, Load, LoadEvidence, LoadObservation, LoadVersion,
    MemberEvidenceError, MemberToken, MemberTokenEvidence, MemberTokenObservation,
    MemberTokenVersion, OrderGate, OrderGateMessage, OrderGateOutcome, OrderGateState,
    OverflowPolicy, PartitionedBreakerMessage, PartitionedCircuitBreaker, PriorityQueue,
    PriorityQueueConfigError, PriorityQueueMessage, PriorityQueueOutcome, PriorityQueueRejection,
    PriorityQueueState, ProbePhase, RateLimiter, RateLimiterConfigError, RateLimiterMessage,
    RateLimiterOutcome, RatePolicy, RendezvousHash, RoundRobin, RouteKey, Router, RouterError,
    RouterMessage, RoutingObservationRejection, RoutingStrategy, Sequence, Sequencer,
    SequencerMessage, SequencerOutcome, SequencerState, WorkQueue, WorkQueueMessage,
    WorkQueueOutcome, WorkQueueRejection, WorkQueueSends, WorkQueueState,
};
pub use shutdown::{FinalizeOnShutdown, ShutdownEvent, ShutdownReaction, StopOnShutdown};
pub use stash::{Stash, StashRoute, StashSends, StashStatus, StaticallyInfallible, UnlimitedStash};
pub(crate) use supervisor::directory::{InterruptedWorker, WorkerChange};
pub use termination::{
    Crash, Exit, ReportTerminalOutcome, RestartDenial, SupervisionFailureReason, TerminalOutcome,
};
pub use time::{
    Deadline, DeadlineReaction, Lease, LeaseMessage, LeaseOutcome, LeaseRejection, LeaseRequest,
    LeaseSends, LeaseState, OneShot, Periodic, ReceiveTimeout, TimedEvent, TimedReaction,
};
pub use watch::{LinkReaction, Watch, WatchEvent, stop_on_abnormal_death};
pub use worker::WorkerCreationRejection;
pub(crate) use worker::{RestartReleaseFailure, StartupPlan, WorkerAttempt, WorkerSubmission};
pub use workflow::{
    Barrier, BarrierArrival, BarrierConfigError, BarrierError, BarrierGeneration,
    BarrierMembership, BarrierMessage, BarrierReleased, BarrierState, Latch, LatchMessage,
    LatchReleased, LatchState, Workflow, WorkflowConfigError, WorkflowDefinition, WorkflowError,
    WorkflowInput, WorkflowMessage, WorkflowOutcome, WorkflowRejection, WorkflowState,
    WorkflowStepState,
};
