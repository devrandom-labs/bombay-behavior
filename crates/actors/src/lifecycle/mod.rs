//! Lifecycle observation and graceful-shutdown behaviors.

pub(crate) mod termination_monitor;

pub use crate::shutdown::{FinalizeOnShutdown, ShutdownEvent, ShutdownReaction, StopOnShutdown};
pub use crate::templates::ActorDrainPolicy;
pub use termination_monitor::{
    EstablishedTerminationMonitor, EstablishedTerminationReaction, EstablishedTerminationTarget,
    TerminationMonitorError, TerminationObservation,
};
