//! Validated entry capacity and named construction choices for a dynamic supervisor.

use core::marker::PhantomData;
use core::num::{NonZeroU64, NonZeroUsize};
use std::collections::HashMap;

use behavior::{Behavior, BehaviorAddr, CreationSequence, EndpointAddress};

use crate::EstablishedReplies;
use crate::diagnostic::DiagnosticDisposition;
use crate::lifecycle::ActorDrainPolicy;
use crate::proxy::StableProxy;
use crate::worker::{PositiveCapacity, StartupLimit, ZeroCapacity};

use super::{
    DirectoryProvenance, DynamicSupervisor, ServiceDirectory, SupervisorAvailability,
    UnexpectedExit,
};

/// Positive maximum number of entries retained by a dynamic supervisor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EntryCapacity {
    maximum: PositiveCapacity,
}

impl EntryCapacity {
    /// Validate a dynamic-supervisor entry capacity.
    ///
    /// # Errors
    ///
    /// Returns [`ZeroCapacity`] when `maximum` is zero.
    pub const fn new(maximum: usize) -> Result<Self, ZeroCapacity> {
        match PositiveCapacity::new(maximum) {
            Ok(maximum) => Ok(Self { maximum }),
            Err(zero) => Err(zero),
        }
    }

    /// Construct an entry capacity directly from an already-validated positive count.
    #[must_use]
    pub const fn from_non_zero(maximum: NonZeroUsize) -> Self {
        Self {
            maximum: PositiveCapacity::from_non_zero(maximum),
        }
    }

    /// Return the validated positive maximum as [`NonZeroUsize`].
    #[must_use]
    pub const fn get(self) -> NonZeroUsize {
        self.maximum.non_zero()
    }

    /// Return the validated positive maximum.
    #[must_use]
    pub const fn maximum(self) -> usize {
        self.maximum.get()
    }
}

/// All simultaneous choices for one bounded dynamic supervisor.
///
/// The directory owns retained service entries; startup bounds concurrent worker
/// work. Lifecycle and diagnostic routes remain distinct typed capabilities.
/// Construction consumes this product into the existing flat actor storage.
pub struct Config<LifecycleRoute, DiagnosticRoute> {
    /// Bound the number of retained service entries.
    pub entries: EntryCapacity,
    /// Bound concurrent worker startup.
    pub startup: StartupLimit,
    /// Select what happens after an unrequested worker stop.
    pub exit: UnexpectedExit,
    /// Select how the service graph drains during shutdown.
    pub shutdown: ActorDrainPolicy,
    /// Publish lifecycle events through this typed route.
    pub lifecycle: LifecycleRoute,
    /// Deliver complete diagnostics through a typed route or terminate.
    pub diagnostics: DiagnosticDisposition<DiagnosticRoute>,
}

/// Construct one empty dynamic supervisor from all named policy choices.
///
/// Capacity and startup limits are already validated by their owning values.
/// Construction performs no worker preparation or runtime effect.
/// Management replies use direct recipients without reply-protocol hosts.
///
/// # Panics
///
/// Panics only if the process-wide `u64` directory provenance counter is
/// exhausted.
#[must_use]
pub fn new<Key, Worker, LifecycleRoute, DiagnosticRoute>(
    config: Config<LifecycleRoute, DiagnosticRoute>,
) -> DynamicSupervisor<Key, Worker, LifecycleRoute, DiagnosticRoute, EstablishedReplies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    let Config {
        entries,
        startup,
        exit: unexpected_exit,
        shutdown: actor_drain,
        lifecycle,
        diagnostics,
    } = config;
    DynamicSupervisor {
        services: ServiceDirectory::new(),
        provenance: DirectoryProvenance::issue(),
        entries,
        startup,
        generations: Some(NonZeroU64::MIN),
        operations: Some(NonZeroU64::MIN),
        creations: CreationSequence::new(),
        unexpected_exit,
        availability: SupervisorAvailability::Accepting(actor_drain),
        early_exits: HashMap::default(),
        lifecycle,
        diagnostics,
        replies: PhantomData,
    }
}

impl<Key, Worker, LifecycleRoute, DiagnosticRoute, Replies>
    DynamicSupervisor<Key, Worker, LifecycleRoute, DiagnosticRoute, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    /// Select the [`ReplyChannel`](crate::ReplyChannel) used for management and query replies.
    #[must_use]
    pub fn with_replies<NextReplies>(
        self,
    ) -> DynamicSupervisor<Key, Worker, LifecycleRoute, DiagnosticRoute, NextReplies> {
        DynamicSupervisor {
            services: self.services,
            provenance: self.provenance,
            entries: self.entries,
            startup: self.startup,
            generations: self.generations,
            operations: self.operations,
            creations: self.creations,
            unexpected_exit: self.unexpected_exit,
            availability: self.availability,
            early_exits: self.early_exits,
            lifecycle: self.lifecycle,
            diagnostics: self.diagnostics,
            replies: PhantomData,
        }
    }
}

#[cfg(test)]
mod tests {
    use core::num::NonZeroUsize;

    use super::EntryCapacity;
    use crate::worker::ZeroCapacity;

    #[test]
    fn entry_capacity_validates_positive_counts_and_exposes_exact_getters() {
        assert_eq!(EntryCapacity::new(0), Err(ZeroCapacity));

        let checked = EntryCapacity::new(5).expect("positive entry capacity");
        assert_eq!(checked.get().get(), 5);
        assert_eq!(checked.maximum(), 5);

        let direct = EntryCapacity::from_non_zero(NonZeroUsize::new(9).expect("9 > 0"));
        assert_eq!(direct.get().get(), 9);
        assert_eq!(direct.maximum(), 9);
    }
}
