//! Worker submissions and shared start contracts used by atomic aggregates.

use core::num::NonZeroU64;
use core::sync::atomic::{AtomicU64, Ordering};

use behavior::{
    Actions, Behavior, BehaviorAddr, ChildCreationOutcome, CreationId, CreationKind,
    CreationRejection, EndpointAddress, EstablishedActor, InterpreterFault, ItemSettlement, Never,
    RoutedCreation, SettledItem,
};

use crate::{Exit, StopOnShutdown, TerminalOutcome};

mod initialization;
mod limit;
mod preparation;
mod roster;

pub use initialization::{
    InitializationAttempt, InitializeWorker, WorkerInitializationFailure,
    WorkerInitializationOutcome, WorkerInitializationReport,
};
pub use preparation::{
    PendingWorkerPreparation, PrepareWorkers, StartingWorkerPreparation, WorkerPreparation,
    WorkerPreparationStarted, WorkerSource,
};
pub(in crate::templates) use preparation::{
    PreparationTicket, WorkerPreparationExpectation, WorkerPreparationOutcome,
    preparation_start_ticket,
};
pub(in crate::templates) use roster::prepare_initial_workers;
pub use roster::{InitialWorkerPreparation, InitialWorkerRejection};

static NEXT_WORKER_PROVENANCE: AtomicU64 = AtomicU64::new(1);

/// Private unforgeable capability provenance shared across worker attempts,
/// initialization attempts, and worker-preparation tickets.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(in crate::templates) struct WorkerProvenance(NonZeroU64);

impl WorkerProvenance {
    fn issue_from(counter: &AtomicU64) -> Self {
        // Memory ordering: `Relaxed` RMW is sufficient because `WorkerProvenance`
        // publishes no shared memory state; it requires only global uniqueness of
        // each issued `NonZeroU64` capability token across threads.
        let issued = counter
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .unwrap_or_else(|_| panic!("worker provenance counter exhausted"));
        let Some(provenance) = NonZeroU64::new(issued) else {
            panic!("worker provenance counter wrapped to zero");
        };
        Self(provenance)
    }

    pub(in crate::templates) fn issue() -> Self {
        Self::issue_from(&NEXT_WORKER_PROVENANCE)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::templates) enum StopKind {
    Normal,
    Abnormal,
}

pub(in crate::templates) const fn stop_kind<A>(outcome: &TerminalOutcome<A>) -> StopKind
where
    A: behavior::Address,
{
    match outcome {
        Ok(Exit::Normal | Exit::Collected) => StopKind::Normal,
        Ok(Exit::LinkDied(_) | Exit::SupervisionFailed(_)) | Err(_) => StopKind::Abnormal,
    }
}

/// Initialization actions retained together with an uncommitted worker.
#[doc(hidden)]
pub type HostedInitialization<W> = Actions<
    BehaviorAddr<W>,
    <W as Behavior>::Ph,
    <StopOnShutdown<W> as Behavior>::Sends,
    <W as Behavior>::Birth,
>;

/// An uncommitted worker returned together with initialization actions that
/// the host rejected before interpreting.
#[must_use = "a rejected worker and its initialization actions require custody"]
pub struct WorkerRecovery<W>
where
    W: Behavior,
{
    worker: W,
    initialization: HostedInitialization<W>,
}

impl<W> WorkerRecovery<W>
where
    W: Behavior,
    StopOnShutdown<W>: Behavior<Protocol = W::Protocol, Ph = W::Ph, Birth = W::Birth>,
{
    pub(in crate::templates) const fn new(
        worker: W,
        initialization: HostedInitialization<W>,
    ) -> Self {
        Self {
            worker,
            initialization,
        }
    }

    /// Transfer both affine values to Bombay's terminal custodian.
    #[must_use]
    pub fn into_retirement(self) -> (W, HostedInitialization<W>) {
        (self.worker, self.initialization)
    }
}

impl<W> core::fmt::Debug for WorkerRecovery<W>
where
    W: Behavior,
    StopOnShutdown<W>: Behavior<Protocol = W::Protocol, Ph = W::Ph, Birth = W::Birth>,
{
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_struct("WorkerRecovery")
            .finish_non_exhaustive()
    }
}

/// Complete rejection returned by one worker-creation attempt.
pub enum WorkerCreationRejection<W>
where
    W: Behavior,
{
    /// Creation did not commit and no worker definition survived for return.
    Unavailable { id: CreationId, kind: CreationKind },
    /// Bombay could not route the creator's child creation.
    NamespaceExhausted { worker: W },
    /// The worker's pure initialization transition rejected.
    WorkerRejected { worker: W, error: W::Error },
    /// The worker's pure initialization panicked before host commitment.
    WorkerPanicked { worker: W },
    /// Host establishment rejected after initialization produced actions.
    HostRejected {
        recovery: WorkerRecovery<W>,
        reason: CreationRejection,
    },
    /// The creation capability lawfully rejected and returned the worker.
    CreationRejected {
        worker: W,
        reason: CreationRejection,
    },
    /// The interpreter violated its creation contract and returned the worker.
    InterpreterCorrupt { worker: W, fault: InterpreterFault },
    /// Product traversal stopped before attempting this worker creation.
    InterpretationSkipped { worker: W },
}

impl<W> core::fmt::Debug for WorkerCreationRejection<W>
where
    W: Behavior,
    W::Error: core::fmt::Debug,
{
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Unavailable { id, kind } => formatter
                .debug_struct("Unavailable")
                .field("id", id)
                .field("kind", kind)
                .finish(),
            Self::NamespaceExhausted { .. } => formatter
                .debug_struct("NamespaceExhausted")
                .finish_non_exhaustive(),
            Self::WorkerRejected { error, .. } => formatter
                .debug_struct("WorkerRejected")
                .field("error", error)
                .finish_non_exhaustive(),
            Self::WorkerPanicked { .. } => formatter
                .debug_struct("WorkerPanicked")
                .finish_non_exhaustive(),
            Self::HostRejected { reason, .. } => formatter
                .debug_struct("HostRejected")
                .field("reason", reason)
                .finish_non_exhaustive(),
            Self::CreationRejected { reason, .. } => formatter
                .debug_struct("CreationRejected")
                .field("reason", reason)
                .finish_non_exhaustive(),
            Self::InterpreterCorrupt { fault, .. } => formatter
                .debug_struct("InterpreterCorrupt")
                .field("fault", fault)
                .finish_non_exhaustive(),
            Self::InterpretationSkipped { .. } => formatter
                .debug_struct("InterpretationSkipped")
                .finish_non_exhaustive(),
        }
    }
}

pub(in crate::templates) type WorkerCreationSettlement<W> = SettledItem<
    RoutedCreation<BehaviorAddr<W>, StopOnShutdown<W>>,
    ItemSettlement<
        RoutedCreation<BehaviorAddr<W>, StopOnShutdown<W>>,
        ChildCreationOutcome<StopOnShutdown<W>, behavior::ChildHead>,
        CreationRejection,
        Never,
    >,
>;

pub(in crate::templates) enum WorkerCreationOutcome<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>: Behavior<Protocol = W::Protocol>,
{
    Established(EstablishedActor<StopOnShutdown<W>>),
    Rejected(WorkerCreationRejection<W>),
}

#[cfg(test)]
mod creation_outcome_tests {
    use core::sync::atomic::AtomicU64;
    use std::panic::catch_unwind;

    use behavior::{
        Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorAddr, CreationKind,
        CreationRejection, CreationSequence, EndpointAddress, InterpreterFault, MailAddr, Never,
        NoBirths, NoSends, Protocol, User,
    };

    use super::{
        InitializationAttempt, WorkerAttempt, WorkerCreationOutcome, WorkerCreationRejection,
        WorkerProvenance, WorkerRecovery, WorkerSubmission,
    };
    use crate::StopOnShutdown;

    #[derive(Debug, Eq, PartialEq)]
    struct SampleWorker(u32);

    impl Protocol for SampleWorker {
        type Addr = MailAddr;
        type Msg = Never;
    }

    impl Behavior for SampleWorker {
        type Protocol = Self;
        type Event = User<MailAddr, Never>;
        type Sends = NoSends;
        type Ph = Never;
        type Error = &'static str;
        type Birth = NoBirths;

        fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
            match event.message {}
        }
    }

    #[expect(
        dead_code,
        reason = "compile contract for complete worker creation custody"
    )]
    fn settled_worker_outcome<W>(outcome: WorkerCreationOutcome<W>)
    where
        W: Behavior,
        BehaviorAddr<W>: EndpointAddress,
        StopOnShutdown<W>: Behavior<Protocol = W::Protocol>,
    {
        match outcome {
            WorkerCreationOutcome::Established(_) | WorkerCreationOutcome::Rejected(_) => {}
        }
    }

    #[test]
    fn worker_provenance_issues_unique_tokens_and_refuses_zero_or_exhaustion() {
        let counter = AtomicU64::new(u64::MAX - 1);
        let penultimate = WorkerProvenance::issue_from(&counter);
        assert_eq!(penultimate.0.get(), u64::MAX - 1);

        let exhausted = catch_unwind(|| WorkerProvenance::issue_from(&counter));
        assert!(exhausted.is_err());

        let zero_counter = AtomicU64::new(0);
        let zero = catch_unwind(|| WorkerProvenance::issue_from(&zero_counter));
        assert!(zero.is_err());

        let mut creations = CreationSequence::new();
        let creation = creations.issue().expect("first creation is available");
        let first = WorkerAttempt::issued(creation);
        let second = WorkerAttempt::issued(creation);
        assert_eq!(first.creation(), second.creation());
        assert_eq!(first, first.clone());
        assert_ne!(first, second);
        assert!(format!("{first:?}").contains("WorkerAttempt"));

        let init_attempt = InitializationAttempt::issued(&first);
        assert!(format!("{init_attempt:?}").contains("InitializationAttempt"));

        let submission = WorkerSubmission::new(SampleWorker(9));
        assert_eq!(submission.worker(), &SampleWorker(9));
        let unpacked_worker = submission.into_worker();
        assert_eq!(unpacked_worker, SampleWorker(9));

        let recovery = WorkerRecovery::new(SampleWorker(1), Actions::cont());
        assert!(format!("{recovery:?}").contains("WorkerRecovery"));
        let (recovered_worker, _) = recovery.into_retirement();
        assert_eq!(recovered_worker, SampleWorker(1));

        let rejections: [WorkerCreationRejection<SampleWorker>; 8] = [
            WorkerCreationRejection::Unavailable {
                id: creation,
                kind: CreationKind::Birth,
            },
            WorkerCreationRejection::NamespaceExhausted {
                worker: SampleWorker(2),
            },
            WorkerCreationRejection::WorkerRejected {
                worker: SampleWorker(3),
                error: "invalid config",
            },
            WorkerCreationRejection::WorkerPanicked {
                worker: SampleWorker(4),
            },
            WorkerCreationRejection::HostRejected {
                recovery: WorkerRecovery::new(SampleWorker(5), Actions::cont()),
                reason: CreationRejection::EnvironmentFailed,
            },
            WorkerCreationRejection::CreationRejected {
                worker: SampleWorker(6),
                reason: CreationRejection::EnvironmentFailed,
            },
            WorkerCreationRejection::InterpreterCorrupt {
                worker: SampleWorker(7),
                fault: InterpreterFault::CorruptTraversal,
            },
            WorkerCreationRejection::InterpretationSkipped {
                worker: SampleWorker(8),
            },
        ];
        for rejection in &rejections {
            assert!(!format!("{rejection:?}").is_empty());
        }
    }
}

pub(in crate::templates) fn settle_worker_creation<W>(
    settlement: WorkerCreationSettlement<W>,
) -> WorkerCreationOutcome<W>
where
    W: Behavior,
    BehaviorAddr<W>: EndpointAddress,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
{
    match settlement {
        SettledItem::Attempted(ItemSettlement::Accepted(created)) => match created {
            ChildCreationOutcome::Unavailable { id, kind } => {
                WorkerCreationOutcome::Rejected(WorkerCreationRejection::Unavailable { id, kind })
            }
            ChildCreationOutcome::Established(child) => {
                WorkerCreationOutcome::Established(child.into_parts().2)
            }
            ChildCreationOutcome::InitializationRejected { creation, error } => {
                WorkerCreationOutcome::Rejected(WorkerCreationRejection::WorkerRejected {
                    worker: recover_worker(creation),
                    error,
                })
            }
            ChildCreationOutcome::InitializationPanicked { creation } => {
                WorkerCreationOutcome::Rejected(WorkerCreationRejection::WorkerPanicked {
                    worker: recover_worker(creation),
                })
            }
            ChildCreationOutcome::HostRejected {
                creation,
                initialization,
                reason,
            } => WorkerCreationOutcome::Rejected(WorkerCreationRejection::HostRejected {
                recovery: WorkerRecovery::new(recover_worker(creation), initialization),
                reason,
            }),
        },
        SettledItem::Attempted(ItemSettlement::Rejected { item, reason }) => {
            WorkerCreationOutcome::Rejected(WorkerCreationRejection::CreationRejected {
                worker: recover_worker(item),
                reason,
            })
        }
        SettledItem::Attempted(ItemSettlement::Blocked {
            item: _,
            prerequisite,
        }) => match prerequisite {},
        SettledItem::Attempted(ItemSettlement::Corrupt { item, fault }) => {
            WorkerCreationOutcome::Rejected(WorkerCreationRejection::InterpreterCorrupt {
                worker: recover_worker(item),
                fault,
            })
        }
        SettledItem::Unattempted(item) => {
            WorkerCreationOutcome::Rejected(WorkerCreationRejection::InterpretationSkipped {
                worker: recover_worker(item),
            })
        }
    }
}

fn recover_worker<W>(creation: RoutedCreation<BehaviorAddr<W>, StopOnShutdown<W>>) -> W
where
    W: Behavior,
{
    let (creation, _) = creation.into_parts();
    let (_, worker, _) = creation.into_parts();
    worker.into_inner()
}

/// Exact non-forgeable evidence for one worker creation attempt.
#[derive(Clone, Eq, PartialEq)]
pub struct WorkerAttempt {
    creation: CreationId,
    provenance: WorkerProvenance,
}

impl WorkerAttempt {
    pub(in crate::templates) fn issued(creation: CreationId) -> Self {
        Self {
            creation,
            provenance: WorkerProvenance::issue(),
        }
    }

    /// Creator-local correlation for this worker attempt. This number is not
    /// actor identity or proof that creation committed.
    #[must_use]
    pub const fn creation(&self) -> CreationId {
        self.creation
    }
}

impl core::fmt::Debug for WorkerAttempt {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_struct("WorkerAttempt")
            .field("creation", &self.creation)
            .finish_non_exhaustive()
    }
}

/// Complete affine input for one worker start or replacement.
#[derive(Debug, Eq, PartialEq)]
pub struct WorkerSubmission<W> {
    pub(crate) worker: W,
}

impl<W> WorkerSubmission<W> {
    /// Prepare a worker definition for submission to a proxy, supervisor, or pool.
    #[must_use]
    pub const fn new(worker: W) -> Self {
        Self { worker }
    }

    /// Borrow the prepared worker definition.
    #[must_use]
    pub const fn worker(&self) -> &W {
        &self.worker
    }

    /// Consume the submission and return its worker definition.
    #[must_use]
    pub fn into_worker(self) -> W {
        self.worker
    }
}

/// One semantic role and its complete prepared worker submission.
#[derive(Debug, Eq, PartialEq)]
pub struct PreparedWorker<Role, W> {
    /// Application role owned by this worker relationship.
    pub role: Role,
    /// Worker behavior prepared for the role.
    pub submission: WorkerSubmission<W>,
}

pub use super::restart::{
    RestartLimit, RestartRelease, RestartReleaseError, RestartReleaseFailure, RestartWindowVerdict,
    SlidingRestartWindow,
};
pub use super::roster::{DuplicateRole, OrderedRoles};
pub use limit::StartupLimit;

/// Constrain a borrowed-role worker factory closure at construction so it can
/// be cloned across initial roster preparation and automatic recovery without
/// repeating the closure or annotating the borrowed role parameter.
#[must_use]
pub const fn role_factory<Role, Preparation, Factory>(factory: Factory) -> Factory
where
    Factory: FnMut(&Role) -> Preparation,
{
    factory
}
