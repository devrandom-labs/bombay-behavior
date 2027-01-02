//! Current state owned by one retained keyed service.

use core::num::NonZeroU64;

use behavior::{Behavior, BehaviorAddr, CreationId, EndpointAddress, EstablishedActor};

use crate::templates::proxy::{PendingProxyInput, ProxyOperationWitness};
use crate::{
    ChildStopped, ProxyOperation, ProxyOperationId, StableProxy, WorkerChange, WorkerSubmission,
};

use super::{DynamicStatus, WorkerChangeInterruption};

mod retirement;

pub(super) use retirement::{
    ProxyInputCustody, ProxyInputPurpose, ProxyRetirement, ProxyShutdown, RetiringWork,
};

pub(super) enum ServiceAvailability {
    Ready { worker: crate::WorkerAttempt },
    Empty { previous: crate::WorkerAttempt },
}

pub(super) enum WorkerChangeDisposition {
    Committed,
    Cancelled,
}

pub(super) enum DynamicEntryPhase<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    CreatingProxy {
        submission: WorkerSubmission<Worker>,
    },
    ShuttingDownProxyCreation,
    DrainingProxyCreationStop,
    WaitingForStartup {
        proxy: EstablishedActor<StableProxy<Worker>>,
        submission: WorkerSubmission<Worker>,
    },
    WaitingForProxyInput {
        proxy: EstablishedActor<StableProxy<Worker>>,
        pending: PendingProxyInput<Worker>,
    },
    WaitingForProxyOutcome {
        proxy: EstablishedActor<StableProxy<Worker>>,
        operation: ProxyOperationId,
    },
    CancellingProxyCreation,
    StoppingProxyCreation {
        start_operation: NonZeroU64,
        submission: crate::WorkerSubmission<Worker>,
    },
    Available {
        proxy: EstablishedActor<StableProxy<Worker>>,
        service: ServiceAvailability,
        latest: WorkerChangeDisposition,
    },
    ReplacementQueued {
        proxy: EstablishedActor<StableProxy<Worker>>,
        service: ServiceAvailability,
        submission: WorkerSubmission<Worker>,
    },
    ReplacementAwaitingReceipt {
        proxy: EstablishedActor<StableProxy<Worker>>,
        service: ServiceAvailability,
        witness: ProxyOperationWitness,
    },
    ReplacementAwaitingOutcome {
        proxy: EstablishedActor<StableProxy<Worker>>,
        service: ServiceAvailability,
        operation: ProxyOperationId,
    },
    Stopping {
        proxy: EstablishedActor<StableProxy<Worker>>,
        restorable: Option<ServiceAvailability>,
        shutdown: ProxyShutdown,
        stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
    },
    Retiring(ProxyRetirement<Worker>),
}

impl<Worker> DynamicEntryPhase<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) const fn occupies_startup(&self) -> bool {
        matches!(
            self,
            Self::WaitingForProxyInput { .. }
                | Self::WaitingForProxyOutcome { .. }
                | Self::ReplacementAwaitingReceipt { .. }
                | Self::ReplacementAwaitingOutcome { .. }
                | Self::Retiring(ProxyRetirement {
                    work: RetiringWork::Transferred {
                        input: ProxyInputCustody::AwaitingSettlement(_)
                            | ProxyInputCustody::AwaitingOutcome(_),
                        ..
                    },
                    ..
                })
        )
    }

    pub(super) const fn awaits_startup_slot(&self) -> bool {
        matches!(
            self,
            Self::WaitingForStartup { .. } | Self::ReplacementQueued { .. }
        )
    }

    pub(super) fn status(&self) -> DynamicStatus<Worker::Protocol> {
        match self {
            Self::CreatingProxy { .. } => DynamicStatus::CreatingProxy,
            Self::ShuttingDownProxyCreation | Self::DrainingProxyCreationStop => {
                DynamicStatus::Draining
            }
            Self::WaitingForStartup { .. } => DynamicStatus::WaitingForStartup,
            Self::WaitingForProxyInput { .. } | Self::WaitingForProxyOutcome { .. } => {
                DynamicStatus::AwaitingProxy
            }
            Self::CancellingProxyCreation { .. } => DynamicStatus::Cancelling,
            Self::StoppingProxyCreation { .. } => DynamicStatus::Stopping,
            Self::Available { proxy, service, .. } => match service {
                ServiceAvailability::Ready { .. } => DynamicStatus::Ready {
                    proxy: proxy.recipient(),
                },
                ServiceAvailability::Empty { .. } => DynamicStatus::Empty,
            },
            Self::ReplacementQueued { .. }
            | Self::ReplacementAwaitingReceipt { .. }
            | Self::ReplacementAwaitingOutcome { .. } => DynamicStatus::Replacing,
            Self::Stopping { .. } => DynamicStatus::Stopping,
            Self::Retiring(_) => DynamicStatus::Retiring,
        }
    }

    pub(super) fn shutdown(
        self,
        creation: CreationId,
        operation: NonZeroU64,
    ) -> (
        Self,
        Option<ProxyOperation<behavior::Here, Worker>>,
        Option<(
            NonZeroU64,
            WorkerChangeInterruption,
            WorkerSubmission<Worker>,
        )>,
    ) {
        match self {
            Self::CreatingProxy { submission } => (
                Self::ShuttingDownProxyCreation,
                None,
                Some((
                    operation,
                    WorkerChangeInterruption::SupervisorShutdown {
                        change: WorkerChange::Start,
                    },
                    submission,
                )),
            ),
            Self::StoppingProxyCreation {
                start_operation,
                submission,
            } => (
                Self::DrainingProxyCreationStop,
                None,
                Some((
                    start_operation,
                    WorkerChangeInterruption::ExplicitStop {
                        operation: operation.get(),
                    },
                    submission,
                )),
            ),
            phase => {
                let (creation, proxy, work, interruption) = match phase {
                    Self::WaitingForStartup { proxy, submission } => (
                        creation,
                        proxy,
                        RetiringWork::SupervisorShutdown,
                        Some((
                            operation,
                            WorkerChangeInterruption::SupervisorShutdown {
                                change: WorkerChange::Start,
                            },
                            submission,
                        )),
                    ),
                    Self::WaitingForProxyInput { proxy, pending } => (
                        creation,
                        proxy,
                        RetiringWork::Transferred {
                            purpose: ProxyInputPurpose::SupervisorStart(operation),
                            input: ProxyInputCustody::AwaitingSettlement(pending),
                        },
                        None,
                    ),
                    Self::WaitingForProxyOutcome {
                        proxy,
                        operation: proxy_operation,
                    } => (
                        creation,
                        proxy,
                        RetiringWork::Transferred {
                            purpose: ProxyInputPurpose::SupervisorStart(operation),
                            input: ProxyInputCustody::AwaitingOutcome(proxy_operation),
                        },
                        None,
                    ),
                    Self::Available {
                        proxy,
                        service: _,
                        latest: _,
                    } => (creation, proxy, RetiringWork::SupervisorShutdown, None),
                    Self::ReplacementQueued {
                        proxy,
                        service: _,
                        submission,
                    } => (
                        creation,
                        proxy,
                        RetiringWork::SupervisorShutdown,
                        Some((
                            operation,
                            WorkerChangeInterruption::SupervisorShutdown {
                                change: WorkerChange::Replacement,
                            },
                            submission,
                        )),
                    ),
                    Self::ReplacementAwaitingReceipt {
                        proxy,
                        service,
                        witness,
                    } => (
                        creation,
                        proxy,
                        RetiringWork::Transferred {
                            purpose: ProxyInputPurpose::SupervisorReplacement {
                                operation,
                                service,
                            },
                            input: ProxyInputCustody::AwaitingSettlement(PendingProxyInput::new(
                                witness,
                            )),
                        },
                        None,
                    ),
                    Self::ReplacementAwaitingOutcome {
                        proxy,
                        service,
                        operation: proxy_operation,
                    } => (
                        creation,
                        proxy,
                        RetiringWork::Transferred {
                            purpose: ProxyInputPurpose::SupervisorReplacement {
                                operation,
                                service,
                            },
                            input: ProxyInputCustody::AwaitingOutcome(proxy_operation),
                        },
                        None,
                    ),
                    phase => return (phase, None, None),
                };
                let (retirement, shutdown) = ProxyRetirement::begin(creation, proxy, work);
                (Self::Retiring(retirement), Some(shutdown), interruption)
            }
        }
    }
}

pub(super) struct DynamicEntry<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) generation: NonZeroU64,
    pub(super) operation: NonZeroU64,
    pub(super) creation: CreationId,
    pub(super) phase: DynamicEntryPhase<Worker>,
}

#[cfg(test)]
mod tests {
    use behavior::{Behavior, BehaviorAddr, EndpointAddress};

    use super::DynamicEntryPhase;
    use crate::StableProxy;

    #[expect(
        dead_code,
        reason = "compile-only proof of explicit proxy-creation drain phases"
    )]
    fn proxy_creation_drain_names_its_current_cause<Worker>(phase: DynamicEntryPhase<Worker>)
    where
        Worker: Behavior,
        BehaviorAddr<Worker>: EndpointAddress,
        StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    {
        match phase {
            DynamicEntryPhase::ShuttingDownProxyCreation => {}
            DynamicEntryPhase::DrainingProxyCreationStop => {}
            _ => {}
        }
    }
}
