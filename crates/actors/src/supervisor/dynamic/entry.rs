//! Current state, proxy retirement, and cancelled worker-change custody for one keyed service.

use core::num::NonZeroU64;

use behavior::{
    Behavior, BehaviorAddr, CreationId, EndpointAddress, EstablishedActor, ItemSettlement,
    SettledItem,
};

use crate::ChildStopped;
use crate::proxy::{InitialProxyReport, PendingProxyInput, ProxyOperationWitness};
use crate::proxy::{ProxyInputResult, ProxyOperation, ProxyOperationId, ProxyOutcome, StableProxy};
use crate::supervisor::dynamic::{InterruptedWorker, WorkerChange};
use crate::worker::{WorkerAttempt, WorkerSubmission};

use super::{DynamicStatus, WorkerChangeInterruption};

pub(super) enum ServiceAvailability {
    Ready {
        worker: crate::worker::WorkerAttempt,
    },
    Empty {
        previous: crate::worker::WorkerAttempt,
    },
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
        submission: crate::worker::WorkerSubmission<Worker>,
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

pub(super) enum ProxyShutdown {
    AwaitingSettlement(ProxyOperationWitness),
    Accepted(ProxyOperationId),
    Rejected,
}

pub(super) enum RetiringWork<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    StartFailed,
    UnexpectedWorkerStopped,
    InterruptedStart,
    SupervisorShutdown,
    CancelledWorkerReturned(WorkerChange),
    Transferred {
        purpose: ProxyInputPurpose,
        input: ProxyInputCustody<Worker>,
    },
}

pub(super) enum ProxyInputPurpose {
    Cancellation(WorkerChange),
    InterruptedStart(NonZeroU64),
    SupervisorStart(NonZeroU64),
    SupervisorReplacement {
        operation: NonZeroU64,
        service: ServiceAvailability,
    },
    /// The proxy stopped unasked while this change's input was unsettled.
    ProxyStopped {
        operation: NonZeroU64,
        change: WorkerChange,
    },
}

pub(super) enum ProxyInputCustody<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    AwaitingSettlement(PendingProxyInput<Worker>),
    AwaitingOutcome(ProxyOperationId),
    InputRejected,
    ProxyReported(ProxyOutcome<Worker>),
}

impl<Worker> ProxyInputCustody<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn into_interrupted_worker(self) -> Result<InterruptedWorker<Worker>, Self> {
        match self {
            Self::InputRejected => Ok(InterruptedWorker::ProxyInputRejected),
            Self::ProxyReported(outcome) => Ok(InterruptedWorker::ProxyReported(outcome)),
            input => Err(input),
        }
    }
}

impl<Worker> RetiringWork<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn settle_input(
        self,
        input: ProxyInputResult<behavior::Here, Worker>,
    ) -> Result<
        (
            Self,
            Option<(
                ProxyInputResult<behavior::Here, Worker>,
                Option<InitialProxyReport<Worker>>,
            )>,
            Option<(WorkerAttempt, ChildStopped<BehaviorAddr<Worker>>)>,
        ),
        (Self, ProxyInputResult<behavior::Here, Worker>),
    > {
        let Self::Transferred {
            purpose,
            input: ProxyInputCustody::AwaitingSettlement(pending),
        } = self
        else {
            return Err((self, input));
        };
        match pending.settle(input) {
            Ok((SettledItem::Attempted(ItemSettlement::Accepted(receipt)), initial)) => {
                let (_, _, operation) = receipt.into_parts();
                let (input, stopped) = match initial {
                    Some(InitialProxyReport {
                        outcome, stopped, ..
                    }) => (
                        ProxyInputCustody::ProxyReported(ProxyOutcome::Initial { outcome }),
                        stopped,
                    ),
                    None => (ProxyInputCustody::AwaitingOutcome(operation), None),
                };
                Ok((Self::Transferred { purpose, input }, None, stopped))
            }
            Ok((input, initial)) => Ok((
                Self::Transferred {
                    purpose,
                    input: ProxyInputCustody::InputRejected,
                },
                Some((input, initial)),
                None,
            )),
            Err((pending, input)) => Err((
                Self::Transferred {
                    purpose,
                    input: ProxyInputCustody::AwaitingSettlement(pending),
                },
                input,
            )),
        }
    }
}

pub(super) struct ProxyRetirement<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) proxy: EstablishedActor<StableProxy<Worker>>,
    pub(super) shutdown: ProxyShutdown,
    pub(super) work: RetiringWork<Worker>,
    pub(super) stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
}

impl<Worker> ProxyRetirement<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn begin(
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker>>,
        work: RetiringWork<Worker>,
    ) -> (Self, ProxyOperation<behavior::Here, Worker>) {
        let (witness, operation) = ProxyOperation::shutdown(creation);
        (
            Self {
                proxy,
                shutdown: ProxyShutdown::AwaitingSettlement(witness),
                work,
                stopped: None,
            },
            operation,
        )
    }

    /// Retire a proxy that stopped unasked while `pending` was unsettled.
    ///
    /// No shutdown is requested: there is no proxy left to receive it.
    pub(super) fn unrequested(
        proxy: EstablishedActor<StableProxy<Worker>>,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
        operation: NonZeroU64,
        change: WorkerChange,
        pending: PendingProxyInput<Worker>,
    ) -> Self {
        Self {
            proxy,
            shutdown: ProxyShutdown::Rejected,
            work: RetiringWork::Transferred {
                purpose: ProxyInputPurpose::ProxyStopped { operation, change },
                input: ProxyInputCustody::AwaitingSettlement(pending),
            },
            stopped: Some(stopped),
        }
    }
}

#[cfg(test)]
mod tests {
    use behavior::{Behavior, BehaviorAddr, EndpointAddress};

    use super::DynamicEntryPhase;
    use crate::proxy::StableProxy;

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

#[cfg(test)]
mod retirement_tests {
    use behavior::{Behavior, BehaviorAddr, EndpointAddress};

    use super::{ProxyInputCustody, RetiringWork};
    use crate::proxy::{ProxyInputResult, StableProxy};

    #[expect(
        dead_code,
        reason = "compile-only proof of direct proxy-input custody outcomes"
    )]
    fn proxy_input_custody_names_each_current_outcome<Worker>(custody: ProxyInputCustody<Worker>)
    where
        Worker: Behavior,
        BehaviorAddr<Worker>: EndpointAddress,
        StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    {
        match custody {
            ProxyInputCustody::AwaitingSettlement(_) => {}
            ProxyInputCustody::AwaitingOutcome(_) => {}
            ProxyInputCustody::InputRejected => {}
            ProxyInputCustody::ProxyReported(_) => {}
        }
    }

    #[expect(
        dead_code,
        reason = "compile-only proof that entry selection owns input correlation"
    )]
    fn retirement_input_is_already_correlated<Worker>(
        work: RetiringWork<Worker>,
        input: ProxyInputResult<behavior::Here, Worker>,
    ) where
        Worker: Behavior,
        BehaviorAddr<Worker>: EndpointAddress,
        StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    {
        match work.settle_input(input) {
            Ok(_) | Err(_) => {}
        }
    }
}
