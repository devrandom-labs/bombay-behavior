//! Current state owned by one retained keyed service.

use core::num::NonZeroU64;

use behavior::{Behavior, BehaviorAddr, CreationId, EndpointAddress, EstablishedActor};

use crate::templates::proxy::{PendingInitialInput, PendingReplacementInput};
use crate::{
    ChildStopped, ProxyOperation, ProxyOperationId, StableProxy, StartupPlan, WorkerChange,
    WorkerSubmission,
};

use super::{DynamicStatus, WorkerChangeInterruption};

mod retirement;

pub(super) use retirement::{
    PendingRetiringInput, ProxyInputCustody, ProxyInputPurpose, ProxyRetirement, ProxyShutdown,
    RetiringWork, SettledRetiringWork,
};

pub(super) enum ServiceAvailability<Ready> {
    Ready {
        worker: crate::WorkerAttempt,
        readiness: Ready,
    },
    Empty {
        previous: crate::WorkerAttempt,
    },
}

pub(super) enum PredecessorState<Ready, Addr: behavior::Address> {
    Live {
        readiness: Ready,
    },
    Stopped {
        #[expect(
            dead_code,
            reason = "predecessor stop evidence retained across replacement drain"
        )]
        stopped: Option<ChildStopped<Addr>>,
    },
}

pub(super) struct ReplacementBase<Ready, Addr: behavior::Address> {
    pub(super) previous: crate::WorkerAttempt,
    pub(super) state: PredecessorState<Ready, Addr>,
}

impl<Ready, Addr: behavior::Address> ReplacementBase<Ready, Addr> {
    pub(super) fn from_availability(service: ServiceAvailability<Ready>) -> Self {
        match service {
            ServiceAvailability::Ready { worker, readiness } => Self {
                previous: worker,
                state: PredecessorState::Live { readiness },
            },
            ServiceAvailability::Empty { previous } => Self {
                previous,
                state: PredecessorState::Stopped { stopped: None },
            },
        }
    }

    pub(super) fn into_availability(self) -> ServiceAvailability<Ready> {
        match self.state {
            PredecessorState::Live { readiness } => ServiceAvailability::Ready {
                worker: self.previous,
                readiness,
            },
            PredecessorState::Stopped { stopped: _ } => ServiceAvailability::Empty {
                previous: self.previous,
            },
        }
    }

    pub(super) fn accept_predecessor_stop(
        &mut self,
        worker: &crate::WorkerAttempt,
        stopped: ChildStopped<Addr>,
    ) -> Result<(), ChildStopped<Addr>> {
        if &self.previous == worker && matches!(self.state, PredecessorState::Live { .. }) {
            self.state = PredecessorState::Stopped {
                stopped: Some(stopped),
            };
            Ok(())
        } else {
            Err(stopped)
        }
    }
}

pub(super) enum WorkerChangeDisposition {
    Committed,
    Cancelled,
}

pub(super) enum DynamicEntryPhase<Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    CreatingProxy {
        submission: WorkerSubmission<Worker, Plan>,
    },
    ShuttingDownProxyCreation,
    DrainingProxyCreationStop,
    WaitingForStartup {
        proxy: EstablishedActor<StableProxy<Worker, Plan>>,
        submission: WorkerSubmission<Worker, Plan>,
    },
    WaitingForProxyInput {
        proxy: EstablishedActor<StableProxy<Worker, Plan>>,
        pending: PendingInitialInput<Worker, Plan>,
    },
    WaitingForProxyOutcome {
        proxy: EstablishedActor<StableProxy<Worker, Plan>>,
        operation: ProxyOperationId,
    },
    CancellingProxyCreation,
    StoppingProxyCreation {
        start_operation: NonZeroU64,
        submission: crate::WorkerSubmission<Worker, Plan>,
    },
    Available {
        proxy: EstablishedActor<StableProxy<Worker, Plan>>,
        service: ServiceAvailability<Plan::Ready>,
        latest: WorkerChangeDisposition,
    },
    ReplacementQueued {
        proxy: EstablishedActor<StableProxy<Worker, Plan>>,
        base: ReplacementBase<Plan::Ready, BehaviorAddr<Worker>>,
        submission: WorkerSubmission<Worker, Plan>,
    },
    ReplacementAwaitingReceipt {
        proxy: EstablishedActor<StableProxy<Worker, Plan>>,
        base: ReplacementBase<Plan::Ready, BehaviorAddr<Worker>>,
        pending: PendingReplacementInput<Worker, Plan>,
    },
    ReplacementAwaitingOutcome {
        proxy: EstablishedActor<StableProxy<Worker, Plan>>,
        base: ReplacementBase<Plan::Ready, BehaviorAddr<Worker>>,
        operation: ProxyOperationId,
    },
    Stopping {
        proxy: EstablishedActor<StableProxy<Worker, Plan>>,
        restorable: Option<ServiceAvailability<Plan::Ready>>,
        shutdown: ProxyShutdown,
        stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
    },
    Retiring(ProxyRetirement<Worker, Plan>),
}

impl<Worker, Plan> DynamicEntryPhase<Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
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
        Option<ProxyOperation<behavior::Here, Worker, Plan>>,
        Option<(
            NonZeroU64,
            WorkerChangeInterruption,
            WorkerSubmission<Worker, Plan>,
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
            phase @ (Self::ShuttingDownProxyCreation
            | Self::DrainingProxyCreationStop
            | Self::CancellingProxyCreation
            | Self::Stopping { .. }
            | Self::Retiring(_)) => (phase, None, None),
            phase @ (Self::WaitingForStartup { .. }
            | Self::WaitingForProxyInput { .. }
            | Self::WaitingForProxyOutcome { .. }
            | Self::Available { .. }
            | Self::ReplacementQueued { .. }
            | Self::ReplacementAwaitingReceipt { .. }
            | Self::ReplacementAwaitingOutcome { .. }) => {
                let (creation, proxy, work, interruption) = match phase {
                    Self::WaitingForStartup { proxy, submission } => (
                        creation,
                        proxy,
                        RetiringWork::SupervisorShutdown(None),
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
                            input: ProxyInputCustody::AwaitingSettlement(
                                PendingRetiringInput::Initial(pending),
                            ),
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
                        service,
                        latest: _,
                    } => (
                        creation,
                        proxy,
                        RetiringWork::SupervisorShutdown(Some(service)),
                        None,
                    ),
                    Self::ReplacementQueued {
                        proxy,
                        base,
                        submission,
                    } => (
                        creation,
                        proxy,
                        RetiringWork::SupervisorShutdown(Some(base.into_availability())),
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
                        base,
                        pending,
                    } => (
                        creation,
                        proxy,
                        RetiringWork::Transferred {
                            purpose: ProxyInputPurpose::SupervisorReplacement { operation, base },
                            input: ProxyInputCustody::AwaitingSettlement(
                                PendingRetiringInput::Replacement(pending),
                            ),
                        },
                        None,
                    ),
                    Self::ReplacementAwaitingOutcome {
                        proxy,
                        base,
                        operation: proxy_operation,
                    } => (
                        creation,
                        proxy,
                        RetiringWork::Transferred {
                            purpose: ProxyInputPurpose::SupervisorReplacement { operation, base },
                            input: ProxyInputCustody::AwaitingOutcome(proxy_operation),
                        },
                        None,
                    ),
                    Self::CreatingProxy { .. }
                    | Self::ShuttingDownProxyCreation
                    | Self::DrainingProxyCreationStop
                    | Self::CancellingProxyCreation
                    | Self::StoppingProxyCreation { .. }
                    | Self::Stopping { .. }
                    | Self::Retiring(_) => unreachable!("outer match partitions shutdown phases"),
                };
                let (retirement, shutdown) = ProxyRetirement::begin(creation, proxy, work);
                (Self::Retiring(retirement), Some(shutdown), interruption)
            }
        }
    }
}

pub(super) struct DynamicEntry<Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) generation: NonZeroU64,
    pub(super) operation: NonZeroU64,
    pub(super) creation: CreationId,
    pub(super) phase: DynamicEntryPhase<Worker, Plan>,
}

#[cfg(test)]
mod tests {
    use behavior::{Behavior, BehaviorAddr, EndpointAddress};

    use super::DynamicEntryPhase;
    use crate::{StableProxy, StartupPlan};

    #[expect(
        dead_code,
        reason = "compile-only proof of explicit proxy-creation drain phases"
    )]
    fn proxy_creation_drain_names_its_current_cause<Worker, Plan>(
        phase: DynamicEntryPhase<Worker, Plan>,
    ) where
        Worker: Behavior,
        Plan: StartupPlan,
        BehaviorAddr<Worker>: EndpointAddress,
        StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
    {
        match phase {
            DynamicEntryPhase::ShuttingDownProxyCreation => {}
            DynamicEntryPhase::DrainingProxyCreationStop => {}
            _ => {}
        }
    }
}
