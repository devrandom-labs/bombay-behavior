//! Proxy retirement and cancelled worker-change custody.

use core::num::NonZeroU64;

use behavior::{
    Behavior, BehaviorAddr, CreationId, EndpointAddress, EstablishedActor, ItemSettlement,
    SettledItem,
};

use crate::templates::proxy::{InitialProxyReport, PendingProxyInput, ProxyOperationWitness};
use crate::{
    ChildStopped, InterruptedWorker, ProxyInputResult, ProxyOperation, ProxyOperationId,
    ProxyOutcome, StableProxy, StartupPlan, WorkerAttempt, WorkerChange,
};

use super::ServiceAvailability;

pub(in super::super) enum ProxyShutdown {
    AwaitingSettlement(ProxyOperationWitness),
    Accepted(ProxyOperationId),
    Rejected,
}

pub(in super::super) enum RetiringWork<Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    StartFailed,
    UnexpectedWorkerStopped,
    InterruptedStart,
    SupervisorShutdown(Option<ServiceAvailability<Plan::Ready>>),
    CancelledWorkerReturned(WorkerChange),
    Transferred {
        purpose: ProxyInputPurpose<Plan::Ready>,
        input: ProxyInputCustody<Worker, Plan>,
    },
}

pub(in super::super) enum ProxyInputPurpose<Ready> {
    Cancellation(WorkerChange),
    InterruptedStart(NonZeroU64),
    SupervisorStart(NonZeroU64),
    SupervisorReplacement {
        operation: NonZeroU64,
        service: ServiceAvailability<Ready>,
    },
    /// The proxy stopped unasked while this change's input was unsettled.
    ProxyStopped {
        operation: NonZeroU64,
        change: WorkerChange,
    },
}

pub(in super::super) enum ProxyInputCustody<Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    AwaitingSettlement(PendingProxyInput<Worker, Plan>),
    AwaitingOutcome(ProxyOperationId),
    InputRejected,
    ProxyReported(ProxyOutcome<Worker, Plan>),
}

impl<Worker, Plan> ProxyInputCustody<Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) fn into_interrupted_worker(
        self,
    ) -> Result<InterruptedWorker<Worker, Plan>, Self> {
        match self {
            Self::InputRejected => Ok(InterruptedWorker::ProxyInputRejected),
            Self::ProxyReported(outcome) => Ok(InterruptedWorker::ProxyReported(outcome)),
            input => Err(input),
        }
    }
}

impl<Worker, Plan> RetiringWork<Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) fn settle_input(
        self,
        input: ProxyInputResult<behavior::Here, Worker, Plan>,
    ) -> Result<
        (
            Self,
            Option<(
                ProxyInputResult<behavior::Here, Worker, Plan>,
                Option<InitialProxyReport<Worker, Plan>>,
            )>,
            Option<(WorkerAttempt, ChildStopped<BehaviorAddr<Worker>>)>,
        ),
        (Self, ProxyInputResult<behavior::Here, Worker, Plan>),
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

pub(in super::super) struct ProxyRetirement<Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) proxy: EstablishedActor<StableProxy<Worker, Plan>>,
    pub(in super::super) shutdown: ProxyShutdown,
    pub(in super::super) work: RetiringWork<Worker, Plan>,
    pub(in super::super) stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
}

impl<Worker, Plan> ProxyRetirement<Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) fn begin(
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker, Plan>>,
        work: RetiringWork<Worker, Plan>,
    ) -> (Self, ProxyOperation<behavior::Here, Worker, Plan>) {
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
    pub(in super::super) fn unrequested(
        proxy: EstablishedActor<StableProxy<Worker, Plan>>,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
        operation: NonZeroU64,
        change: WorkerChange,
        pending: PendingProxyInput<Worker, Plan>,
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

    use super::{ProxyInputCustody, RetiringWork};
    use crate::{ProxyInputResult, StableProxy, StartupPlan};

    #[expect(
        dead_code,
        reason = "compile-only proof of direct proxy-input custody outcomes"
    )]
    fn proxy_input_custody_names_each_current_outcome<Worker, Plan>(
        custody: ProxyInputCustody<Worker, Plan>,
    ) where
        Worker: Behavior,
        Plan: StartupPlan,
        BehaviorAddr<Worker>: EndpointAddress,
        StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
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
    fn retirement_input_is_already_correlated<Worker, Plan>(
        work: RetiringWork<Worker, Plan>,
        input: ProxyInputResult<behavior::Here, Worker, Plan>,
    ) where
        Worker: Behavior,
        Plan: StartupPlan,
        BehaviorAddr<Worker>: EndpointAddress,
        StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
    {
        match work.settle_input(input) {
            Ok(_) | Err(_) => {}
        }
    }
}
