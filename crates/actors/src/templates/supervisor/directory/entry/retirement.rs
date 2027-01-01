//! Proxy retirement and cancelled worker-change custody.

use core::num::NonZeroU64;

use behavior::{
    Behavior, BehaviorAddr, CreationId, EndpointAddress, EstablishedActor, ItemSettlement,
    SettledItem,
};

use crate::templates::proxy::{InitialProxyReport, PendingProxyInput, ProxyOperationWitness};
use crate::{
    ChildStopped, InterruptedWorker, ProxyInputResult, ProxyOperation, ProxyOperationId,
    ProxyOutcome, StableProxy, WorkerAttempt, WorkerChange,
};

use super::ServiceAvailability;

pub(in super::super) enum ProxyShutdown {
    AwaitingSettlement(ProxyOperationWitness),
    Accepted(ProxyOperationId),
    Rejected,
}

pub(in super::super) enum RetiringWork<Worker>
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

pub(in super::super) enum ProxyInputPurpose {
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

pub(in super::super) enum ProxyInputCustody<Worker>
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
    pub(in super::super) fn into_interrupted_worker(
        self,
    ) -> Result<InterruptedWorker<Worker>, Self> {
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
    pub(in super::super) fn settle_input(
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

pub(in super::super) struct ProxyRetirement<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) proxy: EstablishedActor<StableProxy<Worker>>,
    pub(in super::super) shutdown: ProxyShutdown,
    pub(in super::super) work: RetiringWork<Worker>,
    pub(in super::super) stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
}

impl<Worker> ProxyRetirement<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) fn begin(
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
    pub(in super::super) fn unrequested(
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

    use super::{ProxyInputCustody, RetiringWork};
    use crate::{ProxyInputResult, StableProxy};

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
