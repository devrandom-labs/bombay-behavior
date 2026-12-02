//! Proxy retirement and cancelled worker-change custody.

use core::num::NonZeroU64;

use behavior::{Behavior, BehaviorAddr, CreationId, EndpointAddress, EstablishedActor};

use crate::templates::proxy::{
    BufferedInitialReports, BufferedReplacementReports, InitialInputResolution,
    PendingInitialInput, PendingReplacementInput, ProxyOperationWitness,
    ReplacementInputResolution, ReplacementReportMode,
};
use crate::{
    ChildStopped, Exit, InterruptedWorker, ProxyInputResult, ProxyOperation, ProxyOperationId,
    ProxyOutcome, StableProxy, StartupPlan, WorkerChange,
};

use super::{ReplacementBase, ServiceAvailability};

pub(in super::super) enum ProxyShutdown {
    AwaitingSettlement(ProxyOperationWitness),
    Accepted(ProxyOperationId),
    Rejected,
}

pub(in super::super) enum PendingRetiringInput<Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    Initial(PendingInitialInput<Worker, Plan>),
    Replacement(PendingReplacementInput<Worker, Plan>),
}

impl<Worker, Plan> PendingRetiringInput<Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) fn accept_outcome(
        &mut self,
        outcome: ProxyOutcome<Worker, Plan>,
    ) -> Result<(), ProxyOutcome<Worker, Plan>> {
        match (self, outcome) {
            (Self::Initial(pending), outcome @ ProxyOutcome::Initial { .. })
                if matches!(pending.reports(), BufferedInitialReports::None) =>
            {
                pending.accept_report(outcome)
            }
            (Self::Replacement(pending), outcome @ ProxyOutcome::Replacement { .. })
                if matches!(pending.reports(), BufferedReplacementReports::None) =>
            {
                pending.accept_report(ReplacementReportMode::Retiring, outcome)
            }
            (_, outcome) => Err(outcome),
        }
    }
}

pub(in super::super) struct SettledRetiringWork<Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) work: RetiringWork<Worker, Plan>,
    pub(in super::super) rejected_input: Option<ProxyInputResult<behavior::Here, Worker, Plan>>,
    pub(in super::super) rejected_outcomes: Vec<ProxyOutcome<Worker, Plan>>,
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
        purpose: ProxyInputPurpose<Plan::Ready, BehaviorAddr<Worker>>,
        input: ProxyInputCustody<Worker, Plan>,
    },
}

pub(in super::super) enum ProxyInputPurpose<Ready, Addr: behavior::Address> {
    StartCancellation,
    ReplacementCancellation {
        base: ReplacementBase<Ready, Addr>,
    },
    InterruptedStart(NonZeroU64),
    SupervisorStart(NonZeroU64),
    SupervisorReplacement {
        operation: NonZeroU64,
        base: ReplacementBase<Ready, Addr>,
    },
}

pub(in super::super) enum ProxyInputCustody<Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    AwaitingSettlement(PendingRetiringInput<Worker, Plan>),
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
        stopped: &ChildStopped<BehaviorAddr<Worker>>,
    ) -> Result<InterruptedWorker<Worker, Plan>, Self> {
        match self {
            Self::InputRejected => Ok(InterruptedWorker::ProxyInputRejected),
            Self::ProxyReported(outcome) => Ok(InterruptedWorker::ProxyReported(outcome)),
            Self::AwaitingOutcome(operation) if !matches!(stopped.outcome, Ok(Exit::Normal)) => {
                drop(operation);
                Ok(InterruptedWorker::ProxyExitedWithoutReport {
                    stopped: *stopped,
                })
            }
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
        SettledRetiringWork<Worker, Plan>,
        (Self, ProxyInputResult<behavior::Here, Worker, Plan>),
    > {
        let Self::Transferred {
            purpose,
            input: ProxyInputCustody::AwaitingSettlement(pending),
        } = self
        else {
            return Err((self, input));
        };
        match pending {
            PendingRetiringInput::Initial(pending) => match pending.settle(input) {
                Ok(InitialInputResolution::Accepted { receipt, reports }) => {
                    let (_, _, operation) = receipt.into_parts();
                    let (custody, rejected_outcomes) = match reports {
                        BufferedInitialReports::None => {
                            (ProxyInputCustody::AwaitingOutcome(operation), Vec::new())
                        }
                        BufferedInitialReports::Outcome { outcome } => {
                            drop(operation);
                            (
                                ProxyInputCustody::ProxyReported(ProxyOutcome::Initial { outcome }),
                                Vec::new(),
                            )
                        }
                        BufferedInitialReports::ReadyThenStopped {
                            outcome,
                            worker,
                            stopped,
                        } => {
                            drop(operation);
                            (
                                ProxyInputCustody::ProxyReported(ProxyOutcome::Initial { outcome }),
                                vec![ProxyOutcome::WorkerStopped { worker, stopped }],
                            )
                        }
                    };
                    Ok(SettledRetiringWork {
                        work: Self::Transferred {
                            purpose,
                            input: custody,
                        },
                        rejected_input: None,
                        rejected_outcomes,
                    })
                }
                Ok(InitialInputResolution::Rejected {
                    settlement,
                    contradictory,
                }) => Ok(SettledRetiringWork {
                    work: Self::Transferred {
                        purpose,
                        input: ProxyInputCustody::InputRejected,
                    },
                    rejected_input: Some(settlement),
                    rejected_outcomes: contradictory.into_vec(),
                }),
                Err((pending, input)) => Err((
                    Self::Transferred {
                        purpose,
                        input: ProxyInputCustody::AwaitingSettlement(PendingRetiringInput::Initial(
                            pending,
                        )),
                    },
                    input,
                )),
            },
            PendingRetiringInput::Replacement(pending) => match pending.settle(input) {
                Ok(ReplacementInputResolution::Accepted { receipt, reports }) => {
                    let (_, _, operation) = receipt.into_parts();
                    let (custody, rejected_outcomes) = match reports {
                        BufferedReplacementReports::None => {
                            (ProxyInputCustody::AwaitingOutcome(operation), Vec::new())
                        }
                        BufferedReplacementReports::Outcome { outcome } => {
                            drop(operation);
                            (
                                ProxyInputCustody::ProxyReported(ProxyOutcome::Replacement {
                                    outcome,
                                }),
                                Vec::new(),
                            )
                        }
                        BufferedReplacementReports::ReadyThenStopped {
                            outcome,
                            worker,
                            stopped,
                        } => {
                            drop(operation);
                            (
                                ProxyInputCustody::ProxyReported(ProxyOutcome::Replacement {
                                    outcome,
                                }),
                                vec![ProxyOutcome::WorkerStopped { worker, stopped }],
                            )
                        }
                    };
                    Ok(SettledRetiringWork {
                        work: Self::Transferred {
                            purpose,
                            input: custody,
                        },
                        rejected_input: None,
                        rejected_outcomes,
                    })
                }
                Ok(ReplacementInputResolution::Rejected {
                    settlement,
                    contradictory,
                }) => Ok(SettledRetiringWork {
                    work: Self::Transferred {
                        purpose,
                        input: ProxyInputCustody::InputRejected,
                    },
                    rejected_input: Some(settlement),
                    rejected_outcomes: contradictory.into_vec(),
                }),
                Err((pending, input)) => Err((
                    Self::Transferred {
                        purpose,
                        input: ProxyInputCustody::AwaitingSettlement(
                            PendingRetiringInput::Replacement(pending),
                        ),
                    },
                    input,
                )),
            },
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
