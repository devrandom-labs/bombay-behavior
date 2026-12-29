//! One fixed member's retained ownership during supervisor shutdown.

use core::ops::ControlFlow;
use std::time::Instant;

use behavior::{Behavior, BehaviorAddr, ChildReport, CreationId, CreationKind, EndpointAddress};

use crate::templates::proxy::{PendingProxyInput, ProxyOperationWitness};
use crate::templates::roster::RoleName;
use crate::{
    ChildStopped, ProxyInputResult, ProxyOperation, ProxyOutcome, StableProxy, WorkerAttempt,
};

use super::super::StartupPlan;
use super::super::protocol::{MemberStatus, UnavailablePhase};
use super::super::proxy::{
    ProxyBirthResolution, ProxyCreationSettlement, ProxyStoppingMember, RetiredProxyMember,
};
use super::super::recovery::{ReplacementResponse, WorkerReplacement};
use super::super::role::{MemberRole, RosterPosition};

pub(in super::super) enum FixedShutdownMember<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    AwaitingProxyBirth {
        role: MemberRole<Role>,
        creation: CreationId,
        ownership: FixedProxyOwnership<Worker, Plan>,
        exit: Option<ChildStopped<BehaviorAddr<Worker>>>,
    },
    Proxy {
        proxy: ControlFlow<
            RetiredProxyMember<Role, Worker, Plan>,
            ProxyStoppingMember<Role, Worker, Plan>,
        >,
        ownership: FixedProxyOwnership<Worker, Plan>,
    },
    #[expect(dead_code, reason = "retained until supervisor retirement")]
    AbsentProxy {
        role: MemberRole<Role>,
        ownership: FixedProxyOwnership<Worker, Plan>,
        settlement: Option<ProxyCreationSettlement<Worker, Plan>>,
        exit: Option<ChildStopped<BehaviorAddr<Worker>>>,
    },
}

pub(in super::super) enum FixedProxyOwnership<Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    Ready {
        worker: WorkerAttempt,
        readiness: Plan::Ready,
        prepared: Option<crate::WorkerSubmission<Worker, Plan>>,
    },
    #[expect(dead_code, reason = "retained until supervisor retirement")]
    WorkerStopped {
        worker: WorkerAttempt,
        readiness: Plan::Ready,
        stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
        prepared: Option<crate::WorkerSubmission<Worker, Plan>>,
    },
    #[expect(dead_code, reason = "retained until supervisor retirement")]
    InitialInputCancelled {
        witness: ProxyOperationWitness,
        operation: ProxyOperation<behavior::Here, Worker, Plan>,
    },
    Initial {
        pending: PendingProxyInput<Worker, Plan>,
        prepared: Option<crate::WorkerSubmission<Worker, Plan>>,
    },
    Replacement(WorkerReplacement<Worker, Plan>),
    Unavailable,
}

impl<Role, Worker, Plan> FixedShutdownMember<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) fn append_status(
        &self,
        members: &mut Vec<(RosterPosition, MemberStatus<Worker::Protocol>)>,
    ) {
        let (position, phase) = match self {
            Self::AwaitingProxyBirth { role, .. } => (role.position(), UnavailablePhase::Stopping),
            Self::AbsentProxy { role, .. } => (role.position(), UnavailablePhase::Retired),
            Self::Proxy {
                proxy: ControlFlow::Continue(proxy),
                ..
            } => (proxy.position(), UnavailablePhase::Stopping),
            Self::Proxy {
                proxy: ControlFlow::Break(proxy),
                ..
            } => (proxy.position(), UnavailablePhase::Retired),
        };
        members.push((position, phase.status()));
    }

    pub(in super::super) fn capability_phase(&self, expected: &Role) -> Option<UnavailablePhase>
    where
        Role: Eq,
    {
        let (role, phase) = match self {
            Self::AwaitingProxyBirth { role, .. } => (role.role(), UnavailablePhase::Stopping),
            Self::AbsentProxy { role, .. } => (role.role(), UnavailablePhase::Retired),
            Self::Proxy {
                proxy: ControlFlow::Continue(proxy),
                ..
            } => (proxy.role(), UnavailablePhase::Stopping),
            Self::Proxy {
                proxy: ControlFlow::Break(proxy),
                ..
            } => (proxy.role(), UnavailablePhase::Retired),
        };
        (role == expected).then_some(phase)
    }

    pub(in super::super) fn live_proxy_role(&self, child: CreationId) -> Option<RoleName<Role>> {
        match self {
            Self::Proxy {
                proxy: ControlFlow::Continue(proxy),
                ..
            } => proxy.live_proxy_role(child),
            Self::Proxy {
                proxy: ControlFlow::Break(_),
                ..
            } => None,
            Self::AwaitingProxyBirth { .. } | Self::AbsentProxy { .. } => None,
        }
    }

    pub(in super::super) fn position(&self) -> RosterPosition {
        match self {
            Self::AwaitingProxyBirth { role, .. } | Self::AbsentProxy { role, .. } => {
                role.position()
            }
            Self::Proxy {
                proxy: ControlFlow::Continue(proxy),
                ..
            } => proxy.position(),
            Self::Proxy {
                proxy: ControlFlow::Break(proxy),
                ..
            } => proxy.position(),
        }
    }

    pub(in super::super) fn is_unresolved(&self) -> bool {
        match self {
            Self::AwaitingProxyBirth { .. }
            | Self::Proxy {
                proxy: ControlFlow::Continue(_),
                ..
            } => true,
            Self::Proxy {
                proxy: ControlFlow::Break(_),
                ownership:
                    FixedProxyOwnership::Replacement(WorkerReplacement {
                        response:
                            ReplacementResponse::InputPending(_)
                            | ReplacementResponse::EarlyOutcome { .. },
                        ..
                    }),
                ..
            } => true,
            Self::Proxy {
                proxy: ControlFlow::Break(proxy),
                ownership:
                    FixedProxyOwnership::Replacement(WorkerReplacement {
                        response: ReplacementResponse::OutcomePending(_),
                        ..
                    }),
                ..
            } => !proxy.crashed(),
            Self::Proxy {
                proxy: ControlFlow::Break(proxy),
                ownership: FixedProxyOwnership::Initial { pending, .. },
            } => pending.awaits_settlement() || (!proxy.crashed() && pending.awaits_return()),
            Self::Proxy {
                proxy: ControlFlow::Break(_),
                ..
            }
            | Self::AbsentProxy { .. } => false,
        }
    }

    pub(in super::super) fn awaits_creation(
        &self,
        creation: CreationId,
        kind: CreationKind,
    ) -> bool {
        matches!(
            self,
            Self::AwaitingProxyBirth { creation: pending, .. }
                if *pending == creation && kind == CreationKind::Birth
        )
    }

    /// Settle the one birth this member awaits, or leave any other member alone.
    ///
    /// A proxy that stopped before its birth committed is already gone, so it
    /// retires here and receives no shutdown request.
    pub(in super::super) fn settle_birth(
        self,
        birth: ProxyBirthResolution<Worker, Plan>,
    ) -> (Self, Option<ProxyOperation<behavior::Here, Worker, Plan>>) {
        let Self::AwaitingProxyBirth {
            role,
            creation,
            ownership,
            exit,
        } = self
        else {
            return (self, None);
        };
        match (birth, exit) {
            (ProxyBirthResolution::Committed(_), Some(stopped)) => (
                Self::Proxy {
                    proxy: ControlFlow::Break(RetiredProxyMember::departed(role, stopped)),
                    ownership,
                },
                None,
            ),
            (ProxyBirthResolution::Committed(proxy), None) => {
                let (proxy, shutdown) = ProxyStoppingMember::begin(role, creation, proxy);
                (
                    Self::Proxy {
                        proxy: ControlFlow::Continue(proxy),
                        ownership,
                    },
                    Some(shutdown),
                )
            }
            (ProxyBirthResolution::Rejected(settlement), exit) => (
                Self::AbsentProxy {
                    role,
                    ownership,
                    settlement: Some(settlement),
                    exit,
                },
                None,
            ),
        }
    }

    /// End the wait for a birth that Bombay returned with its complete batch.
    pub(in super::super) fn abandon_birth(self) -> Self {
        match self {
            Self::AwaitingProxyBirth {
                role,
                ownership,
                exit,
                ..
            } => Self::AbsentProxy {
                role,
                ownership,
                settlement: None,
                exit,
            },
            member => member,
        }
    }

    pub(in super::super) fn accept_operation(
        self,
        settlement: ProxyInputResult<behavior::Here, Worker, Plan>,
    ) -> Result<Self, (Self, ProxyInputResult<behavior::Here, Worker, Plan>)> {
        match self {
            Self::Proxy { proxy, ownership } => {
                let (proxy, settlement) = match proxy {
                    ControlFlow::Continue(proxy) => match proxy.accept_operation(settlement) {
                        Ok(proxy) => {
                            return Ok(Self::Proxy { proxy, ownership });
                        }
                        Err((proxy, settlement)) => (ControlFlow::Continue(proxy), settlement),
                    },
                    proxy @ ControlFlow::Break(_) => (proxy, settlement),
                };
                match ownership.accept_input(settlement) {
                    Ok(ownership) => Ok(Self::Proxy { proxy, ownership }),
                    Err((ownership, settlement)) => {
                        Err((Self::Proxy { proxy, ownership }, settlement))
                    }
                }
            }
            member => Err((member, settlement)),
        }
    }

    pub(in super::super) fn owns_outcome_source(&self, child: CreationId) -> bool {
        match self {
            Self::Proxy {
                proxy: ControlFlow::Continue(proxy),
                ..
            } => proxy.accepts_child(child),
            Self::Proxy {
                proxy: ControlFlow::Break(proxy),
                ..
            } => proxy.accepts_child(child),
            Self::AwaitingProxyBirth { .. } | Self::AbsentProxy { .. } => false,
        }
    }

    pub(in super::super) fn accept_outcome(
        self,
        report: ChildReport<ProxyOutcome<Worker, Plan>>,
    ) -> Result<Self, (Self, ChildReport<ProxyOutcome<Worker, Plan>>)> {
        match self {
            Self::Proxy { proxy, ownership } => {
                match ownership.accept_outcome(report.report, report.at) {
                    Ok(ownership) => Ok(Self::Proxy { proxy, ownership }),
                    Err((ownership, outcome)) => Err((
                        Self::Proxy { proxy, ownership },
                        ChildReport::new(report.child, outcome, report.at),
                    )),
                }
            }
            member => Err((member, report)),
        }
    }

    pub(in super::super) fn accepts_stop(
        &self,
        stopped: &ChildStopped<BehaviorAddr<Worker>>,
    ) -> bool {
        match self {
            Self::AwaitingProxyBirth {
                creation,
                exit: None,
                ..
            } => *creation == stopped.child,
            Self::Proxy {
                proxy: ControlFlow::Continue(proxy),
                ..
            } => proxy.accepts_stop(stopped),
            Self::AwaitingProxyBirth { .. } | Self::Proxy { .. } | Self::AbsentProxy { .. } => {
                false
            }
        }
    }

    pub(in super::super) fn accept_stop(
        self,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    ) -> Result<Self, (Self, ChildStopped<BehaviorAddr<Worker>>)> {
        match self {
            Self::AwaitingProxyBirth {
                role,
                creation,
                ownership,
                exit: None,
            } => Ok(Self::AwaitingProxyBirth {
                role,
                creation,
                ownership,
                exit: Some(stopped),
            }),
            Self::Proxy {
                proxy: ControlFlow::Continue(proxy),
                ownership,
            } => match proxy.accept_stop(stopped) {
                Ok(proxy) => Ok(Self::Proxy { proxy, ownership }),
                Err((proxy, stopped)) => Err((
                    Self::Proxy {
                        proxy: ControlFlow::Continue(proxy),
                        ownership,
                    },
                    stopped,
                )),
            },
            Self::Proxy {
                proxy: ControlFlow::Break(proxy),
                ownership,
            } => Err((
                Self::Proxy {
                    proxy: ControlFlow::Break(proxy),
                    ownership,
                },
                stopped,
            )),
            member => Err((member, stopped)),
        }
    }
}

impl<Worker, Plan> FixedProxyOwnership<Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) fn accept_input(
        self,
        settlement: ProxyInputResult<behavior::Here, Worker, Plan>,
    ) -> Result<Self, (Self, ProxyInputResult<behavior::Here, Worker, Plan>)> {
        match self {
            Self::Initial {
                mut pending,
                prepared,
            } => {
                let admitted = pending.admit(settlement);
                let ownership = Self::Initial { pending, prepared };
                match admitted {
                    Ok(_) => Ok(ownership),
                    Err(settlement) => Err((ownership, settlement)),
                }
            }
            Self::Replacement(replacement) => match replacement.accept_operation(settlement) {
                Ok(replacement) => Ok(Self::Replacement(replacement)),
                Err((replacement, settlement)) => Err((Self::Replacement(replacement), settlement)),
            },
            ownership => Err((ownership, settlement)),
        }
    }

    pub(in super::super) fn accept_outcome(
        self,
        outcome: ProxyOutcome<Worker, Plan>,
        at: Instant,
    ) -> Result<Self, (Self, ProxyOutcome<Worker, Plan>)> {
        match (self, outcome) {
            (
                Self::Initial {
                    mut pending,
                    prepared,
                },
                outcome,
            ) => {
                let retained = pending.retain_report(outcome, at);
                let ownership = Self::Initial { pending, prepared };
                match retained {
                    Ok(()) => Ok(ownership),
                    Err(outcome) => Err((ownership, outcome)),
                }
            }
            (Self::Replacement(replacement), ProxyOutcome::Replacement { outcome }) => {
                match replacement.accept_outcome(outcome) {
                    Ok(replacement) => Ok(Self::Replacement(replacement)),
                    Err((replacement, outcome)) => Err((
                        Self::Replacement(replacement),
                        ProxyOutcome::Replacement { outcome },
                    )),
                }
            }
            (Self::Replacement(replacement), ProxyOutcome::WorkerStopped { worker, stopped }) => {
                match replacement.accept_worker_stop(worker, stopped) {
                    Ok(replacement) => Ok(Self::Replacement(replacement)),
                    Err((replacement, worker, stopped)) => Err((
                        Self::Replacement(replacement),
                        ProxyOutcome::WorkerStopped { worker, stopped },
                    )),
                }
            }
            (
                Self::Ready {
                    worker,
                    readiness,
                    prepared,
                },
                ProxyOutcome::WorkerStopped {
                    worker: reported,
                    stopped,
                },
            ) if reported == worker => Ok(Self::WorkerStopped {
                worker,
                readiness,
                stopped: Some(stopped),
                prepared,
            }),
            (ownership, outcome) => Err((ownership, outcome)),
        }
    }
}
