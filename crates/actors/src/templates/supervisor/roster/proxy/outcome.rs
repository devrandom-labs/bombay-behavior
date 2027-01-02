//! Exact StableProxy outcome correlation for fixed-roster members.

use behavior::{
    Behavior, BehaviorAddr, ChildInputReason, ChildReport, CreationId, EndpointAddress,
    EstablishedActor,
};

use crate::templates::proxy::{InitialProxyProgress, InitialProxyReport, SettledInitialProxy};
use crate::templates::roster::RoleName;
use crate::{
    ChildStopped, InitialWorkerOutcome, ProxyOperation, ProxyOutcome, StableProxy,
    WorkerStartResult,
};

use super::super::member::{OnlineMember, OwnerTable, RosterOwner};
use super::super::role::MemberRole;
use super::FixedRoster;
use super::start::ProxyStartingMember;
use super::stop::ProxyStoppingMember;

pub(in super::super) enum InitialProxyDecision<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Ready(
        OnlineMember<Role, Worker>,
        Option<ChildStopped<BehaviorAddr<Worker>>>,
    ),
    Failed {
        role: RoleName<Role>,
        report: ChildReport<ProxyOutcome<Worker>>,
    },
    InputRejected {
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker>>,
        operation: ProxyOperation<behavior::Here, Worker>,
        reason: ChildInputReason,
        early_report: Option<InitialProxyReport<Worker>>,
        prepared: Option<crate::WorkerSubmission<Worker>>,
    },
}

impl<Role, Worker> FixedRoster<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) fn retain_initial_report(
        &mut self,
        report: ChildReport<ProxyOutcome<Worker>>,
    ) -> Result<(), ChildReport<ProxyOutcome<Worker>>> {
        if matches!(
            &report.report,
            ProxyOutcome::Initial {
                outcome: InitialWorkerOutcome::RetainedByProxy { .. }
            }
        ) {
            return Err(report);
        }
        let Self::Operating(members) = self else {
            return Err(report);
        };
        let Some(index) = members.index_of_creation(report.child) else {
            return Err(report);
        };
        let child = report.child;
        let at = report.at;
        members.try_modify_in_place(index, |mut member| {
            let pending = match &mut member {
                RosterOwner::Starting(ProxyStartingMember::Initial { pending, .. }) => {
                    Some(pending)
                }
                RosterOwner::Recovery(recovery) => recovery.initial_startup(child),
                _ => None,
            };
            match pending {
                Some(pending) => match pending.retain_report(report.report, at) {
                    Ok(()) => Ok((member, ())),
                    Err(outcome) => Err((member, ChildReport::new(child, outcome, at))),
                },
                None => Err((member, report)),
            }
        })
    }

    /// Accept the report a proxy still owed when it left the operating roster.
    pub(in super::super) fn accept_retired_report(
        &mut self,
        report: ChildReport<ProxyOutcome<Worker>>,
    ) -> Result<(), ChildReport<ProxyOutcome<Worker>>> {
        let Self::Operating(members) = self else {
            return Err(report);
        };
        let Some(index) = members.index_of_creation(report.child) else {
            return Err(report);
        };
        let child = report.child;
        let at = report.at;
        members.try_modify_in_place(index, |member| match member {
            RosterOwner::Retired { proxy, ownership } => {
                match ownership.accept_outcome(report.report, at) {
                    Ok(ownership) => Ok((RosterOwner::Retired { proxy, ownership }, ())),
                    Err((ownership, outcome)) => Err((
                        RosterOwner::Retired { proxy, ownership },
                        ChildReport::new(child, outcome, at),
                    )),
                }
            }
            member => Err((member, report)),
        })
    }

    pub(in super::super) fn take_initial_outcome(
        members: &mut OwnerTable<Role, Worker>,
    ) -> Option<InitialProxyDecision<Role, Worker>> {
        let (_, index) = members
            .iter()
            .enumerate()
            .filter_map(|(index, member)| match member {
                RosterOwner::Starting(ProxyStartingMember::Initial { role, pending, .. })
                    if matches!(pending.progress(), InitialProxyProgress::Settled) =>
                {
                    Some((role.position(), index))
                }
                _ => None,
            })
            .min_by_key(|(position, _)| *position)?;
        let RosterOwner::Starting(ProxyStartingMember::Initial {
            role,
            creation,
            proxy,
            pending,
            prepared,
        }) = members.remove_at(index)
        else {
            unreachable!("the selected slot holds a settled initial proxy")
        };
        match pending.take_settled() {
            Ok(SettledInitialProxy::Reported {
                report:
                    InitialProxyReport {
                        outcome,
                        at,
                        stopped,
                    },
                retained,
            }) => match outcome {
                InitialWorkerOutcome::Resolved {
                    result: WorkerStartResult::Ready { attempt },
                } => Some(InitialProxyDecision::Ready(
                    OnlineMember {
                        role,
                        creation,
                        proxy,
                        worker: attempt,
                    },
                    stopped.map(|(_, stopped)| stopped),
                )),
                outcome => {
                    let name = role.name();
                    members.push(RosterOwner::Starting(ProxyStartingMember::Initial {
                        role,
                        creation,
                        proxy,
                        pending: retained,
                        prepared,
                    }));
                    Some(InitialProxyDecision::Failed {
                        role: name,
                        report: ChildReport::new(creation, ProxyOutcome::Initial { outcome }, at),
                    })
                }
            },
            Ok(SettledInitialProxy::InputRejected {
                operation,
                reason,
                early_report,
            }) => Some(InitialProxyDecision::InputRejected {
                role,
                creation,
                proxy,
                operation,
                reason,
                early_report,
                prepared,
            }),
            Err(_) => unreachable!("InitialProxyProgress::Settled matched take_settled"),
        }
    }

    pub(in super::super) fn begin_stop_after_initial_failure(
        self,
        child: CreationId,
    ) -> Result<(Self, ProxyOperation<behavior::Here, Worker>), Self> {
        let Self::Operating(mut members) = self else {
            return Err(self);
        };
        let Some(index) = members.index_of_creation(child) else {
            return Err(Self::Operating(members));
        };
        match members.try_modify_in_place(index, |member| match member {
            RosterOwner::Starting(ProxyStartingMember::Initial {
                role,
                creation,
                proxy,
                prepared,
                ..
            }) => {
                let (stopping, operation) =
                    ProxyStoppingMember::begin_with_prepared(role, creation, proxy, prepared);
                Ok((RosterOwner::Stopping(stopping), operation))
            }
            member => Err((member, ())),
        }) {
            Ok(operation) => Ok((Self::Operating(members), operation)),
            Err(()) => Err(Self::Operating(members)),
        }
    }
}
