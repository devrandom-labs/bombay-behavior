//! Exact StableProxy outcome correlation for fixed-roster members.

use core::mem;

use behavior::{
    Behavior, BehaviorAddr, ChildInputReason, ChildReport, CreationId, EndpointAddress,
    EstablishedActor,
};

use crate::templates::proxy::{InitialProxyReport, SettledInitialProxy};
use crate::templates::roster::RoleName;
use crate::{
    ChildStopped, InitialWorkerOutcome, ProxyOperation, ProxyOutcome, StableProxy,
    WorkerStartResult,
};

use super::super::member::{OnlineMember, RosterOwner};
use super::super::role::MemberRole;
use super::super::shutdown::FixedProxyOwnership;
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
        let Some(pending) = members.iter_mut().find_map(|member| match member {
            RosterOwner::Starting(ProxyStartingMember::Initial {
                creation, pending, ..
            }) if *creation == report.child => Some(pending),
            RosterOwner::Recovery(recovery) => recovery.initial_startup(report.child),
            _ => None,
        }) else {
            return Err(report);
        };
        pending
            .retain_report(report.report, report.at)
            .map_err(|outcome| ChildReport::new(report.child, outcome, report.at))
    }

    /// Accept the report a proxy still owed when it left the operating roster.
    pub(in super::super) fn accept_retired_report(
        &mut self,
        report: ChildReport<ProxyOutcome<Worker>>,
    ) -> Result<(), ChildReport<ProxyOutcome<Worker>>> {
        let Self::Operating(members) = self else {
            return Err(report);
        };
        let Some(retained) = members.iter_mut().find_map(|member| match member {
            RosterOwner::Retired { proxy, ownership } if proxy.accepts_child(report.child) => {
                Some(ownership)
            }
            _ => None,
        }) else {
            return Err(report);
        };
        let ownership = mem::replace(retained, FixedProxyOwnership::Unavailable);
        match ownership.accept_outcome(report.report, report.at) {
            Ok(ownership) => {
                *retained = ownership;
                Ok(())
            }
            Err((ownership, outcome)) => {
                *retained = ownership;
                Err(ChildReport::new(report.child, outcome, report.at))
            }
        }
    }

    pub(in super::super) fn take_initial_outcome(
        members: &mut Vec<RosterOwner<Role, Worker>>,
    ) -> Option<InitialProxyDecision<Role, Worker>> {
        for index in 0..members.len() {
            let member = members.remove(index);
            let RosterOwner::Starting(ProxyStartingMember::Initial {
                role,
                creation,
                proxy,
                pending,
                prepared,
            }) = member
            else {
                members.insert(index, member);
                continue;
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
                }) => {
                    return match outcome {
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
                            members.insert(
                                index,
                                RosterOwner::Starting(ProxyStartingMember::Initial {
                                    role,
                                    creation,
                                    proxy,
                                    pending: retained,
                                    prepared,
                                }),
                            );
                            Some(InitialProxyDecision::Failed {
                                role: name,
                                report: ChildReport::new(
                                    creation,
                                    ProxyOutcome::Initial { outcome },
                                    at,
                                ),
                            })
                        }
                    };
                }
                Ok(SettledInitialProxy::InputRejected {
                    operation,
                    reason,
                    early_report,
                }) => {
                    return Some(InitialProxyDecision::InputRejected {
                        role,
                        creation,
                        proxy,
                        operation,
                        reason,
                        early_report,
                        prepared,
                    });
                }
                Err(pending) => {
                    members.insert(
                        index,
                        RosterOwner::Starting(ProxyStartingMember::Initial {
                            role,
                            creation,
                            proxy,
                            pending,
                            prepared,
                        }),
                    );
                }
            }
        }
        None
    }

    pub(in super::super) fn begin_stop_after_initial_failure(
        self,
        child: CreationId,
    ) -> Result<(Self, ProxyOperation<behavior::Here, Worker>), Self> {
        let Self::Operating(mut members) = self else {
            return Err(self);
        };
        let Some(index) = members.iter().position(|member| matches!(
            member, RosterOwner::Starting(ProxyStartingMember::Initial { creation, .. }) if *creation == child
        )) else { return Err(Self::Operating(members)) };
        let RosterOwner::Starting(ProxyStartingMember::Initial {
            role,
            creation,
            proxy,
            prepared,
            ..
        }) = members.remove(index)
        else {
            unreachable!("the selected member owns its initial startup")
        };
        let (stopping, operation) =
            ProxyStoppingMember::begin_with_prepared(role, creation, proxy, prepared);
        members.insert(index, RosterOwner::Stopping(stopping));
        Ok((Self::Operating(members), operation))
    }
}
