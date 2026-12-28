//! Exact StableProxy outcome correlation for fixed-roster members.

use core::mem;

use behavior::{Behavior, BehaviorAddr, ChildReport, CreationId, EndpointAddress};

use crate::templates::proxy::InitialProxyReport;
use crate::templates::roster::RoleName;
use crate::{
    ChildStopped, InitialWorkerOutcome, ProxyOperation, ProxyOutcome, StableProxy,
    WorkerStartResult,
};

use super::super::StartupPlan;
use super::super::member::{OnlineMember, RosterOwner};
use super::super::shutdown::FixedProxyOwnership;
use super::FixedRoster;
use super::start::ProxyStartingMember;
use super::stop::ProxyStoppingMember;

pub(in super::super) enum InitialProxyDecision<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    Ready(
        OnlineMember<Role, Worker, Plan>,
        Option<ChildStopped<BehaviorAddr<Worker>>>,
    ),
    Failed {
        role: RoleName<Role>,
        report: ChildReport<ProxyOutcome<Worker, Plan>>,
    },
}

impl<Role, Worker, Plan> FixedRoster<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) fn retain_initial_report(
        &mut self,
        report: ChildReport<ProxyOutcome<Worker, Plan>>,
    ) -> Result<(), ChildReport<ProxyOutcome<Worker, Plan>>> {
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
        report: ChildReport<ProxyOutcome<Worker, Plan>>,
    ) -> Result<(), ChildReport<ProxyOutcome<Worker, Plan>>> {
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
        members: &mut Vec<RosterOwner<Role, Worker, Plan>>,
    ) -> Option<InitialProxyDecision<Role, Worker, Plan>> {
        let (index, initial) =
            members
                .iter_mut()
                .enumerate()
                .find_map(|(index, member)| match member {
                    RosterOwner::Starting(ProxyStartingMember::Initial { pending, .. }) => {
                        pending.take_report().map(|initial| (index, initial))
                    }
                    _ => None,
                })?;
        let RosterOwner::Starting(ProxyStartingMember::Initial {
            role,
            creation,
            proxy,
            pending,
        }) = members.remove(index)
        else {
            unreachable!("the selected member owns its initial startup")
        };
        let InitialProxyReport {
            outcome,
            at,
            stopped,
        } = initial;
        match outcome {
            InitialWorkerOutcome::Resolved {
                result: WorkerStartResult::Ready { attempt, readiness },
            } => Some(InitialProxyDecision::Ready(
                OnlineMember {
                    role,
                    creation,
                    proxy,
                    worker: attempt,
                    readiness,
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
                        pending,
                    }),
                );
                Some(InitialProxyDecision::Failed {
                    role: name,
                    report: ChildReport::new(creation, ProxyOutcome::Initial { outcome }, at),
                })
            }
        }
    }

    pub(in super::super) fn begin_stop_after_initial_failure(
        self,
        child: CreationId,
    ) -> Result<(Self, ProxyOperation<behavior::Here, Worker, Plan>), Self> {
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
            ..
        }) = members.remove(index)
        else {
            unreachable!("the selected member owns its initial startup")
        };
        let (stopping, operation) = ProxyStoppingMember::begin(role, creation, proxy);
        members.insert(index, RosterOwner::Stopping(stopping));
        Ok((Self::Operating(members), operation))
    }
}
