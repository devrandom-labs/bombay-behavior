//! Exact ready-worker stop admission for one fixed roster owner.

use behavior::{
    Behavior, BehaviorAddr, ChildReport, CreationId, EndpointAddress, EstablishedActor,
};

use crate::templates::roster::RoleName;
use crate::templates::worker::{StopKind, stop_kind};
use crate::worker::WorkerSource;
use crate::{ChildStopped, ProxyOutcome, StableProxy, WorkerAttempt};

use super::super::member::{OnlineMember, RosterOwner};
use super::super::proxy::{FixedRoster, ProxyStartingMember};
use super::super::role::{MemberRole, RosterPosition};
use super::super::{EstablishedRoster, RosterPreparation, StartupPlan, Strategy};
use super::{
    PreparingRecovery, RecoveryParticipant, RecoveryPreparation, RecoveryRosterOwner,
    SupervisorRecovery,
};

pub(in super::super) struct StoppedMember<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) role: MemberRole<Role>,
    pub(in super::super) creation: CreationId,
    pub(in super::super) proxy: EstablishedActor<StableProxy<Worker, Plan>>,
    pub(in super::super) worker: WorkerAttempt,
    pub(in super::super) readiness: Plan::Ready,
    pub(in super::super) stopped: ChildStopped<BehaviorAddr<Worker>>,
}

pub(in super::super) struct EmptyMember<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) role: MemberRole<Role>,
    pub(in super::super) creation: CreationId,
    pub(in super::super) proxy: EstablishedActor<StableProxy<Worker, Plan>>,
    pub(in super::super) worker: WorkerAttempt,
    pub(in super::super) readiness: Plan::Ready,
    pub(in super::super) stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
}

impl<Role, Worker, Plan> StoppedMember<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) fn live_proxy_role(&self, child: CreationId) -> Option<RoleName<Role>> {
        (self.creation == child).then(|| self.role.name())
    }

    fn into_empty(
        self,
    ) -> (
        EmptyMember<Role, Worker, Plan>,
        ChildStopped<BehaviorAddr<Worker>>,
    ) {
        let Self {
            role,
            creation,
            proxy,
            worker,
            readiness,
            stopped,
        } = self;
        (
            EmptyMember {
                role,
                creation,
                proxy,
                worker,
                readiness,
                stopped: None,
            },
            stopped,
        )
    }

    pub(in super::super) fn retain_stop(self) -> EmptyMember<Role, Worker, Plan> {
        let (mut member, stopped) = self.into_empty();
        member.stopped = Some(stopped);
        member
    }
}

impl<Role, Worker, Plan> EmptyMember<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) fn position(&self) -> super::super::role::RosterPosition {
        self.role.position()
    }

    pub(in super::super) fn role(&self) -> &Role {
        self.role.role()
    }

    pub(in super::super) fn live_proxy_role(&self, child: CreationId) -> Option<RoleName<Role>> {
        (self.creation == child).then(|| self.role.name())
    }
}

pub(in super::super) struct AcceptedWorkerStop<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    owners: Vec<RosterOwner<Role, Worker, Plan>>,
    member: StoppedMember<Role, Worker, Plan>,
}

pub(in super::super) enum ReadinessPublication {
    Published,
    Pending,
}

pub(in super::super) enum WorkerStopDecision<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    Accepted(AcceptedWorkerStop<Role, Worker, Plan>),
    Rejected {
        roster: FixedRoster<Role, Worker, Plan>,
        report: ChildReport<ProxyOutcome<Worker, Plan>>,
    },
}

/// Why a peer selected by a coordinated recovery cannot join it.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(in super::super) enum PeerConflict {
    /// Its worker is being started or replaced, which settles by itself.
    Replacing,
    /// Its role never recovers again.
    Unrecoverable,
}

impl<Role, Worker, Plan> RosterOwner<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    fn owns_online_proxy(&self, child: CreationId) -> bool {
        matches!(self, Self::Online(member) if member.creation == child)
    }

    fn conflict(&self, strategy: Strategy, trigger: RosterPosition) -> Option<PeerConflict> {
        if let Self::Recovery(RecoveryRosterOwner::Admitted(recovery)) = self {
            return recovery.conflict(strategy, trigger);
        }
        self.last_roster_position()
            .filter(|peer| strategy.recovers_peer(trigger, *peer))?;
        match self {
            Self::Online(_) | Self::AwaitingRecovery(_) => None,
            Self::Starting(ProxyStartingMember::Initial { pending, .. }) if !pending.rejected() => {
                None
            }
            Self::Starting(ProxyStartingMember::WaitingForAuthorization { .. })
            | Self::Recovery(_) => Some(PeerConflict::Replacing),
            Self::Starting(_)
            | Self::Stopping(_)
            | Self::Empty(_)
            | Self::Unrecovered(_)
            | Self::Retired { .. } => Some(PeerConflict::Unrecoverable),
        }
    }
}

impl<Role, Worker, Plan> FixedRoster<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) fn accept_worker_stop(
        self,
        report: ChildReport<ProxyOutcome<Worker, Plan>>,
    ) -> WorkerStopDecision<Role, Worker, Plan> {
        let Self::Operating(mut owners) = self else {
            return WorkerStopDecision::Rejected {
                roster: self,
                report,
            };
        };
        let declaration = match owners
            .iter()
            .position(|owner| owner.owns_online_proxy(report.child))
        {
            Some(declaration) => declaration,
            None => {
                return WorkerStopDecision::Rejected {
                    roster: Self::Operating(owners),
                    report,
                };
            }
        };
        let owner = owners.remove(declaration);
        let RosterOwner::Online(OnlineMember {
            role,
            creation,
            proxy,
            worker,
            readiness,
        }) = owner
        else {
            owners.insert(declaration, owner);
            return WorkerStopDecision::Rejected {
                roster: Self::Operating(owners),
                report,
            };
        };
        let ProxyOutcome::WorkerStopped {
            worker: reported_worker,
            stopped,
        } = report.report
        else {
            owners.insert(
                declaration,
                RosterOwner::Online(OnlineMember {
                    role,
                    creation,
                    proxy,
                    worker,
                    readiness,
                }),
            );
            return WorkerStopDecision::Rejected {
                roster: Self::Operating(owners),
                report,
            };
        };
        if reported_worker != worker {
            owners.insert(
                declaration,
                RosterOwner::Online(OnlineMember {
                    role,
                    creation,
                    proxy,
                    worker,
                    readiness,
                }),
            );
            return WorkerStopDecision::Rejected {
                roster: Self::Operating(owners),
                report: ChildReport::new(
                    report.child,
                    ProxyOutcome::WorkerStopped {
                        worker: reported_worker,
                        stopped,
                    },
                    report.at,
                ),
            };
        }
        WorkerStopDecision::Accepted(AcceptedWorkerStop::new(
            owners,
            OnlineMember {
                role,
                creation,
                proxy,
                worker,
                readiness,
            },
            stopped,
        ))
    }
}

/// The strongest conflict among the peers that a stop at `trigger` selects.
fn peer_conflict<Role, Worker, Plan>(
    owners: &[RosterOwner<Role, Worker, Plan>],
    strategy: Strategy,
    trigger: RosterPosition,
) -> Option<PeerConflict>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    owners
        .iter()
        .filter_map(|owner| owner.conflict(strategy, trigger))
        .max()
}

impl<Role, Worker, Plan> FixedRoster<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    /// Take the next waiting stop whose selected peers can all recover with it.
    ///
    /// Independent recoveries start in stop order. Coordinated ones start with
    /// the first declared role, whose recovery selects the most peers.
    pub(in super::super) fn take_waiting_stop(
        self,
        strategy: Strategy,
    ) -> Result<AcceptedWorkerStop<Role, Worker, Plan>, Self> {
        let Self::Operating(mut owners) = self else {
            return Err(self);
        };
        let next = owners
            .iter()
            .enumerate()
            .filter_map(|(declaration, owner)| match owner {
                RosterOwner::AwaitingRecovery(member) => Some((declaration, member)),
                _ => None,
            })
            .filter(|(_, member)| {
                peer_conflict(&owners, strategy, member.role.position())
                    != Some(PeerConflict::Replacing)
            })
            .map(|(declaration, member)| {
                let stopped_at = match strategy {
                    Strategy::OneForOne => Some(member.stopped.at),
                    Strategy::OneForAll | Strategy::RestForOne => None,
                };
                (stopped_at, member.role.position(), declaration)
            })
            .min();
        let Some((_, _, declaration)) = next else {
            return Err(Self::Operating(owners));
        };
        match owners.remove(declaration) {
            RosterOwner::AwaitingRecovery(member) => Ok(AcceptedWorkerStop { owners, member }),
            owner => {
                owners.insert(declaration, owner);
                Err(Self::Operating(owners))
            }
        }
    }
}

impl<Role, Worker, Plan> AcceptedWorkerStop<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) fn new(
        owners: Vec<RosterOwner<Role, Worker, Plan>>,
        OnlineMember {
            role,
            creation,
            proxy,
            worker,
            readiness,
        }: OnlineMember<Role, Worker, Plan>,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    ) -> Self {
        Self {
            owners,
            member: StoppedMember {
                role,
                creation,
                proxy,
                worker,
                readiness,
                stopped,
            },
        }
    }

    pub(in super::super) fn kind(&self) -> StopKind {
        stop_kind(&self.member.stopped.outcome)
    }

    pub(in super::super) fn discharge_stop(self) -> FixedRoster<Role, Worker, Plan> {
        let mut owners = self.owners;
        let (member, _) = self.member.into_empty();
        owners.push(RosterOwner::Empty(member));
        FixedRoster::Operating(owners)
    }

    pub(in super::super) fn release_stop(
        self,
    ) -> (
        FixedRoster<Role, Worker, Plan>,
        RoleName<Role>,
        ChildStopped<BehaviorAddr<Worker>>,
    ) {
        let mut owners = self.owners;
        let (member, stopped) = self.member.into_empty();
        let role = member.role.name();
        owners.push(RosterOwner::Empty(member));
        (FixedRoster::Operating(owners), role, stopped)
    }

    /// Keep the complete stop until its recovery can start.
    pub(in super::super) fn await_recovery(self) -> FixedRoster<Role, Worker, Plan> {
        let Self { mut owners, member } = self;
        owners.push(RosterOwner::AwaitingRecovery(member));
        FixedRoster::Operating(owners)
    }

    /// Return the exact stop; its role stays empty behind the live proxy.
    pub(in super::super) fn reject(
        self,
    ) -> (
        FixedRoster<Role, Worker, Plan>,
        ChildReport<ProxyOutcome<Worker, Plan>>,
    ) {
        let Self { mut owners, member } = self;
        let (member, stopped) = member.into_empty();
        let report = stop_report(member.creation, member.worker.clone(), stopped);
        owners.push(RosterOwner::Empty(member));
        (FixedRoster::Operating(owners), report)
    }

    /// Return the exact stop and the unchanged roster it was reported to.
    pub(in super::super) fn decline(
        self,
    ) -> (
        FixedRoster<Role, Worker, Plan>,
        ChildReport<ProxyOutcome<Worker, Plan>>,
    ) {
        let Self {
            mut owners,
            member:
                StoppedMember {
                    role,
                    creation,
                    proxy,
                    worker,
                    readiness,
                    stopped,
                },
        } = self;
        let report = stop_report(creation, worker.clone(), stopped);
        owners.push(RosterOwner::Online(OnlineMember {
            role,
            creation,
            proxy,
            worker,
            readiness,
        }));
        (FixedRoster::Operating(owners), report)
    }

    /// Prepare one recovery of this role and every peer its strategy selects.
    ///
    /// # Errors
    ///
    /// Returns the unchanged stop and preparation with the conflict of a
    /// selected peer that cannot join the recovery.
    pub(in super::super) fn begin_recovery<Source, PreparationReturn>(
        self,
        preparation: RecoveryPreparation<Source>,
    ) -> Result<
        (
            SupervisorRecovery<Source, PreparationReturn>,
            FixedRoster<Role, Worker, Plan>,
            RosterPreparation<Source, Role, Worker, Plan>,
        ),
        (Self, RecoveryPreparation<Source>, PeerConflict),
    >
    where
        Role: Send + Sync,
        Worker: Send,
        Source: WorkerSource<Role, Worker, Plan>,
    {
        let strategy = preparation.strategy();
        let trigger = self.member.role.position();
        if let Some(conflict) = peer_conflict(&self.owners, strategy, trigger) {
            return Err((self, preparation, conflict));
        }
        let Self { mut owners, member } = self;
        let established = EstablishedRoster::from_live_proxies(
            owners
                .iter()
                .flat_map(RosterOwner::live_proxies)
                .chain([(&member.role, &member.proxy)]),
        );
        owners.sort_by_key(RosterOwner::last_roster_position);
        let mut unselected = Vec::with_capacity(owners.len());
        let mut peers = Vec::new();
        for owner in owners {
            match owner {
                RosterOwner::Recovery(RecoveryRosterOwner::Admitted(mut recovery)) => {
                    peers.extend(recovery.take_unissued(strategy, trigger));
                    if !recovery.is_finished() {
                        unselected.push(RosterOwner::Recovery(RecoveryRosterOwner::Admitted(
                            recovery,
                        )));
                    }
                }
                owner
                    if owner
                        .last_roster_position()
                        .is_some_and(|peer| strategy.recovers_peer(trigger, peer)) =>
                {
                    match RecoveryParticipant::select(owner) {
                        Ok(peer) => peers.push(peer),
                        Err(owner) => unselected.push(owner),
                    }
                }
                owner => unselected.push(owner),
            }
        }
        peers.sort_by_key(RecoveryParticipant::position);
        let (before_trigger, after_trigger) = peers
            .into_iter()
            .partition(|peer| peer.position() < trigger);
        let (recovery, selected, request) = PreparingRecovery::begin(
            preparation,
            before_trigger,
            member,
            after_trigger,
            established,
        );
        unselected.push(RosterOwner::Recovery(RecoveryRosterOwner::Preparing(
            selected,
        )));
        Ok((recovery, FixedRoster::Operating(unselected), request))
    }
}

fn stop_report<Worker, Plan>(
    proxy: CreationId,
    worker: WorkerAttempt,
    stopped: ChildStopped<BehaviorAddr<Worker>>,
) -> ChildReport<ProxyOutcome<Worker, Plan>>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
{
    let at = stopped.at;
    ChildReport::new(proxy, ProxyOutcome::WorkerStopped { worker, stopped }, at)
}

#[cfg(test)]
mod compile_contract {
    #[expect(
        dead_code,
        reason = "compile-only proof that the exact stop owns its classification"
    )]
    fn accepted_stop_owns_one_terminal_cause<Role, Worker, Plan>(
        accepted: super::AcceptedWorkerStop<Role, Worker, Plan>,
    ) where
        Worker: behavior::Behavior,
        Plan: crate::StartupPlan,
        behavior::BehaviorAddr<Worker>: behavior::EndpointAddress,
        crate::StableProxy<Worker, Plan>:
            behavior::Behavior<Protocol = <Worker as behavior::Behavior>::Protocol>,
    {
        let super::AcceptedWorkerStop {
            owners: _,
            member: _,
        } = accepted;
    }
}
