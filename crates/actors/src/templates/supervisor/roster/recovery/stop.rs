//! Exact ready-worker stop admission for one fixed roster owner.

use behavior::{
    Behavior, BehaviorAddr, ChildReport, CreationId, EndpointAddress, EstablishedActor,
};

use crate::templates::roster::RoleName;
use crate::templates::worker::{StopKind, stop_kind};
use crate::worker::WorkerSource;
use crate::{ChildStopped, ProxyOutcome, StableProxy, WorkerAttempt};

use super::super::member::{OnlineMember, OwnerTable, RosterOwner};
use super::super::proxy::{FixedRoster, ProxyStartingMember};
use super::super::role::{MemberRole, RosterPosition};
use super::super::{EstablishedRoster, RosterPreparation, Strategy};
use super::{
    PreparingRecovery, RecoveryParticipant, RecoveryPreparation, RecoveryRosterOwner,
    SupervisorRecovery,
};

pub(in super::super) struct StoppedMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) role: MemberRole<Role>,
    pub(in super::super) creation: CreationId,
    pub(in super::super) proxy: EstablishedActor<StableProxy<Worker>>,
    pub(in super::super) worker: WorkerAttempt,
    pub(in super::super) stopped: ChildStopped<BehaviorAddr<Worker>>,
}

pub(in super::super) struct EmptyMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) role: MemberRole<Role>,
    pub(in super::super) creation: CreationId,
    pub(in super::super) proxy: EstablishedActor<StableProxy<Worker>>,
    pub(in super::super) worker: WorkerAttempt,
    pub(in super::super) stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
}

impl<Role, Worker> StoppedMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) fn live_proxy_role(&self, child: CreationId) -> Option<RoleName<Role>> {
        (self.creation == child).then(|| self.role.name())
    }

    fn into_empty(
        self,
    ) -> (
        EmptyMember<Role, Worker>,
        ChildStopped<BehaviorAddr<Worker>>,
    ) {
        let Self {
            role,
            creation,
            proxy,
            worker,
            stopped,
        } = self;
        (
            EmptyMember {
                role,
                creation,
                proxy,
                worker,
                stopped: None,
            },
            stopped,
        )
    }

    pub(in super::super) fn retain_stop(self) -> EmptyMember<Role, Worker> {
        let (mut member, stopped) = self.into_empty();
        member.stopped = Some(stopped);
        member
    }
}

impl<Role, Worker> EmptyMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) fn position(&self) -> super::super::role::RosterPosition {
        self.role.position()
    }

    pub(in super::super) fn role(&self) -> &Role {
        self.role.role()
    }
}

pub(in super::super) struct AcceptedWorkerStop<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    owners: OwnerTable<Role, Worker>,
    member: StoppedMember<Role, Worker>,
}

pub(in super::super) enum ReadinessPublication {
    Published,
    Pending,
}

pub(in super::super) enum WorkerStopDecision<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Accepted(AcceptedWorkerStop<Role, Worker>),
    Rejected {
        roster: FixedRoster<Role, Worker>,
        report: ChildReport<ProxyOutcome<Worker>>,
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

impl<Role, Worker> RosterOwner<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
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

impl<Role, Worker> FixedRoster<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) fn accept_worker_stop(
        self,
        report: ChildReport<ProxyOutcome<Worker>>,
    ) -> WorkerStopDecision<Role, Worker> {
        let Self::Operating(mut owners) = self else {
            return WorkerStopDecision::Rejected {
                roster: self,
                report,
            };
        };
        let Some(index) = owners.index_of_creation(report.child) else {
            return WorkerStopDecision::Rejected {
                roster: Self::Operating(owners),
                report,
            };
        };
        if !matches!(owners.get(index), Some(RosterOwner::Online(member)) if member.creation == report.child)
        {
            return WorkerStopDecision::Rejected {
                roster: Self::Operating(owners),
                report,
            };
        }
        let RosterOwner::Online(OnlineMember {
            role,
            creation,
            proxy,
            worker,
        }) = owners.remove_at(index)
        else {
            unreachable!("the indexed owner is online")
        };
        let ProxyOutcome::WorkerStopped {
            worker: reported_worker,
            stopped,
        } = report.report
        else {
            owners.push(RosterOwner::Online(OnlineMember {
                role,
                creation,
                proxy,
                worker,
            }));
            return WorkerStopDecision::Rejected {
                roster: Self::Operating(owners),
                report,
            };
        };
        if reported_worker != worker || stopped.child != worker.creation() {
            owners.push(RosterOwner::Online(OnlineMember {
                role,
                creation,
                proxy,
                worker,
            }));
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
            },
            stopped,
        ))
    }
}

/// The strongest conflict among the peers that a stop at `trigger` selects.
fn peer_conflict<Role, Worker>(
    owners: &OwnerTable<Role, Worker>,
    strategy: Strategy,
    trigger: RosterPosition,
) -> Option<PeerConflict>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    owners
        .iter()
        .filter_map(|owner| owner.conflict(strategy, trigger))
        .max()
}

impl<Role, Worker> FixedRoster<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    /// Take the next waiting stop whose selected peers can all recover with it.
    ///
    /// Independent recoveries start in stop order. Coordinated ones start with
    /// the first declared role, whose recovery selects the most peers.
    pub(in super::super) fn take_waiting_stop(
        self,
        strategy: Strategy,
    ) -> Result<AcceptedWorkerStop<Role, Worker>, Self> {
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
        match owners.remove_at(declaration) {
            RosterOwner::AwaitingRecovery(member) => Ok(AcceptedWorkerStop { owners, member }),
            owner => {
                owners.push(owner);
                Err(Self::Operating(owners))
            }
        }
    }
}

impl<Role, Worker> AcceptedWorkerStop<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) fn new(
        owners: OwnerTable<Role, Worker>,
        OnlineMember {
            role,
            creation,
            proxy,
            worker,
        }: OnlineMember<Role, Worker>,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    ) -> Self {
        Self {
            owners,
            member: StoppedMember {
                role,
                creation,
                proxy,
                worker,
                stopped,
            },
        }
    }

    pub(in super::super) fn kind(&self) -> StopKind {
        stop_kind(&self.member.stopped.outcome)
    }

    pub(in super::super) fn discharge_stop(self) -> FixedRoster<Role, Worker> {
        let mut owners = self.owners;
        let (member, _) = self.member.into_empty();
        owners.push(RosterOwner::Empty(member));
        FixedRoster::Operating(owners)
    }

    pub(in super::super) fn release_stop(
        self,
    ) -> (
        FixedRoster<Role, Worker>,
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
    pub(in super::super) fn await_recovery(self) -> FixedRoster<Role, Worker> {
        let Self { mut owners, member } = self;
        owners.push(RosterOwner::AwaitingRecovery(member));
        FixedRoster::Operating(owners)
    }

    /// Return the exact stop; its role stays empty behind the live proxy.
    pub(in super::super) fn reject(
        self,
    ) -> (FixedRoster<Role, Worker>, ChildReport<ProxyOutcome<Worker>>) {
        let Self { mut owners, member } = self;
        let (member, stopped) = member.into_empty();
        let report = stop_report(member.creation, member.worker.clone(), stopped);
        owners.push(RosterOwner::Empty(member));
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
            FixedRoster<Role, Worker>,
            RosterPreparation<Source, Role, Worker>,
        ),
        (Self, RecoveryPreparation<Source>, PeerConflict),
    >
    where
        Role: Send + Sync,
        Worker: Send,
        Source: WorkerSource<Role, Worker>,
    {
        let strategy = preparation.strategy();
        let trigger = self.member.role.position();
        if let Some(conflict) = peer_conflict(&self.owners, strategy, trigger) {
            return Err((self, preparation, conflict));
        }
        let Self { owners, member } = self;
        let established = EstablishedRoster::from_live_proxies(
            owners
                .iter()
                .flat_map(RosterOwner::live_proxies)
                .chain([(&member.role, &member.proxy)]),
        );
        let mut owners = owners.into_vec();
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
        Ok((
            recovery,
            FixedRoster::Operating(OwnerTable::from_vec(unselected)),
            request,
        ))
    }
}

fn stop_report<Worker>(
    proxy: CreationId,
    worker: WorkerAttempt,
    stopped: ChildStopped<BehaviorAddr<Worker>>,
) -> ChildReport<ProxyOutcome<Worker>>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
{
    let at = stopped.at;
    ChildReport::new(proxy, ProxyOutcome::WorkerStopped { worker, stopped }, at)
}

#[cfg(test)]
mod compile_contract {
    use std::time::Instant;

    use behavior::{CreationSequence, EstablishedActor, SettledItem};

    use crate::templates::pool::worker::startup_pool_correlation::{
        StartupEndpoint, StartupWorker,
    };
    use crate::templates::proxy::PendingProxyInput;
    use crate::templates::restart::{RestartLimit, RestartRelease};
    use crate::templates::supervisor::roster::member::{OnlineMember, OwnerTable, RosterOwner};
    use crate::templates::supervisor::roster::proxy::ProxyStartingMember;
    use crate::templates::supervisor::roster::recovery::{
        RecoveryChoice, SupervisorRecovery, WorkerPreparationRetirement,
    };
    use crate::templates::supervisor::roster::role::{MemberRole, RosterPosition};
    use crate::templates::supervisor::roster::{Recovery, RecoveryPolicy, Strategy};
    use crate::templates::worker::StopKind;
    use crate::worker::WorkerSource;
    use crate::{ChildStopped, ProxyOperation, StableProxy, WorkerAttempt, WorkerSubmission};

    use super::{AcceptedWorkerStop, PeerConflict};

    struct TestSource;

    impl WorkerSource<&'static str, StartupWorker> for TestSource {
        type WorkerRejection = ();
        type SourceRejection = ();
    }

    #[expect(
        dead_code,
        reason = "compile-only proof that the exact stop owns its classification"
    )]
    fn accepted_stop_owns_one_terminal_cause<Role, Worker>(
        accepted: super::AcceptedWorkerStop<Role, Worker>,
    ) where
        Worker: behavior::Behavior,
        behavior::BehaviorAddr<Worker>: behavior::EndpointAddress,
        crate::StableProxy<Worker>:
            behavior::Behavior<Protocol = <Worker as behavior::Behavior>::Protocol>,
    {
        let super::AcceptedWorkerStop {
            owners: _,
            member: _,
        } = accepted;
    }

    #[test]
    fn conflict_detects_rejected_initial_proxy_and_begin_recovery_orders_trigger_before_equal_slot_peer()
     {
        let mut creations = CreationSequence::default();
        let c0 = creations.issue().expect("c0");
        let c1 = creations.issue().expect("c1");
        let c2 = creations.issue().expect("c2");

        let proxy0 = EstablishedActor::<StableProxy<StartupWorker>>::issued(StartupEndpoint(20));
        let (w_ok, op_ok) =
            ProxyOperation::<behavior::Here, _>::initial(c0, WorkerSubmission::new(StartupWorker));
        let pending_ok = PendingProxyInput::new(w_ok);
        drop(op_ok);
        let owner_ok = RosterOwner::<&str, StartupWorker>::starting(ProxyStartingMember::Initial {
            role: MemberRole::declared(RosterPosition::new(2), "gamma"),
            creation: c0,
            proxy: proxy0.clone(),
            pending: pending_ok,
            prepared: None,
        });
        assert!(
            owner_ok
                .conflict(Strategy::OneForAll, RosterPosition::new(1))
                .is_none()
        );

        let (w_rej, op_rej) = ProxyOperation::initial(c0, WorkerSubmission::new(StartupWorker));
        let mut pending_rej = PendingProxyInput::new(w_rej);
        let Ok(None) = pending_rej.admit(SettledItem::Unattempted(op_rej)) else {
            panic!("rejects");
        };
        let owner_rej =
            RosterOwner::<&str, StartupWorker>::starting(ProxyStartingMember::Initial {
                role: MemberRole::declared(RosterPosition::new(2), "gamma"),
                creation: c0,
                proxy: proxy0,
                pending: pending_rej,
                prepared: None,
            });
        assert!(matches!(
            owner_rej.conflict(Strategy::OneForAll, RosterPosition::new(1)),
            Some(PeerConflict::Unrecoverable)
        ));

        // Peer at position 1 alongside trigger at position 1 must partition after trigger (`<`, not `<=`),
        // so the first requested role in `PrepareWorkers` is the trigger ("trigger_role"), not "peer_role"!
        let peer_same_pos = RosterOwner::<&str, StartupWorker>::Online(OnlineMember {
            role: MemberRole::declared(RosterPosition::new(1), "peer_role"),
            creation: c2,
            proxy: EstablishedActor::<StableProxy<StartupWorker>>::issued(StartupEndpoint(22)),
            worker: WorkerAttempt::issued(c2),
        });
        let accepted = AcceptedWorkerStop::new(
            OwnerTable::from_vec(vec![peer_same_pos]),
            OnlineMember {
                role: MemberRole::declared(RosterPosition::new(1), "trigger_role"),
                creation: c1,
                proxy: EstablishedActor::<StableProxy<StartupWorker>>::issued(StartupEndpoint(21)),
                worker: WorkerAttempt::issued(c1),
            },
            ChildStopped::new(c1, Err(crate::Crash::Failed), Instant::now()),
        );
        let sup_rec: SupervisorRecovery<
            TestSource,
            WorkerPreparationRetirement<TestSource, &'static str, StartupWorker>,
        > = Recovery::permanent(
            TestSource,
            RecoveryPolicy {
                strategy: Strategy::OneForAll,
                limit: RestartLimit::DEFAULT,
                delay: RestartRelease::immediate(),
            },
        )
        .into();
        let RecoveryChoice::Prepare(prep) = sup_rec.choose(StopKind::Abnormal) else {
            panic!("expected Prepare");
        };
        let Ok((_rec, _roster, request)) = accepted.begin_recovery::<_, ()>(prep) else {
            panic!("begin_recovery succeeds");
        };
        let (_src, first_role, remaining_roles) = request.into_parts();
        assert_eq!(*first_role.role(), "trigger_role");
        assert_eq!(remaining_roles.len(), 1);
        assert_eq!(*remaining_roles[0].role(), "peer_role");
    }
}
