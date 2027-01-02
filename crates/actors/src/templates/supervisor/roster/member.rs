//! One fixed-roster member and the values valid in its current phase.

use std::collections::HashMap;

use behavior::{
    Behavior, BehaviorAddr, CreationId, EndpointAddress, EstablishedActor, EstablishedRecipient,
    Protocol,
};
use foldhash::fast::RandomState;

use crate::templates::roster::RoleName;
use crate::{StableProxy, TimerId, WorkerAttempt, WorkerSubmission};

use super::protocol::{MemberStatus, UnavailablePhase};
use super::proxy::{ProxyCustody, ProxyStartingMember, ProxyStoppingMember, RetiredProxyMember};
use super::recovery::{EmptyMember, RecoveryRosterOwner, StoppedMember, UnrecoveredMember};
use super::role::{MemberRole, RosterPosition};
use super::shutdown::FixedProxyOwnership;

/// Exact live stable proxies of one fixed roster, in declaration order.
///
/// The supervisor derives this value from its current owners each time it asks
/// a source to prepare workers. A role whose proxy is retiring or retired is
/// absent, so a later request never names a proxy that already left the roster.
pub struct EstablishedRoster<Role, Service>
where
    Service: Protocol,
    Service::Addr: EndpointAddress,
{
    members: Vec<(RoleName<Role>, EstablishedRecipient<Service>)>,
}

impl<Role, Service> Clone for EstablishedRoster<Role, Service>
where
    Service: Protocol,
    Service::Addr: EndpointAddress,
{
    fn clone(&self) -> Self {
        Self {
            members: self.members.clone(),
        }
    }
}

impl<Role, Service> EstablishedRoster<Role, Service>
where
    Service: Protocol,
    Service::Addr: EndpointAddress,
{
    pub(super) fn from_live_proxies<'a, Worker>(
        proxies: impl IntoIterator<Item = LiveProxy<'a, Role, Worker>>,
    ) -> Self
    where
        Role: 'a,
        Worker: Behavior<Protocol = Service> + 'a,
        StableProxy<Worker>: Behavior<Protocol = Service>,
    {
        let mut proxies: Vec<_> = proxies.into_iter().collect();
        proxies.sort_by_key(|(role, _)| role.position());
        Self {
            members: proxies
                .into_iter()
                .map(|(role, proxy)| (role.name(), proxy.recipient()))
                .collect(),
        }
    }

    pub(super) fn role_names(&self) -> impl Iterator<Item = RoleName<Role>> {
        self.members.iter().map(|(role, _)| role.clone())
    }

    /// Count the roles that own a live stable proxy.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.members.len()
    }

    /// Whether no role owns a live stable proxy.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// Borrow every role and its exact stable proxy in declaration order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&Role, &EstablishedRecipient<Service>)> {
        self.members
            .iter()
            .map(|(role, proxy)| (role.role(), proxy))
    }

    /// Borrow the exact stable proxy of one role that still owns one.
    #[must_use]
    pub fn get(&self, expected: &Role) -> Option<&EstablishedRecipient<Service>>
    where
        Role: Eq,
    {
        self.iter()
            .find_map(|(role, proxy)| (role == expected).then_some(proxy))
    }
}

pub(super) type LiveProxy<'a, Role, Worker> = (
    &'a MemberRole<Role>,
    &'a EstablishedActor<StableProxy<Worker>>,
);

pub(super) struct OnlineMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) role: MemberRole<Role>,
    pub(super) creation: CreationId,
    pub(super) proxy: EstablishedActor<StableProxy<Worker>>,
    pub(super) worker: WorkerAttempt,
}

impl<Role, Worker> OnlineMember<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn into_custody(
        self,
        prepared: Option<WorkerSubmission<Worker>>,
    ) -> ProxyCustody<Role, Worker> {
        ProxyCustody {
            role: self.role,
            creation: self.creation,
            proxy: self.proxy,
            ownership: FixedProxyOwnership::Ready {
                worker: self.worker,
                prepared,
            },
        }
    }
}

pub(super) enum RosterOwner<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Starting(ProxyStartingMember<Role, Worker>),
    Stopping(ProxyStoppingMember<Role, Worker>),
    Online(OnlineMember<Role, Worker>),
    Empty(EmptyMember<Role, Worker>),
    /// The worker stopped, and its recovery waits for the worker source or for a
    /// peer that is already being replaced.
    AwaitingRecovery(StoppedMember<Role, Worker>),
    Recovery(RecoveryRosterOwner<Role, Worker>),
    Unrecovered(UnrecoveredMember<Role, Worker>),
    /// The proxy is gone; `ownership` still settles the input it left behind.
    Retired {
        proxy: RetiredProxyMember<Role, Worker>,
        ownership: FixedProxyOwnership<Worker>,
    },
}

impl<Role, Worker> RosterOwner<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn append_status(
        &self,
        members: &mut Vec<(RosterPosition, MemberStatus<Worker::Protocol>)>,
    ) {
        match self {
            Self::Starting(member) => member.append_status(members),
            Self::Stopping(member) => {
                members.push((member.position(), UnavailablePhase::Stopping.status()))
            }
            Self::Online(member) => members.push((
                member.role.position(),
                MemberStatus::Ready {
                    proxy: member.proxy.recipient(),
                },
            )),
            Self::Empty(member) => {
                members.push((member.position(), UnavailablePhase::Empty.status()));
            }
            Self::AwaitingRecovery(member) => members.push((
                member.role.position(),
                UnavailablePhase::Recovering.status(),
            )),
            Self::Recovery(recovery) => recovery.append_status(members),
            Self::Unrecovered(member) => {
                members.push((member.position(), UnavailablePhase::Stopping.status()))
            }
            Self::Retired { proxy, .. } => {
                members.push((proxy.position(), UnavailablePhase::Retired.status()))
            }
        }
    }

    pub(super) fn capability(
        &self,
        expected: &Role,
    ) -> Option<Result<EstablishedRecipient<Worker::Protocol>, UnavailablePhase>>
    where
        Role: Eq,
    {
        let (role, current) = match self {
            Self::Starting(member) => {
                let (role, phase) = member.role_phase();
                (role.role(), Err(phase))
            }
            Self::Stopping(member) => (member.role(), Err(UnavailablePhase::Stopping)),
            Self::Online(member) => (member.role.role(), Ok(member.proxy.recipient())),
            Self::Empty(member) => (member.role(), Err(UnavailablePhase::Empty)),
            Self::AwaitingRecovery(member) => {
                (member.role.role(), Err(UnavailablePhase::Recovering))
            }
            Self::Recovery(recovery) => {
                return recovery
                    .find_role(expected)
                    .map(|_| Err(UnavailablePhase::Recovering));
            }
            Self::Unrecovered(member) => (member.role(), Err(UnavailablePhase::Stopping)),
            Self::Retired { proxy, .. } => (proxy.role(), Err(UnavailablePhase::Retired)),
        };
        (role == expected).then_some(current)
    }

    pub(super) fn live_proxy_role(&self, child: CreationId) -> Option<RoleName<Role>> {
        match self {
            Self::Starting(member) => member.live_proxy_role(),
            Self::Stopping(member) => member.live_proxy_role(),
            Self::Online(member) => Some(member.role.name()),
            Self::Empty(member) => Some(member.role.name()),
            Self::AwaitingRecovery(member) => Some(member.role.name()),
            Self::Recovery(recovery) => recovery.live_proxy_role(child),
            Self::Unrecovered(member) => member.live_proxy_role(),
            Self::Retired { .. } => None,
        }
    }

    pub(super) fn live_proxies(&self) -> Vec<LiveProxy<'_, Role, Worker>> {
        match self {
            Self::Starting(member) => member.live_proxy().into_iter().collect(),
            Self::Online(member) => vec![(&member.role, &member.proxy)],
            Self::Empty(member) => vec![(&member.role, &member.proxy)],
            Self::AwaitingRecovery(member) => vec![(&member.role, &member.proxy)],
            Self::Recovery(recovery) => recovery.live_proxies(),
            Self::Stopping(_) | Self::Unrecovered(_) | Self::Retired { .. } => Vec::new(),
        }
    }

    pub(super) fn first_roster_position(&self) -> Option<RosterPosition> {
        match self {
            Self::Starting(member) => Some(member.position()),
            Self::Stopping(member) => Some(member.position()),
            Self::Online(member) => Some(member.role.position()),
            Self::Empty(member) => Some(member.role.position()),
            Self::AwaitingRecovery(member) => Some(member.role.position()),
            Self::Recovery(recovery) => recovery.first_roster_position(),
            Self::Unrecovered(member) => Some(member.position()),
            Self::Retired { proxy, .. } => Some(proxy.position()),
        }
    }

    pub(super) fn last_roster_position(&self) -> Option<RosterPosition> {
        match self {
            Self::Starting(member) => Some(member.position()),
            Self::Stopping(member) => Some(member.position()),
            Self::Online(member) => Some(member.role.position()),
            Self::Empty(member) => Some(member.role.position()),
            Self::AwaitingRecovery(member) => Some(member.role.position()),
            Self::Recovery(recovery) => recovery.last_roster_position(),
            Self::Unrecovered(member) => Some(member.position()),
            Self::Retired { proxy, .. } => Some(proxy.position()),
        }
    }

    pub(super) fn for_each_creation(&self, mut visit: impl FnMut(CreationId)) {
        match self {
            Self::Starting(member) => {
                if let Some(creation) = member.owned_creation() {
                    visit(creation);
                }
            }
            Self::Stopping(member) => visit(member.creation()),
            Self::Online(member) => visit(member.creation),
            Self::Empty(member) => visit(member.creation),
            Self::AwaitingRecovery(member) => visit(member.creation),
            Self::Recovery(recovery) => recovery.for_each_creation(visit),
            Self::Unrecovered(member) => visit(member.creation()),
            Self::Retired { proxy, .. } => visit(proxy.creation()),
        }
    }

    pub(super) const fn recovery_timer_id(&self) -> Option<TimerId> {
        match self {
            Self::Recovery(recovery) => recovery.timer_id(),
            Self::Starting(_)
            | Self::Stopping(_)
            | Self::Online(_)
            | Self::Empty(_)
            | Self::AwaitingRecovery(_)
            | Self::Unrecovered(_)
            | Self::Retired { .. } => None,
        }
    }

    pub(super) const fn is_preparing_recovery(&self) -> bool {
        matches!(self, Self::Recovery(RecoveryRosterOwner::Preparing(_)))
    }

    /// Take the live proxy of an independent member, or return the owner.
    pub(super) fn into_custody(self) -> Result<ProxyCustody<Role, Worker>, Self> {
        match self {
            Self::Starting(ProxyStartingMember::WaitingForAuthorization {
                role,
                creation,
                proxy,
                submission,
            }) => Ok(ProxyCustody {
                role,
                creation,
                proxy,
                ownership: FixedProxyOwnership::Prepared(submission),
            }),
            Self::Starting(ProxyStartingMember::Initial {
                role,
                creation,
                proxy,
                pending,
                prepared,
            }) => Ok(ProxyCustody {
                role,
                creation,
                proxy,
                ownership: FixedProxyOwnership::Initial { pending, prepared },
            }),
            Self::Starting(ProxyStartingMember::DormantProxy {
                role,
                creation,
                proxy,
            }) => Ok(ProxyCustody {
                role,
                creation,
                proxy,
                ownership: FixedProxyOwnership::Unavailable,
            }),
            Self::Starting(ProxyStartingMember::InitialInputRejected {
                role,
                creation,
                proxy,
                prepared,
            }) => Ok(ProxyCustody {
                role,
                creation,
                proxy,
                ownership: match prepared {
                    Some(submission) => FixedProxyOwnership::Prepared(submission),
                    None => FixedProxyOwnership::Unavailable,
                },
            }),
            Self::Online(member) => Ok(member.into_custody(None)),
            Self::Empty(member) => Ok(member.into_custody(None)),
            Self::AwaitingRecovery(member) => Ok(member.retain_stop().into_custody(None)),
            owner @ (Self::Starting(
                ProxyStartingMember::CreatingProxy { .. }
                | ProxyStartingMember::ProxyBirthRejected { .. },
            )
            | Self::Stopping(_)
            | Self::Recovery(_)
            | Self::Unrecovered(_)
            | Self::Retired { .. }) => Err(owner),
        }
    }

    pub(super) const fn starting(member: ProxyStartingMember<Role, Worker>) -> Self {
        Self::Starting(member)
    }

    /// A member whose requested proxy shutdown left no input to settle.
    pub(super) const fn retired(proxy: RetiredProxyMember<Role, Worker>) -> Self {
        Self::Retired {
            proxy,
            ownership: FixedProxyOwnership::Unavailable,
        }
    }
}

/// Indexed owner collection providing `O(1)` lookup by child [`CreationId`],
/// active recovery [`TimerId`], and active source preparation.
pub(super) struct OwnerTable<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    owners: Vec<RosterOwner<Role, Worker>>,
    by_creation: HashMap<CreationId, usize, RandomState>,
    by_timer: HashMap<TimerId, usize, RandomState>,
    preparing: Option<usize>,
}

impl<Role, Worker> OwnerTable<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn from_vec(owners: Vec<RosterOwner<Role, Worker>>) -> Self {
        let mut table = Self {
            owners: Vec::with_capacity(owners.len()),
            by_creation: HashMap::with_capacity_and_hasher(owners.len(), RandomState::default()),
            by_timer: HashMap::default(),
            preparing: None,
        };
        for owner in owners {
            table.push(owner);
        }
        table
    }

    pub(super) fn into_vec(self) -> Vec<RosterOwner<Role, Worker>> {
        self.owners
    }

    pub(super) fn iter(&self) -> core::slice::Iter<'_, RosterOwner<Role, Worker>> {
        self.owners.iter()
    }

    pub(super) fn get(&self, index: usize) -> Option<&RosterOwner<Role, Worker>> {
        self.owners.get(index)
    }

    pub(super) fn index_of_creation(&self, child: CreationId) -> Option<usize> {
        self.by_creation.get(&child).copied()
    }

    pub(super) fn index_of_timer(&self, timer: TimerId) -> Option<usize> {
        self.by_timer.get(&timer).copied()
    }

    pub(super) const fn preparing_index(&self) -> Option<usize> {
        self.preparing
    }

    fn register_at(&mut self, index: usize) {
        let owner = &self.owners[index];
        owner.for_each_creation(|creation| {
            self.by_creation.insert(creation, index);
        });
        if let Some(timer) = owner.recovery_timer_id() {
            self.by_timer.insert(timer, index);
        }
        if owner.is_preparing_recovery() {
            self.preparing = Some(index);
        }
    }

    fn unregister_at(&mut self, index: usize) {
        let owner = &self.owners[index];
        owner.for_each_creation(|creation| {
            self.by_creation.remove(&creation);
        });
        if let Some(timer) = owner.recovery_timer_id() {
            self.by_timer.remove(&timer);
        }
        if owner.is_preparing_recovery() {
            self.preparing = None;
        }
    }

    pub(super) fn push(&mut self, owner: RosterOwner<Role, Worker>) {
        let index = self.owners.len();
        self.owners.push(owner);
        self.register_at(index);
    }

    pub(super) fn extend(&mut self, owners: impl IntoIterator<Item = RosterOwner<Role, Worker>>) {
        for owner in owners {
            self.push(owner);
        }
    }

    pub(super) fn remove_at(&mut self, index: usize) -> RosterOwner<Role, Worker> {
        self.unregister_at(index);
        let removed = self.owners.swap_remove(index);
        if index < self.owners.len() {
            self.register_at(index);
        }
        removed
    }

    pub(super) fn modify_in_place<T>(
        &mut self,
        index: usize,
        transition: impl FnOnce(RosterOwner<Role, Worker>) -> (RosterOwner<Role, Worker>, T),
    ) -> T {
        self.unregister_at(index);
        let current = self.owners.swap_remove(index);
        let (next, output) = transition(current);
        self.owners.push(next);
        let last = self
            .owners
            .len()
            .checked_sub(1)
            .expect("pushed owner is present");
        self.owners.swap(index, last);
        self.register_at(index);
        output
    }

    pub(super) fn try_modify_in_place<T, E>(
        &mut self,
        index: usize,
        transition: impl FnOnce(
            RosterOwner<Role, Worker>,
        ) -> Result<
            (RosterOwner<Role, Worker>, T),
            (RosterOwner<Role, Worker>, E),
        >,
    ) -> Result<T, E> {
        self.modify_in_place(index, |owner| match transition(owner) {
            Ok((owner, output)) => (owner, Ok(output)),
            Err((owner, error)) => (owner, Err(error)),
        })
    }

    pub(super) fn release_failed_recovery_startups(&mut self) {
        if !self.owners.iter().any(|owner| {
            matches!(
                owner,
                RosterOwner::Recovery(recovery) if recovery.needs_startup_sweep()
            )
        }) {
            return;
        }
        let mut owners = core::mem::take(&mut self.owners);
        let mut returned = Vec::new();
        owners.retain_mut(|owner| match owner {
            RosterOwner::Recovery(recovery) => recovery.return_failed_startups(&mut returned),
            _ => true,
        });
        owners.append(&mut returned);
        *self = Self::from_vec(owners);
    }

    #[cfg(test)]
    pub(super) fn tracked_creations(&self) -> usize {
        self.by_creation.len()
    }

    #[cfg(test)]
    pub(super) fn tracked_timers(&self) -> usize {
        self.by_timer.len()
    }
}

#[cfg(test)]
mod tests {
    use core::num::NonZeroU64;
    use std::collections::VecDeque;

    use behavior::{CreationSequence, MessageProtocol, Never};

    use crate::templates::pool::worker::startup_pool_correlation::{StartupAddress, StartupWorker};
    use crate::templates::roster::RoleName;
    use crate::templates::schedule::ScheduleKey;
    use crate::templates::supervisor::roster::proxy::ProxyStartingMember;
    use crate::templates::supervisor::roster::recovery::{
        RecoveryBatch, RecoveryRosterOwner, RecoveryTicket, RestartReleaseState,
    };
    use crate::templates::supervisor::roster::role::{MemberRole, RosterPosition};
    use crate::{TimerGeneration, TimerId};

    use super::{EstablishedRoster, OwnerTable, RosterOwner};

    #[test]
    fn a_roster_without_live_proxies_is_empty() {
        let roster = EstablishedRoster::<&str, MessageProtocol<StartupAddress, Never>> {
            members: Vec::new(),
        };
        assert!(roster.is_empty());
        assert_eq!(roster.len(), 0);
        assert_eq!(roster.iter().len(), 0);
        assert!(roster.get(&"gateway").is_none());
    }

    #[test]
    fn owner_table_maintains_creation_and_timer_indices_across_swap_remove_and_modify() {
        let mut creations = CreationSequence::default();
        let c0 = creations.issue().expect("creation 0");
        let c1 = creations.issue().expect("creation 1");
        let c2 = creations.issue().expect("creation 2");
        let c3 = creations.issue().expect("creation 3");

        let t1 = TimerId(11);
        let t2 = TimerId(22);

        let owner0 =
            RosterOwner::<&str, StartupWorker>::starting(ProxyStartingMember::CreatingProxy {
                role: MemberRole::declared(RosterPosition::new(0), "alpha"),
                creation: c0,
                submission: None,
                exit: None,
            });
        let owner1 = RosterOwner::<&str, StartupWorker>::Recovery(RecoveryRosterOwner::Admitted(
            RecoveryBatch {
                ticket: RecoveryTicket(NonZeroU64::MIN),
                trigger: RoleName::indexed(1, "beta"),
                release: RestartReleaseState::Waiting {
                    timer: ScheduleKey::new(t1, TimerGeneration(0)),
                },
                members: VecDeque::new(),
            },
        ));
        let owner2 =
            RosterOwner::<&str, StartupWorker>::starting(ProxyStartingMember::CreatingProxy {
                role: MemberRole::declared(RosterPosition::new(2), "gamma"),
                creation: c2,
                submission: None,
                exit: None,
            });

        let mut table = OwnerTable::from_vec(vec![owner0, owner1, owner2]);
        assert_eq!(table.tracked_creations(), 2);
        assert_eq!(table.tracked_timers(), 1);
        assert_eq!(table.index_of_creation(c0), Some(0));
        assert_eq!(table.index_of_creation(c1), None);
        assert_eq!(table.index_of_creation(c2), Some(2));
        assert_eq!(table.index_of_timer(t1), Some(1));

        let _removed = table.remove_at(0);
        assert_eq!(table.tracked_creations(), 1);
        assert_eq!(table.tracked_timers(), 1);
        assert_eq!(table.index_of_creation(c0), None);
        assert_eq!(table.index_of_creation(c2), Some(0));
        assert_eq!(table.index_of_timer(t1), Some(1));

        let () = table.modify_in_place(0, |_| {
            (
                RosterOwner::starting(ProxyStartingMember::CreatingProxy {
                    role: MemberRole::declared(RosterPosition::new(2), "gamma"),
                    creation: c3,
                    submission: None,
                    exit: None,
                }),
                (),
            )
        });
        assert_eq!(table.tracked_creations(), 1);
        assert_eq!(table.index_of_creation(c2), None);
        assert_eq!(table.index_of_creation(c3), Some(0));

        let () = table.modify_in_place(1, |_| {
            (
                RosterOwner::Recovery(RecoveryRosterOwner::Admitted(RecoveryBatch {
                    ticket: RecoveryTicket(NonZeroU64::MIN),
                    trigger: RoleName::indexed(1, "beta"),
                    release: RestartReleaseState::Scheduling {
                        timer: ScheduleKey::new(t2, TimerGeneration(0)),
                    },
                    members: VecDeque::new(),
                })),
                (),
            )
        });
        assert_eq!(table.tracked_timers(), 1);
        assert_eq!(table.index_of_timer(t1), None);
        assert_eq!(table.index_of_timer(t2), Some(1));

        let _removed_timer = table.remove_at(1);
        assert_eq!(table.tracked_timers(), 0);
        assert_eq!(table.index_of_timer(t2), None);
        assert_eq!(table.tracked_creations(), 1);
        assert_eq!(table.index_of_creation(c3), Some(0));
    }
}
