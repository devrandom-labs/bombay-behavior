//! One fixed-roster member and the values valid in its current phase.

use behavior::{
    Behavior, BehaviorAddr, CreationId, EndpointAddress, EstablishedActor, EstablishedRecipient,
    Protocol,
};

use crate::templates::roster::RoleName;
use crate::{StableProxy, WorkerAttempt, WorkerSubmission};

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
            Self::Starting(member) => member.live_proxy_role(child),
            Self::Stopping(member) => member.live_proxy_role(child),
            Self::Online(member) if member.creation == child => Some(member.role.name()),
            Self::Empty(member) => member.live_proxy_role(child),
            Self::AwaitingRecovery(member) => member.live_proxy_role(child),
            Self::Recovery(recovery) => recovery.live_proxy_role(child),
            Self::Unrecovered(member) => member.live_proxy_role(child),
            Self::Online(_) | Self::Retired { .. } => None,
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

    /// Take the live proxy of an independent member, or return the owner.
    pub(super) fn into_custody(self) -> Result<ProxyCustody<Role, Worker>, Self> {
        match self {
            Self::Starting(ProxyStartingMember::WaitingForAuthorization {
                role,
                proxy,
                witness,
                operation,
            }) => Ok(ProxyCustody {
                role,
                creation: operation.creation(),
                proxy,
                ownership: FixedProxyOwnership::InitialInputCancelled { witness, operation },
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
                | ProxyStartingMember::CreatingDormantProxy { .. }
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

#[cfg(test)]
mod tests {
    use behavior::{MessageProtocol, Never};

    use crate::templates::pool::worker::startup_pool_correlation::StartupAddress;

    use super::EstablishedRoster;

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
}
