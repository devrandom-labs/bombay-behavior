//! Fixed-roster proxy ownership during initialization.

mod outcome;
mod start;
mod stop;

use behavior::{
    Behavior, BehaviorAddr, CreateChild, CreationSequence, Creations, EndpointAddress,
    EstablishedRecipient,
};

use crate::templates::roster::RoleName;
use crate::templates::worker::WorkerPreparationExpectation;
use crate::{ObserveChild, ReplyChannel, StableProxy};

use super::member::{OwnerTable, RosterOwner};
use super::protocol::{CapabilityResult, FixedSnapshot, UnavailablePhase};
use super::recovery::UnissuedReplacements;
use super::role::{MemberRole, RosterPosition};
use super::shutdown::FixedShutdown;
use super::{FixedSupervisorError, PreparedWorker};
pub(super) use crate::templates::proxy_creation::{
    StableProxyCreation as ProxyBirthResolution,
    StableProxyCreationSettlement as ProxyCreationSettlement,
    identity as proxy_settlement_identity, resolve as resolve_proxy_creation,
};
pub(super) use outcome::InitialProxyDecision;
pub(super) use start::{ProxyStartingMember, start_prepared_workers};
pub(super) use stop::{ProxyCustody, ProxyExit, ProxyStoppingMember, RetiredProxyMember};

pub(super) enum FixedRoster<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    New(Vec<PreparedWorker<Role, Worker>>),
    Deferred(Vec<Role>),
    CreatingInitialProxies(OwnerTable<Role, Worker>),
    PreparingInitialWorkers {
        expected: WorkerPreparationExpectation,
        owners: OwnerTable<Role, Worker>,
    },
    Operating(OwnerTable<Role, Worker>),
    ShuttingDown(FixedShutdown<Role, Worker>),
    Terminating {
        #[expect(dead_code, reason = "retained by the stopped supervisor")]
        owners: OwnerTable<Role, Worker>,
        #[expect(dead_code, reason = "retained by the stopped supervisor")]
        unissued: Option<UnissuedReplacements<Role, Worker>>,
    },
    Stopped,
}

impl<Role, Worker> FixedRoster<Role, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn snapshot(&self) -> Option<FixedSnapshot<Worker::Protocol>> {
        let mut members = Vec::new();
        match self {
            Self::Operating(owners)
            | Self::CreatingInitialProxies(owners)
            | Self::PreparingInitialWorkers { owners, .. } => {
                for owner in owners.iter() {
                    owner.append_status(&mut members);
                }
            }
            Self::ShuttingDown(shutdown) => shutdown.append_status(&mut members),
            Self::New(_) | Self::Deferred(_) | Self::Terminating { .. } | Self::Stopped => {
                return None;
            }
        }
        members.sort_by_key(|(position, _)| *position);
        Some(FixedSnapshot {
            members: members.into_iter().map(|(_, status)| status).collect(),
        })
    }

    pub(super) fn capability(
        &self,
        role: Role,
    ) -> Result<CapabilityResult<Role, Worker::Protocol>, Role>
    where
        Role: Eq,
    {
        let current: Option<Result<EstablishedRecipient<Worker::Protocol>, UnavailablePhase>> =
            match self {
                Self::Operating(owners)
                | Self::CreatingInitialProxies(owners)
                | Self::PreparingInitialWorkers { owners, .. } => {
                    owners.iter().find_map(|owner| owner.capability(&role))
                }
                Self::ShuttingDown(shutdown) => shutdown.capability(&role),
                Self::New(_) | Self::Deferred(_) | Self::Terminating { .. } | Self::Stopped => {
                    return Err(role);
                }
            };
        Ok(match current {
            Some(Ok(proxy)) => CapabilityResult::Ready { role, proxy },
            Some(Err(phase)) => CapabilityResult::Unavailable { role, phase },
            None => CapabilityResult::UnknownRole { submitted: role },
        })
    }

    pub(super) fn live_proxy_role(&self, child: behavior::CreationId) -> Option<RoleName<Role>> {
        match self {
            Self::Operating(owners)
            | Self::CreatingInitialProxies(owners)
            | Self::PreparingInitialWorkers { owners, .. } => {
                let index = owners.index_of_creation(child)?;
                owners.get(index)?.live_proxy_role(child)
            }
            Self::ShuttingDown(shutdown) => shutdown.live_proxy_role(child),
            Self::New(_) | Self::Deferred(_) | Self::Terminating { .. } | Self::Stopped => None,
        }
    }

    pub(super) const fn new(members: Vec<PreparedWorker<Role, Worker>>) -> Self {
        Self::New(members)
    }

    pub(super) fn begin<PreparationStart, PreparationReturn, Replies>(
        self,
        creations: &mut CreationSequence,
    ) -> Result<
        (
            Self,
            Vec<ObserveChild<Worker::Protocol, behavior::ChildHead>>,
            Creations<CreateChild<BehaviorAddr<Worker>, StableProxy<Worker>>>,
        ),
        (
            Self,
            FixedSupervisorError<Role, Worker, PreparationStart, PreparationReturn, Replies>,
        ),
    >
    where
        Replies: ReplyChannel<BehaviorAddr<Worker>>,
    {
        let count = match &self {
            Self::New(members) => members.len(),
            Self::Deferred(roles) => roles.len(),
            _ => return Err((self, FixedSupervisorError::InitializationUnavailable)),
        };
        let ids: Option<Vec<_>> = (0..count).map(|_| creations.issue()).collect();
        let Some(ids) = ids else {
            let (roster, members) = match self {
                Self::New(members) => (Self::Stopped, members),
                roster => (roster, Vec::new()),
            };
            return Err((
                roster,
                FixedSupervisorError::ProxyCreationsExhausted { members },
            ));
        };
        let observations = ids.iter().copied().map(ObserveChild::new).collect();
        let mut proxies = Creations::empty();
        proxies.extend(
            ids.iter()
                .map(|creation| CreateChild::birth(*creation, StableProxy::new())),
        );
        let positions = (0..count).map(RosterPosition::new).zip(ids);
        let next = match self {
            Self::New(members) => Self::Operating(OwnerTable::from_vec(
                positions
                    .zip(members)
                    .map(|((position, creation), member)| {
                        RosterOwner::starting(ProxyStartingMember::CreatingProxy {
                            role: MemberRole::declared(position, member.role),
                            creation,
                            submission: Some(member.submission),
                            exit: None,
                        })
                    })
                    .collect(),
            )),
            Self::Deferred(roles) => Self::CreatingInitialProxies(OwnerTable::from_vec(
                positions
                    .zip(roles)
                    .map(|((position, creation), role)| {
                        RosterOwner::starting(ProxyStartingMember::CreatingProxy {
                            role: MemberRole::declared(position, role),
                            creation,
                            submission: None,
                            exit: None,
                        })
                    })
                    .collect(),
            )),
            roster => roster,
        };
        Ok((next, observations, proxies))
    }
}
