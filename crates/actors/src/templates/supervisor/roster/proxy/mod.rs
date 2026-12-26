//! Fixed-roster proxy ownership during initialization.

use crate::composition::replies::ReplyRoutes;

mod outcome;
mod start;
mod stop;

use behavior::{
    Behavior, BehaviorAddr, CreateChild, CreationSequence, Creations, EndpointAddress,
    EstablishedRecipient,
};

use crate::templates::roster::RoleName;
use crate::templates::worker::WorkerPreparationExpectation;
use crate::{ObserveChild, ProxyOperation, StableProxy};

use super::member::RosterOwner;
use super::protocol::{CapabilityResult, FixedSnapshot, UnavailablePhase};
use super::recovery::UnissuedReplacements;
use super::role::{MemberRole, RosterPosition};
use super::shutdown::FixedShutdown;
use super::{FixedSupervisorError, PreparedWorker, StartupPlan};
pub(super) use crate::templates::proxy_creation::{
    StableProxyCreation as ProxyBirthResolution,
    StableProxyCreationSettlement as ProxyCreationSettlement,
    identity as proxy_settlement_identity, resolve as resolve_proxy_creation,
};
pub(super) use outcome::InitialProxyDecision;
pub(super) use start::{ProxyStartingMember, start_prepared_workers};
pub(super) use stop::{ProxyCustody, ProxyExit, ProxyStoppingMember, RetiredProxyMember};

pub(super) enum FixedRoster<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    New(Vec<PreparedWorker<Role, Worker, Plan>>),
    Deferred(Vec<Role>),
    CreatingInitialProxies(Vec<RosterOwner<Role, Worker, Plan>>),
    PreparingInitialWorkers {
        expected: WorkerPreparationExpectation,
        owners: Vec<RosterOwner<Role, Worker, Plan>>,
    },
    Operating(Vec<RosterOwner<Role, Worker, Plan>>),
    ShuttingDown(FixedShutdown<Role, Worker, Plan>),
    Terminating {
        #[expect(dead_code, reason = "retained by the stopped supervisor")]
        owners: Vec<RosterOwner<Role, Worker, Plan>>,
        #[expect(dead_code, reason = "retained by the stopped supervisor")]
        unissued: Option<UnissuedReplacements<Role, Worker, Plan>>,
    },
    Stopped,
}

impl<Role, Worker, Plan> FixedRoster<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn snapshot(&self) -> Option<FixedSnapshot<Worker::Protocol>> {
        let mut members = Vec::new();
        match self {
            Self::Operating(owners)
            | Self::CreatingInitialProxies(owners)
            | Self::PreparingInitialWorkers { owners, .. } => {
                for owner in owners {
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
                owners.iter().find_map(|owner| owner.live_proxy_role(child))
            }
            Self::ShuttingDown(shutdown) => shutdown.live_proxy_role(child),
            Self::New(_) | Self::Deferred(_) | Self::Terminating { .. } | Self::Stopped => None,
        }
    }

    pub(super) const fn new(members: Vec<PreparedWorker<Role, Worker, Plan>>) -> Self {
        Self::New(members)
    }

    pub(super) fn begin<
        PreparationStart,
        PreparationReturn,
        StatusReplies: ReplyRoutes,
        CapabilityReplies: ReplyRoutes,
    >(
        self,
        creations: &mut CreationSequence,
    ) -> Result<
        (
            Self,
            Vec<ObserveChild<Worker::Protocol, behavior::ChildHead>>,
            Creations<CreateChild<BehaviorAddr<Worker>, StableProxy<Worker, Plan>>>,
        ),
        (
            Self,
            FixedSupervisorError<
                Role,
                Worker,
                Plan,
                PreparationStart,
                PreparationReturn,
                StatusReplies,
                CapabilityReplies,
            >,
        ),
    > {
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
            Self::New(members) => Self::Operating(
                positions
                    .zip(members)
                    .map(|((position, creation), member)| {
                        let (witness, operation) =
                            ProxyOperation::initial(creation, member.submission);
                        RosterOwner::starting(ProxyStartingMember::CreatingProxy {
                            role: MemberRole::declared(position, member.role),
                            witness,
                            operation,
                            exit: None,
                        })
                    })
                    .collect(),
            ),
            Self::Deferred(roles) => Self::CreatingInitialProxies(
                positions
                    .zip(roles)
                    .map(|((position, creation), role)| {
                        RosterOwner::starting(ProxyStartingMember::CreatingDormantProxy {
                            role: MemberRole::declared(position, role),
                            creation,
                            exit: None,
                        })
                    })
                    .collect(),
            ),
            roster => roster,
        };
        Ok((next, observations, proxies))
    }
}
