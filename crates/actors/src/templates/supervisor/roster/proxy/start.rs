//! Fixed-roster proxy birth, authorization, and owner-input settlement.

use crate::composition::replies::ReplyRoutes;

use core::ops::ControlFlow;
use std::collections::VecDeque;

use behavior::{
    Behavior, BehaviorAddr, ChildCreationOutcome, CreationId, CreationKind, CreationSettlement,
    CreationsSettled, EndpointAddress, EstablishedActor, ItemSettlement, SettledItem,
};

use crate::templates::proxy::{PendingProxyInput, ProxyOperationWitness};
use crate::templates::roster::RoleName;
use crate::worker::PreparedWorker;
use crate::{ChildStopped, ProxyInputResult, ProxyOperation, StableProxy};

use super::super::member::{LiveProxy, RosterOwner};
use super::super::protocol::{MemberStatus, UnavailablePhase};
use super::super::role::{MemberRole, RosterPosition};
use super::super::{FixedSupervisorError, FixedSupervisorEvent, StartupPlan};
use super::{
    FixedRoster, ProxyBirthResolution, ProxyCreationSettlement, ProxyExit, ProxyStoppingMember,
    proxy_settlement_identity, resolve_proxy_creation,
};

pub(in super::super) enum ProxyStartingMember<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    CreatingProxy {
        role: MemberRole<Role>,
        witness: ProxyOperationWitness,
        operation: ProxyOperation<behavior::Here, Worker, Plan>,
        exit: Option<ChildStopped<BehaviorAddr<Worker>>>,
    },
    WaitingForAuthorization {
        role: MemberRole<Role>,
        proxy: EstablishedActor<StableProxy<Worker, Plan>>,
        witness: ProxyOperationWitness,
        operation: ProxyOperation<behavior::Here, Worker, Plan>,
    },
    Initial {
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker, Plan>>,
        pending: PendingProxyInput<Worker, Plan>,
    },
    ProxyBirthRejected {
        role: MemberRole<Role>,
        witness: ProxyOperationWitness,
        operation: ProxyOperation<behavior::Here, Worker, Plan>,
        settlement: ProxyCreationSettlement<Worker, Plan>,
    },
    CreatingDormantProxy {
        role: MemberRole<Role>,
        creation: CreationId,
        exit: Option<ChildStopped<BehaviorAddr<Worker>>>,
    },
    DormantProxy {
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker, Plan>>,
    },
}

enum ProxyInputAuthorization<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    Issued {
        member: RosterOwner<Role, Worker, Plan>,
        operation: ProxyOperation<behavior::Here, Worker, Plan>,
    },
    Continue(RosterOwner<Role, Worker, Plan>),
    Wait(RosterOwner<Role, Worker, Plan>),
}

fn is_established<Worker, Plan>(settlement: &ProxyCreationSettlement<Worker, Plan>) -> bool
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    matches!(
        settlement,
        SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::Established(
            _
        )))
    )
}

/// Give each dormant proxy the worker prepared for its role, in declaration order.
///
/// A dormant proxy without a prepared worker begins its exact shutdown. A worker
/// whose role already lost its proxy stays in `prepared`.
pub(in super::super) fn start_prepared_workers<Role, Worker, Plan>(
    owners: Vec<RosterOwner<Role, Worker, Plan>>,
    prepared: &mut Vec<PreparedWorker<RoleName<Role>, Worker, Plan>>,
) -> (
    Vec<RosterOwner<Role, Worker, Plan>>,
    Vec<ProxyOperation<behavior::Here, Worker, Plan>>,
)
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    let mut retirements = Vec::new();
    let owners = owners
        .into_iter()
        .map(|owner| {
            let RosterOwner::Starting(ProxyStartingMember::DormantProxy {
                role,
                creation,
                proxy,
            }) = owner
            else {
                return owner;
            };
            let name = role.name();
            match prepared
                .iter()
                .position(|worker| worker.role.names_same_role(&name))
            {
                Some(position) => {
                    let PreparedWorker { submission, .. } = prepared.remove(position);
                    let (witness, operation) = ProxyOperation::initial(creation, submission);
                    RosterOwner::Starting(ProxyStartingMember::WaitingForAuthorization {
                        role,
                        proxy,
                        witness,
                        operation,
                    })
                }
                None => {
                    let (stopping, retirement) = ProxyStoppingMember::begin(role, creation, proxy);
                    retirements.push(retirement);
                    RosterOwner::Stopping(stopping)
                }
            }
        })
        .collect();
    (owners, retirements)
}

impl<Role, Worker, Plan> FixedRoster<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    /// Every proxy exit that arrived before its birth settled.
    ///
    /// Accepting the births releases them, so a caller reads them first and
    /// applies each one before the roster names a live proxy.
    pub(in super::super) fn early_exits(&self) -> Vec<ChildStopped<BehaviorAddr<Worker>>> {
        match self {
            Self::Operating(owners) | Self::CreatingInitialProxies(owners) => owners
                .iter()
                .filter_map(|owner| match owner {
                    RosterOwner::Starting(member) => member.early_exit(),
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        }
    }

    pub(in super::super) fn accept_births<
        PreparationStart,
        PreparationReturn,
        StatusReplies: ReplyRoutes,
        CapabilityReplies: ReplyRoutes,
    >(
        self,
        proxies: CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker, Plan>>,
    ) -> Result<
        Self,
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
        let (members, phase): (_, fn(Vec<RosterOwner<Role, Worker, Plan>>) -> Self) = match self {
            Self::Operating(members) => (members, Self::Operating),
            Self::CreatingInitialProxies(members) => (members, Self::CreatingInitialProxies),
            roster => {
                let input = FixedSupervisorEvent::ProxyCreationsSettled(proxies);
                return Err((roster, FixedSupervisorError::InputRejected { input }));
            }
        };
        let settlements = match proxies.into_settlement() {
            CreationSettlement::Settled(settlements) => settlements,
            settlement => {
                let proxies = CreationsSettled::new(settlement);
                return Err((
                    phase(members),
                    FixedSupervisorError::ProxyCreationRejected { proxies },
                ));
            }
        };
        if settlements.len() != members.len()
            || !settlements
                .iter()
                .zip(&members)
                .all(|(settlement, member)| {
                    let (creation, kind) = proxy_settlement_identity(settlement);
                    kind == CreationKind::Birth && member.awaits_birth(creation)
                })
        {
            let input = FixedSupervisorEvent::ProxyCreationsSettled(CreationsSettled::new(
                CreationSettlement::Settled(settlements),
            ));
            return Err((
                phase(members),
                FixedSupervisorError::InputRejected { input },
            ));
        }
        // Deferred preparation names every proxy of the roster, so one missing
        // proxy rejects the complete batch before any worker is requested.
        if settlements
            .iter()
            .zip(&members)
            .any(|(settlement, member)| member.requires_proxy() && !is_established(settlement))
        {
            let proxies = CreationsSettled::new(CreationSettlement::Settled(settlements));
            return Err((
                phase(members),
                FixedSupervisorError::ProxyCreationRejected { proxies },
            ));
        }
        let members = members
            .into_iter()
            .zip(settlements)
            .map(|(member, settlement)| match member {
                RosterOwner::Starting(member) => {
                    RosterOwner::Starting(member.settle_birth(settlement))
                }
                member => member,
            })
            .collect();
        Ok(phase(members))
    }

    pub(in super::super) fn authorize<
        PreparationStart,
        PreparationReturn,
        StatusReplies: ReplyRoutes,
        CapabilityReplies: ReplyRoutes,
    >(
        self,
        maximum: usize,
    ) -> Result<
        (Self, Vec<ProxyOperation<behavior::Here, Worker, Plan>>),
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
        match self {
            Self::Operating(mut members) => {
                members.sort_by_key(RosterOwner::first_roster_position);
                let occupied = members.iter().map(RosterOwner::authorization_count).sum();
                let mut available = match maximum.checked_sub(occupied) {
                    Some(available) => available,
                    None => {
                        let roster = Self::Operating(members);
                        return Err((
                            roster,
                            FixedSupervisorError::AuthorizationStateRejected { occupied, maximum },
                        ));
                    }
                };
                let mut remaining = VecDeque::from(members);
                let mut next = Vec::new();
                let mut operations = Vec::new();
                loop {
                    let member = match remaining.pop_front() {
                        Some(member) => member,
                        None => return Ok((Self::Operating(next), operations)),
                    };
                    match available {
                        0 => {
                            next.push(member);
                            next.extend(remaining);
                            return Ok((Self::Operating(next), operations));
                        }
                        _ => match member.authorize() {
                            ProxyInputAuthorization::Issued { member, operation } => {
                                available -= 1;
                                operations.push(operation);
                                remaining.push_front(member);
                            }
                            ProxyInputAuthorization::Continue(member) => next.push(member),
                            ProxyInputAuthorization::Wait(member) => {
                                next.push(member);
                                next.extend(remaining);
                                return Ok((Self::Operating(next), operations));
                            }
                        },
                    }
                }
            }
            roster => Ok((roster, Vec::new())),
        }
    }

    pub(in super::super) fn accept_operation<
        PreparationStart,
        PreparationReturn,
        StatusReplies: ReplyRoutes,
        CapabilityReplies: ReplyRoutes,
    >(
        self,
        settlement: ProxyInputResult<behavior::Here, Worker, Plan>,
    ) -> Result<
        (Self, Option<RoleName<Role>>),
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
        match self {
            Self::Operating(mut members) => {
                let mut settlement = settlement;
                for declaration in 0..members.len() {
                    let member = members.swap_remove(declaration);
                    match member.accept_operation(settlement) {
                        Ok((member, retired)) => {
                            members.push(member);
                            let end = members.len() - 1;
                            members.swap(declaration, end);
                            return Ok((Self::Operating(members), retired));
                        }
                        Err((member, returned)) => {
                            members.push(member);
                            let end = members.len() - 1;
                            members.swap(declaration, end);
                            settlement = returned;
                        }
                    }
                }
                let roster = Self::Operating(members);
                let input = FixedSupervisorEvent::ProxyInputSettled(settlement);
                Err((roster, FixedSupervisorError::InputRejected { input }))
            }
            roster => {
                let input = FixedSupervisorEvent::ProxyInputSettled(settlement);
                Err((roster, FixedSupervisorError::InputRejected { input }))
            }
        }
    }
}

impl<Role, Worker, Plan> ProxyStartingMember<Role, Worker, Plan>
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
        let (role, phase) = self.role_phase();
        members.push((role.position(), phase.status()));
    }

    pub(in super::super) fn role_phase(&self) -> (&MemberRole<Role>, UnavailablePhase) {
        let (role, phase) = match self {
            Self::CreatingProxy { role, .. }
            | Self::ProxyBirthRejected { role, .. }
            | Self::CreatingDormantProxy { role, .. } => (role, UnavailablePhase::CreatingProxy),
            Self::WaitingForAuthorization { role, .. } | Self::DormantProxy { role, .. } => {
                (role, UnavailablePhase::WaitingForStartup)
            }
            Self::Initial { role, .. } => (role, UnavailablePhase::AwaitingProxy),
        };
        (role, phase)
    }

    pub(in super::super) fn live_proxy_role(&self, child: CreationId) -> Option<RoleName<Role>> {
        match self {
            Self::WaitingForAuthorization {
                role, operation, ..
            } if operation.creation() == child => Some(role.name()),
            Self::Initial { role, creation, .. } | Self::DormantProxy { role, creation, .. }
                if *creation == child =>
            {
                Some(role.name())
            }
            Self::CreatingProxy { .. }
            | Self::WaitingForAuthorization { .. }
            | Self::Initial { .. }
            | Self::ProxyBirthRejected { .. }
            | Self::CreatingDormantProxy { .. }
            | Self::DormantProxy { .. } => None,
        }
    }

    /// Keep the exit of a proxy whose birth has not settled yet.
    pub(in super::super) fn retain_early_exit(
        &mut self,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    ) -> Option<ProxyExit<Role>> {
        let (creation, exit) = match self {
            Self::CreatingProxy {
                operation, exit, ..
            } => (operation.creation(), exit),
            Self::CreatingDormantProxy { creation, exit, .. } => (*creation, exit),
            Self::WaitingForAuthorization { .. }
            | Self::Initial { .. }
            | Self::ProxyBirthRejected { .. }
            | Self::DormantProxy { .. } => return None,
        };
        if creation != stopped.child || exit.is_some() {
            return None;
        }
        *exit = Some(stopped);
        Some(ProxyExit::Retained)
    }

    pub(in super::super) const fn early_exit(&self) -> Option<ChildStopped<BehaviorAddr<Worker>>> {
        match self {
            Self::CreatingProxy { exit, .. } | Self::CreatingDormantProxy { exit, .. } => *exit,
            Self::WaitingForAuthorization { .. }
            | Self::Initial { .. }
            | Self::ProxyBirthRejected { .. }
            | Self::DormantProxy { .. } => None,
        }
    }

    pub(in super::super) fn live_proxy(&self) -> Option<LiveProxy<'_, Role, Worker, Plan>> {
        match self {
            Self::WaitingForAuthorization { role, proxy, .. }
            | Self::Initial { role, proxy, .. }
            | Self::DormantProxy { role, proxy, .. } => Some((role, proxy)),
            Self::CreatingProxy { .. }
            | Self::ProxyBirthRejected { .. }
            | Self::CreatingDormantProxy { .. } => None,
        }
    }

    pub(in super::super) fn position(&self) -> RosterPosition {
        match self {
            Self::CreatingProxy { role, .. }
            | Self::WaitingForAuthorization { role, .. }
            | Self::Initial { role, .. }
            | Self::ProxyBirthRejected { role, .. }
            | Self::CreatingDormantProxy { role, .. }
            | Self::DormantProxy { role, .. } => role.position(),
        }
    }

    fn awaits_birth(&self, creation: CreationId) -> bool {
        match self {
            Self::CreatingProxy { operation, .. } => operation.creation() == creation,
            Self::CreatingDormantProxy {
                creation: pending, ..
            } => *pending == creation,
            Self::WaitingForAuthorization { .. }
            | Self::Initial { .. }
            | Self::ProxyBirthRejected { .. }
            | Self::DormantProxy { .. } => false,
        }
    }

    fn settle_birth(self, settlement: ProxyCreationSettlement<Worker, Plan>) -> Self {
        match (self, resolve_proxy_creation(settlement)) {
            (
                Self::CreatingProxy {
                    role,
                    witness,
                    operation,
                    exit: _,
                },
                ProxyBirthResolution::Committed(proxy),
            ) => Self::WaitingForAuthorization {
                role,
                proxy,
                witness,
                operation,
            },
            (
                Self::CreatingProxy {
                    role,
                    witness,
                    operation,
                    exit: _,
                },
                ProxyBirthResolution::Rejected(settlement),
            ) => Self::ProxyBirthRejected {
                role,
                witness,
                operation,
                settlement,
            },
            (
                Self::CreatingDormantProxy {
                    role,
                    creation,
                    exit: _,
                },
                ProxyBirthResolution::Committed(proxy),
            ) => Self::DormantProxy {
                role,
                creation,
                proxy,
            },
            (member, _) => member,
        }
    }

    fn authorization_count(&self) -> usize {
        match self {
            Self::Initial { pending, .. } => usize::from(pending.awaits_return()),
            Self::CreatingProxy { .. }
            | Self::WaitingForAuthorization { .. }
            | Self::ProxyBirthRejected { .. }
            | Self::CreatingDormantProxy { .. }
            | Self::DormantProxy { .. } => 0,
        }
    }

    fn accept_operation(
        self,
        settlement: ProxyInputResult<behavior::Here, Worker, Plan>,
    ) -> Result<Self, (Self, ProxyInputResult<behavior::Here, Worker, Plan>)> {
        let mut member = self;
        if let Self::Initial { proxy, pending, .. } = &mut member {
            match pending.admit(settlement) {
                Ok(accepted) => {
                    if let Some(accepted) = accepted {
                        *proxy = accepted;
                    }
                    return Ok(member);
                }
                Err(settlement) => return Err((member, settlement)),
            }
        }
        Err((member, settlement))
    }

    fn authorize(self) -> ProxyInputAuthorization<Role, Worker, Plan> {
        match self {
            Self::WaitingForAuthorization {
                role,
                proxy,
                witness,
                operation,
            } => {
                let creation = operation.creation();
                ProxyInputAuthorization::Issued {
                    member: RosterOwner::Starting(Self::Initial {
                        role,
                        creation,
                        proxy,
                        pending: PendingProxyInput::new(witness),
                    }),
                    operation,
                }
            }
            member @ (Self::CreatingProxy { .. }
            | Self::ProxyBirthRejected { .. }
            | Self::CreatingDormantProxy { .. }
            | Self::DormantProxy { .. }) => {
                ProxyInputAuthorization::Wait(RosterOwner::Starting(member))
            }
            member if matches!(&member, Self::Initial { pending, .. } if pending.rejected()) => {
                ProxyInputAuthorization::Wait(RosterOwner::Starting(member))
            }
            member @ Self::Initial { .. } => {
                ProxyInputAuthorization::Continue(RosterOwner::Starting(member))
            }
        }
    }
}

impl<Role, Worker, Plan> RosterOwner<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    fn awaits_birth(&self, creation: CreationId) -> bool {
        match self {
            Self::Starting(member) => member.awaits_birth(creation),
            Self::Stopping(_)
            | Self::Online(_)
            | Self::Empty(_)
            | Self::AwaitingRecovery(_)
            | Self::Recovery(_)
            | Self::Unrecovered(_)
            | Self::Retired { .. } => false,
        }
    }

    fn requires_proxy(&self) -> bool {
        matches!(
            self,
            Self::Starting(ProxyStartingMember::CreatingDormantProxy { .. })
        )
    }

    pub(in super::super) fn authorization_count(&self) -> usize {
        match self {
            Self::Starting(member) => member.authorization_count(),
            Self::Recovery(recovery) => recovery.authorization_count(),
            Self::Stopping(_)
            | Self::Online(_)
            | Self::Empty(_)
            | Self::AwaitingRecovery(_)
            | Self::Unrecovered(_)
            | Self::Retired { .. } => 0,
        }
    }

    fn accept_operation(
        self,
        settlement: ProxyInputResult<behavior::Here, Worker, Plan>,
    ) -> Result<
        (Self, Option<RoleName<Role>>),
        (Self, ProxyInputResult<behavior::Here, Worker, Plan>),
    > {
        match self {
            Self::Starting(member) => match member.accept_operation(settlement) {
                Ok(member) => Ok((Self::Starting(member), None)),
                Err((member, settlement)) => Err((Self::Starting(member), settlement)),
            },
            Self::Stopping(member) => match member.accept_operation(settlement) {
                Ok(ControlFlow::Continue(stopping)) => Ok((Self::Stopping(stopping), None)),
                Ok(ControlFlow::Break(retired)) => {
                    let role = retired.role_name();
                    Ok((Self::retired(retired), Some(role)))
                }
                Err((member, settlement)) => Err((Self::Stopping(member), settlement)),
            },
            Self::Unrecovered(member) => match member.accept_operation(settlement) {
                Ok(ControlFlow::Continue(member)) => Ok((Self::Unrecovered(member), None)),
                Ok(ControlFlow::Break(retired)) => {
                    let role = retired.role_name();
                    Ok((Self::retired(retired), Some(role)))
                }
                Err((member, settlement)) => Err((Self::Unrecovered(member), settlement)),
            },
            Self::Recovery(mut recovery) => match recovery.accept_initial_operation(settlement) {
                Ok(()) => Ok((Self::Recovery(recovery), None)),
                Err(settlement) => Err((Self::Recovery(recovery), settlement)),
            },
            Self::Retired { proxy, ownership } => match ownership.accept_input(settlement) {
                Ok(ownership) => Ok((Self::Retired { proxy, ownership }, None)),
                Err((ownership, settlement)) => {
                    Err((Self::Retired { proxy, ownership }, settlement))
                }
            },
            member @ (Self::Online(_) | Self::Empty(_) | Self::AwaitingRecovery(_)) => {
                Err((member, settlement))
            }
        }
    }

    fn authorize(self) -> ProxyInputAuthorization<Role, Worker, Plan> {
        match self {
            Self::Starting(member) => member.authorize(),
            Self::Recovery(recovery) => {
                let (recovery, operation) = recovery.authorize();
                match operation {
                    Some(operation) => ProxyInputAuthorization::Issued {
                        member: Self::Recovery(recovery),
                        operation,
                    },
                    None => ProxyInputAuthorization::Continue(Self::Recovery(recovery)),
                }
            }
            member @ Self::Stopping(_)
            | member @ Self::Online(_)
            | member @ Self::Empty(_)
            | member @ Self::AwaitingRecovery(_)
            | member @ Self::Unrecovered(_)
            | member @ Self::Retired { .. } => ProxyInputAuthorization::Continue(member),
        }
    }
}
