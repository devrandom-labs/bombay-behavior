//! Exact creation result for a StableProxy child.

use behavior::{
    Behavior, BehaviorAddr, ChildCreationOutcome, ChildHead, CreationId, CreationKind,
    CreationRejection, EndpointAddress, EstablishedActor, ItemSettlement, Never, RoutedCreation,
    SettledItem,
};

use crate::proxy::StableProxy;

pub(crate) type StableProxyCreationSettlement<Worker> = SettledItem<
    RoutedCreation<BehaviorAddr<Worker>, StableProxy<Worker>>,
    ItemSettlement<
        RoutedCreation<BehaviorAddr<Worker>, StableProxy<Worker>>,
        ChildCreationOutcome<StableProxy<Worker>, ChildHead>,
        CreationRejection,
        Never,
    >,
>;

pub(crate) enum StableProxyCreation<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Committed(EstablishedActor<StableProxy<Worker>>),
    Rejected(StableProxyCreationSettlement<Worker>),
}

pub(crate) fn identity<Worker>(
    settlement: &StableProxyCreationSettlement<Worker>,
) -> (CreationId, CreationKind)
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    match settlement {
        SettledItem::Attempted(ItemSettlement::Accepted(created)) => match created {
            ChildCreationOutcome::Established(child) => (child.id(), child.kind()),
            ChildCreationOutcome::Unavailable { id, kind } => (*id, *kind),
            ChildCreationOutcome::InitializationRejected { creation, .. }
            | ChildCreationOutcome::InitializationPanicked { creation }
            | ChildCreationOutcome::HostRejected { creation, .. } => {
                (creation.id(), creation.kind())
            }
        },
        SettledItem::Attempted(ItemSettlement::Rejected { item, .. })
        | SettledItem::Attempted(ItemSettlement::Corrupt { item, .. })
        | SettledItem::Unattempted(item) => (item.id(), item.kind()),
        SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
            match *prerequisite {}
        }
    }
}

pub(crate) fn resolve<Worker>(
    settlement: StableProxyCreationSettlement<Worker>,
) -> StableProxyCreation<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    let (_, kind) = identity(&settlement);
    match kind {
        CreationKind::Birth => match settlement {
            SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::Established(child),
            )) => StableProxyCreation::Committed(child.into_parts().2),
            settlement => StableProxyCreation::Rejected(settlement),
        },
        CreationKind::Replacement { .. } => StableProxyCreation::Rejected(settlement),
    }
}
