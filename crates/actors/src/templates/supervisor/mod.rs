//! Supervisors with an ordered roster or dynamic membership.

use behavior::{Behavior, BehaviorAddr, CreationId, EndpointAddress, ItemSettlement, SettledItem};

use crate::{ProxyInputResult, StableProxy};

pub mod directory;
pub mod roster;

pub(self) fn proxy_input_creation<Worker>(
    input: &ProxyInputResult<behavior::Here, Worker>,
) -> CreationId
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    match input {
        SettledItem::Attempted(ItemSettlement::Accepted(receipt)) => receipt.creation(),
        SettledItem::Attempted(
            ItemSettlement::Rejected {
                item: operation, ..
            }
            | ItemSettlement::Corrupt {
                item: operation, ..
            },
        )
        | SettledItem::Unattempted(operation) => operation.creation(),
        SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
            match *prerequisite {}
        }
    }
}
