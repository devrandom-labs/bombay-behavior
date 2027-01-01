use behavior::{ActionItem, CreationCorrelation, MailAddr, Never, Protocol};
use behavior_actors::ObserveCreation;

struct Store;
struct StoreRole;

impl Protocol for Store {
    type Addr = MailAddr;
    type Msg = Never;
}

fn requires_creation_observation<Item, P, Occurrence>()
where
    P: Protocol,
    Item: ActionItem<
            Accepted = (),
            Rejection = Never,
            Prerequisite = CreationCorrelation<P, Occurrence>,
        >,
{
}

#[test]
fn creation_observation_uses_total_item_settlement() {
    requires_creation_observation::<ObserveCreation<Store, StoreRole>, Store, StoreRole>();
}
