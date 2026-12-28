//! Laws of the non-waiting delivery batch, against a model interpreter.

use behavior_core::{
    ActionItemResult, BirthProtocol, ClassifySettlement as _, ItemSettlement,
    LogicalDeliveryProtocols, MessageProtocol, NoBirthProtocols, Offer, OfferOutcome,
    OfferRejection, Offers, OffersSettled, Recipient, ReplyRoute, SendEffects, SettledItem,
    SettlementStatus, SourceActions,
};
use behavior_testkit::offers::{BoundedAddr, MailboxSpace};

type Feed = MessageProtocol<BoundedAddr, u32>;

#[derive(Debug, Eq, PartialEq)]
struct Batch(u8);

fn offer(address: u64, message: u32) -> Offer<Feed> {
    Offer {
        to: ReplyRoute::Logical(Recipient::global(BoundedAddr(address))),
        message,
    }
}

fn settle(
    space: &mut MailboxSpace<Feed>,
    batch: Offers<Feed, Batch>,
) -> ActionItemResult<Offers<Feed, Batch>> {
    let mut lane = SourceActions::empty();
    lane.send(batch);
    let [settled] = space
        .settle(lane)
        .try_into()
        .unwrap_or_else(|_| panic!("one batch settles once"));
    settled
}

#[test]
fn offers_item_never_settles_rejected() {
    let mut space = MailboxSpace::default();
    let open = space.install(BoundedAddr(1), 1);
    let full = space.install(BoundedAddr(2), 0);
    let closed = space.install(BoundedAddr(3), 1);
    closed.close();

    let settled = settle(
        &mut space,
        Offers {
            tag: Batch(6),
            offers: vec![offer(2, 20), offer(1, 10), offer(3, 30), offer(4, 40)],
        },
    );

    assert_eq!(settled.settlement_status(), SettlementStatus::Accepted);
    let SettledItem::Attempted(ItemSettlement::Accepted(OffersSettled { tag, outcomes })) = settled
    else {
        panic!("a batch is always accepted")
    };
    assert_eq!(tag, Batch(6));
    let outcomes: Vec<_> = outcomes
        .into_iter()
        .map(|OfferOutcome { to, result }| (to, result))
        .collect();
    assert_eq!(
        outcomes,
        [
            (BoundedAddr(2), Err(OfferRejection::RecipientFull)),
            (BoundedAddr(1), Ok(())),
            (BoundedAddr(3), Err(OfferRejection::ClosedRecipient)),
            (BoundedAddr(4), Err(OfferRejection::UnknownAddress)),
        ]
    );
    let observed = open.receive();
    assert_eq!(observed, [10]);
    let observed = full.receive();
    assert_eq!(observed, []);
    let observed = closed.receive();
    assert_eq!(observed, []);
}

#[test]
fn an_empty_batch_settles_with_its_tag() {
    let settled = settle(
        &mut MailboxSpace::default(),
        Offers {
            tag: Batch(9),
            offers: Vec::new(),
        },
    );
    let SettledItem::Attempted(ItemSettlement::Accepted(OffersSettled { tag, outcomes })) = settled
    else {
        panic!("a batch is always accepted")
    };
    assert_eq!(tag, Batch(9));
    assert!(outcomes.is_empty());
}

/// A host of the emitting behavior must also host the offered protocol.
#[test]
fn source_actions_declare_logical_protocols() {
    trait Same<T> {}
    impl<T> Same<T> for T {}
    fn declares<Lane, Expected>()
    where
        Lane: LogicalDeliveryProtocols<Protocols: Same<Expected>>,
    {
    }

    declares::<SourceActions<Offers<Feed, ()>>, BirthProtocol<Feed, NoBirthProtocols>>();
}
