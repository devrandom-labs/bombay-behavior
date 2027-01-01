mod installed_control;

use behavior::{
    ActionItemResult, Address, Delivery, EndpointAddress, EstablishedDelivery,
    EstablishedRecipient, ExactDeliveryReason, InterpreterFault, ItemSettlement,
    LogicalDeliveryReason, MessageProtocol, Never, Protocol, Recipient, SettledItem, SourceCustody,
    SourceProgress, SourceSettlementCustody,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct RuntimeAddress(u64);
impl Address for RuntimeAddress {
    type Nonce = u64;
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct InvoiceEndpoint(u64);

impl EndpointAddress for RuntimeAddress {
    type Established<P>
        = InvoiceEndpoint
    where
        P: Protocol<Addr = Self>;
    type Installed<B>
        = installed_control::InstalledControl<B, InvoiceEndpoint>
    where
        B: behavior::Behavior<Protocol: Protocol<Addr = Self>>;
    fn recipient<B>(installed: &Self::Installed<B>) -> InvoiceEndpoint
    where
        B: behavior::Behavior<Protocol: Protocol<Addr = Self>>,
    {
        installed.endpoint().clone()
    }

    fn address<P>(endpoint: &InvoiceEndpoint) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        RuntimeAddress(endpoint.0)
    }
}

struct Invoice {
    number: u64,
    charges: Box<[u8; 2]>,
}
type Invoices = MessageProtocol<RuntimeAddress, Invoice>;
type ExactReplySettlements = Vec<ActionItemResult<EstablishedDelivery<Invoices>>>;
type LogicalReplySettlements = Vec<ActionItemResult<Delivery<Invoices>>>;

async fn settle_replies<S>(settlements: S) -> SourceCustody<S>
where
    S: SourceSettlementCustody<(), Never>,
{
    let mut progress = Some(SourceProgress::Original(settlements));
    S::prepare_source(&mut progress);
    if let Some(SourceProgress::Offering(custody)) = &mut progress {
        S::offer_next_to_source(custody, &mut ()).await;
    }
    S::finish_source(&mut progress);
    let Some(SourceProgress::Completed(custody)) = progress else {
        panic!("unobserved reply settlements finish without another source input");
    };
    custody
}

#[tokio::test]
async fn exact_vector_retains_the_original_rejected_invoice() {
    let invoice = Invoice {
        number: 17,
        charges: Box::new([3, 5]),
    };
    let original_charges = core::ptr::from_ref(invoice.charges.as_ref());
    let recipient = EstablishedRecipient::<Invoices>::issued(InvoiceEndpoint(29));
    let rows = vec![SettledItem::Attempted(ItemSettlement::Rejected {
        item: EstablishedDelivery::new(recipient.clone(), invoice),
        reason: ExactDeliveryReason::ClosedRecipient,
    })];
    let SourceCustody::Retained(mut rows) = settle_replies(rows).await else {
        panic!("exact rejected replies retain custody");
    };
    assert_eq!(rows.len(), 1);
    let SettledItem::Attempted(ItemSettlement::Rejected { item, reason }) =
        rows.pop().expect("one reply")
    else {
        panic!("the complete rejected invoice remains");
    };
    assert_eq!(reason, ExactDeliveryReason::ClosedRecipient);
    assert_eq!(item.to, recipient);
    assert_eq!(item.message.number, 17);
    assert_eq!(*item.message.charges, [3, 5]);
    assert_eq!(
        core::ptr::from_ref(item.message.charges.as_ref()),
        original_charges
    );
}

#[tokio::test]
async fn logical_vector_retains_the_original_rejected_invoice() {
    let invoice = Invoice {
        number: 19,
        charges: Box::new([7, 11]),
    };
    let original_charges = core::ptr::from_ref(invoice.charges.as_ref());
    let recipient = Recipient::<Invoices>::global(RuntimeAddress(31));
    let rows: LogicalReplySettlements = vec![SettledItem::Attempted(ItemSettlement::Rejected {
        item: Delivery::new(recipient, invoice),
        reason: LogicalDeliveryReason::UnknownAddress,
    })];
    let SourceCustody::Retained(mut rows) = settle_replies(rows).await else {
        panic!("logical rejection must preserve the original invoice");
    };
    assert_eq!(rows.len(), 1);
    let SettledItem::Attempted(ItemSettlement::Rejected { item, reason }) =
        rows.pop().expect("one reply")
    else {
        panic!("the complete original logical rejection remains");
    };
    assert_eq!(reason, LogicalDeliveryReason::UnknownAddress);
    assert_eq!(item.to, recipient);
    assert_eq!(item.message.number, 19);
    assert_eq!(*item.message.charges, [7, 11]);
    assert_eq!(
        core::ptr::from_ref(item.message.charges.as_ref()),
        original_charges
    );
}

#[tokio::test]
async fn accepted_unit_receipts_exhaust_without_retirement_residue() {
    let rows: ExactReplySettlements = vec![
        SettledItem::Attempted(ItemSettlement::Accepted(())),
        SettledItem::Attempted(ItemSettlement::Accepted(())),
    ];
    let SourceCustody::Exhausted(rows) = settle_replies(rows).await else {
        panic!("accepted unit receipts have no remaining reply custody");
    };
    for row in rows {
        match row {
            SettledItem::Attempted(ItemSettlement::Accepted(())) => {}
            _ => panic!("exhausted reply custody contains only accepted unit receipts"),
        }
    }
}

#[tokio::test]
async fn interleaved_failures_and_untouched_replies_preserve_order_and_allocations() {
    let invoices: [Invoice; 6] = core::array::from_fn(|position| Invoice {
        number: 41 + position as u64,
        charges: Box::new([53 + position as u8, 61 + position as u8]),
    });
    let original_charges = invoices
        .each_ref()
        .map(|invoice| core::ptr::from_ref(invoice.charges.as_ref()));
    let [first, second, third, fourth, fifth, sixth] = invoices;
    let exact = EstablishedRecipient::<Invoices>::issued(InvoiceEndpoint(73));
    let rows: ExactReplySettlements = vec![
        SettledItem::Attempted(ItemSettlement::Accepted(())),
        SettledItem::Unattempted(EstablishedDelivery::new(exact.clone(), first)),
        SettledItem::Attempted(ItemSettlement::Corrupt {
            item: EstablishedDelivery::new(exact.clone(), second),
            fault: InterpreterFault::MissingCapability,
        }),
        SettledItem::Attempted(ItemSettlement::Accepted(())),
        SettledItem::Unattempted(EstablishedDelivery::new(exact.clone(), third)),
        SettledItem::Attempted(ItemSettlement::Corrupt {
            item: EstablishedDelivery::new(exact.clone(), fourth),
            fault: InterpreterFault::CorruptTraversal,
        }),
        SettledItem::Attempted(ItemSettlement::Accepted(())),
        SettledItem::Attempted(ItemSettlement::Rejected {
            item: EstablishedDelivery::new(exact.clone(), fifth),
            reason: ExactDeliveryReason::ClosedRecipient,
        }),
        SettledItem::Attempted(ItemSettlement::Rejected {
            item: EstablishedDelivery::new(exact.clone(), sixth),
            reason: ExactDeliveryReason::ClosedRecipient,
        }),
        SettledItem::Attempted(ItemSettlement::Accepted(())),
    ];
    let SourceCustody::Retained(rows) = settle_replies(rows).await else {
        panic!("all six original obligations survive");
    };
    // A fresh offer must preserve the same residual; completed phase calls must not consume it.
    let SourceCustody::Retained(rows) = settle_replies(rows).await else {
        panic!("offering retained obligations again preserves them");
    };
    let mut progress = Some(SourceProgress::Completed(SourceCustody::Retained(rows)));
    <ExactReplySettlements as SourceSettlementCustody<(), Never>>::prepare_source(&mut progress);
    <ExactReplySettlements as SourceSettlementCustody<(), Never>>::finish_source(&mut progress);
    <ExactReplySettlements as SourceSettlementCustody<(), Never>>::finish_source(&mut progress);
    let Some(SourceProgress::Completed(SourceCustody::Retained(rows))) = progress else {
        panic!("completed custody is absorbing");
    };
    let [
        SettledItem::Unattempted(first_unsent),
        SettledItem::Attempted(ItemSettlement::Corrupt {
            item: first_corrupt,
            fault: InterpreterFault::MissingCapability,
        }),
        SettledItem::Unattempted(second_unsent),
        SettledItem::Attempted(ItemSettlement::Corrupt {
            item: second_corrupt,
            fault: InterpreterFault::CorruptTraversal,
        }),
        SettledItem::Attempted(ItemSettlement::Rejected {
            item: first_rejected,
            reason: ExactDeliveryReason::ClosedRecipient,
        }),
        SettledItem::Attempted(ItemSettlement::Rejected {
            item: second_rejected,
            reason: ExactDeliveryReason::ClosedRecipient,
        }),
    ] = rows.as_slice()
    else {
        panic!("authored interleaving, attempt status, reasons and faults remain exact");
    };
    for delivery in [
        first_unsent,
        first_corrupt,
        second_unsent,
        second_corrupt,
        first_rejected,
        second_rejected,
    ] {
        assert_eq!(delivery.to, exact);
    }
    let returned = [
        &first_unsent.message,
        &first_corrupt.message,
        &second_unsent.message,
        &second_corrupt.message,
        &first_rejected.message,
        &second_rejected.message,
    ];
    for ((invoice, original_charges), position) in
        returned.into_iter().zip(original_charges).zip(0..6)
    {
        assert_eq!(invoice.number, 41 + position as u64);
        assert_eq!(*invoice.charges, [53 + position as u8, 61 + position as u8]);
        assert_eq!(
            core::ptr::from_ref(invoice.charges.as_ref()),
            original_charges
        );
    }
}

#[tokio::test]
async fn premature_finish_preserves_unfinished_phases_and_empty_custody_exhausts() {
    let reports = || {
        vec![SettledItem::Unattempted(EstablishedDelivery::new(
            EstablishedRecipient::<Invoices>::issued(InvoiceEndpoint(79)),
            Invoice {
                number: 83,
                charges: Box::new([89, 97]),
            },
        ))]
    };

    let original = reports();
    let original_charges = match original.as_slice() {
        [SettledItem::Unattempted(item)] => core::ptr::from_ref(item.message.charges.as_ref()),
        _ => panic!("one actual unsent reply"),
    };
    let mut progress = Some(SourceProgress::Original(original));
    <ExactReplySettlements as SourceSettlementCustody<(), Never>>::finish_source(&mut progress);
    assert!(matches!(progress, Some(SourceProgress::Original(_))));
    <ExactReplySettlements as SourceSettlementCustody<(), Never>>::prepare_source(&mut progress);
    <ExactReplySettlements as SourceSettlementCustody<(), Never>>::finish_source(&mut progress);
    let Some(SourceProgress::Offering(custody)) = &mut progress else {
        panic!("unfinished offering phase preserves its undrained items");
    };
    <ExactReplySettlements as SourceSettlementCustody<(), Never>>::offer_next_to_source(
        custody,
        &mut (),
    )
    .await;
    <ExactReplySettlements as SourceSettlementCustody<(), Never>>::finish_source(&mut progress);
    <ExactReplySettlements as SourceSettlementCustody<(), Never>>::finish_source(&mut progress);
    let Some(SourceProgress::Completed(SourceCustody::Retained(mut rows))) = progress else {
        panic!("drained offering phase completes with retained unattempted reply");
    };
    assert_eq!(rows.len(), 1);
    let SettledItem::Unattempted(item) = rows.pop().expect("one complete reply") else {
        panic!("the original reply remains unattempted");
    };
    assert_eq!(item.to.address(), RuntimeAddress(79));
    assert_eq!(item.message.number, 83);
    assert_eq!(*item.message.charges, [89, 97]);
    assert_eq!(
        core::ptr::from_ref(item.message.charges.as_ref()),
        original_charges
    );

    let mut progress = None;
    <ExactReplySettlements as SourceSettlementCustody<(), Never>>::prepare_source(&mut progress);
    <ExactReplySettlements as SourceSettlementCustody<(), Never>>::finish_source(&mut progress);
    assert!(progress.is_none());
    let mut progress = Some(SourceProgress::Original(ExactReplySettlements::new()));
    <ExactReplySettlements as SourceSettlementCustody<(), Never>>::prepare_source(&mut progress);
    <ExactReplySettlements as SourceSettlementCustody<(), Never>>::finish_source(&mut progress);
    let Some(SourceProgress::Completed(SourceCustody::Exhausted(rows))) = progress else {
        panic!("empty reply custody exhausts");
    };
    assert!(rows.is_empty());
}
