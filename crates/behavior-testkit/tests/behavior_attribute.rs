use behavior_actors::Activate;
use behavior_core::{
    Actions, Behavior, Delivery, MailAddr, Never, NoBirths, Recipient, SendEffects,
};

struct Printer(u64);

#[behavior_core::behavior(
    addr = MailAddr,
    message = u64,
    sends = {
        replies: Vec<Delivery<behavior_testkit::TestRecipient<u64>>>,
    },
)]
impl Printer {
    fn receive(&mut self, from: MailAddr, message: u64) -> behavior_core::BehaviorActed<Self> {
        self.0 += message;
        let mut sends = PrinterSends::empty();
        sends.send::<_, PrinterSendsReplies>(Delivery::new(Recipient::global(from), self.0));
        Ok(Actions::send(sends))
    }
}

pub struct PublicPrinter(u8);

#[behavior_core::behavior(
    addr = MailAddr,
    message = u8,
    sends = pub {
        replies: Vec<Delivery<behavior_core::MessageProtocol<MailAddr, u8>>>,
    },
)]
impl PublicPrinter {
    fn receive(&mut self, from: MailAddr, message: u8) -> behavior_core::BehaviorActed<Self> {
        self.0 = message;
        let mut sends = PublicPrinterSends::empty();
        sends.send::<_, PublicPrinterSendsReplies>(Delivery::new(Recipient::global(from), self.0));
        Ok(Actions::send(sends))
    }
}

#[test]
fn generated_send_products_project_private_and_exported_logical_hosts() {
    type PrinterHost = behavior_testkit::TestRecipient<u64>;
    type OtherHost = behavior_core::MessageProtocol<MailAddr, u8>;
    type Direct = <PrinterSends as behavior_core::LogicalDeliveryProtocols>::Protocols;
    type InnerFirst = <behavior_core::SendLayer<PrinterSends, Vec<Delivery<OtherHost>>>
        as behavior_core::LogicalDeliveryProtocols>::Protocols;
    type OwnedFirst = <behavior_core::SendLayer<Vec<Delivery<OtherHost>>, PrinterSends>
        as behavior_core::LogicalDeliveryProtocols>::Protocols;
    type Exported = <PublicPrinterSends as behavior_core::LogicalDeliveryProtocols>::Protocols;

    let _: core::marker::PhantomData<
        behavior_core::BirthProtocol<PrinterHost, behavior_core::NoBirthProtocols>,
    > = core::marker::PhantomData::<Direct>;
    let _: core::marker::PhantomData<
        behavior_core::BirthProtocol<
            OtherHost,
            behavior_core::BirthProtocol<PrinterHost, behavior_core::NoBirthProtocols>,
        >,
    > = core::marker::PhantomData::<InnerFirst>;
    let _: core::marker::PhantomData<
        behavior_core::BirthProtocol<
            PrinterHost,
            behavior_core::BirthProtocol<OtherHost, behavior_core::NoBirthProtocols>,
        >,
    > = core::marker::PhantomData::<OwnedFirst>;
    let _: core::marker::PhantomData<
        behavior_core::BirthProtocol<OtherHost, behavior_core::NoBirthProtocols>,
    > = core::marker::PhantomData::<Exported>;
}

struct Counter {
    total: u64,
}

#[behavior_core::behavior(
    addr = MailAddr,
    message = u64,
    sends = Vec<Delivery<behavior_testkit::TestRecipient<u64>>>,
    births = NoBirths,
    error = Never,
)]
impl Counter {
    fn init(
        &mut self,
    ) -> behavior_core::Acted<
        MailAddr,
        Never,
        Vec<Delivery<behavior_testkit::TestRecipient<u64>>>,
        NoBirths,
        Never,
    > {
        self.total = 1;
        Ok(Actions::cont())
    }

    fn receive(
        &mut self,
        from: MailAddr,
        message: u64,
    ) -> behavior_core::Acted<
        MailAddr,
        Never,
        Vec<Delivery<behavior_testkit::TestRecipient<u64>>>,
        NoBirths,
        Never,
    > {
        self.total += message;
        Ok(Actions::send(vec![Delivery::new(
            Recipient::global(from),
            self.total,
        )]))
    }
}

struct Manual;

impl behavior_core::Protocol for Manual {
    type Addr = MailAddr;
    type Msg = ();
}

impl Behavior for Manual {
    type Protocol = Self;
    type Event = behavior_core::User<MailAddr, ()>;
    type Sends = Vec<Never>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(
        &mut self,
        _: behavior_core::ActiveTurn,
        _event: Self::Event,
    ) -> behavior_core::BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

struct Generic<T> {
    last: Option<T>,
}

#[behavior_core::behavior(
    addr = MailAddr,
    message = T,
    sends = Vec<Delivery<behavior_testkit::TestRecipient<T>>>,
    births = NoBirths,
    error = Never,
)]
impl<T> Generic<T>
where
    T: Clone,
{
    fn init(
        &mut self,
    ) -> behavior_core::Acted<
        MailAddr,
        Never,
        Vec<Delivery<behavior_testkit::TestRecipient<T>>>,
        NoBirths,
        Never,
    > {
        Ok(Actions::cont())
    }

    fn receive(
        &mut self,
        from: MailAddr,
        message: T,
    ) -> behavior_core::Acted<
        MailAddr,
        Never,
        Vec<Delivery<behavior_testkit::TestRecipient<T>>>,
        NoBirths,
        Never,
    > {
        self.last = Some(message.clone());
        Ok(Actions::send(vec![Delivery::new(
            Recipient::global(from),
            message,
        )]))
    }
}

#[test]
fn omitted_initialization_is_the_explicit_empty_transition() {
    let initialized = Printer(0).initialize().unwrap();
    let actions = initialized.actions;

    assert!(actions.sends.replies.is_empty());
    assert!(actions.creates.is_empty());
    assert!(matches!(actions.become_, behavior_core::Step::Continue));
}

#[test]
fn capability_defaults_cover_the_infallible_no_birth_subset() {
    fn assert_protocol<B>(_: &B)
    where
        B: Behavior<Error = Never, Birth = NoBirths>,
        B::Protocol: behavior_core::Protocol<Addr = MailAddr, Msg = u64>,
    {
    }

    let printer = Printer(1);
    assert_protocol(&printer);
    let initialized = printer.initialize().unwrap();
    assert!(initialized.actions.sends.replies.is_empty());
    let mut printer = initialized.behavior;
    let actions = printer.receive(MailAddr(7), 4).unwrap();
    assert_eq!(actions.sends.replies[0].message, 5);
    assert_eq!(actions.sends.replies[0].to, Recipient::global(MailAddr(7)));
}

#[test]
fn behavior_trait_provides_the_same_empty_initialization_transition() {
    let initialized = Manual.initialize().unwrap();
    let actions = initialized.actions;

    assert!(actions.sends.is_empty());
    assert!(actions.creates.is_empty());
    assert!(matches!(actions.become_, behavior_core::Step::Continue));
}

#[test]
fn attribute_preserves_normal_methods_and_exact_actions() {
    let counter = Counter { total: 0 };
    let initialized = counter.initialize().unwrap();
    let mut counter = initialized.behavior;
    let actions = counter.receive(MailAddr(7), 4).unwrap();
    assert_eq!(counter.definition().total, 5);
    assert_eq!(actions.sends[0].message, 5);
    assert_eq!(actions.sends[0].to, Recipient::global(MailAddr(7)));
}

#[test]
fn attribute_preserves_impl_generics_and_where_clause() {
    let generic = Generic::<u16> { last: None };
    let initialized = generic.initialize().unwrap();
    let mut generic = initialized.behavior;
    let actions = generic.receive(MailAddr(3), 11).unwrap();
    assert_eq!(generic.definition().last, Some(11));
    assert_eq!(actions.sends[0].message, 11);
}
