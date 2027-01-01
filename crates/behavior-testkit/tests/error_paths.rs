//! Controlled-error attacks for the testkit driver.

use std::cell::Cell;
use std::rc::Rc;

use behavior_core::{
    Actions, Behavior, BehaviorActed, Delivery, MailAddr, Never, NoBirths, Recipient, User,
    UserEvent,
};
use behavior_testkit::{Mailbox, TestRecipient, drive};

/// A controlled failure type: unit-like, `Send`, no display machinery.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Boom;

struct RejectInput;

impl behavior_core::Protocol for RejectInput {
    type Addr = MailAddr;
    type Msg = u64;
}

impl Behavior for RejectInput {
    type Protocol = Self;
    type Event = User<MailAddr, u64>;
    type Sends = Vec<Never>;
    type Ph = Never;
    type Error = Boom;
    type Birth = NoBirths;

    fn transition(&mut self, _: behavior_core::ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Err(Boom)
    }
}

/// The driver propagates the first controlled failure and leaves the
/// unconsumed mailbox tail intact.
#[test]
fn driver_propagates_errors_and_preserves_the_tail() {
    let mut mailbox = Mailbox::new([User::user(MailAddr(9), 3), User::user(MailAddr(9), 5)]);
    let result = drive(RejectInput, &mut mailbox);
    assert!(matches!(result, Err(Boom)));
    assert_eq!(mailbox.pending(), 1);
}

struct PrefixEmits {
    seen: Rc<Cell<usize>>,
}

#[behavior_core::behavior(addr = MailAddr, message = u64, sends = Vec<Delivery<TestRecipient<u64>>>, births = NoBirths, error = Boom)]
impl PrefixEmits {
    fn receive(
        &mut self,
        from: MailAddr,
        message: u64,
    ) -> behavior_core::Acted<MailAddr, Never, Vec<Delivery<TestRecipient<u64>>>, NoBirths, Boom>
    {
        if message == 3 {
            return Err(Boom);
        }
        self.seen.set(self.seen.get() + 1);
        Ok(Actions::send(vec![Delivery::new(
            Recipient::global(from),
            message,
        )]))
    }
}

#[test]
fn driver_discards_successful_prefix_after_later_error() {
    let seen = Rc::new(Cell::new(0));
    let mut mailbox = Mailbox::new([1, 2, 3, 4].map(|message| User::new(MailAddr(9), message)));
    let result = drive(PrefixEmits { seen: seen.clone() }, &mut mailbox);
    assert!(matches!(result, Err(Boom)));
    assert_eq!(seen.get(), 2);
    assert_eq!(mailbox.pending(), 1);
    let next_message = mailbox.receive().unwrap();
    assert_eq!(next_message.message, 4);
}
