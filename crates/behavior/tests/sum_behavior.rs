//! Laws of the binary behavior sum, its event paths, and its send product.

use core::future::Future;
use core::marker::PhantomData;

use behavior::{
    ActionItemResult, ActionSettlement, Actions, ActiveTurn, Behavior, BehaviorActed,
    BirthProtocol, ClassifySettlement, Creations, Delivery, EventIngress, EventLayer, EventPath,
    EventPathStep, Here, InLeft, InRight, Ingress, InjectEvent, Inside, InterpretItem,
    InterpretSends, Interpretation, InterpretationProgress, InterpreterFault, InterpreterRequest,
    InterpreterRequests, ItemSettlement, LogicalDeliveryProtocols, MailAddr, MessageProtocol,
    MisroutedSumEvent, Never, NoBirthProtocols, NoBirths, NoReturnToEmitter, OwnedItem,
    RecoverEvent, SendEffects, SettledItem, SettlementStatus, SourceAction, SourceActions,
    SourceAdmission, SourceCustody, SourceProgress, SourceSettlementCustody, SourceSettlements,
    Step, SumBehavior, SumBehaviorSends, SumError, SumEvent, SumMessage, SumSends, User, UserEvent,
    delegate_transition, initialize,
};

const SENDER: MailAddr = MailAddr(7);

/// One observable effect emitted by either branch fixture.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Note(u32);

impl InterpreterRequest for Note {
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

impl OwnedItem for Note {
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ZeroIncrement;

/// Left branch: adds each increment and reports the running total.
struct Counter {
    total: u32,
}

impl Behavior for Counter {
    type Protocol = MessageProtocol<MailAddr, u8>;
    type Event = User<MailAddr, u8>;
    type Sends = InterpreterRequests<Note>;
    type Ph = Never;
    type Error = ZeroIncrement;
    type Birth = NoBirths;

    fn init(&mut self, _: behavior::InitializationTurn) -> BehaviorActed<Self> {
        Ok(Actions::send(InterpreterRequests::one(Note(self.total))))
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {
            0 => Err(ZeroIncrement),
            increment => {
                self.total += u32::from(increment);
                Ok(Actions::send(InterpreterRequests::one(Note(self.total))))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct EmptyEntry;

/// Right branch: records entries and stops on `"stop"`.
struct Ledger {
    entries: Vec<String>,
}

impl Behavior for Ledger {
    type Protocol = MessageProtocol<MailAddr, String>;
    type Event = User<MailAddr, String>;
    type Sends = InterpreterRequests<Note>;
    type Ph = Never;
    type Error = EmptyEntry;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        if event.message.is_empty() {
            return Err(EmptyEntry);
        }
        let stop = event.message == "stop";
        self.entries.push(event.message);
        let count = u32::try_from(self.entries.len()).expect("fixture entry count fits u32");
        let actions = Actions::send(InterpreterRequests::one(Note(count)));
        Ok(if stop {
            Actions::new(
                actions.sends,
                Creations::empty(),
                Step::Stop(behavior::Stopped),
            )
        } else {
            actions
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Unfunded;

/// Announces its opening balance, or fails initialization without one.
struct Account {
    opening: Option<u32>,
}

impl Behavior for Account {
    type Protocol = MessageProtocol<MailAddr, u16>;
    type Event = User<MailAddr, u16>;
    type Sends = InterpreterRequests<Note>;
    type Ph = Never;
    type Error = Unfunded;
    type Birth = NoBirths;

    fn init(&mut self, _: behavior::InitializationTurn) -> BehaviorActed<Self> {
        self.opening
            .map(|balance| Actions::send(InterpreterRequests::one(Note(balance))))
            .ok_or(Unfunded)
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::send(InterpreterRequests::one(Note(u32::from(
            event.message,
        )))))
    }
}

type Sum = SumBehavior<Counter, Ledger>;
type SumSendsOf = <Sum as Behavior>::Sends;
type Misrouted = MisroutedSumEvent<User<MailAddr, u8>, User<MailAddr, String>>;

/// A sum whose left branch is itself a sum.
type Nested = SumBehavior<Sum, Account>;
type NestedMessage = SumMessage<SumMessage<u8, String>, u16>;
type OuterMisrouted = MisroutedSumEvent<<Sum as Behavior>::Event, User<MailAddr, u16>>;

fn left(increment: u8) -> SumEvent<User<MailAddr, u8>, User<MailAddr, String>> {
    UserEvent::user(SENDER, SumMessage::Left(increment))
}

fn right(entry: &str) -> SumEvent<User<MailAddr, u8>, User<MailAddr, String>> {
    UserEvent::user(SENDER, SumMessage::Right(entry.to_owned()))
}

fn branch_actions(
    left: Vec<Note>,
    right: Vec<Note>,
    become_: behavior::Become,
) -> Actions<MailAddr, Never, SumSendsOf, NoBirths> {
    Actions::new(
        SumBehaviorSends {
            branches: SumSends::new(
                InterpreterRequests::new(left),
                InterpreterRequests::new(right),
            ),
            misrouted: InterpreterRequests::empty(),
        },
        Creations::empty(),
        become_,
    )
}

fn misrouted_actions(event: Misrouted) -> Actions<MailAddr, Never, SumSendsOf, NoBirths> {
    Actions::send(SumBehaviorSends {
        branches: SumSends::empty(),
        misrouted: InterpreterRequests::one(event),
    })
}

#[test]
fn the_live_branch_alone_folds_its_events_into_its_own_lane() {
    let mut sum = Sum::Left(Counter { total: 0 });
    let first = delegate_transition(&mut sum, left(3));
    assert_eq!(
        first,
        Ok(branch_actions(vec![Note(3)], vec![], Step::Continue))
    );
    let second = delegate_transition(&mut sum, left(4));
    assert_eq!(
        second,
        Ok(branch_actions(vec![Note(7)], vec![], Step::Continue))
    );

    let mut sum = Sum::Right(Ledger {
        entries: Vec::new(),
    });
    let appended = delegate_transition(&mut sum, right("a"));
    assert_eq!(
        appended,
        Ok(branch_actions(vec![], vec![Note(1)], Step::Continue))
    );
    let stopped = delegate_transition(&mut sum, right("stop"));
    assert_eq!(
        stopped,
        Ok(branch_actions(
            vec![],
            vec![Note(2)],
            Step::Stop(behavior::Stopped)
        ))
    );
}

#[test]
fn branch_failures_keep_the_side_that_failed() {
    let mut sum = Sum::Left(Counter { total: 5 });
    let left_err = delegate_transition(&mut sum, left(0));
    assert_eq!(left_err, Err(SumError::Left(ZeroIncrement)));
    let mut sum = Sum::Right(Ledger {
        entries: Vec::new(),
    });
    let right_err = delegate_transition(&mut sum, right(""));
    assert_eq!(right_err, Err(SumError::Right(EmptyEntry)));
}

#[test]
fn a_misrouted_event_is_settled_with_full_custody_and_the_actor_continues() {
    let mut sum = Sum::Left(Counter { total: 1 });
    let misrouted_right = delegate_transition(&mut sum, right("lost"));
    assert_eq!(
        misrouted_right,
        Ok(misrouted_actions(MisroutedSumEvent::Right(User::new(
            SENDER,
            "lost".to_owned()
        ))))
    );
    // The misrouted event did not touch the live branch's state.
    let after_misrouted = delegate_transition(&mut sum, left(2));
    assert_eq!(
        after_misrouted,
        Ok(branch_actions(vec![Note(3)], vec![], Step::Continue))
    );

    let mut sum = Sum::Right(Ledger {
        entries: vec!["first".to_owned()],
    });
    let misrouted_left = delegate_transition(&mut sum, left(9));
    assert_eq!(
        misrouted_left,
        Ok(misrouted_actions(MisroutedSumEvent::Left(User::new(
            SENDER, 9
        ))))
    );
    let after_left = delegate_transition(&mut sum, right("second"));
    assert_eq!(
        after_left,
        Ok(branch_actions(vec![], vec![Note(2)], Step::Continue))
    );
}

#[test]
fn initialization_runs_only_the_live_branch() {
    let mut sum = Sum::Left(Counter { total: 11 });
    let left_init = initialize(&mut sum);
    assert_eq!(
        left_init,
        Ok(branch_actions(vec![Note(11)], vec![], Step::Continue))
    );
    let mut sum = Sum::Right(Ledger {
        entries: Vec::new(),
    });
    let right_init = initialize(&mut sum);
    assert_eq!(
        right_init,
        Ok(branch_actions(vec![], vec![], Step::Continue))
    );
}

#[test]
fn the_user_lane_round_trips_through_the_message_sum() {
    assert_eq!(left(3), SumEvent::Left(User::new(SENDER, 3)));
    let from_left = left(3).into_user();
    assert_eq!(from_left, Ok(User::new(SENDER, SumMessage::Left(3))));
    let from_right = right("x").into_user();
    assert_eq!(
        from_right,
        Ok(User::new(SENDER, SumMessage::Right("x".to_owned())))
    );
}

#[test]
fn a_non_user_event_of_either_branch_returns_whole_from_the_user_lane() {
    type Branch = EventLayer<u16, User<MailAddr, u8>>;
    type Pair = SumEvent<Branch, Branch>;
    let left_owned: Pair = SumEvent::Left(EventLayer::Owned(4));
    let from_left = left_owned.into_user();
    assert_eq!(from_left, Err(SumEvent::Left(EventLayer::Owned(4))));
    let right_owned: Pair = SumEvent::Right(EventLayer::Owned(5));
    let from_right = right_owned.into_user();
    assert_eq!(from_right, Err(SumEvent::Right(EventLayer::Owned(5))));
}

#[test]
fn initialization_keeps_the_side_that_failed_and_the_right_opening_effects() {
    type Accounts = SumBehavior<Account, Account>;
    let mut sum = Accounts::Left(Account { opening: None });
    let left_err = initialize(&mut sum);
    assert_eq!(left_err, Err(SumError::Left(Unfunded)));
    let mut sum = Accounts::Right(Account { opening: None });
    let right_err = initialize(&mut sum);
    assert_eq!(right_err, Err(SumError::Right(Unfunded)));

    let mut sum = Accounts::Right(Account { opening: Some(13) });
    let opened = initialize(&mut sum).expect("a funded account initializes");
    assert_eq!(opened.become_, Step::Continue);
    assert_eq!(
        opened.sends,
        SumBehaviorSends {
            branches: SumSends::new(
                InterpreterRequests::empty(),
                InterpreterRequests::one(Note(13))
            ),
            misrouted: InterpreterRequests::empty(),
        }
    );
}

#[test]
fn a_sum_shows_which_branch_is_live() {
    assert_eq!(format!("{:?}", SumBehavior::<u8, u16>::Left(3)), "Left(3)");
    assert_eq!(
        format!("{:?}", SumBehavior::<u8, u16>::Right(5)),
        "Right(5)"
    );
}

/// A payload with one owner: it can be moved but never duplicated.
#[derive(Debug, PartialEq, Eq)]
struct Parcel(Box<str>);

/// Keeps the parcels it receives.
struct Depot {
    parcels: Vec<Parcel>,
}

impl Behavior for Depot {
    type Protocol = MessageProtocol<MailAddr, Parcel>;
    type Event = User<MailAddr, Parcel>;
    type Sends = InterpreterRequests<Note>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        self.parcels.push(event.message);
        Ok(Actions::cont())
    }
}

type MisroutedParcel = MisroutedSumEvent<User<MailAddr, u8>, User<MailAddr, Parcel>>;

/// Local interpreter that keeps every misrouted parcel event it accepts.
struct LostProperty {
    events: Vec<MisroutedParcel>,
}

impl<RootEvent> InterpretItem<MisroutedParcel, RootEvent, Here> for LostProperty {
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<MisroutedParcel>,
        received: &'a mut Option<<MisroutedParcel as behavior::ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        MisroutedParcel: 'a,
    {
        async move {
            if received.is_none()
                && let Some(event) = input.take()
            {
                self.events.push(event);
                *received = Some(ItemSettlement::Accepted(()));
            }
        }
    }
}

#[tokio::test]
async fn a_misrouted_affine_payload_reaches_the_interpreter_as_the_original_allocation() {
    let parcel = Parcel(Box::from("fragile"));
    let allocation = parcel.0.as_ptr();
    let mut sum = SumBehavior::<Counter, Depot>::Left(Counter { total: 0 });
    let actions = delegate_transition(&mut sum, UserEvent::user(SENDER, SumMessage::Right(parcel)))
        .expect("misrouting never fails");
    assert_eq!(actions.become_, Step::Continue);
    assert_eq!(actions.sends.branches, SumSends::empty());

    let mut lost = LostProperty { events: Vec::new() };
    let mut progress = Some(InterpretationProgress::Original(actions.sends.misrouted));
    <InterpreterRequests<MisroutedParcel> as InterpretSends<LostProperty, (), Here>>::interpret(
        &mut progress,
        &mut lost,
    )
    .await;
    let Some(InterpretationProgress::Completed(Interpretation::Complete(settled))) = progress
    else {
        panic!("the interpreter accepts the misrouted parcel");
    };
    assert_eq!(
        settled,
        [SettledItem::Attempted(ItemSettlement::Accepted(()))]
    );
    let [MisroutedSumEvent::Right(User { from, message })] = lost.events.as_slice() else {
        panic!("exactly one right-branch parcel was misrouted");
    };
    assert_eq!(*from, SENDER);
    assert_eq!(&*message.0, "fragile");
    assert_eq!(message.0.as_ptr(), allocation);
}

#[test]
fn appending_sum_sends_extends_each_branch_after_its_own_prefix() {
    let mut sends = SumSends::new(vec![1_u8], vec![2_u16, 3]);
    sends.append(SumSends::new(vec![4, 5], vec![6]));
    assert_eq!(sends, SumSends::new(vec![1, 4, 5], vec![2, 3, 6]));
}

#[test]
fn logical_delivery_protocols_list_the_left_branch_before_the_right() {
    type LeftProtocol = MessageProtocol<MailAddr, u8>;
    type RightProtocol = MessageProtocol<MailAddr, String>;
    type Deliveries = SumSends<Vec<Delivery<LeftProtocol>>, Vec<Delivery<RightProtocol>>>;
    let _: PhantomData<
        BirthProtocol<LeftProtocol, BirthProtocol<RightProtocol, NoBirthProtocols>>,
    > = PhantomData::<<Deliveries as LogicalDeliveryProtocols>::Protocols>;
}

fn steps<Path: EventPath>() -> Vec<EventPathStep> {
    let mut steps = Vec::new();
    Path::push_steps(&mut steps);
    steps
}

#[test]
fn appended_paths_do_not_commute_and_branches_never_collide() {
    type LeftAfterLayer = <Inside<Here> as EventPath>::Then<InLeft<Here>>;
    type LayerAfterLeft = <InLeft<Here> as EventPath>::Then<Inside<Here>>;
    let _: PhantomData<Inside<InLeft<Here>>> = PhantomData::<LeftAfterLayer>;
    let _: PhantomData<InLeft<Inside<Here>>> = PhantomData::<LayerAfterLeft>;

    assert_eq!(steps::<Here>(), []);
    assert_eq!(
        steps::<LeftAfterLayer>(),
        [EventPathStep::Inside, EventPathStep::InLeft]
    );
    assert_eq!(
        steps::<LayerAfterLeft>(),
        [EventPathStep::InLeft, EventPathStep::Inside]
    );
    assert_eq!(
        steps::<<Inside<Here> as EventPath>::Then<InRight<Here>>>(),
        [EventPathStep::Inside, EventPathStep::InRight]
    );
}

#[test]
fn source_routing_keeps_branch_tags_and_erases_layers() {
    struct Owner;
    let _: PhantomData<Owner> = PhantomData::<<Inside<Inside<Here>> as EventPath>::Routed<Owner>>;
    let _: PhantomData<InLeft<InRight<Owner>>> =
        PhantomData::<<Inside<InLeft<Inside<InRight<Here>>>> as EventPath>::Routed<Owner>>;
}

#[test]
fn branch_ingress_prepends_and_recovery_returns_foreign_events_unchanged() {
    type Branch = EventLayer<u16, User<MailAddr, u8>>;
    type Pair = SumEvent<Branch, Branch>;
    type Root = EventLayer<(), Pair>;

    let into_left: Ingress<u16, Inside<InLeft<Here>>> =
        Ingress::<u16, Here>::new().in_left().inside();
    let into_right: Ingress<u16, Inside<InRight<Here>>> =
        Ingress::<u16, Here>::new().in_right().inside();
    let left_event: Root = into_left.event(5);
    let right_event: Root = into_right.event(6);
    assert_eq!(
        left_event,
        EventLayer::Inner(SumEvent::Left(EventLayer::Owned(5)))
    );
    assert_eq!(
        right_event,
        EventLayer::Inner(SumEvent::Right(EventLayer::Owned(6)))
    );

    assert_eq!(
        <Pair as RecoverEvent<u16, InLeft<Here>>>::recover(SumEvent::Left(EventLayer::Owned(5))),
        Ok(5)
    );
    assert_eq!(
        <Pair as RecoverEvent<u16, InLeft<Here>>>::recover(SumEvent::Right(EventLayer::Owned(6))),
        Err(SumEvent::Right(EventLayer::Owned(6)))
    );
    assert_eq!(
        <Pair as RecoverEvent<u16, InRight<Here>>>::recover(SumEvent::Right(EventLayer::Owned(6))),
        Ok(6)
    );
    assert_eq!(
        <Pair as RecoverEvent<u16, InRight<Here>>>::recover(SumEvent::Left(EventLayer::Owned(5))),
        Err(SumEvent::Left(EventLayer::Owned(5)))
    );
    // The addressed branch may still own the event in another of its lanes.
    assert_eq!(
        <Pair as RecoverEvent<u16, InRight<Here>>>::recover(SumEvent::Right(EventLayer::Inner(
            User::new(SENDER, 7)
        ))),
        Err(SumEvent::Right(EventLayer::Inner(User::new(SENDER, 7))))
    );
    assert_eq!(
        <Pair as InjectEvent<u16, InRight<Here>>>::inject_at(8),
        SumEvent::Right(EventLayer::Owned(8))
    );
}

/// Records each interpreted note with the absolute path that owned it.
struct Journal {
    notes: Vec<(Vec<EventPathStep>, u32)>,
    corrupt_note: Option<u32>,
    misrouted: Vec<(Vec<EventPathStep>, Misrouted)>,
    outer_misrouted: Vec<(Vec<EventPathStep>, OuterMisrouted)>,
}

impl Journal {
    fn new(corrupt_note: Option<u32>) -> Self {
        Self {
            notes: Vec::new(),
            corrupt_note,
            misrouted: Vec::new(),
            outer_misrouted: Vec::new(),
        }
    }
}

impl<RootEvent, Path: EventPath> InterpretItem<Note, RootEvent, Path> for Journal {
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<Note>,
        received: &'a mut Option<<Note as behavior::ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        Note: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            let Some(note) = input.take() else {
                return;
            };
            self.notes.push((steps::<Path>(), note.0));
            *received = Some(if self.corrupt_note == Some(note.0) {
                ItemSettlement::Corrupt {
                    item: note,
                    fault: InterpreterFault::CorruptTraversal,
                }
            } else {
                ItemSettlement::Accepted(())
            });
        }
    }
}

impl<RootEvent, Path: EventPath> InterpretItem<Misrouted, RootEvent, Path> for Journal {
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<Misrouted>,
        received: &'a mut Option<<Misrouted as behavior::ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        Misrouted: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            let Some(event) = input.take() else {
                return;
            };
            self.misrouted.push((steps::<Path>(), event));
            *received = Some(ItemSettlement::Accepted(()));
        }
    }
}

impl<RootEvent, Path: EventPath> InterpretItem<OuterMisrouted, RootEvent, Path> for Journal {
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<OuterMisrouted>,
        received: &'a mut Option<<OuterMisrouted as behavior::ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        OuterMisrouted: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            let Some(event) = input.take() else {
                return;
            };
            self.outer_misrouted.push((steps::<Path>(), event));
            *received = Some(ItemSettlement::Accepted(()));
        }
    }
}

type NoteSums = SumSends<InterpreterRequests<Note>, InterpreterRequests<Note>>;
type NoteResults = Vec<ActionItemResult<Note>>;

async fn interpret_at<Path>(
    sends: NoteSums,
    journal: &mut Journal,
) -> Interpretation<SumSends<NoteResults, NoteResults>>
where
    NoteSums: InterpretSends<Journal, (), Path>,
{
    let mut progress = Some(InterpretationProgress::Original(sends));
    <NoteSums as InterpretSends<Journal, (), Path>>::interpret(&mut progress, journal).await;
    let Some(InterpretationProgress::Completed(interpretation)) = progress else {
        panic!("a sum send product must complete its interpretation");
    };
    interpretation
}

fn accepted() -> ActionItemResult<Note> {
    SettledItem::Attempted(ItemSettlement::Accepted(()))
}

#[tokio::test]
async fn branches_are_interpreted_left_then_right_at_their_own_paths() {
    let mut journal = Journal::new(None);
    let interpretation = interpret_at::<Inside<Here>>(
        SumSends::new(
            InterpreterRequests::new(vec![Note(1), Note(2)]),
            InterpreterRequests::one(Note(3)),
        ),
        &mut journal,
    )
    .await;
    let left_path = vec![EventPathStep::Inside, EventPathStep::InLeft];
    let right_path = vec![EventPathStep::Inside, EventPathStep::InRight];
    assert_eq!(
        journal.notes,
        [(left_path.clone(), 1), (left_path, 2), (right_path, 3)]
    );
    assert_eq!(
        interpretation,
        Interpretation::Complete(SumSends::new(
            vec![accepted(), accepted()],
            vec![accepted()]
        ))
    );
    assert_eq!(
        interpretation.settlement_status(),
        SettlementStatus::Accepted
    );
}

#[tokio::test]
async fn left_corruption_leaves_every_right_item_unattempted() {
    let mut journal = Journal::new(Some(1));
    let interpretation = interpret_at::<Here>(
        SumSends::new(
            InterpreterRequests::new(vec![Note(1), Note(2)]),
            InterpreterRequests::one(Note(3)),
        ),
        &mut journal,
    )
    .await;
    assert_eq!(journal.notes, [(vec![EventPathStep::InLeft], 1)]);
    let Interpretation::Corrupt(settlement) = interpretation else {
        panic!("left corruption must corrupt the sum product");
    };
    assert_eq!(
        settlement,
        SumSends::new(
            vec![
                SettledItem::Attempted(ItemSettlement::Corrupt {
                    item: Note(1),
                    fault: InterpreterFault::CorruptTraversal,
                }),
                SettledItem::Unattempted(Note(2)),
            ],
            vec![SettledItem::Unattempted(Note(3))],
        )
    );
    assert_eq!(settlement.settlement_status(), SettlementStatus::Corrupt);
    assert_eq!(
        settlement.right.settlement_status(),
        SettlementStatus::Corrupt
    );
}

#[tokio::test]
async fn corruption_before_a_whole_sum_leaves_both_of_its_branches_unattempted() {
    let sends = SumSends::new(
        InterpreterRequests::one(Note(1)),
        SumSends::new(
            InterpreterRequests::new(vec![Note(2), Note(3)]),
            InterpreterRequests::one(Note(4)),
        ),
    );
    let mut journal = Journal::new(Some(1));
    let mut progress = Some(InterpretationProgress::Original(sends));
    <SumSends<InterpreterRequests<Note>, NoteSums> as InterpretSends<Journal, (), Here>>::interpret(
        &mut progress,
        &mut journal,
    )
    .await;
    let Some(InterpretationProgress::Completed(interpretation)) = progress else {
        panic!("a corrupt earlier owner must still settle the later sum");
    };
    assert_eq!(journal.notes, [(vec![EventPathStep::InLeft], 1)]);
    assert_eq!(
        interpretation,
        Interpretation::Corrupt(SumSends::new(
            vec![SettledItem::Attempted(ItemSettlement::Corrupt {
                item: Note(1),
                fault: InterpreterFault::CorruptTraversal,
            })],
            SumSends::new(
                vec![
                    SettledItem::Unattempted(Note(2)),
                    SettledItem::Unattempted(Note(3)),
                ],
                vec![SettledItem::Unattempted(Note(4))],
            ),
        ))
    );
}

#[tokio::test]
async fn right_corruption_retains_the_completed_left_prefix() {
    let mut journal = Journal::new(Some(3));
    let interpretation = interpret_at::<Here>(
        SumSends::new(
            InterpreterRequests::one(Note(1)),
            InterpreterRequests::one(Note(3)),
        ),
        &mut journal,
    )
    .await;
    assert_eq!(
        interpretation,
        Interpretation::Corrupt(SumSends::new(
            vec![accepted()],
            vec![SettledItem::Attempted(ItemSettlement::Corrupt {
                item: Note(3),
                fault: InterpreterFault::CorruptTraversal,
            })],
        ))
    );
}

#[tokio::test]
async fn the_interpreter_receives_the_complete_misrouted_event() {
    let mut sum = Sum::Left(Counter { total: 0 });
    let actions = delegate_transition(&mut sum, right("orphan")).expect("misrouting never fails");
    let mut journal = Journal::new(None);
    let mut progress = Some(InterpretationProgress::Original(actions));
    Actions::interpret::<Journal, <Sum as Behavior>::Event, Here>(&mut progress, &mut journal)
        .await;
    let Some(InterpretationProgress::Completed(Interpretation::Complete(ActionSettlement {
        sends,
        become_,
        ..
    }))) = progress
    else {
        panic!("misrouted settlement must complete");
    };
    assert_eq!(become_, Step::Continue);
    assert_eq!(
        sends,
        SumBehaviorSends {
            branches: SumSends::new(Vec::new(), Vec::new()),
            misrouted: vec![SettledItem::Attempted(ItemSettlement::Accepted(()))],
        }
    );
    assert_eq!(
        journal.misrouted,
        [(
            vec![],
            MisroutedSumEvent::Right(User::new(SENDER, "orphan".to_owned()))
        )]
    );
    assert!(journal.notes.is_empty());
}

/// Interpret the complete actions of one nested step against `journal`.
async fn settle_nested(actions: BehaviorActed<Nested>, journal: &mut Journal) -> behavior::Become {
    let actions = actions.expect("the nested step is lawful");
    let mut progress = Some(InterpretationProgress::Original(actions));
    Actions::interpret::<Journal, <Nested as Behavior>::Event, Here>(&mut progress, journal).await;
    let Some(InterpretationProgress::Completed(Interpretation::Complete(settlement))) = progress
    else {
        panic!("every nested effect must be accepted");
    };
    settlement.become_
}

#[tokio::test]
async fn a_nested_sum_runs_its_live_leaf_and_settles_each_level_at_its_own_path() {
    let user = |message: NestedMessage| UserEvent::user(SENDER, message);
    let left_right = vec![EventPathStep::InLeft, EventPathStep::InRight];
    let mut journal = Journal::new(None);
    let mut sum = Nested::Left(Sum::Right(Ledger {
        entries: Vec::new(),
    }));

    let started = initialize(&mut sum);
    let next = settle_nested(started, &mut journal).await;
    assert_eq!(next, Step::Continue);
    assert_eq!(journal.notes, []);

    let recorded = delegate_transition(
        &mut sum,
        user(SumMessage::Left(SumMessage::Right("a".to_owned()))),
    );
    let next = settle_nested(recorded, &mut journal).await;
    assert_eq!(next, Step::Continue);
    assert_eq!(journal.notes, [(left_right.clone(), 1)]);

    // The inner sum is live, but its left leaf is not.
    let inner = delegate_transition(&mut sum, user(SumMessage::Left(SumMessage::Left(9))));
    let next = settle_nested(inner, &mut journal).await;
    assert_eq!(next, Step::Continue);
    // The outer right branch is not live.
    let outer = delegate_transition(&mut sum, user(SumMessage::Right(21)));
    let next = settle_nested(outer, &mut journal).await;
    assert_eq!(next, Step::Continue);
    assert_eq!(
        journal.misrouted,
        [(
            vec![EventPathStep::InLeft],
            MisroutedSumEvent::Left(User::new(SENDER, 9))
        )]
    );
    assert_eq!(
        journal.outer_misrouted,
        [(vec![], MisroutedSumEvent::Right(User::new(SENDER, 21)))]
    );

    let failed = delegate_transition(
        &mut sum,
        user(SumMessage::Left(SumMessage::Right(String::new()))),
    );
    assert_eq!(failed, Err(SumError::Left(SumError::Right(EmptyEntry))));

    // Neither misrouted event nor the failure changed the live ledger.
    let stopped = delegate_transition(
        &mut sum,
        user(SumMessage::Left(SumMessage::Right("stop".to_owned()))),
    );
    let next = settle_nested(stopped, &mut journal).await;
    assert_eq!(next, Step::Stop(behavior::Stopped));
    assert_eq!(journal.notes, [(left_right.clone(), 1), (left_right, 2)]);

    let mut journal = Journal::new(None);
    let mut sum = Nested::Right(Account { opening: Some(34) });
    let opened = initialize(&mut sum);
    let next = settle_nested(opened, &mut journal).await;
    assert_eq!(next, Step::Continue);
    let paid = delegate_transition(&mut sum, user(SumMessage::Right(55)));
    let next = settle_nested(paid, &mut journal).await;
    assert_eq!(next, Step::Continue);
    assert_eq!(
        journal.notes,
        [
            (vec![EventPathStep::InRight], 34),
            (vec![EventPathStep::InRight], 55)
        ]
    );
}

/// A source action whose result returns to its emitting owner.
#[derive(Debug, PartialEq, Eq)]
struct Lookup(u8);

impl OwnedItem for Lookup {
    type Accepted = u8;
    type Rejection = Never;
    type Prerequisite = Never;
}

struct LookupOwner;

impl SourceAction for Lookup {
    type Source = LookupOwner;
    type LogicalProtocols = behavior::NoBirthProtocols;
}

/// Event algebra of one branch that owns lookups.
#[derive(Debug, PartialEq, Eq)]
enum LookupEvent {
    Returned(ActionItemResult<Lookup>),
}

impl EventIngress<LookupOwner, ActionItemResult<Lookup>> for LookupEvent {
    fn ingress(input: ActionItemResult<Lookup>) -> Self {
        Self::Returned(input)
    }
}

type LookupRoot = EventLayer<(), SumEvent<LookupEvent, LookupEvent>>;

/// Admits every offered source input by building the exact root event.
struct Mailbox {
    admitted: Vec<LookupRoot>,
}

impl<Source> SourceAdmission<LookupRoot, Source, ActionItemResult<Lookup>> for Mailbox
where
    LookupRoot: EventIngress<Source, ActionItemResult<Lookup>>,
{
    fn admit_source(
        &mut self,
        input: &mut Option<ActionItemResult<Lookup>>,
        reply: &mut Option<Result<(), ActionItemResult<Lookup>>>,
    ) -> impl Future<Output = ()> + Send {
        async move {
            if reply.is_some() {
                return;
            }
            if let Some(input) = input.take() {
                self.admitted.push(LookupRoot::ingress(input));
                *reply = Some(Ok(()));
            }
        }
    }
}

/// Refuses every offered source input and returns it unchanged.
struct ClosedMailbox;

impl<Source> SourceAdmission<LookupRoot, Source, ActionItemResult<Lookup>> for ClosedMailbox
where
    LookupRoot: EventIngress<Source, ActionItemResult<Lookup>>,
{
    fn admit_source(
        &mut self,
        input: &mut Option<ActionItemResult<Lookup>>,
        reply: &mut Option<Result<(), ActionItemResult<Lookup>>>,
    ) -> impl Future<Output = ()> + Send {
        async move {
            if reply.is_none()
                && let Some(input) = input.take()
            {
                *reply = Some(Err(input));
            }
        }
    }
}

/// Answers every lookup with ten times its key.
struct Lookups;

impl<RootEvent, Path> InterpretItem<Lookup, RootEvent, Path> for Lookups {
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<Lookup>,
        received: &'a mut Option<<Lookup as behavior::ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        Lookup: 'a,
    {
        async move {
            if received.is_none()
                && let Some(lookup) = input.take()
            {
                *received = Some(ItemSettlement::Accepted(lookup.0 * 10));
            }
        }
    }
}

type LookupSends = SumSends<SourceActions<Lookup>, SourceActions<Lookup>>;
type LookupSettlements = SumSends<SourceSettlements<Lookup>, SourceSettlements<Lookup>>;

/// Interpret the lookups emitted by both branches.
async fn settle_lookups(
    left: impl IntoIterator<Item = u8>,
    right: impl IntoIterator<Item = u8>,
) -> LookupSettlements {
    let mut sends = LookupSends::empty();
    for key in left {
        sends.send::<_, InLeft<behavior::Own>>(Lookup(key));
    }
    for key in right {
        sends.send::<_, InRight<behavior::Own>>(Lookup(key));
    }
    let mut progress = Some(InterpretationProgress::Original(sends));
    <LookupSends as InterpretSends<Lookups, LookupRoot, Inside<Here>>>::interpret(
        &mut progress,
        &mut Lookups,
    )
    .await;
    let Some(InterpretationProgress::Completed(Interpretation::Complete(settlements))) = progress
    else {
        panic!("every lookup must settle");
    };
    settlements
}

fn found(value: u8) -> ActionItemResult<Lookup> {
    SettledItem::Attempted(ItemSettlement::Accepted(value))
}

async fn offer_once<Settlements, Host>(
    settlements: Settlements,
    host: &mut Host,
) -> SourceCustody<Settlements>
where
    Settlements: SourceSettlementCustody<Host, LookupRoot, Inside<Here>>,
{
    let mut progress = Some(SourceProgress::Original(settlements));
    Settlements::prepare_source(&mut progress);
    if let Some(SourceProgress::Offering(custody)) = &mut progress {
        Settlements::offer_next_to_source(custody, host).await;
    }
    Settlements::finish_source(&mut progress);
    let Some(SourceProgress::Completed(custody)) = progress else {
        panic!("one source offer must complete");
    };
    custody
}

#[tokio::test]
async fn identical_branch_source_actions_return_to_their_own_branch() {
    let settlements = settle_lookups([1], [2]).await;
    let mut mailbox = Mailbox {
        admitted: Vec::new(),
    };
    let SourceCustody::Admitted(residual) = offer_once(settlements, &mut mailbox).await else {
        panic!("the left result is admitted first");
    };
    let SourceCustody::Admitted(residual) = offer_once(residual, &mut mailbox).await else {
        panic!("the right result is admitted second");
    };
    let SourceCustody::Exhausted(residual) = offer_once(residual, &mut mailbox).await else {
        panic!("no source result remains");
    };
    let left_inputs = residual.left.into_inputs();
    let right_inputs = residual.right.into_inputs();
    assert_eq!(left_inputs, []);
    assert_eq!(right_inputs, []);
    assert_eq!(
        mailbox.admitted,
        [
            EventLayer::Inner(SumEvent::Left(LookupEvent::Returned(found(10)))),
            EventLayer::Inner(SumEvent::Right(LookupEvent::Returned(found(20)))),
        ]
    );
}

#[tokio::test]
async fn closed_admission_returns_every_source_input_in_its_own_branch() {
    let settlements = settle_lookups([1, 2], [3]).await;
    let SourceCustody::Closed(residual) = offer_once(settlements, &mut ClosedMailbox).await else {
        panic!("the left branch meets closed admission");
    };
    let left_inputs = residual.left.into_inputs();
    let right_inputs = residual.right.into_inputs();
    assert_eq!(left_inputs, [found(10), found(20)]);
    assert_eq!(right_inputs, [found(30)]);

    let settlements = settle_lookups([], [4, 5]).await;
    let SourceCustody::Closed(residual) = offer_once(settlements, &mut ClosedMailbox).await else {
        panic!("the right branch meets closed admission after an exhausted left");
    };
    let left_inputs = residual.left.into_inputs();
    let right_inputs = residual.right.into_inputs();
    assert_eq!(left_inputs, []);
    assert_eq!(right_inputs, [found(40), found(50)]);
}

#[tokio::test]
async fn settlements_without_a_live_source_are_retained_in_their_own_branch() {
    let results: SumSends<NoteResults, NoteResults> = SumSends::new(
        vec![accepted(), SettledItem::Unattempted(Note(2))],
        vec![SettledItem::Unattempted(Note(3)), accepted()],
    );
    let SourceCustody::Retained(residual) = offer_once(results, &mut ClosedMailbox).await else {
        panic!("unattempted notes require terminal custody");
    };
    assert_eq!(
        residual,
        SumSends::new(
            vec![SettledItem::Unattempted(Note(2))],
            vec![SettledItem::Unattempted(Note(3))],
        )
    );
}

#[tokio::test]
async fn a_retained_left_branch_does_not_withhold_the_right_source_input() {
    let lookups = settle_lookups([], [6]).await.right;
    let settlements = SumSends::new(vec![SettledItem::Unattempted(Note(1))], lookups);
    let mut mailbox = Mailbox {
        admitted: Vec::new(),
    };
    let SourceCustody::Admitted(residual) = offer_once(settlements, &mut mailbox).await else {
        panic!("the right result is admitted past the retained left branch");
    };
    assert_eq!(residual.left, [SettledItem::Unattempted(Note(1))]);
    assert_eq!(
        mailbox.admitted,
        [EventLayer::Inner(SumEvent::Right(LookupEvent::Returned(
            found(60)
        )))]
    );
    let SourceCustody::Retained(residual) = offer_once(residual, &mut mailbox).await else {
        panic!("only the retained left branch remains");
    };
    let right_inputs = residual.right.into_inputs();
    assert_eq!(residual.left, [SettledItem::Unattempted(Note(1))]);
    assert_eq!(right_inputs, []);
}

#[tokio::test]
async fn a_layer_inside_a_branch_appends_its_inside_step_after_the_branch() {
    type Layered = SumSends<
        behavior::SendLayer<InterpreterRequests<Note>, InterpreterRequests<Note>>,
        InterpreterRequests<Note>,
    >;
    let sends = SumSends::new(
        behavior::SendLayer::new(
            InterpreterRequests::one(Note(1)),
            InterpreterRequests::one(Note(2)),
        ),
        InterpreterRequests::one(Note(3)),
    );
    let mut journal = Journal::new(None);
    let mut progress = Some(InterpretationProgress::Original(sends));
    <Layered as InterpretSends<Journal, (), Here>>::interpret(&mut progress, &mut journal).await;
    let Some(InterpretationProgress::Completed(Interpretation::Complete(_))) = progress else {
        panic!("every note must be accepted");
    };
    assert_eq!(
        journal.notes,
        [
            (vec![EventPathStep::InLeft, EventPathStep::Inside], 2),
            (vec![EventPathStep::InLeft], 1),
            (vec![EventPathStep::InRight], 3),
        ]
    );
}
