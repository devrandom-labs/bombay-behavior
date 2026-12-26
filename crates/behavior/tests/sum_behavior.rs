//! Laws of the binary behavior sum, its event paths, and its send product.

use core::future::Future;
use core::marker::PhantomData;

use behavior::{
    ActionItemResult, ActionSettlement, Actions, ActiveTurn, Behavior, BehaviorActed,
    ClassifySettlement, Creations, EventIngress, EventLayer, EventPath, EventPathStep, Here,
    InLeft, InRight, Ingress, InjectEvent, Inside, InterpretItem, InterpretSends, Interpretation,
    InterpretationProgress, InterpreterFault, InterpreterRequest, InterpreterRequests,
    ItemSettlement, MailAddr, MessageProtocol, MisroutedSumEvent, Never, NoBirthProtocols,
    NoBirths, NoReturnToEmitter, OwnedItem, RecoverEvent, SendEffects, SettledItem,
    SettlementStatus, SourceAction, SourceActions, SourceAdmission, SourceCustody, SourcePrefix,
    SourceProgress, SourceSettlementCustody, SourceSettlements, Step, SumBehavior,
    SumBehaviorSends, SumError, SumEvent, SumMessage, SumSends, User, UserEvent,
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

type Sum = SumBehavior<Counter, Ledger>;
type SumSendsOf = <Sum as Behavior>::Sends;
type Misrouted = MisroutedSumEvent<User<MailAddr, u8>, User<MailAddr, String>>;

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
    assert_eq!(
        delegate_transition(&mut sum, left(3)),
        Ok(branch_actions(vec![Note(3)], vec![], Step::Continue))
    );
    assert_eq!(
        delegate_transition(&mut sum, left(4)),
        Ok(branch_actions(vec![Note(7)], vec![], Step::Continue))
    );

    let mut sum = Sum::Right(Ledger {
        entries: Vec::new(),
    });
    assert_eq!(
        delegate_transition(&mut sum, right("a")),
        Ok(branch_actions(vec![], vec![Note(1)], Step::Continue))
    );
    assert_eq!(
        delegate_transition(&mut sum, right("stop")),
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
    assert_eq!(
        delegate_transition(&mut sum, left(0)),
        Err(SumError::Left(ZeroIncrement))
    );
    let mut sum = Sum::Right(Ledger {
        entries: Vec::new(),
    });
    assert_eq!(
        delegate_transition(&mut sum, right("")),
        Err(SumError::Right(EmptyEntry))
    );
}

#[test]
fn a_misrouted_event_is_settled_with_full_custody_and_the_actor_continues() {
    let mut sum = Sum::Left(Counter { total: 1 });
    assert_eq!(
        delegate_transition(&mut sum, right("lost")),
        Ok(misrouted_actions(MisroutedSumEvent::Right(User::new(
            SENDER,
            "lost".to_owned()
        ))))
    );
    // The misrouted event did not touch the live branch's state.
    assert_eq!(
        delegate_transition(&mut sum, left(2)),
        Ok(branch_actions(vec![Note(3)], vec![], Step::Continue))
    );

    let mut sum = Sum::Right(Ledger {
        entries: vec!["first".to_owned()],
    });
    assert_eq!(
        delegate_transition(&mut sum, left(9)),
        Ok(misrouted_actions(MisroutedSumEvent::Left(User::new(
            SENDER, 9
        ))))
    );
    assert_eq!(
        delegate_transition(&mut sum, right("second")),
        Ok(branch_actions(vec![], vec![Note(2)], Step::Continue))
    );
}

#[test]
fn initialization_runs_only_the_live_branch() {
    let mut sum = Sum::Left(Counter { total: 11 });
    assert_eq!(
        initialize(&mut sum),
        Ok(branch_actions(vec![Note(11)], vec![], Step::Continue))
    );
    let mut sum = Sum::Right(Ledger {
        entries: Vec::new(),
    });
    assert_eq!(
        initialize(&mut sum),
        Ok(branch_actions(vec![], vec![], Step::Continue))
    );
}

#[test]
fn the_user_lane_round_trips_through_the_message_sum() {
    assert_eq!(left(3), SumEvent::Left(User::new(SENDER, 3)));
    assert_eq!(
        right("x").into_user(),
        Ok(User::new(SENDER, SumMessage::Right("x".to_owned())))
    );
    type Layered = SumEvent<EventLayer<u16, User<MailAddr, u8>>, User<MailAddr, String>>;
    let owned: Layered = SumEvent::Left(EventLayer::Owned(4));
    assert_eq!(owned.into_user(), Err(SumEvent::Left(EventLayer::Owned(4))));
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
    let _: PhantomData<Owner> =
        PhantomData::<<Inside<Inside<Here>> as SourcePrefix>::Routed<Owner>>;
    let _: PhantomData<InLeft<InRight<Owner>>> =
        PhantomData::<<Inside<InLeft<Inside<InRight<Here>>>> as SourcePrefix>::Routed<Owner>>;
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
        <Pair as InjectEvent<u16, InRight<Here>>>::inject_at(8),
        SumEvent::Right(EventLayer::Owned(8))
    );
}

/// Records each interpreted note with the absolute path that owned it.
struct Journal {
    notes: Vec<(Vec<EventPathStep>, u32)>,
    corrupt_note: Option<u32>,
    misrouted: Vec<Misrouted>,
}

impl Journal {
    fn new(corrupt_note: Option<u32>) -> Self {
        Self {
            notes: Vec::new(),
            corrupt_note,
            misrouted: Vec::new(),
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

impl<RootEvent> InterpretItem<Misrouted, RootEvent, Here> for Journal {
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
            self.misrouted.push(event);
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
        [MisroutedSumEvent::Right(User::new(
            SENDER,
            "orphan".to_owned()
        ))]
    );
    assert!(journal.notes.is_empty());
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

type LookupSettlements = SumSends<SourceSettlements<Lookup>, SourceSettlements<Lookup>>;

async fn offer_once(
    settlements: LookupSettlements,
    mailbox: &mut Mailbox,
) -> SourceCustody<LookupSettlements> {
    let mut progress = Some(SourceProgress::Original(settlements));
    <LookupSettlements as SourceSettlementCustody<Mailbox, LookupRoot, Inside<Here>>>::prepare_source(&mut progress);
    if let Some(SourceProgress::Offering(custody)) = &mut progress {
        <LookupSettlements as SourceSettlementCustody<Mailbox, LookupRoot, Inside<Here>>>::offer_next_to_source(custody, mailbox).await;
    }
    <LookupSettlements as SourceSettlementCustody<Mailbox, LookupRoot, Inside<Here>>>::finish_source(&mut progress);
    let Some(SourceProgress::Completed(custody)) = progress else {
        panic!("one source offer must complete");
    };
    custody
}

#[tokio::test]
async fn identical_branch_source_actions_return_to_their_own_branch() {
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

    let mut sends =
        <SumSends<SourceActions<Lookup>, SourceActions<Lookup>> as SendEffects>::empty();
    sends.send::<_, InLeft<behavior::Own>>(Lookup(1));
    sends.send::<_, InRight<behavior::Own>>(Lookup(2));
    let mut progress = Some(InterpretationProgress::Original(sends));
    <SumSends<SourceActions<Lookup>, SourceActions<Lookup>> as InterpretSends<
        Lookups,
        LookupRoot,
        Inside<Here>,
    >>::interpret(&mut progress, &mut Lookups)
    .await;
    let Some(InterpretationProgress::Completed(Interpretation::Complete(settlements))) = progress
    else {
        panic!("both lookups must settle");
    };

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
    assert!(residual.left.into_inputs().is_empty());
    assert!(residual.right.into_inputs().is_empty());
    assert_eq!(
        mailbox.admitted,
        [
            EventLayer::Inner(SumEvent::Left(LookupEvent::Returned(
                SettledItem::Attempted(ItemSettlement::Accepted(10))
            ))),
            EventLayer::Inner(SumEvent::Right(LookupEvent::Returned(
                SettledItem::Attempted(ItemSettlement::Accepted(20))
            ))),
        ]
    );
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
