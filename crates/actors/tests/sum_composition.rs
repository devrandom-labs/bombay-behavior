//! Binary behavior sums composed with real actor wrappers.

use core::future::Future;
use std::time::Duration;

use behavior::{
    ActionItem, ActionItemResult, ActionSettlement, Actions, ActiveTurn, Address, Behavior,
    BehaviorActed, BehaviorSettlements, Creations, EventIngress, EventLayer, EventPath,
    EventPathStep, Here, InLeft, InRight, InjectEvent, Inside, InterpretItem, Interpretation,
    InterpretationProgress, InterpreterRequest, InterpreterRequests, ItemSettlement, MailAddr,
    MessageProtocol, MisroutedSumEvent, Never, NoBirthProtocols, NoBirths, NoReturnToEmitter,
    NoSends, OwnedItem, SendLayer, SettledItem, SourceAction, SourceActions, SourceAdmission,
    SourceCustody, SourceProgress, SourceSettlementCustody, Step, SumBehavior, SumBehaviorSends,
    SumEvent, SumMessage, SumSends, User, UserEvent, delegate_transition, initialize,
};
use behavior_actors::{
    OwnedScheduleAfter, OwnedTimerElapsed, OwnedTimerScheduled, Periodic, ShutdownRequested,
    StopOnShutdown, TimerGeneration,
};

const SENDER: MailAddr = MailAddr(3);
const EVERY: Duration = Duration::from_secs(5);

fn steps<Path: EventPath>() -> Vec<EventPathStep> {
    let mut steps = Vec::new();
    Path::push_steps(&mut steps);
    steps
}

/// Counts accepted ticks of one periodic branch.
struct Ticks(u32);

impl Behavior for Ticks {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = User<MailAddr, Never>;
    type Sends = Vec<Never>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {}
    }
}

fn tick(ticks: &mut Ticks) -> Actions<MailAddr, Never, Vec<Never>, NoBirths> {
    ticks.0 += 1;
    Actions::cont()
}

type Clocks = StopOnShutdown<SumBehavior<Periodic<Ticks>, Periodic<Ticks>>>;
type ClockEvent = <Clocks as Behavior>::Event;
type ClockSends = <Clocks as Behavior>::Sends;
type ClockMisrouted = MisroutedSumEvent<
    EventLayer<OwnedTimerElapsed, User<MailAddr, Never>>,
    EventLayer<OwnedTimerElapsed, User<MailAddr, Never>>,
>;

fn periodic() -> Periodic<Ticks> {
    Periodic::new(Ticks(0), EVERY, tick)
}

/// Accepts every schedule and records the absolute path of its owner.
#[derive(Default)]
struct Timers {
    scheduled: Vec<(Vec<EventPathStep>, OwnedScheduleAfter)>,
}

impl<RootEvent, Path: EventPath> InterpretItem<OwnedScheduleAfter, RootEvent, Path> for Timers {
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<OwnedScheduleAfter>,
        received: &'a mut Option<<OwnedScheduleAfter as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        OwnedScheduleAfter: 'a,
    {
        async move {
            if received.is_some() {
                return;
            }
            let Some(request) = input.take() else {
                return;
            };
            self.scheduled.push((steps::<Path>(), request));
            *received = Some(ItemSettlement::Accepted(OwnedTimerScheduled {
                id: Here,
                generation: request.generation,
            }));
        }
    }
}

impl<RootEvent, Path> InterpretItem<ClockMisrouted, RootEvent, Path> for Timers {
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<ClockMisrouted>,
        received: &'a mut Option<<ClockMisrouted as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        ClockMisrouted: 'a,
    {
        async move {
            if received.is_none() && input.take().is_some() {
                *received = Some(ItemSettlement::Accepted(()));
            }
        }
    }
}

async fn schedule(
    actions: Actions<MailAddr, Never, ClockSends, NoBirths>,
) -> Vec<(Vec<EventPathStep>, OwnedScheduleAfter)> {
    let mut timers = Timers::default();
    let mut progress = Some(InterpretationProgress::Original(actions));
    Actions::interpret::<Timers, ClockEvent, Here>(&mut progress, &mut timers).await;
    let Some(InterpretationProgress::Completed(Interpretation::Complete(_))) = progress else {
        panic!("every timer request must be accepted");
    };
    timers.scheduled
}

fn clock_actions(
    left: Vec<OwnedScheduleAfter>,
    right: Vec<OwnedScheduleAfter>,
    misrouted: Vec<ClockMisrouted>,
) -> Actions<MailAddr, Never, ClockSends, NoBirths> {
    Actions::send(SendLayer::new(
        NoSends,
        SumBehaviorSends {
            branches: SumSends::new(
                SendLayer::new(InterpreterRequests::new(left), Vec::new()),
                SendLayer::new(InterpreterRequests::new(right), Vec::new()),
            ),
            misrouted: InterpreterRequests::new(misrouted),
        },
    ))
}

#[tokio::test]
async fn periodic_branches_schedule_at_distinct_paths_inside_the_shutdown_layer() {
    let mut left_live = Clocks::new(SumBehavior::Left(periodic()));
    let initialized = initialize(&mut left_live).expect("ticks never fail");
    assert_eq!(
        initialized,
        clock_actions(
            vec![OwnedScheduleAfter::new(TimerGeneration(0), EVERY)],
            vec![],
            vec![]
        )
    );
    let scheduled = schedule(initialized).await;
    assert_eq!(
        scheduled,
        [(
            vec![EventPathStep::Inside, EventPathStep::InLeft],
            OwnedScheduleAfter::new(TimerGeneration(0), EVERY)
        )]
    );

    let mut right_live = Clocks::new(SumBehavior::Right(periodic()));
    let initialized = initialize(&mut right_live).expect("ticks never fail");
    let scheduled = schedule(initialized).await;
    assert_eq!(
        scheduled,
        [(
            vec![EventPathStep::Inside, EventPathStep::InRight],
            OwnedScheduleAfter::new(TimerGeneration(0), EVERY)
        )]
    );
}

#[test]
fn elapsed_timers_return_through_their_exact_branch_path() {
    let mut clocks = Clocks::new(SumBehavior::Left(periodic()));
    let opening = initialize(&mut clocks);
    assert_eq!(
        opening,
        Ok(clock_actions(
            vec![OwnedScheduleAfter::new(TimerGeneration(0), EVERY)],
            vec![],
            vec![]
        ))
    );

    let left_elapsed =
        <ClockEvent as InjectEvent<OwnedTimerElapsed, Inside<InLeft<Here>>>>::inject_at(
            OwnedTimerElapsed::new(TimerGeneration(0)),
        );
    let after_left = delegate_transition(&mut clocks, left_elapsed);
    assert_eq!(
        after_left,
        Ok(clock_actions(
            vec![OwnedScheduleAfter::new(TimerGeneration(1), EVERY)],
            vec![],
            vec![]
        ))
    );

    // The same generation addressed to the right branch never reaches the
    // live left timer: it is settled as a misrouted event.
    let right_elapsed =
        <ClockEvent as InjectEvent<OwnedTimerElapsed, Inside<InRight<Here>>>>::inject_at(
            OwnedTimerElapsed::new(TimerGeneration(1)),
        );
    let after_right = delegate_transition(&mut clocks, right_elapsed);
    assert_eq!(
        after_right,
        Ok(clock_actions(
            vec![],
            vec![],
            vec![MisroutedSumEvent::Right(EventLayer::Owned(
                OwnedTimerElapsed::new(TimerGeneration(1))
            ))]
        ))
    );
    let SumBehavior::Left(_) = clocks.into_inner() else {
        panic!("the left branch must stay live");
    };

    let mut clocks = Clocks::new(SumBehavior::Left(periodic()));
    let shutdown = EventLayer::Owned(ShutdownRequested);
    let stopped = delegate_transition(&mut clocks, shutdown).expect("shutdown never fails");
    assert_eq!(stopped.become_, Step::Stop(behavior::Stopped));
}

/// One lookup whose exact result returns to the emitting branch.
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

/// An audit note emitted beside a lookup by the generated product branch.
#[derive(Debug, PartialEq, Eq)]
struct Audit(u8);

impl InterpreterRequest for Audit {
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = NoBirthProtocols;
}

impl OwnedItem for Audit {
    type Accepted = ();
    type Rejection = Never;
    type Prerequisite = Never;
}

/// Event algebra shared by both lookup branches.
#[derive(Debug, PartialEq, Eq)]
enum LookupEvent<A> {
    User(User<A, u8>),
    Returned(ActionItemResult<Lookup>),
}

impl<A: Address> UserEvent for LookupEvent<A> {
    type Addr = A;
    type Message = u8;

    fn user(from: A, message: u8) -> Self {
        Self::User(User::new(from, message))
    }

    fn into_user(self) -> Result<User<A, u8>, Self> {
        match self {
            Self::User(user) => Ok(user),
            returned @ Self::Returned(_) => Err(returned),
        }
    }
}

impl<A> EventIngress<LookupOwner, ActionItemResult<Lookup>> for LookupEvent<A> {
    fn ingress(input: ActionItemResult<Lookup>) -> Self {
        Self::Returned(input)
    }
}

fn returned_value(result: &ActionItemResult<Lookup>) -> u8 {
    match result {
        SettledItem::Attempted(ItemSettlement::Accepted(value)) => *value,
        SettledItem::Attempted(ItemSettlement::Rejected { reason, .. }) => match *reason {},
        SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
            match *prerequisite {}
        }
        SettledItem::Attempted(ItemSettlement::Corrupt { item, .. })
        | SettledItem::Unattempted(item) => item.0,
    }
}

/// Left branch: one plain source-action lane.
struct Requester {
    returned: Vec<u8>,
}

impl Behavior for Requester {
    type Protocol = MessageProtocol<MailAddr, u8>;
    type Event = LookupEvent<MailAddr>;
    type Sends = SourceActions<Lookup>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            LookupEvent::User(user) => Ok(Actions::cont().with_send(Lookup(user.message))),
            LookupEvent::Returned(result) => {
                self.returned.push(returned_value(&result));
                Ok(Actions::cont())
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq, behavior_macros::Sends)]
struct BatchSends<Lookups, Audits> {
    lookups: Lookups,
    audits: Audits,
}

/// Right branch: the identical source action inside a generated product.
struct Batcher {
    returned: Vec<u8>,
}

impl Behavior for Batcher {
    type Protocol = MessageProtocol<MailAddr, u8>;
    type Event = LookupEvent<MailAddr>;
    type Sends = BatchSends<SourceActions<Lookup>, InterpreterRequests<Audit>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            LookupEvent::User(user) => Ok(Actions::cont()
                .with_send(Lookup(user.message))
                .with_send(Audit(user.message))),
            LookupEvent::Returned(result) => {
                self.returned.push(returned_value(&result));
                Ok(Actions::cont())
            }
        }
    }
}

type Lookups = StopOnShutdown<SumBehavior<Requester, Batcher>>;
type LookupRoot = <Lookups as Behavior>::Event;
type LookupMisrouted = MisroutedSumEvent<LookupEvent<MailAddr>, LookupEvent<MailAddr>>;
type LookupSettlement = <Lookups as BehaviorSettlements>::Settlements;

/// Answers each lookup with ten times its key and accepts every other request.
#[derive(Default)]
struct Directory {
    paths: Vec<Vec<EventPathStep>>,
    audits: Vec<u8>,
}

impl<Path: EventPath> InterpretItem<Lookup, LookupRoot, Path> for Directory {
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<Lookup>,
        received: &'a mut Option<<Lookup as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        Lookup: 'a,
    {
        async move {
            if received.is_none()
                && let Some(lookup) = input.take()
            {
                self.paths.push(steps::<Path>());
                *received = Some(ItemSettlement::Accepted(lookup.0 * 10));
            }
        }
    }
}

impl<Path> InterpretItem<Audit, LookupRoot, Path> for Directory {
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<Audit>,
        received: &'a mut Option<<Audit as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        Audit: 'a,
    {
        async move {
            if received.is_none()
                && let Some(audit) = input.take()
            {
                self.audits.push(audit.0);
                *received = Some(ItemSettlement::Accepted(()));
            }
        }
    }
}

impl<Path> InterpretItem<LookupMisrouted, LookupRoot, Path> for Directory {
    fn interpret_item<'a>(
        &'a mut self,
        input: &'a mut Option<LookupMisrouted>,
        received: &'a mut Option<<LookupMisrouted as ActionItem>::Reply>,
    ) -> impl Future<Output = ()> + Send + 'a
    where
        LookupMisrouted: 'a,
    {
        async move {
            if received.is_none() && input.take().is_some() {
                *received = Some(ItemSettlement::Accepted(()));
            }
        }
    }
}

/// Admits each source result by constructing the exact root event.
#[derive(Default)]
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
            if reply.is_none()
                && let Some(input) = input.take()
            {
                self.admitted.push(LookupRoot::ingress(input));
                *reply = Some(Ok(()));
            }
        }
    }
}

/// Interpret one lookup command and return every source result to the actor.
async fn round_trip(
    actor: &mut Lookups,
    command: SumMessage<u8, u8>,
) -> (Directory, Vec<LookupRoot>) {
    let command = LookupRoot::user(SENDER, command);
    let actions = delegate_transition(actor, command).expect("lookups never fail");
    let mut directory = Directory::default();
    let mut progress = Some(InterpretationProgress::Original(actions));
    Actions::interpret::<Directory, LookupRoot, Here>(&mut progress, &mut directory).await;
    let Some(InterpretationProgress::Completed(Interpretation::Complete(settlement))) = progress
    else {
        panic!("every lookup request must settle");
    };
    let mut mailbox = Mailbox::default();
    let mut settlement: LookupSettlement = settlement;
    loop {
        let mut source = Some(SourceProgress::Original(settlement));
        <LookupSettlement as SourceSettlementCustody<Mailbox, LookupRoot>>::prepare_source(
            &mut source,
        );
        if let Some(SourceProgress::Offering(custody)) = &mut source {
            <LookupSettlement as SourceSettlementCustody<Mailbox, LookupRoot>>::offer_next_to_source(
                custody,
                &mut mailbox,
            )
            .await;
        }
        <LookupSettlement as SourceSettlementCustody<Mailbox, LookupRoot>>::finish_source(
            &mut source,
        );
        match source {
            Some(SourceProgress::Completed(SourceCustody::Admitted(residual))) => {
                settlement = residual;
            }
            Some(SourceProgress::Completed(SourceCustody::Exhausted(_))) => break,
            _ => panic!("an always-open mailbox admits or exhausts every result"),
        }
    }
    (directory, mailbox.admitted)
}

/// Assert that an accepted source result produced no further effect.
fn assert_quiet(
    acted: Result<
        Actions<MailAddr, Never, <Lookups as Behavior>::Sends, NoBirths>,
        <Lookups as Behavior>::Error,
    >,
) {
    let Ok(actions) = acted;
    assert_eq!(actions.become_, Step::Continue);
    assert!(actions.creates.is_empty());
    let SendLayer {
        owned: NoSends,
        inner:
            SumBehaviorSends {
                branches: SumSends { left, right },
                misrouted,
            },
    } = actions.sends;
    assert!(left.is_empty());
    assert!(right.lookups.is_empty());
    assert!(right.audits.is_empty());
    assert!(misrouted.is_empty());
}

#[tokio::test]
async fn identical_source_actions_return_to_their_own_branch_through_the_shutdown_layer() {
    let mut requester = Lookups::new(SumBehavior::Left(Requester {
        returned: Vec::new(),
    }));
    let (directory, admitted) = round_trip(&mut requester, SumMessage::Left(4)).await;
    assert_eq!(
        directory.paths,
        [vec![EventPathStep::Inside, EventPathStep::InLeft]]
    );
    assert_eq!(directory.audits, []);
    assert_eq!(
        admitted,
        [EventLayer::Inner(SumEvent::Left(LookupEvent::Returned(
            SettledItem::Attempted(ItemSettlement::Accepted(40))
        )))]
    );
    for event in admitted {
        assert_quiet(delegate_transition(&mut requester, event));
    }
    let SumBehavior::Left(requester) = requester.into_inner() else {
        panic!("the requester branch must stay live");
    };
    assert_eq!(requester.returned, [40]);

    let mut batcher = Lookups::new(SumBehavior::Right(Batcher {
        returned: Vec::new(),
    }));
    let (directory, admitted) = round_trip(&mut batcher, SumMessage::Right(6)).await;
    assert_eq!(
        directory.paths,
        [vec![EventPathStep::Inside, EventPathStep::InRight]]
    );
    assert_eq!(directory.audits, [6]);
    assert_eq!(
        admitted,
        [EventLayer::Inner(SumEvent::Right(LookupEvent::Returned(
            SettledItem::Attempted(ItemSettlement::Accepted(60))
        )))]
    );
    for event in admitted {
        assert_quiet(delegate_transition(&mut batcher, event));
    }
    let SumBehavior::Right(batcher) = batcher.into_inner() else {
        panic!("the batcher branch must stay live");
    };
    assert_eq!(batcher.returned, [60]);
}

#[test]
fn source_settlements_of_both_branches_retain_their_exact_shape() {
    let _: Option<
        ActionSettlement<
            Creations<Never>,
            SendLayer<
                NoSends,
                SumBehaviorSends<
                    SumSends<
                        behavior::SourceSettlements<Lookup>,
                        BatchSends<
                            behavior::SourceSettlements<Lookup>,
                            Vec<ActionItemResult<Audit>>,
                        >,
                    >,
                    Vec<ActionItemResult<LookupMisrouted>>,
                >,
            >,
            Never,
        >,
    > = None::<LookupSettlement>;
}
