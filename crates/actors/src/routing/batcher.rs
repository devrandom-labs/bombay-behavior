//! Group commit of items per partition.

use core::convert::Infallible;
use core::hash::Hash;
use core::marker::PhantomData;
use core::num::{NonZeroU64, NonZeroUsize};
use core::sync::atomic::{AtomicU64, Ordering};
use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use behavior::{
    ActionItemResult, Actions, Behavior, BehaviorActed, BehaviorBase, Delivery, EndpointAddress,
    EstablishedDelivery, EventIngress, ExactDeliveryReason, InjectEvent, InterpreterRequests,
    ItemSettlement, LogicalDeliveryReason, Never, NoBirths, Protocol, RecipientAddress,
    RecoverEvent, SendEffects, SettledItem, SourceActions, User, UserEvent,
};
use foldhash::fast::RandomState;
use hashlink::LinkedHashMap;

use crate::composition::{LifecycleRoute, ReplySink, SettledDeliveryRoute, publish};
use crate::protocol::{
    ObservePeer, PeerStopped, ScheduleAfter, TimerElapsed, TimerGeneration, TimerId,
};

/// Size, time and memory bounds of one batcher.
///
/// The batcher holds at most `max_partitions * (max_items + max_pending)`
/// items.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchLimits {
    /// Most items in one batch.
    pub max_items: NonZeroUsize,
    /// Most items waiting in one partition behind its in-flight batch.
    pub max_pending: NonZeroUsize,
    /// Most partitions holding items or an in-flight batch.
    pub max_partitions: NonZeroUsize,
    /// `None`: an idle partition sends its first item immediately.
    /// `Some(d)`: an idle partition waits up to `d`, or until `max_items`.
    pub linger: Option<Duration>,
}

impl BatchLimits {
    const STANDARD_ITEMS: NonZeroUsize = NonZeroUsize::new(64).unwrap();
    const STANDARD_PENDING: NonZeroUsize = NonZeroUsize::new(1_024).unwrap();
    const STANDARD_PARTITIONS: NonZeroUsize = NonZeroUsize::new(1_024).unwrap();

    /// 64 items per batch, 1,024 items pending per partition, 1,024
    /// partitions, no linger.
    ///
    /// These are engineering defaults without an external source.
    #[must_use]
    pub const fn standard() -> Self {
        Self {
            max_items: Self::STANDARD_ITEMS,
            max_pending: Self::STANDARD_PENDING,
            max_partitions: Self::STANDARD_PARTITIONS,
            linger: None,
        }
    }
}

impl Default for BatchLimits {
    fn default() -> Self {
        Self::standard()
    }
}

static NEXT_BATCHER_PROVENANCE: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct BatcherProvenance(NonZeroU64);

impl BatcherProvenance {
    fn issue() -> Self {
        // Memory ordering: `Relaxed` RMW is sufficient because `BatcherProvenance`
        // publishes no dependent shared state; it requires only global uniqueness
        // of each issued `NonZeroU64` provenance token across threads.
        let issued = NEXT_BATCHER_PROVENANCE
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .unwrap_or_else(|_| panic!("batcher provenance counter exhausted"));
        let Some(provenance) = NonZeroU64::new(issued) else {
            panic!("batcher provenance counter wrapped to zero");
        };
        Self(provenance)
    }
}

/// Identifies one batch of one batcher.
///
/// Tokens carry the issuing batcher's provenance and a checked counter that is
/// never reused, so a [`BatcherMessage::Done`] can release only the batch it
/// was issued for.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct BatchToken {
    provenance: BatcherProvenance,
    ordinal: NonZeroU64,
}

impl core::fmt::Debug for BatchToken {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_struct("BatchToken")
            .field("ordinal", &self.ordinal)
            .finish_non_exhaustive()
    }
}

impl BatchToken {
    /// Return the numeric correlation for logs and tests.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.ordinal.get()
    }
}

/// Commands accepted by [`Batcher`].
pub enum BatcherMessage<Part, Item, ReplyRoute> {
    /// Add one item to a partition.
    Add {
        /// Partition whose order the item joins.
        partition: Part,
        /// The item.
        item: Item,
        /// Receives the one outcome.
        reply_to: ReplyRoute,
    },
    /// The downstream finished batch `token`.
    Done {
        /// Token echoed from [`Batch::token`].
        token: BatchToken,
    },
}

/// One group of items for the downstream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Batch<Part, Item> {
    /// Partition all items belong to.
    pub partition: Part,
    /// Echoed in the [`BatcherMessage::Done`] that releases this batch.
    pub token: BatchToken,
    /// Between one and [`BatchLimits::max_items`] items in arrival order.
    pub items: Vec<Item>,
    /// Why the batch left now.
    pub cause: FlushCause,
}

/// Why a batch left the batcher.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlushCause {
    /// The partition was idle and nothing asked it to wait.
    Idle,
    /// A lingering partition reached [`BatchLimits::max_items`].
    Full,
    /// A lingering partition reached [`BatchLimits::linger`].
    Lingered,
    /// The previous batch of the partition completed.
    Completed,
    /// The previous batch ended without completing.
    Released,
}

/// Every way a batch can end other than its own [`BatcherMessage::Done`].
#[derive(Debug, PartialEq, Eq)]
pub enum BatcherLifecycle<Part, Item> {
    /// The downstream stopped while it held this batch. Whether its items ran
    /// is unknown.
    Abandoned {
        /// Partition of the batch.
        partition: Part,
        /// The batch.
        token: BatchToken,
        /// Items in the batch.
        items: NonZeroUsize,
    },
    /// The downstream refused the batch; it never received the items.
    ///
    /// If the refusal arrives after the downstream's stop, this follows the
    /// `Abandoned` of the same token and settles what that left unknown.
    Undelivered {
        /// The complete refused batch.
        batch: Batch<Part, Item>,
    },
    /// A [`BatcherMessage::Done`] named a batch that is not in flight. Nothing
    /// changed.
    StaleDone {
        /// The named batch.
        token: BatchToken,
    },
}

/// The one outcome of each [`BatcherMessage::Add`].
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum BatcherOutcome<Item> {
    /// The item is in a batch or waiting for one.
    Accepted,
    /// The item was not accepted and did not run; ownership returns.
    Rejected {
        /// The submitted item.
        item: Item,
        /// The bound that refused it.
        reason: BatcherRejection,
    },
}

/// The bound that refused an item.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum BatcherRejection {
    /// [`BatchLimits::max_pending`] items already wait in the partition.
    PartitionFull,
    /// [`BatchLimits::max_partitions`] partitions are in use.
    TooManyPartitions,
    /// Every [`BatchToken`] has been issued.
    TokensExhausted,
}

type LogicalBatchSettlement<Target> = SettledItem<
    Delivery<Target>,
    ItemSettlement<Delivery<Target>, (), LogicalDeliveryReason, Never>,
>;

type EstablishedBatchSettlement<Target> = SettledItem<
    EstablishedDelivery<Target>,
    ItemSettlement<EstablishedDelivery<Target>, (), ExactDeliveryReason, Never>,
>;

/// Every typed input accepted by [`Batcher`].
pub enum BatcherEvent<Part, Item, Target: Protocol<Addr: EndpointAddress>, ReplyRoute> {
    /// One command.
    Command(User<Target::Addr, BatcherMessage<Part, Item, ReplyRoute>>),
    /// The downstream stopped.
    PeerStopped(PeerStopped<Target::Addr>),
    /// A linger timer was scheduled or refused.
    LingerScheduled(ActionItemResult<ScheduleAfter>),
    /// A linger timer elapsed.
    LingerElapsed(TimerElapsed),
    /// The delivery of one batch by address settled.
    LogicalBatchSettled(LogicalBatchSettlement<Target>),
    /// The delivery of one batch by endpoint settled.
    EstablishedBatchSettled(EstablishedBatchSettlement<Target>),
}

impl<Part, Item, Target, ReplyRoute> UserEvent for BatcherEvent<Part, Item, Target, ReplyRoute>
where
    Target: Protocol<Addr: EndpointAddress>,
{
    type Addr = Target::Addr;
    type Message = BatcherMessage<Part, Item, ReplyRoute>;

    fn user(from: Self::Addr, message: Self::Message) -> Self {
        Self::Command(User::new(from, message))
    }

    fn into_user(self) -> Result<User<Self::Addr, Self::Message>, Self> {
        match self {
            Self::Command(command) => Ok(command),
            event => Err(event),
        }
    }
}

macro_rules! injected_batcher_input {
    ($input:ty, $variant:ident) => {
        impl<Part, Item, Target, ReplyRoute> InjectEvent<$input, behavior::Here>
            for BatcherEvent<Part, Item, Target, ReplyRoute>
        where
            Target: Protocol<Addr: EndpointAddress>,
        {
            fn inject_at(input: $input) -> Self {
                Self::$variant(input)
            }
        }

        impl<Part, Item, Target, ReplyRoute> RecoverEvent<$input, behavior::Here>
            for BatcherEvent<Part, Item, Target, ReplyRoute>
        where
            Target: Protocol<Addr: EndpointAddress>,
        {
            fn recover(event: Self) -> Result<$input, Self> {
                match event {
                    Self::$variant(input) => Ok(input),
                    event => Err(event),
                }
            }
        }
    };
}

injected_batcher_input!(PeerStopped<Target::Addr>, PeerStopped);
injected_batcher_input!(TimerElapsed, LingerElapsed);

impl<Part, Item, Target, ReplyRoute> EventIngress<ScheduleAfter, ActionItemResult<ScheduleAfter>>
    for BatcherEvent<Part, Item, Target, ReplyRoute>
where
    Target: Protocol<Addr: EndpointAddress>,
{
    fn ingress(input: ActionItemResult<ScheduleAfter>) -> Self {
        Self::LingerScheduled(input)
    }
}

impl<Part, Item, Target, ReplyRoute>
    EventIngress<Delivery<Target>, ActionItemResult<Delivery<Target>>>
    for BatcherEvent<Part, Item, Target, ReplyRoute>
where
    Target: Protocol<Addr: EndpointAddress + Send, Msg: Send>,
{
    fn ingress(input: ActionItemResult<Delivery<Target>>) -> Self {
        Self::LogicalBatchSettled(input)
    }
}

impl<Part, Item, Target, ReplyRoute>
    EventIngress<EstablishedDelivery<Target>, ActionItemResult<EstablishedDelivery<Target>>>
    for BatcherEvent<Part, Item, Target, ReplyRoute>
where
    Target: Protocol<Addr: EndpointAddress, Msg: Send>,
    <Target::Addr as RecipientAddress>::Established<Target>: Send,
{
    fn ingress(input: ActionItemResult<EstablishedDelivery<Target>>) -> Self {
        Self::EstablishedBatchSettled(input)
    }
}

/// Batcher effects in their declared interpretation order.
///
/// The downstream is observed before the first batch reaches it.
#[doc(hidden)]
#[derive(behavior_macros::Sends)]
pub struct BatcherSends<Observations, LingerTimers, Batches, Outcomes, Lifecycle> {
    pub observations: Observations,
    pub linger_timers: LingerTimers,
    pub batches: Batches,
    pub outcomes: Outcomes,
    pub lifecycle: Lifecycle,
}

type BatcherLanes<A, Batches, Outcomes, Lifecycle> = BatcherSends<
    InterpreterRequests<ObservePeer<A>>,
    SourceActions<ScheduleAfter>,
    Batches,
    Outcomes,
    Lifecycle,
>;

/// Items that will leave together under a token they already own.
///
/// The token is issued with the first item, so an accepted item can always
/// leave.
struct WaitingBatch<Item> {
    token: BatchToken,
    count: NonZeroUsize,
    items: Vec<Item>,
}

impl<Item> WaitingBatch<Item> {
    fn first(token: BatchToken, item: Item) -> Self {
        Self {
            token,
            count: NonZeroUsize::MIN,
            items: vec![item],
        }
    }

    /// Add one item, or return it when the batch already holds `most`.
    fn join(&mut self, item: Item, most: NonZeroUsize) -> Result<(), Item> {
        match self.count.checked_add(1).filter(|count| *count <= most) {
            Some(count) => {
                self.count = count;
                self.items.push(item);
                Ok(())
            }
            None => Err(item),
        }
    }
}

/// A partition is present exactly while it holds items or an in-flight batch.
enum PartitionState<Item> {
    /// Nothing is in flight; the batch waits for its timer or to fill.
    Lingering {
        timer: TimerId,
        batch: WaitingBatch<Item>,
    },
    /// One batch is in flight. Every waiting batch but the last is full.
    InFlight {
        token: BatchToken,
        items: NonZeroUsize,
        waiting: VecDeque<WaitingBatch<Item>>,
    },
}

/// Whether the current downstream incarnation is being observed.
enum DownstreamObservation {
    Unobserved,
    Observed,
}

struct Downstream<Route> {
    route: Route,
    observation: DownstreamObservation,
}

impl<Part, Item, Route> Downstream<Route>
where
    Route: SettledDeliveryRoute<Protocol: Protocol<Msg = Batch<Part, Item>>> + Clone,
{
    fn send<Outcomes, Lifecycle>(
        &mut self,
        partition: Part,
        batch: WaitingBatch<Item>,
        cause: FlushCause,
        sends: &mut BatcherLanes<
            <Route::Protocol as Protocol>::Addr,
            Route::SettledSends,
            Outcomes,
            Lifecycle,
        >,
    ) {
        if let DownstreamObservation::Unobserved = self.observation {
            sends
                .observations
                .send(ObservePeer::new(self.route.address()));
            self.observation = DownstreamObservation::Observed;
        }
        sends
            .batches
            .append(self.route.clone().deliver_settled(Batch {
                partition,
                token: batch.token,
                items: batch.items,
                cause,
            }));
    }
}

/// Timer names of lingering partitions.
///
/// A name is reused as soon as its partition stops lingering, and scheduling
/// replaces the timer of the same name. Outstanding timers are therefore
/// bounded by [`BatchLimits::max_partitions`] even when batches fill first.
struct LingerTimers<Part> {
    lingering: HashMap<TimerId, Part, RandomState>,
    unused: Vec<TimerId>,
    /// `None` once every name is issued.
    next: Option<u64>,
}

impl<Part> LingerTimers<Part> {
    fn claim(&mut self, partition: Part) -> Option<TimerId> {
        let timer = match self.unused.pop() {
            Some(timer) => timer,
            None => {
                let issued = self.next?;
                self.next = issued.checked_add(1);
                TimerId(issued)
            }
        };
        self.lingering.insert(timer, partition);
        Some(timer)
    }

    fn release(&mut self, timer: TimerId) {
        if self.lingering.remove(&timer).is_some() {
            self.unused.push(timer);
        }
    }
}

/// Size-or-time micro-batcher with at most one batch in flight per partition.
///
/// While a batch is in flight, arriving items accumulate; when it completes,
/// up to [`BatchLimits::max_items`] of them leave at once as the next batch.
/// Under low traffic an item leaves immediately as a batch of one, and under a
/// burst batches grow by themselves. [`BatchLimits::linger`] optionally trades
/// a bounded wait for larger batches while a partition is idle.
///
/// A partition preserves arrival order end to end because it never has two
/// batches in flight. Its in-flight batch ends when the downstream sends
/// [`BatcherMessage::Done`] with the batch's token, stops, or refuses the
/// delivery, and each of these lets the waiting items leave. A downstream that
/// stays alive without ever sending `Done` holds the partition; sending it is
/// the downstream's obligation.
///
/// Batching is a derived construction over ordinary sends, timers and peer
/// observation. The bounds and the release rules are Bombay policy.
pub struct Batcher<Part, Item, TargetRoute, ReplyRoute, Lifecycle = Infallible> {
    limits: BatchLimits,
    downstream: Downstream<TargetRoute>,
    provenance: BatcherProvenance,
    partitions: LinkedHashMap<Part, PartitionState<Item>, RandomState>,
    in_flight_tokens: HashMap<BatchToken, Part, RandomState>,
    timers: LingerTimers<Part>,
    /// `None` once every token ordinal is issued.
    next_token: Option<NonZeroU64>,
    lifecycle: Option<Lifecycle>,
    replies: PhantomData<fn() -> ReplyRoute>,
}

impl<Part, Item, TargetRoute, ReplyRoute> Batcher<Part, Item, TargetRoute, ReplyRoute>
where
    Part: Clone + Eq + Hash,
    TargetRoute: SettledDeliveryRoute<Protocol: Protocol<Msg = Batch<Part, Item>>> + Clone,
{
    /// Construct a batcher without partitions that sends batches to `to`.
    ///
    /// # Panics
    ///
    /// Panics only if the process-wide `u64` batcher provenance counter is
    /// exhausted.
    #[must_use]
    pub fn new(limits: BatchLimits, to: TargetRoute) -> Self {
        Self {
            limits,
            downstream: Downstream {
                route: to,
                observation: DownstreamObservation::Unobserved,
            },
            provenance: BatcherProvenance::issue(),
            partitions: LinkedHashMap::default(),
            in_flight_tokens: HashMap::default(),
            timers: LingerTimers {
                lingering: HashMap::default(),
                unused: Vec::new(),
                next: Some(0),
            },
            next_token: Some(NonZeroU64::MIN),
            lifecycle: None,
            replies: PhantomData,
        }
    }

    /// Publish [`BatcherLifecycle`] messages through one typed route.
    ///
    /// Without this choice the batcher has no lifecycle lane and drops the
    /// items of an undeliverable batch.
    #[must_use]
    pub fn publish_lifecycle<Route>(
        self,
        route: Route,
    ) -> Batcher<Part, Item, TargetRoute, ReplyRoute, Route> {
        Batcher {
            limits: self.limits,
            downstream: self.downstream,
            provenance: self.provenance,
            partitions: self.partitions,
            in_flight_tokens: self.in_flight_tokens,
            timers: self.timers,
            next_token: self.next_token,
            lifecycle: Some(route),
            replies: PhantomData,
        }
    }
}

impl<Part, Item, TargetRoute, ReplyRoute, Lifecycle>
    Batcher<Part, Item, TargetRoute, ReplyRoute, Lifecycle>
{
    /// Partitions currently holding items or an in-flight batch.
    #[must_use]
    pub fn partitions(&self) -> usize {
        self.partitions.len()
    }
}

impl<Part, Item, TargetRoute, ReplyRoute, Lifecycle>
    Batcher<Part, Item, TargetRoute, ReplyRoute, Lifecycle>
where
    Part: Clone + Eq + Hash,
    TargetRoute: SettledDeliveryRoute<Protocol: Protocol<Msg = Batch<Part, Item>>> + Clone,
    Lifecycle: LifecycleRoute<BatcherLifecycle<Part, Item>, <TargetRoute::Protocol as Protocol>::Addr>
        + Clone,
{
    fn add<Outcomes>(
        &mut self,
        partition: Part,
        item: Item,
        sends: &mut BatcherLanes<
            <TargetRoute::Protocol as Protocol>::Addr,
            TargetRoute::SettledSends,
            Outcomes,
            Lifecycle::Sends,
        >,
    ) -> BatcherOutcome<Item> {
        match self.partitions.get_mut(&partition) {
            None => self.open(partition, item, sends),
            Some(PartitionState::Lingering { batch, .. }) => {
                if let Err(item) = batch.join(item, self.limits.max_items) {
                    return BatcherOutcome::Rejected {
                        item,
                        reason: BatcherRejection::PartitionFull,
                    };
                }
                if batch.count == self.limits.max_items {
                    self.flush(partition, FlushCause::Full, sends);
                }
                BatcherOutcome::Accepted
            }
            Some(PartitionState::InFlight { waiting, .. }) => {
                if !has_room(waiting, &self.limits) {
                    return BatcherOutcome::Rejected {
                        item,
                        reason: BatcherRejection::PartitionFull,
                    };
                }
                let item = match waiting.back_mut() {
                    Some(last) => match last.join(item, self.limits.max_items) {
                        Ok(()) => return BatcherOutcome::Accepted,
                        Err(item) => item,
                    },
                    None => item,
                };
                let Some(token) = issue_token(self.provenance, &mut self.next_token) else {
                    return BatcherOutcome::Rejected {
                        item,
                        reason: BatcherRejection::TokensExhausted,
                    };
                };
                waiting.push_back(WaitingBatch::first(token, item));
                BatcherOutcome::Accepted
            }
        }
    }

    /// Accept the first item of an absent partition.
    fn open<Outcomes>(
        &mut self,
        partition: Part,
        item: Item,
        sends: &mut BatcherLanes<
            <TargetRoute::Protocol as Protocol>::Addr,
            TargetRoute::SettledSends,
            Outcomes,
            Lifecycle::Sends,
        >,
    ) -> BatcherOutcome<Item> {
        if self.partitions.len() >= self.limits.max_partitions.get() {
            return BatcherOutcome::Rejected {
                item,
                reason: BatcherRejection::TooManyPartitions,
            };
        }
        let Some(token) = issue_token(self.provenance, &mut self.next_token) else {
            return BatcherOutcome::Rejected {
                item,
                reason: BatcherRejection::TokensExhausted,
            };
        };
        let batch = WaitingBatch::first(token, item);
        let cause = if batch.count == self.limits.max_items && self.limits.linger.is_some() {
            FlushCause::Full
        } else {
            FlushCause::Idle
        };
        let wait = self
            .limits
            .linger
            .filter(|_| batch.count < self.limits.max_items)
            .and_then(|linger| Some((linger, self.timers.claim(partition.clone())?)));
        let state = match wait {
            Some((linger, timer)) => {
                sends.linger_timers.send(ScheduleAfter::new(
                    timer,
                    TimerGeneration(token.get()),
                    linger,
                ));
                PartitionState::Lingering { timer, batch }
            }
            None => {
                let state = PartitionState::InFlight {
                    token,
                    items: batch.count,
                    waiting: VecDeque::new(),
                };
                self.in_flight_tokens.insert(token, partition.clone());
                self.downstream.send(partition.clone(), batch, cause, sends);
                state
            }
        };
        self.partitions.insert(partition, state);
        BatcherOutcome::Accepted
    }

    /// Send the batch of a lingering partition.
    fn flush<Outcomes>(
        &mut self,
        partition: Part,
        cause: FlushCause,
        sends: &mut BatcherLanes<
            <TargetRoute::Protocol as Protocol>::Addr,
            TargetRoute::SettledSends,
            Outcomes,
            Lifecycle::Sends,
        >,
    ) {
        let state = match self.partitions.remove(&partition) {
            Some(PartitionState::Lingering { timer, batch }) => {
                self.timers.release(timer);
                let state = PartitionState::InFlight {
                    token: batch.token,
                    items: batch.count,
                    waiting: VecDeque::new(),
                };
                self.in_flight_tokens.insert(batch.token, partition.clone());
                self.downstream.send(partition.clone(), batch, cause, sends);
                state
            }
            Some(state @ PartitionState::InFlight { .. }) => state,
            None => return,
        };
        self.partitions.insert(partition, state);
    }

    /// Send a lingering batch if `timer` still belongs to it.
    fn end_linger<Outcomes>(
        &mut self,
        timer: TimerId,
        generation: TimerGeneration,
        cause: FlushCause,
        sends: &mut BatcherLanes<
            <TargetRoute::Protocol as Protocol>::Addr,
            TargetRoute::SettledSends,
            Outcomes,
            Lifecycle::Sends,
        >,
    ) {
        let Some(partition) = self.timers.lingering.get(&timer) else {
            return;
        };
        match self.partitions.get(partition) {
            Some(PartitionState::Lingering { batch, .. }) if batch.token.get() == generation.0 => {
                self.flush(partition.clone(), cause, sends);
            }
            Some(PartitionState::Lingering { .. } | PartitionState::InFlight { .. }) | None => {}
        }
    }

    /// End the in-flight batch `ended` and send its partition's next batch.
    ///
    /// Return the owning partition and item count of the ended batch, or `None`
    /// when `ended` is not in flight.
    fn release_token<Outcomes>(
        &mut self,
        ended: BatchToken,
        cause: FlushCause,
        sends: &mut BatcherLanes<
            <TargetRoute::Protocol as Protocol>::Addr,
            TargetRoute::SettledSends,
            Outcomes,
            Lifecycle::Sends,
        >,
    ) -> Option<(Part, NonZeroUsize)> {
        let partition = self.in_flight_tokens.remove(&ended)?;
        let Some(PartitionState::InFlight {
            token,
            items,
            waiting,
        }) = self.partitions.get_mut(&partition)
        else {
            return None;
        };
        let released = *items;
        match waiting.pop_front() {
            Some(next) => {
                *token = next.token;
                *items = next.count;
                self.in_flight_tokens.insert(next.token, partition.clone());
                self.downstream.send(partition.clone(), next, cause, sends);
            }
            None => {
                self.partitions.remove(&partition);
            }
        }
        Some((partition, released))
    }

    fn accept_downstream_stop<Outcomes>(
        &mut self,
        sends: &mut BatcherLanes<
            <TargetRoute::Protocol as Protocol>::Addr,
            TargetRoute::SettledSends,
            Outcomes,
            Lifecycle::Sends,
        >,
    ) {
        self.downstream.observation = DownstreamObservation::Unobserved;
        let held: Vec<_> = self
            .partitions
            .values()
            .filter_map(|state| match state {
                PartitionState::InFlight { token, .. } => Some(*token),
                PartitionState::Lingering { .. } => None,
            })
            .collect();
        for token in held {
            if let Some((partition, items)) = self.release_token(token, FlushCause::Released, sends)
            {
                publish(
                    self.lifecycle.as_ref(),
                    || BatcherLifecycle::Abandoned {
                        partition,
                        token,
                        items,
                    },
                    &mut sends.lifecycle,
                );
            }
        }
    }

    fn accept_refused_batch<Outcomes>(
        &mut self,
        batch: Batch<Part, Item>,
        sends: &mut BatcherLanes<
            <TargetRoute::Protocol as Protocol>::Addr,
            TargetRoute::SettledSends,
            Outcomes,
            Lifecycle::Sends,
        >,
    ) {
        // `None` means the downstream's stop already released the partition.
        let _: Option<(Part, NonZeroUsize)> =
            self.release_token(batch.token, FlushCause::Released, sends);
        publish(
            self.lifecycle.as_ref(),
            || BatcherLifecycle::Undelivered { batch },
            &mut sends.lifecycle,
        );
    }
}

fn issue_token(
    provenance: BatcherProvenance,
    next_token: &mut Option<NonZeroU64>,
) -> Option<BatchToken> {
    let ordinal = (*next_token)?;
    *next_token = ordinal.checked_add(1);
    Some(BatchToken {
        provenance,
        ordinal,
    })
}

/// Whether one more item may wait behind the in-flight batch.
fn has_room<Item>(waiting: &VecDeque<WaitingBatch<Item>>, limits: &BatchLimits) -> bool {
    let Some(last) = waiting.back() else {
        return true;
    };
    waiting
        .len()
        .checked_sub(1)
        .and_then(|full| full.checked_mul(limits.max_items.get()))
        .and_then(|items| items.checked_add(last.count.get()))
        .is_some_and(|items| items < limits.max_pending.get())
}

impl<Part, Item, TargetRoute, ReplyRoute, Lifecycle> BehaviorBase
    for Batcher<Part, Item, TargetRoute, ReplyRoute, Lifecycle>
where
    TargetRoute: SettledDeliveryRoute<Protocol: Protocol<Msg = Batch<Part, Item>>>,
{
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Part, Item, TargetRoute, ReplyRoute, Lifecycle> Protocol
    for Batcher<Part, Item, TargetRoute, ReplyRoute, Lifecycle>
where
    TargetRoute: SettledDeliveryRoute<Protocol: Protocol<Msg = Batch<Part, Item>>>,
{
    type Addr = <TargetRoute::Protocol as Protocol>::Addr;
    type Msg = BatcherMessage<Part, Item, ReplyRoute>;
}

impl<Part, Item, A, TargetRoute, ReplyRoute, Lifecycle> Behavior
    for Batcher<Part, Item, TargetRoute, ReplyRoute, Lifecycle>
where
    A: EndpointAddress + Send,
    Part: Clone + Eq + Hash,
    TargetRoute:
        SettledDeliveryRoute<Protocol: Protocol<Addr = A, Msg = Batch<Part, Item>>> + Clone,
    TargetRoute::SettledSends:
        behavior::SendsFor<BatcherEvent<Part, Item, TargetRoute::Protocol, ReplyRoute>>,
    ReplyRoute: ReplySink<BatcherOutcome<Item>>,
    ReplyRoute::Sends:
        behavior::SendsFor<BatcherEvent<Part, Item, TargetRoute::Protocol, ReplyRoute>>,
    Lifecycle: LifecycleRoute<BatcherLifecycle<Part, Item>, A> + Clone,
    Lifecycle::Sends:
        behavior::SendsFor<BatcherEvent<Part, Item, TargetRoute::Protocol, ReplyRoute>>,
{
    type Protocol = Self;
    type Event = BatcherEvent<Part, Item, TargetRoute::Protocol, ReplyRoute>;
    type Sends = BatcherLanes<A, TargetRoute::SettledSends, ReplyRoute::Sends, Lifecycle::Sends>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: behavior::ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let mut sends = Self::Sends::empty();
        match event {
            BatcherEvent::Command(command) => match command.message {
                BatcherMessage::Add {
                    partition,
                    item,
                    reply_to,
                } => {
                    let outcome = self.add(partition, item, &mut sends);
                    sends.outcomes.append(reply_to.settle(outcome));
                }
                BatcherMessage::Done { token } => {
                    if self
                        .release_token(token, FlushCause::Completed, &mut sends)
                        .is_none()
                    {
                        publish(
                            self.lifecycle.as_ref(),
                            || BatcherLifecycle::StaleDone { token },
                            &mut sends.lifecycle,
                        );
                    }
                }
            },
            BatcherEvent::PeerStopped(stopped) => {
                if stopped.peer == self.downstream.route.address() {
                    self.accept_downstream_stop(&mut sends);
                }
            }
            BatcherEvent::LingerElapsed(elapsed) => self.end_linger(
                elapsed.id,
                elapsed.generation,
                FlushCause::Lingered,
                &mut sends,
            ),
            BatcherEvent::LingerScheduled(settled) => match settled {
                SettledItem::Attempted(ItemSettlement::Accepted(_)) => {}
                SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
                    match prerequisite {}
                }
                // Without a timer the batch would wait forever.
                SettledItem::Attempted(
                    ItemSettlement::Rejected { item, .. } | ItemSettlement::Corrupt { item, .. },
                )
                | SettledItem::Unattempted(item) => {
                    self.end_linger(item.id, item.generation, FlushCause::Idle, &mut sends);
                }
            },
            BatcherEvent::LogicalBatchSettled(settled) => match settled {
                SettledItem::Attempted(ItemSettlement::Accepted(())) => {}
                SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
                    match prerequisite {}
                }
                SettledItem::Attempted(ItemSettlement::Rejected { item, reason }) => {
                    match reason {
                        // The observation found nobody either.
                        LogicalDeliveryReason::UnknownAddress => {
                            self.downstream.observation = DownstreamObservation::Unobserved;
                        }
                        LogicalDeliveryReason::ClosedRecipient => {}
                    }
                    self.accept_refused_batch(item.message, &mut sends);
                }
                SettledItem::Attempted(ItemSettlement::Corrupt { item, .. })
                | SettledItem::Unattempted(item) => {
                    self.accept_refused_batch(item.message, &mut sends);
                }
            },
            BatcherEvent::EstablishedBatchSettled(settled) => match settled {
                SettledItem::Attempted(ItemSettlement::Accepted(())) => {}
                SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
                    match prerequisite {}
                }
                SettledItem::Attempted(
                    ItemSettlement::Rejected { item, .. } | ItemSettlement::Corrupt { item, .. },
                )
                | SettledItem::Unattempted(item) => {
                    self.accept_refused_batch(item.message, &mut sends);
                }
            },
        }
        Ok(Actions::send(sends))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime_address::RuntimeAddr;
    use crate::{Activate as _, Active};
    use behavior::{Delivery, MessageProtocol, Recipient};
    use core::cell::Cell;
    use proptest::prelude::*;
    use std::collections::{BTreeMap, HashSet};

    type Work = MessageProtocol<RuntimeAddr, Batch<u8, u32>>;
    type Reply = MessageProtocol<RuntimeAddr, BatcherOutcome<u32>>;
    type Notice = MessageProtocol<RuntimeAddr, BatcherLifecycle<u8, u32>>;
    type Subject = Batcher<u8, u32, Recipient<Work>, Recipient<Reply>, Recipient<Notice>>;

    const DOWNSTREAM: RuntimeAddr = RuntimeAddr(1);
    const LINGER: Duration = Duration::from_millis(5);

    fn some(value: usize) -> NonZeroUsize {
        NonZeroUsize::new(value).expect("test bound is positive")
    }

    fn limits() -> BatchLimits {
        BatchLimits {
            max_items: some(3),
            max_pending: some(6),
            max_partitions: some(4),
            linger: None,
        }
    }

    fn batcher(limits: BatchLimits) -> Active<Subject> {
        Batcher::new(limits, Recipient::global(DOWNSTREAM))
            .publish_lifecycle(Recipient::global(RuntimeAddr(3)))
            .initialize()
            .unwrap_or_else(|never| match never {})
            .behavior
    }

    /// Every effect of one turn, in a comparable form.
    #[derive(Debug, Default, PartialEq, Eq)]
    struct Turn {
        observed: Vec<RuntimeAddr>,
        timers: Vec<ScheduleAfter>,
        batches: Vec<Batch<u8, u32>>,
        outcomes: Vec<BatcherOutcome<u32>>,
        lifecycle: Vec<BatcherLifecycle<u8, u32>>,
    }

    fn turn(subject: &mut Active<Subject>, event: <Subject as Behavior>::Event) -> Turn {
        let actions = subject
            .transition(event)
            .unwrap_or_else(|never| match never {});
        assert!(actions.creates.is_empty());
        assert_eq!(actions.become_, behavior::Step::Continue);
        let sends = actions.sends;
        Turn {
            observed: sends
                .observations
                .into_requests()
                .into_iter()
                .map(|request| request.peer)
                .collect(),
            timers: sends.linger_timers.into_items(),
            batches: sends
                .batches
                .into_items()
                .into_iter()
                .map(|delivery| {
                    assert_eq!(delivery.to.address(), DOWNSTREAM);
                    delivery.message
                })
                .collect(),
            outcomes: sends
                .outcomes
                .into_iter()
                .map(|delivery| delivery.message)
                .collect(),
            lifecycle: sends
                .lifecycle
                .into_iter()
                .map(|delivery| delivery.message)
                .collect(),
        }
    }

    fn command(message: BatcherMessage<u8, u32, Recipient<Reply>>) -> <Subject as Behavior>::Event {
        UserEvent::user(RuntimeAddr(9), message)
    }

    fn add(subject: &mut Active<Subject>, partition: u8, item: u32) -> Turn {
        turn(
            subject,
            command(BatcherMessage::Add {
                partition,
                item,
                reply_to: Recipient::global(RuntimeAddr(2)),
            }),
        )
    }

    fn done(subject: &mut Active<Subject>, _partition: u8, token: BatchToken) -> Turn {
        turn(subject, command(BatcherMessage::Done { token }))
    }

    fn stopped(subject: &mut Active<Subject>, peer: RuntimeAddr) -> Turn {
        turn(
            subject,
            BatcherEvent::PeerStopped(PeerStopped::new(peer, Ok(crate::Exit::Normal))),
        )
    }

    fn token(subject: &Active<Subject>, value: u64) -> BatchToken {
        BatchToken {
            provenance: subject.definition().provenance,
            ordinal: NonZeroU64::new(value).expect("test token is positive"),
        }
    }

    fn batch(
        subject: &Active<Subject>,
        partition: u8,
        issued: u64,
        items: &[u32],
        cause: FlushCause,
    ) -> Batch<u8, u32> {
        Batch {
            partition,
            token: token(subject, issued),
            items: items.to_vec(),
            cause,
        }
    }

    fn accepted() -> Turn {
        Turn {
            outcomes: vec![BatcherOutcome::Accepted],
            ..Turn::default()
        }
    }

    fn rejected(item: u32, reason: BatcherRejection) -> Turn {
        Turn {
            outcomes: vec![BatcherOutcome::Rejected { item, reason }],
            ..Turn::default()
        }
    }

    #[test]
    fn standard_limits_equal_their_declared_numbers() {
        assert_eq!(
            BatchLimits::default(),
            BatchLimits {
                max_items: some(64),
                max_pending: some(1_024),
                max_partitions: some(1_024),
                linger: None,
            }
        );
    }

    #[test]
    fn idle_partition_flushes_batch_of_one_without_linger() {
        let mut subject = batcher(limits());
        let observed = add(&mut subject, 0, 7);
        assert_eq!(
            observed,
            Turn {
                observed: vec![DOWNSTREAM],
                batches: vec![batch(&subject, 0, 1, &[7], FlushCause::Idle)],
                ..accepted()
            }
        );
        let first_token = token(&subject, 1);
        let observed = done(&mut subject, 0, first_token);
        assert_eq!(observed, Turn::default());
        assert_eq!(subject.definition().partitions(), 0);
        let observed = add(&mut subject, 0, 8);
        assert_eq!(
            observed,
            Turn {
                batches: vec![batch(&subject, 0, 2, &[8], FlushCause::Idle)],
                ..accepted()
            }
        );
    }

    #[test]
    fn burst_coalesces_behind_in_flight_batch() {
        let mut subject = batcher(BatchLimits::standard());
        let _: Turn = add(&mut subject, 0, 0);
        for item in 1..=10 {
            let observed = add(&mut subject, 0, item);
            assert_eq!(observed, accepted());
        }
        let first_token = token(&subject, 1);
        let observed = done(&mut subject, 0, first_token);
        assert_eq!(
            observed,
            Turn {
                batches: vec![batch(
                    &subject,
                    0,
                    2,
                    &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
                    FlushCause::Completed
                )],
                ..Turn::default()
            }
        );
    }

    #[test]
    fn full_flushes_at_exactly_max_items() {
        let mut subject = batcher(BatchLimits {
            linger: Some(LINGER),
            ..limits()
        });
        let observed = add(&mut subject, 0, 1);
        assert_eq!(
            observed,
            Turn {
                timers: vec![ScheduleAfter::new(TimerId(0), TimerGeneration(1), LINGER)],
                ..accepted()
            }
        );
        let observed = add(&mut subject, 0, 2);
        assert_eq!(observed, accepted());
        let observed = add(&mut subject, 0, 3);
        assert_eq!(
            observed,
            Turn {
                observed: vec![DOWNSTREAM],
                batches: vec![batch(&subject, 0, 1, &[1, 2, 3], FlushCause::Full)],
                ..accepted()
            }
        );
        for item in 4..=7 {
            let observed = add(&mut subject, 0, item);
            assert_eq!(observed, accepted());
        }
        let first_token = token(&subject, 1);
        let observed = done(&mut subject, 0, first_token).batches;
        assert_eq!(
            observed,
            [batch(&subject, 0, 2, &[4, 5, 6], FlushCause::Completed)]
        );
        let second_token = token(&subject, 2);
        let observed = done(&mut subject, 0, second_token).batches;
        assert_eq!(
            observed,
            [batch(&subject, 0, 3, &[7], FlushCause::Completed)]
        );
    }

    #[test]
    fn single_item_batches_never_linger() {
        let mut subject = batcher(BatchLimits {
            max_items: NonZeroUsize::MIN,
            linger: Some(LINGER),
            ..limits()
        });
        let observed = add(&mut subject, 0, 1);
        assert_eq!(
            observed,
            Turn {
                observed: vec![DOWNSTREAM],
                batches: vec![batch(&subject, 0, 1, &[1], FlushCause::Full)],
                ..accepted()
            }
        );
    }

    #[test]
    fn linger_flushes_on_timer_and_ignores_stale_generation() {
        let mut subject = batcher(BatchLimits {
            linger: Some(LINGER),
            ..limits()
        });
        for item in 1..=3 {
            let _: Turn = add(&mut subject, 0, item);
        }
        let first_token = token(&subject, 1);
        let _: Turn = done(&mut subject, 0, first_token);
        // The name of the first timer is reused under the next generation.
        let observed = add(&mut subject, 0, 4).timers;
        assert_eq!(
            observed,
            [ScheduleAfter::new(TimerId(0), TimerGeneration(2), LINGER)]
        );
        let elapsed = |generation| {
            BatcherEvent::LingerElapsed(TimerElapsed::new(TimerId(0), TimerGeneration(generation)))
        };
        let observed = turn(&mut subject, elapsed(1));
        assert_eq!(observed, Turn::default());
        let observed = add(&mut subject, 0, 5);
        assert_eq!(observed, accepted());
        let observed = turn(&mut subject, elapsed(2));
        assert_eq!(
            observed,
            Turn {
                batches: vec![batch(&subject, 0, 2, &[4, 5], FlushCause::Lingered)],
                ..Turn::default()
            }
        );
        let observed = turn(&mut subject, elapsed(2));
        assert_eq!(observed, Turn::default());
    }

    #[test]
    fn refused_linger_timer_sends_the_batch_immediately() {
        let mut subject = batcher(BatchLimits {
            linger: Some(LINGER),
            ..limits()
        });
        let [request]: [_; 1] = add(&mut subject, 0, 1)
            .timers
            .try_into()
            .expect("one partition lingers");
        let observed = turn(
            &mut subject,
            BatcherEvent::LingerScheduled(SettledItem::Attempted(ItemSettlement::Rejected {
                item: request,
                reason: crate::ScheduleAfterRejection::DeadlineOverflow,
            })),
        );
        assert_eq!(
            observed,
            Turn {
                observed: vec![DOWNSTREAM],
                batches: vec![batch(&subject, 0, 1, &[1], FlushCause::Idle)],
                ..Turn::default()
            }
        );
    }

    #[test]
    fn outstanding_timer_names_stay_bounded_by_partitions() {
        let mut subject = batcher(BatchLimits {
            linger: Some(LINGER),
            ..limits()
        });
        let mut names = HashSet::new();
        for round in 0..1_000_u32 {
            for partition in 0..4 {
                for item in 0..3 {
                    let sent = add(&mut subject, partition, item);
                    names.extend(sent.timers.into_iter().map(|timer| timer.id));
                    for sent in sent.batches {
                        assert_eq!(sent.items.len(), 3, "round {round}");
                        let _: Turn = done(&mut subject, partition, sent.token);
                    }
                }
            }
        }
        assert!(names.len() <= 4, "{} timer names were used", names.len());
    }

    #[test]
    fn partition_full_returns_the_item() {
        let mut subject = batcher(limits());
        let _: Turn = add(&mut subject, 0, 0);
        for item in 1..=6 {
            let observed = add(&mut subject, 0, item);
            assert_eq!(observed, accepted());
        }
        let observed = add(&mut subject, 0, 7);
        assert_eq!(observed, rejected(7, BatcherRejection::PartitionFull));
        let first_token = token(&subject, 1);
        let observed = done(&mut subject, 0, first_token).batches;
        assert_eq!(
            observed,
            [batch(&subject, 0, 2, &[1, 2, 3], FlushCause::Completed)]
        );
        let observed = add(&mut subject, 0, 7);
        assert_eq!(observed, accepted());
    }

    #[test]
    fn partitions_are_independent() {
        let mut subject = batcher(limits());
        for partition in 0..4 {
            let observed = add(&mut subject, partition, 1).batches;
            assert_eq!(
                observed,
                [batch(
                    &subject,
                    partition,
                    u64::from(partition) + 1,
                    &[1],
                    FlushCause::Idle
                )]
            );
        }
        let observed = add(&mut subject, 4, 1);
        assert_eq!(observed, rejected(1, BatcherRejection::TooManyPartitions));
        let observed = add(&mut subject, 2, 2);
        assert_eq!(observed, accepted());
        let second_token = token(&subject, 2);
        let observed = done(&mut subject, 1, second_token);
        assert_eq!(observed, Turn::default());
        assert_eq!(subject.definition().partitions(), 3);
        let observed = add(&mut subject, 4, 1).outcomes;
        assert_eq!(observed, [BatcherOutcome::Accepted]);
        let third_token = token(&subject, 3);
        let observed = done(&mut subject, 2, third_token).batches;
        assert_eq!(
            observed,
            [batch(&subject, 2, 5, &[2], FlushCause::Completed)]
        );
    }

    #[test]
    fn exhausted_tokens_return_the_item_and_strand_nothing() {
        let mut subject = Batcher::new(limits(), Recipient::global(DOWNSTREAM))
            .publish_lifecycle(Recipient::global(RuntimeAddr(3)));
        subject.next_token = Some(NonZeroU64::MAX);
        let mut subject: Active<Subject> = subject
            .initialize()
            .unwrap_or_else(|never| match never {})
            .behavior;
        let observed = add(&mut subject, 0, 1).batches;
        assert_eq!(
            observed,
            [batch(&subject, 0, u64::MAX, &[1], FlushCause::Idle)]
        );
        let observed = add(&mut subject, 0, 2);
        assert_eq!(observed, rejected(2, BatcherRejection::TokensExhausted));
        let observed = add(&mut subject, 1, 3);
        assert_eq!(observed, rejected(3, BatcherRejection::TokensExhausted));
        let max_token = token(&subject, u64::MAX);
        let observed = done(&mut subject, 0, max_token);
        assert_eq!(observed, Turn::default());
        assert_eq!(subject.definition().partitions(), 0);
    }

    #[test]
    fn stale_done_does_not_release_the_next_batch() {
        let mut subject = batcher(limits());
        let _: Turn = add(&mut subject, 0, 1);
        let _: Turn = add(&mut subject, 0, 2);
        let first_token = token(&subject, 1);
        let observed = done(&mut subject, 0, first_token).batches.len();
        assert_eq!(observed, 1);
        let observed = add(&mut subject, 0, 3);
        assert_eq!(observed, accepted());
        for (partition, named) in [(0, 1), (1, 9)] {
            let stale_token = token(&subject, named);
            let observed = done(&mut subject, partition, stale_token);
            assert_eq!(
                observed,
                Turn {
                    lifecycle: vec![BatcherLifecycle::StaleDone { token: stale_token }],
                    ..Turn::default()
                }
            );
        }
        let second_token = token(&subject, 2);
        let observed = done(&mut subject, 0, second_token).batches;
        assert_eq!(
            observed,
            [batch(&subject, 0, 3, &[3], FlushCause::Completed)]
        );
    }

    #[test]
    fn stopped_downstream_releases_every_partition() {
        let mut subject = batcher(limits());
        let _: Turn = add(&mut subject, 0, 1);
        let _: Turn = add(&mut subject, 1, 2);
        for item in 3..=5 {
            let _: Turn = add(&mut subject, 1, item);
        }
        let observed = stopped(&mut subject, RuntimeAddr(8));
        assert_eq!(observed, Turn::default());
        let observed = stopped(&mut subject, DOWNSTREAM);
        assert_eq!(
            observed,
            Turn {
                observed: vec![DOWNSTREAM],
                batches: vec![batch(&subject, 1, 3, &[3, 4, 5], FlushCause::Released)],
                lifecycle: vec![
                    BatcherLifecycle::Abandoned {
                        partition: 0,
                        token: token(&subject, 1),
                        items: some(1)
                    },
                    BatcherLifecycle::Abandoned {
                        partition: 1,
                        token: token(&subject, 2),
                        items: some(1)
                    },
                ],
                ..Turn::default()
            }
        );
        let observed = stopped(&mut subject, DOWNSTREAM);
        assert_eq!(
            observed,
            Turn {
                lifecycle: vec![BatcherLifecycle::Abandoned {
                    partition: 1,
                    token: token(&subject, 3),
                    items: some(3)
                }],
                ..Turn::default()
            }
        );
        for (partition, issued) in [(0, 4), (1, 5)] {
            let observed = add(&mut subject, partition, 9).batches;
            assert_eq!(
                observed,
                [batch(&subject, partition, issued, &[9], FlushCause::Idle)]
            );
        }
    }

    #[test]
    fn refused_batch_is_surfaced_whole() {
        let settlements: [fn(Batch<u8, u32>) -> LogicalBatchSettlement<Work>; 3] = [
            |batch| {
                SettledItem::Attempted(ItemSettlement::Rejected {
                    item: Delivery::new(Recipient::global(DOWNSTREAM), batch),
                    reason: LogicalDeliveryReason::ClosedRecipient,
                })
            },
            |batch| {
                SettledItem::Attempted(ItemSettlement::Corrupt {
                    item: Delivery::new(Recipient::global(DOWNSTREAM), batch),
                    fault: behavior::InterpreterFault::CorruptTraversal,
                })
            },
            |batch| SettledItem::Unattempted(Delivery::new(Recipient::global(DOWNSTREAM), batch)),
        ];
        for settle in settlements {
            let mut subject = batcher(limits());
            let _: Turn = add(&mut subject, 0, 1);
            for item in 2..=4 {
                let _: Turn = add(&mut subject, 0, item);
            }
            let refused = batch(&subject, 0, 1, &[1], FlushCause::Idle);
            let next = batch(&subject, 0, 2, &[2, 3, 4], FlushCause::Released);
            let observed = turn(
                &mut subject,
                BatcherEvent::LogicalBatchSettled(settle(refused.clone())),
            );
            assert_eq!(
                observed,
                Turn {
                    batches: vec![next.clone()],
                    lifecycle: vec![BatcherLifecycle::Undelivered { batch: refused }],
                    ..Turn::default()
                }
            );
            let observed = turn(
                &mut subject,
                BatcherEvent::LogicalBatchSettled(settle(next.clone())),
            );
            assert_eq!(
                observed,
                Turn {
                    lifecycle: vec![BatcherLifecycle::Undelivered { batch: next }],
                    ..Turn::default()
                }
            );
            assert_eq!(subject.definition().partitions(), 0);
        }
    }

    #[test]
    fn unknown_downstream_is_observed_again_with_the_next_batch() {
        let mut subject = batcher(limits());
        let [refused]: [_; 1] = add(&mut subject, 0, 1)
            .batches
            .try_into()
            .expect("one item leaves");
        let _: Turn = turn(
            &mut subject,
            BatcherEvent::LogicalBatchSettled(SettledItem::Attempted(ItemSettlement::Rejected {
                item: Delivery::new(Recipient::global(DOWNSTREAM), refused),
                reason: LogicalDeliveryReason::UnknownAddress,
            })),
        );
        let observed = add(&mut subject, 0, 2).observed;
        assert_eq!(observed, [DOWNSTREAM]);
    }

    #[test]
    fn refusal_after_a_stop_releases_no_later_batch() {
        let mut subject = batcher(limits());
        let [refused]: [_; 1] = add(&mut subject, 0, 1)
            .batches
            .try_into()
            .expect("one item leaves");
        let _: Turn = add(&mut subject, 0, 2);
        let observed = stopped(&mut subject, DOWNSTREAM).batches.len();
        assert_eq!(observed, 1);
        let observed = add(&mut subject, 0, 3);
        assert_eq!(observed, accepted());
        let observed = turn(
            &mut subject,
            BatcherEvent::LogicalBatchSettled(SettledItem::Unattempted(Delivery::new(
                Recipient::global(DOWNSTREAM),
                refused.clone(),
            ))),
        );
        assert_eq!(
            observed,
            Turn {
                lifecycle: vec![BatcherLifecycle::Undelivered { batch: refused }],
                ..Turn::default()
            }
        );
    }

    #[derive(Clone, Copy, Debug)]
    enum Input {
        Add(u8),
        Done(u8),
        StaleDone(u8),
        Elapse,
        Refuse(u8),
        Stop,
    }

    fn input() -> impl Strategy<Value = Input> {
        prop_oneof![
            8 => (0_u8..4).prop_map(Input::Add),
            4 => (0_u8..4).prop_map(Input::Done),
            1 => (0_u8..4).prop_map(Input::StaleDone),
            1 => Just(Input::Elapse),
            1 => (0_u8..4).prop_map(Input::Refuse),
            1 => Just(Input::Stop),
        ]
    }

    /// Accepted items per partition, and those the downstream was sent.
    #[derive(Default)]
    struct Ledger {
        accepted: BTreeMap<u8, Vec<u32>>,
        sent: BTreeMap<u8, Vec<u32>>,
        flight: BTreeMap<u8, Batch<u8, u32>>,
        ended: BTreeMap<u8, BatchToken>,
        timers: Vec<ScheduleAfter>,
        tokens: HashSet<BatchToken>,
    }

    impl Ledger {
        fn record(&mut self, turn: Turn, limits: &BatchLimits) -> Result<(), TestCaseError> {
            self.timers.extend(turn.timers);
            for batch in turn.batches {
                prop_assert!(!batch.items.is_empty());
                prop_assert!(batch.items.len() <= limits.max_items.get());
                let observed = self.tokens.insert(batch.token);
                prop_assert!(observed, "a token was reused");
                self.sent
                    .entry(batch.partition)
                    .or_default()
                    .extend(&batch.items);
                let observed = self.flight.insert(batch.partition, batch).is_none();
                prop_assert!(observed, "a partition has two batches in flight");
            }
            Ok(())
        }
    }

    fn replay(limits: BatchLimits, inputs: &[Input]) -> Result<(), TestCaseError> {
        let mut subject = batcher(limits);
        let mut ledger = Ledger::default();
        let next = Cell::new(0_u32);
        for input in inputs {
            let effects = match *input {
                Input::Add(partition) => {
                    let item = next.replace(next.get() + 1);
                    let effects = add(&mut subject, partition, item);
                    match effects.outcomes.as_slice() {
                        [BatcherOutcome::Accepted] => {
                            ledger.accepted.entry(partition).or_default().push(item);
                        }
                        [BatcherOutcome::Rejected { item: returned, .. }] => {
                            prop_assert_eq!(*returned, item);
                        }
                        outcomes => prop_assert!(false, "one add had {outcomes:?}"),
                    }
                    effects
                }
                Input::Done(partition) => {
                    let Some(finished) = ledger.flight.remove(&partition) else {
                        continue;
                    };
                    ledger.ended.insert(partition, finished.token);
                    done(&mut subject, partition, finished.token)
                }
                Input::StaleDone(partition) => {
                    let Some(ended) = ledger.ended.get(&partition).copied() else {
                        continue;
                    };
                    let effects = done(&mut subject, partition, ended);
                    prop_assert_eq!(
                        &effects,
                        &Turn {
                            lifecycle: vec![BatcherLifecycle::StaleDone { token: ended }],
                            ..Turn::default()
                        }
                    );
                    effects
                }
                Input::Elapse => {
                    let Some(timer) = ledger.timers.pop() else {
                        continue;
                    };
                    turn(
                        &mut subject,
                        BatcherEvent::LingerElapsed(TimerElapsed::new(timer.id, timer.generation)),
                    )
                }
                Input::Refuse(partition) => {
                    let Some(refused) = ledger.flight.remove(&partition) else {
                        continue;
                    };
                    ledger.ended.insert(partition, refused.token);
                    let effects = turn(
                        &mut subject,
                        BatcherEvent::LogicalBatchSettled(SettledItem::Unattempted(Delivery::new(
                            Recipient::global(DOWNSTREAM),
                            refused.clone(),
                        ))),
                    );
                    prop_assert_eq!(
                        &effects.lifecycle,
                        &vec![BatcherLifecycle::Undelivered { batch: refused }]
                    );
                    effects
                }
                Input::Stop => {
                    let held = std::mem::take(&mut ledger.flight);
                    ledger
                        .ended
                        .extend(held.iter().map(|(part, batch)| (*part, batch.token)));
                    let effects = stopped(&mut subject, DOWNSTREAM);
                    prop_assert_eq!(effects.lifecycle.len(), held.len());
                    effects
                }
            };
            ledger.record(effects, &limits)?;
            for (partition, sent) in &ledger.sent {
                prop_assert!(ledger.accepted[partition].starts_with(sent));
            }
        }
        // Finish every batch and every timer: nothing may remain.
        while !ledger.flight.is_empty() || !ledger.timers.is_empty() {
            for timer in std::mem::take(&mut ledger.timers) {
                let effects = turn(
                    &mut subject,
                    BatcherEvent::LingerElapsed(TimerElapsed::new(timer.id, timer.generation)),
                );
                ledger.record(effects, &limits)?;
            }
            for (partition, finished) in std::mem::take(&mut ledger.flight) {
                let effects = done(&mut subject, partition, finished.token);
                ledger.record(effects, &limits)?;
            }
        }
        prop_assert_eq!(&ledger.sent, &ledger.accepted);
        prop_assert_eq!(subject.definition().partitions(), 0);
        Ok(())
    }

    proptest! {
        #[test]
        fn prop_no_item_lost_or_duplicated_or_reordered_within_partition(
            max_items in 1_usize..5,
            max_pending in 1_usize..9,
            max_partitions in 1_usize..5,
            linger in proptest::option::of(Just(LINGER)),
            inputs in proptest::collection::vec(input(), 0..200),
        ) {
            replay(
                BatchLimits {
                    max_items: some(max_items),
                    max_pending: some(max_pending),
                    max_partitions: some(max_partitions),
                    linger,
                },
                &inputs,
            )?;
        }

        #[test]
        fn tokens_are_never_reused(
            partitions in proptest::collection::vec(0_u8..4, 1..300),
        ) {
            let mut subject = batcher(limits());
            let mut issued = HashSet::new();
            for partition in partitions {
                for sent in add(&mut subject, partition, 0).batches {
                    let observed = issued.insert(sent.token);
                    prop_assert!(observed);
                    for sent in done(&mut subject, partition, sent.token).batches {
                        let observed = issued.insert(sent.token);
                        prop_assert!(observed);
                    }
                }
            }
        }
    }

    #[test]
    fn exhausted_linger_timers_flush_incomplete_opening_batch_as_idle() {
        let mut raw: Subject = Batcher::new(
            BatchLimits {
                max_items: some(3),
                max_pending: some(6),
                max_partitions: some(4),
                linger: Some(LINGER),
            },
            Recipient::global(DOWNSTREAM),
        )
        .publish_lifecycle(Recipient::global(RuntimeAddr(3)));
        raw.timers.next = None;

        let mut subject = raw
            .initialize()
            .unwrap_or_else(|never| match never {})
            .behavior;
        let first = add(&mut subject, 1, 42);
        assert!(first.timers.is_empty());
        assert_eq!(
            first.batches,
            vec![batch(&subject, 1, 1, &[42], FlushCause::Idle)]
        );
    }

    #[test]
    fn batch_token_debug_formats_ordinal_without_leaking_provenance() {
        let subject = batcher(limits());
        let first = token(&subject, 7);
        assert_eq!(format!("{first:?}"), "BatchToken { ordinal: 7, .. }");
    }
}
