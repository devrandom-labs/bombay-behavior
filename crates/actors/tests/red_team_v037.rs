//! Cycle A Loop 1 Clean-Room Red-Team Adversarial Verification Suite for
//! `bombay-behavior` & `bombay-behavior-actors` v0.37.0.
//!
//! Zero-shared-code `BTreeMap`/`VecDeque` reference models and adversarial
//! boundary attacks covering:
//! 1. `discovery::PubSub`
//! 2. `pool` (`KeyedPool` `EvictIdleLru`, `FifoPool`/`KeyedPool` `DwellExceeded`,
//!    Nagle `FairQueue`, `FailOnInterruption` + `Assignment::take_payload` +
//!    `KeyedCommand::into_payload` with non-`Clone` payloads)
//! 3. `routing::Batcher`
//! 4. `routing::RateLimiter`
//! 5. `Stash` & `UnlimitedStash` (`StashRoute::{Stash, Deliver, Release}`)

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use behavior::{
    ActionItem, ActionItemResult, Actions, ActiveTurn, Address, Behavior, BehaviorActed,
    BehaviorBase, ChildCreationOutcome, ChildHead, ChildReport, CommittedChild, CreationSettlement,
    Creations, CreationsSettled, Delivery, EndpointAddress, EstablishedActor, EstablishedRecipient,
    EventLayer, ExactDeliveryReason, Interpretation, InterpretationProgress, InterpreterRequests,
    ItemSettlement, LogicalDeliveryReason, MessageProtocol, Never, NoBirths, OfferOutcome,
    OfferRejection, Offers, OffersSettled, Protocol, Recipient, ReplyRoute, ReportToParent,
    SettledItem, Step, Stopped, User,
};
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::queue::{
    AdmissionRejection, AssignedReturnReason, Config as FifoConfig, FifoCancelReply, FifoCommand,
    FifoEvent, FifoOutcome, FifoOutcomeKind, QueuedReturnReason, new as fifo_new,
};
use behavior_actors::pool::router::{
    BindingCapacity, BindingExpectation, BindingGeneration, BindingReply, BindingRequestId,
    Config as KeyedConfig, KeyRetentionPolicy, KeyedAdmissionRejection, KeyedAssignedReturnReason,
    KeyedCommand, KeyedEvent, KeyedOutcome, KeyedPool, KeyedQueuedReturnReason, new as keyed_new,
};
use behavior_actors::pool::{
    Admission, AssignWorker, Assignment, BacklogCapacity, Completion, CustomerDelivery,
    FailOnInterruption, FlowId, InterruptionPolicy, JobId, PoolFailureReaction, PoolLifecycle,
    PoolLifecycleEvent, PoolRecovery, QueueDwell, RecoveryPolicy, RetryOnInterruption,
    SubmissionId, ZeroDwell,
};
use behavior_actors::worker::{
    ImmediateStartup, OrderedRoles, PrepareWorkers, RestartLimit, RestartRelease, StartupLimit,
    StartupPlan, WorkerInitializationOutcome, WorkerPreparation, WorkerSource, WorkerSubmission,
};
use behavior_actors::{
    Activate, Active, Batch, BatchLimits, BatchToken, Batcher, BatcherEvent, BatcherLifecycle,
    BatcherMessage, BatcherOutcome, BatcherRejection, ChildStopped, Crash, EstablishedObservation,
    EstablishedShutdownResolved, Exit, FlushCause, ObservationAuthority, ObservePeer,
    OfferedPublication, PeerStopped, PruneReason, PubSub, PubSubEvent, PubSubLifecycle,
    PubSubLimit, PubSubLimits, PubSubMessage, PubSubOutcome, Publication, RateLimiter,
    RateLimiterConfigError, RateLimiterMessage, RateLimiterOutcome, RatePolicy, ReplyDelivery,
    ScheduleAfterRejection, ShutdownId, ShutdownRejection, SlowSubscriber, Stash, StashRoute,
    StashStatus, StopOnShutdown, TimerElapsed, TimerGeneration, TimerId, TimerScheduled,
    UnlimitedStash, UnwatchPeer,
};
use proptest::prelude::*;
use proptest::test_runner::Config as ProptestConfig;

fn red_proptest_config() -> ProptestConfig {
    ProptestConfig {
        failure_persistence: None,
        ..ProptestConfig::with_cases(256)
    }
}

// ============================================================================
// Shared Clean-Room Address, Endpoint, and Affine Payload Fixtures
// ============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct SimAddr(u64);

impl Address for SimAddr {
    type Nonce = u64;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct SimEndpoint {
    addr: SimAddr,
    epoch: u64,
}

#[derive(Debug, PartialEq, Eq)]
struct SimInstalled<B> {
    endpoint: SimEndpoint,
    _marker: PhantomData<fn() -> B>,
}

impl<B> Clone for SimInstalled<B> {
    fn clone(&self) -> Self {
        Self {
            endpoint: self.endpoint,
            _marker: PhantomData,
        }
    }
}

impl EndpointAddress for SimAddr {
    type Established<P>
        = SimEndpoint
    where
        P: Protocol<Addr = Self>;
    type Installed<B>
        = SimInstalled<B>
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>;

    fn recipient<B>(installed: &Self::Installed<B>) -> SimEndpoint
    where
        B: Behavior<Protocol: Protocol<Addr = Self>>,
    {
        installed.endpoint
    }

    fn address<P>(endpoint: &SimEndpoint) -> Self
    where
        P: Protocol<Addr = Self>,
    {
        endpoint.addr
    }
}

/// Strictly non-`Clone` owned payload used to verify zero-copy custody and
/// `FailOnInterruption` / `Assignment::take_payload` / `KeyedCommand::into_payload` /
/// `RateLimiter` / `Stash` affine ownership.
#[derive(Debug, PartialEq, Eq)]
struct AffineJob {
    id: u64,
    label: String,
}

impl AffineJob {
    fn new(id: u64, label: &str) -> Self {
        Self {
            id,
            label: label.to_owned(),
        }
    }
}

fn logical_recipient<M>(id: u64) -> Recipient<MessageProtocol<SimAddr, M>> {
    Recipient::global(SimAddr(id))
}

fn exact_recipient<M>(id: u64, epoch: u64) -> EstablishedRecipient<MessageProtocol<SimAddr, M>> {
    EstablishedRecipient::issued(SimEndpoint {
        addr: SimAddr(id),
        epoch,
    })
}

// ============================================================================
// SUBSYSTEM 1: discovery::PubSub
// ============================================================================

type SubProto = MessageProtocol<SimAddr, Publication<u16, u32>>;
type HubOutcomeProto = MessageProtocol<SimAddr, PubSubOutcome<u16, u32>>;
type HubLifecycleProto = MessageProtocol<SimAddr, PubSubLifecycle<u16, SimAddr>>;
type TestPubSub = PubSub<u16, SubProto, Recipient<HubOutcomeProto>, Recipient<HubLifecycleProto>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OfferDisposition {
    Admit,
    Full,
    Closed,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ModelRouteKind {
    Logical,
    Established(u64),
}

#[derive(Clone, Debug)]
enum PubSubOp {
    SubscribeLogical {
        topic: u16,
        sub: u64,
    },
    SubscribeExact {
        topic: u16,
        sub: u64,
        epoch: u64,
    },
    Unsubscribe {
        topic: u16,
        sub: u64,
    },
    Publish {
        topic: u16,
        value: u32,
    },
    SettleOffer {
        pick_newest: bool,
        dispositions: Vec<OfferDisposition>,
    },
    PeerStopped {
        sub: u64,
    },
    ExactStopped {
        sub: u64,
    },
}

#[derive(Clone, Debug)]
struct ModelSubEntry {
    addr: SimAddr,
    route_kind: ModelRouteKind,
    subscribed_at_pub_id: u64,
    next_ordinal: u64,
    consecutive_full: u32,
}

struct PubSubReferenceModel {
    limits: PubSubLimits,
    topic_order: Vec<u16>,
    topics: BTreeMap<u16, Vec<ModelSubEntry>>,
    logical_watch_count: BTreeMap<SimAddr, usize>,
    next_pub_id: u64,
}

impl PubSubReferenceModel {
    fn new(limits: PubSubLimits) -> Self {
        Self {
            limits,
            topic_order: Vec::new(),
            topics: BTreeMap::new(),
            logical_watch_count: BTreeMap::new(),
            next_pub_id: 1,
        }
    }

    fn live_topics(&self) -> Vec<u16> {
        self.topic_order.clone()
    }

    fn live_subscribers(&self, topic: u16) -> Vec<SimAddr> {
        self.topics
            .get(&topic)
            .map(|v| v.iter().map(|s| s.addr).collect())
            .unwrap_or_default()
    }

    fn remove_empty_topic(&mut self, topic: u16) {
        if self.topics.get(&topic).is_some_and(Vec::is_empty) {
            self.topics.remove(&topic);
            self.topic_order.retain(|t| *t != topic);
        }
    }

    fn subscribe(
        &mut self,
        topic: u16,
        addr: SimAddr,
        route_kind: ModelRouteKind,
    ) -> (PubSubOutcome<u16, u32>, bool) {
        if let Some(subs) = self.topics.get(&topic) {
            if subs.iter().any(|s| s.addr == addr) {
                return (PubSubOutcome::AlreadySubscribed { topic }, false);
            }
            if subs.len() >= self.limits.subscribers_per_topic.get() {
                return (
                    PubSubOutcome::SubscriptionRefused {
                        topic,
                        limit: PubSubLimit::SubscribersPerTopic,
                    },
                    false,
                );
            }
        } else if self.topics.len() >= self.limits.topics.get() {
            return (
                PubSubOutcome::SubscriptionRefused {
                    topic,
                    limit: PubSubLimit::Topics,
                },
                false,
            );
        }

        if !self.topics.contains_key(&topic) {
            self.topic_order.push(topic);
            self.topics.insert(topic, Vec::new());
        }
        let since_pub = self.next_pub_id;
        self.topics.get_mut(&topic).unwrap().push(ModelSubEntry {
            addr,
            route_kind,
            subscribed_at_pub_id: since_pub,
            next_ordinal: 1,
            consecutive_full: 0,
        });

        let mut expect_logical_observe = false;
        if route_kind == ModelRouteKind::Logical {
            let count = self.logical_watch_count.entry(addr).or_insert(0);
            if *count == 0 {
                expect_logical_observe = true;
            }
            *count += 1;
        }
        (PubSubOutcome::Subscribed { topic }, expect_logical_observe)
    }

    fn unsubscribe(&mut self, topic: u16, addr: SimAddr) -> (PubSubOutcome<u16, u32>, bool) {
        let mut expect_logical_unwatch = false;
        if let Some(subs) = self.topics.get_mut(&topic) {
            if let Some(pos) = subs.iter().position(|s| s.addr == addr) {
                let removed = subs.remove(pos);
                if removed.route_kind == ModelRouteKind::Logical {
                    if let Some(c) = self.logical_watch_count.get_mut(&addr) {
                        *c -= 1;
                        if *c == 0 {
                            self.logical_watch_count.remove(&addr);
                            expect_logical_unwatch = true;
                        }
                    }
                }
                self.remove_empty_topic(topic);
                return (
                    PubSubOutcome::Unsubscribed { topic },
                    expect_logical_unwatch,
                );
            }
        }
        (PubSubOutcome::NotSubscribed { topic }, false)
    }

    fn publish(
        &mut self,
        topic: u16,
        value: u32,
    ) -> (
        PubSubOutcome<u16, u32>,
        Option<(u64, Vec<Publication<u16, u32>>, Vec<SimAddr>)>,
    ) {
        let Some(subs) = self.topics.get_mut(&topic) else {
            return (PubSubOutcome::NoSubscribers { topic, value }, None);
        };
        let _count = NonZeroUsize::new(subs.len()).expect("live topic is non-empty");
        let pub_id = self.next_pub_id;
        self.next_pub_id += 1;

        let mut pubs = Vec::with_capacity(subs.len());
        let mut addrs = Vec::with_capacity(subs.len());
        for s in subs.iter_mut() {
            let ord = NonZeroU64::new(s.next_ordinal).unwrap();
            s.next_ordinal += 1;
            pubs.push(Publication {
                topic,
                ordinal: ord,
                value,
            });
            addrs.push(s.addr);
        }

        // We can't construct PublicationId directly (private constructor); track numeric u64.
        (
            PubSubOutcome::NoSubscribers { topic, value: 0 }, // placeholder; caller verifies Offered fields
            Some((pub_id, pubs, addrs)),
        )
    }

    fn prune_route(
        &mut self,
        addr: SimAddr,
        route_kind: ModelRouteKind,
        reason: PruneReason,
    ) -> Vec<PubSubLifecycle<u16, SimAddr>> {
        let mut found = false;
        let topics_snapshot = self.topic_order.clone();
        for t in topics_snapshot {
            if let Some(subs) = self.topics.get_mut(&t) {
                if let Some(pos) = subs
                    .iter()
                    .position(|s| s.addr == addr && s.route_kind == route_kind)
                {
                    let removed = subs.remove(pos);
                    found = true;
                    if removed.route_kind == ModelRouteKind::Logical {
                        if let Some(c) = self.logical_watch_count.get_mut(&addr) {
                            *c = c.saturating_sub(1);
                            if *c == 0 {
                                self.logical_watch_count.remove(&addr);
                            }
                        }
                    }
                }
            }
            self.remove_empty_topic(t);
        }
        if found {
            vec![PubSubLifecycle::Pruned {
                subscriber: addr,
                reason,
            }]
        } else {
            Vec::new()
        }
    }

    fn prune_all_at_address(
        &mut self,
        addr: SimAddr,
        reason: PruneReason,
    ) -> Vec<PubSubLifecycle<u16, SimAddr>> {
        let mut found = false;
        let topics_snapshot = self.topic_order.clone();
        for t in topics_snapshot {
            if let Some(subs) = self.topics.get_mut(&t) {
                if let Some(pos) = subs.iter().position(|s| s.addr == addr) {
                    let removed = subs.remove(pos);
                    found = true;
                    if removed.route_kind == ModelRouteKind::Logical {
                        if let Some(c) = self.logical_watch_count.get_mut(&addr) {
                            *c = c.saturating_sub(1);
                            if *c == 0 {
                                self.logical_watch_count.remove(&addr);
                            }
                        }
                    }
                }
            }
            self.remove_empty_topic(t);
        }
        if found {
            vec![PubSubLifecycle::Pruned {
                subscriber: addr,
                reason,
            }]
        } else {
            Vec::new()
        }
    }

    fn apply_offer_settlement(
        &mut self,
        tag: &OfferedPublication<u16>,
        outcomes: &[(SimAddr, Result<(), OfferRejection>)],
    ) -> Vec<PubSubLifecycle<u16, SimAddr>> {
        let mut lifecycle = Vec::new();
        for &(addr, res) in outcomes {
            match res {
                Ok(()) => {
                    if let Some(subs) = self.topics.get_mut(&tag.topic) {
                        if let Some(sub) = subs.iter_mut().find(|s| s.addr == addr) {
                            if tag.publication.get() >= sub.subscribed_at_pub_id {
                                sub.consecutive_full = 0;
                            }
                        }
                    }
                }
                Err(OfferRejection::RecipientFull) => {
                    if let SlowSubscriber::EvictAfter(limit) = self.limits.slow_subscriber {
                        let mut should_evict = false;
                        if let Some(subs) = self.topics.get_mut(&tag.topic) {
                            if let Some(sub) = subs.iter_mut().find(|s| s.addr == addr) {
                                if tag.publication.get() >= sub.subscribed_at_pub_id {
                                    sub.consecutive_full += 1;
                                    if sub.consecutive_full >= limit.get() {
                                        should_evict = true;
                                    }
                                }
                            }
                        }
                        if should_evict {
                            if let Some(subs) = self.topics.get_mut(&tag.topic) {
                                if let Some(pos) = subs.iter().position(|s| s.addr == addr) {
                                    let removed = subs.remove(pos);
                                    if removed.route_kind == ModelRouteKind::Logical {
                                        if let Some(c) = self.logical_watch_count.get_mut(&addr) {
                                            *c = c.saturating_sub(1);
                                            if *c == 0 {
                                                self.logical_watch_count.remove(&addr);
                                            }
                                        }
                                    }
                                    lifecycle.push(PubSubLifecycle::Evicted {
                                        topic: tag.topic,
                                        subscriber: addr,
                                        publication: tag.publication,
                                        consecutive_refusals: limit,
                                    });
                                }
                            }
                            self.remove_empty_topic(tag.topic);
                        }
                    }
                }
                Err(OfferRejection::ClosedRecipient) => {
                    let is_current = self
                        .topics
                        .get(&tag.topic)
                        .and_then(|subs| subs.iter().find(|s| s.addr == addr))
                        .is_some_and(|s| tag.publication.get() >= s.subscribed_at_pub_id);
                    if is_current {
                        lifecycle
                            .extend(self.prune_all_at_address(addr, PruneReason::ClosedRecipient));
                    }
                }
                Err(OfferRejection::UnknownAddress) => {
                    let is_current = self
                        .topics
                        .get(&tag.topic)
                        .and_then(|subs| subs.iter().find(|s| s.addr == addr))
                        .is_some_and(|s| tag.publication.get() >= s.subscribed_at_pub_id);
                    if is_current {
                        lifecycle
                            .extend(self.prune_all_at_address(addr, PruneReason::UnknownAddress));
                    }
                }
            }
        }
        lifecycle
    }
}

fn pubsub_strategy() -> impl Strategy<Value = (PubSubLimits, Vec<PubSubOp>)> {
    let limits_strat = (
        1usize..=4,
        1usize..=4,
        prop_oneof![
            Just(SlowSubscriber::Skip),
            Just(SlowSubscriber::EvictAfter(NonZeroU32::new(1).unwrap())),
            Just(SlowSubscriber::EvictAfter(NonZeroU32::new(2).unwrap())),
            Just(SlowSubscriber::EvictAfter(NonZeroU32::new(3).unwrap())),
        ],
    )
        .prop_map(|(t, s, slow)| PubSubLimits {
            topics: NonZeroUsize::new(t).unwrap(),
            subscribers_per_topic: NonZeroUsize::new(s).unwrap(),
            slow_subscriber: slow,
        });

    let disp_strat = prop_oneof![
        4 => Just(OfferDisposition::Admit),
        4 => Just(OfferDisposition::Full),
        1 => Just(OfferDisposition::Closed),
        1 => Just(OfferDisposition::Unknown),
    ];

    let op_strat = prop_oneof![
        3 => (0u16..6, 1u64..7).prop_map(|(topic, sub)| PubSubOp::SubscribeLogical { topic, sub }),
        2 => (0u16..6, 1u64..7, 1u64..4).prop_map(|(topic, sub, epoch)| PubSubOp::SubscribeExact { topic, sub, epoch }),
        2 => (0u16..6, 1u64..7).prop_map(|(topic, sub)| PubSubOp::Unsubscribe { topic, sub }),
        4 => (0u16..6, 0u32..1000).prop_map(|(topic, value)| PubSubOp::Publish { topic, value }),
        4 => (any::<bool>(), prop::collection::vec(disp_strat, 1..=6))
            .prop_map(|(pick_newest, dispositions)| PubSubOp::SettleOffer { pick_newest, dispositions }),
        1 => (1u64..7).prop_map(|sub| PubSubOp::PeerStopped { sub }),
        1 => (1u64..7).prop_map(|sub| PubSubOp::ExactStopped { sub }),
    ];

    (limits_strat, prop::collection::vec(op_strat, 40..=75))
}

fn settle_pubsub_offers(
    offers: Offers<SubProto, OfferedPublication<u16>>,
    dispositions: &[OfferDisposition],
) -> (
    PubSubEvent<u16, u32, SubProto, Recipient<HubOutcomeProto>>,
    OfferedPublication<u16>,
    Vec<(SimAddr, Result<(), OfferRejection>)>,
) {
    let tag = offers.tag.clone();
    let mut outcomes = Vec::with_capacity(offers.offers.len());
    let mut pairs = Vec::with_capacity(offers.offers.len());
    for (idx, offer) in offers.offers.into_iter().enumerate() {
        let addr = offer.to.address();
        let disp = dispositions
            .get(idx)
            .copied()
            .unwrap_or(OfferDisposition::Admit);
        let res = match disp {
            OfferDisposition::Admit => Ok(()),
            OfferDisposition::Full => Err(OfferRejection::RecipientFull),
            OfferDisposition::Closed => Err(OfferRejection::ClosedRecipient),
            OfferDisposition::Unknown => match offer.to {
                // UnknownAddress is documented as never reported for ReplyRoute::Established
                ReplyRoute::Established(_) => Err(OfferRejection::ClosedRecipient),
                ReplyRoute::Logical(_) => Err(OfferRejection::UnknownAddress),
            },
        };
        outcomes.push(OfferOutcome {
            to: addr,
            result: res,
        });
        pairs.push((addr, res));
    }
    let settled = OffersSettled {
        tag: offers.tag,
        outcomes,
    };
    let event =
        PubSubEvent::OffersSettled(SettledItem::Attempted(ItemSettlement::Accepted(settled)));
    (event, tag, pairs)
}

proptest! {
    #![proptest_config(red_proptest_config())]

    #[test]
    fn pubsub_reference_model_proptest((limits, ops) in pubsub_strategy()) {
        let lifecycle_dest = logical_recipient::<PubSubLifecycle<u16, SimAddr>>(999);
        let reply_dest = logical_recipient::<PubSubOutcome<u16, u32>>(888);
        let hub_def: TestPubSub = PubSub::new(limits).publish_lifecycle(lifecycle_dest);
        let init = hub_def.initialize().expect("PubSub init is infallible");
        prop_assert!(init.actions.sends.outcomes.is_empty());
        prop_assert!(init.actions.sends.publications.is_empty());
        prop_assert!(init.actions.sends.lifecycle.is_empty());
        let mut hub = init.behavior;

        let mut model = PubSubReferenceModel::new(limits);
        let mut pending_offers: VecDeque<Offers<SubProto, OfferedPublication<u16>>> = VecDeque::new();
        let mut exact_rels: BTreeMap<SimAddr, Vec<(u64, behavior_actors::ObservationRelationship<SubProto>)>> =
            BTreeMap::new();
        let now = Instant::now();

        for op in ops {
            match op {
                PubSubOp::SubscribeLogical { topic, sub } => {
                    let addr = SimAddr(sub);
                    let route = ReplyRoute::logical(Recipient::<SubProto>::global(addr));
                    let acted = hub
                        .receive(
                            SimAddr(100),
                            PubSubMessage::Subscribe {
                                topic,
                                subscriber: route,
                                reply_to: reply_dest,
                            },
                        )
                        .expect("infallible");

                    let (expected_outcome, _expect_obs) =
                        model.subscribe(topic, addr, ModelRouteKind::Logical);
                    prop_assert_eq!(acted.sends.outcomes.len(), 1);
                    prop_assert_eq!(&acted.sends.outcomes[0].message, &expected_outcome);
                    prop_assert_eq!(acted.become_, Step::Continue);
                    prop_assert!(acted.sends.lifecycle.is_empty());
                    prop_assert_eq!(
                        hub.definition().topics().copied().collect::<Vec<_>>(),
                        model.live_topics()
                    );
                    prop_assert_eq!(
                        hub.definition().subscribers(&topic).collect::<Vec<_>>(),
                        model.live_subscribers(topic)
                    );
                }
                PubSubOp::SubscribeExact { topic, sub, epoch } => {
                    let addr = SimAddr(sub);
                    let route = ReplyRoute::established(exact_recipient::<Publication<u16, u32>>(
                        sub,
                        epoch,
                    ));
                    let acted = hub
                        .receive(
                            SimAddr(100),
                            PubSubMessage::Subscribe {
                                topic,
                                subscriber: route,
                                reply_to: reply_dest,
                            },
                        )
                        .expect("infallible");

                    let (expected_outcome, _) =
                        model.subscribe(topic, addr, ModelRouteKind::Established(epoch));
                    prop_assert_eq!(acted.sends.outcomes.len(), 1);
                    prop_assert_eq!(&acted.sends.outcomes[0].message, &expected_outcome);
                    prop_assert_eq!(acted.become_, Step::Continue);

                    for obs_req in acted.sends.subscriber_observations.into_requests() {
                        let auth = ObservationAuthority::issued(obs_req);
                        let rel = auth.relationship().clone();
                        let started_acted = hub
                            .transition(PubSubEvent::Observation(
                                EstablishedObservation::started(auth),
                            ))
                            .expect("infallible");
                        prop_assert!(started_acted.sends.lifecycle.is_empty());
                        exact_rels.entry(addr).or_default().push((epoch, rel));
                    }

                    prop_assert_eq!(
                        hub.definition().topics().copied().collect::<Vec<_>>(),
                        model.live_topics()
                    );
                    prop_assert_eq!(
                        hub.definition().subscribers(&topic).collect::<Vec<_>>(),
                        model.live_subscribers(topic)
                    );
                }
                PubSubOp::Unsubscribe { topic, sub } => {
                    let addr = SimAddr(sub);
                    let acted = hub
                        .receive(
                            SimAddr(100),
                            PubSubMessage::Unsubscribe {
                                topic,
                                subscriber: addr,
                                reply_to: reply_dest,
                            },
                        )
                        .expect("infallible");
                    for cancel_req in acted.sends.subscriber_releases.into_requests() {
                        let cid = cancel_req.id();
                        if let Some(rels) = exact_rels.get_mut(&addr) {
                            rels.retain(|(_, r)| r.id() != cid);
                        }
                    }
                    let (expected_outcome, _) = model.unsubscribe(topic, addr);
                    prop_assert_eq!(acted.sends.outcomes.len(), 1);
                    prop_assert_eq!(&acted.sends.outcomes[0].message, &expected_outcome);
                    prop_assert!(acted.sends.lifecycle.is_empty());
                    prop_assert_eq!(
                        hub.definition().topics().copied().collect::<Vec<_>>(),
                        model.live_topics()
                    );
                    prop_assert_eq!(
                        hub.definition().subscribers(&topic).collect::<Vec<_>>(),
                        model.live_subscribers(topic)
                    );
                }
                PubSubOp::Publish { topic, value } => {
                    let acted = hub
                        .receive(
                            SimAddr(100),
                            PubSubMessage::Publish {
                                topic,
                                value,
                                reply_to: reply_dest,
                            },
                        )
                        .expect("infallible");

                    let (fallback_outcome, maybe_expected_offer) = model.publish(topic, value);
                    prop_assert_eq!(acted.sends.outcomes.len(), 1);
                    match maybe_expected_offer {
                        None => {
                            prop_assert_eq!(&acted.sends.outcomes[0].message, &fallback_outcome);
                            prop_assert!(acted.sends.publications.is_empty());
                        }
                        Some((expected_pub_id, expected_pubs, expected_addrs)) => {
                            let PubSubOutcome::Offered {
                                topic: out_topic,
                                publication,
                                subscribers,
                            } = &acted.sends.outcomes[0].message
                            else {
                                prop_assert!(false, "expected Offered, got {:?}", acted.sends.outcomes[0].message);
                                unreachable!();
                            };
                            prop_assert_eq!(*out_topic, topic);
                            prop_assert_eq!(publication.get(), expected_pub_id);
                            prop_assert_eq!(subscribers.get(), expected_pubs.len());

                            let mut offer_items = acted.sends.publications.into_items();
                            prop_assert_eq!(offer_items.len(), 1);
                            let offers = offer_items.pop().unwrap();
                            prop_assert_eq!(offers.tag.topic, topic);
                            prop_assert_eq!(offers.tag.publication, *publication);
                            let actual_addrs: Vec<SimAddr> =
                                offers.offers.iter().map(|o| o.to.address()).collect();
                            let actual_pubs: Vec<Publication<u16, u32>> =
                                offers.offers.iter().map(|o| o.message.clone()).collect();
                            prop_assert_eq!(actual_addrs, expected_addrs);
                            prop_assert_eq!(actual_pubs, expected_pubs);
                            pending_offers.push_back(offers);
                        }
                    }
                    prop_assert!(acted.sends.lifecycle.is_empty());
                }
                PubSubOp::SettleOffer { pick_newest, dispositions } => {
                    let maybe_offers = if pick_newest {
                        pending_offers.pop_back()
                    } else {
                        pending_offers.pop_front()
                    };
                    if let Some(offers) = maybe_offers {
                        let (event, tag, pairs) = settle_pubsub_offers(offers, &dispositions);
                        let acted = hub.transition(event).expect("infallible");
                        for cancel_req in acted.sends.subscriber_releases.into_requests() {
                            let cid = cancel_req.id();
                            for rels in exact_rels.values_mut() {
                                rels.retain(|(_, r)| r.id() != cid);
                            }
                        }
                        let expected_lifecycle = model.apply_offer_settlement(&tag, &pairs);
                        let actual_lifecycle: Vec<PubSubLifecycle<u16, SimAddr>> =
                            acted.sends.lifecycle.into_iter().map(|d| d.message).collect();
                        prop_assert_eq!(actual_lifecycle, expected_lifecycle);
                        prop_assert_eq!(
                            hub.definition().topics().copied().collect::<Vec<_>>(),
                            model.live_topics()
                        );
                        for &t in &model.live_topics() {
                            prop_assert_eq!(
                                hub.definition().subscribers(&t).collect::<Vec<_>>(),
                                model.live_subscribers(t)
                            );
                        }
                    }
                }
                PubSubOp::PeerStopped { sub } => {
                    let addr = SimAddr(sub);
                    let acted = hub
                        .transition(PubSubEvent::PeerStopped(PeerStopped::new(
                            addr,
                            Ok(Exit::Normal),
                        )))
                        .expect("infallible");
                    for cancel_req in acted.sends.subscriber_releases.into_requests() {
                        let cid = cancel_req.id();
                        for rels in exact_rels.values_mut() {
                            rels.retain(|(_, r)| r.id() != cid);
                        }
                    }
                    let expected_lifecycle =
                        model.prune_route(addr, ModelRouteKind::Logical, PruneReason::PeerStopped);
                    let actual_lifecycle: Vec<PubSubLifecycle<u16, SimAddr>> =
                        acted.sends.lifecycle.into_iter().map(|d| d.message).collect();
                    prop_assert_eq!(
                        actual_lifecycle,
                        expected_lifecycle,
                        "PeerStopped lifecycle mismatch for {:?} (now={:?})",
                        addr,
                        now
                    );
                    prop_assert_eq!(
                        hub.definition().topics().copied().collect::<Vec<_>>(),
                        model.live_topics()
                    );
                }
                PubSubOp::ExactStopped { sub } => {
                    let addr = SimAddr(sub);
                    if let Some((epoch, rel)) = exact_rels.get_mut(&addr).and_then(Vec::pop) {
                        let acted = hub
                            .transition(PubSubEvent::Observation(
                                EstablishedObservation::stopped(rel, Ok(Exit::Normal), now),
                            ))
                            .expect("infallible");
                        let expected_lifecycle = model.prune_route(
                            addr,
                            ModelRouteKind::Established(epoch),
                            PruneReason::PeerStopped,
                        );
                        let actual_lifecycle: Vec<PubSubLifecycle<u16, SimAddr>> =
                            acted.sends.lifecycle.into_iter().map(|d| d.message).collect();
                        prop_assert_eq!(actual_lifecycle, expected_lifecycle);
                        prop_assert_eq!(
                            hub.definition().topics().copied().collect::<Vec<_>>(),
                            model.live_topics()
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn pubsub_topic_slot_churn_5000_unsubscribe_evict_and_prune() {
    let limits = PubSubLimits {
        topics: NonZeroUsize::new(2).unwrap(),
        subscribers_per_topic: NonZeroUsize::new(2).unwrap(),
        slow_subscriber: SlowSubscriber::EvictAfter(NonZeroU32::new(2).unwrap()),
    };
    let lifecycle_dest = logical_recipient::<PubSubLifecycle<u32, SimAddr>>(999);
    let reply_dest = logical_recipient::<PubSubOutcome<u32, u32>>(888);
    let mut hub = PubSub::<
        u32,
        MessageProtocol<SimAddr, Publication<u32, u32>>,
        Recipient<MessageProtocol<SimAddr, PubSubOutcome<u32, u32>>>,
    >::new(limits)
    .publish_lifecycle(lifecycle_dest)
    .initialize()
    .unwrap()
    .behavior;

    // 1. 2,000 topics churned via subscribe + unsubscribe
    for topic in 0u32..2_000 {
        let addr = SimAddr(10 + u64::from(topic % 5));
        let sub_act = hub
            .receive(
                SimAddr(1),
                PubSubMessage::Subscribe {
                    topic,
                    subscriber: ReplyRoute::logical(Recipient::global(addr)),
                    reply_to: reply_dest,
                },
            )
            .unwrap();
        assert_eq!(
            sub_act.sends.outcomes[0].message,
            PubSubOutcome::Subscribed { topic }
        );
        let unsub_act = hub
            .receive(
                SimAddr(1),
                PubSubMessage::Unsubscribe {
                    topic,
                    subscriber: addr,
                    reply_to: reply_dest,
                },
            )
            .unwrap();
        assert_eq!(
            unsub_act.sends.outcomes[0].message,
            PubSubOutcome::Unsubscribed { topic }
        );
    }
    assert_eq!(hub.definition().topics().count(), 0);

    // 2. 1,500 topics churned via EvictAfter(2)
    for topic in 2_000u32..3_500 {
        let addr = SimAddr(20);
        let sub_act = hub
            .receive(
                SimAddr(1),
                PubSubMessage::Subscribe {
                    topic,
                    subscriber: ReplyRoute::logical(Recipient::global(addr)),
                    reply_to: reply_dest,
                },
            )
            .unwrap();
        assert_eq!(
            sub_act.sends.outcomes[0].message,
            PubSubOutcome::Subscribed { topic }
        );

        for attempt in 1u32..=2 {
            let pub_act = hub
                .receive(
                    SimAddr(1),
                    PubSubMessage::Publish {
                        topic,
                        value: attempt,
                        reply_to: reply_dest,
                    },
                )
                .unwrap();
            let offers = pub_act.sends.publications.into_items().pop().unwrap();
            let tag = offers.tag.clone();
            let settled = OffersSettled {
                tag: offers.tag,
                outcomes: vec![OfferOutcome {
                    to: addr,
                    result: Err(OfferRejection::RecipientFull),
                }],
            };
            let set_act = hub
                .transition(PubSubEvent::OffersSettled(SettledItem::Attempted(
                    ItemSettlement::Accepted(settled),
                )))
                .unwrap();
            if attempt == 1 {
                assert!(set_act.sends.lifecycle.is_empty());
            } else {
                assert_eq!(set_act.sends.lifecycle.len(), 1);
                assert_eq!(
                    set_act.sends.lifecycle[0].message,
                    PubSubLifecycle::Evicted {
                        topic,
                        subscriber: addr,
                        publication: tag.publication,
                        consecutive_refusals: NonZeroU32::new(2).unwrap(),
                    }
                );
            }
        }
    }
    assert_eq!(hub.definition().topics().count(), 0);

    // 3. 1,500 topics churned via PeerStopped / ClosedRecipient / UnknownAddress
    for topic in 3_500u32..5_000 {
        let addr = SimAddr(30 + u64::from(topic % 3));
        let sub_act = hub
            .receive(
                SimAddr(1),
                PubSubMessage::Subscribe {
                    topic,
                    subscriber: ReplyRoute::logical(Recipient::global(addr)),
                    reply_to: reply_dest,
                },
            )
            .unwrap();
        assert_eq!(
            sub_act.sends.outcomes[0].message,
            PubSubOutcome::Subscribed { topic }
        );

        match topic % 3 {
            0 => {
                let stop_act = hub
                    .transition(PubSubEvent::PeerStopped(PeerStopped::new(
                        addr,
                        Err(Crash::Failed),
                    )))
                    .unwrap();
                assert_eq!(
                    stop_act.sends.lifecycle[0].message,
                    PubSubLifecycle::Pruned {
                        subscriber: addr,
                        reason: PruneReason::PeerStopped,
                    }
                );
            }
            1 => {
                let pub_act = hub
                    .receive(
                        SimAddr(1),
                        PubSubMessage::Publish {
                            topic,
                            value: 7,
                            reply_to: reply_dest,
                        },
                    )
                    .unwrap();
                let offers = pub_act.sends.publications.into_items().pop().unwrap();
                let settled = OffersSettled {
                    tag: offers.tag,
                    outcomes: vec![OfferOutcome {
                        to: addr,
                        result: Err(OfferRejection::ClosedRecipient),
                    }],
                };
                let set_act = hub
                    .transition(PubSubEvent::OffersSettled(SettledItem::Attempted(
                        ItemSettlement::Accepted(settled),
                    )))
                    .unwrap();
                assert_eq!(
                    set_act.sends.lifecycle[0].message,
                    PubSubLifecycle::Pruned {
                        subscriber: addr,
                        reason: PruneReason::ClosedRecipient,
                    }
                );
            }
            _ => {
                let pub_act = hub
                    .receive(
                        SimAddr(1),
                        PubSubMessage::Publish {
                            topic,
                            value: 9,
                            reply_to: reply_dest,
                        },
                    )
                    .unwrap();
                let offers = pub_act.sends.publications.into_items().pop().unwrap();
                let settled = OffersSettled {
                    tag: offers.tag,
                    outcomes: vec![OfferOutcome {
                        to: addr,
                        result: Err(OfferRejection::UnknownAddress),
                    }],
                };
                let set_act = hub
                    .transition(PubSubEvent::OffersSettled(SettledItem::Attempted(
                        ItemSettlement::Accepted(settled),
                    )))
                    .unwrap();
                assert_eq!(
                    set_act.sends.lifecycle[0].message,
                    PubSubLifecycle::Pruned {
                        subscriber: addr,
                        reason: PruneReason::UnknownAddress,
                    }
                );
            }
        }
    }
    assert_eq!(hub.definition().topics().count(), 0);

    // After 5,000 churned topics, exact `topics = 2` limit still admits 2 fresh topics and refuses 3rd.
    for fresh in [10_001u32, 10_002u32] {
        let act = hub
            .receive(
                SimAddr(1),
                PubSubMessage::Subscribe {
                    topic: fresh,
                    subscriber: ReplyRoute::logical(Recipient::global(SimAddr(99))),
                    reply_to: reply_dest,
                },
            )
            .unwrap();
        assert_eq!(
            act.sends.outcomes[0].message,
            PubSubOutcome::Subscribed { topic: fresh }
        );
    }
    let third = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Subscribe {
                topic: 10_003,
                subscriber: ReplyRoute::logical(Recipient::global(SimAddr(99))),
                reply_to: reply_dest,
            },
        )
        .unwrap();
    assert_eq!(
        third.sends.outcomes[0].message,
        PubSubOutcome::SubscriptionRefused {
            topic: 10_003,
            limit: PubSubLimit::Topics,
        }
    );
    assert_eq!(
        hub.definition().topics().copied().collect::<Vec<_>>(),
        vec![10_001, 10_002]
    );
}

#[test]
fn pubsub_consecutive_refusal_streak_reset_topic_isolation_and_exact_observations() {
    let limits = PubSubLimits {
        topics: NonZeroUsize::new(4).unwrap(),
        subscribers_per_topic: NonZeroUsize::new(4).unwrap(),
        slow_subscriber: SlowSubscriber::EvictAfter(NonZeroU32::new(3).unwrap()),
    };
    let lifecycle_dest = logical_recipient::<PubSubLifecycle<u16, SimAddr>>(999);
    let reply_dest = logical_recipient::<PubSubOutcome<u16, u32>>(888);
    let mut hub: Active<TestPubSub> = PubSub::new(limits)
        .publish_lifecycle(lifecycle_dest)
        .initialize()
        .unwrap()
        .behavior;

    let sub = SimAddr(42);
    // Subscribe `sub` to topic 1 and topic 2 via logical route.
    let a1 = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Subscribe {
                topic: 1,
                subscriber: ReplyRoute::logical(Recipient::global(sub)),
                reply_to: reply_dest,
            },
        )
        .unwrap();
    assert_eq!(
        a1.sends.peer_observations.as_slice(),
        &[ObservePeer::new(sub)]
    );
    let a2 = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Subscribe {
                topic: 2,
                subscriber: ReplyRoute::logical(Recipient::global(sub)),
                reply_to: reply_dest,
            },
        )
        .unwrap();
    assert!(
        a2.sends.peer_observations.is_empty(),
        "already observing logical peer; must not duplicate ObservePeer"
    );

    // Helper closure to publish on topic 1 and settle with `res`.
    let run_pub =
        |hub: &mut Active<TestPubSub>, topic: u16, val: u32, res: Result<(), OfferRejection>| {
            let p = hub
                .receive(
                    SimAddr(1),
                    PubSubMessage::Publish {
                        topic,
                        value: val,
                        reply_to: reply_dest,
                    },
                )
                .unwrap();
            let offers = p.sends.publications.into_items().pop().unwrap();
            let ordinal = offers.offers[0].message.ordinal.get();
            let tag = offers.tag.clone();
            let settled = OffersSettled {
                tag: offers.tag,
                outcomes: vec![OfferOutcome {
                    to: sub,
                    result: res,
                }],
            };
            let s = hub
                .transition(PubSubEvent::OffersSettled(SettledItem::Attempted(
                    ItemSettlement::Accepted(settled),
                )))
                .unwrap();
            (
                tag.publication,
                ordinal,
                s.sends.lifecycle,
                s.sends.peer_releases,
            )
        };

    // 2 consecutive full refusals (k-1) -> NOT evicted
    let (p1, ord1, lc1, rel1) = run_pub(&mut hub, 1, 10, Err(OfferRejection::RecipientFull));
    assert_eq!((p1.get(), ord1), (1, 1));
    assert!(lc1.is_empty() && rel1.is_empty());

    let (p2, ord2, lc2, rel2) = run_pub(&mut hub, 1, 20, Err(OfferRejection::RecipientFull));
    assert_eq!((p2.get(), ord2), (2, 2));
    assert!(lc2.is_empty() && rel2.is_empty());

    // 1 success -> resets consecutive streak to 0!
    let (p3, ord3, lc3, rel3) = run_pub(&mut hub, 1, 30, Ok(()));
    assert_eq!((p3.get(), ord3), (3, 3));
    assert!(lc3.is_empty() && rel3.is_empty());

    // 2 more consecutive full refusals -> STILL NOT evicted!
    let (p4, ord4, lc4, rel4) = run_pub(&mut hub, 1, 40, Err(OfferRejection::RecipientFull));
    assert_eq!((p4.get(), ord4), (4, 4));
    assert!(lc4.is_empty() && rel4.is_empty());

    let (p5, ord5, lc5, rel5) = run_pub(&mut hub, 1, 50, Err(OfferRejection::RecipientFull));
    assert_eq!((p5.get(), ord5), (5, 5));
    assert!(lc5.is_empty() && rel5.is_empty());

    // 3rd consecutive full refusal -> EVICTED from topic 1 ONLY!
    let (p6, ord6, lc6, rel6) = run_pub(&mut hub, 1, 60, Err(OfferRejection::RecipientFull));
    assert_eq!((p6.get(), ord6), (6, 6));
    assert_eq!(lc6.len(), 1);
    assert_eq!(
        lc6[0].message,
        PubSubLifecycle::Evicted {
            topic: 1,
            subscriber: sub,
            publication: p6,
            consecutive_refusals: NonZeroU32::new(3).unwrap(),
        }
    );
    // Must NOT release peer observation yet because `sub` is still on topic 2!
    assert!(rel6.is_empty());

    // Topic 1 is now empty; publishing returns NoSubscribers with value intact and does NOT advance PublicationId.
    let empty_pub = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Publish {
                topic: 1,
                value: 777,
                reply_to: reply_dest,
            },
        )
        .unwrap();
    assert_eq!(
        empty_pub.sends.outcomes[0].message,
        PubSubOutcome::NoSubscribers {
            topic: 1,
            value: 777,
        }
    );

    // Topic 2 is completely unaffected; its first offer has ordinal 1 and PublicationId 7.
    let (p7, ord_t2, lc7, _) = run_pub(&mut hub, 2, 100, Ok(()));
    assert_eq!((p7.get(), ord_t2), (7, 1));
    assert!(lc7.is_empty());

    // Unsubscribing from topic 2 NOW releases logical peer observation!
    let u2 = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Unsubscribe {
                topic: 2,
                subscriber: sub,
                reply_to: reply_dest,
            },
        )
        .unwrap();
    assert_eq!(
        u2.sends.outcomes[0].message,
        PubSubOutcome::Unsubscribed { topic: 2 }
    );
    assert_eq!(u2.sends.peer_releases.as_slice(), &[UnwatchPeer::new(sub)]);
}

#[test]
fn pubsub_skip_policy_and_already_subscribed_at_limits_and_standard_defaults() {
    assert_eq!(PubSubLimits::standard(), PubSubLimits::default());
    assert_eq!(PubSubLimits::standard().topics.get(), 1_024);
    assert_eq!(PubSubLimits::standard().subscribers_per_topic.get(), 1_024);
    assert_eq!(
        PubSubLimits::standard().slow_subscriber,
        SlowSubscriber::EvictAfter(NonZeroU32::new(8).unwrap())
    );

    let limits = PubSubLimits {
        topics: NonZeroUsize::new(1).unwrap(),
        subscribers_per_topic: NonZeroUsize::new(1).unwrap(),
        slow_subscriber: SlowSubscriber::Skip,
    };
    let lifecycle_dest = logical_recipient::<PubSubLifecycle<u16, SimAddr>>(999);
    let reply_dest = logical_recipient::<PubSubOutcome<u16, u32>>(888);
    let mut hub: Active<TestPubSub> = PubSub::new(limits)
        .publish_lifecycle(lifecycle_dest)
        .initialize()
        .unwrap()
        .behavior;

    let sub = SimAddr(7);
    let s1 = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Subscribe {
                topic: 1,
                subscriber: ReplyRoute::logical(Recipient::global(sub)),
                reply_to: reply_dest,
            },
        )
        .unwrap();
    assert_eq!(
        s1.sends.outcomes[0].message,
        PubSubOutcome::Subscribed { topic: 1 }
    );

    // Re-subscribing same subscriber at BOTH topic & subscriber limits MUST return AlreadySubscribed,
    // NOT SubscriptionRefused, and keep original logical route.
    let s2 = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Subscribe {
                topic: 1,
                subscriber: ReplyRoute::established(exact_recipient(7, 99)),
                reply_to: reply_dest,
            },
        )
        .unwrap();
    assert_eq!(
        s2.sends.outcomes[0].message,
        PubSubOutcome::AlreadySubscribed { topic: 1 }
    );
    assert!(s2.sends.subscriber_observations.is_empty());

    // 25 consecutive RecipientFull under Skip never evicts; 26th admitted gets ordinal 26!
    for i in 1u32..=26 {
        let p = hub
            .receive(
                SimAddr(1),
                PubSubMessage::Publish {
                    topic: 1,
                    value: i * 10,
                    reply_to: reply_dest,
                },
            )
            .unwrap();
        let offers = p.sends.publications.into_items().pop().unwrap();
        assert_eq!(offers.offers[0].message.ordinal.get(), u64::from(i));
        assert!(matches!(offers.offers[0].to, ReplyRoute::Logical(_)));
        let res = if i <= 25 {
            Err(OfferRejection::RecipientFull)
        } else {
            Ok(())
        };
        let settled = OffersSettled {
            tag: offers.tag,
            outcomes: vec![OfferOutcome {
                to: sub,
                result: res,
            }],
        };
        let act = hub
            .transition(PubSubEvent::OffersSettled(SettledItem::Attempted(
                ItemSettlement::Accepted(settled),
            )))
            .unwrap();
        assert!(act.sends.lifecycle.is_empty());
    }
    assert_eq!(
        hub.definition().subscribers(&1).collect::<Vec<_>>(),
        vec![sub]
    );
}

#[test]
fn pubsub_exact_subscriber_observation_stopped_and_late_cancel() {
    let limits = PubSubLimits {
        topics: NonZeroUsize::new(2).unwrap(),
        subscribers_per_topic: NonZeroUsize::new(2).unwrap(),
        slow_subscriber: SlowSubscriber::EvictAfter(NonZeroU32::new(2).unwrap()),
    };
    let lifecycle_dest = logical_recipient::<PubSubLifecycle<u16, SimAddr>>(999);
    let reply_dest = logical_recipient::<PubSubOutcome<u16, u32>>(888);
    let mut hub: Active<TestPubSub> = PubSub::new(limits)
        .publish_lifecycle(lifecycle_dest)
        .initialize()
        .unwrap()
        .behavior;

    let sub1 = SimAddr(50);
    let sub2 = SimAddr(51);

    // Subscribe exact sub1 to topics 1 and 2; start observation, then stop it -> pruned from BOTH topics!
    let a1 = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Subscribe {
                topic: 1,
                subscriber: ReplyRoute::established(exact_recipient(50, 1)),
                reply_to: reply_dest,
            },
        )
        .unwrap();
    let obs_reqs = a1.sends.subscriber_observations.into_requests();
    assert_eq!(obs_reqs.len(), 1);
    let auth1 = ObservationAuthority::issued(obs_reqs.into_iter().next().unwrap());
    let rel1 = auth1.relationship().clone();
    let started1 = hub
        .transition(PubSubEvent::Observation(EstablishedObservation::started(
            auth1,
        )))
        .unwrap();
    assert_eq!(started1.become_, Step::Continue);

    let a2 = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Subscribe {
                topic: 2,
                subscriber: ReplyRoute::established(exact_recipient(50, 1)),
                reply_to: reply_dest,
            },
        )
        .unwrap();
    for req in a2.sends.subscriber_observations.into_requests() {
        let auth = ObservationAuthority::issued(req);
        let started = hub
            .transition(PubSubEvent::Observation(EstablishedObservation::started(
                auth,
            )))
            .unwrap();
        assert_eq!(started.become_, Step::Continue);
    }

    let stopped = hub
        .transition(PubSubEvent::Observation(EstablishedObservation::stopped(
            rel1,
            Ok(Exit::Normal),
            Instant::now(),
        )))
        .unwrap();
    assert_eq!(stopped.sends.lifecycle.len(), 1);
    assert_eq!(
        stopped.sends.lifecycle[0].message,
        PubSubLifecycle::Pruned {
            subscriber: sub1,
            reason: PruneReason::PeerStopped,
        }
    );
    assert_eq!(hub.definition().topics().count(), 0);

    // Subscribe exact sub2, unsubscribe BEFORE Started arrives, then deliver late Started -> must emit CancelObservation!
    let b1 = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Subscribe {
                topic: 1,
                subscriber: ReplyRoute::established(exact_recipient(51, 2)),
                reply_to: reply_dest,
            },
        )
        .unwrap();
    let req2 = b1
        .sends
        .subscriber_observations
        .into_requests()
        .pop()
        .unwrap();
    let auth2 = ObservationAuthority::issued(req2);

    let unsub = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Unsubscribe {
                topic: 1,
                subscriber: sub2,
                reply_to: reply_dest,
            },
        )
        .unwrap();
    assert_eq!(
        unsub.sends.outcomes[0].message,
        PubSubOutcome::Unsubscribed { topic: 1 }
    );
    assert!(unsub.sends.subscriber_releases.is_empty());

    let late_started = hub
        .transition(PubSubEvent::Observation(EstablishedObservation::started(
            auth2,
        )))
        .unwrap();
    assert_eq!(late_started.sends.subscriber_releases.len(), 1);
}

#[test]
fn pubsub_stale_offer_settlement_after_resubscribe_isolation() {
    // Adversarial check: S subscribes to T (EvictAfter(2)), 2 offers are in flight,
    // S unsubscribes and re-subscribes (a brand new subscription), then the 2 OLD offers
    // settle with RecipientFull. Check whether stale offers erroneously evict the new subscription!
    let limits = PubSubLimits {
        topics: NonZeroUsize::new(2).unwrap(),
        subscribers_per_topic: NonZeroUsize::new(2).unwrap(),
        slow_subscriber: SlowSubscriber::EvictAfter(NonZeroU32::new(2).unwrap()),
    };
    let lifecycle_dest = logical_recipient::<PubSubLifecycle<u16, SimAddr>>(999);
    let reply_dest = logical_recipient::<PubSubOutcome<u16, u32>>(888);
    let mut hub: Active<TestPubSub> = PubSub::new(limits)
        .publish_lifecycle(lifecycle_dest)
        .initialize()
        .unwrap()
        .behavior;

    let sub = SimAddr(77);
    let sub_init = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Subscribe {
                topic: 1,
                subscriber: ReplyRoute::logical(Recipient::global(sub)),
                reply_to: reply_dest,
            },
        )
        .unwrap();
    assert_eq!(
        sub_init.sends.outcomes[0].message,
        PubSubOutcome::Subscribed { topic: 1 }
    );

    let p1 = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Publish {
                topic: 1,
                value: 1,
                reply_to: reply_dest,
            },
        )
        .unwrap()
        .sends
        .publications
        .into_items()
        .pop()
        .unwrap();
    let p2 = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Publish {
                topic: 1,
                value: 2,
                reply_to: reply_dest,
            },
        )
        .unwrap()
        .sends
        .publications
        .into_items()
        .pop()
        .unwrap();

    // Unsubscribe and re-subscribe -> brand new subscription!
    let unsub_act = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Unsubscribe {
                topic: 1,
                subscriber: sub,
                reply_to: reply_dest,
            },
        )
        .unwrap();
    assert_eq!(
        unsub_act.sends.outcomes[0].message,
        PubSubOutcome::Unsubscribed { topic: 1 }
    );
    let resub = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Subscribe {
                topic: 1,
                subscriber: ReplyRoute::logical(Recipient::global(sub)),
                reply_to: reply_dest,
            },
        )
        .unwrap();
    assert_eq!(
        resub.sends.outcomes[0].message,
        PubSubOutcome::Subscribed { topic: 1 }
    );

    // Now settle the 2 OLD offers with RecipientFull.
    let s1 = hub
        .transition(PubSubEvent::OffersSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(OffersSettled {
                tag: p1.tag,
                outcomes: vec![OfferOutcome {
                    to: sub,
                    result: Err(OfferRejection::RecipientFull),
                }],
            }),
        )))
        .unwrap();
    let s2 = hub
        .transition(PubSubEvent::OffersSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(OffersSettled {
                tag: p2.tag,
                outcomes: vec![OfferOutcome {
                    to: sub,
                    result: Err(OfferRejection::RecipientFull),
                }],
            }),
        )))
        .unwrap();

    // New subscription received 0 offers of its own; stale pre-unsubscribe offers must NOT evict it!
    assert!(
        s1.sends.lifecycle.is_empty() && s2.sends.lifecycle.is_empty(),
        "stale pre-unsubscribe offers must not evict a fresh re-subscription: s1={:?}, s2={:?}",
        s1.sends
            .lifecycle
            .iter()
            .map(|d| &d.message)
            .collect::<Vec<_>>(),
        s2.sends
            .lifecycle
            .iter()
            .map(|d| &d.message)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        hub.definition().subscribers(&1).collect::<Vec<_>>(),
        vec![sub]
    );
}

// ============================================================================
// SUBSYSTEM 2: pool (KeyedPool & FifoPool)
// ============================================================================

struct SimWorker<Job, Res> {
    _marker: PhantomData<fn(Job) -> Res>,
}

impl<Job, Res> SimWorker<Job, Res> {
    fn new() -> Self {
        Self {
            _marker: PhantomData,
        }
    }
}

impl<Job: Send + 'static, Res: Send + 'static> Protocol for SimWorker<Job, Res> {
    type Addr = SimAddr;
    type Msg = Assignment<Job>;
}

impl<Job: Send + 'static, Res: Send + 'static> BehaviorBase for SimWorker<Job, Res> {
    type Base = Self;
    fn base(&self) -> &Self::Base {
        self
    }
}

impl<Job: Send + 'static, Res: Send + 'static> Behavior for SimWorker<Job, Res> {
    type Protocol = Self;
    type Event = User<SimAddr, Assignment<Job>>;
    type Sends = InterpreterRequests<ReportToParent<Completion<Res>>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, _: Self::Event) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }
}

struct SimWorkerSource;

impl<Role, Job: Send + 'static, Res: Send + 'static>
    WorkerSource<Role, SimWorker<Job, Res>, ImmediateStartup> for SimWorkerSource
{
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

/// Synchronously settles one `AssignWorker`, returning either the extracted
/// `(target_addr, Assignment<Job>)` on acceptance or `None` on simulated rejection,
/// plus the exact `ActionItemResult` to feed back via `AssignmentSettled`.
fn settle_assign_worker<Job: Send + 'static, Res: Send + 'static>(
    assign: AssignWorker<SimWorker<Job, Res>, Job>,
    reject_closed: bool,
) -> (
    Option<(SimAddr, Assignment<Job>)>,
    ActionItemResult<AssignWorker<SimWorker<Job, Res>, Job>>,
) {
    let mut progress = Some(InterpretationProgress::Original(assign));
    <AssignWorker<SimWorker<Job, Res>, Job> as ActionItem>::prepare_interpretation(&mut progress);
    let mut captured: Option<(SimAddr, Assignment<Job>)> = None;
    if let Some(InterpretationProgress::Interpreting(custody)) = progress.as_mut() {
        if let Some((input, reply)) =
            <AssignWorker<SimWorker<Job, Res>, Job> as ActionItem>::interpretation_input(custody)
        {
            if let Some(delivery) = input.take() {
                if reject_closed {
                    *reply = Some(ItemSettlement::Rejected {
                        item: delivery,
                        reason: ExactDeliveryReason::ClosedRecipient,
                    });
                } else {
                    let addr = delivery.to.address();
                    captured = Some((addr, delivery.message));
                    *reply = Some(ItemSettlement::Accepted(()));
                }
            }
        }
    }
    <AssignWorker<SimWorker<Job, Res>, Job> as ActionItem>::finish_interpretation(&mut progress);
    let Some(InterpretationProgress::Completed(Interpretation::Complete(settlement))) = progress
    else {
        panic!("AssignWorker settlement did not complete cleanly");
    };
    (captured, SettledItem::Attempted(settlement))
}

/// Complete sans-IO driver for `KeyedPool` supporting `EvictIdleLru`, `DwellExceeded`,
/// `FairQueue`, `FailOnInterruption`, `RetryOnInterruption`, and non-`Clone` payloads.
struct KeyedPoolHarness<Key, Job, Res, Policy>
where
    Key: Clone + Eq + std::hash::Hash + Send + 'static,
    Job: Send + 'static,
    Res: Send + 'static,
    Policy: InterruptionPolicy<Job> + 'static,
{
    pool: Active<
        KeyedPool<
            usize,
            SimWorker<Job, Res>,
            ImmediateStartup,
            SimWorkerSource,
            fn(&Key) -> usize,
            std::convert::Infallible,
            Key,
            Job,
            Res,
            Policy,
            Recipient<MessageProtocol<SimAddr, PoolLifecycle<usize>>>,
        >,
    >,
    now: Instant,
    next_endpoint_id: u64,
    /// Map worker `SimAddr` -> `CreationId`
    worker_creation_by_addr: BTreeMap<SimAddr, behavior::CreationId>,
    /// Currently assigned jobs keyed by worker `SimAddr`
    in_flight: BTreeMap<SimAddr, (behavior::CreationId, Assignment<Job>)>,
    /// Armed timers keyed by `TimerId.0` -> `(TimerId, TimerGeneration, fire_at)`
    timers: BTreeMap<u64, (TimerId, TimerGeneration, Instant)>,
    /// Collected customer outcomes
    outcomes: Vec<KeyedOutcome<Key, usize, Job, Res>>,
    /// Collected binding replies
    binding_replies: Vec<BindingReply<SimAddr, Key, usize>>,
    /// Collected lifecycle events
    lifecycle: Vec<PoolLifecycle<usize>>,
    /// Collected worker shutdown request IDs emitted during orderly shutdown
    pending_shutdowns: Vec<ShutdownId>,
    /// Deferred worker preparations when `defer_preparations` is active
    held_preparations:
        VecDeque<PrepareWorkers<SimWorkerSource, usize, SimWorker<Job, Res>, ImmediateStartup>>,
    /// Whether worker preparations should pause before completing
    defer_preparations: bool,
    /// When set, reject the next schedule whose TimerId != dwell timer (or any timer)
    reject_next_schedule: bool,
    /// Last step returned by a pool transition
    last_step: Step<Never, Stopped>,
    /// Next assignment rejection flag (for delivery-rejection attack)
    reject_next_assignment: bool,
}

impl<Key, Job, Res, Policy> KeyedPoolHarness<Key, Job, Res, Policy>
where
    Key: Clone + Eq + std::hash::Hash + Send + 'static,
    Job: Send + 'static,
    Res: Send + 'static,
    Policy: InterruptionPolicy<Job> + 'static,
{
    fn start(
        role_count: usize,
        selector: fn(&Key) -> usize,
        backlog: usize,
        bindings: BindingCapacity,
        dwell: Option<QueueDwell>,
        interruption: Policy,
        recovery: PoolRecovery<SimWorkerSource>,
        now: Instant,
    ) -> Self {
        let roles = OrderedRoles::consecutive(NonZeroUsize::new(role_count).unwrap());
        let config = KeyedConfig {
            startup: StartupLimit::new(role_count.max(1)).unwrap(),
            recovery,
            backlog: BacklogCapacity::new(backlog),
            dwell,
            bindings,
            interruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        };
        let lifecycle_dest = logical_recipient::<PoolLifecycle<usize>>(900);
        let pool_def = keyed_new(
            |_role: &usize| WorkerSubmission::immediate(SimWorker::<Job, Res>::new()),
            roles,
            selector,
            config,
        )
        .ok()
        .expect("initial worker preparation succeeds")
        .publish_lifecycle(lifecycle_dest);

        let init = pool_def.initialize().expect("keyed pool init succeeds");
        let mut harness = Self {
            pool: init.behavior,
            now,
            next_endpoint_id: 1000,
            worker_creation_by_addr: BTreeMap::new(),
            in_flight: BTreeMap::new(),
            timers: BTreeMap::new(),
            outcomes: Vec::new(),
            binding_replies: Vec::new(),
            lifecycle: Vec::new(),
            pending_shutdowns: Vec::new(),
            held_preparations: VecDeque::new(),
            defer_preparations: false,
            reject_next_schedule: false,
            last_step: Step::Continue,
            reject_next_assignment: false,
        };
        harness.process_actions(init.actions);
        harness
    }

    fn process_actions(
        &mut self,
        actions: Actions<
            SimAddr,
            Never,
            <KeyedPool<
                usize,
                SimWorker<Job, Res>,
                ImmediateStartup,
                SimWorkerSource,
                fn(&Key) -> usize,
                std::convert::Infallible,
                Key,
                Job,
                Res,
                Policy,
                Recipient<MessageProtocol<SimAddr, PoolLifecycle<usize>>>,
            > as Behavior>::Sends,
            behavior::Births<StopOnShutdown<SimWorker<Job, Res>>>,
        >,
    ) {
        let mut queue: VecDeque<
            KeyedEvent<
                usize,
                SimWorker<Job, Res>,
                ImmediateStartup,
                Key,
                Job,
                Res,
                ActionItemResult<
                    PrepareWorkers<SimWorkerSource, usize, SimWorker<Job, Res>, ImmediateStartup>,
                >,
                WorkerPreparation<SimWorkerSource, usize, SimWorker<Job, Res>, ImmediateStartup>,
            >,
        > = VecDeque::new();

        self.collect_actions(actions, &mut queue);

        while let Some(ev) = queue.pop_front() {
            let next_actions = self.pool.transition(ev).expect("keyed pool transition");
            self.collect_actions(next_actions, &mut queue);
        }
    }

    fn collect_actions(
        &mut self,
        actions: Actions<
            SimAddr,
            Never,
            <KeyedPool<
                usize,
                SimWorker<Job, Res>,
                ImmediateStartup,
                SimWorkerSource,
                fn(&Key) -> usize,
                std::convert::Infallible,
                Key,
                Job,
                Res,
                Policy,
                Recipient<MessageProtocol<SimAddr, PoolLifecycle<usize>>>,
            > as Behavior>::Sends,
            behavior::Births<StopOnShutdown<SimWorker<Job, Res>>>,
        >,
        queue: &mut VecDeque<
            KeyedEvent<
                usize,
                SimWorker<Job, Res>,
                ImmediateStartup,
                Key,
                Job,
                Res,
                ActionItemResult<
                    PrepareWorkers<SimWorkerSource, usize, SimWorker<Job, Res>, ImmediateStartup>,
                >,
                WorkerPreparation<SimWorkerSource, usize, SimWorker<Job, Res>, ImmediateStartup>,
            >,
        >,
    ) {
        self.last_step = actions.become_;

        // 1. Settle creations
        if !actions.creates.is_empty() {
            let mut settled_vec = Vec::new();
            for create in actions.creates {
                let (id, _child, kind) = create.into_parts();
                let addr = SimAddr(self.next_endpoint_id);
                self.next_endpoint_id += 1;
                let endpoint = SimEndpoint {
                    addr,
                    epoch: id.get(),
                };
                self.worker_creation_by_addr.insert(addr, id);
                let actor =
                    EstablishedActor::<StopOnShutdown<SimWorker<Job, Res>>>::issued(SimInstalled {
                        endpoint,
                        _marker: PhantomData,
                    });
                let committed =
                    CommittedChild::<StopOnShutdown<SimWorker<Job, Res>>, ChildHead>::new(
                        id, kind, actor,
                    );
                settled_vec.push(SettledItem::Attempted(ItemSettlement::Accepted(
                    ChildCreationOutcome::Established(committed),
                )));
            }
            let cs = CreationsSettled::new(CreationSettlement::Settled(
                settled_vec.into_iter().collect::<Creations<_>>(),
            ));
            queue.push_back(KeyedEvent::WorkerCreationsSettled(cs));
        }

        // 2. Worker initializations
        for init_req in actions.sends.worker_initializations.into_requests() {
            let report = init_req.resolve(WorkerInitializationOutcome::ReadyForStartup);
            queue.push_back(KeyedEvent::WorkerInitialization(report));
        }

        // 3. Worker startups
        for start_req in actions.sends.worker_startups.into_requests() {
            let started = start_req.started();
            let (_permit, _plan, grant) = start_req.into_parts();
            let ready = grant.resolve(Ok(()), self.now);
            queue.push_back(KeyedEvent::WorkerStartupReported(started));
            queue.push_back(KeyedEvent::WorkerStartupReported(ready));
        }

        // 4. Customer outcomes
        for cust in actions.sends.customer_outcomes.into_requests() {
            let outcome = match cust {
                CustomerDelivery::Logical { delivery } => delivery.message,
                CustomerDelivery::Established { delivery } => delivery.message,
                CustomerDelivery::RejectedLogical { delivery, .. } => delivery.message,
                CustomerDelivery::RejectedEstablished { delivery, .. } => delivery.message,
            };
            self.outcomes.push(outcome);
        }

        // 5. Binding replies
        for reply in actions.sends.binding_replies.into_deliveries() {
            let msg = match reply {
                ReplyDelivery::Logical(d) => d.message,
                ReplyDelivery::Established(d) => d.message,
            };
            self.binding_replies.push(msg);
        }

        // 6. Worker assignments
        for assign in actions.sends.worker_assignments.into_items() {
            let reject = std::mem::take(&mut self.reject_next_assignment);
            let (captured, settlement) = settle_assign_worker(assign, reject);
            if let Some((addr, assignment)) = captured {
                let cid = *self
                    .worker_creation_by_addr
                    .get(&addr)
                    .expect("assigned worker exists");
                let prev = self.in_flight.insert(addr, (cid, assignment));
                assert!(
                    prev.is_none(),
                    "worker {:?} received a second concurrent assignment while busy!",
                    addr
                );
            }
            queue.push_back(KeyedEvent::AssignmentSettled(settlement));
        }

        // 7. Worker preparations (automatic recovery, optionally deferred)
        for prep in actions.sends.worker_preparations.into_items() {
            if self.defer_preparations {
                self.held_preparations.push_back(prep);
            } else {
                let (started, starting) = prep.start();
                queue.push_back(KeyedEvent::WorkerPreparationStarted(
                    SettledItem::Attempted(ItemSettlement::Accepted(started)),
                ));
                let finished = match starting.accept(WorkerSubmission::immediate(SimWorker::new()))
                {
                    std::ops::ControlFlow::Break(done) => done,
                    std::ops::ControlFlow::Continue(mut pending) => loop {
                        match pending.accept(WorkerSubmission::immediate(SimWorker::new())) {
                            std::ops::ControlFlow::Break(done) => break done,
                            std::ops::ControlFlow::Continue(next) => pending = next,
                        }
                    },
                };
                queue.push_back(KeyedEvent::WorkerPreparationReturned(finished));
            }
        }

        // 8. Schedules (restart & dwell timers)
        for sched in actions.sends.restart_schedules.into_items() {
            if self.reject_next_schedule {
                self.reject_next_schedule = false;
                queue.push_back(KeyedEvent::RestartScheduleSettled(SettledItem::Attempted(
                    ItemSettlement::Rejected {
                        item: sched,
                        reason: ScheduleAfterRejection::DeadlineOverflow,
                    },
                )));
            } else {
                let fire_at = self.now + sched.after;
                self.timers
                    .insert(sched.id.0, (sched.id, sched.generation, fire_at));
                queue.push_back(KeyedEvent::RestartScheduleSettled(SettledItem::Attempted(
                    ItemSettlement::Accepted(TimerScheduled {
                        id: sched.id,
                        generation: sched.generation,
                    }),
                )));
            }
        }

        // 9. Worker shutdown requests
        for shut in actions.sends.worker_shutdowns {
            self.pending_shutdowns.push(shut.id);
        }

        // 10. Lifecycle events
        for lc in actions.sends.lifecycle {
            self.lifecycle.push(lc.message);
        }
    }

    fn submit(&mut self, submission_id: u64, key: Key, payload: Job, submitted_at: Instant) {
        if submitted_at > self.now {
            self.now = submitted_at;
        }
        let customer = ReplyRoute::logical(logical_recipient(500));
        let cmd = KeyedCommand::submit(
            SubmissionId::new(submission_id),
            key,
            payload,
            customer,
            Admission::at(submitted_at),
        );
        let acted = self.pool.receive(SimAddr(1), cmd).expect("submit");
        self.process_actions(acted);
    }

    fn unbind(&mut self, req_id: u64, key: Key, expected: BindingExpectation) {
        let reply = ReplyRoute::logical(logical_recipient(501));
        let cmd = KeyedCommand::unbind(BindingRequestId::new(req_id), key, expected, reply);
        let acted = self.pool.receive(SimAddr(1), cmd).expect("unbind");
        self.process_actions(acted);
    }

    fn rebalance(&mut self, req_id: u64, key: Key, expected: BindingExpectation, target: usize) {
        let reply = ReplyRoute::logical(logical_recipient(501));
        let cmd =
            KeyedCommand::rebalance(BindingRequestId::new(req_id), key, expected, target, reply);
        let acted = self.pool.receive(SimAddr(1), cmd).expect("rebalance");
        self.process_actions(acted);
    }

    fn shutdown(&mut self) {
        let acted = self
            .pool
            .receive(SimAddr(1), KeyedCommand::shutdown())
            .expect("shutdown");
        self.process_actions(acted);
    }

    fn complete_worker(
        &mut self,
        addr: SimAddr,
        compute: impl FnOnce(Job) -> Res,
        at: Instant,
    ) -> bool {
        if at > self.now {
            self.now = at;
        }
        let Some((cid, assignment)) = self.in_flight.remove(&addr) else {
            return false;
        };
        let (job, ticket) = assignment.take_payload();
        let res = compute(job);
        let report = ticket.complete(res);
        let acted = self
            .pool
            .transition(KeyedEvent::WorkerCompleted(ChildReport::new(
                cid,
                report.into_inner(),
                at,
            )))
            .expect("complete");
        self.process_actions(acted);
        true
    }

    fn crash_worker(&mut self, addr: SimAddr, at: Instant) -> bool {
        if at > self.now {
            self.now = at;
        }
        let Some(&cid) = self.worker_creation_by_addr.get(&addr) else {
            return false;
        };
        // Drop any held assignment to simulate worker death
        let _ = self.in_flight.remove(&addr);
        let acted = self
            .pool
            .transition(KeyedEvent::WorkerStopped(ChildStopped::new(
                cid,
                Err(Crash::Failed),
                at,
            )))
            .expect("worker stopped");
        self.process_actions(acted);
        true
    }

    fn fire_due_timers(&mut self, up_to: Instant) {
        loop {
            let next_due = self
                .timers
                .iter()
                .filter(|(_, (_, _, fire_at))| *fire_at <= up_to)
                .min_by_key(|(_, (_, _, fire_at))| *fire_at)
                .map(|(&key, &(id, tgen, fire_at))| (key, id, tgen, fire_at));
            let Some((key, id, tgen, fire_at)) = next_due else {
                break;
            };
            self.timers.remove(&key);
            if fire_at > self.now {
                self.now = fire_at;
            }
            let acted = self
                .pool
                .transition(KeyedEvent::RestartElapsed(TimerElapsed::new(id, tgen)))
                .expect("timer elapsed");
            self.process_actions(acted);
        }
        if up_to > self.now {
            self.now = up_to;
        }
    }

    fn drain_outcomes(&mut self) -> Vec<KeyedOutcome<Key, usize, Job, Res>> {
        std::mem::take(&mut self.outcomes)
    }

    fn drain_lifecycle(&mut self) -> Vec<PoolLifecycle<usize>> {
        std::mem::take(&mut self.lifecycle)
    }

    fn drain_binding_replies(&mut self) -> Vec<BindingReply<SimAddr, Key, usize>> {
        std::mem::take(&mut self.binding_replies)
    }
}

/// Sans-IO driver state paired with an inferred `Active<FifoPool<...>>` (since
/// `ExactReplies` / `ReplyRoutes` are sealed internal marker types).
struct FifoState<Job, Res> {
    now: Instant,
    next_endpoint_id: u64,
    worker_creation_by_addr: BTreeMap<SimAddr, behavior::CreationId>,
    in_flight: BTreeMap<SimAddr, (behavior::CreationId, Assignment<Job>)>,
    timers: BTreeMap<u64, (TimerId, TimerGeneration, Instant)>,
    outcomes: Vec<FifoOutcome<usize, Job, Res>>,
    cancel_replies: Vec<FifoCancelReply>,
    lifecycle: Vec<PoolLifecycle<usize>>,
    last_step: Step<Never, Stopped>,
    reject_next_schedule: bool,
    reject_next_assignment: bool,
}

impl<Job, Res> FifoState<Job, Res> {
    fn new(now: Instant) -> Self {
        Self {
            now,
            next_endpoint_id: 2000,
            worker_creation_by_addr: BTreeMap::new(),
            in_flight: BTreeMap::new(),
            timers: BTreeMap::new(),
            outcomes: Vec::new(),
            cancel_replies: Vec::new(),
            lifecycle: Vec::new(),
            last_step: Step::Continue,
            reject_next_schedule: false,
            reject_next_assignment: false,
        }
    }

    fn drain_outcomes(&mut self) -> Vec<FifoOutcome<usize, Job, Res>> {
        std::mem::take(&mut self.outcomes)
    }

    fn drain_cancel_replies(&mut self) -> Vec<FifoCancelReply> {
        std::mem::take(&mut self.cancel_replies)
    }
}

macro_rules! fifo_process {
    ($pool:expr, $state:expr, $init_actions:expr) => {{
        let mut queue = VecDeque::new();
        let mut pending_actions = Some($init_actions);
        loop {
            if let Some(actions) = pending_actions.take() {
                $state.last_step = actions.become_;
                if !actions.creates.is_empty() {
                    let mut settled_vec = Vec::new();
                    for create in actions.creates {
                        let (id, _child, kind) = create.into_parts();
                        let addr = SimAddr($state.next_endpoint_id);
                        $state.next_endpoint_id += 1;
                        let endpoint = SimEndpoint {
                            addr,
                            epoch: id.get(),
                        };
                        $state.worker_creation_by_addr.insert(addr, id);
                        let actor = EstablishedActor::issued(SimInstalled {
                            endpoint,
                            _marker: PhantomData,
                        });
                        let committed = CommittedChild::<_, ChildHead>::new(id, kind, actor);
                        settled_vec.push(SettledItem::Attempted(ItemSettlement::Accepted(
                            ChildCreationOutcome::Established(committed),
                        )));
                    }
                    let cs = CreationsSettled::new(CreationSettlement::Settled(
                        settled_vec.into_iter().collect::<Creations<_>>(),
                    ));
                    queue.push_back(FifoEvent::WorkerCreationsSettled(cs));
                }

                for init_req in actions.sends.worker_initializations.into_requests() {
                    let report = init_req.resolve(WorkerInitializationOutcome::ReadyForStartup);
                    queue.push_back(FifoEvent::WorkerInitialization(report));
                }

                for start_req in actions.sends.worker_startups.into_requests() {
                    let started = start_req.started();
                    let (_permit, _plan, grant) = start_req.into_parts();
                    let ready = grant.resolve(Ok(()), $state.now);
                    queue.push_back(FifoEvent::WorkerStartupReported(started));
                    queue.push_back(FifoEvent::WorkerStartupReported(ready));
                }

                for delivery in actions.sends.customer_outcomes {
                    $state.outcomes.push(delivery.message);
                }

                for cancel in actions.sends.cancel_replies {
                    $state.cancel_replies.push(cancel.message);
                }

                for assign in actions.sends.worker_assignments.into_items() {
                    let reject = std::mem::take(&mut $state.reject_next_assignment);
                    let (captured, settlement) = settle_assign_worker(assign, reject);
                    if let Some((addr, assignment)) = captured {
                        let cid = *$state
                            .worker_creation_by_addr
                            .get(&addr)
                            .expect("worker exists");
                        let prev = $state.in_flight.insert(addr, (cid, assignment));
                        assert!(prev.is_none(), "double assignment to busy FIFO worker");
                    }
                    queue.push_back(FifoEvent::AssignmentSettled(settlement));
                }

                for prep in actions.sends.worker_preparations.into_items() {
                    let (started, starting) = prep.start();
                    queue.push_back(FifoEvent::WorkerPreparationStarted(SettledItem::Attempted(
                        ItemSettlement::Accepted(started),
                    )));
                    let finished = match starting
                        .accept(WorkerSubmission::immediate(SimWorker::new()))
                    {
                        std::ops::ControlFlow::Break(done) => done,
                        std::ops::ControlFlow::Continue(mut pending) => loop {
                            match pending.accept(WorkerSubmission::immediate(SimWorker::new())) {
                                std::ops::ControlFlow::Break(done) => break done,
                                std::ops::ControlFlow::Continue(next) => pending = next,
                            }
                        },
                    };
                    queue.push_back(FifoEvent::WorkerPreparationReturned(finished));
                }

                for sched in actions.sends.restart_schedules.into_items() {
                    if $state.reject_next_schedule {
                        $state.reject_next_schedule = false;
                        queue.push_back(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
                            ItemSettlement::Rejected {
                                item: sched,
                                reason: ScheduleAfterRejection::DeadlineOverflow,
                            },
                        )));
                    } else {
                        let fire_at = $state.now + sched.after;
                        $state
                            .timers
                            .insert(sched.id.0, (sched.id, sched.generation, fire_at));
                        queue.push_back(FifoEvent::RestartScheduleSettled(SettledItem::Attempted(
                            ItemSettlement::Accepted(TimerScheduled {
                                id: sched.id,
                                generation: sched.generation,
                            }),
                        )));
                    }
                }

                for lc in actions.sends.lifecycle {
                    $state.lifecycle.push(lc.message);
                }
            }

            if let Some(ev) = queue.pop_front() {
                pending_actions = Some($pool.transition(ev).expect("fifo transition"));
            } else {
                break;
            }
        }
    }};
}

macro_rules! fifo_start {
    ($job:ty, $res:ty, $workers:expr, $backlog:expr, $dwell:expr, $policy:expr, $recovery:expr, $now:expr) => {{
        let worker_count: usize = $workers;
        let roles = OrderedRoles::consecutive(NonZeroUsize::new(worker_count).unwrap());
        let config = FifoConfig {
            startup: StartupLimit::new(worker_count.max(1)).unwrap(),
            recovery: $recovery,
            backlog: BacklogCapacity::new($backlog),
            dwell: $dwell,
            interruption: $policy,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        };
        let lifecycle_dest = logical_recipient::<PoolLifecycle<usize>>(901);
        let pool_def = fifo_new(
            |_role: &usize| WorkerSubmission::immediate(SimWorker::<$job, $res>::new()),
            roles,
            config,
        )
        .publish_lifecycle(lifecycle_dest)
        .build()
        .ok()
        .expect("fifo build succeeds");
        let init = pool_def.initialize().expect("fifo init succeeds");
        let mut pool = init.behavior;
        let mut state = FifoState::<$job, $res>::new($now);
        fifo_process!(pool, state, init.actions);
        (pool, state)
    }};
}

macro_rules! fifo_submit {
    ($pool:expr, $state:expr, $sid:expr, $payload:expr, $admission:expr) => {{
        let adm: Admission = $admission;
        if adm.submitted_at > $state.now {
            $state.now = adm.submitted_at;
        }
        let customer = exact_recipient(600, 1);
        let cmd = FifoCommand::submit(SubmissionId::new($sid), $payload, customer, adm);
        let acted = $pool.receive(SimAddr(1), cmd).expect("fifo submit");
        fifo_process!($pool, $state, acted);
    }};
}

macro_rules! fifo_cancel {
    ($pool:expr, $state:expr, $job:expr) => {{
        let reply_to = exact_recipient(601, 1);
        let cmd = FifoCommand::cancel($job, reply_to);
        let acted = $pool.receive(SimAddr(1), cmd).expect("fifo cancel");
        fifo_process!($pool, $state, acted);
    }};
}

macro_rules! fifo_shutdown {
    ($pool:expr, $state:expr) => {{
        let acted = $pool
            .receive(SimAddr(1), FifoCommand::shutdown())
            .expect("fifo shutdown");
        fifo_process!($pool, $state, acted);
    }};
}

macro_rules! fifo_complete_first {
    ($pool:expr, $state:expr, $compute:expr, $at:expr) => {{
        let at_ts: Instant = $at;
        if at_ts > $state.now {
            $state.now = at_ts;
        }
        let maybe_addr = $state.in_flight.keys().next().copied();
        if let Some(addr) = maybe_addr {
            let (cid, assignment) = $state.in_flight.remove(&addr).unwrap();
            let (job, ticket) = assignment.take_payload();
            let res = ($compute)(job);
            let report = ticket.complete(res.clone());
            let acted = $pool
                .transition(FifoEvent::WorkerCompleted(ChildReport::new(
                    cid,
                    report.into_inner(),
                    at_ts,
                )))
                .expect("fifo complete");
            fifo_process!($pool, $state, acted);
            Some(res)
        } else {
            None
        }
    }};
}

macro_rules! fifo_crash_first {
    ($pool:expr, $state:expr, $at:expr) => {{
        let at_ts: Instant = $at;
        if at_ts > $state.now {
            $state.now = at_ts;
        }
        let maybe_addr = $state.in_flight.keys().next().copied();
        if let Some(addr) = maybe_addr {
            let (cid, _assignment) = $state.in_flight.remove(&addr).unwrap();
            let acted = $pool
                .transition(FifoEvent::WorkerStopped(ChildStopped::new(
                    cid,
                    Err(Crash::Failed),
                    at_ts,
                )))
                .expect("fifo worker stopped");
            fifo_process!($pool, $state, acted);
            true
        } else {
            false
        }
    }};
}

macro_rules! fifo_fire_due_timers {
    ($pool:expr, $state:expr, $up_to:expr) => {{
        let up_to_ts: Instant = $up_to;
        loop {
            let next_due = $state
                .timers
                .iter()
                .filter(|(_, (_, _, fire_at))| *fire_at <= up_to_ts)
                .min_by_key(|(_, (_, _, fire_at))| *fire_at)
                .map(|(&key, &(id, tgen, fire_at))| (key, id, tgen, fire_at));
            let Some((key, id, tgen, fire_at)) = next_due else {
                break;
            };
            $state.timers.remove(&key);
            if fire_at > $state.now {
                $state.now = fire_at;
            }
            let acted = $pool
                .transition(FifoEvent::RestartElapsed(TimerElapsed::new(id, tgen)))
                .expect("fifo timer elapsed");
            fifo_process!($pool, $state, acted);
        }
        if up_to_ts > $state.now {
            $state.now = up_to_ts;
        }
    }};
}

// --- Pool Attack 2A: KeyedPool EvictIdleLru Reference Model Proptest ---

fn select_mod_2(key: &u16) -> usize {
    usize::from(*key) % 2
}

fn select_mod_3(key: &u16) -> usize {
    usize::from(*key) % 3
}

fn select_always_0(_key: &u16) -> usize {
    0
}

#[derive(Clone, Debug)]
enum KeyedLruOp {
    Submit { key: u16, payload: u64 },
    CompleteRole { role: usize },
    Unbind { key: u16 },
}

#[derive(Clone, Debug)]
struct ModelKeyBinding {
    role: usize,
    generation: BindingGeneration,
    active_jobs: usize,
    /// Monotonic sequence when this binding became idle (or was last used if we track exact LRU).
    idle_order: u64,
}

#[derive(Clone, Debug)]
struct ModelRoleQueue {
    in_flight: Option<(u16, BindingGeneration, u64)>,
    /// Per-binding FIFO queues + Nagle round-robin flow ring (matching keyed pool per-binding flows)
    flow_ring: VecDeque<u64>,
    flow_queues: BTreeMap<u64, VecDeque<(u16, BindingGeneration, u64)>>,
    queued_count: usize,
}

impl ModelRoleQueue {
    fn new() -> Self {
        Self {
            in_flight: None,
            flow_ring: VecDeque::new(),
            flow_queues: BTreeMap::new(),
            queued_count: 0,
        }
    }

    fn enqueue(&mut self, key: u16, bgen: BindingGeneration, payload: u64) {
        let flow = bgen.get();
        let entry = self.flow_queues.entry(flow).or_default();
        if entry.is_empty() {
            self.flow_ring.push_back(flow);
        }
        entry.push_back((key, bgen, payload));
        self.queued_count += 1;
    }

    fn dequeue(&mut self) -> Option<(u16, BindingGeneration, u64)> {
        while let Some(flow) = self.flow_ring.pop_front() {
            if let Some(q) = self.flow_queues.get_mut(&flow) {
                if let Some(item) = q.pop_front() {
                    self.queued_count -= 1;
                    if !q.is_empty() {
                        self.flow_ring.push_back(flow);
                    } else {
                        self.flow_queues.remove(&flow);
                    }
                    return Some(item);
                }
            }
        }
        None
    }
}

fn keyed_lru_strategy() -> impl Strategy<Value = (usize, usize, usize, Vec<KeyedLruOp>)> {
    let op = prop_oneof![
        5 => (0u16..8, 1u64..10_000).prop_map(|(key, payload)| KeyedLruOp::Submit { key, payload }),
        4 => (0usize..3).prop_map(|role| KeyedLruOp::CompleteRole { role }),
        1 => (0u16..8).prop_map(|key| KeyedLruOp::Unbind { key }),
    ];
    (
        1usize..=3,
        1usize..=4,
        1usize..=4,
        prop::collection::vec(op, 35..=65),
    )
}

proptest! {
    #![proptest_config(red_proptest_config())]

    #[test]
    fn keyed_pool_evict_idle_lru_reference_model_proptest(
        (role_count, capacity, backlog, ops) in keyed_lru_strategy()
    ) {
        let selector: fn(&u16) -> usize = match role_count {
            1 => select_always_0,
            2 => select_mod_2,
            _ => select_mod_3,
        };
        let t0 = Instant::now();
        let mut harness = KeyedPoolHarness::<u16, u64, u64, RetryOnInterruption>::start(
            role_count,
            selector,
            backlog,
            BindingCapacity::new(capacity)
                .unwrap()
                .with_retention(KeyRetentionPolicy::EvictIdleLru),
            None,
            RetryOnInterruption,
            PoolRecovery::permanent(
                SimWorkerSource,
                RecoveryPolicy {
                    limit: RestartLimit::new(5, Duration::from_secs(60)),
                    delay: RestartRelease::immediate(),
                    failure: PoolFailureReaction::RetireRole,
                },
            ),
            t0,
        );

        // Map role index -> worker SimAddr (workers are created in declaration order 0..role_count).
        let worker_addrs: Vec<SimAddr> = harness.worker_creation_by_addr.keys().copied().collect();
        prop_assert_eq!(worker_addrs.len(), role_count);

        let mut bindings: BTreeMap<u16, ModelKeyBinding> = BTreeMap::new();
        let mut roles: Vec<ModelRoleQueue> = (0..role_count).map(|_| ModelRoleQueue::new()).collect();
        let mut next_sub_id = 1u64;
        let mut next_req_id = 1u64;
        let mut idle_clock = 0u64;
        let mut now = t0;

        for op in ops {
            now += Duration::from_millis(1);
            match op {
                KeyedLruOp::Submit { key, payload } => {
                    let sub_id = next_sub_id;
                    next_sub_id += 1;
                    harness.submit(sub_id, key, payload, now);
                    let outcomes = harness.drain_outcomes();
                    let lc = harness.drain_lifecycle();

                    let selected_role = if let Some(b) = bindings.get(&key) {
                        b.role
                    } else {
                        selector(&key)
                    };
                    let role_can_accept = roles[selected_role].in_flight.is_none()
                        || roles[selected_role].queued_count < backlog;

                    if bindings.contains_key(&key) {
                        // Existing binding: NEVER evicts!
                        prop_assert!(lc.is_empty(), "existing key submission must not evict");
                        if !role_can_accept {
                            prop_assert_eq!(outcomes.len(), 1);
                            match &outcomes[0] {
                                KeyedOutcome::Rejected {
                                    submission,
                                    key: rk,
                                    payload: rp,
                                    reason,
                                } => {
                                    prop_assert_eq!(*submission, SubmissionId::new(sub_id));
                                    prop_assert_eq!(*rk, key);
                                    prop_assert_eq!(*rp, payload);
                                    prop_assert_eq!(*reason, KeyedAdmissionRejection::RoleBacklogFull);
                                }
                                other => prop_assert!(false, "expected RoleBacklogFull, got {:?}", std::mem::discriminant(other)),
                            }
                        } else {
                            prop_assert_eq!(outcomes.len(), 1);
                            let KeyedOutcome::Accepted { submission, binding, .. } = &outcomes[0] else {
                                prop_assert!(false, "expected Accepted");
                                unreachable!();
                            };
                            prop_assert_eq!(*submission, SubmissionId::new(sub_id));
                            let b = bindings.get_mut(&key).unwrap();
                            prop_assert_eq!(binding.generation(), &b.generation);
                            prop_assert_eq!(*binding.role(), b.role);
                            b.active_jobs += 1;
                            if roles[selected_role].in_flight.is_none() {
                                roles[selected_role].in_flight = Some((key, b.generation.clone(), payload));
                            } else {
                                roles[selected_role].enqueue(key, b.generation.clone(), payload);
                            }
                        }
                    } else {
                        // Unbound key!
                        if !role_can_accept {
                            // Rejection for another reason MUST evict NOTHING!
                            prop_assert!(
                                lc.is_empty(),
                                "rejected submission (RoleBacklogFull) must NEVER evict an idle binding!"
                            );
                            prop_assert_eq!(outcomes.len(), 1);
                            match &outcomes[0] {
                                KeyedOutcome::Rejected { reason, key: rk, payload: rp, .. } => {
                                    prop_assert_eq!(*rk, key);
                                    prop_assert_eq!(*rp, payload);
                                    // Either RoleBacklogFull or BindingCapacityExhausted if all active
                                    let all_active = bindings.len() == capacity
                                        && bindings.values().all(|b| b.active_jobs > 0);
                                    if !all_active {
                                        prop_assert_eq!(*reason, KeyedAdmissionRejection::RoleBacklogFull);
                                    } else {
                                        prop_assert!(
                                            *reason == KeyedAdmissionRejection::BindingCapacityExhausted
                                                || *reason == KeyedAdmissionRejection::RoleBacklogFull
                                        );
                                    }
                                }
                                _ => prop_assert!(false, "expected Rejected"),
                            }
                        } else if bindings.len() == capacity {
                            // Find oldest idle binding!
                            let oldest_idle = bindings
                                .iter()
                                .filter(|(_, b)| b.active_jobs == 0)
                                .min_by_key(|(_, b)| b.idle_order)
                                .map(|(&k, b)| (k, b.generation.clone()));

                            match oldest_idle {
                                None => {
                                    // All C bindings are simultaneously active -> MUST reject cleanly!
                                    prop_assert!(lc.is_empty(), "must NEVER evict an active binding!");
                                    prop_assert_eq!(outcomes.len(), 1);
                                    match &outcomes[0] {
                                        KeyedOutcome::Rejected { key: rk, payload: rp, reason, .. } => {
                                            prop_assert_eq!(*rk, key);
                                            prop_assert_eq!(*rp, payload);
                                            prop_assert_eq!(*reason, KeyedAdmissionRejection::BindingCapacityExhausted);
                                        }
                                        _ => prop_assert!(false, "expected BindingCapacityExhausted"),
                                    }
                                }
                                Some((evict_key, evict_gen)) => {
                                    // MUST evict exact oldest idle binding and admit new key!
                                    prop_assert_eq!(lc.len(), 1, "expected exactly 1 BindingEvicted");
                                    prop_assert_eq!(
                                        lc[0].event(),
                                        PoolLifecycleEvent::BindingEvicted {
                                            generation: &evict_gen,
                                        }
                                    );
                                    bindings.remove(&evict_key);

                                    prop_assert_eq!(outcomes.len(), 1);
                                    let KeyedOutcome::Accepted { submission, binding, .. } = &outcomes[0] else {
                                        prop_assert!(false, "expected Accepted after LRU eviction");
                                        unreachable!();
                                    };
                                    prop_assert_eq!(*submission, SubmissionId::new(sub_id));
                                    prop_assert_eq!(*binding.role(), selected_role);
                                    let new_gen = binding.generation().clone();
                                    bindings.insert(
                                        key,
                                        ModelKeyBinding {
                                            role: selected_role,
                                            generation: new_gen.clone(),
                                            active_jobs: 1,
                                            idle_order: 0,
                                        },
                                    );
                                    if roles[selected_role].in_flight.is_none() {
                                        roles[selected_role].in_flight = Some((key, new_gen, payload));
                                    } else {
                                        roles[selected_role].enqueue(key, new_gen, payload);
                                    }
                                }
                            }
                        } else {
                            // Room in binding table -> no eviction!
                            prop_assert!(lc.is_empty());
                            prop_assert_eq!(outcomes.len(), 1);
                            let KeyedOutcome::Accepted { submission, binding, .. } = &outcomes[0] else {
                                prop_assert!(false, "expected Accepted");
                                unreachable!();
                            };
                            prop_assert_eq!(*submission, SubmissionId::new(sub_id));
                            prop_assert_eq!(*binding.role(), selected_role);
                            let new_gen = binding.generation().clone();
                            bindings.insert(
                                key,
                                ModelKeyBinding {
                                    role: selected_role,
                                    generation: new_gen.clone(),
                                    active_jobs: 1,
                                    idle_order: 0,
                                },
                            );
                            if roles[selected_role].in_flight.is_none() {
                                roles[selected_role].in_flight = Some((key, new_gen, payload));
                            } else {
                                roles[selected_role].enqueue(key, new_gen, payload);
                            }
                        }
                    }
                }
                KeyedLruOp::CompleteRole { role } => {
                    let r = role % role_count;
                    let worker_addr = worker_addrs[r];
                    let completed = harness.complete_worker(worker_addr, |p| p * 2, now);
                    let outcomes = harness.drain_outcomes();
                    let lc = harness.drain_lifecycle();
                    prop_assert!(lc.is_empty());

                    match roles[r].in_flight.take() {
                        None => {
                            prop_assert!(!completed);
                            prop_assert!(outcomes.is_empty());
                        }
                        Some((k, bgen, payload)) => {
                            prop_assert!(completed);
                            prop_assert_eq!(outcomes.len(), 1);
                            match &outcomes[0] {
                                KeyedOutcome::Completed {
                                    binding,
                                    worker_result,
                                    ..
                                } => {
                                    prop_assert_eq!(binding.generation(), &bgen);
                                    prop_assert_eq!(*binding.role(), r);
                                    prop_assert_eq!(*worker_result, payload * 2);
                                }
                                _ => prop_assert!(false, "expected Completed"),
                            }
                            if let Some(b) = bindings.get_mut(&k) {
                                if b.generation == bgen {
                                    b.active_jobs -= 1;
                                    if b.active_jobs == 0 {
                                        idle_clock += 1;
                                        b.idle_order = idle_clock;
                                    }
                                }
                            }
                            // Next queued job on role `r` dispatches immediately
                            if let Some(next_job) = roles[r].dequeue() {
                                roles[r].in_flight = Some(next_job);
                            }
                        }
                    }
                }
                KeyedLruOp::Unbind { key } => {
                    if let Some(b) = bindings.get(&key) {
                        let expected_gen = b.generation.clone();
                        let req_id = next_req_id;
                        next_req_id += 1;
                        harness.unbind(req_id, key, BindingExpectation::Exact(expected_gen.clone()));
                        let replies = harness.drain_binding_replies();
                        prop_assert_eq!(replies.len(), 1);
                        match &replies[0] {
                            BindingReply::Unbound { request, key: uk, removed } => {
                                prop_assert_eq!(*request, BindingRequestId::new(req_id));
                                prop_assert_eq!(*uk, key);
                                prop_assert_eq!(removed.generation(), &expected_gen);
                            }
                            _ => prop_assert!(false, "expected Unbound"),
                        }
                        bindings.remove(&key);
                    }
                }
            }
            // Invariant: model never exceeds binding capacity
            prop_assert!(bindings.len() <= capacity);
        }
    }
}

#[test]
fn keyed_pool_evict_idle_lru_adversarial_edge_cases() {
    let t0 = Instant::now();
    // 2 roles: key % 2. Capacity = 2, backlog = 1.
    let mut harness = KeyedPoolHarness::<u16, AffineJob, u64, FailOnInterruption>::start(
        2,
        select_mod_2,
        1,
        BindingCapacity::new(2)
            .unwrap()
            .with_retention(KeyRetentionPolicy::EvictIdleLru),
        Some(QueueDwell::new(Duration::from_millis(100)).unwrap()),
        FailOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(5, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0,
    );
    let workers: Vec<SimAddr> = harness.worker_creation_by_addr.keys().copied().collect();
    assert_eq!(workers.len(), 2);

    // Case 1: Long-running job K0 (role 0, submitted t0, finishes t0+40ms) vs
    // short job K1 (role 1, submitted t0+10ms, finishes t0+20ms).
    // K1 has been idle longer (since t0+20ms) than K0 (since t0+40ms).
    // Admitting K2 MUST evict K1, NOT K0!
    harness.submit(1, 0, AffineJob::new(1, "k0"), t0);
    let KeyedOutcome::Accepted { binding: b0, .. } = harness.drain_outcomes().pop().unwrap() else {
        panic!("k0 accepted");
    };
    let gen0 = b0.generation().clone();

    harness.submit(
        2,
        1,
        AffineJob::new(2, "k1"),
        t0 + Duration::from_millis(10),
    );
    let KeyedOutcome::Accepted { binding: b1, .. } = harness.drain_outcomes().pop().unwrap() else {
        panic!("k1 accepted");
    };
    let gen1 = b1.generation().clone();

    // K1 completes FIRST at t0+20ms -> becomes idle first!
    assert!(harness.complete_worker(workers[1], |j| j.id, t0 + Duration::from_millis(20)));
    let _ = harness.drain_outcomes();

    // K0 completes SECOND at t0+40ms -> becomes idle later!
    assert!(harness.complete_worker(workers[0], |j| j.id, t0 + Duration::from_millis(40)));
    let _ = harness.drain_outcomes();

    // Now submit K2 at t0+50ms -> MUST evict K1 (idle since t0+20ms), NOT K0 (idle since t0+40ms)!
    harness.submit(
        3,
        2,
        AffineJob::new(3, "k2"),
        t0 + Duration::from_millis(50),
    );
    let lc = harness.drain_lifecycle();
    assert_eq!(lc.len(), 1);
    assert_eq!(
        lc[0].event(),
        PoolLifecycleEvent::BindingEvicted { generation: &gen1 },
        "longest-idle binding K1 (idle since 20ms) must be evicted before K0 (idle since 40ms)!"
    );
    let KeyedOutcome::Accepted { binding: b2, .. } = harness.drain_outcomes().pop().unwrap() else {
        panic!("k2 accepted");
    };
    let gen2 = b2.generation().clone();

    // Case 2: K2 is assigned on role 0; submit K0 (also role 0!) so K0 is QUEUED (filling role 0's backlog=1!).
    // Now BOTH K0 (queued) and K2 (assigned) are active!
    harness.submit(
        4,
        0,
        AffineJob::new(4, "k0_queued"),
        t0 + Duration::from_millis(55),
    );
    let KeyedOutcome::Accepted {
        binding: b0_check, ..
    } = harness.drain_outcomes().pop().unwrap()
    else {
        panic!("k0 still bound and accepted into backlog");
    };
    assert_eq!(
        b0_check.generation(),
        &gen0,
        "K0 was not evicted and kept exact gen0"
    );
    assert!(harness.drain_lifecycle().is_empty());

    // Submit K3 (role 1, worker 1 is IDLE!) -> all C=2 bindings (K0 queued, K2 assigned) are active!
    // MUST reject with BindingCapacityExhausted, returning K3 and payload intact, evicting NOTHING!
    harness.submit(
        5,
        3,
        AffineJob::new(5, "k3_blocked"),
        t0 + Duration::from_millis(60),
    );
    assert!(harness.drain_lifecycle().is_empty());
    let KeyedOutcome::Rejected {
        key,
        payload,
        reason,
        ..
    } = harness.drain_outcomes().pop().unwrap()
    else {
        panic!("k3 must be rejected while all C bindings are active");
    };
    assert_eq!(key, 3);
    assert_eq!(payload, AffineJob::new(5, "k3_blocked"));
    assert_eq!(reason, KeyedAdmissionRejection::BindingCapacityExhausted);

    // Case 3: Crash worker 0 (holding K2) under FailOnInterruption -> K2 gets AssignedFailed,
    // worker 0 recovers and receives queued K0! K2 is now IDLE!
    assert!(harness.crash_worker(workers[0], t0 + Duration::from_millis(70)));
    let crash_outcomes = harness.drain_outcomes();
    assert!(
        crash_outcomes.iter().any(|o| matches!(
            o,
            KeyedOutcome::AssignedFailed {
                reason: KeyedAssignedReturnReason::WorkerStopped,
                ..
            }
        )),
        "FailOnInterruption must fail K2 when worker 0 crashes"
    );
    // Clear lifecycle from restart
    let _ = harness.drain_lifecycle();

    // Now K2 MUST be idle (active count was decremented on AssignedFailed!) so K3 MUST evict K2!
    harness.submit(
        6,
        3,
        AffineJob::new(6, "k3_admitted"),
        t0 + Duration::from_millis(75),
    );
    let lc_evict_k2 = harness.drain_lifecycle();
    assert_eq!(lc_evict_k2.len(), 1);
    assert_eq!(
        lc_evict_k2[0].event(),
        PoolLifecycleEvent::BindingEvicted { generation: &gen2 },
        "after AssignedFailed, K2 must be idle and evictable"
    );
    let k3_admitted_out = harness.drain_outcomes().pop().unwrap();
    assert!(matches!(k3_admitted_out, KeyedOutcome::Accepted { .. }));

    // Case 4: Rejection for ANOTHER reason (RoleBacklogFull) evicts NOTHING!
    // Complete K3 (role 1) so K3 is idle; keep K0 active on role 0 (the recovered worker) and fill role 0 backlog with K0 again.
    assert!(harness.complete_worker(workers[1], |j| j.id, t0 + Duration::from_millis(80)));
    let _ = harness.drain_outcomes();
    // Submit another K0 to fill role 0's backlog=1 (K0 is assigned on role 0's new worker + 1 queued on role 0)
    harness.submit(
        7,
        0,
        AffineJob::new(7, "k0_fill_backlog"),
        t0 + Duration::from_millis(81),
    );
    let k0_backlog_out = harness.drain_outcomes().pop().unwrap();
    assert!(matches!(k0_backlog_out, KeyedOutcome::Accepted { .. }));
    // Now K3 is IDLE, K0 fills role 0's backlog. Submit unbound K4 (role 0 = 4 % 2 -> RoleBacklogFull!).
    // Must reject with RoleBacklogFull AND evict NOTHING (K3 MUST stay bound)!
    harness.submit(
        8,
        4,
        AffineJob::new(8, "k4_backlog_full"),
        t0 + Duration::from_millis(82),
    );
    assert!(
        harness.drain_lifecycle().is_empty(),
        "submission rejected by RoleBacklogFull must NOT evict idle binding K3!"
    );
    let KeyedOutcome::Rejected {
        key: k4,
        payload: p4,
        reason: r4,
        ..
    } = harness.drain_outcomes().pop().unwrap()
    else {
        panic!("K4 must reject with RoleBacklogFull");
    };
    assert_eq!(k4, 4);
    assert_eq!(p4, AffineJob::new(8, "k4_backlog_full"));
    assert_eq!(r4, KeyedAdmissionRejection::RoleBacklogFull);
}

#[test]
fn keyed_pool_evict_idle_lru_unknown_role_evicts_nothing_and_dwell_clears_active_count() {
    fn bad_for_99(key: &u16) -> usize {
        if *key == 99 { 7 } else { 0 }
    }
    let t0 = Instant::now();
    let mut harness = KeyedPoolHarness::<u16, u64, u64, RetryOnInterruption>::start(
        1,
        bad_for_99,
        2,
        BindingCapacity::new(1)
            .unwrap()
            .with_retention(KeyRetentionPolicy::EvictIdleLru),
        Some(QueueDwell::new(Duration::from_millis(50)).unwrap()),
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(2, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0,
    );
    let worker = *harness.worker_creation_by_addr.keys().next().unwrap();

    // Bind K1 and make it idle.
    harness.submit(1, 1, 10, t0);
    let KeyedOutcome::Accepted { binding: b1, .. } = harness.drain_outcomes().pop().unwrap() else {
        panic!("K1 accepted");
    };
    let gen1 = b1.generation().clone();
    assert!(harness.complete_worker(worker, |x| x, t0 + Duration::from_millis(5)));
    let _ = harness.drain_outcomes();

    // Submit K99 whose selector returns unknown role 7 -> MUST reject UnknownSelectedRole and EVICT NOTHING!
    harness.submit(2, 99, 99, t0 + Duration::from_millis(10));
    assert!(
        harness.drain_lifecycle().is_empty(),
        "UnknownSelectedRole rejection must not evict idle K1"
    );
    let k99_out = harness.drain_outcomes().pop().unwrap();
    assert!(matches!(
        k99_out,
        KeyedOutcome::Rejected {
            reason: KeyedAdmissionRejection::UnknownSelectedRole,
            ..
        }
    ));
    // Verify K1 STILL holds gen1!
    harness.submit(3, 1, 11, t0 + Duration::from_millis(15));
    let KeyedOutcome::Accepted {
        binding: b1_again, ..
    } = harness.drain_outcomes().pop().unwrap()
    else {
        panic!("K1 accepted again");
    };
    assert_eq!(b1_again.generation(), &gen1);

    // Queue a second K1 job at t0+20ms (expires at t0+70ms). Complete first job at t0+25ms? No, keep first job
    // busy until t0+80ms so second job expires via DwellExceeded at t0+70ms!
    harness.submit(4, 1, 12, t0 + Duration::from_millis(20));
    let _ = harness.drain_outcomes();
    harness.fire_due_timers(t0 + Duration::from_millis(70));
    let expired = harness.drain_outcomes();
    assert_eq!(expired.len(), 1);
    assert!(matches!(
        &expired[0],
        KeyedOutcome::ReturnedQueued {
            payload: 12,
            reason: KeyedQueuedReturnReason::DwellExceeded,
            ..
        }
    ));
    // Complete first job at t0+75ms -> K1's active count MUST be 0 (not 1 leaked by DwellExceeded!).
    assert!(harness.complete_worker(worker, |x| x, t0 + Duration::from_millis(75)));
    let _ = harness.drain_outcomes();

    // Now K2 MUST be able to evict K1!
    harness.submit(5, 2, 20, t0 + Duration::from_millis(80));
    let lc = harness.drain_lifecycle();
    assert_eq!(lc.len(), 1);
    assert_eq!(
        lc[0].event(),
        PoolLifecycleEvent::BindingEvicted { generation: &gen1 }
    );
    let k2_evict_out = harness.drain_outcomes().pop().unwrap();
    assert!(matches!(k2_evict_out, KeyedOutcome::Accepted { .. }));
}

// --- Pool Attack 2B: DwellExceeded Exact Threshold (`<` vs `>=`) & Timer Expiry ---

#[test]
fn pool_dwell_exceeded_exact_threshold_fifo_and_keyed() {
    assert_eq!(QueueDwell::new(Duration::ZERO), Err(ZeroDwell));
    let limit = Duration::from_millis(100);
    let dwell = QueueDwell::new(limit).unwrap();
    assert_eq!(dwell.limit(), limit);

    let t0 = Instant::now();

    // --- 1. FifoPool: elapsed == limit - 1ns MUST ASSIGN; elapsed == limit MUST EXPIRE ---
    let (mut fifo_pool, mut fifo) = fifo_start!(
        u64,
        u64,
        1,
        4,
        Some(dwell),
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(2, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0
    );

    // Occupy the sole worker with job 1 at t0
    fifo_submit!(fifo_pool, fifo, 1, 100, Admission::at(t0));
    let _ = fifo.drain_outcomes();

    // Queue job 2 at t0 (expires at t0 + 100ms)
    fifo_submit!(fifo_pool, fifo, 2, 200, Admission::at(t0));
    let _ = fifo.drain_outcomes();

    // Worker completes job 1 at `t0 + limit - 1ns` -> elapsed < limit -> job 2 MUST BE ASSIGNED!
    let just_before = t0 + limit - Duration::from_nanos(1);
    assert_eq!(
        fifo_complete_first!(fifo_pool, fifo, |x| x + 1, just_before),
        Some(101)
    );
    let out1 = fifo.drain_outcomes();
    assert_eq!(out1.len(), 1);
    assert_eq!(out1[0].kind(), FifoOutcomeKind::Completed);
    assert_eq!(
        fifo.in_flight.len(),
        1,
        "job 2 must be assigned at elapsed = limit - 1ns!"
    );

    // While job 2 is busy, queue job 3 at `t_q3 = t0 + 100ms` (expires at `t0 + 200ms`)
    // and job 4 at `t_q4 = t0 + 150ms` (expires at `t0 + 250ms`).
    let t_q3 = t0 + Duration::from_millis(100);
    let t_q4 = t0 + Duration::from_millis(150);
    fifo_submit!(fifo_pool, fifo, 3, 300, Admission::at(t_q3));
    fifo_submit!(fifo_pool, fifo, 4, 400, Admission::at(t_q4));
    let _ = fifo.drain_outcomes();

    // Worker completes job 2 at EXACT `t_q3 + limit` (`elapsed == limit`)!
    // Job 3 MUST return DwellExceeded BEFORE assigning a worker, and job 4 MUST be assigned!
    let exact_boundary = t_q3 + limit;
    assert_eq!(
        fifo_complete_first!(fifo_pool, fifo, |x| x + 1, exact_boundary),
        Some(201)
    );
    let out2 = fifo.drain_outcomes();
    let mut saw_completed = false;
    let mut saw_dwell_300 = false;
    for o in out2 {
        match o.kind() {
            FifoOutcomeKind::Completed => {
                let (_, res) = o.into_completed().ok().expect("completed");
                assert_eq!(res, 201);
                saw_completed = true;
            }
            FifoOutcomeKind::ReturnedQueued => {
                let (_, payload, reason) = o.into_returned_queued().ok().expect("returned queued");
                assert_eq!(payload, 300);
                assert_eq!(reason, QueuedReturnReason::DwellExceeded);
                saw_dwell_300 = true;
            }
            other => panic!("unexpected outcome at exact boundary: {:?}", other),
        }
    }
    assert!(
        saw_completed && saw_dwell_300,
        "job 3 must expire at elapsed == limit"
    );

    // Verify job 4 is what got assigned to the worker!
    assert_eq!(
        fifo_complete_first!(
            fifo_pool,
            fifo,
            |x| x,
            exact_boundary + Duration::from_millis(1)
        ),
        Some(400)
    );
    let _ = fifo.drain_outcomes();

    // --- 2. FifoPool timer-only expiry while worker is stuck, plus chained re-arming ---
    let t_stuck = exact_boundary + Duration::from_millis(50);
    fifo_submit!(fifo_pool, fifo, 5, 500, Admission::at(t_stuck)); // occupies worker forever
    fifo_submit!(
        fifo_pool,
        fifo,
        6,
        600,
        Admission::at(t_stuck + Duration::from_millis(10))
    ); // expires t_stuck + 110ms
    fifo_submit!(
        fifo_pool,
        fifo,
        7,
        700,
        Admission::at(t_stuck + Duration::from_millis(40))
    ); // expires t_stuck + 140ms
    let _ = fifo.drain_outcomes();

    // Advance timer to t_stuck + 110ms -> ONLY job 6 expires!
    fifo_fire_due_timers!(fifo_pool, fifo, t_stuck + Duration::from_millis(110));
    let out_t1 = fifo.drain_outcomes();
    assert_eq!(out_t1.len(), 1);
    let (_, p6, r6) = out_t1
        .into_iter()
        .next()
        .unwrap()
        .into_returned_queued()
        .ok()
        .expect("dwell");
    assert_eq!((p6, r6), (600, QueuedReturnReason::DwellExceeded));

    // Advance timer to t_stuck + 140ms -> job 7 expires via re-armed timer!
    fifo_fire_due_timers!(fifo_pool, fifo, t_stuck + Duration::from_millis(140));
    let out_t2 = fifo.drain_outcomes();
    assert_eq!(out_t2.len(), 1);
    let (_, p7, r7) = out_t2
        .into_iter()
        .next()
        .unwrap()
        .into_returned_queued()
        .ok()
        .expect("dwell");
    assert_eq!((p7, r7), (700, QueuedReturnReason::DwellExceeded));

    // --- 3. KeyedPool: exact `<` vs `>=` boundary & multi-role earliest-deadline rescheduling ---
    let mut keyed = KeyedPoolHarness::<u16, u64, u64, RetryOnInterruption>::start(
        2,
        select_mod_2,
        4,
        BindingCapacity::new(8).unwrap(),
        Some(dwell),
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(2, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0,
    );
    let kw: Vec<SimAddr> = keyed.worker_creation_by_addr.keys().copied().collect();

    // Occupy role 0 and role 1
    keyed.submit(1, 0, 10, t0);
    keyed.submit(2, 1, 11, t0);
    let _ = keyed.drain_outcomes();

    // Role 0 queues job 20 at t0 (expires t0 + 100ms)
    keyed.submit(3, 0, 20, t0);
    let _ = keyed.drain_outcomes();
    // Role 0 finishes at t0 + 100ms - 1ns -> job 20 MUST BE ASSIGNED!
    assert!(keyed.complete_worker(kw[0], |x| x, t0 + limit - Duration::from_nanos(1)));
    let _ = keyed.drain_outcomes();
    assert!(
        keyed.in_flight.contains_key(&kw[0]),
        "KeyedPool must assign at elapsed = limit - 1ns"
    );

    // Role 0 queues job 30 at t0 + 100ms (expires t0 + 200ms)
    // Role 0 queues job 40 at t0 + 150ms (expires t0 + 250ms)
    keyed.submit(4, 0, 30, t0 + Duration::from_millis(100));
    keyed.submit(5, 0, 40, t0 + Duration::from_millis(150));
    let _ = keyed.drain_outcomes();

    // Role 0 completes job 20 at EXACT t0 + 200ms (`elapsed == limit` for job 30)!
    // Job 30 MUST expire as DwellExceeded and job 40 MUST be assigned!
    assert!(keyed.complete_worker(kw[0], |x| x, t0 + Duration::from_millis(200)));
    let kout = keyed.drain_outcomes();
    assert!(kout.iter().any(|o| matches!(
        o,
        KeyedOutcome::ReturnedQueued {
            payload: 30,
            reason: KeyedQueuedReturnReason::DwellExceeded,
            ..
        }
    )));
    assert!(kout.iter().any(|o| matches!(
        o,
        KeyedOutcome::Completed {
            worker_result: 20,
            ..
        }
    )));
    // Complete job 40 to prove it was assigned!
    assert!(keyed.complete_worker(kw[0], |x| x, t0 + Duration::from_millis(205)));
    let kout40 = keyed.drain_outcomes();
    assert!(kout40.iter().any(|o| matches!(
        o,
        KeyedOutcome::Completed {
            worker_result: 40,
            ..
        }
    )));
}

#[test]
fn pool_dwell_ignores_stale_timers_after_normal_expiry() {
    let limit = Duration::from_millis(50);
    let t0 = Instant::now();
    let (mut fifo_pool, mut fifo) = fifo_start!(
        u64,
        u64,
        1,
        1,
        Some(QueueDwell::new(limit).unwrap()),
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(2, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0
    );

    // Job 1 occupies worker, Job 2 fills the sole backlog slot at t0 (expires at t0 + 50ms).
    fifo_submit!(fifo_pool, fifo, 1, 1, Admission::at(t0));
    fifo_submit!(fifo_pool, fifo, 2, 2, Admission::at(t0));
    let _ = fifo.drain_outcomes();
    let (stale_id, stale_gen) = fifo
        .timers
        .values()
        .next()
        .map(|&(id, tgen, _)| (id, tgen))
        .expect("dwell timer armed");

    // Fire due timer at t0 + 50ms -> Job 2 expires via DwellExceeded and frees backlog!
    fifo_fire_due_timers!(fifo_pool, fifo, t0 + limit);
    let expired = fifo.drain_outcomes();
    assert_eq!(expired.len(), 1);
    let (_, p2, r2) = expired
        .into_iter()
        .next()
        .unwrap()
        .into_returned_queued()
        .ok()
        .expect("dwell");
    assert_eq!((p2, r2), (2, QueuedReturnReason::DwellExceeded));

    // Submit Job 3 at t0 + 60ms -> ACCEPTED!
    fifo_submit!(
        fifo_pool,
        fifo,
        3,
        3,
        Admission::at(t0 + Duration::from_millis(60))
    );
    let adm = fifo.drain_outcomes();
    assert_eq!(adm.len(), 1);
    let (s3, _) = adm
        .into_iter()
        .next()
        .unwrap()
        .into_accepted()
        .ok()
        .expect("accepted");
    assert_eq!(s3, SubmissionId::new(3));

    // Deliver the STALE timer from Job 2 while Job 3 is NOT yet expired (t0 + 60ms < t0 + 110ms)!
    // Must NOT prematurely expire Job 3!
    let acted = fifo_pool
        .transition(FifoEvent::RestartElapsed(TimerElapsed::new(
            stale_id, stale_gen,
        )))
        .unwrap();
    fifo_process!(fifo_pool, fifo, acted);
    assert!(
        fifo.drain_outcomes().is_empty(),
        "stale dwell timer must NOT expire newly queued job 3!"
    );

    // Complete Job 1 at t0 + 70ms -> Job 3 MUST be assigned and complete!
    assert_eq!(
        fifo_complete_first!(fifo_pool, fifo, |x| x, t0 + Duration::from_millis(70)),
        Some(1)
    );
    let _ = fifo.drain_outcomes();
    assert_eq!(
        fifo_complete_first!(fifo_pool, fifo, |x| x, t0 + Duration::from_millis(75)),
        Some(3)
    );
    let _ = fifo.drain_outcomes();
}

// --- Pool Attack 2C: Nagle FairQueue (100 noisy vs 4 quiet + 256-case proptest!) ---

#[test]
fn fifo_pool_nagle_fair_queue_100_noisy_vs_4_quiet() {
    let t0 = Instant::now();
    let (mut fifo_pool, mut fifo) = fifo_start!(
        (u64, u64),
        (u64, u64),
        1,
        150,
        None,
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(2, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0
    );

    // Occupy sole worker with sentinel job (0, 0)
    fifo_submit!(
        fifo_pool,
        fifo,
        0,
        (0, 0),
        Admission {
            submitted_at: t0,
            flow: FlowId::SHARED
        }
    );
    let _ = fifo.drain_outcomes();

    // Noisy flow 1 submits 100 queued jobs BEFORE any quiet flow arrives!
    let mut sub_id = 1u64;
    for seq in 0u64..100 {
        fifo_submit!(
            fifo_pool,
            fifo,
            sub_id,
            (1, seq),
            Admission {
                submitted_at: t0,
                flow: FlowId::new(1),
            }
        );
        sub_id += 1;
    }

    // 4 quiet flows (2, 3, 4, 5) each submit 1 job AFTER the 100 noisy jobs!
    for quiet_flow in 2u64..=5 {
        fifo_submit!(
            fifo_pool,
            fifo,
            sub_id,
            (quiet_flow, 0),
            Admission {
                submitted_at: t0,
                flow: FlowId::new(quiet_flow),
            }
        );
        sub_id += 1;
    }
    let _ = fifo.drain_outcomes();

    // Finish sentinel job (0, 0) -> triggers first dequeue from FairQueue
    assert_eq!(
        fifo_complete_first!(fifo_pool, fifo, |x| x, t0),
        Some((0, 0))
    );
    let _ = fifo.drain_outcomes();

    // Drain all 104 queued jobs and record exact dispatch order!
    let mut dispatch_order = Vec::new();
    while let Some(job) = fifo_complete_first!(fifo_pool, fifo, |x| x, t0) {
        dispatch_order.push(job);
        let _ = fifo.drain_outcomes();
    }
    assert_eq!(dispatch_order.len(), 104);

    // Proof 1: Exact per-flow FIFO for noisy flow 1 (0..100)
    let noisy_seqs: Vec<u64> = dispatch_order
        .iter()
        .filter(|&&(f, _)| f == 1)
        .map(|&(_, s)| s)
        .collect();
    assert_eq!(noisy_seqs, (0u64..100).collect::<Vec<_>>());

    // Proof 2: Nagle round-robin bound — ALL 4 quiet flows MUST run in the first 5 dispatches
    // (at most 1 round of active flows: `[noisy#0, quiet#2, quiet#3, quiet#4, quiet#5]`)!
    assert_eq!(
        &dispatch_order[..5],
        &[(1, 0), (2, 0), (3, 0), (4, 0), (5, 0)],
        "quiet flows must wait behind at most 1 round of active flows!"
    );

    // Proof 3: Dynamic mid-drain arrival — quiet flow arriving while noisy flow has 50 jobs left
    // gets served within 1 round!
    fifo_submit!(fifo_pool, fifo, sub_id, (0, 1), Admission::at(t0));
    sub_id += 1;
    for seq in 0u64..50 {
        fifo_submit!(
            fifo_pool,
            fifo,
            sub_id,
            (10, seq),
            Admission {
                submitted_at: t0,
                flow: FlowId::new(10),
            }
        );
        sub_id += 1;
    }
    let _ = fifo.drain_outcomes();
    // Complete sentinel -> (10, 0) dispatches
    assert_eq!(
        fifo_complete_first!(fifo_pool, fifo, |x| x, t0),
        Some((0, 1))
    );
    // Complete 5 noisy jobs -> now quiet flow 20 arrives!
    for expected in 0u64..5 {
        assert_eq!(
            fifo_complete_first!(fifo_pool, fifo, |x| x, t0),
            Some((10, expected))
        );
    }
    fifo_submit!(
        fifo_pool,
        fifo,
        sub_id,
        (20, 0),
        Admission {
            submitted_at: t0,
            flow: FlowId::new(20),
        }
    );
    let _ = fifo.drain_outcomes();
    // Finish currently running (10, 5) -> next two completions MUST include (20, 0)!
    assert_eq!(
        fifo_complete_first!(fifo_pool, fifo, |x| x, t0),
        Some((10, 5))
    );
    let next_two = [
        fifo_complete_first!(fifo_pool, fifo, |x| x, t0).unwrap(),
        fifo_complete_first!(fifo_pool, fifo, |x| x, t0).unwrap(),
    ];
    assert!(
        next_two.contains(&(20, 0)),
        "mid-drain quiet flow must be served within 1 round, got {:?}",
        next_two
    );
}

#[test]
fn keyed_pool_per_binding_fair_queue_50_noisy_vs_4_quiet() {
    let t0 = Instant::now();
    // 1 shared role (select_always_0), capacity 8, backlog 80.
    // All keys pass Admission::at(t0) (FlowId::SHARED) — KeyedPool MUST ignore admission.flow
    // and enforce per-binding Nagle fairness!
    let mut keyed = KeyedPoolHarness::<u16, (u16, u64), (u16, u64), RetryOnInterruption>::start(
        1,
        select_always_0,
        80,
        BindingCapacity::new(8).unwrap(),
        None,
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(2, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0,
    );
    let worker = *keyed.worker_creation_by_addr.keys().next().unwrap();

    // Occupy worker with key 0
    keyed.submit(0, 0, (0, 0), t0);
    // Noisy key 1 submits 50 jobs
    let mut sid = 1u64;
    for seq in 0u64..50 {
        keyed.submit(sid, 1, (1, seq), t0);
        sid += 1;
    }
    // 4 quiet keys (2..=5) submit 1 job each
    for qk in 2u16..=5 {
        keyed.submit(sid, qk, (qk, 0), t0);
        sid += 1;
    }
    let _ = keyed.drain_outcomes();

    // Complete sentinel (0, 0)
    assert!(keyed.complete_worker(worker, |x| x, t0));
    let _ = keyed.drain_outcomes();

    let mut dispatched = Vec::new();
    while keyed.complete_worker(worker, |x| x, t0) {
        for o in keyed.drain_outcomes() {
            if let KeyedOutcome::Completed { worker_result, .. } = o {
                dispatched.push(worker_result);
            }
        }
    }
    assert_eq!(dispatched.len(), 54);
    let noisy_seqs: Vec<u64> = dispatched
        .iter()
        .filter(|&&(k, _)| k == 1)
        .map(|&(_, s)| s)
        .collect();
    assert_eq!(noisy_seqs, (0u64..50).collect::<Vec<_>>());
    assert_eq!(
        &dispatched[..5],
        &[(1, 0), (2, 0), (3, 0), (4, 0), (5, 0)],
        "KeyedPool must serve one Nagle flow per binding!"
    );
}

#[derive(Clone, Debug)]
enum FairQueueOp {
    Submit { flow: u64, delay_ms: u64 },
    Complete { delay_ms: u64 },
    Cancel { queued_index: usize },
    AdvanceTimers { delay_ms: u64 },
}

fn fair_queue_strategy() -> impl Strategy<Value = (usize, Option<u64>, Vec<FairQueueOp>)> {
    let op = prop_oneof![
        5 => (0u64..5, 0u64..15).prop_map(|(flow, delay_ms)| FairQueueOp::Submit { flow, delay_ms }),
        4 => (0u64..15).prop_map(|delay_ms| FairQueueOp::Complete { delay_ms }),
        2 => (0usize..8).prop_map(|queued_index| FairQueueOp::Cancel { queued_index }),
        2 => (1u64..35).prop_map(|delay_ms| FairQueueOp::AdvanceTimers { delay_ms }),
    ];
    (
        1usize..=8,
        prop_oneof![Just(None), Just(Some(25u64)), Just(Some(50u64))],
        prop::collection::vec(op, 40..=75),
    )
}

#[derive(Clone, Debug)]
struct ModelFifoEntry {
    job_id: JobId,
    payload: u64,
    flow: u64,
    expires_at: Option<Instant>,
}

struct ModelFairQueue {
    ring: VecDeque<u64>,
    per_flow: BTreeMap<u64, VecDeque<ModelFifoEntry>>,
    len: usize,
}

impl ModelFairQueue {
    fn new() -> Self {
        Self {
            ring: VecDeque::new(),
            per_flow: BTreeMap::new(),
            len: 0,
        }
    }

    fn push(&mut self, entry: ModelFifoEntry) {
        let f = entry.flow;
        let q = self.per_flow.entry(f).or_default();
        if q.is_empty() {
            self.ring.push_back(f);
        }
        q.push_back(entry);
        self.len += 1;
    }

    fn pop(&mut self) -> Option<ModelFifoEntry> {
        while let Some(f) = self.ring.pop_front() {
            if let Some(q) = self.per_flow.get_mut(&f) {
                if let Some(item) = q.pop_front() {
                    self.len -= 1;
                    if !q.is_empty() {
                        self.ring.push_back(f);
                    } else {
                        self.per_flow.remove(&f);
                    }
                    return Some(item);
                }
            }
        }
        None
    }

    fn remove_by_job_id(&mut self, job_id: &JobId) -> Option<ModelFifoEntry> {
        let mut target_flow = None;
        for (&f, q) in &self.per_flow {
            if q.iter().any(|e| &e.job_id == job_id) {
                target_flow = Some(f);
                break;
            }
        }
        let f = target_flow?;
        let q = self.per_flow.get_mut(&f)?;
        let pos = q.iter().position(|e| &e.job_id == job_id)?;
        let removed = q.remove(pos).unwrap();
        self.len -= 1;
        if q.is_empty() {
            self.per_flow.remove(&f);
            self.ring.retain(|&rf| rf != f);
        }
        Some(removed)
    }

    fn sweep_expired(&mut self, now: Instant) -> Vec<ModelFifoEntry> {
        let mut expired = Vec::new();
        let mut empty_flows = Vec::new();
        for (&f, q) in &mut self.per_flow {
            let mut i = 0;
            while i < q.len() {
                if q[i].expires_at.is_some_and(|exp| now >= exp) {
                    expired.push(q.remove(i).unwrap());
                    self.len -= 1;
                } else {
                    i += 1;
                }
            }
            if q.is_empty() {
                empty_flows.push(f);
            }
        }
        for f in empty_flows {
            self.per_flow.remove(&f);
            self.ring.retain(|&rf| rf != f);
        }
        expired
    }

    fn nth_queued(&self, idx: usize) -> Option<JobId> {
        let all: Vec<JobId> = self
            .ring
            .iter()
            .flat_map(|f| self.per_flow.get(f).into_iter().flat_map(|q| q.iter()))
            .map(|e| e.job_id.clone())
            .collect();
        if all.is_empty() {
            None
        } else {
            Some(all[idx % all.len()].clone())
        }
    }
}

proptest! {
    #![proptest_config(red_proptest_config())]

    #[test]
    fn fifo_pool_fair_queue_and_dwell_reference_model_proptest(
        (backlog, dwell_ms, ops) in fair_queue_strategy()
    ) {
        let dwell_dur = dwell_ms.map(Duration::from_millis);
        let dwell = dwell_dur.map(|d| QueueDwell::new(d).unwrap());
        let t0 = Instant::now();
        let (mut fifo_pool, mut harness) = fifo_start!(
            u64,
            u64,
            1,
            backlog,
            dwell,
            RetryOnInterruption,
            PoolRecovery::permanent(
                SimWorkerSource,
                RecoveryPolicy {
                    limit: RestartLimit::new(2, Duration::from_secs(60)),
                    delay: RestartRelease::immediate(),
                    failure: PoolFailureReaction::RetireRole,
                },
            ),
            t0
        );

        let mut model_q = ModelFairQueue::new();
        let mut model_in_flight: Option<(JobId, u64)> = None;
        let mut now = t0;
        let mut next_sub = 1u64;

        for op in ops {
            match op {
                FairQueueOp::Submit { flow, delay_ms } => {
                    now += Duration::from_millis(delay_ms);
                    let sid = next_sub;
                    next_sub += 1;
                    let payload = sid * 10;

                    // Submit directly WITHOUT pre-firing dwell timers:
                    // - Any job returned as DwellExceeded during Submit MUST actually be expired
                    //   (`actual_exp_ids ⊆ all_currently_expired`).
                    // - When backlog is full (or Submit rejects as BacklogFull), ALL expired jobs
                    //   MUST be swept before checking BacklogCapacity (`actual_exp_ids == all_currently_expired`)!
                    fifo_submit!(
                        fifo_pool,
                        harness,
                        sid,
                        payload,
                        Admission {
                            submitted_at: now,
                            flow: FlowId::new(flow),
                        }
                    );
                    let outcomes = harness.drain_outcomes();
                    let all_currently_expired: BTreeSet<u64> = model_q
                        .per_flow
                        .values()
                        .flat_map(|q| q.iter())
                        .filter(|e| e.expires_at.is_some_and(|exp| now >= exp))
                        .map(|e| e.payload)
                        .collect();

                    let mut actual_exp_ids = BTreeSet::new();
                    let mut admission_outcome = None;
                    for o in outcomes {
                        match o.kind() {
                            FifoOutcomeKind::ReturnedQueued => {
                                let (_, p, r) = o.into_returned_queued().ok().expect("dwell");
                                prop_assert_eq!(r, QueuedReturnReason::DwellExceeded);
                                prop_assert!(
                                    all_currently_expired.contains(&p),
                                    "Submit expired non-expired job payload {p}!"
                                );
                                actual_exp_ids.insert(p);
                            }
                            FifoOutcomeKind::Accepted | FifoOutcomeKind::Rejected => {
                                prop_assert!(
                                    admission_outcome.is_none(),
                                    "at most one admission outcome per submit"
                                );
                                admission_outcome = Some(o);
                            }
                            other => {
                                prop_assert!(false, "unexpected submit outcome: {:?}", other);
                            }
                        }
                    }

                    // Remove any jobs that Submit swept eagerly from `model_q`
                    if !actual_exp_ids.is_empty() {
                        let swept_jids: Vec<JobId> = model_q
                            .per_flow
                            .values()
                            .flat_map(|q| q.iter())
                            .filter(|e| actual_exp_ids.contains(&e.payload))
                            .map(|e| e.job_id.clone())
                            .collect();
                        for jid in swept_jids {
                            let removed = model_q.remove_by_job_id(&jid);
                            prop_assert!(removed.is_some());
                        }
                    }

                    let adm = admission_outcome.expect("submit emits admission outcome");
                    if model_in_flight.is_none() {
                        let (s, jid) = adm.into_accepted().ok().expect("idle worker accepts");
                        prop_assert_eq!(s, SubmissionId::new(sid));
                        model_in_flight = Some((jid, payload));
                    } else if model_q.len < backlog {
                        let (s, jid) = adm.into_accepted().ok().expect("backlog has room");
                        prop_assert_eq!(s, SubmissionId::new(sid));
                        model_q.push(ModelFifoEntry {
                            job_id: jid,
                            payload,
                            flow,
                            expires_at: dwell_dur.map(|d| now + d),
                        });
                    } else {
                        // Backlog is full -> Submit MUST have swept every expired job!
                        prop_assert_eq!(
                            actual_exp_ids,
                            all_currently_expired,
                            "FifoPool rejected as BacklogFull while leaving expired jobs unswept!"
                        );
                        let (s, p, r) = adm.into_rejected().ok().expect("backlog full rejects");
                        prop_assert_eq!(
                            (s, p, r),
                            (SubmissionId::new(sid), payload, AdmissionRejection::BacklogFull)
                        );
                    }
                }
                FairQueueOp::Complete { delay_ms } => {
                    now += Duration::from_millis(delay_ms);
                    let completed = fifo_complete_first!(fifo_pool, harness, |x| x, now);
                    let outcomes = harness.drain_outcomes();
                    match model_in_flight.take() {
                        None => {
                            prop_assert!(completed.is_none());
                            prop_assert!(outcomes.is_empty());
                        }
                        Some((jid, payload)) => {
                            prop_assert_eq!(completed, Some(payload));
                            let expected_expired = model_q.sweep_expired(now);
                            let expected_exp_ids: BTreeSet<u64> =
                                expected_expired.iter().map(|e| e.payload).collect();
                            let mut actual_exp_ids = BTreeSet::new();
                            let mut saw_completed = false;
                            for o in outcomes {
                                match o.kind() {
                                    FifoOutcomeKind::Completed => {
                                        let (cj, cr) = o.into_completed().ok().expect("completed");
                                        prop_assert_eq!(cj, jid.clone());
                                        prop_assert_eq!(cr, payload);
                                        saw_completed = true;
                                    }
                                    FifoOutcomeKind::ReturnedQueued => {
                                        let (_, p, r) = o.into_returned_queued().ok().expect("dwell");
                                        prop_assert_eq!(r, QueuedReturnReason::DwellExceeded);
                                        actual_exp_ids.insert(p);
                                    }
                                    other => prop_assert!(false, "unexpected complete outcome: {:?}", other),
                                }
                            }
                            prop_assert!(saw_completed);
                            prop_assert_eq!(actual_exp_ids, expected_exp_ids);

                            if let Some(next_entry) = model_q.pop() {
                                model_in_flight = Some((next_entry.job_id, next_entry.payload));
                            }
                        }
                    }
                }
                FairQueueOp::Cancel { queued_index } => {
                    // Cancel freely at any elapsed wall-clock offset!
                    if let Some(target_jid) = model_q.nth_queued(queued_index) {
                        fifo_cancel!(fifo_pool, harness, target_jid.clone());
                        let replies = harness.drain_cancel_replies();
                        let outcomes = harness.drain_outcomes();
                        let removed = model_q.remove_by_job_id(&target_jid).unwrap();
                        prop_assert_eq!(
                            replies,
                            vec![FifoCancelReply::Removed { job: target_jid.clone() }]
                        );
                        prop_assert_eq!(outcomes.len(), 1);
                        let (oj, op, or) = outcomes
                            .into_iter()
                            .next()
                            .unwrap()
                            .into_returned_queued()
                            .ok()
                            .expect("cancelled");
                        prop_assert_eq!(
                            (oj, op, or),
                            (target_jid, removed.payload, QueuedReturnReason::Cancelled)
                        );
                    }
                }
                FairQueueOp::AdvanceTimers { delay_ms } => {
                    now += Duration::from_millis(delay_ms);
                    fifo_fire_due_timers!(fifo_pool, harness, now);
                    let outcomes = harness.drain_outcomes();
                    let expected_expired = model_q.sweep_expired(now);
                    let expected_exp_ids: BTreeSet<u64> =
                        expected_expired.iter().map(|e| e.payload).collect();
                    let mut actual_exp_ids = BTreeSet::new();
                    for o in outcomes {
                        let (_, p, r) = o.into_returned_queued().ok().expect("dwell");
                        prop_assert_eq!(r, QueuedReturnReason::DwellExceeded);
                        actual_exp_ids.insert(p);
                    }
                    prop_assert_eq!(actual_exp_ids, expected_exp_ids);
                }
            }
        }
    }
}

// --- Pool Attack 2D: FailOnInterruption + take_payload + into_payload (Non-Clone!) ---

#[test]
fn pool_fail_on_interruption_take_payload_and_into_payload_non_clone() {
    let t0 = Instant::now();

    // 1. KeyedCommand::into_payload on all command variants with non-Clone AffineJob
    let submit_cmd = KeyedCommand::<SimAddr, u16, usize, AffineJob, String>::submit(
        SubmissionId::new(1),
        7,
        AffineJob::new(42, "extract-me"),
        ReplyRoute::logical(logical_recipient(10)),
        Admission::at(t0),
    );
    let submit_extracted = submit_cmd.into_payload();
    assert_eq!(submit_extracted, Some(AffineJob::new(42, "extract-me")));

    let rebal_cmd = KeyedCommand::<SimAddr, u16, usize, AffineJob, String>::rebalance(
        BindingRequestId::new(2),
        7,
        BindingExpectation::Absent,
        0,
        ReplyRoute::logical(logical_recipient(11)),
    );
    let rebal_extracted = rebal_cmd.into_payload();
    assert_eq!(rebal_extracted, None);

    let unbind_cmd = KeyedCommand::<SimAddr, u16, usize, AffineJob, String>::unbind(
        BindingRequestId::new(3),
        7,
        BindingExpectation::Absent,
        ReplyRoute::logical(logical_recipient(11)),
    );
    let unbind_extracted = unbind_cmd.into_payload();
    assert_eq!(unbind_extracted, None);

    let shut_cmd = KeyedCommand::<SimAddr, u16, usize, AffineJob, String>::shutdown();
    let shut_extracted = shut_cmd.into_payload();
    assert_eq!(shut_extracted, None);

    // 2. FifoPool with FailOnInterruption + non-Clone AffineJob
    let (mut fifo_pool, mut fifo) = fifo_start!(
        AffineJob,
        String,
        1,
        4,
        None,
        FailOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(3, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0
    );

    // Submit 2 non-Clone jobs: job 1 assigned immediately, job 2 queued.
    fifo_submit!(
        fifo_pool,
        fifo,
        1,
        AffineJob::new(1, "will-crash"),
        Admission::at(t0)
    );
    fifo_submit!(
        fifo_pool,
        fifo,
        2,
        AffineJob::new(2, "queued-survivor"),
        Admission::at(t0)
    );
    let mut adm = fifo.drain_outcomes().into_iter();
    let (_, jid1) = adm
        .next()
        .unwrap()
        .into_accepted()
        .ok()
        .expect("job 1 accepted");
    let (_, jid2) = adm
        .next()
        .unwrap()
        .into_accepted()
        .ok()
        .expect("job 2 accepted");
    let adm_tail = adm.next();
    assert!(adm_tail.is_none());

    // Check Assignment::payload() borrows cleanly before crash
    let assigned_ref = &fifo.in_flight.values().next().unwrap().1;
    assert_eq!(assigned_ref.payload(), &AffineJob::new(1, "will-crash"));

    // Crash worker holding job 1 -> job 1 MUST end as AssignedFailed(WorkerStopped),
    // worker recovers and job 2 (queued) runs cleanly via Assignment::take_payload!
    assert!(fifo_crash_first!(
        fifo_pool,
        fifo,
        t0 + Duration::from_millis(5)
    ));
    let crash_out = fifo.drain_outcomes();
    assert_eq!(crash_out.len(), 1);
    assert_eq!(crash_out[0].kind(), FifoOutcomeKind::AssignedFailed);
    assert_eq!(crash_out[0].role(), Some(&0));
    assert!(crash_out[0].payload().is_none());
    assert!(crash_out[0].worker_result().is_none());
    let (failed_jid, reason) = crash_out
        .into_iter()
        .next()
        .unwrap()
        .into_assigned_failed()
        .ok()
        .expect("assigned failed");
    assert_eq!(
        (failed_jid, reason),
        (jid1, AssignedReturnReason::WorkerStopped)
    );

    // Complete job 2 using Assignment::take_payload (moving the non-Clone String out!)
    let done2 = fifo_complete_first!(
        fifo_pool,
        fifo,
        |job: AffineJob| format!("done:{}:{}", job.id, job.label),
        t0 + Duration::from_millis(10)
    );
    assert_eq!(done2.as_deref(), Some("done:2:queued-survivor"));
    let comp_out = fifo.drain_outcomes();
    assert_eq!(comp_out.len(), 1);
    let (comp_jid, comp_res) = comp_out
        .into_iter()
        .next()
        .unwrap()
        .into_completed()
        .ok()
        .expect("completed");
    assert_eq!(
        (comp_jid, comp_res),
        (jid2, String::from("done:2:queued-survivor"))
    );

    // 3. Delivery rejection (ClosedRecipient) under FailOnInterruption does NOT lose the non-Clone job!
    fifo.reject_next_assignment = true;
    fifo_submit!(
        fifo_pool,
        fifo,
        3,
        AffineJob::new(3, "delivery-rejected-then-shutdown"),
        Admission::at(t0 + Duration::from_millis(15))
    );
    let _ = fifo.drain_outcomes();
    fifo_shutdown!(fifo_pool, fifo);
    let shut_out = fifo.drain_outcomes();
    assert_eq!(shut_out.len(), 1);
    assert_eq!(
        shut_out[0].kind(),
        FifoOutcomeKind::ReturnedQueued,
        "a job whose AssignWorker delivery rejected was never received by worker and must return intact!"
    );
    let (_, returned_job, returned_reason) = shut_out
        .into_iter()
        .next()
        .unwrap()
        .into_returned_queued()
        .ok()
        .expect("returned queued");
    assert_eq!(
        returned_job,
        AffineJob::new(3, "delivery-rejected-then-shutdown")
    );
    assert_eq!(returned_reason, QueuedReturnReason::PoolShutdown);

    // 4. Shutdown while worker holds an assigned non-Clone job -> AssignedFailed(PoolShutdown)
    // and queued non-Clone job -> ReturnedQueued(PoolShutdown)
    let mut keyed = KeyedPoolHarness::<u16, AffineJob, String, FailOnInterruption>::start(
        1,
        select_always_0,
        2,
        BindingCapacity::new(4).unwrap(),
        None,
        FailOnInterruption,
        PoolRecovery::Temporary {
            failure: PoolFailureReaction::RetireRole,
        },
        t0,
    );
    keyed.submit(10, 1, AffineJob::new(10, "assigned-at-shutdown"), t0);
    keyed.submit(11, 2, AffineJob::new(11, "queued-at-shutdown"), t0);
    let _ = keyed.drain_outcomes();
    keyed.shutdown();
    let kshut = keyed.drain_outcomes();
    assert_eq!(kshut.len(), 2);
    assert!(kshut.iter().any(|o| matches!(
        o,
        KeyedOutcome::AssignedFailed {
            reason: KeyedAssignedReturnReason::PoolShutdown,
            ..
        }
    )));
    assert!(kshut.iter().any(|o| matches!(
        o,
        KeyedOutcome::ReturnedQueued {
            payload,
            reason: KeyedQueuedReturnReason::PoolShutdown,
            ..
        } if *payload == AffineJob::new(11, "queued-at-shutdown")
    )));
}

// ============================================================================
// SUBSYSTEM 3: routing::Batcher
// ============================================================================

type BatchTargetProto = MessageProtocol<SimAddr, Batch<u16, u64>>;
type BatchReplyProto = MessageProtocol<SimAddr, BatcherOutcome<u64>>;

#[derive(Clone, Debug)]
enum BatcherOp {
    Add { partition: u16, item: u64 },
    DoneValid { partition: u16 },
    DoneStaleWrongPartition { partition: u16 },
    DoneStaleOldToken { partition: u16 },
    LingerElapsedValid { partition: u16 },
    LingerElapsedStale,
    SettleBatch { pick_newest: bool, reject: bool },
    DownstreamStopped,
}

#[derive(Clone, Debug)]
struct ModelBatchPartition {
    in_flight: Option<(BatchToken, Vec<u64>)>,
    waiting: VecDeque<u64>,
    linger_timer: Option<(TimerId, TimerGeneration)>,
}

struct BatcherReferenceModel {
    limits: BatchLimits,
    partitions: BTreeMap<u16, ModelBatchPartition>,
    /// All tokens ever observed across the hub (must never be reused)
    all_seen_tokens: BTreeSet<u64>,
    /// Last token issued per partition (strictly monotonic per partition)
    last_token_by_part: BTreeMap<u16, u64>,
    /// Historical tokens that are no longer in flight (for stale Done attacks)
    retired_tokens: Vec<BatchToken>,
    /// Tokens currently in flight (for verifying late Undelivered after Abandoned)
    in_flight_tokens: BTreeSet<u64>,
    /// Tokens abandoned by PeerStopped whose delivery settlement hasn't arrived yet
    abandoned_tokens: BTreeSet<u64>,
    total_accepted: usize,
    total_completed: usize,
    total_abandoned: usize,
    total_undelivered: usize,
}

impl BatcherReferenceModel {
    fn new(limits: BatchLimits) -> Self {
        Self {
            limits,
            partitions: BTreeMap::new(),
            all_seen_tokens: BTreeSet::new(),
            last_token_by_part: BTreeMap::new(),
            retired_tokens: Vec::new(),
            in_flight_tokens: BTreeSet::new(),
            abandoned_tokens: BTreeSet::new(),
            total_accepted: 0,
            total_completed: 0,
            total_abandoned: 0,
            total_undelivered: 0,
        }
    }

    fn record_fresh_token(&mut self, partition: u16, token: BatchToken) -> Result<(), String> {
        let raw = token.get();
        if raw == 0 {
            return Err("BatchToken must be non-zero".into());
        }
        if !self.all_seen_tokens.insert(raw) {
            return Err(format!("BatchToken {raw} was reused!"));
        }
        if let Some(&prev) = self.last_token_by_part.get(&partition) {
            if raw <= prev {
                return Err(format!(
                    "partition {partition} BatchToken not strictly monotonic: {raw} <= {prev}"
                ));
            }
        }
        self.last_token_by_part.insert(partition, raw);
        Ok(())
    }

    fn verify_conservation(&self) -> Result<(), String> {
        let mut live_items = 0usize;
        for (p, state) in &self.partitions {
            if let Some((_, items)) = &state.in_flight {
                if items.is_empty() || items.len() > self.limits.max_items.get() {
                    return Err(format!(
                        "partition {p} invalid in_flight size {}",
                        items.len()
                    ));
                }
                live_items += items.len();
            }
            live_items += state.waiting.len();
        }
        let accounted =
            live_items + self.total_completed + self.total_abandoned + self.total_undelivered;
        if accounted != self.total_accepted {
            return Err(format!(
                "item conservation violated: accounted={accounted} != accepted={}",
                self.total_accepted
            ));
        }
        Ok(())
    }
}

fn batcher_strategy() -> impl Strategy<Value = (BatchLimits, Vec<BatcherOp>)> {
    let limits = (
        1usize..=4,
        1usize..=5,
        1usize..=4,
        prop_oneof![Just(None), Just(Some(Duration::from_millis(10)))],
    )
        .prop_map(
            |(max_items, max_pending, max_partitions, linger)| BatchLimits {
                max_items: NonZeroUsize::new(max_items).unwrap(),
                max_pending: NonZeroUsize::new(max_pending).unwrap(),
                max_partitions: NonZeroUsize::new(max_partitions).unwrap(),
                linger,
            },
        );

    let op = prop_oneof![
        6 => (0u16..6, 1u64..100_000).prop_map(|(partition, item)| BatcherOp::Add { partition, item }),
        4 => (0u16..6).prop_map(|partition| BatcherOp::DoneValid { partition }),
        1 => (0u16..6).prop_map(|partition| BatcherOp::DoneStaleWrongPartition { partition }),
        1 => (0u16..6).prop_map(|partition| BatcherOp::DoneStaleOldToken { partition }),
        3 => (0u16..6).prop_map(|partition| BatcherOp::LingerElapsedValid { partition }),
        1 => Just(BatcherOp::LingerElapsedStale),
        3 => (any::<bool>(), prop::bool::weighted(0.25))
            .prop_map(|(pick_newest, reject)| BatcherOp::SettleBatch { pick_newest, reject }),
        1 => Just(BatcherOp::DownstreamStopped),
    ];

    (limits, prop::collection::vec(op, 45..=80))
}

proptest! {
    #![proptest_config(red_proptest_config())]

    #[test]
    fn batcher_reference_model_proptest((limits, ops) in batcher_strategy()) {
        let target_addr = SimAddr(700);
        let target = Recipient::<BatchTargetProto>::global(target_addr);
        let reply_to = logical_recipient::<BatcherOutcome<u64>>(701);
        let lifecycle_to = logical_recipient::<BatcherLifecycle<u16, u64>>(702);

        let init = Batcher::<u16, u64, Recipient<BatchTargetProto>, Recipient<BatchReplyProto>>::new(
            limits, target,
        )
        .publish_lifecycle(lifecycle_to)
        .initialize()
        .expect("batcher init infallible");
        let mut batcher = init.behavior;
        let mut model = BatcherReferenceModel::new(limits);

        // Track unsettled deliveries to feed back LogicalBatchSettled
        let mut unsettled_deliveries: VecDeque<Delivery<BatchTargetProto>> = VecDeque::new();
        // Track stale timer handles
        let mut stale_timers: Vec<(TimerId, TimerGeneration)> = Vec::new();
        // Track per-partition expected FIFO of items emitted to downstream
        let mut expected_emitted_order: BTreeMap<u16, Vec<u64>> = BTreeMap::new();
        let mut actual_emitted_order: BTreeMap<u16, Vec<u64>> = BTreeMap::new();
        // Track accepted items in FIFO per partition
        let mut accepted_order: BTreeMap<u16, Vec<u64>> = BTreeMap::new();

        for op in ops {
            match op {
                BatcherOp::Add { partition, item } => {
                    let acted = batcher
                        .receive(
                            SimAddr(1),
                            BatcherMessage::Add {
                                partition,
                                item,
                                reply_to,
                            },
                        )
                        .expect("infallible");

                    prop_assert_eq!(acted.sends.outcomes.len(), 1);
                    prop_assert!(acted.sends.lifecycle.is_empty());

                    // Settle any newly scheduled linger timers
                    let scheds = acted.sends.linger_timers.into_items();
                    let batches: Vec<Delivery<BatchTargetProto>> = acted.sends.batches.into_items();

                    // Check model admission
                    let is_existing = model.partitions.contains_key(&partition);
                    if !is_existing && model.partitions.len() >= limits.max_partitions.get() {
                        prop_assert_eq!(
                            &acted.sends.outcomes[0].message,
                            &BatcherOutcome::Rejected {
                                item,
                                reason: BatcherRejection::TooManyPartitions,
                            }
                        );
                        prop_assert!(batches.is_empty());
                        prop_assert!(scheds.is_empty());
                    } else {
                        let waiting_cap = if model
                            .partitions
                            .get(&partition)
                            .is_some_and(|p| p.in_flight.is_some())
                        {
                            limits.max_pending.get()
                        } else {
                            // Idle lingering partition: check capacity carefully!
                            // Wait: while lingering (no in_flight), `waiting.len()` must be < max_items
                            // (or bounded by max_pending if smaller? Let's test exact behavior!).
                            limits.max_items.get().max(limits.max_pending.get())
                        };
                        let cur_waiting = model
                            .partitions
                            .get(&partition)
                            .map_or(0, |p| p.waiting.len());
                        let has_in_flight = model
                            .partitions
                            .get(&partition)
                            .is_some_and(|p| p.in_flight.is_some());

                        if has_in_flight && cur_waiting >= waiting_cap {
                            prop_assert_eq!(
                                &acted.sends.outcomes[0].message,
                                &BatcherOutcome::Rejected {
                                    item,
                                    reason: BatcherRejection::PartitionFull,
                                }
                            );
                            prop_assert!(batches.is_empty());
                            prop_assert!(scheds.is_empty());
                        } else if !has_in_flight
                            && cur_waiting >= limits.max_pending.get()
                            && cur_waiting + 1 < limits.max_items.get()
                        {
                            // Edge case when max_pending < max_items while lingering:
                            // covered explicitly by dedicated deterministic test!
                            // Accept whichever of Accepted/PartitionFull occurs in proptest,
                            // keeping model synchronized if rejected.
                            match &acted.sends.outcomes[0].message {
                                BatcherOutcome::Rejected { item: ri, reason } => {
                                    prop_assert_eq!(*ri, item);
                                    prop_assert_eq!(*reason, BatcherRejection::PartitionFull);
                                    prop_assert!(batches.is_empty());
                                }
                                BatcherOutcome::Accepted => {
                                    model.total_accepted += 1;
                                    accepted_order.entry(partition).or_default().push(item);
                                    let entry = model.partitions.entry(partition).or_insert(ModelBatchPartition {
                                        in_flight: None,
                                        waiting: VecDeque::new(),
                                        linger_timer: None,
                                    });
                                    entry.waiting.push_back(item);
                                }
                            }
                        } else {
                            prop_assert_eq!(&acted.sends.outcomes[0].message, &BatcherOutcome::Accepted);
                            model.total_accepted += 1;
                            accepted_order.entry(partition).or_default().push(item);

                            let entry = model.partitions.entry(partition).or_insert(ModelBatchPartition {
                                in_flight: None,
                                waiting: VecDeque::new(),
                                linger_timer: None,
                            });

                            if entry.in_flight.is_some() {
                                entry.waiting.push_back(item);
                                prop_assert!(batches.is_empty(), "must NEVER have >1 batch in flight per partition!");
                                prop_assert!(scheds.is_empty());
                            } else if limits.linger.is_none() {
                                // Immediate flush with FlushCause::Idle!
                                prop_assert_eq!(batches.len(), 1);
                                prop_assert!(scheds.is_empty());
                                let b = &batches[0].message;
                                prop_assert_eq!(b.partition, partition);
                                prop_assert_eq!(&b.items, &[item]);
                                prop_assert_eq!(b.cause, FlushCause::Idle);
                                entry.in_flight = Some((b.token, b.items.clone()));
                                prop_assert_eq!(model.record_fresh_token(partition, b.token), Ok(()));
                                model.in_flight_tokens.insert(b.token.get());
                                expected_emitted_order.entry(partition).or_default().extend(&b.items);
                                actual_emitted_order.entry(partition).or_default().extend(&b.items);
                            } else {
                                // linger = Some(d)
                                entry.waiting.push_back(item);
                                if entry.waiting.len() >= limits.max_items.get() {
                                    prop_assert_eq!(batches.len(), 1);
                                    prop_assert!(scheds.is_empty());
                                    let b = &batches[0].message;
                                    let expected_items: Vec<u64> = entry
                                        .waiting
                                        .drain(..limits.max_items.get())
                                        .collect();
                                    prop_assert_eq!(b.partition, partition);
                                    prop_assert_eq!(&b.items, &expected_items);
                                    prop_assert_eq!(b.cause, FlushCause::Full);
                                    if let Some(old_timer) = entry.linger_timer.take() {
                                        stale_timers.push(old_timer);
                                    }
                                    entry.in_flight = Some((b.token, b.items.clone()));
                                    prop_assert_eq!(model.record_fresh_token(partition, b.token), Ok(()));
                                    model.in_flight_tokens.insert(b.token.get());
                                    expected_emitted_order.entry(partition).or_default().extend(&b.items);
                                    actual_emitted_order.entry(partition).or_default().extend(&b.items);
                                } else {
                                    prop_assert!(batches.is_empty());
                                    if entry.waiting.len() == 1 {
                                        prop_assert_eq!(scheds.len(), 1);
                                        prop_assert_eq!(scheds[0].after, limits.linger.unwrap());
                                        entry.linger_timer = Some((scheds[0].id, scheds[0].generation));
                                    } else {
                                        prop_assert!(scheds.is_empty());
                                    }
                                }
                            }
                        }
                    }

                    for d in batches {
                        unsettled_deliveries.push_back(d);
                    }
                    for sched in scheds {
                        let s_act = batcher
                            .transition(BatcherEvent::LingerScheduled(SettledItem::Attempted(
                                ItemSettlement::Accepted(TimerScheduled {
                                    id: sched.id,
                                    generation: sched.generation,
                                }),
                            )))
                            .expect("infallible");
                        prop_assert!(s_act.sends.batches.is_empty());
                        prop_assert!(s_act.sends.lifecycle.is_empty());
                    }
                }
                BatcherOp::DoneValid { partition } => {
                    if let Some((tok, items_len)) = model
                        .partitions
                        .get(&partition)
                        .and_then(|p| p.in_flight.as_ref().map(|(t, items)| (*t, items.len())))
                    {
                        let acted = batcher
                            .receive(
                                SimAddr(1),
                                BatcherMessage::Done {
                                    partition,
                                    token: tok,
                                },
                            )
                            .expect("infallible");
                        prop_assert!(acted.sends.lifecycle.is_empty());
                        model.total_completed += items_len;
                        model.in_flight_tokens.remove(&tok.get());
                        model.retired_tokens.push(tok);

                        let batches = acted.sends.batches.into_items();
                        let entry = model.partitions.get_mut(&partition).unwrap();
                        entry.in_flight = None;

                        if entry.waiting.is_empty() {
                            prop_assert!(batches.is_empty());
                            model.partitions.remove(&partition);
                        } else {
                            let take_n = entry.waiting.len().min(limits.max_items.get());
                            let expected_items: Vec<u64> = entry.waiting.drain(..take_n).collect();
                            prop_assert_eq!(batches.len(), 1);
                            let b = &batches[0].message;
                            prop_assert_eq!(b.partition, partition);
                            prop_assert_eq!(&b.items, &expected_items);
                            prop_assert_eq!(b.cause, FlushCause::Completed);
                            entry.in_flight = Some((b.token, b.items.clone()));
                            prop_assert_eq!(model.record_fresh_token(partition, b.token), Ok(()));
                            model.in_flight_tokens.insert(b.token.get());
                            expected_emitted_order.entry(partition).or_default().extend(&b.items);
                            actual_emitted_order.entry(partition).or_default().extend(&b.items);
                            for d in batches {
                                unsettled_deliveries.push_back(d);
                            }
                        }
                    }
                }
                BatcherOp::DoneStaleWrongPartition { partition } => {
                    // Use an active token from a DIFFERENT partition (or a retired token)
                    let foreign_tok = model
                        .partitions
                        .iter()
                        .find(|(p, state)| **p != partition && state.in_flight.is_some())
                        .and_then(|(_, state)| state.in_flight.as_ref().map(|(t, _)| *t));
                    if let Some(tok) = foreign_tok {
                        let acted = batcher
                            .receive(
                                SimAddr(1),
                                BatcherMessage::Done {
                                    partition,
                                    token: tok,
                                },
                            )
                            .expect("infallible");
                        prop_assert!(acted.sends.batches.is_empty());
                        prop_assert_eq!(acted.sends.lifecycle.len(), 1);
                        prop_assert_eq!(
                            &acted.sends.lifecycle[0].message,
                            &BatcherLifecycle::StaleDone {
                                partition,
                                token: tok,
                            }
                        );
                    }
                }
                BatcherOp::DoneStaleOldToken { partition } => {
                    if let Some(&old_tok) = model.retired_tokens.last() {
                        let acted = batcher
                            .receive(
                                SimAddr(1),
                                BatcherMessage::Done {
                                    partition,
                                    token: old_tok,
                                },
                            )
                            .expect("infallible");
                        prop_assert!(acted.sends.batches.is_empty());
                        prop_assert_eq!(acted.sends.lifecycle.len(), 1);
                        prop_assert_eq!(
                            &acted.sends.lifecycle[0].message,
                            &BatcherLifecycle::StaleDone {
                                partition,
                                token: old_tok,
                            }
                        );
                    }
                }
                BatcherOp::LingerElapsedValid { partition } => {
                    if let Some((tid, tgen)) = model
                        .partitions
                        .get_mut(&partition)
                        .and_then(|p| p.linger_timer.take())
                    {
                        let acted = batcher
                            .transition(BatcherEvent::LingerElapsed(TimerElapsed::new(tid, tgen)))
                            .expect("infallible");
                        prop_assert!(acted.sends.lifecycle.is_empty());
                        let entry = model.partitions.get_mut(&partition).unwrap();
                        let take_n = entry.waiting.len().min(limits.max_items.get());
                        let expected_items: Vec<u64> = entry.waiting.drain(..take_n).collect();
                        let batches = acted.sends.batches.into_items();
                        prop_assert_eq!(batches.len(), 1);
                        let b = &batches[0].message;
                        prop_assert_eq!(b.partition, partition);
                        prop_assert_eq!(&b.items, &expected_items);
                        prop_assert_eq!(b.cause, FlushCause::Lingered);
                        entry.in_flight = Some((b.token, b.items.clone()));
                        prop_assert_eq!(model.record_fresh_token(partition, b.token), Ok(()));
                        model.in_flight_tokens.insert(b.token.get());
                        expected_emitted_order.entry(partition).or_default().extend(&b.items);
                        actual_emitted_order.entry(partition).or_default().extend(&b.items);
                        for d in batches {
                            unsettled_deliveries.push_back(d);
                        }
                    }
                }
                BatcherOp::LingerElapsedStale => {
                    if let Some((tid, tgen)) = stale_timers.pop() {
                        let acted = batcher
                            .transition(BatcherEvent::LingerElapsed(TimerElapsed::new(tid, tgen)))
                            .expect("infallible");
                        prop_assert!(acted.sends.batches.is_empty());
                        prop_assert!(acted.sends.lifecycle.is_empty());
                    }
                }
                BatcherOp::SettleBatch { pick_newest, reject } => {
                    let maybe_del = if pick_newest {
                        unsettled_deliveries.pop_back()
                    } else {
                        unsettled_deliveries.pop_front()
                    };
                    if let Some(delivery) = maybe_del {
                        let batch_copy = delivery.message.clone();
                        let settlement = if reject {
                            SettledItem::Attempted(ItemSettlement::Rejected {
                                item: delivery,
                                reason: LogicalDeliveryReason::ClosedRecipient,
                            })
                        } else {
                            SettledItem::Attempted(ItemSettlement::Accepted(()))
                        };
                        let acted = batcher
                            .transition(BatcherEvent::LogicalBatchSettled(settlement))
                            .expect("infallible");

                        if !reject {
                            prop_assert!(acted.sends.batches.is_empty());
                            prop_assert!(acted.sends.lifecycle.is_empty());
                        } else {
                            // Undelivered lifecycle MUST always be emitted with the exact refused batch!
                            prop_assert_eq!(acted.sends.lifecycle.len(), 1);
                            prop_assert_eq!(
                                &acted.sends.lifecycle[0].message,
                                &BatcherLifecycle::Undelivered {
                                    batch: batch_copy.clone(),
                                }
                            );

                            let tok = batch_copy.token;
                            let part = batch_copy.partition;
                            if model.abandoned_tokens.remove(&tok.get()) {
                                // Already abandoned by PeerStopped: settles what Abandoned left unknown;
                                // items were already counted as abandoned, convert to undelivered!
                                model.total_abandoned -= batch_copy.items.len();
                                model.total_undelivered += batch_copy.items.len();
                                prop_assert!(acted.sends.batches.is_empty());
                            } else if model.in_flight_tokens.remove(&tok.get()) {
                                model.retired_tokens.push(tok);
                                model.total_undelivered += batch_copy.items.len();
                                let entry = model.partitions.get_mut(&part).unwrap();
                                entry.in_flight = None;
                                let batches = acted.sends.batches.into_items();
                                if entry.waiting.is_empty() {
                                    prop_assert!(batches.is_empty());
                                    model.partitions.remove(&part);
                                } else {
                                    let take_n = entry.waiting.len().min(limits.max_items.get());
                                    let expected_items: Vec<u64> =
                                        entry.waiting.drain(..take_n).collect();
                                    prop_assert_eq!(batches.len(), 1);
                                    let b = &batches[0].message;
                                    prop_assert_eq!(b.partition, part);
                                    prop_assert_eq!(&b.items, &expected_items);
                                    prop_assert_eq!(b.cause, FlushCause::Released);
                                    entry.in_flight = Some((b.token, b.items.clone()));
                                    prop_assert_eq!(model.record_fresh_token(part, b.token), Ok(()));
                                    model.in_flight_tokens.insert(b.token.get());
                                    expected_emitted_order.entry(part).or_default().extend(&b.items);
                                    actual_emitted_order.entry(part).or_default().extend(&b.items);
                                    for d in batches {
                                        unsettled_deliveries.push_back(d);
                                    }
                                }
                            }
                        }
                    }
                }
                BatcherOp::DownstreamStopped => {
                    let acted = batcher
                        .transition(BatcherEvent::PeerStopped(PeerStopped::new(
                            target_addr,
                            Err(Crash::Failed),
                        )))
                        .expect("infallible");

                    // Every currently in-flight batch must be reported as Abandoned!
                    let mut expected_abandoned: BTreeMap<u16, (BatchToken, usize)> = BTreeMap::new();
                    let part_keys: Vec<u16> = model.partitions.keys().copied().collect();
                    for part in part_keys {
                        if let Some((tok, items)) = model.partitions.get_mut(&part).unwrap().in_flight.take() {
                            expected_abandoned.insert(part, (tok, items.len()));
                            model.in_flight_tokens.remove(&tok.get());
                            model.abandoned_tokens.insert(tok.get());
                            model.retired_tokens.push(tok);
                            model.total_abandoned += items.len();
                        }
                    }

                    let mut actual_abandoned: BTreeMap<u16, (BatchToken, usize)> = BTreeMap::new();
                    for lc in acted.sends.lifecycle {
                        match lc.message {
                            BatcherLifecycle::Abandoned { partition, token, items } => {
                                let prev = actual_abandoned.insert(partition, (token, items.get()));
                                prop_assert!(prev.is_none());
                            }
                            other => prop_assert!(false, "unexpected lifecycle on PeerStopped: {:?}", other),
                        }
                    }
                    prop_assert_eq!(&actual_abandoned, &expected_abandoned);

                    // Waiting items behind abandoned batches flush immediately with FlushCause::Released!
                    let mut released_by_part: BTreeMap<u16, Batch<u16, u64>> = BTreeMap::new();
                    for d in acted.sends.batches.into_items() {
                        let b = d.message.clone();
                        let prev = released_by_part.insert(b.partition, b);
                        prop_assert!(prev.is_none(), "at most 1 released batch per partition!");
                        unsettled_deliveries.push_back(d);
                    }

                    for (&part, _) in &expected_abandoned {
                        let entry = model.partitions.get_mut(&part).unwrap();
                        if entry.waiting.is_empty() {
                            prop_assert!(!released_by_part.contains_key(&part));
                            model.partitions.remove(&part);
                        } else {
                            let b = released_by_part
                                .remove(&part)
                                .expect("waiting partition must release after PeerStopped");
                            let take_n = entry.waiting.len().min(limits.max_items.get());
                            let expected_items: Vec<u64> = entry.waiting.drain(..take_n).collect();
                            prop_assert_eq!(&b.items, &expected_items);
                            prop_assert_eq!(b.cause, FlushCause::Released);
                            entry.in_flight = Some((b.token, b.items.clone()));
                            let fresh_res = model.record_fresh_token(part, b.token);
                            prop_assert_eq!(fresh_res, Ok(()));
                            model.in_flight_tokens.insert(b.token.get());
                            expected_emitted_order.entry(part).or_default().extend(&b.items);
                            actual_emitted_order.entry(part).or_default().extend(&b.items);
                        }
                    }
                    prop_assert!(released_by_part.is_empty());
                }
            }

            prop_assert_eq!(batcher.definition().partitions(), model.partitions.len());
            prop_assert!(model.verify_conservation().is_ok());
            // Verify every partition's emitted prefix matches accepted FIFO order!
            for (part, emitted) in &actual_emitted_order {
                let acc = accepted_order.get(part).map(Vec::as_slice).unwrap_or(&[]);
                prop_assert!(
                    acc.starts_with(emitted),
                    "partition {part} FIFO violated: emitted={emitted:?}, accepted={acc:?}"
                );
            }
        }
    }
}

#[test]
fn batcher_adversarial_edge_cases_and_5000_partition_churn() {
    let target_addr = SimAddr(710);
    let target = Recipient::<MessageProtocol<SimAddr, Batch<u32, u64>>>::global(target_addr);
    let reply_to = logical_recipient::<BatcherOutcome<u64>>(711);
    let lifecycle_to = logical_recipient::<BatcherLifecycle<u32, u64>>(712);

    // 1. Standard defaults check
    assert_eq!(BatchLimits::standard(), BatchLimits::default());
    assert_eq!(BatchLimits::standard().max_items.get(), 64);
    assert_eq!(BatchLimits::standard().max_pending.get(), 1_024);
    assert_eq!(BatchLimits::standard().max_partitions.get(), 1_024);
    assert_eq!(BatchLimits::standard().linger, None);

    // 2. 5,000-partition churn at max_partitions = 2 -> zero leak!
    let mut batcher = Batcher::new(
        BatchLimits {
            max_items: NonZeroUsize::new(4).unwrap(),
            max_pending: NonZeroUsize::new(4).unwrap(),
            max_partitions: NonZeroUsize::new(2).unwrap(),
            linger: None,
        },
        target,
    )
    .publish_lifecycle(lifecycle_to)
    .initialize()
    .unwrap()
    .behavior;

    for p in 0u32..5_000 {
        let add_act = batcher
            .receive(
                SimAddr(1),
                BatcherMessage::Add {
                    partition: p,
                    item: u64::from(p),
                    reply_to,
                },
            )
            .unwrap();
        assert_eq!(add_act.sends.outcomes[0].message, BatcherOutcome::Accepted);
        if p == 0 {
            assert_eq!(
                add_act.sends.observations.as_slice(),
                &[ObservePeer::new(target_addr)]
            );
        }
        let delivery = add_act.sends.batches.into_items().pop().unwrap();
        let tok = delivery.message.token;

        match p % 3 {
            0 => {
                let done = batcher
                    .receive(
                        SimAddr(1),
                        BatcherMessage::Done {
                            partition: p,
                            token: tok,
                        },
                    )
                    .unwrap();
                assert!(done.sends.lifecycle.is_empty());
            }
            1 => {
                let rej = batcher
                    .transition(BatcherEvent::LogicalBatchSettled(SettledItem::Attempted(
                        ItemSettlement::Rejected {
                            item: delivery,
                            reason: LogicalDeliveryReason::ClosedRecipient,
                        },
                    )))
                    .unwrap();
                assert!(matches!(
                    rej.sends.lifecycle[0].message,
                    BatcherLifecycle::Undelivered { .. }
                ));
            }
            _ => {
                let stop = batcher
                    .transition(BatcherEvent::PeerStopped(PeerStopped::new(
                        target_addr,
                        Ok(Exit::Normal),
                    )))
                    .unwrap();
                assert!(matches!(
                    stop.sends.lifecycle[0].message,
                    BatcherLifecycle::Abandoned { partition, token, .. }
                        if partition == p && token == tok
                ));
            }
        }
    }
    assert_eq!(batcher.definition().partitions(), 0);

    // 3. Unrelated PeerStopped is ignored!
    let a1 = batcher
        .receive(
            SimAddr(1),
            BatcherMessage::Add {
                partition: 1,
                item: 100,
                reply_to,
            },
        )
        .unwrap();
    let d1 = a1.sends.batches.into_items().pop().unwrap();
    let tok1 = d1.message.token;

    let unrelated_stop = batcher
        .transition(BatcherEvent::PeerStopped(PeerStopped::new(
            SimAddr(999_999),
            Err(Crash::Failed),
        )))
        .unwrap();
    assert!(unrelated_stop.sends.lifecycle.is_empty());
    assert_eq!(batcher.definition().partitions(), 1);

    // 4. PeerStopped followed by late Undelivered for same token does not disturb new batch!
    let add_wait = batcher
        .receive(
            SimAddr(1),
            BatcherMessage::Add {
                partition: 1,
                item: 200,
                reply_to,
            },
        )
        .unwrap();
    assert_eq!(add_wait.sends.outcomes[0].message, BatcherOutcome::Accepted);
    let stop_act = batcher
        .transition(BatcherEvent::PeerStopped(PeerStopped::new(
            target_addr,
            Err(Crash::Failed),
        )))
        .unwrap();
    assert_eq!(
        stop_act.sends.lifecycle[0].message,
        BatcherLifecycle::Abandoned {
            partition: 1,
            token: tok1,
            items: NonZeroUsize::new(1).unwrap(),
        }
    );
    let d2 = stop_act.sends.batches.into_items().pop().unwrap();
    assert_eq!(d2.message.items, vec![200]);
    assert_eq!(d2.message.cause, FlushCause::Released);

    // Late rejection of d1 (already Abandoned) -> emits Undelivered(d1) without touching d2!
    let late_rej = batcher
        .transition(BatcherEvent::LogicalBatchSettled(SettledItem::Attempted(
            ItemSettlement::Rejected {
                item: d1.clone(),
                reason: LogicalDeliveryReason::ClosedRecipient,
            },
        )))
        .unwrap();
    assert_eq!(
        late_rej.sends.lifecycle[0].message,
        BatcherLifecycle::Undelivered { batch: d1.message }
    );
    assert!(late_rej.sends.batches.is_empty());
    // d2 is still cleanly in flight and completes with Done!
    let done2 = batcher
        .receive(
            SimAddr(1),
            BatcherMessage::Done {
                partition: 1,
                token: d2.message.token,
            },
        )
        .unwrap();
    assert!(done2.sends.lifecycle.is_empty());
    assert_eq!(batcher.definition().partitions(), 0);

    // 5. linger: Some(10ms) with max_items = 1 -> immediate FlushCause::Full, zero timer!
    let mut b_one = Batcher::new(
        BatchLimits {
            max_items: NonZeroUsize::new(1).unwrap(),
            max_pending: NonZeroUsize::new(2).unwrap(),
            max_partitions: NonZeroUsize::new(2).unwrap(),
            linger: Some(Duration::from_millis(10)),
        },
        target,
    )
    .publish_lifecycle(lifecycle_to)
    .initialize()
    .unwrap()
    .behavior;
    let one_act = b_one
        .receive(
            SimAddr(1),
            BatcherMessage::Add {
                partition: 1,
                item: 42,
                reply_to,
            },
        )
        .unwrap();
    assert!(one_act.sends.linger_timers.is_empty());
    let b1 = one_act.sends.batches.into_items().pop().unwrap();
    assert_eq!(b1.message.cause, FlushCause::Full);
    assert_eq!(b1.message.items, vec![42]);

    // 6. linger: Some(10ms) with LingerScheduled(Rejected) -> must not deadlock!
    let mut b_rej_timer = Batcher::new(
        BatchLimits {
            max_items: NonZeroUsize::new(4).unwrap(),
            max_pending: NonZeroUsize::new(4).unwrap(),
            max_partitions: NonZeroUsize::new(2).unwrap(),
            linger: Some(Duration::from_millis(10)),
        },
        target,
    )
    .publish_lifecycle(lifecycle_to)
    .initialize()
    .unwrap()
    .behavior;
    let add_ling = b_rej_timer
        .receive(
            SimAddr(1),
            BatcherMessage::Add {
                partition: 1,
                item: 55,
                reply_to,
            },
        )
        .unwrap();
    let sched = add_ling.sends.linger_timers.into_items().pop().unwrap();
    let rej_sched = b_rej_timer
        .transition(BatcherEvent::LingerScheduled(SettledItem::Attempted(
            ItemSettlement::Rejected {
                item: sched,
                reason: ScheduleAfterRejection::DeadlineOverflow,
            },
        )))
        .unwrap();
    let flushed = rej_sched.sends.batches.into_items();
    assert_eq!(
        flushed.len(),
        1,
        "rejected linger schedule must flush buffered items instead of deadlocking!"
    );
    assert_eq!(flushed[0].message.items, vec![55]);

    // 7. linger: Some(10ms) with max_pending < max_items (e.g., max_pending=2, max_items=4):
    // Doc says: `max_pending`: "Most items waiting in one partition behind its in-flight batch."
    // While idle (no in-flight batch!), a lingering partition should be able to accumulate up to `max_items` (4)
    // and flush `FlushCause::Full`!
    let mut b_asym = Batcher::new(
        BatchLimits {
            max_items: NonZeroUsize::new(4).unwrap(),
            max_pending: NonZeroUsize::new(2).unwrap(),
            max_partitions: NonZeroUsize::new(2).unwrap(),
            linger: Some(Duration::from_millis(10)),
        },
        target,
    )
    .publish_lifecycle(lifecycle_to)
    .initialize()
    .unwrap()
    .behavior;
    for i in 1u64..=3 {
        let act = b_asym
            .receive(
                SimAddr(1),
                BatcherMessage::Add {
                    partition: 1,
                    item: i,
                    reply_to,
                },
            )
            .unwrap();
        assert_eq!(
            act.sends.outcomes[0].message,
            BatcherOutcome::Accepted,
            "idle lingering partition should admit item {i} up to max_items=4 even when max_pending=2"
        );
        assert!(act.sends.batches.is_empty());
    }
    let fourth = b_asym
        .receive(
            SimAddr(1),
            BatcherMessage::Add {
                partition: 1,
                item: 4,
                reply_to,
            },
        )
        .unwrap();
    assert_eq!(fourth.sends.outcomes[0].message, BatcherOutcome::Accepted);
    let b4 = fourth.sends.batches.into_items().pop().unwrap();
    assert_eq!(b4.message.items, vec![1, 2, 3, 4]);
    assert_eq!(b4.message.cause, FlushCause::Full);
}

// ============================================================================
// SUBSYSTEM 4: routing::RateLimiter
// ============================================================================

type RlTargetProto = MessageProtocol<SimAddr, u64>;
type RlReplyProto = MessageProtocol<SimAddr, RateLimiterOutcome<u64>>;
type TestRateLimiter =
    RateLimiter<SimAddr, u16, u64, Recipient<RlTargetProto>, Recipient<RlReplyProto>>;

/// Independent textbook GCRA reference model in u128 nanoseconds (zero shared code!).
///
/// Tracks exact per-partition `TAT` for GCRA admission, `retry_after` exactness, and true
/// replenishment eviction (`tat > now` — a partition is dropped as soon as its burst is fully
/// replenished, and throttled probes never extend eviction retention).
struct GcraReferenceModel {
    burst: u128,
    replenish_ns: u128,
    max_partitions: usize,
    latest_ns: Option<u128>,
    /// Partition -> `tat_ns`
    tats: BTreeMap<u16, u128>,
}

impl GcraReferenceModel {
    fn new(burst: u32, replenish: Duration, max_partitions: usize) -> Self {
        Self {
            burst: u128::from(burst),
            replenish_ns: replenish.as_nanos(),
            max_partitions,
            latest_ns: None,
            tats: BTreeMap::new(),
        }
    }

    fn effective_now(&mut self, at_ns: u128) -> u128 {
        let now = match self.latest_ns {
            None => at_ns,
            Some(prev) => prev.max(at_ns),
        };
        self.latest_ns = Some(now);
        now
    }

    fn acquire(&mut self, partition: u16, at_ns: u128, value: u64) -> RateLimiterOutcome<u64> {
        let now = self.effective_now(at_ns);
        let tau = (self.burst - 1) * self.replenish_ns;

        if !self.tats.contains_key(&partition) {
            if self.tats.len() >= self.max_partitions {
                self.tats.retain(|_, &mut tat| tat > now);
                if self.tats.len() >= self.max_partitions {
                    return RateLimiterOutcome::PartitionsExhausted { value };
                }
            }
            self.tats.insert(partition, now + self.replenish_ns);
            return RateLimiterOutcome::Admitted;
        }

        let tat = self.tats[&partition];
        let allow_at = tat.saturating_sub(tau);
        if now >= allow_at {
            let new_tat = now.max(tat) + self.replenish_ns;
            self.tats.insert(partition, new_tat);
            RateLimiterOutcome::Admitted
        } else {
            let wait_ns = allow_at - now;
            RateLimiterOutcome::Throttled {
                value,
                retry_after: Duration::from_nanos(wait_ns as u64),
            }
        }
    }
}

#[derive(Clone, Debug)]
struct RlOp {
    partition: u16,
    /// Signed offset in microseconds from current logical time (negative tests backward timestamps!)
    delta_us: i64,
    value: u64,
    /// When throttled, also probe `retry_after - 1ns` and `retry_after`?
    probe_retry_exactness: bool,
}

fn rate_limiter_strategy() -> impl Strategy<Value = (u32, u64, usize, Vec<RlOp>)> {
    let op = (
        0u16..6,
        prop_oneof![
            2 => -5_000i64..0,
            6 => 0i64..20_000,
            2 => 20_000i64..80_000,
        ],
        1u64..100_000,
        prop::bool::weighted(0.25),
    )
        .prop_map(|(partition, delta_us, value, probe_retry_exactness)| RlOp {
            partition,
            delta_us,
            value,
            probe_retry_exactness,
        });

    (
        1u32..=6,
        prop_oneof![Just(1_000u64), Just(5_000u64), Just(10_000u64)], // replenish in us
        1usize..=4,
        prop::collection::vec(op, 40..=75),
    )
}

proptest! {
    #![proptest_config(red_proptest_config())]

    #[test]
    fn rate_limiter_gcra_reference_model_proptest(
        (burst, replenish_us, max_partitions, ops) in rate_limiter_strategy()
    ) {
        let replenish = Duration::from_micros(replenish_us);
        let policy = RatePolicy::new(NonZeroU32::new(burst).unwrap(), replenish)
            .unwrap()
            .with_max_partitions(NonZeroUsize::new(max_partitions).unwrap());
        let mut limiter: Active<TestRateLimiter> = RateLimiter::new(policy)
            .initialize()
            .expect("infallible")
            .behavior;
        let mut model = GcraReferenceModel::new(burst, replenish, max_partitions);

        let target = logical_recipient::<u64>(800);
        let reply_to = logical_recipient::<RateLimiterOutcome<u64>>(801);
        let base_instant = Instant::now();
        // Start at +10 seconds so negative deltas never underflow base_instant
        let mut current_ns: u128 = 10_000_000_000;

        for op in ops {
            let proposed_ns = if op.delta_us >= 0 {
                current_ns + (op.delta_us as u128) * 1_000
            } else {
                current_ns.saturating_sub(op.delta_us.unsigned_abs() as u128 * 1_000)
            };
            // Track true monotonic ceiling for later probes
            let at = base_instant + Duration::from_nanos(proposed_ns as u64);
            let acted = limiter
                .receive(
                    SimAddr(1),
                    RateLimiterMessage::Acquire {
                        partition: op.partition,
                        at,
                        value: op.value,
                        to: target,
                        reply_to,
                    },
                )
                .expect("infallible");

            let expected = model.acquire(op.partition, proposed_ns, op.value);
            current_ns = model.latest_ns.unwrap();

            prop_assert_eq!(acted.sends.outcomes.len(), 1);
            prop_assert_eq!(&acted.sends.outcomes[0].message, &expected);

            match &expected {
                RateLimiterOutcome::Admitted => {
                    prop_assert_eq!(acted.sends.deliveries.len(), 1);
                    prop_assert_eq!(acted.sends.deliveries[0].message, op.value);
                }
                RateLimiterOutcome::Throttled { retry_after, .. } => {
                    prop_assert!(acted.sends.deliveries.is_empty());
                    prop_assert!(*retry_after > Duration::ZERO);

                    if op.probe_retry_exactness {
                        // Probe 1ns BEFORE retry_after -> MUST STILL BE THROTTLED with retry_after == 1ns!
                        let before_ns = current_ns + retry_after.as_nanos() - 1;
                        let before_at = base_instant + Duration::from_nanos(before_ns as u64);
                        let p1 = limiter
                            .receive(
                                SimAddr(1),
                                RateLimiterMessage::Acquire {
                                    partition: op.partition,
                                    at: before_at,
                                    value: 777_001,
                                    to: target,
                                    reply_to,
                                },
                            )
                            .expect("infallible");
                        let exp1 = model.acquire(op.partition, before_ns, 777_001);
                        let _ = model.latest_ns.unwrap();
                        prop_assert_eq!(
                            &exp1,
                            &RateLimiterOutcome::Throttled {
                                value: 777_001,
                                retry_after: Duration::from_nanos(1),
                            }
                        );
                        prop_assert_eq!(&p1.sends.outcomes[0].message, &exp1);
                        prop_assert!(p1.sends.deliveries.is_empty());

                        // Probe at EXACT retry_after -> MUST BE ADMITTED!
                        let exact_ns = before_ns + 1;
                        let exact_at = base_instant + Duration::from_nanos(exact_ns as u64);
                        let p2 = limiter
                            .receive(
                                SimAddr(1),
                                RateLimiterMessage::Acquire {
                                    partition: op.partition,
                                    at: exact_at,
                                    value: 777_002,
                                    to: target,
                                    reply_to,
                                },
                            )
                            .expect("infallible");
                        let exp2 = model.acquire(op.partition, exact_ns, 777_002);
                        current_ns = model.latest_ns.unwrap();
                        prop_assert_eq!(exp2, RateLimiterOutcome::Admitted);
                        prop_assert_eq!(&p2.sends.outcomes[0].message, &RateLimiterOutcome::Admitted);
                        prop_assert_eq!(p2.sends.deliveries.len(), 1);
                        prop_assert_eq!(p2.sends.deliveries[0].message, 777_002);
                    }
                }
                RateLimiterOutcome::PartitionsExhausted { .. } => {
                    prop_assert!(acted.sends.deliveries.is_empty());
                }
            }

            prop_assert!(limiter.definition().partitions() <= max_partitions);
        }
    }
}

#[test]
fn rate_limiter_config_validation_boundaries_churn_and_non_clone() {
    // 1. Validation errors & defaults
    assert_eq!(
        RatePolicy::new(NonZeroU32::new(1).unwrap(), Duration::ZERO),
        Err(RateLimiterConfigError::ZeroReplenishInterval)
    );
    assert_eq!(
        RatePolicy::new(NonZeroU32::new(u32::MAX).unwrap(), Duration::from_secs(100)),
        Err(RateLimiterConfigError::BurstPeriodOverflow {
            burst: NonZeroU32::new(u32::MAX).unwrap(),
        })
    );
    assert_eq!(
        RatePolicy::new(NonZeroU32::new(2).unwrap(), Duration::MAX),
        Err(RateLimiterConfigError::BurstPeriodOverflow {
            burst: NonZeroU32::new(2).unwrap(),
        })
    );
    assert_eq!(RatePolicy::standard(), RatePolicy::default());

    // 2. Non-Clone payload conservation + exact idle-partition eviction boundary
    let policy = RatePolicy::new(NonZeroU32::new(2).unwrap(), Duration::from_millis(10))
        .unwrap()
        .with_max_partitions(NonZeroUsize::new(2).unwrap());
    let mut limiter = RateLimiter::<
        SimAddr,
        u32,
        AffineJob,
        Recipient<MessageProtocol<SimAddr, AffineJob>>,
        Recipient<MessageProtocol<SimAddr, RateLimiterOutcome<AffineJob>>>,
    >::new(policy)
    .initialize()
    .unwrap()
    .behavior;

    let target = logical_recipient::<AffineJob>(810);
    let reply_to = logical_recipient::<RateLimiterOutcome<AffineJob>>(811);
    let t0 = Instant::now();

    // P1 acquires 1 (TAT = t0 + 10ms), P2 acquires 2 (TAT = t0 + 20ms)
    let a1 = limiter
        .receive(
            SimAddr(1),
            RateLimiterMessage::Acquire {
                partition: 1,
                at: t0,
                value: AffineJob::new(1, "p1-1"),
                to: target,
                reply_to,
            },
        )
        .unwrap();
    assert_eq!(a1.sends.outcomes[0].message, RateLimiterOutcome::Admitted);
    assert_eq!(a1.sends.deliveries[0].message, AffineJob::new(1, "p1-1"));

    for i in 2..=3 {
        let a = limiter
            .receive(
                SimAddr(1),
                RateLimiterMessage::Acquire {
                    partition: 2,
                    at: t0,
                    value: AffineJob::new(i, "p2"),
                    to: target,
                    reply_to,
                },
            )
            .unwrap();
        assert_eq!(a.sends.outcomes[0].message, RateLimiterOutcome::Admitted);
    }
    assert_eq!(limiter.definition().partitions(), 2);

    // P2 3rd request at t0 -> Throttled(10ms) with AffineJob returned intact!
    let th = limiter
        .receive(
            SimAddr(1),
            RateLimiterMessage::Acquire {
                partition: 2,
                at: t0,
                value: AffineJob::new(4, "p2-throttled"),
                to: target,
                reply_to,
            },
        )
        .unwrap();
    assert!(th.sends.deliveries.is_empty());
    assert_eq!(
        th.sends.outcomes[0].message,
        RateLimiterOutcome::Throttled {
            value: AffineJob::new(4, "p2-throttled"),
            retry_after: Duration::from_millis(10),
        }
    );

    // P3 at t0 + 20ms - 1ns -> P2 (2 reqs, TAT=20ms) still replenishing; P3 at exact t0 + 20ms -> Admitted!
    let exh = limiter
        .receive(
            SimAddr(1),
            RateLimiterMessage::Acquire {
                partition: 3,
                at: t0 + Duration::from_millis(10) - Duration::from_nanos(1),
                value: AffineJob::new(5, "p3-exhausted"),
                to: target,
                reply_to,
            },
        )
        .unwrap();
    assert!(exh.sends.deliveries.is_empty());
    assert_eq!(
        exh.sends.outcomes[0].message,
        RateLimiterOutcome::PartitionsExhausted {
            value: AffineJob::new(5, "p3-exhausted"),
        }
    );

    let adm3 = limiter
        .receive(
            SimAddr(1),
            RateLimiterMessage::Acquire {
                partition: 3,
                at: t0 + Duration::from_millis(20),
                value: AffineJob::new(6, "p3-admitted"),
                to: target,
                reply_to,
            },
        )
        .unwrap();
    assert_eq!(adm3.sends.outcomes[0].message, RateLimiterOutcome::Admitted);
    assert_eq!(
        adm3.sends.deliveries[0].message,
        AffineJob::new(6, "p3-admitted")
    );
    assert_eq!(limiter.definition().partitions(), 1);

    // 3. 5,000-partition churn across advancing time -> bounded at max_partitions=2, zero leak!
    let mut t = t0 + Duration::from_millis(100);
    for p in 100u32..5_100 {
        t += Duration::from_millis(20);
        let act = limiter
            .receive(
                SimAddr(1),
                RateLimiterMessage::Acquire {
                    partition: p,
                    at: t,
                    value: AffineJob::new(u64::from(p), "churn"),
                    to: target,
                    reply_to,
                },
            )
            .unwrap();
        assert_eq!(act.sends.outcomes[0].message, RateLimiterOutcome::Admitted);
        assert!(limiter.definition().partitions() <= 2);
    }
}

// ============================================================================
// SUBSYSTEM 5: Stash & UnlimitedStash
// ============================================================================

#[derive(Clone, Debug, PartialEq, Eq)]
enum StashMsg {
    Work {
        id: u64,
        tag: u8,
        stop_if_delivered: bool,
        flip_unready_after: bool,
    },
    Bypass {
        id: u64,
    },
    Release {
        id: u64,
        set_ready: bool,
        set_tag: Option<u8>,
        stop_now: bool,
    },
}

type StashOutProto = MessageProtocol<SimAddr, (SimAddr, u64)>;

#[derive(Clone, Debug, PartialEq, Eq)]
struct StashInner {
    ready: bool,
    accept_tag: Option<u8>,
    delivered: Vec<(SimAddr, StashMsg)>,
    ticks: Vec<u64>,
    out_to: Recipient<StashOutProto>,
}

impl StashInner {
    fn new(out_to: Recipient<StashOutProto>) -> Self {
        Self {
            ready: false,
            accept_tag: None,
            delivered: Vec::new(),
            ticks: Vec::new(),
            out_to,
        }
    }
}

impl Protocol for StashInner {
    type Addr = SimAddr;
    type Msg = StashMsg;
}

impl BehaviorBase for StashInner {
    type Base = Self;
    fn base(&self) -> &Self::Base {
        self
    }
}

impl Behavior for StashInner {
    type Protocol = Self;
    type Event = EventLayer<u64, User<SimAddr, StashMsg>>;
    type Sends = Vec<Delivery<StashOutProto>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Owned(tick) => {
                self.ticks.push(tick);
                Ok(Actions::cont())
            }
            EventLayer::Inner(user) => {
                let id = match &user.message {
                    StashMsg::Work { id, .. }
                    | StashMsg::Bypass { id }
                    | StashMsg::Release { id, .. } => *id,
                };
                let mut should_stop = false;
                match &user.message {
                    StashMsg::Work {
                        stop_if_delivered,
                        flip_unready_after,
                        ..
                    } => {
                        if *flip_unready_after {
                            self.ready = false;
                        }
                        should_stop = *stop_if_delivered;
                    }
                    StashMsg::Bypass { .. } => {}
                    StashMsg::Release {
                        set_ready,
                        set_tag,
                        stop_now,
                        ..
                    } => {
                        self.ready = *set_ready;
                        self.accept_tag = *set_tag;
                        should_stop = *stop_now;
                    }
                }
                self.delivered.push((user.from, user.message));
                let sends = vec![Delivery::new(self.out_to, (user.from, id))];
                if should_stop {
                    Ok(Actions::new(sends, Creations::empty(), Step::Stop(Stopped)))
                } else {
                    Ok(Actions::send(sends))
                }
            }
        }
    }
}

fn stash_route_policy(inner: &StashInner, msg: &StashMsg) -> StashRoute {
    match msg {
        StashMsg::Work { tag, .. } => {
            if !inner.ready {
                StashRoute::Stash
            } else if let Some(expected) = inner.accept_tag {
                if *tag == expected {
                    StashRoute::Deliver
                } else {
                    StashRoute::Stash
                }
            } else {
                StashRoute::Deliver
            }
        }
        StashMsg::Bypass { .. } => StashRoute::Deliver,
        StashMsg::Release { .. } => StashRoute::Release,
    }
}

/// Zero-shared-code `VecDeque` reference model of `Stash<StashInner, R>`.
struct StashReferenceModel {
    inner: StashInner,
    limit: usize,
    held: VecDeque<User<SimAddr, StashMsg>>,
}

impl StashReferenceModel {
    fn new(limit: usize, out_to: Recipient<StashOutProto>) -> Self {
        Self {
            inner: StashInner::new(out_to),
            limit,
            held: VecDeque::new(),
        }
    }

    fn apply_inner(&mut self, user: User<SimAddr, StashMsg>) -> (Vec<(SimAddr, u64)>, bool) {
        let id = match &user.message {
            StashMsg::Work { id, .. } | StashMsg::Bypass { id } | StashMsg::Release { id, .. } => {
                *id
            }
        };
        let mut stop = false;
        match &user.message {
            StashMsg::Work {
                stop_if_delivered,
                flip_unready_after,
                ..
            } => {
                if *flip_unready_after {
                    self.inner.ready = false;
                }
                stop = *stop_if_delivered;
            }
            StashMsg::Bypass { .. } => {}
            StashMsg::Release {
                set_ready,
                set_tag,
                stop_now,
                ..
            } => {
                self.inner.ready = *set_ready;
                self.inner.accept_tag = *set_tag;
                stop = *stop_now;
            }
        }
        self.inner.delivered.push((user.from, user.message));
        (vec![(user.from, id)], stop)
    }

    fn step_user(
        &mut self,
        user: User<SimAddr, StashMsg>,
    ) -> (Vec<(SimAddr, u64)>, Vec<User<SimAddr, StashMsg>>, bool) {
        match stash_route_policy(&self.inner, &user.message) {
            StashRoute::Stash => {
                if self.held.len() >= self.limit {
                    (Vec::new(), vec![user], false)
                } else {
                    self.held.push_back(user);
                    (Vec::new(), Vec::new(), false)
                }
            }
            StashRoute::Deliver => {
                let (sends, stop) = self.apply_inner(user);
                (sends, Vec::new(), stop)
            }
            StashRoute::Release => {
                let (mut sends, stop) = self.apply_inner(user);
                if stop {
                    return (sends, Vec::new(), true);
                }
                let mut to_replay = std::mem::take(&mut self.held);
                let mut reheld = VecDeque::new();
                while let Some(item) = to_replay.pop_front() {
                    match stash_route_policy(&self.inner, &item.message) {
                        StashRoute::Stash => {
                            reheld.push_back(item);
                        }
                        StashRoute::Deliver | StashRoute::Release => {
                            let (item_sends, item_stop) = self.apply_inner(item);
                            sends.extend(item_sends);
                            if item_stop {
                                // Retain reheld prefix followed by untouched suffix!
                                reheld.extend(to_replay);
                                self.held = reheld;
                                return (sends, Vec::new(), true);
                            }
                        }
                    }
                }
                self.held = reheld;
                (sends, Vec::new(), false)
            }
        }
    }
}

#[derive(Clone, Debug)]
enum StashOp {
    Work {
        from: u64,
        tag: u8,
        stop_if_delivered: bool,
        flip_unready_after: bool,
    },
    Bypass {
        from: u64,
    },
    Release {
        from: u64,
        set_ready: bool,
        set_tag: Option<u8>,
        stop_now: bool,
    },
    NonUserTick(u64),
}

fn stash_strategy() -> impl Strategy<Value = (usize, Vec<StashOp>)> {
    let op = prop_oneof![
        5 => (1u64..10, 0u8..3, prop::bool::weighted(0.08), prop::bool::weighted(0.25))
            .prop_map(|(from, tag, stop_if_delivered, flip_unready_after)| StashOp::Work {
                from,
                tag,
                stop_if_delivered,
                flip_unready_after,
            }),
        2 => (1u64..10).prop_map(|from| StashOp::Bypass { from }),
        3 => (
            1u64..10,
            any::<bool>(),
            prop_oneof![Just(None), Just(Some(0u8)), Just(Some(1u8)), Just(Some(2u8))],
            prop::bool::weighted(0.08),
        )
            .prop_map(|(from, set_ready, set_tag, stop_now)| StashOp::Release {
                from,
                set_ready,
                set_tag,
                stop_now,
            }),
        1 => (1u64..1000).prop_map(StashOp::NonUserTick),
    ];
    (0usize..=6, prop::collection::vec(op, 30..=65))
}

proptest! {
    #![proptest_config(red_proptest_config())]

    #[test]
    fn stash_reference_model_proptest((limit, ops) in stash_strategy()) {
        let out_to = logical_recipient::<(SimAddr, u64)>(950);
        let refuse_to = logical_recipient::<User<SimAddr, StashMsg>>(951);

        let mut stash = Stash::new(StashInner::new(out_to), limit, refuse_to, stash_route_policy)
            .initialize()
            .expect("infallible")
            .behavior;
        let mut model = StashReferenceModel::new(limit, out_to);
        let mut next_id = 1u64;

        for op in ops {
            match op {
                StashOp::NonUserTick(tick) => {
                    let acted = stash
                        .transition(EventLayer::Owned(tick))
                        .expect("infallible");
                    model.inner.ticks.push(tick);
                    prop_assert!(acted.sends.actor.is_empty());
                    prop_assert!(acted.sends.refusals.is_empty());
                    prop_assert_eq!(acted.become_, Step::Continue);
                }
                StashOp::Work {
                    from,
                    tag,
                    stop_if_delivered,
                    flip_unready_after,
                } => {
                    let id = next_id;
                    next_id += 1;
                    let msg = StashMsg::Work {
                        id,
                        tag,
                        stop_if_delivered,
                        flip_unready_after,
                    };
                    let acted = stash.receive(SimAddr(from), msg.clone()).expect("infallible");
                    let (exp_sends, exp_refusals, exp_stop) = model.step_user(User {
                        from: SimAddr(from),
                        message: msg,
                    });
                    let act_sends: Vec<(SimAddr, u64)> =
                        acted.sends.actor.into_iter().map(|d| d.message).collect();
                    let act_refusals: Vec<User<SimAddr, StashMsg>> =
                        acted.sends.refusals.into_iter().map(|d| d.message).collect();
                    prop_assert_eq!(act_sends, exp_sends);
                    prop_assert_eq!(act_refusals, exp_refusals);
                    prop_assert_eq!(
                        acted.become_,
                        if exp_stop { Step::Stop(Stopped) } else { Step::Continue }
                    );
                    if exp_stop {
                        break;
                    }
                }
                StashOp::Bypass { from } => {
                    let id = next_id;
                    next_id += 1;
                    let msg = StashMsg::Bypass { id };
                    let acted = stash.receive(SimAddr(from), msg.clone()).expect("infallible");
                    let (exp_sends, exp_refusals, exp_stop) = model.step_user(User {
                        from: SimAddr(from),
                        message: msg,
                    });
                    let act_sends: Vec<(SimAddr, u64)> =
                        acted.sends.actor.into_iter().map(|d| d.message).collect();
                    let act_refusals: Vec<User<SimAddr, StashMsg>> =
                        acted.sends.refusals.into_iter().map(|d| d.message).collect();
                    prop_assert_eq!(act_sends, exp_sends);
                    prop_assert_eq!(act_refusals, exp_refusals);
                    prop_assert_eq!(
                        acted.become_,
                        if exp_stop { Step::Stop(Stopped) } else { Step::Continue }
                    );
                }
                StashOp::Release {
                    from,
                    set_ready,
                    set_tag,
                    stop_now,
                } => {
                    let id = next_id;
                    next_id += 1;
                    let msg = StashMsg::Release {
                        id,
                        set_ready,
                        set_tag,
                        stop_now,
                    };
                    let acted = stash.receive(SimAddr(from), msg.clone()).expect("infallible");
                    let (exp_sends, exp_refusals, exp_stop) = model.step_user(User {
                        from: SimAddr(from),
                        message: msg,
                    });
                    let act_sends: Vec<(SimAddr, u64)> =
                        acted.sends.actor.into_iter().map(|d| d.message).collect();
                    let act_refusals: Vec<User<SimAddr, StashMsg>> =
                        acted.sends.refusals.into_iter().map(|d| d.message).collect();
                    prop_assert_eq!(act_sends, exp_sends);
                    prop_assert_eq!(act_refusals, exp_refusals);
                    prop_assert_eq!(
                        acted.become_,
                        if exp_stop { Step::Stop(Stopped) } else { Step::Continue }
                    );
                    if exp_stop {
                        break;
                    }
                }
            }
            prop_assert_eq!(stash.definition().held(), model.held.len());
            prop_assert_eq!(stash.stashed(), model.held.len());
            prop_assert_eq!(stash.base(), &model.inner);
        }

        // Verify exact FIFO contents of remaining held items via `take()` (by checking Stash on fresh copy? No, Active<Stash> borrows &mut via definition? Wait: Active only exposes &B!).
        // We verify exact held order by draining with an unconditional Release(ready=true, tag=None)!
        let final_release = stash
            .receive(
                SimAddr(99),
                StashMsg::Release {
                    id: 999_999,
                    set_ready: true,
                    set_tag: None,
                    stop_now: false,
                },
            )
            .expect("infallible");
        let (exp_sends, exp_refusals, exp_stop) = model.step_user(User {
            from: SimAddr(99),
            message: StashMsg::Release {
                id: 999_999,
                set_ready: true,
                set_tag: None,
                stop_now: false,
            },
        });
        let act_sends: Vec<(SimAddr, u64)> =
            final_release.sends.actor.into_iter().map(|d| d.message).collect();
        let act_refusals: Vec<User<SimAddr, StashMsg>> =
            final_release.sends.refusals.into_iter().map(|d| d.message).collect();
        prop_assert_eq!(act_sends, exp_sends);
        prop_assert_eq!(act_refusals, exp_refusals);
        prop_assert_eq!(
            final_release.become_,
            if exp_stop { Step::Stop(Stopped) } else { Step::Continue }
        );
        prop_assert_eq!(stash.base(), &model.inner);
        prop_assert_eq!(stash.definition().held(), model.held.len());
    }
}

#[test]
fn stash_release_stays_unready_and_refusal_limit_and_mid_replay_stop() {
    let out_to = logical_recipient::<(SimAddr, u64)>(960);
    let refuse_to = logical_recipient::<User<SimAddr, StashMsg>>(961);

    // 1. Release when inner stays unready at FULL capacity:
    // ALL held items stay stashed in exact FIFO order, ZERO run, ZERO refused!
    let mut stash = Stash::new(StashInner::new(out_to), 3, refuse_to, stash_route_policy)
        .initialize()
        .unwrap()
        .behavior;

    for i in 1u64..=3 {
        let act = stash
            .receive(
                SimAddr(i),
                StashMsg::Work {
                    id: i,
                    tag: 0,
                    stop_if_delivered: false,
                    flip_unready_after: false,
                },
            )
            .unwrap();
        assert!(act.sends.actor.is_empty() && act.sends.refusals.is_empty());
    }
    assert_eq!(stash.stashed(), 3);

    // 4th Work item hits limit -> refused with exact original User { from, message }, held unchanged!
    let over = stash
        .receive(
            SimAddr(44),
            StashMsg::Work {
                id: 4,
                tag: 0,
                stop_if_delivered: false,
                flip_unready_after: false,
            },
        )
        .unwrap();
    assert!(over.sends.actor.is_empty());
    assert_eq!(over.sends.refusals.len(), 1);
    assert_eq!(
        over.sends.refusals[0].message,
        User {
            from: SimAddr(44),
            message: StashMsg::Work {
                id: 4,
                tag: 0,
                stop_if_delivered: false,
                flip_unready_after: false,
            },
        }
    );
    assert_eq!(stash.stashed(), 3);

    // Release arrives, runs inner, inner STAYS UNREADY (`set_ready: false`)!
    let rel_unready = stash
        .receive(
            SimAddr(10),
            StashMsg::Release {
                id: 100,
                set_ready: false,
                set_tag: None,
                stop_now: false,
            },
        )
        .unwrap();
    // ONLY the Release message itself ran; 0 held items ran; 0 refusals!
    let unready_actor_msgs: Vec<_> = rel_unready
        .sends
        .actor
        .into_iter()
        .map(|d| d.message)
        .collect();
    assert_eq!(unready_actor_msgs, vec![(SimAddr(10), 100)]);
    assert!(rel_unready.sends.refusals.is_empty());
    assert_eq!(stash.stashed(), 3);

    // Now actually become ready -> held items [1, 2, 3] replay in exact FIFO order with exact original senders!
    let rel_ready = stash
        .receive(
            SimAddr(11),
            StashMsg::Release {
                id: 101,
                set_ready: true,
                set_tag: None,
                stop_now: false,
            },
        )
        .unwrap();
    let ready_actor_msgs: Vec<_> = rel_ready
        .sends
        .actor
        .into_iter()
        .map(|d| d.message)
        .collect();
    assert_eq!(
        ready_actor_msgs,
        vec![
            (SimAddr(11), 101),
            (SimAddr(1), 1),
            (SimAddr(2), 2),
            (SimAddr(3), 3),
        ]
    );
    assert!(rel_ready.sends.refusals.is_empty());
    assert_eq!(stash.stashed(), 0);

    // 2. Mid-replay stop with prior re-stashed item:
    // Use raw `Stash` + `behavior::delegate_transition` so we can also call `.take()` directly!
    let mut raw_stash = Stash::new(StashInner::new(out_to), 5, refuse_to, stash_route_policy);
    let raw_init = behavior::initialize(&mut raw_stash).unwrap();
    assert_eq!(raw_init.become_, Step::Continue);
    // Stash: [M0(tag=2, will re-stash), M1(tag=1, runs), M2(tag=1, stops!), M3(tag=1, untouched), M4(tag=2, untouched)]
    let msgs = [
        (
            SimAddr(1),
            StashMsg::Work {
                id: 10,
                tag: 2,
                stop_if_delivered: false,
                flip_unready_after: false,
            },
        ),
        (
            SimAddr(2),
            StashMsg::Work {
                id: 11,
                tag: 1,
                stop_if_delivered: false,
                flip_unready_after: false,
            },
        ),
        (
            SimAddr(3),
            StashMsg::Work {
                id: 12,
                tag: 1,
                stop_if_delivered: true,
                flip_unready_after: false,
            },
        ),
        (
            SimAddr(4),
            StashMsg::Work {
                id: 13,
                tag: 1,
                stop_if_delivered: false,
                flip_unready_after: false,
            },
        ),
        (
            SimAddr(5),
            StashMsg::Work {
                id: 14,
                tag: 2,
                stop_if_delivered: false,
                flip_unready_after: false,
            },
        ),
    ];
    for (from, m) in msgs {
        let act = behavior::delegate_transition(
            &mut raw_stash,
            EventLayer::Inner(User { from, message: m }),
        )
        .unwrap();
        assert!(act.sends.actor.is_empty() && act.sends.refusals.is_empty());
    }
    let rel_stop = behavior::delegate_transition(
        &mut raw_stash,
        EventLayer::Inner(User {
            from: SimAddr(9),
            message: StashMsg::Release {
                id: 99,
                set_ready: true,
                set_tag: Some(1),
                stop_now: false,
            },
        }),
    )
    .unwrap();
    assert_eq!(rel_stop.become_, Step::Stop(Stopped));
    let rel_stop_msgs: Vec<_> = rel_stop
        .sends
        .actor
        .into_iter()
        .map(|d| d.message)
        .collect();
    assert_eq!(
        rel_stop_msgs,
        vec![(SimAddr(9), 99), (SimAddr(2), 11), (SimAddr(3), 12)]
    );
    assert!(rel_stop.sends.refusals.is_empty());
    // Remaining held via take() MUST be [M0, M3, M4] (reheld prefix + untouched suffix in exact arrival order)!
    let remaining: Vec<(SimAddr, u64)> = raw_stash
        .take()
        .into_iter()
        .map(|u| {
            let StashMsg::Work { id, .. } = u.message else {
                panic!("expected Work")
            };
            (u.from, id)
        })
        .collect();
    assert_eq!(
        remaining,
        vec![(SimAddr(1), 10), (SimAddr(4), 13), (SimAddr(5), 14)]
    );
    // Second take() is empty!
    let second_raw_take = raw_stash.take();
    assert!(second_raw_take.is_empty());

    // 3. Stop on releasing message itself -> ZERO held items replayed!
    let mut stop_rel = Stash::new(StashInner::new(out_to), 3, refuse_to, stash_route_policy);
    let stop_rel_init = behavior::initialize(&mut stop_rel).unwrap();
    assert_eq!(stop_rel_init.become_, Step::Continue);
    let stashed_one = behavior::delegate_transition(
        &mut stop_rel,
        EventLayer::Inner(User {
            from: SimAddr(1),
            message: StashMsg::Work {
                id: 1,
                tag: 0,
                stop_if_delivered: false,
                flip_unready_after: false,
            },
        }),
    )
    .unwrap();
    assert_eq!(stashed_one.become_, Step::Continue);
    let stopped_on_rel = behavior::delegate_transition(
        &mut stop_rel,
        EventLayer::Inner(User {
            from: SimAddr(2),
            message: StashMsg::Release {
                id: 2,
                set_ready: true,
                set_tag: None,
                stop_now: true,
            },
        }),
    )
    .unwrap();
    assert_eq!(stopped_on_rel.become_, Step::Stop(Stopped));
    let stopped_on_rel_msgs: Vec<_> = stopped_on_rel
        .sends
        .actor
        .into_iter()
        .map(|d| d.message)
        .collect();
    assert_eq!(stopped_on_rel_msgs, vec![(SimAddr(2), 2)]);
    assert_eq!(stop_rel.held(), 1);
    let stop_rel_taken = stop_rel.take();
    assert_eq!(stop_rel_taken.len(), 1);

    // 4. UnlimitedStash with non-Clone payload + take() idempotence!
    struct AffineInner {
        ready: bool,
        received: Vec<AffineJob>,
    }
    enum AffineMsg {
        Job(AffineJob),
        Open(AffineJob),
    }
    impl Protocol for AffineInner {
        type Addr = SimAddr;
        type Msg = AffineMsg;
    }
    impl BehaviorBase for AffineInner {
        type Base = Self;
        fn base(&self) -> &Self::Base {
            self
        }
    }
    impl Behavior for AffineInner {
        type Protocol = Self;
        type Event = User<SimAddr, AffineMsg>;
        type Sends = Vec<Never>;
        type Ph = Never;
        type Error = Never;
        type Birth = NoBirths;
        fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
            match event.message {
                AffineMsg::Job(j) => self.received.push(j),
                AffineMsg::Open(j) => {
                    self.ready = true;
                    self.received.push(j);
                }
            }
            Ok(Actions::cont())
        }
    }
    fn affine_route(inner: &AffineInner, msg: &AffineMsg) -> StashRoute {
        match msg {
            AffineMsg::Job(_) if !inner.ready => StashRoute::Stash,
            AffineMsg::Job(_) => StashRoute::Deliver,
            AffineMsg::Open(_) => StashRoute::Release,
        }
    }
    let mut unlim = UnlimitedStash::new(
        AffineInner {
            ready: false,
            received: Vec::new(),
        },
        affine_route,
    );
    let unlim_init = behavior::initialize(&mut unlim).unwrap();
    assert_eq!(unlim_init.become_, Step::Continue);
    let u1 = behavior::delegate_transition(
        &mut unlim,
        User {
            from: SimAddr(1),
            message: AffineMsg::Job(AffineJob::new(1, "a")),
        },
    )
    .unwrap();
    assert_eq!(u1.become_, Step::Continue);
    let u2 = behavior::delegate_transition(
        &mut unlim,
        User {
            from: SimAddr(2),
            message: AffineMsg::Job(AffineJob::new(2, "b")),
        },
    )
    .unwrap();
    assert_eq!(u2.become_, Step::Continue);
    assert_eq!(unlim.held(), 2);
    assert_eq!(unlim.stashed_messages(), 2);
    let taken = unlim.take();
    assert_eq!(taken.len(), 2);
    assert_eq!(unlim.held(), 0);
    let second_unlim_take = unlim.take();
    assert!(second_unlim_take.is_empty());

    // Re-stash two more and release via Open -> exact FIFO delivery of non-Clone jobs!
    let u3 = behavior::delegate_transition(
        &mut unlim,
        User {
            from: SimAddr(3),
            message: AffineMsg::Job(AffineJob::new(3, "c")),
        },
    )
    .unwrap();
    assert_eq!(u3.become_, Step::Continue);
    let u4 = behavior::delegate_transition(
        &mut unlim,
        User {
            from: SimAddr(4),
            message: AffineMsg::Open(AffineJob::new(4, "open")),
        },
    )
    .unwrap();
    assert_eq!(u4.become_, Step::Continue);
    assert_eq!(unlim.held(), 0);
    assert_eq!(
        unlim.base().received,
        vec![AffineJob::new(4, "open"), AffineJob::new(3, "c")]
    );
}

// ============================================================================
// Additional Deep Adversarial Edge-Case & Mutant-Killing Tests
// ============================================================================

#[test]
fn keyed_pool_rebalance_while_active_and_evict_idle_lru_and_multi_role_dwell_timer() {
    let t0 = Instant::now();
    // 2 roles, capacity = 2, backlog = 2, EvictIdleLru, dwell = 100ms
    let mut keyed = KeyedPoolHarness::<u16, u64, u64, RetryOnInterruption>::start(
        2,
        select_mod_2,
        2,
        BindingCapacity::new(2)
            .unwrap()
            .with_retention(KeyRetentionPolicy::EvictIdleLru),
        Some(QueueDwell::new(Duration::from_millis(100)).unwrap()),
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(2, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0,
    );
    let workers: Vec<SimAddr> = keyed.worker_creation_by_addr.keys().copied().collect();

    // 1. Bind K0 on role 0 (active job on gen1), bind K1 on role 1 (idle after completion).
    keyed.submit(1, 0, 100, t0);
    let KeyedOutcome::Accepted { binding: b0_g1, .. } = keyed.drain_outcomes().pop().unwrap()
    else {
        panic!("K0 accepted");
    };
    let g1 = b0_g1.generation().clone();

    keyed.submit(2, 1, 200, t0);
    let KeyedOutcome::Accepted { binding: b1_g2, .. } = keyed.drain_outcomes().pop().unwrap()
    else {
        panic!("K1 accepted");
    };
    let g_k1 = b1_g2.generation().clone();

    // Rebalance K0 from role 0 (gen g1, which STILL has an active in-flight job!) to role 1 -> creates gen g2 (which has 0 active jobs!).
    keyed.rebalance(10, 0, BindingExpectation::Exact(g1.clone()), 1);
    let reb = keyed.drain_binding_replies();
    assert_eq!(reb.len(), 1);
    let BindingReply::Rebalanced { prior, current, .. } = &reb[0] else {
        panic!("expected Rebalanced");
    };
    assert_eq!(prior.generation(), &g1);
    let g2 = current.generation().clone();
    assert_ne!(g1, g2);
    assert_eq!(*current.role(), 1);

    // K1 completes its job on role 1 -> K1 is idle; K0's NEW generation g2 has 0 active jobs,
    // while K0's OLD generation g1 still runs on role 0!
    // Doc: "A binding is idle while its current generation has no queued or assigned job."
    // When K2 arrives, one of the two idle bindings (g2 or g_k1) is evicted, AND when g1 later completes
    // on role 0 it must NOT panic or underflow active count!
    assert!(keyed.complete_worker(workers[1], |x| x, t0 + Duration::from_millis(5)));
    let _ = keyed.drain_outcomes();

    keyed.submit(3, 2, 300, t0 + Duration::from_millis(10));
    let lc = keyed.drain_lifecycle();
    assert_eq!(lc.len(), 1, "one idle binding must be evicted");
    let evicted_is_valid = matches!(
        lc[0].event(),
        PoolLifecycleEvent::BindingEvicted { generation } if generation == &g2 || generation == &g_k1
    );
    assert!(evicted_is_valid);
    let keyed_admitted_out = keyed.drain_outcomes().pop().unwrap();
    assert!(matches!(keyed_admitted_out, KeyedOutcome::Accepted { .. }));

    // Complete K0's old gen1 job on role 0 -> must succeed cleanly without underflow or panic!
    assert!(keyed.complete_worker(workers[0], |x| x, t0 + Duration::from_millis(15)));
    let comp_old = keyed.drain_outcomes();
    assert!(comp_old.iter().any(|o| matches!(
        o,
        KeyedOutcome::Completed { binding, worker_result: 100, .. } if binding.generation() == &g1
    )));

    // 2. Multi-role earlier-deadline timer shortening:
    // Occupy both roles, queue a LATER deadline on role 0, then an EARLIER deadline on role 1 ->
    // firing timers at the earlier deadline MUST expire role 1's job promptly (not wait for role 0's deadline)!
    let mut keyed2 = KeyedPoolHarness::<u16, u64, u64, RetryOnInterruption>::start(
        2,
        select_mod_2,
        2,
        BindingCapacity::new(4).unwrap(),
        Some(QueueDwell::new(Duration::from_millis(100)).unwrap()),
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(2, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0,
    );
    let t_base = t0 + Duration::from_millis(100);
    keyed2.submit(1, 0, 1, t_base); // occupies role 0
    keyed2.submit(2, 1, 2, t_base); // occupies role 1
    // Queue on role 0 with submitted_at = t_base + 50ms (expires at t_base + 150ms)
    keyed2.submit(3, 0, 30, t_base + Duration::from_millis(50));
    // Queue on role 1 with EARLIER submitted_at = t_base + 10ms (waited in mailbox; expires at t_base + 110ms!)
    keyed2.submit(4, 1, 40, t_base + Duration::from_millis(10));
    let _ = keyed2.drain_outcomes();

    // Advance timers ONLY to t_base + 110ms (40ms BEFORE role 0's deadline!) -> role 1's job 40 MUST expire now!
    keyed2.fire_due_timers(t_base + Duration::from_millis(110));
    let early_out = keyed2.drain_outcomes();
    assert_eq!(early_out.len(), 1);
    assert!(matches!(
        &early_out[0],
        KeyedOutcome::ReturnedQueued {
            payload: 40,
            reason: KeyedQueuedReturnReason::DwellExceeded,
            ..
        }
    ));

    // Advance timers to t_base + 150ms -> role 0's job 30 MUST expire now via re-armed timer!
    keyed2.fire_due_timers(t_base + Duration::from_millis(150));
    let late_out = keyed2.drain_outcomes();
    assert_eq!(late_out.len(), 1);
    assert!(matches!(
        &late_out[0],
        KeyedOutcome::ReturnedQueued {
            payload: 30,
            reason: KeyedQueuedReturnReason::DwellExceeded,
            ..
        }
    ));
}

#[test]
fn batcher_established_target_no_lifecycle_and_lingering_edge_cases() {
    // 1. EstablishedRecipient target with EstablishedBatchSettled + no-lifecycle Batcher
    let target = exact_recipient::<Batch<u16, u64>>(750, 1);
    let reply_to = exact_recipient::<BatcherOutcome<u64>>(751, 1);
    let mut b_no_lc = Batcher::new(
        BatchLimits {
            max_items: NonZeroUsize::new(2).unwrap(),
            max_pending: NonZeroUsize::new(2).unwrap(),
            max_partitions: NonZeroUsize::new(2).unwrap(),
            linger: None,
        },
        target,
    )
    .initialize()
    .unwrap()
    .behavior;

    let a1 = b_no_lc
        .receive(
            SimAddr(1),
            BatcherMessage::Add {
                partition: 1,
                item: 10,
                reply_to: reply_to.clone(),
            },
        )
        .unwrap();
    assert_eq!(
        a1.sends.observations.as_slice(),
        &[ObservePeer::new(SimAddr(750))],
        "Batcher observes downstream by address before first batch"
    );
    let d1 = a1.sends.batches.into_items().pop().unwrap();
    assert_eq!(d1.message.items, vec![10]);
    let a2 = b_no_lc
        .receive(
            SimAddr(1),
            BatcherMessage::Add {
                partition: 1,
                item: 20,
                reply_to: reply_to.clone(),
            },
        )
        .unwrap();
    assert_eq!(a2.sends.outcomes[0].message, BatcherOutcome::Accepted);
    // Reject via EstablishedBatchSettled -> releases waiting [20] with FlushCause::Released!
    let rej = b_no_lc
        .transition(BatcherEvent::EstablishedBatchSettled(
            SettledItem::Attempted(ItemSettlement::Rejected {
                item: d1,
                reason: ExactDeliveryReason::ClosedRecipient,
            }),
        ))
        .unwrap();
    let d2 = rej.sends.batches.into_items().pop().unwrap();
    assert_eq!(d2.message.items, vec![20]);
    assert_eq!(d2.message.cause, FlushCause::Released);

    // 2. Done & PeerStopped while another partition is LINGERING (not in-flight!)
    let target_addr = SimAddr(760);
    let log_target = Recipient::<BatchTargetProto>::global(target_addr);
    let log_reply = logical_recipient::<BatcherOutcome<u64>>(761);
    let log_lc = logical_recipient::<BatcherLifecycle<u16, u64>>(762);
    let mut b_ling = Batcher::new(
        BatchLimits {
            max_items: NonZeroUsize::new(3).unwrap(),
            max_pending: NonZeroUsize::new(3).unwrap(),
            max_partitions: NonZeroUsize::new(2).unwrap(),
            linger: Some(Duration::from_millis(25)),
        },
        log_target,
    )
    .publish_lifecycle(log_lc)
    .initialize()
    .unwrap()
    .behavior;

    // Partition 1 hits max_items=3 -> in-flight (FlushCause::Full)
    for i in 1u64..=2 {
        let act = b_ling
            .receive(
                SimAddr(1),
                BatcherMessage::Add {
                    partition: 1,
                    item: i,
                    reply_to: log_reply,
                },
            )
            .unwrap();
        assert!(act.sends.batches.is_empty());
    }
    let full = b_ling
        .receive(
            SimAddr(1),
            BatcherMessage::Add {
                partition: 1,
                item: 3,
                reply_to: log_reply,
            },
        )
        .unwrap();
    let d_p1 = full.sends.batches.into_items().pop().unwrap();
    assert_eq!(d_p1.message.cause, FlushCause::Full);

    // Partition 2 has 1 lingering item (NOT in-flight!)
    let p2_add = b_ling
        .receive(
            SimAddr(1),
            BatcherMessage::Add {
                partition: 2,
                item: 99,
                reply_to: log_reply,
            },
        )
        .unwrap();
    let p2_sched = p2_add.sends.linger_timers.into_items().pop().unwrap();
    assert!(p2_add.sends.batches.is_empty());

    // Sending Done on lingering partition 2 (with partition 1's token) MUST emit StaleDone
    // and leave partition 2's lingering item untouched!
    let stale_done = b_ling
        .receive(
            SimAddr(1),
            BatcherMessage::Done {
                partition: 2,
                token: d_p1.message.token,
            },
        )
        .unwrap();
    assert_eq!(
        stale_done.sends.lifecycle[0].message,
        BatcherLifecycle::StaleDone {
            partition: 2,
            token: d_p1.message.token,
        }
    );
    assert!(stale_done.sends.batches.is_empty());

    // PeerStopped MUST abandon ONLY in-flight partition 1, leaving lingering partition 2 intact!
    let stopped = b_ling
        .transition(BatcherEvent::PeerStopped(PeerStopped::new(
            target_addr,
            Err(Crash::Failed),
        )))
        .unwrap();
    assert_eq!(stopped.sends.lifecycle.len(), 1);
    assert_eq!(
        stopped.sends.lifecycle[0].message,
        BatcherLifecycle::Abandoned {
            partition: 1,
            token: d_p1.message.token,
            items: NonZeroUsize::new(3).unwrap(),
        }
    );
    assert_eq!(b_ling.definition().partitions(), 1);

    // Partition 2's linger timer elapses -> flushes [99] with FlushCause::Lingered!
    let ling_done = b_ling
        .transition(BatcherEvent::LingerElapsed(TimerElapsed::new(
            p2_sched.id,
            p2_sched.generation,
        )))
        .unwrap();
    let d_p2 = ling_done.sends.batches.into_items().pop().unwrap();
    assert_eq!(d_p2.message.partition, 2);
    assert_eq!(d_p2.message.items, vec![99]);
    assert_eq!(d_p2.message.cause, FlushCause::Lingered);
}

#[test]
fn rate_limiter_burst_one_established_routes_and_initial_backward_clock() {
    // burst = 1 (zero burst credit, strict 1 per 10ms) with EstablishedRecipient routes!
    let policy = RatePolicy::new(NonZeroU32::new(1).unwrap(), Duration::from_millis(10))
        .unwrap()
        .with_max_partitions(NonZeroUsize::new(2).unwrap());
    let mut rl = RateLimiter::<
        SimAddr,
        u16,
        u64,
        behavior::EstablishedRecipient<RlTargetProto>,
        behavior::EstablishedRecipient<RlReplyProto>,
    >::new(policy)
    .initialize()
    .unwrap()
    .behavior;

    let target = exact_recipient::<u64>(830, 1);
    let reply = exact_recipient::<RateLimiterOutcome<u64>>(831, 1);
    let t0 = Instant::now() + Duration::from_secs(5);

    // 1st request admitted at t0
    let a1 = rl
        .receive(
            SimAddr(1),
            RateLimiterMessage::Acquire {
                partition: 1,
                at: t0,
                value: 1,
                to: target.clone(),
                reply_to: reply.clone(),
            },
        )
        .unwrap();
    assert_eq!(a1.sends.outcomes[0].message, RateLimiterOutcome::Admitted);
    assert_eq!(a1.sends.deliveries[0].message, 1);

    // 2nd request with BACKWARD timestamp (t0 - 2s) immediately after epoch anchor ->
    // clamped to t0, throttled for exact 10ms!
    let a2 = rl
        .receive(
            SimAddr(1),
            RateLimiterMessage::Acquire {
                partition: 1,
                at: t0 - Duration::from_secs(2),
                value: 2,
                to: target.clone(),
                reply_to: reply.clone(),
            },
        )
        .unwrap();
    assert!(a2.sends.deliveries.is_empty());
    assert_eq!(
        a2.sends.outcomes[0].message,
        RateLimiterOutcome::Throttled {
            value: 2,
            retry_after: Duration::from_millis(10),
        }
    );

    // At t0 + 10ms - 1ns -> still throttled by 1ns!
    let a3 = rl
        .receive(
            SimAddr(1),
            RateLimiterMessage::Acquire {
                partition: 1,
                at: t0 + Duration::from_millis(10) - Duration::from_nanos(1),
                value: 3,
                to: target.clone(),
                reply_to: reply.clone(),
            },
        )
        .unwrap();
    assert_eq!(
        a3.sends.outcomes[0].message,
        RateLimiterOutcome::Throttled {
            value: 3,
            retry_after: Duration::from_nanos(1),
        }
    );

    // At exact t0 + 10ms -> admitted!
    let a4 = rl
        .receive(
            SimAddr(1),
            RateLimiterMessage::Acquire {
                partition: 1,
                at: t0 + Duration::from_millis(10),
                value: 4,
                to: target,
                reply_to: reply,
            },
        )
        .unwrap();
    assert_eq!(a4.sends.outcomes[0].message, RateLimiterOutcome::Admitted);
    assert_eq!(a4.sends.deliveries[0].message, 4);
}

#[test]
fn stash_zero_limit_init_propagation_and_unlimited_stop_and_cascading_release() {
    // Inner behavior that emits an init delivery so we prove Stash::init and UnlimitedStash::init propagate it!
    struct InitInner {
        ready: bool,
        stage: u8,
        out: Recipient<StashOutProto>,
        seen: Vec<u64>,
    }
    #[derive(Clone, Debug, PartialEq, Eq)]
    enum CascadeMsg {
        WaitStage1(u64),
        WaitStage2(u64),
        OpenStage1(u64),
        OpenStage2(u64),
        StopNow(u64),
    }
    impl Protocol for InitInner {
        type Addr = SimAddr;
        type Msg = CascadeMsg;
    }
    impl BehaviorBase for InitInner {
        type Base = Self;
        fn base(&self) -> &Self::Base {
            self
        }
    }
    impl Behavior for InitInner {
        type Protocol = Self;
        type Event = User<SimAddr, CascadeMsg>;
        type Sends = Vec<Delivery<StashOutProto>>;
        type Ph = Never;
        type Error = Never;
        type Birth = NoBirths;
        fn init(&mut self, _: behavior::InitializationTurn) -> BehaviorActed<Self> {
            Ok(Actions::send(vec![Delivery::new(
                self.out,
                (SimAddr(0), 777),
            )]))
        }
        fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
            let (id, stop) = match event.message {
                CascadeMsg::WaitStage1(id) => (id, false),
                CascadeMsg::WaitStage2(id) => (id, false),
                CascadeMsg::OpenStage1(id) => {
                    self.ready = true;
                    self.stage = 1;
                    (id, false)
                }
                CascadeMsg::OpenStage2(id) => {
                    self.stage = 2;
                    (id, false)
                }
                CascadeMsg::StopNow(id) => (id, true),
            };
            self.seen.push(id);
            let sends = vec![Delivery::new(self.out, (event.from, id))];
            if stop {
                Ok(Actions::new(sends, Creations::empty(), Step::Stop(Stopped)))
            } else {
                Ok(Actions::send(sends))
            }
        }
    }
    fn cascade_route(inner: &InitInner, msg: &CascadeMsg) -> StashRoute {
        match msg {
            CascadeMsg::WaitStage1(_) if inner.stage >= 1 => StashRoute::Deliver,
            CascadeMsg::WaitStage1(_) => StashRoute::Stash,
            CascadeMsg::WaitStage2(_) if inner.stage >= 2 => StashRoute::Deliver,
            CascadeMsg::WaitStage2(_) => StashRoute::Stash,
            CascadeMsg::OpenStage1(_) => StashRoute::Release,
            CascadeMsg::OpenStage2(_) if inner.stage >= 1 => StashRoute::Release,
            CascadeMsg::OpenStage2(_) => StashRoute::Stash,
            CascadeMsg::StopNow(_) if inner.stage >= 1 => StashRoute::Deliver,
            CascadeMsg::StopNow(_) => StashRoute::Stash,
        }
    }

    let out = logical_recipient::<(SimAddr, u64)>(970);
    let refuse = logical_recipient::<User<SimAddr, CascadeMsg>>(971);

    // 1. Stash with limit = 0: propagates init() sends, refuses every Stash with exact User, still allows Release!
    let init0 = Stash::new(
        InitInner {
            ready: false,
            stage: 0,
            out,
            seen: Vec::new(),
        },
        0,
        refuse,
        cascade_route,
    )
    .initialize()
    .unwrap();
    assert_eq!(init0.actions.sends.actor.len(), 1);
    assert_eq!(init0.actions.sends.actor[0].message, (SimAddr(0), 777));
    assert!(init0.actions.sends.refusals.is_empty());
    let mut s0 = init0.behavior;
    let r0 = s0.receive(SimAddr(5), CascadeMsg::WaitStage1(1)).unwrap();
    assert_eq!(r0.sends.refusals.len(), 1);
    assert_eq!(
        r0.sends.refusals[0].message,
        User {
            from: SimAddr(5),
            message: CascadeMsg::WaitStage1(1),
        }
    );
    assert_eq!(s0.stashed(), 0);
    let open0 = s0.receive(SimAddr(6), CascadeMsg::OpenStage1(2)).unwrap();
    assert_eq!(open0.sends.actor[0].message, (SimAddr(6), 2));
    assert!(open0.sends.refusals.is_empty());

    // 2. UnlimitedStash init propagation + mid-replay Stop(Stopped) preserves untouched suffix!
    let mut unlim = UnlimitedStash::new(
        InitInner {
            ready: false,
            stage: 0,
            out,
            seen: Vec::new(),
        },
        cascade_route,
    );
    let u_init = behavior::initialize(&mut unlim).unwrap();
    assert_eq!(u_init.sends[0].message, (SimAddr(0), 777));
    for m in [
        CascadeMsg::WaitStage2(10),
        CascadeMsg::StopNow(11),
        CascadeMsg::WaitStage1(12),
    ] {
        let act = behavior::delegate_transition(
            &mut unlim,
            User {
                from: SimAddr(1),
                message: m,
            },
        )
        .unwrap();
        assert_eq!(act.become_, Step::Continue);
    }
    let u_rel = behavior::delegate_transition(
        &mut unlim,
        User {
            from: SimAddr(2),
            message: CascadeMsg::OpenStage1(20),
        },
    )
    .unwrap();
    assert_eq!(u_rel.become_, Step::Stop(Stopped));
    let u_rel_tags: Vec<_> = u_rel.sends.into_iter().map(|d| d.message.1).collect();
    assert_eq!(u_rel_tags, vec![20, 11]);
    // Remaining in take(): WaitStage2(10) (reheld prefix) + WaitStage1(12) (untouched suffix)
    let rem: Vec<CascadeMsg> = unlim.take().into_iter().map(|u| u.message).collect();
    assert_eq!(
        rem,
        vec![CascadeMsg::WaitStage2(10), CascadeMsg::WaitStage1(12)]
    );

    // 3. Cascading Release: held queue has [WaitStage2(1), OpenStage2(2), WaitStage2(3)].
    // OpenStage1(0) sets stage=1 -> replay sees WaitStage2(1) (re-stashed), OpenStage2(2) (delivered & sets stage=2!),
    // WaitStage2(3) (delivered!). WaitStage2(1) stays stashed or replays on next Release.
    let mut casc = Stash::new(
        InitInner {
            ready: false,
            stage: 0,
            out,
            seen: Vec::new(),
        },
        5,
        refuse,
        cascade_route,
    );
    let casc_init = behavior::initialize(&mut casc).unwrap();
    assert_eq!(casc_init.become_, Step::Continue);
    for m in [
        CascadeMsg::WaitStage2(1),
        CascadeMsg::OpenStage2(2),
        CascadeMsg::WaitStage2(3),
    ] {
        let act = behavior::delegate_transition(
            &mut casc,
            User {
                from: SimAddr(1),
                message: m,
            },
        )
        .unwrap();
        assert_eq!(act.become_, Step::Continue);
    }
    let c_rel = behavior::delegate_transition(
        &mut casc,
        User {
            from: SimAddr(2),
            message: CascadeMsg::OpenStage1(0),
        },
    )
    .unwrap();
    let delivered_ids: Vec<u64> = c_rel.sends.actor.into_iter().map(|d| d.message.1).collect();
    assert_eq!(delivered_ids[0], 0);
    assert!(delivered_ids.contains(&2) && delivered_ids.contains(&3));
    assert!(c_rel.sends.refusals.is_empty());
}

// ============================================================================
// MUTATION-SHARPENING ADVERSARIAL CONTRACT TESTS (ALL 5 SUBSYSTEMS)
// ============================================================================

#[test]
fn pubsub_established_reply_sink_delivers_exact_outcomes() {
    type EstOutcomeProto = MessageProtocol<SimAddr, PubSubOutcome<u16, u32>>;
    let limits = PubSubLimits {
        topics: NonZeroUsize::new(2).unwrap(),
        subscribers_per_topic: NonZeroUsize::new(2).unwrap(),
        slow_subscriber: SlowSubscriber::Skip,
    };
    let mut hub: Active<
        PubSub<
            u16,
            MessageProtocol<SimAddr, Publication<u16, u32>>,
            EstablishedRecipient<EstOutcomeProto>,
        >,
    > = PubSub::new(limits).initialize().unwrap().behavior;

    let reply_to = exact_recipient::<PubSubOutcome<u16, u32>>(710, 1);

    let sub_act = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Subscribe {
                topic: 7,
                subscriber: ReplyRoute::logical(Recipient::global(SimAddr(20))),
                reply_to: reply_to.clone(),
            },
        )
        .unwrap();
    assert_eq!(sub_act.sends.outcomes.len(), 1);
    assert_eq!(
        sub_act.sends.outcomes[0].message,
        PubSubOutcome::Subscribed { topic: 7 }
    );

    let pub_act = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Publish {
                topic: 7,
                value: 42,
                reply_to: reply_to.clone(),
            },
        )
        .unwrap();
    assert_eq!(pub_act.sends.outcomes.len(), 1);
    assert!(matches!(
        pub_act.sends.outcomes[0].message,
        PubSubOutcome::Offered { topic: 7, subscribers, .. } if subscribers.get() == 1
    ));

    let unsub_act = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Unsubscribe {
                topic: 7,
                subscriber: SimAddr(20),
                reply_to,
            },
        )
        .unwrap();
    assert_eq!(unsub_act.sends.outcomes.len(), 1);
    assert_eq!(
        unsub_act.sends.outcomes[0].message,
        PubSubOutcome::Unsubscribed { topic: 7 }
    );
}

#[test]
fn batcher_linger_timer_release_prevents_stale_timer_premature_flush() {
    let target = logical_recipient::<Batch<u16, u64>>(720);
    let reply_to = logical_recipient::<BatcherOutcome<u64>>(721);
    let lifecycle_to = logical_recipient::<BatcherLifecycle<u16, u64>>(722);
    let mut batcher = Batcher::new(
        BatchLimits {
            max_items: NonZeroUsize::new(2).unwrap(),
            max_pending: NonZeroUsize::new(4).unwrap(),
            max_partitions: NonZeroUsize::new(2).unwrap(),
            linger: Some(Duration::from_millis(10)),
        },
        target,
    )
    .publish_lifecycle(lifecycle_to)
    .initialize()
    .unwrap()
    .behavior;

    // 1. Full flush releases linger timer T1: stale T1 MUST NOT flush a later waiting item!
    let a1 = batcher
        .receive(
            SimAddr(1),
            BatcherMessage::Add {
                partition: 1,
                item: 10,
                reply_to,
            },
        )
        .unwrap();
    let t1 = a1.sends.linger_timers.into_items().pop().unwrap();
    let a2 = batcher
        .receive(
            SimAddr(1),
            BatcherMessage::Add {
                partition: 1,
                item: 20,
                reply_to,
            },
        )
        .unwrap();
    let d1 = a2.sends.batches.into_items().pop().unwrap();
    assert_eq!(d1.message.items, vec![10, 20]);
    assert_eq!(d1.message.cause, FlushCause::Full);
    let done1 = batcher
        .receive(
            SimAddr(1),
            BatcherMessage::Done {
                partition: 1,
                token: d1.message.token,
            },
        )
        .unwrap();
    assert_eq!(done1.become_, Step::Continue);

    // Re-add single item on partition 1 -> arms T2 (must NOT flush on stale T1!).
    let a3 = batcher
        .receive(
            SimAddr(1),
            BatcherMessage::Add {
                partition: 1,
                item: 30,
                reply_to,
            },
        )
        .unwrap();
    let t2 = a3.sends.linger_timers.into_items().pop().unwrap();
    let stale_t1 = batcher
        .transition(BatcherEvent::LingerElapsed(TimerElapsed::new(
            t1.id,
            t1.generation,
        )))
        .unwrap();
    assert!(
        stale_t1.sends.batches.is_empty(),
        "stale timer T1 released on max_items full flush must NOT prematurely flush [30]!"
    );

    // Real T2 flushes [30] with FlushCause::Lingered.
    let real_t2 = batcher
        .transition(BatcherEvent::LingerElapsed(TimerElapsed::new(
            t2.id,
            t2.generation,
        )))
        .unwrap();
    let d2 = real_t2.sends.batches.into_items().pop().unwrap();
    assert_eq!(d2.message.items, vec![30]);
    assert_eq!(d2.message.cause, FlushCause::Lingered);
    let done2 = batcher
        .receive(
            SimAddr(1),
            BatcherMessage::Done {
                partition: 1,
                token: d2.message.token,
            },
        )
        .unwrap();
    assert_eq!(done2.become_, Step::Continue);

    // 2. Duplicate stale delivery of T2 after LingerElapsed + Done + new Add must NOT flush [40]!
    let a4 = batcher
        .receive(
            SimAddr(1),
            BatcherMessage::Add {
                partition: 1,
                item: 40,
                reply_to,
            },
        )
        .unwrap();
    let t3 = a4.sends.linger_timers.into_items().pop().unwrap();
    let dup_t2 = batcher
        .transition(BatcherEvent::LingerElapsed(TimerElapsed::new(
            t2.id,
            t2.generation,
        )))
        .unwrap();
    assert!(
        dup_t2.sends.batches.is_empty(),
        "duplicate stale T2 must NOT flush newly lingering [40]!"
    );
    let real_t3 = batcher
        .transition(BatcherEvent::LingerElapsed(TimerElapsed::new(
            t3.id,
            t3.generation,
        )))
        .unwrap();
    let d3 = real_t3.sends.batches.into_items().pop().unwrap();
    assert_eq!(d3.message.items, vec![40]);
    let done3 = batcher
        .receive(
            SimAddr(1),
            BatcherMessage::Done {
                partition: 1,
                token: d3.message.token,
            },
        )
        .unwrap();
    assert_eq!(done3.become_, Step::Continue);

    // 3. 40-partition churn through max_items flush (releasing timers each time) + stale T_first check.
    let mut first_timer = None;
    for p in 10u16..50 {
        let s1 = batcher
            .receive(
                SimAddr(1),
                BatcherMessage::Add {
                    partition: p,
                    item: u64::from(p),
                    reply_to,
                },
            )
            .unwrap();
        let sched = s1.sends.linger_timers.into_items().pop().unwrap();
        if first_timer.is_none() {
            first_timer = Some(sched);
        }
        let s2 = batcher
            .receive(
                SimAddr(1),
                BatcherMessage::Add {
                    partition: p,
                    item: u64::from(p) + 1000,
                    reply_to,
                },
            )
            .unwrap();
        let db = s2.sends.batches.into_items().pop().unwrap();
        let done_p = batcher
            .receive(
                SimAddr(1),
                BatcherMessage::Done {
                    partition: p,
                    token: db.message.token,
                },
            )
            .unwrap();
        assert_eq!(done_p.become_, Step::Continue);
    }
    let reopen = batcher
        .receive(
            SimAddr(1),
            BatcherMessage::Add {
                partition: 10,
                item: 9999,
                reply_to,
            },
        )
        .unwrap();
    assert!(reopen.sends.batches.is_empty());
    let ft = first_timer.unwrap();
    let stale_ft = batcher
        .transition(BatcherEvent::LingerElapsed(TimerElapsed::new(
            ft.id,
            ft.generation,
        )))
        .unwrap();
    assert!(
        stale_ft.sends.batches.is_empty(),
        "released timer from churned partition 10 must stay dead after 40-partition churn!"
    );

    // 4. Zero partition-key leak in `LingerTimers::release`:
    //    Use `DropCountingKey` as the Batcher partition key!
    //    After `Add(p, 1)` (arms linger timer storing `p`), `Add(p, 2)` (max_items full flush
    //    releasing timer!), and `Done(p)` (dropping partition), `Arc::strong_count(&drops)` MUST
    //    return to 1 (ZERO leaked `Part` retained inside `LingerTimers`)!
    let part_drops = Arc::new(AtomicUsize::new(0));
    let dp_target = logical_recipient::<Batch<DropCountingKey, u64>>(723);
    let dp_lc = logical_recipient::<BatcherLifecycle<DropCountingKey, u64>>(724);
    let mut dp_batcher = Batcher::new(
        BatchLimits {
            max_items: NonZeroUsize::new(2).unwrap(),
            max_pending: NonZeroUsize::new(4).unwrap(),
            max_partitions: NonZeroUsize::new(4).unwrap(),
            linger: Some(Duration::from_millis(10)),
        },
        dp_target,
    )
    .publish_lifecycle(dp_lc)
    .initialize()
    .unwrap()
    .behavior;

    let tok_dp = {
        let a = dp_batcher
            .receive(
                SimAddr(1),
                BatcherMessage::Add {
                    partition: DropCountingKey::new(7, &part_drops),
                    item: 1,
                    reply_to,
                },
            )
            .unwrap();
        assert_eq!(a.sends.linger_timers.len(), 1);
        let b = dp_batcher
            .receive(
                SimAddr(1),
                BatcherMessage::Add {
                    partition: DropCountingKey::new(7, &part_drops),
                    item: 2,
                    reply_to,
                },
            )
            .unwrap();
        let batch = b.sends.batches.into_items().pop().unwrap();
        assert_eq!(batch.message.cause, FlushCause::Full);
        batch.message.token
    };
    {
        let _done = dp_batcher
            .receive(
                SimAddr(1),
                BatcherMessage::Done {
                    partition: DropCountingKey::new(7, &part_drops),
                    token: tok_dp,
                },
            )
            .unwrap();
    }
    assert_eq!(dp_batcher.definition().partitions(), 0);
    assert_eq!(
        Arc::strong_count(&part_drops),
        1,
        "LingerTimers::release must drop the released partition key so zero partition keys leak after full flush + Done!"
    );
}

#[test]
fn rate_limiter_periodic_sweep_reclaims_idle_partitions_below_cap() {
    let policy = RatePolicy::new(NonZeroU32::new(2).unwrap(), Duration::from_millis(10))
        .unwrap()
        .with_max_partitions(NonZeroUsize::new(64).unwrap());
    let target = logical_recipient::<u64>(730);
    let reply = logical_recipient::<RateLimiterOutcome<u64>>(731);
    let mut rl: Active<TestRateLimiter> = RateLimiter::new(policy).initialize().unwrap().behavior;
    let t0 = Instant::now();

    // Populate 10 partitions well below max_partitions=64
    for p in 1u16..=10 {
        let act = rl
            .receive(
                SimAddr(1),
                RateLimiterMessage::Acquire {
                    partition: p,
                    at: t0,
                    value: u64::from(p),
                    to: target,
                    reply_to: reply,
                },
            )
            .unwrap();
        assert_eq!(act.sends.outcomes[0].message, RateLimiterOutcome::Admitted);
    }
    assert_eq!(rl.definition().partitions(), 10);

    // Advance time well past burst*replenish (20ms) while staying STRICTLY BELOW max_partitions!
    // Test 1: max_partitions = 16, populate 12 partitions at t0, then advance by 10 seconds and
    // insert only 2 new partitions (total 14 < 16 — NEVER triggers capacity-full eviction!).
    let policy_sub = RatePolicy::new(NonZeroU32::new(2).unwrap(), Duration::from_millis(10))
        .unwrap()
        .with_max_partitions(NonZeroUsize::new(16).unwrap());
    let mut rl_sub: Active<TestRateLimiter> =
        RateLimiter::new(policy_sub).initialize().unwrap().behavior;
    for p in 1u16..=12 {
        let act = rl_sub
            .receive(
                SimAddr(1),
                RateLimiterMessage::Acquire {
                    partition: p,
                    at: t0,
                    value: u64::from(p),
                    to: target,
                    reply_to: reply,
                },
            )
            .unwrap();
        assert_eq!(act.sends.outcomes[0].message, RateLimiterOutcome::Admitted);
    }
    assert_eq!(rl_sub.definition().partitions(), 12);
    // Send 1,500 requests on existing partition 1 across advancing time (never hitting cap 16!)
    for step in 1u64..=1_500 {
        let act = rl_sub
            .receive(
                SimAddr(1),
                RateLimiterMessage::Acquire {
                    partition: 1,
                    at: t0 + Duration::from_secs(step),
                    value: 500 + step,
                    to: target,
                    reply_to: reply,
                },
            )
            .unwrap();
        assert_eq!(act.sends.outcomes[0].message, RateLimiterOutcome::Admitted);
    }
    let after_same_part = rl_sub.definition().partitions();
    // Also check a larger max_partitions=2048 with 100 initial partitions + 2,500 ops!
    let policy_big = RatePolicy::new(NonZeroU32::new(2).unwrap(), Duration::from_millis(10))
        .unwrap()
        .with_max_partitions(NonZeroUsize::new(2_048).unwrap());
    let mut rl_big: Active<TestRateLimiter> =
        RateLimiter::new(policy_big).initialize().unwrap().behavior;
    for p in 1u16..=100 {
        let act = rl_big
            .receive(
                SimAddr(1),
                RateLimiterMessage::Acquire {
                    partition: p,
                    at: t0,
                    value: u64::from(p),
                    to: target,
                    reply_to: reply,
                },
            )
            .unwrap();
        assert_eq!(act.sends.outcomes[0].message, RateLimiterOutcome::Admitted);
    }
    for step in 1u64..=2_500 {
        let act = rl_big
            .receive(
                SimAddr(1),
                RateLimiterMessage::Acquire {
                    partition: 1,
                    at: t0 + Duration::from_secs(step),
                    value: 5000 + step,
                    to: target,
                    reply_to: reply,
                },
            )
            .unwrap();
        assert_eq!(act.sends.outcomes[0].message, RateLimiterOutcome::Admitted);
    }
    let big_after = rl_big.definition().partitions();
    assert_eq!(
        after_same_part, 1,
        "periodic sweep (`sweep_when_due`) must reclaim idle partitions strictly below max_partitions=16!"
    );
    assert_eq!(
        big_after, 1,
        "periodic sweep (`sweep_when_due`) must reclaim 99 idle partitions strictly below max_partitions=2048!"
    );
}

#[test]
fn pool_dwell_clock_schedule_routing_lifecycle_eq_and_backward_clock() {
    let t0 = Instant::now();
    let dwell = QueueDwell::new(Duration::from_millis(50)).unwrap();

    // 1. Pool with BOTH dwell timer AND delayed restart timer (`RestartRelease::delayed(20ms)`):
    //    Verifies DwellClock::accept_schedule separates dwell timer from restart timer!
    let mut keyed = KeyedPoolHarness::<u16, u64, u64, RetryOnInterruption>::start(
        2,
        select_mod_2,
        4,
        BindingCapacity::new(8).unwrap(),
        Some(dwell),
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(4, Duration::from_secs(60)),
                delay: RestartRelease::constant(Duration::from_millis(20)).unwrap(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0,
    );
    let w: Vec<SimAddr> = keyed.worker_creation_by_addr.keys().copied().collect();
    assert_eq!(w.len(), 2);

    // Occupy both roles and queue job on role 1 (arms & settles dwell timer D as Accepted!)
    keyed.submit(1, 0, 10, t0);
    keyed.submit(2, 1, 20, t0);
    keyed.submit(3, 1, 30, t0);
    let _ = keyed.drain_outcomes();
    assert_eq!(keyed.timers.len(), 1, "dwell timer armed");
    assert_eq!(
        keyed.last_step,
        Step::Continue,
        "accepting dwell timer settlement must NOT fall through to restart scheduler diagnostics!"
    );

    // Crash role 0 -> emits restart delay timer R (distinct from dwell timer D!),
    // AND reject that restart schedule R!
    // If DwellClock::accept_schedule swallows R, role 0 will NEVER retire!
    keyed.reject_next_schedule = true;
    assert!(keyed.crash_worker(w[0], t0 + Duration::from_millis(5)));
    let lc_role0 = keyed.drain_lifecycle();
    assert!(
        lc_role0
            .iter()
            .any(|l| l.event() == PoolLifecycleEvent::RoleRetired { role: &0 }),
        "rejected restart schedule must reach restart scheduler and retire role 0, got {:?}",
        lc_role0
    );
    assert_eq!(keyed.last_step, Step::Continue);

    // PoolLifecycle Debug & PartialEq exact contract checks!
    let retired_lc = lc_role0
        .iter()
        .find(|l| l.event() == PoolLifecycleEvent::RoleRetired { role: &0 })
        .unwrap();
    let admitted_lc = lc_role0
        .iter()
        .find(|l| matches!(l.event(), PoolLifecycleEvent::RestartAdmitted { .. }))
        .unwrap();
    assert_eq!(retired_lc, retired_lc);
    assert_ne!(retired_lc, admitted_lc);
    assert!(
        format!("{retired_lc:?}").contains("RoleRetired"),
        "PoolLifecycle Debug must format its view, got {:?}",
        retired_lc
    );

    // Now crash role 1 and ACCEPT its delayed restart timer R2 while dwell timer D is active!
    assert!(keyed.crash_worker(w[1], t0 + Duration::from_millis(10)));
    assert_eq!(
        keyed.last_step,
        Step::Continue,
        "accepted dwell + delayed restart schedules must NOT trigger unexpected-timer termination!"
    );
    // Fire restart timer at t0 + 30ms -> role 1 recovers (`Restarted`) and runs queued jobs!
    keyed.fire_due_timers(t0 + Duration::from_millis(30));
    let lc_role1 = keyed.drain_lifecycle();
    assert!(
        lc_role1
            .iter()
            .any(|l| matches!(l.event(), PoolLifecycleEvent::Restarted { role: &1, .. }))
    );

    // 2. Backward-clock DwellClock::has_reached check:
    //    Advance pool clock to t0 + 100ms, then submit a queued job with backward timestamp
    //    t0 + 20ms (already waited 80ms in mailbox on a 50ms QueueDwell -> expires_at = t0 + 70ms <= t0 + 100ms!).
    //    `DwellClock::has_reached(t0 + 70ms)` is TRUE immediately!
    let (mut fp, mut fs) = fifo_start!(
        u64,
        u64,
        1,
        4,
        Some(dwell),
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(2, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0
    );
    fifo_submit!(
        fp,
        fs,
        1,
        100,
        Admission::at(t0 + Duration::from_millis(100))
    );
    let _ = fs.drain_outcomes();
    // Backward submitted_at: t0 + 20ms -> expires_at = t0 + 70ms <= pool_latest (t0 + 100ms)!
    // Must expire IMMEDIATELY on Submit (`DwellClock::has_reached` = true) with ZERO timers armed!
    fifo_submit!(
        fp,
        fs,
        2,
        200,
        Admission::at(t0 + Duration::from_millis(20))
    );
    let immediate_back_outcomes = fs.drain_outcomes();
    assert_eq!(
        immediate_back_outcomes.len(),
        2,
        "already-expired backward-timestamped job must return Accepted + DwellExceeded immediately on Submit without waiting for a timer!"
    );
    assert!(
        fs.timers.is_empty(),
        "already-expired backward-timestamped job must NOT arm a dwell timer!"
    );
    let saw_expired_200 = immediate_back_outcomes.into_iter().any(|o| {
        o.kind() == FifoOutcomeKind::ReturnedQueued
            && o.into_returned_queued()
                .ok()
                .is_some_and(|(_, p, r)| p == 200 && r == QueuedReturnReason::DwellExceeded)
    });
    assert!(
        saw_expired_200,
        "already-expired backward-timestamped job (expires t0+70ms <= pool_now t0+100ms) must return DwellExceeded immediately!"
    );

    // 3. Settle Accepted(DWELL_TIMER) while a delayed restart schedule R is STILL pending settlement!
    //    Kills `scheduled.id == Self::TIMER -> false` if restart scheduler rejects foreign Accepted!
    let mut r_pool = KeyedPoolHarness::<u16, u64, u64, RetryOnInterruption>::start(
        2,
        select_mod_2,
        4,
        BindingCapacity::new(8).unwrap(),
        Some(dwell),
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(4, Duration::from_secs(60)),
                delay: RestartRelease::constant(Duration::from_millis(20)).unwrap(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0,
    );
    let rw: Vec<SimAddr> = r_pool.worker_creation_by_addr.keys().copied().collect();
    r_pool.submit(1, 1, 10, t0); // occupy role 1
    let _ = r_pool.drain_outcomes();
    // Crash role 0 and settle its preparation directly so we capture its restart schedule R BEFORE settling R!
    let cid0 = r_pool.worker_creation_by_addr[&rw[0]];
    let crash_act = r_pool
        .pool
        .transition(KeyedEvent::WorkerStopped(ChildStopped::new(
            cid0,
            Err(Crash::Failed),
            t0 + Duration::from_millis(1),
        )))
        .unwrap();
    let restart_sched = if let Some(s) = crash_act.sends.restart_schedules.into_items().pop() {
        s
    } else {
        let prep = crash_act
            .sends
            .worker_preparations
            .into_items()
            .pop()
            .expect("worker preparation emitted on crash");
        let (started, starting) = prep.start();
        let prep_started = r_pool
            .pool
            .transition(KeyedEvent::WorkerPreparationStarted(
                SettledItem::Attempted(ItemSettlement::Accepted(started)),
            ))
            .unwrap();
        assert_eq!(prep_started.become_, Step::Continue);
        let finished = match starting.accept(WorkerSubmission::immediate(SimWorker::new())) {
            std::ops::ControlFlow::Break(done) => done,
            std::ops::ControlFlow::Continue(mut pending) => loop {
                match pending.accept(WorkerSubmission::immediate(SimWorker::new())) {
                    std::ops::ControlFlow::Break(done) => break done,
                    std::ops::ControlFlow::Continue(next) => pending = next,
                }
            },
        };
        let ret_act = r_pool
            .pool
            .transition(KeyedEvent::WorkerPreparationReturned(finished))
            .unwrap();
        ret_act
            .sends
            .restart_schedules
            .into_items()
            .pop()
            .expect("delayed restart schedule emitted after preparation")
    };
    // Now queue job 2 on role 1 -> arms & settles dwell timer D as Accepted WHILE restart_sched is pending!
    r_pool.submit(2, 1, 20, t0 + Duration::from_millis(2));
    assert_eq!(
        r_pool.last_step,
        Step::Continue,
        "Accepted(DWELL_TIMER) while restart timer is pending must be consumed by DwellClock, not trigger diagnostic!"
    );
    // Now settle restart_sched as Accepted and verify role 0 recovers cleanly!
    let settle_r = r_pool
        .pool
        .transition(KeyedEvent::RestartScheduleSettled(SettledItem::Attempted(
            ItemSettlement::Accepted(TimerScheduled {
                id: restart_sched.id,
                generation: restart_sched.generation,
            }),
        )))
        .unwrap();
    r_pool.process_actions(settle_r);
    assert_eq!(r_pool.last_step, Step::Continue);
}

#[test]
fn pool_recovery_source_restore_and_waiting_claim_multi_crash() {
    let t0 = Instant::now();
    let mut keyed = KeyedPoolHarness::<u16, u64, u64, FailOnInterruption>::start(
        2,
        select_mod_2,
        4,
        BindingCapacity::new(8).unwrap(),
        None,
        FailOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(4, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0,
    );
    let initial_workers: Vec<SimAddr> = keyed.worker_creation_by_addr.keys().copied().collect();
    assert_eq!(initial_workers.len(), 2);

    // Pause preparation so Worker 0 holds the unique `Source` while Worker 1 ALSO crashes!
    keyed.defer_preparations = true;
    assert!(keyed.crash_worker(initial_workers[0], t0 + Duration::from_millis(1)));
    assert_eq!(
        keyed.held_preparations.len(),
        1,
        "role 0 claimed the single WorkerSource for preparation"
    );

    // Crash Worker 1 while Role 0's preparation is STILL in flight -> Role 1 MUST wait for Source!
    assert!(keyed.crash_worker(initial_workers[1], t0 + Duration::from_millis(2)));
    assert_eq!(
        keyed.held_preparations.len(),
        1,
        "role 1 must queue waiting for Source while role 0 is preparing"
    );

    // Finish Role 0's preparation (restoring Source -> Role 1 must immediately claim waiting Source!)
    keyed.defer_preparations = false;
    let prep0 = keyed.held_preparations.pop_front().unwrap();
    let (started0, starting0) = prep0.start();
    let a_start = keyed
        .pool
        .transition(KeyedEvent::WorkerPreparationStarted(
            SettledItem::Attempted(ItemSettlement::Accepted(started0)),
        ))
        .unwrap();
    keyed.process_actions(a_start);
    let finished0 = match starting0.accept(WorkerSubmission::immediate(SimWorker::new())) {
        std::ops::ControlFlow::Break(done) => done,
        std::ops::ControlFlow::Continue(mut pending) => loop {
            match pending.accept(WorkerSubmission::immediate(SimWorker::new())) {
                std::ops::ControlFlow::Break(done) => break done,
                std::ops::ControlFlow::Continue(next) => pending = next,
            }
        },
    };
    let a_ret = keyed
        .pool
        .transition(KeyedEvent::WorkerPreparationReturned(finished0))
        .unwrap();
    keyed.process_actions(a_ret);

    // BOTH roles must now have recovered (`Restarted` with recovery = 1 for role 0 AND role 1)!
    let lc1 = keyed.drain_lifecycle();
    assert!(
        lc1.iter().any(|l| l.event()
            == PoolLifecycleEvent::Restarted {
                role: &0,
                recovery: NonZeroU32::new(1).unwrap(),
            }),
        "role 0 must recover, got {:?}",
        lc1
    );
    assert!(
        lc1.iter().any(|l| l.event()
            == PoolLifecycleEvent::Restarted {
                role: &1,
                recovery: NonZeroU32::new(1).unwrap(),
            }),
        "waiting role 1 must claim restored Source and recover, got {:?}",
        lc1
    );

    // Now crash the replacement worker for role 0 a SECOND time to prove `restore_source`
    // returned the Source back to idle after role 1 finished too!
    let newest_workers: Vec<SimAddr> = keyed
        .worker_creation_by_addr
        .keys()
        .copied()
        .filter(|a| !initial_workers.contains(a))
        .collect();
    assert_eq!(newest_workers.len(), 2);
    assert!(keyed.crash_worker(newest_workers[0], t0 + Duration::from_millis(10)));
    let lc2 = keyed.drain_lifecycle();
    assert!(
        lc2.iter().any(|l| matches!(
            l.event(),
            PoolLifecycleEvent::Restarted { recovery, .. } if recovery.get() == 2
        )),
        "second crash must reuse restored Source for recovery #2, got {:?}",
        lc2
    );
}

#[derive(Clone, Debug)]
struct DropCountingKey {
    id: u16,
    drops: Arc<AtomicUsize>,
}

impl DropCountingKey {
    fn new(id: u16, drops: &Arc<AtomicUsize>) -> Self {
        Self {
            id,
            drops: Arc::clone(drops),
        }
    }
}

impl PartialEq for DropCountingKey {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for DropCountingKey {}

impl Hash for DropCountingKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}

impl Drop for DropCountingKey {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

fn select_drop_key_mod_2(key: &DropCountingKey) -> usize {
    usize::from(key.id) % 2
}

#[test]
fn keyed_pool_multi_role_crash_stale_completion_shutdown_and_binding_lifecycle() {
    let t0 = Instant::now();

    // --- Part A & B: 3-role KeyedPool with FailOnInterruption + non-zero worker crashes + stale completion ---
    let mut keyed = KeyedPoolHarness::<u16, AffineJob, String, FailOnInterruption>::start(
        3,
        select_mod_3,
        4,
        BindingCapacity::new(8).unwrap(),
        None,
        FailOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(4, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0,
    );
    let w: Vec<SimAddr> = keyed.worker_creation_by_addr.keys().copied().collect();
    assert_eq!(w.len(), 3);
    let old_role1_cid = keyed.worker_creation_by_addr[&w[1]];

    // Submit 1 job to each of roles 0, 1, 2 (all 3 busy simultaneously!)
    keyed.submit(1, 0, AffineJob::new(1, "r0"), t0);
    keyed.submit(2, 1, AffineJob::new(2, "r1"), t0);
    keyed.submit(3, 2, AffineJob::new(3, "r2"), t0);
    let _ = keyed.drain_outcomes();

    // Extract a real Completion ticket from role 1 BEFORE crashing role 1 so we can replay it
    // as a stale completion from `old_role1_cid` after replacement worker starts!
    let (_, old_r1_assignment) = keyed.in_flight.remove(&w[1]).unwrap();
    let (_, old_r1_ticket) = old_r1_assignment.take_payload();
    let stale_r1_completion = old_r1_ticket.complete(String::from("stale-bogus"));

    // Crash Role 2 (index 2, NOT index 0!) and Role 1 (index 1!) under FailOnInterruption.
    // Must kill `worker_id_position -> Some(0)` and `==` -> `!=`!
    assert!(keyed.crash_worker(w[2], t0 + Duration::from_millis(1)));
    let o_r2 = keyed.drain_outcomes();
    assert_eq!(o_r2.len(), 1);
    assert!(
        matches!(
            &o_r2[0],
            KeyedOutcome::AssignedFailed {
                binding,
                reason: KeyedAssignedReturnReason::WorkerStopped,
                ..
            } if *binding.role() == 2
        ),
        "crashing role 2 under FailOnInterruption must emit AssignedFailed for role 2"
    );

    assert!(keyed.crash_worker(w[1], t0 + Duration::from_millis(2)));
    let o_r1 = keyed.drain_outcomes();
    assert_eq!(o_r1.len(), 1);
    assert!(
        matches!(
            &o_r1[0],
            KeyedOutcome::AssignedFailed {
                binding,
                reason: KeyedAssignedReturnReason::WorkerStopped,
                ..
            } if *binding.role() == 1
        ),
        "crashing role 1 under FailOnInterruption must emit AssignedFailed for role 1"
    );

    // Role 0's job MUST still be intact and complete cleanly!
    assert!(keyed.complete_worker(
        w[0],
        |j| format!("ok:{}", j.label),
        t0 + Duration::from_millis(3)
    ));
    let o_r0 = keyed.drain_outcomes();
    assert!(matches!(
        &o_r0[0],
        KeyedOutcome::Completed {
            binding,
            worker_result,
            ..
        } if *binding.role() == 0 && worker_result == "ok:r0"
    ));

    // Part B: Stale WorkerCompleted carrying old_role1_cid while replacement worker on Role 1
    // is running a NEW job! Kills `completion_position` guard `-> true`!
    let new_role1_addr = *keyed
        .worker_creation_by_addr
        .keys()
        .find(|a| !w.contains(a) && **a != *keyed.worker_creation_by_addr.keys().nth(3).unwrap())
        .unwrap();
    // Submit new job to key 1 (role 1) -> runs on replacement worker!
    keyed.submit(
        4,
        1,
        AffineJob::new(4, "r1-fresh"),
        t0 + Duration::from_millis(4),
    );
    let _ = keyed.drain_outcomes();
    let (_new_cid, fresh_assignment) = keyed.in_flight.remove(&new_role1_addr).unwrap();
    let (fresh_job, fresh_ticket) = fresh_assignment.take_payload();
    let fresh_report = fresh_ticket.complete(format!("fresh:{}", fresh_job.label));
    // First send a STALE completion carrying `old_role1_cid` (the crashed worker's CreationId)!
    let stale_acted = keyed
        .pool
        .transition(KeyedEvent::WorkerCompleted(ChildReport::new(
            old_role1_cid,
            stale_r1_completion.into_inner(),
            t0 + Duration::from_millis(5),
        )))
        .unwrap();
    keyed.process_actions(stale_acted);
    assert!(
        keyed.drain_outcomes().is_empty(),
        "stale WorkerCompleted from old crashed CreationId MUST NOT complete the replacement worker's active job!"
    );
    // Now deliver the REAL completion from `_new_cid` -> job 4 completes!
    let real_acted = keyed
        .pool
        .transition(KeyedEvent::WorkerCompleted(ChildReport::new(
            _new_cid,
            fresh_report.into_inner(),
            t0 + Duration::from_millis(6),
        )))
        .unwrap();
    keyed.process_actions(real_acted);
    let real_out = keyed.drain_outcomes();
    assert_eq!(real_out.len(), 1);
    assert!(matches!(
        &real_out[0],
        KeyedOutcome::Completed {
            binding,
            worker_result,
            ..
        } if *binding.role() == 1 && worker_result == "fresh:r1-fresh"
    ));

    // --- Part C: Orderly 3-role Shutdown settling `worker_shutdowns` in reverse order (2, 1, 0)! ---
    // Kills ALL 4 `worker_shutdown_position` mutants (`None`, `Some(0)`, `Some(1)`, `!=`)!
    keyed.shutdown();
    assert_eq!(
        keyed.pending_shutdowns.len(),
        3,
        "3-role shutdown must request orderly shutdown on all 3 live workers"
    );
    assert_eq!(
        keyed.last_step,
        Step::Continue,
        "pool must stay alive while workers are still shutting down"
    );

    // Resolve shutdowns in reverse order (index 2 -> Accepted, index 1 -> Rejected(AlreadyStopped), index 0 -> Accepted)
    // and deliver WorkerStopped for the Accepted ones!
    let s2 = keyed.pending_shutdowns[2];
    let s1 = keyed.pending_shutdowns[1];
    let s0 = keyed.pending_shutdowns[0];
    let live_cids: Vec<behavior::CreationId> = vec![
        keyed.worker_creation_by_addr[&w[0]],
        *keyed.worker_creation_by_addr.values().nth(3).unwrap(),
        *keyed.worker_creation_by_addr.values().nth(4).unwrap(),
    ];

    // 1. Settle s2 as Accepted -> still Continue!
    let a_s2 = keyed
        .pool
        .transition(KeyedEvent::WorkerShutdownSettled(
            EstablishedShutdownResolved::accepted(s2),
        ))
        .unwrap();
    keyed.process_actions(a_s2);
    assert_eq!(keyed.last_step, Step::Continue);

    // 2. Settle s1 as Rejected(AlreadyStopped) -> releases worker 1 from shutdown wait without WorkerStopped!
    let a_s1 = keyed
        .pool
        .transition(KeyedEvent::WorkerShutdownSettled(
            EstablishedShutdownResolved::rejected(s1, ShutdownRejection::AlreadyStopped),
        ))
        .unwrap();
    keyed.process_actions(a_s1);
    assert_eq!(keyed.last_step, Step::Continue);

    // 3. Settle s0 as Accepted -> still Continue until accepted workers actually stop!
    let a_s0 = keyed
        .pool
        .transition(KeyedEvent::WorkerShutdownSettled(
            EstablishedShutdownResolved::accepted(s0),
        ))
        .unwrap();
    keyed.process_actions(a_s0);
    assert_eq!(keyed.last_step, Step::Continue);

    // 4. Stop remaining live workers -> final stop transitions cleanly to Step::Stop(Stopped)!
    for (idx, cid) in live_cids.into_iter().enumerate() {
        let acted = keyed
            .pool
            .transition(KeyedEvent::WorkerStopped(ChildStopped::new(
                cid,
                Ok(Exit::Normal),
                t0 + Duration::from_millis(20 + idx as u64),
            )))
            .unwrap();
        keyed.process_actions(acted);
        if keyed.last_step == Step::Stop(Stopped) {
            break;
        }
    }
    assert_eq!(
        keyed.last_step,
        Step::Stop(Stopped),
        "pool must complete shutdown cleanly after all 3 workers settle and stop!"
    );

    // --- Part D: RetryOnInterruption ReturnedAssigned on retiring role crash (kills `return_assigned -> ()`!) ---
    // Plus BindingTable::retire_role, drain (DropCountingKey), Debug, BindingRequestId::get!
    let drops = Arc::new(AtomicUsize::new(0));
    let mut bpool = KeyedPoolHarness::<DropCountingKey, u64, u64, RetryOnInterruption>::start(
        2,
        select_drop_key_mod_2,
        4,
        BindingCapacity::new(2)
            .unwrap()
            .with_retention(KeyRetentionPolicy::RejectWhenFull),
        None,
        RetryOnInterruption,
        PoolRecovery::Temporary {
            failure: PoolFailureReaction::RetireRole,
        },
        t0,
    );
    let bw: Vec<SimAddr> = bpool.worker_creation_by_addr.keys().copied().collect();

    // Explicitly bind key 0 -> role 0 via rebalance(req_id = 42) so we inspect BindingRequestId::get(),
    // BindingEvidence Debug, and BindingGeneration Debug!
    bpool.rebalance(
        42,
        DropCountingKey::new(0, &drops),
        BindingExpectation::Absent,
        0,
    );
    let replies = bpool.drain_binding_replies();
    assert_eq!(replies.len(), 1);
    let _gen_k0 = match &replies[0] {
        BindingReply::Bound { request, current } => {
            assert_eq!(request.get(), 42);
            assert!(
                format!("{current:?}").contains("0"),
                "BindingEvidence Debug must print role/generation, got {:?}",
                current
            );
            assert!(
                !format!("{:?}", current.generation()).is_empty(),
                "BindingGeneration Debug must be non-empty"
            );
            current.generation()
        }
        other => panic!("expected Bound, got {:?}", std::mem::discriminant(other)),
    };

    // Submit an in-flight job on Role 0 (key 0) so crashing Role 0 exercises `return_assigned`
    // under `RetryOnInterruption` + `RetireRole`!
    bpool.submit(1, DropCountingKey::new(0, &drops), 777, t0);
    let _ = bpool.drain_outcomes();

    // Bind key 1 -> role 1 via rebalance(req_id = 99) -> binding table is now FULL (2/2)!
    bpool.rebalance(
        99,
        DropCountingKey::new(1, &drops),
        BindingExpectation::Absent,
        1,
    );
    let replies1 = bpool.drain_binding_replies();
    let gen_k1 = match &replies1[0] {
        BindingReply::Bound { request, current } => {
            assert_eq!(request.get(), 99);
            current.generation().clone()
        }
        other => panic!(
            "expected Bound for key 1, got {:?}",
            std::mem::discriminant(other)
        ),
    };

    // Crash Role 0 (Temporary + RetireRole) while job 777 is assigned to Role 0!
    // Must:
    //  1. Emit `KeyedOutcome::ReturnedAssigned { payload: 777, reason: WorkerStopped }` (kills `return_assigned -> ()`!)
    //  2. Drop ONLY key 0 from BindingTable, keep key 1 on Role 1, and free a slot for key 3!
    let drops_before_retire = drops.load(Ordering::SeqCst);
    assert!(bpool.crash_worker(bw[0], t0 + Duration::from_millis(5)));
    let retire_outcomes = bpool.drain_outcomes();
    assert_eq!(
        retire_outcomes.len(),
        1,
        "crashing retiring role 0 under RetryOnInterruption must emit ReturnedAssigned!"
    );
    assert!(matches!(
        &retire_outcomes[0],
        KeyedOutcome::ReturnedAssigned {
            binding,
            payload: 777,
            reason: KeyedAssignedReturnReason::RolePermanentlyUnavailable,
            ..
        } if *binding.role() == 0
    ));
    assert!(
        drops.load(Ordering::SeqCst) > drops_before_retire,
        "BindingTable::retire_role must drop the retired role's retained key (before={drops_before_retire}, after={})!",
        drops.load(Ordering::SeqCst)
    );

    // Key 1 MUST still be bound to Role 1 with its exact generation (kills `==` -> `!=` in retire_role!)
    bpool.rebalance(
        100,
        DropCountingKey::new(1, &drops),
        BindingExpectation::Exact(gen_k1.clone()),
        1,
    );
    let r_unch = bpool.drain_binding_replies();
    assert!(matches!(
        &r_unch[0],
        BindingReply::Unchanged { request, current } if request.get() == 100 && current.generation() == &gen_k1
    ));

    // Brand-new key 3 (selecting Role 1) MUST be admitted under RejectWhenFull because Role 0's slot was freed!
    bpool.rebalance(
        101,
        DropCountingKey::new(3, &drops),
        BindingExpectation::Absent,
        1,
    );
    let r_new = bpool.drain_binding_replies();
    assert!(matches!(
        &r_new[0],
        BindingReply::Bound { request, current } if request.get() == 101 && *current.role() == 1
    ));

    // Orderly shutdown MUST immediately drain and drop all 2 remaining retained keys (keys 1 and 3)
    // BEFORE the pool actor itself is dropped (kills `BindingTable::drain -> vec![]`!)!
    let drops_before_shutdown = drops.load(Ordering::SeqCst);
    bpool.shutdown();
    assert!(
        drops.load(Ordering::SeqCst) >= drops_before_shutdown + 2,
        "BindingTable::drain during KeyedPool shutdown must release all retained keys immediately (before={drops_before_shutdown}, after={})!",
        drops.load(Ordering::SeqCst)
    );

    // --- Part B2: Forged cross-worker WorkerCompleted (same JobId/attempt, WRONG CreationId!) ---
    // Kills `completion_position` match guard `current.attempt.creation() == completion.child -> true`!
    let mut cross_pool = KeyedPoolHarness::<u16, u64, u64, RetryOnInterruption>::start(
        2,
        select_mod_2,
        4,
        BindingCapacity::new(4).unwrap(),
        None,
        RetryOnInterruption,
        PoolRecovery::Temporary {
            failure: PoolFailureReaction::RetireRole,
        },
        t0,
    );
    let cw: Vec<SimAddr> = cross_pool.worker_creation_by_addr.keys().copied().collect();
    let c0_cid = cross_pool.worker_creation_by_addr[&cw[0]];
    cross_pool.submit(1, 0, 100, t0);
    cross_pool.submit(2, 1, 200, t0);
    let _ = cross_pool.drain_outcomes();
    // Forge a completion carrying Role 1's valid ticket/JobId, but attributed to Role 0's CreationId (`c0_cid`)!
    let (c1_cid, r1_assignment) = cross_pool.in_flight.remove(&cw[1]).unwrap();
    let (r1_job, r1_ticket) = r1_assignment.take_payload();
    let forged_report = r1_ticket.complete(r1_job);
    let forged_inner = forged_report.into_inner();
    let forged_act = cross_pool
        .pool
        .transition(KeyedEvent::WorkerCompleted(ChildReport::new(
            c0_cid,
            forged_inner,
            t0 + Duration::from_millis(5),
        )))
        .unwrap();
    cross_pool.process_actions(forged_act);
    assert!(
        cross_pool.drain_outcomes().is_empty(),
        "forged cross-worker WorkerCompleted (Role 0 reporting Role 1's JobId!) MUST NOT complete Role 1's job!"
    );
    // Verify Role 1's job is STILL in flight by crashing Role 1 -> must return Role 1's payload (200)!
    assert!(cross_pool.crash_worker(cw[1], t0 + Duration::from_millis(6)));
    let after_forged = cross_pool.drain_outcomes();
    assert_eq!(
        after_forged.len(),
        1,
        "Role 1's job must still have been in-flight after forged completion from c0_cid (real cid={:?})!",
        c1_cid
    );
    assert!(matches!(
        &after_forged[0],
        KeyedOutcome::ReturnedAssigned {
            payload: 200,
            reason: KeyedAssignedReturnReason::RolePermanentlyUnavailable,
            ..
        }
    ));

    // --- Part E: Operating-state worker startup failure & worker_shutdown_position (roles 0, 1, 2!) ---
    // Kills ALL 4 `KeyedOperating::worker_shutdown_position` mutants (`None`, `Some(0)`, `Some(1)`, `!=`)
    // AND `KeyedOperating::worker_id_position` (`==` -> `!=`)!
    struct SimFallibleStartup;
    impl StartupPlan for SimFallibleStartup {
        type Ready = ();
        type Rejection = &'static str;
        fn start(
            self,
        ) -> impl std::future::Future<Output = Result<Self::Ready, Self::Rejection>> + Send
        {
            std::future::ready(Ok(()))
        }
    }
    struct SimFallibleSource;
    impl WorkerSource<usize, SimWorker<u64, u64>, SimFallibleStartup> for SimFallibleSource {
        type WorkerRejection = Never;
        type SourceRejection = Never;
    }

    // Helper closure running a 3-role fallible-startup pool where `fail_roles` fail startup
    // while the other roles succeed, verifying exact per-role WorkerShutdownSettled & RoleRetired!
    let run_fallible_startup = |fail_roles: &[usize], reverse_settle: bool| {
        let roles = OrderedRoles::consecutive(NonZeroUsize::new(3).unwrap());
        let cfg = KeyedConfig {
            startup: StartupLimit::new(3).unwrap(),
            recovery: PoolRecovery::<SimFallibleSource>::Temporary {
                failure: PoolFailureReaction::RetireRole,
            },
            backlog: BacklogCapacity::new(4),
            dwell: None,
            bindings: BindingCapacity::new(8).unwrap(),
            interruption: RetryOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        };
        let lc_dest = logical_recipient::<PoolLifecycle<usize>>(915);
        let init = keyed_new(
            |_role: &usize| {
                WorkerSubmission::with_startup(SimWorker::<u64, u64>::new(), SimFallibleStartup)
            },
            roles,
            select_mod_3 as fn(&u16) -> usize,
            cfg,
        )
        .ok()
        .expect("fallible keyed build")
        .publish_lifecycle(lc_dest)
        .initialize()
        .unwrap();
        let mut pool = init.behavior;
        let mut next_id = 5000u64;
        let mut cids: Vec<behavior::CreationId> = Vec::new();
        let mut pending_shutdowns: Vec<(usize, ShutdownId)> = Vec::new();
        let mut retired_roles: Vec<usize> = Vec::new();
        let mut q = VecDeque::new();

        // Settle initial 3 creations
        let mut settled = Vec::new();
        for create in init.actions.creates {
            let (cid, _child, kind) = create.into_parts();
            cids.push(cid);
            let endpoint = SimEndpoint {
                addr: SimAddr(next_id),
                epoch: cid.get(),
            };
            next_id += 1;
            let actor =
                EstablishedActor::<StopOnShutdown<SimWorker<u64, u64>>>::issued(SimInstalled {
                    endpoint,
                    _marker: PhantomData,
                });
            let committed = CommittedChild::<StopOnShutdown<SimWorker<u64, u64>>, ChildHead>::new(
                cid, kind, actor,
            );
            settled.push(SettledItem::Attempted(ItemSettlement::Accepted(
                ChildCreationOutcome::Established(committed),
            )));
        }
        q.push_back(KeyedEvent::WorkerCreationsSettled(CreationsSettled::new(
            CreationSettlement::Settled(settled.into_iter().collect::<Creations<_>>()),
        )));

        let mut start_idx = 0usize;
        while let Some(ev) = q.pop_front() {
            let act = pool.transition(ev).unwrap();
            assert_eq!(
                act.become_,
                Step::Continue,
                "operating pool must not terminate on startup failure!"
            );
            for init_req in act.sends.worker_initializations.into_requests() {
                q.push_back(KeyedEvent::WorkerInitialization(
                    init_req.resolve(WorkerInitializationOutcome::ReadyForStartup),
                ));
            }
            for start_req in act.sends.worker_startups.into_requests() {
                let role = start_idx;
                start_idx += 1;
                let started = start_req.started();
                let (_permit, _plan, grant) = start_req.into_parts();
                let result = if fail_roles.contains(&role) {
                    Err("startup-rejected")
                } else {
                    Ok(())
                };
                q.push_back(KeyedEvent::WorkerStartupReported(started));
                q.push_back(KeyedEvent::WorkerStartupReported(grant.resolve(result, t0)));
            }
            for shut in act.sends.worker_shutdowns {
                pending_shutdowns.push((pending_shutdowns.len(), shut.id));
            }
            for lc in act.sends.lifecycle {
                if let PoolLifecycleEvent::RoleRetired { role } = lc.message.event() {
                    retired_roles.push(*role);
                }
            }
        }

        assert_eq!(
            pending_shutdowns.len(),
            fail_roles.len(),
            "each startup-failed role must emit an operating-state WorkerShutdown!"
        );
        if reverse_settle {
            pending_shutdowns.reverse();
        }
        for (idx, (_, sid)) in pending_shutdowns.into_iter().enumerate() {
            let res = if idx == 0 {
                EstablishedShutdownResolved::accepted(sid)
            } else {
                EstablishedShutdownResolved::rejected(sid, ShutdownRejection::AlreadyStopped)
            };
            let act = pool
                .transition(KeyedEvent::WorkerShutdownSettled(res))
                .unwrap();
            assert_eq!(act.become_, Step::Continue);
            for lc in act.sends.lifecycle {
                if let PoolLifecycleEvent::RoleRetired { role } = lc.message.event() {
                    retired_roles.push(*role);
                }
            }
        }
        // Deliver WorkerStopped for each failed role (matching Accepted shutdowns)
        for &role in fail_roles {
            let act = pool
                .transition(KeyedEvent::WorkerStopped(ChildStopped::new(
                    cids[role],
                    Ok(Exit::Normal),
                    t0 + Duration::from_millis(5),
                )))
                .unwrap();
            assert_eq!(act.become_, Step::Continue);
            for lc in act.sends.lifecycle {
                if let PoolLifecycleEvent::RoleRetired { role } = lc.message.event() {
                    retired_roles.push(*role);
                }
            }
        }
        retired_roles.sort_unstable();
        assert_eq!(
            retired_roles, fail_roles,
            "exact failed roles must retire without affecting healthy roles!"
        );
        // Verify a healthy role can still accept and serve work!
        let healthy_role = (0usize..3).find(|r| !fail_roles.contains(r)).unwrap();
        let sub_act = pool
            .receive(
                SimAddr(1),
                KeyedCommand::submit(
                    SubmissionId::new(1),
                    healthy_role as u16,
                    999,
                    ReplyRoute::logical(logical_recipient(505)),
                    Admission::at(t0 + Duration::from_millis(10)),
                ),
            )
            .unwrap();
        assert_eq!(sub_act.become_, Step::Continue);
        assert_eq!(sub_act.sends.worker_assignments.len(), 1);
    };

    // Fail roles [1, 2] settling in reverse order -> kills None, Some(0), Some(1), != on worker_shutdown_position
    // AND kills `==` -> `!=` on worker_id_position!
    run_fallible_startup(&[1, 2], true);
    // Also fail role [0] while [1, 2] succeed -> confirms index 0 works symmetrically!
    run_fallible_startup(&[0], false);
}

// ============================================================================
// MINIMAL DETERMINISTIC `RED_WITNESS` BUG REPRODUCERS
// ============================================================================

/// RED_WITNESS #1 (`discovery::PubSub`):
/// `PubSub::topics()` is documented as returning `"Live topics in introduction order."`
/// Adding a second subscriber to an already-live topic moves that topic to the back,
/// corrupting introduction order from `[3, 0, 7]` to `[0, 7, 3]`.
#[test]
#[allow(
    non_snake_case,
    reason = "RED_WITNESS prefix mandated by Red-Team verification protocol"
)]
fn RED_WITNESS_pubsub_topics_introduction_order_corrupted_on_second_subscribe() {
    let limits = PubSubLimits {
        topics: NonZeroUsize::new(4).unwrap(),
        subscribers_per_topic: NonZeroUsize::new(4).unwrap(),
        slow_subscriber: SlowSubscriber::EvictAfter(NonZeroU32::new(2).unwrap()),
    };
    let reply_dest = logical_recipient::<PubSubOutcome<u16, u32>>(888);
    let lc_dest = logical_recipient::<PubSubLifecycle<u16, SimAddr>>(999);
    let mut hub: Active<TestPubSub> = PubSub::new(limits)
        .publish_lifecycle(lc_dest)
        .initialize()
        .unwrap()
        .behavior;

    for (topic, sub) in [(3u16, 1u64), (0, 2), (7, 3)] {
        let act = hub
            .receive(
                SimAddr(1),
                PubSubMessage::Subscribe {
                    topic,
                    subscriber: ReplyRoute::logical(Recipient::global(SimAddr(sub))),
                    reply_to: reply_dest,
                },
            )
            .unwrap();
        assert_eq!(
            act.sends.outcomes[0].message,
            PubSubOutcome::Subscribed { topic }
        );
    }
    assert_eq!(
        hub.definition().topics().copied().collect::<Vec<_>>(),
        vec![3, 0, 7]
    );

    // Subscribe a second subscriber to existing topic 3: topic 3 was introduced FIRST
    // and must remain first in `PubSub::topics()`!
    let act2 = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Subscribe {
                topic: 3,
                subscriber: ReplyRoute::logical(Recipient::global(SimAddr(4))),
                reply_to: reply_dest,
            },
        )
        .unwrap();
    assert_eq!(
        act2.sends.outcomes[0].message,
        PubSubOutcome::Subscribed { topic: 3 }
    );

    assert_eq!(
        hub.definition().topics().copied().collect::<Vec<_>>(),
        vec![3, 0, 7],
        "PubSub::topics() violated its documented 'Live topics in introduction order' contract after a 2nd subscribe to topic 3!"
    );
}

/// RED_WITNESS #2a (`pool::queue::FifoPool`):
/// `Admission::submitted_at` advances the pool's clock lower bound (proved because a subsequent
/// `WorkerCompleted` at an earlier instant expires waiting jobs), yet `FifoCommand::Submit`
/// fails to sweep dwell-exceeded jobs before checking `BacklogCapacity`. Consequently, an
/// already-expired job pinned in the backlog causes valid incoming submissions to be falsely
/// rejected with `AdmissionRejection::BacklogFull`!
#[test]
#[allow(
    non_snake_case,
    reason = "RED_WITNESS prefix mandated by Red-Team verification protocol"
)]
fn RED_WITNESS_fifo_pool_submit_fails_to_sweep_dwell_exceeded_before_backlog_full() {
    let limit = Duration::from_millis(50);
    let t0 = Instant::now();
    let (mut fifo_pool, mut fifo) = fifo_start!(
        u64,
        u64,
        1,
        1, // backlog = 1
        Some(QueueDwell::new(limit).unwrap()),
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(2, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0
    );

    // Job 1 occupies the sole worker; Job 2 fills the sole backlog slot at t0 (expires at t0 + 50ms).
    fifo_submit!(fifo_pool, fifo, 1, 10, Admission::at(t0));
    fifo_submit!(fifo_pool, fifo, 2, 20, Admission::at(t0));
    let _ = fifo.drain_outcomes();

    // Job 3 arrives at t0 + 60ms (10ms AFTER Job 2 exceeded its 50ms QueueDwell!).
    // Job 2 must expire as DwellExceeded and Job 3 must be Accepted (NOT rejected as BacklogFull!).
    fifo_submit!(
        fifo_pool,
        fifo,
        3,
        30,
        Admission::at(t0 + Duration::from_millis(60))
    );
    let outcomes = fifo.drain_outcomes();
    let kinds: Vec<FifoOutcomeKind> = outcomes.iter().map(|o| o.kind()).collect();
    assert_eq!(
        kinds,
        vec![FifoOutcomeKind::ReturnedQueued, FifoOutcomeKind::Accepted],
        "FifoPool::Submit at t0+60ms failed to sweep dwell-exceeded Job 2 (limit 50ms) and falsely rejected Job 3 as BacklogFull!"
    );
}

/// RED_WITNESS #2b (`pool::router::KeyedPool`):
/// Same dwell-sweep omission in `KeyedPool`: when a role's backlog is full of jobs whose
/// `QueueDwell` has already expired relative to an incoming `KeyedCommand::submit`'s
/// `Admission::submitted_at`, `KeyedPool` fails to expire them and falsely rejects the new
/// submission with `KeyedAdmissionRejection::RoleBacklogFull`.
#[test]
#[allow(
    non_snake_case,
    reason = "RED_WITNESS prefix mandated by Red-Team verification protocol"
)]
fn RED_WITNESS_keyed_pool_submit_fails_to_sweep_dwell_exceeded_before_role_backlog_full() {
    let limit = Duration::from_millis(50);
    let t0 = Instant::now();
    let mut keyed = KeyedPoolHarness::<u16, u64, u64, RetryOnInterruption>::start(
        1,
        select_always_0,
        1, // role backlog = 1
        BindingCapacity::new(4).unwrap(),
        Some(QueueDwell::new(limit).unwrap()),
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(2, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0,
    );

    keyed.submit(1, 1, 10, t0);
    keyed.submit(2, 1, 20, t0); // fills role 0 backlog, expires at t0 + 50ms
    let _ = keyed.drain_outcomes();

    keyed.submit(3, 1, 30, t0 + Duration::from_millis(60));
    let outcomes = keyed.drain_outcomes();
    assert!(
        outcomes.iter().any(|o| matches!(
            o,
            KeyedOutcome::ReturnedQueued {
                payload: 20,
                reason: KeyedQueuedReturnReason::DwellExceeded,
                ..
            }
        )) && outcomes
            .iter()
            .any(|o| matches!(o, KeyedOutcome::Accepted { .. })),
        "KeyedPool::Submit at t0+60ms failed to sweep dwell-exceeded Job 20 (limit 50ms) and falsely rejected Job 30 as RoleBacklogFull!"
    );
}

/// RED_WITNESS #3 (`routing::RateLimiter`):
/// `RateLimiter` documents that it drops partitions `"whose burst is fully replenished"` and
/// returns `PartitionsExhausted` only when `"every tracked partition is still replenishing"`.
/// With `burst = 5, replenish = 5ms, max_partitions = 1`, partition P1 spends ONE permit at `t0+100ms`.
/// At `t0+105ms` (+5ms), P1's burst of 5 is 100% replenished (proved because P1 can immediately admit
/// all 5 permits!). Yet `RateLimiter` pins P1 and refuses new partition P2 with `PartitionsExhausted`
/// until `t0+125ms` (+25ms = full `burst * replenish`)! Under `RatePolicy::standard()` (burst 100),
/// a single 1-request partition locks its slot 100x longer than it is replenishing.
#[test]
#[allow(
    non_snake_case,
    reason = "RED_WITNESS prefix mandated by Red-Team verification protocol"
)]
fn RED_WITNESS_rate_limiter_pins_fully_replenished_partition_for_full_burst_period() {
    let policy = RatePolicy::new(NonZeroU32::new(5).unwrap(), Duration::from_millis(5))
        .unwrap()
        .with_max_partitions(NonZeroUsize::new(1).unwrap());
    let target = logical_recipient::<u64>(840);
    let reply = logical_recipient::<RateLimiterOutcome<u64>>(841);
    let t0 = Instant::now();

    // First prove mathematically that P1's burst of 5 IS 100% replenished at +5ms after 1 request!
    let mut proof_rl: Active<TestRateLimiter> =
        RateLimiter::new(policy).initialize().unwrap().behavior;
    let init_p1 = proof_rl
        .receive(
            SimAddr(1),
            RateLimiterMessage::Acquire {
                partition: 1,
                at: t0 + Duration::from_millis(100),
                value: 1,
                to: target,
                reply_to: reply,
            },
        )
        .unwrap();
    assert_eq!(
        init_p1.sends.outcomes[0].message,
        RateLimiterOutcome::Admitted
    );
    for i in 0u64..5 {
        let check = proof_rl
            .receive(
                SimAddr(1),
                RateLimiterMessage::Acquire {
                    partition: 1,
                    at: t0 + Duration::from_millis(105),
                    value: 10 + i,
                    to: target,
                    reply_to: reply,
                },
            )
            .unwrap();
        assert_eq!(
            check.sends.outcomes[0].message,
            RateLimiterOutcome::Admitted,
            "P1's burst of 5 IS 100% fully replenished at +5ms"
        );
    }

    // Now test max_partitions=1 eviction: P1 makes 1 request at t0+100ms; at t0+105ms (+5ms)
    // P1 is fully replenished and MUST be dropped so new partition P2 is Admitted!
    let mut rl: Active<TestRateLimiter> = RateLimiter::new(policy).initialize().unwrap().behavior;
    let p0 = rl
        .receive(
            SimAddr(1),
            RateLimiterMessage::Acquire {
                partition: 0,
                at: t0,
                value: 0,
                to: target,
                reply_to: reply,
            },
        )
        .unwrap();
    assert_eq!(p0.sends.outcomes[0].message, RateLimiterOutcome::Admitted);
    let p1 = rl
        .receive(
            SimAddr(1),
            RateLimiterMessage::Acquire {
                partition: 1,
                at: t0 + Duration::from_millis(100),
                value: 1,
                to: target,
                reply_to: reply,
            },
        )
        .unwrap();
    assert_eq!(p1.sends.outcomes[0].message, RateLimiterOutcome::Admitted);

    let p2 = rl
        .receive(
            SimAddr(1),
            RateLimiterMessage::Acquire {
                partition: 2,
                at: t0 + Duration::from_millis(105),
                value: 2,
                to: target,
                reply_to: reply,
            },
        )
        .unwrap();
    assert_eq!(
        p2.sends.outcomes[0].message,
        RateLimiterOutcome::Admitted,
        "P1 only consumed 1 permit 5ms ago (replenish=5ms, burst=5) and is 100% fully replenished; RateLimiter must drop P1 instead of returning PartitionsExhausted for the full 25ms burst*replenish window!"
    );
}

/// RED_WITNESS #4 (`routing::RateLimiter`):
/// A THROTTLED (rejected) `Acquire` on an existing partition consumes zero permits and does NOT
/// extend its GCRA TAT, yet `RateLimiter` refreshes that partition's eviction timestamp on the
/// throttled probe! With `burst = 1, replenish = 10ms, max_partitions = 1`:
/// 1. `t = 0ms`: P1 admitted (`TAT = 10ms`, full burst replenished at `t = 10ms`).
/// 2. `t = 5ms`: P1 throttled (`retry_after = 5ms`, zero permits consumed, `TAT` still `10ms`).
/// 3. `t = 10ms`: P1 is 100% fully replenished, yet new partition P2 is refused with
///    `RateLimiterOutcome::PartitionsExhausted` until `t = 15ms`!
/// A throttled caller can thus prolong its partition-table lock without consuming permits.
#[test]
#[allow(
    non_snake_case,
    reason = "RED_WITNESS prefix mandated by Red-Team verification protocol"
)]
fn RED_WITNESS_rate_limiter_throttled_request_extends_partition_eviction_lock() {
    let policy = RatePolicy::new(NonZeroU32::new(1).unwrap(), Duration::from_millis(10))
        .unwrap()
        .with_max_partitions(NonZeroUsize::new(1).unwrap());
    let target = logical_recipient::<u64>(842);
    let reply = logical_recipient::<RateLimiterOutcome<u64>>(843);
    let t0 = Instant::now();

    let mut rl: Active<TestRateLimiter> = RateLimiter::new(policy).initialize().unwrap().behavior;
    let a1 = rl
        .receive(
            SimAddr(1),
            RateLimiterMessage::Acquire {
                partition: 1,
                at: t0,
                value: 1,
                to: target,
                reply_to: reply,
            },
        )
        .unwrap();
    assert_eq!(a1.sends.outcomes[0].message, RateLimiterOutcome::Admitted);

    // Throttled probe at t0 + 5ms: consumes ZERO permits!
    let th = rl
        .receive(
            SimAddr(1),
            RateLimiterMessage::Acquire {
                partition: 1,
                at: t0 + Duration::from_millis(5),
                value: 2,
                to: target,
                reply_to: reply,
            },
        )
        .unwrap();
    assert_eq!(
        th.sends.outcomes[0].message,
        RateLimiterOutcome::Throttled {
            value: 2,
            retry_after: Duration::from_millis(5),
        }
    );

    // At t0 + 10ms, P1's single permit is 100% replenished; P2 MUST be Admitted!
    let p2 = rl
        .receive(
            SimAddr(1),
            RateLimiterMessage::Acquire {
                partition: 2,
                at: t0 + Duration::from_millis(10),
                value: 3,
                to: target,
                reply_to: reply,
            },
        )
        .unwrap();
    assert_eq!(
        p2.sends.outcomes[0].message,
        RateLimiterOutcome::Admitted,
        "throttled probe on P1 at t0+5ms consumed zero permits and must NOT extend P1's eviction lock past t0+10ms!"
    );
}

/// RED_WITNESS #5 (`pool::queue::FifoPool`):
/// Because `FifoCommand::Cancel` carries no `Instant` and `FifoPool` re-arms its dwell timer
/// using relative `ScheduleAfter(next_expires - stale_pool_now)` when the earliest-deadline job
/// is cancelled, cancelling one job just before the timer fires pushes the remaining queued jobs'
/// dwell timer far into the future (`wall_clock + dwell`)! Repeating cancels stretches a 50ms
/// `QueueDwell` unboundedly (`> 3x` dwell = 150ms+ with just 3 cancellations!) while the worker
/// is stuck, violating `QueueDwell`'s contract ("Every waiting customer is released by a timer,
/// so the limit holds while all workers are busy or stuck").
#[test]
#[allow(
    non_snake_case,
    reason = "RED_WITNESS prefix mandated by Red-Team verification protocol"
)]
fn RED_WITNESS_fifo_pool_cancel_stretches_remaining_dwell_timer_unboundedly() {
    let dwell_limit = Duration::from_millis(50);
    let t0 = Instant::now();
    let (mut fifo_pool, mut fifo) = fifo_start!(
        u64,
        u64,
        1,
        5,
        Some(QueueDwell::new(dwell_limit).unwrap()),
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(2, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0
    );

    // Job 1 occupies the stuck worker forever.
    fifo_submit!(fifo_pool, fifo, 1, 10, Admission::at(t0));
    // Jobs 2..=5 queue at t0 + 0ms..3ms (all must expire by t0 + 53ms!).
    fifo_submit!(fifo_pool, fifo, 2, 20, Admission::at(t0));
    fifo_submit!(
        fifo_pool,
        fifo,
        3,
        30,
        Admission::at(t0 + Duration::from_millis(1))
    );
    fifo_submit!(
        fifo_pool,
        fifo,
        4,
        40,
        Admission::at(t0 + Duration::from_millis(2))
    );
    fifo_submit!(
        fifo_pool,
        fifo,
        5,
        50,
        Admission::at(t0 + Duration::from_millis(3))
    );
    let adm = fifo.drain_outcomes();
    let mut jids = adm
        .into_iter()
        .map(|o| o.into_accepted().ok().expect("accepted").1);
    let _j1 = jids.next().unwrap();
    let j2 = jids.next().unwrap();
    let j3 = jids.next().unwrap();
    let j4 = jids.next().unwrap();

    // Advance wall clock to t0 + 49ms (no timer due yet), then cancel J2.
    fifo_fire_due_timers!(fifo_pool, fifo, t0 + Duration::from_millis(49));
    assert!(fifo.drain_outcomes().is_empty());
    fifo_cancel!(fifo_pool, fifo, j2);
    let _ = fifo.drain_outcomes();
    let _ = fifo.drain_cancel_replies();

    // Advance wall clock to t0 + 96ms (Job 5 is ALREADY 43ms past its 50ms dwell!), then cancel J3.
    fifo_fire_due_timers!(fifo_pool, fifo, t0 + Duration::from_millis(96));
    let mut expired_by_96ms = fifo.drain_outcomes();
    fifo_cancel!(fifo_pool, fifo, j3);
    let _ = fifo.drain_outcomes();
    let _ = fifo.drain_cancel_replies();

    // Advance wall clock to t0 + 144ms (Job 5 has waited 141ms on a 50ms QueueDwell!), then cancel J4.
    fifo_fire_due_timers!(fifo_pool, fifo, t0 + Duration::from_millis(144));
    expired_by_96ms.extend(fifo.drain_outcomes());
    fifo_cancel!(fifo_pool, fifo, j4);
    let _ = fifo.drain_outcomes();
    let _ = fifo.drain_cancel_replies();

    // Job 5 (submitted at t0 + 3ms, dwell = 50ms, deadline = t0 + 53ms) MUST have expired well before t0 + 144ms!
    let job5_expired = expired_by_96ms.into_iter().any(|o| {
        o.kind() == FifoOutcomeKind::ReturnedQueued
            && o.into_returned_queued()
                .ok()
                .is_some_and(|(_, p, r)| p == 50 && r == QueuedReturnReason::DwellExceeded)
    });
    assert!(
        job5_expired,
        "Job 5 (50ms QueueDwell, deadline t0+53ms) STILL had not expired at t0+144ms because Cancel replaced the dwell timer using stale pool_now with relative ScheduleAfter!"
    );
}

/// RED_WITNESS #6 (`pool::dwell::DwellClock` / `KeyedPool` & `FifoPool`):
/// When the runtime rejects the pool's `QueueDwell` `ScheduleAfter` request (e.g.,
/// `ScheduleAfterRejection::DeadlineOverflow`), `DwellClock::accept_schedule` silently swallows
/// the rejection (`Step::Continue`, zero diagnostics, zero replacement timer, zero `DwellExceeded`
/// return), stranding queued customers indefinitely in the backlog with no dwell timer while
/// workers remain busy or stuck.
#[test]
#[allow(
    non_snake_case,
    reason = "RED_WITNESS prefix mandated by Red-Team verification protocol"
)]
fn RED_WITNESS_pool_rejected_dwell_schedule_strands_queued_jobs_without_timer() {
    let t0 = Instant::now();
    let dwell = QueueDwell::new(Duration::from_millis(50)).unwrap();
    let mut keyed = KeyedPoolHarness::<u16, u64, u64, RetryOnInterruption>::start(
        1,
        select_always_0,
        4,
        BindingCapacity::new(4).unwrap(),
        Some(dwell),
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(2, Duration::from_secs(60)),
                delay: RestartRelease::constant(Duration::from_millis(20)).unwrap(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0,
    );

    // Job 1 occupies the stuck worker.
    keyed.submit(1, 0, 10, t0);
    let _ = keyed.drain_outcomes();

    // Job 2 queues and arms the dwell timer, whose ScheduleAfter is REJECTED by the runtime!
    keyed.reject_next_schedule = true;
    keyed.submit(2, 0, 20, t0 + Duration::from_millis(1));
    let outcomes = keyed.drain_outcomes();

    // Pool must NOT silently continue with zero active dwell timer and an un-expired queued job:
    // it must either expire/return Job 2, re-arm a timer, or stop via DiagnosticDisposition::terminate()!
    let job2_returned = outcomes.iter().any(|o| {
        matches!(
            o,
            KeyedOutcome::ReturnedQueued {
                payload: 20,
                reason: KeyedQueuedReturnReason::DwellExceeded,
                ..
            }
        )
    });
    assert!(
        keyed.last_step == Step::Stop(Stopped) || !keyed.timers.is_empty() || job2_returned,
        "rejected QueueDwell ScheduleAfter was silently swallowed (step={:?}, timers={}, outcomes={}), stranding Job 2 forever!",
        keyed.last_step,
        keyed.timers.len(),
        outcomes.len()
    );
}

// ============================================================================
// LOOP 2 ADVERSARIAL RE-ATTACKS TARGETING BLUE TEAM'S 8 FIXED FILES
// ============================================================================

#[test]
fn loop2_reattack_pubsub_topics_order_interleaved_churn() {
    let limits = PubSubLimits {
        topics: NonZeroUsize::new(4).unwrap(),
        subscribers_per_topic: NonZeroUsize::new(4).unwrap(),
        slow_subscriber: SlowSubscriber::EvictAfter(NonZeroU32::new(2).unwrap()),
    };
    let reply_dest = logical_recipient::<PubSubOutcome<u16, u32>>(890);
    let lc_dest = logical_recipient::<PubSubLifecycle<u16, SimAddr>>(891);
    let mut hub: Active<TestPubSub> = PubSub::new(limits)
        .publish_lifecycle(lc_dest)
        .initialize()
        .unwrap()
        .behavior;

    let sub_a = SimAddr(10);
    let sub_b = SimAddr(11);
    let sub_c = SimAddr(12);
    let sub_d = SimAddr(13);
    let sub_e = SimAddr(14);

    // Introduce topics 10, 20, 30 in order
    for (topic, sub) in [(10u16, sub_a), (20, sub_b), (30, sub_c)] {
        let act = hub
            .receive(
                SimAddr(1),
                PubSubMessage::Subscribe {
                    topic,
                    subscriber: ReplyRoute::logical(Recipient::global(sub)),
                    reply_to: reply_dest,
                },
            )
            .unwrap();
        assert_eq!(
            act.sends.outcomes[0].message,
            PubSubOutcome::Subscribed { topic }
        );
    }
    assert_eq!(
        hub.definition().topics().copied().collect::<Vec<_>>(),
        vec![10, 20, 30]
    );

    // 2nd and 3rd subscribers to topic 10 + duplicate subscribe to topic 10 must keep [10, 20, 30]
    for (sub, expected) in [
        (sub_d, PubSubOutcome::Subscribed { topic: 10 }),
        (sub_e, PubSubOutcome::Subscribed { topic: 10 }),
        (sub_a, PubSubOutcome::AlreadySubscribed { topic: 10 }),
    ] {
        let act = hub
            .receive(
                SimAddr(1),
                PubSubMessage::Subscribe {
                    topic: 10,
                    subscriber: ReplyRoute::logical(Recipient::global(sub)),
                    reply_to: reply_dest,
                },
            )
            .unwrap();
        assert_eq!(act.sends.outcomes[0].message, expected);
        assert_eq!(
            hub.definition().topics().copied().collect::<Vec<_>>(),
            vec![10, 20, 30]
        );
    }

    // Unsubscribe FIRST subscriber A from topic 10 -> D & E remain -> order stays [10, 20, 30]!
    let unsub_a = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Unsubscribe {
                topic: 10,
                subscriber: sub_a,
                reply_to: reply_dest,
            },
        )
        .unwrap();
    assert_eq!(
        unsub_a.sends.outcomes[0].message,
        PubSubOutcome::Unsubscribed { topic: 10 }
    );
    assert_eq!(
        hub.definition().topics().copied().collect::<Vec<_>>(),
        vec![10, 20, 30]
    );

    // Evict D via 2 consecutive RecipientFull offers while E admits -> E remains -> STILL [10, 20, 30]!
    for v in 1u32..=2 {
        let pub_act = hub
            .receive(
                SimAddr(1),
                PubSubMessage::Publish {
                    topic: 10,
                    value: v,
                    reply_to: reply_dest,
                },
            )
            .unwrap();
        let offers = pub_act.sends.publications.into_items().pop().unwrap();
        let set_act = hub
            .transition(PubSubEvent::OffersSettled(SettledItem::Attempted(
                ItemSettlement::Accepted(OffersSettled {
                    tag: offers.tag,
                    outcomes: vec![
                        OfferOutcome {
                            to: sub_d,
                            result: Err(OfferRejection::RecipientFull),
                        },
                        OfferOutcome {
                            to: sub_e,
                            result: Ok(()),
                        },
                    ],
                }),
            )))
            .unwrap();
        assert_eq!(set_act.become_, Step::Continue);
        assert_eq!(
            hub.definition().topics().copied().collect::<Vec<_>>(),
            vec![10, 20, 30]
        );
    }

    // Prune last subscriber E via PeerStopped -> topic 10 disappears -> [20, 30]!
    let prune_e = hub
        .transition(PubSubEvent::PeerStopped(PeerStopped::new(
            sub_e,
            Ok(Exit::Normal),
        )))
        .unwrap();
    assert_eq!(
        prune_e.sends.lifecycle[0].message,
        PubSubLifecycle::Pruned {
            subscriber: sub_e,
            reason: PruneReason::PeerStopped,
        }
    );
    assert_eq!(
        hub.definition().topics().copied().collect::<Vec<_>>(),
        vec![20, 30]
    );

    // Re-subscribe A to topic 10 -> re-introduced at BACK -> [20, 30, 10]!
    let resub_10 = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Subscribe {
                topic: 10,
                subscriber: ReplyRoute::logical(Recipient::global(sub_a)),
                reply_to: reply_dest,
            },
        )
        .unwrap();
    assert_eq!(
        resub_10.sends.outcomes[0].message,
        PubSubOutcome::Subscribed { topic: 10 }
    );
    assert_eq!(
        hub.definition().topics().copied().collect::<Vec<_>>(),
        vec![20, 30, 10]
    );

    // Interleave 2nd subscriber on 20, unsubscribe 2nd then 1st -> [30, 10], re-subscribe 20 -> [30, 10, 20]
    let sub20_d = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Subscribe {
                topic: 20,
                subscriber: ReplyRoute::logical(Recipient::global(sub_d)),
                reply_to: reply_dest,
            },
        )
        .unwrap();
    assert_eq!(
        sub20_d.sends.outcomes[0].message,
        PubSubOutcome::Subscribed { topic: 20 }
    );
    assert_eq!(
        hub.definition().topics().copied().collect::<Vec<_>>(),
        vec![20, 30, 10]
    );
    for sub in [sub_d, sub_b] {
        let u = hub
            .receive(
                SimAddr(1),
                PubSubMessage::Unsubscribe {
                    topic: 20,
                    subscriber: sub,
                    reply_to: reply_dest,
                },
            )
            .unwrap();
        assert_eq!(
            u.sends.outcomes[0].message,
            PubSubOutcome::Unsubscribed { topic: 20 }
        );
    }
    assert_eq!(
        hub.definition().topics().copied().collect::<Vec<_>>(),
        vec![30, 10]
    );
    let resub_20 = hub
        .receive(
            SimAddr(1),
            PubSubMessage::Subscribe {
                topic: 20,
                subscriber: ReplyRoute::logical(Recipient::global(sub_b)),
                reply_to: reply_dest,
            },
        )
        .unwrap();
    assert_eq!(
        resub_20.sends.outcomes[0].message,
        PubSubOutcome::Subscribed { topic: 20 }
    );
    assert_eq!(
        hub.definition().topics().copied().collect::<Vec<_>>(),
        vec![30, 10, 20]
    );
}

#[test]
fn loop2_reattack_fifo_pool_submit_presweep_full_vs_nonfull_and_rearm() {
    let dwell_limit = Duration::from_millis(50);
    let dwell = QueueDwell::new(dwell_limit).unwrap();
    let t0 = Instant::now();

    // --- Attack A1: FifoPool FULL backlog with 1 expired + 1 live job -> Submit sweeps ONLY expired job! ---
    let (mut fp_full, mut fs_full) = fifo_start!(
        u64,
        u64,
        1,
        2, // backlog = 2 (FULL!)
        Some(dwell),
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(2, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0
    );
    fifo_submit!(fp_full, fs_full, 1, 10, Admission::at(t0)); // occupies worker
    fifo_submit!(fp_full, fs_full, 2, 20, Admission::at(t0)); // expires t0+50ms
    fifo_submit!(
        fp_full,
        fs_full,
        3,
        30,
        Admission::at(t0 + Duration::from_millis(20))
    ); // expires t0+70ms; backlog 2/2 FULL!
    let _ = fs_full.drain_outcomes();

    // At t0+60ms, Job 2 is expired while Job 3 is still live.
    // Submit Job 4 -> MUST sweep ONLY Job 2 (DwellExceeded), keep Job 3, Accept Job 4, and re-arm timer!
    fifo_submit!(
        fp_full,
        fs_full,
        4,
        40,
        Admission::at(t0 + Duration::from_millis(60))
    );
    let out_full = fs_full.drain_outcomes();
    let mut expired_ids = Vec::new();
    let mut accepted_sids = Vec::new();
    for o in out_full {
        match o.kind() {
            FifoOutcomeKind::ReturnedQueued => {
                let (_, p, r) = o.into_returned_queued().ok().expect("dwell");
                assert_eq!(r, QueuedReturnReason::DwellExceeded);
                expired_ids.push(p);
            }
            FifoOutcomeKind::Accepted => {
                let (s, _) = o.into_accepted().ok().expect("accepted");
                accepted_sids.push(s);
            }
            other => panic!("unexpected outcome: {:?}", other),
        }
    }
    assert_eq!(expired_ids, vec![20]);
    assert_eq!(accepted_sids, vec![SubmissionId::new(4)]);

    // At t0+70ms, re-armed dwell timer MUST expire ONLY Job 3 (Job 4 expires at t0+110ms)!
    fifo_fire_due_timers!(fp_full, fs_full, t0 + Duration::from_millis(70));
    let out_j3 = fs_full.drain_outcomes();
    assert_eq!(out_j3.len(), 1);
    let (_, p3, r3) = out_j3
        .into_iter()
        .next()
        .unwrap()
        .into_returned_queued()
        .ok()
        .expect("j3 dwell");
    assert_eq!((p3, r3), (30, QueuedReturnReason::DwellExceeded));
    // At t0+109ms, Job 4 is still alive; at t0+110ms, Job 4 expires!
    fifo_fire_due_timers!(fp_full, fs_full, t0 + Duration::from_millis(109));
    assert!(fs_full.drain_outcomes().is_empty());
    fifo_fire_due_timers!(fp_full, fs_full, t0 + Duration::from_millis(110));
    let out_j4 = fs_full.drain_outcomes();
    assert_eq!(out_j4.len(), 1);
    let (_, p4, r4) = out_j4
        .into_iter()
        .next()
        .unwrap()
        .into_returned_queued()
        .ok()
        .expect("j4 dwell");
    assert_eq!((p4, r4), (40, QueuedReturnReason::DwellExceeded));

    // --- Attack A2: NON-FULL backlog with overdue Job 2 -> Submit accepts Job 4 AND keeps dwell timer intact! ---
    let (mut fp, mut fs) = fifo_start!(
        u64,
        u64,
        1,
        3, // backlog = 3 (NON-FULL when 2 jobs queued)
        Some(dwell),
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(2, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0
    );
    fifo_submit!(fp, fs, 1, 10, Admission::at(t0));
    fifo_submit!(fp, fs, 2, 20, Admission::at(t0)); // expires t0+50ms
    fifo_submit!(fp, fs, 3, 30, Admission::at(t0 + Duration::from_millis(20))); // expires t0+70ms
    let _ = fs.drain_outcomes();
    fifo_submit!(fp, fs, 4, 40, Admission::at(t0 + Duration::from_millis(60)));
    let mut seen_j2_expired = fs.drain_outcomes().into_iter().any(|o| {
        o.kind() == FifoOutcomeKind::ReturnedQueued
            && o.into_returned_queued()
                .ok()
                .is_some_and(|(_, p, r)| p == 20 && r == QueuedReturnReason::DwellExceeded)
    });
    // Firing due timers up to t0+60ms MUST expire Job 2 (if not already swept eagerly) and NOT Job 3/4!
    fifo_fire_due_timers!(fp, fs, t0 + Duration::from_millis(60));
    for o in fs.drain_outcomes() {
        let (_, p, r) = o.into_returned_queued().ok().expect("dwell");
        assert_eq!((p, r), (20, QueuedReturnReason::DwellExceeded));
        seen_j2_expired = true;
    }
    assert!(seen_j2_expired, "Job 2 must expire by t0+60ms!");
    fifo_fire_due_timers!(fp, fs, t0 + Duration::from_millis(70));
    let nf_j3 = fs.drain_outcomes();
    assert_eq!(nf_j3.len(), 1);
    let nf_j3_payload = nf_j3
        .into_iter()
        .next()
        .unwrap()
        .into_returned_queued()
        .ok()
        .expect("j3 dwell")
        .1;
    assert_eq!(nf_j3_payload, 30);
    fifo_fire_due_timers!(fp, fs, t0 + Duration::from_millis(110));
    let nf_j4 = fs.drain_outcomes();
    assert_eq!(nf_j4.len(), 1);
    let nf_j4_payload = nf_j4
        .into_iter()
        .next()
        .unwrap()
        .into_returned_queued()
        .ok()
        .expect("j4 dwell")
        .1;
    assert_eq!(nf_j4_payload, 40);
}

#[test]
fn loop2_reattack_keyed_pool_submit_presweep_evict_idle_lru_single_role() {
    let dwell = QueueDwell::new(Duration::from_millis(50)).unwrap();
    let t0 = Instant::now();
    // --- Attack B1: KeyedPool Submit pre-sweep when BindingTable (EvictIdleLru) is FULL (single role)! ---
    let mut kb1 = KeyedPoolHarness::<u16, u64, u64, RetryOnInterruption>::start(
        1,
        select_always_0,
        2,
        BindingCapacity::new(2)
            .unwrap()
            .with_retention(KeyRetentionPolicy::EvictIdleLru),
        Some(dwell),
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(2, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0,
    );
    kb1.submit(1, 1, 100, t0); // Key 1 in-flight (active=1)
    kb1.submit(2, 2, 200, t0); // Key 2 queued (active=1, expires t0+50ms). Binding table 2/2 FULL!
    let _ = kb1.drain_outcomes();
    // At t0+60ms, brand-new Key 3 submits WITHOUT firing timers first!
    // Pre-sweep must expire Key 2's job -> Key 2 becomes idle -> EvictIdleLru evicts Key 2 -> Key 3 Accepted!
    kb1.submit(3, 3, 300, t0 + Duration::from_millis(60));
    let kb1_out = kb1.drain_outcomes();
    assert!(
        kb1_out.iter().any(|o| matches!(
            o,
            KeyedOutcome::ReturnedQueued {
                payload: 200,
                reason: KeyedQueuedReturnReason::DwellExceeded,
                ..
            }
        )),
        "KeyedPool Submit must pre-sweep expired Key 2 before checking EvictIdleLru capacity!"
    );
    assert!(
        kb1_out.iter().any(|o| matches!(
            o,
            KeyedOutcome::Accepted { submission, .. } if *submission == SubmissionId::new(3)
        )),
        "KeyedPool Submit must admit Key 3 by evicting newly-idle Key 2 after dwell pre-sweep!"
    );
}

#[test]
fn loop2_reattack_keyed_pool_submit_presweep_evict_idle_lru_cross_role() {
    let dwell = QueueDwell::new(Duration::from_millis(50)).unwrap();
    let t0 = Instant::now();
    // --- Attack B2: KeyedPool CROSS-ROLE Submit pre-sweep when EvictIdleLru binding table is FULL! ---
    // Role 0 has Key 0 in-flight; Role 1 has Key 1 in-flight + Key 3's EXPIRED queued job (t0, expires t0+50ms).
    // Capacity = 3 (Keys 0, 1, 3 all bound!). At t0+60ms, brand-new Key 2 (targets Role 0!) submits.
    // Even though Key 2 targets Role 0, sweeping expired jobs across roles makes Key 3 (on Role 1)
    // idle so EvictIdleLru can evict Key 3 and admit Key 2 instead of BindingCapacityExhausted!
    let mut kb2 = KeyedPoolHarness::<u16, u64, u64, RetryOnInterruption>::start(
        2,
        select_mod_2,
        2,
        BindingCapacity::new(3)
            .unwrap()
            .with_retention(KeyRetentionPolicy::EvictIdleLru),
        Some(dwell),
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(2, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0,
    );
    kb2.submit(1, 0, 10, t0); // Key 0 -> role 0 in-flight
    kb2.submit(2, 1, 20, t0); // Key 1 -> role 1 in-flight
    kb2.submit(3, 3, 30, t0); // Key 3 -> role 1 queued (expires t0+50ms); 3/3 bindings active!
    let _ = kb2.drain_outcomes();
    kb2.submit(4, 2, 40, t0 + Duration::from_millis(60)); // Key 2 -> targets role 0!
    let kb2_out = kb2.drain_outcomes();
    assert!(
        kb2_out.iter().any(|o| matches!(
            o,
            KeyedOutcome::ReturnedQueued {
                payload: 30,
                reason: KeyedQueuedReturnReason::DwellExceeded,
                ..
            }
        )) && kb2_out.iter().any(|o| matches!(
            o,
            KeyedOutcome::Accepted { submission, .. } if *submission == SubmissionId::new(4)
        )),
        "KeyedPool cross-role Submit must pre-sweep expired Role 1 job so EvictIdleLru can evict Key 3 and admit Key 2 on Role 0!"
    );
}

#[test]
fn loop2_reattack_fifo_pool_cancel_rearm_exact_deadlines() {
    let dwell = QueueDwell::new(Duration::from_millis(50)).unwrap();
    let t0 = Instant::now();
    // --- Attack C: FifoPool Cancel followed by DwellElapsed re-arming for remaining queued items ---
    let (mut fc, mut fcs) = fifo_start!(
        u64,
        u64,
        1,
        5,
        Some(dwell),
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(2, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0
    );
    fifo_submit!(fc, fcs, 1, 100, Admission::at(t0)); // stuck worker
    fifo_submit!(fc, fcs, 2, 200, Admission::at(t0)); // deadline t0+50ms
    fifo_submit!(
        fc,
        fcs,
        3,
        300,
        Admission::at(t0 + Duration::from_millis(10))
    ); // deadline t0+60ms
    fifo_submit!(
        fc,
        fcs,
        4,
        400,
        Admission::at(t0 + Duration::from_millis(20))
    ); // deadline t0+70ms
    let mut jids = fcs
        .drain_outcomes()
        .into_iter()
        .map(|o| o.into_accepted().ok().expect("accepted").1);
    let _j1 = jids.next().unwrap();
    let j2 = jids.next().unwrap();
    let _j3 = jids.next().unwrap();
    let _j4 = jids.next().unwrap();

    // Cancel earliest job j2 at wall-clock t0+40ms
    fifo_fire_due_timers!(fc, fcs, t0 + Duration::from_millis(40));
    assert!(fcs.drain_outcomes().is_empty());
    fifo_cancel!(fc, fcs, j2.clone());
    assert_eq!(
        fcs.drain_cancel_replies(),
        vec![FifoCancelReply::Removed { job: j2 }]
    );
    let cancel_out = fcs.drain_outcomes();
    assert_eq!(cancel_out.len(), 1);
    let cancel_reason = cancel_out
        .into_iter()
        .next()
        .unwrap()
        .into_returned_queued()
        .ok()
        .expect("cancelled")
        .2;
    assert_eq!(cancel_reason, QueuedReturnReason::Cancelled);

    // At t0+50ms (original j2 timer fires!) and t0+59ms -> NEITHER j3 nor j4 expires early!
    fifo_fire_due_timers!(fc, fcs, t0 + Duration::from_millis(50));
    assert!(
        fcs.drain_outcomes().is_empty(),
        "j3 (deadline t0+60ms) must NOT expire at t0+50ms!"
    );
    fifo_fire_due_timers!(fc, fcs, t0 + Duration::from_millis(59));
    assert!(
        fcs.drain_outcomes().is_empty(),
        "j3 (deadline t0+60ms) must NOT expire at t0+59ms!"
    );

    // At t0+60ms -> EXACTLY j3 expires!
    fifo_fire_due_timers!(fc, fcs, t0 + Duration::from_millis(60));
    let out_60 = fcs.drain_outcomes();
    assert_eq!(
        out_60.len(),
        1,
        "j3 must expire at exact deadline t0+60ms after j2 cancel!"
    );
    let out_60_payload = out_60
        .into_iter()
        .next()
        .unwrap()
        .into_returned_queued()
        .ok()
        .expect("j3 dwell")
        .1;
    assert_eq!(out_60_payload, 300);

    // At t0+70ms -> EXACTLY j4 expires!
    fifo_fire_due_timers!(fc, fcs, t0 + Duration::from_millis(70));
    let out_70 = fcs.drain_outcomes();
    assert_eq!(out_70.len(), 1, "j4 must expire at exact deadline t0+70ms!");
    let out_70_payload = out_70
        .into_iter()
        .next()
        .unwrap()
        .into_returned_queued()
        .ok()
        .expect("j4 dwell")
        .1;
    assert_eq!(out_70_payload, 400);
}

#[test]
fn loop2_reattack_pool_rejected_dwell_schedule_and_rearm_zero_double_return() {
    let dwell = QueueDwell::new(Duration::from_millis(50)).unwrap();
    let t0 = Instant::now();
    // --- Attack D: DwellClock rejected ScheduleAfter on BOTH FifoPool & KeyedPool ---
    // (1) Initial dwell schedule rejected in FifoPool -> returns DwellExceeded WITHOUT double-return on complete/shutdown!
    let (mut fr, mut frs) = fifo_start!(
        u64,
        u64,
        1,
        4,
        Some(dwell),
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(2, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0
    );
    fifo_submit!(fr, frs, 1, 10, Admission::at(t0));
    let _ = frs.drain_outcomes();
    frs.reject_next_schedule = true;
    fifo_submit!(fr, frs, 2, 20, Admission::at(t0 + Duration::from_millis(1)));
    let fr_out = frs.drain_outcomes();
    let fr_dwell_20 = fr_out
        .into_iter()
        .filter(|o| o.kind() == FifoOutcomeKind::ReturnedQueued)
        .count();
    assert_eq!(
        fr_dwell_20, 1,
        "rejected dwell schedule in FifoPool must cleanly return Job 2 as DwellExceeded!"
    );
    assert_eq!(frs.last_step, Step::Continue);
    // Complete Job 1 -> Job 2 must NOT be assigned AND must NOT be double-returned!
    assert_eq!(
        fifo_complete_first!(fr, frs, |x| x, t0 + Duration::from_millis(10)),
        Some(10)
    );
    let after_comp = frs.drain_outcomes();
    assert_eq!(after_comp.len(), 1);
    assert_eq!(after_comp[0].kind(), FifoOutcomeKind::Completed);
    assert!(
        frs.in_flight.is_empty(),
        "returned Job 2 must NOT be assigned to worker!"
    );
    // Pool remains healthy: subsequent Job 3 runs & queues normally!
    fifo_submit!(
        fr,
        frs,
        3,
        30,
        Admission::at(t0 + Duration::from_millis(11))
    );
    fifo_submit!(
        fr,
        frs,
        4,
        40,
        Admission::at(t0 + Duration::from_millis(11))
    );
    let _ = frs.drain_outcomes();
    assert_eq!(
        frs.timers.len(),
        1,
        "subsequent accepted dwell timer works normally after prior rejection"
    );
    fifo_shutdown!(fr, frs);
    let shut_out = frs.drain_outcomes();
    // Only Job 3 (assigned) and Job 4 (queued) return on shutdown — ZERO double-return of Job 2!
    assert_eq!(shut_out.len(), 2);

    // (2) Re-arm dwell schedule rejected in KeyedPool after Job 2 expires -> Job 3 cleanly returned, ZERO double-return!
    let mut kr = KeyedPoolHarness::<u16, u64, u64, RetryOnInterruption>::start(
        1,
        select_always_0,
        4,
        BindingCapacity::new(4).unwrap(),
        Some(dwell),
        RetryOnInterruption,
        PoolRecovery::permanent(
            SimWorkerSource,
            RecoveryPolicy {
                limit: RestartLimit::new(2, Duration::from_secs(60)),
                delay: RestartRelease::immediate(),
                failure: PoolFailureReaction::RetireRole,
            },
        ),
        t0,
    );
    let kr_w = *kr.worker_creation_by_addr.keys().next().unwrap();
    kr.submit(1, 1, 10, t0); // occupies worker
    kr.submit(2, 1, 20, t0); // deadline t0+50ms (initial dwell schedule ACCEPTED)
    kr.submit(3, 1, 30, t0 + Duration::from_millis(10)); // deadline t0+60ms
    let _ = kr.drain_outcomes();

    // When Job 2's timer fires at t0+50ms, KeyedPool expires Job 2 and re-arms for Job 3;
    // REJECT the re-arm ScheduleAfter! Job 3 must return DwellExceeded cleanly without stranding or double-returning!
    kr.reject_next_schedule = true;
    kr.fire_due_timers(t0 + Duration::from_millis(50));
    let rearm_out = kr.drain_outcomes();
    let returned_payloads: BTreeSet<u64> = rearm_out
        .iter()
        .filter_map(|o| match o {
            KeyedOutcome::ReturnedQueued {
                payload,
                reason: KeyedQueuedReturnReason::DwellExceeded,
                ..
            } => Some(*payload),
            _ => None,
        })
        .collect();
    assert_eq!(
        returned_payloads,
        BTreeSet::from([20u64, 30u64]),
        "rejected re-arm dwell schedule must return Job 3 as DwellExceeded cleanly alongside expired Job 2!"
    );
    assert!(kr.complete_worker(kr_w, |x| x, t0 + Duration::from_millis(55)));
    let after_kr_comp = kr.drain_outcomes();
    assert_eq!(after_kr_comp.len(), 1);
    assert!(matches!(
        after_kr_comp[0],
        KeyedOutcome::Completed {
            worker_result: 10,
            ..
        }
    ));
    assert!(
        kr.in_flight.is_empty(),
        "neither Job 2 nor Job 3 may be assigned or double-returned!"
    );
}

#[test]
fn loop2_reattack_rate_limiter_partial_burst_and_interleaved_throttles() {
    let target = logical_recipient::<u64>(860);
    let reply = logical_recipient::<RateLimiterOutcome<u64>>(861);
    let t0 = Instant::now();

    // 1. Exact k * replenish eviction boundary for every k in 1..=5 (burst = 5, replenish = 10ms, max_partitions = 1)
    let policy1 = RatePolicy::new(NonZeroU32::new(5).unwrap(), Duration::from_millis(10))
        .unwrap()
        .with_max_partitions(NonZeroUsize::new(1).unwrap());

    for k in 1u32..=5 {
        let mut rl: Active<TestRateLimiter> =
            RateLimiter::new(policy1).initialize().unwrap().behavior;
        let t_start = t0 + Duration::from_secs(u64::from(k));
        for i in 0..k {
            let act = rl
                .receive(
                    SimAddr(1),
                    RateLimiterMessage::Acquire {
                        partition: 1,
                        at: t_start,
                        value: u64::from(i),
                        to: target,
                        reply_to: reply,
                    },
                )
                .unwrap();
            assert_eq!(act.sends.outcomes[0].message, RateLimiterOutcome::Admitted);
        }
        let exact_replenish = Duration::from_millis(u64::from(k) * 10);

        // If k >= 2, at 1 * replenish (10ms) P1 is STILL replenishing -> P2 must be PartitionsExhausted!
        if k >= 2 {
            let early = rl
                .receive(
                    SimAddr(1),
                    RateLimiterMessage::Acquire {
                        partition: 2,
                        at: t_start + Duration::from_millis(10),
                        value: 901,
                        to: target,
                        reply_to: reply,
                    },
                )
                .unwrap();
            assert_eq!(
                early.sends.outcomes[0].message,
                RateLimiterOutcome::PartitionsExhausted { value: 901 },
                "k={k} permits consumed: P1 must NOT be evicted early at 1*replenish!"
            );
        }

        // At exact k*replenish - 1ns -> STILL PartitionsExhausted!
        let one_ns_short = rl
            .receive(
                SimAddr(1),
                RateLimiterMessage::Acquire {
                    partition: 2,
                    at: t_start + exact_replenish - Duration::from_nanos(1),
                    value: 902,
                    to: target,
                    reply_to: reply,
                },
            )
            .unwrap();
        assert_eq!(
            one_ns_short.sends.outcomes[0].message,
            RateLimiterOutcome::PartitionsExhausted { value: 902 },
            "k={k} permits consumed: P1 still replenishing at k*replenish - 1ns!"
        );

        // At EXACT k*replenish (NOT burst*replenish!) -> P2 MUST be Admitted!
        let exact = rl
            .receive(
                SimAddr(1),
                RateLimiterMessage::Acquire {
                    partition: 2,
                    at: t_start + exact_replenish,
                    value: 903,
                    to: target,
                    reply_to: reply,
                },
            )
            .unwrap();
        assert_eq!(
            exact.sends.outcomes[0].message,
            RateLimiterOutcome::Admitted,
            "k={k} permits consumed: P1 is 100% replenished at exact k*replenish={exact_replenish:?}!"
        );
    }

    // 2. Interleaved throttled probes at multiple offsets NEVER extend eviction lock!
    let mut rl_th: Active<TestRateLimiter> =
        RateLimiter::new(policy1).initialize().unwrap().behavior;
    for i in 0u64..5 {
        let a = rl_th
            .receive(
                SimAddr(1),
                RateLimiterMessage::Acquire {
                    partition: 1,
                    at: t0,
                    value: i,
                    to: target,
                    reply_to: reply,
                },
            )
            .unwrap();
        assert_eq!(a.sends.outcomes[0].message, RateLimiterOutcome::Admitted);
    }
    // P1 TAT = t0 + 50ms, allow_at = t0 + 10ms. Send 3 throttled probes at +1ms, +5ms, +9ms!
    for ms in [1u64, 5, 9] {
        let th = rl_th
            .receive(
                SimAddr(1),
                RateLimiterMessage::Acquire {
                    partition: 1,
                    at: t0 + Duration::from_millis(ms),
                    value: 100 + ms,
                    to: target,
                    reply_to: reply,
                },
            )
            .unwrap();
        assert_eq!(
            th.sends.outcomes[0].message,
            RateLimiterOutcome::Throttled {
                value: 100 + ms,
                retry_after: Duration::from_millis(10 - ms),
            }
        );
    }
    // At t0 + 50ms - 1ns -> P2 still exhausted; at exact t0 + 50ms -> P2 Admitted!
    let before = rl_th
        .receive(
            SimAddr(1),
            RateLimiterMessage::Acquire {
                partition: 2,
                at: t0 + Duration::from_millis(50) - Duration::from_nanos(1),
                value: 201,
                to: target,
                reply_to: reply,
            },
        )
        .unwrap();
    assert_eq!(
        before.sends.outcomes[0].message,
        RateLimiterOutcome::PartitionsExhausted { value: 201 }
    );
    let exact = rl_th
        .receive(
            SimAddr(1),
            RateLimiterMessage::Acquire {
                partition: 2,
                at: t0 + Duration::from_millis(50),
                value: 202,
                to: target,
                reply_to: reply,
            },
        )
        .unwrap();
    assert_eq!(
        exact.sends.outcomes[0].message,
        RateLimiterOutcome::Admitted
    );

    // 3. Selective eviction under max_partitions = 2:
    //    P1 consumes 1 (TAT = +10ms), P2 consumes 4 (TAT = +40ms).
    //    At +10ms, P3 arrives -> ONLY P1 is evicted; P2 keeps exact remaining burst debt (2 permits left, 3rd throttled 10ms)!
    let policy2 = RatePolicy::new(NonZeroU32::new(5).unwrap(), Duration::from_millis(10))
        .unwrap()
        .with_max_partitions(NonZeroUsize::new(2).unwrap());
    let mut rl2: Active<TestRateLimiter> = RateLimiter::new(policy2).initialize().unwrap().behavior;
    let p1_a = rl2
        .receive(
            SimAddr(1),
            RateLimiterMessage::Acquire {
                partition: 1,
                at: t0,
                value: 1,
                to: target,
                reply_to: reply,
            },
        )
        .unwrap();
    assert_eq!(p1_a.sends.outcomes[0].message, RateLimiterOutcome::Admitted);
    for i in 0u64..4 {
        let p2_a = rl2
            .receive(
                SimAddr(1),
                RateLimiterMessage::Acquire {
                    partition: 2,
                    at: t0,
                    value: 10 + i,
                    to: target,
                    reply_to: reply,
                },
            )
            .unwrap();
        assert_eq!(p2_a.sends.outcomes[0].message, RateLimiterOutcome::Admitted);
    }
    let p3_a = rl2
        .receive(
            SimAddr(1),
            RateLimiterMessage::Acquire {
                partition: 3,
                at: t0 + Duration::from_millis(10),
                value: 30,
                to: target,
                reply_to: reply,
            },
        )
        .unwrap();
    assert_eq!(p3_a.sends.outcomes[0].message, RateLimiterOutcome::Admitted);
    assert_eq!(rl2.definition().partitions(), 2);

    // Verify P2 was NOT evicted: at t0 + 10ms with TAT = t0 + 40ms, allow_at = t0 + 40 - 40 = t0:
    // 1st permit -> TAT = t0 + 50ms (allow_at = +10ms)
    // 2nd permit -> TAT = t0 + 60ms (allow_at = +20ms)
    // 3rd permit at t0 + 10ms -> THROTTLED with retry_after == 10ms!
    for i in 0u64..2 {
        let p2_more = rl2
            .receive(
                SimAddr(1),
                RateLimiterMessage::Acquire {
                    partition: 2,
                    at: t0 + Duration::from_millis(10),
                    value: 40 + i,
                    to: target,
                    reply_to: reply,
                },
            )
            .unwrap();
        assert_eq!(
            p2_more.sends.outcomes[0].message,
            RateLimiterOutcome::Admitted
        );
    }
    let p2_throttled = rl2
        .receive(
            SimAddr(1),
            RateLimiterMessage::Acquire {
                partition: 2,
                at: t0 + Duration::from_millis(10),
                value: 42,
                to: target,
                reply_to: reply,
            },
        )
        .unwrap();
    assert_eq!(
        p2_throttled.sends.outcomes[0].message,
        RateLimiterOutcome::Throttled {
            value: 42,
            retry_after: Duration::from_millis(10),
        }
    );
}
