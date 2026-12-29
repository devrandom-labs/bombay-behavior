//! Bounded keyed publication with non-waiting fan-out.

use core::convert::Infallible;
use core::hash::Hash;
use core::marker::PhantomData;
use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::collections::HashMap;

use behavior::{
    ActionItemResult, Actions, Behavior, BehaviorActed, BehaviorBase, EndpointAddress,
    EstablishedRecipient, EventIngress, InjectEvent, InterpreterRequests, ItemSettlement, Never,
    NoBirths, Offer, OfferRejection, Offers, OffersSettled, Protocol, Recipient, RecipientAddress,
    RecoverEvent, ReplyRoute, SendEffects, SettledItem, SourceActions, User, UserEvent,
};
use foldhash::fast::RandomState;
use hashlink::LinkedHashMap;
use hashlink::linked_hash_map::Entry;

use crate::DeliveryRoute;
use crate::composition::{LifecycleRoute, publish};
use crate::protocol::{
    CancelObservation, EstablishedObservation, ObservationAuthority, ObservationId,
    ObserveEstablished, ObservePeer, PeerStopped, UnwatchPeer,
};

/// What a subscriber receives.
///
/// `ordinal` is the position of this value among the publications *offered* to
/// this subscription, starting at one. A gap proves that the subscriber missed
/// publications.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Publication<K, P> {
    /// Topic the value was published to.
    pub topic: K,
    /// Position among the publications offered to this subscription.
    pub ordinal: NonZeroU64,
    /// Published value.
    pub value: P,
}

/// Reaction to a subscriber whose mailbox refuses an offer as full.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlowSubscriber {
    /// The subscriber misses the publication and stays subscribed.
    Skip,
    /// The subscriber is removed from a topic after this many consecutive full
    /// refusals on that topic. Its other topics are unaffected.
    EvictAfter(NonZeroU32),
}

/// Memory and patience bounds of one hub.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PubSubLimits {
    /// Most live topics; a subscription that would create one more is refused.
    pub topics: NonZeroUsize,
    /// Most subscribers on one topic.
    pub subscribers_per_topic: NonZeroUsize,
    /// Reaction to a full subscriber.
    pub slow_subscriber: SlowSubscriber,
}

impl PubSubLimits {
    const STANDARD_TOPICS: NonZeroUsize = NonZeroUsize::new(1_024).unwrap();
    const STANDARD_SUBSCRIBERS: NonZeroUsize = NonZeroUsize::new(1_024).unwrap();
    const STANDARD_REFUSALS: NonZeroU32 = NonZeroU32::new(8).unwrap();

    /// 1,024 topics, 1,024 subscribers per topic, eviction after 8 consecutive
    /// full refusals.
    ///
    /// These are engineering defaults without an external source.
    #[must_use]
    pub const fn standard() -> Self {
        Self {
            topics: Self::STANDARD_TOPICS,
            subscribers_per_topic: Self::STANDARD_SUBSCRIBERS,
            slow_subscriber: SlowSubscriber::EvictAfter(Self::STANDARD_REFUSALS),
        }
    }
}

impl Default for PubSubLimits {
    fn default() -> Self {
        Self::standard()
    }
}

/// Identifies one accepted [`PubSubMessage::Publish`] on one hub.
///
/// Ids are issued by a checked counter and never reused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PublicationId(NonZeroU64);

impl PublicationId {
    /// Return the numeric correlation for logs and tests.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0.get()
    }
}

/// Correlates one [`Offers`] effect with its publication.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OfferedPublication<K> {
    /// Topic the publication was accepted on.
    pub topic: K,
    /// The accepted publication.
    pub publication: PublicationId,
}

/// Where one command's outcome goes.
///
/// `settle` consumes the sink and the trait requires no `Clone`, so an affine
/// sink answers at most once. `settle` performs nothing: it returns the effect
/// that delivers the answer.
///
/// ```
/// fn answer<Sink: behavior_actors::ReplySink<u8>>(sink: Sink) -> Sink::Sends {
///     sink.settle(1)
/// }
/// ```
///
/// ```compile_fail,E0382
/// fn answer_twice<Sink: behavior_actors::ReplySink<u8>>(sink: Sink) {
///     drop(sink.settle(1));
///     drop(sink.settle(2));
/// }
/// ```
pub trait ReplySink<Outcome>: Sized {
    /// The concrete effect that delivers the answer.
    type Sends: SendEffects;

    /// Consume the sink into the delivery of its one answer.
    fn settle(self, outcome: Outcome) -> Self::Sends;
}

impl<P: Protocol> ReplySink<P::Msg> for Recipient<P> {
    type Sends = <Self as DeliveryRoute>::Sends;

    fn settle(self, outcome: P::Msg) -> Self::Sends {
        self.deliver(outcome)
    }
}

impl<P: Protocol<Addr: EndpointAddress>> ReplySink<P::Msg> for EstablishedRecipient<P> {
    type Sends = <Self as DeliveryRoute>::Sends;

    fn settle(self, outcome: P::Msg) -> Self::Sends {
        self.deliver(outcome)
    }
}

impl<P: Protocol<Addr: EndpointAddress>> ReplySink<P::Msg> for ReplyRoute<P> {
    type Sends = <Self as DeliveryRoute>::Sends;

    fn settle(self, outcome: P::Msg) -> Self::Sends {
        self.deliver(outcome)
    }
}

/// Commands accepted by [`PubSub`].
pub enum PubSubMessage<K, P, Sub: Protocol<Addr: EndpointAddress>, Sink> {
    /// Add one subscriber to a topic, creating the topic if needed.
    Subscribe {
        /// Topic key.
        topic: K,
        /// Logical or exact subscriber capability.
        subscriber: ReplyRoute<Sub>,
        /// Receives the one outcome.
        reply_to: Sink,
    },
    /// Remove one subscriber from a topic.
    Unsubscribe {
        /// Topic key.
        topic: K,
        /// Address of the subscribed route.
        subscriber: Sub::Addr,
        /// Receives the one outcome.
        reply_to: Sink,
    },
    /// Offer a clone of one value to every subscriber of a topic.
    Publish {
        /// Topic key.
        topic: K,
        /// Value to offer.
        value: P,
        /// Receives the one outcome.
        reply_to: Sink,
    },
}

/// The one outcome of each command. None of them is a behavior error.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum PubSubOutcome<K, P> {
    /// The subscriber joined the topic.
    Subscribed {
        /// Topic key.
        topic: K,
    },
    /// The subscriber was already present; its stored route is unchanged.
    AlreadySubscribed {
        /// Topic key.
        topic: K,
    },
    /// A limit is reached. The submitted route is dropped.
    SubscriptionRefused {
        /// Topic key.
        topic: K,
        /// The limit that was reached.
        limit: PubSubLimit,
    },
    /// The subscriber left the topic.
    Unsubscribed {
        /// Topic key.
        topic: K,
    },
    /// Unknown topic or absent member. The two are indistinguishable because
    /// a topic without subscribers does not exist.
    NotSubscribed {
        /// Topic key.
        topic: K,
    },
    /// The value was offered to this many subscribers. "Offered" is not
    /// "received".
    Offered {
        /// Topic key.
        topic: K,
        /// The id the lifecycle lane uses for the same publication.
        publication: PublicationId,
        /// Subscribers at publication.
        subscribers: NonZeroUsize,
    },
    /// The topic has no subscriber; the value is returned.
    NoSubscribers {
        /// Topic key.
        topic: K,
        /// The value that was offered to nobody.
        value: P,
    },
    /// Every publication id has been issued; the value is returned.
    PublicationsExhausted {
        /// Topic key.
        topic: K,
        /// The value that was offered to nobody.
        value: P,
    },
}

/// The bound that refused a subscription.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PubSubLimit {
    /// [`PubSubLimits::topics`].
    Topics,
    /// [`PubSubLimits::subscribers_per_topic`].
    SubscribersPerTopic,
    /// The hub has issued every [`ObservationId`].
    Observations,
}

/// Removal of a subscriber that did not ask to leave.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PubSubLifecycle<K, A> {
    /// Removed from `topic` after [`SlowSubscriber::EvictAfter`] consecutive
    /// full refusals.
    Evicted {
        /// Topic the subscriber was removed from.
        topic: K,
        /// Address of the removed subscriber.
        subscriber: A,
        /// The publication whose refusal reached the limit.
        publication: PublicationId,
        /// The configured limit.
        consecutive_refusals: NonZeroU32,
    },
    /// Removed because its recipient is gone.
    ///
    /// A stop removes the topics joined through the stopped route; another
    /// route at the same address keeps its own. A refused offer names only an
    /// address and removes every topic joined there.
    Pruned {
        /// Address of the removed subscriber.
        subscriber: A,
        /// How the hub learned that the recipient is gone.
        reason: PruneReason,
    },
}

/// How the hub learned that a subscriber is gone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PruneReason {
    /// Its observation reported a stop.
    PeerStopped,
    /// An offer found its admission closed.
    ClosedRecipient,
    /// An offer found no actor at its logical address.
    UnknownAddress,
}

type HubOffers<K, Sub> = Offers<Sub, OfferedPublication<K>>;

/// Complete result of one publication's offers.
type SettledPublication<K, Sub> = SettledItem<
    HubOffers<K, Sub>,
    ItemSettlement<HubOffers<K, Sub>, OffersSettled<Sub, OfferedPublication<K>>, Never, Never>,
>;

/// Every typed input accepted by [`PubSub`].
pub enum PubSubEvent<K, P, Sub: Protocol<Addr: EndpointAddress>, Sink> {
    /// One command.
    Command(User<Sub::Addr, PubSubMessage<K, P, Sub, Sink>>),
    /// A logical subscriber stopped.
    PeerStopped(PeerStopped<Sub::Addr>),
    /// Progress of an exact subscriber's observation.
    Observation(EstablishedObservation<Sub>),
    /// The offers of one publication settled.
    OffersSettled(SettledPublication<K, Sub>),
}

impl<K, P, Sub: Protocol<Addr: EndpointAddress>, Sink> UserEvent for PubSubEvent<K, P, Sub, Sink> {
    type Addr = Sub::Addr;
    type Message = PubSubMessage<K, P, Sub, Sink>;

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

macro_rules! observed_subscriber_input {
    ($input:ty, $variant:ident) => {
        impl<K, P, Sub: Protocol<Addr: EndpointAddress>, Sink> InjectEvent<$input, behavior::Here>
            for PubSubEvent<K, P, Sub, Sink>
        {
            fn inject_at(input: $input) -> Self {
                Self::$variant(input)
            }
        }

        impl<K, P, Sub: Protocol<Addr: EndpointAddress>, Sink> RecoverEvent<$input, behavior::Here>
            for PubSubEvent<K, P, Sub, Sink>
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

observed_subscriber_input!(PeerStopped<Sub::Addr>, PeerStopped);
observed_subscriber_input!(EstablishedObservation<Sub>, Observation);

impl<K, P, Sub, Sink> EventIngress<HubOffers<K, Sub>, ActionItemResult<HubOffers<K, Sub>>>
    for PubSubEvent<K, P, Sub, Sink>
where
    K: Send,
    Sub: Protocol<Addr: EndpointAddress + Send, Msg: Send>,
    <Sub::Addr as RecipientAddress>::Established<Sub>: Send,
{
    fn ingress(input: ActionItemResult<HubOffers<K, Sub>>) -> Self {
        Self::OffersSettled(input)
    }
}

/// Hub effects in their declared interpretation order.
#[doc(hidden)]
#[derive(behavior_macros::Sends)]
pub struct PubSubSends<
    PeerObservations,
    SubscriberObservations,
    Publications,
    Outcomes,
    PeerReleases,
    SubscriberReleases,
    Lifecycle,
> {
    pub peer_observations: PeerObservations,
    pub subscriber_observations: SubscriberObservations,
    pub publications: Publications,
    pub outcomes: Outcomes,
    pub peer_releases: PeerReleases,
    pub subscriber_releases: SubscriberReleases,
    pub lifecycle: Lifecycle,
}

type HubSends<K, Sub, OutcomeSends, LifecycleSends> = PubSubSends<
    InterpreterRequests<ObservePeer<<Sub as Protocol>::Addr>>,
    InterpreterRequests<ObserveEstablished<Sub>>,
    SourceActions<HubOffers<K, Sub>>,
    OutcomeSends,
    InterpreterRequests<UnwatchPeer<<Sub as Protocol>::Addr>>,
    InterpreterRequests<CancelObservation<Sub>>,
    LifecycleSends,
>;

/// One subscriber on one topic.
struct Membership<Sub: Protocol<Addr: EndpointAddress>> {
    /// The hub's only stored copy of the route for this topic.
    route: ReplyRoute<Sub>,
    /// `None` once every ordinal is issued. That cannot precede the hub's last
    /// publication id, because each publication advances an ordinal once.
    next_ordinal: Option<NonZeroU64>,
    consecutive_refusals: u32,
    /// The first publication this membership can be offered. A settlement of an
    /// earlier one belongs to a membership that left.
    first_publication: Option<PublicationId>,
}

/// One recipient and the topics it joined.
///
/// An address can be reused, so a logical name and each exact endpoint there
/// are different peers with their own observations.
struct Peer<K, Sub: Protocol<Addr: EndpointAddress>> {
    route: ReplyRoute<Sub>,
    topics: Vec<K>,
    observation: PeerObservation<Sub>,
}

impl<K, Sub: Protocol<Addr: EndpointAddress>> Peer<K, Sub> {
    /// Whether `route`, given at this peer's address, reaches this peer.
    fn is_reached_by(&self, route: &ReplyRoute<Sub>) -> bool
    where
        <Sub::Addr as RecipientAddress>::Established<Sub>: PartialEq,
    {
        match (&self.route, route) {
            (ReplyRoute::Logical(_), ReplyRoute::Logical(_)) => true,
            (ReplyRoute::Established(known), ReplyRoute::Established(given)) => known == given,
            (ReplyRoute::Logical(_), ReplyRoute::Established(_))
            | (ReplyRoute::Established(_), ReplyRoute::Logical(_)) => false,
        }
    }

    fn is_observed_as(&self, observation: ObservationId) -> bool {
        match &self.observation {
            PeerObservation::Logical => false,
            PeerObservation::Requested(id) => *id == observation,
            PeerObservation::Observed(authority) => authority.relationship().id() == observation,
        }
    }
}

enum PeerObservation<Sub: Protocol> {
    /// Requested by address; ended by [`UnwatchPeer`].
    Logical,
    /// Requested by route; its authority has not arrived.
    Requested(ObservationId),
    /// Ended by [`CancelObservation`] with this authority.
    Observed(ObservationAuthority<Sub>),
}

type Members<Sub> = LinkedHashMap<<Sub as Protocol>::Addr, Membership<Sub>, RandomState>;

/// Bounded keyed publish/subscribe hub that never waits for a subscriber.
///
/// Every command has exactly one [`PubSubOutcome`] through its own
/// [`ReplySink`]; none stops the hub. A topic exists exactly while it has a
/// subscriber. Delivery follows subscription order.
///
/// Publishing offers one clone to each subscriber through a single
/// [`Offers`] effect. A subscriber whose mailbox is full at that instant misses
/// the publication: it is not queued and not retried, and the hub's turn is not
/// delayed. The miss shows as a gap in [`Publication::ordinal`], and after
/// [`SlowSubscriber::EvictAfter`] consecutive misses the subscriber is removed.
/// A subscriber that stops, closes, or was never installed is removed from
/// every topic.
///
/// Logical subscribers are observed by address, exact subscribers through their
/// own endpoint. An exact subscriber that reuses an address is a new subscriber:
/// a late stop of the logical name or of an earlier endpoint there does not
/// remove it. The hub drops a subscriber's routes with its memberships, so it
/// never keeps a departed subscriber's mailbox open.
///
/// The bounds, the eviction rule, and offering instead of delivering are Bombay
/// policy; keyed publication is a derived construction over ordinary sends.
pub struct PubSub<K, Sub: Protocol<Addr: EndpointAddress>, Sink, Lifecycle = Infallible> {
    limits: PubSubLimits,
    topics: LinkedHashMap<K, Members<Sub>, RandomState>,
    /// The peers at each subscribed address, so pruning costs only their topics.
    peers: HashMap<Sub::Addr, Vec<Peer<K, Sub>>, RandomState>,
    /// Exact observations carry no address; this names the peer of each.
    observations: HashMap<ObservationId, Sub::Addr, RandomState>,
    /// `None` once every id is issued.
    next_observation: Option<u64>,
    /// `None` once every id is issued.
    next_publication: Option<PublicationId>,
    lifecycle: Option<Lifecycle>,
    sink: PhantomData<fn() -> Sink>,
}

impl<K, P, Sub, Sink> PubSub<K, Sub, Sink>
where
    K: Clone + Eq + Hash,
    Sub: Protocol<Addr: EndpointAddress + Hash, Msg = Publication<K, P>>,
    Sink: ReplySink<PubSubOutcome<K, P>>,
{
    /// Construct a hub without topics.
    #[must_use]
    pub fn new(limits: PubSubLimits) -> Self {
        Self {
            limits,
            topics: LinkedHashMap::default(),
            peers: HashMap::default(),
            observations: HashMap::default(),
            next_observation: Some(0),
            next_publication: Some(PublicationId(NonZeroU64::MIN)),
            lifecycle: None,
            sink: PhantomData,
        }
    }

    /// Publish [`PubSubLifecycle`] messages through one typed route.
    ///
    /// Without this choice the hub has no lifecycle lane and sends nothing.
    #[must_use]
    pub fn publish_lifecycle<Route>(self, route: Route) -> PubSub<K, Sub, Sink, Route> {
        PubSub {
            limits: self.limits,
            topics: self.topics,
            peers: self.peers,
            observations: self.observations,
            next_observation: self.next_observation,
            next_publication: self.next_publication,
            lifecycle: Some(route),
            sink: PhantomData,
        }
    }
}

impl<K, Sub, Sink, Lifecycle> PubSub<K, Sub, Sink, Lifecycle>
where
    K: Eq + Hash,
    Sub: Protocol<Addr: EndpointAddress + Hash>,
{
    /// Live topics in introduction order.
    pub fn topics(&self) -> impl Iterator<Item = &K> {
        self.topics.keys()
    }

    /// Subscribers of one topic in subscription order.
    pub fn subscribers(&self, topic: &K) -> impl Iterator<Item = Sub::Addr> {
        self.topics
            .get(topic)
            .into_iter()
            .flat_map(|members| members.keys().copied())
    }
}

impl<K, P, Sub, Sink, Lifecycle> PubSub<K, Sub, Sink, Lifecycle>
where
    K: Clone + Eq + Hash,
    P: Clone,
    Sub: Protocol<Addr: EndpointAddress + Hash, Msg = Publication<K, P>>,
    <Sub::Addr as RecipientAddress>::Established<Sub>: PartialEq,
    Sink: ReplySink<PubSubOutcome<K, P>>,
    Lifecycle: LifecycleRoute<PubSubLifecycle<K, Sub::Addr>, Sub::Addr> + Clone,
{
    fn subscribe(
        &mut self,
        topic: K,
        subscriber: ReplyRoute<Sub>,
        sends: &mut HubSends<K, Sub, Sink::Sends, Lifecycle::Sends>,
    ) -> PubSubOutcome<K, P> {
        let address = subscriber.address();
        let occupancy = match self.topics.get(&topic) {
            Some(members) if members.contains_key(&address) => {
                return PubSubOutcome::AlreadySubscribed { topic };
            }
            Some(members) => (
                members.len(),
                self.limits.subscribers_per_topic,
                PubSubLimit::SubscribersPerTopic,
            ),
            None => (self.topics.len(), self.limits.topics, PubSubLimit::Topics),
        };
        let (occupied, most, limit) = occupancy;
        if occupied >= most.get() {
            return PubSubOutcome::SubscriptionRefused { topic, limit };
        }
        let known = self.peers.get_mut(&address).and_then(|peers| {
            peers
                .iter_mut()
                .find(|peer| peer.is_reached_by(&subscriber))
        });
        if let Some(peer) = known {
            peer.topics.push(topic.clone());
        } else {
            let observation = match &subscriber {
                ReplyRoute::Logical(_) => {
                    sends.peer_observations.send(ObservePeer::new(address));
                    PeerObservation::Logical
                }
                ReplyRoute::Established(recipient) => {
                    let Some(issued) = self.next_observation else {
                        return PubSubOutcome::SubscriptionRefused {
                            topic,
                            limit: PubSubLimit::Observations,
                        };
                    };
                    self.next_observation = issued.checked_add(1);
                    let id = ObservationId(issued);
                    self.observations.insert(id, address);
                    sends
                        .subscriber_observations
                        .send(ObserveEstablished::new(id, recipient.clone()));
                    PeerObservation::Requested(id)
                }
            };
            self.peers.entry(address).or_default().push(Peer {
                route: subscriber.clone(),
                topics: vec![topic.clone()],
                observation,
            });
        }
        // `Entry::or_insert_with` would move a live topic to the back.
        let members = match self.topics.entry(topic.clone()) {
            Entry::Occupied(live) => live.into_mut(),
            Entry::Vacant(absent) => absent.insert(LinkedHashMap::default()),
        };
        members.insert(
            address,
            Membership {
                route: subscriber,
                next_ordinal: Some(NonZeroU64::MIN),
                consecutive_refusals: 0,
                first_publication: self.next_publication,
            },
        );
        PubSubOutcome::Subscribed { topic }
    }

    fn publish(
        &mut self,
        topic: K,
        value: P,
        sends: &mut HubSends<K, Sub, Sink::Sends, Lifecycle::Sends>,
    ) -> PubSubOutcome<K, P> {
        let Some((members, subscribers)) = self.topics.get_mut(&topic).and_then(|members| {
            let subscribers = NonZeroUsize::new(members.len())?;
            Some((members, subscribers))
        }) else {
            return PubSubOutcome::NoSubscribers { topic, value };
        };
        let offers = self.next_publication.and_then(|publication| {
            let offers = members
                .values_mut()
                .map(|member| {
                    let ordinal = member.next_ordinal?;
                    member.next_ordinal = ordinal.checked_add(1);
                    Some(Offer {
                        to: member.route.clone(),
                        message: Publication {
                            topic: topic.clone(),
                            ordinal,
                            value: value.clone(),
                        },
                    })
                })
                .collect::<Option<Vec<_>>>()?;
            Some((publication, offers))
        });
        let Some((publication, offers)) = offers else {
            return PubSubOutcome::PublicationsExhausted { topic, value };
        };
        self.next_publication = publication.0.checked_add(1).map(PublicationId);
        sends.publications.send(Offers {
            tag: OfferedPublication {
                topic: topic.clone(),
                publication,
            },
            offers,
        });
        PubSubOutcome::Offered {
            topic,
            publication,
            subscribers,
        }
    }

    /// Remove one membership and end the peer's observation with its last one.
    fn leave(
        &mut self,
        topic: &K,
        subscriber: Sub::Addr,
        sends: &mut HubSends<K, Sub, Sink::Sends, Lifecycle::Sends>,
    ) -> Option<Membership<Sub>> {
        let membership = self.remove_member(topic, subscriber)?;
        let peer = self
            .peers
            .get_mut(&subscriber)?
            .iter_mut()
            .find(|peer| peer.topics.contains(topic))?;
        peer.topics.retain(|joined| joined != topic);
        if let Some(peer) = self.take_peer(subscriber, |peer| peer.topics.is_empty()) {
            self.end_observation(subscriber, peer.observation, sends);
        }
        Some(membership)
    }

    /// Take the one peer at an address that `selects` names.
    fn take_peer(
        &mut self,
        subscriber: Sub::Addr,
        selects: impl Fn(&Peer<K, Sub>) -> bool,
    ) -> Option<Peer<K, Sub>> {
        let peers = self.peers.get_mut(&subscriber)?;
        let position = peers.iter().position(selects)?;
        let peer = peers.swap_remove(position);
        if peers.is_empty() {
            self.peers.remove(&subscriber);
        }
        Some(peer)
    }

    /// Remove one row and the topic it leaves empty.
    fn remove_member(&mut self, topic: &K, subscriber: Sub::Addr) -> Option<Membership<Sub>> {
        let members = self.topics.get_mut(topic)?;
        let membership = members.remove(&subscriber)?;
        if members.is_empty() {
            self.topics.remove(topic);
        }
        Some(membership)
    }

    fn end_observation(
        &mut self,
        subscriber: Sub::Addr,
        observation: PeerObservation<Sub>,
        sends: &mut HubSends<K, Sub, Sink::Sends, Lifecycle::Sends>,
    ) {
        match observation {
            PeerObservation::Logical => sends.peer_releases.send(UnwatchPeer::new(subscriber)),
            // Its authority cancels the observation if it still arrives.
            PeerObservation::Requested(id) => {
                self.observations.remove(&id);
            }
            PeerObservation::Observed(authority) => {
                self.observations.remove(&authority.relationship().id());
                sends
                    .subscriber_releases
                    .send(CancelObservation::new(authority));
            }
        }
    }

    /// Remove taken peers from their topics. The caller owns their observations.
    fn prune(
        &mut self,
        subscriber: Sub::Addr,
        peers: &[Peer<K, Sub>],
        reason: PruneReason,
        sends: &mut HubSends<K, Sub, Sink::Sends, Lifecycle::Sends>,
    ) {
        for topic in peers.iter().flat_map(|peer| &peer.topics) {
            drop(self.remove_member(topic, subscriber));
        }
        publish(
            self.lifecycle.as_ref(),
            || PubSubLifecycle::Pruned { subscriber, reason },
            &mut sends.lifecycle,
        );
    }

    fn accept_refusal(
        &mut self,
        tag: &OfferedPublication<K>,
        subscriber: Sub::Addr,
        refusal: OfferRejection,
        sends: &mut HubSends<K, Sub, Sink::Sends, Lifecycle::Sends>,
    ) {
        let reason = match refusal {
            OfferRejection::ClosedRecipient => PruneReason::ClosedRecipient,
            OfferRejection::UnknownAddress => PruneReason::UnknownAddress,
            OfferRejection::RecipientFull => {
                let SlowSubscriber::EvictAfter(limit) = self.limits.slow_subscriber else {
                    return;
                };
                let Some(member) = self
                    .topics
                    .get_mut(&tag.topic)
                    .and_then(|members| members.get_mut(&subscriber))
                else {
                    return;
                };
                match NonZeroU32::MIN.checked_add(member.consecutive_refusals) {
                    Some(refusals) if refusals < limit => {
                        member.consecutive_refusals = refusals.get();
                    }
                    Some(_) | None => {
                        drop(self.leave(&tag.topic, subscriber, sends));
                        publish(
                            self.lifecycle.as_ref(),
                            || PubSubLifecycle::Evicted {
                                topic: tag.topic.clone(),
                                subscriber,
                                publication: tag.publication,
                                consecutive_refusals: limit,
                            },
                            &mut sends.lifecycle,
                        );
                    }
                }
                return;
            }
        };
        if let Some(peers) = self.peers.remove(&subscriber) {
            self.prune(subscriber, &peers, reason, sends);
            for peer in peers {
                self.end_observation(subscriber, peer.observation, sends);
            }
        }
    }

    fn accept_settlement(
        &mut self,
        settled: OffersSettled<Sub, OfferedPublication<K>>,
        sends: &mut HubSends<K, Sub, Sink::Sends, Lifecycle::Sends>,
    ) {
        let OffersSettled { tag, outcomes } = settled;
        for outcome in outcomes {
            let Some(member) = self
                .topics
                .get_mut(&tag.topic)
                .and_then(|members| members.get_mut(&outcome.to))
                .filter(|member| {
                    member
                        .first_publication
                        .is_some_and(|first| first <= tag.publication)
                })
            else {
                continue;
            };
            match outcome.result {
                Ok(()) => member.consecutive_refusals = 0,
                Err(refusal) => self.accept_refusal(&tag, outcome.to, refusal, sends),
            }
        }
    }

    fn accept_observation(
        &mut self,
        observation: EstablishedObservation<Sub>,
        sends: &mut HubSends<K, Sub, Sink::Sends, Lifecycle::Sends>,
    ) {
        match observation {
            EstablishedObservation::Started { authority } => {
                let id = authority.relationship().id();
                let peer = self
                    .observations
                    .get(&id)
                    .and_then(|subscriber| self.peers.get_mut(subscriber))
                    .and_then(|peers| peers.iter_mut().find(|peer| peer.is_observed_as(id)));
                match peer {
                    Some(peer) => peer.observation = PeerObservation::Observed(authority),
                    // The peer left while its observation was being requested.
                    None => sends
                        .subscriber_releases
                        .send(CancelObservation::new(authority)),
                }
            }
            EstablishedObservation::Stopped { relationship, .. } => {
                let id = relationship.id();
                if let Some(subscriber) = self.observations.remove(&id)
                    && let Some(peer) = self.take_peer(subscriber, |peer| peer.is_observed_as(id))
                {
                    self.prune(subscriber, &[peer], PruneReason::PeerStopped, sends);
                }
            }
            // The row left with the membership that ended the observation.
            EstablishedObservation::Cancelled { .. }
            | EstablishedObservation::CancelRejected { .. }
            // The peer stays subscribed without an observation; a closed
            // mailbox still prunes it at the next offer.
            | EstablishedObservation::ObserveRejected { .. } => {}
        }
    }

    /// Only a logical peer is observed by address, so only that peer stopped.
    fn accept_peer_stop(
        &mut self,
        subscriber: Sub::Addr,
        sends: &mut HubSends<K, Sub, Sink::Sends, Lifecycle::Sends>,
    ) {
        let stopped = self.take_peer(subscriber, |peer| {
            matches!(peer.observation, PeerObservation::Logical)
        });
        if let Some(peer) = stopped {
            self.prune(subscriber, &[peer], PruneReason::PeerStopped, sends);
        }
    }
}

impl<K, Sub, Sink, Lifecycle> BehaviorBase for PubSub<K, Sub, Sink, Lifecycle>
where
    Sub: Protocol<Addr: EndpointAddress>,
{
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<K, P, Sub, Sink, Lifecycle> Protocol for PubSub<K, Sub, Sink, Lifecycle>
where
    Sub: Protocol<Addr: EndpointAddress, Msg = Publication<K, P>>,
{
    type Addr = Sub::Addr;
    type Msg = PubSubMessage<K, P, Sub, Sink>;
}

impl<K, P, Sub, Sink, Lifecycle> Behavior for PubSub<K, Sub, Sink, Lifecycle>
where
    K: Clone + Eq + Hash + Send,
    P: Clone,
    Sub: Protocol<Addr: EndpointAddress + Hash + Send, Msg = Publication<K, P>>,
    Sub::Msg: Send,
    <Sub::Addr as RecipientAddress>::Established<Sub>: PartialEq + Send,
    Sink: ReplySink<PubSubOutcome<K, P>>,
    Sink::Sends: behavior::SendsFor<PubSubEvent<K, P, Sub, Sink>>,
    Lifecycle: LifecycleRoute<PubSubLifecycle<K, Sub::Addr>, Sub::Addr> + Clone,
    Lifecycle::Sends: behavior::SendsFor<PubSubEvent<K, P, Sub, Sink>>,
{
    type Protocol = Self;
    type Event = PubSubEvent<K, P, Sub, Sink>;
    type Sends = HubSends<K, Sub, Sink::Sends, Lifecycle::Sends>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: behavior::ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let mut sends = Self::Sends::empty();
        match event {
            PubSubEvent::Command(command) => {
                let (outcome, reply_to) = match command.message {
                    PubSubMessage::Subscribe {
                        topic,
                        subscriber,
                        reply_to,
                    } => (self.subscribe(topic, subscriber, &mut sends), reply_to),
                    PubSubMessage::Unsubscribe {
                        topic,
                        subscriber,
                        reply_to,
                    } => {
                        let outcome = match self.leave(&topic, subscriber, &mut sends) {
                            Some(_) => PubSubOutcome::Unsubscribed { topic },
                            None => PubSubOutcome::NotSubscribed { topic },
                        };
                        (outcome, reply_to)
                    }
                    PubSubMessage::Publish {
                        topic,
                        value,
                        reply_to,
                    } => (self.publish(topic, value, &mut sends), reply_to),
                };
                sends.outcomes.append(reply_to.settle(outcome));
            }
            PubSubEvent::PeerStopped(stopped) => self.accept_peer_stop(stopped.peer, &mut sends),
            PubSubEvent::Observation(observation) => {
                self.accept_observation(observation, &mut sends);
            }
            PubSubEvent::OffersSettled(SettledItem::Attempted(ItemSettlement::Accepted(
                settled,
            ))) => self.accept_settlement(settled, &mut sends),
            // Nobody's refusal was observed, so no count changes. The ordinals
            // already advanced, which subscribers see as a gap.
            PubSubEvent::OffersSettled(
                SettledItem::Unattempted(offers)
                | SettledItem::Attempted(ItemSettlement::Corrupt { item: offers, .. }),
            ) => drop(offers),
            PubSubEvent::OffersSettled(SettledItem::Attempted(ItemSettlement::Rejected {
                reason,
                ..
            })) => match reason {},
            PubSubEvent::OffersSettled(SettledItem::Attempted(ItemSettlement::Blocked {
                prerequisite,
                ..
            })) => match prerequisite {},
        }
        Ok(Actions::send(sends))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ObservationRelationship;
    use crate::runtime_address::{RuntimeAddr, exact};
    use crate::{Activate as _, Active, Exit};
    use behavior::{InterpreterFault, MessageProtocol, OfferOutcome};
    use proptest::prelude::*;
    use std::collections::BTreeMap;
    use std::time::Instant;

    type Feed = MessageProtocol<RuntimeAddr, Publication<u32, u32>>;
    type Answer = MessageProtocol<RuntimeAddr, PubSubOutcome<u32, u32>>;
    type Notice = MessageProtocol<RuntimeAddr, PubSubLifecycle<u32, RuntimeAddr>>;
    type Hub = PubSub<u32, Feed, Recipient<Answer>, Recipient<Notice>>;
    type HubEvent = <Hub as Behavior>::Event;

    const A: RuntimeAddr = RuntimeAddr(1);
    const B: RuntimeAddr = RuntimeAddr(2);
    const C: RuntimeAddr = RuntimeAddr(3);
    const ANSWERS: RuntimeAddr = RuntimeAddr(8);

    /// Every effect of one turn.
    struct Turn {
        observed: Vec<RuntimeAddr>,
        observed_exactly: Vec<ObserveEstablished<Feed>>,
        published: Vec<HubOffers<u32, Feed>>,
        outcomes: Vec<PubSubOutcome<u32, u32>>,
        released: Vec<RuntimeAddr>,
        cancelled: Vec<CancelObservation<Feed>>,
        lifecycle: Vec<PubSubLifecycle<u32, RuntimeAddr>>,
    }

    fn limits(topics: usize, subscribers: usize, slow_subscriber: SlowSubscriber) -> PubSubLimits {
        PubSubLimits {
            topics: NonZeroUsize::new(topics).expect("test limit is positive"),
            subscribers_per_topic: NonZeroUsize::new(subscribers).expect("test limit is positive"),
            slow_subscriber,
        }
    }

    fn evict_after(refusals: u32) -> SlowSubscriber {
        SlowSubscriber::EvictAfter(NonZeroU32::new(refusals).expect("test limit is positive"))
    }

    fn hub(limits: PubSubLimits) -> Active<Hub> {
        PubSub::new(limits)
            .publish_lifecycle(Recipient::global(RuntimeAddr(9)))
            .initialize()
            .unwrap_or_else(|never| match never {})
            .behavior
    }

    fn turn(hub: &mut Active<Hub>, event: HubEvent) -> Turn {
        let actions = hub.transition(event).unwrap_or_else(|never| match never {});
        assert!(actions.creates.is_empty());
        assert_eq!(actions.become_, behavior::Step::Continue);
        let sends = actions.sends;
        Turn {
            observed: sends
                .peer_observations
                .into_iter()
                .map(|request| request.peer)
                .collect(),
            observed_exactly: sends.subscriber_observations.into_requests(),
            published: sends.publications.into_items(),
            outcomes: sends
                .outcomes
                .into_iter()
                .map(|answer| {
                    assert_eq!(answer.to.address(), ANSWERS);
                    answer.message
                })
                .collect(),
            released: sends
                .peer_releases
                .into_iter()
                .map(|request| request.peer)
                .collect(),
            cancelled: sends.subscriber_releases.into_requests(),
            lifecycle: sends
                .lifecycle
                .into_iter()
                .map(|notice| notice.message)
                .collect(),
        }
    }

    fn command(
        hub: &mut Active<Hub>,
        message: PubSubMessage<u32, u32, Feed, Recipient<Answer>>,
    ) -> (PubSubOutcome<u32, u32>, Turn) {
        let mut effects = turn(hub, HubEvent::user(RuntimeAddr(7), message));
        assert_eq!(effects.outcomes.len(), 1);
        let outcome = effects.outcomes.remove(0);
        (outcome, effects)
    }

    fn subscribe_route(
        hub: &mut Active<Hub>,
        topic: u32,
        subscriber: ReplyRoute<Feed>,
    ) -> (PubSubOutcome<u32, u32>, Turn) {
        command(
            hub,
            PubSubMessage::Subscribe {
                topic,
                subscriber,
                reply_to: Recipient::global(ANSWERS),
            },
        )
    }

    fn subscribe(
        hub: &mut Active<Hub>,
        topic: u32,
        subscriber: RuntimeAddr,
    ) -> PubSubOutcome<u32, u32> {
        subscribe_route(
            hub,
            topic,
            ReplyRoute::Logical(Recipient::global(subscriber)),
        )
        .0
    }

    fn unsubscribe(
        hub: &mut Active<Hub>,
        topic: u32,
        subscriber: RuntimeAddr,
    ) -> (PubSubOutcome<u32, u32>, Turn) {
        command(
            hub,
            PubSubMessage::Unsubscribe {
                topic,
                subscriber,
                reply_to: Recipient::global(ANSWERS),
            },
        )
    }

    fn publish_value(
        hub: &mut Active<Hub>,
        topic: u32,
        value: u32,
    ) -> (PubSubOutcome<u32, u32>, Option<HubOffers<u32, Feed>>) {
        let (outcome, mut effects) = command(
            hub,
            PubSubMessage::Publish {
                topic,
                value,
                reply_to: Recipient::global(ANSWERS),
            },
        );
        (outcome, effects.published.pop())
    }

    fn offered(hub: &mut Active<Hub>, topic: u32, value: u32) -> HubOffers<u32, Feed> {
        publish_value(hub, topic, value)
            .1
            .expect("the topic has a subscriber")
    }

    /// Ordinals in one effect, by recipient, in offer order.
    fn ordinals(offers: &HubOffers<u32, Feed>) -> Vec<(RuntimeAddr, u64)> {
        offers
            .offers
            .iter()
            .map(|offer| (offer.to.address(), offer.message.ordinal.get()))
            .collect()
    }

    /// Settle one publication with the given refusals; the rest admit.
    fn settle(
        hub: &mut Active<Hub>,
        offers: HubOffers<u32, Feed>,
        refusals: &[(RuntimeAddr, OfferRejection)],
    ) -> Turn {
        let outcomes = offers
            .offers
            .iter()
            .map(|offer| {
                let to = offer.to.address();
                let refusal = refusals.iter().find(|(refused, _)| *refused == to);
                OfferOutcome {
                    to,
                    result: refusal.map_or(Ok(()), |(_, refusal)| Err(*refusal)),
                }
            })
            .collect();
        turn(
            hub,
            PubSubEvent::OffersSettled(SettledItem::Attempted(ItemSettlement::Accepted(
                OffersSettled {
                    tag: offers.tag,
                    outcomes,
                },
            ))),
        )
    }

    fn join(hub: &mut Active<Hub>, topic: u32, subscriber: RuntimeAddr) {
        assert_eq!(
            subscribe(hub, topic, subscriber),
            PubSubOutcome::Subscribed { topic }
        );
    }

    fn leave(hub: &mut Active<Hub>, topic: u32, subscriber: RuntimeAddr) {
        assert_eq!(
            unsubscribe(hub, topic, subscriber).0,
            PubSubOutcome::Unsubscribed { topic }
        );
    }

    fn refusals(hub: &Active<Hub>, topic: u32, subscriber: RuntimeAddr) -> Option<u32> {
        let members = hub.definition().topics.get(&topic)?;
        Some(members.get(&subscriber)?.consecutive_refusals)
    }

    fn members(hub: &Active<Hub>, topic: u32) -> Vec<RuntimeAddr> {
        hub.definition().subscribers(&topic).collect()
    }

    fn publication(value: u64) -> PublicationId {
        PublicationId(NonZeroU64::new(value).expect("test publication is positive"))
    }

    const FULL: OfferRejection = OfferRejection::RecipientFull;

    #[test]
    fn standard_limits_equal_their_declared_numbers() {
        assert_eq!(
            PubSubLimits::default(),
            limits(1_024, 1_024, evict_after(8))
        );
    }

    #[test]
    fn publish_to_empty_topic_keeps_hub_alive() {
        let mut hub = hub(PubSubLimits::standard());
        let (outcome, effect) = publish_value(&mut hub, 1, 7);
        assert_eq!(outcome, PubSubOutcome::NoSubscribers { topic: 1, value: 7 });
        assert!(effect.is_none());
        let observed = subscribe(&mut hub, 1, A);
        assert_eq!(observed, PubSubOutcome::Subscribed { topic: 1 });
        let (outcome, effect) = publish_value(&mut hub, 1, 8);
        assert_eq!(
            outcome,
            PubSubOutcome::Offered {
                topic: 1,
                publication: publication(1),
                subscribers: NonZeroUsize::MIN
            }
        );
        let effect = effect.expect("one publication effect");
        assert_eq!(
            effect.tag,
            OfferedPublication {
                topic: 1,
                publication: publication(1)
            }
        );
        assert_eq!(effect.offers.len(), 1);
        assert_eq!(
            effect.offers[0].message,
            Publication {
                topic: 1,
                ordinal: NonZeroU64::MIN,
                value: 8
            }
        );
    }

    #[test]
    fn last_unsubscribe_collects_topic() {
        let mut hub = hub(limits(1, 1, SlowSubscriber::Skip));
        for topic in 0..10_000 {
            let observed = subscribe(&mut hub, topic, A);
            assert_eq!(observed, PubSubOutcome::Subscribed { topic });
            let (outcome, effects) = unsubscribe(&mut hub, topic, A);
            assert_eq!(outcome, PubSubOutcome::Unsubscribed { topic });
            assert_eq!(effects.released, [A]);
        }
        assert_eq!(hub.definition().topics().count(), 0);
        assert!(hub.definition().peers.is_empty());
        let observed = unsubscribe(&mut hub, 0, A).0;
        assert_eq!(observed, PubSubOutcome::NotSubscribed { topic: 0 });
    }

    #[test]
    fn each_limit_refuses_exactly_beyond_itself() {
        let mut hub = hub(limits(2, 2, SlowSubscriber::Skip));
        for (topic, subscriber, outcome) in [
            (0, A, PubSubOutcome::Subscribed { topic: 0 }),
            (0, A, PubSubOutcome::AlreadySubscribed { topic: 0 }),
            (0, B, PubSubOutcome::Subscribed { topic: 0 }),
            (
                0,
                C,
                PubSubOutcome::SubscriptionRefused {
                    topic: 0,
                    limit: PubSubLimit::SubscribersPerTopic,
                },
            ),
            (1, C, PubSubOutcome::Subscribed { topic: 1 }),
            (
                2,
                A,
                PubSubOutcome::SubscriptionRefused {
                    topic: 2,
                    limit: PubSubLimit::Topics,
                },
            ),
        ] {
            let observed = subscribe(&mut hub, topic, subscriber);
            assert_eq!(observed, outcome);
        }
        assert_eq!(members(&hub, 0), [A, B]);
        assert_eq!(members(&hub, 1), [C]);
    }

    #[test]
    fn a_peer_is_observed_once_across_topics() {
        let mut hub = hub(PubSubLimits::standard());
        let route = || ReplyRoute::Logical(Recipient::global(A));
        let observed = subscribe_route(&mut hub, 0, route()).1.observed;
        assert_eq!(observed, [A]);
        let observed = subscribe_route(&mut hub, 1, route()).1.observed.is_empty();
        assert!(observed);
        let observed = unsubscribe(&mut hub, 0, A).1.released.is_empty();
        assert!(observed);
        let observed = unsubscribe(&mut hub, 1, A).1.released;
        assert_eq!(observed, [A]);
    }

    #[test]
    fn stopped_peer_is_pruned_from_every_topic() {
        let mut hub = hub(PubSubLimits::standard());
        for (topic, subscriber) in [(0, A), (1, A), (1, B)] {
            join(&mut hub, topic, subscriber);
        }
        let stopped = || PubSubEvent::PeerStopped(PeerStopped::new(A, Ok(Exit::Normal)));
        let effects = turn(&mut hub, stopped());
        assert_eq!(
            effects.lifecycle,
            [PubSubLifecycle::Pruned {
                subscriber: A,
                reason: PruneReason::PeerStopped
            }]
        );
        assert!(effects.released.is_empty());
        assert_eq!(hub.definition().topics().collect::<Vec<_>>(), [&1]);
        assert_eq!(members(&hub, 1), [B]);
        let observed = turn(&mut hub, stopped()).lifecycle.is_empty();
        assert!(observed);
    }

    #[test]
    fn full_subscriber_misses_and_others_receive() {
        let mut hub = hub(PubSubLimits::standard());
        for subscriber in [A, B, C] {
            join(&mut hub, 0, subscriber);
        }
        let first = offered(&mut hub, 0, 10);
        assert_eq!(ordinals(&first), [(A, 1), (B, 1), (C, 1)]);
        let effects = settle(&mut hub, first, &[(A, FULL)]);
        assert!(effects.lifecycle.is_empty());
        assert!(effects.published.is_empty(), "a refused offer was retried");
        // `a` last received nothing, so its next ordinal shows one gap.
        let second = offered(&mut hub, 0, 11);
        assert_eq!(ordinals(&second), [(A, 2), (B, 2), (C, 2)]);
        assert_eq!(members(&hub, 0), [A, B, C]);
    }

    #[test]
    fn evict_after_n_consecutive_refusals() {
        let mut hub = hub(limits(4, 4, evict_after(3)));
        join(&mut hub, 0, A);
        join(&mut hub, 1, A);
        for refused in [true, true, false, true, true] {
            let offers = offered(&mut hub, 0, 0);
            let refusals: &[_] = if refused { &[(A, FULL)] } else { &[] };
            let observed = settle(&mut hub, offers, refusals).lifecycle.is_empty();
            assert!(observed);
            assert_eq!(members(&hub, 0), [A]);
        }
        let offers = offered(&mut hub, 0, 0);
        let effects = settle(&mut hub, offers, &[(A, FULL)]);
        assert_eq!(
            effects.lifecycle,
            [PubSubLifecycle::Evicted {
                topic: 0,
                subscriber: A,
                publication: publication(6),
                consecutive_refusals: NonZeroU32::new(3).expect("positive limit"),
            }]
        );
        assert!(effects.released.is_empty(), "the peer is still on topic 1");
        assert!(members(&hub, 0).is_empty());
        assert_eq!(members(&hub, 1), [A]);
    }

    #[test]
    fn skipped_subscriber_is_never_evicted() {
        let mut hub = hub(limits(1, 1, SlowSubscriber::Skip));
        join(&mut hub, 0, A);
        for _ in 0..100 {
            let offers = offered(&mut hub, 0, 0);
            let observed = settle(&mut hub, offers, &[(A, FULL)]).lifecycle.is_empty();
            assert!(observed);
        }
        assert_eq!(members(&hub, 0), [A]);
    }

    #[test]
    fn closed_recipient_is_pruned_on_first_refusal() {
        for (refusal, reason) in [
            (
                OfferRejection::ClosedRecipient,
                PruneReason::ClosedRecipient,
            ),
            (OfferRejection::UnknownAddress, PruneReason::UnknownAddress),
        ] {
            let mut hub = hub(PubSubLimits::standard());
            for (topic, subscriber) in [(0, A), (0, B), (1, A)] {
                join(&mut hub, topic, subscriber);
            }
            let offers = offered(&mut hub, 0, 0);
            let effects = settle(&mut hub, offers, &[(A, refusal)]);
            assert_eq!(
                effects.lifecycle,
                [PubSubLifecycle::Pruned {
                    subscriber: A,
                    reason
                }]
            );
            assert_eq!(effects.released, [A]);
            assert_eq!(members(&hub, 0), [B]);
            assert!(members(&hub, 1).is_empty());
        }
    }

    #[test]
    fn settlement_counts_refusals_per_topic() {
        for x_settles_first in [true, false] {
            let mut hub = hub(PubSubLimits::standard());
            join(&mut hub, 0, A);
            join(&mut hub, 1, A);
            let x = offered(&mut hub, 0, 0);
            let y = offered(&mut hub, 1, 0);
            if x_settles_first {
                let _: Turn = settle(&mut hub, x, &[(A, FULL)]);
                let _: Turn = settle(&mut hub, y, &[]);
            } else {
                let _: Turn = settle(&mut hub, y, &[]);
                let _: Turn = settle(&mut hub, x, &[(A, FULL)]);
            }
            assert_eq!(refusals(&hub, 0, A), Some(1));
            assert_eq!(refusals(&hub, 1, A), Some(0));
        }
    }

    #[test]
    fn settlement_for_a_departed_member_is_skipped() {
        let mut hub = hub(limits(4, 4, evict_after(1)));
        for refusal in [FULL, OfferRejection::ClosedRecipient] {
            join(&mut hub, 0, A);
            let offers = offered(&mut hub, 0, 0);
            leave(&mut hub, 0, A);
            let observed = subscribe(&mut hub, 0, A);
            assert_eq!(observed, PubSubOutcome::Subscribed { topic: 0 });
            let effects = settle(&mut hub, offers, &[(A, refusal)]);
            assert!(effects.lifecycle.is_empty());
            assert_eq!(members(&hub, 0), [A]);
            assert_eq!(refusals(&hub, 0, A), Some(0));
            leave(&mut hub, 0, A);
        }
    }

    #[test]
    fn removed_membership_drops_the_route() {
        let remove: [fn(&mut Active<Hub>); 3] = [
            |hub| {
                leave(hub, 0, A);
            },
            |hub| {
                let offers = offered(hub, 0, 0);
                let _: Turn = settle(hub, offers, &[(A, FULL)]);
            },
            |hub| {
                let offers = offered(hub, 0, 0);
                let _: Turn = settle(hub, offers, &[(A, OfferRejection::ClosedRecipient)]);
            },
        ];
        for remove in remove {
            let mut hub = hub(limits(4, 4, evict_after(1)));
            let (recipient, mailbox) = exact::<Feed>(A.0);
            drop(subscribe_route(
                &mut hub,
                0,
                ReplyRoute::Established(recipient),
            ));
            assert!(mailbox.upgrade().is_some());
            remove(&mut hub);
            assert!(mailbox.upgrade().is_none(), "the hub retains the route");
        }
        let mut hub = hub(PubSubLimits::standard());
        let (recipient, mailbox) = exact::<Feed>(A.0);
        drop(subscribe_route(
            &mut hub,
            0,
            ReplyRoute::Established(recipient),
        ));
        drop(hub);
        assert!(mailbox.upgrade().is_none());
    }

    /// Subscribe a new exact recipient and return its observation request.
    fn subscribe_exact(
        hub: &mut Active<Hub>,
        topic: u32,
        address: RuntimeAddr,
    ) -> Option<ObserveEstablished<Feed>> {
        subscribe_recipient(hub, topic, exact(address.0).0)
    }

    fn subscribe_recipient(
        hub: &mut Active<Hub>,
        topic: u32,
        recipient: EstablishedRecipient<Feed>,
    ) -> Option<ObserveEstablished<Feed>> {
        let (outcome, mut effects) =
            subscribe_route(hub, topic, ReplyRoute::Established(recipient));
        assert_eq!(outcome, PubSubOutcome::Subscribed { topic });
        assert!(effects.observed.is_empty());
        effects.observed_exactly.pop()
    }

    fn started(hub: &mut Active<Hub>, request: ObserveEstablished<Feed>) -> Turn {
        turn(
            hub,
            PubSubEvent::Observation(EstablishedObservation::started(
                ObservationAuthority::issued(request),
            )),
        )
    }

    #[test]
    fn established_stop_prunes_by_observation_id() {
        let mut hub = hub(PubSubLimits::standard());
        let (recipient, _) = exact::<Feed>(A.0);
        let request =
            subscribe_recipient(&mut hub, 0, recipient.clone()).expect("the first topic observes");
        let observed = subscribe_recipient(&mut hub, 1, recipient).is_none();
        assert!(observed);
        let other = subscribe_exact(&mut hub, 1, B).expect("another peer is observed");
        assert_ne!(request.id(), other.id());
        let authority = ObservationAuthority::issued(request);
        let relationship = authority.relationship().clone();
        let observed = turn(
            &mut hub,
            PubSubEvent::Observation(EstablishedObservation::started(authority)),
        )
        .cancelled
        .is_empty();
        assert!(observed);
        let stop = || {
            PubSubEvent::Observation(EstablishedObservation::stopped(
                relationship.clone(),
                Ok(Exit::Normal),
                Instant::now(),
            ))
        };
        let observed = turn(&mut hub, stop()).lifecycle;
        assert_eq!(
            observed,
            [PubSubLifecycle::Pruned {
                subscriber: A,
                reason: PruneReason::PeerStopped
            }]
        );
        assert_eq!(hub.definition().topics().collect::<Vec<_>>(), [&1]);
        assert_eq!(members(&hub, 1), [B]);
        let observed = turn(&mut hub, stop()).lifecycle.is_empty();
        assert!(observed);
    }

    fn stopped(relationship: ObservationRelationship<Feed>) -> HubEvent {
        PubSubEvent::Observation(EstablishedObservation::stopped(
            relationship,
            Ok(Exit::Normal),
            Instant::now(),
        ))
    }

    #[test]
    fn each_endpoint_at_a_reused_address_stops_alone() {
        let mut hub = hub(PubSubLimits::standard());
        let [first, second] = [0, 1].map(|topic| {
            let request = subscribe_exact(&mut hub, topic, A).expect("each endpoint is observed");
            let authority = ObservationAuthority::issued(request);
            let relationship = authority.relationship().clone();
            let _: Turn = turn(
                &mut hub,
                PubSubEvent::Observation(EstablishedObservation::started(authority)),
            );
            relationship
        });
        assert_ne!(first.id(), second.id());
        let pruned = [PubSubLifecycle::Pruned {
            subscriber: A,
            reason: PruneReason::PeerStopped,
        }];
        let effects = turn(&mut hub, stopped(first));
        assert_eq!(effects.lifecycle, pruned);
        assert!(effects.cancelled.is_empty());
        assert!(members(&hub, 0).is_empty());
        assert_eq!(members(&hub, 1), [A]);
        let effects = turn(&mut hub, stopped(second));
        assert_eq!(effects.lifecycle, pruned);
        assert!(hub.definition().peers.is_empty());
        assert!(hub.definition().observations.is_empty());
    }

    #[test]
    fn a_logical_stop_keeps_the_exact_subscriber_at_its_address() {
        let mut hub = hub(PubSubLimits::standard());
        join(&mut hub, 0, A);
        let request = subscribe_exact(&mut hub, 1, A).expect("the endpoint is observed");
        let _: Turn = started(&mut hub, request);
        let stop = || PubSubEvent::PeerStopped(PeerStopped::new(A, Ok(Exit::Normal)));
        let effects = turn(&mut hub, stop());
        assert_eq!(effects.lifecycle.len(), 1);
        assert!(effects.cancelled.is_empty());
        assert!(members(&hub, 0).is_empty());
        assert_eq!(members(&hub, 1), [A]);
        let effects = turn(&mut hub, stop());
        assert!(effects.lifecycle.is_empty());
        assert_eq!(members(&hub, 1), [A]);
    }

    #[test]
    fn a_closed_recipient_prunes_every_route_at_its_address_once() {
        let mut hub = hub(PubSubLimits::standard());
        join(&mut hub, 0, A);
        let request = subscribe_exact(&mut hub, 1, A).expect("the endpoint is observed");
        let requested = request.id();
        let _: Turn = started(&mut hub, request);
        let offers = offered(&mut hub, 1, 0);
        let effects = settle(&mut hub, offers, &[(A, OfferRejection::ClosedRecipient)]);
        assert_eq!(
            effects.lifecycle,
            [PubSubLifecycle::Pruned {
                subscriber: A,
                reason: PruneReason::ClosedRecipient
            }]
        );
        assert_eq!(
            effects
                .cancelled
                .iter()
                .map(CancelObservation::id)
                .collect::<Vec<_>>(),
            [requested]
        );
        assert_eq!(effects.released, [A]);
        assert_eq!(hub.definition().topics().count(), 0);
        assert!(hub.definition().peers.is_empty());
    }

    #[test]
    fn unsubscribe_before_started_cancels_on_arrival() {
        let mut hub = hub(PubSubLimits::standard());
        let request = subscribe_exact(&mut hub, 0, A).expect("the first topic observes");
        let requested = request.id();
        let observed = unsubscribe(&mut hub, 0, A).1.cancelled.is_empty();
        assert!(observed);
        let effects = started(&mut hub, request);
        assert_eq!(
            effects
                .cancelled
                .iter()
                .map(CancelObservation::id)
                .collect::<Vec<_>>(),
            [requested]
        );
        assert!(hub.definition().observations.is_empty());
        assert!(hub.definition().peers.is_empty());
    }

    #[test]
    fn unsubscribe_after_started_cancels_the_observation() {
        let mut hub = hub(PubSubLimits::standard());
        let request = subscribe_exact(&mut hub, 0, A).expect("the first topic observes");
        let requested = request.id();
        let _: Turn = started(&mut hub, request);
        let effects = unsubscribe(&mut hub, 0, A).1;
        assert_eq!(effects.cancelled.len(), 1);
        assert_eq!(effects.cancelled[0].id(), requested);
        assert!(hub.definition().observations.is_empty());
    }

    #[test]
    fn unattempted_and_corrupt_offers_change_no_count() {
        let settlements: [fn(HubOffers<u32, Feed>) -> SettledPublication<u32, Feed>; 2] =
            [SettledItem::Unattempted, |item| {
                SettledItem::Attempted(ItemSettlement::Corrupt {
                    item,
                    fault: InterpreterFault::CorruptTraversal,
                })
            }];
        for unsettled in settlements {
            let mut hub = hub(limits(1, 1, evict_after(2)));
            join(&mut hub, 0, A);
            let offers = offered(&mut hub, 0, 0);
            let _: Turn = settle(&mut hub, offers, &[(A, FULL)]);
            let offers = offered(&mut hub, 0, 1);
            let effects = turn(&mut hub, PubSubEvent::OffersSettled(unsettled(offers)));
            assert!(effects.lifecycle.is_empty());
            assert_eq!(refusals(&hub, 0, A), Some(1));
            let observed = ordinals(&offered(&mut hub, 0, 2));
            assert_eq!(observed, [(A, 3)]);
        }
    }

    #[test]
    fn exhausted_publications_return_the_value() {
        let mut subject =
            PubSub::new(PubSubLimits::standard()).publish_lifecycle(Recipient::global(ANSWERS));
        subject.next_publication = Some(PublicationId(NonZeroU64::MAX));
        let mut hub: Active<Hub> = subject
            .initialize()
            .unwrap_or_else(|never| match never {})
            .behavior;
        join(&mut hub, 0, A);
        let observed = offered(&mut hub, 0, 1).tag.publication;
        assert_eq!(observed, publication(u64::MAX));
        let (outcome, effect) = publish_value(&mut hub, 0, 2);
        assert_eq!(
            outcome,
            PubSubOutcome::PublicationsExhausted { topic: 0, value: 2 }
        );
        assert!(effect.is_none());
    }

    #[derive(Clone, Copy, Debug)]
    enum Input {
        Subscribe(u32, u64),
        Unsubscribe(u32, u64),
        Publish(u32),
        /// Settle the oldest unsettled publication; the address refuses.
        Settle(u64, Option<OfferRejection>),
        Stop(u64),
    }

    fn input() -> impl Strategy<Value = Input> {
        prop_oneof![
            4 => (0_u32..4, 0_u64..4).prop_map(|(topic, peer)| Input::Subscribe(topic, peer)),
            2 => (0_u32..4, 0_u64..4).prop_map(|(topic, peer)| Input::Unsubscribe(topic, peer)),
            4 => (0_u32..4).prop_map(Input::Publish),
            4 => (0_u64..4, prop_oneof![
                Just(None),
                Just(Some(FULL)),
                Just(Some(FULL)),
                Just(Some(OfferRejection::ClosedRecipient)),
            ]).prop_map(|(peer, refusal)| Input::Settle(peer, refusal)),
            1 => (0_u64..4).prop_map(Input::Stop),
        ]
    }

    /// One reference row: when it joined, its last ordinal, and its misses.
    #[derive(Clone, Copy, Debug)]
    struct Row {
        joined: u64,
        ordinal: u64,
        misses: u32,
    }

    type Rows = BTreeMap<u32, Vec<(RuntimeAddr, Row)>>;

    fn depart(rows: &mut Rows, topic: u32, peer: RuntimeAddr) -> bool {
        let Some(joined) = rows.get_mut(&topic) else {
            return false;
        };
        let before = joined.len();
        joined.retain(|(member, _)| *member != peer);
        let departed = joined.len() < before;
        if joined.is_empty() {
            rows.remove(&topic);
        }
        departed
    }

    fn replay(limits: PubSubLimits, inputs: Vec<Input>) -> Result<(), TestCaseError> {
        let mut hub = hub(limits);
        let mut rows = Rows::new();
        let mut unsettled = std::collections::VecDeque::new();
        let mut published = 0_u64;
        for input in inputs {
            match input {
                Input::Subscribe(topic, peer) => {
                    let peer = RuntimeAddr(peer);
                    let present = rows.get(&topic).map(Vec::len);
                    let expected = if rows
                        .get(&topic)
                        .is_some_and(|joined| joined.iter().any(|(member, _)| *member == peer))
                    {
                        PubSubOutcome::AlreadySubscribed { topic }
                    } else if present.is_none() && rows.len() >= limits.topics.get() {
                        PubSubOutcome::SubscriptionRefused {
                            topic,
                            limit: PubSubLimit::Topics,
                        }
                    } else if present
                        .is_some_and(|joined| joined >= limits.subscribers_per_topic.get())
                    {
                        PubSubOutcome::SubscriptionRefused {
                            topic,
                            limit: PubSubLimit::SubscribersPerTopic,
                        }
                    } else {
                        rows.entry(topic).or_default().push((
                            peer,
                            Row {
                                joined: published,
                                ordinal: 0,
                                misses: 0,
                            },
                        ));
                        PubSubOutcome::Subscribed { topic }
                    };
                    let observed = subscribe(&mut hub, topic, peer);
                    prop_assert_eq!(observed, expected);
                }
                Input::Unsubscribe(topic, peer) => {
                    let peer = RuntimeAddr(peer);
                    let expected = if depart(&mut rows, topic, peer) {
                        PubSubOutcome::Unsubscribed { topic }
                    } else {
                        PubSubOutcome::NotSubscribed { topic }
                    };
                    let observed = unsubscribe(&mut hub, topic, peer).0;
                    prop_assert_eq!(observed, expected);
                }
                Input::Publish(topic) => {
                    let (outcome, effect) = publish_value(&mut hub, topic, 5);
                    let Some(joined) = rows.get_mut(&topic) else {
                        prop_assert_eq!(outcome, PubSubOutcome::NoSubscribers { topic, value: 5 });
                        prop_assert!(effect.is_none());
                        continue;
                    };
                    published += 1;
                    prop_assert_eq!(
                        outcome,
                        PubSubOutcome::Offered {
                            topic,
                            publication: publication(published),
                            subscribers: NonZeroUsize::new(joined.len())
                                .expect("a present topic has a member"),
                        }
                    );
                    let expected: Vec<_> = joined
                        .iter_mut()
                        .map(|(member, row)| {
                            row.ordinal += 1;
                            (*member, row.ordinal)
                        })
                        .collect();
                    let effect = effect.expect("an offered publication has one effect");
                    prop_assert_eq!(ordinals(&effect), expected);
                    unsettled.push_back((published, topic, effect));
                }
                Input::Settle(peer, refusal) => {
                    let Some((id, topic, effect)) = unsettled.pop_front() else {
                        continue;
                    };
                    let peer = RuntimeAddr(peer);
                    let offered_to: Vec<_> = ordinals(&effect)
                        .into_iter()
                        .map(|(member, _)| member)
                        .collect();
                    let refusals: Vec<_> =
                        refusal.map(|refusal| (peer, refusal)).into_iter().collect();
                    let effects = settle(&mut hub, effect, &refusals);
                    let mut expected = Vec::new();
                    for member in offered_to {
                        let Some(row) = rows.get_mut(&topic).and_then(|joined| {
                            joined
                                .iter_mut()
                                .find(|(joined, row)| *joined == member && row.joined < id)
                                .map(|(_, row)| row)
                        }) else {
                            continue;
                        };
                        match refusal.filter(|_| member == peer) {
                            None => row.misses = 0,
                            Some(FULL) => {
                                row.misses += 1;
                                let SlowSubscriber::EvictAfter(most) = limits.slow_subscriber
                                else {
                                    continue;
                                };
                                if row.misses >= most.get() {
                                    depart(&mut rows, topic, member);
                                    expected.push(PubSubLifecycle::Evicted {
                                        topic,
                                        subscriber: member,
                                        publication: publication(id),
                                        consecutive_refusals: most,
                                    });
                                }
                            }
                            Some(_) => {
                                for topic in 0..4 {
                                    depart(&mut rows, topic, member);
                                }
                                expected.push(PubSubLifecycle::Pruned {
                                    subscriber: member,
                                    reason: PruneReason::ClosedRecipient,
                                });
                            }
                        }
                    }
                    prop_assert_eq!(effects.lifecycle, expected);
                }
                Input::Stop(peer) => {
                    let peer = RuntimeAddr(peer);
                    let departed = (0..4)
                        .filter(|topic| depart(&mut rows, *topic, peer))
                        .count();
                    let effects = turn(
                        &mut hub,
                        PubSubEvent::PeerStopped(PeerStopped::new(peer, Ok(Exit::Normal))),
                    );
                    prop_assert_eq!(effects.lifecycle.len(), usize::from(departed > 0));
                }
            }
            for topic in 0..4 {
                let expected: Vec<_> = rows
                    .get(&topic)
                    .into_iter()
                    .flatten()
                    .map(|(member, _)| *member)
                    .collect();
                prop_assert_eq!(members(&hub, topic), expected);
            }
            prop_assert_eq!(hub.definition().topics().count(), rows.len());
            let peers: std::collections::BTreeSet<_> =
                rows.values().flatten().map(|(member, _)| *member).collect();
            prop_assert_eq!(hub.definition().peers.len(), peers.len());
        }
        Ok(())
    }

    proptest! {
        #[test]
        fn prop_matches_reference_model(
            topics in prop_oneof![1_usize..5, Just(usize::MAX)],
            subscribers in prop_oneof![1_usize..5, Just(usize::MAX)],
            slow in prop_oneof![
                Just(SlowSubscriber::Skip),
                (1_u32..4).prop_map(evict_after),
                Just(evict_after(u32::MAX)),
            ],
            inputs in proptest::collection::vec(input(), 0..200),
        ) {
            replay(limits(topics, subscribers, slow), inputs)?;
        }
    }
}
