//! The user-message lane and its composition contracts.

use crate::actor::Address;
use crate::sum::SumMessage;

/// The current layer of a structurally composed event algebra owns an input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Here;

/// An inner event algebra owns an input at `Path`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Inside<Path>(core::marker::PhantomData<fn() -> Path>);

/// The left branch of a [`SumEvent`] owns an input at `Path`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InLeft<Path>(core::marker::PhantomData<fn() -> Path>);

/// The right branch of a [`SumEvent`] owns an input at `Path`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InRight<Path>(core::marker::PhantomData<fn() -> Path>);

/// One structural step of an [`EventPath`], listed outermost first.
///
/// The runtime value mirrors the static path exactly. It lets an interpreter
/// key per-occurrence state, such as timers, by the owning lane's position
/// without `TypeId`, type names, or another erased identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum EventPathStep {
    /// Descend from an [`EventLayer`] into its inner algebra.
    Inside,
    /// Descend into the left branch of a [`SumEvent`].
    InLeft,
    /// Descend into the right branch of a [`SumEvent`].
    InRight,
}

/// Absolute position of one owner inside a structurally composed event type.
///
/// A path is read outermost first: `Inside<InLeft<Here>>` names the left
/// branch of the sum held inside the outermost [`EventLayer`].
///
/// Two extension directions exist and they are deliberately different:
///
/// - [`EventPath::Then`] appends `Step` at the innermost [`Here`] leaf. Effect
///   interpretation uses it while descending from an outer send owner to an
///   inner one, so the outer position stays outermost.
/// - [`Ingress::inside`], [`Ingress::in_left`], [`Ingress::in_right`] and
///   [`SendInput`](crate::SendInput) selections prepend one step at the
///   outermost layer, because they lift an inner capability through one more
///   enclosing layer.
///
/// Appending does not commute: `Inside<Here>` followed by `InLeft<Here>` is
/// `Inside<InLeft<Here>>`, never `InLeft<Inside<Here>>`.
///
/// This is a derived Bombay composition contract, not an actor-model law.
pub trait EventPath {
    /// This path followed by `Step`, appended at the innermost leaf.
    type Then<Step: EventPath>: EventPath;

    /// Append this path's steps to `steps`, outermost first.
    fn push_steps(steps: &mut Vec<EventPathStep>);
}

/// Projection of an absolute [`EventPath`] onto the source key used by
/// [`EventIngress`].
///
/// [`EventLayer`] forwards source ingress unchanged, so `Inside` steps vanish
/// from the projection. A [`SumEvent`] must know which branch owns a source,
/// so `InLeft` and `InRight` remain as branch tags around the source. Two
/// branches emitting the same source action therefore select distinct
/// ingress keys instead of overlapping implementations.
pub trait SourcePrefix: EventPath {
    /// The [`EventIngress`] source selecting `Source` at this path.
    type Routed<Source>;
}

impl EventPath for Here {
    type Then<Step: EventPath> = Step;

    fn push_steps(_: &mut Vec<EventPathStep>) {}
}

impl SourcePrefix for Here {
    type Routed<Source> = Source;
}

impl<Path: EventPath> EventPath for Inside<Path> {
    type Then<Step: EventPath> = Inside<Path::Then<Step>>;

    fn push_steps(steps: &mut Vec<EventPathStep>) {
        steps.push(EventPathStep::Inside);
        Path::push_steps(steps);
    }
}

impl<Path: SourcePrefix> SourcePrefix for Inside<Path> {
    type Routed<Source> = Path::Routed<Source>;
}

impl<Path: EventPath> EventPath for InLeft<Path> {
    type Then<Step: EventPath> = InLeft<Path::Then<Step>>;

    fn push_steps(steps: &mut Vec<EventPathStep>) {
        steps.push(EventPathStep::InLeft);
        Path::push_steps(steps);
    }
}

impl<Path: SourcePrefix> SourcePrefix for InLeft<Path> {
    type Routed<Source> = InLeft<Path::Routed<Source>>;
}

impl<Path: EventPath> EventPath for InRight<Path> {
    type Then<Step: EventPath> = InRight<Path::Then<Step>>;

    fn push_steps(steps: &mut Vec<EventPathStep>) {
        steps.push(EventPathStep::InRight);
        Path::push_steps(steps);
    }
}

impl<Path: SourcePrefix> SourcePrefix for InRight<Path> {
    type Routed<Source> = InRight<Path::Routed<Source>>;
}

/// Address-free destination for one interpreter-originated input.
///
/// Unlike an actor [`Recipient`](crate::Recipient), this capability targets one
/// exact member of the current actor's composed ingress algebra. Service
/// requests retain it so the eventual fact does not have to search the final
/// behavior type for a matching payload. `Path` is compile-time evidence and
/// occupies no runtime storage.
pub struct Ingress<Input, Path> {
    marker: core::marker::PhantomData<fn(Input, Path)>,
}

impl<Input, Path> Copy for Ingress<Input, Path> {}

impl<Input, Path> Clone for Ingress<Input, Path> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<Input, Path> Ingress<Input, Path> {
    /// Select a statically proven ingress member.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            marker: core::marker::PhantomData,
        }
    }

    /// Construct the exact concrete event without runtime route discovery.
    #[must_use]
    pub fn event<Event>(self, input: Input) -> Event
    where
        Event: InjectEvent<Input, Path>,
    {
        Event::inject_at(input)
    }

    /// Lift this destination through one outer structural event layer.
    ///
    /// The step is prepended at the outermost layer; see [`EventPath`].
    #[must_use]
    pub const fn inside(self) -> Ingress<Input, Inside<Path>> {
        Ingress {
            marker: core::marker::PhantomData,
        }
    }

    /// Lift this destination into the left branch of an enclosing
    /// [`SumEvent`], prepending the step at the outermost layer.
    #[must_use]
    pub const fn in_left(self) -> Ingress<Input, InLeft<Path>> {
        Ingress {
            marker: core::marker::PhantomData,
        }
    }

    /// Lift this destination into the right branch of an enclosing
    /// [`SumEvent`], prepending the step at the outermost layer.
    #[must_use]
    pub const fn in_right(self) -> Ingress<Input, InRight<Path>> {
        Ingress {
            marker: core::marker::PhantomData,
        }
    }
}

impl<Input, Path> Default for Ingress<Input, Path> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Input, Path> core::fmt::Debug for Ingress<Input, Path> {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter.write_str("Ingress")
    }
}

impl<Input, Path> PartialEq for Ingress<Input, Path> {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl<Input, Path> Eq for Ingress<Input, Path> {}

/// Owner-selected event ingress for one statically identified source.
///
/// `Source` distinguishes otherwise identical inputs without an absolute
/// wrapper path. A child report uses its semantic [`ChildRole`](crate::ChildRole)
/// as the source; a current-actor policy input uses [`Here`]. Outer
/// [`EventLayer`] composition lifts the selected
/// ingress automatically, so adding a [`BehaviorLayer`](crate::BehaviorLayer)
/// never requires a caller to recount structural event depth.
///
/// This is a derived Bombay composition contract, not an actor-model
/// primitive. It constructs a typed event only and performs no delivery,
/// lookup, or interpreter effect.
pub trait EventIngress<Source, Input>: Sized {
    /// Construct the event selected for `Source` and `Input`.
    fn ingress(input: Input) -> Self;
}

/// Construction of one private input sent by an established parent to its
/// concrete direct child.
///
/// This is the event-side contract of [`ChildInput`](crate::ChildInput). It is
/// deliberately distinct from [`EventIngress`], which selects a parent event
/// for an incoming child report or a same-actor owner input. Keeping the two
/// directions distinct lets a report-owning behavior transformation preserve
/// every inner child-input capability without knowing its source or payload.
///
/// `Source` identifies the behavior law that owns `Input`; it is neither an
/// actor address nor runtime lookup key. Constructing the event performs no
/// delivery or other actor effect.
pub trait ChildInputIngress<Source, Input>: Sized {
    /// Construct the concrete child event selected by `Source` and `Input`.
    fn child_input(input: Input) -> Self;

    /// Recover the original input from this port's selected event lane.
    ///
    /// Recovering an event constructed by `child_input` must return its exact
    /// original input. A foreign event is returned complete and unchanged.
    ///
    /// # Errors
    /// Returns the complete original event when it belongs to another lane.
    fn recover_child_input(event: Self) -> Result<Input, Self>;
}

/// One statically owned input lane composed in front of an inner event algebra.
///
/// `EventLayer` is a concrete coproduct, not an erased envelope. `Owned` is the
/// lane introduced by the current behavior template and `Inner` preserves the
/// complete event algebra of the wrapped behavior.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EventLayer<Owned, Inner> {
    Owned(Owned),
    Inner(Inner),
}

impl<Owned, Inner, Source, Input> ChildInputIngress<Source, Input> for EventLayer<Owned, Inner>
where
    Inner: ChildInputIngress<Source, Input>,
{
    fn child_input(input: Input) -> Self {
        Self::Inner(Inner::child_input(input))
    }

    fn recover_child_input(event: Self) -> Result<Input, Self> {
        match event {
            Self::Inner(inner) => Inner::recover_child_input(inner).map_err(Self::Inner),
            owned @ Self::Owned(_) => Err(owned),
        }
    }
}

impl<Owned, Inner, Source, Input> EventIngress<Source, Input> for EventLayer<Owned, Inner>
where
    Inner: EventIngress<Source, Input>,
{
    fn ingress(input: Input) -> Self {
        Self::Inner(Inner::ingress(input))
    }
}

/// A complete event algebra formed by adding owned inputs around an inner
/// behavior event algebra.
///
/// `from_inner` is the structure-preserving injection used by effect
/// composition. A single owned lane uses [`EventLayer`]; a domain with several
/// genuinely coexisting owned inputs may use a named exhaustive sum.
pub trait ComposedEvent: UserEvent {
    type Inner: UserEvent<Addr = Self::Addr, Message = Self::Message>;

    fn from_inner(event: Self::Inner) -> Self;
}

impl<Owned, Inner> ComposedEvent for EventLayer<Owned, Inner>
where
    Inner: UserEvent,
{
    type Inner = Inner;

    fn from_inner(event: Inner) -> Self {
        Self::Inner(event)
    }
}

/// Path-indexed injection into a structural event coproduct.
///
/// The path is compile-time routing evidence. It prevents the overlapping
/// implementations that arise when an outer layer owns the same input type as
/// an inner layer and makes that ownership choice explicit in the type system.
/// Unsupported input has no construction capability:
///
/// ```compile_fail
/// let _ = <behavior::User<behavior::MailAddr, ()> as behavior::InjectEvent<u8, behavior::Here>>::inject_at(7);
/// ```
///
/// Repeated payload types require an explicit ownership path rather than an
/// outermost-first runtime guess:
///
/// ```compile_fail
/// type Duplicate = behavior::EventLayer<u8, behavior::EventLayer<u8, behavior::User<behavior::MailAddr, ()>>>;
/// let _ = <Duplicate as behavior::InjectEvent<u8, _>>::inject_at(7);
/// ```
pub trait InjectEvent<Input, Path>: Sized {
    fn inject_at(input: Input) -> Self;
}

/// Exact recovery of one statically selected input from a returned event.
///
/// A failed runtime admission returns the complete root event. This ownership
/// port recovers the original input without cloning, downcasting, or searching
/// another lane. An event from a different lane is returned unchanged.
/// Discarding the returned event cannot preserve an affine input:
///
/// ```compile_fail,E0382
/// type Event = behavior::EventLayer<
///     String,
///     behavior::User<behavior::MailAddr, ()>,
/// >;
/// let input = String::from("worker");
/// let event = <Event as behavior::InjectEvent<String, behavior::Here>>::inject_at(input);
/// drop(event);
/// drop(input);
/// ```
pub trait RecoverEvent<Input, Path>: Sized {
    /// Recover `Input` when this event belongs to `Path`.
    ///
    /// # Errors
    /// Returns the unchanged event when another lane owns it.
    fn recover(event: Self) -> Result<Input, Self>;
}

impl<Owned, Inner> InjectEvent<Owned, Here> for EventLayer<Owned, Inner> {
    fn inject_at(input: Owned) -> Self {
        Self::Owned(input)
    }
}

impl<Owned, Inner> RecoverEvent<Owned, Here> for EventLayer<Owned, Inner> {
    fn recover(event: Self) -> Result<Owned, Self> {
        match event {
            Self::Owned(input) => Ok(input),
            other @ Self::Inner(_) => Err(other),
        }
    }
}

impl<Owned, Inner, Input, Path> InjectEvent<Input, Inside<Path>> for EventLayer<Owned, Inner>
where
    Inner: InjectEvent<Input, Path>,
{
    fn inject_at(input: Input) -> Self {
        Self::Inner(Inner::inject_at(input))
    }
}

impl<Owned, Inner, Input, Path> RecoverEvent<Input, Inside<Path>> for EventLayer<Owned, Inner>
where
    Inner: RecoverEvent<Input, Path>,
{
    fn recover(event: Self) -> Result<Input, Self> {
        match event {
            Self::Inner(inner) => Inner::recover(inner).map_err(Self::Inner),
            other @ Self::Owned(_) => Err(other),
        }
    }
}

/// The user-message event at the Agha floor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct User<A, M> {
    pub from: A,
    pub message: M,
}

impl<A, M> User<A, M> {
    #[must_use]
    pub const fn new(from: A, message: M) -> Self {
        Self { from, message }
    }
}

impl<A, M> From<(A, M)> for User<A, M> {
    fn from((from, message): (A, M)) -> Self {
        Self::new(from, message)
    }
}

/// Construction/extraction of the user lane through a composed event type.
pub trait UserEvent: Sized {
    type Addr: Address;
    type Message;

    fn user(from: Self::Addr, message: Self::Message) -> Self;

    /// # Errors
    /// Returns the unchanged event when it belongs to another composed lane.
    fn into_user(self) -> Result<User<Self::Addr, Self::Message>, Self>;
}

impl<A: Address, M> UserEvent for User<A, M> {
    type Addr = A;
    type Message = M;

    fn user(from: A, message: M) -> Self {
        Self::new(from, message)
    }
    fn into_user(self) -> Result<Self, Self> {
        Ok(self)
    }
}

impl<Owned, Inner> UserEvent for EventLayer<Owned, Inner>
where
    Inner: UserEvent,
{
    type Addr = Inner::Addr;
    type Message = Inner::Message;

    fn user(from: Self::Addr, message: Self::Message) -> Self {
        Self::Inner(Inner::user(from, message))
    }

    fn into_user(self) -> Result<User<Self::Addr, Self::Message>, Self> {
        match self {
            Self::Inner(inner) => inner.into_user().map_err(Self::Inner),
            owned @ Self::Owned(_) => Err(owned),
        }
    }
}

/// Complete event algebra of a binary behavior sum.
///
/// Each event belongs to exactly one branch. `Left` and `Right` are a closed
/// coproduct, not an erased envelope: paths reach a branch through
/// [`InLeft`] and [`InRight`], and source ingress is tagged with the same
/// branch markers through [`SourcePrefix`].
///
/// `SumEvent` deliberately does not implement [`ChildInputIngress`]. A parent
/// sending private input to a sum child would have to name one branch without
/// any capability that proves which branch is live. This is a Bombay policy
/// choice, not an actor-model law; it is withheld until a branch-selecting
/// child-input law exists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SumEvent<L, R> {
    /// An event owned by the left branch.
    Left(L),
    /// An event owned by the right branch.
    Right(R),
}

impl<L, R> UserEvent for SumEvent<L, R>
where
    L: UserEvent,
    R: UserEvent<Addr = L::Addr>,
{
    type Addr = L::Addr;
    type Message = SumMessage<L::Message, R::Message>;

    fn user(from: Self::Addr, message: Self::Message) -> Self {
        match message {
            SumMessage::Left(message) => Self::Left(L::user(from, message)),
            SumMessage::Right(message) => Self::Right(R::user(from, message)),
        }
    }

    fn into_user(self) -> Result<User<Self::Addr, Self::Message>, Self> {
        match self {
            Self::Left(event) => event
                .into_user()
                .map(|User { from, message }| User::new(from, SumMessage::Left(message)))
                .map_err(Self::Left),
            Self::Right(event) => event
                .into_user()
                .map(|User { from, message }| User::new(from, SumMessage::Right(message)))
                .map_err(Self::Right),
        }
    }
}

impl<L, R, Input, Path> InjectEvent<Input, InLeft<Path>> for SumEvent<L, R>
where
    L: InjectEvent<Input, Path>,
{
    fn inject_at(input: Input) -> Self {
        Self::Left(L::inject_at(input))
    }
}

impl<L, R, Input, Path> InjectEvent<Input, InRight<Path>> for SumEvent<L, R>
where
    R: InjectEvent<Input, Path>,
{
    fn inject_at(input: Input) -> Self {
        Self::Right(R::inject_at(input))
    }
}

impl<L, R, Input, Path> RecoverEvent<Input, InLeft<Path>> for SumEvent<L, R>
where
    L: RecoverEvent<Input, Path>,
{
    fn recover(event: Self) -> Result<Input, Self> {
        match event {
            Self::Left(event) => L::recover(event).map_err(Self::Left),
            right @ Self::Right(_) => Err(right),
        }
    }
}

impl<L, R, Input, Path> RecoverEvent<Input, InRight<Path>> for SumEvent<L, R>
where
    R: RecoverEvent<Input, Path>,
{
    fn recover(event: Self) -> Result<Input, Self> {
        match event {
            Self::Right(event) => R::recover(event).map_err(Self::Right),
            left @ Self::Left(_) => Err(left),
        }
    }
}

impl<L, R, Source, Input> EventIngress<InLeft<Source>, Input> for SumEvent<L, R>
where
    L: EventIngress<Source, Input>,
{
    fn ingress(input: Input) -> Self {
        Self::Left(L::ingress(input))
    }
}

impl<L, R, Source, Input> EventIngress<InRight<Source>, Input> for SumEvent<L, R>
where
    R: EventIngress<Source, Input>,
{
    fn ingress(input: Input) -> Self {
        Self::Right(R::ingress(input))
    }
}

#[cfg(test)]
mod structural_tests {
    use super::*;
    use crate::MailAddr;

    type Nested = EventLayer<u8, EventLayer<u16, User<MailAddr, ()>>>;

    #[test]
    fn paths_select_exactly_one_layer_without_runtime_search() {
        let outer = <Nested as InjectEvent<u8, Here>>::inject_at(3);
        assert_eq!(outer, EventLayer::Owned(3));

        let inner = <Nested as InjectEvent<u16, Inside<Here>>>::inject_at(5);
        assert_eq!(inner, EventLayer::Inner(EventLayer::Owned(5)));
    }

    #[test]
    fn duplicate_payload_types_remain_distinct_ownership_capabilities() {
        type Duplicate = EventLayer<u8, EventLayer<u8, User<MailAddr, ()>>>;

        let outer = <Duplicate as InjectEvent<u8, Here>>::inject_at(7);
        let inner = <Duplicate as InjectEvent<u8, Inside<Here>>>::inject_at(7);

        assert_eq!(outer, EventLayer::Owned(7));
        assert_eq!(inner, EventLayer::Inner(EventLayer::Owned(7)));
    }

    #[test]
    fn a_unique_structural_path_is_inferred_at_a_concrete_composition() {
        let event = <Nested as InjectEvent<u16, _>>::inject_at(9);
        assert_eq!(event, EventLayer::Inner(EventLayer::Owned(9)));
    }

    #[test]
    fn ingress_identity_lifts_without_payload_or_runtime_route_search() {
        type Inner = EventLayer<u16, User<MailAddr, ()>>;
        type Outer = EventLayer<u8, Inner>;

        let inner = Ingress::<u16, Here>::new();
        let outer: Ingress<u16, Inside<Here>> = inner.inside();

        let event: Outer = outer.event(12);
        assert_eq!(event, EventLayer::Inner(EventLayer::Owned(12)));
    }

    #[test]
    #[allow(
        clippy::clone_on_copy,
        reason = "the contract test independently exercises both promised construction traits"
    )]
    fn ingress_is_a_copyable_equal_capability_with_stable_debug_identity() {
        let ingress = Ingress::<u16, Here>::new();
        let copied = ingress;
        let cloned = ingress.clone();

        assert_eq!(ingress, copied);
        assert_eq!(ingress, cloned);
        assert_eq!(format!("{ingress:?}"), "Ingress");
    }
}
