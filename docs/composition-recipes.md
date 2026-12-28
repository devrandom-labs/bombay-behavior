# Actor composition

`bombay-behavior-actors` exposes concrete actor folds and typed event/effect
transformations. Applications connect those actors with ordinary typed
composition. A constructor recipe is not a separate actor template when it
only selects policy values, forwards to another constructor, or hides a nested
type.

These compositions are derived Bombay constructions. They preserve the pure
behavior boundary: one typed input produces complete `Actions` and a next
behavior decision, while the interpreter alone realizes delivery, creation,
observation, scheduling, and shutdown effects.

## The composition map

There are two orthogonal ways to compose Behavior Actors. They may be used
together, but they do not mean the same thing.

| Question | Static construction | What it proves |
|---|---|---|
| Does another law transform this actor's mailbox fold? | `Behavior::layer` with an existing concrete transformation | the complete resulting `Behavior`, including event, sends, births, phase, error, initialization, and next decision |
| May this actor send to a transferable destination? | `DeliveryRoute` | one exact protocol and its logical, established, or mixed concrete send product |
| Must a transferable destination use this actor's address namespace? | `DeliveryRoute<Protocol: Protocol<Addr = BehaviorAddr<Owner>>>` | the same logical, established, or mixed route, constrained to `BehaviorAddr<Owner>` |
| Which actors can this actor create? | `Behavior::Birth`, `BirthProtocols` | the closed, occurrence-preserving fresh-child algebra |

`LogicalHostRequirements` separately derives the ordered product of every
intentional logical `Delivery<P>` in the root and its transitive births,
including interpreter requests that carry a logical recipient. It excludes
established-incarnation delivery and creator-local child effects while
retaining repeated protocol occurrences. A runtime
may recursively require its own static `Hosts<P>` proof for that product; the
projection creates no host and performs no lookup.

### Same-mailbox layers

A layer constructs a new concrete behavior around one existing behavior. Both
participate in one mailbox fold. Put the domain state machine at the center and
add only transformations that own a distinct event/effect law:

```text
StopOnShutdown                         root lifecycle transformation
└── ReceiveTimeout                     activity/timer transformation
    └── Stash                          FIFO hold/replay transformation
        └── DomainBehavior             application transition law
```

Callers compose at the value level; Rust infers the full nested type:

```rust,ignore
let behavior = domain
    .layer(|inner| Stash::new(inner, 8, refused, |_, message| admission(message)))
    .layer(|inner| ReceiveTimeout::new(inner, idle, on_idle))
    .layer(StopOnShutdown::new);
```

`BehaviorLayer` itself performs no actor effect. Each concrete transformation
still owns and documents its event routing, initialization order, sends
product, failure, and terminal decision. Reordering layers can therefore
change the program and must be chosen from those laws, not from type
convenience.

### Holding and recovering messages

`Stash::new(actor, 8, refused, route)` holds at most eight original mailbox
inputs. The pure selector chooses `Stash`, `Deliver` or `Release` from the
actual actor state and message. Only newly selected `Stash` inputs consume a
slot. At capacity, the complete original `User`, including its sender, moves
to `refused` through `Actions`, and the actor continues. A zero limit refuses
every newly selected held input. Delivery, release and non-user events still
reach the inner actor at capacity.

A release delivers its trigger first, then checks the selector again for each
held input in FIFO order. It can retain an input that remains ineligible; it
does not force delivery. If replay stops, its produced sends and staged creations
remain in order and the untouched suffix stays held. Initialization runs the
inner actor once before mailbox input. `StashSends { actor, refusals }`
interprets inner effects before refusals and preserves their independent
terminal custody. Unique inner request lanes still support inferred
`Actions::cont().with_send(request)` through other wrappers.

When you own a stash, `let pending = stash.take();` moves its held messages
into your custody in FIFO order without cloning or replay. Taking again returns
an empty queue. The actor, selector, limit and refusal recipient remain
unchanged, so a later refill follows the same policy. Unread runtime mailbox
inputs have separate retirement custody and must also be consumed.

If replay unwinds, previously held inputs not yet delegated to the actor remain
available through `take()`, after any inputs reheld earlier in that replay.
A selector only borrows the current input, so that input is retained too. A
panicking inner actor may consume its delegated input and change its own state;
there is no rollback or recovery of Actions it never returned. Aborts and
allocator/destructor failure are outside this recovery contract.

The limit counts held inputs, not bytes, allocation capacity, runtime mailbox
entries, outgoing effects or an inner Machine's separate deferrals. Both stash
policies require a closed phase and a statically uninhabited transition error;
replay cannot roll back already produced effects. Only the repeatable refusal
route needs `Clone`; finite holding adds no such requirement to the actor or
message.

Migration: replace `Stash::new(actor, route)` with
`Stash::new(actor, limit, refused, route)`. Explicit types become `Stash<B, R>`;
ordinary calls infer both types. For deliberate unbounded retention, use
`UnlimitedStash::new(actor, route)`, which needs no refusal recipient. There is
no implicit conversion of an already populated queue. Both policies provide
`take()` and preserve the same replay contract.

Executable witnesses: [finite admission and wrapper orders](https://github.com/devrandom-labs/bombay-behavior/blob/a309bbd/crates/actors/tests/stash_limits.rs),
[initialization and replay effects](https://github.com/devrandom-labs/bombay-behavior/blob/a309bbd/crates/actors/tests/algebra.rs), and
[original-input recovery](https://github.com/devrandom-labs/bombay-behavior/blob/ee9516d9005ca3e5e6f1976415b3924f1a5b8893/crates/actors/tests/stash.rs).

### Deferred state-machine inputs

[Machine](../behavior_actors/struct.Machine.html) borrows each message and lets
its callback mutate the actual state. State and messages need not implement
Clone. A real phase change replays held inputs; returning the current phase
does not replay them. Goto always stores the exact returned phase value;
equality controls replay only. Stop ends the drain and keeps its remaining
inputs.

Use `Machine::bounded(state, phase, on, InputLimit::new(slots, refused))` for
finite deferral. [InputLimit](../behavior_actors/struct.InputLimit.html) counts
held original inputs; zero is valid. Its typed destination must accept the
complete `User`, including the original sender. When the callback selects
Defer at capacity, the original goes to that destination through normal sends
and the actor continues. The callback has already run, so its mutations remain.
Already admitted replay consumes no new slot. Stay, Goto, Stop and callback
errors are not blocked by a full queue. A capacity refusal remains a successful
transition, so a Machine with an infallible callback can still compose with
Stash replay.

On refusal, completed work and actual state mutations remain. The error owns
the refused input and its original sender, including during replay; it does not
return the earlier accepted replay trigger. Validate before changing state if
a domain refusal must preserve a particular value. There is no whole-turn
rollback guarantee.

`machine.take()` transfers remaining original Users once, with reheld inputs
before the unread suffix. It performs no replay and preserves state, phase and
callback. An unwinding callback retains deferred inputs it only borrowed and
the unread suffix; arbitrary mutations or an incoming input consumed during
unwind cannot be reconstructed. `Machine::new(state, phase, on)` retains without
a bound. A surrounding finite Stash does not bound Machine's separate queue;
neither limit counts allocation bytes or runtime mailbox entries. A refusal
destination that panics during capability cloning or send construction cannot
restore the incoming value consumed by unwinding. Fallible Machine errors
still cannot compose with infallible Stash replay.

### Timer ownership

`OneShot`, `Periodic`, `Deadline` and `ReceiveTimeout` select their own event
occurrence. Their constructors take the inner actor, duration or deadline, and
reaction; they no longer take `TimerId`. Adding or reordering wrappers requires
no timer-name coordination. Initialization still emits explicit requests, inner
first. Receive inactivity advances only after successful continuing user input;
service events never renew it. A consumed generation cannot fire twice.

Migration: remove the timer ID argument from those four constructors. Custom
interpreters use `OwnedScheduleAt`/`OwnedScheduleAfter`, return
`OwnedTimerScheduled`, and inject `OwnedTimerElapsed` at the request's ingress.
The old `ScheduleAt`, `ScheduleAfter`, `TimerScheduled`, `TimerElapsed` and
`TimedEvent` remain the named protocols: equal names replace actor-wide, even
across event ports. Named domain services retain that contract. Rejection keeps
the complete request and reason; an earlier accepted effect is not rolled back.

Executable witnesses: [wrapper orders](https://github.com/devrandom-labs/bombay-behavior/blob/87aedf1/crates/actors/tests/wrapped_send_requests.rs),
[deadline and inactivity](https://github.com/devrandom-labs/bombay-behavior/blob/87aedf1/crates/actors/tests/deadline_requests.rs),
[request custody](https://github.com/devrandom-labs/bombay-behavior/blob/87aedf1/crates/actors/tests/timer_requests.rs) and
[independent inactivity observations](https://github.com/devrandom-labs/bombay-behavior/blob/7f4f0b3/crates/behavior-testkit/tests/receive_timeout.rs).

### Actor-to-actor topology

Independent actors keep independent mailboxes. They compose through typed
routes and explicit ownership, not by flattening their protocols into one
envelope. Atomic actors have two intentionally different worker relationships:

```text
FixedSupervisor ─┐
                  ├─> StableProxy ─> worker
DynamicSupervisor┘

FifoPool  ────────> direct worker
KeyedPool ────────> direct worker
```

The supervisors reuse the one stable-service and worker-replacement law owned
by `StableProxy`. Pools own assignment, completion, recovery, and worker
retirement directly; they contain no supervisor or stable proxy. A `Router`,
queue, workflow, or domain actor remains a peer whose own transition law is
connected through a typed transferable capability.

The short responsibility map is
[`atomic-actor-architecture.md`](engineering/atomic-actor-architecture.md). The sole
application-facing construction and worker-authoring syntax is
[`atomic-actor-devx.md`](engineering/atomic-actor-devx.md); this composition guide does not
repeat either specification.

## Choose the owner of the law

The catalogue is a vocabulary of state-transition laws, not a list of stacks
that must always be used together:

| Required law | Owning actor or transformation |
|---|---|
| domain state and protocol | the application behavior or one catalogue core |
| bounded admission or ordering | `Buffer`, `PriorityQueue`, `OrderGate`, `Sequencer`, `WorkQueue` |
| one-recipient selection | `Router` with `RoundRobin`, `LeastLoaded`, `ConsistentHash`, or `RendezvousHash` |
| grouping items by size or time before one delivery | `Batcher` |
| per-key admission rate with an exact retry time | `RateLimiter` |
| fan-out to a membership snapshot | `Topic` or `PubSub` |
| stable service identity across successive workers | `StableProxy` |
| declared-roster coordinated recovery | `FixedSupervisor` |
| bounded keyed service membership | `DynamicSupervisor` |
| global FIFO jobs or keyed-affinity jobs | `FifoPool` or `KeyedPool` |
| delayed replacement | the corresponding backoff supervision transformation |
| same-mailbox timing, observation, stashing, or shutdown | the concrete layer owning that transformation |
| ordered child shutdown | `ShutdownCoordinator` or `HeterogeneousShutdownCoordinator` |

If two laws belong to different actors, connect them with `DeliveryRoute`. If
one law transforms the same mailbox fold, construct it with `Behavior::layer`.
If neither is true, the application is defining a new topology or a genuinely
new transition law; hiding that fact in a generic wrapper would be incorrect.

## Application routing and atomic actors

`FixedSupervisor` owns declared-roster recovery and `DynamicSupervisor` owns
bounded keyed service membership. Neither also owns application command
selection. Both rely on `StableProxy` for the stable service protocol and
worker replacement, so application clients receive only the service
capability—not a worker route or supervisor control capability.

A pool is different: it accepts customer jobs and owns direct assignment to its
workers. It never exposes those worker routes. FIFO owns one global queue, in
admission order within each flow; keyed pooling owns per-role queues and future-admission affinity. Their
complete differences are owned by the two pool documents, not by a selector
mode in this guide.

When an application command selects a worker, that selection is application
state-transition policy. Keep it in the application behavior and emit a typed
delivery to the chosen stable service, or place a concrete routing actor beside
the supervisor and give it those capabilities. The supervisor remains
responsible for recovery and stable service ownership; the
router remains responsible for command admission and destination selection.
This composition makes both protocols and both rejection laws visible to Rust.

`Router` is deliberately unicast and transfers ownership of a command to one
selected route; it does not require the command to be `Clone`. Use `Topic` or
`PubSub` when fan-out and its explicit cloning cost are the intended law.

## Bombay application provisioning

Bombay must distinguish two creation owners:

- `Root::Birth` contains only children the root behavior can itself create and
  correlate with creator-issued `CreationId` values.
- `Application` contains peers provisioned by the application declaration.

An application child must therefore stop appearing in the root's `births =
{ ... }` declaration merely to make it runnable. That old arrangement forces
the declaration to name the child's fully composed type before Rust can infer
it. It is the source of aliases such as `ManagedTask =
StopOnShutdown<Task<...>>`.

The application declaration should instead store each semantic slot and child
value in its own heterogeneous product. Its private application-child owner
keeps one sequence for those declarations and lowers the resulting values
through the existing `Children` product. That sequence is independent of the
root's creation state; equal numeric IDs remain distinct because root and
application children occupy different static occurrences. Bombay selects
runtime routes only when it interprets that creation batch. The public spelling
contains values, not nested type declarations:

```rust,ignore
struct Tasks;
struct Events;

let application = Application::new(root)
    .child(Tasks, WorkQueue::new(worker).stop_on_shutdown())
    .child(
        Events,
        Topic::<MailAddr, Event, Recipient<EventSink>>::new()
            .stop_on_shutdown(),
    );
```

`Tasks` and `Events` are nominal application roles, not aliases for actor
types. The expression passed to each `child` call determines the concrete
child type. Each call returns the next inferred application-product type, so
neither the composed child types nor the final `Application<...>` type is
written by the caller. A zero-state generic actor such as an empty `Topic`
still needs enough protocol arguments to determine its law; that is real
protocol information, not a mechanical nesting alias.

Internally, Bombay needs one private application-child product with an associated
`Product: ChildProduct<MailAddr>`. It should return
`Children<MailAddr, Product>` after issuing IDs from the application-child
sequence. The running application then uses exactly these Behavior projections:

```rust,ignore
type RootNode<R> = <<R as Behavior>::Birth as BirthMode>::Child;
type AppNode<L> = <<L as StageApplicationChildren>::Product
    as ChildProduct<MailAddr>>::Choice;
type RunningNode<R, L> =
    <RootNode<R> as BirthNodeAppend<AppNode<L>>>::Output;

impl<R, L, Routes> Behavior for RunningApplication<R, L, Routes>
where
    R: Behavior<Protocol: Protocol<Addr = MailAddr>> + BehaviorBase,
    L: StageApplicationChildren<Routes>,
    RootNode<R>: BirthNodeAppend<AppNode<L>>,
{
    type Birth = Births<RunningNode<R, L>>;

    // init:
    // 1. initialize R;
    // 2. issue one ID per application-child occurrence;
    // 3. lower L through Children::into_creates;
    // 4. call BirthNodeAppend::append_creations(root, application);
    // 5. rebuild Actions with the original sends and become decision.

    // transition:
    // delegate to R, then call append_creations(root_creates, Vec::new()).
}
```

`BirthNodeAppend` keeps `RootNode<R>` as an exact structural prefix. Existing
root roles therefore retain the same child and position after application
peers are appended. It also preserves every child value, creation ID,
`CreationKind`, and within-lane order, with root creations before application
creations. It does not allocate, install, or validate address freshness. Bombay
still owns runtime route selection and must surface initialization-twice or
child-product rejection as a typed private running-application error rather
than panic.

This lets Bombay delete its root-shaped vacant-slot machinery:
`RuntimeApplicationTopology`, `EmptyApplicationTopology`, `VacantChild`,
`OccupiedChild`, `AvailableApplicationRole`, `FillApplicationRoleAt`, and
`InjectApplicationChildAt`. A smaller role-indexed application product remains
because it owns a genuine law absent from `Children`: semantic naming,
deferred creation-ID issuance, and construction of runtime child handles.

The runtime must derive installation storage from the running application's
combined birth algebra, not from `Root::Birth`. Consequently
`BirthProtocols` automatically includes the root, genuine root
children, application peers, and every transitive birth. Intentional logical
destinations remain concrete in the composed send products. Behavior does not
fabricate a completeness proof by asking the application to repeat those
destinations in metadata, and Bombay must not add a protocol registry to
compensate.

### Unicast and broadcast in Bombay

`Router` is only unicast. Use `RoundRobin`, `LeastLoaded`, `ConsistentHash`, or
`RendezvousHash`; each successful route transfers one owned message to at most
one member. Bombay must remove stale `Router<Broadcast>` examples and imports,
not recreate a broadcast strategy or compatibility wrapper.

Fan-out is the distinct `Topic`/`PubSub` state-transition law:

- `Topic<A, P, Route>` owns one insertion-ordered membership snapshot;
  `TopicMessage::Publish(P)` sends a clone to every member.
- `PubSub<K, Sub, Sink>` additionally owns keyed topics and per-topic
  membership. A topic exists exactly while it has a subscriber. Every command
  carries a `ReplySink` that receives its one `PubSubOutcome`, and no command
  stops the hub. `PubSubMessage::Publish { topic, value, reply_to }` *offers* a
  `Publication` to every subscriber without waiting: a subscriber whose mailbox
  is full misses it, sees a gap in `Publication::ordinal`, and is removed after
  the configured number of consecutive misses. Stopped, closed and unknown
  subscribers are removed. `publish_lifecycle` reports each removal.

Choose the subscribed route truthfully. `EstablishedRecipient<P>` broadcasts to exact
installed incarnations and adds no logical-host requirement. `Recipient<P>`
broadcasts to intentional logical identities, so the application topology must
install that concrete protocol. For stable replaceable workers, subscribe the
logical stable protocol, not a stale exact worker incarnation. Different
destination protocols remain different actors and are connected with typed
`MessageAdapter`s; `Topic` never erases them into a common envelope.

## Protocol adapters

Use `MessageAdapter::new(destination, map)` for one ordinary actor hop between
protocols. The actual destination selects logical, established or mixed reply
routing. The pure mapper runs once per input; the adapter emits one typed
communication and keeps running. Use the ordinary shutdown decoration when the
application needs to stop it. Delivery rejection retains the complete mapped
message and its original destination capability; it cannot reconstruct an input
that the mapper consumed.

Construction is inferred. For an explicitly named logical type, write
`MessageAdapter<Input, Recipient<Destination>>`; the second parameter names the
route rather than repeating its protocol. This replaces the logical-only alias
and the competing `MessageAdapterWithRoute` name. No child-route capability is
added: a standalone adapter has no creation namespace of its own.

## Root shutdown

Use `StopOnShutdown<B>` when a shutdown request means that this actor stops
directly. Use `FinalizeOnShutdown<B>` when shutdown must run one typed finalizer
and preserve all of its sends, creations, and terminal decision. If shutdown
must first be delegated to a coordinator, place that coordinator at the root;
no guardian alias or builder is required.

These transformations compose like every other wrapper:

```rust,ignore
let direct = StopOnShutdown::new(application);
let finalizing = FinalizeOnShutdown::new(application, finalize);
let coordinated = ShutdownCoordinator::new(application, plan);
```

The choice is deliberate Bombay policy. It is not automatic discovery of a
nested shutdown handler.

## Plans derived from committed children

`ShutdownCoordinator` and `HeterogeneousShutdownCoordinator` own the distinct
homogeneous and heterogeneous ordered-shutdown folds. A topology-owning
application that cannot construct its plan until children commit records those
committed `EstablishedChild` capabilities in its own state. Once complete, it
emits `ReportShutdownPlan::new(plan)` in its ordinary `Actions` send product.
The interpreter returns the corresponding typed `InstallShutdownPlan<P>` event
to the coordinator.

The topology owner must preserve the following policy:

- only a successfully committed creation contributes a child target;
- rejection remains a typed application transition failure;
- every declared role contributes exactly once;
- an early shutdown request remains pending until installation; and
- a plan installs at most once.

This is ordinary actor communication between two concrete folds. A generic
child-plan wrapper cannot own these laws because it does not own the
application's topology or role state.

## Observation

`Watch<B>` is the recurring logical-name observation transformation. It
continues observing later incarnations of the same logical peer.
`TerminationMonitor` owns a correlated, exact-once observation lifecycle and
consumes its terminal relationship. Exact-incarnation monitoring uses that
same monitor law with an established target and an ordinary typed reaction.

Those recurrence laws are different, so they remain separate folds. Target
aliases and established-watch wrappers add no law and are unnecessary.

## Pools and shutdown products

`FifoPool` and `KeyedPool` each implement their public transition law
directly. They may reuse private data helpers, but neither delegates its
`Behavior` fold to a hidden generic actor engine. FIFO assignment and
persistent key affinity have different state transitions.

Likewise, homogeneous and heterogeneous shutdown coordinators retain separate
folds. Their phase products select different concrete child effect lanes, so a
generic execution engine would hide the very distinction the public types are
meant to prove.

## Audit record

The complete catalogue classification and change ledger are in
[Actor-template composition audit (historical)](https://github.com/devrandom-labs/bombay-behavior/blob/d69f992b371c12ab34e73b18e45b8112c90a1508/docs/engineering/template-composition-audit.md). The broader
capability and adversarial-test record remains in
[Behavior Actors template-law audit (historical)](https://github.com/devrandom-labs/bombay-behavior/blob/d69f992b371c12ab34e73b18e45b8112c90a1508/docs/engineering/template-law-audit.md).
