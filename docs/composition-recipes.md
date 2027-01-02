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
| Which actors can this actor create? | `Behavior::Birth` | the closed, occurrence-preserving fresh-child algebra |

`LogicalDeliveryProtocols` separately derives the ordered product of every
intentional logical `Delivery<P>` in a send product, including interpreter
requests that carry a logical recipient. It excludes established-incarnation
delivery and creator-local child effects while retaining repeated protocol
occurrences. A runtime may recursively require its own static `Hosts<P>` proof
for that product; the projection creates no host and performs no lookup.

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
entries or outgoing effects. Both stash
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
retirement directly; they contain no supervisor or stable proxy. A rate limiter,
batcher, circuit breaker, pub-sub hub, or domain actor remains a peer whose own
transition law is connected through a typed transferable capability.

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
| grouping items by size or time before one delivery | `Batcher` |
| per-key admission rate with an exact retry time | `RateLimiter` |
| bounded multi-flight or partitioned failure isolation | `CircuitBreaker` or `PartitionedCircuitBreaker` |
| keyed fan-out to non-blocking subscriber offers | `PubSub` |
| stable service identity across successive workers | `StableProxy` |
| declared-roster coordinated recovery | `FixedSupervisor` |
| bounded keyed service membership | `DynamicSupervisor` |
| global FIFO jobs or keyed-affinity jobs | `FifoPool` or `KeyedPool` |
| same-mailbox timing, exact observation, stashing, or shutdown | the concrete layer owning that transformation |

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
application router remains responsible for command admission and destination
selection. This composition makes both protocols and both rejection laws visible
to Rust.

### Micro-batching with `Batcher` and failure isolation with `CircuitBreaker`

`Batcher<Part, Item, TargetRoute, ReplyRoute>` groups items per partition with
at most one batch in flight per partition. `BatcherMessage::Add` settles its
outcome through any unsealed `ReplySink<BatcherOutcome<Item>>`, and
`BatcherMessage::Done { token }` releases the finished batch by its unforgeable
`BatchToken` without requiring the downstream to echo `Part`.

`CircuitBreaker<A, Route>` and `PartitionedCircuitBreaker<Part, A, Route>`
deliver admission, rejection, and completion outcomes through any unsealed
`CustomerSink<BreakerOutcome>`, including `Recipient`,
`EstablishedRecipient`, `ReplyRoute`, custom interpreter request sinks, and
zero-cost `DiscardOutcome` (when a caller drives attempts without observing
returned outcomes). Callers settle an admitted `BreakerAttempt` via
`BreakerMessage::Succeeded { attempt }` or `BreakerMessage::Failed { attempt }`
(`PartitionedBreakerMessage::Succeeded { attempt }` or
`PartitionedBreakerMessage::Failed { attempt }` on partitioned breakers).
Fire-and-forget commands on `Batcher`, `PubSub`, and pools may likewise use
`DiscardOutcome` when outcomes need no delivery.

### Keyed fan-out with `PubSub`

`PubSub<K, Sub, Sink>` owns keyed topics and per-topic membership. A topic
exists exactly while it has a subscriber. Every command carries a `ReplySink`
that receives its one `PubSubOutcome`, and no command stops the hub.
`PubSubMessage::Publish { topic, value, reply_to }` *offers* a `Publication` to
every subscriber without waiting: a subscriber whose mailbox is full misses it,
sees a gap in `Publication::ordinal`, and is removed after the configured number
of consecutive misses. Stopped, closed and unknown subscribers are removed.
`publish_lifecycle` reports each removal.

Choose the subscribed route truthfully. `EstablishedRecipient<P>` broadcasts to exact
installed incarnations and adds no logical-host requirement. `Recipient<P>`
broadcasts to intentional logical identities, so the application topology must
install that concrete protocol. For stable replaceable workers, subscribe the
logical stable protocol, not a stale exact worker incarnation.

## Root shutdown

Use `StopOnShutdown<B>` when a shutdown request means that this actor stops
directly. Use `FinalizeOnShutdown<B>` when shutdown must run one typed finalizer
and preserve all of its sends, creations, and terminal decision.

These transformations compose like every other wrapper:

```rust,ignore
let direct = StopOnShutdown::new(application);
let finalizing = FinalizeOnShutdown::new(application, finalize);
```

The choice is deliberate Bombay policy. It is not automatic discovery of a
nested shutdown reaction.

## Observation

`EstablishedTerminationMonitor` owns a correlated, exact-once observation
lifecycle for one `ObserveEstablished<P>` request and consumes its terminal
relationship into an ordinary typed reaction while preserving any rejected
cancellation in consuming custody.

## Pools

`FifoPool` and `KeyedPool` each implement their public transition law
directly. They may reuse private data structures, but neither delegates its
`Behavior` fold to a hidden generic actor engine. FIFO assignment and
persistent key affinity have different state transitions.

## Audit record

The complete catalogue classification and change ledger are in
[Actor-template composition audit (historical)](https://github.com/devrandom-labs/bombay-behavior/blob/d69f992b371c12ab34e73b18e45b8112c90a1508/docs/engineering/template-composition-audit.md). The broader
capability and adversarial-test record remains in
[Behavior Actors template-law audit (historical)](https://github.com/devrandom-labs/bombay-behavior/blob/d69f992b371c12ab34e73b18e45b8112c90a1508/docs/engineering/template-law-audit.md).
