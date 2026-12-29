# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.37.1](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.37.0...bombay-behavior-v0.37.1) - 2026-12-29

### Other

- release ([#153](https://github.com/devrandom-labs/bombay-behavior/pull/153))

## [0.37.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.36.0...bombay-behavior-v0.37.0) - 2026-12-29

### Added

- [**breaking**] Batcher, RateLimiter, FairQueue, DwellPolicy, LRU KeyedPool, PubSub cleanup, and supervision hardening (v0.37.0) ([#151](https://github.com/devrandom-labs/bombay-behavior/pull/151))

### Other

- *(behavior)* cover OffersSettled partition iterators and sync mutation ratchet ([#152](https://github.com/devrandom-labs/bombay-behavior/pull/152))

## [0.36.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.35.0...bombay-behavior-v0.36.0) - 2026-12-26

### Added

- *(actors)* [**breaking**] prepare a fixed roster after its proxies exist ([#147](https://github.com/devrandom-labs/bombay-behavior/pull/147))
- *(behavior,macros)* [**breaking**] add SumBehavior, EventPath::Then/Routed, rename #[derive(Sends)], and bump Rust 1.99.0 ([#146](https://github.com/devrandom-labs/bombay-behavior/pull/146))

## [0.34.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.33.0...bombay-behavior-v0.34.0) - 2026-12-04

### Changed

- Align the shared Core version with Actors 0.34.0.

## [0.33.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.32.0...bombay-behavior-v0.33.0) - 2026-12-04

### Changed

- Align the shared version with Actors 0.33.0 and raise the minimum
  `bombay-behavior-macros` dependency to 0.16.1.

## [0.32.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.31.0...bombay-behavior-v0.32.0) - 2026-11-20

### Changed

- Align the shared version with Actors0.32's address reply names. The behavior
  algebra is unchanged; Macros0.16 remains compatible.

## [0.30.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.29.0...bombay-behavior-v0.30.0) - 2026-11-11

### Changed

- Align the shared version with Actors0.30's retained-progress Machine contract
  and finite deferral. Core's actor algebra is unchanged; Macros0.16 remains
  compatible.

## [0.29.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.28.0...bombay-behavior-v0.29.0) - 2026-10-17

### Changed

- Pair with Macros0.16 for generic send-product insertion and caller-name safety.
  Align the shared version with Actors' bounded holding and complete refusals.

## [0.28.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.27.0...bombay-behavior-v0.28.0) - 2026-10-16

### Changed

- Align the shared workspace version with the Actors timer ownership and adapter changes.

## [0.27.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.26.1...bombay-behavior-v0.27.0) - 2026-10-16

### Added

- `OwnedItem` declares standard whole-input custody and receipt retention once;
  the library supplies the existing `ActionItem` receiving loan. Direct
  `ActionItem` implementations remain available for different custody contracts.
  ([#100](https://github.com/devrandom-labs/bombay-behavior/pull/100))

### Changed

- Align the shared workspace version with the Actors policy and module changes.

## [0.26.1](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.26.0...bombay-behavior-v0.26.1) - 2026-10-16

### Changed

- Align workspace package versions for the rejected-reply custody fix in
  `bombay-behavior-actors` ([#101](https://github.com/devrandom-labs/bombay-behavior/pull/101)).

## [0.26.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.25.0...bombay-behavior-v0.26.0) - 2026-10-13

### Fixed

- *(macros)* derive empty birth eligibility from its capability ([#91](https://github.com/devrandom-labs/bombay-behavior/pull/91))

### Breaking

- Add `CreationRejection::CorrelationAlreadyRecorded` for an already recorded
  creator-local correlation. Rejection returns the complete original request
  before allocation; the existing binding and accepted prefix remain intact.
  Handle this new variant in exhaustive rejection matches ([#93](https://github.com/devrandom-labs/bombay-behavior/pull/93)).

## [0.25.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.24.0...bombay-behavior-v0.25.0) - 2026-10-12

### Changed

- Align the shared workspace version with the Actors 0.25 construction API.
  This release adds no Core algebra change.

## [0.24.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.23.0...bombay-behavior-v0.24.0) - 2026-10-11

### Added

- **Breaking:** replace `ChildOccurrenceShape::Member` with conditional
  `ChildOccurrenceMember`, preserving pure creation declarations independently
  of interpreter storage requirements.
- **Breaking:** require `ChildInputIngress::recover_child_input` to return the
  original private input or the complete unchanged foreign event.
- **Breaking:** add `ChildCreationOutcome::Unavailable { id, kind }` when
  accepted creation custody was destroyed, preserving explicit provenance.

### Fixed

- **Breaking:** owned `SendLayer` `SendInput` paths use `(Own, Path)`;
  unique inferred requests still route through composed effect lanes.
- route composed send requests through typed lanes

## [0.23.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.22.0...bombay-behavior-v0.23.0) - 2026-10-08

### Fixed

- *(behavior)* [**breaking**] preserve exact receiving custody ([#86](https://github.com/devrandom-labs/bombay-behavior/pull/86))

### Changed

- **Breaking:** action interpretation borrows producers while exact settlements and source progress remain in independently owned receiving values. Producer disposal cannot silently erase acquired progress.
- Generated send and creation products preserve complete accepted and rejected inputs through the same owning algebra.

## [0.22.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.21.2...bombay-behavior-v0.22.0) - 2026-10-04

### Other

- Release alongside Behavior Actors 0.22.0 and its exact observation authority contract ([#84](https://github.com/devrandom-labs/bombay-behavior/pull/84)). Core Behavior semantics are unchanged.

## [0.21.1](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.21.0...bombay-behavior-v0.21.1) - 2026-10-03

### Other

- updated the following local packages: bombay-behavior-macros

## [0.21.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.20.0...bombay-behavior-v0.21.0) - 2026-10-03

### Other

- Release alongside Behavior Actors 0.21.0, which adds the distinct capability-task failure cause. Core Behavior semantics are unchanged.

## [0.19.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.18.0...bombay-behavior-v0.19.0) - 2026-09-30

### Other

- Preserve exact installed actor shutdown authority ([#72](https://github.com/devrandom-labs/bombay-behavior/pull/72))

## [0.18.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.17.0...bombay-behavior-v0.18.0) - 2026-09-30

### Added

- *(behavior)* [**breaking**] complete interpreter ownership and repository quality repairs

### Other

- *(behavior)* prove the Bombay stop shape; fix(macros): facade-first Actors resolution ([#68](https://github.com/devrandom-labs/bombay-behavior/pull/68))

## [0.17.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.16.0...bombay-behavior-v0.17.0) - 2026-09-17

### Added

- [**breaking**] preserve generated creation settlements ([#64](https://github.com/devrandom-labs/bombay-behavior/pull/64))

### Added

- Add explicit generated-actor creation-settlement custody. Birth-owning
  actors either admit exact `CreationsSettled` values through `CreationEvent`
  or preserve them through `RetirementBirths` terminal custody.

### Changed

- Extend ordered source settlement admission with `SourceCustody::Retained`,
  allowing an uninterpretable exact source result to remain authoritative while
  later source lanes are still offered in declaration order.

## [0.16.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.15.1...bombay-behavior-v0.16.0) - 2026-09-16

### Fixed

- complete settlement custody contract ([#62](https://github.com/devrandom-labs/bombay-behavior/pull/62))

### Added

- Add `BehaviorSettlements`, the blanket exact-settlement projection for a
  concrete behavior, without leaking its send and birth bounds into lifecycle
  owners.
- Add compositional, one-at-a-time `SourceSettlementCustody` for complete
  action settlements. `SourceCustody` distinguishes exhaustion, one admitted
  input, and closed admission while preserving the exact residual value.

### Changed

- Replace bulk source-result admission with `offer_next_to_source`, allowing a
  runtime to process one admitted input and its transitive effects before the
  next result.
- Fold creation-result custody into the same source-settlement contract used by
  sends; remove the redundant `CreationCustody` port.

## [0.15.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.14.0...bombay-behavior-v0.15.0) - 2026-09-15

### Other

- Prepare crates for release and remove redundant public API ([#57](https://github.com/devrandom-labs/bombay-behavior/pull/57)) ([#57](https://github.com/devrandom-labs/bombay-behavior/pull/57))

### Changed

- Publish a crate-specific README and both license texts with the package.

### Removed

- Remove the unused `Effect` convenience wrapper. Infallible, single-phase,
  no-birth behaviors use the existing `Actions<A, Never, Vec<S>, NoBirths>`
  product directly.

## [0.14.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.13.1...bombay-behavior-v0.14.0) - 2026-08-21

### Added

- Add `BirthNodeAppend`, a sealed static composition law that appends inferred
  child products after an existing birth algebra while preserving creation
  order, nonce, provenance, and every prefix occurrence.
- Add runtime-owned `EndpointAddress` families and inert
  `EstablishedRecipient<P>`, `EstablishedActor<B>`, and
  `EstablishedDelivery<P>` capabilities for exact installed incarnations.
- Add protocol-and-occurrence-indexed `EstablishedCreation<P, Occurrence>`
  facts with exhaustive allocation, initialization, installation, and binding
  rejection reasons. Rejected facts carry no endpoint capability.
- Add `ChildDelivery<P, Occurrence>` for same-action local communication
  through a committed creator-instance binding.
- Add the sealed `ChildOccurrenceProduct` and downstream
  `ChildOccurrenceShape`. Static runtimes can derive
  `ChildOccurrences<Children, Shape>` storage from concrete behavior leaves,
  `ChildChoice`, and `Never` without reclassifying Behavior-owned nodes or
  adding bounds to domain generics.
- Add sealed `ResolveChildOccurrence<Occurrence>` projection from a running
  emitter and nominal or structural occurrence to its exact direct child and
  position. Generated roles cross only wrappers that preserve the canonical
  protocol and complete birth topology; raw `ChildHead`/`ChildTail<_>` paths
  resolve against topology-changing wrappers directly.

### Changed

- Allow nominal child roles to cross a same-protocol wrapper whose birth
  algebra retains the declared child at its exact position and only appends
  later occurrences.
- Scope `CreationId` uniqueness to one statically declared child occurrence.
  `Children::into_creates` is now total, and independently composed occurrences
  may use equal numeric IDs without sharing mutable state.
- Make fresh address allocation wholly interpreter-owned. `Address` now
  declares only its creator-local nonce type; a nonce is no longer convertible
  into an address.
- Index concrete birth installers by structural child position with
  `InstallBirth<Position, Child, ...>`. Duplicate occurrences remain distinct
  without making the parent behavior or role another protocol identity.
- Keep `Recipient<P>` as logical addressed intent and separate its resolver
  path from exact endpoint and creator-local child delivery.
- Require established endpoints to be cloneable but not unconditionally
  `Send`. Sendability is enforced on concrete asynchronous delivery and
  interpreter-request paths, allowing sound closure-owned local endpoints
  without imposing `P::Msg: Send` on every exact capability value.

### Removed

- Remove deterministic `Address::birth`, `ChildRecipient`, `DeliveryTarget`,
  and local-child construction on ordinary `Delivery`.
- Remove research probes and superseded architecture/audit documents now that
  the established-capability contract is part of the production API.

## [0.13.1](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.13.0...bombay-behavior-v0.13.1) - 2026-08-21

### Other

- add typed child topology roles and routes ([#52](https://github.com/devrandom-labs/bombay-behavior/pull/52))

### Added

- Add `ChildRoute` and generated `ActorChildrenRoutes` products so one
  nominal child-role route stages creation and addresses the same
  creator-local child without repeated nonce correlation.
- Add `ChildRole` proofs and generated `ActorChild::Role` selectors for static
  application topology builders, including sealed structural positions in the
  existing closed child sum and reusing the same nominal roles as child routes.
- Add `AppendSend` and generated `ActorActions::send_lane` methods so authored
  folds can fluently append to named send lanes while preserving creations and
  the exact next-behavior verdict.
- Add the closed `BirthProtocols` projection over the existing staged-birth
  algebra so consumers can traverse concrete behavior leaves,
  `ChildChoice` alternatives, and transitive births without reclassifying
  upstream types or inspecting send destinations.

### Changed

- Clarify and test that `Behavior::Protocol` remains the sole canonical hosting
  identity through typed delivery and birth installation. Distinct semantic
  child roles or concrete behaviors may share that protocol without creating
  role-keyed storage identities.

## [0.13.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.12.1...bombay-behavior-v0.13.0) - 2026-08-19

### Added

- *(actors)* add lifecycle topology templates ([#49](https://github.com/devrandom-labs/bombay-behavior/pull/49))

### Other

- Strengthen foundational value contract tests ([#51](https://github.com/devrandom-labs/bombay-behavior/pull/51))

### Added

- Add `EventLayer`, `InjectEvent`, `Here`, `Inside`, and `Ingress` as the
  structural, statically selected algebra for interpreter-originated inputs.
  Equal payload types at nested layers remain distinct capabilities and
  unsupported paths fail to compile.
- Add `Behavior::Protocol`, `BehaviorAddr`, and `BehaviorMessage` so public
  destination identity is orthogonal to the current behavior implementation,
  internal event algebra, and explicit effects.
- Add `MessageProtocol<A, M>` as the zero-state structural endpoint for public
  message signatures that have no nominal actor template.

- Extend the single `#[behavior]` authoring macro with nominal heterogeneous
  send products, typed lane selectors, closed `Children`/`ChildChoice` birth
  products, and capability-denying defaults.

- Add `InstallBirth` and `DispatchBirth` as the statically dispatched
  interpreter contract for closed heterogeneous creation products.
- Implement `DispatchBirth` for every concrete `Behavior`, so homogeneous
  `Births<C>` and recursive `ChildChoice` sums share the same interpreter leg.
- Add `Children` and `ChildChoice` as the ordered heterogeneous creation
  product and its closed, generic child sum, without procedural generation.
- Require `InstallBirth` and `DispatchBirth` to return `Send` futures so
  recursive runtime drivers can remain eligible for thread-safe spawning.

### Changed

- Remove the redundant `#[actor]` authoring macro; the capability-free
  `#[behavior]` form now covers that subset without a second generated path.

- Remove payload-driven `EventInput`/`RouteInput` routing. Event ownership is
  now selected by a concrete compile-time path and never discovered by
  searching nested behavior types.
- Remove recursive `SendInput` forwarding into structurally nested send
  products. `SendLayer` exposes emission only through its owned lane; products
  with several application effects must provide nominal, semantically named
  lanes instead of making callers select effects by an `Inner<Path>` nesting
  position. The recursive forwarding recorded for 0.9.2 is historical and is
  not part of the current API.
- Remove `Protocol` as a `Behavior` supertrait. `Recipient<P>` and
  `Delivery<P>` now require only the stable public protocol, while activation,
  creation, wrapping, and interpretation project it through
  `Behavior::Protocol`.

- Move reusable actors, protocols, composition, and worker pools to the new
  `bombay-behavior-actors` package, leaving this package focused on the typed
  behavior boundary and explicit transition effects.
- Make the terminal alternative of `become` a payload-free `Stopped` marker;
  lifecycle, supervision, collection, and runtime-failure provenance no longer
  appears in the foundational behavior API.

## [0.12.1](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.12.0...bombay-behavior-v0.12.1) - 2026-08-15

### Other

- Test foundational behavior value contracts ([#48](https://github.com/devrandom-labs/bombay-behavior/pull/48))

## [0.11.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.10.0...bombay-behavior-v0.11.0) - 2026-08-15

### Other

- Refactor behavior algebra and typed lifecycle ([#43](https://github.com/devrandom-labs/bombay-behavior/pull/43))

## [0.10.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.9.5...bombay-behavior-v0.10.0) - 2026-08-14

### Added

- *(behavior)* type sends by destination protocol ([#41](https://github.com/devrandom-labs/bombay-behavior/pull/41))

## [0.9.5](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.9.4...bombay-behavior-v0.9.5) - 2026-08-13

### Added

- add typed worker pools and nominal behaviors ([#37](https://github.com/devrandom-labs/bombay-behavior/pull/37))

### Other

- *(behavior)* restore mutation gate ([#40](https://github.com/devrandom-labs/bombay-behavior/pull/40))
- *(bombay-behavior)* release v0.9.4 ([#35](https://github.com/devrandom-labs/bombay-behavior/pull/35))

### Added

- index `Recipient` and `Delivery` by the concrete destination `Behavior`, so
  protocols sharing an address namespace and payload remain statically
  distinct and runtimes can derive topology without endpoint aliases or
  dynamic registries
- make `Handler`/`Pure` carry their complete send effects instead of deriving
  an ambiguous delivery lane from an outbound payload type

- add a pure typed bounded FIFO worker pool with stable supervised workers,
  explicit admission and interruption outcomes, exact assignment correlation,
  independent model/property tests, compile-fail coverage, and a stateful fuzz
  target
- add `ReplacementResolution` as a consumer-facing, interpreter-neutral
  projection of explicit replacement provenance and installation outcome
- add `#[behavior]` for nominal user-message behaviors while preserving normal
  inherent `&mut self` methods, generics, state, and explicit protocol types
- add `KeyedWorkerPool` with persistent stable-slot affinity, explicit
  future-only rebalancing, payload-returning refusal, model/property tests, and
  stateful fuzz coverage
- harden pool ownership with zero-worker rejection, per-affinity retirement,
  precommitted dispatch copies, captured static selectors, named response and
  assignment lanes, and adversarial panic/retirement tests
- make `#[behavior]` and `workers!` expansions resolve renamed
  `bombay-behavior` dependencies

## [0.9.4](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.9.3...bombay-behavior-v0.9.4) - 2026-08-12

### Other

- Expose pure nested behavior transition delegation ([#34](https://github.com/devrandom-labs/bombay-behavior/pull/34))

### Added

- add canonical exact-once nested behavior transition delegation for semantic
  wrappers, keeping top-level runtime execution distinct

## [0.9.3](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.9.2...bombay-behavior-v0.9.3) - 2026-08-11

### Added

- add concrete behavior function adapter ([#32](https://github.com/devrandom-labs/bombay-behavior/pull/32))

## [0.9.2](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.9.1...bombay-behavior-v0.9.2) - 2026-08-11

### Other

- Add recursive typed send forwarding ([#29](https://github.com/devrandom-labs/bombay-behavior/pull/29))

### Added

- add recursive typed `SendInput` forwarding through `SendEffects`, allowing
  callers to select arbitrarily nested send lanes with `Own` and `Inner<Path>`
  without positional field mutation

## [0.9.1](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.9.0...bombay-behavior-v0.9.1) - 2026-08-10

### Other

- Add typed peer observation cancellation ([#27](https://github.com/devrandom-labs/bombay-behavior/pull/27))

### Added

- add the pure `UnwatchPeer` cancellation request and define authoritative
  already-stopped resolution through the existing `ObservePeer` / `PeerStopped`
  protocol

### Changed

- define rejected same-action child observations as inert while preserving the
  matching typed creation rejection

## [0.9.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.8.2...bombay-behavior-v0.9.0) - 2026-08-10

### Other

- Refactor behavior core into pure typed folds ([#25](https://github.com/devrandom-labs/bombay-behavior/pull/25))

### Added

- add typed creation-result observation so a behavior can distinguish a staged
  creation request from successful installation or explicit rejection
- add explicit incarnation, supervised-fleet, restart-admission, and timer
  lifecycle domains with independently testable transitions
- add canonical constructors and lossless conversions for protocol events,
  lifecycle reports, routes, actions, and named effect products

### Changed

- replacement creation provenance now names the exact prior incarnation, and
  supervised proxies remain unroutable until installation is committed
- supervision effect lanes are named by meaning instead of exposed through
  positional `SendEffects` nesting

## [0.8.2](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.8.1...bombay-behavior-v0.8.2) - 2026-08-09

### Other

- Ground the behavior algebra in actor research ([#23](https://github.com/devrandom-labs/bombay-behavior/pull/23))

## [0.8.1](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.8.0...bombay-behavior-v0.8.1) - 2026-08-08

### Other

- *(bombay-behavior)* release v0.8.0 ([#21](https://github.com/devrandom-labs/bombay-behavior/pull/21))

## [0.8.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.7.0...bombay-behavior-v0.8.0) - 2026-08-08

### Other

- Add pure receive-timeout behavior ([#20](https://github.com/devrandom-labs/bombay-behavior/pull/20))

## [0.7.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.6.0...bombay-behavior-v0.7.0) - 2026-08-08

### Other

- Distill creation provenance and behavior algebra ([#18](https://github.com/devrandom-labs/bombay-behavior/pull/18))

## [0.6.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.5.1...bombay-behavior-v0.6.0) - 2026-08-07

### Other

- Add typed supervision failure reactions ([#16](https://github.com/devrandom-labs/bombay-behavior/pull/16))

### Added

- add explicit `CreationKind` provenance so interpreters can distinguish an
  ordinary fresh birth from a fresh replacement incarnation after installation
- add exhaustive supervision-failure reasons and a pure configurable reaction
  that can retire a failed slot or stop for ordinary parent observation

### Changed

- make `Behavior` return its declared `Actions` algebra directly, removing the
  unconstrained `Effect` and `Done` associated-type escape seats
- centralize interpreter-originated event and service vocabulary in a neutral
  protocol layer while retaining concrete wrapper event sums

## [0.5.1](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.5.0...bombay-behavior-v0.5.1) - 2026-08-07

### Other

- Add typed graceful shutdown behavior ([#13](https://github.com/devrandom-labs/bombay-behavior/pull/13))

## [0.5.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.4.0...bombay-behavior-v0.5.0) - 2026-08-07

### Other

- Preserve proxy identity across worker restarts ([#12](https://github.com/devrandom-labs/bombay-behavior/pull/12))
- release v0.3.1 ([#9](https://github.com/devrandom-labs/bombay-behavior/pull/9))

## [0.4.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.3.0...bombay-behavior-v0.4.0) - 2026-08-07

### Added

- separate local service sends ([#10](https://github.com/devrandom-labs/bombay-behavior/pull/10))

### Other

- *(bombay-behavior)* release v0.3.0 ([#8](https://github.com/devrandom-labs/bombay-behavior/pull/8))

### Changed

- separate interpreter-local service requests from ordinary address-routed
  deliveries with the `InterpreterRequests` algebra

## [0.3.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.2.1...bombay-behavior-v0.3.0) - 2026-08-07

### Added

- classify runtime terminal outcomes ([#7](https://github.com/devrandom-labs/bombay-behavior/pull/7))

### Added

- classify fatal effect-interpretation failures and executor cancellation as
  distinct abnormal actor outcomes

### Changed

- define that interpreters install one transition's fresh creations before
  interpreting that transition's sends

## [0.2.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-v0.1.0...bombay-behavior-v0.2.0) - 2026-08-07

### Fixed

- distinguish nested timer generations ([#3](https://github.com/devrandom-labs/bombay-behavior/pull/3))

### Other

- release v0.1.0 ([#1](https://github.com/devrandom-labs/bombay-behavior/pull/1))

## [0.1.0](https://github.com/devrandom-labs/bombay-behavior/releases/tag/bombay-behavior-v0.1.0) - 2026-08-07

### Other

- transform project into bombay-behavior
