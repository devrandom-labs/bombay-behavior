# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.18.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.17.0...bombay-behavior-macros-v0.18.0) - 2026-12-29

### Added

- [**breaking**] Batcher, RateLimiter, FairQueue, DwellPolicy, LRU KeyedPool, PubSub cleanup, and supervision hardening (v0.37.0) ([#151](https://github.com/devrandom-labs/bombay-behavior/pull/151))

## [0.17.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.16.1...bombay-behavior-macros-v0.17.0) - 2026-12-26

### Added

- *(behavior,macros)* [**breaking**] add SumBehavior, EventPath::Then/Routed, rename #[derive(Sends)], and bump Rust 1.99.0 ([#146](https://github.com/devrandom-labs/bombay-behavior/pull/146))

### Other

- *(release)* preserve historical 0.15 SendProduct fixture and verify packaged Sends archive ([#149](https://github.com/devrandom-labs/bombay-behavior/pull/149))

## [0.16.1](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.16.0...bombay-behavior-macros-v0.16.1) - 2026-12-04

### Fixed

- `#[pool_worker]` allows Clippy lints implied by the standard signature
  of generated transitions. ([#128](https://github.com/devrandom-labs/bombay-behavior/pull/128))

## [0.16.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.15.0...bombay-behavior-macros-v0.16.0) - 2026-10-17

### Fixed

- *(effects)* [**breaking**] infer request lanes through generic send products ([#113](https://github.com/devrandom-labs/bombay-behavior/pull/113))

- Generated send contracts avoid capturing caller parameters and referenced
  type names, including raw names and already occupied fallback names.
  `SendProduct` and nominal actor lanes keep their existing public spellings,
  bounds, insertion, interpretation and settlement contracts. Callers need no
  renaming or migration for this fix.

- Generic `SendProduct` derives preserve inferred `with_send` insertion through
  nested fields and wrappers. Repeated or aliased request capabilities still
  require explicit selection; absent capabilities remain unavailable. No
  payload `Clone` or thread-transfer bound is added. Nominal actor lane tags,
  interpretation order and complete settlement custody are unchanged.
  Remove manual `SendInput` implementations that overlap the new generated
  field witnesses.

## [0.15.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.14.2...bombay-behavior-macros-v0.15.0) - 2026-10-16

### Breaking

- Generate pool-worker completion requests through the public `pool` owner.
  Pair this macro version with Actors0.27; Actors0.26 continues using the
  compatible0.14 macro line and its original `atomic` namespace.
  ([#98](https://github.com/devrandom-labs/bombay-behavior/pull/98))

## [0.14.2](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.14.1...bombay-behavior-macros-v0.14.2) - 2026-10-13

### Fixed

- Derive empty creation capability from the declared birth alias. Pure aliases
  initialize without structural birth annotations; genuine creation still
  requires the existing interpreter proof ([#91](https://github.com/devrandom-labs/bombay-behavior/pull/91)).

## [0.14.1](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.14.0...bombay-behavior-macros-v0.14.1) - 2026-10-11

### Fixed

- resolve facade actor and worker macros in rustdoc

## [0.14.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.13.1...bombay-behavior-macros-v0.14.0) - 2026-10-08

### Fixed

- *(behavior)* [**breaking**] preserve exact receiving custody ([#86](https://github.com/devrandom-labs/bombay-behavior/pull/86))

### Changed

- **Breaking:** generated send, creation and action interpretation uses the new borrowed-producer receiving contracts. These expansions require the matching new Core and Actors release; they are incompatible with the published 0.22 algebra.

## [0.13.1](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.13.0...bombay-behavior-macros-v0.13.1) - 2026-10-03

### Other

- use shorthand in generated settlements ([#80](https://github.com/devrandom-labs/bombay-behavior/pull/80))

## [0.13.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.12.0...bombay-behavior-macros-v0.13.0) - 2026-09-30

### Added

- *(behavior)* [**breaking**] complete interpreter ownership and repository quality repairs

### Other

- *(behavior)* prove the Bombay stop shape; fix(macros): facade-first Actors resolution ([#68](https://github.com/devrandom-labs/bombay-behavior/pull/68))

## [0.12.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.11.6...bombay-behavior-macros-v0.12.0) - 2026-09-17

### Added

- [**breaking**] preserve generated creation settlements ([#64](https://github.com/devrandom-labs/bombay-behavior/pull/64))

### Added

- Require each real `#[behavior]` birth declaration to choose
  `creation_settlements = return_to_creator` or
  `creation_settlements = retain_for_retirement`; explicit `NoBirths` remains
  policy-free.

### Fixed

- Resolve `#[pool_worker]` Actors types from the `bombay-rs` facade root,
  including renamed facade dependencies and facade sibling targets. A direct
  `bombay-behavior-actors` dependency remains the fallback when no facade is
  present, so expansions agree with the facade-path catalogue the consumer
  imports even when both dependencies resolve to different revisions.

## [0.11.6](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.11.5...bombay-behavior-macros-v0.11.6) - 2026-09-16

### Fixed

- complete settlement custody contract ([#62](https://github.com/devrandom-labs/bombay-behavior/pull/62))

### Fixed

- Generate one-at-a-time source-settlement custody for named request products,
  preserving declared field order and every untouched suffix field.

## [0.11.5](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.11.4...bombay-behavior-macros-v0.11.5) - 2026-09-15

### Other

- Prepare crates for release and remove redundant public API ([#57](https://github.com/devrandom-labs/bombay-behavior/pull/57)) ([#57](https://github.com/devrandom-labs/bombay-behavior/pull/57))

### Changed

- Publish a crate-specific README and both license texts with the package.
- Resolve `#[pool_worker]` foundational algebra through the direct
  `bombay-behavior` dependency while retaining pool protocol values under
  `bombay-behavior-actors`.

## [0.11.4](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.11.3...bombay-behavior-macros-v0.11.4) - 2026-08-21

### Added

- Generate `ChildOccurrence<Parent>` metadata beside every nominal
  `ChildRole<Parent>`, allowing the sealed Behavior resolver to recover the
  exact child and structural position through topology-transparent wrappers.

## [0.11.3](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.11.2...bombay-behavior-macros-v0.11.3) - 2026-08-21

### Other

- add typed child topology roles and routes ([#52](https://github.com/devrandom-labs/bombay-behavior/pull/52))

### Fixed

- Resolve an unrenamed `bombay-rs` façade dependency through its actual
  `bombay` library target while preserving explicit dependency renames.

### Added

- Generate nominal child routes for every named `births` declaration.
- Generate inhabited `ActorChild::Role` selectors and exact parent/child role
  proofs, including their structural closed-sum positions, from the same named
  `births` declaration.
- Generate one actor-specific actions extension trait whose `send_lane`
  methods reuse Behavior's `AppendSend` capability and existing nominal lane
  proofs.

## [0.11.2](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.11.1...bombay-behavior-macros-v0.11.2) - 2026-08-19

### Added

- *(actors)* add lifecycle topology templates ([#49](https://github.com/devrandom-labs/bombay-behavior/pull/49))

### Added

- Extend the single `#[behavior]` attribute with named `sends = { ... }` and
  `births = { ... }` declarations. It generates nominal send products, unique
  typed lane selectors, structural interpretation, and closed `ChildChoice`
  products while leaving exact `Actions` construction in authored methods.
- Generate the actor template's nominal `Protocol` and bind
  `Behavior::Protocol = Self`, keeping public identity distinct from generated
  event/effect wiring.

- Resolve generated paths through either a direct `bombay-behavior` dependency
  or the `bombay-rs` façade, including Cargo dependency renames; a direct
  dependency takes precedence when both are present.

### Removed

- Remove the narrower `#[actor]` attribute. Capability-free behaviors use the
  safe `#[behavior(addr = ..., message = ...)]` defaults instead.
- Remove the unreleased `#[births]` attribute. The foundational `Children`
  product and generic `ChildChoice` dispatch provide heterogeneous creation
  without per-application procedural generation.
- Remove `workers!` and the unreleased `#[behavior_stack]` experiment. The
  remaining attributes generate only nominal behavior wiring.

## [0.11.1](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.11.0...bombay-behavior-macros-v0.11.1) - 2026-08-15

### Other

- Split and complete the reusable behavior actor catalogue ([#45](https://github.com/devrandom-labs/bombay-behavior/pull/45))

## [0.11.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.10.0...bombay-behavior-macros-v0.11.0) - 2026-08-15

### Other

- Refactor behavior algebra and typed lifecycle ([#43](https://github.com/devrandom-labs/bombay-behavior/pull/43))

## [0.9.5](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.9.4...bombay-behavior-macros-v0.9.5) - 2026-08-13

### Added

- add typed worker pools and nominal behaviors ([#37](https://github.com/devrandom-labs/bombay-behavior/pull/37))

## [0.9.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.8.2...bombay-behavior-macros-v0.9.0) - 2026-08-10

### Other

- Refactor behavior core into pure typed folds ([#25](https://github.com/devrandom-labs/bombay-behavior/pull/25))

## [0.7.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.6.0...bombay-behavior-macros-v0.7.0) - 2026-08-08

### Other

- Distill creation provenance and behavior algebra ([#18](https://github.com/devrandom-labs/bombay-behavior/pull/18))

## [0.2.1](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.2.0...bombay-behavior-macros-v0.2.1) - 2026-08-07

### Other

- release v0.2.0 ([#5](https://github.com/devrandom-labs/bombay-behavior/pull/5))

## [0.2.0](https://github.com/devrandom-labs/bombay-behavior/compare/bombay-behavior-macros-v0.1.0...bombay-behavior-macros-v0.2.0) - 2026-08-07

### Other

- release v0.2.0 ([#4](https://github.com/devrandom-labs/bombay-behavior/pull/4))
