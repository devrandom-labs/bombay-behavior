# Keyed pool

Status: `feature-complete` locally. The aggregate implementation and both bounded independent
models are executable. Separate retained stateful targets isolate binding
management from assignment/retirement custody. The `keyed_pool` mutation
campaign covers every source file under `pool/keyed`, while `pool_worker` and
`worker_foundations` cover the queue, worker, policy, and restart modules both
pools share. None of these campaigns has a surviving or
timed-out candidate. Their reviewed floors in
`mutants/actors` record the caught candidates of each
function and the functions whose candidates do not compile. Final campaign
audits and Bombay root custody remain open.

Production includes canonical construction, pre-ready admission,
generation-exact binding management, exact successful direct-worker startup,
role-local dispatch, both accepted-delivery/completion orders, foreign
completion rejection, exact busy-worker interruption, permanent role
extraction, rejected-delivery authority reunion, worker quarantine, direct
worker preparation, immediate and delayed replacement release, exact restart
schedule/timer correlation, and shutdown custody for creating, initializing,
waiting for startup capacity, initializing, ready, busy, quarantined, waiting
for the recovery source, preparing, scheduling a restart, and waiting for its
timer. Unresolved initialization reports remain correlated during drain and
settle into diagnostics rather than being dropped when the worker exits. Forced
retirement retains the unchanged unresolved worker roster and
exact cause in the final concrete behavior; a non-cloneable pending worker
value proves that custody survives `Step::Stop`. Generic settlement and FIFO's
complete direct-worker consumer are retained, and Bombay owns the documented
transfer of final behavior and actions through its retirement barrier. The
private diagnostic-cause sum carries a checked dead-code expectation because
the selected custodian receives it intact; KeyedPool does not expose lifecycle
internals merely to make the producer inspect them. The
complete transition law is owned only by
[`actor-laws/keyed-pool.md`](actor-laws/keyed-pool.md).

## Responsibility

`KeyedPool` owns direct workers, one bounded queue per semantic role, stable
future-admission affinity, bounded bindings, non-reused binding generations,
exact generation-or-current-absence management expectations, rebalance/unbind,
assignment and completion, permanent role retirement/binding removal, exactly
one terminal customer outcome per accepted job, and complete shutdown drain.

It has no global FIFO queue, circular selector, stable proxy, or supervisor. It
is neither a wrapper nor mode of `FifoPool`.

## Collaboration and policy

Fresh worker allocation is the actor-model law. Concrete key selection,
binding capacity, fresh global generation, same-role rebalance semantics,
immutable admitted affinity, per-role admission, and automatic binding
extraction are deliberate keyed-pool policies.

The binding table solely owns each retained key. Accepted work retains only
opaque generation/role evidence and its immutable admitted role. Unbind or
rebalance affects future admission; it cannot retarget queued, assigned, or
retried work. Permanent role unavailability removes every binding and returns
all role-owned work in one transition. Temporary recovery retains bindings. A
role that cannot recover becomes unavailable when its worker stops or fails
before it is ready, even if the pool still waits for that worker.

Construction keeps the factory, ordered roster and key selector separate from
simultaneous policy choices:

```rust,ignore
behavior_actors::pool::keyed::new(
    factory,
    roles,
    selector,
    behavior_actors::pool::keyed::Config {
        startup,
        recovery,
        backlog,
        bindings,
        dwell,
        shutdown,
        diagnostics,
    },
)
```

An assignment moves the job to the worker without keeping a hidden copy, so
`KeyedPool` accepts non-`Clone` jobs and reports an interrupted active
assignment as `AssignedFailed` without silent re-execution. `dwell` optionally
limits how long an accepted job may wait; a job that reaches the limit returns
as `DwellExceeded`, also while every worker is busy. Every submission therefore
states its `Admission`: when the caller submitted it. `keyed::builder` and
`KeyedPool` also accept custom unsealed `CustomerSink`, `ReplyChannel`,
`LifecycleRoute`, and `DiagnosticRoute` capabilities.

The selector implements `SelectRole<Key, Role>`. A closure does; a named type is
useful when the selection has state or the pool's type must be written.

Preparation refusal returns the original configuration and selector alongside
the factory, prepared prefix, refused role and reason, and untouched suffix.
Successful construction consumes the configuration into existing flat actor
storage; it introduces no runtime allocation or extra policy state.

Permanent and transient recovery keep the source separate from their named
choices:

```rust,ignore
behavior_actors::pool::PoolRecovery::permanent(
    source,
    behavior_actors::pool::RecoveryPolicy { limit, delay, failure },
)
```

`transient(source, policy)` has the same shape. `temporary(failure)`
(`PoolRecovery::<Never>::temporary(failure)` when `Source` is unconstrained) needs no
source value. Construction performs no work and retains the existing flat policy
storage. The limit, release timing and failure reaction remain independent.

The initial factory is construction-only. `KeyedConstructionRejected` embeds
the shared `InitialWorkerRejection` described in
[`atomic-actor-architecture.md`](engineering/atomic-actor-architecture.md) beside the original selector and `Config`. Permanent and transient recovery use
the same generic one-role worker-source request as FIFO and fixed supervision;
Bombay executes it outside `Behavior`, while KeyedPool owns eligibility, budget,
timing, binding consequences, and topology disposition. Temporary recovery has
no worker source.

FIFO and KeyedPool use one passive direct-worker component for successful child
creation, startup-limit admission, `InitializeWorker` emission, and readiness.
That component cannot inspect a queue or binding and cannot emit `Actions`.
KeyedPool alone selects the correlated role, applies `StartupLimit` across
concurrent `InitializeWorker` initializations, and drains only that role's
oldest queued job when its worker becomes ready. Creation identity and lifecycle
kind are selected once by the shared ordered mapping; the member transition does
not repeat that correlation test.

They also use one direct-worker retirement transition tracking any pending
`InitializeWorker` correlation still awaited during drain; absence means no
initialization report remains pending. An exact stopped initialization joins the
authoritative worker stop with shutdown, while a late or duplicate initialization
report remains complete for the owning pool's diagnostics. This component
chooses no binding, queue, customer, deadline, recovery, or final actor outcome.

FIFO and KeyedPool now also consume the same private `AssignedJob` join. A
completion received before its delivery receipt remains attached to the
assignment; the exact receipt releases one customer completion. When the
receipt arrives first, the exact completion releases that outcome directly.
Worker identity alone is insufficient: the completion authority must identify
the retained assignment. An exact worker stop fails any already-delivered active
assignment once with `AssignedFailed` (`WorkerStopped`), without silent
re-execution. Role retirement extracts that role's queue and every binding in
the same aggregate transition.

FIFO and KeyedPool also use one private `ForcedRetirementCause`: exhausted
worker-shutdown identifiers, a deadline that was not scheduled with its
complete interpreter result, or the exact elapsed deadline. Each pool still
owns its own unresolved workers, customer extraction, and terminal transition;
there is no common pool or retirement engine.

FIFO and KeyedPool consume the same exact preparation start settlement and
later source-result law. The shared worker value correlates the exact
preparation request through both phases, retains the stopped worker and complete replacement
submission, and changes from waiting for schedule acceptance to waiting for
the exact timer. It cannot choose a role, touch a queue or binding, apply a
failure policy, emit an action, or create a worker. KeyedPool alone serializes
its affine recovery source, applies restart limits and release timing, returns
work, removes bindings when a role becomes permanently unavailable, and selects
role retirement or pool shutdown.

A fully correlated creation failure follows that configured reaction while
returning each affected role's queued jobs, customers and bindings. This
includes initialization failures, unavailable definitions and whole
batch namespace rejection or corruption. Validate the complete batch before
settling any member. Foreign IDs, wrong provenance and replay retain the whole
input; a valid sibling can progress after another role retires. If policy stops
the pool, its existing retirement path settles the remaining batch and preserves
effects already emitted.

`publish_lifecycle(route)` adds one optional lifecycle lane. Its
`PoolLifecycle<Role>` message exposes a borrowed `PoolLifecycleEvent`:

- `RestartAdmitted { role, recovery }`: the restart limit accepted one prepared
  replacement. A refused restart does not publish it. A delayed replacement
  publishes it when it is accepted, not when its timer fires.
- `Restarted { role, recovery }`: that replacement finished startup. An initial
  worker does not publish it, and neither does a worker that finishes a job.
- `RoleRetired { role }`: the pool permanently gave up on the role while it was
  operating. The failed role publishes it under both `RetireRole` and
  `StopPool`. When one creation result fails several roles under `StopPool`,
  only the first of them in declaration order publishes it. Its failure starts
  pool shutdown, which settles the rest.
- `BindingEvicted { generation }`: a pool at binding capacity gave this idle
  binding's place to a new key. A FIFO pool has no bindings and never publishes
  it.

`recovery` counts the replacements admitted for that role, starting at one. It
keeps counting when the restart window moves. Pool shutdown retires every
remaining role without publishing anything, whether shutdown was requested or
`StopPool` caused it. `FixedSupervisor` is silent on requested shutdown too, but
unlike the pools it also publishes no retirement when its own stop reaction
applies. Without `publish_lifecycle` the route type is `Infallible`, the lane is
`NoSends`, and the pool clones and sends nothing.

`keyed::builder` configures `publish_lifecycle`, `with_customer`, and
`with_replies` before building, while `keyed::new` constructs the default
capability choices directly and supports `.publish_lifecycle(route)` and
`.with_replies::<Replies>()` before initialization.

A replacement that stops before it is ready does not publish `Restarted`. While
the pool still waits for that worker's creation or initialization
report, it keeps the stop until the report returns; a stop during initialization
releases the worker's startup slot at once so the next waiting role in
declaration order can begin initialization. When the report returns, its owned
values go to diagnostics and the role recovers or retires as it does after any
other stop. A readiness report that arrives after the stop does not make the
role ready or release a second startup slot. A worker waiting for a startup slot
owes no report, so its stop starts recovery at once.

During that wait the role accepts queued jobs and new bindings only if the
recovery policy will replace the worker. Otherwise the stop closes the role in
the same transition: every queued job returns with `RolePermanentlyUnavailable`,
every binding is removed with its own diagnostic, later submissions are rejected
with `RoleUnavailable` and rebalances with `TargetUnavailable`. The role
publishes `RoleRetired` when the report returns, and has nothing left to return
then.

A failed start without a prior stop does not retire an installed worker by
assertion. When initialization effects are rejected, the pool sends the returned
values to diagnostics, frees the startup slot for the next waiting role, and
requests exact worker shutdown.
Recovery or retirement begins only after both the shutdown settlement and the
exact worker exit arrive.

That drain keeps the role open as long as recovery may still replace the
worker, and the replacement serves the jobs accepted meanwhile. The exact exit
decides, as for any other stop:

- Permanent recovery replaces the worker, so the role stays open.
- Temporary recovery does not, so the failed start closes the role at once.
- Transient recovery replaces a crashed worker but not one that exits normally.
  The role stays open until the exit arrives, and a normal exit closes it.

Rejected delivery returns the complete assignment to the shared authority
reunion. An exact return restores the existing customer obligation to its
original role queue at its immutable admission order, then quarantines that
worker. This worker was ready, so the drain above does not apply. The role keeps
its jobs and bindings but remains unavailable until both the shutdown response
and the exact worker exit arrive in either order. Only then may recovery or permanent
role retirement begin. A returned assignment that contradicts an already
received completion returns the customer obligation once, preserves both
contradictory inputs in diagnostics, and drains the pool.

The independent `keyed_model` checks two keys/roles, zero and one capacities,
all eligibility classes, exact management expectations, immutable affinity,
every delivery/completion/stop permutation, retry order, retirement, shutdown,
22,621 bounded prefixes, and five deliberate inversions in debug and optimized
builds. The production `keyed_binding_sequences` fuzz target separately drives
only management commands through the real aggregate. Its scenario stores one
absent-or-bound value, issued and stale generations, and one foreign generation;
it owns no assignment, customer, or worker-retirement state. Five thousand
development and five thousand optimized inputs preserve same-role stability,
role-changing and post-unbind freshness, exact stale rejection, and foreign
generation rejection.

The separate `keyed_assignment_sequences` target begins with one ready worker
and one accepted binding, then drives accepted or rejected delivery, completion,
exact and foreign stops, shutdown settlement, and replay. Five thousand
development and five thousand optimized sequences preserve the original job,
payload or result, role, generation, logical customer, and one terminal outcome.
Its model retains the current post-stop phase because a late receipt can release
terminal custody, and permits `ReturnedQueued` when rejected delivery restores
an assignment to its admitted role immediately before that role retires. It
delivers no input after `Step::Stop`, matching the interpreter lifecycle law.

## Realization gate

Canonical construction, submission, management, outcomes, and worker completion
syntax are owned by [`atomic-actor-devx.md`](engineering/atomic-actor-devx.md). The exact
production-source binding harness proves final-generation issuance, permanent
exhaustion without wrap, complete rejected-key return, and preservation of an
existing binding when rebinding cannot issue a generation. Real aggregate
traces now cover shutdown from every reachable direct-worker and recovery
phase, including startup-capacity and recovery-source waiters. A separate
account-directory model now matches the production aggregate's automatic and
explicit binding, capacity rejection and release, same-role preservation,
cross-role generation, stale expectation, and unbind results without reading
production state. The same independent customer-custody model now compares all
24 delivery-acceptance, completion, exact-exit, and shutdown orders against FIFO
and KeyedPool. The keyed adapter also proves that every customer outcome retains
the original binding generation and role. Recovery/shutdown parity is now
closed by direct public traces: concurrent failures serialize the one recovery
source in role order; every accepted, rejected, corrupt, or unattempted worker
preparation and restart-schedule result returned after shutdown emits no new
worker work; an accepted restart timer is cancelled; and accepted or rejected
worker shutdown settlement reunites with the exact worker exit in either order.
The separate workshop oracle checks the same ownership equations and explores
22,621 generated recovery/shutdown prefixes in debug and optimized builds. It
uses no production state projection or second actor transition. Bombay's
separately documented root transfer remains an upstream integration
requirement.

No generic pool engine, optional key, selector mode, cloned key evidence,
generation inference, permanent tombstone, stable proxy, structural completion
route, helper alias, or compatibility spelling may enter the replacement.
Repository-wide verification status and remaining gates are owned by
[`atomic-actor-verification.md`](engineering/atomic-actor-verification.md).
