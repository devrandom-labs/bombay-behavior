//! FSM deferral/replay attacks. The no-drop/no-duplication invariant is
//! black-box observable without a reference model of the drain: every
//! stepped message is either delivered (recorded) exactly once or still
//! held, so `|recorded| + held() == stepped` at every point, and no
//! occurrence is ever recorded twice. The phase machine oscillates so the
//! mid-drain merge (which reorders, but never drops or duplicates) is
//! exercised repeatedly.

use std::collections::HashSet;

use behavior_actors::{Machine, Move};

use behavior_actors::Activate;
use behavior_core::{Actions, MailAddr, Never, NoBirths, Step, User, UserEvent};
use proptest::collection::vec;
use proptest::prelude::*;
use tokio::runtime::Builder;

#[derive(Clone, Copy, PartialEq)]
enum Phase {
    A,
    B,
}

/// Messages are their own unique occurrence ids (`index`), so the machine's
/// recorded trace identifies every delivery exactly.
///
/// - A: `id % 4 == 0` -> Goto(B); `id % 4 == 1` -> Defer; else record.
/// - B: `id % 4 == 2` -> Goto(A); `id % 4 == 1` -> Defer; else record.
type MachineDefinition = Machine<MailAddr, Vec<u64>, u64, Phase, Never>;

fn machine() -> behavior_actors::Active<MachineDefinition> {
    Machine::new(
        Vec::new(),
        Phase::A,
        |phase, seen: &mut Vec<u64>, id: &u64| {
            Ok::<Move<Phase>, Never>(match (phase, id % 4) {
                (Phase::A, 0) => Move::Goto(Phase::B),
                (Phase::B, 2) => Move::Goto(Phase::A),
                (_, 1) => Move::Defer,
                (_, _) => {
                    seen.push(*id);
                    Move::Stay
                }
            })
        },
    )
    .initialize()
    .unwrap()
    .behavior
}

fn assert_no_drop_no_dup(seen: &[u64], held: usize, consumed: usize, stepped: usize) {
    assert_eq!(
        seen.len() + held + consumed,
        stepped,
        "drop or duplication: delivered={} held={} goto-consumed={} stepped={}",
        seen.len(),
        held,
        consumed,
        stepped
    );
    let unique = seen.iter().copied().collect::<HashSet<u64>>();
    assert_eq!(unique.len(), seen.len(), "duplicate delivery: {seen:?}");
}

fn assert_continue(actions: &Actions<MailAddr, Never, Vec<Never>, NoBirths>) {
    assert!(actions.sends.is_empty());
    assert!(actions.creates.is_empty());
    assert!(matches!(actions.become_, Step::Continue));
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 512,
        max_shrink_iters: 100_000,
        ..ProptestConfig::default()
    })]

    #[test]
    fn fsm_never_drops_or_duplicates(ids in vec(any::<u8>(), 0..256)) {
        let _runtime = Builder::new_current_thread().enable_all().build().unwrap();
        let mut machine = machine();
        let mut consumed = 0_usize;
        for (index, _) in ids.iter().enumerate() {
            let id = u64::try_from(index).unwrap();
            // The fresh message is a goto only if its residue is the
            // phase's goto class (0 in A, 2 in B) — observable via phase().
            let goto_class = match machine.definition().phase() {
                Phase::A => 0,
                Phase::B => 2,
            };
            consumed += usize::from(id % 4 == goto_class);
            let actions = machine.transition(User::user(MailAddr(0), id)).unwrap();
            assert_continue(&actions);
            assert_no_drop_no_dup(machine.definition().state(), machine.definition().held(), consumed, index + 1);
        }
    }

    /// A three-phase machine with a third goto class exercises the
    /// mid-drain merge under longer phase chains.
    #[test]
    fn fsm_three_phase_never_drops_or_duplicates(ids in vec(any::<u8>(), 0..256)) {
        #[derive(Clone, Copy, PartialEq)]
        enum Phase3 {
            A,
            B,
            C,
        }
        let machine = Machine::new(Vec::new(), Phase3::A, |phase, seen: &mut Vec<u64>, id: &u64| {
            Ok::<Move<Phase3>, Never>(match (phase, id % 5) {
                (Phase3::A, 0) => Move::Goto(Phase3::B),
                (Phase3::B, 2) => Move::Goto(Phase3::C),
                (Phase3::C, 3) => Move::Goto(Phase3::A),
                (_, 1) => Move::Defer,
                (_, _) => {
                    seen.push(*id);
                    Move::Stay
                }
            })
        });
        let mut machine = machine.initialize().unwrap().behavior;
        let _runtime = Builder::new_current_thread().enable_all().build().unwrap();
        let mut consumed = 0_usize;
        for (index, _) in ids.iter().enumerate() {
            let id = u64::try_from(index).unwrap();
            let goto_class = match machine.definition().phase() {
                Phase3::A => 0,
                Phase3::B => 2,
                Phase3::C => 3,
            };
            consumed += usize::from(id % 5 == goto_class);
            let actions = machine.transition(User::user(MailAddr(0), id)).unwrap();
            assert_continue(&actions);
            assert_no_drop_no_dup(machine.definition().state(), machine.definition().held(), consumed, index + 1);
        }
    }
}

/// Exhaustive small enumeration: every sequence of up to four messages over
/// the four residue classes, with occurrence ids kept unique by construction
/// (`id = index * 4 + residue`).
#[test]
#[allow(
    clippy::items_after_statements,
    reason = "standalone tests follow the proptest! block"
)]
fn fsm_exhaustive_sequences_never_drop_or_duplicate() {
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    const ALPHABET: usize = 4;
    const MAX_LENGTH: usize = 4;

    let mut checked = 0_usize;
    let mut length = 0_usize;
    while length <= MAX_LENGTH {
        let total = ALPHABET.pow(u32::try_from(length).unwrap());
        for code in 0..total {
            let mut machine = machine();
            let mut consumed = 0_usize;
            let mut residues = Vec::with_capacity(length);
            let mut rest = code;
            for _ in 0..length {
                residues.push(rest % ALPHABET);
                rest /= ALPHABET;
            }
            for (index, residue) in residues.into_iter().enumerate() {
                let id = u64::try_from(index * ALPHABET + residue).unwrap();
                let goto_class = match machine.definition().phase() {
                    Phase::A => 0,
                    Phase::B => 2,
                };
                consumed += usize::from(id % 4 == goto_class);
                let actions = runtime
                    .block_on(async { machine.transition(User::user(MailAddr(0), id)) })
                    .unwrap();
                assert_continue(&actions);
                assert_no_drop_no_dup(
                    machine.definition().state(),
                    machine.definition().held(),
                    consumed,
                    index + 1,
                );
            }
            checked += 1;
        }
        length += 1;
    }
    assert_eq!(checked, (1 + ALPHABET + 16 + 64 + 256));
}

/// A `Move::Stop` produced mid-drain propagates the verdict and preserves
/// the remaining batch in held order; the behavior keeps working afterwards.
#[test]
fn fsm_stop_mid_drain_preserves_remaining_batch() {
    #[derive(Clone, Copy, PartialEq)]
    enum Phase {
        P0,
        P1,
    }
    let machine = Machine::new(
        Vec::new(),
        Phase::P0,
        |phase, seen: &mut Vec<u64>, id: &u64| {
            Ok::<Move<Phase>, Never>(match (phase, id % 4) {
                (Phase::P0, 0) => Move::Goto(Phase::P1),
                (Phase::P0, _) | (Phase::P1, 1) => Move::Defer,
                (Phase::P1, 2) => Move::Stop,
                (Phase::P1, _) => {
                    seen.push(*id);
                    Move::Stay
                }
            })
        },
    );
    let mut machine = machine.initialize().unwrap().behavior;
    // Defer ids 1 and 2 in P0; id 0 opens P1 and drains: id 1 re-defers in
    // P1, id 2 stops the drain — id 1 must remain held.
    let deferred = machine.transition(User::user(MailAddr(0), 1)).unwrap();
    assert_continue(&deferred);
    let deferred = machine.transition(User::user(MailAddr(0), 2)).unwrap();
    assert_continue(&deferred);
    let opened = machine.transition(User::user(MailAddr(0), 0)).unwrap();
    assert!(opened.sends.is_empty());
    assert!(opened.creates.is_empty());
    assert!(matches!(opened.become_, Step::Stop(behavior_core::Stopped)));
    assert!(machine.definition().state().is_empty());
    assert_eq!(machine.definition().held(), 1);

    // The behavior is still live: id 3 records in P1.
    let recorded = machine.transition(User::user(MailAddr(0), 3)).unwrap();
    assert_continue(&recorded);
    assert_eq!(machine.definition().state().as_slice(), &[3]);
    assert_eq!(machine.definition().held(), 1);
}

/// `Goto` to the CURRENT phase is a no-op verdict: no drain runs, held
/// messages stay deferred until a real phase change.
#[test]
fn fsm_self_goto_does_not_drain() {
    #[derive(Clone, Copy, PartialEq)]
    enum Phase {
        A,
        B,
    }
    let machine = Machine::new(
        Vec::new(),
        Phase::A,
        |phase, seen: &mut Vec<u64>, id: &u64| {
            Ok::<Move<Phase>, Never>(match (phase, id % 4) {
                (Phase::A, 1) => Move::Defer,
                (Phase::A, 2) => Move::Goto(Phase::B),
                (Phase::A, _) => Move::Goto(Phase::A), // self-goto for 0 and 3
                (Phase::B, _) => {
                    seen.push(*id);
                    Move::Stay
                }
            })
        },
    );
    let mut machine = machine.initialize().unwrap().behavior;
    let deferred = machine.transition(User::user(MailAddr(0), 1)).unwrap();
    assert_continue(&deferred);
    assert_eq!(machine.definition().held(), 1);

    // Self-goto: no phase change, no drain, the deferred message stays.
    let stayed = machine.transition(User::user(MailAddr(0), 3)).unwrap();
    assert_continue(&stayed);
    assert_eq!(machine.definition().held(), 1);
    assert!(machine.definition().state().is_empty());

    // A real phase change drains and replays it.
    let changed = machine.transition(User::user(MailAddr(0), 2)).unwrap();
    assert_continue(&changed);
    assert_eq!(machine.definition().state().as_slice(), &[1]);
    assert_eq!(machine.definition().held(), 0);
}

#[test]
fn deferred_input_rejoins_before_the_remaining_drain_batch() {
    #[derive(Clone, Copy, PartialEq)]
    enum DrainPhase {
        Closed,
        Replaying,
        Open,
    }

    #[derive(Clone, Copy)]
    enum Input {
        First,
        Opens,
        Last,
        BeginReplay,
    }

    let machine = Machine::new(
        Vec::new(),
        DrainPhase::Closed,
        |phase, seen: &mut Vec<char>, input| {
            Ok::<Move<DrainPhase>, Never>(match (phase, input) {
                (DrainPhase::Closed, Input::BeginReplay) => Move::Goto(DrainPhase::Replaying),
                (DrainPhase::Closed, _) | (DrainPhase::Replaying, Input::First) => Move::Defer,
                (DrainPhase::Replaying, Input::Opens) => Move::Goto(DrainPhase::Open),
                (DrainPhase::Open, Input::First) => {
                    seen.push('a');
                    Move::Stay
                }
                (DrainPhase::Open, Input::Last) => {
                    seen.push('c');
                    Move::Stay
                }
                (_, _) => Move::Stay,
            })
        },
    );
    let mut machine = machine.initialize().unwrap().behavior;

    for input in [Input::First, Input::Opens, Input::Last] {
        let actions = machine.transition(User::new(MailAddr(0), input)).unwrap();
        assert_continue(&actions);
    }
    let replayed = machine
        .transition(User::new(MailAddr(0), Input::BeginReplay))
        .unwrap();
    assert_continue(&replayed);

    assert_eq!(machine.definition().state(), &['a', 'c']);
    assert_eq!(machine.definition().held(), 0);
}
