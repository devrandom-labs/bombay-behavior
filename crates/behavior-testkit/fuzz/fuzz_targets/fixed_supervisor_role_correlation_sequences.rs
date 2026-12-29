#![no_main]
#![allow(
    clippy::type_complexity,
    reason = "the target keeps the actual inferred FixedSupervisor composition visible"
)]
//! Three simultaneous recoveries preserve exact role ownership under noisy returns.

mod proxy_control;
#[path = "fixed_supervisor/roster.rs"]
mod roster;
mod stable_proxy;

use core::convert::Infallible;
use core::ops::ControlFlow;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use behavior_actors::composition::replies::MixedReplies;
use behavior_actors::diagnostic::DiagnosticAction;
use behavior_actors::proxy::{ProxyControl, ProxyInputReceipt, ProxyOutcome, StableProxy};
use behavior_actors::supervisor::roster::{
    CapabilityResult, FixedCommand, FixedDiagnostic, FixedSupervisor, FixedSupervisorEvent,
    Recovery, RecoveryPolicy, Strategy, UnavailablePhase,
};
use behavior_actors::worker::WorkerSource;
use behavior_actors::worker::{
    ImmediateStartup, RestartLimit, RestartRelease, WorkerAttempt, WorkerSubmission,
};
use behavior_actors::{Active, ReplyDelivery};
use behavior_core::{
    ActionItemResult, ChildReport, CreationId, EstablishedActor, EstablishedRecipient,
    ItemSettlement, MessageProtocol, Never, Recipient, SettledItem, Step,
};
use libfuzzer_sys::fuzz_target;
use proxy_control::admit_proxy_operation;
use roster::{ReadyMember, Role, ready_three_role_roster};
use stable_proxy::{RuntimeAddress, Worker, WorkerEndpoint, start_ready_worker, worker_stopped};

const ROLES: [Role; 3] = [Role::Search, Role::Index, Role::Spellcheck];

struct Workshop;

impl WorkerSource<Role, Worker, ImmediateStartup> for Workshop {
    type WorkerRejection = Never;
    type SourceRejection = Never;
}

struct PendingRecovery {
    proxy_id: CreationId,
    proxy: Active<StableProxy<Worker, ImmediateStartup>>,
    previous: WorkerAttempt,
    work: ReplacementWork,
}

enum ReplacementWork {
    AwaitingDelivery {
        control: ProxyControl<Worker, ImmediateStartup>,
        receipt: ProxyInputReceipt<Worker, ImmediateStartup>,
    },
    AwaitingReport(ProxyOutcome<Worker, ImmediateStartup>),
    Ready,
}

#[derive(Clone, Copy)]
enum ReportSource {
    OwnProxy,
    OtherProxy(Role),
}

#[derive(Clone, Copy)]
enum RecoveryInput {
    ReturnReceipt(Role),
    ReturnReport { role: Role, source: ReportSource },
    RepeatWorkerStop(Role),
    QueryCapabilities,
}

enum ExpectedCapability {
    Recovering,
    Ready,
}

impl RecoveryInput {
    fn from_bytes(bytes: &[u8]) -> Self {
        let role = role_from_byte(bytes[1]);
        match bytes[0] % 4 {
            0 => Self::ReturnReceipt(role),
            1 => Self::ReturnReport {
                role,
                source: match bytes[2] % 3 {
                    0 => ReportSource::OwnProxy,
                    1 => ReportSource::OtherProxy(next_role(role)),
                    _ => ReportSource::OtherProxy(previous_role(role)),
                },
            },
            2 => Self::RepeatWorkerStop(role),
            _ => Self::QueryCapabilities,
        }
    }
}

fn role_from_byte(byte: u8) -> Role {
    match byte % 3 {
        0 => Role::Search,
        1 => Role::Index,
        _ => Role::Spellcheck,
    }
}

const fn next_role(role: Role) -> Role {
    match role {
        Role::Search => Role::Index,
        Role::Index => Role::Spellcheck,
        Role::Spellcheck => Role::Search,
    }
}

const fn previous_role(role: Role) -> Role {
    match role {
        Role::Search => Role::Spellcheck,
        Role::Index => Role::Search,
        Role::Spellcheck => Role::Index,
    }
}

fn begin_recovery(
    supervisor: &mut Active<
        FixedSupervisor<
            Role,
            Worker,
            ImmediateStartup,
            Workshop,
            EstablishedRecipient<
                MessageProtocol<
                    RuntimeAddress,
                    FixedDiagnostic<
                        Role,
                        Worker,
                        ImmediateStartup,
                        Workshop,
                        MixedReplies,
                        MixedReplies,
                    >,
                >,
            >,
            Infallible,
            MixedReplies,
            MixedReplies,
        >,
    >,
    mut member: ReadyMember,
    successor: u8,
) -> PendingRecovery {
    let stopped = member
        .proxy
        .on(worker_stopped(member.worker.creation()))
        .expect("the actual worker stop reaches its stable proxy");
    let report = stopped
        .sends
        .owner_outcomes
        .into_requests()
        .pop()
        .expect("the stable proxy reports its exact worker stop")
        .into_inner();
    let preparing = supervisor
        .on(ChildReport::new(member.proxy_id, report, Instant::now()))
        .unwrap_or_else(|_| panic!("the exact worker stop starts one-role recovery"));
    let preparation = match preparing
        .sends
        .worker_preparations
        .into_items()
        .into_iter()
        .map(ActionItemResult::<_>::Unattempted)
        .collect::<Vec<_>>()
        .pop()
        .expect("one-role recovery emits one preparation")
    {
        SettledItem::Unattempted(preparation) => preparation,
        SettledItem::Attempted(_) => panic!("the preparation has not been interpreted"),
    };
    let (receipt, starting) = preparation.start();
    let started = supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationStarted(
            SettledItem::Attempted(ItemSettlement::Accepted(receipt)),
        ))
        .unwrap_or_else(|_| panic!("the exact preparation start is accepted"));
    assert!(started.creates.is_empty());
    let preparation = match starting.accept(WorkerSubmission::immediate(Worker::new(successor))) {
        ControlFlow::Break(preparation) => preparation,
        ControlFlow::Continue(_) => panic!("one selected role needs one worker submission"),
    };
    let admitted = supervisor
        .transition(FixedSupervisorEvent::WorkerPreparationReturned(preparation))
        .unwrap_or_else(|_| panic!("the exact preparation admits one replacement"));
    let operation = match admitted
        .sends
        .proxy_operations
        .into_items()
        .into_iter()
        .map(ActionItemResult::<_>::Unattempted)
        .collect::<Vec<_>>()
        .pop()
        .expect("immediate release emits one replacement")
    {
        SettledItem::Unattempted(operation) => operation,
        SettledItem::Attempted(_) => panic!("the replacement has not been interpreted"),
    };
    let (route, control, receipt) = admit_proxy_operation(
        operation,
        EstablishedActor::<StableProxy<Worker, ImmediateStartup>>::issued(
            stable_proxy::installed_control::InstalledControl::new(WorkerEndpoint),
        ),
    );
    assert_eq!(route, member.proxy_id);
    PendingRecovery {
        proxy_id: member.proxy_id,
        proxy: member.proxy,
        previous: member.worker,
        work: ReplacementWork::AwaitingDelivery { control, receipt },
    }
}

fn proxy_for(recoveries: &BTreeMap<Role, PendingRecovery>, role: Role) -> CreationId {
    recoveries
        .get(&role)
        .map(|recovery| recovery.proxy_id)
        .expect("every modeled role belongs to the roster")
}

fn expected_capability(recovery: &PendingRecovery) -> ExpectedCapability {
    match recovery.work {
        ReplacementWork::AwaitingDelivery { .. } | ReplacementWork::AwaitingReport(_) => {
            ExpectedCapability::Recovering
        }
        ReplacementWork::Ready => ExpectedCapability::Ready,
    }
}

fn assert_capabilities(
    supervisor: &mut Active<
        FixedSupervisor<
            Role,
            Worker,
            ImmediateStartup,
            Workshop,
            EstablishedRecipient<
                MessageProtocol<
                    RuntimeAddress,
                    FixedDiagnostic<
                        Role,
                        Worker,
                        ImmediateStartup,
                        Workshop,
                        MixedReplies,
                        MixedReplies,
                    >,
                >,
            >,
            Infallible,
            MixedReplies,
            MixedReplies,
        >,
    >,
    recoveries: &BTreeMap<Role, PendingRecovery>,
) {
    for role in ROLES {
        let queried = supervisor
            .receive(
                RuntimeAddress,
                FixedCommand::capability(
                    role,
                    Recipient::<MessageProtocol<
                        RuntimeAddress,
                        CapabilityResult<Role, Worker>,
                    >>::global(RuntimeAddress),
                ),
            )
            .unwrap_or_else(|_| panic!("capability lookup is total for each declared role"));
        assert!(matches!(queried.become_, Step::Continue));
        assert!(queried.sends.diagnostics.is_empty());
        let reply = queried
            .sends
            .capability_replies
            .into_deliveries()
            .pop()
            .expect("one capability reply is emitted");
        let ReplyDelivery::Logical(reply) = reply else {
            panic!("the logical query route stays logical")
        };
        match (
            expected_capability(
                recoveries
                    .get(&role)
                    .expect("every declared role has one recovery record"),
            ),
            reply.message,
        ) {
            (
                ExpectedCapability::Recovering,
                CapabilityResult::Unavailable {
                    role: returned,
                    phase: UnavailablePhase::Recovering,
                },
            )
            | (ExpectedCapability::Ready, CapabilityResult::Ready { role: returned, .. }) => {
                assert_eq!(returned, role)
            }
            (ExpectedCapability::Recovering, CapabilityResult::Ready { .. })
            | (ExpectedCapability::Recovering, CapabilityResult::Unavailable { .. })
            | (ExpectedCapability::Recovering, CapabilityResult::UnknownRole { .. })
            | (ExpectedCapability::Ready, CapabilityResult::Unavailable { .. })
            | (ExpectedCapability::Ready, CapabilityResult::UnknownRole { .. }) => {
                panic!("capability disagrees with the role's outstanding recovery values")
            }
        }
    }
}

fn return_receipt(
    supervisor: &mut Active<
        FixedSupervisor<
            Role,
            Worker,
            ImmediateStartup,
            Workshop,
            EstablishedRecipient<
                MessageProtocol<
                    RuntimeAddress,
                    FixedDiagnostic<
                        Role,
                        Worker,
                        ImmediateStartup,
                        Workshop,
                        MixedReplies,
                        MixedReplies,
                    >,
                >,
            >,
            Infallible,
            MixedReplies,
            MixedReplies,
        >,
    >,
    mut recovery: PendingRecovery,
) -> PendingRecovery {
    let (control, receipt) = match recovery.work {
        ReplacementWork::AwaitingDelivery { control, receipt } => (control, receipt),
        work @ (ReplacementWork::AwaitingReport(_) | ReplacementWork::Ready) => {
            recovery.work = work;
            return recovery;
        }
    };
    let accepted = supervisor
        .on(SettledItem::Attempted(ItemSettlement::Accepted(receipt)))
        .unwrap_or_else(|_| panic!("the exact proxy input return advances its recovery"));
    assert!(matches!(accepted.become_, Step::Continue));
    assert!(accepted.sends.diagnostics.is_empty());
    let (_, report) = start_ready_worker(&mut recovery.proxy, control);
    recovery.work = ReplacementWork::AwaitingReport(report);
    recovery
}

fn return_report(
    supervisor: &mut Active<
        FixedSupervisor<
            Role,
            Worker,
            ImmediateStartup,
            Workshop,
            EstablishedRecipient<
                MessageProtocol<
                    RuntimeAddress,
                    FixedDiagnostic<
                        Role,
                        Worker,
                        ImmediateStartup,
                        Workshop,
                        MixedReplies,
                        MixedReplies,
                    >,
                >,
            >,
            Infallible,
            MixedReplies,
            MixedReplies,
        >,
    >,
    mut recovery: PendingRecovery,
) -> PendingRecovery {
    let report = match recovery.work {
        ReplacementWork::AwaitingReport(report) => report,
        work @ (ReplacementWork::AwaitingDelivery { .. } | ReplacementWork::Ready) => {
            recovery.work = work;
            return recovery;
        }
    };
    let accepted = supervisor
        .on(ChildReport::new(recovery.proxy_id, report, Instant::now()))
        .unwrap_or_else(|_| panic!("the exact proxy report advances its recovery"));
    assert!(matches!(accepted.become_, Step::Continue));
    assert!(accepted.sends.diagnostics.is_empty());
    recovery.work = ReplacementWork::Ready;
    recovery
}

fn return_cross_report(
    supervisor: &mut Active<
        FixedSupervisor<
            Role,
            Worker,
            ImmediateStartup,
            Workshop,
            EstablishedRecipient<
                MessageProtocol<
                    RuntimeAddress,
                    FixedDiagnostic<
                        Role,
                        Worker,
                        ImmediateStartup,
                        Workshop,
                        MixedReplies,
                        MixedReplies,
                    >,
                >,
            >,
            Infallible,
            MixedReplies,
            MixedReplies,
        >,
    >,
    source_proxy: CreationId,
    mut recovery: PendingRecovery,
) -> PendingRecovery {
    let report = match recovery.work {
        ReplacementWork::AwaitingReport(report) => report,
        work @ (ReplacementWork::AwaitingDelivery { .. } | ReplacementWork::Ready) => {
            recovery.work = work;
            return recovery;
        }
    };
    let rejected = supervisor
        .on(ChildReport::new(source_proxy, report, Instant::now()))
        .unwrap_or_else(|_| panic!("a cross-sourced report becomes a diagnostic"));
    assert!(matches!(rejected.become_, Step::Continue));
    let mut diagnostics = rejected.sends.diagnostics.into_requests();
    let DiagnosticAction::Deliver {
        diagnostic:
            FixedDiagnostic::UnexpectedInput {
                input: FixedSupervisorEvent::ProxyReported(returned),
            },
        ..
    } = diagnostics
        .pop()
        .expect("the complete cross-sourced report is returned")
    else {
        panic!("cross-sourced replacement keeps its diagnostic meaning")
    };
    assert!(diagnostics.is_empty());
    assert_eq!(returned.child, source_proxy);
    recovery.work = ReplacementWork::AwaitingReport(returned.report);
    recovery
}

fn exercise(inputs: &[u8]) {
    let ready = ready_three_role_roster(Recovery::permanent(
        Workshop,
        RecoveryPolicy {
            strategy: Strategy::OneForOne,
            limit: RestartLimit::new(3, Duration::from_secs(60)),
            delay: RestartRelease::immediate(),
        },
    ));
    let mut supervisor = ready.supervisor;
    let mut recoveries = BTreeMap::new();
    for (successor, member) in (10_u8..).zip(ready.members) {
        let role = member.role;
        let replaced = recoveries.insert(role, begin_recovery(&mut supervisor, member, successor));
        assert!(replaced.is_none());
    }
    assert_capabilities(&mut supervisor, &recoveries);

    for bytes in inputs.chunks_exact(3) {
        match RecoveryInput::from_bytes(bytes) {
            RecoveryInput::ReturnReceipt(role) => {
                let recovery = recoveries
                    .remove(&role)
                    .expect("every input role owns one recovery");
                let replaced = recoveries.insert(role, return_receipt(&mut supervisor, recovery));
                assert!(replaced.is_none());
            }
            RecoveryInput::ReturnReport {
                role,
                source: ReportSource::OwnProxy,
            } => {
                let recovery = recoveries
                    .remove(&role)
                    .expect("every input role owns one recovery");
                let replaced = recoveries.insert(role, return_report(&mut supervisor, recovery));
                assert!(replaced.is_none());
            }
            RecoveryInput::ReturnReport {
                role,
                source: ReportSource::OtherProxy(source),
            } => {
                let source_proxy = proxy_for(&recoveries, source);
                let recovery = recoveries
                    .remove(&role)
                    .expect("every input role owns one recovery");
                let recovery = return_cross_report(&mut supervisor, source_proxy, recovery);
                let replaced = recoveries.insert(role, recovery);
                assert!(replaced.is_none());
            }
            RecoveryInput::RepeatWorkerStop(role) => {
                let recovery = recoveries
                    .get(&role)
                    .expect("every input role owns one recovery");
                let repeated_stop = worker_stopped(recovery.previous.creation());
                let repeated = supervisor
                    .on(ChildReport::new(
                        recovery.proxy_id,
                        ProxyOutcome::WorkerStopped {
                            worker: recovery.previous.clone(),
                            stopped: repeated_stop,
                        },
                        Instant::now(),
                    ))
                    .unwrap_or_else(|_| panic!("a repeated predecessor stop becomes a diagnostic"));
                assert!(matches!(repeated.become_, Step::Continue));
                let mut diagnostics = repeated.sends.diagnostics.into_requests();
                let Some(DiagnosticAction::Deliver {
                    diagnostic:
                        FixedDiagnostic::UnexpectedInput {
                            input:
                                FixedSupervisorEvent::ProxyReported(ChildReport {
                                    child,
                                    report: ProxyOutcome::WorkerStopped { worker, stopped },
                                    ..
                                }),
                        },
                    ..
                }) = diagnostics.pop()
                else {
                    panic!("the repeated worker stop is returned complete")
                };
                assert!(diagnostics.is_empty());
                assert_eq!(child, recovery.proxy_id);
                assert_eq!(worker, recovery.previous);
                assert_eq!(stopped, repeated_stop);
            }
            RecoveryInput::QueryCapabilities => {}
        }
        assert_capabilities(&mut supervisor, &recoveries);
    }

    for role in ROLES {
        let recovery = recoveries
            .remove(&role)
            .expect("every declared role owns one recovery");
        let recovery = return_receipt(&mut supervisor, recovery);
        let recovery = return_report(&mut supervisor, recovery);
        let replaced = recoveries.insert(role, recovery);
        assert!(replaced.is_none());
    }
    assert_capabilities(&mut supervisor, &recoveries);
}

fuzz_target!(|inputs: &[u8]| {
    exercise(inputs);
});
