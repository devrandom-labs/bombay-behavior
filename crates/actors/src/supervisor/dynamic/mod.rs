//! Bounded keyed supervision through one stable proxy per service.

use core::marker::PhantomData;
use core::num::NonZeroU64;
use core::ops::Bound::{Excluded, Unbounded};
use std::collections::{BTreeMap, HashMap};

use behavior::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorAddr, BehaviorBase, Births,
    ChildHead, ChildReport, CreateChild, CreationId, CreationKind, CreationSequence, Creations,
    EndpointAddress, EstablishedActor, InitializationTurn, InterpreterRequests, ItemSettlement,
    MessageProtocol, Never, SendEffects, SettledItem, SourceActions, Step, User,
};
use foldhash::fast::RandomState;

use crate::proxy::{InitialWorkerOutcome, ProxyOutcome, ReplacementOutcome, WorkerStartResult};
use crate::worker::WorkerSubmission;
use crate::{
    ActorDrainPolicy, ChildStopped, DiagnosticAction, DiagnosticDisposition, EstablishedReplies,
    Exit, LifecycleRoute as LifecycleSink, ObserveChild, ReplyChannel, ReplySink, ScheduleAfter,
};

use super::proxy_input_creation;
use crate::lifecycle::ShutdownDeadline;
use crate::protocol::ChildCreationSettlement;
use crate::proxy::{InitialProxyReport, PendingProxyInput, ProxyOperationWitness};
use crate::proxy::{ProxyInputResult, ProxyOperation, StableProxy};
use crate::proxy::{StableProxyCreation, proxy_creation_identity, resolve_proxy_creation};
use crate::worker::StartupLimit;

mod config;
mod entry;
mod protocol;

pub use config::{Config, EntryCapacity, new};
use protocol::DirectoryProvenance;
pub use protocol::{
    CancelAuthority, CancellationOutcome, CancellationReceipt, DynamicCommand, DynamicDiagnostic,
    DynamicLifecycle, DynamicStatus, DynamicSupervisorEvent, DynamicSupervisorRequests,
    EntryRetirement, EntryStopFailure, EntryStopFailureReason, InterruptedWorker, QueryReply,
    ReplaceRejection, ReplacementFailure, StartRejection, StopRejection, WorkerChange,
    WorkerChangeInterruption, WorkerChangeReceipt, WorkerChangeRejection,
};

use entry::{
    DynamicEntry, DynamicEntryPhase, ProxyInputCustody, ProxyInputPurpose, ProxyRetirement,
    ProxyShutdown, RetiringWork, ServiceAvailability, WorkerChangeDisposition,
};

/// Policy after an unrequested exact worker stop leaves its proxy empty.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UnexpectedExit {
    /// Retain the key and empty stable proxy for explicit replacement or stop.
    KeepEmpty,
    /// Drain the stable proxy and release the key.
    Retire,
}

enum SupervisorAvailability {
    Accepting(ActorDrainPolicy),
    ShuttingDown(ShutdownDeadline),
}

type StartReply<Key, Worker> =
    Result<WorkerChangeReceipt<Key>, WorkerChangeRejection<Key, Worker, StartRejection>>;
type ReplaceReply<Key, Worker> =
    Result<WorkerChangeReceipt<Key>, WorkerChangeRejection<Key, Worker, ReplaceRejection>>;
type StopReply<Key> = Result<Key, StopRejection<Key>>;
type ReplySends<Replies, A, Outcome> =
    <<Replies as ReplyChannel<A>>::Sink<Outcome> as ReplySink<Outcome>>::Sends;

pub(super) struct ServiceDirectory<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    entries: BTreeMap<Key, DynamicEntry<Worker>>,
    by_creation: HashMap<CreationId, Key, RandomState>,
    waiting: BTreeMap<NonZeroU64, Key>,
    occupied_startups: usize,
}

impl<Key, Worker> ServiceDirectory<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(super) fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
            by_creation: HashMap::default(),
            waiting: BTreeMap::new(),
            occupied_startups: 0,
        }
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    const fn occupied_startups(&self) -> usize {
        self.occupied_startups
    }

    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn untrack(&mut self, entry: &DynamicEntry<Worker>) {
        self.by_creation.remove(&entry.creation);
        if entry.phase.occupies_startup() {
            self.occupied_startups = self.occupied_startups.saturating_sub(1);
        }
        if entry.phase.awaits_startup_slot() {
            self.waiting.remove(&entry.operation);
        }
    }
}

impl<Key, Worker> ServiceDirectory<Key, Worker>
where
    Key: Clone + Ord,
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    fn contains_key(&self, key: &Key) -> bool {
        self.entries.contains_key(key)
    }

    fn get(&self, key: &Key) -> Option<&DynamicEntry<Worker>> {
        self.entries.get(key)
    }

    fn next_key(&self, previous: Option<&Key>) -> Option<Key> {
        match previous {
            Some(previous) => self.entries.range((Excluded(previous), Unbounded)).next(),
            None => self.entries.first_key_value(),
        }
        .map(|(key, _)| key.clone())
    }

    fn insert(&mut self, key: Key, entry: DynamicEntry<Worker>) {
        self.by_creation.insert(entry.creation, key.clone());
        if entry.phase.occupies_startup() {
            self.occupied_startups = self.occupied_startups.saturating_add(1);
        }
        if entry.phase.awaits_startup_slot() {
            self.waiting.insert(entry.operation, key.clone());
        }
        let replaced = self.entries.insert(key, entry);
        assert!(
            replaced.is_none(),
            "prior entry must be removed before insert"
        );
    }

    fn remove(&mut self, key: &Key) -> Option<DynamicEntry<Worker>> {
        let entry = self.entries.remove(key)?;
        self.untrack(&entry);
        Some(entry)
    }

    fn remove_by_creation(&mut self, creation: CreationId) -> Option<(Key, DynamicEntry<Worker>)> {
        let key = self.by_creation.get(&creation)?.clone();
        let entry = self.remove(&key)?;
        Some((key, entry))
    }

    fn pop_next_waiting(&mut self) -> Option<(Key, DynamicEntry<Worker>)> {
        let (_, key) = self.waiting.pop_first()?;
        let entry = self.remove(&key)?;
        Some((key, entry))
    }
}

/// One bounded keyed supervisor with a stable proxy per retained service.
pub struct DynamicSupervisor<
    Key,
    Worker,
    LifecycleRoute,
    DiagnosticRoute,
    Replies = EstablishedReplies,
> where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    services: ServiceDirectory<Key, Worker>,
    provenance: DirectoryProvenance,
    entries: EntryCapacity,
    startup: StartupLimit,
    generations: Option<NonZeroU64>,
    operations: Option<NonZeroU64>,
    creations: CreationSequence,
    unexpected_exit: UnexpectedExit,
    availability: SupervisorAvailability,
    /// Exact exits of proxies whose creations have not settled yet.
    early_exits: HashMap<CreationId, ChildStopped<BehaviorAddr<Worker>>, RandomState>,
    lifecycle: LifecycleRoute,
    diagnostics: DiagnosticDisposition<DiagnosticRoute>,
    replies: PhantomData<fn() -> Replies>,
}

impl<Key, Worker, LifecycleRoute, DiagnosticRouteType, Replies> BehaviorBase
    for DynamicSupervisor<Key, Worker, LifecycleRoute, DiagnosticRouteType, Replies>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    type Base = Self;

    fn base(&self) -> &Self::Base {
        self
    }
}

impl<Key, Worker, LifecycleRoute, DiagnosticRouteType, Replies>
    DynamicSupervisor<Key, Worker, LifecycleRoute, DiagnosticRouteType, Replies>
where
    Key: Clone + Ord + Send + Sync,
    Worker: Behavior + Send,
    BehaviorAddr<Worker>: EndpointAddress,
    <BehaviorAddr<Worker> as Address>::Nonce: Send,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    EstablishedActor<StableProxy<Worker>>: Clone + Send,
    LifecycleRoute: LifecycleSink<DynamicLifecycle<Key, Worker>, BehaviorAddr<Worker>> + Clone,
    LifecycleRoute::Sends: behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Replies>>,
    DiagnosticRouteType: crate::DiagnosticRoute<DynamicDiagnostic<Key, Worker>> + Clone,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
    ReplySends<Replies, BehaviorAddr<Worker>, StartReply<Key, Worker>>:
        behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Replies>>,
    ReplySends<Replies, BehaviorAddr<Worker>, ReplaceReply<Key, Worker>>:
        behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Replies>>,
    ReplySends<Replies, BehaviorAddr<Worker>, StopReply<Key>>:
        behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Replies>>,
    ReplySends<Replies, BehaviorAddr<Worker>, QueryReply<Key, Worker::Protocol>>:
        behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Replies>>,
    ReplySends<Replies, BehaviorAddr<Worker>, CancellationReceipt<Key, Worker>>:
        behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Replies>>,
{
    fn take_proxy_entry(&mut self, creation: CreationId) -> Option<(Key, DynamicEntry<Worker>)> {
        self.services.remove_by_creation(creation)
    }

    fn issue_operation(&mut self) -> Option<NonZeroU64> {
        let operation = self.operations?;
        self.operations = operation.checked_add(1);
        Some(operation)
    }

    fn reject_input(
        &mut self,
        input: DynamicSupervisorEvent<Key, Worker, Replies>,
    ) -> BehaviorActed<Self> {
        Err(input)
    }

    fn authorize_waiting(&mut self) -> SourceActions<ProxyOperation<behavior::Here, Worker>> {
        if self.services.occupied_startups() >= self.startup.maximum() {
            return SourceActions::empty();
        }
        let Some((key, entry)) = self.services.pop_next_waiting() else {
            return SourceActions::empty();
        };
        let DynamicEntry {
            creation,
            generation,
            operation,
            phase,
        } = entry;
        let (phase, request) = match phase {
            DynamicEntryPhase::WaitingForStartup { proxy, submission } => {
                let (witness, request) = ProxyOperation::initial(creation, submission);
                (
                    DynamicEntryPhase::WaitingForProxyInput {
                        proxy,
                        pending: PendingProxyInput::new(witness),
                    },
                    request,
                )
            }
            DynamicEntryPhase::ReplacementQueued {
                proxy,
                service,
                submission,
            } => {
                let (witness, request) = ProxyOperation::replacement(creation, submission);
                (
                    DynamicEntryPhase::ReplacementAwaitingReceipt {
                        proxy,
                        service,
                        witness,
                    },
                    request,
                )
            }
            _ => unreachable!("waiting index tracks only WaitingForStartup and ReplacementQueued"),
        };
        self.services.insert(
            key,
            DynamicEntry {
                creation,
                generation,
                operation,
                phase,
            },
        );
        SourceActions::sending(request)
    }

    fn start(
        &mut self,
        key: Key,
        submission: WorkerSubmission<Worker>,
        reply_to: Replies::Sink<StartReply<Key, Worker>>,
    ) -> BehaviorActed<Self> {
        let admission = if self.services.contains_key(&key) {
            Err(StartRejection::AlreadyExists)
        } else if self.services.len() >= self.entries.maximum() {
            Err(StartRejection::AtCapacity)
        } else {
            match (self.generations, self.operations) {
                (Some(generation), Some(operation)) => Ok((generation, operation)),
                (None, _) => Err(StartRejection::EntryGenerationExhausted),
                (Some(_), None) => Err(StartRejection::OperationExhausted),
            }
        };
        let (generation, operation) = match admission {
            Ok(admission) => admission,
            Err(reason) => {
                let mut requests = DynamicSupervisorRequests::empty();
                requests.start_replies = reply_to.settle(Err(WorkerChangeRejection {
                    key,
                    submission,
                    reason,
                }));
                return Ok(Actions::send(requests));
            }
        };
        let creation = match self.creations.issue() {
            Some(creation) => creation,
            None => {
                let mut requests = DynamicSupervisorRequests::empty();
                requests.start_replies = reply_to.settle(Err(WorkerChangeRejection {
                    key,
                    submission,
                    reason: StartRejection::ProxyCreationExhausted,
                }));
                return Ok(Actions::send(requests));
            }
        };
        self.generations = generation.checked_add(1);
        self.operations = operation.checked_add(1);
        let authority = CancelAuthority::issued(key.clone(), self.provenance, operation.get());
        let replaced = self.services.insert(
            key.clone(),
            DynamicEntry {
                creation,
                generation,
                operation,
                phase: DynamicEntryPhase::CreatingProxy { submission },
            },
        );
        let () = replaced;
        let mut requests = DynamicSupervisorRequests::empty();
        requests.proxy_observations =
            InterpreterRequests::one(ObserveChild::<Worker::Protocol, ChildHead>::new(creation));
        requests.start_replies = reply_to.settle(Ok(WorkerChangeReceipt {
            key: key.clone(),
            cancel: authority,
        }));
        let creations = Creations::one(CreateChild::birth(creation, StableProxy::<Worker>::new()));
        Ok(Actions::new(requests, creations, Step::Continue))
    }

    fn replace(
        &mut self,
        key: Key,
        submission: WorkerSubmission<Worker>,
        reply_to: Replies::Sink<ReplaceReply<Key, Worker>>,
    ) -> BehaviorActed<Self> {
        let Some(entry) = self.services.remove(&key) else {
            let mut requests = DynamicSupervisorRequests::empty();
            requests.replace_replies = reply_to.settle(Err(WorkerChangeRejection {
                key,
                submission,
                reason: ReplaceRejection::Unknown,
            }));
            return Ok(Actions::send(requests));
        };
        let DynamicEntry {
            creation,
            generation,
            operation: previous_operation,
            phase,
        } = entry;
        let (creation, proxy, service, latest) = match phase {
            DynamicEntryPhase::Available {
                proxy,
                service,
                latest,
            } => (creation, proxy, service, latest),
            phase => {
                self.services.insert(
                    key.clone(),
                    DynamicEntry {
                        creation,
                        generation,
                        operation: previous_operation,
                        phase,
                    },
                );
                let mut requests = DynamicSupervisorRequests::empty();
                requests.replace_replies = reply_to.settle(Err(WorkerChangeRejection {
                    key,
                    submission,
                    reason: ReplaceRejection::Unavailable,
                }));
                return Ok(Actions::send(requests));
            }
        };
        let Some(operation) = self.issue_operation() else {
            self.services.insert(
                key.clone(),
                DynamicEntry {
                    creation,
                    generation,
                    operation: previous_operation,
                    phase: DynamicEntryPhase::Available {
                        proxy,
                        service,
                        latest,
                    },
                },
            );
            let mut requests = DynamicSupervisorRequests::empty();
            requests.replace_replies = reply_to.settle(Err(WorkerChangeRejection {
                key,
                submission,
                reason: ReplaceRejection::OperationExhausted,
            }));
            return Ok(Actions::send(requests));
        };
        let authority = CancelAuthority::issued(key.clone(), self.provenance, operation.get());
        self.services.insert(
            key.clone(),
            DynamicEntry {
                creation,
                generation,
                operation,
                phase: DynamicEntryPhase::ReplacementQueued {
                    proxy,
                    service,
                    submission,
                },
            },
        );
        let mut requests = DynamicSupervisorRequests::empty();
        requests.proxy_operations = self.authorize_waiting();
        requests.replace_replies = reply_to.settle(Ok(WorkerChangeReceipt {
            key,
            cancel: authority,
        }));
        Ok(Actions::send(requests))
    }

    fn stop(&mut self, key: Key, reply_to: Replies::Sink<StopReply<Key>>) -> BehaviorActed<Self> {
        enum StoppablePhase<Worker>
        where
            Worker: Behavior,
            BehaviorAddr<Worker>: EndpointAddress,
            StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
        {
            Creating(WorkerSubmission<Worker>),
            Available {
                proxy: EstablishedActor<StableProxy<Worker>>,
                service: ServiceAvailability,
                latest: WorkerChangeDisposition,
            },
            WaitingForStartup {
                proxy: EstablishedActor<StableProxy<Worker>>,
                submission: WorkerSubmission<Worker>,
            },
            WaitingForInput {
                proxy: EstablishedActor<StableProxy<Worker>>,
                pending: PendingProxyInput<Worker>,
            },
            WaitingForOutcome {
                proxy: EstablishedActor<StableProxy<Worker>>,
                proxy_operation: crate::proxy::ProxyOperationId,
            },
        }

        impl<Worker> StoppablePhase<Worker>
        where
            Worker: Behavior,
            BehaviorAddr<Worker>: EndpointAddress,
            StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
        {
            fn into_phase(self) -> DynamicEntryPhase<Worker> {
                match self {
                    Self::Creating(submission) => DynamicEntryPhase::CreatingProxy { submission },
                    Self::Available {
                        proxy,
                        service,
                        latest,
                    } => DynamicEntryPhase::Available {
                        proxy,
                        service,
                        latest,
                    },
                    Self::WaitingForStartup { proxy, submission } => {
                        DynamicEntryPhase::WaitingForStartup { proxy, submission }
                    }
                    Self::WaitingForInput { proxy, pending } => {
                        DynamicEntryPhase::WaitingForProxyInput { proxy, pending }
                    }
                    Self::WaitingForOutcome {
                        proxy,
                        proxy_operation,
                    } => DynamicEntryPhase::WaitingForProxyOutcome {
                        proxy,
                        operation: proxy_operation,
                    },
                }
            }
        }

        let Some(entry) = self.services.remove(&key) else {
            let mut requests = DynamicSupervisorRequests::empty();
            requests.stop_replies = reply_to.settle(Err(StopRejection::Unknown { key }));
            return Ok(Actions::send(requests));
        };
        let DynamicEntry {
            creation,
            generation,
            operation: previous_operation,
            phase,
        } = entry;
        let stoppable = match phase {
            DynamicEntryPhase::CreatingProxy { submission } => {
                Ok(StoppablePhase::Creating(submission))
            }
            DynamicEntryPhase::Available {
                proxy,
                service,
                latest,
            } => Ok(StoppablePhase::Available {
                proxy,
                service,
                latest,
            }),
            DynamicEntryPhase::WaitingForStartup { proxy, submission } => {
                Ok(StoppablePhase::WaitingForStartup { proxy, submission })
            }
            DynamicEntryPhase::WaitingForProxyInput { proxy, pending } => {
                Ok(StoppablePhase::WaitingForInput { proxy, pending })
            }
            DynamicEntryPhase::WaitingForProxyOutcome {
                proxy,
                operation: proxy_operation,
            } => Ok(StoppablePhase::WaitingForOutcome {
                proxy,
                proxy_operation,
            }),
            phase @ (DynamicEntryPhase::Stopping { .. }
            | DynamicEntryPhase::StoppingProxyCreation { .. }) => {
                Err((phase, StopRejection::AlreadyStopping { key: key.clone() }))
            }
            phase @ (DynamicEntryPhase::Retiring(_)
            | DynamicEntryPhase::CancellingProxyCreation
            | DynamicEntryPhase::ShuttingDownProxyCreation
            | DynamicEntryPhase::DrainingProxyCreationStop
            | DynamicEntryPhase::ReplacementQueued { .. }
            | DynamicEntryPhase::ReplacementAwaitingReceipt { .. }
            | DynamicEntryPhase::ReplacementAwaitingOutcome { .. }) => {
                Err((phase, StopRejection::Unavailable { key: key.clone() }))
            }
        };
        let stoppable = match stoppable {
            Ok(stoppable) => stoppable,
            Err((phase, rejection)) => {
                self.services.insert(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation: previous_operation,
                        phase,
                    },
                );
                let mut requests = DynamicSupervisorRequests::empty();
                requests.stop_replies = reply_to.settle(Err(rejection));
                return Ok(Actions::send(requests));
            }
        };
        let Some(operation) = self.issue_operation() else {
            self.services.insert(
                key.clone(),
                DynamicEntry {
                    creation,
                    generation,
                    operation: previous_operation,
                    phase: stoppable.into_phase(),
                },
            );
            let mut requests = DynamicSupervisorRequests::empty();
            requests.stop_replies = reply_to.settle(Err(StopRejection::OperationExhausted { key }));
            return Ok(Actions::send(requests));
        };
        let (proxy, restorable, lifecycle) = match stoppable {
            StoppablePhase::Available { proxy, service, .. } => {
                (proxy, Some(service), SendEffects::empty())
            }
            StoppablePhase::Creating(submission) => {
                self.services.insert(
                    key.clone(),
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::StoppingProxyCreation {
                            start_operation: previous_operation,
                            submission,
                        },
                    },
                );
                let mut requests = DynamicSupervisorRequests::empty();
                requests.stop_replies = reply_to.settle(Ok(key));
                return Ok(Actions::send(requests));
            }
            StoppablePhase::WaitingForStartup { proxy, submission } => {
                let lifecycle =
                    self.lifecycle
                        .clone()
                        .publish(DynamicLifecycle::WorkerChangeInterrupted {
                            key: key.clone(),
                            generation: generation.get(),
                            operation: previous_operation.get(),
                            interruption: WorkerChangeInterruption::ExplicitStop {
                                operation: operation.get(),
                            },
                            worker: InterruptedWorker::Submission(submission),
                        });
                (proxy, None, lifecycle)
            }
            StoppablePhase::WaitingForInput { proxy, pending } => {
                let (retirement, shutdown) = ProxyRetirement::begin(
                    creation,
                    proxy,
                    RetiringWork::Transferred {
                        purpose: ProxyInputPurpose::InterruptedStart(previous_operation),
                        input: ProxyInputCustody::AwaitingSettlement(pending),
                    },
                );
                self.services.insert(
                    key.clone(),
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::Retiring(retirement),
                    },
                );
                let mut requests = DynamicSupervisorRequests::empty();
                requests.proxy_operations = SourceActions::sending(shutdown);
                requests.stop_replies = reply_to.settle(Ok(key));
                return Ok(Actions::send(requests));
            }
            StoppablePhase::WaitingForOutcome {
                proxy,
                proxy_operation,
            } => {
                let (retirement, shutdown) = ProxyRetirement::begin(
                    creation,
                    proxy,
                    RetiringWork::Transferred {
                        purpose: ProxyInputPurpose::InterruptedStart(previous_operation),
                        input: ProxyInputCustody::AwaitingOutcome(proxy_operation),
                    },
                );
                self.services.insert(
                    key.clone(),
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::Retiring(retirement),
                    },
                );
                let mut requests = DynamicSupervisorRequests::empty();
                requests.proxy_operations = SourceActions::sending(shutdown);
                requests.stop_replies = reply_to.settle(Ok(key));
                return Ok(Actions::send(requests));
            }
        };
        let (witness, shutdown) = ProxyOperation::shutdown(creation);
        self.services.insert(
            key.clone(),
            DynamicEntry {
                creation,
                generation,
                operation,
                phase: DynamicEntryPhase::Stopping {
                    proxy,
                    restorable,
                    shutdown: ProxyShutdown::AwaitingSettlement(witness),
                    stopped: None,
                },
            },
        );
        let mut requests = DynamicSupervisorRequests::empty();
        requests.proxy_operations = SourceActions::sending(shutdown);
        requests.stop_replies = reply_to.settle(Ok(key));
        requests.lifecycle = lifecycle;
        Ok(Actions::send(requests))
    }

    fn next_service_key(&self, previous: Option<&Key>) -> Option<Key> {
        self.services.next_key(previous)
    }

    fn begin_shutdown(&mut self) -> BehaviorActed<Self> {
        let actor_drain = match &self.availability {
            SupervisorAvailability::Accepting(actor_drain) => *actor_drain,
            SupervisorAvailability::ShuttingDown(_) => return Ok(Actions::cont()),
        };
        let (deadline, schedule) = ShutdownDeadline::begin(actor_drain);
        self.availability = SupervisorAvailability::ShuttingDown(deadline);
        let mut requests: <Self as Behavior>::Sends = SendEffects::empty();
        match schedule {
            Some(schedule) => requests.shutdown_schedules.send(schedule),
            None => {}
        }

        let mut next = self.next_service_key(None);
        while let Some(key) = next {
            let entry = match self.services.remove(&key) {
                Some(entry) => entry,
                None => {
                    next = self.next_service_key(Some(&key));
                    continue;
                }
            };
            next = self.next_service_key(Some(&key));
            let DynamicEntry {
                creation,
                generation,
                operation,
                phase,
            } = entry;
            let (phase, shutdown, interruption) = phase.shutdown(creation, operation);
            match shutdown {
                Some(shutdown) => requests.proxy_operations.send(shutdown),
                None => {}
            }
            match interruption {
                Some((operation, interruption, submission)) => {
                    requests.lifecycle.append(self.lifecycle.clone().publish(
                        DynamicLifecycle::WorkerChangeInterrupted {
                            key: key.clone(),
                            generation: generation.get(),
                            operation: operation.get(),
                            interruption,
                            worker: InterruptedWorker::Submission(submission),
                        },
                    ))
                }
                None => {}
            }
            self.services.insert(
                key,
                DynamicEntry {
                    creation,
                    generation,
                    operation,
                    phase,
                },
            );
        }
        Ok(Actions::send(requests))
    }

    fn apply_shutdown_step(&self, acted: BehaviorActed<Self>) -> BehaviorActed<Self> {
        acted.map(|mut actions| {
            match &self.availability {
                SupervisorAvailability::Accepting(_) => {}
                SupervisorAvailability::ShuttingDown(
                    ShutdownDeadline::NotScheduled(_) | ShutdownDeadline::Elapsed(_),
                ) => {
                    actions.become_ = Step::Stop(behavior::Stopped);
                }
                SupervisorAvailability::ShuttingDown(_) if self.services.is_empty() => {
                    actions.become_ = Step::Stop(behavior::Stopped);
                }
                SupervisorAvailability::ShuttingDown(_) => {}
            }
            actions
        })
    }

    fn command(&mut self, command: DynamicCommand<Key, Worker, Replies>) -> BehaviorActed<Self> {
        match &self.availability {
            SupervisorAvailability::Accepting(_) => {}
            SupervisorAvailability::ShuttingDown(_) => {
                return self.command_while_shutting_down(command);
            }
        }
        match command {
            DynamicCommand::Start {
                key,
                submission,
                reply_to,
            } => self.start(key, submission, reply_to),
            DynamicCommand::Replace {
                key,
                submission,
                reply_to,
            } => self.replace(key, submission, reply_to),
            DynamicCommand::Query { key, reply_to } => {
                let reply = match self.services.get(&key) {
                    Some(entry) => QueryReply::Known {
                        key,
                        status: entry.phase.status(),
                    },
                    None => QueryReply::Unknown { key },
                };
                let mut requests = DynamicSupervisorRequests::empty();
                requests.query_replies = reply_to.settle(reply);
                Ok(Actions::send(requests))
            }
            DynamicCommand::Cancel {
                authority,
                reply_to,
            } => self.cancel(authority, reply_to),
            DynamicCommand::Stop { key, reply_to } => self.stop(key, reply_to),
        }
    }

    fn command_while_shutting_down(
        &mut self,
        command: DynamicCommand<Key, Worker, Replies>,
    ) -> BehaviorActed<Self> {
        let mut requests = DynamicSupervisorRequests::empty();
        match command {
            DynamicCommand::Start {
                key,
                submission,
                reply_to,
            } => {
                requests.start_replies = reply_to.settle(Err(WorkerChangeRejection {
                    key,
                    submission,
                    reason: StartRejection::ShuttingDown,
                }));
            }
            DynamicCommand::Replace {
                key,
                submission,
                reply_to,
            } => {
                requests.replace_replies = reply_to.settle(Err(WorkerChangeRejection {
                    key,
                    submission,
                    reason: ReplaceRejection::ShuttingDown,
                }));
            }
            DynamicCommand::Stop { key, reply_to } => {
                requests.stop_replies = reply_to.settle(Err(StopRejection::ShuttingDown { key }));
            }
            DynamicCommand::Query { key, reply_to } => {
                let reply = match self.services.get(&key) {
                    Some(_) => QueryReply::Known {
                        key,
                        status: DynamicStatus::Draining,
                    },
                    None => QueryReply::Unknown { key },
                };
                requests.query_replies = reply_to.settle(reply);
            }
            DynamicCommand::Cancel {
                authority,
                reply_to,
            } => {
                requests.cancel_replies =
                    reply_to.settle(CancellationReceipt::Draining { authority });
            }
        }
        Ok(Actions::send(requests))
    }

    fn cancel(
        &mut self,
        authority: CancelAuthority<Key>,
        reply_to: Replies::Sink<CancellationReceipt<Key, Worker>>,
    ) -> BehaviorActed<Self> {
        let key = authority.key().clone();
        let Some(entry) = self.services.remove(&key) else {
            let mut requests = DynamicSupervisorRequests::empty();
            requests.cancel_replies = reply_to.settle(CancellationReceipt::Stale { authority });
            return Ok(Actions::send(requests));
        };
        if authority.provenance() != self.provenance
            || authority.operation() != entry.operation.get()
        {
            self.services.insert(key, entry);
            let mut requests = DynamicSupervisorRequests::empty();
            requests.cancel_replies = reply_to.settle(CancellationReceipt::Stale { authority });
            return Ok(Actions::send(requests));
        }
        let DynamicEntry {
            creation,
            generation,
            operation,
            phase,
        } = entry;
        let mut proxy_operations = SourceActions::empty();
        let mut cancel_active = |proxy, change, input, phase, authority| {
            let (retirement, shutdown_request) = ProxyRetirement::begin(
                creation,
                proxy,
                RetiringWork::Transferred {
                    purpose: ProxyInputPurpose::Cancellation(change),
                    input,
                },
            );
            proxy_operations.send(shutdown_request);
            (
                DynamicEntryPhase::Retiring(retirement),
                CancellationReceipt::Pending { authority, phase },
            )
        };
        let (phase, receipt) = match phase {
            DynamicEntryPhase::CreatingProxy { submission } => (
                DynamicEntryPhase::CancellingProxyCreation,
                CancellationReceipt::Returned {
                    authority,
                    submission,
                },
            ),
            DynamicEntryPhase::WaitingForStartup { proxy, submission } => {
                let (retirement, shutdown_request) = ProxyRetirement::begin(
                    creation,
                    proxy,
                    RetiringWork::CancelledWorkerReturned(WorkerChange::Start),
                );
                proxy_operations.send(shutdown_request);
                (
                    DynamicEntryPhase::Retiring(retirement),
                    CancellationReceipt::Returned {
                        authority,
                        submission,
                    },
                )
            }
            DynamicEntryPhase::WaitingForProxyInput { proxy, pending } => cancel_active(
                proxy,
                WorkerChange::Start,
                ProxyInputCustody::AwaitingSettlement(pending),
                DynamicStatus::AwaitingProxy,
                authority,
            ),
            DynamicEntryPhase::WaitingForProxyOutcome {
                proxy,
                operation: proxy_operation,
            } => cancel_active(
                proxy,
                WorkerChange::Start,
                ProxyInputCustody::AwaitingOutcome(proxy_operation),
                DynamicStatus::AwaitingProxy,
                authority,
            ),
            DynamicEntryPhase::ReplacementAwaitingReceipt {
                proxy,
                service: _,
                witness,
            } => cancel_active(
                proxy,
                WorkerChange::Replacement,
                ProxyInputCustody::AwaitingSettlement(PendingProxyInput::new(witness)),
                DynamicStatus::Replacing,
                authority,
            ),
            DynamicEntryPhase::ReplacementAwaitingOutcome {
                proxy,
                service: _,
                operation: proxy_operation,
            } => cancel_active(
                proxy,
                WorkerChange::Replacement,
                ProxyInputCustody::AwaitingOutcome(proxy_operation),
                DynamicStatus::Replacing,
                authority,
            ),
            phase @ DynamicEntryPhase::CancellingProxyCreation => {
                (phase, CancellationReceipt::Cancelled { authority })
            }
            phase @ DynamicEntryPhase::Retiring(ProxyRetirement {
                work:
                    RetiringWork::CancelledWorkerReturned(_)
                    | RetiringWork::Transferred {
                        purpose: ProxyInputPurpose::Cancellation(_),
                        ..
                    },
                ..
            }) => (phase, CancellationReceipt::Cancelled { authority }),
            phase @ DynamicEntryPhase::Retiring(_) => (
                phase,
                CancellationReceipt::Committed {
                    authority,
                    resulting_phase: DynamicStatus::Retiring,
                },
            ),
            phase @ (DynamicEntryPhase::ShuttingDownProxyCreation
            | DynamicEntryPhase::DrainingProxyCreationStop) => {
                (phase, CancellationReceipt::Draining { authority })
            }
            DynamicEntryPhase::Available {
                proxy,
                service,
                latest,
            } => {
                let receipt = match latest {
                    WorkerChangeDisposition::Committed => {
                        let resulting_phase = match &service {
                            ServiceAvailability::Ready { .. } => DynamicStatus::Ready {
                                proxy: proxy.recipient(),
                            },
                            ServiceAvailability::Empty { .. } => DynamicStatus::Empty,
                        };
                        CancellationReceipt::Committed {
                            authority,
                            resulting_phase,
                        }
                    }
                    WorkerChangeDisposition::Cancelled => {
                        CancellationReceipt::Cancelled { authority }
                    }
                };
                (
                    DynamicEntryPhase::Available {
                        proxy,
                        service,
                        latest,
                    },
                    receipt,
                )
            }
            DynamicEntryPhase::ReplacementQueued {
                proxy,
                service,
                submission,
            } => (
                DynamicEntryPhase::Available {
                    proxy,
                    service,
                    latest: WorkerChangeDisposition::Cancelled,
                },
                CancellationReceipt::Returned {
                    authority,
                    submission,
                },
            ),
            phase @ (DynamicEntryPhase::Stopping { .. }
            | DynamicEntryPhase::StoppingProxyCreation { .. }) => (
                phase,
                CancellationReceipt::Committed {
                    authority,
                    resulting_phase: DynamicStatus::Stopping,
                },
            ),
        };
        self.services.insert(
            key,
            DynamicEntry {
                creation,
                generation,
                operation,
                phase,
            },
        );
        let mut requests = DynamicSupervisorRequests::empty();
        requests.proxy_operations = proxy_operations;
        requests.cancel_replies = reply_to.settle(receipt);
        Ok(Actions::send(requests))
    }

    fn accept_creations(
        &mut self,
        proxies: behavior::CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker>>,
    ) -> BehaviorActed<Self> {
        let settlements = match proxies.into_settlement() {
            behavior::CreationSettlement::Settled(settlements) => settlements,
            settlement => {
                return self.reject_input(DynamicSupervisorEvent::ProxyCreationsSettled(
                    behavior::CreationsSettled::new(settlement),
                ));
            }
        };
        let settlement = match settlements.into_one() {
            Ok(settlement) => settlement,
            Err(settlements) => {
                return self.reject_input(DynamicSupervisorEvent::ProxyCreationsSettled(
                    behavior::CreationsSettled::new(behavior::CreationSettlement::Settled(
                        settlements,
                    )),
                ));
            }
        };
        let (creation, kind) = proxy_creation_identity(&settlement);
        if kind != CreationKind::Birth {
            return self.reject_input(DynamicSupervisorEvent::ProxyCreationsSettled(
                behavior::CreationsSettled::new(behavior::CreationSettlement::Settled(
                    Creations::one(settlement),
                )),
            ));
        }
        let Some((key, entry)) = self.take_proxy_entry(creation) else {
            return self.reject_input(DynamicSupervisorEvent::ProxyCreationsSettled(
                behavior::CreationsSettled::new(behavior::CreationSettlement::Settled(
                    Creations::one(settlement),
                )),
            ));
        };
        let early_exit = self.early_exits.remove(&creation);
        let Some(stopped) = early_exit else {
            return self.settle_creation(key, entry, settlement);
        };
        match resolve_proxy_creation(settlement) {
            StableProxyCreation::Committed(proxy) => {
                Ok(self.retire_departed_proxy(key, entry, proxy, stopped))
            }
            StableProxyCreation::Rejected(settlement) => {
                let mut actions = self.settle_creation(key, entry, settlement)?;
                actions.sends.diagnostics.append(InterpreterRequests::one(
                    self.diagnostics
                        .action(DynamicDiagnostic::RejectedProxyStop { stopped }),
                ));
                Ok(actions)
            }
        }
    }

    /// Finish the entry of a proxy that stopped before its creation settled.
    ///
    /// The proxy can accept no input, so each pending request completes here:
    /// an explicit stop or cancellation is fulfilled, and an unfinished start is
    /// interrupted and returns its worker.
    fn retire_departed_proxy(
        &mut self,
        key: Key,
        entry: DynamicEntry<Worker>,
        proxy: EstablishedActor<StableProxy<Worker>>,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    ) -> Actions<
        BehaviorAddr<Worker>,
        <Self as Behavior>::Ph,
        <Self as Behavior>::Sends,
        <Self as Behavior>::Birth,
    > {
        let DynamicEntry {
            creation,
            generation,
            operation,
            phase,
        } = entry;
        let mut requests: <Self as Behavior>::Sends = SendEffects::empty();
        let interrupted = match phase {
            DynamicEntryPhase::ShuttingDownProxyCreation => {
                requests.lifecycle =
                    self.entry_retired(key, generation.get(), EntryRetirement::Shutdown);
                return Actions::send(requests);
            }
            DynamicEntryPhase::CancellingProxyCreation => {
                requests.lifecycle = self.operation_cancelled(
                    key,
                    generation.get(),
                    operation.get(),
                    WorkerChange::Start,
                    CancellationOutcome::WorkerReturned,
                );
                return Actions::send(requests);
            }
            DynamicEntryPhase::StoppingProxyCreation {
                start_operation,
                submission,
            } => self
                .lifecycle
                .clone()
                .publish(DynamicLifecycle::WorkerChangeInterrupted {
                    key: key.clone(),
                    generation: generation.get(),
                    operation: start_operation.get(),
                    interruption: WorkerChangeInterruption::ExplicitStop {
                        operation: operation.get(),
                    },
                    worker: InterruptedWorker::Submission(submission),
                }),
            DynamicEntryPhase::DrainingProxyCreationStop => SendEffects::empty(),
            phase => {
                let phase = match phase {
                    DynamicEntryPhase::CreatingProxy { submission } => {
                        DynamicEntryPhase::WaitingForStartup { proxy, submission }
                    }
                    phase => phase,
                };
                requests.lifecycle = self.accept_unrequested_proxy_stop(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase,
                    },
                    stopped,
                );
                requests.diagnostics = InterpreterRequests::one(
                    self.diagnostics
                        .action(DynamicDiagnostic::RejectedProxyStop { stopped }),
                );
                return Actions::send(requests);
            }
        };
        requests.lifecycle = interrupted
            .combine(
                self.lifecycle
                    .clone()
                    .publish(DynamicLifecycle::StopFinished {
                        key: key.clone(),
                        generation: generation.get(),
                        operation: operation.get(),
                        proxy,
                        result: Ok(stopped),
                    }),
            )
            .combine(self.entry_retired(key, generation.get(), EntryRetirement::Stop));
        Actions::send(requests)
    }

    fn settle_creation(
        &mut self,
        key: Key,
        entry: DynamicEntry<Worker>,
        settlement: ChildCreationSettlement<BehaviorAddr<Worker>, StableProxy<Worker>>,
    ) -> BehaviorActed<Self> {
        enum InterruptedCreation<Worker> {
            Shutdown,
            DrainingStop,
            Cancelled,
            Stopping {
                start_operation: NonZeroU64,
                submission: WorkerSubmission<Worker>,
            },
        }

        let DynamicEntry {
            creation,
            generation,
            operation,
            phase,
        } = entry;
        let interrupted = match phase {
            DynamicEntryPhase::CreatingProxy { submission } => {
                match resolve_proxy_creation(settlement) {
                    StableProxyCreation::Committed(proxy) => {
                        self.services.insert(
                            key,
                            DynamicEntry {
                                creation,
                                generation,
                                operation,
                                phase: DynamicEntryPhase::WaitingForStartup { proxy, submission },
                            },
                        );
                        let mut requests = DynamicSupervisorRequests::empty();
                        requests.proxy_operations = self.authorize_waiting();
                        return Ok(Actions::send(requests));
                    }
                    StableProxyCreation::Rejected(creation_settlement) => {
                        let mut requests = DynamicSupervisorRequests::empty();
                        requests.lifecycle = self.lifecycle.clone().publish(
                            DynamicLifecycle::StartCreationRejected {
                                key,
                                generation: generation.get(),
                                submission,
                                creation: creation_settlement,
                            },
                        );
                        return Ok(Actions::send(requests));
                    }
                }
            }
            DynamicEntryPhase::ShuttingDownProxyCreation => InterruptedCreation::Shutdown,
            DynamicEntryPhase::DrainingProxyCreationStop => InterruptedCreation::DrainingStop,
            DynamicEntryPhase::CancellingProxyCreation => InterruptedCreation::Cancelled,
            DynamicEntryPhase::StoppingProxyCreation {
                start_operation,
                submission,
            } => InterruptedCreation::Stopping {
                start_operation,
                submission,
            },
            phase => {
                self.services.insert(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase,
                    },
                );
                return self.reject_input(DynamicSupervisorEvent::ProxyCreationsSettled(
                    behavior::CreationsSettled::new(behavior::CreationSettlement::Settled(
                        Creations::one(settlement),
                    )),
                ));
            }
        };
        match resolve_proxy_creation(settlement) {
            StableProxyCreation::Committed(proxy) => {
                let (next_phase, shutdown_request, lifecycle) = match interrupted {
                    InterruptedCreation::Shutdown => {
                        let (retirement, shutdown) = ProxyRetirement::begin(
                            creation,
                            proxy,
                            RetiringWork::SupervisorShutdown,
                        );
                        (
                            DynamicEntryPhase::Retiring(retirement),
                            shutdown,
                            SendEffects::empty(),
                        )
                    }
                    InterruptedCreation::Cancelled => {
                        let (retirement, shutdown) = ProxyRetirement::begin(
                            creation,
                            proxy,
                            RetiringWork::CancelledWorkerReturned(WorkerChange::Start),
                        );
                        (
                            DynamicEntryPhase::Retiring(retirement),
                            shutdown,
                            SendEffects::empty(),
                        )
                    }
                    InterruptedCreation::DrainingStop => {
                        let (witness, shutdown) = ProxyOperation::shutdown(creation);
                        (
                            DynamicEntryPhase::Stopping {
                                proxy,
                                restorable: None,
                                shutdown: ProxyShutdown::AwaitingSettlement(witness),
                                stopped: None,
                            },
                            shutdown,
                            SendEffects::empty(),
                        )
                    }
                    InterruptedCreation::Stopping {
                        start_operation,
                        submission,
                    } => {
                        let (witness, shutdown) = ProxyOperation::shutdown(creation);
                        let lifecycle = self.lifecycle.clone().publish(
                            DynamicLifecycle::WorkerChangeInterrupted {
                                key: key.clone(),
                                generation: generation.get(),
                                operation: start_operation.get(),
                                interruption: WorkerChangeInterruption::ExplicitStop {
                                    operation: operation.get(),
                                },
                                worker: InterruptedWorker::Submission(submission),
                            },
                        );
                        (
                            DynamicEntryPhase::Stopping {
                                proxy,
                                restorable: None,
                                shutdown: ProxyShutdown::AwaitingSettlement(witness),
                                stopped: None,
                            },
                            shutdown,
                            lifecycle,
                        )
                    }
                };
                self.services.insert(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: next_phase,
                    },
                );
                let mut requests = DynamicSupervisorRequests::empty();
                requests.proxy_operations = SourceActions::sending(shutdown_request);
                requests.lifecycle = lifecycle;
                Ok(Actions::send(requests))
            }
            StableProxyCreation::Rejected(creation_settlement) => {
                let lifecycle = match interrupted {
                    InterruptedCreation::Shutdown => {
                        self.entry_retired(key.clone(), generation.get(), EntryRetirement::Shutdown)
                    }
                    InterruptedCreation::DrainingStop => {
                        self.entry_retired(key.clone(), generation.get(), EntryRetirement::Stop)
                    }
                    InterruptedCreation::Cancelled => self.operation_cancelled(
                        key.clone(),
                        generation.get(),
                        operation.get(),
                        WorkerChange::Start,
                        CancellationOutcome::WorkerReturned,
                    ),
                    InterruptedCreation::Stopping {
                        start_operation,
                        submission,
                    } => self
                        .lifecycle
                        .clone()
                        .publish(DynamicLifecycle::WorkerChangeInterrupted {
                            key: key.clone(),
                            generation: generation.get(),
                            operation: start_operation.get(),
                            interruption: WorkerChangeInterruption::ExplicitStop {
                                operation: operation.get(),
                            },
                            worker: InterruptedWorker::Submission(submission),
                        })
                        .combine(self.entry_retired(
                            key.clone(),
                            generation.get(),
                            EntryRetirement::Stop,
                        )),
                };
                let mut requests = DynamicSupervisorRequests::empty();
                requests.lifecycle = lifecycle;
                requests.diagnostics = InterpreterRequests::one(self.diagnostics.action(
                    DynamicDiagnostic::ProxyCreationRejected {
                        key,
                        generation: generation.get(),
                        creation: creation_settlement,
                    },
                ));
                Ok(Actions::send(requests))
            }
        }
    }

    fn accept_proxy_input(
        &mut self,
        input: ProxyInputResult<behavior::Here, Worker>,
    ) -> BehaviorActed<Self> {
        let creation = proxy_input_creation(&input);
        let Some((key, entry)) = self.take_proxy_entry(creation) else {
            return self.reject_input(DynamicSupervisorEvent::ProxyInputSettled(input));
        };
        let DynamicEntry {
            creation,
            generation,
            operation,
            phase,
        } = entry;
        match phase {
            DynamicEntryPhase::WaitingForProxyInput { proxy, pending } => {
                self.accept_start_input(key, generation, operation, creation, proxy, pending, input)
            }
            DynamicEntryPhase::ReplacementAwaitingReceipt {
                proxy,
                service,
                witness,
            } => self.accept_replacement_input(
                key,
                DynamicEntry {
                    creation,
                    generation,
                    operation,
                    phase: DynamicEntryPhase::ReplacementAwaitingReceipt {
                        proxy,
                        service,
                        witness,
                    },
                },
                input,
            ),
            DynamicEntryPhase::Stopping {
                proxy,
                restorable,
                shutdown: ProxyShutdown::AwaitingSettlement(witness),
                stopped,
            } => self.accept_stopping_input(
                key, generation, operation, creation, proxy, restorable, witness, stopped, input,
            ),
            phase @ DynamicEntryPhase::Retiring(_) => self.accept_retiring_input(
                key,
                DynamicEntry {
                    creation,
                    generation,
                    operation,
                    phase,
                },
                input,
            ),
            phase => {
                self.services.insert(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase,
                    },
                );
                self.reject_input(DynamicSupervisorEvent::ProxyInputSettled(input))
            }
        }
    }

    fn accept_start_input(
        &mut self,
        key: Key,
        generation: NonZeroU64,
        operation: NonZeroU64,
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker>>,
        pending: PendingProxyInput<Worker>,
        input: ProxyInputResult<behavior::Here, Worker>,
    ) -> BehaviorActed<Self> {
        let (input, initial) = match pending.settle(input) {
            Ok(settled) => settled,
            Err((pending, input)) => {
                self.services.insert(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::WaitingForProxyInput { proxy, pending },
                    },
                );
                return self.reject_input(DynamicSupervisorEvent::ProxyInputSettled(input));
            }
        };
        match input {
            SettledItem::Attempted(ItemSettlement::Accepted(receipt)) => {
                let (_, proxy, proxy_operation) = receipt.into_parts();
                self.services.insert(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::WaitingForProxyOutcome {
                            proxy,
                            operation: proxy_operation,
                        },
                    },
                );
                match initial {
                    Some(InitialProxyReport {
                        outcome,
                        at,
                        stopped,
                    }) => self.accept_proxy_report(
                        ChildReport::new(creation, ProxyOutcome::Initial { outcome }, at),
                        stopped,
                    ),
                    None => Ok(Actions::cont()),
                }
            }
            input => {
                let (retirement, operation_request) =
                    ProxyRetirement::begin(creation, proxy, RetiringWork::StartFailed);
                self.services.insert(
                    key.clone(),
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::Retiring(retirement),
                    },
                );
                let mut proxy_operations = SourceActions::empty();
                proxy_operations.send(operation_request);
                let waiting = self.authorize_waiting();
                let mut requests = DynamicSupervisorRequests::empty();
                requests.proxy_operations = proxy_operations;
                requests.proxy_operations.append(waiting);
                requests.lifecycle =
                    self.lifecycle
                        .clone()
                        .publish(DynamicLifecycle::StartInputRejected {
                            key: key.clone(),
                            generation: generation.get(),
                        });
                requests.diagnostics = InterpreterRequests::one(self.diagnostics.action(
                    DynamicDiagnostic::ProxyInputRejected {
                        key,
                        generation: generation.get(),
                        input,
                    },
                ));
                self.reject_start_reports(creation, initial, &mut requests.diagnostics);
                Ok(Actions::send(requests))
            }
        }
    }

    fn accept_replacement_input(
        &mut self,
        key: Key,
        entry: DynamicEntry<Worker>,
        input: ProxyInputResult<behavior::Here, Worker>,
    ) -> BehaviorActed<Self> {
        let DynamicEntry {
            creation,
            generation,
            operation,
            phase:
                DynamicEntryPhase::ReplacementAwaitingReceipt {
                    proxy,
                    service,
                    witness,
                },
        } = entry
        else {
            return self.reject_input(DynamicSupervisorEvent::ProxyInputSettled(input));
        };
        let input = match witness.admit(input) {
            Ok(input) => input,
            Err((witness, input)) => {
                self.services.insert(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::ReplacementAwaitingReceipt {
                            proxy,
                            service,
                            witness,
                        },
                    },
                );
                return self.reject_input(DynamicSupervisorEvent::ProxyInputSettled(input));
            }
        };
        match input {
            SettledItem::Attempted(ItemSettlement::Accepted(receipt)) => {
                let (_, proxy, proxy_operation) = receipt.into_parts();
                self.services.insert(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::ReplacementAwaitingOutcome {
                            proxy,
                            service,
                            operation: proxy_operation,
                        },
                    },
                );
                Ok(Actions::cont())
            }
            input => {
                self.services.insert(
                    key.clone(),
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::Available {
                            proxy,
                            service,
                            latest: WorkerChangeDisposition::Committed,
                        },
                    },
                );
                let mut requests = DynamicSupervisorRequests::empty();
                requests.proxy_operations = self.authorize_waiting();
                requests.lifecycle =
                    self.lifecycle
                        .clone()
                        .publish(DynamicLifecycle::ReplacementInputRejected {
                            key: key.clone(),
                            generation: generation.get(),
                            operation: operation.get(),
                        });
                requests.diagnostics = InterpreterRequests::one(self.diagnostics.action(
                    DynamicDiagnostic::ProxyInputRejected {
                        key,
                        generation: generation.get(),
                        input,
                    },
                ));
                Ok(Actions::send(requests))
            }
        }
    }

    fn accept_stopping_input(
        &mut self,
        key: Key,
        generation: NonZeroU64,
        operation: NonZeroU64,
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker>>,
        restorable: Option<ServiceAvailability>,
        witness: ProxyOperationWitness,
        stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
        input: ProxyInputResult<behavior::Here, Worker>,
    ) -> BehaviorActed<Self> {
        let input = match witness.admit(input) {
            Ok(input) => input,
            Err((witness, input)) => {
                self.services.insert(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::Stopping {
                            proxy,
                            restorable,
                            shutdown: ProxyShutdown::AwaitingSettlement(witness),
                            stopped,
                        },
                    },
                );
                return self.reject_input(DynamicSupervisorEvent::ProxyInputSettled(input));
            }
        };
        let (outcome, input) = match entry_stop_result(stopped, input) {
            Ok(receipt) => {
                let (_, proxy, shutdown) = receipt.into_parts();
                let mut requests = DynamicSupervisorRequests::empty();
                match stopped {
                    Some(stopped) => {
                        requests.lifecycle = self
                            .lifecycle
                            .clone()
                            .publish(DynamicLifecycle::StopFinished {
                                key: key.clone(),
                                generation: generation.get(),
                                operation: operation.get(),
                                proxy,
                                result: Ok(stopped),
                            })
                            .combine(self.entry_retired(
                                key,
                                generation.get(),
                                EntryRetirement::Stop,
                            ));
                    }
                    None => {
                        self.services.insert(
                            key,
                            DynamicEntry {
                                creation,
                                generation,
                                operation,
                                phase: DynamicEntryPhase::Stopping {
                                    proxy,
                                    restorable,
                                    shutdown: ProxyShutdown::Accepted(shutdown),
                                    stopped: None,
                                },
                            },
                        );
                    }
                }
                return Ok(Actions::send(requests));
            }
            Err(rejected) => rejected,
        };
        let mut requests = DynamicSupervisorRequests::empty();
        requests.diagnostics = InterpreterRequests::one(self.diagnostics.action(
            DynamicDiagnostic::ProxyShutdownRejected {
                key: key.clone(),
                generation: generation.get(),
                input,
            },
        ));
        requests.lifecycle = match (outcome, restorable) {
            (failure @ EntryStopFailure { stopped: None, .. }, Some(service)) => {
                self.services.insert(
                    key.clone(),
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::Available {
                            proxy: proxy.clone(),
                            service,
                            latest: WorkerChangeDisposition::Committed,
                        },
                    },
                );
                self.lifecycle
                    .clone()
                    .publish(DynamicLifecycle::StopFinished {
                        key,
                        generation: generation.get(),
                        operation: operation.get(),
                        proxy,
                        result: Err(failure),
                    })
            }
            (failure @ EntryStopFailure { stopped: None, .. }, None) => {
                self.services.insert(
                    key.clone(),
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::Retiring(ProxyRetirement {
                            proxy: proxy.clone(),
                            shutdown: ProxyShutdown::Rejected,
                            work: RetiringWork::InterruptedStart,
                            stopped: None,
                        }),
                    },
                );
                self.lifecycle
                    .clone()
                    .publish(DynamicLifecycle::StopFinished {
                        key,
                        generation: generation.get(),
                        operation: operation.get(),
                        proxy,
                        result: Err(failure),
                    })
            }
            (
                failure @ EntryStopFailure {
                    stopped: Some(_), ..
                },
                _,
            ) => self
                .lifecycle
                .clone()
                .publish(DynamicLifecycle::StopFinished {
                    key: key.clone(),
                    generation: generation.get(),
                    operation: operation.get(),
                    proxy,
                    result: Err(failure),
                })
                .combine(self.entry_retired(key, generation.get(), EntryRetirement::Stop)),
        };
        Ok(Actions::send(requests))
    }

    fn accept_retiring_input(
        &mut self,
        key: Key,
        entry: DynamicEntry<Worker>,
        input: ProxyInputResult<behavior::Here, Worker>,
    ) -> BehaviorActed<Self> {
        let DynamicEntry {
            creation,
            generation,
            operation,
            phase:
                DynamicEntryPhase::Retiring(ProxyRetirement {
                    proxy,
                    shutdown,
                    work,
                    stopped,
                }),
        } = entry
        else {
            return self.reject_input(DynamicSupervisorEvent::ProxyInputSettled(input));
        };
        let mut requests = DynamicSupervisorRequests::empty();
        let (proxy, shutdown, remaining_input) = match shutdown {
            ProxyShutdown::AwaitingSettlement(witness) => match witness.admit(input) {
                Ok(SettledItem::Attempted(ItemSettlement::Accepted(receipt))) => {
                    let (_, proxy, operation) = receipt.into_parts();
                    (proxy, ProxyShutdown::Accepted(operation), None)
                }
                Ok(input) => match &work {
                    RetiringWork::Transferred {
                        purpose: ProxyInputPurpose::InterruptedStart(_),
                        ..
                    } => match entry_stop_result(stopped, input) {
                        Ok(receipt) => {
                            let (_, proxy, operation) = receipt.into_parts();
                            (proxy, ProxyShutdown::Accepted(operation), None)
                        }
                        Err((failure, input)) => {
                            requests.lifecycle =
                                self.lifecycle
                                    .clone()
                                    .publish(DynamicLifecycle::StopFinished {
                                        key: key.clone(),
                                        generation: generation.get(),
                                        operation: operation.get(),
                                        proxy: proxy.clone(),
                                        result: Err(failure),
                                    });
                            requests.diagnostics = InterpreterRequests::one(
                                self.diagnostics
                                    .action(DynamicDiagnostic::ProxyShutdownRejected {
                                        key: key.clone(),
                                        generation: generation.get(),
                                        input,
                                    }),
                            );
                            (proxy, ProxyShutdown::Rejected, None)
                        }
                    },
                    _ => {
                        requests.diagnostics = InterpreterRequests::one(self.diagnostics.action(
                            DynamicDiagnostic::ProxyShutdownRejected {
                                key: key.clone(),
                                generation: generation.get(),
                                input,
                            },
                        ));
                        (proxy, ProxyShutdown::Rejected, None)
                    }
                },
                Err((witness, input)) => (
                    proxy,
                    ProxyShutdown::AwaitingSettlement(witness),
                    Some(input),
                ),
            },
            shutdown => (proxy, shutdown, Some(input)),
        };
        let work = match remaining_input {
            None => work,
            Some(input) => match work.settle_input(input) {
                Ok((work, rejected, departure)) => {
                    if let Some((input, initial)) = rejected {
                        requests.diagnostics = InterpreterRequests::one(self.diagnostics.action(
                            DynamicDiagnostic::ProxyInputRejected {
                                key: key.clone(),
                                generation: generation.get(),
                                input,
                            },
                        ));
                        self.reject_start_reports(creation, initial, &mut requests.diagnostics);
                    }
                    if let Some((worker, stopped)) = departure {
                        let at = stopped.at;
                        requests.diagnostics.append(InterpreterRequests::one(
                            self.diagnostics
                                .action(DynamicDiagnostic::RejectedProxyOutcome {
                                    report: ChildReport::new(
                                        creation,
                                        ProxyOutcome::WorkerStopped { worker, stopped },
                                        at,
                                    ),
                                }),
                        ));
                    }
                    work
                }
                Err((work, input)) => {
                    self.services.insert(
                        key,
                        DynamicEntry {
                            creation,
                            generation,
                            operation,
                            phase: DynamicEntryPhase::Retiring(ProxyRetirement {
                                proxy,
                                shutdown,
                                work,
                                stopped,
                            }),
                        },
                    );
                    return self.reject_input(DynamicSupervisorEvent::ProxyInputSettled(input));
                }
            },
        };
        let retirement = ProxyRetirement {
            proxy,
            shutdown,
            work,
            stopped,
        };
        requests.lifecycle = requests
            .lifecycle
            .combine(self.settle_retirement(key, creation, generation, operation, retirement));
        requests.proxy_operations = self.authorize_waiting();
        Ok(Actions::send(requests))
    }

    #[cfg(test)]
    #[expect(
        dead_code,
        reason = "compile-only proof of closed retirement lifecycle construction"
    )]
    fn retirement_lifecycle_is_closed(
        &self,
        key: Key,
        generation: u64,
        operation: u64,
        cause: EntryRetirement,
        change: WorkerChange,
        outcome: CancellationOutcome<Worker>,
    ) {
        let _ = self.entry_retired(key.clone(), generation, cause);
        let _ = self.operation_cancelled(key, generation, operation, change, outcome);
    }

    fn entry_retired(
        &self,
        key: Key,
        generation: u64,
        cause: EntryRetirement,
    ) -> LifecycleRoute::Sends {
        self.lifecycle
            .clone()
            .publish(DynamicLifecycle::EntryRetired {
                key,
                generation,
                cause,
            })
    }

    fn operation_cancelled(
        &self,
        key: Key,
        generation: u64,
        operation: u64,
        change: WorkerChange,
        outcome: CancellationOutcome<Worker>,
    ) -> LifecycleRoute::Sends {
        let lifecycle = self.lifecycle.clone();
        lifecycle
            .clone()
            .publish(DynamicLifecycle::OperationCancelled {
                key: key.clone(),
                generation,
                operation,
                change,
                outcome,
            })
            .combine(lifecycle.publish(DynamicLifecycle::EntryRetired {
                key,
                generation,
                cause: EntryRetirement::Cancellation,
            }))
    }

    fn settle_retirement(
        &mut self,
        key: Key,
        creation: CreationId,
        generation: NonZeroU64,
        operation: NonZeroU64,
        retirement: ProxyRetirement<Worker>,
    ) -> LifecycleRoute::Sends {
        match self.close_retirement(key.clone(), generation.get(), operation.get(), retirement) {
            Ok(lifecycle) => lifecycle,
            Err(retirement) => {
                self.services.insert(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::Retiring(retirement),
                    },
                );
                SendEffects::empty()
            }
        }
    }

    fn close_retirement(
        &self,
        key: Key,
        generation: u64,
        operation: u64,
        retirement: ProxyRetirement<Worker>,
    ) -> Result<LifecycleRoute::Sends, ProxyRetirement<Worker>> {
        let ProxyRetirement {
            proxy,
            shutdown,
            work,
            stopped,
        } = retirement;
        let stopped = match (shutdown, stopped) {
            (shutdown @ (ProxyShutdown::Accepted(_) | ProxyShutdown::Rejected), Some(stopped)) => {
                (shutdown, stopped)
            }
            (shutdown, stopped) => {
                return Err(ProxyRetirement {
                    proxy,
                    shutdown,
                    work,
                    stopped,
                });
            }
        };
        let work = match (work, stopped.1.outcome) {
            // A proxy that stopped normally always reports its initial worker,
            // and that report may arrive after the stop.
            (
                work @ RetiringWork::Transferred {
                    purpose:
                        ProxyInputPurpose::Cancellation(WorkerChange::Start)
                        | ProxyInputPurpose::InterruptedStart(_)
                        | ProxyInputPurpose::SupervisorStart(_),
                    input: ProxyInputCustody::AwaitingOutcome(_),
                },
                Ok(Exit::Normal),
            ) => {
                return Err(ProxyRetirement {
                    proxy,
                    shutdown: stopped.0,
                    work,
                    stopped: Some(stopped.1),
                });
            }
            (work, _) => work,
        };
        match work {
            RetiringWork::StartFailed => {
                Ok(self.entry_retired(key, generation, EntryRetirement::StartFailed))
            }
            RetiringWork::UnexpectedWorkerStopped => {
                Ok(self.entry_retired(key, generation, EntryRetirement::UnexpectedWorkerStopped))
            }
            RetiringWork::InterruptedStart => {
                Ok(self.entry_retired(key, generation, EntryRetirement::Stop))
            }
            RetiringWork::SupervisorShutdown => {
                Ok(self.entry_retired(key, generation, EntryRetirement::Shutdown))
            }
            RetiringWork::CancelledWorkerReturned(change) => Ok(self.operation_cancelled(
                key,
                generation,
                operation,
                change,
                CancellationOutcome::WorkerReturned,
            )),
            RetiringWork::Transferred {
                purpose: ProxyInputPurpose::Cancellation(change),
                input,
            } => {
                let outcome = match input {
                    // The departed proxy took the worker with it and can report no outcome.
                    ProxyInputCustody::AwaitingOutcome(accepted) => {
                        drop(accepted);
                        return Ok(self.entry_retired(
                            key,
                            generation,
                            EntryRetirement::Cancellation,
                        ));
                    }
                    ProxyInputCustody::InputRejected => CancellationOutcome::ProxyInputRejected,
                    ProxyInputCustody::ProxyReported(outcome) => {
                        CancellationOutcome::ProxyReported { outcome }
                    }
                    input => {
                        return Err(ProxyRetirement {
                            proxy,
                            shutdown: stopped.0,
                            work: RetiringWork::Transferred {
                                purpose: ProxyInputPurpose::Cancellation(change),
                                input,
                            },
                            stopped: Some(stopped.1),
                        });
                    }
                };
                Ok(self.operation_cancelled(key, generation, operation, change, outcome))
            }
            RetiringWork::Transferred {
                purpose: ProxyInputPurpose::InterruptedStart(start_operation),
                input,
            } => {
                let shutdown = match stopped.0 {
                    ProxyShutdown::Accepted(operation) => Ok(operation),
                    ProxyShutdown::Rejected => Err(()),
                    ProxyShutdown::AwaitingSettlement(witness) => {
                        return Err(ProxyRetirement {
                            proxy,
                            shutdown: ProxyShutdown::AwaitingSettlement(witness),
                            work: RetiringWork::Transferred {
                                purpose: ProxyInputPurpose::InterruptedStart(start_operation),
                                input,
                            },
                            stopped: Some(stopped.1),
                        });
                    }
                };
                let interrupted = match input {
                    // The departed proxy took the worker with it and can report no outcome.
                    ProxyInputCustody::AwaitingOutcome(accepted) => {
                        drop(accepted);
                        SendEffects::empty()
                    }
                    input => match input.into_interrupted_worker() {
                        Ok(worker) => self.lifecycle.clone().publish(
                            DynamicLifecycle::WorkerChangeInterrupted {
                                key: key.clone(),
                                generation,
                                operation: start_operation.get(),
                                interruption: WorkerChangeInterruption::ExplicitStop { operation },
                                worker,
                            },
                        ),
                        Err(input) => {
                            return Err(ProxyRetirement {
                                proxy,
                                shutdown: match shutdown {
                                    Ok(operation) => ProxyShutdown::Accepted(operation),
                                    Err(()) => ProxyShutdown::Rejected,
                                },
                                work: RetiringWork::Transferred {
                                    purpose: ProxyInputPurpose::InterruptedStart(start_operation),
                                    input,
                                },
                                stopped: Some(stopped.1),
                            });
                        }
                    },
                };
                let retired = self.entry_retired(key.clone(), generation, EntryRetirement::Stop);
                match shutdown {
                    Ok(shutdown_operation) => {
                        drop(shutdown_operation);
                        Ok(interrupted
                            .combine(self.lifecycle.clone().publish(
                                DynamicLifecycle::StopFinished {
                                    key,
                                    generation,
                                    operation,
                                    proxy,
                                    result: Ok(stopped.1),
                                },
                            ))
                            .combine(retired))
                    }
                    Err(()) => {
                        drop(proxy);
                        Ok(interrupted.combine(retired))
                    }
                }
            }
            RetiringWork::Transferred { purpose, input } => {
                let (worker_operation, interruption, cause) = match &purpose {
                    ProxyInputPurpose::ProxyStopped { operation, change } => (
                        *operation,
                        WorkerChangeInterruption::ProxyStopped { change: *change },
                        EntryRetirement::ProxyStopped,
                    ),
                    ProxyInputPurpose::SupervisorStart(operation) => (
                        *operation,
                        WorkerChangeInterruption::SupervisorShutdown {
                            change: WorkerChange::Start,
                        },
                        EntryRetirement::Shutdown,
                    ),
                    ProxyInputPurpose::SupervisorReplacement { operation, service } => {
                        let _ = service;
                        (
                            *operation,
                            WorkerChangeInterruption::SupervisorShutdown {
                                change: WorkerChange::Replacement,
                            },
                            EntryRetirement::Shutdown,
                        )
                    }
                    ProxyInputPurpose::Cancellation(_) | ProxyInputPurpose::InterruptedStart(_) => {
                        return Err(ProxyRetirement {
                            proxy,
                            shutdown: stopped.0,
                            work: RetiringWork::Transferred { purpose, input },
                            stopped: Some(stopped.1),
                        });
                    }
                };
                let retired = self.entry_retired(key.clone(), generation, cause);
                let worker = match input {
                    // The departed proxy took the worker with it and can report no outcome.
                    ProxyInputCustody::AwaitingOutcome(accepted) => {
                        drop(accepted);
                        return Ok(retired);
                    }
                    input => match input.into_interrupted_worker() {
                        Ok(worker) => worker,
                        Err(input) => {
                            return Err(ProxyRetirement {
                                proxy,
                                shutdown: stopped.0,
                                work: RetiringWork::Transferred { purpose, input },
                                stopped: Some(stopped.1),
                            });
                        }
                    },
                };
                drop((proxy, stopped));
                Ok(self
                    .lifecycle
                    .clone()
                    .publish(DynamicLifecycle::WorkerChangeInterrupted {
                        key,
                        generation,
                        operation: worker_operation.get(),
                        interruption,
                        worker,
                    })
                    .combine(retired))
            }
        }
    }

    fn accept_proxy_stop(
        &mut self,
        stopped: crate::ChildStopped<BehaviorAddr<Worker>>,
    ) -> BehaviorActed<Self> {
        let Some((key, entry)) = self.take_proxy_entry(stopped.child) else {
            let mut requests = DynamicSupervisorRequests::empty();
            requests.diagnostics = InterpreterRequests::one(
                self.diagnostics
                    .action(DynamicDiagnostic::RejectedProxyStop { stopped }),
            );
            return Ok(Actions::send(requests));
        };
        let DynamicEntry {
            creation,
            generation,
            operation,
            phase,
        } = entry;
        match phase {
            phase @ (DynamicEntryPhase::CreatingProxy { .. }
            | DynamicEntryPhase::ShuttingDownProxyCreation
            | DynamicEntryPhase::DrainingProxyCreationStop
            | DynamicEntryPhase::CancellingProxyCreation
            | DynamicEntryPhase::StoppingProxyCreation { .. })
                if !self.early_exits.contains_key(&creation) =>
            {
                self.early_exits.insert(creation, stopped);
                self.services.insert(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase,
                    },
                );
                Ok(Actions::cont())
            }
            DynamicEntryPhase::Stopping {
                proxy,
                restorable,
                shutdown: ProxyShutdown::AwaitingSettlement(witness),
                stopped: None,
            } => {
                self.services.insert(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::Stopping {
                            proxy,
                            restorable,
                            shutdown: ProxyShutdown::AwaitingSettlement(witness),
                            stopped: Some(stopped),
                        },
                    },
                );
                Ok(Actions::cont())
            }
            DynamicEntryPhase::Stopping {
                proxy,
                restorable: _,
                shutdown: ProxyShutdown::Accepted(shutdown),
                stopped: None,
            } => {
                drop(shutdown);
                let mut requests = DynamicSupervisorRequests::empty();
                requests.lifecycle = self
                    .lifecycle
                    .clone()
                    .publish(DynamicLifecycle::StopFinished {
                        key: key.clone(),
                        generation: generation.get(),
                        operation: operation.get(),
                        proxy,
                        result: Ok(stopped),
                    })
                    .combine(self.entry_retired(key, generation.get(), EntryRetirement::Stop));
                Ok(Actions::send(requests))
            }
            DynamicEntryPhase::Retiring(ProxyRetirement {
                proxy,
                shutdown,
                work,
                stopped: None,
            }) => {
                let mut requests = DynamicSupervisorRequests::empty();
                let retirement = ProxyRetirement {
                    proxy,
                    shutdown,
                    work,
                    stopped: Some(stopped),
                };
                requests.lifecycle =
                    self.settle_retirement(key, creation, generation, operation, retirement);
                requests.proxy_operations = self.authorize_waiting();
                Ok(Actions::send(requests))
            }
            phase => {
                let mut requests = DynamicSupervisorRequests::empty();
                requests.diagnostics = InterpreterRequests::one(
                    self.diagnostics
                        .action(DynamicDiagnostic::RejectedProxyStop { stopped }),
                );
                requests.lifecycle = self.accept_unrequested_proxy_stop(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase,
                    },
                    stopped,
                );
                requests.proxy_operations = self.authorize_waiting();
                Ok(Actions::send(requests))
            }
        }
    }

    /// Retire an entry whose proxy stopped although nothing had asked it to.
    ///
    /// A worker change that the proxy had not finished is interrupted. If its
    /// input is still unsettled, the entry retires with that settlement, which
    /// returns the worker. An entry whose proxy already stopped is kept.
    fn accept_unrequested_proxy_stop(
        &mut self,
        key: Key,
        entry: DynamicEntry<Worker>,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    ) -> LifecycleRoute::Sends {
        let DynamicEntry {
            creation,
            generation,
            operation,
            phase,
        } = entry;
        let (change, submission) = match phase {
            DynamicEntryPhase::Available { .. }
            | DynamicEntryPhase::WaitingForProxyOutcome { .. }
            | DynamicEntryPhase::ReplacementAwaitingOutcome { .. } => {
                return self.entry_retired(key, generation.get(), EntryRetirement::ProxyStopped);
            }
            DynamicEntryPhase::WaitingForStartup { submission, .. } => {
                (WorkerChange::Start, submission)
            }
            DynamicEntryPhase::ReplacementQueued { submission, .. } => {
                (WorkerChange::Replacement, submission)
            }
            phase => {
                let phase = match phase {
                    DynamicEntryPhase::WaitingForProxyInput { proxy, pending } => {
                        DynamicEntryPhase::Retiring(ProxyRetirement::unrequested(
                            proxy,
                            stopped,
                            operation,
                            WorkerChange::Start,
                            pending,
                        ))
                    }
                    DynamicEntryPhase::ReplacementAwaitingReceipt { proxy, witness, .. } => {
                        DynamicEntryPhase::Retiring(ProxyRetirement::unrequested(
                            proxy,
                            stopped,
                            operation,
                            WorkerChange::Replacement,
                            PendingProxyInput::new(witness),
                        ))
                    }
                    phase => phase,
                };
                self.services.insert(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase,
                    },
                );
                return SendEffects::empty();
            }
        };
        self.lifecycle
            .clone()
            .publish(DynamicLifecycle::WorkerChangeInterrupted {
                key: key.clone(),
                generation: generation.get(),
                operation: operation.get(),
                interruption: WorkerChangeInterruption::ProxyStopped { change },
                worker: InterruptedWorker::Submission(submission),
            })
            .combine(self.entry_retired(key, generation.get(), EntryRetirement::ProxyStopped))
    }

    fn reject_proxy_report(
        &mut self,
        key: Key,
        entry: DynamicEntry<Worker>,
        report: ChildReport<ProxyOutcome<Worker>>,
    ) -> BehaviorActed<Self> {
        self.services.insert(key, entry);
        let mut requests = DynamicSupervisorRequests::empty();
        requests.diagnostics = InterpreterRequests::one(
            self.diagnostics
                .action(DynamicDiagnostic::RejectedProxyOutcome { report }),
        );
        Ok(Actions::send(requests))
    }

    fn accept_proxy_report(
        &mut self,
        report: ChildReport<ProxyOutcome<Worker>>,
        initial_stop: Option<(
            crate::worker::WorkerAttempt,
            ChildStopped<BehaviorAddr<Worker>>,
        )>,
    ) -> BehaviorActed<Self> {
        let (child, at) = (report.child, report.at);
        let Some((key, mut entry)) = self.take_proxy_entry(child) else {
            let mut requests = DynamicSupervisorRequests::empty();
            requests.diagnostics = InterpreterRequests::one(
                self.diagnostics
                    .action(DynamicDiagnostic::RejectedProxyOutcome { report }),
            );
            return Ok(Actions::send(requests));
        };
        let pending = match &mut entry.phase {
            DynamicEntryPhase::WaitingForProxyInput { pending, .. }
            | DynamicEntryPhase::Retiring(ProxyRetirement {
                work:
                    RetiringWork::Transferred {
                        purpose:
                            ProxyInputPurpose::Cancellation(WorkerChange::Start)
                            | ProxyInputPurpose::InterruptedStart(_)
                            | ProxyInputPurpose::SupervisorStart(_)
                            | ProxyInputPurpose::ProxyStopped {
                                change: WorkerChange::Start,
                                ..
                            },
                        input: ProxyInputCustody::AwaitingSettlement(pending),
                    },
                ..
            }) => Some(pending),
            _ => None,
        };
        let outcome = match (pending, report.report) {
            (
                Some(pending),
                outcome @ (ProxyOutcome::Initial { .. } | ProxyOutcome::WorkerStopped { .. }),
            ) => {
                return match pending.retain_report(outcome, at) {
                    Ok(()) => {
                        self.services.insert(key, entry);
                        Ok(Actions::cont())
                    }
                    Err(outcome) => {
                        self.reject_proxy_report(key, entry, ChildReport::new(child, outcome, at))
                    }
                };
            }
            (_, outcome) => outcome,
        };
        let DynamicEntry {
            creation,
            generation,
            operation,
            phase,
        } = entry;
        match (phase, outcome) {
            (
                DynamicEntryPhase::WaitingForProxyOutcome {
                    proxy,
                    operation: proxy_operation,
                },
                ProxyOutcome::Initial {
                    outcome:
                        InitialWorkerOutcome::Resolved {
                            result: WorkerStartResult::Ready { attempt },
                        },
                },
            ) => {
                drop(proxy_operation);
                if let Some((worker, stopped)) = initial_stop {
                    let mut requests = self.worker_stopped(
                        key,
                        generation,
                        operation,
                        creation,
                        proxy,
                        attempt,
                        WorkerChangeDisposition::Committed,
                        (worker, stopped),
                    );
                    requests.proxy_operations.append(self.authorize_waiting());
                    return Ok(Actions::send(requests));
                }
                self.services.insert(
                    key.clone(),
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::Available {
                            proxy: proxy.clone(),
                            service: ServiceAvailability::Ready { worker: attempt },
                            latest: WorkerChangeDisposition::Committed,
                        },
                    },
                );
                let waiting = self.authorize_waiting();
                let mut requests = DynamicSupervisorRequests::empty();
                requests.proxy_operations = waiting;
                requests.lifecycle = self.lifecycle.clone().publish(DynamicLifecycle::Started {
                    key,
                    generation: generation.get(),
                    operation: operation.get(),
                    proxy,
                });
                Ok(Actions::send(requests))
            }
            (
                DynamicEntryPhase::WaitingForProxyOutcome {
                    proxy,
                    operation: proxy_operation,
                },
                ProxyOutcome::Initial { outcome },
            ) => {
                drop(proxy_operation);
                let (retirement, shutdown_request) =
                    ProxyRetirement::begin(creation, proxy, RetiringWork::StartFailed);
                self.services.insert(
                    key.clone(),
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::Retiring(retirement),
                    },
                );
                let mut proxy_operations = SourceActions::empty();
                proxy_operations.send(shutdown_request);
                let waiting = self.authorize_waiting();
                let mut requests = DynamicSupervisorRequests::empty();
                requests.proxy_operations = proxy_operations;
                requests.proxy_operations.append(waiting);
                requests.lifecycle =
                    self.lifecycle
                        .clone()
                        .publish(DynamicLifecycle::StartOutcomeRejected {
                            key,
                            generation: generation.get(),
                            operation: operation.get(),
                            outcome,
                        });
                Ok(Actions::send(requests))
            }
            (
                DynamicEntryPhase::ReplacementQueued {
                    proxy,
                    service: ServiceAvailability::Ready { worker, .. },
                    submission,
                },
                ProxyOutcome::WorkerStopped {
                    worker: stopped_worker,
                    stopped,
                },
            ) if stopped_worker == worker && stopped.child == worker.creation() => {
                self.services.insert(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::ReplacementQueued {
                            proxy,
                            service: ServiceAvailability::Empty { previous: worker },
                            submission,
                        },
                    },
                );
                Ok(Actions::cont())
            }
            (
                DynamicEntryPhase::ReplacementAwaitingReceipt {
                    proxy,
                    service: ServiceAvailability::Ready { worker, .. },
                    witness,
                },
                ProxyOutcome::WorkerStopped {
                    worker: stopped_worker,
                    stopped,
                },
            ) if stopped_worker == worker && stopped.child == worker.creation() => {
                self.services.insert(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::ReplacementAwaitingReceipt {
                            proxy,
                            service: ServiceAvailability::Empty { previous: worker },
                            witness,
                        },
                    },
                );
                Ok(Actions::cont())
            }
            (
                DynamicEntryPhase::ReplacementAwaitingOutcome {
                    proxy,
                    service: ServiceAvailability::Ready { worker, .. },
                    operation: proxy_operation,
                },
                ProxyOutcome::WorkerStopped {
                    worker: stopped_worker,
                    stopped,
                },
            ) if stopped_worker == worker && stopped.child == worker.creation() => {
                self.services.insert(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::ReplacementAwaitingOutcome {
                            proxy,
                            service: ServiceAvailability::Empty { previous: worker },
                            operation: proxy_operation,
                        },
                    },
                );
                Ok(Actions::cont())
            }
            (
                DynamicEntryPhase::ReplacementAwaitingOutcome {
                    proxy,
                    service,
                    operation: proxy_operation,
                },
                ProxyOutcome::Replacement { outcome },
            ) => {
                let current_worker = match &service {
                    ServiceAvailability::Ready { worker, .. }
                    | ServiceAvailability::Empty { previous: worker } => worker,
                };
                match &outcome {
                    ReplacementOutcome::WorkerAttemptsExhausted { replaces, .. }
                    | ReplacementOutcome::CancelledBeforeBirth { replaces, .. }
                    | ReplacementOutcome::RetainedByProxy { replaces, .. }
                    | ReplacementOutcome::Resolved { replaces, .. }
                        if replaces != current_worker =>
                    {
                        return self.reject_proxy_report(
                            key,
                            DynamicEntry {
                                creation,
                                generation,
                                operation,
                                phase: DynamicEntryPhase::ReplacementAwaitingOutcome {
                                    proxy,
                                    service,
                                    operation: proxy_operation,
                                },
                            },
                            ChildReport::new(child, ProxyOutcome::Replacement { outcome }, at),
                        );
                    }
                    _ => {}
                }

                let replacement = match outcome {
                    ReplacementOutcome::Resolved {
                        replaces: _,
                        result: WorkerStartResult::Ready { attempt },
                    } => Ok(ServiceAvailability::Ready { worker: attempt }),
                    ReplacementOutcome::NotReplaceable { worker, phase } => {
                        Err((service, ReplacementFailure::ProxyRefused { worker, phase }))
                    }
                    ReplacementOutcome::WorkerAttemptsExhausted {
                        replaces: _,
                        worker,
                    } => Err((
                        service,
                        ReplacementFailure::WorkerAttemptsExhausted { worker },
                    )),
                    ReplacementOutcome::Resolved {
                        replaces,
                        result: WorkerStartResult::CreationRejected { rejection, stopped },
                    } => Err((
                        ServiceAvailability::Empty { previous: replaces },
                        ReplacementFailure::WorkerCreationRejected { rejection, stopped },
                    )),
                    ReplacementOutcome::Resolved {
                        replaces: _,
                        result: WorkerStartResult::Unavailable { attempt, drain },
                    } => Err((
                        ServiceAvailability::Empty { previous: attempt },
                        ReplacementFailure::WorkerUnavailable { drain },
                    )),
                    outcome @ (ReplacementOutcome::CancelledBeforeBirth { .. }
                    | ReplacementOutcome::RetainedByProxy { .. }) => {
                        return self.reject_proxy_report(
                            key,
                            DynamicEntry {
                                creation,
                                generation,
                                operation,
                                phase: DynamicEntryPhase::ReplacementAwaitingOutcome {
                                    proxy,
                                    service,
                                    operation: proxy_operation,
                                },
                            },
                            ChildReport::new(child, ProxyOutcome::Replacement { outcome }, at),
                        );
                    }
                };
                let (service, lifecycle) = match replacement {
                    Ok(service) => (
                        service,
                        DynamicLifecycle::Replaced {
                            key: key.clone(),
                            generation: generation.get(),
                            operation: operation.get(),
                            proxy: proxy.clone(),
                        },
                    ),
                    Err((service, failure)) => (
                        service,
                        DynamicLifecycle::ReplacementFailed {
                            key: key.clone(),
                            generation: generation.get(),
                            operation: operation.get(),
                            failure,
                        },
                    ),
                };
                drop(proxy_operation);
                self.services.insert(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::Available {
                            proxy,
                            service,
                            latest: WorkerChangeDisposition::Committed,
                        },
                    },
                );
                let mut requests = DynamicSupervisorRequests::empty();
                requests.proxy_operations = self.authorize_waiting();
                requests.lifecycle = self.lifecycle.clone().publish(lifecycle);
                Ok(Actions::send(requests))
            }
            (
                DynamicEntryPhase::Retiring(ProxyRetirement {
                    proxy,
                    shutdown,
                    work:
                        RetiringWork::Transferred {
                            purpose,
                            input: ProxyInputCustody::AwaitingOutcome(proxy_operation),
                        },
                    stopped,
                }),
                outcome @ (ProxyOutcome::Initial { .. } | ProxyOutcome::Replacement { .. }),
            ) => {
                match (&purpose, &outcome) {
                    (
                        ProxyInputPurpose::Cancellation(WorkerChange::Start)
                        | ProxyInputPurpose::InterruptedStart(_)
                        | ProxyInputPurpose::SupervisorStart(_),
                        ProxyOutcome::Initial { .. },
                    )
                    | (
                        ProxyInputPurpose::Cancellation(WorkerChange::Replacement)
                        | ProxyInputPurpose::SupervisorReplacement { .. },
                        ProxyOutcome::Replacement { .. },
                    ) => {}
                    _ => {
                        return self.reject_proxy_report(
                            key,
                            DynamicEntry {
                                creation,
                                generation,
                                operation,
                                phase: DynamicEntryPhase::Retiring(ProxyRetirement {
                                    proxy,
                                    shutdown,
                                    work: RetiringWork::Transferred {
                                        purpose,
                                        input: ProxyInputCustody::AwaitingOutcome(proxy_operation),
                                    },
                                    stopped,
                                }),
                            },
                            ChildReport::new(child, outcome, at),
                        );
                    }
                }
                drop(proxy_operation);
                let retirement = ProxyRetirement {
                    proxy,
                    shutdown,
                    work: RetiringWork::Transferred {
                        purpose,
                        input: ProxyInputCustody::ProxyReported(outcome),
                    },
                    stopped,
                };
                let mut requests = DynamicSupervisorRequests::empty();
                requests.lifecycle =
                    self.settle_retirement(key, creation, generation, operation, retirement);
                requests.proxy_operations = self.authorize_waiting();
                Ok(Actions::send(requests))
            }
            (
                phase,
                ProxyOutcome::Unavailable {
                    sender,
                    phase: proxy_phase,
                    command,
                },
            ) => {
                self.services.insert(
                    key.clone(),
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase,
                    },
                );
                let mut requests = DynamicSupervisorRequests::empty();
                requests.lifecycle =
                    self.lifecycle
                        .clone()
                        .publish(DynamicLifecycle::CommandUnavailable {
                            key,
                            generation: generation.get(),
                            sender,
                            proxy_phase,
                            command,
                        });
                Ok(Actions::send(requests))
            }
            (
                DynamicEntryPhase::Available {
                    proxy,
                    service: ServiceAvailability::Ready { worker },
                    latest,
                },
                ProxyOutcome::WorkerStopped {
                    worker: stopped_worker,
                    stopped,
                },
            ) if worker == stopped_worker && stopped.child == worker.creation() => {
                Ok(Actions::send(self.worker_stopped(
                    key,
                    generation,
                    operation,
                    creation,
                    proxy,
                    worker,
                    latest,
                    (stopped_worker, stopped),
                )))
            }
            (phase, outcome) => {
                self.services.insert(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase,
                    },
                );
                let mut requests = DynamicSupervisorRequests::empty();
                requests.diagnostics = InterpreterRequests::one(self.diagnostics.action(
                    DynamicDiagnostic::RejectedProxyOutcome {
                        report: ChildReport::new(child, outcome, at),
                    },
                ));
                Ok(Actions::send(requests))
            }
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the current directory entry and the exact departure"
    )]
    fn worker_stopped(
        &mut self,
        key: Key,
        generation: NonZeroU64,
        operation: NonZeroU64,
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker>>,
        worker: crate::worker::WorkerAttempt,
        latest: WorkerChangeDisposition,
        (reported_worker, stopped): (
            crate::worker::WorkerAttempt,
            ChildStopped<BehaviorAddr<Worker>>,
        ),
    ) -> <Self as Behavior>::Sends {
        let disposition = self.unexpected_exit;
        let mut proxy_operations = SourceActions::empty();
        let phase = match disposition {
            UnexpectedExit::KeepEmpty => DynamicEntryPhase::Available {
                proxy,
                service: ServiceAvailability::Empty { previous: worker },
                latest,
            },
            UnexpectedExit::Retire => {
                let (retirement, shutdown_request) =
                    ProxyRetirement::begin(creation, proxy, RetiringWork::UnexpectedWorkerStopped);
                proxy_operations.send(shutdown_request);
                DynamicEntryPhase::Retiring(retirement)
            }
        };
        self.services.insert(
            key.clone(),
            DynamicEntry {
                creation,
                generation,
                operation,
                phase,
            },
        );
        let mut requests = DynamicSupervisorRequests::empty();
        requests.proxy_operations = proxy_operations;
        requests.lifecycle =
            self.lifecycle
                .clone()
                .publish(DynamicLifecycle::UnexpectedWorkerStopped {
                    key,
                    generation: generation.get(),
                    worker: reported_worker,
                    stopped,
                    disposition,
                });
        requests
    }

    fn reject_start_reports(
        &self,
        creation: CreationId,
        initial: Option<InitialProxyReport<Worker>>,
        diagnostics: &mut InterpreterRequests<
            DiagnosticAction<DiagnosticRouteType, DynamicDiagnostic<Key, Worker>>,
        >,
    ) {
        if let Some(InitialProxyReport {
            outcome,
            at,
            stopped,
        }) = initial
        {
            let stopped = stopped.map(|(worker, stopped)| {
                let at = stopped.at;
                (ProxyOutcome::WorkerStopped { worker, stopped }, at)
            });
            for (outcome, at) in [Some((ProxyOutcome::Initial { outcome }, at)), stopped]
                .into_iter()
                .flatten()
            {
                diagnostics.append(InterpreterRequests::one(self.diagnostics.action(
                    DynamicDiagnostic::RejectedProxyOutcome {
                        report: ChildReport::new(creation, outcome, at),
                    },
                )));
            }
        }
    }
}

fn entry_stop_result<Worker>(
    stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
    input: ProxyInputResult<behavior::Here, Worker>,
) -> Result<
    crate::proxy::ProxyInputReceipt<Worker>,
    (
        EntryStopFailure<BehaviorAddr<Worker>>,
        ProxyInputResult<behavior::Here, Worker>,
    ),
>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    match input {
        SettledItem::Attempted(ItemSettlement::Accepted(receipt)) => Ok(receipt),
        SettledItem::Attempted(ItemSettlement::Rejected { item, reason }) => Err((
            EntryStopFailure {
                reason: EntryStopFailureReason::ControlRejected(reason),
                stopped,
            },
            SettledItem::Attempted(ItemSettlement::Rejected { item, reason }),
        )),
        SettledItem::Attempted(ItemSettlement::Corrupt { item, fault }) => Err((
            EntryStopFailure {
                reason: EntryStopFailureReason::InterpreterCorrupt(fault),
                stopped,
            },
            SettledItem::Attempted(ItemSettlement::Corrupt { item, fault }),
        )),
        SettledItem::Unattempted(item) => Err((
            EntryStopFailure {
                reason: EntryStopFailureReason::InterpretationSkipped,
                stopped,
            },
            SettledItem::Unattempted(item),
        )),
        SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
            match prerequisite {}
        }
    }
}

impl<Key, Worker, LifecycleRoute, DiagnosticRouteType, Replies> Behavior
    for DynamicSupervisor<Key, Worker, LifecycleRoute, DiagnosticRouteType, Replies>
where
    Key: Clone + Ord + Send + Sync,
    Worker: Behavior + Send,
    BehaviorAddr<Worker>: EndpointAddress,
    <BehaviorAddr<Worker> as Address>::Nonce: Send,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    EstablishedActor<StableProxy<Worker>>: Clone + Send,
    LifecycleRoute: LifecycleSink<DynamicLifecycle<Key, Worker>, BehaviorAddr<Worker>> + Clone,
    LifecycleRoute::Sends: behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Replies>>,
    DiagnosticRouteType: crate::DiagnosticRoute<DynamicDiagnostic<Key, Worker>> + Clone,
    Replies: ReplyChannel<BehaviorAddr<Worker>>,
    ReplySends<Replies, BehaviorAddr<Worker>, StartReply<Key, Worker>>:
        behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Replies>>,
    ReplySends<Replies, BehaviorAddr<Worker>, ReplaceReply<Key, Worker>>:
        behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Replies>>,
    ReplySends<Replies, BehaviorAddr<Worker>, StopReply<Key>>:
        behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Replies>>,
    ReplySends<Replies, BehaviorAddr<Worker>, QueryReply<Key, Worker::Protocol>>:
        behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Replies>>,
    ReplySends<Replies, BehaviorAddr<Worker>, CancellationReceipt<Key, Worker>>:
        behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Replies>>,
{
    type Protocol = MessageProtocol<BehaviorAddr<Worker>, DynamicCommand<Key, Worker, Replies>>;
    type Event = DynamicSupervisorEvent<Key, Worker, Replies>;
    type Sends = DynamicSupervisorRequests<
        InterpreterRequests<ObserveChild<Worker::Protocol, ChildHead>>,
        SourceActions<ProxyOperation<behavior::Here, Worker>>,
        SourceActions<ScheduleAfter>,
        ReplySends<Replies, BehaviorAddr<Worker>, StartReply<Key, Worker>>,
        ReplySends<Replies, BehaviorAddr<Worker>, ReplaceReply<Key, Worker>>,
        ReplySends<Replies, BehaviorAddr<Worker>, StopReply<Key>>,
        ReplySends<Replies, BehaviorAddr<Worker>, QueryReply<Key, Worker::Protocol>>,
        ReplySends<Replies, BehaviorAddr<Worker>, CancellationReceipt<Key, Worker>>,
        LifecycleRoute::Sends,
        InterpreterRequests<DiagnosticAction<DiagnosticRouteType, DynamicDiagnostic<Key, Worker>>>,
    >;
    type Ph = Never;
    type Error = DynamicSupervisorEvent<Key, Worker, Replies>;
    type Birth = Births<StableProxy<Worker>>;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }

    fn transition(&mut self, _: ActiveTurn, input: Self::Event) -> BehaviorActed<Self> {
        let acted = match input {
            DynamicSupervisorEvent::Command(User { message, .. }) => self.command(message),
            DynamicSupervisorEvent::ProxyCreationsSettled(proxies) => {
                self.accept_creations(proxies)
            }
            DynamicSupervisorEvent::ProxyInputSettled(input) => self.accept_proxy_input(input),
            DynamicSupervisorEvent::ProxyReported(report) => self.accept_proxy_report(report, None),
            DynamicSupervisorEvent::ProxyDiagnosed(report) => {
                let mut requests = DynamicSupervisorRequests::empty();
                requests.diagnostics = InterpreterRequests::one(
                    self.diagnostics
                        .action(DynamicDiagnostic::ProxyDiagnosticReported { report }),
                );
                Ok(Actions::send(requests))
            }
            DynamicSupervisorEvent::ProxyStopped(stopped) => self.accept_proxy_stop(stopped),
            DynamicSupervisorEvent::Shutdown(_) => self.begin_shutdown(),
            DynamicSupervisorEvent::ShutdownScheduleSettled(input) => {
                match &mut self.availability {
                    SupervisorAvailability::ShuttingDown(deadline) => deadline
                        .accept_schedule(input)
                        .map(|()| Actions::cont())
                        .map_err(DynamicSupervisorEvent::ShutdownScheduleSettled),
                    SupervisorAvailability::Accepting(_) => {
                        Err(DynamicSupervisorEvent::ShutdownScheduleSettled(input))
                    }
                }
            }
            DynamicSupervisorEvent::ShutdownElapsed(elapsed) => match &mut self.availability {
                SupervisorAvailability::ShuttingDown(deadline) => deadline
                    .accept_elapsed(elapsed)
                    .map(|()| Actions::cont())
                    .map_err(DynamicSupervisorEvent::ShutdownElapsed),
                SupervisorAvailability::Accepting(_) => {
                    Err(DynamicSupervisorEvent::ShutdownElapsed(elapsed))
                }
            },
        };
        self.apply_shutdown_step(acted)
    }
}

#[cfg(test)]
mod tests {
    use core::convert::Infallible;
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::Instant;

    use behavior::{
        ActiveTurn, Address, Behavior, BehaviorActed, ChildCreationOutcome, ChildHead, ChildReport,
        CommittedChild, CreationId, CreationKind, CreationSettlement, Creations, CreationsSettled,
        EndpointAddress, EstablishedActor, ItemSettlement, MessageProtocol, Never, NoBirths,
        NoSends, Protocol, Recipient, SettledItem, User,
    };

    use super::{
        Config, DynamicCommand, DynamicDiagnostic, DynamicLifecycle, DynamicStatus,
        DynamicSupervisorEvent, EntryCapacity, EntryRetirement, QueryReply, UnexpectedExit, new,
    };
    use crate::proxy::ProxyInputReceipt;
    use crate::proxy::{
        InitialWorkerOutcome, ProxyOperation, ProxyOutcome, ProxyPhase, ReplacementOutcome,
        StableProxy, WorkerStartResult,
    };
    use crate::worker::StartupLimit;
    use crate::worker::{WorkerAttempt, WorkerSubmission};
    use crate::{
        Activate as _, ActorDrainPolicy, ChildStopped, Crash, DiagnosticDisposition, Exit,
        LogicalReplies,
    };

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct TestAddr(u64);

    impl Address for TestAddr {
        type Nonce = u64;
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct TestEndpoint(u64);

    struct TestInstalled<B: Behavior> {
        endpoint: TestEndpoint,
        control: mpsc::Sender<B::Event>,
        inbox: Arc<Mutex<mpsc::Receiver<B::Event>>>,
    }

    impl<B: Behavior> Clone for TestInstalled<B> {
        fn clone(&self) -> Self {
            Self {
                endpoint: self.endpoint,
                control: self.control.clone(),
                inbox: Arc::clone(&self.inbox),
            }
        }
    }

    impl<B: Behavior> TestInstalled<B> {
        fn new(endpoint: TestEndpoint) -> Self {
            let (control, inbox) = mpsc::channel();
            Self {
                endpoint,
                control,
                inbox: Arc::new(Mutex::new(inbox)),
            }
        }
    }

    impl EndpointAddress for TestAddr {
        type Established<P>
            = TestEndpoint
        where
            P: Protocol<Addr = Self>;

        type Installed<B>
            = TestInstalled<B>
        where
            B: Behavior<Protocol: Protocol<Addr = Self>>;

        fn recipient<B>(installed: &Self::Installed<B>) -> TestEndpoint
        where
            B: Behavior<Protocol: Protocol<Addr = Self>>,
        {
            installed.endpoint
        }

        fn address<P>(endpoint: &TestEndpoint) -> Self
        where
            P: Protocol<Addr = Self>,
        {
            TestAddr(endpoint.0)
        }
    }

    #[derive(Debug, Eq, PartialEq)]
    struct TestWorker(u8);

    impl Behavior for TestWorker {
        type Protocol = MessageProtocol<TestAddr, Never>;
        type Event = User<TestAddr, Never>;
        type Sends = NoSends;
        type Ph = Never;
        type Error = Never;
        type Birth = NoBirths;

        fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
            match event.message {}
        }
    }

    fn replacement_settlement(
        creation: CreationId,
        previous: CreationId,
    ) -> CreationsSettled<TestAddr, StableProxy<TestWorker>> {
        CreationsSettled::new(CreationSettlement::Settled(Creations::one(
            SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::<
                StableProxy<TestWorker>,
                ChildHead,
            >::Unavailable {
                id: creation,
                kind: CreationKind::Replacement { previous },
            })),
        )))
    }

    fn established_birth_settlement(
        creation: CreationId,
        endpoint_id: u64,
    ) -> CreationsSettled<TestAddr, StableProxy<TestWorker>> {
        CreationsSettled::new(CreationSettlement::Settled(Creations::one(
            SettledItem::Attempted(ItemSettlement::Accepted(ChildCreationOutcome::<
                StableProxy<TestWorker>,
                ChildHead,
            >::Established(
                CommittedChild::new(
                    creation,
                    CreationKind::Birth,
                    EstablishedActor::issued(TestInstalled::new(TestEndpoint(endpoint_id))),
                ),
            ))),
        )))
    }

    #[test]
    fn wrong_kind_creation_settlement_is_rejected_without_mutating_directory_or_early_exit() {
        let mut supervisor =
            new::<u32, TestWorker, _, _>(
                Config {
                    entries: EntryCapacity::new(4).expect("positive capacity"),
                    startup: StartupLimit::new(1).expect("positive startup"),
                    exit: UnexpectedExit::KeepEmpty,
                    shutdown: ActorDrainPolicy::WaitForActorGraph,
                    lifecycle: Recipient::<
                        MessageProtocol<TestAddr, DynamicLifecycle<u32, TestWorker>>,
                    >::global(TestAddr(90)),
                    diagnostics: DiagnosticDisposition::<Infallible>::terminate(),
                },
            )
            .with_replies::<LogicalReplies>()
            .initialize()
            .unwrap_or_else(|_| panic!("dynamic supervisor initializes"))
            .behavior;

        let started = supervisor
            .receive(
                TestAddr(1),
                DynamicCommand::Start {
                    key: 7,
                    submission: WorkerSubmission::new(TestWorker(42)),
                    reply_to: Recipient::global(TestAddr(11)),
                },
            )
            .unwrap_or_else(|_| panic!("start accepted"));
        let proxy_creation = started
            .creates
            .into_iter()
            .next()
            .expect("one proxy creation")
            .id();

        // 1. Wrong-kind (`CreationKind::Replacement`) settlement matching a creating proxy's `CreationId`
        //    MUST be rejected intact without retiring or mutating the creating entry!
        let Err(rejected) = supervisor.on(replacement_settlement(proxy_creation, proxy_creation))
        else {
            panic!("replacement-kind proxy settlement must be rejected");
        };
        match rejected {
            DynamicSupervisorEvent::ProxyCreationsSettled(returned) => {
                let CreationSettlement::Settled(items) = returned.into_settlement() else {
                    panic!("expected settled items returned intact");
                };
                let item = items.into_one().unwrap_or_else(|_| panic!("single item"));
                let (returned_id, returned_kind) = crate::proxy::proxy_creation_identity(&item);
                assert_eq!(returned_id, proxy_creation);
                assert_eq!(
                    returned_kind,
                    CreationKind::Replacement {
                        previous: proxy_creation
                    }
                );
            }
            _ => panic!("expected ProxyCreationsSettled returned intact"),
        }

        // Query confirms key 7 is STILL in `CreatingProxy`!
        let queried = supervisor
            .receive(
                TestAddr(1),
                DynamicCommand::Query {
                    key: 7,
                    reply_to: Recipient::global(TestAddr(12)),
                },
            )
            .unwrap_or_else(|_| panic!("query succeeds"));
        assert!(matches!(
            queried.sends.query_replies[0].message,
            QueryReply::Known {
                key: 7,
                status: DynamicStatus::CreatingProxy,
            }
        ));

        // 2. Buffer an early proxy stop AND stop the entry explicitly (`StoppingProxyCreation`),
        //    then verify wrong-kind settlement STILL leaves both the entry and buffered early exit intact!
        let early_stop = ChildStopped::new(proxy_creation, Ok(Exit::Normal), Instant::now());
        let buffered = supervisor
            .on(early_stop)
            .unwrap_or_else(|_| panic!("early proxy exit buffered"));
        assert!(buffered.sends.lifecycle.is_empty());

        let stop_cmd = supervisor
            .receive(
                TestAddr(1),
                DynamicCommand::Stop {
                    key: 7,
                    reply_to: Recipient::global(TestAddr(13)),
                },
            )
            .unwrap_or_else(|_| panic!("explicit stop accepted"));
        assert_eq!(stop_cmd.sends.stop_replies[0].message, Ok(7));

        let Err(rejected_with_early_exit) =
            supervisor.on(replacement_settlement(proxy_creation, proxy_creation))
        else {
            panic!("replacement-kind settlement with buffered early exit must be rejected");
        };
        assert!(matches!(
            rejected_with_early_exit,
            DynamicSupervisorEvent::ProxyCreationsSettled(_)
        ));

        // 3. Genuine `CreationKind::Birth` settlement now consumes the preserved entry + buffered early exit!
        let settled_birth = supervisor
            .on(established_birth_settlement(proxy_creation, 500))
            .unwrap_or_else(|_| panic!("birth settlement commits and retires departed proxy"));
        assert!(
            settled_birth
                .sends
                .lifecycle
                .iter()
                .any(|delivery| matches!(
                    delivery.message,
                    DynamicLifecycle::EntryRetired {
                        key: 7,
                        cause: EntryRetirement::Stop,
                        ..
                    }
                ))
        );
    }

    fn accept_proxy_operation(
        operation: ProxyOperation<behavior::Here, TestWorker>,
        endpoint_id: u64,
    ) -> crate::proxy::ProxyInputResult<behavior::Here, TestWorker> {
        let (creation, _, id) = operation.into_parts();
        SettledItem::Attempted(ItemSettlement::Accepted(ProxyInputReceipt::new(
            creation,
            EstablishedActor::issued(TestInstalled::new(TestEndpoint(endpoint_id))),
            id,
        )))
    }

    #[test]
    fn duplicate_early_exit_replacement_worker_stops_and_buffered_start_report_rejection_are_exact()
    {
        let mut supervisor =
            new::<u32, TestWorker, _, _>(
                Config {
                    entries: EntryCapacity::new(4).expect("positive capacity"),
                    startup: StartupLimit::new(4).expect("positive startup"),
                    exit: UnexpectedExit::KeepEmpty,
                    shutdown: ActorDrainPolicy::WaitForActorGraph,
                    lifecycle: Recipient::<
                        MessageProtocol<TestAddr, DynamicLifecycle<u32, TestWorker>>,
                    >::global(TestAddr(90)),
                    diagnostics: DiagnosticDisposition::deliver_to(Recipient::<
                        MessageProtocol<TestAddr, DynamicDiagnostic<u32, TestWorker>>,
                    >::global(
                        TestAddr(91)
                    )),
                },
            )
            .with_replies::<LogicalReplies>()
            .initialize()
            .unwrap_or_else(|_| panic!("dynamic supervisor initializes"))
            .behavior;

        // A. Duplicate `ChildStopped` before proxy birth settles preserves the first exit and diagnoses the second.
        let start_a = supervisor
            .receive(
                TestAddr(1),
                DynamicCommand::Start {
                    key: 1,
                    submission: WorkerSubmission::new(TestWorker(1)),
                    reply_to: Recipient::global(TestAddr(11)),
                },
            )
            .unwrap_or_else(|_| panic!("start 1 accepted"));
        let creation_a = start_a.creates.into_iter().next().expect("proxy 1").id();
        let first_exit = ChildStopped::new(creation_a, Ok(Exit::Normal), Instant::now());
        let second_exit = ChildStopped::new(creation_a, Err(Crash::Panicked), Instant::now());

        let first_buffered = supervisor
            .on(first_exit)
            .unwrap_or_else(|_| panic!("first early exit buffered"));
        assert!(first_buffered.sends.diagnostics.is_empty());

        let duplicate_diagnosed = supervisor
            .on(second_exit)
            .unwrap_or_else(|_| panic!("second early exit diagnosed"));
        assert_eq!(duplicate_diagnosed.sends.diagnostics.as_slice().len(), 1);

        let retired_a = supervisor
            .on(established_birth_settlement(creation_a, 501))
            .unwrap_or_else(|_| panic!("birth retires proxy 1"));
        assert_eq!(retired_a.sends.diagnostics.as_slice().len(), 1);

        // B. Buffered early start reports (`Initial` + `WorkerStopped`) on a retiring entry are diagnosed when start input rejects.
        let start_b = supervisor
            .receive(
                TestAddr(1),
                DynamicCommand::Start {
                    key: 2,
                    submission: WorkerSubmission::new(TestWorker(2)),
                    reply_to: Recipient::global(TestAddr(12)),
                },
            )
            .unwrap_or_else(|_| panic!("start 2 accepted"));
        let creation_b = start_b.creates.into_iter().next().expect("proxy 2").id();
        let Ok(receipt_b) = start_b
            .sends
            .start_replies
            .into_iter()
            .next()
            .expect("start reply 2")
            .message
        else {
            panic!("expected accepted start receipt");
        };
        let auth_b = receipt_b.cancel;
        let birth_b = supervisor
            .on(established_birth_settlement(creation_b, 502))
            .unwrap_or_else(|_| panic!("birth 2 commits"));
        let initial_op_b = birth_b
            .sends
            .proxy_operations
            .into_items()
            .into_iter()
            .next()
            .expect("initial op 2");
        let attempt_b = WorkerAttempt::issued(creation_b);
        let buffered_initial = supervisor
            .on(ChildReport::new(
                creation_b,
                ProxyOutcome::Initial {
                    outcome: InitialWorkerOutcome::Resolved {
                        result: WorkerStartResult::Ready {
                            attempt: attempt_b.clone(),
                        },
                    },
                },
                Instant::now(),
            ))
            .unwrap_or_else(|_| panic!("early initial report buffered"));
        assert!(buffered_initial.sends.diagnostics.is_empty());
        let buffered_stop = supervisor
            .on(ChildReport::new(
                creation_b,
                ProxyOutcome::WorkerStopped {
                    worker: attempt_b,
                    stopped: ChildStopped::new(creation_b, Ok(Exit::Normal), Instant::now()),
                },
                Instant::now(),
            ))
            .unwrap_or_else(|_| panic!("early worker stop buffered"));
        assert!(buffered_stop.sends.diagnostics.is_empty());

        let cancelled_b = supervisor
            .receive(
                TestAddr(1),
                DynamicCommand::Cancel {
                    authority: auth_b,
                    reply_to: Recipient::global(TestAddr(13)),
                },
            )
            .unwrap_or_else(|_| panic!("cancel 2 accepted"));
        let shutdown_op_b = cancelled_b
            .sends
            .proxy_operations
            .into_items()
            .into_iter()
            .next()
            .expect("shutdown op 2");
        let _settled_shutdown_b = supervisor
            .on(accept_proxy_operation(shutdown_op_b, 502))
            .unwrap_or_else(|_| panic!("shutdown 2 settled"));
        let rejected_start_b = supervisor
            .on(SettledItem::Unattempted(initial_op_b))
            .unwrap_or_else(|_| panic!("unattempted initial op 2 settled"));
        // 1 `ProxyInputRejected` + 2 `RejectedProxyOutcome` (initial + worker_stopped)!
        assert_eq!(rejected_start_b.sends.diagnostics.as_slice().len(), 3);

        // C. `WorkerStopped` during `ReplacementAwaitingReceipt` and `ReplacementAwaitingOutcome` checks `stopped_worker == worker`!
        let start_c = supervisor
            .receive(
                TestAddr(1),
                DynamicCommand::Start {
                    key: 3,
                    submission: WorkerSubmission::new(TestWorker(3)),
                    reply_to: Recipient::global(TestAddr(14)),
                },
            )
            .unwrap_or_else(|_| panic!("start 3 accepted"));
        let creation_c = start_c.creates.into_iter().next().expect("proxy 3").id();
        let birth_c = supervisor
            .on(established_birth_settlement(creation_c, 503))
            .unwrap_or_else(|_| panic!("birth 3 commits"));
        let initial_op_c = birth_c
            .sends
            .proxy_operations
            .into_items()
            .into_iter()
            .next()
            .expect("initial op 3");
        let _settled_c = supervisor
            .on(accept_proxy_operation(initial_op_c, 503))
            .unwrap_or_else(|_| panic!("initial op 3 accepted"));
        let active_worker_c = WorkerAttempt::issued(creation_c);
        let stale_worker_c = WorkerAttempt::issued(creation_c);
        let _ready_c = supervisor
            .on(ChildReport::new(
                creation_c,
                ProxyOutcome::Initial {
                    outcome: InitialWorkerOutcome::Resolved {
                        result: WorkerStartResult::Ready {
                            attempt: active_worker_c.clone(),
                        },
                    },
                },
                Instant::now(),
            ))
            .unwrap_or_else(|_| panic!("proxy 3 ready"));

        // Enter `ReplacementAwaitingReceipt` for key 3:
        let replace_c = supervisor
            .receive(
                TestAddr(1),
                DynamicCommand::Replace {
                    key: 3,
                    submission: WorkerSubmission::new(TestWorker(30)),
                    reply_to: Recipient::global(TestAddr(15)),
                },
            )
            .unwrap_or_else(|_| panic!("replace 3 accepted"));
        let replace_op_c = replace_c
            .sends
            .proxy_operations
            .into_items()
            .into_iter()
            .next()
            .expect("replace op 3");

        // Mismatched `stale_worker_c` while awaiting receipt -> diagnosed!
        let bad_stop_receipt = supervisor
            .on(ChildReport::new(
                creation_c,
                ProxyOutcome::WorkerStopped {
                    worker: stale_worker_c,
                    stopped: ChildStopped::new(creation_c, Ok(Exit::Normal), Instant::now()),
                },
                Instant::now(),
            ))
            .unwrap_or_else(|_| panic!("stale worker stop diagnosed"));
        assert_eq!(bad_stop_receipt.sends.diagnostics.as_slice().len(), 1);

        // Matching `active_worker_c` while awaiting receipt -> accepted (0 diagnostics), transitioning service to `Empty`!
        let ok_stop_receipt = supervisor
            .on(ChildReport::new(
                creation_c,
                ProxyOutcome::WorkerStopped {
                    worker: active_worker_c,
                    stopped: ChildStopped::new(creation_c, Ok(Exit::Normal), Instant::now()),
                },
                Instant::now(),
            ))
            .unwrap_or_else(|_| panic!("matching worker stop accepted"));
        assert!(ok_stop_receipt.sends.diagnostics.is_empty());

        let _accepted_replace_c = supervisor
            .on(accept_proxy_operation(replace_op_c, 503))
            .unwrap_or_else(|_| panic!("replace op 3 accepted"));
        let _failed_replace_c = supervisor
            .on(ChildReport::new(
                creation_c,
                ProxyOutcome::Replacement {
                    outcome: ReplacementOutcome::NotReplaceable {
                        worker: TestWorker(30),
                        phase: ProxyPhase::EmptyAfter,
                    },
                },
                Instant::now(),
            ))
            .unwrap_or_else(|_| panic!("not replaceable settles"));
        let queried_c = supervisor
            .receive(
                TestAddr(1),
                DynamicCommand::Query {
                    key: 3,
                    reply_to: Recipient::global(TestAddr(16)),
                },
            )
            .unwrap_or_else(|_| panic!("query 3"));
        assert!(matches!(
            queried_c.sends.query_replies[0].message,
            QueryReply::Known {
                key: 3,
                status: DynamicStatus::Empty,
            }
        ));

        // Now test `ReplacementAwaitingOutcome` on key 4:
        let start_d = supervisor
            .receive(
                TestAddr(1),
                DynamicCommand::Start {
                    key: 4,
                    submission: WorkerSubmission::new(TestWorker(4)),
                    reply_to: Recipient::global(TestAddr(17)),
                },
            )
            .unwrap_or_else(|_| panic!("start 4 accepted"));
        let creation_d = start_d.creates.into_iter().next().expect("proxy 4").id();
        let birth_d = supervisor
            .on(established_birth_settlement(creation_d, 504))
            .unwrap_or_else(|_| panic!("birth 4 commits"));
        let initial_op_d = birth_d
            .sends
            .proxy_operations
            .into_items()
            .into_iter()
            .next()
            .expect("initial op 4");
        let _settled_d = supervisor
            .on(accept_proxy_operation(initial_op_d, 504))
            .unwrap_or_else(|_| panic!("initial op 4 accepted"));
        let active_worker_d = WorkerAttempt::issued(creation_d);
        let stale_worker_d = WorkerAttempt::issued(creation_d);
        let _ready_d = supervisor
            .on(ChildReport::new(
                creation_d,
                ProxyOutcome::Initial {
                    outcome: InitialWorkerOutcome::Resolved {
                        result: WorkerStartResult::Ready {
                            attempt: active_worker_d.clone(),
                        },
                    },
                },
                Instant::now(),
            ))
            .unwrap_or_else(|_| panic!("proxy 4 ready"));
        let replace_d = supervisor
            .receive(
                TestAddr(1),
                DynamicCommand::Replace {
                    key: 4,
                    submission: WorkerSubmission::new(TestWorker(40)),
                    reply_to: Recipient::global(TestAddr(18)),
                },
            )
            .unwrap_or_else(|_| panic!("replace 4 accepted"));
        let replace_op_d = replace_d
            .sends
            .proxy_operations
            .into_items()
            .into_iter()
            .next()
            .expect("replace op 4");
        let _accepted_replace_d = supervisor
            .on(accept_proxy_operation(replace_op_d, 504))
            .unwrap_or_else(|_| panic!("replace op 4 accepted"));

        // Mismatched `stale_worker_d` while awaiting outcome -> diagnosed!
        let bad_stop_outcome = supervisor
            .on(ChildReport::new(
                creation_d,
                ProxyOutcome::WorkerStopped {
                    worker: stale_worker_d,
                    stopped: ChildStopped::new(creation_d, Ok(Exit::Normal), Instant::now()),
                },
                Instant::now(),
            ))
            .unwrap_or_else(|_| panic!("stale worker stop diagnosed"));
        assert_eq!(bad_stop_outcome.sends.diagnostics.as_slice().len(), 1);

        // Matching `active_worker_d` while awaiting outcome -> accepted (0 diagnostics) & transitions to `Empty`!
        let ok_stop_outcome = supervisor
            .on(ChildReport::new(
                creation_d,
                ProxyOutcome::WorkerStopped {
                    worker: active_worker_d,
                    stopped: ChildStopped::new(creation_d, Ok(Exit::Normal), Instant::now()),
                },
                Instant::now(),
            ))
            .unwrap_or_else(|_| panic!("matching worker stop accepted"));
        assert!(ok_stop_outcome.sends.diagnostics.is_empty());

        let _failed_replace_d = supervisor
            .on(ChildReport::new(
                creation_d,
                ProxyOutcome::Replacement {
                    outcome: ReplacementOutcome::NotReplaceable {
                        worker: TestWorker(40),
                        phase: ProxyPhase::EmptyAfter,
                    },
                },
                Instant::now(),
            ))
            .unwrap_or_else(|_| panic!("not replaceable settles"));
        let queried_d = supervisor
            .receive(
                TestAddr(1),
                DynamicCommand::Query {
                    key: 4,
                    reply_to: Recipient::global(TestAddr(19)),
                },
            )
            .unwrap_or_else(|_| panic!("query 4"));
        assert!(matches!(
            queried_d.sends.query_replies[0].message,
            QueryReply::Known {
                key: 4,
                status: DynamicStatus::Empty,
            }
        ));

        // Now test `ReplacementQueued` (startup limit occupied by key 5) on key 6:
        let mut constrained =
            new::<u32, TestWorker, _, _>(
                Config {
                    entries: EntryCapacity::new(4).expect("positive capacity"),
                    startup: StartupLimit::new(1).expect("single startup slot"),
                    exit: UnexpectedExit::KeepEmpty,
                    shutdown: ActorDrainPolicy::WaitForActorGraph,
                    lifecycle: Recipient::<
                        MessageProtocol<TestAddr, DynamicLifecycle<u32, TestWorker>>,
                    >::global(TestAddr(90)),
                    diagnostics: DiagnosticDisposition::deliver_to(Recipient::<
                        MessageProtocol<TestAddr, DynamicDiagnostic<u32, TestWorker>>,
                    >::global(
                        TestAddr(91)
                    )),
                },
            )
            .with_replies::<LogicalReplies>()
            .initialize()
            .unwrap_or_else(|_| panic!("constrained dynamic supervisor initializes"))
            .behavior;
        let start_e = constrained
            .receive(
                TestAddr(1),
                DynamicCommand::Start {
                    key: 6,
                    submission: WorkerSubmission::new(TestWorker(6)),
                    reply_to: Recipient::global(TestAddr(20)),
                },
            )
            .unwrap_or_else(|_| panic!("start 6 accepted"));
        let creation_e = start_e.creates.into_iter().next().expect("proxy 6").id();
        let birth_e = constrained
            .on(established_birth_settlement(creation_e, 506))
            .unwrap_or_else(|_| panic!("birth 6 commits"));
        let initial_op_e = birth_e
            .sends
            .proxy_operations
            .into_items()
            .into_iter()
            .next()
            .expect("initial op 6");
        let _settled_e = constrained
            .on(accept_proxy_operation(initial_op_e, 506))
            .unwrap_or_else(|_| panic!("initial op 6 accepted"));
        let active_worker_e = WorkerAttempt::issued(creation_e);
        let stale_worker_e = WorkerAttempt::issued(creation_e);
        let _ready_e = constrained
            .on(ChildReport::new(
                creation_e,
                ProxyOutcome::Initial {
                    outcome: InitialWorkerOutcome::Resolved {
                        result: WorkerStartResult::Ready {
                            attempt: active_worker_e.clone(),
                        },
                    },
                },
                Instant::now(),
            ))
            .unwrap_or_else(|_| panic!("proxy 6 ready"));

        // Occupy the single startup slot with key 5 so key 6's replacement enters `ReplacementQueued`:
        let start_blocker = constrained
            .receive(
                TestAddr(1),
                DynamicCommand::Start {
                    key: 5,
                    submission: WorkerSubmission::new(TestWorker(5)),
                    reply_to: Recipient::global(TestAddr(21)),
                },
            )
            .unwrap_or_else(|_| panic!("start 5 accepted"));
        let creation_blocker = start_blocker
            .creates
            .into_iter()
            .next()
            .expect("proxy 5")
            .id();
        let birth_blocker = constrained
            .on(established_birth_settlement(creation_blocker, 505))
            .unwrap_or_else(|_| panic!("birth 5 occupies single startup slot"));
        assert_eq!(birth_blocker.sends.proxy_operations.len(), 1);

        let replace_e = constrained
            .receive(
                TestAddr(1),
                DynamicCommand::Replace {
                    key: 6,
                    submission: WorkerSubmission::new(TestWorker(60)),
                    reply_to: Recipient::global(TestAddr(22)),
                },
            )
            .unwrap_or_else(|_| panic!("replace 6 queued"));
        assert!(replace_e.sends.proxy_operations.is_empty());
        let Ok(replace_receipt_e) = replace_e
            .sends
            .replace_replies
            .into_iter()
            .next()
            .expect("replace 6 reply")
            .message
        else {
            panic!("expected queued replacement receipt");
        };

        // Mismatched `stale_worker_e` while queued -> diagnosed without emptying base!
        let bad_stop_queued = constrained
            .on(ChildReport::new(
                creation_e,
                ProxyOutcome::WorkerStopped {
                    worker: stale_worker_e,
                    stopped: ChildStopped::new(creation_e, Ok(Exit::Normal), Instant::now()),
                },
                Instant::now(),
            ))
            .unwrap_or_else(|_| panic!("stale worker stop while queued is diagnosed"));
        assert_eq!(bad_stop_queued.sends.diagnostics.as_slice().len(), 1);

        // Matching `active_worker_e` while queued -> accepted quietly, emptying base!
        let ok_stop_queued = constrained
            .on(ChildReport::new(
                creation_e,
                ProxyOutcome::WorkerStopped {
                    worker: active_worker_e.clone(),
                    stopped: ChildStopped::new(creation_e, Ok(Exit::Normal), Instant::now()),
                },
                Instant::now(),
            ))
            .unwrap_or_else(|_| panic!("matching worker stop while queued is accepted"));
        assert!(ok_stop_queued.sends.diagnostics.is_empty());

        // Duplicate `active_worker_e` after base is already empty -> diagnosed!
        let dup_stop_queued = constrained
            .on(ChildReport::new(
                creation_e,
                ProxyOutcome::WorkerStopped {
                    worker: active_worker_e,
                    stopped: ChildStopped::new(creation_e, Ok(Exit::Normal), Instant::now()),
                },
                Instant::now(),
            ))
            .unwrap_or_else(|_| panic!("duplicate worker stop while queued is diagnosed"));
        assert_eq!(dup_stop_queued.sends.diagnostics.as_slice().len(), 1);

        let _cancelled_e = constrained
            .receive(
                TestAddr(1),
                DynamicCommand::Cancel {
                    authority: replace_receipt_e.cancel,
                    reply_to: Recipient::global(TestAddr(23)),
                },
            )
            .unwrap_or_else(|_| panic!("cancel queued replacement"));
        let queried_e = constrained
            .receive(
                TestAddr(1),
                DynamicCommand::Query {
                    key: 6,
                    reply_to: Recipient::global(TestAddr(24)),
                },
            )
            .unwrap_or_else(|_| panic!("query 6"));
        assert!(matches!(
            queried_e.sends.query_replies[0].message,
            QueryReply::Known {
                key: 6,
                status: DynamicStatus::Empty,
            }
        ));
    }
}
