//! Bounded keyed supervision through one stable proxy per service.

use core::cmp::Ordering;
use core::marker::PhantomData;
use core::num::NonZeroU64;
use core::ops::Bound::{Excluded, Unbounded};
use std::collections::BTreeMap;

use behavior::{
    Actions, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorAddr, BehaviorBase, Births,
    ChildHead, ChildReport, CreateChild, CreationId, CreationSequence, Creations, EndpointAddress,
    EstablishedActor, InitializationTurn, InterpreterRequests, ItemSettlement, MessageProtocol,
    Never, SendEffects, SettledItem, SourceActions, Step, User,
};

use crate::{
    ActorDrainPolicy, ChildStopped, DeliveryRoute, DiagnosticAction, DiagnosticDisposition, Exit,
    InitialWorkerOutcome, ObserveChild, ProxyOutcome, ReplacementOutcome, ScheduleAfter,
    StartupPlan, WorkerStartResult, WorkerSubmission,
};

use crate::composition::replies::{ExactReplies, MixedReplies, ReplyRoutes};
use crate::proxy::{ProxyInputResult, ProxyOperation, StableProxy};
use crate::templates::drain::ShutdownDeadline;
use crate::templates::proxy::{InitialProxyReport, PendingProxyInput, ProxyOperationWitness};
use crate::templates::proxy_creation::{
    StableProxyCreation, StableProxyCreationSettlement, identity, resolve,
};
use crate::worker::StartupLimit;

mod capacity;
mod config;
mod diagnostic;
mod entry;
mod event;
mod lifecycle;
mod protocol;
mod requests;

pub use capacity::EntryCapacity;
pub use config::{Config, new};
pub use diagnostic::DynamicDiagnostic;
pub use event::DynamicSupervisorEvent;
pub use lifecycle::{
    CancellationOutcome, DynamicLifecycle, EntryRetirement, EntryStopFailure,
    EntryStopFailureReason, InterruptedWorker, ReplacementFailure, WorkerChange,
    WorkerChangeInterruption,
};
pub use protocol::{
    CancelAuthority, CancellationReceipt, DynamicCommand, DynamicStatus, QueryReply,
    ReplaceRejection, StartRejection, StopRejection, WorkerChangeReceipt, WorkerChangeRejection,
};
pub use requests::DynamicSupervisorRequests;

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

/// One bounded keyed supervisor with a stable proxy per retained service.
pub struct DynamicSupervisor<
    Key,
    Worker,
    Plan,
    LifecycleRoute,
    DiagnosticRoute,
    Replies: ReplyRoutes,
> where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    services: BTreeMap<Key, DynamicEntry<Worker, Plan>>,
    entries: EntryCapacity,
    startup: StartupLimit,
    generations: Option<NonZeroU64>,
    operations: Option<NonZeroU64>,
    creations: CreationSequence,
    unexpected_exit: UnexpectedExit,
    availability: SupervisorAvailability,
    /// Exact exits of proxies whose creations have not settled yet.
    early_exits: Vec<ChildStopped<BehaviorAddr<Worker>>>,
    lifecycle: LifecycleRoute,
    diagnostics: DiagnosticDisposition<DiagnosticRoute>,
    replies: PhantomData<fn() -> Replies>,
}

impl<Key, Worker, Plan, LifecycleRoute, DiagnosticRoute>
    DynamicSupervisor<Key, Worker, Plan, LifecycleRoute, DiagnosticRoute, ExactReplies>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    /// Allow actor addresses as well as direct recipients for management replies.
    /// Address delivery requires hosts for the management reply protocols.
    /// Existing entries and independent lifecycle policies are retained unchanged.
    #[must_use]
    pub fn replies_by_address(
        self,
    ) -> DynamicSupervisor<Key, Worker, Plan, LifecycleRoute, DiagnosticRoute, MixedReplies> {
        DynamicSupervisor {
            services: self.services,
            entries: self.entries,
            startup: self.startup,
            generations: self.generations,
            operations: self.operations,
            creations: self.creations,
            unexpected_exit: self.unexpected_exit,
            availability: self.availability,
            early_exits: self.early_exits,
            lifecycle: self.lifecycle,
            diagnostics: self.diagnostics,
            replies: PhantomData,
        }
    }
}

impl<Key, Worker, Plan, LifecycleRoute, DiagnosticRouteType, Replies: ReplyRoutes> BehaviorBase
    for DynamicSupervisor<Key, Worker, Plan, LifecycleRoute, DiagnosticRouteType, Replies>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    type Base = Self;

    fn base(&self) -> &Self::Base {
        self
    }
}

impl<Key, Worker, Plan, LifecycleRoute, DiagnosticRouteType, Replies: ReplyRoutes>
    DynamicSupervisor<Key, Worker, Plan, LifecycleRoute, DiagnosticRouteType, Replies>
where
    Key: Clone + Ord + Send + Sync,
    Worker: Behavior + Send,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    <BehaviorAddr<Worker> as Address>::Nonce: Send,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
    EstablishedActor<StableProxy<Worker, Plan>>: Clone + Send,
    LifecycleRoute: DeliveryRoute<
            Protocol = MessageProtocol<BehaviorAddr<Worker>, DynamicLifecycle<Key, Worker, Plan>>,
        > + Clone,
    LifecycleRoute::Sends: behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Plan, Replies>>,
    DiagnosticRouteType: crate::DiagnosticRoute<DynamicDiagnostic<Key, Worker, Plan>> + Clone,
    <Replies::Route<MessageProtocol<BehaviorAddr<Worker>, Result<WorkerChangeReceipt<Key>, WorkerChangeRejection<Key, Worker, Plan, StartRejection>>>> as DeliveryRoute>::Sends: behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Plan, Replies>>,
    <Replies::Route<MessageProtocol<BehaviorAddr<Worker>, Result<WorkerChangeReceipt<Key>, WorkerChangeRejection<Key, Worker, Plan, ReplaceRejection>>>> as DeliveryRoute>::Sends: behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Plan, Replies>>,
    <Replies::Route<MessageProtocol<BehaviorAddr<Worker>, Result<Key, StopRejection<Key>>>> as DeliveryRoute>::Sends: behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Plan, Replies>>,
    <Replies::Route<MessageProtocol<BehaviorAddr<Worker>, QueryReply<Key, Worker::Protocol>>> as DeliveryRoute>::Sends: behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Plan, Replies>>,
    <Replies::Route<MessageProtocol<BehaviorAddr<Worker>, CancellationReceipt<Key, Worker, Plan>>> as DeliveryRoute>::Sends: behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Plan, Replies>>,
{
    fn take_proxy_entry(
        &mut self,
        creation: CreationId,
    ) -> Option<(Key, DynamicEntry<Worker, Plan>)> {
        self.services
            .extract_if(.., |_, entry| entry.creation == creation)
            .next()
    }

    fn reject_input(
        &mut self,
        input: DynamicSupervisorEvent<Key, Worker, Plan, Replies>,
    ) -> BehaviorActed<Self> {
        Err(input)
    }

    fn authorize_waiting(&mut self) -> SourceActions<ProxyOperation<behavior::Here, Worker, Plan>> {
        let occupied: usize = self
            .services
            .values()
            .map(|service| match service.phase {
                DynamicEntryPhase::WaitingForProxyInput { .. }
                | DynamicEntryPhase::WaitingForProxyOutcome { .. }
                | DynamicEntryPhase::ReplacementAwaitingReceipt { .. }
                | DynamicEntryPhase::ReplacementAwaitingOutcome { .. }
                | DynamicEntryPhase::Retiring(ProxyRetirement {
                    work:
                        RetiringWork::Transferred {
                            input:
                                ProxyInputCustody::AwaitingSettlement(_)
                                | ProxyInputCustody::AwaitingOutcome(_),
                            ..
                        },
                    ..
                }) => 1,
                _ => 0,
            })
            .sum();
        match occupied.cmp(&self.startup.maximum()) {
            Ordering::Equal | Ordering::Greater => return SourceActions::empty(),
            Ordering::Less => {}
        }
        let waiting = self
            .services
            .iter()
            .filter_map(|(key, entry)| match entry.phase {
                DynamicEntryPhase::WaitingForStartup { .. }
                | DynamicEntryPhase::ReplacementQueued { .. } => {
                    Some((entry.operation, key.clone()))
                }
                _ => None,
            })
            .min_by_key(|(operation, _)| *operation);
        let Some((_, key)) = waiting else {
            return SourceActions::empty();
        };
        let Some(entry) = self.services.remove(&key) else {
            return SourceActions::empty();
        };
        let DynamicEntry {
            creation,
            generation,
            operation,
            phase,
        } = entry;
        match phase {
            DynamicEntryPhase::WaitingForStartup { proxy, submission } => {
                let (witness, request) = ProxyOperation::initial(creation, submission);
                self.services.insert(
                    key,
                    DynamicEntry {
                        creation,
                        generation,
                        operation,
                        phase: DynamicEntryPhase::WaitingForProxyInput {
                            proxy,
                            pending: PendingProxyInput::new(witness),
                        },
                    },
                );
                SourceActions::sending(request)
            }
            DynamicEntryPhase::ReplacementQueued {
                proxy,
                service,
                submission,
            } => {
                let (witness, request) = ProxyOperation::replacement(creation, submission);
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
                SourceActions::sending(request)
            }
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
                SourceActions::empty()
            }
        }
    }

    fn start(
        &mut self,
        key: Key,
        submission: WorkerSubmission<Worker, Plan>,
        reply_to: Replies::Route<
            MessageProtocol<
                BehaviorAddr<Worker>,
                Result<
                    WorkerChangeReceipt<Key>,
                    WorkerChangeRejection<Key, Worker, Plan, StartRejection>,
                >,
            >,
        >,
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
                requests.start_replies = reply_to.deliver(Err(WorkerChangeRejection {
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
                requests.start_replies = reply_to.deliver(Err(WorkerChangeRejection {
                    key,
                    submission,
                    reason: StartRejection::ProxyCreationExhausted,
                }));
                return Ok(Actions::send(requests));
            }
        };
        self.generations = generation.checked_add(1);
        self.operations = operation.checked_add(1);
        let authority = CancelAuthority::issued(key.clone(), operation.get());
        let replaced = self.services.insert(
            key.clone(),
            DynamicEntry {
                creation,
                generation,
                operation,
                phase: DynamicEntryPhase::CreatingProxy { submission },
            },
        );
        debug_assert!(replaced.is_none(), "duplicate admission was rejected");
        let mut requests = DynamicSupervisorRequests::empty();
        requests.proxy_observations =
            InterpreterRequests::one(ObserveChild::<Worker::Protocol, ChildHead>::new(creation));
        requests.start_replies = reply_to.deliver(Ok(WorkerChangeReceipt {
            key: key.clone(),
            cancel: authority,
        }));
        let creations = Creations::one(CreateChild::birth(
            creation,
            StableProxy::<Worker, Plan>::new(),
        ));
        Ok(Actions::new(requests, creations, Step::Continue))
    }

    fn replace(
        &mut self,
        key: Key,
        submission: WorkerSubmission<Worker, Plan>,
        reply_to: Replies::Route<
            MessageProtocol<
                BehaviorAddr<Worker>,
                Result<
                    WorkerChangeReceipt<Key>,
                    WorkerChangeRejection<Key, Worker, Plan, ReplaceRejection>,
                >,
            >,
        >,
    ) -> BehaviorActed<Self> {
        let Some(entry) = self.services.remove(&key) else {
            let mut requests = DynamicSupervisorRequests::empty();
            requests.replace_replies = reply_to.deliver(Err(WorkerChangeRejection {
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
                requests.replace_replies = reply_to.deliver(Err(WorkerChangeRejection {
                    key,
                    submission,
                    reason: ReplaceRejection::Unavailable,
                }));
                return Ok(Actions::send(requests));
            }
        };
        let Some(operation) = self.operations else {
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
            requests.replace_replies = reply_to.deliver(Err(WorkerChangeRejection {
                key,
                submission,
                reason: ReplaceRejection::OperationExhausted,
            }));
            return Ok(Actions::send(requests));
        };
        self.operations = operation.checked_add(1);
        let authority = CancelAuthority::issued(key.clone(), operation.get());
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
        requests.replace_replies = reply_to.deliver(Ok(WorkerChangeReceipt {
            key,
            cancel: authority,
        }));
        Ok(Actions::send(requests))
    }

    fn stop(
        &mut self,
        key: Key,
        reply_to: Replies::Route<
            MessageProtocol<BehaviorAddr<Worker>, Result<Key, StopRejection<Key>>>,
        >,
    ) -> BehaviorActed<Self> {
        let Some(entry) = self.services.remove(&key) else {
            let mut requests = DynamicSupervisorRequests::empty();
            requests.stop_replies = reply_to.deliver(Err(StopRejection::Unknown { key }));
            return Ok(Actions::send(requests));
        };
        let DynamicEntry {
            creation,
            generation,
            operation: previous_operation,
            phase,
        } = entry;
        let (creation, proxy, restorable, operation, lifecycle) = match phase {
            DynamicEntryPhase::Available { proxy, service, .. } => {
                let Some(operation) = self.operations else {
                    return self.stop_operation_exhausted(
                        key,
                        creation,
                        generation,
                        previous_operation,
                        DynamicEntryPhase::Available {
                            proxy,
                            service,
                            latest: WorkerChangeDisposition::Committed,
                        },
                        reply_to,
                    );
                };
                self.operations = operation.checked_add(1);
                (
                    creation,
                    proxy,
                    Some(service),
                    operation,
                    SendEffects::empty(),
                )
            }
            DynamicEntryPhase::CreatingProxy { submission } => {
                let Some(operation) = self.operations else {
                    return self.stop_operation_exhausted(
                        key,
                        creation,
                        generation,
                        previous_operation,
                        DynamicEntryPhase::CreatingProxy { submission },
                        reply_to,
                    );
                };
                self.operations = operation.checked_add(1);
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
                requests.stop_replies = reply_to.deliver(Ok(key));
                return Ok(Actions::send(requests));
            }
            DynamicEntryPhase::WaitingForStartup { proxy, submission } => {
                let Some(operation) = self.operations else {
                    return self.stop_operation_exhausted(
                        key,
                        creation,
                        generation,
                        previous_operation,
                        DynamicEntryPhase::WaitingForStartup { proxy, submission },
                        reply_to,
                    );
                };
                self.operations = operation.checked_add(1);
                let lifecycle =
                    self.lifecycle
                        .clone()
                        .deliver(DynamicLifecycle::WorkerChangeInterrupted {
                            key: key.clone(),
                            generation: generation.get(),
                            operation: previous_operation.get(),
                            interruption: WorkerChangeInterruption::ExplicitStop {
                                operation: operation.get(),
                            },
                            worker: InterruptedWorker::Submission(submission),
                        });
                (creation, proxy, None, operation, lifecycle)
            }
            DynamicEntryPhase::WaitingForProxyInput { proxy, pending } => {
                let Some(stop_operation) = self.operations else {
                    return self.stop_operation_exhausted(
                        key,
                        creation,
                        generation,
                        previous_operation,
                        DynamicEntryPhase::WaitingForProxyInput { proxy, pending },
                        reply_to,
                    );
                };
                self.operations = stop_operation.checked_add(1);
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
                        operation: stop_operation,
                        phase: DynamicEntryPhase::Retiring(retirement),
                    },
                );
                let mut requests = DynamicSupervisorRequests::empty();
                requests.proxy_operations = SourceActions::sending(shutdown);
                requests.stop_replies = reply_to.deliver(Ok(key));
                return Ok(Actions::send(requests));
            }
            DynamicEntryPhase::WaitingForProxyOutcome {
                proxy,
                operation: proxy_operation,
            } => {
                let Some(stop_operation) = self.operations else {
                    return self.stop_operation_exhausted(
                        key,
                        creation,
                        generation,
                        previous_operation,
                        DynamicEntryPhase::WaitingForProxyOutcome {
                            proxy,
                            operation: proxy_operation,
                        },
                        reply_to,
                    );
                };
                self.operations = stop_operation.checked_add(1);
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
                        operation: stop_operation,
                        phase: DynamicEntryPhase::Retiring(retirement),
                    },
                );
                let mut requests = DynamicSupervisorRequests::empty();
                requests.proxy_operations = SourceActions::sending(shutdown);
                requests.stop_replies = reply_to.deliver(Ok(key));
                return Ok(Actions::send(requests));
            }
            phase @ (DynamicEntryPhase::Stopping { .. }
            | DynamicEntryPhase::StoppingProxyCreation { .. }) => {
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
                requests.stop_replies =
                    reply_to.deliver(Err(StopRejection::AlreadyStopping { key }));
                return Ok(Actions::send(requests));
            }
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
                requests.stop_replies = reply_to.deliver(Err(StopRejection::Unavailable { key }));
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
        requests.stop_replies = reply_to.deliver(Ok(key));
        requests.lifecycle = lifecycle;
        Ok(Actions::send(requests))
    }

    fn stop_operation_exhausted(
        &mut self,
        key: Key,
        creation: CreationId,
        generation: NonZeroU64,
        operation: NonZeroU64,
        phase: DynamicEntryPhase<Worker, Plan>,
        reply_to: Replies::Route<
            MessageProtocol<BehaviorAddr<Worker>, Result<Key, StopRejection<Key>>>,
        >,
    ) -> BehaviorActed<Self> {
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
        requests.stop_replies = reply_to.deliver(Err(StopRejection::OperationExhausted { key }));
        Ok(Actions::send(requests))
    }

    fn next_service_key(&self, previous: Option<&Key>) -> Option<Key> {
        match previous {
            Some(previous) => self.services.range((Excluded(previous), Unbounded)).next(),
            None => self.services.first_key_value(),
        }
        .map(|(key, _)| key.clone())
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
                    requests.lifecycle.append(self.lifecycle.clone().deliver(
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
            match (&self.availability, self.services.first_key_value()) {
                (SupervisorAvailability::Accepting(_), _) => {}
                (SupervisorAvailability::ShuttingDown(_), None) => {
                    actions.become_ = Step::Stop(behavior::Stopped);
                }
                (
                    SupervisorAvailability::ShuttingDown(ShutdownDeadline::NotScheduled(returned)),
                    Some(_),
                ) => {
                    let _ = returned;
                    actions.become_ = Step::Stop(behavior::Stopped);
                }
                (
                    SupervisorAvailability::ShuttingDown(ShutdownDeadline::Elapsed(elapsed)),
                    Some(_),
                ) => {
                    let _ = elapsed;
                    actions.become_ = Step::Stop(behavior::Stopped);
                }
                (SupervisorAvailability::ShuttingDown(_), Some(_)) => {}
            }
            actions
        })
    }

    fn command(&mut self, command: DynamicCommand<Key, Worker, Plan, Replies>) -> BehaviorActed<Self> {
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
                requests.query_replies = reply_to.deliver(reply);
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
        command: DynamicCommand<Key, Worker, Plan, Replies>,
    ) -> BehaviorActed<Self> {
        let mut requests = DynamicSupervisorRequests::empty();
        match command {
            DynamicCommand::Start {
                key,
                submission,
                reply_to,
            } => {
                requests.start_replies = reply_to.deliver(Err(WorkerChangeRejection {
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
                requests.replace_replies = reply_to.deliver(Err(WorkerChangeRejection {
                    key,
                    submission,
                    reason: ReplaceRejection::ShuttingDown,
                }));
            }
            DynamicCommand::Stop { key, reply_to } => {
                requests.stop_replies = reply_to.deliver(Err(StopRejection::ShuttingDown { key }));
            }
            DynamicCommand::Query { key, reply_to } => {
                let reply = match self.services.get(&key) {
                    Some(_) => QueryReply::Known {
                        key,
                        status: DynamicStatus::Draining,
                    },
                    None => QueryReply::Unknown { key },
                };
                requests.query_replies = reply_to.deliver(reply);
            }
            DynamicCommand::Cancel {
                authority,
                reply_to,
            } => {
                requests.cancel_replies =
                    reply_to.deliver(CancellationReceipt::Draining { authority });
            }
        }
        Ok(Actions::send(requests))
    }

    fn cancel(
        &mut self,
        authority: CancelAuthority<Key>,
        reply_to: Replies::Route<
            MessageProtocol<BehaviorAddr<Worker>, CancellationReceipt<Key, Worker, Plan>>,
        >,
    ) -> BehaviorActed<Self> {
        let key = authority.key().clone();
        let Some(entry) = self.services.remove(&key) else {
            let mut requests = DynamicSupervisorRequests::empty();
            requests.cancel_replies = reply_to.deliver(CancellationReceipt::Stale { authority });
            return Ok(Actions::send(requests));
        };
        if authority.operation() != entry.operation.get() {
            self.services.insert(key, entry);
            let mut requests = DynamicSupervisorRequests::empty();
            requests.cancel_replies = reply_to.deliver(CancellationReceipt::Stale { authority });
            return Ok(Actions::send(requests));
        }
        let DynamicEntry {
            creation,
            generation,
            operation,
            phase,
        } = entry;
        let mut proxy_operations = SourceActions::empty();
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
            DynamicEntryPhase::WaitingForProxyInput { proxy, pending } => {
                let (retirement, shutdown_request) = ProxyRetirement::begin(
                    creation,
                    proxy,
                    RetiringWork::Transferred {
                        purpose: ProxyInputPurpose::Cancellation(WorkerChange::Start),
                        input: ProxyInputCustody::AwaitingSettlement(pending),
                    },
                );
                proxy_operations.send(shutdown_request);
                (
                    DynamicEntryPhase::Retiring(retirement),
                    CancellationReceipt::Pending {
                        authority,
                        phase: DynamicStatus::AwaitingProxy,
                    },
                )
            }
            DynamicEntryPhase::WaitingForProxyOutcome {
                proxy,
                operation: proxy_operation,
            } => {
                let (retirement, shutdown_request) = ProxyRetirement::begin(
                    creation,
                    proxy,
                    RetiringWork::Transferred {
                        purpose: ProxyInputPurpose::Cancellation(WorkerChange::Start),
                        input: ProxyInputCustody::AwaitingOutcome(proxy_operation),
                    },
                );
                proxy_operations.send(shutdown_request);
                (
                    DynamicEntryPhase::Retiring(retirement),
                    CancellationReceipt::Pending {
                        authority,
                        phase: DynamicStatus::AwaitingProxy,
                    },
                )
            }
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
                let resulting_phase = match &service {
                    ServiceAvailability::Ready { .. } => DynamicStatus::Ready {
                        proxy: proxy.recipient(),
                    },
                    ServiceAvailability::Empty { .. } => DynamicStatus::Empty,
                };
                match latest {
                    WorkerChangeDisposition::Committed => (
                        DynamicEntryPhase::Available {
                            proxy,
                            service,
                            latest: WorkerChangeDisposition::Committed,
                        },
                        CancellationReceipt::Committed {
                            authority,
                            resulting_phase,
                        },
                    ),
                    WorkerChangeDisposition::Cancelled => (
                        DynamicEntryPhase::Available {
                            proxy,
                            service,
                            latest: WorkerChangeDisposition::Cancelled,
                        },
                        CancellationReceipt::Cancelled { authority },
                    ),
                }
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
            DynamicEntryPhase::ReplacementAwaitingReceipt {
                proxy,
                service: _,
                witness,
            } => {
                let (retirement, shutdown_request) = ProxyRetirement::begin(
                    creation,
                    proxy,
                    RetiringWork::Transferred {
                        purpose: ProxyInputPurpose::Cancellation(WorkerChange::Replacement),
                        input: ProxyInputCustody::AwaitingSettlement(PendingProxyInput::new(witness)),
                    },
                );
                proxy_operations.send(shutdown_request);
                (
                    DynamicEntryPhase::Retiring(retirement),
                    CancellationReceipt::Pending {
                        authority,
                        phase: DynamicStatus::Replacing,
                    },
                )
            }
            DynamicEntryPhase::ReplacementAwaitingOutcome {
                proxy,
                service: _,
                operation: proxy_operation,
            } => {
                let (retirement, shutdown_request) = ProxyRetirement::begin(
                    creation,
                    proxy,
                    RetiringWork::Transferred {
                        purpose: ProxyInputPurpose::Cancellation(WorkerChange::Replacement),
                        input: ProxyInputCustody::AwaitingOutcome(proxy_operation),
                    },
                );
                proxy_operations.send(shutdown_request);
                (
                    DynamicEntryPhase::Retiring(retirement),
                    CancellationReceipt::Pending {
                        authority,
                        phase: DynamicStatus::Replacing,
                    },
                )
            }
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
        requests.cancel_replies = reply_to.deliver(receipt);
        Ok(Actions::send(requests))
    }

    fn accept_creations(
        &mut self,
        proxies: behavior::CreationsSettled<BehaviorAddr<Worker>, StableProxy<Worker, Plan>>,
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
        let (creation, _) = identity(&settlement);
        let Some((key, entry)) = self.take_proxy_entry(creation) else {
            return self.reject_input(DynamicSupervisorEvent::ProxyCreationsSettled(
                behavior::CreationsSettled::new(behavior::CreationSettlement::Settled(
                    Creations::one(settlement),
                )),
            ));
        };
        let early_exit = self
            .early_exits
            .extract_if(.., |stopped| stopped.child == creation)
            .next();
        let Some(stopped) = early_exit else {
            return self.settle_creation(key, entry, settlement);
        };
        match resolve(settlement) {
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
        entry: DynamicEntry<Worker, Plan>,
        proxy: EstablishedActor<StableProxy<Worker, Plan>>,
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
                .deliver(DynamicLifecycle::WorkerChangeInterrupted {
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
                    .deliver(DynamicLifecycle::StopFinished {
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
        entry: DynamicEntry<Worker, Plan>,
        settlement: StableProxyCreationSettlement<Worker, Plan>,
    ) -> BehaviorActed<Self> {
        let DynamicEntry {
            creation,
            generation,
            operation,
            phase,
        } = entry;
        let (creation, submission) = match phase {
            DynamicEntryPhase::CreatingProxy { submission } => (creation, submission),
            DynamicEntryPhase::ShuttingDownProxyCreation => match resolve(settlement) {
                StableProxyCreation::Committed(proxy) => {
                    let (retirement, shutdown_request) = ProxyRetirement::begin(
                        creation,
                        proxy,
                        RetiringWork::SupervisorShutdown(None),
                    );
                    self.services.insert(
                        key,
                        DynamicEntry {
                            creation,
                            generation,
                            operation,
                            phase: DynamicEntryPhase::Retiring(retirement),
                        },
                    );
                    let mut requests = DynamicSupervisorRequests::empty();
                    requests.proxy_operations = SourceActions::sending(shutdown_request);
                    return Ok(Actions::send(requests));
                }
                StableProxyCreation::Rejected(creation_settlement) => {
                    let mut requests = DynamicSupervisorRequests::empty();
                    requests.lifecycle = self.entry_retired(
                        key.clone(),
                        generation.get(),
                        EntryRetirement::Shutdown,
                    );
                    requests.diagnostics = InterpreterRequests::one(self.diagnostics.action(
                        DynamicDiagnostic::ProxyCreationRejected {
                            key,
                            generation: generation.get(),
                            creation: creation_settlement,
                        },
                    ));
                    return Ok(Actions::send(requests));
                }
            },
            DynamicEntryPhase::DrainingProxyCreationStop => match resolve(settlement) {
                StableProxyCreation::Committed(proxy) => {
                    let (witness, shutdown_request) = ProxyOperation::shutdown(creation);
                    self.services.insert(
                        key,
                        DynamicEntry {
                            creation,
                            generation,
                            operation,
                            phase: DynamicEntryPhase::Stopping {
                                proxy,
                                restorable: None,
                                shutdown: ProxyShutdown::AwaitingSettlement(witness),
                                stopped: None,
                            },
                        },
                    );
                    let mut requests = DynamicSupervisorRequests::empty();
                    requests.proxy_operations = SourceActions::sending(shutdown_request);
                    return Ok(Actions::send(requests));
                }
                StableProxyCreation::Rejected(creation_settlement) => {
                    let mut requests = DynamicSupervisorRequests::empty();
                    requests.lifecycle =
                        self.entry_retired(key.clone(), generation.get(), EntryRetirement::Stop);
                    requests.diagnostics = InterpreterRequests::one(self.diagnostics.action(
                        DynamicDiagnostic::ProxyCreationRejected {
                            key,
                            generation: generation.get(),
                            creation: creation_settlement,
                        },
                    ));
                    return Ok(Actions::send(requests));
                }
            },
            DynamicEntryPhase::CancellingProxyCreation => match resolve(settlement) {
                StableProxyCreation::Committed(proxy) => {
                    let (retirement, shutdown_request) = ProxyRetirement::begin(
                        creation,
                        proxy,
                        RetiringWork::CancelledWorkerReturned(WorkerChange::Start),
                    );
                    self.services.insert(
                        key,
                        DynamicEntry {
                            creation,
                            generation,
                            operation,
                            phase: DynamicEntryPhase::Retiring(retirement),
                        },
                    );
                    let mut proxy_operations = SourceActions::empty();
                    proxy_operations.send(shutdown_request);
                    let mut requests = DynamicSupervisorRequests::empty();
                    requests.proxy_operations = proxy_operations;
                    return Ok(Actions::send(requests));
                }
                StableProxyCreation::Rejected(creation_settlement) => {
                    let mut requests = DynamicSupervisorRequests::empty();
                    requests.lifecycle = self.operation_cancelled(
                        key.clone(),
                        generation.get(),
                        operation.get(),
                        WorkerChange::Start,
                        CancellationOutcome::WorkerReturned,
                    );
                    requests.diagnostics = InterpreterRequests::one(self.diagnostics.action(
                        DynamicDiagnostic::ProxyCreationRejected {
                            key,
                            generation: generation.get(),
                            creation: creation_settlement,
                        },
                    ));
                    return Ok(Actions::send(requests));
                }
            },
            DynamicEntryPhase::StoppingProxyCreation {
                start_operation,
                submission,
            } => match resolve(settlement) {
                StableProxyCreation::Committed(proxy) => {
                    let (witness, shutdown) = ProxyOperation::shutdown(creation);
                    self.services.insert(
                        key.clone(),
                        DynamicEntry {
                            creation,
                            generation,
                            operation,
                            phase: DynamicEntryPhase::Stopping {
                                proxy,
                                restorable: None,
                                shutdown: ProxyShutdown::AwaitingSettlement(witness),
                                stopped: None,
                            },
                        },
                    );
                    let mut requests = DynamicSupervisorRequests::empty();
                    requests.proxy_operations = SourceActions::sending(shutdown);
                    requests.lifecycle =
                        self.lifecycle
                            .clone()
                            .deliver(DynamicLifecycle::WorkerChangeInterrupted {
                                key,
                                generation: generation.get(),
                                operation: start_operation.get(),
                                interruption: WorkerChangeInterruption::ExplicitStop {
                                    operation: operation.get(),
                                },
                                worker: InterruptedWorker::Submission(submission),
                            });
                    return Ok(Actions::send(requests));
                }
                StableProxyCreation::Rejected(creation_settlement) => {
                    let mut requests = DynamicSupervisorRequests::empty();
                    requests.lifecycle = self
                        .lifecycle
                        .clone()
                        .deliver(DynamicLifecycle::WorkerChangeInterrupted {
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
                        ));
                    requests.diagnostics = InterpreterRequests::one(self.diagnostics.action(
                        DynamicDiagnostic::ProxyCreationRejected {
                            key,
                            generation: generation.get(),
                            creation: creation_settlement,
                        },
                    ));
                    return Ok(Actions::send(requests));
                }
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
        match resolve(settlement) {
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
                Ok(Actions::send(requests))
            }
            StableProxyCreation::Rejected(creation_settlement) => {
                let mut requests = DynamicSupervisorRequests::empty();
                requests.lifecycle =
                    self.lifecycle
                        .clone()
                        .deliver(DynamicLifecycle::StartCreationRejected {
                            key,
                            generation: generation.get(),
                            submission,
                            creation: creation_settlement,
                        });
                Ok(Actions::send(requests))
            }
        }
    }

    fn accept_proxy_input(
        &mut self,
        input: ProxyInputResult<behavior::Here, Worker, Plan>,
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
        proxy: EstablishedActor<StableProxy<Worker, Plan>>,
        pending: PendingProxyInput<Worker, Plan>,
        input: ProxyInputResult<behavior::Here, Worker, Plan>,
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
                    Some(InitialProxyReport { outcome, at, stopped }) => self.accept_proxy_report(
    ChildReport::new(creation, ProxyOutcome::Initial { outcome }, at), stopped,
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
                        .deliver(DynamicLifecycle::StartInputRejected {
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
        entry: DynamicEntry<Worker, Plan>,
        input: ProxyInputResult<behavior::Here, Worker, Plan>,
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
                        .deliver(DynamicLifecycle::ReplacementInputRejected {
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
        proxy: EstablishedActor<StableProxy<Worker, Plan>>,
        restorable: Option<ServiceAvailability<Plan::Ready>>,
        witness: ProxyOperationWitness,
        stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
        input: ProxyInputResult<behavior::Here, Worker, Plan>,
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
                            .deliver(DynamicLifecycle::StopFinished {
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
                    .deliver(DynamicLifecycle::StopFinished {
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
                    .deliver(DynamicLifecycle::StopFinished {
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
                .deliver(DynamicLifecycle::StopFinished {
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
        entry: DynamicEntry<Worker, Plan>,
        input: ProxyInputResult<behavior::Here, Worker, Plan>,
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
                                    .deliver(DynamicLifecycle::StopFinished {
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
                        requests.diagnostics.append(InterpreterRequests::one(self.diagnostics.action(
                            DynamicDiagnostic::RejectedProxyOutcome { report: ChildReport::new(creation, ProxyOutcome::WorkerStopped { worker, stopped }, at) },
                        )));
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
        outcome: CancellationOutcome<Worker, Plan>,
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
            .deliver(DynamicLifecycle::EntryRetired {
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
        outcome: CancellationOutcome<Worker, Plan>,
    ) -> LifecycleRoute::Sends {
        let lifecycle = self.lifecycle.clone();
        lifecycle
            .clone()
            .deliver(DynamicLifecycle::OperationCancelled {
                key: key.clone(),
                generation,
                operation,
                change,
                outcome,
            })
            .combine(lifecycle.deliver(DynamicLifecycle::EntryRetired {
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
        retirement: ProxyRetirement<Worker, Plan>,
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
        retirement: ProxyRetirement<Worker, Plan>,
    ) -> Result<LifecycleRoute::Sends, ProxyRetirement<Worker, Plan>> {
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
            RetiringWork::SupervisorShutdown(service) => {
                drop(service);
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
                        Ok(worker) => self.lifecycle.clone().deliver(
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
                            .combine(self.lifecycle.clone().deliver(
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
            RetiringWork::Transferred {
                purpose:
                    ProxyInputPurpose::ProxyStopped {
                        operation: change_operation,
                        change,
                    },
                input,
            } => {
                let retired = self.entry_retired(
                    key.clone(),
                    generation,
                    EntryRetirement::ProxyStopped,
                );
                let worker = match input {
                    input @ ProxyInputCustody::AwaitingSettlement(_) => {
                        return Err(ProxyRetirement {
                            proxy,
                            shutdown: stopped.0,
                            work: RetiringWork::Transferred {
                                purpose: ProxyInputPurpose::ProxyStopped {
                                    operation: change_operation,
                                    change,
                                },
                                input,
                            },
                            stopped: Some(stopped.1),
                        });
                    }
                    // The proxy took the worker with it and reports nothing.
                    ProxyInputCustody::AwaitingOutcome(accepted) => {
                        drop(accepted);
                        return Ok(retired);
                    }
                    ProxyInputCustody::InputRejected => InterruptedWorker::ProxyInputRejected,
                    ProxyInputCustody::ProxyReported(outcome) => {
                        InterruptedWorker::ProxyReported(outcome)
                    }
                };
                Ok(self
                    .lifecycle
                    .clone()
                    .deliver(DynamicLifecycle::WorkerChangeInterrupted {
                        key,
                        generation,
                        operation: change_operation.get(),
                        interruption: WorkerChangeInterruption::ProxyStopped { change },
                        worker,
                    })
                    .combine(retired))
            }
            RetiringWork::Transferred { purpose, input } => {
                let (worker_operation, change) = match &purpose {
                    ProxyInputPurpose::SupervisorStart(operation) => {
                        (*operation, WorkerChange::Start)
                    }
                    ProxyInputPurpose::SupervisorReplacement { operation, service } => {
                        let _ = service;
                        (*operation, WorkerChange::Replacement)
                    }
                    ProxyInputPurpose::Cancellation(_)
                    | ProxyInputPurpose::InterruptedStart(_)
                    | ProxyInputPurpose::ProxyStopped { .. } => {
                        return Err(ProxyRetirement {
                            proxy,
                            shutdown: stopped.0,
                            work: RetiringWork::Transferred { purpose, input },
                            stopped: Some(stopped.1),
                        });
                    }
                };
                let retired = self.entry_retired(key.clone(), generation, EntryRetirement::Shutdown);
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
                    .deliver(DynamicLifecycle::WorkerChangeInterrupted {
                        key,
                        generation,
                        operation: worker_operation.get(),
                        interruption: WorkerChangeInterruption::SupervisorShutdown { change },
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
                if self.early_exits.iter().all(|exit| exit.child != creation) =>
            {
                self.early_exits.push(stopped);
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
                    .deliver(DynamicLifecycle::StopFinished {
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
        entry: DynamicEntry<Worker, Plan>,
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
            .deliver(DynamicLifecycle::WorkerChangeInterrupted {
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
        entry: DynamicEntry<Worker, Plan>,
        report: ChildReport<ProxyOutcome<Worker, Plan>>,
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
        report: ChildReport<ProxyOutcome<Worker, Plan>>,
        initial_stop: Option<(crate::WorkerAttempt, ChildStopped<BehaviorAddr<Worker>>)>,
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
                work: RetiringWork::Transferred {
                    purpose: ProxyInputPurpose::Cancellation(WorkerChange::Start)
                        | ProxyInputPurpose::InterruptedStart(_)
                        | ProxyInputPurpose::SupervisorStart(_)
                        | ProxyInputPurpose::ProxyStopped { change: WorkerChange::Start, .. },
                    input: ProxyInputCustody::AwaitingSettlement(pending),
                },
                ..
            }) => Some(pending),
            _ => None,
        };
        let outcome = match (pending, report.report) {
            (Some(pending), outcome @ (ProxyOutcome::Initial { .. } | ProxyOutcome::WorkerStopped { .. })) => return match pending.retain_report(outcome, at) {
                Ok(()) => {
                    self.services.insert(key, entry);
                    Ok(Actions::cont())
                }
                Err(outcome) => self.reject_proxy_report(key, entry, ChildReport::new(child, outcome, at)),
            },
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
                            result: WorkerStartResult::Ready { attempt, readiness },
                        },
                },
            ) => {
                drop(proxy_operation);
                if let Some((worker, stopped)) = initial_stop {
                    let mut requests = self.worker_stopped(
                        key, generation, operation, creation, proxy, attempt, readiness,
                        WorkerChangeDisposition::Committed, (worker, stopped),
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
                            service: ServiceAvailability::Ready {
                                worker: attempt,
                                readiness,
                            },
                            latest: WorkerChangeDisposition::Committed,
                        },
                    },
                );
                let waiting = self.authorize_waiting();
                let mut requests = DynamicSupervisorRequests::empty();
                requests.proxy_operations = waiting;
                requests.lifecycle = self.lifecycle.clone().deliver(DynamicLifecycle::Started {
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
                        .deliver(DynamicLifecycle::StartOutcomeRejected {
                            key,
                            generation: generation.get(),
                            operation: operation.get(),
                            outcome,
                        });
                Ok(Actions::send(requests))
            }
            (
                DynamicEntryPhase::ReplacementAwaitingReceipt {
                    proxy,
                    service: ServiceAvailability::Ready { worker, .. },
                    witness,
                },
                ProxyOutcome::WorkerStopped {
                    worker: stopped_worker,
                    ..
                },
            ) if stopped_worker == worker => {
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
                    ..
                },
            ) if stopped_worker == worker => {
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
                        result: WorkerStartResult::Ready { attempt, readiness },
                    } => Ok(ServiceAvailability::Ready {
                        worker: attempt,
                        readiness,
                    }),
                    ReplacementOutcome::NotReplaceable {
                        worker,
                        startup,
                        phase,
                    } => Err((
                        service,
                        ReplacementFailure::ProxyRefused {
                            worker,
                            startup,
                            phase,
                        },
                    )),
                    ReplacementOutcome::WorkerAttemptsExhausted {
                        replaces: _,
                        worker,
                        startup,
                    } => Err((
                        service,
                        ReplacementFailure::WorkerAttemptsExhausted { worker, startup },
                    )),
                    ReplacementOutcome::Resolved {
                        replaces,
                        result:
                            WorkerStartResult::CreationRejected {
                                rejection,
                                startup,
                                stopped,
                            },
                    } => Err((
                        ServiceAvailability::Empty { previous: replaces },
                        ReplacementFailure::WorkerCreationRejected {
                            rejection,
                            startup,
                            stopped,
                        },
                    )),
                    ReplacementOutcome::Resolved {
                        replaces: _,
                        result: WorkerStartResult::Unavailable { attempt, drain },
                    } => Err((
                        ServiceAvailability::Empty { previous: attempt },
                        ReplacementFailure::WorkerUnavailable { drain },
                    )),
                    outcome
                    @ (ReplacementOutcome::CancelledBeforeBirth { .. }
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
                requests.lifecycle = self.lifecycle.clone().deliver(lifecycle);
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
                        .deliver(DynamicLifecycle::CommandUnavailable {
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
                    service: ServiceAvailability::Ready { worker, readiness },
                    latest,
                },
                ProxyOutcome::WorkerStopped {
                    worker: stopped_worker,
                    stopped,
                },
            ) if worker == stopped_worker => {
                Ok(Actions::send(self.worker_stopped(
                    key, generation, operation, creation, proxy, worker, readiness, latest, (stopped_worker, stopped),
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
        proxy: EstablishedActor<StableProxy<Worker, Plan>>,
        worker: crate::WorkerAttempt,
        readiness: Plan::Ready,
        latest: WorkerChangeDisposition,
        (reported_worker, stopped): (crate::WorkerAttempt, ChildStopped<BehaviorAddr<Worker>>),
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
                let (retirement, shutdown_request) = ProxyRetirement::begin(
                    creation,
                    proxy,
                    RetiringWork::UnexpectedWorkerStopped,
                );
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
                .deliver(DynamicLifecycle::UnexpectedWorkerStopped {
                    key,
                    generation: generation.get(),
                    worker: reported_worker,
                    readiness,
                    stopped,
                    disposition,
                });
        requests
    }

    fn reject_start_reports(
        &self,
        creation: CreationId,
        initial: Option<InitialProxyReport<Worker, Plan>>,
        diagnostics: &mut InterpreterRequests<DiagnosticAction<DiagnosticRouteType, DynamicDiagnostic<Key, Worker, Plan>>>,
    ) {
        if let Some(InitialProxyReport { outcome, at, stopped }) = initial {
            let stopped = stopped.map(|(worker, stopped)| {
                let at = stopped.at;
                (ProxyOutcome::WorkerStopped { worker, stopped }, at)
            });
            for (outcome, at) in [Some((ProxyOutcome::Initial { outcome }, at)), stopped].into_iter().flatten() {
                diagnostics.append(InterpreterRequests::one(self.diagnostics.action(
                    DynamicDiagnostic::RejectedProxyOutcome { report: ChildReport::new(creation, outcome, at) },
                )));
            }
        }
    }
}

fn entry_stop_result<Worker, Plan>(
    stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
    input: ProxyInputResult<behavior::Here, Worker, Plan>,
) -> Result<
    crate::ProxyInputReceipt<Worker, Plan>,
    (
        EntryStopFailure<BehaviorAddr<Worker>>,
        ProxyInputResult<behavior::Here, Worker, Plan>,
    ),
>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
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

fn proxy_input_creation<Worker, Plan>(
    input: &ProxyInputResult<behavior::Here, Worker, Plan>,
) -> CreationId
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    match input {
        SettledItem::Attempted(ItemSettlement::Accepted(receipt)) => receipt.creation(),
        SettledItem::Attempted(
            ItemSettlement::Rejected {
                item: operation, ..
            }
            | ItemSettlement::Corrupt {
                item: operation, ..
            },
        )
        | SettledItem::Unattempted(operation) => operation.creation(),
        SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
            match *prerequisite {}
        }
    }
}

impl<Key, Worker, Plan, LifecycleRoute, DiagnosticRouteType, Replies: ReplyRoutes> Behavior
    for DynamicSupervisor<Key, Worker, Plan, LifecycleRoute, DiagnosticRouteType, Replies>
where
    Key: Clone + Ord + Send + Sync,
    Worker: Behavior + Send,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    <BehaviorAddr<Worker> as Address>::Nonce: Send,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
    EstablishedActor<StableProxy<Worker, Plan>>: Clone + Send,
    LifecycleRoute: DeliveryRoute<
            Protocol = MessageProtocol<BehaviorAddr<Worker>, DynamicLifecycle<Key, Worker, Plan>>,
        > + Clone,
    LifecycleRoute::Sends: behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Plan, Replies>>,
    DiagnosticRouteType: crate::DiagnosticRoute<DynamicDiagnostic<Key, Worker, Plan>> + Clone,
    <Replies::Route<MessageProtocol<BehaviorAddr<Worker>, Result<WorkerChangeReceipt<Key>, WorkerChangeRejection<Key, Worker, Plan, StartRejection>>>> as DeliveryRoute>::Sends: behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Plan, Replies>>,
    <Replies::Route<MessageProtocol<BehaviorAddr<Worker>, Result<WorkerChangeReceipt<Key>, WorkerChangeRejection<Key, Worker, Plan, ReplaceRejection>>>> as DeliveryRoute>::Sends: behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Plan, Replies>>,
    <Replies::Route<MessageProtocol<BehaviorAddr<Worker>, Result<Key, StopRejection<Key>>>> as DeliveryRoute>::Sends: behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Plan, Replies>>,
    <Replies::Route<MessageProtocol<BehaviorAddr<Worker>, QueryReply<Key, Worker::Protocol>>> as DeliveryRoute>::Sends: behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Plan, Replies>>,
    <Replies::Route<MessageProtocol<BehaviorAddr<Worker>, CancellationReceipt<Key, Worker, Plan>>> as DeliveryRoute>::Sends: behavior::SendsFor<DynamicSupervisorEvent<Key, Worker, Plan, Replies>>,
{
    type Protocol = MessageProtocol<BehaviorAddr<Worker>, DynamicCommand<Key, Worker, Plan, Replies>>;
    type Event = DynamicSupervisorEvent<Key, Worker, Plan, Replies>;
    type Sends = DynamicSupervisorRequests<
        InterpreterRequests<ObserveChild<Worker::Protocol, ChildHead>>,
        SourceActions<ProxyOperation<behavior::Here, Worker, Plan>>,
        SourceActions<ScheduleAfter>,
        <Replies::Route<
            MessageProtocol<
                BehaviorAddr<Worker>,
                Result<
                    WorkerChangeReceipt<Key>,
                    WorkerChangeRejection<Key, Worker, Plan, StartRejection>,
                >,
            >,
        > as DeliveryRoute>::Sends,
        <Replies::Route<
            MessageProtocol<
                BehaviorAddr<Worker>,
                Result<
                    WorkerChangeReceipt<Key>,
                    WorkerChangeRejection<Key, Worker, Plan, ReplaceRejection>,
                >,
            >,
        > as DeliveryRoute>::Sends,
        <Replies::Route<
            MessageProtocol<BehaviorAddr<Worker>, Result<Key, StopRejection<Key>>>,
        > as DeliveryRoute>::Sends,
        <Replies::Route<
            MessageProtocol<BehaviorAddr<Worker>, QueryReply<Key, Worker::Protocol>>,
        > as DeliveryRoute>::Sends,
        <Replies::Route<
            MessageProtocol<BehaviorAddr<Worker>, CancellationReceipt<Key, Worker, Plan>>,
        > as DeliveryRoute>::Sends,
        LifecycleRoute::Sends,
        InterpreterRequests<
            DiagnosticAction<DiagnosticRouteType, DynamicDiagnostic<Key, Worker, Plan>>,
        >,
    >;
    type Ph = Never;
    type Error = DynamicSupervisorEvent<Key, Worker, Plan, Replies>;
    type Birth = Births<StableProxy<Worker, Plan>>;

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
