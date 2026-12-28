use core::hash::Hash;
use core::ops::ControlFlow;

use behavior::{
    Actions, Address, Behavior, BehaviorAddr, BehaviorBase, EndpointAddress, Here, InjectEvent,
    InterpreterRequests, Protocol, SendEffects,
};

use crate::{DiagnosticRoute, EstablishedShutdownResolved, ShutdownRequested, StopOnShutdown};

use behavior::ChildReport;

use crate::composition::LifecycleRoute;

use crate::templates::pool::assignment::{
    AssignmentReceipt, AssignmentReceiptOutcome, AssignmentRefusal, AssignmentRejectionOutcome,
    CorrelationMatch, CustomerJob, WorkerCompletionOutcome, WorkerExitOutcome,
};
use crate::templates::pool::worker as direct_worker;
use crate::templates::pool::worker::{
    Member, MemberState, ShutdownJoin, StoppingWorker, Worker, WorkerPhase,
};
use crate::templates::pool::{
    AssignWorker, Assignment, Completion, CustomerDelivery, InterruptionPolicy, PoolLifecycle,
};
use crate::templates::restart::RecoveryCount;
use crate::templates::roster::RoleName;
use crate::worker::StartupPlan;
use crate::worker::WorkerSource;

use super::binding::BindingTable;
use super::job::ReleasedCustomer;
use super::protocol;
use super::role::RoleCell;
use super::{
    KeyedActions, KeyedAssignedReturnReason, KeyedDiagnostic, KeyedEvent, KeyedJob, KeyedOperating,
    KeyedOutcome, KeyedPool, KeyedPoolState, KeyedQueue, SelectRole,
};

impl<Role, W, P, Key, Job, WorkerResult, Policy>
    KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>
where
    Role: Eq,
    W: Behavior + BehaviorBase,
    P: StartupPlan,
    BehaviorAddr<W>: EndpointAddress,
    Policy: InterruptionPolicy<Job>,
{
    fn worker_id_position(&self, worker: behavior::CreationId) -> Option<usize> {
        self.roles.iter().position(|cell| match &cell.member.state {
            MemberState::Creating(creating) => creating.attempt.creation() == worker,
            MemberState::Worker(Worker { current, .. }) => current.attempt.creation() == worker,
            MemberState::Recovering(_) | MemberState::Retired => false,
        })
    }

    fn assignment_receipt_position(&self, receipt: &AssignmentReceipt) -> Option<usize> {
        self.roles.iter().position(|cell| match &cell.member.state {
            MemberState::Worker(Worker {
                phase: WorkerPhase::Busy(assignment),
                ..
            }) => matches!(assignment.compare_receipt(receipt), CorrelationMatch::Exact),
            MemberState::Creating(_)
            | MemberState::Worker(_)
            | MemberState::Recovering(_)
            | MemberState::Retired => false,
        })
    }

    fn completion_position(
        &self,
        completion: &ChildReport<Completion<WorkerResult>>,
    ) -> Option<usize> {
        self.roles.iter().position(|cell| match &cell.member.state {
            MemberState::Worker(Worker {
                current,
                phase: WorkerPhase::Busy(assignment),
            }) if current.attempt.creation() == completion.child => matches!(
                assignment.compare_completion(completion),
                CorrelationMatch::Exact
            ),
            MemberState::Creating(_)
            | MemberState::Worker(_)
            | MemberState::Recovering(_)
            | MemberState::Retired => false,
        })
    }

    fn worker_shutdown_position(&self, request: crate::ShutdownId) -> Option<usize> {
        self.roles.iter().position(|cell| match &cell.member.state {
            MemberState::Worker(Worker {
                phase: WorkerPhase::Stopping { join, .. },
                ..
            }) => join.request() == request,
            MemberState::Creating(_)
            | MemberState::Worker(_)
            | MemberState::Recovering(_)
            | MemberState::Retired => false,
        })
    }
}

impl<Role, W, P, Source, Selector, Diagnostics, Key, Job, WorkerResult, Policy, Lifecycle>
    KeyedPool<Role, W, P, Source, Selector, Diagnostics, Key, Job, WorkerResult, Policy, Lifecycle>
where
    Role: Eq + Send + Sync,
    W: Behavior + BehaviorBase + Send,
    W::Protocol: Protocol<Msg = Assignment<Job>>,
    P: StartupPlan,
    Source: WorkerSource<Role, W, P>,
    Selector: SelectRole<Key, Role>,
    Diagnostics:
        DiagnosticRoute<KeyedDiagnostic<Role, W, P, Source, Key, Job, WorkerResult>> + Clone,
    Lifecycle: LifecycleRoute<PoolLifecycle<Role>, BehaviorAddr<W>> + Clone,
    BehaviorAddr<W>: EndpointAddress,
    <BehaviorAddr<W> as Address>::Nonce: Send,
    <BehaviorAddr<W> as EndpointAddress>::Established<W::Protocol>: Send,
    StopOnShutdown<W>:
        Behavior<Protocol = W::Protocol, Error = W::Error, Ph = W::Ph, Birth = W::Birth>,
    <StopOnShutdown<W> as Behavior>::Event: InjectEvent<ShutdownRequested, Here>,
    Key: Clone + Eq + Hash + Send,
    Job: Send,
    Policy: InterruptionPolicy<Job>,
    WorkerResult: Send,
{
    /// Return one job that a worker held, or was to receive, to its customer.
    pub(super) fn return_assigned(
        customer: KeyedJob<Job, Role, W, Key, Job, WorkerResult>,
        reason: KeyedAssignedReturnReason,
        bindings: &mut BindingTable<Key, Role>,
        actions: &mut KeyedActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
        >,
    ) {
        let CustomerJob {
            id,
            payload,
            customer,
            ..
        } = customer;
        let ReleasedCustomer { binding, route } = customer.release(bindings);
        actions
            .sends
            .customer_outcomes
            .append(InterpreterRequests::one(CustomerDelivery::outcome(
                route,
                KeyedOutcome::ReturnedAssigned {
                    job: id,
                    binding,
                    payload,
                    reason,
                },
            )));
    }

    fn complete_assignment(
        &mut self,
        mut operating: KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        position: usize,
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        current: direct_worker::CurrentWorker<W>,
        customer: KeyedJob<Policy::Retained, Role, W, Key, Job, WorkerResult>,
        worker_result: WorkerResult,
        stopped: Option<crate::ChildStopped<BehaviorAddr<W>>>,
        queue: KeyedQueue<Role, W, Key, Job, WorkerResult>,
    ) -> (
        KeyedPoolState<Role, W, P, Key, Job, WorkerResult, Policy>,
        KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle>,
    ) {
        let CustomerJob { id, customer, .. } = customer;
        let ReleasedCustomer { binding, route } = customer.release(&mut operating.bindings);
        let mut actions = Self::no_effects();
        actions.sends.customer_outcomes = InterpreterRequests::one(CustomerDelivery::outcome(
            route,
            KeyedOutcome::Completed {
                job: id,
                binding,
                worker_result,
            },
        ));
        match stopped {
            None => {
                operating.roles.insert(
                    position,
                    RoleCell {
                        member: Member {
                            role,
                            recoveries,
                            state: MemberState::Worker(Worker {
                                current,
                                phase: WorkerPhase::Idle,
                            }),
                        },
                        queue,
                    },
                );
                self.fill_role(&mut operating, position, &mut actions);
                (KeyedPoolState::Operating(operating), actions)
            }
            Some(stopped) => self.recover_worker(
                operating,
                position,
                role,
                recoveries,
                current.attempt,
                stopped,
                None,
                queue,
                actions,
            ),
        }
    }

    fn interrupt_assignment(
        &mut self,
        operating: KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        position: usize,
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        current: direct_worker::CurrentWorker<W>,
        customer: KeyedJob<Policy::Retained, Role, W, Key, Job, WorkerResult>,
        stopped: crate::ChildStopped<BehaviorAddr<W>>,
        late_completion: Option<ChildReport<Completion<WorkerResult>>>,
        queue: KeyedQueue<Role, W, Key, Job, WorkerResult>,
    ) -> (
        KeyedPoolState<Role, W, P, Key, Job, WorkerResult, Policy>,
        KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle>,
    ) {
        let mut actions = Self::no_effects();
        if let Some(completion) = late_completion {
            actions
                .sends
                .diagnostics
                .append(InterpreterRequests::one(self.diagnostics.action(
                    KeyedDiagnostic::from(protocol::KeyedDiagnosticCause::Unexpected(
                        KeyedEvent::WorkerCompleted(completion),
                    )),
                )));
        }
        self.recover_worker(
            operating,
            position,
            role,
            recoveries,
            current.attempt,
            stopped,
            Some(customer),
            queue,
            actions,
        )
    }

    pub(super) fn quarantine_worker(
        &self,
        mut operating: KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        position: usize,
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        current: direct_worker::CurrentWorker<W>,
        worker: StoppingWorker,
        shutdown: crate::ShutdownId,
        queue: KeyedQueue<Role, W, Key, Job, WorkerResult>,
        mut actions: KeyedActions<
            Role,
            W,
            P,
            Source,
            Diagnostics,
            Key,
            Job,
            WorkerResult,
            Lifecycle,
        >,
    ) -> (
        KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle>,
    ) {
        actions
            .sends
            .worker_shutdowns
            .append(InterpreterRequests::one(current.shutdown_request(shutdown)));
        operating.roles.insert(
            position,
            RoleCell {
                member: Member {
                    role,
                    recoveries,
                    state: MemberState::Worker(Worker {
                        current,
                        phase: WorkerPhase::Stopping {
                            worker,
                            join: ShutdownJoin::AwaitingBoth(shutdown),
                        },
                    }),
                },
                queue,
            },
        );
        (operating, actions)
    }

    /// Take back a job that no worker received.
    ///
    /// The job returns to its admission position. The worker that refused it
    /// stops, and its role recovers by the pool's policy.
    pub(super) fn reject_assignment_delivery(
        &mut self,
        mut operating: KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        item: AssignWorker<W::Protocol, Job>,
        refusal: AssignmentRefusal,
    ) -> (
        KeyedPoolState<Role, W, P, Key, Job, WorkerResult, Policy>,
        KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle>,
    ) {
        let receipt = item.receipt();
        let Some(position) = operating.assignment_receipt_position(&receipt) else {
            return self.diagnose(
                KeyedPoolState::Operating(operating),
                KeyedEvent::AssignmentSettled(refusal.settlement(item)),
            );
        };
        let (target, returned, receipt) = item.into_parts();
        let RoleCell { member, mut queue } = operating.roles.remove(position);
        let Member {
            role,
            recoveries,
            state,
        } = member;
        let MemberState::Worker(Worker {
            current,
            phase: WorkerPhase::Busy(assignment),
        }) = state
        else {
            operating.roles.insert(
                position,
                RoleCell {
                    member: Member {
                        role,
                        recoveries,
                        state,
                    },
                    queue,
                },
            );
            return self.diagnose(
                KeyedPoolState::Operating(operating),
                KeyedEvent::AssignmentSettled(
                    refusal.settlement(AssignWorker::returned(target, returned, receipt)),
                ),
            );
        };
        let rejected = match assignment.accept_rejection(returned) {
            Ok(rejected) => rejected,
            Err((assignment, returned)) => {
                operating.roles.insert(
                    position,
                    RoleCell {
                        member: Member {
                            role,
                            recoveries,
                            state: MemberState::Worker(Worker {
                                current,
                                phase: WorkerPhase::Busy(assignment),
                            }),
                        },
                        queue,
                    },
                );
                return self.diagnose(
                    KeyedPoolState::Operating(operating),
                    KeyedEvent::AssignmentSettled(
                        refusal.settlement(AssignWorker::returned(target, returned, receipt)),
                    ),
                );
            }
        };
        let mut actions = Self::no_effects();
        if let AssignmentRefusal::Corrupt(fault) = refusal {
            actions
                .sends
                .diagnostics
                .append(InterpreterRequests::one(self.diagnostics.action(
                    KeyedDiagnostic::from(protocol::KeyedDiagnosticCause::AssignmentCorrupt {
                        role: role.clone(),
                        fault,
                    }),
                )));
        }
        match rejected {
            AssignmentRejectionOutcome::JobReturned { customer, stopped } => {
                queue.requeue_front(customer.in_flow());
                self.stop_refusing_worker(
                    operating, position, role, recoveries, current, stopped, queue, actions,
                )
            }
            AssignmentRejectionOutcome::ConflictingCompletion {
                customer,
                completion,
                stopped,
            } => {
                Self::return_assigned(
                    customer,
                    KeyedAssignedReturnReason::ContradictoryAssignmentSettlement,
                    &mut operating.bindings,
                    &mut actions,
                );
                actions.sends.diagnostics.append(InterpreterRequests::one(
                    self.diagnostics.action(KeyedDiagnostic::from(
                        protocol::KeyedDiagnosticCause::Unexpected(KeyedEvent::WorkerCompleted(
                            completion,
                        )),
                    )),
                ));
                let (state, actions) = self.stop_refusing_worker(
                    operating, position, role, recoveries, current, stopped, queue, actions,
                );
                match state {
                    KeyedPoolState::Operating(operating) => {
                        self.begin_retirement(operating, actions)
                    }
                    state => (state, actions),
                }
            }
        }
    }

    /// Stop a worker that holds no job because it refused one, or recover its
    /// role if it has stopped already. Without a shutdown identity for it the
    /// whole pool retires.
    fn stop_refusing_worker(
        &mut self,
        mut operating: KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        position: usize,
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        current: direct_worker::CurrentWorker<W>,
        stopped: Option<crate::ChildStopped<BehaviorAddr<W>>>,
        queue: KeyedQueue<Role, W, Key, Job, WorkerResult>,
        actions: KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle>,
    ) -> (
        KeyedPoolState<Role, W, P, Key, Job, WorkerResult, Policy>,
        KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle>,
    ) {
        if let Some(stopped) = stopped {
            return self.recover_worker(
                operating,
                position,
                role,
                recoveries,
                current.attempt,
                stopped,
                None,
                queue,
                actions,
            );
        }
        match self.issue_shutdown() {
            Some(shutdown) => {
                let (operating, actions) = self.quarantine_worker(
                    operating,
                    position,
                    role,
                    recoveries,
                    current,
                    StoppingWorker::Ready,
                    shutdown,
                    queue,
                    actions,
                );
                (KeyedPoolState::Operating(operating), actions)
            }
            None => {
                operating.roles.insert(
                    position,
                    RoleCell {
                        member: Member {
                            role,
                            recoveries,
                            state: MemberState::Worker(Worker {
                                current,
                                phase: WorkerPhase::Idle,
                            }),
                        },
                        queue,
                    },
                );
                self.begin_retirement(operating, actions)
            }
        }
    }

    pub(super) fn accept_assignment_receipt(
        &mut self,
        mut operating: KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        receipt: AssignmentReceipt,
    ) -> Result<
        (
            KeyedPoolState<Role, W, P, Key, Job, WorkerResult, Policy>,
            KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle>,
        ),
        (
            KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
            AssignmentReceipt,
        ),
    > {
        let Some(position) = operating.assignment_receipt_position(&receipt) else {
            return Err((operating, receipt));
        };
        let RoleCell { member, queue } = operating.roles.remove(position);
        let Member {
            role,
            recoveries,
            state,
        } = member;
        let MemberState::Worker(Worker {
            current,
            phase: WorkerPhase::Busy(assignment),
        }) = state
        else {
            operating.roles.insert(
                position,
                RoleCell {
                    member: Member {
                        role,
                        recoveries,
                        state,
                    },
                    queue,
                },
            );
            return Err((operating, receipt));
        };
        match assignment.accept_receipt(receipt) {
            Ok(AssignmentReceiptOutcome::AwaitingCompletion(assignment)) => {
                operating.roles.insert(
                    position,
                    RoleCell {
                        member: Member {
                            role,
                            recoveries,
                            state: MemberState::Worker(Worker {
                                current,
                                phase: WorkerPhase::Busy(assignment),
                            }),
                        },
                        queue,
                    },
                );
                Ok((KeyedPoolState::Operating(operating), Actions::cont()))
            }
            Ok(AssignmentReceiptOutcome::JobCompleted {
                customer,
                result,
                stopped,
            }) => Ok(self.complete_assignment(
                operating, position, role, recoveries, current, customer, result, stopped, queue,
            )),
            Ok(AssignmentReceiptOutcome::JobInterrupted {
                customer,
                stopped,
                late_completion,
            }) => Ok(self.interrupt_assignment(
                operating,
                position,
                role,
                recoveries,
                current,
                customer,
                stopped,
                late_completion,
                queue,
            )),
            Err((assignment, receipt)) => {
                operating.roles.insert(
                    position,
                    RoleCell {
                        member: Member {
                            role,
                            recoveries,
                            state: MemberState::Worker(Worker {
                                current,
                                phase: WorkerPhase::Busy(assignment),
                            }),
                        },
                        queue,
                    },
                );
                Err((operating, receipt))
            }
        }
    }

    pub(super) fn accept_completion(
        &mut self,
        mut operating: KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        completion: ChildReport<Completion<WorkerResult>>,
    ) -> Result<
        (
            KeyedPoolState<Role, W, P, Key, Job, WorkerResult, Policy>,
            KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle>,
        ),
        (
            KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
            ChildReport<Completion<WorkerResult>>,
        ),
    > {
        let Some(position) = operating.completion_position(&completion) else {
            return Err((operating, completion));
        };
        let RoleCell { member, queue } = operating.roles.remove(position);
        let Member {
            role,
            recoveries,
            state,
        } = member;
        let MemberState::Worker(Worker {
            current,
            phase: WorkerPhase::Busy(assignment),
        }) = state
        else {
            operating.roles.insert(
                position,
                RoleCell {
                    member: Member {
                        role,
                        recoveries,
                        state,
                    },
                    queue,
                },
            );
            return Err((operating, completion));
        };
        match assignment.accept_completion(completion) {
            Ok(WorkerCompletionOutcome::AwaitingReceipt(assignment)) => {
                operating.roles.insert(
                    position,
                    RoleCell {
                        member: Member {
                            role,
                            recoveries,
                            state: MemberState::Worker(Worker {
                                current,
                                phase: WorkerPhase::Busy(assignment),
                            }),
                        },
                        queue,
                    },
                );
                Ok((KeyedPoolState::Operating(operating), Actions::cont()))
            }
            Ok(WorkerCompletionOutcome::JobCompleted {
                customer,
                result,
                stopped,
            }) => Ok(self.complete_assignment(
                operating, position, role, recoveries, current, customer, result, stopped, queue,
            )),
            Err((assignment, completion)) => {
                operating.roles.insert(
                    position,
                    RoleCell {
                        member: Member {
                            role,
                            recoveries,
                            state: MemberState::Worker(Worker {
                                current,
                                phase: WorkerPhase::Busy(assignment),
                            }),
                        },
                        queue,
                    },
                );
                Err((operating, completion))
            }
        }
    }

    pub(super) fn accept_worker_stop(
        &mut self,
        mut operating: KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        stopped: crate::ChildStopped<BehaviorAddr<W>>,
    ) -> Result<
        (
            KeyedPoolState<Role, W, P, Key, Job, WorkerResult, Policy>,
            KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle>,
        ),
        (
            KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
            crate::ChildStopped<BehaviorAddr<W>>,
        ),
    > {
        let Some(position) = operating.worker_id_position(stopped.child) else {
            return Err((operating, stopped));
        };
        if let Some(early) = operating.roles[position].member.early_stop() {
            return match early {
                Some(_) => Err((operating, stopped)),
                None => {
                    *early = Some(stopped);
                    let mut actions = Self::no_effects();
                    self.close_unrecoverable_role(&mut operating, position, &mut actions);
                    Ok((KeyedPoolState::Operating(operating), actions))
                }
            };
        }
        let RoleCell { member, queue } = operating.roles.remove(position);
        let Member {
            role,
            recoveries,
            state,
        } = member;
        let MemberState::Worker(Worker { current, phase }) = state else {
            operating.roles.insert(
                position,
                RoleCell {
                    member: Member {
                        role,
                        recoveries,
                        state,
                    },
                    queue,
                },
            );
            return Err((operating, stopped));
        };
        match phase {
            WorkerPhase::WaitingForStartup { permit, startup } => {
                let mut actions = Self::no_effects();
                actions.sends.diagnostics.append(InterpreterRequests::one(
                    self.diagnostics.action(KeyedDiagnostic::from(
                        protocol::KeyedDiagnosticCause::UnusedStartup {
                            role: role.clone(),
                            permit: Some(permit),
                            startup,
                        },
                    )),
                ));
                Ok(self.recover_unready_worker(
                    operating,
                    position,
                    role,
                    recoveries,
                    current.attempt,
                    stopped,
                    queue,
                    actions,
                ))
            }
            WorkerPhase::Idle => Ok(self.recover_worker(
                operating,
                position,
                role,
                recoveries,
                current.attempt,
                stopped,
                None,
                queue,
                Actions::cont(),
            )),
            WorkerPhase::Busy(assignment) => match assignment.accept_worker_exit(stopped) {
                Ok(WorkerExitOutcome::AwaitingReceipt(assignment)) => {
                    operating.roles.insert(
                        position,
                        RoleCell {
                            member: Member {
                                role,
                                recoveries,
                                state: MemberState::Worker(Worker {
                                    current,
                                    phase: WorkerPhase::Busy(assignment),
                                }),
                            },
                            queue,
                        },
                    );
                    Ok((KeyedPoolState::Operating(operating), Actions::cont()))
                }
                Ok(WorkerExitOutcome::JobInterrupted {
                    customer,
                    stopped,
                    late_completion,
                }) => Ok(self.interrupt_assignment(
                    operating,
                    position,
                    role,
                    recoveries,
                    current,
                    customer,
                    stopped,
                    late_completion,
                    queue,
                )),
                Err((assignment, stopped)) => {
                    operating.roles.insert(
                        position,
                        RoleCell {
                            member: Member {
                                role,
                                recoveries,
                                state: MemberState::Worker(Worker {
                                    current,
                                    phase: WorkerPhase::Busy(assignment),
                                }),
                            },
                            queue,
                        },
                    );
                    Err((operating, stopped))
                }
            },
            WorkerPhase::Stopping { worker, join } => match join.stopped(stopped, &current.attempt)
            {
                Ok(ControlFlow::Continue(join)) => {
                    operating.roles.insert(
                        position,
                        RoleCell {
                            member: Member {
                                role,
                                recoveries,
                                state: MemberState::Worker(Worker {
                                    current,
                                    phase: WorkerPhase::Stopping { worker, join },
                                }),
                            },
                            queue,
                        },
                    );
                    let mut actions = Self::no_effects();
                    match worker {
                        StoppingWorker::Unready => {
                            self.close_unrecoverable_role(&mut operating, position, &mut actions);
                        }
                        StoppingWorker::Ready => {}
                    }
                    Ok((KeyedPoolState::Operating(operating), actions))
                }
                Ok(ControlFlow::Break((shutdown, stopped))) => Ok(self.recover_quarantined_worker(
                    operating, position, role, recoveries, current, shutdown, stopped, queue,
                )),
                Err((join, stopped)) => {
                    operating.roles.insert(
                        position,
                        RoleCell {
                            member: Member {
                                role,
                                recoveries,
                                state: MemberState::Worker(Worker {
                                    current,
                                    phase: WorkerPhase::Stopping { worker, join },
                                }),
                            },
                            queue,
                        },
                    );
                    Err((operating, stopped))
                }
            },
            phase => {
                operating.roles.insert(
                    position,
                    RoleCell {
                        member: Member {
                            role,
                            recoveries,
                            state: MemberState::Worker(Worker { current, phase }),
                        },
                        queue,
                    },
                );
                Err((operating, stopped))
            }
        }
    }

    fn recover_quarantined_worker(
        &mut self,
        operating: KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        position: usize,
        role: RoleName<Role>,
        recoveries: RecoveryCount,
        current: direct_worker::CurrentWorker<W>,
        shutdown: EstablishedShutdownResolved<W::Protocol>,
        stopped: crate::ChildStopped<BehaviorAddr<W>>,
        queue: KeyedQueue<Role, W, Key, Job, WorkerResult>,
    ) -> (
        KeyedPoolState<Role, W, P, Key, Job, WorkerResult, Policy>,
        KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle>,
    ) {
        let mut actions = Self::no_effects();
        match shutdown {
            EstablishedShutdownResolved::Accepted { .. } => {}
            shutdown @ EstablishedShutdownResolved::Rejected { .. } => {
                actions.sends.diagnostics.append(InterpreterRequests::one(
                    self.diagnostics.action(KeyedDiagnostic::from(
                        protocol::KeyedDiagnosticCause::WorkerShutdownRejected {
                            role: role.clone(),
                            shutdown,
                        },
                    )),
                ));
            }
        }
        self.recover_worker(
            operating,
            position,
            role,
            recoveries,
            current.attempt,
            stopped,
            None,
            queue,
            actions,
        )
    }

    pub(super) fn accept_quarantine_shutdown(
        &mut self,
        mut operating: KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
        settlement: EstablishedShutdownResolved<W::Protocol>,
    ) -> Result<
        (
            KeyedPoolState<Role, W, P, Key, Job, WorkerResult, Policy>,
            KeyedActions<Role, W, P, Source, Diagnostics, Key, Job, WorkerResult, Lifecycle>,
        ),
        (
            KeyedOperating<Role, W, P, Key, Job, WorkerResult, Policy>,
            EstablishedShutdownResolved<W::Protocol>,
        ),
    > {
        let Some(position) = operating.worker_shutdown_position(settlement.id()) else {
            return Err((operating, settlement));
        };
        let RoleCell { member, queue } = operating.roles.remove(position);
        let Member {
            role,
            recoveries,
            state,
        } = member;
        let MemberState::Worker(Worker {
            current,
            phase: WorkerPhase::Stopping { worker, join },
        }) = state
        else {
            operating.roles.insert(
                position,
                RoleCell {
                    member: Member {
                        role,
                        recoveries,
                        state,
                    },
                    queue,
                },
            );
            return Err((operating, settlement));
        };
        match join.settled(settlement) {
            Ok(ControlFlow::Continue(join)) => {
                operating.roles.insert(
                    position,
                    RoleCell {
                        member: Member {
                            role,
                            recoveries,
                            state: MemberState::Worker(Worker {
                                current,
                                phase: WorkerPhase::Stopping { worker, join },
                            }),
                        },
                        queue,
                    },
                );
                Ok((KeyedPoolState::Operating(operating), Actions::cont()))
            }
            Ok(ControlFlow::Break((shutdown, stopped))) => Ok(self.recover_quarantined_worker(
                operating, position, role, recoveries, current, shutdown, stopped, queue,
            )),
            Err((join, settlement)) => {
                operating.roles.insert(
                    position,
                    RoleCell {
                        member: Member {
                            role,
                            recoveries,
                            state: MemberState::Worker(Worker {
                                current,
                                phase: WorkerPhase::Stopping { worker, join },
                            }),
                        },
                        queue,
                    },
                );
                Err((operating, settlement))
            }
        }
    }
}
