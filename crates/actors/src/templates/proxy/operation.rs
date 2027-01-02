//! Exact owner input and settlement for one stable proxy.

use core::marker::PhantomData;
use core::num::NonZeroU64;
use core::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use behavior::{
    ActionItem, ActionItemResult, Address, Behavior, BehaviorAddr, ChildInputReason, CreationId,
    EndpointAddress, EstablishedActor, Interpretation, InterpretationProgress, ItemSettlement,
    Never, SettledItem, SourceAction,
};

use crate::{ChildStopped, ProxyOutcome, WorkerAttempt, WorkerStartResult, WorkerSubmission};

use super::{InitialWorkerOutcome, ProxyControl, StableProxy};

static NEXT_PROXY_OPERATION_PROVENANCE: AtomicU64 = AtomicU64::new(1);

/// Private unforgeable capability provenance pairing one [`ProxyOperationWitness`]
/// with its [`ProxyOperationId`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ProxyOperationProvenance(NonZeroU64);

impl ProxyOperationProvenance {
    fn issue_from(counter: &AtomicU64) -> Self {
        // Memory ordering: `Relaxed` RMW is sufficient because `ProxyOperationProvenance`
        // publishes no shared memory state; it requires only global uniqueness of each
        // issued `NonZeroU64` capability token across threads.
        let issued = counter
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .unwrap_or_else(|_| panic!("proxy operation provenance counter exhausted"));
        let Some(provenance) = NonZeroU64::new(issued) else {
            panic!("proxy operation provenance counter wrapped to zero");
        };
        Self(provenance)
    }

    fn issue() -> Self {
        Self::issue_from(&NEXT_PROXY_OPERATION_PROVENANCE)
    }
}

/// Affine correlation returned after one stable-proxy input is accepted.
#[must_use = "a proxy operation ID must return through settlement or retire outward"]
pub(crate) struct ProxyOperationId {
    provenance: ProxyOperationProvenance,
}

pub(crate) struct ProxyOperationWitness {
    provenance: ProxyOperationProvenance,
}

pub(in crate::templates) struct PendingProxyInput<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    admission: InitialProxyAdmission<Worker>,
    initial: InitialProxyOutcome<Worker>,
}

enum InitialProxyAdmission<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Dispatched(ProxyOperationWitness),
    #[expect(dead_code, reason = "retained with the accepted initial startup")]
    Accepted(ProxyOperationId),
    Rejected {
        operation: ProxyOperation<behavior::Here, Worker>,
        reason: ChildInputReason,
    },
    Unsettled(ProxyInputResult<behavior::Here, Worker>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::templates) enum InitialProxyProgress {
    Pending,
    Settled,
}

pub(in crate::templates) enum SettledInitialProxy<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Reported {
        report: InitialProxyReport<Worker>,
        retained: PendingProxyInput<Worker>,
    },
    InputRejected {
        operation: ProxyOperation<behavior::Here, Worker>,
        reason: ChildInputReason,
        early_report: Option<InitialProxyReport<Worker>>,
    },
}

enum InitialProxyOutcome<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    Awaiting,
    Received(InitialProxyReport<Worker>),
    Transferred,
}

pub(in crate::templates) struct InitialProxyReport<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in crate::templates) outcome: InitialWorkerOutcome<Worker>,
    /// When the report of `outcome` was stamped.
    pub(in crate::templates) at: Instant,
    pub(in crate::templates) stopped: Option<(WorkerAttempt, ChildStopped<BehaviorAddr<Worker>>)>,
}

impl<Worker> PendingProxyInput<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in crate::templates) const fn new(witness: ProxyOperationWitness) -> Self {
        Self {
            admission: InitialProxyAdmission::Dispatched(witness),
            initial: InitialProxyOutcome::Awaiting,
        }
    }

    pub(in crate::templates) fn retain_report(
        &mut self,
        report: ProxyOutcome<Worker>,
        at: Instant,
    ) -> Result<(), ProxyOutcome<Worker>> {
        if self.rejected() {
            return Err(report);
        }
        match (&mut self.initial, report) {
            (initial @ InitialProxyOutcome::Awaiting, ProxyOutcome::Initial { outcome }) => {
                *initial = InitialProxyOutcome::Received(InitialProxyReport {
                    outcome,
                    at,
                    stopped: None,
                });
                Ok(())
            }
            (
                InitialProxyOutcome::Received(InitialProxyReport {
                    outcome:
                        InitialWorkerOutcome::Resolved {
                            result: WorkerStartResult::Ready { attempt },
                        },
                    stopped: departure @ None,
                    ..
                }),
                ProxyOutcome::WorkerStopped { worker, stopped },
            ) if *attempt == worker && stopped.child == worker.creation() => {
                *departure = Some((worker, stopped));
                Ok(())
            }
            (_, report) => Err(report),
        }
    }

    pub(in crate::templates) fn settle(
        self,
        input: ProxyInputResult<behavior::Here, Worker>,
    ) -> Result<
        (
            ProxyInputResult<behavior::Here, Worker>,
            Option<InitialProxyReport<Worker>>,
        ),
        (Self, ProxyInputResult<behavior::Here, Worker>),
    > {
        let Self {
            admission: InitialProxyAdmission::Dispatched(witness),
            initial,
        } = self
        else {
            return Err((self, input));
        };
        match witness.admit(input) {
            Ok(input) => Ok((
                input,
                match initial {
                    InitialProxyOutcome::Received(report) => Some(report),
                    InitialProxyOutcome::Awaiting | InitialProxyOutcome::Transferred => None,
                },
            )),
            Err((witness, input)) => Err((
                Self {
                    admission: InitialProxyAdmission::Dispatched(witness),
                    initial,
                },
                input,
            )),
        }
    }

    pub(in crate::templates) fn admit(
        &mut self,
        input: ProxyInputResult<behavior::Here, Worker>,
    ) -> Result<
        Option<EstablishedActor<StableProxy<Worker>>>,
        ProxyInputResult<behavior::Here, Worker>,
    > {
        if !matches!(&self.admission, InitialProxyAdmission::Dispatched(witness) if witness.accepts(&input))
        {
            return Err(input);
        }
        match input {
            SettledItem::Attempted(ItemSettlement::Accepted(receipt)) => {
                let (_, proxy, operation) = receipt.into_parts();
                self.admission = InitialProxyAdmission::Accepted(operation);
                Ok(Some(proxy))
            }
            SettledItem::Attempted(ItemSettlement::Rejected {
                item: operation,
                reason,
            }) => {
                self.admission = InitialProxyAdmission::Rejected { operation, reason };
                Ok(None)
            }
            input => {
                self.admission = InitialProxyAdmission::Unsettled(input);
                Ok(None)
            }
        }
    }

    pub(in crate::templates) const fn rejected(&self) -> bool {
        matches!(
            self.admission,
            InitialProxyAdmission::Rejected { .. } | InitialProxyAdmission::Unsettled(_)
        )
    }

    pub(in crate::templates) const fn awaits_settlement(&self) -> bool {
        matches!(self.admission, InitialProxyAdmission::Dispatched(_))
    }

    pub(in crate::templates) const fn awaits_return(&self) -> bool {
        self.awaits_settlement()
            || (!self.rejected() && matches!(self.initial, InitialProxyOutcome::Awaiting))
    }

    const fn ready_report(&self) -> bool {
        matches!(
            &self.initial,
            InitialProxyOutcome::Received(InitialProxyReport {
                outcome: InitialWorkerOutcome::Resolved {
                    result: WorkerStartResult::Ready { .. }
                },
                ..
            })
        )
    }

    pub(in crate::templates) const fn failed(&self) -> bool {
        self.rejected()
            || (matches!(self.admission, InitialProxyAdmission::Accepted(_))
                && matches!(self.initial, InitialProxyOutcome::Received(_))
                && !self.ready_report())
    }

    pub(in crate::templates) fn take_readiness(
        &mut self,
    ) -> Option<(WorkerAttempt, Option<ChildStopped<BehaviorAddr<Worker>>>)> {
        if !self.ready_report() {
            return None;
        }
        self.take_report().map(|report| match report {
            InitialProxyReport {
                outcome:
                    InitialWorkerOutcome::Resolved {
                        result: WorkerStartResult::Ready { attempt },
                    },
                stopped,
                ..
            } => (attempt, stopped.map(|(_, stopped)| stopped)),
            _ => unreachable!("the exact retained report supplies readiness"),
        })
    }

    pub(in crate::templates) fn take_report(&mut self) -> Option<InitialProxyReport<Worker>> {
        if matches!(self.admission, InitialProxyAdmission::Accepted(_))
            && matches!(self.initial, InitialProxyOutcome::Received(_))
            && let InitialProxyOutcome::Received(report) =
                core::mem::replace(&mut self.initial, InitialProxyOutcome::Transferred)
        {
            return Some(report);
        }
        None
    }

    pub(in crate::templates) const fn progress(&self) -> InitialProxyProgress {
        match (&self.admission, &self.initial) {
            (InitialProxyAdmission::Accepted(_), InitialProxyOutcome::Received(_))
            | (InitialProxyAdmission::Rejected { .. }, _) => InitialProxyProgress::Settled,
            _ => InitialProxyProgress::Pending,
        }
    }

    pub(in crate::templates) fn take_settled(self) -> Result<SettledInitialProxy<Worker>, Self> {
        match (self.admission, self.initial) {
            (
                admission @ InitialProxyAdmission::Accepted(_),
                InitialProxyOutcome::Received(report),
            ) => Ok(SettledInitialProxy::Reported {
                report,
                retained: Self {
                    admission,
                    initial: InitialProxyOutcome::Transferred,
                },
            }),
            (InitialProxyAdmission::Rejected { operation, reason }, initial) => {
                let early_report = match initial {
                    InitialProxyOutcome::Received(report) => Some(report),
                    InitialProxyOutcome::Awaiting | InitialProxyOutcome::Transferred => None,
                };
                Ok(SettledInitialProxy::InputRejected {
                    operation,
                    reason,
                    early_report,
                })
            }
            (admission, initial) => Err(Self { admission, initial }),
        }
    }
}

impl ProxyOperationWitness {
    fn reserve() -> (Self, ProxyOperationId) {
        let provenance = ProxyOperationProvenance::issue();
        (Self { provenance }, ProxyOperationId { provenance })
    }

    pub(crate) fn admit<Source, Worker>(
        self,
        settlement: ProxyInputResult<Source, Worker>,
    ) -> Result<ProxyInputResult<Source, Worker>, (Self, ProxyInputResult<Source, Worker>)>
    where
        Worker: Behavior,
        BehaviorAddr<Worker>: EndpointAddress,
        StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    {
        if self.accepts(&settlement) {
            Ok(settlement)
        } else {
            Err((self, settlement))
        }
    }

    fn accepts<Source, Worker>(&self, settlement: &ProxyInputResult<Source, Worker>) -> bool
    where
        Worker: Behavior,
        BehaviorAddr<Worker>: EndpointAddress,
        StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    {
        let operation = match settlement {
            SettledItem::Attempted(ItemSettlement::Accepted(receipt)) => &receipt.operation,
            SettledItem::Attempted(
                ItemSettlement::Rejected {
                    item: operation, ..
                }
                | ItemSettlement::Corrupt {
                    item: operation, ..
                },
            )
            | SettledItem::Unattempted(operation) => operation.operation_id(),
            SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
                match *prerequisite {}
            }
        };
        self.provenance == operation.provenance
    }

    pub(crate) fn admit_receipt<Worker>(
        self,
        receipt: ProxyInputReceipt<Worker>,
    ) -> Result<ProxyInputReceipt<Worker>, (Self, ProxyInputReceipt<Worker>)>
    where
        Worker: Behavior,
        BehaviorAddr<Worker>: EndpointAddress,
        StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    {
        if self.provenance == receipt.operation.provenance {
            Ok(receipt)
        } else {
            Err((self, receipt))
        }
    }

    pub(crate) fn admit_rejection<Source, Worker>(
        self,
        operation: ProxyOperation<Source, Worker>,
        reason: ChildInputReason,
    ) -> Result<
        (ProxyOperation<Source, Worker>, ChildInputReason),
        (Self, ProxyOperation<Source, Worker>, ChildInputReason),
    >
    where
        Worker: Behavior,
        BehaviorAddr<Worker>: EndpointAddress,
        StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    {
        if self.provenance == operation.operation.provenance {
            Ok((operation, reason))
        } else {
            Err((self, operation, reason))
        }
    }
}

#[cfg(test)]
mod direct_operation_admission_contract {
    use behavior::{Behavior, BehaviorAddr, EndpointAddress};

    use super::{ProxyInputResult, ProxyOperationWitness, StableProxy};

    #[expect(dead_code, reason = "compile contract for affine operation admission")]
    fn admit<Source, Worker>(
        witness: ProxyOperationWitness,
        settlement: ProxyInputResult<Source, Worker>,
    ) -> Result<
        ProxyInputResult<Source, Worker>,
        (ProxyOperationWitness, ProxyInputResult<Source, Worker>),
    >
    where
        Worker: Behavior,
        BehaviorAddr<Worker>: EndpointAddress,
        StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    {
        witness.admit(settlement)
    }
}

/// One exact private input to a stable-proxy child.
#[must_use = "a proxy operation must be interpreted or retained"]
pub struct ProxyOperation<Source, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    creation: CreationId,
    control: ProxyControl<Worker>,
    operation: ProxyOperationId,
    source: PhantomData<fn() -> Source>,
}

/// Caller-owned partial admission of one original stable-proxy operation.
///
/// The issued operation authority and creator correlation remain mandatory
/// while only the actual control is loaned to an interpreter. Construction is
/// restricted to interpreting the original ProxyOperation; this owner provides
/// no authority constructor, field access, getter, Clone, or event policy.
pub struct ProxyOperationCustody<Source, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    creation: CreationId,
    operation: ProxyOperationId,
    control: Option<ProxyControl<Worker>>,
    reply: Option<
        ItemSettlement<
            ProxyControl<Worker>,
            EstablishedActor<StableProxy<Worker>>,
            ChildInputReason,
            Never,
        >,
    >,
    source: PhantomData<fn() -> Source>,
}

/// Exact immediate result of submitting one private proxy input.
pub type ProxyInputResult<Source, Worker> = ActionItemResult<
    ProxyOperation<Source, Worker>,
    ProxyInputReceipt<Worker>,
    ChildInputReason,
    Never,
>;

/// Trusted interpreter port for one exact private stable-proxy control.
///
/// The interpreter selects the child occurrence statically, uses `creation`
/// only within that occurrence, and returns the exact actor only after the
/// control is admitted. A rejected or corrupt admission returns the actual
/// owned control. This port cannot see or construct the operation ID retained
/// by [`ProxyOperation`].
pub trait ProxyControlAdmission<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    /// Admit one control or return its complete owned rejection.
    fn admit_proxy_control(
        &mut self,
        creation: CreationId,
        control: ProxyControl<Worker>,
    ) -> ItemSettlement<
        ProxyControl<Worker>,
        EstablishedActor<StableProxy<Worker>>,
        ChildInputReason,
        Never,
    >;
}

impl<Source, Worker> ProxyOperation<Source, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(crate) fn initial(
        creation: CreationId,
        submission: WorkerSubmission<Worker>,
    ) -> (ProxyOperationWitness, Self) {
        let (witness, operation) = ProxyOperationWitness::reserve();
        (
            witness,
            Self {
                creation,
                control: ProxyControl::supervised_start(submission),
                operation,
                source: PhantomData,
            },
        )
    }

    pub(crate) fn replacement(
        creation: CreationId,
        submission: WorkerSubmission<Worker>,
    ) -> (ProxyOperationWitness, Self) {
        let (witness, operation) = ProxyOperationWitness::reserve();
        (
            witness,
            Self {
                creation,
                control: ProxyControl::supervised_replace(submission),
                operation,
                source: PhantomData,
            },
        )
    }

    pub(crate) fn shutdown(creation: CreationId) -> (ProxyOperationWitness, Self) {
        let (witness, operation) = ProxyOperationWitness::reserve();
        (
            witness,
            Self {
                creation,
                control: ProxyControl::shutdown(),
                operation,
                source: PhantomData,
            },
        )
    }

    /// Inspect the exact creator-local proxy creation correlation before
    /// attempting control admission. This is not an actor identity or proof
    /// that the proxy was installed.
    #[must_use]
    pub const fn creation(&self) -> CreationId {
        self.creation
    }

    const fn operation_id(&self) -> &ProxyOperationId {
        &self.operation
    }

    /// Transfer every owned part within the atomic catalogue.
    #[cfg(test)]
    #[must_use]
    pub(in crate::templates) fn into_parts(
        self,
    ) -> (CreationId, ProxyControl<Worker>, ProxyOperationId) {
        (self.creation, self.control, self.operation)
    }

    /// Admit only the actual control while the caller retains the original
    /// creator correlation, operation authority, and acquired lower reply.
    pub fn settle<Host>(
        progress: &mut Option<
            InterpretationProgress<
                Self,
                ProxyOperationCustody<Source, Worker>,
                ItemSettlement<Self, ProxyInputReceipt<Worker>, ChildInputReason, Never>,
            >,
        >,
        host: &mut Host,
    ) where
        Host: ProxyControlAdmission<Worker>,
    {
        Self::prepare_interpretation(progress);
        if let Some(InterpretationProgress::Interpreting(custody)) = progress
            && let Some(((creation, input), received)) = Self::interpretation_input(custody)
            && let Some(control) = input.take()
        {
            *received = Some(host.admit_proxy_control(creation, control));
        }
        Self::finish_interpretation(progress);
    }

    fn prepare_interpretation(
        progress: &mut Option<
            InterpretationProgress<
                Self,
                ProxyOperationCustody<Source, Worker>,
                ItemSettlement<Self, ProxyInputReceipt<Worker>, ChildInputReason, Never>,
            >,
        >,
    ) {
        if !matches!(progress, Some(InterpretationProgress::Original(_))) {
            return;
        }
        match progress.take() {
            Some(InterpretationProgress::Original(Self {
                creation,
                control,
                operation,
                source,
            })) => {
                *progress = Some(InterpretationProgress::Interpreting(
                    ProxyOperationCustody {
                        creation,
                        operation,
                        control: Some(control),
                        reply: None,
                        source,
                    },
                ));
            }
            retained => *progress = retained,
        }
    }

    fn interpretation_input<'a>(
        custody: &'a mut ProxyOperationCustody<Source, Worker>,
    ) -> Option<(
        (CreationId, &'a mut Option<ProxyControl<Worker>>),
        &'a mut Option<
            ItemSettlement<
                ProxyControl<Worker>,
                EstablishedActor<StableProxy<Worker>>,
                ChildInputReason,
                Never,
            >,
        >,
    )>
    where
        Self: 'a,
    {
        let ProxyOperationCustody {
            creation,
            control,
            reply,
            ..
        } = custody;
        if control.is_some() && reply.is_none() {
            Some(((*creation, control), reply))
        } else {
            None
        }
    }

    fn finish_interpretation(
        progress: &mut Option<
            InterpretationProgress<
                Self,
                ProxyOperationCustody<Source, Worker>,
                ItemSettlement<Self, ProxyInputReceipt<Worker>, ChildInputReason, Never>,
            >,
        >,
    ) {
        if !matches!(
            progress,
            Some(InterpretationProgress::Interpreting(
                ProxyOperationCustody {
                    control: None,
                    reply: Some(_),
                    ..
                }
            ))
        ) {
            return;
        }
        match progress.take() {
            Some(InterpretationProgress::Interpreting(ProxyOperationCustody {
                creation,
                operation,
                control: None,
                reply: Some(reply),
                source,
            })) => {
                let received = match reply {
                    ItemSettlement::Accepted(proxy) => {
                        ItemSettlement::Accepted(ProxyInputReceipt {
                            creation,
                            proxy,
                            operation,
                        })
                    }
                    ItemSettlement::Rejected {
                        item: control,
                        reason,
                    } => ItemSettlement::Rejected {
                        item: Self {
                            creation,
                            control,
                            operation,
                            source,
                        },
                        reason,
                    },
                    ItemSettlement::Corrupt {
                        item: control,
                        fault,
                    } => ItemSettlement::Corrupt {
                        item: Self {
                            creation,
                            control,
                            operation,
                            source,
                        },
                        fault,
                    },
                    ItemSettlement::Blocked { prerequisite, .. } => match prerequisite {},
                };
                let interpretation = match received {
                    received @ ItemSettlement::Corrupt { .. } => Interpretation::Corrupt(received),
                    received => Interpretation::Complete(received),
                };
                *progress = Some(InterpretationProgress::Completed(interpretation));
            }
            retained => *progress = retained,
        }
    }
}

/// Exact receipt for one accepted stable-proxy input.
#[must_use = "accepted proxy input must return to its owning aggregate"]
pub struct ProxyInputReceipt<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    creation: CreationId,
    proxy: EstablishedActor<StableProxy<Worker>>,
    operation: ProxyOperationId,
}

impl<Worker> ProxyInputReceipt<Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    pub(crate) const fn creation(&self) -> CreationId {
        self.creation
    }

    /// Construct an exact receipt for internal catalogue tests.
    #[cfg(test)]
    #[must_use]
    pub(in crate::templates) const fn new(
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker>>,
        operation: ProxyOperationId,
    ) -> Self {
        Self {
            creation,
            proxy,
            operation,
        }
    }

    pub(crate) fn into_parts(
        self,
    ) -> (
        CreationId,
        EstablishedActor<StableProxy<Worker>>,
        ProxyOperationId,
    ) {
        (self.creation, self.proxy, self.operation)
    }
}

impl<Source, Worker> ActionItem for ProxyOperation<Source, Worker>
where
    Worker: Behavior + Send,
    BehaviorAddr<Worker>: EndpointAddress,
    <BehaviorAddr<Worker> as Address>::Nonce: Send,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    EstablishedActor<StableProxy<Worker>>: Send,
{
    type Custody = ProxyOperationCustody<Source, Worker>;
    type Input<'a>
        = (CreationId, &'a mut Option<ProxyControl<Worker>>)
    where
        Self: 'a;
    type Reply = ItemSettlement<
        ProxyControl<Worker>,
        EstablishedActor<StableProxy<Worker>>,
        ChildInputReason,
        Never,
    >;

    fn prepare_interpretation(
        progress: &mut Option<
            InterpretationProgress<
                Self,
                Self::Custody,
                ItemSettlement<Self, Self::Accepted, Self::Rejection, Self::Prerequisite>,
            >,
        >,
    ) {
        Self::prepare_interpretation(progress)
    }
    fn interpretation_input<'a>(
        custody: &'a mut Self::Custody,
    ) -> Option<(Self::Input<'a>, &'a mut Option<Self::Reply>)>
    where
        Self: 'a,
    {
        Self::interpretation_input(custody)
    }
    fn finish_interpretation(
        progress: &mut Option<
            InterpretationProgress<
                Self,
                Self::Custody,
                ItemSettlement<Self, Self::Accepted, Self::Rejection, Self::Prerequisite>,
            >,
        >,
    ) {
        Self::finish_interpretation(progress)
    }

    type Accepted = ProxyInputReceipt<Worker>;
    type Rejection = ChildInputReason;
    type Prerequisite = Never;
}

impl<Source, Worker> SourceAction for ProxyOperation<Source, Worker>
where
    Worker: Behavior + Send,
    BehaviorAddr<Worker>: EndpointAddress,
    <BehaviorAddr<Worker> as Address>::Nonce: Send,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    EstablishedActor<StableProxy<Worker>>: Send,
{
    type Source = Source;
    type LogicalProtocols = behavior::NoBirthProtocols;
}

#[cfg(test)]
mod tests {
    use core::future::Future;
    use core::pin::pin;
    use core::sync::atomic::AtomicU64;
    use core::task::{Context, Poll, Waker};
    use std::collections::VecDeque;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::rc::Rc;
    use std::sync::{Arc, Mutex, mpsc};

    use behavior::{
        Actions, ActiveTurn, Address, BehaviorActed, BehaviorBase, ChildInputIngress,
        ClassifySettlement, CreationSequence, EstablishedDelivery, EstablishedRecipient,
        EventLayer, ExactDeliveryReason, Here, InterpretItem, InterpretSends, Interpretation,
        InterpreterFault, InterpreterRequests, MessageProtocol, NoBirths, NoSends, Protocol,
        SendLayer, SettledItem, SettlementStatus, User,
    };

    use super::super::{ProxyCommand, ProxyEvent, ProxyPhase};
    use super::*;
    use crate::templates::pool::FlowId;
    use crate::templates::pool::assignment::{
        AcceptedJobSequence, AssignWorker, AssignedJob, Assignment, AssignmentSequence,
        CorrelationMatch, CustomerJob,
    };
    use crate::worker::WorkerAttempt;

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct RuntimeAddr(u64);

    impl Address for RuntimeAddr {
        type Nonce = u64;
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct Endpoint(u64);

    struct Installed<B: Behavior> {
        endpoint: Endpoint,
        control: mpsc::Sender<B::Event>,
        inbox: Arc<Mutex<mpsc::Receiver<B::Event>>>,
    }

    impl<B: Behavior> Clone for Installed<B> {
        fn clone(&self) -> Self {
            Self {
                endpoint: self.endpoint,
                control: self.control.clone(),
                inbox: Arc::clone(&self.inbox),
            }
        }
    }

    impl<B: Behavior> Installed<B> {
        fn new(endpoint: Endpoint) -> Self {
            let (control, inbox) = mpsc::channel();
            Self {
                endpoint,
                control,
                inbox: Arc::new(Mutex::new(inbox)),
            }
        }
    }

    impl EndpointAddress for RuntimeAddr {
        type Established<P>
            = Endpoint
        where
            P: Protocol<Addr = Self>;

        type Installed<B>
            = Installed<B>
        where
            B: Behavior<Protocol: Protocol<Addr = Self>>;

        fn recipient<B>(installed: &Self::Installed<B>) -> Endpoint
        where
            B: Behavior<Protocol: Protocol<Addr = Self>>,
        {
            installed.endpoint
        }

        fn address<P>(endpoint: &Endpoint) -> Self
        where
            P: Protocol<Addr = Self>,
        {
            RuntimeAddr(endpoint.0)
        }
    }

    #[derive(Debug, Eq, PartialEq)]
    struct Worker(u8);

    impl Protocol for Worker {
        type Addr = RuntimeAddr;
        type Msg = Never;
    }

    impl BehaviorBase for Worker {
        type Base = Self;

        fn base(&self) -> &Self::Base {
            self
        }
    }

    impl Behavior for Worker {
        type Protocol = Self;
        type Event = User<RuntimeAddr, Never>;
        type Sends = NoSends;
        type Ph = Never;
        type Error = Never;
        type Birth = NoBirths;

        fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
            match event.message {}
        }
    }

    #[derive(Debug, Eq, PartialEq)]
    struct HeapWorker(Box<str>);

    impl Protocol for HeapWorker {
        type Addr = RuntimeAddr;
        type Msg = Never;
    }

    impl Behavior for HeapWorker {
        type Protocol = Self;
        type Event = User<RuntimeAddr, Never>;
        type Sends = NoSends;
        type Ph = Never;
        type Error = Never;
        type Birth = NoBirths;

        fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
            match event.message {}
        }
    }

    struct Owner;

    fn creation(id: u64) -> CreationId {
        let mut sequence = behavior::CreationSequence::new();
        (0..id)
            .map(|_| sequence.issue())
            .last()
            .flatten()
            .unwrap_or_else(|| panic!("test creation ID is issued"))
    }

    enum ControlAdmission {
        Accept(EstablishedActor<StableProxy<Worker>>),
        Reject,
        Interrupt,
    }

    enum AssignmentAdmission {
        Accept,
        Reject,
    }

    #[derive(Debug, Eq, PartialEq)]
    enum CapabilityAttempt {
        Proxy(CreationId, u8),
        Assignment(usize),
    }

    struct ProxyControlHost {
        admissions: VecDeque<ControlAdmission>,
        observed: Vec<(u64, u8)>,
        assignment_admissions: VecDeque<AssignmentAdmission>,
        attempts: Vec<CapabilityAttempt>,
    }

    impl ProxyControlHost {
        fn admit(
            &mut self,
            creation: CreationId,
            control: ProxyControl<Worker>,
        ) -> ItemSettlement<
            ProxyControl<Worker>,
            EstablishedActor<StableProxy<Worker>>,
            ChildInputReason,
            Never,
        > {
            let worker = match &control.command {
                ProxyCommand::Start(submission, _) | ProxyCommand::Replace(submission) => {
                    submission.worker.0
                }
                ProxyCommand::Shutdown => panic!("this witness issues worker starts only"),
            };
            self.observed.push((creation.get(), worker));
            self.attempts
                .push(CapabilityAttempt::Proxy(creation, worker));
            match self
                .admissions
                .pop_front()
                .expect("one lower admission per proxy control")
            {
                ControlAdmission::Accept(proxy) => ItemSettlement::Accepted(proxy),
                ControlAdmission::Interrupt => {
                    panic!("application proxy control conversion interrupted")
                }
                ControlAdmission::Reject => ItemSettlement::Rejected {
                    item: control,
                    reason: ChildInputReason::ClosedControlLane,
                },
            }
        }
    }

    impl ProxyControlAdmission<Worker> for ProxyControlHost {
        fn admit_proxy_control(
            &mut self,
            creation: CreationId,
            control: ProxyControl<Worker>,
        ) -> ItemSettlement<
            ProxyControl<Worker>,
            EstablishedActor<StableProxy<Worker>>,
            ChildInputReason,
            Never,
        > {
            self.admit(creation, control)
        }
    }

    enum ObservedControl {
        Start(usize),
        Replace(usize),
        Shutdown,
    }

    struct RejectingProxyControlHost {
        reason: ChildInputReason,
        observed: Vec<(CreationId, ObservedControl)>,
    }

    impl ProxyControlAdmission<HeapWorker> for RejectingProxyControlHost {
        fn admit_proxy_control(
            &mut self,
            creation: CreationId,
            control: ProxyControl<HeapWorker>,
        ) -> ItemSettlement<
            ProxyControl<HeapWorker>,
            EstablishedActor<StableProxy<HeapWorker>>,
            ChildInputReason,
            Never,
        > {
            let observed = match &control.command {
                ProxyCommand::Start(submission, _) => {
                    ObservedControl::Start(submission.worker.0.as_ptr() as usize)
                }
                ProxyCommand::Replace(submission) => {
                    ObservedControl::Replace(submission.worker.0.as_ptr() as usize)
                }
                ProxyCommand::Shutdown => ObservedControl::Shutdown,
            };
            self.observed.push((creation, observed));
            ItemSettlement::Rejected {
                item: control,
                reason: self.reason,
            }
        }
    }

    #[test]
    fn proxy_operation_provenance_refuses_zero_and_exhaustion() {
        let counter = AtomicU64::new(u64::MAX - 1);
        let issued = ProxyOperationProvenance::issue_from(&counter);
        assert_eq!(issued.0.get(), u64::MAX - 1);

        let exhausted = catch_unwind(|| ProxyOperationProvenance::issue_from(&counter));
        assert!(exhausted.is_err());

        let zero_counter = AtomicU64::new(0);
        let zero = catch_unwind(|| ProxyOperationProvenance::issue_from(&zero_counter));
        assert!(zero.is_err());
    }

    #[test]
    fn pending_proxy_input_predicates_and_interpretation_input_guard_settled_custody() {
        let now = Instant::now();

        // 1. Dispatched -> Rejected: `rejected()` is true, `failed()` is true.
        let c1 = creation(51);
        let (w1, op1) = ProxyOperation::<Here, _>::initial(c1, WorkerSubmission::new(Worker(1)));
        let mut pending_rejected = PendingProxyInput::<Worker>::new(w1);
        assert!(!pending_rejected.rejected());
        assert!(pending_rejected.awaits_settlement());
        assert!(pending_rejected.awaits_return());
        assert!(!pending_rejected.failed());
        assert!(pending_rejected.take_readiness().is_none());

        let rejected_settlement = SettledItem::Attempted(ItemSettlement::Rejected {
            item: op1,
            reason: ChildInputReason::ClosedControlLane,
        });
        let admitted_rej = pending_rejected
            .admit(rejected_settlement)
            .unwrap_or_else(|_| panic!("exact rejection admitted"));
        assert!(admitted_rej.is_none());
        assert!(pending_rejected.rejected());
        assert!(!pending_rejected.awaits_settlement());
        assert!(!pending_rejected.awaits_return());
        assert!(pending_rejected.failed());
        let late_report = pending_rejected.retain_report(
            ProxyOutcome::Initial {
                outcome: InitialWorkerOutcome::Overlap {
                    worker: Worker(9),
                    phase: ProxyPhase::Ready,
                },
            },
            now,
        );
        assert!(late_report.is_err());

        // 2. Dispatched -> Accepted -> Non-Ready Initial Report: `failed()` is true, `ready_report()` is false.
        let c2 = creation(52);
        let (w2, op2) = ProxyOperation::<Here, _>::initial(c2, WorkerSubmission::new(Worker(2)));
        let mut pending_failed = PendingProxyInput::<Worker>::new(w2);
        let proxy2 = EstablishedActor::<StableProxy<Worker>>::issued(Installed::new(Endpoint(62)));
        let mut host2 = ProxyControlHost {
            admissions: VecDeque::from([ControlAdmission::Accept(proxy2)]),
            observed: Vec::new(),
            assignment_admissions: VecDeque::new(),
            attempts: Vec::new(),
        };
        let mut prog2 = Some(InterpretationProgress::Original(op2));
        ProxyOperation::settle(&mut prog2, &mut host2);
        let Some(InterpretationProgress::Completed(comp2)) = prog2 else {
            panic!("op2 completes");
        };
        let admitted_acc2 = pending_failed
            .admit(SettledItem::Attempted(comp2.into_settlement()))
            .unwrap_or_else(|_| panic!("op2 accepted"));
        assert!(admitted_acc2.is_some());
        assert!(!pending_failed.rejected());
        assert!(!pending_failed.failed());
        assert!(pending_failed.awaits_return());

        let retained_fail = pending_failed.retain_report(
            ProxyOutcome::Initial {
                outcome: InitialWorkerOutcome::Overlap {
                    worker: Worker(2),
                    phase: ProxyPhase::Ready,
                },
            },
            now,
        );
        assert!(retained_fail.is_ok());
        assert!(pending_failed.failed());
        assert!(!pending_failed.awaits_return());
        assert!(pending_failed.take_readiness().is_none());

        // 3. Dispatched -> Accepted -> Ready Initial Report: `failed()` is false, `take_readiness()` returns attempt.
        let c3 = creation(53);
        let (w3, op3) = ProxyOperation::<Here, _>::initial(c3, WorkerSubmission::new(Worker(3)));
        let mut pending_ready = PendingProxyInput::<Worker>::new(w3);
        let proxy3 = EstablishedActor::<StableProxy<Worker>>::issued(Installed::new(Endpoint(63)));
        let mut host3 = ProxyControlHost {
            admissions: VecDeque::from([ControlAdmission::Accept(proxy3)]),
            observed: Vec::new(),
            assignment_admissions: VecDeque::new(),
            attempts: Vec::new(),
        };
        let mut prog3 = Some(InterpretationProgress::Original(op3));
        ProxyOperation::settle(&mut prog3, &mut host3);
        let Some(InterpretationProgress::Completed(comp3)) = prog3 else {
            panic!("op3 completes");
        };
        let _acc3 = pending_ready
            .admit(SettledItem::Attempted(comp3.into_settlement()))
            .unwrap_or_else(|_| panic!("op3 accepted"));
        let attempt3 = WorkerAttempt::issued(creation(54));
        let retained_ready = pending_ready.retain_report(
            ProxyOutcome::Initial {
                outcome: InitialWorkerOutcome::Resolved {
                    result: WorkerStartResult::Ready {
                        attempt: attempt3.clone(),
                    },
                },
            },
            now,
        );
        assert!(retained_ready.is_ok());
        assert!(!pending_ready.failed());
        let readiness = pending_ready.take_readiness();
        assert_eq!(readiness, Some((attempt3, None)));

        // 4. `ProxyOperation::interpretation_input` requires BOTH `control.is_some()` AND `reply.is_none()`.
        let c4 = creation(55);
        let (_w4, op4) = ProxyOperation::<Owner, _>::initial(c4, WorkerSubmission::new(Worker(4)));
        let mut prog4 = Some(InterpretationProgress::Original(op4));
        <ProxyOperation<Owner, Worker> as ActionItem>::prepare_interpretation(&mut prog4);
        let Some(InterpretationProgress::Interpreting(custody4)) = prog4.as_mut() else {
            panic!("op4 interpreting");
        };
        let proxy4 = EstablishedActor::<StableProxy<Worker>>::issued(Installed::new(Endpoint(64)));
        {
            let Some(((_cid, control_slot), reply_slot)) =
                <ProxyOperation<Owner, Worker> as ActionItem>::interpretation_input(custody4)
            else {
                panic!("initial interpretation_input returns Some");
            };
            assert!(control_slot.is_some());
            *reply_slot = Some(ItemSettlement::Accepted(proxy4));
        }
        let second_offer =
            <ProxyOperation<Owner, Worker> as ActionItem>::interpretation_input(custody4);
        assert!(second_offer.is_none());
    }

    #[test]
    fn exact_proxy_control_settlement_keeps_operation_evidence_private() {
        let first_creation = creation(21);
        let second_creation = creation(22);
        let (first_witness, first) =
            ProxyOperation::<Owner, _>::initial(first_creation, WorkerSubmission::new(Worker(7)));
        let (second_witness, second) = ProxyOperation::<Owner, _>::replacement(
            second_creation,
            WorkerSubmission::new(Worker(8)),
        );
        let proxy = EstablishedActor::<StableProxy<Worker>>::issued(Installed::new(Endpoint(31)));
        let expected_proxy = proxy.recipient();
        let mut host = ProxyControlHost {
            admissions: VecDeque::from([ControlAdmission::Accept(proxy), ControlAdmission::Reject]),
            observed: Vec::new(),
            assignment_admissions: VecDeque::new(),
            attempts: Vec::new(),
        };

        let ItemSettlement::Accepted(accepted) = ({
            let mut progress = Some(InterpretationProgress::Original(second));
            ProxyOperation::settle(&mut progress, &mut host);
            let Some(InterpretationProgress::Completed(settlement)) = progress else {
                panic!("the exact host returns its complete original settlement");
            };
            settlement.into_settlement()
        }) else {
            panic!("the second control reaches the exact proxy");
        };
        let accepted = second_witness
            .admit_receipt(accepted)
            .unwrap_or_else(|_| panic!("the accepted receipt retains the second operation ID"));
        let (accepted_creation, accepted_proxy, accepted_operation) = accepted.into_parts();
        assert_eq!(accepted_creation, second_creation);
        assert_eq!(accepted_proxy.recipient(), expected_proxy);
        drop(accepted_operation);

        let ItemSettlement::Rejected {
            item: returned,
            reason,
        } = ({
            let mut progress = Some(InterpretationProgress::Original(first));
            ProxyOperation::settle(&mut progress, &mut host);
            let Some(InterpretationProgress::Completed(settlement)) = progress else {
                panic!("the exact host returns its complete original settlement");
            };
            settlement.into_settlement()
        })
        else {
            panic!("the first control returns its actual rejected request");
        };
        let (returned, reason) = first_witness
            .admit_rejection(returned, reason)
            .unwrap_or_else(|_| panic!("the rejected request retains the first operation ID"));
        let (returned_creation, control, returned_operation) = returned.into_parts();
        assert_eq!(returned_creation, first_creation);
        assert_eq!(reason, ChildInputReason::ClosedControlLane);
        match control.command {
            ProxyCommand::Start(submission, _) => assert_eq!(submission.worker, Worker(7)),
            ProxyCommand::Replace(_) | ProxyCommand::Shutdown => {
                panic!("rejection returns the original start control")
            }
        }
        drop(returned_operation);
        assert_eq!(host.observed, [(22, 8), (21, 7)]);
        assert!(host.admissions.is_empty());
    }

    #[test]
    fn rejected_proxy_control_returns_move_only_worker_and_shutdown_authority() {
        let initial_worker = HeapWorker(Box::from("startup custody"));
        let expected_initial = initial_worker.0.as_ptr();
        let first_creation = creation(23);
        let (first_witness, first) = ProxyOperation::<Owner, _>::initial(
            first_creation,
            WorkerSubmission::new(initial_worker),
        );
        let second_creation = creation(24);
        let (second_witness, second) =
            ProxyOperation::<Owner, HeapWorker>::shutdown(second_creation);
        let replacement_worker = HeapWorker(Box::from("replacement custody"));
        let expected_replacement = replacement_worker.0.as_ptr();
        let third_creation = creation(25);
        let (third_witness, third) = ProxyOperation::<Owner, _>::replacement(
            third_creation,
            WorkerSubmission::new(replacement_worker),
        );
        let mut host = RejectingProxyControlHost {
            reason: ChildInputReason::ClosedControlLane,
            observed: Vec::new(),
        };

        let ItemSettlement::Rejected {
            item: returned,
            reason,
        } = ({
            let mut progress = Some(InterpretationProgress::Original(first));
            ProxyOperation::settle(&mut progress, &mut host);
            let Some(InterpretationProgress::Completed(settlement)) = progress else {
                panic!("the exact host returns its complete original settlement");
            };
            settlement.into_settlement()
        })
        else {
            panic!("closed private control returns the complete start request");
        };
        let (returned, reason) = first_witness
            .admit_rejection(returned, reason)
            .unwrap_or_else(|_| panic!("the first operation ID remains paired"));
        assert_eq!(reason, ChildInputReason::ClosedControlLane);
        let (creation, control, operation) = returned.into_parts();
        assert_eq!(creation, first_creation);
        match control.command {
            ProxyCommand::Start(submission, _) => {
                assert_eq!(submission.worker.0.as_ptr(), expected_initial);
                assert_eq!(&*submission.worker.0, "startup custody");
            }
            ProxyCommand::Replace(_) | ProxyCommand::Shutdown => {
                panic!("the rejected start remains a start")
            }
        }
        drop(operation);

        host.reason = ChildInputReason::MissingBinding;
        let ItemSettlement::Rejected {
            item: returned,
            reason,
        } = ({
            let mut progress = Some(InterpretationProgress::Original(second));
            ProxyOperation::settle(&mut progress, &mut host);
            let Some(InterpretationProgress::Completed(settlement)) = progress else {
                panic!("the exact host returns its complete original settlement");
            };
            settlement.into_settlement()
        })
        else {
            panic!("missing binding returns the complete shutdown request");
        };
        let (returned, reason) = second_witness
            .admit_rejection(returned, reason)
            .unwrap_or_else(|_| panic!("the shutdown operation ID remains paired"));
        assert_eq!(reason, ChildInputReason::MissingBinding);
        let (creation, control, operation) = returned.into_parts();
        assert_eq!(creation, second_creation);
        assert!(matches!(control.command, ProxyCommand::Shutdown));
        drop(operation);

        host.reason = ChildInputReason::ClosedControlLane;
        let ItemSettlement::Rejected {
            item: returned,
            reason,
        } = ({
            let mut progress = Some(InterpretationProgress::Original(third));
            ProxyOperation::settle(&mut progress, &mut host);
            let Some(InterpretationProgress::Completed(settlement)) = progress else {
                panic!("the exact host returns its complete original settlement");
            };
            settlement.into_settlement()
        })
        else {
            panic!("closed private control returns the complete replacement request");
        };
        let (returned, reason) = third_witness
            .admit_rejection(returned, reason)
            .unwrap_or_else(|_| panic!("the replacement operation ID remains paired"));
        assert_eq!(reason, ChildInputReason::ClosedControlLane);
        let (creation, control, operation) = returned.into_parts();
        assert_eq!(creation, third_creation);
        match control.command {
            ProxyCommand::Replace(submission) => {
                assert_eq!(submission.worker.0.as_ptr(), expected_replacement);
                assert_eq!(&*submission.worker.0, "replacement custody");
            }
            ProxyCommand::Start(..) | ProxyCommand::Shutdown => {
                panic!("the rejected replacement remains a replacement")
            }
        }
        drop(operation);

        assert_eq!(host.observed.len(), 3);
        assert_eq!(host.observed[0].0, first_creation);
        assert!(matches!(
            host.observed[0].1,
            ObservedControl::Start(pointer) if pointer == expected_initial as usize
        ));
        assert_eq!(host.observed[1].0, second_creation);
        assert!(matches!(host.observed[1].1, ObservedControl::Shutdown));
        assert_eq!(host.observed[2].0, third_creation);
        assert!(matches!(
            host.observed[2].1,
            ObservedControl::Replace(pointer) if pointer == expected_replacement as usize
        ));
    }

    #[test]
    fn accepted_input_returns_the_exact_proxy_and_operation_id() {
        let (witness, operation) =
            ProxyOperation::<Owner, _>::initial(creation(3), WorkerSubmission::new(Worker(7)));
        let (creation, control, operation) = operation.into_parts();
        match control.command {
            ProxyCommand::Start(submission, _) => assert_eq!(submission.worker, Worker(7)),
            ProxyCommand::Replace(_) | ProxyCommand::Shutdown => {
                panic!("initial operation retains initial control")
            }
        }
        let proxy = EstablishedActor::<StableProxy<Worker>>::issued(Installed::new(Endpoint(11)));
        let expected_proxy = proxy.recipient();
        let accepted = ProxyInputReceipt::new(creation, proxy, operation);
        let result: ProxyInputResult<Owner, Worker> =
            SettledItem::Attempted(ItemSettlement::Accepted(accepted));
        let result = witness
            .admit(result)
            .unwrap_or_else(|_| panic!("the exact witness admits its operation settlement"));

        match result {
            SettledItem::Attempted(ItemSettlement::Accepted(accepted)) => {
                let (creation, proxy, operation) = accepted.into_parts();
                assert_eq!(creation.get(), 3);
                assert_eq!(proxy.recipient(), expected_proxy);
                assert_eq!(proxy.clone().recipient(), expected_proxy);
                drop(operation);
            }
            SettledItem::Attempted(
                ItemSettlement::Rejected { .. }
                | ItemSettlement::Blocked { .. }
                | ItemSettlement::Corrupt { .. },
            )
            | SettledItem::Unattempted(_) => panic!("acceptance stays accepted"),
        }
    }

    #[test]
    fn another_reservation_cannot_satisfy_the_operation_witness() {
        let (search_witness, search) =
            ProxyOperation::<Owner, _>::initial(creation(4), WorkerSubmission::new(Worker(8)));
        let (index_witness, index) =
            ProxyOperation::<Owner, _>::initial(creation(5), WorkerSubmission::new(Worker(9)));
        let index = SettledItem::Unattempted(index);
        let (search_witness, index) = match search_witness.admit(index) {
            Ok(_) => panic!("a foreign operation cannot satisfy this witness"),
            Err(returned) => returned,
        };
        let search = search_witness
            .admit(SettledItem::Unattempted(search))
            .unwrap_or_else(|_| panic!("the search witness admits its exact operation"));
        let index = index_witness
            .admit(index)
            .unwrap_or_else(|_| panic!("the index witness admits its exact operation"));
        match (search, index) {
            (SettledItem::Unattempted(search), SettledItem::Unattempted(index)) => {
                assert_eq!(search.creation().get(), 4);
                assert_eq!(index.creation().get(), 5);
            }
            _ => panic!("admission preserves both settlement alternatives"),
        }
    }

    #[test]
    fn shutdown_operation_carries_only_the_owner_shutdown_command() {
        let (witness, operation) = ProxyOperation::<Owner, Worker>::shutdown(creation(6));
        let operation = witness
            .admit(SettledItem::Unattempted(operation))
            .unwrap_or_else(|_| panic!("the shutdown witness admits its exact operation"));
        let operation = match operation {
            SettledItem::Unattempted(operation) => operation,
            _ => panic!("admission preserves the settlement alternative"),
        };
        let (creation, control, operation) = operation.into_parts();

        assert_eq!(creation.get(), 6);
        drop(operation);
        match control.command {
            ProxyCommand::Shutdown => {}
            ProxyCommand::Start(..) | ProxyCommand::Replace(_) => {
                panic!("proxy retirement cannot start or replace a worker")
            }
        }
    }

    #[test]
    fn rejection_corruption_and_no_attempt_retain_the_complete_operation() {
        let (rejected_witness, rejected) =
            ProxyOperation::<Owner, _>::replacement(creation(6), WorkerSubmission::new(Worker(10)));
        let rejected: ProxyInputResult<Owner, Worker> =
            SettledItem::Attempted(ItemSettlement::Rejected {
                item: rejected,
                reason: ChildInputReason::ClosedControlLane,
            });
        let rejected = rejected_witness
            .admit(rejected)
            .unwrap_or_else(|_| panic!("the rejection returns to its exact witness"));
        match rejected {
            SettledItem::Attempted(ItemSettlement::Rejected {
                item: operation,
                reason,
            }) => {
                let (_, control, _) = operation.into_parts();
                assert_eq!(reason, ChildInputReason::ClosedControlLane);
                match control.command {
                    ProxyCommand::Replace(submission) => {
                        assert_eq!(submission.worker, Worker(10));
                    }
                    ProxyCommand::Start(..) | ProxyCommand::Shutdown => {
                        panic!("replacement rejection retains replacement control")
                    }
                }
            }
            SettledItem::Attempted(
                ItemSettlement::Accepted(_)
                | ItemSettlement::Blocked { .. }
                | ItemSettlement::Corrupt { .. },
            )
            | SettledItem::Unattempted(_) => panic!("rejection stays rejected"),
        }

        let (corrupt_witness, corrupt) =
            ProxyOperation::<Owner, _>::initial(creation(7), WorkerSubmission::new(Worker(11)));
        let corrupt: ProxyInputResult<Owner, Worker> =
            SettledItem::Attempted(ItemSettlement::Corrupt {
                item: corrupt,
                fault: InterpreterFault::CorruptTraversal,
            });
        let corrupt = corrupt_witness
            .admit(corrupt)
            .unwrap_or_else(|_| panic!("the corrupt result returns to its exact witness"));
        assert_eq!(corrupt.settlement_status(), SettlementStatus::Corrupt);
        match corrupt {
            SettledItem::Attempted(ItemSettlement::Corrupt {
                item: operation,
                fault,
            }) => {
                let (_, _, _) = operation.into_parts();
                assert_eq!(fault, InterpreterFault::CorruptTraversal);
            }
            SettledItem::Attempted(
                ItemSettlement::Accepted(_)
                | ItemSettlement::Rejected { .. }
                | ItemSettlement::Blocked { .. },
            )
            | SettledItem::Unattempted(_) => panic!("corruption stays corrupt"),
        }

        let (untouched_witness, untouched) =
            ProxyOperation::<Owner, _>::initial(creation(8), WorkerSubmission::new(Worker(12)));
        let untouched: ProxyInputResult<Owner, Worker> = SettledItem::Unattempted(untouched);
        let untouched = untouched_witness
            .admit(untouched)
            .unwrap_or_else(|_| panic!("the unattempted input returns to its exact witness"));
        assert_eq!(untouched.settlement_status(), SettlementStatus::Corrupt);
        match untouched {
            SettledItem::Unattempted(operation) => {
                let (_, _, _) = operation.into_parts();
            }
            SettledItem::Attempted(_) => panic!("unattempted stays unattempted"),
        }
    }

    impl<Path>
        InterpretItem<
            EstablishedDelivery<MessageProtocol<RuntimeAddr, Assignment<Box<str>>>>,
            (),
            Path,
        > for ProxyControlHost
    {
        fn interpret_item<'a>(
            &'a mut self,
            input: &'a mut Option<
                EstablishedDelivery<MessageProtocol<RuntimeAddr, Assignment<Box<str>>>>,
            >,
            received: &'a mut Option<<EstablishedDelivery<MessageProtocol<RuntimeAddr, Assignment<Box<str>>>> as ActionItem>::Reply>,
        ) -> impl Future<Output = ()> + Send + 'a
        where
            EstablishedDelivery<MessageProtocol<RuntimeAddr, Assignment<Box<str>>>>: 'a,
        {
            async move {
                if received.is_some() {
                    return;
                }
                let Some(delivery) = input.take() else {
                    return;
                };
                *received = Some({
                    self.attempts.push(CapabilityAttempt::Assignment(
                        delivery.message.payload().as_ptr() as usize,
                    ));
                    match self
                        .assignment_admissions
                        .pop_front()
                        .expect("one actual assignment admission")
                    {
                        AssignmentAdmission::Accept => ItemSettlement::Accepted(()),
                        AssignmentAdmission::Reject => ItemSettlement::Rejected {
                            item: delivery,
                            reason: ExactDeliveryReason::ClosedRecipient,
                        },
                    }
                });
            }
        }
    }

    impl<Path>
        InterpretItem<
            AssignWorker<MessageProtocol<RuntimeAddr, Assignment<Box<str>>>, Box<str>>,
            (),
            Path,
        > for ProxyControlHost
    {
        fn interpret_item<'a>(
            &'a mut self,
            input: &'a mut Option<
                EstablishedDelivery<MessageProtocol<RuntimeAddr, Assignment<Box<str>>>>,
            >,
            received: &'a mut Option<<EstablishedDelivery<MessageProtocol<RuntimeAddr, Assignment<Box<str>>>> as ActionItem>::Reply>,
        ) -> impl Future<Output = ()> + Send + 'a
        where
            AssignWorker<MessageProtocol<RuntimeAddr, Assignment<Box<str>>>, Box<str>>: 'a,
        {
            <Self as InterpretItem<
                EstablishedDelivery<MessageProtocol<RuntimeAddr, Assignment<Box<str>>>>,
                (),
                Path,
            >>::interpret_item(self, input, received)
        }
    }

    impl<Path> InterpretItem<ProxyOperation<Owner, Worker>, (), Path> for ProxyControlHost {
        fn interpret_item<'a>(
            &'a mut self,
            input: (CreationId, &'a mut Option<ProxyControl<Worker>>),
            received: &'a mut Option<
                ItemSettlement<
                    ProxyControl<Worker>,
                    EstablishedActor<StableProxy<Worker>>,
                    ChildInputReason,
                    Never,
                >,
            >,
        ) -> impl Future<Output = ()> + Send + 'a
        where
            ProxyOperation<Owner, Worker>: 'a,
        {
            async move {
                if received.is_some() {
                    return;
                }
                let (creation, input) = input;
                let Some(control) = input.take() else {
                    return;
                };
                *received = Some(self.admit_proxy_control(creation, control));
            }
        }
    }

    #[tokio::test]
    async fn unrelated_templates_proxy_then_assignment_complete_original_products() {
        let mut creations = CreationSequence::new();
        let proxy_creation = creations.issue().expect("original proxy creation");
        let worker_creation = creations.issue().expect("original worker attempt");
        let worker_attempt = WorkerAttempt::issued(worker_creation);
        let mut assignments = AssignmentSequence::new();
        let (correlation, assignment) = assignments
            .assign(&worker_attempt, Box::<str>::from("original assignment"))
            .expect("original assignment correlation");
        let original_payload = assignment.payload().as_ptr() as usize;
        let assignment_target = EstablishedRecipient::issued(Endpoint(41));
        let assignment_request = AssignWorker::<
            MessageProtocol<RuntimeAddr, Assignment<Box<str>>>,
            _,
        >::new(assignment_target.clone(), &correlation, assignment);
        let mut jobs = AcceptedJobSequence::new();
        let (job_id, admitted) = jobs.issue().expect("original customer admission");
        let assigned: AssignedJob<u8, u8, RuntimeAddr> = AssignedJob::new(
            CustomerJob {
                id: job_id,
                admitted,
                flow: FlowId::SHARED,
                expires_at: None,
                payload: (),
                customer: 9,
            },
            correlation,
        );
        let (proxy_witness, proxy_request) =
            ProxyOperation::<Owner, _>::initial(proxy_creation, WorkerSubmission::new(Worker(7)));
        let expected_provenance = proxy_witness.provenance;
        let proxy = EstablishedActor::<StableProxy<Worker>>::issued(Installed::new(Endpoint(31)));
        let original_proxy_recipient = proxy.recipient();

        let mut host = ProxyControlHost {
            admissions: VecDeque::from([ControlAdmission::Accept(proxy)]),
            observed: Vec::new(),
            assignment_admissions: VecDeque::from([AssignmentAdmission::Reject]),
            attempts: Vec::new(),
        };
        let product = SendLayer::new(
            InterpreterRequests::one(assignment_request),
            InterpreterRequests::one(proxy_request),
        );
        let interpretation = {
            let mut progress = Some(InterpretationProgress::Original(product));
            InterpretSends::<_, (), Here>::interpret(&mut progress, &mut host).await;
            let Some(InterpretationProgress::Completed(interpretation)) = progress else {
                panic!("both real templates must complete their exact product");
            };
            interpretation
        };
        let Interpretation::Complete(product) = interpretation else {
            panic!("both real templates complete");
        };
        let SendLayer { owned, inner } = product;
        let (mut assignment_rows, mut proxy_rows) = (owned, inner);

        let assignment_row = assignment_rows
            .pop()
            .expect("whole original assignment row");
        let proxy_row = proxy_rows.pop().expect("whole original proxy row");
        let SettledItem::Attempted(ItemSettlement::Rejected {
            item: returned,
            reason,
        }) = assignment_row
        else {
            panic!("actual original rejection");
        };
        let (target, assignment, receipt) = returned.into_parts();
        let receipt_match = assigned.compare_receipt(&receipt);
        let SettledItem::Attempted(ItemSettlement::Accepted(proxy_receipt)) = proxy_row else {
            panic!("actual proxy admission");
        };
        let proxy_receipt = proxy_witness
            .admit_receipt(proxy_receipt)
            .unwrap_or_else(|_| panic!("original proxy operation correlation"));
        let (returned_creation, returned_proxy, operation) = proxy_receipt.into_parts();
        assert_eq!(target, assignment_target);
        assert_eq!(assignment.payload().as_ptr() as usize, original_payload);
        assert_eq!(&**assignment.payload(), "original assignment");
        assert!(matches!(receipt_match, CorrelationMatch::Exact));
        assert_eq!(reason, ExactDeliveryReason::ClosedRecipient);
        assert_eq!(returned_creation, proxy_creation);
        assert_eq!(returned_proxy.recipient(), original_proxy_recipient);
        assert_eq!(operation.provenance, expected_provenance);
        assert!(assignment_rows.is_empty());
        assert!(proxy_rows.is_empty());
        assert_eq!(
            host.attempts,
            [
                CapabilityAttempt::Proxy(proxy_creation, 7),
                CapabilityAttempt::Assignment(original_payload)
            ]
        );
        assert_eq!(host.observed, [(proxy_creation.get(), 7)]);
        assert!(host.admissions.is_empty());
        assert!(host.assignment_admissions.is_empty());
    }

    #[test]
    fn unrelated_templates_assignment_then_proxy_lexical_receipt_custody_survives_lower_panic() {
        let mut creations = CreationSequence::new();
        let proxy_creation = creations.issue().expect("original proxy creation");
        let worker_creation = creations.issue().expect("original worker attempt");
        let worker_attempt = WorkerAttempt::issued(worker_creation);
        let mut assignments = AssignmentSequence::new();
        let (correlation, assignment) = assignments
            .assign(&worker_attempt, Box::<str>::from("original assignment"))
            .expect("original assignment correlation");
        let original_payload = assignment.payload().as_ptr() as usize;
        let assignment_target = EstablishedRecipient::issued(Endpoint(41));
        let assignment_request = AssignWorker::<
            MessageProtocol<RuntimeAddr, Assignment<Box<str>>>,
            _,
        >::new(assignment_target.clone(), &correlation, assignment);
        let mut jobs = AcceptedJobSequence::new();
        let (job_id, admitted) = jobs.issue().expect("original customer admission");
        let assigned: AssignedJob<u8, u8, RuntimeAddr> = AssignedJob::new(
            CustomerJob {
                id: job_id,
                admitted,
                flow: FlowId::SHARED,
                expires_at: None,
                payload: (),
                customer: 9,
            },
            correlation,
        );
        let (proxy_witness, proxy_request) =
            ProxyOperation::<Owner, _>::initial(proxy_creation, WorkerSubmission::new(Worker(7)));
        let proxy = EstablishedActor::<StableProxy<Worker>>::issued(Installed::new(Endpoint(31)));

        let mut host = ProxyControlHost {
            admissions: VecDeque::from([ControlAdmission::Interrupt]),
            observed: Vec::new(),
            assignment_admissions: VecDeque::from([AssignmentAdmission::Accept]),
            attempts: Vec::new(),
        };

        drop(proxy);
        let mut context = Context::from_waker(Waker::noop());
        let mut assignment_progress = Some(InterpretationProgress::Original(assignment_request));
        let settlement = {
            let mut normal = pin!(AssignWorker::<
                MessageProtocol<RuntimeAddr, Assignment<Box<str>>>,
                Box<str>,
            >::settle::<_, (), Here>(
                &mut assignment_progress, &mut host
            ));
            normal.as_mut().poll(&mut context)
        };
        let Poll::Ready(()) = settlement else {
            panic!("normal first assignment producer completes");
        };
        let Some(InterpretationProgress::Completed(Interpretation::Complete(
            ItemSettlement::Accepted(receipt),
        ))) = assignment_progress
        else {
            panic!("normal first assignment receipt");
        };
        let (returned_creation, control, operation) = proxy_request.into_parts();
        let interruption = catch_unwind(AssertUnwindSafe(|| {
            host.admit_proxy_control(returned_creation, control)
        }));
        let receipt_match = assigned.compare_receipt(&receipt);
        let original_operation = operation.provenance == proxy_witness.provenance;
        drop(operation);

        let ProxyControlHost {
            admissions,
            observed,
            assignment_admissions,
            attempts,
        } = host;
        let _ = assigned;
        let interruption_was_caught = interruption.is_err();
        drop(interruption);
        assert!(interruption_was_caught);
        assert!(matches!(receipt_match, CorrelationMatch::Exact));
        assert_eq!(returned_creation, proxy_creation);
        assert!(original_operation);

        assert_eq!(
            attempts,
            [
                CapabilityAttempt::Assignment(original_payload),
                CapabilityAttempt::Proxy(proxy_creation, 7)
            ]
        );
        assert_eq!(observed, [(proxy_creation.get(), 7)]);
        assert!(admissions.is_empty());
        assert!(assignment_admissions.is_empty());
    }

    struct ColdWorker(Rc<Vec<u64>>);

    impl Protocol for ColdWorker {
        type Addr = RuntimeAddr;
        type Msg = Never;
    }
    impl Behavior for ColdWorker {
        type Protocol = Self;
        type Event = User<RuntimeAddr, Never>;
        type Sends = NoSends;
        type Ph = Never;
        type Error = Never;
        type Birth = NoBirths;
        fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
            match event.message {}
        }
    }

    struct ColdControlRejection;
    impl ProxyControlAdmission<ColdWorker> for ColdControlRejection {
        fn admit_proxy_control(
            &mut self,
            _: CreationId,
            control: ProxyControl<ColdWorker>,
        ) -> ItemSettlement<
            ProxyControl<ColdWorker>,
            EstablishedActor<StableProxy<ColdWorker>>,
            ChildInputReason,
            Never,
        > {
            ItemSettlement::Rejected {
                item: control,
                reason: ChildInputReason::ClosedControlLane,
            }
        }
    }

    #[test]
    fn synchronous_proxy_admission_preserves_cold_non_send_worker_state() {
        let mut creations = CreationSequence::new();
        let creation = creations.issue().expect("cold original creation is issued");
        let state = Rc::new(vec![31, 37]);
        let original = Rc::as_ptr(&state);
        let (witness, operation) =
            ProxyOperation::<Owner, _>::initial(creation, WorkerSubmission::new(ColdWorker(state)));
        let mut progress = Some(InterpretationProgress::Original(operation));
        ProxyOperation::settle(&mut progress, &mut ColdControlRejection);
        let Some(InterpretationProgress::Completed(Interpretation::Complete(
            ItemSettlement::Rejected { item, reason },
        ))) = progress
        else {
            panic!("cold control rejection must return the whole original operation");
        };
        let (item, reason) = witness
            .admit_rejection(item, reason)
            .unwrap_or_else(|_| panic!("the same operation authority remains paired"));
        let (returned_creation, control, authority) = item.into_parts();
        let ProxyCommand::Start(submission, _) = control.command else {
            panic!("the original cold input is a start control");
        };
        assert_eq!(returned_creation, creation);
        assert_eq!(reason, ChildInputReason::ClosedControlLane);
        assert_eq!(Rc::as_ptr(&submission.worker.0), original);
        assert_eq!(submission.worker.0.as_slice(), &[31, 37]);
        drop(authority);
    }

    struct MailWorker {
        message: Box<str>,
    }

    impl Protocol for MailWorker {
        type Addr = RuntimeAddr;
        type Msg = Box<str>;
    }

    impl Behavior for MailWorker {
        type Protocol = Self;
        type Event = User<RuntimeAddr, Box<str>>;
        type Sends = NoSends;
        type Ph = Never;
        type Error = Never;
        type Birth = NoBirths;

        fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
            self.message = event.message;
            Ok(Actions::cont())
        }
    }

    type ActivatedMailProxy = StableProxy<MailWorker>;
    type MailOwnerControl = ProxyControl<MailWorker>;
    type MailProxyEvent = ProxyEvent<MailWorker>;
    type MailWithOuterNotice = EventLayer<Box<str>, EventLayer<u64, MailProxyEvent>>;
    type MailWithInnerNotice = EventLayer<u64, EventLayer<Box<str>, MailProxyEvent>>;

    fn parent_input_round_trip<Event>()
    where
        Event: ChildInputIngress<ActivatedMailProxy, MailOwnerControl>,
    {
        let message = Box::<str>::from("original worker");
        let message_allocation = message.as_ptr();
        let input = ProxyControl::start(MailWorker { message });
        let event = Event::child_input(input);
        let Ok(returned) = Event::recover_child_input(event) else {
            panic!("the parent input must return through its exact port");
        };
        let ProxyCommand::Start(submission, _) = returned.command else {
            panic!("the original start command must survive");
        };
        assert_eq!(submission.worker.message.as_ptr(), message_allocation);
        assert_eq!(&*submission.worker.message, "original worker");
    }

    #[test]
    fn private_parent_input_recovery_preserves_worker() {
        parent_input_round_trip::<MailProxyEvent>();
        parent_input_round_trip::<MailWithOuterNotice>();
        parent_input_round_trip::<MailWithInnerNotice>();
    }

    #[test]
    fn private_parent_input_recovery_returns_each_owned_layer() {
        let notice = Box::<str>::from("outer notice");
        let allocation = notice.as_ptr();
        let event = MailWithOuterNotice::Owned(notice);
        let Err(EventLayer::Owned(returned)) = <MailWithOuterNotice as ChildInputIngress<
            ActivatedMailProxy,
            MailOwnerControl,
        >>::recover_child_input(event) else {
            panic!("the outer notice must return in its original lane");
        };
        assert_eq!(returned.as_ptr(), allocation);
        assert_eq!(&*returned, "outer notice");

        let event = MailWithOuterNotice::Inner(EventLayer::Owned(37));
        let Err(EventLayer::Inner(EventLayer::Owned(returned))) =
            <MailWithOuterNotice as ChildInputIngress<ActivatedMailProxy, MailOwnerControl>>::recover_child_input(event)
        else {
            panic!("the inner notice must return in its original lane");
        };
        assert_eq!(returned, 37);

        let event = MailWithInnerNotice::Owned(41);
        let Err(EventLayer::Owned(returned)) = <MailWithInnerNotice as ChildInputIngress<
            ActivatedMailProxy,
            MailOwnerControl,
        >>::recover_child_input(event) else {
            panic!("the reordered outer notice must return in its original lane");
        };
        assert_eq!(returned, 41);

        let notice = Box::<str>::from("inner notice");
        let allocation = notice.as_ptr();
        let event = MailWithInnerNotice::Inner(EventLayer::Owned(notice));
        let Err(EventLayer::Inner(EventLayer::Owned(returned))) =
            <MailWithInnerNotice as ChildInputIngress<ActivatedMailProxy, MailOwnerControl>>::recover_child_input(event)
        else {
            panic!("the reordered inner notice must return in its original lane");
        };
        assert_eq!(returned.as_ptr(), allocation);
        assert_eq!(&*returned, "inner notice");
    }

    #[test]
    fn private_parent_input_recovery_returns_foreign_inner_proxy_events() {
        let message = Box::<str>::from("foreign service");
        let allocation = message.as_ptr();
        let event = MailWithOuterNotice::Inner(EventLayer::Inner(MailProxyEvent::Service(
            User::new(RuntimeAddr(43), message),
        )));
        let Err(EventLayer::Inner(EventLayer::Inner(MailProxyEvent::Service(returned)))) =
            <MailWithOuterNotice as ChildInputIngress<ActivatedMailProxy, MailOwnerControl>>::recover_child_input(event)
        else {
            panic!("the foreign service must return in the original proxy lane");
        };
        assert_eq!(returned.from, RuntimeAddr(43));
        assert_eq!(returned.message.as_ptr(), allocation);
        assert_eq!(&*returned.message, "foreign service");

        let message = Box::<str>::from("reordered foreign service");
        let allocation = message.as_ptr();
        let event = MailWithInnerNotice::Inner(EventLayer::Inner(MailProxyEvent::Service(
            User::new(RuntimeAddr(47), message),
        )));
        let Err(EventLayer::Inner(EventLayer::Inner(MailProxyEvent::Service(returned)))) =
            <MailWithInnerNotice as ChildInputIngress<ActivatedMailProxy, MailOwnerControl>>::recover_child_input(event)
        else {
            panic!("the reordered foreign service must return in its original proxy lane");
        };
        assert_eq!(returned.from, RuntimeAddr(47));
        assert_eq!(returned.message.as_ptr(), allocation);
        assert_eq!(&*returned.message, "reordered foreign service");
    }
}
