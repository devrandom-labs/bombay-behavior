//! Accepted customer custody and exact worker-assignment reunion.

use core::num::NonZeroU64;
use std::time::Instant;

use behavior::{
    ActionItem, ActionItemResult, ChildReport, EstablishedDelivery, EstablishedRecipient,
    ExactDeliveryReason, InterpretItem, Interpretation, InterpretationProgress, InterpreterFault,
    ItemSettlement, Never, Protocol, RecipientAddress, ReportToParent, SettledItem, SourceAction,
};

use super::{FlowId, PoolProvenance, Queued, QueuedWork};
use crate::worker::WorkerAttempt;

/// Customer-authored correlation echoed by the admission outcome.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct SubmissionId(u64);

impl SubmissionId {
    /// Name one customer submission.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Inspect the customer-authored value.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Pool-issued correlation for one accepted job.
///
/// Each correlation carries opaque per-pool provenance so an identifier issued
/// by one pool instance never matches work owned by another pool instance.
/// Applications may inspect a received identifier's ordinal for observation and
/// persistence, but cannot mint one:
///
/// ```compile_fail,E0599
/// let _ = behavior_actors::pool::JobId::new(1);
/// ```
#[derive(Clone, Eq, Hash, PartialEq)]
pub struct JobId {
    ordinal: NonZeroU64,
    pool: PoolProvenance,
}

impl JobId {
    const fn issued(ordinal: NonZeroU64, pool: PoolProvenance) -> Self {
        Self { ordinal, pool }
    }

    #[cfg(test)]
    pub(super) const fn ordinal(&self) -> NonZeroU64 {
        self.ordinal
    }

    /// Inspect the pool-local ordinal for observation and persistence without
    /// gaining construction authority.
    #[must_use]
    pub const fn get(&self) -> u64 {
        self.ordinal.get()
    }
}

impl core::fmt::Debug for JobId {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter.debug_tuple("JobId").field(&self.ordinal).finish()
    }
}

/// One worker execution payload with affine completion authority.
///
/// Only a pool can issue an assignment:
///
/// ```compile_fail,E0599
/// let _ = behavior_actors::pool::Assignment::new(String::from("job"));
/// ```
///
/// Completing consumes the affine authority, so the same assignment cannot
/// complete twice:
///
/// ```compile_fail,E0382
/// fn duplicate(assignment: behavior_actors::pool::Assignment<u8>) {
///     let _first = assignment.complete(10_u16);
///     let _second = assignment.complete(11_u16);
/// }
/// ```
#[must_use = "an assignment must be completed, returned by delivery settlement, or transferred"]
pub struct Assignment<Job> {
    payload: Job,
    authority: CompletionAuthority,
}

impl<Job> Assignment<Job> {
    pub(super) const fn issued(payload: Job, authority: CompletionAuthority) -> Self {
        Self { payload, authority }
    }

    /// Borrow the execution payload without exposing pool correlation.
    #[must_use]
    pub const fn payload(&self) -> &Job {
        &self.payload
    }

    /// Move the execution payload out while keeping the affine completion authority.
    #[must_use]
    pub fn take_payload(self) -> (Job, Assignment<()>) {
        (
            self.payload,
            Assignment {
                payload: (),
                authority: self.authority,
            },
        )
    }

    /// Consume the assignment and return one opaque completion to its pool.
    #[must_use]
    pub fn complete<WorkerResult>(
        self,
        worker_result: WorkerResult,
    ) -> ReportToParent<Completion<WorkerResult>> {
        ReportToParent::new(Completion {
            worker_result,
            authority: self.authority,
        })
    }

    pub(super) fn into_parts(self) -> (Job, CompletionAuthority) {
        (self.payload, self.authority)
    }
}

impl<Job> core::fmt::Debug for Assignment<Job>
where
    Job: core::fmt::Debug,
{
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_struct("Assignment")
            .field("payload", &self.payload)
            .finish_non_exhaustive()
    }
}

/// Opaque worker result carrying the consumed authority of one exact assignment.
///
/// A result without assignment authority cannot be forged:
///
/// ```compile_fail,E0599
/// let _ = behavior_actors::pool::Completion::new(10_u16);
/// ```
#[must_use = "a completion must return to its pool or remain in terminal custody"]
pub struct Completion<WorkerResult> {
    worker_result: WorkerResult,
    authority: CompletionAuthority,
}

impl<WorkerResult> Completion<WorkerResult> {
    const fn authority(&self) -> &CompletionAuthority {
        &self.authority
    }

    pub(super) fn into_parts(self) -> (WorkerResult, CompletionAuthority) {
        (self.worker_result, self.authority)
    }
}

impl<WorkerResult> core::fmt::Debug for Completion<WorkerResult>
where
    WorkerResult: core::fmt::Debug,
{
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_struct("Completion")
            .field("worker_result", &self.worker_result)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(super) struct AdmissionOrdinal(NonZeroU64);

#[cfg(test)]
impl AdmissionOrdinal {
    pub(super) const fn from_job(job: &JobId) -> Self {
        Self(job.ordinal())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct AssignmentId(NonZeroU64);

#[derive(Debug, Eq, PartialEq)]
pub(super) struct AcceptedJobSequence {
    pool: PoolProvenance,
    next: Option<NonZeroU64>,
}

impl AcceptedJobSequence {
    pub(super) fn new() -> Self {
        Self {
            pool: PoolProvenance::issue(),
            next: Some(NonZeroU64::MIN),
        }
    }

    pub(super) fn issue(&mut self) -> Option<(JobId, AdmissionOrdinal)> {
        let value = self.next?;
        self.next = value.checked_add(1);
        Some((JobId::issued(value, self.pool), AdmissionOrdinal(value)))
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(super) struct AssignmentSequence {
    next: Option<NonZeroU64>,
}

impl AssignmentSequence {
    pub(super) const fn new() -> Self {
        Self {
            next: Some(NonZeroU64::MIN),
        }
    }

    #[cfg(test)]
    pub(super) const fn with_one_remaining() -> Self {
        Self {
            next: Some(NonZeroU64::MAX),
        }
    }

    fn issue(&mut self) -> Option<AssignmentId> {
        let value = self.next?;
        self.next = value.checked_add(1);
        Some(AssignmentId(value))
    }

    /// Move `payload` into one assignment for `worker`.
    ///
    /// # Errors
    ///
    /// Returns the payload once every assignment identity is issued.
    pub(super) fn assign<Job>(
        &mut self,
        worker: &WorkerAttempt,
        payload: Job,
    ) -> Result<(CompletionCorrelation, Assignment<Job>), Job> {
        let Some(assignment) = self.issue() else {
            return Err(payload);
        };
        let provenance = PoolProvenance::issue();
        let correlation = CompletionCorrelation {
            assignment,
            worker: worker.clone(),
            provenance,
        };
        let authority = CompletionAuthority {
            assignment,
            worker: worker.clone(),
            provenance,
        };
        Ok((correlation, Assignment::issued(payload, authority)))
    }

    /// Move a customer's job into one assignment for `worker`.
    ///
    /// The worker holds the sole copy of the job payload while the customer's
    /// obligation stays with the pool.
    ///
    /// # Errors
    ///
    /// Returns the whole job once every assignment identity is issued.
    pub(super) fn assign_customer<Job, Customer>(
        &mut self,
        worker: &WorkerAttempt,
        customer: CustomerJob<Job, Customer>,
    ) -> Result<CustomerAssignment<Job, Customer>, CustomerJob<Job, Customer>> {
        let (customer, payload) = customer.exchange(());
        match self.assign(worker, payload) {
            Ok((correlation, assignment)) => Ok(CustomerAssignment {
                customer,
                correlation,
                assignment,
            }),
            Err(payload) => Err(customer.exchange(payload).0),
        }
    }
}

pub(super) struct CompletionAuthority {
    assignment: AssignmentId,
    worker: WorkerAttempt,
    provenance: PoolProvenance,
}

#[derive(Clone)]
pub(super) struct CompletionCorrelation {
    assignment: AssignmentId,
    worker: WorkerAttempt,
    provenance: PoolProvenance,
}

impl CompletionCorrelation {
    fn compare(&self, authority: &CompletionAuthority) -> CorrelationMatch {
        match (
            self.assignment == authority.assignment,
            self.worker == authority.worker,
            self.provenance == authority.provenance,
        ) {
            (true, true, true) => CorrelationMatch::Exact,
            _ => CorrelationMatch::Foreign,
        }
    }
}

enum CorrelationMatch {
    Exact,
    Foreign,
}

/// Accepted result proving which exact assignment delivery settled.
pub struct AssignmentReceipt {
    assignment: AssignmentId,
    worker: WorkerAttempt,
}

impl AssignmentReceipt {
    fn issued(correlation: &CompletionCorrelation) -> Self {
        Self {
            assignment: correlation.assignment,
            worker: correlation.worker.clone(),
        }
    }

    pub(super) const fn worker(&self) -> &WorkerAttempt {
        &self.worker
    }

    fn compare(&self, correlation: &CompletionCorrelation) -> CorrelationMatch {
        match (
            self.assignment == correlation.assignment,
            self.worker == correlation.worker,
        ) {
            (true, true) => CorrelationMatch::Exact,
            _ => CorrelationMatch::Foreign,
        }
    }
}

/// One exact direct-worker delivery whose complete settlement returns to its pool.
#[must_use = "worker assignment delivery must settle or remain in lifecycle custody"]
pub struct AssignWorker<P, Job>
where
    P: Protocol<Msg = Assignment<Job>>,
    P::Addr: RecipientAddress,
{
    target: EstablishedRecipient<P>,
    assignment: Assignment<Job>,
    receipt: AssignmentReceipt,
}

impl<P, Job> AssignWorker<P, Job>
where
    P: Protocol<Msg = Assignment<Job>>,
    P::Addr: RecipientAddress,
{
    pub(super) fn new(
        target: EstablishedRecipient<P>,
        correlation: &CompletionCorrelation,
        assignment: Assignment<Job>,
    ) -> Self {
        Self {
            target,
            assignment,
            receipt: AssignmentReceipt::issued(correlation),
        }
    }

    /// Return a clone of the exact worker recipient selected by the pool.
    /// The assignment and its accepted receipt remain inside this request.
    #[must_use]
    pub fn target(&self) -> EstablishedRecipient<P> {
        self.target.clone()
    }

    /// Borrow the opaque accepted receipt inside the owning atomic module.
    #[must_use]
    pub(super) fn receipt(&self) -> AssignmentReceipt {
        AssignmentReceipt {
            assignment: self.receipt.assignment,
            worker: self.receipt.worker.clone(),
        }
    }

    /// Recover the exact delivery values inside the owning atomic module.
    #[must_use]
    pub(super) fn into_parts(
        self,
    ) -> (EstablishedRecipient<P>, Assignment<Job>, AssignmentReceipt) {
        (self.target, self.assignment, self.receipt)
    }

    pub(super) fn returned(
        target: EstablishedRecipient<P>,
        assignment: Assignment<Job>,
        receipt: AssignmentReceipt,
    ) -> Self {
        Self {
            target,
            assignment,
            receipt,
        }
    }

    /// Attempt the lower worker delivery while the complete request or partial
    /// assignment receipt remains in the caller's original interpretation slot.
    pub async fn settle<Host, RootEvent, Path>(
        progress: &mut Option<
            InterpretationProgress<
                Self,
                <Self as ActionItem>::Custody,
                ItemSettlement<Self, AssignmentReceipt, ExactDeliveryReason, Never>,
            >,
        >,
        host: &mut Host,
    ) where
        Host: InterpretItem<EstablishedDelivery<P>, RootEvent, Path>,
        <P::Addr as RecipientAddress>::Established<P>: Send,
        Job: Send,
    {
        <Self as ActionItem>::prepare_interpretation(progress);
        if let Some(InterpretationProgress::Interpreting(custody)) = progress {
            if let Some((input, received)) = <Self as ActionItem>::interpretation_input(custody) {
                <Host as InterpretItem<EstablishedDelivery<P>, RootEvent, Path>>::interpret_item(
                    host, input, received,
                )
                .await;
            }
        }
        <Self as ActionItem>::finish_interpretation(progress);
    }
}

impl<P, Job> ActionItem for AssignWorker<P, Job>
where
    P: Protocol<Msg = Assignment<Job>>,
    P::Addr: RecipientAddress,
    <P::Addr as RecipientAddress>::Established<P>: Send,
    Job: Send,
{
    type Custody = (
        AssignmentReceipt,
        (Option<EstablishedDelivery<P>>, Option<Self::Reply>),
    );
    type Input<'a>
        = &'a mut Option<EstablishedDelivery<P>>
    where
        Self: 'a;
    type Reply = ItemSettlement<EstablishedDelivery<P>, (), ExactDeliveryReason, Never>;

    fn prepare_interpretation(
        progress: &mut Option<
            InterpretationProgress<
                Self,
                Self::Custody,
                ItemSettlement<Self, Self::Accepted, Self::Rejection, Self::Prerequisite>,
            >,
        >,
    ) {
        if !matches!(progress, Some(InterpretationProgress::Original(_))) {
            return;
        }
        match progress.take() {
            Some(InterpretationProgress::Original(Self {
                target,
                assignment,
                receipt,
            })) => {
                *progress = Some(InterpretationProgress::Interpreting((
                    receipt,
                    (Some(EstablishedDelivery::new(target, assignment)), None),
                )));
            }
            retained => *progress = retained,
        }
    }
    fn interpretation_input<'a>(
        custody: &'a mut Self::Custody,
    ) -> Option<(Self::Input<'a>, &'a mut Option<Self::Reply>)>
    where
        Self: 'a,
    {
        let (_, (input, received)) = custody;
        if input.is_some() && received.is_none() {
            Some((input, received))
        } else {
            None
        }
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
        if !matches!(
            progress,
            Some(InterpretationProgress::Interpreting((_, (None, Some(_)))))
        ) {
            return;
        }
        match progress.take() {
            Some(InterpretationProgress::Interpreting((receipt, (None, Some(reply))))) => {
                let received = match reply {
                    ItemSettlement::Accepted(()) => ItemSettlement::Accepted(receipt),
                    ItemSettlement::Rejected {
                        item: EstablishedDelivery { to, message },
                        reason,
                    } => ItemSettlement::Rejected {
                        item: Self {
                            target: to,
                            assignment: message,
                            receipt,
                        },
                        reason,
                    },
                    ItemSettlement::Corrupt {
                        item: EstablishedDelivery { to, message },
                        fault,
                    } => ItemSettlement::Corrupt {
                        item: Self {
                            target: to,
                            assignment: message,
                            receipt,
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

    type Accepted = AssignmentReceipt;
    type Rejection = ExactDeliveryReason;
    type Prerequisite = Never;
}

impl<P, Job> SourceAction for AssignWorker<P, Job>
where
    P: Protocol<Msg = Assignment<Job>>,
    P::Addr: RecipientAddress,
    <P::Addr as RecipientAddress>::Established<P>: Send,
    Job: Send,
{
    type Source = Self;
    type LogicalProtocols = behavior::NoBirthProtocols;
}

/// Why no worker received one assignment. The refused item still holds the job.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum AssignmentRefusal {
    Rejected(ExactDeliveryReason),
    Unattempted,
    Corrupt(InterpreterFault),
}

impl AssignmentRefusal {
    /// Restore the settlement this refusal came from.
    pub(super) fn settlement<P, Job>(
        self,
        item: AssignWorker<P, Job>,
    ) -> ActionItemResult<AssignWorker<P, Job>>
    where
        P: Protocol<Msg = Assignment<Job>>,
        P::Addr: RecipientAddress,
        <P::Addr as RecipientAddress>::Established<P>: Send,
        Job: Send,
    {
        match self {
            Self::Rejected(reason) => {
                SettledItem::Attempted(ItemSettlement::Rejected { item, reason })
            }
            Self::Unattempted => SettledItem::Unattempted(item),
            Self::Corrupt(fault) => SettledItem::Attempted(ItemSettlement::Corrupt { item, fault }),
        }
    }
}

/// One settled assignment: with its worker, or back in the pool's hands.
pub(super) enum AssignmentSettlement<P, Job>
where
    P: Protocol<Msg = Assignment<Job>>,
    P::Addr: RecipientAddress,
{
    Delivered(AssignmentReceipt),
    Refused {
        item: AssignWorker<P, Job>,
        refusal: AssignmentRefusal,
    },
}

impl<P, Job> From<ActionItemResult<AssignWorker<P, Job>>> for AssignmentSettlement<P, Job>
where
    P: Protocol<Msg = Assignment<Job>>,
    P::Addr: RecipientAddress,
    <P::Addr as RecipientAddress>::Established<P>: Send,
    Job: Send,
{
    fn from(settled: ActionItemResult<AssignWorker<P, Job>>) -> Self {
        match settled {
            SettledItem::Attempted(ItemSettlement::Accepted(receipt)) => Self::Delivered(receipt),
            SettledItem::Attempted(ItemSettlement::Rejected { item, reason }) => Self::Refused {
                item,
                refusal: AssignmentRefusal::Rejected(reason),
            },
            SettledItem::Attempted(ItemSettlement::Corrupt { item, fault }) => Self::Refused {
                item,
                refusal: AssignmentRefusal::Corrupt(fault),
            },
            SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
                match prerequisite {}
            }
            SettledItem::Unattempted(item) => Self::Refused {
                item,
                refusal: AssignmentRefusal::Unattempted,
            },
        }
    }
}

/// One accepted job and the obligation to its customer.
///
/// `Job` is the execution payload while the pool holds the job, and what the
/// interruption policy retained while a worker holds it.
pub(super) struct CustomerJob<Job, Customer> {
    pub(super) id: JobId,
    pub(super) admitted: AdmissionOrdinal,
    pub(super) flow: FlowId,
    /// Instant from which the job may no longer be assigned, if any.
    pub(super) expires_at: Option<Instant>,
    pub(super) payload: Job,
    pub(super) customer: Customer,
}

impl<Job, Customer> CustomerJob<Job, Customer> {
    /// Pair the job with the flow it belongs to.
    pub(super) const fn in_flow(self) -> Queued<Self> {
        Queued {
            flow: self.flow,
            item: self,
        }
    }

    /// Put `payload` in place of the held one and return the latter.
    fn exchange<Other>(self, payload: Other) -> (CustomerJob<Other, Customer>, Job) {
        let Self {
            id,
            admitted,
            flow,
            expires_at,
            payload: held,
            customer,
        } = self;
        (
            CustomerJob {
                id,
                admitted,
                flow,
                expires_at,
                payload,
                customer,
            },
            held,
        )
    }
}

impl<Job, Customer> QueuedWork for CustomerJob<Job, Customer> {
    fn admission_ordinal(&self) -> AdmissionOrdinal {
        self.admitted
    }

    fn expires_at(&self) -> Option<Instant> {
        self.expires_at
    }
}

/// One job on its way to a worker, split between the worker and the pool.
pub(super) struct CustomerAssignment<Job, Customer> {
    pub(super) customer: CustomerJob<(), Customer>,
    pub(super) correlation: CompletionCorrelation,
    pub(super) assignment: Assignment<Job>,
}

enum AssignmentDelivery<WorkerResult, A>
where
    A: behavior::Address,
{
    AwaitingReceipt,
    Accepted,
    CompletionHasPriority {
        completion: ChildReport<Completion<WorkerResult>>,
        later_exit: Option<crate::ChildStopped<A>>,
    },
    WorkerExitHasPriority {
        stopped: crate::ChildStopped<A>,
        later_completion: Option<ChildReport<Completion<WorkerResult>>>,
    },
}

pub(super) struct AssignmentShutdown<Customer, WorkerResult, A>
where
    A: behavior::Address,
{
    pub(super) customer: CustomerJob<(), Customer>,
    pub(super) stopped: Option<crate::ChildStopped<A>>,
    pub(super) completion: Option<ChildReport<Completion<WorkerResult>>>,
}

pub(super) struct AssignedJob<Customer, WorkerResult, A>
where
    A: behavior::Address,
{
    pub(super) customer: CustomerJob<(), Customer>,
    correlation: CompletionCorrelation,
    delivery: AssignmentDelivery<WorkerResult, A>,
}

pub(super) enum AssignmentReceiptOutcome<Customer, WorkerResult, A>
where
    A: behavior::Address,
{
    AwaitingCompletion(AssignedJob<Customer, WorkerResult, A>),
    JobCompleted {
        customer: CustomerJob<(), Customer>,
        result: WorkerResult,
        stopped: Option<crate::ChildStopped<A>>,
    },
    JobInterrupted {
        customer: CustomerJob<(), Customer>,
        stopped: crate::ChildStopped<A>,
        late_completion: Option<ChildReport<Completion<WorkerResult>>>,
    },
}

pub(super) enum WorkerCompletionOutcome<Customer, WorkerResult, A>
where
    A: behavior::Address,
{
    AwaitingReceipt(AssignedJob<Customer, WorkerResult, A>),
    JobCompleted {
        customer: CustomerJob<(), Customer>,
        result: WorkerResult,
        stopped: Option<crate::ChildStopped<A>>,
    },
}

pub(super) enum AssignmentRejectionOutcome<Job, Customer, WorkerResult, A>
where
    A: behavior::Address,
{
    JobReturned {
        customer: CustomerJob<Job, Customer>,
        stopped: Option<crate::ChildStopped<A>>,
    },
    ConflictingCompletion {
        customer: CustomerJob<Job, Customer>,
        completion: ChildReport<Completion<WorkerResult>>,
        stopped: Option<crate::ChildStopped<A>>,
    },
}

pub(super) enum WorkerExitOutcome<Customer, WorkerResult, A>
where
    A: behavior::Address,
{
    AwaitingReceipt(AssignedJob<Customer, WorkerResult, A>),
    JobInterrupted {
        customer: CustomerJob<(), Customer>,
        stopped: crate::ChildStopped<A>,
        late_completion: Option<ChildReport<Completion<WorkerResult>>>,
    },
}

impl<Customer, WorkerResult, A> AssignedJob<Customer, WorkerResult, A>
where
    A: behavior::Address,
{
    pub(super) fn new(
        customer: CustomerJob<(), Customer>,
        correlation: CompletionCorrelation,
    ) -> Self {
        Self {
            customer,
            correlation,
            delivery: AssignmentDelivery::AwaitingReceipt,
        }
    }

    #[cfg(test)]
    fn compare_receipt(&self, receipt: &AssignmentReceipt) -> CorrelationMatch {
        receipt.compare(&self.correlation)
    }

    pub(super) fn shutdown(self) -> AssignmentShutdown<Customer, WorkerResult, A> {
        let Self {
            customer,
            correlation: _,
            delivery,
        } = self;
        match delivery {
            AssignmentDelivery::AwaitingReceipt | AssignmentDelivery::Accepted => {
                AssignmentShutdown {
                    customer,
                    stopped: None,
                    completion: None,
                }
            }
            AssignmentDelivery::CompletionHasPriority {
                completion,
                later_exit,
            } => AssignmentShutdown {
                customer,
                stopped: later_exit,
                completion: Some(completion),
            },
            AssignmentDelivery::WorkerExitHasPriority {
                stopped,
                later_completion,
            } => AssignmentShutdown {
                customer,
                stopped: Some(stopped),
                completion: later_completion,
            },
        }
    }

    pub(super) fn accept_receipt(
        self,
        receipt: AssignmentReceipt,
    ) -> Result<AssignmentReceiptOutcome<Customer, WorkerResult, A>, (Self, AssignmentReceipt)>
    {
        if let CorrelationMatch::Foreign = receipt.compare(&self.correlation) {
            return Err((self, receipt));
        }
        let Self {
            customer,
            correlation,
            delivery,
        } = self;
        Ok(match delivery {
            AssignmentDelivery::AwaitingReceipt => {
                AssignmentReceiptOutcome::AwaitingCompletion(Self {
                    customer,
                    correlation,
                    delivery: AssignmentDelivery::Accepted,
                })
            }
            AssignmentDelivery::CompletionHasPriority {
                completion,
                later_exit,
            } => {
                let (result, _) = completion.report.into_parts();
                AssignmentReceiptOutcome::JobCompleted {
                    customer,
                    result,
                    stopped: later_exit,
                }
            }
            AssignmentDelivery::WorkerExitHasPriority {
                stopped,
                later_completion,
            } => AssignmentReceiptOutcome::JobInterrupted {
                customer,
                stopped,
                late_completion: later_completion,
            },
            AssignmentDelivery::Accepted => {
                return Err((
                    Self {
                        customer,
                        correlation,
                        delivery: AssignmentDelivery::Accepted,
                    },
                    receipt,
                ));
            }
        })
    }

    /// Reunite the job with its customer after no worker received it.
    pub(super) fn accept_rejection<Job>(
        self,
        assignment: Assignment<Job>,
    ) -> Result<AssignmentRejectionOutcome<Job, Customer, WorkerResult, A>, (Self, Assignment<Job>)>
    {
        if let CorrelationMatch::Foreign = self.correlation.compare(&assignment.authority) {
            return Err((self, assignment));
        }
        let Self {
            customer,
            correlation,
            delivery,
        } = self;
        let (completion, stopped) = match delivery {
            AssignmentDelivery::AwaitingReceipt => (None, None),
            AssignmentDelivery::CompletionHasPriority {
                completion,
                later_exit,
            } => (Some(completion), later_exit),
            AssignmentDelivery::WorkerExitHasPriority {
                stopped,
                later_completion,
            } => (later_completion, Some(stopped)),
            AssignmentDelivery::Accepted => {
                return Err((
                    Self {
                        customer,
                        correlation,
                        delivery: AssignmentDelivery::Accepted,
                    },
                    assignment,
                ));
            }
        };
        let (payload, _) = assignment.into_parts();
        let (customer, _) = customer.exchange(payload);
        Ok(match completion {
            None => AssignmentRejectionOutcome::JobReturned { customer, stopped },
            Some(completion) => AssignmentRejectionOutcome::ConflictingCompletion {
                customer,
                completion,
                stopped,
            },
        })
    }

    pub(super) fn accept_completion(
        self,
        completion: ChildReport<Completion<WorkerResult>>,
    ) -> Result<
        WorkerCompletionOutcome<Customer, WorkerResult, A>,
        (Self, ChildReport<Completion<WorkerResult>>),
    > {
        match self.correlation.compare(completion.report.authority()) {
            CorrelationMatch::Foreign => return Err((self, completion)),
            CorrelationMatch::Exact => {}
        }
        let Self {
            customer,
            correlation,
            delivery,
        } = self;
        Ok(match delivery {
            AssignmentDelivery::AwaitingReceipt => WorkerCompletionOutcome::AwaitingReceipt(Self {
                customer,
                correlation,
                delivery: AssignmentDelivery::CompletionHasPriority {
                    completion,
                    later_exit: None,
                },
            }),
            AssignmentDelivery::Accepted => {
                let (result, _) = completion.report.into_parts();
                WorkerCompletionOutcome::JobCompleted {
                    customer,
                    result,
                    stopped: None,
                }
            }
            AssignmentDelivery::WorkerExitHasPriority {
                stopped,
                later_completion: None,
            } => WorkerCompletionOutcome::AwaitingReceipt(Self {
                customer,
                correlation,
                delivery: AssignmentDelivery::WorkerExitHasPriority {
                    stopped,
                    later_completion: Some(completion),
                },
            }),
            delivery @ (AssignmentDelivery::CompletionHasPriority { .. }
            | AssignmentDelivery::WorkerExitHasPriority {
                later_completion: Some(_),
                ..
            }) => {
                return Err((
                    Self {
                        customer,
                        correlation,
                        delivery,
                    },
                    completion,
                ));
            }
        })
    }

    pub(super) fn accept_worker_exit(
        self,
        stopped: crate::ChildStopped<A>,
    ) -> Result<WorkerExitOutcome<Customer, WorkerResult, A>, (Self, crate::ChildStopped<A>)> {
        if stopped.child != self.correlation.worker.creation() {
            return Err((self, stopped));
        }
        let Self {
            customer,
            correlation,
            delivery,
        } = self;
        Ok(match delivery {
            AssignmentDelivery::AwaitingReceipt => WorkerExitOutcome::AwaitingReceipt(Self {
                customer,
                correlation,
                delivery: AssignmentDelivery::WorkerExitHasPriority {
                    stopped,
                    later_completion: None,
                },
            }),
            AssignmentDelivery::Accepted => WorkerExitOutcome::JobInterrupted {
                customer,
                stopped,
                late_completion: None,
            },
            AssignmentDelivery::CompletionHasPriority {
                completion,
                later_exit: None,
            } => WorkerExitOutcome::AwaitingReceipt(Self {
                customer,
                correlation,
                delivery: AssignmentDelivery::CompletionHasPriority {
                    completion,
                    later_exit: Some(stopped),
                },
            }),
            delivery @ (AssignmentDelivery::WorkerExitHasPriority { .. }
            | AssignmentDelivery::CompletionHasPriority {
                later_exit: Some(_),
                ..
            }) => {
                return Err((
                    Self {
                        customer,
                        correlation,
                        delivery,
                    },
                    stopped,
                ));
            }
        })
    }

    pub(super) fn observed_stop(&self) -> Option<&crate::ChildStopped<A>> {
        match &self.delivery {
            AssignmentDelivery::CompletionHasPriority {
                later_exit: Some(stopped),
                ..
            }
            | AssignmentDelivery::WorkerExitHasPriority { stopped, .. } => Some(stopped),
            AssignmentDelivery::AwaitingReceipt
            | AssignmentDelivery::Accepted
            | AssignmentDelivery::CompletionHasPriority {
                later_exit: None, ..
            } => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use core::future::Future;
    use std::collections::VecDeque;
    use std::time::Instant;

    use behavior::{
        ActionItem, Address, ChildReport, CreationSequence, EstablishedDelivery,
        EstablishedRecipient, ExactDeliveryReason, Here, InterpretItem, InterpretationProgress,
        ItemSettlement, MailAddr, MessageProtocol, Protocol, RecipientAddress,
    };

    use super::{
        AcceptedJobSequence, AssignWorker, AssignedJob, Assignment, AssignmentReceipt,
        AssignmentReceiptOutcome, AssignmentRejectionOutcome, AssignmentSequence,
        CompletionAuthority, CorrelationMatch, CustomerAssignment, CustomerJob,
        WorkerCompletionOutcome, WorkerExitOutcome,
    };
    use crate::pool::FlowId;
    use crate::worker::WorkerAttempt;
    use crate::{ChildStopped, Crash};

    fn worker() -> WorkerAttempt {
        let mut creations = CreationSequence::new();
        let creation = creations
            .issue()
            .unwrap_or_else(|| panic!("test creation correlation is available"));
        WorkerAttempt::issued(creation)
    }

    fn reported<Report>(worker: &WorkerAttempt, report: Report) -> ChildReport<Report> {
        ChildReport::new(worker.creation(), report, Instant::now())
    }

    fn customer<Held>(payload: Held) -> CustomerJob<Held, u8> {
        let mut jobs = AcceptedJobSequence::new();
        let (id, admitted) = jobs
            .issue()
            .unwrap_or_else(|| panic!("test job correlation is available"));
        CustomerJob {
            id,
            admitted,
            flow: FlowId::SHARED,
            expires_at: None,
            payload,
            customer: 9,
        }
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct DeliveryAddr(u64);

    impl Address for DeliveryAddr {
        type Nonce = u64;
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct DeliveryEndpoint(u64);

    impl RecipientAddress for DeliveryAddr {
        type Established<P>
            = DeliveryEndpoint
        where
            P: Protocol<Addr = Self>;
    }

    struct MoveJob(Box<str>);

    type AssignmentProtocol = MessageProtocol<DeliveryAddr, Assignment<MoveJob>>;
    type ExactAssignment = EstablishedDelivery<AssignmentProtocol>;

    enum DeliveryAdmission {
        Accept,
        Reject,
    }

    struct AssignmentDeliveryHost {
        decisions: VecDeque<DeliveryAdmission>,
        observed_payloads: Vec<usize>,
    }

    impl InterpretItem<ExactAssignment, (), Here> for AssignmentDeliveryHost {
        fn interpret_item<'a>(
            &'a mut self,
            input: &'a mut Option<ExactAssignment>,
            received: &'a mut Option<<ExactAssignment as ActionItem>::Reply>,
        ) -> impl Future<Output = ()> + Send + 'a
        where
            ExactAssignment: 'a,
        {
            async move {
                if received.is_some() {
                    return;
                }
                let Some(delivery) = input.take() else {
                    return;
                };
                *received = Some({
                    self.observed_payloads
                        .push(delivery.message.payload().0.as_ptr() as usize);
                    match self
                        .decisions
                        .pop_front()
                        .expect("one decision per delivery")
                    {
                        DeliveryAdmission::Accept => ItemSettlement::Accepted(()),
                        DeliveryAdmission::Reject => ItemSettlement::Rejected {
                            item: delivery,
                            reason: ExactDeliveryReason::ClosedRecipient,
                        },
                    }
                });
            }
        }
    }

    #[tokio::test]
    async fn exact_assignment_settlement_preserves_original_correlation_after_transfer() {
        let worker = worker();
        let mut assignments = AssignmentSequence::new();
        let (first_correlation, first_assignment) = assignments
            .assign(&worker, MoveJob(Box::from("first")))
            .unwrap_or_else(|_| panic!("first assignment correlation is available"));
        let (second_correlation, second_assignment) = assignments
            .assign(&worker, MoveJob(Box::from("second")))
            .unwrap_or_else(|_| panic!("second assignment correlation is available"));
        let first_payload = first_assignment.payload().0.as_ptr();
        let second_payload = second_assignment.payload().0.as_ptr();
        let first_target = EstablishedRecipient::issued(DeliveryEndpoint(41));
        let second_target = EstablishedRecipient::issued(DeliveryEndpoint(42));
        let first = AssignWorker::<AssignmentProtocol, _>::new(
            first_target.clone(),
            &first_correlation,
            first_assignment,
        );
        let second = AssignWorker::<AssignmentProtocol, _>::new(
            second_target,
            &second_correlation,
            second_assignment,
        );
        let mut host = AssignmentDeliveryHost {
            decisions: VecDeque::from([DeliveryAdmission::Accept, DeliveryAdmission::Reject]),
            observed_payloads: Vec::new(),
        };

        let ItemSettlement::Accepted(second_receipt) = ({
            let mut progress = Some(InterpretationProgress::Original(second));
            AssignWorker::<AssignmentProtocol, MoveJob>::settle::<_, (), Here>(
                &mut progress,
                &mut host,
            )
            .await;
            let Some(InterpretationProgress::Completed(settlement)) = progress else {
                panic!("the exact host returns its complete original settlement");
            };
            settlement.into_settlement()
        }) else {
            panic!("second assignment admission returns its held receipt");
        };
        assert!(matches!(
            second_receipt.compare(&second_correlation),
            CorrelationMatch::Exact
        ));
        let ItemSettlement::Rejected {
            item: first_returned,
            reason: ExactDeliveryReason::ClosedRecipient,
        } = ({
            let mut progress = Some(InterpretationProgress::Original(first));
            AssignWorker::<AssignmentProtocol, MoveJob>::settle::<_, (), Here>(
                &mut progress,
                &mut host,
            )
            .await;
            let Some(InterpretationProgress::Completed(settlement)) = progress else {
                panic!("the exact host returns its complete original settlement");
            };
            settlement.into_settlement()
        })
        else {
            panic!("first assignment returns its actual rejected delivery");
        };
        assert_eq!(first_returned.target(), first_target);
        let (_, returned_assignment, first_receipt) = first_returned.into_parts();
        assert_eq!(returned_assignment.payload().0.as_ptr(), first_payload);
        assert_eq!(&*returned_assignment.payload().0, "first");
        assert!(matches!(
            first_receipt.compare(&first_correlation),
            CorrelationMatch::Exact
        ));
        assert_eq!(
            host.observed_payloads,
            [second_payload as usize, first_payload as usize]
        );
        assert!(host.decisions.is_empty());
    }

    #[test]
    fn completion_waits_for_delivery_acceptance() {
        let worker = worker();
        let mut assignments = AssignmentSequence::new();
        let (correlation, execution) = assignments
            .assign(&worker, 7)
            .unwrap_or_else(|_| panic!("test assignment correlation is available"));
        let receipt = AssignmentReceipt::issued(&correlation);
        let completion = reported(&worker, execution.complete(21).into_inner());
        let assigned: AssignedJob<_, _, MailAddr> = AssignedJob::new(customer(()), correlation);

        let waiting = assigned
            .accept_completion(completion)
            .unwrap_or_else(|_| panic!("exact completion is admitted"));
        let WorkerCompletionOutcome::AwaitingReceipt(waiting) = waiting else {
            panic!("completion alone cannot resolve customer custody")
        };
        let completed = waiting
            .accept_receipt(receipt)
            .unwrap_or_else(|_| panic!("exact delivery receipt is admitted"));
        let AssignmentReceiptOutcome::JobCompleted {
            customer,
            result,
            stopped,
        } = completed
        else {
            panic!("accepted delivery releases the retained completion")
        };
        assert_eq!(customer.customer, 9);
        assert_eq!(result, 21);
        assert_eq!(stopped, None);
    }

    #[test]
    fn stop_waits_for_delivery_acceptance_and_wins_terminal_order() {
        let worker = worker();
        let mut assignments = AssignmentSequence::new();
        let (correlation, _) = assignments
            .assign(&worker, 7)
            .unwrap_or_else(|_| panic!("test assignment correlation is available"));
        let receipt = AssignmentReceipt::issued(&correlation);
        let stop = ChildStopped::new(worker.creation(), Err(Crash::Failed), Instant::now());
        let assigned: AssignedJob<u8, u8, MailAddr> = AssignedJob::new(customer(()), correlation);

        let waiting = assigned
            .accept_worker_exit(stop)
            .unwrap_or_else(|_| panic!("exact stop is admitted"));
        let WorkerExitOutcome::AwaitingReceipt(waiting) = waiting else {
            panic!("stop alone cannot resolve customer custody")
        };
        let interrupted = waiting
            .accept_receipt(receipt)
            .unwrap_or_else(|_| panic!("exact delivery receipt is admitted"));
        let AssignmentReceiptOutcome::JobInterrupted {
            customer,
            stopped,
            late_completion,
        } = interrupted
        else {
            panic!("accepted delivery releases the retained stop")
        };
        assert_eq!(customer.customer, 9);
        assert_eq!(stopped.child, worker.creation());
        match late_completion {
            None => {}
            Some(_) => panic!("no later completion was observed"),
        }
    }

    #[test]
    fn rejected_delivery_returns_the_execution_and_customer_obligation() {
        let worker = worker();
        let mut assignments = AssignmentSequence::new();
        let (correlation, execution) = assignments
            .assign(&worker, 7)
            .unwrap_or_else(|_| panic!("test assignment correlation is available"));
        let assigned: AssignedJob<u8, u8, MailAddr> = AssignedJob::new(customer(()), correlation);

        let returned = assigned
            .accept_rejection(execution)
            .unwrap_or_else(|_| panic!("exact returned execution reunites authority"));
        let AssignmentRejectionOutcome::JobReturned { customer, stopped } = returned else {
            panic!("rejected delivery reunites authority and returns customer custody")
        };
        assert_eq!(customer.payload, 7);
        assert_eq!(stopped, None);
    }

    #[test]
    fn foreign_delivery_rejection_preserves_both_assignments() {
        let worker = worker();
        let mut assignments = AssignmentSequence::new();
        let (correlation, _) = assignments
            .assign(&worker, 7)
            .unwrap_or_else(|_| panic!("first assignment correlation is available"));
        let receipt = AssignmentReceipt::issued(&correlation);
        let (_, foreign) = assignments
            .assign(&worker, 11)
            .unwrap_or_else(|_| panic!("second assignment correlation is available"));
        let assigned: AssignedJob<u8, u8, MailAddr> = AssignedJob::new(customer(()), correlation);

        let (assigned, foreign) = match assigned.accept_rejection(foreign) {
            Err(returned) => returned,
            Ok(_) => panic!("a foreign assignment cannot reunite authority"),
        };
        assert_eq!(foreign.payload(), &11);
        let accepted = assigned
            .accept_receipt(receipt)
            .unwrap_or_else(|_| panic!("the original assignment remains current"));
        assert!(matches!(
            accepted,
            AssignmentReceiptOutcome::AwaitingCompletion(_)
        ));
    }

    #[test]
    fn returned_authority_after_completion_is_a_contradiction() {
        let worker = worker();
        let mut assignments = AssignmentSequence::new();
        let (correlation, execution) = assignments
            .assign(&worker, 7)
            .unwrap_or_else(|_| panic!("test assignment correlation is available"));
        let returned = crate::pool::Assignment::issued(
            7,
            CompletionAuthority {
                assignment: correlation.assignment,
                worker: correlation.worker.clone(),
                provenance: correlation.provenance,
            },
        );
        let completion = reported(&worker, execution.complete(21).into_inner());
        let assigned: AssignedJob<u8, u8, MailAddr> = AssignedJob::new(customer(()), correlation);
        let waiting = assigned
            .accept_completion(completion)
            .unwrap_or_else(|_| panic!("exact completion is admitted"));
        let WorkerCompletionOutcome::AwaitingReceipt(waiting) = waiting else {
            panic!("completion must remain pending before delivery settlement")
        };

        let contradiction = waiting
            .accept_rejection(returned)
            .unwrap_or_else(|_| panic!("the returned authority has exact correlation"));
        let AssignmentRejectionOutcome::ConflictingCompletion {
            customer,
            completion,
            stopped,
        } = contradiction
        else {
            panic!("returned authority contradicts its retained completion")
        };
        assert_eq!(customer.payload, 7);
        let (result, _) = completion.report.into_parts();
        assert_eq!(result, 21);
        assert_eq!(stopped, None);
    }

    /// A job that cannot be copied.
    #[derive(Debug, Eq, PartialEq)]
    struct SoleCopy(Box<str>);

    #[test]
    fn a_worker_holds_the_only_copy() {
        let mut assignments = AssignmentSequence::new();
        let CustomerAssignment {
            customer,
            correlation: _,
            assignment,
        } = assignments
            .assign_customer(&worker(), customer(SoleCopy(Box::from("job"))))
            .unwrap_or_else(|_| panic!("test assignment correlation is available"));
        let CustomerJob { payload: (), .. } = customer;
        assert_eq!(assignment.payload(), &SoleCopy(Box::from("job")));
    }

    #[test]
    fn ids_exhausted_returns_the_job() {
        let mut assignments = AssignmentSequence::with_one_remaining();
        let first = assignments.assign_customer(&worker(), customer(1_u8));
        assert!(first.is_ok());
        let customer = customer(SoleCopy(Box::from("job")));
        let id = customer.id.clone();
        let Err(returned) = assignments.assign_customer(&worker(), customer) else {
            panic!("no assignment identity remains")
        };
        assert_eq!(returned.id, id);
        assert_eq!(returned.payload, SoleCopy(Box::from("job")));
        assert_eq!(returned.customer, 9);
    }
}

#[cfg(test)]
mod cross_request_custody {
    use core::future::Future;
    use core::pin::pin;
    use core::task::{Context, Poll, Waker};
    use std::collections::VecDeque;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::{Arc, Mutex, mpsc};

    use behavior::{
        ActionItem, ActiveTurn, Address, Behavior, BehaviorActed, BehaviorBase, ChildInputReason,
        CreationId, CreationSequence, EndpointAddress, EstablishedActor, EstablishedDelivery,
        EstablishedRecipient, ExactDeliveryReason, Here, InterpretItem, InterpretSends,
        Interpretation, InterpretationProgress, InterpreterRequests, ItemSettlement,
        MessageProtocol, Never, NoBirths, NoSends, Protocol, SendLayer, SettledItem, User,
    };

    use super::{
        AcceptedJobSequence, AssignWorker, AssignedJob, Assignment, AssignmentSequence,
        CorrelationMatch, CustomerJob,
    };
    use crate::pool::FlowId;
    use crate::proxy::{ProxyControl, ProxyControlAdmission, ProxyOperation, StableProxy};
    use crate::worker::{WorkerAttempt, WorkerSubmission};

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

    struct Owner;

    enum ControlAdmission {
        Accept(EstablishedActor<StableProxy<Worker>>),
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
            let worker = control
                .submitted_worker()
                .expect("worker start or replace")
                .0;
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
            }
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
        drop(operation);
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
        let original_operation = proxy_witness.matches_id(&operation);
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
}
