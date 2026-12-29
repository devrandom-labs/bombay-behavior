//! Accepted customer custody and exact worker-assignment reunion.

use core::num::NonZeroU64;
use std::sync::Arc;
use std::time::Instant;

use behavior::{
    ActionItem, ActionItemResult, ChildReport, EstablishedDelivery, EstablishedRecipient,
    ExactDeliveryReason, InterpretItem, Interpretation, InterpretationProgress, InterpreterFault,
    ItemSettlement, Never, Protocol, RecipientAddress, ReportToParent, SettledItem, SourceAction,
};

use super::{FlowId, InterruptionPolicy, Queued, QueuedWork};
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
#[derive(Clone)]
pub struct JobId {
    ordinal: NonZeroU64,
    pool: Arc<()>,
}

impl JobId {
    fn issued(ordinal: NonZeroU64, pool: Arc<()>) -> Self {
        Self { ordinal, pool }
    }

    pub(in crate::templates) const fn ordinal(&self) -> NonZeroU64 {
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

impl PartialEq for JobId {
    fn eq(&self, other: &Self) -> bool {
        self.ordinal == other.ordinal && Arc::ptr_eq(&self.pool, &other.pool)
    }
}

impl Eq for JobId {}

impl core::hash::Hash for JobId {
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
        self.ordinal.hash(state);
        Arc::as_ptr(&self.pool).hash(state);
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
    pub(in crate::templates) const fn issued(payload: Job, authority: CompletionAuthority) -> Self {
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

    pub(in crate::templates) fn into_parts(self) -> (Job, CompletionAuthority) {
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
    pub(in crate::templates) const fn authority(&self) -> &CompletionAuthority {
        &self.authority
    }

    pub(in crate::templates) fn into_parts(self) -> (WorkerResult, CompletionAuthority) {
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

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(in crate::templates) struct AdmissionOrdinal(NonZeroU64);

impl AdmissionOrdinal {
    pub(in crate::templates) const fn from_job(job: &JobId) -> Self {
        Self(job.ordinal())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct AssignmentId(NonZeroU64);

#[derive(Debug)]
pub(in crate::templates) struct AcceptedJobSequence {
    pool: Arc<()>,
    next: Option<NonZeroU64>,
}

impl PartialEq for AcceptedJobSequence {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.pool, &other.pool) && self.next == other.next
    }
}

impl Eq for AcceptedJobSequence {}

impl AcceptedJobSequence {
    pub(in crate::templates) fn new() -> Self {
        Self {
            pool: Arc::new(()),
            next: Some(NonZeroU64::MIN),
        }
    }

    pub(in crate::templates) fn compare(&self, job: &JobId) -> CorrelationMatch {
        if Arc::ptr_eq(&self.pool, &job.pool) {
            CorrelationMatch::Exact
        } else {
            CorrelationMatch::Foreign
        }
    }

    pub(in crate::templates) fn issue(&mut self) -> Option<(JobId, AdmissionOrdinal)> {
        let value = self.next?;
        self.next = value.checked_add(1);
        Some((
            JobId::issued(value, Arc::clone(&self.pool)),
            AdmissionOrdinal(value),
        ))
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(in crate::templates) struct AssignmentSequence {
    next: Option<NonZeroU64>,
}

impl AssignmentSequence {
    pub(in crate::templates) const fn new() -> Self {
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
    pub(in crate::templates) fn assign<Job>(
        &mut self,
        worker: &WorkerAttempt,
        payload: Job,
    ) -> Result<(CompletionCorrelation, Assignment<Job>), Job> {
        let Some(assignment) = self.issue() else {
            return Err(payload);
        };
        let token = Arc::new(());
        let correlation = CompletionCorrelation {
            assignment,
            worker: worker.clone(),
            token: Arc::clone(&token),
        };
        let authority = CompletionAuthority {
            assignment,
            worker: worker.clone(),
            token,
        };
        Ok((correlation, Assignment::issued(payload, authority)))
    }

    /// Move a customer's job into one assignment for `worker`. The customer's
    /// obligation stays with the pool, beside what `Policy` retains.
    ///
    /// # Errors
    ///
    /// Returns the whole job once every assignment identity is issued.
    pub(in crate::templates) fn assign_customer<Policy, Job, Customer>(
        &mut self,
        worker: &WorkerAttempt,
        customer: CustomerJob<Job, Customer>,
    ) -> Result<CustomerAssignment<Policy::Retained, Job, Customer>, CustomerJob<Job, Customer>>
    where
        Policy: InterruptionPolicy<Job>,
    {
        let retained = Policy::retain(&customer.payload);
        let (customer, payload) = customer.exchange(retained);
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

pub(in crate::templates) struct CompletionAuthority {
    assignment: AssignmentId,
    worker: WorkerAttempt,
    token: Arc<()>,
}

#[derive(Clone)]
pub(in crate::templates) struct CompletionCorrelation {
    assignment: AssignmentId,
    worker: WorkerAttempt,
    token: Arc<()>,
}

impl CompletionCorrelation {
    fn compare(&self, authority: &CompletionAuthority) -> CorrelationMatch {
        match (
            self.assignment == authority.assignment,
            self.worker == authority.worker,
            Arc::ptr_eq(&self.token, &authority.token),
        ) {
            (true, true, true) => CorrelationMatch::Exact,
            _ => CorrelationMatch::Foreign,
        }
    }
}

pub(in crate::templates) enum CorrelationMatch {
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
    pub(in crate::templates) fn new(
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
    pub(in crate::templates) fn receipt(&self) -> AssignmentReceipt {
        AssignmentReceipt {
            assignment: self.receipt.assignment,
            worker: self.receipt.worker.clone(),
        }
    }

    /// Recover the exact delivery values inside the owning atomic module.
    #[must_use]
    pub(in crate::templates) fn into_parts(
        self,
    ) -> (EstablishedRecipient<P>, Assignment<Job>, AssignmentReceipt) {
        (self.target, self.assignment, self.receipt)
    }

    pub(in crate::templates) fn returned(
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
pub(in crate::templates) enum AssignmentRefusal {
    Rejected(ExactDeliveryReason),
    Unattempted,
    Corrupt(InterpreterFault),
}

impl AssignmentRefusal {
    /// Restore the settlement this refusal came from.
    pub(in crate::templates) fn settlement<P, Job>(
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
pub(in crate::templates) enum AssignmentSettlement<P, Job>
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
pub(in crate::templates) struct CustomerJob<Job, Customer> {
    pub(in crate::templates) id: JobId,
    pub(in crate::templates) admitted: AdmissionOrdinal,
    pub(in crate::templates) flow: FlowId,
    /// Instant from which the job may no longer be assigned, if any.
    pub(in crate::templates) expires_at: Option<Instant>,
    pub(in crate::templates) payload: Job,
    pub(in crate::templates) customer: Customer,
}

impl<Job, Customer> CustomerJob<Job, Customer> {
    /// Pair the job with the flow it belongs to.
    pub(in crate::templates) const fn in_flow(self) -> Queued<Self> {
        Queued {
            flow: self.flow,
            item: self,
        }
    }

    /// Queue the job again after its worker stopped, to wait until `expires_at`.
    pub(in crate::templates) fn retried<Other>(
        self,
        payload: Other,
        expires_at: Option<Instant>,
    ) -> CustomerJob<Other, Customer> {
        CustomerJob {
            expires_at,
            ..self.exchange(payload).0
        }
    }

    /// Put `payload` in place of the held one and return the latter.
    pub(in crate::templates) fn exchange<Other>(
        self,
        payload: Other,
    ) -> (CustomerJob<Other, Customer>, Job) {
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
pub(in crate::templates) struct CustomerAssignment<Retained, Job, Customer> {
    pub(in crate::templates) customer: CustomerJob<Retained, Customer>,
    pub(in crate::templates) correlation: CompletionCorrelation,
    pub(in crate::templates) assignment: Assignment<Job>,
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

pub(in crate::templates) struct AssignmentShutdown<Retained, Customer, WorkerResult, A>
where
    A: behavior::Address,
{
    pub(in crate::templates) customer: CustomerJob<Retained, Customer>,
    pub(in crate::templates) stopped: Option<crate::ChildStopped<A>>,
    pub(in crate::templates) completion: Option<ChildReport<Completion<WorkerResult>>>,
}

pub(in crate::templates) struct AssignedJob<Retained, Customer, WorkerResult, A>
where
    A: behavior::Address,
{
    pub(in crate::templates) customer: CustomerJob<Retained, Customer>,
    correlation: CompletionCorrelation,
    delivery: AssignmentDelivery<WorkerResult, A>,
}

pub(in crate::templates) enum AssignmentReceiptOutcome<Retained, Customer, WorkerResult, A>
where
    A: behavior::Address,
{
    AwaitingCompletion(AssignedJob<Retained, Customer, WorkerResult, A>),
    JobCompleted {
        customer: CustomerJob<Retained, Customer>,
        result: WorkerResult,
        stopped: Option<crate::ChildStopped<A>>,
    },
    JobInterrupted {
        customer: CustomerJob<Retained, Customer>,
        stopped: crate::ChildStopped<A>,
        late_completion: Option<ChildReport<Completion<WorkerResult>>>,
    },
}

pub(in crate::templates) enum WorkerCompletionOutcome<Retained, Customer, WorkerResult, A>
where
    A: behavior::Address,
{
    AwaitingReceipt(AssignedJob<Retained, Customer, WorkerResult, A>),
    JobCompleted {
        customer: CustomerJob<Retained, Customer>,
        result: WorkerResult,
        stopped: Option<crate::ChildStopped<A>>,
    },
}

pub(in crate::templates) enum AssignmentRejectionOutcome<Job, Customer, WorkerResult, A>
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

pub(in crate::templates) enum WorkerExitOutcome<Retained, Customer, WorkerResult, A>
where
    A: behavior::Address,
{
    AwaitingReceipt(AssignedJob<Retained, Customer, WorkerResult, A>),
    JobInterrupted {
        customer: CustomerJob<Retained, Customer>,
        stopped: crate::ChildStopped<A>,
        late_completion: Option<ChildReport<Completion<WorkerResult>>>,
    },
}

impl<Retained, Customer, WorkerResult, A> AssignedJob<Retained, Customer, WorkerResult, A>
where
    A: behavior::Address,
{
    pub(in crate::templates) fn new(
        customer: CustomerJob<Retained, Customer>,
        correlation: CompletionCorrelation,
    ) -> Self {
        Self {
            customer,
            correlation,
            delivery: AssignmentDelivery::AwaitingReceipt,
        }
    }

    pub(in crate::templates) fn compare_receipt(
        &self,
        receipt: &AssignmentReceipt,
    ) -> CorrelationMatch {
        receipt.compare(&self.correlation)
    }

    pub(in crate::templates) fn compare_completion(
        &self,
        completion: &ChildReport<Completion<WorkerResult>>,
    ) -> CorrelationMatch {
        self.correlation.compare(completion.report.authority())
    }

    pub(in crate::templates) fn shutdown(
        self,
    ) -> AssignmentShutdown<Retained, Customer, WorkerResult, A> {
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

    pub(in crate::templates) fn accept_receipt(
        self,
        receipt: AssignmentReceipt,
    ) -> Result<
        AssignmentReceiptOutcome<Retained, Customer, WorkerResult, A>,
        (Self, AssignmentReceipt),
    > {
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
    pub(in crate::templates) fn accept_rejection<Job>(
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

    pub(in crate::templates) fn accept_completion(
        self,
        completion: ChildReport<Completion<WorkerResult>>,
    ) -> Result<
        WorkerCompletionOutcome<Retained, Customer, WorkerResult, A>,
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

    pub(in crate::templates) fn accept_worker_exit(
        self,
        stopped: crate::ChildStopped<A>,
    ) -> Result<
        WorkerExitOutcome<Retained, Customer, WorkerResult, A>,
        (Self, crate::ChildStopped<A>),
    > {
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

    pub(in crate::templates) fn observed_stop(&self) -> Option<&crate::ChildStopped<A>> {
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
    use std::sync::Arc;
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
    use crate::pool::{FailOnInterruption, FlowId, RetryOnInterruption};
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

    fn customer<Retained>(payload: Retained) -> CustomerJob<Retained, u8> {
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
        let assigned: AssignedJob<_, _, _, MailAddr> = AssignedJob::new(customer(7), correlation);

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
        assert_eq!(customer.payload, 7);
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
        let assigned: AssignedJob<u8, u8, u8, MailAddr> =
            AssignedJob::new(customer(7), correlation);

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
        assert_eq!(customer.payload, 7);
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
        let assigned: AssignedJob<(), u8, u8, MailAddr> =
            AssignedJob::new(customer(()), correlation);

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
        let assigned: AssignedJob<u8, u8, u8, MailAddr> =
            AssignedJob::new(customer(7), correlation);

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
                token: Arc::clone(&correlation.token),
            },
        );
        let completion = reported(&worker, execution.complete(21).into_inner());
        let assigned: AssignedJob<(), u8, u8, MailAddr> =
            AssignedJob::new(customer(()), correlation);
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
    fn a_worker_holds_the_only_copy_under_the_fail_policy() {
        let mut assignments = AssignmentSequence::new();
        let CustomerAssignment {
            customer,
            correlation: _,
            assignment,
        } = assignments
            .assign_customer::<FailOnInterruption, _, _>(
                &worker(),
                customer(SoleCopy(Box::from("job"))),
            )
            .unwrap_or_else(|_| panic!("test assignment correlation is available"));
        let CustomerJob { payload: (), .. } = customer;
        assert_eq!(assignment.payload(), &SoleCopy(Box::from("job")));
    }

    #[test]
    fn the_retry_policy_keeps_an_equal_copy() {
        let mut assignments = AssignmentSequence::new();
        let assigned = assignments
            .assign_customer::<RetryOnInterruption, _, _>(&worker(), customer(7_u8))
            .unwrap_or_else(|_| panic!("test assignment correlation is available"));
        assert_eq!(assigned.customer.payload, 7);
        assert_eq!(assigned.assignment.payload(), &7);
    }

    #[test]
    fn ids_exhausted_returns_the_job() {
        let mut assignments = AssignmentSequence::with_one_remaining();
        assert!(
            assignments
                .assign_customer::<FailOnInterruption, _, _>(&worker(), customer(1_u8))
                .is_ok()
        );
        let customer = customer(SoleCopy(Box::from("job")));
        let id = customer.id.clone();
        let Err(returned) =
            assignments.assign_customer::<FailOnInterruption, _, _>(&worker(), customer)
        else {
            panic!("no assignment identity remains")
        };
        assert_eq!(returned.id, id);
        assert_eq!(returned.payload, SoleCopy(Box::from("job")));
        assert_eq!(returned.customer, 9);
    }
}
