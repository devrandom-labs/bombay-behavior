//! FIFO-only queued customer ownership.

use std::time::Instant;

use crate::templates::pool::assignment::{AdmissionOrdinal, CustomerJob};
use crate::templates::pool::{Queued, QueuedWork};

pub(super) struct QueuedJob<Role, Job, Customer> {
    pub(super) customer: CustomerJob<Job, Customer>,
    pub(super) assigned_role: Option<Role>,
}

impl<Role, Job, Customer> QueuedJob<Role, Job, Customer> {
    /// Pair the job with the flow it belongs to.
    pub(super) const fn in_flow(self) -> Queued<Self> {
        Queued {
            flow: self.customer.flow,
            item: self,
        }
    }
}

impl<Role, Job, Customer> QueuedWork for QueuedJob<Role, Job, Customer> {
    fn admission_ordinal(&self) -> AdmissionOrdinal {
        self.customer.admission_ordinal()
    }

    fn expires_at(&self) -> Option<Instant> {
        self.customer.expires_at()
    }
}
