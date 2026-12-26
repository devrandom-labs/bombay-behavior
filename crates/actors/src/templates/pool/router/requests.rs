//! Keyed-pool request order.

/// Named keyed-pool request lanes in their declared interpretation order.
#[doc(hidden)]
#[derive(behavior_macros::Sends)]
pub struct KeyedRequests<
    WorkerObservations,
    WorkerInitializations,
    WorkerStartups,
    CustomerOutcomes,
    BindingReplies,
    WorkerAssignments,
    WorkerPreparations,
    RestartSchedules,
    WorkerShutdowns,
    Lifecycle,
    Diagnostics,
> {
    pub worker_observations: WorkerObservations,
    pub worker_initializations: WorkerInitializations,
    pub worker_startups: WorkerStartups,
    pub customer_outcomes: CustomerOutcomes,
    pub binding_replies: BindingReplies,
    pub worker_assignments: WorkerAssignments,
    pub worker_preparations: WorkerPreparations,
    pub restart_schedules: RestartSchedules,
    pub worker_shutdowns: WorkerShutdowns,
    pub lifecycle: Lifecycle,
    pub diagnostics: Diagnostics,
}
