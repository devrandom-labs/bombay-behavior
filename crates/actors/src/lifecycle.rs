//! Lifecycle observation, graceful shutdown, and actor-graph drain policies.

use core::mem;
use core::time::Duration;

use behavior::{
    ActionItemResult, Actions, Address, Behavior, BehaviorActed, BirthMode, EndpointAddress,
    EventLayer, InterpreterRequests, ItemSettlement, NoSends, SendEffects, SendLayer, SettledItem,
    Step,
};

use crate::protocol::timer::ScheduleKey;
use crate::protocol::{ObservationProvenance, ShutdownRequested};
use crate::{
    CancelObservation, EstablishedObservation, ObservationAuthority, ObservationOperation,
    ObservationRejection, ObservationRelationship, ObserveEstablished, ScheduleAfter, TimerElapsed,
    TimerGeneration, TimerId,
};

/// Complete consumption phase of one exact terminal observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminationObservation {
    /// The exact request is retained for emission or awaits its first response.
    Requested,
    /// The configured peer's terminal report has not been accepted.
    Observing,
    /// One matching terminal report was accepted and cannot be accepted again.
    Observed,
    /// The exact observation relationship was cancelled before termination.
    Cancelled,
    /// The exact observation operation was rejected.
    Rejected {
        operation: ObservationOperation,
        reason: ObservationRejection,
    },
}

/// Exact rejection from the observation wrapper.
#[derive(thiserror::Error)]
pub enum TerminationMonitorError<E, Report> {
    /// The wrapped behavior rejected its own event.
    #[error("wrapped behavior rejected its event")]
    Inner(#[source] E),
    /// A returned observation report does not belong to the current phase or
    /// configured relationship.
    #[error("observation report does not match the active relationship phase")]
    UnexpectedReport {
        observation: TerminationObservation,
        report: Report,
    },
}

impl<E: core::fmt::Debug, Report> core::fmt::Debug for TerminationMonitorError<E, Report> {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Inner(error) => formatter.debug_tuple("Inner").field(error).finish(),
            Self::UnexpectedReport { observation, .. } => formatter
                .debug_struct("UnexpectedReport")
                .field("observation", observation)
                .field("report", &"<retained>")
                .finish(),
        }
    }
}

/// Action-producing reaction to the matching exact terminal report.
///
/// The value is always [`EstablishedObservation::Stopped`]. The complete enum
/// keeps the protocol and correlation visible in the callback type without
/// introducing a parallel terminal payload.
pub type EstablishedTerminationReaction<B, P> = fn(
    &mut B,
    EstablishedObservation<P>,
) -> Actions<
    behavior::BehaviorAddr<B>,
    <B as Behavior>::Ph,
    <B as Behavior>::Sends,
    <B as Behavior>::Birth,
>;

enum EstablishedTermination<P>
where
    P: behavior::Protocol,
    P::Addr: behavior::RecipientAddress,
{
    Unissued(ObserveEstablished<P>),
    Requested { provenance: ObservationProvenance },
    Observing(ObservationAuthority<P>),
    CancelPending(ObservationRelationship<P>),
    CancelRejectedWaiting(CancelObservation<P>),
    StoppedAwaitingCancel(ObservationRelationship<P>),
    ObserveRejected(ObserveEstablished<P>),
    Stopped,
    StoppedWithCancelRejected(CancelObservation<P>),
    Cancelled,
}

/// Exact-endpoint termination observation policy and its one current value.
pub struct EstablishedTerminationTarget<B: Behavior, P>
where
    P: behavior::Protocol<Addr = behavior::BehaviorAddr<B>>,
    behavior::BehaviorAddr<B>: EndpointAddress,
{
    observation: EstablishedTermination<P>,
    react: EstablishedTerminationReaction<B, P>,
}

impl<B, P> EstablishedTerminationTarget<B, P>
where
    B: Behavior,
    P: behavior::Protocol<Addr = behavior::BehaviorAddr<B>>,
    behavior::BehaviorAddr<B>: EndpointAddress,
{
    /// Transfer the one current grant into a typed cancellation request.
    /// The caller must return that request in its owning Actions lane.
    #[must_use]
    pub fn take_cancellation(&mut self) -> Option<CancelObservation<P>> {
        match mem::replace(&mut self.observation, EstablishedTermination::Cancelled) {
            EstablishedTermination::Observing(authority) => {
                self.observation =
                    EstablishedTermination::CancelPending(authority.relationship().clone());
                Some(CancelObservation::new(authority))
            }
            unchanged => {
                self.observation = unchanged;
                None
            }
        }
    }

    /// Recover the whole rejected start or return every current target value.
    pub fn into_rejected_observe(
        self,
    ) -> Result<(ObserveEstablished<P>, ObservationRejection), Self> {
        match self {
            Self {
                observation: EstablishedTermination::ObserveRejected(request),
                ..
            } => Ok((request, ObservationRejection::IdAlreadyBound)),
            other => Err(other),
        }
    }

    /// Recover the whole rejected cancellation or return the current target.
    pub fn into_rejected_cancel(
        self,
    ) -> Result<(CancelObservation<P>, ObservationRejection), Self> {
        match self {
            Self {
                observation:
                    EstablishedTermination::CancelRejectedWaiting(request)
                    | EstablishedTermination::StoppedWithCancelRejected(request),
                ..
            } => Ok((request, ObservationRejection::NotObserved)),
            other => Err(other),
        }
    }

    fn request_once(&mut self) -> Option<ObserveEstablished<P>> {
        match mem::replace(&mut self.observation, EstablishedTermination::Cancelled) {
            EstablishedTermination::Unissued(request) => {
                self.observation = EstablishedTermination::Requested {
                    provenance: request.provenance(),
                };
                Some(request)
            }
            unchanged => {
                self.observation = unchanged;
                None
            }
        }
    }

    fn current_observation(&self) -> TerminationObservation {
        match &self.observation {
            EstablishedTermination::Unissued(_) | EstablishedTermination::Requested { .. } => {
                TerminationObservation::Requested
            }
            EstablishedTermination::Observing(_)
            | EstablishedTermination::CancelPending(_)
            | EstablishedTermination::CancelRejectedWaiting(..) => {
                TerminationObservation::Observing
            }
            EstablishedTermination::Stopped
            | EstablishedTermination::StoppedAwaitingCancel(_)
            | EstablishedTermination::StoppedWithCancelRejected(..) => {
                TerminationObservation::Observed
            }
            EstablishedTermination::Cancelled => TerminationObservation::Cancelled,
            EstablishedTermination::ObserveRejected(_) => TerminationObservation::Rejected {
                operation: ObservationOperation::Start,
                reason: ObservationRejection::IdAlreadyBound,
            },
        }
    }

    fn accept_report(
        &mut self,
        inner: &mut B,
        report: EstablishedObservation<P>,
    ) -> Result<
        Actions<behavior::BehaviorAddr<B>, B::Ph, B::Sends, B::Birth>,
        EstablishedObservation<P>,
    > {
        match report {
            EstablishedObservation::Started { authority } => match &self.observation {
                EstablishedTermination::Requested { provenance }
                    if authority.relationship().provenance() == *provenance =>
                {
                    self.observation = EstablishedTermination::Observing(authority);
                    Ok(Actions::cont())
                }
                _ => Err(EstablishedObservation::Started { authority }),
            },
            EstablishedObservation::ObserveRejected { request, reason } => {
                match &self.observation {
                    EstablishedTermination::Requested { provenance }
                        if reason == ObservationRejection::IdAlreadyBound
                            && request.provenance() == *provenance =>
                    {
                        self.observation = EstablishedTermination::ObserveRejected(request);
                        Ok(Actions::cont())
                    }
                    _ => Err(EstablishedObservation::ObserveRejected { request, reason }),
                }
            }
            EstablishedObservation::CancelRejected { request, reason } => match &self.observation {
                EstablishedTermination::CancelPending(expected)
                    if reason == ObservationRejection::NotObserved
                        && expected == request.relationship() =>
                {
                    self.observation = EstablishedTermination::CancelRejectedWaiting(request);
                    Ok(Actions::cont())
                }
                EstablishedTermination::StoppedAwaitingCancel(expected)
                    if reason == ObservationRejection::NotObserved
                        && expected == request.relationship() =>
                {
                    self.observation = EstablishedTermination::StoppedWithCancelRejected(request);
                    Ok(Actions::cont())
                }
                _ => Err(EstablishedObservation::CancelRejected { request, reason }),
            },
            EstablishedObservation::Cancelled { relationship } => match &self.observation {
                EstablishedTermination::CancelPending(expected) if expected == &relationship => {
                    self.observation = EstablishedTermination::Cancelled;
                    Ok(Actions::cont())
                }
                _ => Err(EstablishedObservation::Cancelled { relationship }),
            },
            EstablishedObservation::Stopped {
                relationship,
                outcome,
                at,
            } => {
                let next =
                    match mem::replace(&mut self.observation, EstablishedTermination::Stopped) {
                        EstablishedTermination::Observing(authority)
                            if authority.relationship() == &relationship =>
                        {
                            EstablishedTermination::Stopped
                        }
                        EstablishedTermination::CancelPending(expected)
                            if expected == relationship =>
                        {
                            EstablishedTermination::StoppedAwaitingCancel(expected)
                        }
                        EstablishedTermination::CancelRejectedWaiting(request)
                            if request.relationship() == &relationship =>
                        {
                            EstablishedTermination::StoppedWithCancelRejected(request)
                        }
                        unchanged => {
                            self.observation = unchanged;
                            return Err(EstablishedObservation::Stopped {
                                relationship,
                                outcome,
                                at,
                            });
                        }
                    };
                self.observation = next;
                // Every still-owned rejection is already in the genuine next
                // state before an application callback may consume/panic.
                Ok((self.react)(
                    inner,
                    EstablishedObservation::Stopped {
                        relationship,
                        outcome,
                        at,
                    },
                ))
            }
        }
    }
}

/// Observe one exact peer endpoint and apply its terminal report to complete
/// behavior actions.
///
/// The reaction returns the wrapped behavior's full [`Actions`]. Cleanup
/// communications, lifecycle publication, fresh creations, and termination
/// therefore remain explicit behavior decisions. The runtime delivers the
/// typed [`EstablishedObservation`] report through the interpreter-request
/// return path. Reactions are infallible because they receive mutable access
/// to `B`: a fallible callback could change `B` and then reject the same
/// report, violating transition atomicity. Ordinary delegated `B` transitions
/// retain `B::Error`.
///
/// ```compile_fail,E0308
/// # #[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// # struct Addr(u64);
/// # impl behavior::Address for Addr { type Nonce = u64; }
/// # #[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// # struct Endpoint;
/// # impl behavior::EndpointAddress for Addr {
/// #   type Established<P> = Endpoint where P: behavior::Protocol<Addr = Self>;
/// #   type Installed<B> = Endpoint where B: behavior::Behavior<Protocol: behavior::Protocol<Addr = Self>>;
/// #   fn recipient<B>(_: &Endpoint) -> Endpoint where B: behavior::Behavior<Protocol: behavior::Protocol<Addr = Self>> { Endpoint }
/// #   fn address<P>(_: &Endpoint) -> Self where P: behavior::Protocol<Addr = Self> { Addr(0) }
/// # }
/// # struct App;
/// # impl behavior::Protocol for App { type Addr = Addr; type Msg = (); }
/// # impl behavior::Behavior for App {
/// #   type Protocol = Self; type Event = behavior::User<Addr, ()>; type Sends = Vec<behavior::Never>;
/// #   type Ph = behavior::Never; type Error = behavior::Never; type Birth = behavior::NoBirths;
/// #   fn transition(&mut self, _: behavior::ActiveTurn, _: Self::Event) -> behavior::BehaviorActed<Self> { Ok(behavior::Actions::cont()) }
/// # }
/// fn fallible(_: &mut App, _: behavior_actors::EstablishedObservation<App>) -> behavior::BehaviorActed<App> {
///     Ok(behavior::Actions::cont())
/// }
/// let request = behavior_actors::ObserveEstablished::<App>::new(
///     behavior_actors::ObservationId(1),
///     behavior::EstablishedRecipient::issued(Endpoint),
/// );
/// let _ = behavior_actors::EstablishedTerminationMonitor::established(App, request, fallible);
/// ```
pub struct EstablishedTerminationMonitor<B: Behavior, P>
where
    P: behavior::Protocol<Addr = behavior::BehaviorAddr<B>>,
    behavior::BehaviorAddr<B>: EndpointAddress,
{
    inner: B,
    target: EstablishedTerminationTarget<B, P>,
}

type EstablishedTerminationActions<B, P> = Actions<
    behavior::BehaviorAddr<B>,
    <B as Behavior>::Ph,
    SendLayer<InterpreterRequests<ObserveEstablished<P>>, <B as Behavior>::Sends>,
    <B as Behavior>::Birth,
>;

impl<B, P> EstablishedTerminationMonitor<B, P>
where
    B: Behavior,
    P: behavior::Protocol<Addr = behavior::BehaviorAddr<B>>,
    behavior::BehaviorAddr<B>: EndpointAddress,
{
    #[must_use]
    pub fn established(
        inner: B,
        request: ObserveEstablished<P>,
        react: EstablishedTerminationReaction<B, P>,
    ) -> Self {
        Self {
            inner,
            target: EstablishedTerminationTarget {
                observation: EstablishedTermination::Unissued(request),
                react,
            },
        }
    }

    /// Transfer the target's one cancellation request for an enclosing Actions lane.
    #[must_use]
    pub fn take_cancellation(&mut self) -> Option<CancelObservation<P>> {
        self.target.take_cancellation()
    }

    /// Return whether this monitor awaits or has consumed its terminal report.
    #[must_use]
    pub fn observation(&self) -> TerminationObservation {
        self.target.current_observation()
    }

    /// Recover the exact inner behavior and sole current observation target.
    #[must_use]
    pub fn into_parts(self) -> (B, EstablishedTerminationTarget<B, P>) {
        (self.inner, self.target)
    }

    fn wrap(
        actions: Actions<behavior::BehaviorAddr<B>, B::Ph, B::Sends, B::Birth>,
        observations: InterpreterRequests<ObserveEstablished<P>>,
    ) -> EstablishedTerminationActions<B, P> {
        actions.map_sends(|inner| SendLayer::new(observations, inner))
    }
}

impl<B, P> behavior::BehaviorBase for EstablishedTerminationMonitor<B, P>
where
    B: Behavior + behavior::BehaviorBase,
    P: behavior::Protocol<Addr = behavior::BehaviorAddr<B>>,
    behavior::BehaviorAddr<B>: EndpointAddress,
{
    type Base = B::Base;

    fn base(&self) -> &Self::Base {
        self.inner.base()
    }
}

impl<B, P> crate::StashStatus for EstablishedTerminationMonitor<B, P>
where
    B: Behavior + crate::StashStatus,
    P: behavior::Protocol<Addr = behavior::BehaviorAddr<B>>,
    behavior::BehaviorAddr<B>: EndpointAddress,
{
    fn stashed_messages(&self) -> usize {
        self.inner.stashed_messages()
    }
}

impl<B, P, A, Ph, Sends, Br> Behavior for EstablishedTerminationMonitor<B, P>
where
    A: EndpointAddress,
    P: behavior::Protocol<Addr = A>,
    Sends: SendEffects + behavior::SendsFor<B::Event>,
    Br: BirthMode,
    B: Behavior<Ph = Ph, Sends = Sends, Birth = Br>,
    B::Protocol: behavior::Protocol<Addr = A>,
{
    type Protocol = B::Protocol;
    type Event = EventLayer<EstablishedObservation<P>, B::Event>;
    type Sends = SendLayer<InterpreterRequests<ObserveEstablished<P>>, Sends>;
    type Ph = Ph;
    type Error = TerminationMonitorError<B::Error, EstablishedObservation<P>>;
    type Birth = Br;

    fn init(&mut self, _: behavior::InitializationTurn) -> BehaviorActed<Self> {
        let actions =
            behavior::initialize(&mut self.inner).map_err(TerminationMonitorError::Inner)?;
        Ok(Self::wrap(
            actions,
            match self.target.request_once() {
                Some(request) => InterpreterRequests::one(request),
                None => InterpreterRequests::empty(),
            },
        ))
    }

    fn transition(&mut self, _: behavior::ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Owned(report) => {
                let actions =
                    self.target
                        .accept_report(&mut self.inner, report)
                        .map_err(|report| TerminationMonitorError::UnexpectedReport {
                            observation: self.target.current_observation(),
                            report,
                        })?;
                Ok(Self::wrap(actions, InterpreterRequests::empty()))
            }
            EventLayer::Inner(event) => behavior::delegate_transition(&mut self.inner, event)
                .map(|actions| Self::wrap(actions, InterpreterRequests::empty()))
                .map_err(TerminationMonitorError::Inner),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;
    use crate::runtime_address::{RuntimeAddr, exact};
    use crate::{
        Activate as _, Crash, Exit, ObservationId, StashRoute, StashStatus as _, UnlimitedStash,
    };
    use behavior::{
        Births, CreateChild, CreationId, CreationSequence, Creations, Never, Step, User,
    };

    fn worker_creation() -> CreationId {
        CreationSequence::new()
            .issue()
            .expect("the first worker creation ID exists")
    }

    struct Probe;

    impl behavior::BehaviorBase for Probe {
        type Base = Self;

        fn base(&self) -> &Self {
            self
        }
    }

    impl behavior::Protocol for Probe {
        type Addr = RuntimeAddr;
        type Msg = u8;
    }

    impl Behavior for Probe {
        type Protocol = Self;
        type Event = User<RuntimeAddr, u8>;
        type Sends = Vec<u8>;
        type Ph = Never;
        type Error = Never;
        type Birth = Births<()>;

        fn init(&mut self, _: behavior::InitializationTurn) -> BehaviorActed<Self> {
            Ok(Actions::send(vec![1]))
        }

        fn transition(
            &mut self,
            _: behavior::ActiveTurn,
            event: Self::Event,
        ) -> BehaviorActed<Self> {
            Ok(Actions::send(vec![event.message]))
        }
    }

    #[allow(
        clippy::needless_pass_by_value,
        reason = "the reaction contract transfers ownership of the complete terminal report"
    )]
    fn reap(
        _: &mut Probe,
        stopped: EstablishedObservation<Probe>,
    ) -> Actions<RuntimeAddr, Never, Vec<u8>, Births<()>> {
        let EstablishedObservation::Stopped { outcome, .. } = stopped else {
            panic!("reaction receives only the matching Stopped report");
        };
        assert_eq!(outcome, Err(Crash::Panicked));
        Actions::new(
            vec![9],
            Creations::one(CreateChild::birth(worker_creation(), ())),
            Step::Continue,
        )
    }

    #[test]
    fn matching_terminal_report_preserves_complete_reaction_actions_and_base_projection() {
        let (peer, _probe) = exact::<Probe>(4);
        let request = ObserveEstablished::new(ObservationId(11), peer);
        let monitor = EstablishedTerminationMonitor::established(Probe, request, reap);
        assert_eq!(monitor.observation(), TerminationObservation::Requested);
        let _: &Probe = behavior::BehaviorBase::base(&monitor);

        let initialized = monitor.initialize().unwrap();
        assert_eq!(initialized.actions.sends.inner, [1]);
        let mut requests = initialized.actions.sends.owned.into_requests();
        assert_eq!(requests.len(), 1);
        let issued = requests.pop().unwrap();
        assert_eq!(issued.id(), ObservationId(11));

        let mut active = initialized.behavior;
        let authority = ObservationAuthority::issued(issued);
        let relationship = authority.relationship().clone();
        let started = active
            .on_path(EstablishedObservation::started(authority))
            .unwrap();
        assert!(started.sends.inner.is_empty());
        assert!(started.sends.owned.is_empty());
        assert_eq!(
            active.definition().observation(),
            TerminationObservation::Observing
        );

        let at = Instant::now();
        let actions = active
            .on_path(EstablishedObservation::stopped(
                relationship.clone(),
                Err(Crash::Panicked),
                at,
            ))
            .unwrap();
        assert_eq!(actions.sends.inner, [9]);
        assert!(actions.sends.owned.is_empty());
        assert_eq!(
            actions.creates,
            Creations::one(CreateChild::birth(worker_creation(), ()))
        );
        assert!(matches!(actions.become_, Step::Continue));
        assert_eq!(
            active.definition().observation(),
            TerminationObservation::Observed
        );

        let duplicate = EstablishedObservation::stopped(relationship, Ok(Exit::Normal), at);
        let rejected = active.on_path(duplicate);
        assert!(matches!(
            rejected,
            Err(TerminationMonitorError::UnexpectedReport {
                observation: TerminationObservation::Observed,
                report: EstablishedObservation::Stopped {
                    outcome: Ok(Exit::Normal),
                    ..
                },
            })
        ));
    }

    #[test]
    fn unmatched_reports_preserve_state_and_stash_status_delegates() {
        let (peer, _probe) = exact::<Probe>(4);
        let (foreign_peer, _foreign_probe) = exact::<Probe>(5);
        let request = ObserveEstablished::new(ObservationId(17), peer);
        let stashed = UnlimitedStash::new(Probe, |_, msg| {
            if *msg == 0 {
                StashRoute::Stash
            } else {
                StashRoute::Deliver
            }
        });
        let monitor = EstablishedTerminationMonitor::established(stashed, request, |_, _| {
            Actions::send(vec![9])
        });
        assert_eq!(monitor.stashed_messages(), 0);
        let mut initialized = monitor.initialize().unwrap();
        let mut requests = initialized.actions.sends.owned.into_requests();
        let issued = requests.pop().unwrap();

        let held = initialized.behavior.receive(RuntimeAddr(0), 0).unwrap();
        assert!(held.sends.inner.is_empty());
        assert_eq!(initialized.behavior.stashed(), 1);
        let delivered = initialized.behavior.receive(RuntimeAddr(0), 7).unwrap();
        assert_eq!(delivered.sends.inner, [7]);

        let foreign_request = ObserveEstablished::new(ObservationId(99), foreign_peer);
        let foreign_authority = ObservationAuthority::issued(foreign_request);
        let foreign_started = initialized
            .behavior
            .on_path(EstablishedObservation::started(foreign_authority));
        assert!(matches!(
            foreign_started,
            Err(TerminationMonitorError::UnexpectedReport {
                observation: TerminationObservation::Requested,
                report: EstablishedObservation::Started { .. },
            })
        ));

        let authority = ObservationAuthority::issued(issued);
        let started = initialized
            .behavior
            .on_path(EstablishedObservation::started(authority))
            .unwrap();
        assert!(started.sends.owned.is_empty());
    }

    #[test]
    fn error_debug_formats_inner_and_redacts_retained_report() {
        let inner: TerminationMonitorError<u8, u8> = TerminationMonitorError::Inner(7);
        assert_eq!(format!("{inner:?}"), "Inner(7)");

        let unexpected: TerminationMonitorError<u8, u8> =
            TerminationMonitorError::UnexpectedReport {
                observation: TerminationObservation::Cancelled,
                report: 9,
            };
        assert_eq!(
            format!("{unexpected:?}"),
            "UnexpectedReport { observation: Cancelled, report: \"<retained>\" }"
        );
    }

    #[test]
    fn observe_rejection_requires_matching_correlation_and_id_already_bound_reason() {
        let (peer, _probe) = exact::<Probe>(21);
        let (foreign_peer, _foreign_probe) = exact::<Probe>(22);
        let mut monitor = EstablishedTerminationMonitor::established(
            Probe,
            ObserveEstablished::new(ObservationId(31), peer),
            reap,
        );
        let initialized = behavior::initialize(&mut monitor).unwrap();
        let mut requests = initialized.sends.owned.into_requests();
        let issued = requests.pop().unwrap();

        let foreign_request = ObserveEstablished::new(ObservationId(31), foreign_peer);
        let foreign_rejected = behavior::delegate_transition(
            &mut monitor,
            EventLayer::Owned(EstablishedObservation::observe_rejected(
                foreign_request,
                ObservationRejection::IdAlreadyBound,
            )),
        );
        assert!(matches!(
            foreign_rejected,
            Err(TerminationMonitorError::UnexpectedReport {
                observation: TerminationObservation::Requested,
                report: EstablishedObservation::ObserveRejected { .. },
            })
        ));

        let wrong_reason = behavior::delegate_transition(
            &mut monitor,
            EventLayer::Owned(EstablishedObservation::observe_rejected(
                issued,
                ObservationRejection::NotObserved,
            )),
        );
        let Err(TerminationMonitorError::UnexpectedReport {
            observation: TerminationObservation::Requested,
            report:
                EstablishedObservation::ObserveRejected {
                    request: recovered_issued,
                    reason: ObservationRejection::NotObserved,
                },
        }) = wrong_reason
        else {
            panic!("ObserveRejected with NotObserved must be refused");
        };

        let accepted = behavior::delegate_transition(
            &mut monitor,
            EventLayer::Owned(EstablishedObservation::observe_rejected(
                recovered_issued,
                ObservationRejection::IdAlreadyBound,
            )),
        )
        .unwrap();
        assert!(accepted.sends.inner.is_empty());
        assert_eq!(
            monitor.observation(),
            TerminationObservation::Rejected {
                operation: ObservationOperation::Start,
                reason: ObservationRejection::IdAlreadyBound,
            }
        );
        let (_probe_actor, target) = monitor.into_parts();
        let (rejected_request, reason) = target
            .into_rejected_observe()
            .unwrap_or_else(|_| panic!("rejected observe is retained"));
        assert_eq!(rejected_request.id(), ObservationId(31));
        assert_eq!(reason, ObservationRejection::IdAlreadyBound);
    }

    #[test]
    fn foreign_relationships_and_mismatched_cancel_reasons_are_refused_in_every_phase() {
        let (peer, _probe) = exact::<Probe>(41);
        let (foreign_peer, _foreign_probe) = exact::<Probe>(42);
        let foreign_authority =
            ObservationAuthority::issued(ObserveEstablished::new(ObservationId(41), foreign_peer));
        let foreign_relationship = foreign_authority.relationship().clone();
        let foreign_cancel = CancelObservation::new(foreign_authority);
        let at = Instant::now();

        // Phase 1: Observing rejects foreign Stopped, CancelPending rejects foreign Stopped,
        // foreign Cancelled, wrong-reason CancelRejected, and foreign CancelRejected;
        // CancelRejectedWaiting rejects foreign Stopped.
        let mut monitor = EstablishedTerminationMonitor::established(
            Probe,
            ObserveEstablished::new(ObservationId(41), peer.clone()),
            reap,
        );
        let init_actions = behavior::initialize(&mut monitor).unwrap();
        let mut requests = init_actions.sends.owned.into_requests();
        let authority = ObservationAuthority::issued(requests.pop().unwrap());
        let relationship = authority.relationship().clone();
        let _started = behavior::delegate_transition(
            &mut monitor,
            EventLayer::Owned(EstablishedObservation::started(authority)),
        )
        .unwrap();

        let foreign_stop_observing = behavior::delegate_transition(
            &mut monitor,
            EventLayer::Owned(EstablishedObservation::stopped(
                foreign_relationship.clone(),
                Err(Crash::Panicked),
                at,
            )),
        );
        assert!(matches!(
            foreign_stop_observing,
            Err(TerminationMonitorError::UnexpectedReport {
                observation: TerminationObservation::Observing,
                report: EstablishedObservation::Stopped { .. },
            })
        ));

        let own_cancel = monitor.take_cancellation().expect("observing owns grant");

        let foreign_stop_cancel_pending = behavior::delegate_transition(
            &mut monitor,
            EventLayer::Owned(EstablishedObservation::stopped(
                foreign_relationship.clone(),
                Err(Crash::Panicked),
                at,
            )),
        );
        assert!(matches!(
            foreign_stop_cancel_pending,
            Err(TerminationMonitorError::UnexpectedReport {
                observation: TerminationObservation::Observing,
                report: EstablishedObservation::Stopped { .. },
            })
        ));

        let foreign_cancelled_res = behavior::delegate_transition(
            &mut monitor,
            EventLayer::Owned(EstablishedObservation::cancelled(foreign_cancel)),
        );
        assert!(matches!(
            foreign_cancelled_res,
            Err(TerminationMonitorError::UnexpectedReport {
                observation: TerminationObservation::Observing,
                report: EstablishedObservation::Cancelled { .. },
            })
        ));

        let (foreign_peer_b, _fp_b) = exact::<Probe>(43);
        let foreign_cancel_b = CancelObservation::new(ObservationAuthority::issued(
            ObserveEstablished::new(ObservationId(41), foreign_peer_b),
        ));
        let foreign_cancel_rej = behavior::delegate_transition(
            &mut monitor,
            EventLayer::Owned(EstablishedObservation::cancel_rejected(
                foreign_cancel_b,
                ObservationRejection::NotObserved,
            )),
        );
        let Err(TerminationMonitorError::UnexpectedReport {
            observation: TerminationObservation::Observing,
            report:
                EstablishedObservation::CancelRejected {
                    request: foreign_cancel_b,
                    ..
                },
        }) = foreign_cancel_rej
        else {
            panic!("foreign CancelRejected in CancelPending must be refused");
        };

        let wrong_reason_pending = behavior::delegate_transition(
            &mut monitor,
            EventLayer::Owned(EstablishedObservation::cancel_rejected(
                own_cancel,
                ObservationRejection::IdAlreadyBound,
            )),
        );
        let Err(TerminationMonitorError::UnexpectedReport {
            observation: TerminationObservation::Observing,
            report:
                EstablishedObservation::CancelRejected {
                    request: own_cancel,
                    reason: ObservationRejection::IdAlreadyBound,
                },
        }) = wrong_reason_pending
        else {
            panic!("IdAlreadyBound on CancelRejected in CancelPending must be refused");
        };

        let _accepted_cancel_rej = behavior::delegate_transition(
            &mut monitor,
            EventLayer::Owned(EstablishedObservation::cancel_rejected(
                own_cancel,
                ObservationRejection::NotObserved,
            )),
        )
        .unwrap();

        let foreign_stop_waiting = behavior::delegate_transition(
            &mut monitor,
            EventLayer::Owned(EstablishedObservation::stopped(
                foreign_relationship,
                Err(Crash::Panicked),
                at,
            )),
        );
        assert!(matches!(
            foreign_stop_waiting,
            Err(TerminationMonitorError::UnexpectedReport {
                observation: TerminationObservation::Observing,
                report: EstablishedObservation::Stopped { .. },
            })
        ));

        let matching_stop = behavior::delegate_transition(
            &mut monitor,
            EventLayer::Owned(EstablishedObservation::stopped(
                relationship,
                Err(Crash::Panicked),
                at,
            )),
        )
        .unwrap();
        assert_eq!(matching_stop.sends.inner, [9]);
        assert_eq!(monitor.observation(), TerminationObservation::Observed);

        // Phase 2: StoppedAwaitingCancel rejects foreign CancelRejected and wrong-reason CancelRejected.
        let mut monitor_b = EstablishedTerminationMonitor::established(
            Probe,
            ObserveEstablished::new(ObservationId(51), peer),
            reap,
        );
        let init_b = behavior::initialize(&mut monitor_b).unwrap();
        let mut requests_b = init_b.sends.owned.into_requests();
        let authority_b = ObservationAuthority::issued(requests_b.pop().unwrap());
        let relationship_b = authority_b.relationship().clone();
        let _started_b = behavior::delegate_transition(
            &mut monitor_b,
            EventLayer::Owned(EstablishedObservation::started(authority_b)),
        )
        .unwrap();
        let cancel_b = monitor_b.take_cancellation().expect("observing owns grant");
        let _stopped_b = behavior::delegate_transition(
            &mut monitor_b,
            EventLayer::Owned(EstablishedObservation::stopped(
                relationship_b,
                Err(Crash::Panicked),
                at,
            )),
        )
        .unwrap();

        let foreign_after_stop = behavior::delegate_transition(
            &mut monitor_b,
            EventLayer::Owned(EstablishedObservation::cancel_rejected(
                foreign_cancel_b,
                ObservationRejection::NotObserved,
            )),
        );
        assert!(matches!(
            foreign_after_stop,
            Err(TerminationMonitorError::UnexpectedReport {
                observation: TerminationObservation::Observed,
                report: EstablishedObservation::CancelRejected { .. },
            })
        ));

        let wrong_reason_after_stop = behavior::delegate_transition(
            &mut monitor_b,
            EventLayer::Owned(EstablishedObservation::cancel_rejected(
                cancel_b,
                ObservationRejection::IdAlreadyBound,
            )),
        );
        let Err(TerminationMonitorError::UnexpectedReport {
            observation: TerminationObservation::Observed,
            report:
                EstablishedObservation::CancelRejected {
                    request: cancel_b,
                    reason: ObservationRejection::IdAlreadyBound,
                },
        }) = wrong_reason_after_stop
        else {
            panic!("IdAlreadyBound on CancelRejected in StoppedAwaitingCancel must be refused");
        };

        let _accepted_after_stop = behavior::delegate_transition(
            &mut monitor_b,
            EventLayer::Owned(EstablishedObservation::cancel_rejected(
                cancel_b,
                ObservationRejection::NotObserved,
            )),
        )
        .unwrap();
        let (_probe_b, target_b) = monitor_b.into_parts();
        let (recovered_cancel, reason) = target_b
            .into_rejected_cancel()
            .unwrap_or_else(|_| panic!("rejected cancel retained after stop"));
        assert_eq!(recovered_cancel.id(), ObservationId(51));
        assert_eq!(reason, ObservationRejection::NotObserved);
    }
}

/// Internal event sum of a behavior that supports graceful shutdown.
pub type ShutdownEvent<E> = EventLayer<ShutdownRequested, E>;

/// Stop normally when the shutdown lane is received.
pub struct StopOnShutdown<B> {
    inner: B,
}

impl<B> StopOnShutdown<B> {
    /// Wrap `inner` so the first typed shutdown request stops it normally.
    /// This wrapper owns every shutdown request it adds. It therefore composes
    /// over any behavior without requiring the inner event algebra to already
    /// accept shutdown. When shutdown wrappers are nested, the outermost
    /// wrapper owns the request.
    #[must_use]
    pub const fn new(inner: B) -> Self {
        Self { inner }
    }

    /// Recover the original wrapped behavior after this wrapper is consumed.
    #[must_use]
    pub fn into_inner(self) -> B {
        self.inner
    }
}

impl<B: Behavior + behavior::BehaviorBase> behavior::BehaviorBase for StopOnShutdown<B> {
    type Base = B::Base;

    fn base(&self) -> &Self::Base {
        self.inner.base()
    }
}

impl<B: crate::StashStatus> crate::StashStatus for StopOnShutdown<B> {
    fn stashed_messages(&self) -> usize {
        self.inner.stashed_messages()
    }
}

/// A final shutdown fold. Its sends and fresh creations are retained, while
/// its become verdict is replaced with `Stop(Normal)`.
pub type ShutdownReaction<B> = fn(
    &mut B,
    ShutdownRequested,
) -> Actions<
    behavior::BehaviorAddr<B>,
    <B as Behavior>::Ph,
    <B as Behavior>::Sends,
    <B as Behavior>::Birth,
>;

/// Run one explicit final fold and then stop normally.
///
/// The finalization reaction is infallible because it receives mutable access
/// to `B`: a fallible reaction could change `B` and then reject the same
/// shutdown fact, violating transition atomicity. Ordinary delegated `B`
/// transitions retain `B::Error`.
///
/// ```compile_fail,E0308
/// # struct App;
/// # impl behavior::Protocol for App { type Addr = behavior::MailAddr; type Msg = (); }
/// # impl behavior::Behavior for App {
/// #   type Protocol = Self; type Event = behavior::User<behavior::MailAddr, ()>; type Sends = Vec<behavior::Never>;
/// #   type Ph = behavior::Never; type Error = behavior::Never; type Birth = behavior::NoBirths;
/// #   fn transition(&mut self, _: behavior::ActiveTurn, _: Self::Event) -> behavior::BehaviorActed<Self> { Ok(behavior::Actions::cont()) }
/// # }
/// fn fallible(_: &mut App, _: behavior_actors::ShutdownRequested) -> behavior::BehaviorActed<App> {
///     Ok(behavior::Actions::cont())
/// }
/// let _ = behavior_actors::FinalizeOnShutdown::new(App, fallible);
/// ```
pub struct FinalizeOnShutdown<B: Behavior> {
    inner: B,
    finalize: ShutdownReaction<B>,
}

impl<B: Behavior> FinalizeOnShutdown<B> {
    /// Wrap `inner` with one pure finalization fold on typed shutdown.
    ///
    /// The final fold's sends and creations are preserved and the wrapper then
    /// stops normally regardless of the fold's continuation verdict.
    /// Like [`StopOnShutdown`], this wrapper owns the lane it adds; an outer
    /// shutdown wrapper therefore takes precedence over this reaction.
    #[must_use]
    pub const fn new(inner: B, finalize: ShutdownReaction<B>) -> Self {
        Self { inner, finalize }
    }
}

impl<B: Behavior + behavior::BehaviorBase> behavior::BehaviorBase for FinalizeOnShutdown<B> {
    type Base = B::Base;

    fn base(&self) -> &Self::Base {
        self.inner.base()
    }
}

impl<B> crate::StashStatus for FinalizeOnShutdown<B>
where
    B: Behavior + crate::StashStatus,
{
    fn stashed_messages(&self) -> usize {
        self.inner.stashed_messages()
    }
}

macro_rules! impl_shutdown_behavior {
    ($wrapper:ident, $shutdown:expr) => {
        impl<B, A, Ph, Sends, Br> Behavior for $wrapper<B>
        where
            A: Address,
            Sends: SendEffects + behavior::SendsFor<B::Event>,
            Br: BirthMode,
            B: Behavior<Ph = Ph, Sends = Sends, Birth = Br>,
            B::Protocol: behavior::Protocol<Addr = A>,
        {
            type Protocol = B::Protocol;
            type Event = ShutdownEvent<B::Event>;
            type Sends = SendLayer<NoSends, Sends>;
            type Ph = Ph;
            type Error = B::Error;
            type Birth = Br;

            fn init(
                &mut self,
                _: behavior::InitializationTurn,
            ) -> Result<Actions<A, Ph, Self::Sends, Br>, B::Error> {
                behavior::initialize(&mut self.inner)
                    .map(|actions| actions.map_sends(|inner| SendLayer::new(NoSends, inner)))
            }

            fn transition(
                &mut self,
                _: behavior::ActiveTurn,
                event: Self::Event,
            ) -> Result<Actions<A, Ph, Self::Sends, Br>, B::Error> {
                match event {
                    EventLayer::Inner(event) => {
                        behavior::delegate_transition(&mut self.inner, event).map(|actions| {
                            actions.map_sends(|inner| SendLayer::new(NoSends, inner))
                        })
                    }
                    EventLayer::Owned(request) => $shutdown(self, request),
                }
            }
        }
    };
}

impl_shutdown_behavior!(StopOnShutdown, |_this: &mut StopOnShutdown<B>, _request| {
    Ok(Actions::stop())
});

impl_shutdown_behavior!(
    FinalizeOnShutdown,
    |this: &mut FinalizeOnShutdown<B>, request| {
        let actions = (this.finalize)(&mut this.inner, request);
        Ok(actions
            .map_become(|_| Step::Stop(behavior::Stopped))
            .map_sends(|inner| SendLayer::new(NoSends, inner)))
    }
);

/// Actor-graph retirement policy after aggregate shutdown.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ActorDrainPolicy {
    /// Wait until every owned actor has retired.
    #[default]
    WaitForActorGraph,
    /// Force-transfer unresolved actor ownership after this duration.
    RetireActorGraphAfter {
        /// Duration from drain start to forced actor retirement.
        deadline: Duration,
    },
}

pub(crate) enum ShutdownDeadline {
    Unlimited,
    Scheduling(ScheduleKey),
    Waiting(ScheduleKey),
    NotScheduled(ActionItemResult<ScheduleAfter>),
    Elapsed(TimerElapsed),
}

impl ShutdownDeadline {
    const KEY: ScheduleKey = ScheduleKey::new(TimerId(0), TimerGeneration(0));

    pub(crate) fn begin(policy: ActorDrainPolicy) -> (Self, Option<ScheduleAfter>) {
        match policy {
            ActorDrainPolicy::WaitForActorGraph => (Self::Unlimited, None),
            ActorDrainPolicy::RetireActorGraphAfter { deadline } => {
                (Self::Scheduling(Self::KEY), Some(Self::KEY.after(deadline)))
            }
        }
    }

    pub(crate) fn accept_schedule(
        &mut self,
        input: ActionItemResult<ScheduleAfter>,
    ) -> Result<(), ActionItemResult<ScheduleAfter>> {
        let Self::Scheduling(expected) = self else {
            return Err(input);
        };
        let expected = *expected;
        let input = match expected.admit_result(input) {
            Ok(input) => input,
            Err(input) => return Err(input),
        };
        match input {
            SettledItem::Attempted(ItemSettlement::Accepted(_)) => {
                *self = Self::Waiting(expected);
                Ok(())
            }
            SettledItem::Attempted(ItemSettlement::Blocked { prerequisite, .. }) => {
                match prerequisite {}
            }
            input @ (SettledItem::Attempted(
                ItemSettlement::Rejected { .. } | ItemSettlement::Corrupt { .. },
            )
            | SettledItem::Unattempted(_)) => {
                *self = Self::NotScheduled(input);
                Ok(())
            }
        }
    }

    pub(crate) fn accept_elapsed(&mut self, elapsed: TimerElapsed) -> Result<(), TimerElapsed> {
        let Self::Waiting(expected) = self else {
            return Err(elapsed);
        };
        let expected = *expected;
        match expected.admit_elapsed(elapsed) {
            Ok(elapsed) => {
                *self = Self::Elapsed(elapsed);
                Ok(())
            }
            Err(elapsed) => Err(elapsed),
        }
    }
}

#[expect(
    dead_code,
    reason = "Bombay's retirement custodian receives the complete cause"
)]
pub(crate) enum ForcedRetirementCause {
    WorkerShutdownIdsExhausted,
    DeadlineNotScheduled(ActionItemResult<ScheduleAfter>),
    DeadlineElapsed(TimerElapsed),
}

#[cfg(test)]
mod drain_policy_tests {
    use core::time::Duration;

    use behavior::{ItemSettlement, SettledItem};

    use super::{ActorDrainPolicy, ShutdownDeadline};
    use crate::{TimerElapsed, TimerGeneration, TimerId, TimerScheduled};

    #[test]
    fn actor_drain_policy_defaults_to_wait_for_actor_graph_and_is_root_exported() {
        let default_policy = ActorDrainPolicy::default();
        let root_default = crate::ActorDrainPolicy::default();
        assert_eq!(default_policy, ActorDrainPolicy::WaitForActorGraph);
        assert_eq!(root_default, ActorDrainPolicy::WaitForActorGraph);

        let (mut unlimited, no_schedule) = ShutdownDeadline::begin(ActorDrainPolicy::default());
        assert!(no_schedule.is_none());
        let foreign_elapsed = TimerElapsed::new(TimerId::ZERO, TimerGeneration::ZERO);
        let rejected_elapsed = unlimited.accept_elapsed(foreign_elapsed);
        assert_eq!(rejected_elapsed, Err(foreign_elapsed));

        let (mut timed, scheduled) =
            ShutdownDeadline::begin(ActorDrainPolicy::RetireActorGraphAfter {
                deadline: Duration::from_secs(2),
            });
        let request = scheduled.expect("bounded drain schedules one timer");
        let early_elapsed = timed.accept_elapsed(foreign_elapsed);
        assert_eq!(early_elapsed, Err(foreign_elapsed));

        let wrong_schedule = SettledItem::Attempted(ItemSettlement::Accepted(TimerScheduled {
            id: TimerId(9),
            generation: TimerGeneration::ZERO,
        }));
        let wrong_result = timed.accept_schedule(wrong_schedule);
        assert!(wrong_result.is_err());

        let exact_schedule = SettledItem::Attempted(ItemSettlement::Accepted(TimerScheduled {
            id: request.id,
            generation: request.generation,
        }));
        let accepted_schedule = timed.accept_schedule(exact_schedule);
        assert_eq!(accepted_schedule, Ok(()));

        let duplicate_schedule = SettledItem::Attempted(ItemSettlement::Accepted(TimerScheduled {
            id: request.id,
            generation: request.generation,
        }));
        let duplicate_result = timed.accept_schedule(duplicate_schedule);
        assert!(duplicate_result.is_err());

        let wrong_timer = TimerElapsed::new(TimerId(9), request.generation);
        let wrong_elapsed = timed.accept_elapsed(wrong_timer);
        assert_eq!(wrong_elapsed, Err(wrong_timer));

        let exact_timer = TimerElapsed::new(request.id, request.generation);
        let accepted_elapsed = timed.accept_elapsed(exact_timer);
        assert_eq!(accepted_elapsed, Ok(()));
    }
}
