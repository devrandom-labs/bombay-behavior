//! One-attempt diagnostic delivery or route-free terminal custody.

use core::convert::Infallible;

use behavior::{
    ActionItem, EndpointAddress, EstablishedRecipient, ExactDeliveryReason, InterpretationProgress,
    InterpreterRequest, InterpreterRequests, ItemSettlement, LogicalDeliveryReason, Never,
    NoReturnToEmitter, Protocol, Recipient, SendEffects, finish_item, prepare_item,
};

mod sealed {
    pub trait DiagnosticRoute<Diagnostic> {}
    pub trait RejectionDiagnostics {}
}

/// One-attempt diagnostic delivery or route-free terminal custody.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DiagnosticDisposition<Route> {
    /// Attempt each diagnostic once through this typed route.
    DeliverTo(Route),
    /// Transfer each diagnostic directly to terminal custody.
    Terminate,
}

impl<Route> DiagnosticDisposition<Route> {
    /// Attempt each diagnostic once through this typed route.
    #[must_use]
    pub const fn deliver_to(route: Route) -> Self {
        Self::DeliverTo(route)
    }

    pub(crate) fn action<Diagnostic>(
        &self,
        diagnostic: Diagnostic,
    ) -> DiagnosticAction<Route, Diagnostic>
    where
        Route: Clone,
    {
        match self {
            Self::DeliverTo(route) => DiagnosticAction::deliver(route.clone(), diagnostic),
            Self::Terminate => DiagnosticAction::terminal(diagnostic),
        }
    }
}

impl DiagnosticDisposition<Infallible> {
    /// Transfer diagnostics directly to terminal custody without a route.
    #[must_use]
    pub const fn terminate() -> Self {
        Self::Terminate
    }
}

/// No diagnostics: a rejected input is dropped and its actor stays unchanged.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DiagnosticIgnore;

/// Deliveries of an actor that also diagnoses the inputs it rejects.
#[derive(behavior_macros::Sends)]
pub struct DiagnosedDeliveries<Deliveries, Diagnostics> {
    /// What the actor delivers without diagnostics.
    pub deliveries: Deliveries,
    /// One diagnostic for each rejected input.
    pub diagnostics: Diagnostics,
}

/// Send product of a shared actor, selected by its configured diagnostics.
///
/// [`DiagnosticIgnore`] adds no lane. A [`DiagnosticDisposition`] returns every
/// complete rejection through its own lane.
#[doc(hidden)]
pub trait RejectionDiagnostics<Deliveries, Rejection>: sealed::RejectionDiagnostics {
    type Sends: SendEffects;

    fn delivered(deliveries: Deliveries) -> Self::Sends;

    fn rejected(&self, rejection: Rejection) -> Self::Sends;
}

impl sealed::RejectionDiagnostics for DiagnosticIgnore {}

impl<Deliveries: SendEffects, Rejection> RejectionDiagnostics<Deliveries, Rejection>
    for DiagnosticIgnore
{
    type Sends = Deliveries;

    fn delivered(deliveries: Deliveries) -> Self::Sends {
        deliveries
    }

    fn rejected(&self, _: Rejection) -> Self::Sends {
        Deliveries::empty()
    }
}

impl<Route> sealed::RejectionDiagnostics for DiagnosticDisposition<Route> {}

impl<Deliveries, Rejection, Route> RejectionDiagnostics<Deliveries, Rejection>
    for DiagnosticDisposition<Route>
where
    Deliveries: SendEffects,
    Route: DiagnosticRoute<Rejection> + Clone,
{
    type Sends =
        DiagnosedDeliveries<Deliveries, InterpreterRequests<DiagnosticAction<Route, Rejection>>>;

    fn delivered(deliveries: Deliveries) -> Self::Sends {
        DiagnosedDeliveries {
            deliveries,
            diagnostics: InterpreterRequests::empty(),
        }
    }

    fn rejected(&self, rejection: Rejection) -> Self::Sends {
        DiagnosedDeliveries {
            deliveries: Deliveries::empty(),
            diagnostics: InterpreterRequests::one(self.action(rejection)),
        }
    }
}

/// Static rejection vocabulary selected by one diagnostic route family.
pub trait DiagnosticRoute<Diagnostic>: sealed::DiagnosticRoute<Diagnostic> + Send + Sized {
    type Rejection: Send;
    type LogicalProtocols: behavior::BirthProtocolProduct;
}

impl<P> sealed::DiagnosticRoute<P::Msg> for Recipient<P>
where
    P: Protocol,
    P::Addr: Send,
    P::Msg: Send,
{
}

impl<P> DiagnosticRoute<P::Msg> for Recipient<P>
where
    P: Protocol,
    P::Addr: Send,
    P::Msg: Send,
{
    type Rejection = LogicalDeliveryReason;
    type LogicalProtocols = behavior::BirthProtocol<P, behavior::NoBirthProtocols>;
}

impl<P> sealed::DiagnosticRoute<P::Msg> for EstablishedRecipient<P>
where
    P: Protocol,
    P::Addr: EndpointAddress,
    <P::Addr as EndpointAddress>::Established<P>: Send,
    P::Msg: Send,
{
}

impl<P> DiagnosticRoute<P::Msg> for EstablishedRecipient<P>
where
    P: Protocol,
    P::Addr: EndpointAddress,
    <P::Addr as EndpointAddress>::Established<P>: Send,
    P::Msg: Send,
{
    type Rejection = ExactDeliveryReason;
    type LogicalProtocols = behavior::NoBirthProtocols;
}

impl<Diagnostic> sealed::DiagnosticRoute<Diagnostic> for Infallible where Diagnostic: Send {}

impl<Diagnostic> DiagnosticRoute<Diagnostic> for Infallible
where
    Diagnostic: Send,
{
    type Rejection = Never;
    type LogicalProtocols = behavior::NoBirthProtocols;
}

/// One complete diagnostic selected for delivery or terminal custody.
///
/// A route for another diagnostic protocol cannot become an action item:
///
/// ```compile_fail,E0277
/// fn require_action<Item: behavior::ActionItem>(_: Item) {}
/// let route = behavior::Recipient::<behavior::MessageProtocol<behavior::MailAddr, u8>>::global(behavior::MailAddr(1));
/// require_action(behavior_actors::diagnostic::DiagnosticAction::deliver(route, String::from("failed")));
/// ```
#[must_use = "a diagnostic action must be interpreted or retained"]
pub enum DiagnosticAction<Route, Diagnostic> {
    Deliver {
        route: Route,
        diagnostic: Diagnostic,
    },
    Terminal {
        diagnostic: Diagnostic,
    },
}

impl<Route, Diagnostic> DiagnosticAction<Route, Diagnostic> {
    /// Construct one routed diagnostic without cloning its payload.
    #[must_use]
    pub const fn deliver(route: Route, diagnostic: Diagnostic) -> Self {
        Self::Deliver { route, diagnostic }
    }

    /// Construct one route-free terminal diagnostic.
    #[must_use]
    pub const fn terminal(diagnostic: Diagnostic) -> Self {
        Self::Terminal { diagnostic }
    }
}

impl<Route, Diagnostic> InterpreterRequest for DiagnosticAction<Route, Diagnostic>
where
    Route: DiagnosticRoute<Diagnostic>,
{
    type ReturnToEmitter = NoReturnToEmitter;
    type LogicalProtocols = Route::LogicalProtocols;
}

impl<Route, Diagnostic> ActionItem for DiagnosticAction<Route, Diagnostic>
where
    Route: DiagnosticRoute<Diagnostic>,
    Diagnostic: Send,
{
    type Custody = (Option<Self>, Option<Self::Reply>);
    type Input<'a>
        = &'a mut Option<Self>
    where
        Self: 'a;
    type Reply = ItemSettlement<Self, Self::Accepted, Self::Rejection, Self::Prerequisite>;

    fn prepare_interpretation(
        progress: &mut Option<InterpretationProgress<Self, Self::Custody, Self::Reply>>,
    ) {
        prepare_item::<Self>(progress);
    }

    fn interpretation_input<'a>(
        custody: &'a mut Self::Custody,
    ) -> Option<(Self::Input<'a>, &'a mut Option<Self::Reply>)>
    where
        Self: 'a,
    {
        match custody {
            (input @ Some(_), received @ None) => Some((input, received)),
            _ => None,
        }
    }

    fn finish_interpretation(
        progress: &mut Option<InterpretationProgress<Self, Self::Custody, Self::Reply>>,
    ) {
        finish_item::<Self>(progress);
    }

    type Accepted = DiagnosticAccepted<Diagnostic>;
    type Rejection = Route::Rejection;
    type Prerequisite = Never;

    fn retain_accepted(accepted: Self::Accepted) -> Option<Self::Accepted> {
        match accepted {
            DiagnosticAccepted::Delivered => None,
            DiagnosticAccepted::Terminal(diagnostic) => {
                Some(DiagnosticAccepted::Terminal(diagnostic))
            }
        }
    }
}

/// Complete accepted disposition of one diagnostic action.
#[must_use = "terminal diagnostic custody must be retained"]
pub enum DiagnosticAccepted<Diagnostic> {
    Delivered,
    Terminal(Diagnostic),
}

impl<Diagnostic> DiagnosticAccepted<Diagnostic> {
    /// Record one accepted routed delivery.
    #[must_use]
    pub const fn delivered() -> Self {
        Self::Delivered
    }

    /// Transfer one complete diagnostic into terminal custody.
    #[must_use]
    pub const fn terminal(diagnostic: Diagnostic) -> Self {
        Self::Terminal(diagnostic)
    }
}
