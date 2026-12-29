//! Shutdown phases derived from committed direct-child creation results.

use core::marker::PhantomData;

use behavior::{
    Actions, Address, Behavior, BirthMode, ChildChoice, ChildHead, ChildOccurrenceMember,
    ChildOccurrenceProduct, ChildOccurrenceShape, ChildOccurrences, ChildTail, CreateChild,
    CreationId, CreationKind, Creations, EventLayer, InterpreterRequests, Never,
    ResolveChildOccurrence, SendEffects, SendLayer, Step,
};

use super::shutdown_coordinator::heterogeneous;
use super::{
    HeterogeneousShutdownCoordinator, HeterogeneousShutdownPlan, NoShutdownTargets,
    ReportShutdownPlan, ShutdownChoice, ShutdownPlanError, ShutdownTargetAt,
};
use crate::{CreationResolved, ObserveCreation};
use behavior::Protocol;

/// Creation state expected by the shutdown-plan composition when one
/// authoritative creation fact arrives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildCreationExpectation {
    /// The event named no child position in the declared birth product.
    UnknownPosition,
    /// No creation for this declared child has been staged yet.
    NotRequested,
    /// This exact staged creation is awaiting its committed result.
    Awaiting {
        creation: CreationId,
        kind: CreationKind,
    },
    /// A successful result has already established this child route.
    Established { creation: CreationId },
    /// Every observed creation settled and the current plan was reported.
    PlanReported,
}

/// Failure while turning committed child creations into shutdown phases.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ChildShutdownPlanError<E, A: Address> {
    /// The application rejected its own transition.
    #[error("application behavior rejected the transition")]
    Behavior(#[source] E),
    /// Initialization emitted more than one creation for one declared role.
    #[error("more than one configured creation was emitted for child position {position}")]
    DuplicateCreation { position: usize },
    /// Initialization did not stage the child declared by this role.
    #[error("configured child position {position} was not created during initialization")]
    MissingCreation { position: usize },
    /// A creation result did not match the request observed at this position.
    #[error("creation result did not match child position {position}")]
    UnexpectedCreationResult {
        position: usize,
        expected: ChildCreationExpectation,
        observed: CreationResolved<A>,
    },
    /// The interpreter rejected one required child creation.
    #[error("required child creation was rejected")]
    CreationRejected {
        position: usize,
        observed: CreationResolved<A>,
    },
    /// Committed child routes did not form a valid shutdown plan.
    #[error(transparent)]
    InvalidPlan(ShutdownPlanError<CreationId>),
    /// A plan declaration was evaluated before every required creation had
    /// committed. This variant is unreachable through the public fold and is
    /// retained to keep the plan-building operation total.
    #[error("required child position {position} has not committed")]
    ChildNotEstablished { position: usize },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Activate as _, ShutdownCoordinatorError, StopOnShutdown};
    use behavior::{
        BehaviorActed, BehaviorBase, Births, ChildOccurrence, ChildRole, Children, CreateChild,
        CreationSequence, DeclaredChildOccurrence, Here, Inside, MailAddr, NoBirths, NoSends, User,
    };

    struct Store;
    struct Gateway;

    macro_rules! child {
        ($child:ty) => {
            impl Protocol for $child {
                type Addr = MailAddr;
                type Msg = Never;
            }

            impl Behavior for $child {
                type Protocol = Self;
                type Event = User<MailAddr, Never>;
                type Sends = NoSends;
                type Ph = Never;
                type Error = Never;
                type Birth = NoBirths;

                fn transition(
                    &mut self,
                    _: behavior::ActiveTurn,
                    event: Self::Event,
                ) -> BehaviorActed<Self> {
                    match event.message {}
                }
            }
        };
    }

    child!(Store);
    child!(Gateway);

    type StoreChild = StopOnShutdown<Store>;
    type GatewayChild = StopOnShutdown<Gateway>;
    type ChildrenNode = ChildChoice<GatewayChild, ChildChoice<StoreChild, Never>>;

    struct StoreRole;
    struct GatewayRole;

    #[derive(Clone, Copy)]
    struct ApplicationChildren {
        store: CreationId,
        gateway: CreationId,
        alternate_store: CreationId,
    }

    impl ApplicationChildren {
        fn issue() -> Self {
            let mut creations = CreationSequence::new();
            let store = creations.issue().expect("the store creation ID exists");
            let gateway = creations.issue().expect("the gateway creation ID exists");
            let alternate_store = creations
                .issue()
                .expect("the alternate store creation ID exists");
            Self {
                store,
                gateway,
                alternate_store,
            }
        }
    }

    #[derive(Clone, Copy)]
    enum InitialChildren {
        Complete {
            store: CreationId,
            gateway: CreationId,
        },
        MissingStore {
            gateway: CreationId,
        },
        DuplicateStore {
            store: CreationId,
            alternate_store: CreationId,
            gateway: CreationId,
        },
    }

    /// Ask the running application to create one more store.
    struct StoreCreation {
        creation: CreationId,
        kind: CreationKind,
    }

    struct Application(InitialChildren);

    impl Application {
        const fn complete(children: ApplicationChildren) -> Self {
            Self(InitialChildren::Complete {
                store: children.store,
                gateway: children.gateway,
            })
        }

        const fn missing_store(children: ApplicationChildren) -> Self {
            Self(InitialChildren::MissingStore {
                gateway: children.gateway,
            })
        }

        const fn duplicate_store(children: ApplicationChildren) -> Self {
            Self(InitialChildren::DuplicateStore {
                store: children.store,
                alternate_store: children.alternate_store,
                gateway: children.gateway,
            })
        }
    }
    impl Protocol for Application {
        type Addr = MailAddr;
        type Msg = StoreCreation;
    }

    impl BehaviorBase for Application {
        type Base = Self;

        fn base(&self) -> &Self::Base {
            self
        }
    }

    impl ChildRole<Application> for StoreRole {
        type Child = StoreChild;
        type Position = ChildTail<ChildHead>;
    }

    impl ChildOccurrence<Application> for StoreRole {
        type Resolution = DeclaredChildOccurrence;
    }

    impl ChildRole<Application> for GatewayRole {
        type Child = GatewayChild;
        type Position = ChildHead;
    }

    impl ChildOccurrence<Application> for GatewayRole {
        type Resolution = DeclaredChildOccurrence;
    }

    impl Behavior for Application {
        type Protocol = Self;
        type Event = User<MailAddr, StoreCreation>;
        type Sends = NoSends;
        type Ph = Never;
        type Error = Never;
        type Birth = Births<ChildrenNode>;

        fn init(&mut self, _: behavior::InitializationTurn) -> BehaviorActed<Self> {
            let creates = match self.0 {
                InitialChildren::Complete { store, gateway } => Children::<MailAddr>::new()
                    .child(store, StopOnShutdown::new(Store))
                    .child(gateway, StopOnShutdown::new(Gateway))
                    .into_creates(),
                InitialChildren::MissingStore { gateway } => Creations::one(CreateChild::birth(
                    gateway,
                    ChildChoice::Head(StopOnShutdown::new(Gateway)),
                )),
                InitialChildren::DuplicateStore {
                    store,
                    alternate_store,
                    gateway,
                } => {
                    let store_child =
                        || ChildChoice::Tail(ChildChoice::Head(StopOnShutdown::new(Store)));
                    Creations::one(CreateChild::birth(store, store_child()))
                        .and(CreateChild::birth(alternate_store, store_child()))
                        .and(CreateChild::birth(
                            gateway,
                            ChildChoice::Head(StopOnShutdown::new(Gateway)),
                        ))
                }
            };
            Ok(Actions::create(creates))
        }

        fn transition(
            &mut self,
            _: behavior::ActiveTurn,
            event: Self::Event,
        ) -> BehaviorActed<Self> {
            let StoreCreation { creation, kind } = event.message;
            let store = ChildChoice::Tail(ChildChoice::Head(StopOnShutdown::new(Store)));
            Ok(Actions::create(Creations::one(match kind {
                CreationKind::Birth => CreateChild::birth(creation, store),
                CreationKind::Replacement { previous } => {
                    CreateChild::replacement(creation, previous, store)
                }
            })))
        }
    }

    /// Create one store after the initial plan and return the reported phases.
    fn phases_after_store_creation(
        children: ApplicationChildren,
        kind: CreationKind,
        resolved: CreationResolved<MailAddr>,
    ) -> Result<Option<Vec<Vec<CreationId>>>, ChildShutdownPlanError<Never, MailAddr>> {
        let mut active = shutdown_after_children(Application::complete(children))
            .shutdown_phase(StoreRole)
            .shutdown_phase(GatewayRole)
            .finish()
            .initialize()
            .unwrap()
            .behavior;
        let first = active
            .on_path::<_, Inside<Inside<Here>>>(CreationResolved::birth(
                children.store,
                MailAddr(101),
            ))
            .unwrap();
        assert!(first.sends.inner.inner.inner.owned.as_slice().is_empty());
        let complete = active
            .on_path::<_, Inside<Here>>(CreationResolved::birth(children.gateway, MailAddr(102)))
            .unwrap();
        assert_eq!(complete.sends.inner.inner.inner.owned.len(), 1);

        let creation = children.alternate_store;
        let created = active
            .receive(MailAddr(1), StoreCreation { creation, kind })
            .unwrap();
        assert_eq!(created.creates.len(), 1);
        let observations = created.sends.inner.inner.owned.as_slice();
        assert_eq!(observations.len(), 1);
        assert_eq!(observations[0].creation, creation);

        let settled = active
            .on_path::<_, Inside<Inside<Here>>>(resolved)
            .map_err(|error| match error {
                ShutdownCoordinatorError::Behavior(error) => error,
                error => panic!("the plan itself must decide: {error:?}"),
            })?;
        Ok(settled
            .sends
            .inner
            .inner
            .inner
            .owned
            .into_requests()
            .pop()
            .map(|report| {
                report
                    .plan()
                    .phases()
                    .iter()
                    .map(|phase| {
                        phase
                            .iter()
                            .map(heterogeneous::Selection::creation)
                            .collect()
                    })
                    .collect()
            }))
    }

    #[test]
    fn a_later_child_joins_its_role_and_a_replacement_takes_its_place() {
        let children = ApplicationChildren::issue();
        let ApplicationChildren {
            store,
            gateway,
            alternate_store,
        } = children;
        let born = CreationResolved::birth(alternate_store, MailAddr(103));
        assert_eq!(
            phases_after_store_creation(children, CreationKind::Birth, born),
            Ok(Some(vec![vec![store, alternate_store], vec![gateway]]))
        );
        for resolved in [
            CreationResolved::replacement(alternate_store, store, MailAddr(103)),
            born,
        ] {
            assert_eq!(
                phases_after_store_creation(children, CreationKind::replacement(store), resolved),
                Ok(Some(vec![vec![alternate_store], vec![gateway]]))
            );
        }
    }

    #[test]
    fn a_replacement_of_another_child_is_returned() {
        let children = ApplicationChildren::issue();
        let kind = CreationKind::replacement(children.store);
        let observed = CreationResolved::replacement(
            children.alternate_store,
            children.gateway,
            MailAddr(103),
        );
        assert_eq!(
            phases_after_store_creation(children, kind, observed),
            Err(ChildShutdownPlanError::UnexpectedCreationResult {
                position: 1,
                expected: ChildCreationExpectation::Awaiting {
                    creation: children.alternate_store,
                    kind,
                },
                observed,
            })
        );
    }

    #[test]
    fn a_rejected_later_creation_keeps_the_reported_plan() {
        let children = ApplicationChildren::issue();
        for kind in [
            CreationKind::Birth,
            CreationKind::replacement(children.store),
        ] {
            let rejected = CreationResolved::rejected(
                children.alternate_store,
                kind,
                behavior::CreationRejection::EnvironmentFailed,
            );
            assert_eq!(
                phases_after_store_creation(children, kind, rejected),
                Ok(None)
            );
        }
    }

    #[test]
    fn rejected_creation_remains_a_typed_planning_failure() {
        let children = ApplicationChildren::issue();
        let mut active = shutdown_after_children(Application::complete(children))
            .shutdown_phase(StoreRole)
            .shutdown_phase(GatewayRole)
            .finish()
            .initialize()
            .unwrap()
            .behavior;
        let rejected = CreationResolved::rejected(
            children.store,
            CreationKind::Birth,
            behavior::CreationRejection::EnvironmentFailed,
        );
        let result = active.on_path::<_, Inside<Inside<Here>>>(rejected);
        let Err(error) = result else {
            panic!("rejected creation unexpectedly produced actions");
        };
        assert!(matches!(
            error,
            ShutdownCoordinatorError::Behavior(ChildShutdownPlanError::CreationRejected {
                position: 1,
                observed,
            }) if observed == rejected
        ));
    }

    #[test]
    fn configured_children_are_total_and_unique_before_any_observation_is_emitted() {
        let children = ApplicationChildren::issue();
        let missing = shutdown_after_children(Application::missing_store(children))
            .shutdown_phase(StoreRole)
            .shutdown_phase(GatewayRole)
            .finish()
            .initialize();
        assert!(matches!(
            missing,
            Err(ShutdownCoordinatorError::Behavior(
                ChildShutdownPlanError::MissingCreation { position: 1 }
            ))
        ));

        let duplicate = shutdown_after_children(Application::duplicate_store(children))
            .shutdown_phase(StoreRole)
            .shutdown_phase(GatewayRole)
            .finish()
            .initialize();
        assert!(matches!(
            duplicate,
            Err(ShutdownCoordinatorError::Behavior(
                ChildShutdownPlanError::DuplicateCreation { position: 1 }
            ))
        ));
    }

    #[test]
    fn mismatched_and_stale_creation_resolutions_are_returned_complete() {
        let children = ApplicationChildren::issue();
        let mut mismatched = shutdown_after_children(Application::complete(children))
            .shutdown_phase(StoreRole)
            .shutdown_phase(GatewayRole)
            .finish()
            .initialize()
            .unwrap()
            .behavior;
        let observed =
            CreationResolved::replacement(children.alternate_store, children.store, MailAddr(191));
        let Err(ShutdownCoordinatorError::Behavior(
            ChildShutdownPlanError::UnexpectedCreationResult {
                position,
                expected,
                observed: returned,
            },
        )) = mismatched.on_path::<_, Inside<Inside<Here>>>(observed)
        else {
            panic!("mismatched fact was not returned through the typed failure");
        };
        assert_eq!(position, 1);
        assert_eq!(
            expected,
            ChildCreationExpectation::Awaiting {
                creation: children.store,
                kind: CreationKind::Birth,
            }
        );
        assert_eq!(returned, observed);

        let mut stale = shutdown_after_children(Application::complete(children))
            .shutdown_phase(StoreRole)
            .shutdown_phase(GatewayRole)
            .finish()
            .initialize()
            .unwrap()
            .behavior;
        assert!(
            stale
                .on_path::<_, Inside<Inside<Here>>>(CreationResolved::birth(
                    children.store,
                    MailAddr(101),
                ))
                .is_ok()
        );
        assert!(
            stale
                .on_path::<_, Inside<Here>>(CreationResolved::birth(
                    children.gateway,
                    MailAddr(102),
                ))
                .is_ok()
        );
        let observed = CreationResolved::birth(children.gateway, MailAddr(202));
        let Err(ShutdownCoordinatorError::Behavior(
            ChildShutdownPlanError::UnexpectedCreationResult {
                position,
                expected,
                observed: returned,
            },
        )) = stale.on_path::<_, Inside<Here>>(observed)
        else {
            panic!("stale fact was silently discarded");
        };
        assert_eq!(position, 0);
        assert_eq!(expected, ChildCreationExpectation::PlanReported);
        assert_eq!(returned, observed);
    }

    #[test]
    fn creation_resolution_requires_matching_id_and_kind_independently() {
        let children = ApplicationChildren::issue();
        let wrong_kind =
            CreationResolved::replacement(children.store, children.gateway, MailAddr(191));
        let wrong_id = CreationResolved::birth(children.alternate_store, MailAddr(192));

        for observed in [wrong_kind, wrong_id] {
            let mut active = shutdown_after_children(Application::complete(children))
                .shutdown_phase(StoreRole)
                .shutdown_phase(GatewayRole)
                .finish()
                .initialize()
                .unwrap()
                .behavior;
            let Err(ShutdownCoordinatorError::Behavior(
                ChildShutdownPlanError::UnexpectedCreationResult {
                    position,
                    expected,
                    observed: returned,
                },
            )) = active.on_path::<_, Inside<Inside<Here>>>(observed)
            else {
                panic!("a mismatched creation component must return the report");
            };
            assert_eq!(position, 1);
            assert_eq!(
                expected,
                ChildCreationExpectation::Awaiting {
                    creation: children.store,
                    kind: CreationKind::Birth,
                }
            );
            assert_eq!(returned, observed);

            let Ok(accepted) = active.on_path::<_, Inside<Inside<Here>>>(CreationResolved::birth(
                children.store,
                MailAddr(193),
            )) else {
                panic!("the exact birth remains admissible after rejection");
            };
            assert!(accepted.creates.is_empty());
            assert!(matches!(accepted.become_, Step::Continue));
        }
    }
}

/// Start declaring shutdown phases for every direct child role of `application`.
///
/// Each call to [`ChildShutdownPhases::shutdown_phase`] consumes one declared
/// role from the available child product. [`ChildShutdownPhases::finish`] is
/// therefore available only after every direct child appears exactly once.
#[must_use]
pub fn shutdown_after_children<B>(
    application: B,
) -> ChildShutdownPhases<B, AvailableFor<B>, NoPhases>
where
    B: Behavior,
    <B::Birth as BirthMode>::Child: ChildOccurrenceProduct<AvailableChildren>,
{
    ChildShutdownPhases {
        application,
        available: PhantomData,
        phases: PhantomData,
    }
}

/// Inferred builder for statically complete child shutdown phases.
pub struct ChildShutdownPhases<B, Available, Phases> {
    application: B,
    available: PhantomData<fn() -> Available>,
    phases: PhantomData<fn() -> Phases>,
}

/// Generic consumer operation for entering the one inferred shutdown-phase builder.
///
/// This operation is the associated-output form of [`shutdown_after_children`].
/// It exists so framework code can carry the returned builder without naming
/// its closed initial availability proof; it does not introduce another
/// planner or phase representation.
pub trait BeginShutdownPhases: Behavior + Sized {
    type Output;

    #[must_use]
    fn begin_shutdown_phases(self) -> Self::Output;
}

impl<B> BeginShutdownPhases for B
where
    B: Behavior,
    <B::Birth as BirthMode>::Child: ChildOccurrenceProduct<AvailableChildren>,
{
    type Output = ChildShutdownPhases<B, AvailableFor<B>, NoPhases>;

    fn begin_shutdown_phases(self) -> Self::Output {
        shutdown_after_children(self)
    }
}

/// Generic consumer operation for appending one statically valid shutdown phase.
///
/// Framework code can carry [`Output`](Self::Output) without naming the
/// builder's private availability proof. Implementations do not plan or store
/// phases independently; they delegate to [`ChildShutdownPhases::shutdown_phase`].
pub trait DeclareShutdownPhase<Role>: Sized {
    type Output;

    #[must_use]
    fn shutdown_phase(self, role: Role) -> Self::Output;
}

/// Generic consumer operation for finishing a complete shutdown declaration.
///
/// This trait is implemented only after every declared direct child has been
/// assigned exactly once. Its associated output preserves the complete
/// heterogeneous coordinator type without asking a framework to reproduce the
/// builder's typestate vocabulary.
pub trait FinishShutdownPhases: Sized {
    type Output;

    #[must_use]
    fn finish(self) -> Self::Output;
}

#[allow(
    private_bounds,
    reason = "the public inferred builder hides its closed type-level phase proof"
)]
impl<B, Available, Phases> ChildShutdownPhases<B, Available, Phases>
where
    B: Behavior,
{
    /// Append one child as the next shutdown phase.
    ///
    /// Foreign roles, roles declared for another application, wrongly typed
    /// roles, and duplicate roles have no applicable implementation.
    ///
    /// A duplicate role is rejected independently:
    ///
    /// ```compile_fail,E0277
    /// struct Worker;
    /// #[behavior::behavior(addr = behavior::MailAddr, message = behavior::Never)]
    /// impl Worker {
    ///     fn receive(&mut self, _: behavior::MailAddr, message: behavior::Never) -> behavior::BehaviorActed<Self> {
    ///         match message {}
    ///     }
    /// }
    /// type ManagedWorker = behavior_actors::StopOnShutdown<Worker>;
    /// struct Application;
    /// #[behavior::behavior(addr = behavior::MailAddr, message = behavior::Never, births = {
    ///     store: ManagedWorker,
    ///     gateway: ManagedWorker,
    /// }, creation_settlements = retain_for_retirement)]
    /// impl Application {
    ///     fn receive(&mut self, _: behavior::MailAddr, message: behavior::Never) -> behavior::BehaviorActed<Self> {
    ///         match message {}
    ///     }
    /// }
    /// let _ = behavior_actors::shutdown_after_children(Application)
    ///     .shutdown_phase(ApplicationChild::Store)
    ///     .shutdown_phase(ApplicationChild::Store);
    /// ```
    ///
    /// A role that belongs to no child declaration is rejected independently:
    ///
    /// ```compile_fail,E0277
    /// struct Worker;
    /// #[behavior::behavior(addr = behavior::MailAddr, message = behavior::Never)]
    /// impl Worker {
    ///     fn receive(&mut self, _: behavior::MailAddr, message: behavior::Never) -> behavior::BehaviorActed<Self> {
    ///         match message {}
    ///     }
    /// }
    /// type ManagedWorker = behavior_actors::StopOnShutdown<Worker>;
    /// struct Application;
    /// #[behavior::behavior(addr = behavior::MailAddr, message = behavior::Never, births = {
    ///     store: ManagedWorker,
    ///     gateway: ManagedWorker,
    /// }, creation_settlements = retain_for_retirement)]
    /// impl Application {
    ///     fn receive(&mut self, _: behavior::MailAddr, message: behavior::Never) -> behavior::BehaviorActed<Self> {
    ///         match message {}
    ///     }
    /// }
    /// struct ForeignRole;
    /// let _ = behavior_actors::shutdown_after_children(Application).shutdown_phase(ForeignRole);
    /// ```
    ///
    /// A route value cannot stand in for its declared role:
    ///
    /// ```compile_fail,E0277
    /// struct Worker;
    /// #[behavior::behavior(addr = behavior::MailAddr, message = behavior::Never)]
    /// impl Worker {
    ///     fn receive(&mut self, _: behavior::MailAddr, message: behavior::Never) -> behavior::BehaviorActed<Self> {
    ///         match message {}
    ///     }
    /// }
    /// type ManagedWorker = behavior_actors::StopOnShutdown<Worker>;
    /// struct Application;
    /// #[behavior::behavior(addr = behavior::MailAddr, message = behavior::Never, births = {
    ///     store: ManagedWorker,
    ///     gateway: ManagedWorker,
    /// }, creation_settlements = retain_for_retirement)]
    /// impl Application {
    ///     fn receive(&mut self, _: behavior::MailAddr, message: behavior::Never) -> behavior::BehaviorActed<Self> {
    ///         match message {}
    ///     }
    /// }
    /// let routes = ApplicationChildrenRoutes::new(1, 2);
    /// let _ = behavior_actors::shutdown_after_children(Application).shutdown_phase(routes.store);
    /// ```
    #[must_use]
    pub fn shutdown_phase<Role>(
        self,
        _: Role,
    ) -> ChildShutdownPhases<
        B,
        <Available as AssignAt<<B as ResolveChildOccurrence<Role>>::Position>>::Assigned,
        Phase<Role, Phases>,
    >
    where
        B: ResolveChildOccurrence<Role>,
        Available: AssignAt<<B as ResolveChildOccurrence<Role>>::Position>,
    {
        ChildShutdownPhases {
            application: self.application,
            available: PhantomData,
            phases: PhantomData,
        }
    }
}

#[allow(
    private_bounds,
    reason = "the public consumer operation preserves the builder's closed availability proof"
)]
impl<B, Available, Phases, Role> DeclareShutdownPhase<Role>
    for ChildShutdownPhases<B, Available, Phases>
where
    B: Behavior + ResolveChildOccurrence<Role>,
    Available: AssignAt<<B as ResolveChildOccurrence<Role>>::Position>,
{
    type Output = ChildShutdownPhases<
        B,
        <Available as AssignAt<<B as ResolveChildOccurrence<Role>>::Position>>::Assigned,
        Phase<Role, Phases>,
    >;

    fn shutdown_phase(self, role: Role) -> Self::Output {
        ChildShutdownPhases::shutdown_phase(self, role)
    }
}

#[allow(
    private_bounds,
    reason = "the public inferred builder hides its closed plan-construction proof"
)]
impl<B, Available, Phases> ChildShutdownPhases<B, Available, Phases>
where
    B: Behavior,
    B::Birth: BirthMode,
    Available: AllAssigned,
    <B::Birth as BirthMode>::Child: ChildOccurrenceProduct<ShutdownTargets<B>>,
    Phases: BuildShutdownPlan<B, TargetsFor<B>>,
    TargetsFor<B>: super::shutdown_coordinator::heterogeneous::Selection<Addr = behavior::BehaviorAddr<B>>
        + Copy,
    <behavior::BehaviorAddr<B> as Address>::Nonce: Copy + Eq,
{
    /// Complete the application after proving that every child role occurs in
    /// exactly one declared phase.
    ///
    /// The final actor's source-indexed event ingress carries the plan through
    /// arbitrary outer layers without exposing a structural path.
    ///
    /// ```compile_fail,E0599
    /// struct Worker;
    /// #[behavior::behavior(addr = behavior::MailAddr, message = behavior::Never)]
    /// impl Worker {
    ///     fn receive(&mut self, _: behavior::MailAddr, message: behavior::Never) -> behavior::BehaviorActed<Self> {
    ///         match message {}
    ///     }
    /// }
    /// type ManagedWorker = behavior_actors::StopOnShutdown<Worker>;
    /// struct Application;
    /// #[behavior::behavior(addr = behavior::MailAddr, message = behavior::Never, births = {
    ///     store: ManagedWorker,
    ///     gateway: ManagedWorker,
    /// }, creation_settlements = retain_for_retirement)]
    /// impl Application {
    ///     fn receive(&mut self, _: behavior::MailAddr, message: behavior::Never) -> behavior::BehaviorActed<Self> {
    ///         match message {}
    ///     }
    /// }
    /// // `gateway` remains unassigned, so `finish` does not exist here.
    /// let incomplete = behavior_actors::shutdown_after_children(Application)
    ///     .shutdown_phase(ApplicationChild::Store)
    ///     .finish();
    /// ```
    #[must_use]
    pub fn finish(
        self,
    ) -> HeterogeneousShutdownCoordinator<ChildShutdownPlan<B, Phases>, TargetsFor<B>>
    where
        ChildShutdownPlan<B, Phases>: Behavior<Protocol = B::Protocol>,
    {
        HeterogeneousShutdownCoordinator::over_children(
            ChildShutdownPlan::new(self.application),
            ChildShutdownPlan::accept_child_stop,
        )
    }
}

#[allow(
    private_bounds,
    reason = "the public consumer operation preserves the builder's closed finishing proof"
)]
impl<B, Available, Phases> FinishShutdownPhases for ChildShutdownPhases<B, Available, Phases>
where
    B: Behavior,
    B::Birth: BirthMode,
    Available: AllAssigned,
    <B::Birth as BirthMode>::Child: ChildOccurrenceProduct<ShutdownTargets<B>>,
    Phases: BuildShutdownPlan<B, TargetsFor<B>>,
    TargetsFor<B>: super::shutdown_coordinator::heterogeneous::Selection<Addr = behavior::BehaviorAddr<B>>
        + Copy,
    <behavior::BehaviorAddr<B> as Address>::Nonce: Copy + Eq,
    ChildShutdownPlan<B, Phases>: Behavior<Protocol = B::Protocol>,
{
    type Output = HeterogeneousShutdownCoordinator<ChildShutdownPlan<B, Phases>, TargetsFor<B>>;

    fn finish(self) -> Self::Output {
        ChildShutdownPhases::finish(self)
    }
}

/// Type-level marker for the absence of declared phases.
pub struct NoPhases;

/// One declared phase appended after `Earlier` phases.
pub struct Phase<Role, Earlier>(PhantomData<fn() -> (Role, Earlier)>);

/// Shape of the child product consumed by phase declarations.
pub struct AvailableChildren;

/// One not-yet-declared direct child.
pub struct Unassigned<Child, Tail>(PhantomData<fn() -> (Child, Tail)>);

/// One direct child already assigned to a phase.
pub struct Assigned<Child, Tail>(PhantomData<fn() -> (Child, Tail)>);

/// End of the direct-child declaration product.
pub struct NoChildren;

impl ChildOccurrenceShape for AvailableChildren {
    type Empty = NoChildren;
}
impl<Occurrence, Child: Behavior, Tail> ChildOccurrenceMember<Occurrence, Child, Tail>
    for AvailableChildren
{
    type Member = Unassigned<Child, Tail>;
}

/// Statically consume the child at one structural position.
pub trait AssignAt<Position> {
    type Assigned;
}

impl<Child, Tail> AssignAt<ChildHead> for Unassigned<Child, Tail> {
    type Assigned = Assigned<Child, Tail>;
}

impl<Child, Tail, Position> AssignAt<ChildTail<Position>> for Unassigned<Child, Tail>
where
    Tail: AssignAt<Position>,
{
    type Assigned = Unassigned<Child, <Tail as AssignAt<Position>>::Assigned>;
}

impl<Child, Tail, Position> AssignAt<ChildTail<Position>> for Assigned<Child, Tail>
where
    Tail: AssignAt<Position>,
{
    type Assigned = Assigned<Child, <Tail as AssignAt<Position>>::Assigned>;
}

/// Proof that no direct child remains unassigned.
pub trait AllAssigned {}

impl AllAssigned for NoChildren {}

impl<Child, Tail: AllAssigned> AllAssigned for Assigned<Child, Tail> {}

/// Shape of the coordinator's heterogeneous target sum.
pub struct ShutdownTargets<B: Behavior>(PhantomData<fn() -> B>);

impl<B: Behavior> ChildOccurrenceShape for ShutdownTargets<B> {
    type Empty = NoShutdownTargets<behavior::BehaviorAddr<B>>;
}
impl<B: Behavior, Occurrence, Child: Behavior, Tail> ChildOccurrenceMember<Occurrence, Child, Tail>
    for ShutdownTargets<B>
{
    type Member = ShutdownChoice<Child, Tail>;
}

/// Complete shutdown target sum derived from an application's direct births.
pub type TargetsFor<B> =
    ChildOccurrences<<<B as Behavior>::Birth as BirthMode>::Child, ShutdownTargets<B>>;

/// Complete role-availability product derived from direct births.
pub type AvailableFor<B> =
    ChildOccurrences<<<B as Behavior>::Birth as BirthMode>::Child, AvailableChildren>;

trait PositionNumber {
    const INDEX: usize;
}

impl PositionNumber for ChildHead {
    const INDEX: usize = 0;
}

impl<Position: PositionNumber> PositionNumber for ChildTail<Position> {
    const INDEX: usize = Position::INDEX + 1;
}

/// Whether a role ever owned a child, which outlives each of its children.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum RoleEstablishment {
    #[default]
    Pending,
    Established,
}

/// The live children one declared role created and has not replaced.
#[derive(Clone, Default)]
struct RoleChildren {
    establishment: RoleEstablishment,
    established: Vec<CreationId>,
    /// Observed creations whose committed results have not arrived.
    awaiting: Vec<(CreationId, CreationKind)>,
    /// Awaited children that already stopped.
    early_exits: Vec<CreationId>,
}

impl RoleChildren {
    /// Forget a child that stopped, or return nothing if it is not this role's.
    fn accept_stop(&mut self, child: CreationId) -> Option<CreationId> {
        if let Some(position) = self.established.iter().position(|live| *live == child) {
            return Some(self.established.remove(position));
        }
        self.awaiting
            .iter()
            .any(|(awaited, _)| *awaited == child && !self.early_exits.contains(&child))
            .then(|| {
                self.early_exits.push(child);
                child
            })
    }

    /// Settle one awaited creation, whose child may already have stopped.
    fn establish(&mut self, child: CreationId) {
        self.establishment = RoleEstablishment::Established;
        match self.early_exits.iter().position(|exit| *exit == child) {
            Some(position) => {
                self.early_exits.remove(position);
            }
            None => self.established.push(child),
        }
    }
}

enum Planning {
    Collecting(Vec<RoleChildren>),
    /// The current plan names every live child of every role.
    Reported(Vec<RoleChildren>),
}

impl Planning {
    fn roles_mut(&mut self) -> &mut Vec<RoleChildren> {
        match self {
            Self::Collecting(roles) | Self::Reported(roles) => roles,
        }
    }

    fn expectation(&self, position: usize) -> ChildCreationExpectation {
        let (roles, settled) = match self {
            Self::Collecting(roles) => (roles, None),
            Self::Reported(roles) => (roles, Some(ChildCreationExpectation::PlanReported)),
        };
        let Some(role) = roles.get(position) else {
            return ChildCreationExpectation::UnknownPosition;
        };
        match (role.awaiting.first(), settled, role.established.last()) {
            (Some(&(creation, kind)), _, _) => {
                ChildCreationExpectation::Awaiting { creation, kind }
            }
            (None, Some(reported), _) => reported,
            (None, None, Some(&creation)) => ChildCreationExpectation::Established { creation },
            (None, None, None) => ChildCreationExpectation::NotRequested,
        }
    }
}

enum PlannedEvent<E, A: Address> {
    Application(E),
    Creation {
        position: usize,
        result: CreationResolved<A>,
    },
}

/// Internal application composition that observes child creations and reports
/// its heterogeneous shutdown plan to its outer coordinator.
///
/// The first plan follows the last required initial birth. Every child the
/// application creates later joins its role's phase in an updated plan, and an
/// established replacement takes the place of the child it supersedes. A
/// rejected later creation established no child and changes no plan.
///
/// Its coordinator reports each child stop, which removes the child from its
/// role. A role whose children all stopped keeps an empty phase, so later births
/// still join it.
pub struct ChildShutdownPlan<B: Behavior, Phases> {
    application: B,
    planning: Planning,
    phases: PhantomData<fn() -> Phases>,
}

impl<B: Behavior, Phases> ChildShutdownPlan<B, Phases> {
    fn new(application: B) -> Self {
        Self {
            application,
            planning: Planning::Collecting(Vec::new()),
            phases: PhantomData,
        }
    }

    /// Forget a child that stopped, or return nothing if no role owns it.
    fn accept_child_stop(&mut self, child: CreationId) -> Option<CreationId> {
        self.planning
            .roles_mut()
            .iter_mut()
            .find_map(|role| role.accept_stop(child))
    }
}

impl<B, Phases> behavior::BehaviorBase for ChildShutdownPlan<B, Phases>
where
    B: Behavior + behavior::BehaviorBase,
{
    type Base = B::Base;

    fn base(&self) -> &Self::Base {
        self.application.base()
    }
}

impl<B, Phases> crate::StashStatus for ChildShutdownPlan<B, Phases>
where
    B: Behavior + crate::StashStatus,
{
    fn stashed_messages(&self) -> usize {
        self.application.stashed_messages()
    }
}

type Plan<Targets> = HeterogeneousShutdownPlan<Targets>;
type ReportPlan<Targets> = ReportShutdownPlan<Plan<Targets>>;
type BaseSends<B, Targets> =
    SendLayer<InterpreterRequests<ReportPlan<Targets>>, <B as Behavior>::Sends>;

struct PlanningChildren;
struct PlannedEnd;
struct PlannedChild<Position, Child, Tail>(PhantomData<fn() -> (Position, Child, Tail)>);

impl ChildOccurrenceShape for PlanningChildren {
    type Empty = PlannedEnd;
}
impl<Occurrence, Child: Behavior, Tail> ChildOccurrenceMember<Occurrence, Child, Tail>
    for PlanningChildren
{
    type Member = PlannedChild<Occurrence, Child, Tail>;
}

trait PlanChildren<Node, A: Address, Event, Sends> {
    type Events;
    type Sends: SendEffects;

    const COUNT: usize;

    fn empty_sends(inner: Sends) -> Self::Sends;

    fn observe(
        child: &Node,
        creation: CreationId,
        kind: CreationKind,
        sends: &mut Self::Sends,
        requested: &mut Vec<(usize, CreationId, CreationKind)>,
    );

    fn read(event: Self::Events) -> PlannedEvent<Event, A>;
}

impl<A, Event, Sends> PlanChildren<Never, A, Event, Sends> for PlannedEnd
where
    A: Address,
    Sends: SendEffects,
{
    type Events = EventLayer<Never, Event>;
    type Sends = Sends;
    const COUNT: usize = 0;

    fn empty_sends(inner: Sends) -> Self::Sends {
        inner
    }

    fn observe(
        child: &Never,
        _: CreationId,
        _: CreationKind,
        _: &mut Self::Sends,
        _: &mut Vec<(usize, CreationId, CreationKind)>,
    ) {
        match *child {}
    }

    fn read(event: Self::Events) -> PlannedEvent<Event, A> {
        match event {
            EventLayer::Owned(never) => match never {},
            EventLayer::Inner(event) => PlannedEvent::Application(event),
        }
    }
}

impl<A, Position, Event, Sends, Child> PlanChildren<Child, A, Event, Sends>
    for PlannedChild<Position, Child, PlannedEnd>
where
    A: Address,
    Position: PositionNumber,
    Sends: SendEffects,
    Child: Behavior,
    Child::Protocol: Protocol<Addr = A>,
{
    type Events = EventLayer<CreationResolved<A>, EventLayer<Never, Event>>;
    type Sends = SendLayer<InterpreterRequests<ObserveCreation<Child::Protocol, Position>>, Sends>;
    const COUNT: usize = 1;

    fn empty_sends(inner: Sends) -> Self::Sends {
        SendLayer::new(InterpreterRequests::empty(), inner)
    }

    fn observe(
        _: &Child,
        creation: CreationId,
        kind: CreationKind,
        sends: &mut Self::Sends,
        requested: &mut Vec<(usize, CreationId, CreationKind)>,
    ) {
        sends.owned.send(ObserveCreation::new(creation));
        requested.push((Position::INDEX, creation, kind));
    }

    fn read(event: Self::Events) -> PlannedEvent<Event, A> {
        match event {
            EventLayer::Owned(result) => PlannedEvent::Creation {
                position: Position::INDEX,
                result,
            },
            EventLayer::Inner(EventLayer::Owned(never)) => match never {},
            EventLayer::Inner(EventLayer::Inner(event)) => PlannedEvent::Application(event),
        }
    }
}

impl<A, Position, Event, Sends, Head, Tail, TailPlan>
    PlanChildren<ChildChoice<Head, Tail>, A, Event, Sends>
    for PlannedChild<Position, Head, TailPlan>
where
    A: Address,
    Position: PositionNumber,
    Sends: SendEffects,
    Head: Behavior,
    Head::Protocol: Protocol<Addr = A>,
    TailPlan: PlanChildren<Tail, A, Event, Sends>,
{
    type Events = EventLayer<CreationResolved<A>, TailPlan::Events>;
    type Sends =
        SendLayer<InterpreterRequests<ObserveCreation<Head::Protocol, Position>>, TailPlan::Sends>;

    const COUNT: usize = 1 + TailPlan::COUNT;

    fn empty_sends(inner: Sends) -> Self::Sends {
        SendLayer::new(InterpreterRequests::empty(), TailPlan::empty_sends(inner))
    }

    fn observe(
        child: &ChildChoice<Head, Tail>,
        creation: CreationId,
        kind: CreationKind,
        sends: &mut Self::Sends,
        requested: &mut Vec<(usize, CreationId, CreationKind)>,
    ) {
        match child {
            ChildChoice::Head(_) => {
                sends.owned.send(ObserveCreation::new(creation));
                requested.push((Position::INDEX, creation, kind));
            }
            ChildChoice::Tail(tail) => {
                TailPlan::observe(tail, creation, kind, &mut sends.inner, requested);
            }
        }
    }

    fn read(event: Self::Events) -> PlannedEvent<Event, A> {
        match event {
            EventLayer::Owned(result) => PlannedEvent::Creation {
                position: Position::INDEX,
                result,
            },
            EventLayer::Inner(event) => TailPlan::read(event),
        }
    }
}

trait BuildShutdownPlan<B: Behavior, Targets> {
    fn build(
        children: &[RoleChildren],
    ) -> Result<Vec<Vec<Targets>>, ChildShutdownPlanError<B::Error, behavior::BehaviorAddr<B>>>;
}

impl<B: Behavior, Targets> BuildShutdownPlan<B, Targets> for NoPhases {
    fn build(
        _: &[RoleChildren],
    ) -> Result<Vec<Vec<Targets>>, ChildShutdownPlanError<B::Error, behavior::BehaviorAddr<B>>>
    {
        Ok(Vec::new())
    }
}

impl<B, Targets, Role, Earlier> BuildShutdownPlan<B, Targets> for Phase<Role, Earlier>
where
    B: Behavior + ResolveChildOccurrence<Role>,
    behavior::BehaviorAddr<B>: Address,
    <B as ResolveChildOccurrence<Role>>::Position: PositionNumber,
    <<B as ResolveChildOccurrence<Role>>::Child as Behavior>::Protocol:
        Protocol<Addr = behavior::BehaviorAddr<B>>,
    Targets: ShutdownTargetAt<
            <B as ResolveChildOccurrence<Role>>::Child,
            <B as ResolveChildOccurrence<Role>>::Position,
        >,
    Earlier: BuildShutdownPlan<B, Targets>,
{
    fn build(
        children: &[RoleChildren],
    ) -> Result<Vec<Vec<Targets>>, ChildShutdownPlanError<B::Error, behavior::BehaviorAddr<B>>>
    {
        let mut phases = Earlier::build(children)?;
        let position = <<B as ResolveChildOccurrence<Role>>::Position as PositionNumber>::INDEX;
        let Some(role) = children
            .get(position)
            .filter(|role| role.establishment == RoleEstablishment::Established)
        else {
            return Err(ChildShutdownPlanError::ChildNotEstablished { position });
        };
        phases.push(
            role.established
                .iter()
                .map(|creation| Targets::shutdown_target_at(*creation))
                .collect(),
        );
        Ok(phases)
    }
}

impl<B, Phases, A, Ph, Sends, Br, Node, Shape, Targets, Events, Planned> Behavior
    for ChildShutdownPlan<B, Phases>
where
    A: Address,
    A::Nonce: Copy + Eq,
    Sends: SendEffects,
    Br: BirthMode<Child = Node>,
    B: Behavior<Ph = Ph, Sends = Sends, Birth = Br>,
    B::Protocol: Protocol<Addr = A>,
    Node: ChildOccurrenceProduct<ShutdownTargets<B>, Product = Targets>
        + ChildOccurrenceProduct<PlanningChildren, Product = Shape>,
    Shape: PlanChildren<Node, A, B::Event, BaseSends<B, Targets>, Events = Events, Sends = Planned>,
    Targets: heterogeneous::Selection<Addr = A> + Copy,
    Phases: BuildShutdownPlan<B, Targets>,
    Events: behavior::UserEvent<Addr = A, Message = <B::Protocol as Protocol>::Msg>,
    Planned: SendEffects + behavior::SendsFor<Events>,
{
    type Protocol = B::Protocol;
    type Event = Events;
    type Sends = Planned;
    type Ph = Ph;
    type Error = ChildShutdownPlanError<B::Error, A>;
    type Birth = Br;

    fn init(&mut self, _: behavior::InitializationTurn) -> behavior::BehaviorActed<Self> {
        let actions = behavior::initialize(&mut self.application)
            .map_err(ChildShutdownPlanError::Behavior)?;
        self.wrap_initialization(actions)
    }

    fn transition(
        &mut self,
        _: behavior::ActiveTurn,
        event: Self::Event,
    ) -> behavior::BehaviorActed<Self> {
        match Shape::read(event) {
            PlannedEvent::Application(event) => {
                let actions = behavior::delegate_transition(&mut self.application, event)
                    .map_err(ChildShutdownPlanError::Behavior)?;
                Ok(self.wrap_transition(actions))
            }
            PlannedEvent::Creation { position, result } => self.creation_resolved(position, result),
        }
    }
}

#[allow(
    private_bounds,
    reason = "the public compiler representation hides its closed planning fold"
)]
impl<B, Phases, A, Ph, Sends, Br, Node, Shape, Targets, Events, Planned>
    ChildShutdownPlan<B, Phases>
where
    A: Address,
    A::Nonce: Copy + Eq,
    Sends: SendEffects,
    Br: BirthMode<Child = Node>,
    B: Behavior<Ph = Ph, Sends = Sends, Birth = Br>,
    B::Protocol: Protocol<Addr = A>,
    Node: ChildOccurrenceProduct<ShutdownTargets<B>, Product = Targets>
        + ChildOccurrenceProduct<PlanningChildren, Product = Shape>,
    Shape: PlanChildren<Node, A, B::Event, BaseSends<B, Targets>, Events = Events, Sends = Planned>,
    Targets: heterogeneous::Selection<Addr = A> + Copy,
    Phases: BuildShutdownPlan<B, Targets>,
    Events: behavior::UserEvent<Addr = A, Message = <B::Protocol as Protocol>::Msg>,
    Planned: SendEffects + behavior::SendsFor<Events>,
{
    fn wrap_initialization(
        &mut self,
        actions: Actions<A, Ph, Sends, Br>,
    ) -> Result<Actions<A, Ph, Planned, Br>, ChildShutdownPlanError<B::Error, A>> {
        let Actions {
            sends,
            creates,
            become_,
        } = actions;
        let reports = if Shape::COUNT == 0 {
            let phases = Phases::build(&[])?;
            let plan = HeterogeneousShutdownPlan::new(phases)
                .map_err(ChildShutdownPlanError::InvalidPlan)?;
            self.planning = Planning::Reported(Vec::new());
            InterpreterRequests::one(crate::ReportShutdownPlan::new(plan))
        } else {
            InterpreterRequests::empty()
        };
        let base = SendLayer::new(reports, sends);
        let mut planned = Shape::empty_sends(base);
        let requested = Self::observe_creations(&creates, &mut planned);
        if Shape::COUNT != 0 {
            let mut roles = vec![RoleChildren::default(); Shape::COUNT];
            for (position, creation, kind) in requested {
                let Some(role) = roles
                    .get_mut(position)
                    .filter(|role| role.awaiting.is_empty())
                else {
                    return Err(ChildShutdownPlanError::DuplicateCreation { position });
                };
                role.awaiting.push((creation, kind));
            }
            if let Some(position) = roles.iter().position(|role| role.awaiting.is_empty()) {
                return Err(ChildShutdownPlanError::MissingCreation { position });
            }
            self.planning = Planning::Collecting(roles);
        }
        Ok(Actions::new(planned, creates, become_))
    }

    /// Request the committed result of each creation in one application turn.
    fn observe_creations(
        creates: &Creations<CreateChild<A, Node>>,
        planned: &mut Planned,
    ) -> Vec<(usize, CreationId, CreationKind)> {
        let mut requested = Vec::new();
        for creation in creates {
            Shape::observe(
                creation.child(),
                creation.id(),
                creation.kind(),
                planned,
                &mut requested,
            );
        }
        requested
    }

    fn wrap_transition(
        &mut self,
        actions: Actions<A, Ph, Sends, Br>,
    ) -> Actions<A, Ph, Planned, Br> {
        let Actions {
            sends,
            creates,
            become_,
        } = actions;
        let mut planned = Shape::empty_sends(SendLayer::new(InterpreterRequests::empty(), sends));
        let requested = Self::observe_creations(&creates, &mut planned);
        for (position, role) in self.planning.roles_mut().iter_mut().enumerate() {
            role.awaiting.extend(
                requested
                    .iter()
                    .filter(|(observed, _, _)| *observed == position)
                    .map(|(_, creation, kind)| (*creation, *kind)),
            );
        }
        Actions::new(planned, creates, become_)
    }

    fn creation_resolved(
        &mut self,
        position: usize,
        result: CreationResolved<A>,
    ) -> Result<Actions<A, Ph, Planned, Br>, ChildShutdownPlanError<B::Error, A>> {
        let roles = self.planning.roles_mut();
        // The observation request names only the creation, so a plain birth may
        // answer a requested replacement. Any predecessor it names must match.
        let Some((role, awaited, requested)) = roles.get(position).and_then(|role| {
            let awaited = role.awaiting.iter().position(|(creation, kind)| {
                *creation == result.creation
                    && (result.kind == *kind || result.kind == CreationKind::Birth)
            })?;
            let (_, requested) = *role.awaiting.get(awaited)?;
            Some((role, awaited, requested))
        }) else {
            return Err(ChildShutdownPlanError::UnexpectedCreationResult {
                position,
                expected: self.planning.expectation(position),
                observed: result,
            });
        };
        let mut role = role.clone();
        role.awaiting.remove(awaited);
        match (result.result, requested) {
            (Ok(_), CreationKind::Birth) => role.establish(result.creation),
            (Ok(_), CreationKind::Replacement { previous }) => {
                role.established.retain(|child| *child != previous);
                role.establish(result.creation);
            }
            (Err(_), _)
                if role.establishment == RoleEstablishment::Pending && role.awaiting.is_empty() =>
            {
                return Err(ChildShutdownPlanError::CreationRejected {
                    position,
                    observed: result,
                });
            }
            (Err(_), _) => {
                role.early_exits.retain(|exit| *exit != result.creation);
                roles[position] = role;
                return Ok(Actions::cont());
            }
        }
        let mut next = roles.clone();
        next[position] = role;
        if next
            .iter()
            .any(|role| role.establishment == RoleEstablishment::Pending)
        {
            self.planning = Planning::Collecting(next);
            return Ok(Actions::cont());
        }
        let phases = Phases::build(&next)?;
        let plan = HeterogeneousShutdownPlan::of_live_children(phases)
            .map_err(ChildShutdownPlanError::InvalidPlan)?;
        let base = SendLayer::new(
            InterpreterRequests::one(crate::ReportShutdownPlan::new(plan)),
            B::Sends::empty(),
        );
        let sends = Shape::empty_sends(base);
        self.planning = Planning::Reported(next);
        Ok(Actions::new(
            sends,
            behavior::Creations::empty(),
            Step::Continue,
        ))
    }
}
