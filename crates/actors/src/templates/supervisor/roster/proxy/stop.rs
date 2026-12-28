//! Exact fixed-member join for StableProxy shutdown settlement and proxy exit.

use core::ops::ControlFlow;

use behavior::{
    Behavior, BehaviorAddr, CreationId, EndpointAddress, EstablishedActor, ItemSettlement,
    SettledItem,
};

use crate::templates::proxy::ProxyOperationWitness;
use crate::templates::roster::RoleName;
use crate::{ChildStopped, ProxyInputResult, ProxyOperation, ProxyOperationId, StableProxy};

use super::super::StartupPlan;
use super::super::member::RosterOwner;
use super::super::role::{MemberRole, RosterPosition};
use super::super::shutdown::FixedProxyOwnership;
use super::FixedRoster;

enum ProxyShutdown<Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    Dispatched(ProxyOperationWitness),
    Accepted(ProxyOperationId),
    Rejected(ProxyInputResult<behavior::Here, Worker, Plan>),
}

/// What one exact proxy exit meant to the roster.
pub(in super::super) enum ProxyExit<Role> {
    /// The exit still waits for the proxy's birth or shutdown settlement.
    Retained,
    /// The exit completed a retirement the supervisor requested.
    Retired(RoleName<Role>),
    /// A live proxy stopped although nobody asked it to.
    Unrequested(RoleName<Role>),
}

/// One live proxy and everything its roster member still owns.
pub(in super::super) struct ProxyCustody<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) role: MemberRole<Role>,
    pub(in super::super) creation: CreationId,
    pub(in super::super) proxy: EstablishedActor<StableProxy<Worker, Plan>>,
    pub(in super::super) ownership: FixedProxyOwnership<Worker, Plan>,
}

impl<Role, Worker, Plan> ProxyCustody<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    /// Retire a proxy that is already gone; it receives no shutdown request.
    ///
    /// Its member keeps settling the input the proxy left behind.
    fn retire(
        self,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    ) -> RosterOwner<Role, Worker, Plan> {
        RosterOwner::Retired {
            proxy: RetiredProxyMember::departed(self.role, stopped),
            ownership: self.ownership,
        }
    }
}

pub(in super::super) struct RetiredProxyMember<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    role: MemberRole<Role>,
    stopped: ChildStopped<BehaviorAddr<Worker>>,
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "a rejected shutdown and its proxy remain owned until supervisor retirement"
        )
    )]
    rejected: Option<(
        EstablishedActor<StableProxy<Worker, Plan>>,
        ProxyInputResult<behavior::Here, Worker, Plan>,
    )>,
}

pub(in super::super) struct ProxyStoppingMember<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    role: MemberRole<Role>,
    creation: CreationId,
    proxy: EstablishedActor<StableProxy<Worker, Plan>>,
    shutdown: ProxyShutdown<Worker, Plan>,
    stopped: Option<ChildStopped<BehaviorAddr<Worker>>>,
}

impl<Role, Worker, Plan> ProxyStoppingMember<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    pub(in super::super) fn live_proxy_role(&self, child: CreationId) -> Option<RoleName<Role>> {
        match &self.stopped {
            None if child == self.creation => Some(self.role.name()),
            None | Some(_) => None,
        }
    }

    pub(in super::super) fn position(&self) -> RosterPosition {
        self.role.position()
    }

    pub(in super::super) fn role(&self) -> &Role {
        self.role.role()
    }

    pub(in super::super) fn begin(
        role: MemberRole<Role>,
        creation: CreationId,
        proxy: EstablishedActor<StableProxy<Worker, Plan>>,
    ) -> (Self, ProxyOperation<behavior::Here, Worker, Plan>) {
        let (witness, operation) = ProxyOperation::shutdown(creation);
        (
            Self {
                role,
                creation,
                proxy,
                shutdown: ProxyShutdown::Dispatched(witness),
                stopped: None,
            },
            operation,
        )
    }

    pub(in super::super) fn accept_operation(
        self,
        settlement: ProxyInputResult<behavior::Here, Worker, Plan>,
    ) -> Result<
        ControlFlow<RetiredProxyMember<Role, Worker, Plan>, Self>,
        (Self, ProxyInputResult<behavior::Here, Worker, Plan>),
    > {
        let Self {
            role,
            creation,
            proxy,
            shutdown,
            stopped,
        } = self;
        let ProxyShutdown::Dispatched(witness) = shutdown else {
            return Err((
                Self {
                    role,
                    creation,
                    proxy,
                    shutdown,
                    stopped,
                },
                settlement,
            ));
        };
        match witness.admit(settlement) {
            Ok(SettledItem::Attempted(ItemSettlement::Accepted(receipt)))
                if receipt.creation() == creation =>
            {
                let (_, proxy, operation) = receipt.into_parts();
                Ok(Self {
                    role,
                    creation,
                    proxy,
                    shutdown: ProxyShutdown::Accepted(operation),
                    stopped,
                }
                .finish())
            }
            Ok(input) => Ok(Self {
                role,
                creation,
                proxy,
                shutdown: ProxyShutdown::Rejected(input),
                stopped,
            }
            .finish()),
            Err((witness, settlement)) => Err((
                Self {
                    role,
                    creation,
                    proxy,
                    shutdown: ProxyShutdown::Dispatched(witness),
                    stopped,
                },
                settlement,
            )),
        }
    }

    pub(in super::super) fn accepts_stop(
        &self,
        stopped: &ChildStopped<BehaviorAddr<Worker>>,
    ) -> bool {
        self.accepts_child(stopped.child)
    }

    pub(in super::super) fn accepts_child(&self, child: CreationId) -> bool {
        self.creation == child
    }

    pub(in super::super) fn accept_stop(
        self,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    ) -> Result<
        ControlFlow<RetiredProxyMember<Role, Worker, Plan>, Self>,
        (Self, ChildStopped<BehaviorAddr<Worker>>),
    > {
        let Self {
            role,
            creation,
            proxy,
            shutdown,
            stopped: current,
        } = self;
        match current {
            None => Ok(Self {
                role,
                creation,
                proxy,
                shutdown,
                stopped: Some(stopped),
            }
            .finish()),
            Some(current) => Err((
                Self {
                    role,
                    creation,
                    proxy,
                    shutdown,
                    stopped: Some(current),
                },
                stopped,
            )),
        }
    }

    fn finish(self) -> ControlFlow<RetiredProxyMember<Role, Worker, Plan>, Self> {
        let Self {
            role,
            creation,
            proxy,
            shutdown,
            stopped,
        } = self;
        match (shutdown, stopped) {
            (ProxyShutdown::Accepted(_operation), Some(stopped)) => {
                ControlFlow::Break(RetiredProxyMember {
                    role,
                    stopped,
                    rejected: None,
                })
            }
            (ProxyShutdown::Rejected(input), Some(stopped)) => {
                ControlFlow::Break(RetiredProxyMember {
                    role,
                    stopped,
                    rejected: Some((proxy, input)),
                })
            }
            (shutdown, stopped) => ControlFlow::Continue(Self {
                role,
                creation,
                proxy,
                shutdown,
                stopped,
            }),
        }
    }
}

impl<Role, Worker, Plan> RetiredProxyMember<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    /// A proxy that stopped on its own.
    pub(in super::super) const fn departed(
        role: MemberRole<Role>,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    ) -> Self {
        Self {
            role,
            stopped,
            rejected: None,
        }
    }

    pub(in super::super) fn role_name(&self) -> RoleName<Role> {
        self.role.name()
    }

    pub(in super::super) fn position(&self) -> RosterPosition {
        self.role.position()
    }

    pub(in super::super) fn role(&self) -> &Role {
        self.role.role()
    }

    pub(in super::super) fn crashed(&self) -> bool {
        self.stopped.outcome.is_err()
    }

    pub(in super::super) fn accepts_child(&self, child: CreationId) -> bool {
        self.stopped.child == child
    }
}

impl<Role, Worker, Plan> FixedRoster<Role, Worker, Plan>
where
    Worker: Behavior,
    Plan: StartupPlan,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker, Plan>: Behavior<Protocol = Worker::Protocol>,
{
    /// Apply one exact proxy exit, or leave the roster unchanged.
    pub(in super::super) fn accept_proxy_stop(
        &mut self,
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    ) -> Option<ProxyExit<Role>> {
        let (Self::Operating(owners)
        | Self::CreatingInitialProxies(owners)
        | Self::PreparingInitialWorkers { owners, .. }) = self
        else {
            return None;
        };
        let live = owners.iter().enumerate().find_map(|(declaration, owner)| {
            let role = owner.live_proxy_role(stopped.child)?;
            Some((declaration, role))
        });
        let Some((declaration, role)) = live else {
            return owners.iter_mut().find_map(|owner| match owner {
                RosterOwner::Starting(member) => member.retain_early_exit(stopped),
                _ => None,
            });
        };
        let (owner, exit) = match owners.remove(declaration) {
            RosterOwner::Stopping(member) => match member.accept_stop(stopped) {
                Ok(ControlFlow::Continue(member)) => {
                    (RosterOwner::Stopping(member), Some(ProxyExit::Retained))
                }
                Ok(ControlFlow::Break(retired)) => (
                    RosterOwner::retired(retired),
                    Some(ProxyExit::Retired(role)),
                ),
                Err((member, _)) => (RosterOwner::Stopping(member), None),
            },
            RosterOwner::Unrecovered(member) => match member.accept_stop(stopped) {
                Ok(ControlFlow::Continue(member)) => {
                    (RosterOwner::Unrecovered(member), Some(ProxyExit::Retained))
                }
                Ok(ControlFlow::Break(retired)) => (
                    RosterOwner::retired(retired),
                    Some(ProxyExit::Retired(role)),
                ),
                Err((member, _)) => (RosterOwner::Unrecovered(member), None),
            },
            RosterOwner::Recovery(mut recovery) => {
                let departed = recovery.release_participant(stopped.child);
                owners.insert(declaration, RosterOwner::Recovery(recovery));
                let custody = departed?;
                (custody.retire(stopped), Some(ProxyExit::Unrequested(role)))
            }
            owner => match owner.into_custody() {
                Ok(custody) => (custody.retire(stopped), Some(ProxyExit::Unrequested(role))),
                Err(owner) => (owner, None),
            },
        };
        owners.insert(declaration, owner);
        exit
    }
}

#[cfg(test)]
mod tests {
    use core::ops::ControlFlow;
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::Instant;

    use behavior::{
        ActiveTurn, Address, Behavior, BehaviorActed, CreationId, EndpointAddress,
        EstablishedActor, ItemSettlement, MessageProtocol, Never, NoBirths, NoSends, Protocol,
        SettledItem, User,
    };

    use crate::worker::ImmediateStartup;
    use crate::{Exit, ProxyInputReceipt, StableProxy};

    use super::super::super::role::{MemberRole, RosterPosition};
    use super::{ProxyStoppingMember, RetiredProxyMember};

    #[derive(Clone, Copy, Eq, PartialEq)]
    struct TestAddr;

    impl Address for TestAddr {
        type Nonce = u64;
    }

    #[derive(Clone, Copy)]
    struct TestEndpoint;

    struct TestInstalled<B: Behavior> {
        endpoint: TestEndpoint,
        control: mpsc::Sender<B::Event>,
        inbox: Arc<Mutex<mpsc::Receiver<B::Event>>>,
    }

    impl<B: Behavior> Clone for TestInstalled<B> {
        fn clone(&self) -> Self {
            Self {
                endpoint: self.endpoint,
                control: self.control.clone(),
                inbox: Arc::clone(&self.inbox),
            }
        }
    }

    impl<B: Behavior> TestInstalled<B> {
        fn new(endpoint: TestEndpoint) -> Self {
            let (control, inbox) = mpsc::channel();
            Self {
                endpoint,
                control,
                inbox: Arc::new(Mutex::new(inbox)),
            }
        }
    }

    impl EndpointAddress for TestAddr {
        type Established<P>
            = TestEndpoint
        where
            P: Protocol<Addr = Self>;

        type Installed<B>
            = TestInstalled<B>
        where
            B: Behavior<Protocol: Protocol<Addr = Self>>;

        fn recipient<B>(installed: &Self::Installed<B>) -> TestEndpoint
        where
            B: Behavior<Protocol: Protocol<Addr = Self>>,
        {
            installed.endpoint
        }

        fn address<P>(_: &TestEndpoint) -> Self
        where
            P: Protocol<Addr = Self>,
        {
            TestAddr
        }
    }

    struct Worker;

    impl Behavior for Worker {
        type Protocol = MessageProtocol<TestAddr, Never>;
        type Event = User<TestAddr, Never>;
        type Sends = NoSends;
        type Ph = Never;
        type Error = Never;
        type Birth = NoBirths;

        fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
            match event.message {}
        }
    }

    struct SearchRole;

    fn creation(id: u64) -> CreationId {
        let mut sequence = behavior::CreationSequence::new();
        (0..id)
            .map(|_| sequence.issue())
            .last()
            .flatten()
            .unwrap_or_else(|| panic!("test creation ID is issued"))
    }

    #[test]
    fn proxy_exit_before_shutdown_acceptance_closes_only_after_acceptance() {
        let creation = creation(17);
        let proxy = EstablishedActor::<StableProxy<Worker, ImmediateStartup>>::issued(
            TestInstalled::new(TestEndpoint),
        );
        let (stopping, shutdown) = ProxyStoppingMember::begin(
            MemberRole::declared(RosterPosition::new(0), SearchRole),
            creation,
            proxy,
        );
        let stopped = crate::ChildStopped::new(creation, Ok(Exit::Normal), Instant::now());
        let member = stopping
            .accept_stop(stopped)
            .unwrap_or_else(|_| panic!("the exact early exit is retained"));
        let stopping = match member {
            ControlFlow::Continue(stopping) => stopping,
            ControlFlow::Break(_) => {
                panic!("exit alone cannot retire before shutdown acceptance")
            }
        };

        let (creation, _, operation) = shutdown.into_parts();
        let accepted = SettledItem::Attempted(ItemSettlement::Accepted(ProxyInputReceipt::new(
            creation,
            EstablishedActor::<StableProxy<Worker, ImmediateStartup>>::issued(TestInstalled::new(
                TestEndpoint,
            )),
            operation,
        )));
        let member = stopping.accept_operation(accepted);

        match member {
            Ok(ControlFlow::Break(_)) => {}
            Ok(ControlFlow::Continue(_)) | Err(_) => {
                panic!("the exact acceptance closes the retained early exit")
            }
        }
    }

    #[test]
    fn shutdown_receipt_requires_the_retained_proxy_creation() {
        let exact_creation = creation(19);
        let exact_proxy = EstablishedActor::<StableProxy<Worker, ImmediateStartup>>::issued(
            TestInstalled::new(TestEndpoint),
        );
        let (exact_stopping, exact_shutdown) = ProxyStoppingMember::begin(
            MemberRole::declared(RosterPosition::new(0), SearchRole),
            exact_creation,
            exact_proxy,
        );
        let exact_stopped =
            crate::ChildStopped::new(exact_creation, Ok(Exit::Normal), Instant::now());
        let exact_stopping = match exact_stopping
            .accept_stop(exact_stopped)
            .unwrap_or_else(|_| panic!("the exact early exit is retained"))
        {
            ControlFlow::Continue(stopping) => stopping,
            ControlFlow::Break(_) => panic!("the shutdown receipt is still required"),
        };
        let (_, _, exact_operation) = exact_shutdown.into_parts();
        let exact_receipt =
            SettledItem::Attempted(ItemSettlement::Accepted(ProxyInputReceipt::new(
                exact_creation,
                EstablishedActor::<StableProxy<Worker, ImmediateStartup>>::issued(
                    TestInstalled::new(TestEndpoint),
                ),
                exact_operation,
            )));
        match exact_stopping.accept_operation(exact_receipt) {
            Ok(ControlFlow::Break(RetiredProxyMember {
                rejected: None,
                stopped,
                ..
            })) => assert_eq!(stopped.child, exact_creation),
            Ok(ControlFlow::Continue(_)) | Ok(ControlFlow::Break(_)) | Err(_) => {
                panic!("the exact receipt commits shutdown without rejected custody")
            }
        }

        let retained_creation = creation(31);
        let foreign_creation = creation(32);
        let retained_proxy = EstablishedActor::<StableProxy<Worker, ImmediateStartup>>::issued(
            TestInstalled::new(TestEndpoint),
        );
        let (foreign_stopping, foreign_shutdown) = ProxyStoppingMember::begin(
            MemberRole::declared(RosterPosition::new(0), SearchRole),
            retained_creation,
            retained_proxy,
        );
        let retained_stop =
            crate::ChildStopped::new(retained_creation, Ok(Exit::Normal), Instant::now());
        let foreign_stopping = match foreign_stopping
            .accept_stop(retained_stop)
            .unwrap_or_else(|_| panic!("the retained proxy exit is exact"))
        {
            ControlFlow::Continue(stopping) => stopping,
            ControlFlow::Break(_) => panic!("the shutdown receipt is still required"),
        };
        let (_, _, foreign_operation) = foreign_shutdown.into_parts();
        let foreign_receipt =
            SettledItem::Attempted(ItemSettlement::Accepted(ProxyInputReceipt::new(
                foreign_creation,
                EstablishedActor::<StableProxy<Worker, ImmediateStartup>>::issued(
                    TestInstalled::new(TestEndpoint),
                ),
                foreign_operation,
            )));
        match foreign_stopping.accept_operation(foreign_receipt) {
            Ok(ControlFlow::Break(RetiredProxyMember {
                rejected: Some((_, SettledItem::Attempted(ItemSettlement::Accepted(receipt)))),
                stopped,
                ..
            })) => {
                assert_eq!(receipt.creation(), foreign_creation);
                assert_eq!(stopped.child, retained_creation);
            }
            Ok(ControlFlow::Continue(_)) | Ok(ControlFlow::Break(_)) | Err(_) => {
                panic!("the foreign receipt remains complete in rejected custody")
            }
        }
    }

    #[test]
    fn rejected_shutdown_after_exit_retains_both_complete_inputs() {
        let creation = creation(23);
        let proxy = EstablishedActor::<StableProxy<Worker, ImmediateStartup>>::issued(
            TestInstalled::new(TestEndpoint),
        );
        let (stopping, shutdown) = ProxyStoppingMember::begin(
            MemberRole::declared(RosterPosition::new(0), SearchRole),
            creation,
            proxy,
        );
        let stopped = crate::ChildStopped::new(creation, Ok(Exit::Normal), Instant::now());
        let member = stopping
            .accept_stop(stopped)
            .unwrap_or_else(|_| panic!("the exact early exit is retained"));
        let stopping = match member {
            ControlFlow::Continue(stopping) => stopping,
            ControlFlow::Break(_) => {
                panic!("the shutdown result is still required")
            }
        };
        let member = stopping.accept_operation(SettledItem::Unattempted(shutdown));

        match member {
            Ok(ControlFlow::Break(RetiredProxyMember {
                rejected: Some((_, SettledItem::Unattempted(shutdown))),
                stopped,
                ..
            })) => {
                assert_eq!(shutdown.creation().get(), 23);
                assert_eq!(stopped.child.get(), 23);
            }
            Ok(ControlFlow::Continue(_)) | Ok(ControlFlow::Break(_)) | Err(_) => {
                panic!("rejected shutdown and early exit remain in one exact state")
            }
        }
    }

    #[test]
    fn proxy_exit_after_rejected_shutdown_retires_with_both_complete_inputs() {
        let creation = creation(29);
        let proxy = EstablishedActor::<StableProxy<Worker, ImmediateStartup>>::issued(
            TestInstalled::new(TestEndpoint),
        );
        let (stopping, shutdown) = ProxyStoppingMember::begin(
            MemberRole::declared(RosterPosition::new(0), SearchRole),
            creation,
            proxy,
        );
        let waiting = match stopping.accept_operation(SettledItem::Unattempted(shutdown)) {
            Ok(ControlFlow::Continue(waiting)) => waiting,
            Ok(ControlFlow::Break(_)) | Err(_) => {
                panic!("rejected shutdown alone cannot prove proxy retirement")
            }
        };
        let stopped = crate::ChildStopped::new(creation, Ok(Exit::Normal), Instant::now());
        let retired = waiting
            .accept_stop(stopped)
            .unwrap_or_else(|_| panic!("the exact proxy exit closes the join"));

        match retired {
            ControlFlow::Break(RetiredProxyMember {
                rejected: Some((_, SettledItem::Unattempted(shutdown))),
                stopped,
                ..
            }) => {
                assert_eq!(shutdown.creation().get(), 29);
                assert_eq!(stopped.child.get(), 29);
            }
            ControlFlow::Continue(_) | ControlFlow::Break(_) => {
                panic!("the retired result retains rejection and exact exit")
            }
        }
    }
}
