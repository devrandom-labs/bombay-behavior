#[path = "keyed_pool/assignment.rs"]
mod assignment;
#[path = "support/assignment_delivery.rs"]
mod assignment_delivery;
#[path = "keyed_pool/compile.rs"]
mod compile;
#[path = "keyed_pool/customer.rs"]
mod customer;
mod direct_pool_customer;
#[path = "keyed_pool/domain.rs"]
mod domain;
#[path = "keyed_pool/early_stop.rs"]
mod early_stop;
#[path = "installed_control/mod.rs"]
mod installed_control;
#[path = "keyed_pool/lifecycle.rs"]
mod lifecycle;
#[path = "keyed_pool/retention.rs"]
mod retention;

fn keyed_pool_requires_its_customer_and_management_hosts<B>(_: &B)
where
    B: behavior::Behavior,
    B::Sends: behavior::LogicalDeliveryProtocols<
            Protocols = behavior::BirthProtocol<
                behavior::MessageProtocol<
                    domain::RuntimeAddr,
                    behavior_actors::pool::router::KeyedOutcome<
                        domain::Account,
                        domain::SearchRole,
                        domain::SearchJob,
                        domain::SearchResult,
                    >,
                >,
                behavior::BirthProtocol<
                    behavior::MessageProtocol<
                        domain::RuntimeAddr,
                        behavior_actors::pool::router::BindingReply<
                            domain::RuntimeAddr,
                            domain::Account,
                            domain::SearchRole,
                        >,
                    >,
                    behavior::NoBirthProtocols,
                >,
            >,
        >,
{
}
