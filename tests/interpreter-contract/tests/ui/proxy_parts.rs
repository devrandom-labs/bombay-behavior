fn dismantle<Source, Worker>(
    operation: behavior_actors::proxy::ProxyOperation<Source, Worker>,
)
where
    Worker: behavior::Behavior,
    behavior::BehaviorAddr<Worker>: behavior::EndpointAddress,
    behavior_actors::proxy::StableProxy<Worker>:
        behavior::Behavior<Protocol = Worker::Protocol>,
{
    let _ = operation.into_parts();
}

fn main() {}
