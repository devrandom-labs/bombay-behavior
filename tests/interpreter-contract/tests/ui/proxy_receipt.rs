fn assemble<Worker>()
where
    Worker: behavior::Behavior,
    behavior::BehaviorAddr<Worker>: behavior::EndpointAddress,
    behavior_actors::proxy::StableProxy<Worker>:
        behavior::Behavior<Protocol = Worker::Protocol>,
{
    let _ = behavior_actors::proxy::ProxyInputReceipt::<Worker>::new;
}

fn main() {}
