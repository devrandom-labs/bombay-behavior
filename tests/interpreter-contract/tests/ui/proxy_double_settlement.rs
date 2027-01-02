use behavior::{Behavior, BehaviorAddr, EndpointAddress, InterpretationProgress};
use behavior_actors::proxy::{ProxyControlAdmission, ProxyOperation, StableProxy};

// Borrowed polling can repeat; the same original private authority cannot enter two owners.
fn reuse_original_proxy_operation<Source, Worker, Host>(
    operation: ProxyOperation<Source, Worker>,
    host: &mut Host,
) where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
    Host: ProxyControlAdmission<Worker>,
{
    let mut progress = Some(InterpretationProgress::Original(operation));
    ProxyOperation::settle(&mut progress, host);
    let mut duplicate = Some(InterpretationProgress::Original(operation));
    ProxyOperation::settle(&mut duplicate, host);
}

fn main() {}
