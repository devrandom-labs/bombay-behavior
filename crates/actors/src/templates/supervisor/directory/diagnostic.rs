//! Exact contradictions and runtime rejections from one dynamic supervisor.

use behavior::{Behavior, BehaviorAddr, ChildReport, EndpointAddress};

use crate::proxy::ProxyDiagnostic;
use crate::templates::proxy_creation::StableProxyCreationSettlement;
use crate::{ChildStopped, ProxyInputResult, ProxyOutcome, StableProxy};

/// Diagnostic value requiring one routed attempt or terminal custody.
pub enum DynamicDiagnostic<Key, Worker>
where
    Worker: Behavior,
    BehaviorAddr<Worker>: EndpointAddress,
    StableProxy<Worker>: Behavior<Protocol = Worker::Protocol>,
{
    RejectedProxyOutcome {
        report: ChildReport<ProxyOutcome<Worker>>,
    },
    ProxyDiagnosticReported {
        report: ChildReport<ProxyDiagnostic<Worker>>,
    },
    ProxyInputRejected {
        key: Key,
        generation: u64,
        input: ProxyInputResult<behavior::Here, Worker>,
    },
    ProxyCreationRejected {
        key: Key,
        generation: u64,
        creation: StableProxyCreationSettlement<Worker>,
    },
    ProxyShutdownRejected {
        key: Key,
        generation: u64,
        input: ProxyInputResult<behavior::Here, Worker>,
    },
    RejectedProxyStop {
        stopped: ChildStopped<BehaviorAddr<Worker>>,
    },
}
