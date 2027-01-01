use std::error::Error;

use behavior_actors::{TerminationMonitorError, TerminationObservation};

#[derive(Debug)]
struct SourceFault;

impl std::fmt::Display for SourceFault {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("original fault")
    }
}

impl Error for SourceFault {}

#[test]
fn observation_error_exposes_only_the_inner_fault() {
    let inner = TerminationMonitorError::<SourceFault, String>::Inner(SourceFault);
    assert_eq!(inner.source().unwrap().to_string(), "original fault");

    let rejection = TerminationMonitorError::<SourceFault, String>::UnexpectedReport {
        observation: TerminationObservation::Observed,
        report: String::from("owned report"),
    };
    assert!(rejection.source().is_none());
    match rejection {
        TerminationMonitorError::UnexpectedReport { report, .. } => {
            assert_eq!(report, "owned report");
        }
        TerminationMonitorError::Inner(_) => panic!("unexpected inner fault"),
    }
}
