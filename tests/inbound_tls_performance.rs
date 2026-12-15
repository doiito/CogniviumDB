#![cfg(target_os = "linux")]

#[allow(dead_code)]
#[path = "inbound_tls_support/tls_certificates.rs"]
mod certificates;
#[path = "inbound_tls_support/daemon.rs"]
#[allow(dead_code)]
mod daemon;
#[allow(dead_code)]
#[path = "inbound_tls_support/h2_client.rs"]
mod h2_client;
#[path = "inbound_tls_support/private_file.rs"]
mod private_file;
#[allow(dead_code)]
#[path = "inbound_tls_support/resource_monitor.rs"]
mod resource_monitor;

#[path = "inbound_tls_performance/decision.rs"]
mod decision;
#[path = "inbound_tls_performance/evidence.rs"]
mod evidence;
#[path = "inbound_tls_performance/plan.rs"]
mod plan;
#[path = "inbound_tls_performance/resources.rs"]
mod resources;
#[path = "inbound_tls_performance/workload.rs"]
mod workload;

#[tokio::test(flavor = "current_thread")]
#[ignore = "requires scripts/test-inbound-tls-performance.sh and a persistent evidence root"]
async fn production_inbound_tls_performance_gate() {
    let runtime = plan::RuntimePlan::from_environment().expect("valid TLS performance plan");
    let filesystem =
        evidence::admit(&runtime).expect("new persistent TLS performance evidence root");
    let mut outcome = workload::RunOutcome::default();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(runtime.plan.total_deadline_seconds),
        workload::run(&runtime, &mut outcome),
    )
    .await
    .map_err(|_| "TLS performance run exceeded its absolute deadline".to_owned())
    .and_then(|v| v);
    evidence::publish(
        &runtime,
        &filesystem,
        &outcome,
        result.as_ref().err().map(String::as_str),
    )
    .expect("publish immutable TLS performance terminal evidence");
    if let Err(error) = result {
        panic!("TLS performance gate failed: {error}");
    }
}
