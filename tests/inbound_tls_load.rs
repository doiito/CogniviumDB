#![cfg(target_os = "linux")]

#[path = "inbound_tls_load/evidence.rs"]
mod evidence;
#[allow(dead_code)]
#[path = "inbound_tls_support/mod.rs"]
mod inbound_tls_support;
#[path = "inbound_tls_load/plan.rs"]
mod plan;
#[path = "inbound_tls_support/resource_monitor.rs"]
mod resources;
#[path = "inbound_tls_load/workload.rs"]
mod workload;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "run only through scripts/test-inbound-tls-load.sh on persistent storage"]
async fn production_inbound_tls_connection_load_gate() {
    let runtime = plan::RuntimePlan::from_environment().expect("valid inbound TLS load plan");
    let filesystem = evidence::admit(&runtime).expect("admit persistent TLS load evidence root");
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(runtime.plan.total_deadline_seconds),
        workload::run(&runtime),
    )
    .await
    .map_err(|_| "TLS load gate exceeded its total deadline".to_owned())
    .and_then(|result| result);
    match result {
        Ok(outcome) => {
            evidence::publish(&runtime, &filesystem, Ok(&outcome))
                .expect("publish passing TLS load evidence");
        }
        Err(error) => {
            evidence::publish(&runtime, &filesystem, Err(&error))
                .expect("publish failing TLS load evidence");
            panic!("inbound TLS connection load gate failed: {error}");
        }
    }
}
