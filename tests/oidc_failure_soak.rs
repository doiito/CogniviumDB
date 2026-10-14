#![cfg(target_os = "linux")]

#[path = "oidc_failure_soak/evidence.rs"]
mod evidence;
#[path = "oidc_test_support/mod.rs"]
mod oidc_test_support;
#[path = "oidc_failure_soak/plan.rs"]
mod plan;
#[path = "oidc_failure_soak/resources.rs"]
mod resources;
#[path = "oidc_failure_soak/state_machine.rs"]
mod state_machine;
#[path = "oidc_failure_soak/support.rs"]
mod support;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "run only through scripts/test-oidc-failure-soak.sh on persistent storage"]
async fn production_oidc_wall_clock_failure_soak() {
    let runtime = plan::RuntimePlan::from_environment().expect("valid OIDC soak plan");
    state_machine::run(runtime)
        .await
        .expect("OIDC wall-clock failure soak");
}
