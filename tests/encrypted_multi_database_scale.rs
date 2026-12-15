#![cfg(target_os = "linux")]

#[path = "encrypted_multi_database_scale/evidence.rs"]
mod evidence;
#[path = "encrypted_multi_database_scale/fixture.rs"]
mod fixture;
#[path = "encrypted_multi_database_scale/plan.rs"]
mod plan;
#[path = "encrypted_multi_database_scale/resources.rs"]
mod resources;
#[path = "encrypted_multi_database_scale/workload.rs"]
mod workload;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "run only through scripts/test-encrypted-multi-database-scale.sh"]
async fn production_encrypted_multi_database_scale_gate() {
    let runtime = plan::RuntimePlan::from_environment().expect("valid multi-database scale plan");
    let host = evidence::admit(&runtime).expect("admit multi-database evidence root");
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(runtime.plan.total_deadline_seconds),
        workload::run(&runtime),
    )
    .await
    .map_err(|_| "multi-database scale gate exceeded its total deadline".to_owned())
    .and_then(|result| result);
    match result {
        Ok(outcome) => evidence::publish(&runtime, &host, Ok(&outcome))
            .expect("publish passing multi-database evidence"),
        Err(error) => {
            evidence::publish(&runtime, &host, Err(&error))
                .expect("publish failing multi-database evidence");
            panic!("multi-database scale gate failed: {error}");
        }
    }
}
