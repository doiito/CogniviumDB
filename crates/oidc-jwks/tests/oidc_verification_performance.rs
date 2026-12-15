use std::collections::BTreeMap;
use std::hint::black_box;
use std::time::Instant;

use cognivium_auth_token::{SignatureAlgorithmRegistry, TrustSnapshot};
use cognivium_oidc_jwks::{OidcConfig, compose_trust};
use cognivium_testkit::benchmark::{
    current_thread_schedstat, distribution, paired_change_ci95, thread_schedstat_delta,
    thread_schedstat_report,
};
use cognivium_testkit::signed_token::{TestIssuer, unix_seconds};
use serde_json::json;

const PAIRS: usize = 30;
const OPERATIONS_PER_SAMPLE: usize = 512;
const ISSUER: &str = "https://identity-performance.invalid/tenant";
const AUDIENCE: &str = "cogniviumdb";
const KEY_ID: &str = "performance-ed25519";

fn oidc_config() -> OidcConfig {
    let source = json!({
        "format":"cognivium.authorization-oidc.v1", "policy_epoch":1,
        "refresh": {
            "minimum_seconds":30, "maximum_seconds":300,
            "stale_if_error_seconds":3600, "connect_timeout_millis":1000,
            "request_timeout_millis":5000, "failure_backoff_initial_millis":500,
            "failure_backoff_maximum_seconds":60, "failure_jitter_percent":20,
            "maximum_parallel_fetches":1
        },
        "network":{
            "address_scope":"public",
            "cache_directory":"/var/lib/cognivium/oidc-performance-unused"
        },
        "issuers":[{
            "issuer":ISSUER, "audiences":[AUDIENCE], "algorithms":["EdDSA"],
            "maximum_lifetime_seconds":300, "clock_skew_seconds":5,
            "capability_ceiling":[
                "audit.read", "deletion.govern", "resource.manage",
                "resource.write", "retention.manage"
            ],
            "workspace_required":false, "purpose_required":false
        }]
    });
    OidcConfig::from_json(
        &serde_json::to_vec(&source).unwrap(),
        &SignatureAlgorithmRegistry::production().unwrap(),
    )
    .unwrap()
}

fn measure(
    snapshot: &TrustSnapshot,
    token: &str,
    now: u64,
) -> (u64, cognivium_testkit::benchmark::ThreadSchedstat) {
    let cpu_before = current_thread_schedstat().unwrap();
    let started = Instant::now();
    for _ in 0..OPERATIONS_PER_SAMPLE {
        let capability = snapshot.verify_at(black_box(token), now).unwrap();
        black_box(capability)
            .authorize("audit.read", "metrics", None, None)
            .unwrap();
    }
    let wall = u64::try_from(started.elapsed().as_nanos()).unwrap();
    let cpu = thread_schedstat_delta(cpu_before, current_thread_schedstat().unwrap()).unwrap();
    assert!(wall > 0 && cpu.execution_ns > 0);
    (wall, cpu)
}

fn p95(samples: &[u64]) -> u64 {
    let mut samples = samples.to_vec();
    samples.sort_unstable();
    samples[(samples.len() * 95).div_ceil(100) - 1]
}

#[test]
#[ignore = "run through scripts/test-oidc-nonfunctional.sh in production profile"]
fn oidc_composed_snapshot_has_no_material_hot_path_regression() {
    let issuer = TestIssuer::random_for(1, ISSUER, AUDIENCE, KEY_ID);
    let algorithms = SignatureAlgorithmRegistry::production().unwrap();
    let static_encoded = serde_json::to_vec(&issuer.trust()).unwrap();
    let static_snapshot = TrustSnapshot::from_json(&static_encoded, &algorithms).unwrap();
    let config = oidc_config();
    let mut jwks = BTreeMap::new();
    jwks.insert(
        ISSUER.to_owned(),
        serde_json::to_vec(&issuer.jwks()).unwrap(),
    );
    let oidc_snapshot = compose_trust(&config, &jwks, 1, &algorithms)
        .unwrap()
        .into_snapshot();
    let token = issuer.token("performance-agent", "tenant", &["audit.read"], &["metrics"]);
    let now = unix_seconds();
    let direct = static_snapshot.verify_at(token.expose(), now).unwrap();
    let composed = oidc_snapshot.verify_at(token.expose(), now).unwrap();
    assert_eq!(direct.issuer, composed.issuer);
    assert_eq!(direct.subject, composed.subject);
    assert_eq!(direct.tenant, composed.tenant);
    assert_eq!(direct.audiences, composed.audiences);
    assert_eq!(direct.capabilities, composed.capabilities);
    assert_eq!(direct.resources, composed.resources);
    assert_eq!(direct.policy_generation, composed.policy_generation);
    direct
        .authorize("audit.read", "metrics", None, None)
        .unwrap();
    composed
        .authorize("audit.read", "metrics", None, None)
        .unwrap();

    for _ in 0..64 {
        black_box(static_snapshot.verify_at(token.expose(), now).unwrap());
        black_box(oidc_snapshot.verify_at(token.expose(), now).unwrap());
    }
    let mut static_wall = Vec::with_capacity(PAIRS);
    let mut oidc_wall = Vec::with_capacity(PAIRS);
    let mut static_cpu = Vec::with_capacity(PAIRS);
    let mut oidc_cpu = Vec::with_capacity(PAIRS);
    for pair in 0..PAIRS {
        let (first, second) = if pair % 2 == 0 {
            (&static_snapshot, &oidc_snapshot)
        } else {
            (&oidc_snapshot, &static_snapshot)
        };
        let first_sample = measure(first, token.expose(), now);
        let second_sample = measure(second, token.expose(), now);
        if pair % 2 == 0 {
            static_wall.push(first_sample.0);
            static_cpu.push(first_sample.1);
            oidc_wall.push(second_sample.0);
            oidc_cpu.push(second_sample.1);
        } else {
            oidc_wall.push(first_sample.0);
            oidc_cpu.push(first_sample.1);
            static_wall.push(second_sample.0);
            static_cpu.push(second_sample.1);
        }
    }
    let static_cpu_ns = static_cpu
        .iter()
        .map(|sample| sample.execution_ns)
        .collect::<Vec<_>>();
    let oidc_cpu_ns = oidc_cpu
        .iter()
        .map(|sample| sample.execution_ns)
        .collect::<Vec<_>>();
    let wall_change = paired_change_ci95(&static_wall, &oidc_wall);
    let cpu_change = paired_change_ci95(&static_cpu_ns, &oidc_cpu_ns);
    let wall_p95_ratio = p95(&oidc_wall) as f64 / p95(&static_wall) as f64;
    assert!(wall_p95_ratio <= 1.20, "OIDC wall P95 ratio exceeded 1.20");
    assert!(
        wall_change["upper"].as_f64().unwrap() <= 0.15,
        "OIDC paired wall regression exceeded 15%"
    );

    println!(
        "{}",
        serde_json::to_string(&json!({
            "format":"cognivium.oidc-verification-performance.v1",
            "pairs":PAIRS,
            "operations_per_sample":OPERATIONS_PER_SAMPLE,
            "alternating_order":true,
            "static_wall":distribution(&static_wall),
            "oidc_wall":distribution(&oidc_wall),
            "static_thread_cpu":thread_schedstat_report(&static_cpu),
            "oidc_thread_cpu":thread_schedstat_report(&oidc_cpu),
            "oidc_relative_wall_ci95":wall_change,
            "oidc_relative_cpu_ci95":cpu_change,
            "wall_p95_ratio":wall_p95_ratio
        }))
        .unwrap()
    );
}
