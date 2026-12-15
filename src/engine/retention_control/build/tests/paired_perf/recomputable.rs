//! ADR-0481: opt-in recomputable-run A/B without changing ADR-0478 semantics.
use super::*;

mod actor;
mod series;

const ROOT: &str = "COGNIVIUM_RETENTION_RECOMPUTABLE_PAIR_ROOT";
const MODE: &str = "COGNIVIUM_RETENTION_RECOMPUTABLE_PAIR_MODE";
const REPORT: &str = "COGNIVIUM_RETENTION_RECOMPUTABLE_PAIR_REPORT";
const CHILD_ROOT: &str = "COGNIVIUM_RETENTION_RECOMPUTABLE_CHILD_ROOT";
const CASE: &str = "COGNIVIUM_RETENTION_RECOMPUTABLE_CASE";
const ARM: &str = "COGNIVIUM_RETENTION_RECOMPUTABLE_ARM";
const CHILD: &str =
    "engine::retention_control::build::tests::paired_perf::recomputable::recomputable_run_actor";
const PRESSURE_LIMIT_PERCENT: f64 = 5.0;

fn order(pair: usize) -> [&'static str; 2] {
    if pair.is_multiple_of(2) {
        ["durable", "recomputable"]
    } else {
        ["recomputable", "durable"]
    }
}

fn config(path: &Path, case: &str, arm: &str) -> io::Result<crate::DatabaseConfig> {
    case_groups(case)?;
    let recomputable = match arm {
        "durable" => false,
        "recomputable" => true,
        _ => return Err(error("unknown recomputable-run arm")),
    };
    let mut config = sync_config(path, None);
    config.retention_runtime.build_recomputable_sort_runs = recomputable;
    if case == "linked-external" {
        config
            .projection_migration
            .sort_policy
            .maximum_records_per_run = 2;
    }
    Ok(config)
}

#[test]
fn recomputable_matrix_order_and_independent_controls_are_fixed() {
    assert_eq!(pairs("smoke").unwrap(), 1);
    assert_eq!(pairs("formal").unwrap(), 30);
    assert_eq!(order(0), ["durable", "recomputable"]);
    assert_eq!(order(1), ["recomputable", "durable"]);
    for case in CASES {
        let durable = config(Path::new("unused"), case, "durable").unwrap();
        let candidate = config(Path::new("unused"), case, "recomputable").unwrap();
        assert_eq!(durable.retention_runtime.build_sync_participants, None);
        assert_eq!(candidate.retention_runtime.build_sync_participants, None);
        assert!(!durable.retention_runtime.build_recomputable_sort_runs);
        assert!(candidate.retention_runtime.build_recomputable_sort_runs);
        assert_eq!(
            candidate.projection_migration.sort_policy,
            durable.projection_migration.sort_policy
        );
    }
    assert!(config(Path::new("unused"), "empty", "automatic").is_err());
}

#[test]
#[ignore = "owned child actor, only run through ADR-0481 paired measurement"]
fn recomputable_run_actor() {
    actor::run().unwrap();
}

#[test]
#[ignore = "explicit persistent report root; formal requires production profile and 30 pairs per case"]
fn actual_engine_recomputable_run_paired_measurement() {
    series::run().unwrap();
}
