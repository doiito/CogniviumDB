//! Opt-in actual Engine measurement; not linked into normal database builds.
use super::*;
use serde_json::{Value, json};
use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    time::Instant,
};

mod actor;
mod fixture;
mod recomputable;
mod series;

const ROOT: &str = "COGNIVIUM_RETENTION_PAIR_ROOT";
const MODE: &str = "COGNIVIUM_RETENTION_PAIR_MODE";
const CHILD_ROOT: &str = "COGNIVIUM_RETENTION_PAIR_CHILD_ROOT";
const CASE: &str = "COGNIVIUM_RETENTION_PAIR_CASE";
const ARM: &str = "COGNIVIUM_RETENTION_PAIR_ARM";
const CHILD: &str =
    "engine::retention_control::build::tests::paired_perf::paired_publication_actor";
const CASES: [&str; 3] = ["empty", "linked-resident", "linked-external"];

fn case_groups(case: &str) -> io::Result<usize> {
    match case {
        "empty" => Ok(0),
        "linked-resident" => Ok(8),
        "linked-external" => Ok(32),
        _ => Err(io::Error::other("unknown paired workload")),
    }
}

fn pairs(mode: &str) -> io::Result<usize> {
    match mode {
        "smoke" => Ok(1),
        "formal" => Ok(30),
        _ => Err(io::Error::other("paired mode must be smoke or formal")),
    }
}

fn order(pair: usize) -> [&'static str; 2] {
    if pair.is_multiple_of(2) {
        ["immediate", "batched4"]
    } else {
        ["batched4", "immediate"]
    }
}

fn config(path: &Path, case: &str, arm: &str) -> io::Result<crate::DatabaseConfig> {
    case_groups(case)?;
    let participants = match arm {
        "immediate" => None,
        "batched4" => Some(4),
        _ => return Err(io::Error::other("unknown paired arm")),
    };
    let mut config = sync_config(path, participants);
    if case == "linked-external" {
        config
            .projection_migration
            .sort_policy
            .maximum_records_per_run = 2;
    }
    Ok(config)
}

fn save(path: &Path, value: &Value) -> io::Result<()> {
    let mut file = fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)?;
    serde_json::to_writer(&mut file, value)?;
    file.write_all(b"\n")?;
    file.sync_all()
}

fn error(value: impl std::fmt::Display) -> io::Error {
    io::Error::other(value.to_string())
}

#[test]
fn paired_modes_case_sizes_order_and_defaults_are_fixed() {
    assert_eq!(pairs("formal").unwrap(), 30);
    assert_eq!(pairs("smoke").unwrap(), 1);
    for bad in ["", "29", "pilot", "FORMAL"] {
        assert!(pairs(bad).is_err());
    }
    assert_eq!(order(0), ["immediate", "batched4"]);
    assert_eq!(order(1), ["batched4", "immediate"]);
    for (case, groups) in CASES.into_iter().zip([0, 8, 32]) {
        assert_eq!(case_groups(case).unwrap(), groups);
        let a = config(Path::new("unused"), case, "immediate").unwrap();
        let b = config(Path::new("unused"), case, "batched4").unwrap();
        assert_eq!(a.retention_runtime.build_sync_participants, None);
        assert_eq!(b.retention_runtime.build_sync_participants, Some(4));
        assert_eq!(
            a.projection_migration.sort_policy,
            b.projection_migration.sort_policy
        );
    }
    assert!(config(Path::new("unused"), "missing", "immediate").is_err());
    assert!(config(Path::new("unused"), "empty", "auto").is_err());
}

#[test]
#[ignore = "owned child actor, only run through the paired measurement"]
fn paired_publication_actor() {
    actor::run().unwrap();
}

#[test]
#[ignore = "explicit persistent report root; formal requires production profile and 30 pairs per case"]
fn actual_engine_publication_paired_measurement() {
    series::run().unwrap();
}
