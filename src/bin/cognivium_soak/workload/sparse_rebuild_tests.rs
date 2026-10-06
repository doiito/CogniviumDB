//! Reproduce a fixed second-cycle build without rewriting its original evidence.
use std::path::PathBuf;
use std::time::Instant;

use cognivium_index_catalog::LifecycleState;
use cogniviumdb::Database;
use cogniviumdb::config::LearnedSparseConfigDocument;
use cogniviumdb::model::IndexBuildRequest;

use crate::assets::Fixture;
use crate::paths::RuntimeRoots;
use crate::runtime_config::RuntimeConfig;

struct PreserveOnFailure(Option<Fixture>);

impl Drop for PreserveOnFailure {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(fixture) = self.0.take()
        {
            eprintln!(
                "retained sparse rebuild fixture: {}",
                fixture.directory.keep().display()
            );
        }
    }
}

#[test]
#[ignore = "requires pinned offline model, persistent root and fixed window-64 backup"]
fn real_offline_sparse_second_generation_from_fixed_backup() {
    fixed_rebuild(false);
}

#[test]
#[ignore = "requires pinned offline model, persistent root and fixed window-64 backup"]
fn real_offline_sparse_second_generation_with_document_reuse() {
    fixed_rebuild(true);
}

fn fixed_rebuild(enable_reuse: bool) {
    let backup = PathBuf::from(
        std::env::var_os("COGNIVIUM_SPARSE_REBUILD_BACKUP").expect("explicit backup required"),
    );
    assert!(backup.is_absolute() && backup.is_dir());
    assert_eq!(std::fs::canonicalize(&backup).unwrap(), backup);
    let guard = PreserveOnFailure(Some(Fixture::prepare()));
    let fixture = guard.0.as_ref().unwrap();
    let root = fixture.directory.path();
    let database_root = root.join("rebuild-database");
    cognivium_backup_local::seed_verified_snapshot(&backup, &database_root, &Default::default())
        .unwrap();
    let (_, workload) = super::rotation_test_support::plan_and_workload_for_windows(68);
    let mut configured = crate::fixture_config::configured(&database_root, fixture);
    if enable_reuse {
        configured.learned_sparse.as_mut().unwrap().document_reuse =
            cognivium_learned_sparse_cache::DocumentReuseConfig {
                maximum_entries: 4_096,
                memory_hard_bytes: 64 * 1024 * 1024,
            };
    }
    let document =
        LearnedSparseConfigDocument::new(configured.learned_sparse.unwrap(), &Default::default())
            .unwrap();
    assert_eq!(document.runtime().generation_timeout_millis, 60_000);
    eprintln!(
        "fixed sparse reuse_enabled={enable_reuse} runtime_config_digest={:?}",
        document.digest()
    );
    let runtime = RuntimeConfig::new(
        &RuntimeRoots {
            control: root.join("control"),
            database: database_root,
            backups: root.join("backups"),
            restores: root.join("restores"),
            volatile_test_only: false,
        },
        &workload,
        Some(document),
    )
    .unwrap();
    let config = runtime.database_config().unwrap();
    assert_eq!(
        config.resources.retained_memory_hard_bytes,
        4 * 1024 * 1024 * 1024
    );
    let database = Database::open(config).unwrap();
    let before = database.metrics().unwrap();
    assert_eq!(
        before
            .learned_sparse_inference
            .unwrap()
            .document_reuse
            .enabled,
        enable_reuse
    );
    assert_eq!(before.commit_seq, 1495);
    let active = database
        .index_generations("system", "claim-sparse")
        .unwrap()
        .into_iter()
        .find(|record| record.state == LifecycleState::Active)
        .unwrap();
    assert_eq!(active.descriptor.generation.0, 2);
    assert!(
        serde_json::from_slice::<serde_json::Value>(&active.provider_config).unwrap()
            == serde_json::from_slice::<serde_json::Value>(
                &runtime.learned_sparse().unwrap().runtime().provider_config
            )
            .unwrap(),
        "restored provider configuration differs from the fixed runtime"
    );
    assert!(database.verify().unwrap().valid);
    assert_eq!(
        database.metrics().unwrap().learned_sparse_inference,
        before.learned_sparse_inference,
        "verification must not consume model inference"
    );
    let started = Instant::now();
    let result = database.build_index_generation(
        "system",
        "fixed-second-sparse-build",
        &IndexBuildRequest {
            index_id: "claim-sparse".into(),
            provider: "builtin.sparse.paged".into(),
            config: serde_json::from_slice(&active.provider_config).unwrap(),
        },
    );
    let elapsed = started.elapsed();
    let after = database.metrics().unwrap();
    eprintln!(
        "fixed sparse rebuild elapsed_ms={} success={} external_before={:?} external_after={:?} inference_before={:?} inference_after={:?} parent={:?}",
        elapsed.as_millis(),
        result.is_ok(),
        before.index_external_build,
        after.index_external_build,
        before.learned_sparse_inference,
        after.learned_sparse_inference,
        after.resource_governor.retained_memory
    );
    let first = before.learned_sparse_inference.unwrap().execution;
    let last = after.learned_sparse_inference.unwrap().execution;
    for (phase, first, last) in [
        ("admission", first.admission, last.admission),
        ("preparation", first.preparation, last.preparation),
        ("forward", first.forward, last.forward),
        ("postprocess", first.postprocess, last.postprocess),
    ] {
        eprintln!(
            "fixed sparse phase={phase} attempts={} errors={} deadline_errors={} elapsed_us={} lifetime_max_us={}",
            last.attempts_total
                .checked_sub(first.attempts_total)
                .unwrap(),
            last.errors_total.checked_sub(first.errors_total).unwrap(),
            last.deadline_errors_total
                .checked_sub(first.deadline_errors_total)
                .unwrap(),
            last.elapsed_micros_total
                .checked_sub(first.elapsed_micros_total)
                .unwrap(),
            last.elapsed_micros_max
        );
    }
    eprintln!(
        "fixed sparse input_records={} active_tokens={} padded_tokens={}",
        last.input_records_total
            .checked_sub(first.input_records_total)
            .unwrap(),
        last.active_tokens_total
            .checked_sub(first.active_tokens_total)
            .unwrap(),
        last.padded_tokens_total
            .checked_sub(first.padded_tokens_total)
            .unwrap()
    );
    let result = result.unwrap();
    assert_eq!(result.commit_seq, 1496);
    assert_eq!(result.version, 3);
    assert!(database.verify().unwrap().valid);
    assert_eq!(
        after.index_external_build.source_pull_errors_total,
        before.index_external_build.source_pull_errors_total
    );
    assert_eq!(
        after.index_external_build.source_pull_records_total
            - before.index_external_build.source_pull_records_total,
        256
    );
    if enable_reuse {
        assert!(
            after
                .learned_sparse_inference
                .unwrap()
                .document_reuse
                .document_hits
                > before
                    .learned_sparse_inference
                    .unwrap()
                    .document_reuse
                    .document_hits
        );
    }
}
