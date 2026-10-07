//! Execute one arm against the real restore/open/build/verify APIs.
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::time::Instant;

use cognivium_backup_local::{BackupLimits, BackupManifest, seed_verified_snapshot};
use cognivium_index_catalog::LifecycleState;
use cogniviumdb::Database;
use cogniviumdb::engine::DatabaseResourceObserver;
use cogniviumdb::model::IndexBuildRequest;

use super::record::{ArmReceipt, Failure, Stage, WorkCounters, resources_zero, verify_counts};
use crate::paired_samples::{Arm, Sample};
use crate::runtime_config::RuntimeConfig;

pub(super) struct ArmRequest<'a> {
    pub backup: &'a Path,
    pub database_root: &'a Path,
    pub expected_manifest: &'a BackupManifest,
    pub runtime: &'a RuntimeConfig,
    pub sample: Sample,
}

/// Hooks run before a stage, outside build timing. They cannot change a receipt.
/// The series runner supplies a no-op; fault tests inject errors and panics.
pub(super) fn execute(
    request: ArmRequest<'_>,
    mut hook: impl FnMut(Stage) -> Result<(), Failure>,
) -> ArmReceipt {
    let receipt = ArmReceipt::new(
        request.sample,
        request
            .runtime
            .learned_sparse()
            .map_or([0; 32], |doc| doc.digest()),
        request.runtime.digest().unwrap_or([0; 32]),
    );
    execute_body(receipt, &mut hook, |receipt, observer, hook| {
        run(&request, receipt, observer, hook)
    })
}

pub(super) fn execute_body<H: FnMut(Stage) -> Result<(), Failure>>(
    mut receipt: ArmReceipt,
    hook: &mut H,
    body: impl FnOnce(
        &mut ArmReceipt,
        &mut Option<DatabaseResourceObserver>,
        &mut H,
    ) -> Result<(), Failure>,
) -> ArmReceipt {
    let mut observer: Option<DatabaseResourceObserver> = None;
    let outcome = catch_unwind(AssertUnwindSafe(|| body(&mut receipt, &mut observer, hook)));
    receipt.failure = match outcome {
        Ok(Ok(())) => None,
        Ok(Err(failure)) => Some(failure),
        Err(_) => Some(Failure::new(receipt.current, "SPARSE_PAIR_PANIC")),
    };
    // `run` owns Database. It has dropped on return/error/unwind before this read.
    receipt.current = Stage::Close;
    let close = catch_unwind(AssertUnwindSafe(|| {
        hook(Stage::Close)?;
        let observer = observer
            .as_ref()
            .ok_or_else(|| Failure::new(Stage::Close, "SPARSE_PAIR_CLOSE_UNOBSERVED"))?;
        let snapshot = observer
            .snapshot()
            .map_err(|e| Failure::database(Stage::Close, &e))?;
        let zero = resources_zero(&snapshot);
        receipt.close = Some(snapshot);
        if !zero {
            return Err(Failure::new(Stage::Close, "SPARSE_PAIR_RESOURCES_RETAINED"));
        }
        receipt.completed.push(Stage::Close);
        Ok(())
    }));
    receipt.close_failure = match close {
        Ok(Ok(())) => None,
        Ok(Err(failure)) => Some(failure),
        Err(_) => Some(Failure::new(Stage::Close, "SPARSE_PAIR_PANIC")),
    };
    receipt
}

fn begin(
    receipt: &mut ArmReceipt,
    hook: &mut impl FnMut(Stage) -> Result<(), Failure>,
    stage: Stage,
) -> Result<(), Failure> {
    receipt.current = stage;
    hook(stage)
}

fn require(condition: bool, stage: Stage, code: &'static str) -> Result<(), Failure> {
    condition
        .then_some(())
        .ok_or_else(|| Failure::new(stage, code))
}

fn run(
    request: &ArmRequest<'_>,
    receipt: &mut ArmReceipt,
    observer: &mut Option<DatabaseResourceObserver>,
    hook: &mut impl FnMut(Stage) -> Result<(), Failure>,
) -> Result<(), Failure> {
    begin(receipt, hook, Stage::Restore)?;
    let document = request
        .runtime
        .learned_sparse()
        .ok_or_else(|| Failure::new(Stage::Restore, "SPARSE_PAIR_CONFIG_MISSING"))?;
    let config = request
        .runtime
        .database_config()
        .map_err(|_| Failure::new(Stage::Restore, "SPARSE_PAIR_RUNTIME_CONFIG"))?;
    require(
        request.runtime.digest().is_ok()
            && config.data_dir == request.database_root
            && config.resources.retained_memory_hard_bytes == 4 * 1024 * 1024 * 1024
            && document.runtime().generation_timeout_millis == 60_000,
        Stage::Restore,
        "SPARSE_PAIR_RUNTIME_CONFIG",
    )?;
    let restored = seed_verified_snapshot(
        request.backup,
        request.database_root,
        &BackupLimits::default(),
    )
    .map_err(|error| Failure::new(Stage::Restore, &error.code))?;
    require(
        &restored == request.expected_manifest,
        Stage::Restore,
        "SPARSE_PAIR_SOURCE_IDENTITY",
    )?;
    receipt.completed.push(Stage::Restore);

    begin(receipt, hook, Stage::Open)?;
    let database = Database::open(config).map_err(|e| Failure::database(Stage::Open, &e))?;
    *observer = Some(
        database
            .benchmark_resource_observer()
            .map_err(|e| Failure::database(Stage::Open, &e))?,
    );
    receipt.completed.push(Stage::Open);
    receipt.before = Some(
        database
            .metrics()
            .map_err(|e| Failure::database(Stage::Open, &e))?
            .into(),
    );

    begin(receipt, hook, Stage::SourceVerify)?;
    let before = receipt.before.expect("captured above");
    let inference = before
        .inference
        .ok_or_else(|| Failure::new(Stage::SourceVerify, "SPARSE_PAIR_INFERENCE_MISSING"))?;
    require(
        before.commit_seq == 1495
            && restored.commit_seq == 1495
            && inference.document_reuse.enabled == (request.sample.arm == Arm::Reuse),
        Stage::SourceVerify,
        "SPARSE_PAIR_SOURCE_STATE",
    )?;
    let active = database
        .index_generations("system", "claim-sparse")
        .map_err(|e| Failure::database(Stage::SourceVerify, &e))?
        .into_iter()
        .find(|record| record.state == LifecycleState::Active)
        .ok_or_else(|| Failure::new(Stage::SourceVerify, "SPARSE_PAIR_ACTIVE_MISSING"))?;
    let provider = serde_json::from_slice::<serde_json::Value>(&active.provider_config)
        .map_err(|_| Failure::new(Stage::SourceVerify, "SPARSE_PAIR_PROVIDER_JSON"))?;
    let expected_provider =
        serde_json::from_slice::<serde_json::Value>(&document.runtime().provider_config)
            .map_err(|_| Failure::new(Stage::SourceVerify, "SPARSE_PAIR_PROVIDER_JSON"))?;
    require(
        active.descriptor.generation.0 == 2 && provider == expected_provider,
        Stage::SourceVerify,
        "SPARSE_PAIR_PROVIDER_IDENTITY",
    )?;
    let verification = database
        .verify()
        .map_err(|e| Failure::database(Stage::SourceVerify, &e))?;
    require(
        verification.valid && verification.commit_seq == 1495,
        Stage::SourceVerify,
        "SPARSE_PAIR_SOURCE_VERIFY",
    )?;
    require(
        database
            .metrics()
            .map_err(|e| Failure::database(Stage::SourceVerify, &e))?
            .learned_sparse_inference
            == before.inference,
        Stage::SourceVerify,
        "SPARSE_PAIR_VERIFY_INFERRED",
    )?;
    receipt.completed.push(Stage::SourceVerify);

    begin(receipt, hook, Stage::Build)?;
    let build = IndexBuildRequest {
        index_id: "claim-sparse".into(),
        provider: "builtin.sparse.paged".into(),
        config: provider,
    };
    let result = observe_build(
        receipt,
        || database.build_index_generation("system", "fixed-second-sparse-build", &build),
        || database.metrics().map(Into::into),
    )?;
    receipt.completed.push(Stage::Build);

    begin(receipt, hook, Stage::ResultVerify)?;
    require(
        result.commit_seq == 1496 && result.version == 3,
        Stage::ResultVerify,
        "SPARSE_PAIR_RESULT_STATE",
    )?;
    let after = receipt
        .after
        .as_ref()
        .ok_or_else(|| Failure::new(Stage::ResultVerify, "SPARSE_PAIR_METRICS_MISSING"))?;
    verify_counts(&before, after, request.sample.arm)?;
    let verification = database
        .verify()
        .map_err(|e| Failure::database(Stage::ResultVerify, &e))?;
    require(
        verification.valid && verification.commit_seq == 1496,
        Stage::ResultVerify,
        "SPARSE_PAIR_RESULT_VERIFY",
    )?;
    receipt.completed.push(Stage::ResultVerify);
    Ok(())
}

pub(super) fn observe_build<T>(
    receipt: &mut ArmReceipt,
    operation: impl FnOnce() -> cogniviumdb::Result<T>,
    capture: impl FnOnce() -> cogniviumdb::Result<WorkCounters>,
) -> Result<T, Failure> {
    let started = Instant::now();
    let result = operation();
    receipt.build_elapsed_nanos = u64::try_from(started.elapsed().as_nanos()).ok();
    // A secondary metrics failure/panic must not erase the primary build error.
    match catch_unwind(AssertUnwindSafe(capture)) {
        Ok(Ok(snapshot)) => receipt.after = Some(snapshot),
        Ok(Err(error)) => {
            receipt.diagnostic_failure = Some(Failure::database(Stage::Build, &error))
        }
        Err(_) => {
            receipt.diagnostic_failure =
                Some(Failure::new(Stage::Build, "SPARSE_PAIR_METRICS_PANIC"))
        }
    }
    let result = result.map_err(|e| Failure::database(Stage::Build, &e))?;
    require(
        receipt.build_elapsed_nanos.is_some(),
        Stage::Build,
        "SPARSE_PAIR_TIMING_OVERFLOW",
    )?;
    Ok(result)
}
