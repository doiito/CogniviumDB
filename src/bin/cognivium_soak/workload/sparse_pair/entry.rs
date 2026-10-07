//! Explicit, fail-closed real-model test entry. No volatile test bypass exists.
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;

use super::super::sparse_pair_config::SparsePairConfig;
use super::admission::{FrozenBackup, RootAdmission, canonical_directory};
use super::case::{ArmRequest, execute};
use super::evidence_io::{self, Result};
use super::journal::Journal;
use super::provenance::{self, BuildArtifact, Compiled, Launch};
use super::record::{Failure, Stage};
use super::series::{self, Preserve, SeriesError};
use crate::assets::Fixture;
use crate::paired_samples::Arm;
use crate::paths::RuntimeRoots;
use crate::runtime_config::RuntimeConfig;

#[test]
#[ignore = "requires artifact-bound production launcher, pinned offline model and persistent 8 GiB roots"]
fn real_offline_sparse_paired_rebuild() {
    let result = entry();
    assert!(result.is_ok(), "paired entry failed: {:?}", result.err());
}

fn entry() -> Result<()> {
    let run_root = PathBuf::from(
        std::env::var_os("COGNIVIUM_SPARSE_PAIR_RUN").ok_or("SPARSE_PAIR_LAUNCH_REQUIRED")?,
    );
    canonical_directory(&run_root)?;
    // Repeated invocation cannot overwrite an earlier setup or sampling report.
    evidence_io::write_new(
        &run_root.join("setup-start.json"),
        &serde_json::json!({"state":"starting", "schema_version":1}),
    )?;
    let result =
        catch_unwind(AssertUnwindSafe(|| run(&run_root))).unwrap_or(Err("SPARSE_PAIR_SETUP_PANIC"));
    evidence_io::write_new(
        &run_root.join("entry-result.json"),
        &serde_json::json!({
            "schema_version":1, "completed":result.is_ok(), "error_code":result.as_ref().err(),
            "production_certified":false,
        }),
    )?;
    result
}

fn run(run_root: &std::path::Path) -> Result<()> {
    let launch: Launch = serde_json::from_slice(&evidence_io::read(
        &run_root.join("launch.json"),
        64 * 1024,
    )?)
    .map_err(|_| "SPARSE_PAIR_LAUNCH_JSON")?;
    let artifact: BuildArtifact = serde_json::from_slice(&evidence_io::read(
        &run_root.join("artifact.json"),
        64 * 1024,
    )?)
    .map_err(|_| "SPARSE_PAIR_ARTIFACT_JSON")?;
    let executable_digest = evidence_io::self_sha256()?;
    let plan = provenance::validate(
        &launch,
        &artifact,
        Compiled {
            revision: env!("COGNIVIUM_BUILD_REVISION"),
            dirty: env!("COGNIVIUM_BUILD_DIRTY"),
            opt_level: env!("COGNIVIUM_BUILD_OPT_LEVEL"),
            debug_assertions: cfg!(debug_assertions),
            executable_sha256: &executable_digest,
        },
    )?;
    if launch.run_root != run_root
        || launch.source_root != std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        || std::env::current_exe().map_err(|_| "SPARSE_PAIR_EXECUTABLE")?
            != artifact.selected.executable
        || std::env::var_os("ORT_DISABLE_TELEMETRY").as_deref() != Some(std::ffi::OsStr::new("1"))
        || std::env::var_os("COGNIVIUM_SPARSE_TEST_ASSETS").as_deref()
            != Some(launch.roots.assets.as_os_str())
        || std::env::var_os("COGNIVIUM_SPARSE_TEST_ROOT").as_deref()
            != Some(launch.roots.data.as_os_str())
    {
        return Err("SPARSE_PAIR_LAUNCH_IDENTITY");
    }
    let machine = rustix::system::uname();
    if !matches!(std::env::consts::ARCH, "x86_64" | "aarch64")
        || machine.machine().to_bytes() != std::env::consts::ARCH.as_bytes()
    {
        return Err("SPARSE_PAIR_NATIVE_ARCH");
    }
    let roots = RootAdmission::new(&launch.roots, run_root)?;
    let backup = FrozenBackup::read(&launch.roots.backup)?;
    roots.check()?;
    let fixture = Preserve::new(Fixture::prepare());
    let configured = crate::fixture_config::configured(
        &fixture.owner().directory.path().join("unused"),
        fixture.owner(),
    );
    let pair = SparsePairConfig::from_disabled(
        configured
            .learned_sparse
            .ok_or("SPARSE_PAIR_CONFIG_MISSING")?,
    )
    .map_err(|_| "SPARSE_PAIR_CONFIG")?;
    let mut documents = Vec::with_capacity(2);
    for arm in [Arm::Disabled, Arm::Reuse] {
        documents.push(
            serde_json::from_slice::<serde_json::Value>(pair.document(arm).canonical_json())
                .map_err(|_| "SPARSE_PAIR_CONFIG")?,
        );
    }
    let definition = serde_json::json!({
        "schema_version":1,"mode":launch.mode,"pairs":launch.pairs,
        "launch":launch,"artifact":artifact,"root_evidence":roots,"source":backup,
        "model":fixture.owner().manifest.identity,"native":fixture.owner().native_digest,
        "config_digests":pair.digests(),"config_documents":documents,
        "native_arch":std::env::consts::ARCH,"rustc":env!("COGNIVIUM_BUILD_RUSTC_RELEASE"),
        "generation_timeout_millis":60_000,"parent_memory_bytes":4_u64*1024*1024*1024,
        "acceptance_policy":super::policy::ACCEPTANCE_POLICY,
        "source_records":256,"cache_state":"recovery-populated-not-all-cold",
        "physical_media_verified":false,"production_certified":false,
    });
    let mut journal = Journal::create_bound(
        &run_root.join("series.jsonl"),
        plan,
        pair.digests(),
        &definition,
    )
    .map_err(|_| "SPARSE_PAIR_REPORT_IO")?;
    evidence_io::write_new(
        &run_root.join("setup-ready.json"),
        &serde_json::json!({
            "schema_version":1,"state":"ready","series_identity":journal.identity(),
            "fixture_root":fixture.owner().directory.path(),
        }),
    )?;
    let (_, workload) = super::super::rotation_test_support::plan_and_workload_for_windows(68);
    let summary = series::run(fixture.into_owner(), &mut journal, |_, root, sample| {
        let database_root = root.join(sample.arm.name());
        let runtime = RuntimeConfig::new(
            &RuntimeRoots {
                control: root.join("control"),
                database: database_root.clone(),
                backups: root.join("backups"),
                restores: root.join("restores"),
                volatile_test_only: false,
            },
            &workload,
            Some(pair.document(sample.arm).clone()),
        )
        .map_err(|_| SeriesError::Setup)?;
        Ok(execute(
            ArmRequest {
                backup: &launch.roots.backup,
                database_root: &database_root,
                expected_manifest: &backup.manifest,
                runtime: &runtime,
                sample,
            },
            |stage| {
                if stage == Stage::Close {
                    return Ok(());
                }
                roots.check().map_err(|code| Failure::new(stage, code))
            },
        ))
    })
    .map_err(|_| "SPARSE_PAIR_SERIES_FAILED")?;
    if !summary.all_passed {
        return Err("SPARSE_PAIR_SAMPLES_FAILED");
    }
    Ok(())
}
