use super::*;
use cognivium_retention_runtime::RetentionBuildPhysicalObservation;
use cognivium_testkit::benchmark::{
    block_device::{BlockStatSnapshot, LeafBlockTopology},
    process_io_counters,
    process_memory::ProcessMemory,
};

pub(super) fn run() -> io::Result<()> {
    let path =
        PathBuf::from(std::env::var_os(CHILD_ROOT).ok_or_else(|| error("missing child root"))?);
    let case = std::env::var(CASE).map_err(error)?;
    let arm = std::env::var(ARM).map_err(error)?;
    let configuration = config(&path, &case, &arm)?;
    let recomputable = configuration.retention_runtime.build_recomputable_sort_runs;
    let mut effective_sort_policy = configuration.projection_migration.sort_policy;
    effective_sort_policy.scratch_run_durability = if recomputable {
        cognivium_external_sort::ScratchRunDurability::Recomputable
    } else {
        cognivium_external_sort::ScratchRunDurability::Durable
    };
    let configuration_receipt = json!({
        "sort_policy": effective_sort_policy,
        "build_sync_participants": configuration.retention_runtime.build_sync_participants,
        "build_recomputable_sort_runs": recomputable,
    });
    let db = Database::open(configuration).map_err(error)?;
    let initial = record(&db);
    if initial.state != RetentionLifecycleState::Building || initial.artifact.is_some() {
        return Err(error("input is not an unbuilt Building generation"));
    }
    let head = db.metrics().map_err(error)?.commit_seq;
    let memory = control_memory(&db);
    let topology = LeafBlockTopology::discover(&path)?;
    let block_before = BlockStatSnapshot::capture(&topology)?;
    let before = ProcessMemory::capture()?;
    let io_before = process_io_counters().ok_or_else(|| error("missing process I/O"))?;
    let command = request();
    let manage = scope();
    let started = Instant::now();
    let result = db.build_retention_generation(
        "system",
        1,
        "recomputable-paired-build",
        &command,
        &manage,
        Deadline::unbounded(),
    );
    let elapsed = u64::try_from(started.elapsed().as_nanos()).map_err(error)?;
    let io_after = process_io_counters().ok_or_else(|| error("missing process I/O"))?;
    let after = ProcessMemory::capture()?;
    let block_after = BlockStatSnapshot::capture(&topology)?;
    let block_io = block_after.checked_delta(&block_before)?;
    let delta = |a: [u64; 2], b: [u64; 2]| -> io::Result<[u64; 2]> {
        Ok([
            b[0].checked_sub(a[0])
                .ok_or_else(|| error("I/O counter regressed"))?,
            b[1].checked_sub(a[1])
                .ok_or_else(|| error("I/O counter regressed"))?,
        ])
    };
    let mut report = json!({
        "schema": 1,
        "case": case,
        "arm": arm,
        "pid": std::process::id(),
        "success": false,
        "elapsed_ns": elapsed,
        "input_head": head,
        "request": command,
        "configuration": configuration_receipt,
        "query_witness": null,
        "memory_before": before,
        "memory_after": after,
        "parent_memory": null,
        "process_io": {
            "storage_bytes": delta(io_before.storage_bytes, io_after.storage_bytes)?,
            "read_write_calls": delta(io_before.read_write_calls, io_after.read_write_calls)?,
        },
        "block_io": block_io,
        "operation_io": null,
        "physical_observation": null,
        "ready": null,
        "manifest": null,
        "failure": null,
    });
    match result {
        Err(failure) => {
            let progress = failure.progress();
            report["operation_io"] = serde_json::to_value(progress.io)?;
            report["physical_observation"] = physical_json(progress.physical_observation);
            report["parent_memory"] = serde_json::to_value(memory.usage())?;
            report["failure"] = json!({
                "stage": "build",
                "error": failure.error().to_string(),
                "progress": progress,
            });
            save(&path.join("result.json"), &report)?;
            return Err(error(
                "original Engine build failed; original error retained in result",
            ));
        }
        Ok(receipt) => {
            let progress = receipt.progress();
            report["operation_io"] = serde_json::to_value(progress.io)?;
            report["physical_observation"] = physical_json(progress.physical_observation);
            if receipt.view().commit_seq != head + 1 || receipt.view().idempotent_replay {
                return Err(error("build did not commit exactly one fresh Ready"));
            }
            drop(receipt);
        }
    }
    let validation = super::super::actor::validate(&db, &case, head, "recomputable-paired-build");
    match validation {
        Ok((ready, manifest, witness)) => {
            report["ready"] = ready;
            report["manifest"] = manifest;
            report["query_witness"] = witness;
            report["success"] = json!(true);
        }
        Err(failure) => {
            report["failure"] = json!({"stage":"result-verify","error":failure.to_string()});
            save(&path.join("result.json"), &report)?;
            return Err(failure);
        }
    }
    if memory.usage().used != 0 {
        return Err(error("control request memory leaked"));
    }
    report["parent_memory"] = serde_json::to_value(memory.usage())?;
    validate_physical(&case, &arm, &report["physical_observation"])?;
    save(&path.join("result.json"), &report)
}

fn physical_json(value: Option<RetentionBuildPhysicalObservation>) -> Value {
    value.map_or(Value::Null, |value| {
        json!({
            "scratch_runs_created": value.scratch_runs_created,
            "scratch_runs_verified": value.scratch_runs_verified,
            "scratch_runs_removed": value.scratch_runs_removed,
            "scratch_file_sync_calls": value.scratch_file_sync_calls,
            "scratch_directory_sync_calls": value.scratch_directory_sync_calls,
            "recomputable_run_sync_skips": value.recomputable_run_sync_skips,
            "scratch_workspaces_created": value.scratch_workspaces_created,
            "scratch_workspaces_removed": value.scratch_workspaces_removed,
            "scratch_workspace_parent_syncs_completed": value.scratch_workspace_parent_syncs_completed,
            "scratch_owner_markers_installed": value.scratch_owner_markers_installed,
            "scratch_peak_live_run_files": value.scratch_peak_live_run_files,
            "scratch_peak_live_run_bytes": value.scratch_peak_live_run_bytes,
        })
    })
}

pub(super) fn validate_physical(case: &str, arm: &str, value: &Value) -> io::Result<()> {
    let observed: [u64; 12] = [
        "scratch_runs_created",
        "scratch_runs_verified",
        "scratch_runs_removed",
        "scratch_file_sync_calls",
        "scratch_directory_sync_calls",
        "recomputable_run_sync_skips",
        "scratch_workspaces_created",
        "scratch_workspaces_removed",
        "scratch_workspace_parent_syncs_completed",
        "scratch_owner_markers_installed",
        "scratch_peak_live_run_files",
        "scratch_peak_live_run_bytes",
    ]
    .map(|field| value.get(field).and_then(Value::as_u64).unwrap_or(u64::MAX));
    if observed.contains(&u64::MAX) {
        return Err(error("physical observation is missing or invalid"));
    }
    if case != "linked-external" {
        if observed != [0; 12] {
            return Err(error("resident build reported external scratch work"));
        }
        return Ok(());
    }
    let expected_file_syncs = if arm == "durable" { 72 } else { 4 };
    let expected_skips = if arm == "durable" { 0 } else { 68 };
    if observed[0] != 68
        || observed[1] != 68
        || observed[2] != 64
        || observed[3] != expected_file_syncs
        || observed[5] != expected_skips
        || observed[6] != 4
        || observed[7] != 4
        || observed[8] != 4
        || observed[9] != 4
        || observed[4] != 8
        || observed[10] == 0
        || observed[11] == 0
    {
        return Err(error(
            "physical observation violates frozen external oracle",
        ));
    }
    Ok(())
}

#[test]
fn physical_oracle_rejects_missing_zero_and_wrong_durability_counts() {
    let zero = physical_json(Some(Default::default()));
    validate_physical("empty", "durable", &zero).unwrap();
    assert!(validate_physical("linked-external", "durable", &zero).is_err());
    assert!(validate_physical("empty", "durable", &Value::Null).is_err());
    let mut external = json!({
        "scratch_runs_created":68,"scratch_runs_verified":68,"scratch_runs_removed":64,
        "scratch_file_sync_calls":72,"scratch_directory_sync_calls":8,
        "recomputable_run_sync_skips":0,"scratch_workspaces_created":4,
        "scratch_workspaces_removed":4,"scratch_workspace_parent_syncs_completed":4,
        "scratch_owner_markers_installed":4,"scratch_peak_live_run_files":3,
        "scratch_peak_live_run_bytes":128
    });
    validate_physical("linked-external", "durable", &external).unwrap();
    external["scratch_file_sync_calls"] = json!(4);
    external["recomputable_run_sync_skips"] = json!(68);
    validate_physical("linked-external", "recomputable", &external).unwrap();
    external["scratch_runs_verified"] = json!(67);
    assert!(validate_physical("linked-external", "recomputable", &external).is_err());
}
