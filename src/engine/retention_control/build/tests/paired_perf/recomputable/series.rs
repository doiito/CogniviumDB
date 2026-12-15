use super::*;
use cognivium_testkit::{
    benchmark::{IoPressureSnapshot, command, distribution, paired_change_ci95, report_from_env},
    process::ChildGuard,
};
use std::{
    io::Read,
    process::{Command, Stdio},
};

fn append(file: &mut fs::File, value: &Value) -> io::Result<()> {
    serde_json::to_writer(&mut *file, value)?;
    file.write_all(b"\n")?;
    file.sync_all()
}

pub(super) fn run() -> io::Result<()> {
    let mode = std::env::var(MODE).map_err(error)?;
    let count = pairs(&mode)?;
    if mode == "formal" && (cfg!(debug_assertions) || env!("COGNIVIUM_BUILD_OPT_LEVEL") != "3") {
        return Err(error("formal measurement requires production profile"));
    }
    let root =
        PathBuf::from(std::env::var_os(ROOT).ok_or_else(|| error("missing persistent root"))?)
            .canonicalize()?;
    let filesystem = command(
        "findmnt",
        &[
            "-T",
            root.to_str().ok_or_else(|| error("non-UTF8 root"))?,
            "-n",
            "-o",
            "FSTYPE",
        ],
    )?;
    if root.starts_with("/tmp")
        || root.starts_with("/dev/shm")
        || matches!(filesystem.as_str(), "tmpfs" | "ramfs")
    {
        return Err(error("measurement requires persistent storage"));
    }
    let preflight = IoPressureSnapshot::capture()?;
    let (mut journal, mut environment) = report_from_env(REPORT)?;
    environment["cache_state"] =
        json!("fresh private durable copies; OS cache uncontrolled; no cold-cache claim");
    let topology = cognivium_testkit::benchmark::block_device::LeafBlockTopology::discover(&root)?;
    append(
        &mut journal,
        &json!({
            "kind":"provenance","schema":1,"mode":mode,"pairs":count,"cases":CASES,
            "parent_pid":std::process::id(),"environment":environment,"topology":topology,
            "default_eligible":false,"opt_level":env!("COGNIVIUM_BUILD_OPT_LEVEL"),
            "debug_assertions":cfg!(debug_assertions),
            "source_revision":env!("COGNIVIUM_BUILD_REVISION"),
            "source_dirty":env!("COGNIVIUM_BUILD_DIRTY"),"request":request(),
            "actor_timeout_seconds":120,"pressure_limit_percent":PRESSURE_LIMIT_PERCENT,
            "preflight_io_pressure":preflight,
        }),
    )?;
    if mode == "formal" && preflight.full.avg60 > PRESSURE_LIMIT_PERCENT {
        append(
            &mut journal,
            &json!({"kind":"summary","schema":1,"complete":false,"expected_arms":count * CASES.len() * 2,
                "recorded_arms":0,"failure":"preflight I/O pressure exceeds frozen limit",
                "io_pressure_eligible":false,"default_eligible":false}),
        )?;
        return Err(error("preflight I/O pressure exceeds frozen limit"));
    }
    let mut recorded = 0;
    let mut pressure_eligible = true;
    let result = collect(
        &root,
        count,
        &mut journal,
        &mut recorded,
        &mut pressure_eligible,
    );
    append(
        &mut journal,
        &json!({"kind":"summary","schema":1,"complete":result.is_ok(),
            "expected_arms":count * CASES.len() * 2,"recorded_arms":recorded,
            "failure":result.as_ref().err().map(ToString::to_string),
            "io_pressure_eligible":pressure_eligible,"default_eligible":false}),
    )?;
    result
}

fn collect(
    root: &Path,
    count: usize,
    journal: &mut fs::File,
    recorded: &mut usize,
    pressure_eligible: &mut bool,
) -> io::Result<()> {
    for case in CASES {
        let case_root = root.join(case);
        fs::create_dir(&case_root)?;
        let baseline = case_root.join("baseline");
        fixture::create(&baseline, case)?;
        let mut durable = Vec::with_capacity(count);
        let mut recomputable = Vec::with_capacity(count);
        for pair in 0..count {
            let mut previous = None;
            for arm in order(pair) {
                let path = case_root.join(format!("pair-{pair:02}-{arm}"));
                let setup = Instant::now();
                fixture::durable_copy(&baseline, &path)?;
                let copy_ns = u64::try_from(setup.elapsed().as_nanos()).map_err(error)?;
                let stdout = fs::OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(path.join("child.stdout"))?;
                let stderr = fs::OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(path.join("child.stderr"))?;
                let pressure_before = IoPressureSnapshot::capture()?;
                let mut child = ChildGuard(
                    Command::new(std::env::current_exe()?)
                        .args([CHILD, "--ignored", "--exact", "--nocapture"])
                        .env(CHILD_ROOT, &path)
                        .env(CASE, case)
                        .env(ARM, arm)
                        .stdout(Stdio::from(stdout))
                        .stderr(Stdio::from(stderr))
                        .spawn()?,
                );
                let pid = child.0.id();
                let status = wait(&mut child);
                let pressure_after = IoPressureSnapshot::capture()?;
                if pressure_before.full.avg60 > PRESSURE_LIMIT_PERCENT
                    || pressure_after.full.avg60 > PRESSURE_LIMIT_PERCENT
                {
                    *pressure_eligible = false;
                }
                let report = read_result(&path.join("result.json"));
                let valid = status.as_ref().is_ok_and(|s| s.success())
                    && report.as_ref().is_ok_and(|r| {
                        r["success"] == true
                            && r["pid"] == pid
                            && r["case"] == case
                            && r["arm"] == arm
                    });
                *recorded += 1;
                append(
                    journal,
                    &json!({"kind":"arm","schema":1,"case":case,"pair":pair,"arm":arm,
                        "pid":pid,"copy_ns":copy_ns,"io_pressure_before":pressure_before,
                        "io_pressure_after":pressure_after,"success":valid,
                        "child_status":status.as_ref().map(ToString::to_string).unwrap_or_else(ToString::to_string),
                        "report":report.as_ref().ok(),"report_error":report.as_ref().err().map(ToString::to_string)}),
                )?;
                if !valid {
                    return Err(error(
                        "failed or unproven actor; logs and partial journal retained",
                    ));
                }
                let report = report?;
                let elapsed = report["elapsed_ns"]
                    .as_u64()
                    .filter(|value| *value > 0)
                    .ok_or_else(|| error("missing positive elapsed time"))?;
                if arm == "durable" {
                    durable.push(elapsed);
                } else {
                    recomputable.push(elapsed);
                }
                if let Some(before) = previous {
                    equivalent(&before, &report, case)?;
                }
                previous = Some(report);
            }
        }
        append(
            journal,
            &json!({"kind":"case_summary","schema":1,"case":case,"samples":count,
                "durable":distribution(&durable),"recomputable":distribution(&recomputable),
                "relative_ci95":paired_change_ci95(&durable,&recomputable)}),
        )?;
    }
    Ok(())
}

fn wait(child: &mut ChildGuard) -> io::Result<std::process::ExitStatus> {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        if let Some(status) = child.0.try_wait()? {
            return Ok(status);
        }
        if Instant::now() >= deadline {
            child.0.kill()?;
            child.0.wait()?;
            return Err(error(
                "actor exceeded tool guard, not a new product deadline",
            ));
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn read_result(path: &Path) -> io::Result<Value> {
    let mut bytes = Vec::new();
    fs::File::open(path)?
        .take(128 * 1024 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 128 * 1024 {
        return Err(error("actor report exceeds limit"));
    }
    serde_json::from_slice(&bytes).map_err(error)
}

fn equivalent(a: &Value, b: &Value, case: &str) -> io::Result<()> {
    for key in ["input_head", "request", "manifest", "query_witness"] {
        if a.get(key).is_none_or(Value::is_null) || a[key] != b[key] {
            return Err(error(format!("paired {key} differs")));
        }
    }
    if normalized_ready(&a["ready"])? != normalized_ready(&b["ready"])? {
        return Err(error("Ready differs outside publication digest"));
    }
    let a_digest = &a["ready"]["artifact"]["publication_digest"];
    let b_digest = &b["ready"]["artifact"]["publication_digest"];
    if a_digest.is_null() || b_digest.is_null() || a_digest == b_digest {
        return Err(error("strategy-bound publication digests are not distinct"));
    }
    if a["parent_memory"] != b["parent_memory"] {
        return Err(error("paired parent memory receipt differs"));
    }
    equivalent_config(&a["configuration"], &b["configuration"])?;
    equivalent_io(&a["operation_io"], &b["operation_io"], case)?;
    equivalent_physical(&a["physical_observation"], &b["physical_observation"], case)
}

fn normalized_ready(value: &Value) -> io::Result<Value> {
    let mut value = value.clone();
    value
        .pointer_mut("/artifact")
        .and_then(Value::as_object_mut)
        .and_then(|artifact| artifact.remove("publication_digest"))
        .ok_or_else(|| error("Ready lacks publication digest"))?;
    Ok(value)
}

fn equivalent_config(a: &Value, b: &Value) -> io::Result<()> {
    if a["build_sync_participants"] != Value::Null || b["build_sync_participants"] != Value::Null {
        return Err(error("final publication policy is not Immediate"));
    }
    if a["build_recomputable_sort_runs"] == b["build_recomputable_sort_runs"] {
        return Err(error("paired recomputable configuration did not differ"));
    }
    let normalize = |value: &Value| -> io::Result<Value> {
        let mut policy = value["sort_policy"].clone();
        policy
            .as_object_mut()
            .ok_or_else(|| error("sort policy is not an object"))?
            .remove("scratch_run_durability");
        Ok(policy)
    };
    if normalize(a)? != normalize(b)? {
        return Err(error("paired sort policy differs outside durability"));
    }
    Ok(())
}

fn equivalent_io(a: &Value, b: &Value, case: &str) -> io::Result<()> {
    let durable_is_a = a["metadata_operations"].as_u64() > b["metadata_operations"].as_u64();
    let (durable, recomputable) = if durable_is_a { (a, b) } else { (b, a) };
    for field in [
        "admitted_data_bytes",
        "data_operations",
        "completed_data_bytes",
        "completed_read_bytes",
        "completed_write_bytes",
        "completed_unclassified_bytes",
        "bootstrap_metadata_operations",
        "failed_operations",
        "cancelled_operations",
    ] {
        if durable.get(field).is_none() || durable[field] != recomputable[field] {
            return Err(error(format!("paired operation I/O {field} differs")));
        }
    }
    let expected = if case == "linked-external" { 68 } else { 0 };
    let difference = durable["metadata_operations"]
        .as_u64()
        .and_then(|value| value.checked_sub(recomputable["metadata_operations"].as_u64()?))
        .ok_or_else(|| error("metadata operation count did not decrease"))?;
    if difference != expected {
        return Err(error("metadata operation delta violates frozen oracle"));
    }
    Ok(())
}

fn equivalent_physical(a: &Value, b: &Value, case: &str) -> io::Result<()> {
    actor::validate_physical(
        case,
        "durable",
        if a["scratch_file_sync_calls"] == 72 {
            a
        } else {
            b
        },
    )?;
    actor::validate_physical(
        case,
        "recomputable",
        if a["recomputable_run_sync_skips"] == 68 {
            a
        } else {
            b
        },
    )?;
    for field in [
        "scratch_runs_created",
        "scratch_runs_verified",
        "scratch_runs_removed",
        "scratch_directory_sync_calls",
        "scratch_workspaces_created",
        "scratch_workspaces_removed",
        "scratch_workspace_parent_syncs_completed",
        "scratch_owner_markers_installed",
        "scratch_peak_live_run_files",
        "scratch_peak_live_run_bytes",
    ] {
        if a.get(field).is_none() || a[field] != b[field] {
            return Err(error(format!("paired physical {field} differs")));
        }
    }
    Ok(())
}

#[test]
fn equivalence_requires_distinct_strategy_digest_and_exact_metadata_delta() {
    let ready = |digest: &str| json!({"state":"ready","artifact":{"publication_digest":digest}});
    let io = |metadata| {
        json!({"admitted_data_bytes":1,"data_operations":1,
        "completed_data_bytes":1,"completed_read_bytes":1,"completed_write_bytes":0,
        "completed_unclassified_bytes":0,"metadata_operations":metadata,
        "bootstrap_metadata_operations":0,"failed_operations":0,"cancelled_operations":0})
    };
    let physical = |syncs, skips| {
        json!({"scratch_runs_created":68,"scratch_runs_verified":68,
        "scratch_runs_removed":64,"scratch_file_sync_calls":syncs,"scratch_directory_sync_calls":8,
        "recomputable_run_sync_skips":skips,"scratch_workspaces_created":4,"scratch_workspaces_removed":4,
        "scratch_workspace_parent_syncs_completed":4,"scratch_owner_markers_installed":4,
        "scratch_peak_live_run_files":3,"scratch_peak_live_run_bytes":128})
    };
    let base = |ready, operation_io, physical_observation, recomputable| {
        json!({
            "input_head":1,"request":{},"manifest":{},"query_witness":{},"ready":ready,
            "parent_memory":{"used":0,"peak":1,"limit":2},"operation_io":operation_io,
            "physical_observation":physical_observation,
            "configuration":{"build_sync_participants":null,
                "build_recomputable_sort_runs":recomputable,"sort_policy":{"maximum_records_per_run":2,
                "scratch_run_durability":if recomputable {"recomputable"} else {"durable"}}}
        })
    };
    let durable = base(ready("a"), io(100), physical(72, 0), false);
    let candidate = base(ready("b"), io(32), physical(4, 68), true);
    equivalent(&durable, &candidate, "linked-external").unwrap();
    let mut invalid = candidate.clone();
    invalid["ready"]["artifact"]["publication_digest"] = json!("a");
    assert!(equivalent(&durable, &invalid, "linked-external").is_err());
    invalid = candidate.clone();
    invalid["operation_io"]["metadata_operations"] = json!(33);
    assert!(equivalent(&durable, &invalid, "linked-external").is_err());
}
