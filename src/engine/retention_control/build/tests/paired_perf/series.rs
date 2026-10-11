use super::*;
use cognivium_testkit::{
    benchmark::{command, distribution, paired_change_ci95, report_from_env},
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
    let (mut journal, mut environment) = report_from_env("COGNIVIUM_RETENTION_PAIR_REPORT")?;
    environment["cache_state"] =
        json!("fresh private durable copies; OS cache uncontrolled; no cold-cache claim");
    let topology = cognivium_testkit::benchmark::block_device::LeafBlockTopology::discover(&root)?;
    append(
        &mut journal,
        &json!({"kind":"provenance","schema":1,"mode":mode,"pairs":count,
        "cases":CASES,"candidate_participants":4,"parent_pid":std::process::id(),
        "environment":environment,"topology":topology,"default_eligible":false,
        "opt_level":env!("COGNIVIUM_BUILD_OPT_LEVEL"),"debug_assertions":cfg!(debug_assertions),
        "source_revision":env!("COGNIVIUM_BUILD_REVISION"),"source_dirty":env!("COGNIVIUM_BUILD_DIRTY"),
        "request":request(),"actor_timeout_seconds":120}),
    )?;
    let mut recorded = 0;
    let result = collect(&root, count, &mut journal, &mut recorded);
    append(
        &mut journal,
        &json!({"kind":"summary","schema":1,"complete":result.is_ok(),
        "expected_arms":count * CASES.len() * 2,"recorded_arms":recorded,
        "failure":result.as_ref().err().map(ToString::to_string),"default_eligible":false}),
    )?;
    result
}

fn collect(
    root: &Path,
    count: usize,
    journal: &mut fs::File,
    recorded: &mut usize,
) -> io::Result<()> {
    for case in CASES {
        let case_root = root.join(case);
        fs::create_dir(&case_root)?;
        let baseline = case_root.join("baseline");
        fixture::create(&baseline, case)?;
        let mut immediate = Vec::with_capacity(count);
        let mut batched = Vec::with_capacity(count);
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
                    "pid":pid,"copy_ns":copy_ns,"success":valid,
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
                if arm == "immediate" {
                    immediate.push(elapsed);
                } else {
                    batched.push(elapsed);
                }
                if let Some(before) = previous {
                    equivalent(&before, &report)?;
                }
                previous = Some(report);
            }
        }
        append(
            journal,
            &json!({"kind":"case_summary","schema":1,"case":case,"samples":count,
            "immediate":distribution(&immediate),"batched4":distribution(&batched),
            "relative_ci95":paired_change_ci95(&immediate,&batched)}),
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

fn equivalent(a: &Value, b: &Value) -> io::Result<()> {
    for key in ["input_head", "request", "ready", "manifest", "operation_io"] {
        if a.get(key).is_none_or(Value::is_null) || a[key] != b[key] {
            return Err(error(format!("paired {key} differs")));
        }
    }
    Ok(())
}

#[test]
fn equivalence_refuses_missing_null_identity_output_or_account_drift() {
    let mut a = json!({"input_head":2,"request":{},"ready":{},"manifest":{},"operation_io":{}});
    equivalent(&a, &a).unwrap();
    for key in ["input_head", "request", "ready", "manifest", "operation_io"] {
        let mut b = a.clone();
        b[key] = Value::Null;
        assert!(equivalent(&a, &b).is_err());
        b.as_object_mut().unwrap().remove(key);
        assert!(equivalent(&a, &b).is_err());
    }
    a["manifest"] = json!(3);
    assert!(equivalent(&a, &json!({})).is_err());
}
