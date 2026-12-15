use super::*;
use cognivium_testkit::benchmark::{process_io_counters, process_memory::ProcessMemory};

pub(super) fn run() -> io::Result<()> {
    let path =
        PathBuf::from(std::env::var_os(CHILD_ROOT).ok_or_else(|| error("missing child root"))?);
    let case = std::env::var(CASE).map_err(error)?;
    let arm = std::env::var(ARM).map_err(error)?;
    let configuration = config(&path, &case, &arm)?;
    let configuration_receipt = json!({"sort_policy":configuration.projection_migration.sort_policy,
        "build_sync_participants":configuration.retention_runtime.build_sync_participants});
    let db = Database::open(configuration).map_err(error)?;
    let initial = record(&db);
    if initial.state != RetentionLifecycleState::Building || initial.artifact.is_some() {
        return Err(error("input is not an unbuilt Building generation"));
    }
    let head = db.metrics().map_err(error)?.commit_seq;
    let memory = control_memory(&db);
    let before = ProcessMemory::capture()?;
    let io_before = process_io_counters().ok_or_else(|| error("missing process I/O"))?;
    let command = request();
    let manage = scope();
    let started = Instant::now();
    let result = db.build_retention_generation(
        "system",
        1,
        "paired-build",
        &command,
        &manage,
        Deadline::unbounded(),
    );
    let elapsed = u64::try_from(started.elapsed().as_nanos()).map_err(error)?;
    let io_after = process_io_counters().ok_or_else(|| error("missing process I/O"))?;
    let after = ProcessMemory::capture()?;
    let delta = |a: [u64; 2], b: [u64; 2]| -> io::Result<[u64; 2]> {
        Ok([
            b[0].checked_sub(a[0])
                .ok_or_else(|| error("I/O counter regressed"))?,
            b[1].checked_sub(a[1])
                .ok_or_else(|| error("I/O counter regressed"))?,
        ])
    };
    let mut report = json!({"schema":1,"case":case,"arm":arm,"pid":std::process::id(),
        "success":false,"elapsed_ns":elapsed,"input_head":head,"request":command,
        "configuration":configuration_receipt,"query_witness":null,
        "memory_before":before,"memory_after":after,"parent_memory":memory.usage(),
        "process_io":{"storage_bytes":delta(io_before.storage_bytes,io_after.storage_bytes)?,
            "read_write_calls":delta(io_before.read_write_calls,io_after.read_write_calls)?},
        "operation_io":null,"ready":null,"manifest":null,"failure":null});
    match result {
        Err(failure) => {
            report["operation_io"] = serde_json::to_value(failure.progress().io)?;
            report["failure"] = json!({"stage":"build","error":failure.error().to_string(),"progress":failure.progress()});
            save(&path.join("result.json"), &report)?;
            return Err(error(
                "original Engine build failed; original error retained in result",
            ));
        }
        Ok(receipt) => {
            report["operation_io"] = serde_json::to_value(receipt.progress().io)?;
            if receipt.view().commit_seq != head + 1 || receipt.view().idempotent_replay {
                return Err(error("build did not commit exactly one fresh Ready"));
            }
            drop(receipt);
        }
    }
    let validation = validate(&db, &case, head, "paired-build");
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
    save(&path.join("result.json"), &report)
}

pub(super) fn validate(
    db: &Database,
    case: &str,
    head: u64,
    replay_key: &str,
) -> io::Result<(Value, Value, Value)> {
    let groups = case_groups(case)?;
    let ready = record(db);
    if ready.state != RetentionLifecycleState::Ready
        || db.metrics().map_err(error)?.commit_seq != head + 1
    {
        return Err(error("invalid Ready or head"));
    }
    let opened = open_base(db, &ready);
    let tenant = cognivium_types::TenantId::parse("tenant").map_err(error)?;
    let mut budget = ResourceBudget::new(
        1_000_000,
        1024 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    );
    let due = opened
        .provider
        .due_artifacts(&tenant, 6000, None, 256, &mut budget)
        .map_err(error)?;
    if due.len() != groups {
        return Err(error("schedule count differs from independent input"));
    }
    let mut chunks = 0;
    let mut claims = 0;
    for candidate in &due {
        let mut dependencies = Vec::new();
        let summary = opened
            .provider
            .dependencies(
                &tenant,
                &candidate.artifact_id,
                ready.target_seq,
                cognivium_retention_api::RetentionDependencyLimits {
                    max_dependencies: 16,
                },
                &mut budget,
                &mut |value| {
                    dependencies.push(value);
                    Ok(())
                },
            )
            .map_err(error)?;
        if summary.chunks != 1 || summary.claims != 1 || dependencies.len() != 2 {
            return Err(error("four-table linked dependencies differ"));
        }
        chunks += summary.chunks;
        claims += summary.claims;
    }
    if !opened.verification.full_artifact {
        return Err(error("final open not fully verified"));
    }
    let binding = ready
        .artifact
        .as_ref()
        .ok_or_else(|| error("Ready lacks artifact"))?;
    let artifact = db
        .artifact_store
        .open_range(&key(), &binding.manifest_digest)
        .map_err(error)?;
    if artifact.manifest.body.files.len() != 8 {
        return Err(error("not eight final files"));
    }
    let command = build(db, replay_key).map_err(error)?;
    if !command.view().idempotent_replay || command.view().commit_seq != head + 1 {
        return Err(error("same key did not replay exact Ready"));
    }
    drop(command);
    db.verify().map_err(error)?;
    Ok((
        serde_json::to_value(ready)?,
        serde_json::to_value(artifact.manifest)?,
        json!({"due_artifacts":due.len(),"chunks":chunks,"claims":claims}),
    ))
}
