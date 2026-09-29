//! Opt-in maximum-cardinality durable consolidation and warm-reopen gate.
use std::path::{Path, PathBuf};

use cognivium_resource_governor::{IoClass, IoClassSnapshot};
use cognivium_testkit::benchmark::{
    ProcessIoCounters, ThreadSchedstat, command, current_thread_schedstat, distribution,
    process_io_counters, report_from_env, thread_schedstat_delta, thread_schedstat_report,
    write_report,
};
use serde::Serialize;
use serde_json::json;

use super::*;

const TENANT: &str = "memory-consolidation-pipeline";
const AGENT: &str = "agent-pipeline";
const SOURCES: usize = MAX_MEMORY_CONSOLIDATION_SOURCES;
const FEEDBACK_PER_SOURCE: usize = MAX_MEMORY_FEEDBACK_PER_TARGET;
const EVIDENCE_PER_FEEDBACK: usize = 32;
const WARMUPS: usize = 3;
const DEFAULT_SAMPLES: usize = 30;
const DEFAULT_COMMIT_P95_LIMIT_NS: u64 = 1_000_000_000;
const DEFAULT_REOPEN_P95_LIMIT_NS: u64 = 5_000_000_000;

#[derive(Debug, Serialize)]
struct ProcessIoDelta {
    physical_read_bytes: u64,
    physical_write_bytes: u64,
    read_calls: u64,
    write_calls: u64,
}

#[derive(Debug, Serialize)]
struct IoClassDelta {
    admitted_total: u64,
    data_admitted_total: u64,
    metadata_admitted_total: u64,
    completed_total: u64,
    failed_total: u64,
    admitted_bytes_total: u64,
    completed_bytes_total: u64,
    wait_micros_total: u64,
    service_micros_total: u64,
}

#[derive(Debug, Serialize)]
struct CommitSample {
    ordinal: usize,
    commit_seq: u64,
    wall_ns: u64,
    thread_cpu: ThreadSchedstat,
    process_io: Option<ProcessIoDelta>,
    commit_recovery_io: IoClassDelta,
    wal_managed_bytes_delta: i64,
    storage_active_bytes_delta: i64,
    storage_managed_bytes_delta: i64,
}

#[derive(Debug, Serialize)]
struct ReopenSample {
    ordinal: usize,
    wall_ns: u64,
    thread_cpu: ThreadSchedstat,
    process_io: Option<ProcessIoDelta>,
    commit_recovery_io: IoClassSnapshot,
    replay_admissions: u64,
    replay_peak_bytes: usize,
}

#[derive(Debug)]
struct ExpectedOutput {
    consolidation_id: String,
    target_memory_id: String,
    proof_digest: Digest,
}

#[test]
#[ignore = "requires persistent COGNIVIUM_MEMORY_CONSOLIDATION_PIPELINE_ROOT and a new COGNIVIUM_MEMORY_CONSOLIDATION_PIPELINE_REPORT"]
fn persistent_maximum_cardinality_consolidation_pipeline() {
    let root = persistent_path("COGNIVIUM_MEMORY_CONSOLIDATION_PIPELINE_ROOT");
    let namespace = tempfile::tempdir_in(&root).expect("create persistent pipeline namespace");
    let database_root = namespace.path().join("database");
    let (report_file, mut environment) =
        report_from_env("COGNIVIUM_MEMORY_CONSOLIDATION_PIPELINE_REPORT")
            .expect("new consolidation pipeline report path required");
    let samples = bounded_env(
        "COGNIVIUM_MEMORY_CONSOLIDATION_PIPELINE_SAMPLES",
        DEFAULT_SAMPLES,
        30,
        100,
    );
    let reopen_samples = bounded_env(
        "COGNIVIUM_MEMORY_CONSOLIDATION_REOPEN_SAMPLES",
        DEFAULT_SAMPLES,
        30,
        100,
    );
    let commit_p95_limit_ns = bounded_u64_env(
        "COGNIVIUM_MEMORY_CONSOLIDATION_COMMIT_P95_LIMIT_NS",
        DEFAULT_COMMIT_P95_LIMIT_NS,
        1,
        60_000_000_000,
    );
    let reopen_p95_limit_ns = bounded_u64_env(
        "COGNIVIUM_MEMORY_CONSOLIDATION_REOPEN_P95_LIMIT_NS",
        DEFAULT_REOPEN_P95_LIMIT_NS,
        1,
        120_000_000_000,
    );
    let config = DatabaseConfig::new(&database_root);
    let db = Database::open(config.clone()).expect("open pipeline database");

    let fixture_io_before = process_io_counters();
    let fixture_memory_before = process_memory_kib();
    let fixture_started = Instant::now();
    install_durable_fixture(&db);
    let fixture_wall_ns = elapsed_ns(fixture_started);
    let fixture_memory_after = process_memory_kib();
    let fixture_io = process_io_delta(fixture_io_before, process_io_counters());
    let fixture_head = db.metrics().unwrap().commit_seq;
    assert_eq!(
        fixture_head,
        u64::try_from(EVIDENCE_PER_FEEDBACK + SOURCES + SOURCES * FEEDBACK_PER_SOURCE).unwrap()
    );

    let sources = source_refs();
    let manager = MemoryFeedbackPrincipal::reviewed("pipeline-manager", 1, [0xa5; 32]).unwrap();
    let mut expected = Vec::with_capacity(WARMUPS + samples);
    for ordinal in 0..WARMUPS {
        let sample = commit_one(&db, ordinal, &sources, &manager, false);
        expected.push(sample.0);
    }

    let commit_io_before = process_io_counters();
    let commit_memory_before = process_memory_kib();
    let mut commit_samples = Vec::with_capacity(samples);
    let mut last_request = None;
    let mut last_key = String::new();
    for ordinal in WARMUPS..WARMUPS + samples {
        let (output, sample, request, key) = commit_one(&db, ordinal, &sources, &manager, true);
        expected.push(output);
        commit_samples.push(sample.expect("measured commit sample"));
        last_request = Some(request);
        last_key = key;
    }
    let commit_io = process_io_delta(commit_io_before, process_io_counters());
    let commit_memory_after = process_memory_kib();
    let online_metrics = db.metrics().unwrap();
    assert_eq!(
        online_metrics.memory_consolidation_memory_admissions_total,
        u64::try_from(WARMUPS + samples).unwrap()
    );
    assert_eq!(
        online_metrics.memory_consolidation_memory_rejections_total,
        0
    );
    assert_eq!(online_metrics.memory_consolidation_memory.used, 0);
    assert_eq!(
        online_metrics.memory_consolidation_replay_memory_admissions_total,
        0
    );
    let expected_head = fixture_head + u64::try_from(WARMUPS + samples).unwrap();
    assert_eq!(online_metrics.commit_seq, expected_head);
    assert_eq!(online_metrics.wal.head, expected_head);
    assert_eq!(db.storage.head().unwrap().0, expected_head);
    assert_outputs(&db, expected_head, &expected);
    drop(db);

    let reopen_io_before = process_io_counters();
    let reopen_memory_before = process_memory_kib();
    let mut reopen = Vec::with_capacity(reopen_samples);
    for ordinal in 0..reopen_samples {
        let io_before = process_io_counters();
        let cpu_before = current_thread_schedstat().expect("schedstat before reopen");
        let started = Instant::now();
        let reopened = Database::open(config.clone()).expect("reopen pipeline database");
        let wall_ns = elapsed_ns(started).max(1);
        let cpu = thread_schedstat_delta(
            cpu_before,
            current_thread_schedstat().expect("schedstat after reopen"),
        )
        .expect("monotonic reopen schedstat");
        let process_io = process_io_delta(io_before, process_io_counters());
        let metrics = reopened.metrics().unwrap();
        assert_eq!(metrics.commit_seq, expected_head);
        assert_eq!(metrics.wal.head, expected_head);
        assert_eq!(reopened.storage.head().unwrap().0, expected_head);
        assert_eq!(
            metrics.memory_consolidation_replay_memory_admissions_total,
            u64::try_from(expected.len()).unwrap()
        );
        assert_eq!(
            metrics.memory_consolidation_replay_memory_rejections_total,
            0
        );
        assert_eq!(metrics.memory_consolidation_replay_memory.used, 0);
        assert_outputs(&reopened, expected_head, &expected);
        reopen.push(ReopenSample {
            ordinal,
            wall_ns,
            thread_cpu: cpu,
            process_io,
            commit_recovery_io: metrics.resource_governor.device_io.classes
                [&IoClass::CommitRecovery]
                .clone(),
            replay_admissions: metrics.memory_consolidation_replay_memory_admissions_total,
            replay_peak_bytes: metrics.memory_consolidation_replay_memory.peak,
        });
        drop(reopened);
    }
    let reopen_io = process_io_delta(reopen_io_before, process_io_counters());
    let reopen_memory_after = process_memory_kib();

    let final_db = Database::open(config).expect("open final pipeline database");
    let replay = final_db
        .consolidate_memory(
            TENANT,
            &last_key,
            last_request.as_ref().expect("last measured request"),
            &manager,
        )
        .expect("idempotent consolidation replay");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, expected_head);
    assert_eq!(replay.id, expected.last().unwrap().consolidation_id);
    let retained_before_verify = final_db
        .metrics()
        .unwrap()
        .resource_governor
        .retained_memory
        .used;
    let verify_io_before = process_io_counters();
    let verify_cpu_before = current_thread_schedstat().expect("schedstat before verify");
    let verify_started = Instant::now();
    let verification = final_db.verify().expect("verify full pipeline database");
    let verify_wall_ns = elapsed_ns(verify_started).max(1);
    let verify_cpu = thread_schedstat_delta(
        verify_cpu_before,
        current_thread_schedstat().expect("schedstat after verify"),
    )
    .expect("monotonic verify schedstat");
    let verify_io = process_io_delta(verify_io_before, process_io_counters());
    assert_eq!(verification.commit_seq, expected_head);
    let final_metrics = final_db.metrics().unwrap();
    assert_eq!(final_metrics.memory_consolidation_replay_memory.used, 0);
    assert_eq!(
        final_metrics.resource_governor.retained_memory.used,
        retained_before_verify
    );

    let commit_wall = commit_samples
        .iter()
        .map(|sample| sample.wall_ns)
        .collect::<Vec<_>>();
    let commit_cpu = commit_samples
        .iter()
        .map(|sample| sample.thread_cpu)
        .collect::<Vec<_>>();
    let reopen_wall = reopen
        .iter()
        .map(|sample| sample.wall_ns)
        .collect::<Vec<_>>();
    let reopen_cpu = reopen
        .iter()
        .map(|sample| sample.thread_cpu)
        .collect::<Vec<_>>();
    let physical_write_bytes = commit_io
        .as_ref()
        .map(|io| io.physical_write_bytes)
        .unwrap_or(0);
    let commit_pass = percentile(&commit_wall, 95) <= commit_p95_limit_ns;
    let reopen_pass = percentile(&reopen_wall, 95) <= reopen_p95_limit_ns;
    let io_pass = physical_write_bytes > 0;
    let memory_pass = online_metrics.memory_consolidation_memory.used == 0
        && final_metrics.memory_consolidation_replay_memory.used == 0
        && final_metrics.resource_governor.retained_memory.used == retained_before_verify;

    environment["benchmark_root"] = json!(root);
    environment["database_root"] = json!(database_root);
    environment["filesystem"] = json!(filesystem(&root));
    environment["source_revision"] =
        json!(command("git", &["rev-parse", "HEAD"]).unwrap_or_else(|_| "unknown".into()));
    environment["source_tree_state"] =
        json!("uncommitted candidate; report and implementation commit together");
    environment["cache_state"] = json!(
        "durable fresh-file commits; reopen samples use uncontrolled warm/mixed host page cache"
    );
    let report = json!({
        "schema":"cognivium-memory-consolidation-durable-pipeline-v1",
        "environment":environment,
        "fixture":{
            "sources":SOURCES,
            "feedback_per_source":FEEDBACK_PER_SOURCE,
            "feedback_total":SOURCES * FEEDBACK_PER_SOURCE,
            "evidence_references_per_feedback":EVIDENCE_PER_FEEDBACK,
            "evidence_references_total":SOURCES * FEEDBACK_PER_SOURCE * EVIDENCE_PER_FEEDBACK,
            "unique_evidence_ids":EVIDENCE_PER_FEEDBACK,
            "durable_head":fixture_head,
            "wall_ns":fixture_wall_ns,
            "process_io":fixture_io,
            "process_memory_kib":{"before":fixture_memory_before,"after":fixture_memory_after},
            "installation":"public Evidence, Memory and Memory Feedback APIs with production durability",
        },
        "commit":{
            "warmups":WARMUPS,
            "samples":commit_samples,
            "wall":distribution(&commit_wall),
            "thread_cpu":thread_schedstat_report(&commit_cpu),
            "aggregate_process_io":commit_io,
            "process_memory_kib":{"before":commit_memory_before,"after":commit_memory_after},
            "online_memory":{
                "memory":online_metrics.memory_consolidation_memory,
                "admissions":online_metrics.memory_consolidation_memory_admissions_total,
                "rejections":online_metrics.memory_consolidation_memory_rejections_total,
                "last_required_bytes":online_metrics.memory_consolidation_memory_last_required_bytes,
                "maximum_required_bytes":online_metrics.memory_consolidation_memory_maximum_required_bytes,
            },
        },
        "reopen":{
            "samples":reopen,
            "wall":distribution(&reopen_wall),
            "thread_cpu":thread_schedstat_report(&reopen_cpu),
            "aggregate_process_io":reopen_io,
            "process_memory_kib":{"before":reopen_memory_before,"after":reopen_memory_after},
            "cache_state":"warm/mixed; no host-global cache eviction",
        },
        "verify":{
            "wall_ns":verify_wall_ns,
            "thread_cpu":verify_cpu,
            "process_io":verify_io,
            "commit_seq":verification.commit_seq,
        },
        "final":{
            "commit_seq":expected_head,
            "wal":final_metrics.wal,
            "storage_active_bytes":final_metrics.storage_active_bytes,
            "storage_managed_bytes":final_metrics.storage_managed_bytes,
            "replay_memory":final_metrics.memory_consolidation_replay_memory,
            "parent_memory":final_metrics.resource_governor.retained_memory,
        },
        "gate":{
            "commit_p95_limit_ns":commit_p95_limit_ns,
            "reopen_p95_limit_ns":reopen_p95_limit_ns,
            "commit_pass":commit_pass,
            "reopen_pass":reopen_pass,
            "physical_write_observed":io_pass,
            "memory_pass":memory_pass,
            "passed":commit_pass && reopen_pass && io_pass && memory_pass,
        },
        "oracle":"64 durable version-pinned sources, 16,384 durable feedback records, 524,288 Evidence references, unique transactions, idempotent replay, exact proof/derivation checks and 30+ complete reopens",
        "limitations":[
            "the local /dev-data device is reported by the environment and must not be described as physical HDD when its model is virtual",
            "reopen samples do not evict shared-host page cache and therefore are not cold-read evidence",
            "process physical bytes are Linux task accounting, not RAID/controller/media write amplification or fsync latency histograms",
            "cgroup hard-limit, concurrent foreground interference, power-loss hardware testing and native ARM64 remain separate release gates",
        ],
    });
    write_report(report_file, &report).expect("write consolidation pipeline report");
    assert!(commit_pass, "durable consolidation commit P95 gate failed");
    assert!(reopen_pass, "durable consolidation reopen P95 gate failed");
    assert!(io_pass, "durable consolidation emitted no physical writes");
    assert!(memory_pass, "durable consolidation memory gate failed");
}

fn install_durable_fixture(db: &Database) {
    let evidence_ids = (0..EVIDENCE_PER_FEEDBACK)
        .map(|ordinal| {
            let response = db
                .ingest(
                    TENANT,
                    &format!("pipeline-evidence-{ordinal:02}"),
                    ObservationInput {
                        subject: format!("urn:pipeline:evidence:{ordinal:02}"),
                        predicate: "validatedBy".into(),
                        object: TypedValue::String("pipeline-reviewer".into()),
                        valid_from: 0,
                        valid_to: None,
                        confidence: 0.99,
                        evidence: EvidenceInput {
                            artifact_id: None,
                            artifact_uri: format!("urn:pipeline:artifact:{ordinal:02}"),
                            content_hash: format!("sha256:{ordinal:08x}"),
                            locator: format!("record:{ordinal}"),
                            trust: 0.99,
                        },
                        text: format!("pipeline evidence {ordinal}"),
                        embedding: vec![1.0, 0.0],
                        context_hash: None,
                        attributes: BTreeMap::new(),
                    },
                )
                .expect("write durable pipeline evidence");
            let state = db.state.read().unwrap();
            state.knowledge.claims[&response.claim_ids[0]].evidence_ids[0].clone()
        })
        .collect::<Vec<_>>();

    for source in 0..SOURCES {
        let id = format!("episode-{source:02}");
        db.upsert_memory(
            TENANT,
            &format!("pipeline-memory-{source:02}"),
            &MemoryWriteRequest {
                id: Some(id.clone()),
                kind: MemoryKind::Episodic,
                agent_id: AGENT.into(),
                content: json!({"source":source}),
                text: format!("pipeline source {source}"),
                source_digest: Some("sha256:12345678".into()),
                provenance_ids: Vec::new(),
                event_time: Some(1_000),
                expires_at: None,
                expected_version: None,
            },
        )
        .expect("write durable source memory");
    }

    let principals = (0..FEEDBACK_PER_SOURCE)
        .map(|ordinal| {
            MemoryFeedbackPrincipal::authenticated(
                &format!("pipeline-reviewer-{ordinal:03}"),
                u64::try_from(ordinal + 1).unwrap(),
                [u8::try_from(ordinal).unwrap(); 32],
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    for source in 0..SOURCES {
        let target = MemoryFeedbackTarget::Memory {
            memory_id: format!("episode-{source:02}"),
            version: 1,
        };
        for (feedback, principal) in principals.iter().enumerate() {
            db.record_memory_feedback(
                TENANT,
                &format!("pipeline-feedback-{source:02}-{feedback:03}"),
                &MemoryFeedbackWriteRequest {
                    target: target.clone(),
                    actor_kind: MemoryFeedbackActorKind::User,
                    signal: MemoryFeedbackSignal::Helpful,
                    reason: "durable pipeline benchmark".into(),
                    evidence_ids: evidence_ids.clone(),
                    execution_receipt_id: None,
                },
                principal,
            )
            .expect("write durable pipeline feedback");
        }
    }
}

fn commit_one(
    db: &Database,
    ordinal: usize,
    sources: &[MemoryVersionRef],
    manager: &MemoryFeedbackPrincipal,
    measured: bool,
) -> (
    ExpectedOutput,
    Option<CommitSample>,
    MemoryConsolidationRequest,
    String,
) {
    let request = consolidation_request(ordinal, sources);
    let key = format!("pipeline-consolidation-{ordinal:03}");
    let metrics_before = db.metrics().unwrap();
    let wal_before = directory_bytes(&db.config.data_dir.join("wal"));
    let io_before = process_io_counters();
    let cpu_before = current_thread_schedstat().expect("schedstat before commit");
    let started = Instant::now();
    let response = db
        .consolidate_memory(TENANT, &key, &request, manager)
        .expect("commit durable consolidation");
    let wall_ns = elapsed_ns(started).max(1);
    let cpu = thread_schedstat_delta(
        cpu_before,
        current_thread_schedstat().expect("schedstat after commit"),
    )
    .expect("monotonic commit schedstat");
    let process_io = process_io_delta(io_before, process_io_counters());
    let wal_after = directory_bytes(&db.config.data_dir.join("wal"));
    let metrics_after = db.metrics().unwrap();
    assert_eq!(metrics_after.commit_seq, response.commit_seq);
    assert_eq!(metrics_after.wal.head, response.commit_seq);
    assert_eq!(db.storage.head().unwrap().0, response.commit_seq);
    assert!(db.is_ready());
    assert_eq!(metrics_after.memory_consolidation_memory.used, 0);
    let proof = db.memory_consolidation(TENANT, &response.id).unwrap();
    assert_eq!(proof.feedback_ids.len(), SOURCES * FEEDBACK_PER_SOURCE);
    assert_eq!(proof.evidence_ids.len(), EVIDENCE_PER_FEEDBACK);
    let target_id = request.id.clone().unwrap();
    let state = db.state.read().unwrap();
    let target = &state.resource.memories[&target_id];
    assert_eq!(
        target.derivation.as_ref().unwrap().consolidation_id,
        response.id
    );
    assert_eq!(
        target.derivation.as_ref().unwrap().proof_digest,
        proof.proof_digest
    );
    drop(state);
    let output = ExpectedOutput {
        consolidation_id: response.id,
        target_memory_id: target_id,
        proof_digest: proof.proof_digest,
    };
    let sample = measured.then(|| CommitSample {
        ordinal,
        commit_seq: response.commit_seq,
        wall_ns,
        thread_cpu: cpu,
        process_io,
        commit_recovery_io: io_class_delta(
            &metrics_before.resource_governor.device_io.classes[&IoClass::CommitRecovery],
            &metrics_after.resource_governor.device_io.classes[&IoClass::CommitRecovery],
        ),
        wal_managed_bytes_delta: signed_delta(wal_after, wal_before),
        storage_active_bytes_delta: signed_delta(
            metrics_after.storage_active_bytes,
            metrics_before.storage_active_bytes,
        ),
        storage_managed_bytes_delta: signed_delta(
            metrics_after.storage_managed_bytes,
            metrics_before.storage_managed_bytes,
        ),
    });
    (output, sample, request, key)
}

fn consolidation_request(
    ordinal: usize,
    sources: &[MemoryVersionRef],
) -> MemoryConsolidationRequest {
    MemoryConsolidationRequest {
        id: Some(format!("pipeline-lesson-{ordinal:03}")),
        mode: MemoryConsolidationMode::DeriveLesson,
        source_memories: sources.to_vec(),
        agent_id: AGENT.into(),
        content: json!({"pipeline_ordinal":ordinal}),
        text: format!("durable consolidation pipeline sample {ordinal}"),
        event_time: Some(2_000 + i64::try_from(ordinal).unwrap()),
        deadline_ms: 60_000,
    }
}

fn source_refs() -> Vec<MemoryVersionRef> {
    (0..SOURCES)
        .map(|source| MemoryVersionRef {
            memory_id: format!("episode-{source:02}"),
            version: 1,
        })
        .collect()
}

fn assert_outputs(db: &Database, expected_head: u64, expected: &[ExpectedOutput]) {
    let state = db.state.read().unwrap();
    assert_eq!(state.commit_seq, expected_head);
    for item in expected {
        let proof = &state.resource.memory_consolidations[&item.consolidation_id];
        assert_eq!(proof.proof_digest, item.proof_digest);
        let memory = &state.resource.memories[&item.target_memory_id];
        let derivation = memory.derivation.as_ref().expect("durable derivation");
        assert_eq!(derivation.consolidation_id, item.consolidation_id);
        assert_eq!(derivation.proof_digest, item.proof_digest);
    }
}

fn io_class_delta(before: &IoClassSnapshot, after: &IoClassSnapshot) -> IoClassDelta {
    IoClassDelta {
        admitted_total: after.admitted_total.saturating_sub(before.admitted_total),
        data_admitted_total: after
            .data_admitted_total
            .saturating_sub(before.data_admitted_total),
        metadata_admitted_total: after
            .metadata_admitted_total
            .saturating_sub(before.metadata_admitted_total),
        completed_total: after.completed_total.saturating_sub(before.completed_total),
        failed_total: after.failed_total.saturating_sub(before.failed_total),
        admitted_bytes_total: after
            .admitted_bytes_total
            .saturating_sub(before.admitted_bytes_total),
        completed_bytes_total: after
            .completed_bytes_total
            .saturating_sub(before.completed_bytes_total),
        wait_micros_total: after
            .wait_micros_total
            .saturating_sub(before.wait_micros_total),
        service_micros_total: after
            .service_micros_total
            .saturating_sub(before.service_micros_total),
    }
}

fn process_io_delta(
    before: Option<ProcessIoCounters>,
    after: Option<ProcessIoCounters>,
) -> Option<ProcessIoDelta> {
    Some(ProcessIoDelta {
        physical_read_bytes: after?.storage_bytes[0].checked_sub(before?.storage_bytes[0])?,
        physical_write_bytes: after?.storage_bytes[1].checked_sub(before?.storage_bytes[1])?,
        read_calls: after?.read_write_calls[0].checked_sub(before?.read_write_calls[0])?,
        write_calls: after?.read_write_calls[1].checked_sub(before?.read_write_calls[1])?,
    })
}

fn directory_bytes(path: &Path) -> u64 {
    fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().metadata().unwrap().len())
        .sum()
}

fn signed_delta(after: u64, before: u64) -> i64 {
    if after >= before {
        i64::try_from(after - before).unwrap()
    } else {
        -i64::try_from(before - after).unwrap()
    }
}

fn persistent_path(variable: &str) -> PathBuf {
    let root =
        PathBuf::from(std::env::var_os(variable).expect("persistent benchmark root required"))
            .canonicalize()
            .expect("canonical persistent benchmark root");
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command(
        "findmnt",
        &["-T", root.to_str().unwrap(), "-n", "-o", "FSTYPE"],
    )
    .expect("inspect benchmark filesystem");
    assert!(!matches!(filesystem.trim(), "tmpfs" | "ramfs"));
    root
}

fn filesystem(root: &Path) -> String {
    command(
        "findmnt",
        &["-T", root.to_str().unwrap(), "-n", "-o", "SOURCE,FSTYPE"],
    )
    .expect("inspect benchmark filesystem")
    .trim()
    .to_owned()
}

fn bounded_env(name: &str, default: usize, minimum: usize, maximum: usize) -> usize {
    let value = std::env::var(name)
        .ok()
        .map(|value| value.parse::<usize>().expect("benchmark value is usize"))
        .unwrap_or(default);
    assert!((minimum..=maximum).contains(&value));
    value
}

fn bounded_u64_env(name: &str, default: u64, minimum: u64, maximum: u64) -> u64 {
    let value = std::env::var(name)
        .ok()
        .map(|value| value.parse::<u64>().expect("benchmark value is u64"))
        .unwrap_or(default);
    assert!((minimum..=maximum).contains(&value));
    value
}

fn process_memory_kib() -> serde_json::Value {
    let status = fs::read_to_string("/proc/self/status").ok();
    let field = |name: &str| {
        status.as_deref().and_then(|status| {
            status
                .lines()
                .find(|line| line.starts_with(name))
                .and_then(|line| line.split_whitespace().nth(1))
                .and_then(|value| value.parse::<u64>().ok())
        })
    };
    json!({"vm_rss":field("VmRSS:"),"vm_hwm":field("VmHWM:")})
}

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn percentile(samples: &[u64], percent: usize) -> u64 {
    let mut values = samples.to_vec();
    values.sort_unstable();
    values[(values.len() * percent).div_ceil(100) - 1]
}
