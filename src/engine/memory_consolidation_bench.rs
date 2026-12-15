//! Opt-in 64x256 consolidation planning gate on a persistent test namespace.
use std::path::PathBuf;

use cognivium_common::SharedMemoryBudget;
use cognivium_testkit::benchmark::{
    command, current_thread_schedstat, distribution, process_io_counters, report_from_env,
    thread_schedstat_delta, thread_schedstat_report, write_report,
};
use serde_json::json;

use super::*;

const TENANT: &str = "memory-consolidation-benchmark";
const AGENT: &str = "agent-benchmark";
const SOURCES: usize = MAX_MEMORY_CONSOLIDATION_SOURCES;
const FEEDBACK_PER_SOURCE: usize = MAX_MEMORY_FEEDBACK_PER_TARGET;
const EVIDENCE_PER_FEEDBACK: usize = 32;
const DEFAULT_SAMPLES: usize = 30;
const DEFAULT_P95_LIMIT_NS: u64 = 500_000_000;

#[test]
#[ignore = "requires persistent COGNIVIUM_MEMORY_CONSOLIDATION_ROOT and a new COGNIVIUM_MEMORY_CONSOLIDATION_REPORT"]
fn persistent_maximum_cardinality_consolidation_plan() {
    let root = persistent_root();
    let _namespace = tempfile::tempdir_in(&root).expect("create persistent benchmark namespace");
    let (report_file, mut environment) = report_from_env("COGNIVIUM_MEMORY_CONSOLIDATION_REPORT")
        .expect("new consolidation report path required");
    let samples = bounded_env(
        "COGNIVIUM_MEMORY_CONSOLIDATION_SAMPLES",
        DEFAULT_SAMPLES,
        5,
        100,
    );
    let p95_limit_ns = bounded_u64_env(
        "COGNIVIUM_MEMORY_CONSOLIDATION_P95_LIMIT_NS",
        DEFAULT_P95_LIMIT_NS,
        1,
        10_000_000_000,
    );
    let fixture_started = Instant::now();
    let state = maximum_fixture();
    let fixture_ns = elapsed_ns(fixture_started);
    let request = request();
    let memory =
        memory_consolidation_memory::MemoryConsolidationMemory::new(SharedMemoryBudget::new(
            cognivium_resource_governor::DEFAULT_MEMORY_CONSOLIDATION_MEMORY_HARD_BYTES,
        ));

    for _ in 0..3 {
        assert_evaluation(memory_consolidation_plan::evaluate(
            &state,
            TENANT,
            memory_consolidation_plan::ConsolidationInput::from(&request),
            10_000,
            None,
            Some(memory_consolidation_plan::ConsolidationMemory::Budget(
                &memory,
                memory_consolidation_plan::ConsolidationMemoryProfile::Online,
            )),
        ));
    }
    let rss_before = process_memory_kib();
    let io_before = process_io_counters();
    let mut wall = Vec::with_capacity(samples);
    let mut cpu = Vec::with_capacity(samples);
    for _ in 0..samples {
        std::thread::yield_now();
        let cpu_before = current_thread_schedstat().expect("read schedstat before plan");
        let started = Instant::now();
        let evaluation = memory_consolidation_plan::evaluate(
            &state,
            TENANT,
            memory_consolidation_plan::ConsolidationInput::from(&request),
            10_000,
            None,
            Some(memory_consolidation_plan::ConsolidationMemory::Budget(
                &memory,
                memory_consolidation_plan::ConsolidationMemoryProfile::Online,
            )),
        )
        .expect("evaluate maximum consolidation shape");
        let elapsed = elapsed_ns(started).max(1);
        let cpu_sample = thread_schedstat_delta(
            cpu_before,
            current_thread_schedstat().expect("read schedstat after plan"),
        )
        .expect("schedstat is monotonic");
        assert_evaluation(Ok(evaluation));
        wall.push(elapsed);
        cpu.push(cpu_sample);
    }
    let io_after = process_io_counters();
    let rss_after = process_memory_kib();
    let snapshot = memory.snapshot();
    let cpu_ns = cpu
        .iter()
        .map(|sample| sample.execution_ns)
        .collect::<Vec<_>>();
    let wall_p95 = percentile(&wall, 95);
    let cpu_p95 = percentile(&cpu_ns, 95);
    let required_limit =
        cognivium_resource_governor::DEFAULT_MEMORY_CONSOLIDATION_MEMORY_HARD_BYTES as u64;
    let performance_pass = wall_p95 <= p95_limit_ns && cpu_p95 <= p95_limit_ns;
    let memory_pass = snapshot.memory.used == 0
        && snapshot.maximum_required_bytes <= required_limit
        && snapshot.rejections == 0
        && snapshot.admissions == (samples + 3) as u64;

    environment["benchmark_root"] = json!(root);
    environment["filesystem"] = json!(filesystem(&root));
    environment["source_revision"] =
        json!(command("git", &["rev-parse", "HEAD"]).unwrap_or_else(|_| "unknown".into()));
    environment["source_tree_state"] =
        json!("uncommitted candidate; report and implementation commit together");
    environment["cache_state"] =
        json!("resident synthetic authority; operation plan allocates and releases every sample");
    let report = json!({
        "schema":"cognivium-memory-consolidation-plan-v1",
        "environment":environment,
        "fixture":{
            "sources":SOURCES,
            "feedback_per_source":FEEDBACK_PER_SOURCE,
            "feedback_total":SOURCES * FEEDBACK_PER_SOURCE,
            "evidence_references_per_feedback":EVIDENCE_PER_FEEDBACK,
            "evidence_references_total":SOURCES * FEEDBACK_PER_SOURCE * EVIDENCE_PER_FEEDBACK,
            "unique_evidence_ids":EVIDENCE_PER_FEEDBACK,
            "fixture_install_ns":fixture_ns,
            "fixture_install":"test-only valid resident State; excludes API, WAL and fsync setup",
        },
        "samples":samples,
        "wall":distribution(&wall),
        "thread_cpu":thread_schedstat_report(&cpu),
        "memory":snapshot,
        "process_memory_kib":{
            "before":rss_before,
            "after":rss_after,
            "note":"Linux VmRSS/VmHWM process observations include allocator retention and test runtime",
        },
        "process_io":io_delta(io_before,io_after),
        "gate":{
            "p95_limit_ns":p95_limit_ns,
            "wall_p95_ns":wall_p95,
            "cpu_p95_ns":cpu_p95,
            "performance_pass":performance_pass,
            "memory_pass":memory_pass,
            "passed":performance_pass && memory_pass,
        },
        "oracle":"every sample contains 64 sorted sources, 16,384 ordered feedback IDs and 32 deduplicated Evidence IDs",
        "limitations":[
            "timed scope is the two-pass resident planning/materialization algorithm, not WAL, Storage, HTTP or fsync",
            "persistent non-tmpfs namespace and report do not turn resident work into physical HDD evidence",
            "VmHWM is process-wide and not an allocator ownership measurement; planned bytes are the enforceable contract",
            "10k/100k/1m tenant skew, concurrent writers, deadlines, native ARM64 and physical HDD remain open",
        ],
    });
    write_report(report_file, &report).expect("write consolidation benchmark report");
    assert!(memory_pass, "consolidation plan memory gate failed");
    assert!(performance_pass, "consolidation plan P95 gate failed");
    println!(
        "MEMORY CONSOLIDATION PLAN BENCH PASS: {} feedback, {} evidence refs, {samples} samples",
        SOURCES * FEEDBACK_PER_SOURCE,
        SOURCES * FEEDBACK_PER_SOURCE * EVIDENCE_PER_FEEDBACK
    );
}

#[test]
#[ignore = "requires persistent COGNIVIUM_MEMORY_CONSOLIDATION_REPLAY_ROOT and a new COGNIVIUM_MEMORY_CONSOLIDATION_REPLAY_REPORT"]
fn persistent_maximum_cardinality_consolidation_replay() {
    let root = persistent_path("COGNIVIUM_MEMORY_CONSOLIDATION_REPLAY_ROOT");
    let _namespace = tempfile::tempdir_in(&root).expect("create persistent replay namespace");
    let (report_file, mut environment) =
        report_from_env("COGNIVIUM_MEMORY_CONSOLIDATION_REPLAY_REPORT")
            .expect("new consolidation replay report path required");
    let samples = bounded_env(
        "COGNIVIUM_MEMORY_CONSOLIDATION_REPLAY_SAMPLES",
        DEFAULT_SAMPLES,
        5,
        100,
    );
    let p95_limit_ns = bounded_u64_env(
        "COGNIVIUM_MEMORY_CONSOLIDATION_REPLAY_P95_LIMIT_NS",
        DEFAULT_P95_LIMIT_NS,
        1,
        10_000_000_000,
    );
    let fixture_started = Instant::now();
    let state = maximum_fixture();
    let request = request();
    let (consolidation, target) = memory_consolidation::build_test_artifacts(
        &state,
        TENANT,
        &request,
        "maximum-cardinality-lesson",
        "maximum-cardinality-consolidation",
        10_000,
        state.commit_seq + 1,
    )
    .expect("build maximum replay artifacts");
    let fixture_ns = elapsed_ns(fixture_started);
    let parent = SharedMemoryBudget::new(
        cognivium_resource_governor::ResourceGovernorConfig::default().retained_memory_hard_bytes,
    );
    let memory = memory_consolidation_memory::MemoryConsolidationMemory::new_replay(
        parent.child(parent.usage().limit),
    );

    for _ in 0..3 {
        assert_replay(&state, &consolidation, &target, &memory);
    }
    let rss_before = process_memory_kib();
    let io_before = process_io_counters();
    let mut wall = Vec::with_capacity(samples);
    let mut cpu = Vec::with_capacity(samples);
    for _ in 0..samples {
        std::thread::yield_now();
        let cpu_before = current_thread_schedstat().expect("read schedstat before replay");
        let started = Instant::now();
        assert_replay(&state, &consolidation, &target, &memory);
        wall.push(elapsed_ns(started).max(1));
        cpu.push(
            thread_schedstat_delta(
                cpu_before,
                current_thread_schedstat().expect("read schedstat after replay"),
            )
            .expect("schedstat is monotonic"),
        );
    }
    let io_after = process_io_counters();
    let rss_after = process_memory_kib();
    let snapshot = memory.snapshot();
    let cpu_ns = cpu
        .iter()
        .map(|sample| sample.execution_ns)
        .collect::<Vec<_>>();
    let wall_p95 = percentile(&wall, 95);
    let cpu_p95 = percentile(&cpu_ns, 95);
    let performance_pass = wall_p95 <= p95_limit_ns && cpu_p95 <= p95_limit_ns;
    let memory_pass = snapshot.memory.used == 0
        && parent.usage().used == 0
        && snapshot.rejections == 0
        && snapshot.admissions == (samples + 3) as u64;

    environment["benchmark_root"] = json!(root);
    environment["filesystem"] = json!(filesystem(&root));
    environment["source_revision"] =
        json!(command("git", &["rev-parse", "HEAD"]).unwrap_or_else(|_| "unknown".into()));
    environment["source_tree_state"] =
        json!("uncommitted candidate; report and implementation commit together");
    environment["cache_state"] =
        json!("resident synthetic authority; direct deterministic replay validation per sample");
    let report = json!({
        "schema":"cognivium-memory-consolidation-replay-v1",
        "environment":environment,
        "fixture":{
            "sources":SOURCES,
            "feedback_per_source":FEEDBACK_PER_SOURCE,
            "feedback_total":SOURCES * FEEDBACK_PER_SOURCE,
            "evidence_references_per_feedback":EVIDENCE_PER_FEEDBACK,
            "evidence_references_total":SOURCES * FEEDBACK_PER_SOURCE * EVIDENCE_PER_FEEDBACK,
            "unique_evidence_ids":EVIDENCE_PER_FEEDBACK,
            "fixture_install_ns":fixture_ns,
        },
        "samples":samples,
        "wall":distribution(&wall),
        "thread_cpu":thread_schedstat_report(&cpu),
        "memory":snapshot,
        "parent_memory":parent.usage(),
        "process_memory_kib":{"before":rss_before,"after":rss_after},
        "process_io":io_delta(io_before,io_after),
        "gate":{
            "p95_limit_ns":p95_limit_ns,
            "wall_p95_ns":wall_p95,
            "cpu_p95_ns":cpu_p95,
            "performance_pass":performance_pass,
            "memory_pass":memory_pass,
            "passed":performance_pass && memory_pass,
        },
        "oracle":"every sample re-executes policy, proof and direct persisted-field comparison for 64 sorted sources, 16,384 feedback IDs and 32 deduplicated Evidence IDs",
        "limitations":[
            "resident valid State and already-decoded records exclude WAL/pack I/O, JSON decode, Storage publication and fsync",
            "persistent non-tmpfs namespace does not turn the resident timed scope into physical HDD evidence",
            "VmRSS/VmHWM are process-level observations, not allocator ownership or a cgroup hard-limit proof",
            "unique-ID worst case, 10k/100k/1m history, concurrent recovery owners, native ARM64 and physical HDD remain open",
        ],
    });
    write_report(report_file, &report).expect("write consolidation replay report");
    assert!(memory_pass, "consolidation replay memory gate failed");
    assert!(performance_pass, "consolidation replay P95 gate failed");
    println!(
        "MEMORY CONSOLIDATION REPLAY PASS: {} feedback, {} evidence refs, {samples} samples",
        SOURCES * FEEDBACK_PER_SOURCE,
        SOURCES * FEEDBACK_PER_SOURCE * EVIDENCE_PER_FEEDBACK
    );
}

fn maximum_fixture() -> State {
    let mut state = State::default();
    let evidence_ids = (0..EVIDENCE_PER_FEEDBACK)
        .map(|ordinal| format!("evidence-{ordinal:02}"))
        .collect::<Vec<_>>();
    let mut sequence = 1u64;
    for source in 0..SOURCES {
        let memory_id = format!("episode-{source:02}");
        let memory = MemoryRecord {
            id: memory_id.clone(),
            tenant_id: TENANT.into(),
            kind: MemoryKind::Episodic,
            agent_id: AGENT.into(),
            content: json!({"source":source}),
            text: String::new(),
            source_digest: Some("sha256:12345678".into()),
            provenance_ids: Vec::new(),
            event_time: Some(1_000),
            expires_at: None,
            version: 1,
            system_from: sequence,
            system_to: None,
            deleted: false,
            derivation: None,
        };
        state
            .resource
            .memories
            .insert(memory_id.clone(), memory.clone());
        state.resource.memory_versions.push(memory);
        let target = MemoryFeedbackTarget::Memory {
            memory_id,
            version: 1,
        };
        for feedback in 0..FEEDBACK_PER_SOURCE {
            sequence += 1;
            let id = format!("feedback-{source:02}-{feedback:03}");
            let record = MemoryFeedbackRecord {
                id: id.clone(),
                tenant_id: TENANT.into(),
                target: target.clone(),
                actor_kind: MemoryFeedbackActorKind::User,
                actor_subject: format!("reviewer-{source:02}-{feedback:03}"),
                authority: MemoryFeedbackAuthority::Authenticated,
                policy_generation: 1,
                security_context_digest: Digest::from_blake3_bytes([0x5a; 32]),
                signal: MemoryFeedbackSignal::Helpful,
                reason: String::new(),
                evidence_ids: evidence_ids.clone(),
                execution_receipt_id: None,
                commit_seq: sequence,
            };
            state.resource.memory_feedback_by_target.insert(
                (TENANT.into(), target.clone(), sequence, id.clone()),
                id.clone(),
            );
            state.resource.memory_feedback.insert(id, record);
        }
    }
    state.commit_seq = sequence;
    state
}

fn request() -> MemoryConsolidationRequest {
    MemoryConsolidationRequest {
        id: Some("maximum-cardinality-lesson".into()),
        mode: MemoryConsolidationMode::DeriveLesson,
        source_memories: (0..SOURCES)
            .map(|source| MemoryVersionRef {
                memory_id: format!("episode-{source:02}"),
                version: 1,
            })
            .collect(),
        agent_id: AGENT.into(),
        content: json!({"benchmark":"64x256"}),
        text: "maximum cardinality consolidation".into(),
        event_time: Some(2_000),
        deadline_ms: 60_000,
    }
}

fn assert_evaluation(result: Result<memory_consolidation_plan::PlannedPolicyEvaluation<'_>>) {
    let evaluation = result.expect("maximum plan succeeds");
    assert_eq!(evaluation.sources.len(), SOURCES);
    assert_eq!(evaluation.feedback_ids.len(), SOURCES * FEEDBACK_PER_SOURCE);
    assert_eq!(evaluation.evidence_ids.len(), EVIDENCE_PER_FEEDBACK);
    assert!(evaluation.execution_receipt_ids.is_empty());
}

fn assert_replay(
    state: &State,
    consolidation: &MemoryConsolidationRecord,
    target: &MemoryRecord,
    memory: &memory_consolidation_memory::MemoryConsolidationMemory,
) {
    memory_consolidation_replay::validate_with_memory(
        state,
        TENANT,
        state.commit_seq + 1,
        consolidation,
        target,
        Some(memory),
    )
    .expect("validate maximum consolidation replay");
}

fn persistent_root() -> PathBuf {
    persistent_path("COGNIVIUM_MEMORY_CONSOLIDATION_ROOT")
}

fn persistent_path(variable: &str) -> PathBuf {
    let root = PathBuf::from(
        std::env::var_os(variable).expect("persistent consolidation benchmark root required"),
    )
    .canonicalize()
    .expect("canonical consolidation benchmark root");
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command(
        "findmnt",
        &["-T", root.to_str().unwrap(), "-n", "-o", "FSTYPE"],
    )
    .expect("inspect benchmark filesystem");
    assert!(!matches!(filesystem.trim(), "tmpfs" | "ramfs"));
    root
}

fn filesystem(root: &std::path::Path) -> String {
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
    let status = std::fs::read_to_string("/proc/self/status").ok();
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

fn io_delta(
    before: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
    after: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
) -> serde_json::Value {
    match (before, after) {
        (Some(before), Some(after)) => json!({
            "physical_read_bytes":after.storage_bytes[0].saturating_sub(before.storage_bytes[0]),
            "physical_write_bytes":after.storage_bytes[1].saturating_sub(before.storage_bytes[1]),
            "read_calls":after.read_write_calls[0].saturating_sub(before.read_write_calls[0]),
            "write_calls":after.read_write_calls[1].saturating_sub(before.read_write_calls[1]),
        }),
        _ => serde_json::Value::Null,
    }
}
