//! Opt-in resident Memory-search A/B with persistent artifact build/open evidence.
use super::*;
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use serde_json::json;

const TENANT: &str = "memory-benchmark";
const BATCHES: usize = 30;
const QUERIES_PER_ARM: usize = 16;

#[test]
#[ignore = "requires persistent COGNIVIUM_MEMORY_SEARCH_ROOT and a new COGNIVIUM_MEMORY_SEARCH_REPORT"]
fn persistent_memory_search_index_scan_ab() {
    let root = persistent_root();
    let (report_file, mut environment) =
        report_from_env("COGNIVIUM_MEMORY_SEARCH_REPORT").expect("new persistent report required");
    let records = benchmark_records();
    let directory = tempfile::tempdir_in(&root).expect("create persistent benchmark database");
    let config = DatabaseConfig::new(directory.path());
    let provider_memory_admission_bytes =
        u64::try_from(config.resources.index_provider_memory_hard_bytes).unwrap();
    let db = Database::open(config).expect("open benchmark database");

    let fixture_started = Instant::now();
    install_fixture(&db, records);
    let fixture_ns = elapsed_ns(fixture_started);
    let io_before_build = process_io_counters();
    let descriptor = bm25_descriptor(&db);
    let build_started = Instant::now();
    let output = {
        let state = db.state.read().expect("read benchmark state");
        build_shadow_index(
            &state,
            &db.index_registry,
            &db.index_memory,
            descriptor.clone(),
            b"{}",
        )
        .expect("build Memory BM25 generation")
    };
    let build_ns = elapsed_ns(build_started);
    let key = ArtifactKey {
        index_id: descriptor.id.clone(),
        generation: descriptor.generation,
    };
    let publish_started = Instant::now();
    let published = output
        .publish(
            &db.artifact_store,
            ArtifactManifestSeed {
                format: descriptor.format,
                key: key.clone(),
                provider: descriptor.provider.clone(),
                descriptor_digest: descriptor_digest(&descriptor).expect("descriptor digest"),
                config_digest: descriptor.config_digest.clone(),
                watermark: cognivium_index_api::IndexWatermark {
                    base_seq: CommitSeq(records as u64),
                    delta_seq: CommitSeq(records as u64),
                    schema_generation: Generation(0),
                    policy_generation: Generation(0),
                },
            },
        )
        .expect("publish Memory BM25 generation");
    let publish_ns = elapsed_ns(publish_started);
    let open_started = Instant::now();
    let fulltext = open_published_generation(
        &db.artifact_store,
        &db.index_memory,
        db.index_registry
            .provider(&descriptor.provider)
            .expect("registered BM25 provider")
            .as_ref(),
        descriptor,
        b"{}",
        &key,
        &published.manifest.manifest_digest,
    )
    .expect("reopen published Memory BM25 generation");
    let artifact_open_ns = elapsed_ns(open_started);
    let temporal = {
        let state = db.state.read().expect("read benchmark state");
        build_memory_fallback(
            &state,
            &db.index_registry,
            &db.index_memory,
            "memory-temporal",
        )
        .expect("build Memory temporal index")
    };
    let fulltext_resident_bytes = fulltext
        .resident_memory_bytes()
        .expect("measure BM25 resident memory");
    let temporal_resident_bytes = temporal
        .resident_memory_bytes()
        .expect("measure temporal resident memory");
    let io_after_build = process_io_counters();

    *db.memory_temporal_index
        .write()
        .expect("install temporal index") = temporal;
    let scan_handle = db.resource_index.read().expect("read scan handle").clone();
    let request = selective_request(records);
    let expected = run_arm(&db, &request, &fulltext, true);
    let scanned = run_arm(&db, &request, &scan_handle, false);
    assert_eq!(expected.records, scanned.records);
    for _ in 0..3 {
        let _ = run_arm(&db, &request, &fulltext, true);
        let _ = run_arm(&db, &request, &scan_handle, false);
    }

    let io_before_queries = process_io_counters();
    let mut scan_samples = Vec::with_capacity(BATCHES);
    let mut indexed_samples = Vec::with_capacity(BATCHES);
    for batch in 0..BATCHES {
        for indexed_first in if batch % 2 == 0 {
            [true, false]
        } else {
            [false, true]
        } {
            let started = Instant::now();
            for _ in 0..QUERIES_PER_ARM {
                let response = if indexed_first {
                    run_arm(&db, &request, &fulltext, true)
                } else {
                    run_arm(&db, &request, &scan_handle, false)
                };
                assert_eq!(response.records, expected.records);
            }
            let sample = elapsed_ns(started);
            if indexed_first {
                indexed_samples.push(sample);
            } else {
                scan_samples.push(sample);
            }
        }
    }
    let io_after_queries = process_io_counters();
    let scan_p95 = percentile(&scan_samples, 95);
    let indexed_p95 = percentile(&indexed_samples, 95);
    if records == 100_000 {
        assert!(
            indexed_p95.saturating_mul(5) <= scan_p95,
            "100k indexed P95 must be at least five times faster than authority scan"
        );
    }
    let artifact_bytes = published.manifest.body.total_bytes;
    let result_digest = Digest::blake3(&serde_json::to_vec(&expected.records).unwrap());
    environment["benchmark_root"] = json!(root);
    environment["cache_state"] = json!(
        "warm resident authority and indexes; persistent BM25 build/publish/open measured separately"
    );
    environment["source_revision_base"] =
        json!(command("git", &["rev-parse", "HEAD"]).unwrap_or_else(|_| "unknown".into()));
    environment["source_tree_state"] =
        json!("uncommitted candidate; benchmark implementation and report are committed together");
    let report = json!({
        "version":1,
        "kind":"memory_search_resident_index_scan_ab",
        "environment":environment,
        "validation_tier":if records == 100_000 { "100k-regression-candidate" } else { "10k-smoke-only" },
        "fixture":{
            "records":records,
            "agents":1_000,
            "kinds":4,
            "needle_every":1_000,
            "fixture_install_ns":fixture_ns,
            "fixture_install":"test-only in-memory authority load; deliberately excludes WAL/fsync ingestion cost",
            "provider_memory_admission_bytes":provider_memory_admission_bytes
        },
        "persistent_artifact":{
            "build_ns":build_ns,
            "publish_ns":publish_ns,
            "open_ns":artifact_open_ns,
            "bytes":artifact_bytes,
            "manifest_digest":published.manifest.manifest_digest,
            "fulltext_resident_bytes":fulltext_resident_bytes,
            "temporal_resident_bytes":temporal_resident_bytes,
            "process_io":io_delta(io_before_build,io_after_build),
            "provider_memory":db.index_memory.snapshot()
        },
        "query":{
            "batches":BATCHES,
            "queries_per_arm_per_batch":QUERIES_PER_ARM,
            "predicate":"text + agent + kind + half-open event-time range",
            "scan":distribution(&scan_samples),
            "indexed":distribution(&indexed_samples),
            "indexed_relative_to_scan":paired_change_ci95(&scan_samples,&indexed_samples),
            "p95_speedup":scan_p95 as f64/indexed_p95 as f64,
            "gate":{
                "required_100k_p95_speedup":5.0,
                "required_max_authority_fraction":0.20,
                "implemented_selective_cutoff_fraction":0.01,
                "implemented_selective_cutoff_maximum":1024,
                "p95_pass":records != 100_000 || indexed_p95.saturating_mul(5) <= scan_p95
            },
            "process_io":io_delta(io_before_queries,io_after_queries),
            "result_count":expected.records.len(),
            "result_digest":result_digest,
            "oracle":"every timed response and stable order equals authority-scan response"
        },
        "limitations":[
            "query arms are warm resident CPU paths, not physical HDD query latency",
            "persistent virtual storage is not certified physical HDD",
            "fixture loading bypasses WAL to isolate query and artifact build/open costs",
            "single process, tenant and query shape; no concurrent writes, rebuild, backup or checkpoint",
            "native ARM64 and physical HDD cold/warm gates remain open"
        ]
    });
    write_report(report_file, &report).expect("write benchmark report");
    println!(
        "MEMORY SEARCH BENCH PASS: {records} records, {BATCHES} paired batches, persistent artifact build/open and exact oracle"
    );
}

fn persistent_root() -> PathBuf {
    let root = PathBuf::from(
        std::env::var_os("COGNIVIUM_MEMORY_SEARCH_ROOT")
            .expect("persistent benchmark root required"),
    )
    .canonicalize()
    .expect("canonical benchmark root");
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let mount = command(
        "findmnt",
        &["-T", root.to_str().unwrap(), "-n", "-o", "FSTYPE"],
    )
    .expect("inspect benchmark filesystem");
    assert!(!matches!(mount.trim(), "tmpfs" | "ramfs"));
    root
}

fn benchmark_records() -> usize {
    let value = std::env::var("COGNIVIUM_MEMORY_SEARCH_RECORDS")
        .ok()
        .map(|value| value.parse().expect("record count is numeric"))
        .unwrap_or(100_000);
    assert!(matches!(value, 10_000 | 100_000));
    value
}

fn install_fixture(db: &Database, records: usize) {
    let mut state = db.state.write().expect("write benchmark state");
    for ordinal in 0..records {
        let kind = match ordinal % 4 {
            0 => MemoryKind::Working,
            1 => MemoryKind::Episodic,
            2 => MemoryKind::Procedural,
            _ => MemoryKind::Reflective,
        };
        let record = MemoryRecord {
            id: format!("memory-{ordinal:08}"),
            tenant_id: TENANT.into(),
            kind,
            agent_id: format!("agent-{:04}", ordinal % 1_000),
            content: json!({"ordinal":ordinal}),
            text: if ordinal % 1_000 == 0 {
                format!("服务器 needle inspection event {ordinal}")
            } else {
                format!("background memory event {ordinal}")
            },
            source_digest: Some("sha256:12345678".into()),
            provenance_ids: Vec::new(),
            event_time: Some(ordinal as i64),
            expires_at: (kind == MemoryKind::Working).then_some(i64::MAX),
            version: 1,
            system_from: ordinal as u64 + 1,
            system_to: None,
            deleted: false,
            derivation: None,
        };
        state
            .resource
            .memories
            .insert(record.id.clone(), record.clone());
        state.resource.memory_versions.push(record);
    }
    state.commit_seq = records as u64;
}

fn bm25_descriptor(db: &Database) -> IndexDescriptor {
    let provider_id = ProviderId::parse("builtin.bm25").unwrap();
    let provider = db.index_registry.provider(&provider_id).unwrap();
    IndexDescriptor {
        id: IndexId::parse("memory-fulltext").unwrap(),
        provider: provider_id,
        domain: Domain::Memory,
        capabilities: provider.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(2),
        config_digest: provider.validate(b"{}").unwrap(),
    }
}

fn selective_request(records: usize) -> MemorySearchRequest {
    let target = records / 2 / 1_000 * 1_000;
    MemorySearchRequest {
        agent_id: Some(format!("agent-{:04}", target % 1_000)),
        kinds: vec![MemoryKind::Working],
        text: Some("服务器 needle".into()),
        event_from: Some(target as i64),
        event_to: Some(target as i64 + 1),
        effective_at: Some(0),
        limit: 10,
        max_candidates: records,
        deadline_ms: 30_000,
        trace: true,
        ..MemorySearchRequest::default()
    }
}

fn run_arm(
    db: &Database,
    request: &MemorySearchRequest,
    fulltext: &Arc<dyn MutableIndex>,
    indexed: bool,
) -> MemorySearchResponse {
    *db.memory_fulltext_index
        .write()
        .expect("switch benchmark arm") = fulltext.clone();
    let response = db
        .search_memories(TENANT, request)
        .expect("execute benchmark query");
    let trace = response.trace.as_ref().expect("benchmark trace");
    if indexed {
        assert_eq!(trace.access_operator, "memory_index_intersection");
        assert!(
            trace.authority_examined <= (request.max_candidates / 100).clamp(1, 1_024),
            "indexed arm exceeded the selective authority bound"
        );
    } else {
        assert_eq!(trace.access_operator, "authority_version_scan");
        assert_eq!(trace.authority_examined, request.max_candidates);
        assert_eq!(
            trace.fallback_reason.as_deref(),
            Some("MEMORY_INDEX_CONTRACT_MISMATCH")
        );
    }
    response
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
            "write_calls":after.read_write_calls[1].saturating_sub(before.read_write_calls[1])
        }),
        _ => serde_json::Value::Null,
    }
}
