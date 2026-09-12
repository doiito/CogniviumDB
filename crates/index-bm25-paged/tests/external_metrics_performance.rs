#![cfg(feature = "benchmark-internals")]

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use cognivium_analyzer_unicode::UnicodeAnalyzer;
use cognivium_common::Digest;
use cognivium_index_api::memory::index_delta_memory_bytes;
use cognivium_index_api::{
    AnalyzerLimits, AnalyzerRegistry, ArtifactManifestSeed, DeltaOperation,
    ExternalBuildProjection, ExternalBuildReceipt, ExternalBuildSourceShape,
    ExternalWorkspaceUsage, FormatVersion, IndexDelta, IndexDeltaSource, IndexDescriptor,
    IndexProvider, IndexWatermark, descriptor_digest,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_bm25_core::Bm25Config;
use cognivium_index_bm25_paged::{
    PagedFullTextBuildMetricsSnapshot, PagedFullTextCompression, PagedFullTextConfig,
    PagedFullTextIndexProvider, PagedFullTextMetrics, PagedFullTextQueryMemory,
    PagedFullTextResources,
};
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_page_codec::PageCodecRuntime;
use cognivium_resource_governor::{DeviceIoGovernor, DeviceIoSnapshot, IoClass, IoClassSnapshot};
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, report_from_env, write_report,
};
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};
use serde::Serialize;
use serde_json::json;

const DEFAULT_DOCUMENTS: usize = 1_000;
const DEFAULT_SAMPLES: usize = 30;
const RUNTIME_BYTES: usize = 2 * 1024 * 1024 * 1024;
const QUERY_BYTES: usize = 256 * 1024 * 1024;

#[derive(Debug, Clone, Copy)]
enum MetricsMode {
    Disabled,
    Enabled,
}

#[derive(Debug)]
struct GeneratedSource {
    shape: ExternalBuildSourceShape,
    projection: ExternalBuildProjection,
    values: std::vec::IntoIter<IndexDelta>,
}

impl IndexDeltaSource for GeneratedSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn projection(&self) -> Option<&ExternalBuildProjection> {
        Some(&self.projection)
    }

    fn next(&mut self) -> cognivium_common::Result<Option<IndexDelta>> {
        Ok(self.values.next())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct OutputIdentity {
    watermark: IndexWatermark,
    verification_digest: Digest,
    receipt: ExternalBuildReceipt,
    workspace: ExternalWorkspaceUsage,
    artifact_bytes: u64,
    files: BTreeMap<String, (u64, Digest)>,
    io: BTreeMap<IoClass, IoIdentity>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
struct IoIdentity {
    admitted_total: u64,
    data_admitted_total: u64,
    metadata_admitted_total: u64,
    completed_total: u64,
    failed_total: u64,
    cancelled_total: u64,
    timed_out_total: u64,
    queue_rejected_total: u64,
    oversized_rejected_total: u64,
    admitted_bytes_total: u64,
    completed_bytes_total: u64,
}

#[derive(Debug, Clone, Copy, Serialize)]
struct IoTiming {
    wait_micros: u64,
    service_micros: u64,
}

#[derive(Debug, Serialize)]
struct IoSampleObservation {
    peak_inflight_operations: usize,
    peak_inflight_bytes: u64,
    peak_capacity_reserved_bytes: u64,
    classes: BTreeMap<IoClass, IoTiming>,
}

#[derive(Debug)]
struct Sample {
    elapsed_ns: u64,
    cpu_ticks: u64,
    cpu: SchedstatDelta,
    identity: OutputIdentity,
    metrics: PagedFullTextBuildMetricsSnapshot,
    io: DeviceIoSnapshot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SchedstatSnapshot {
    execution_ns: u64,
    run_delay_ns: u64,
    timeslices: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
struct SchedstatDelta {
    execution_ns: u64,
    run_delay_ns: u64,
    timeslices: u64,
}

#[test]
#[ignore = "requires COGNIVIUM_PAGED_FULLTEXT_METRICS_ROOT and a new persistent report"]
fn persistent_external_build_metrics_overhead_ablation() {
    let root = fs::canonicalize(
        std::env::var_os("COGNIVIUM_PAGED_FULLTEXT_METRICS_ROOT")
            .expect("persistent metrics benchmark root required"),
    )
    .unwrap();
    assert_persistent(&root);
    let documents = positive_env(
        "COGNIVIUM_PAGED_FULLTEXT_METRICS_DOCUMENTS",
        DEFAULT_DOCUMENTS,
    );
    let samples = positive_env("COGNIVIUM_PAGED_FULLTEXT_METRICS_SAMPLES", DEFAULT_SAMPLES);
    let source_status = command("git", &["status", "--porcelain"]).unwrap();
    let source_dirty = source_status
        .lines()
        .any(|line| !line.trim_end().ends_with(".gitignore"));
    let (report, mut environment) =
        report_from_env("COGNIVIUM_PAGED_FULLTEXT_METRICS_REPORT").unwrap();
    environment["benchmark_root"] = json!(root);
    environment["filesystem"] =
        json!(command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap());
    environment["crc32"] = json!(cognivium_common::checksum::process_kernel().info());
    environment["clock_ticks_per_second"] = json!(clock_ticks_per_second());
    environment["cpu_clock"] = json!(
        "Linux /proc/thread-self/schedstat execution nanoseconds; process ticks are coarse diagnostics"
    );
    environment["cache_state"] = json!(
        "fresh namespace and handles per build; no privileged cache eviction; cache temperature uncontrolled"
    );

    let mut disabled_ns = Vec::with_capacity(samples);
    let mut enabled_ns = Vec::with_capacity(samples);
    let mut disabled_cpu = Vec::with_capacity(samples);
    let mut enabled_cpu = Vec::with_capacity(samples);
    let mut disabled_schedstat = Vec::with_capacity(samples);
    let mut enabled_schedstat = Vec::with_capacity(samples);
    let mut authority: Option<OutputIdentity> = None;
    let mut enabled_metrics = Vec::with_capacity(samples);
    let mut disabled_io = Vec::with_capacity(samples);
    let mut enabled_io = Vec::with_capacity(samples);
    for ordinal in 0..samples {
        let order = if ordinal % 2 == 0 {
            [MetricsMode::Disabled, MetricsMode::Enabled]
        } else {
            [MetricsMode::Enabled, MetricsMode::Disabled]
        };
        for mode in order {
            let sample = run_sample(&root, documents, mode);
            if let Some(expected) = &authority {
                assert_eq!(&sample.identity, expected);
            } else {
                authority = Some(sample.identity.clone());
            }
            match mode {
                MetricsMode::Disabled => {
                    assert_eq!(sample.metrics, PagedFullTextBuildMetricsSnapshot::default());
                    disabled_ns.push(sample.elapsed_ns);
                    disabled_cpu.push(sample.cpu_ticks);
                    disabled_schedstat.push(sample.cpu);
                    disabled_io.push(sample.io);
                }
                MetricsMode::Enabled => {
                    assert_complete_metrics(sample.metrics);
                    enabled_metrics.push(sample.metrics);
                    enabled_ns.push(sample.elapsed_ns);
                    enabled_cpu.push(sample.cpu_ticks);
                    enabled_schedstat.push(sample.cpu);
                    enabled_io.push(sample.io);
                }
            }
        }
    }
    assert!(disabled_cpu.iter().all(|value| *value > 0));
    assert!(enabled_cpu.iter().all(|value| *value > 0));
    let disabled_cpu_ns: Vec<_> = disabled_schedstat
        .iter()
        .map(|value| value.execution_ns)
        .collect();
    let enabled_cpu_ns: Vec<_> = enabled_schedstat
        .iter()
        .map(|value| value.execution_ns)
        .collect();
    let wall_ci = paired_change_ci95(&disabled_ns, &enabled_ns);
    let cpu_ci = paired_change_ci95(&disabled_cpu_ns, &enabled_cpu_ns);
    let wall_p95_change =
        percentile(&enabled_ns, 95) as f64 / percentile(&disabled_ns, 95) as f64 - 1.0;
    let cpu_p95_change =
        percentile(&enabled_cpu_ns, 95) as f64 / percentile(&disabled_cpu_ns, 95) as f64 - 1.0;
    let production_shape = documents >= DEFAULT_DOCUMENTS && samples >= DEFAULT_SAMPLES;
    let criteria_passed = wall_ci["upper"].as_f64().unwrap() <= 0.01
        && cpu_ci["upper"].as_f64().unwrap() <= 0.01
        && wall_p95_change <= 0.01
        && cpu_p95_change <= 0.01;

    write_report(
        report,
        &json!({
            "schema":"cognivium-paged-fulltext-build-metrics-ablation-v2",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "source_dirty":source_dirty,
            "excluded_user_worktree_paths":[".gitignore"],
            "environment":environment,
            "documents_per_build":documents,
            "paired_samples":samples,
            "validation_tier":if production_shape { "persistent-regression" } else { "smoke-only" },
            "execution_order":"pair order alternates disabled/enabled and enabled/disabled",
            "timed_scope":"Runtime external build through durable Store publication; source materialization and Projection profiling excluded",
            "disabled":{
                "wall":distribution(&disabled_ns),
                "cpu":schedstat_report(&disabled_schedstat),
                "coarse_cpu_ticks_diagnostic":tick_distribution(&disabled_cpu),
            },
            "enabled":{
                "wall":distribution(&enabled_ns),
                "cpu":schedstat_report(&enabled_schedstat),
                "coarse_cpu_ticks_diagnostic":tick_distribution(&enabled_cpu),
            },
            "wall_relative_change_ci95":wall_ci,
            "cpu_relative_change_ci95":cpu_ci,
            "wall_p95_relative_change":wall_p95_change,
            "cpu_p95_relative_change":cpu_p95_change,
            "gate":{"maximum_regression":0.01,"production_shape":production_shape,"passed":production_shape && criteria_passed},
            "output_identity":authority,
            "enabled_stage_metrics":stage_metrics_report(&enabled_metrics),
            "device_io":{
                "disabled":device_io_report(&disabled_io),
                "enabled":device_io_report(&enabled_io),
                "enabled_correlation":enabled_correlation(&enabled_ns, &enabled_metrics, &enabled_io),
            },
            "limitations":[
                "persistent virtual ext4 is not a certified physical HDD",
                "no privileged cache eviction; physical device latency is uncontrolled",
                "thread CPU uses Linux schedstat and excludes work moved to other threads",
                "single build concurrency; query/rebuild/backup interference is not covered",
                "native ARM64 requires a separate native run"
            ]
        }),
    )
    .unwrap();
    if production_shape {
        assert!(
            criteria_passed,
            "metrics overhead gate failed; report was retained"
        );
    }
}

fn run_sample(root: &Path, documents: usize, mode: MetricsMode) -> Sample {
    let workspace = tempfile::Builder::new()
        .prefix("paged-fulltext-metrics-")
        .tempdir_in(root)
        .unwrap();
    let provider = provider(mode);
    let normalized = provider
        .normalize_config(&serde_json::to_vec(&config(documents)).unwrap())
        .unwrap();
    let descriptor = descriptor(&provider, &normalized);
    let mut source = source(documents, &provider, &descriptor, &normalized);
    let runtime = IndexMemoryRuntime::isolated(RUNTIME_BYTES);
    let device = DeviceIoGovernor::new(Default::default()).unwrap();
    let store =
        LocalArtifactStore::open_with_governor(workspace.path().join("artifacts"), device.clone())
            .unwrap();
    let cpu_before = process_cpu_ticks();
    let schedstat_before = current_thread_schedstat();
    let started = Instant::now();
    let published = runtime
        .build_external_and_publish(
            &provider,
            descriptor.clone(),
            &normalized,
            &store,
            seed(&descriptor, source.shape()),
            &mut source,
        )
        .unwrap();
    let elapsed_ns = u64::try_from(started.elapsed().as_nanos())
        .unwrap_or(u64::MAX)
        .max(1);
    let schedstat_after = current_thread_schedstat();
    let cpu_ticks = process_cpu_ticks().saturating_sub(cpu_before);
    let cpu = schedstat_delta(schedstat_before, schedstat_after);
    assert!(cpu.execution_ns > 0);
    assert!(published.output.receipt.spill_runs >= 2);
    assert_eq!(published.workspace.final_write_calls, 3);
    assert_eq!(
        published.workspace.scratch_write_calls,
        published.workspace.scratch_remove_calls
    );
    assert_eq!(runtime.snapshot().memory.used, 0);
    let io = device.snapshot().unwrap();
    assert_eq!(io.capacity.reserved_bytes, 0);
    assert_eq!(io.inflight_operations, 0);
    assert_eq!(io.inflight_bytes, 0);
    assert!(io.classes.values().all(|class| {
        class.queued == 0
            && class.inflight_operations == 0
            && class.inflight_bytes == 0
            && class.failed_total == 0
            && class.cancelled_total == 0
            && class.timed_out_total == 0
            && class.queue_rejected_total == 0
            && class.oversized_rejected_total == 0
    }));
    let files = published
        .manifest
        .body
        .files
        .iter()
        .map(|(name, file)| (name.clone(), (file.bytes, file.digest.clone())))
        .collect();
    Sample {
        elapsed_ns,
        cpu_ticks,
        cpu,
        identity: OutputIdentity {
            watermark: published.output.watermark,
            verification_digest: Digest::blake3(
                &serde_json::to_vec(&published.output.verification).unwrap(),
            ),
            receipt: published.output.receipt,
            workspace: published.workspace,
            artifact_bytes: published.manifest.body.total_bytes,
            files,
            io: io
                .classes
                .iter()
                .map(|(class, snapshot)| (*class, io_identity(snapshot)))
                .collect(),
        },
        metrics: provider.metrics_snapshot().external_build,
        io,
    }
}

fn source(
    documents: usize,
    provider: &PagedFullTextIndexProvider,
    descriptor: &IndexDescriptor,
    normalized: &[u8],
) -> GeneratedSource {
    let values: Vec<_> = (0..documents).map(delta).collect();
    let mut profiler = provider
        .create_external_profiler(descriptor, normalized)
        .unwrap()
        .unwrap();
    let mut input_bytes = 0_u64;
    let mut record_bytes = 0_u64;
    let mut text_bytes = 0_u64;
    for value in &values {
        profiler.observe(value).unwrap();
        let current = index_delta_memory_bytes(value).unwrap();
        input_bytes = input_bytes.checked_add(current).unwrap();
        record_bytes = record_bytes.max(current);
        text_bytes = text_bytes.max(value.text.as_ref().map_or(0, |text| text.len() as u64));
    }
    let shape = ExternalBuildSourceShape {
        snapshot: CommitSeq(documents as u64),
        maximum_records: documents as u64,
        maximum_input_bytes: input_bytes,
        maximum_record_bytes: record_bytes,
        maximum_text_bytes: text_bytes,
    };
    GeneratedSource {
        shape,
        projection: profiler.finish(shape).unwrap(),
        values: values.into_iter(),
    }
}

fn delta(ordinal: usize) -> IndexDelta {
    let mut text = String::with_capacity(2_048);
    for position in 0..128 {
        text.push_str("hot ");
        text.push_str(&format!("gap{position:03} "));
    }
    IndexDelta {
        commit_seq: CommitSeq(ordinal as u64 + 1),
        tenant: TenantId::parse("tenant-metrics").unwrap(),
        resource_id: ResourceId::parse(format!("document-{ordinal:012}")).unwrap(),
        operation: DeltaOperation::Upsert,
        fields: BTreeMap::new(),
        ordered_fields: BTreeMap::new(),
        text: Some(text),
        vector: None,
        prior_vector_presence: None,
        links: Vec::new(),
        graph: None,
    }
}

fn provider(mode: MetricsMode) -> PagedFullTextIndexProvider {
    let analyzers = Arc::new(AnalyzerRegistry::default());
    analyzers
        .register(Arc::new(
            UnicodeAnalyzer::new(
                ProviderId::parse("builtin.analyzer.unicode").unwrap(),
                AnalyzerLimits {
                    max_input_bytes: 4 * 1024 * 1024,
                    max_tokens: 1_000_000,
                    max_term_bytes: 4_096,
                },
            )
            .unwrap(),
        ))
        .unwrap();
    let metrics = match mode {
        MetricsMode::Disabled => PagedFullTextMetrics::without_external_build_timing(),
        MetricsMode::Enabled => PagedFullTextMetrics::default(),
    };
    PagedFullTextIndexProvider::new(
        ProviderId::parse("builtin.bm25.paged").unwrap(),
        analyzers,
        PagedFullTextResources {
            page_codecs: PageCodecRuntime::isolated_with_builtins(),
            query_memory: PagedFullTextQueryMemory::isolated(QUERY_BYTES),
            metrics,
        },
    )
}

fn config(documents: usize) -> PagedFullTextConfig {
    PagedFullTextConfig {
        bm25: Bm25Config {
            max_documents: documents as u64,
            max_positions_per_document: 1_000_000,
            max_overlay_documents: 10_000,
            max_query_terms: 128,
            ..Bm25Config::default()
        },
        compression: PagedFullTextCompression::Raw,
        max_terms: 1_000_000,
        max_tenants: 1,
        max_pages: 4_000_000,
        max_query_io_bytes: QUERY_BYTES as u64,
        max_query_candidates: documents.saturating_mul(512) as u64,
        ..PagedFullTextConfig::default()
    }
}

fn descriptor(provider: &PagedFullTextIndexProvider, normalized: &[u8]) -> IndexDescriptor {
    IndexDescriptor {
        id: IndexId::parse("paged-fulltext-metrics-ablation").unwrap(),
        provider: provider.provider_id(),
        domain: Domain::Claim,
        capabilities: provider.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(1),
        config_digest: Digest::blake3(normalized),
    }
}

fn seed(descriptor: &IndexDescriptor, shape: ExternalBuildSourceShape) -> ArtifactManifestSeed {
    ArtifactManifestSeed {
        format: descriptor.format,
        key: cognivium_index_api::ArtifactKey {
            index_id: descriptor.id.clone(),
            generation: descriptor.generation,
        },
        provider: descriptor.provider.clone(),
        descriptor_digest: descriptor_digest(descriptor).unwrap(),
        config_digest: descriptor.config_digest.clone(),
        watermark: IndexWatermark {
            base_seq: shape.snapshot,
            delta_seq: shape.snapshot,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        },
    }
}

fn assert_complete_metrics(metrics: PagedFullTextBuildMetricsSnapshot) {
    assert_eq!(metrics.total.attempts, 1);
    assert_eq!(metrics.total.completions, 1);
    assert_eq!(metrics.total.failures, 0);
    let stages = [
        metrics.plan_revalidation,
        metrics.source_spill,
        metrics.source_merge,
        metrics.directory_layout,
        metrics.directory_merge,
        metrics.final_emit_verify_retire,
    ];
    assert!(stages.iter().all(|stage| {
        stage.attempts == 1
            && stage.completions == 1
            && stage.failures == 0
            && stage.elapsed_micros_total > 0
    }));
    assert!(
        stages
            .iter()
            .map(|stage| stage.elapsed_micros_total)
            .sum::<u64>()
            <= metrics.total.elapsed_micros_total.saturating_add(6)
    );
}

fn process_cpu_ticks() -> u64 {
    let text = fs::read_to_string("/proc/self/stat").unwrap();
    let fields: Vec<_> = text
        .rsplit_once(')')
        .unwrap()
        .1
        .split_whitespace()
        .collect();
    fields[11].parse::<u64>().unwrap() + fields[12].parse::<u64>().unwrap()
}

fn current_thread_schedstat() -> SchedstatSnapshot {
    parse_schedstat(&fs::read_to_string("/proc/thread-self/schedstat").unwrap()).unwrap()
}

fn parse_schedstat(text: &str) -> Result<SchedstatSnapshot, &'static str> {
    let mut fields = text.split_whitespace();
    let mut next = || {
        fields
            .next()
            .ok_or("schedstat field is missing")?
            .parse::<u64>()
            .map_err(|_| "schedstat field is not u64")
    };
    let value = SchedstatSnapshot {
        execution_ns: next()?,
        run_delay_ns: next()?,
        timeslices: next()?,
    };
    if fields.next().is_some() {
        return Err("schedstat has trailing fields");
    }
    Ok(value)
}

fn schedstat_delta(before: SchedstatSnapshot, after: SchedstatSnapshot) -> SchedstatDelta {
    SchedstatDelta {
        execution_ns: after
            .execution_ns
            .checked_sub(before.execution_ns)
            .expect("schedstat execution time regressed"),
        run_delay_ns: after
            .run_delay_ns
            .checked_sub(before.run_delay_ns)
            .expect("schedstat run delay regressed"),
        timeslices: after
            .timeslices
            .checked_sub(before.timeslices)
            .expect("schedstat timeslices regressed"),
    }
}

fn clock_ticks_per_second() -> u64 {
    command("getconf", &["CLK_TCK"]).unwrap().parse().unwrap()
}

fn percentile(values: &[u64], percent: usize) -> u64 {
    let mut values = values.to_vec();
    values.sort_unstable();
    values[(values.len() * percent).div_ceil(100) - 1]
}

fn tick_distribution(values: &[u64]) -> serde_json::Value {
    json!({
        "samples":values,
        "p50":percentile(values, 50),
        "p95":percentile(values, 95),
        "p99":percentile(values, 99),
    })
}

fn schedstat_report(values: &[SchedstatDelta]) -> serde_json::Value {
    let execution: Vec<_> = values.iter().map(|value| value.execution_ns).collect();
    let delay: Vec<_> = values.iter().map(|value| value.run_delay_ns).collect();
    let timeslices: Vec<_> = values.iter().map(|value| value.timeslices).collect();
    json!({
        "execution":distribution(&execution),
        "run_delay":distribution(&delay),
        "timeslices":tick_distribution(&timeslices),
        "samples":values,
    })
}

fn stage_metrics_report(values: &[PagedFullTextBuildMetricsSnapshot]) -> serde_json::Value {
    assert!(!values.is_empty());
    let stage = |select: fn(PagedFullTextBuildMetricsSnapshot) -> u64| {
        let micros: Vec<_> = values.iter().copied().map(select).collect();
        json!({
            "samples_micros":micros,
            "p50_micros":percentile(&micros, 50),
            "p95_micros":percentile(&micros, 95),
            "p99_micros":percentile(&micros, 99),
        })
    };
    json!({
        "total":stage(|value| value.total.elapsed_micros_total),
        "plan_revalidation":stage(|value| value.plan_revalidation.elapsed_micros_total),
        "source_spill":stage(|value| value.source_spill.elapsed_micros_total),
        "source_merge":stage(|value| value.source_merge.elapsed_micros_total),
        "directory_layout":stage(|value| value.directory_layout.elapsed_micros_total),
        "directory_merge":stage(|value| value.directory_merge.elapsed_micros_total),
        "final_emit_verify_retire":stage(|value| value.final_emit_verify_retire.elapsed_micros_total),
    })
}

fn device_io_report(values: &[DeviceIoSnapshot]) -> serde_json::Value {
    let service: Vec<_> = values.iter().map(total_service_micros).collect();
    let wait: Vec<_> = values.iter().map(total_wait_micros).collect();
    json!({
        "service":micro_distribution(&service),
        "wait":micro_distribution(&wait),
        "samples":values.iter().map(io_observation).collect::<Vec<_>>(),
    })
}

fn io_observation(snapshot: &DeviceIoSnapshot) -> IoSampleObservation {
    IoSampleObservation {
        peak_inflight_operations: snapshot.peak_inflight_operations,
        peak_inflight_bytes: snapshot.peak_inflight_bytes,
        peak_capacity_reserved_bytes: snapshot.capacity.peak_reserved_bytes,
        classes: snapshot
            .classes
            .iter()
            .filter(|(_, class)| class.admitted_total > 0)
            .map(|(name, class)| {
                (
                    *name,
                    IoTiming {
                        wait_micros: class.wait_micros_total,
                        service_micros: class.service_micros_total,
                    },
                )
            })
            .collect(),
    }
}

fn enabled_correlation(
    wall_ns: &[u64],
    metrics: &[PagedFullTextBuildMetricsSnapshot],
    io: &[DeviceIoSnapshot],
) -> Vec<serde_json::Value> {
    assert_eq!(wall_ns.len(), metrics.len());
    assert_eq!(wall_ns.len(), io.len());
    wall_ns
        .iter()
        .zip(metrics)
        .zip(io)
        .enumerate()
        .map(|(ordinal, ((wall_ns, metrics), io))| {
            let wall_micros = wall_ns.div_ceil(1_000);
            let provider_micros = metrics.total.elapsed_micros_total;
            let service_micros = total_service_micros(io);
            json!({
                "ordinal":ordinal,
                "wall_micros":wall_micros,
                "provider_total_micros":provider_micros,
                "final_emit_verify_retire_micros":metrics.final_emit_verify_retire.elapsed_micros_total,
                "device_wait_micros":total_wait_micros(io),
                "device_service_micros":service_micros,
                "outside_provider_micros":wall_micros.saturating_sub(provider_micros),
                "wall_minus_device_service_micros":wall_micros.saturating_sub(service_micros),
            })
        })
        .collect()
}

fn micro_distribution(values: &[u64]) -> serde_json::Value {
    json!({
        "samples_micros":values,
        "p50_micros":percentile(values, 50),
        "p95_micros":percentile(values, 95),
        "p99_micros":percentile(values, 99),
    })
}

fn total_service_micros(snapshot: &DeviceIoSnapshot) -> u64 {
    snapshot
        .classes
        .values()
        .map(|class| class.service_micros_total)
        .sum()
}

fn total_wait_micros(snapshot: &DeviceIoSnapshot) -> u64 {
    snapshot
        .classes
        .values()
        .map(|class| class.wait_micros_total)
        .sum()
}

fn io_identity(snapshot: &IoClassSnapshot) -> IoIdentity {
    IoIdentity {
        admitted_total: snapshot.admitted_total,
        data_admitted_total: snapshot.data_admitted_total,
        metadata_admitted_total: snapshot.metadata_admitted_total,
        completed_total: snapshot.completed_total,
        failed_total: snapshot.failed_total,
        cancelled_total: snapshot.cancelled_total,
        timed_out_total: snapshot.timed_out_total,
        queue_rejected_total: snapshot.queue_rejected_total,
        oversized_rejected_total: snapshot.oversized_rejected_total,
        admitted_bytes_total: snapshot.admitted_bytes_total,
        completed_bytes_total: snapshot.completed_bytes_total,
    }
}

fn positive_env(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .map(|value| {
            value
                .parse::<usize>()
                .expect("benchmark value must be usize")
        })
        .unwrap_or(default)
        .max(1)
}

fn assert_persistent(root: &Path) {
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
}

#[test]
fn schedstat_is_strict_and_current_thread_cpu_is_monotonic() {
    assert_eq!(
        parse_schedstat("11 22 3\n").unwrap(),
        SchedstatSnapshot {
            execution_ns: 11,
            run_delay_ns: 22,
            timeslices: 3,
        }
    );
    for invalid in ["", "1", "1 2", "1 2 3 4", "x 2 3"] {
        assert!(parse_schedstat(invalid).is_err());
    }
    let before = current_thread_schedstat();
    let mut value = 0_u64;
    for ordinal in 0..5_000_000_u64 {
        value = std::hint::black_box(value.wrapping_add(ordinal.rotate_left(7)));
    }
    std::hint::black_box(value);
    let delta = schedstat_delta(before, current_thread_schedstat());
    assert!(delta.execution_ns > 0);
}
