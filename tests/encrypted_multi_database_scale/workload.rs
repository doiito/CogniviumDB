use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use reqwest::{Client, StatusCode};
use serde::Serialize;
use serde_json::Value;
use tokio::task::JoinSet;

use super::evidence::{Distribution, distribution, evidence_digest};
use super::fixture::{CaseFixture, DatabaseEndpoint, KmsSnapshot};
use super::plan::RuntimePlan;
use super::resources::{ResourceMonitor, ResourceSummary};

const AGENT_ID: &str = "multi-scale-agent";
const PROTOCOL_VERSION: &str = "1";

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunOutcome {
    pub passed: bool,
    pub counts: Vec<CountOutcome>,
    pub total_cases: usize,
    pub total_mutations: u64,
    pub total_reads: u64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CountOutcome {
    pub databases: usize,
    pub cases: Vec<CaseOutcome>,
    pub fresh_startup: Distribution,
    pub restart_startup: Distribution,
    pub mutation_latency: Distribution,
    pub read_latency: Distribution,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CaseOutcome {
    pub case_id_digest: String,
    pub databases: usize,
    pub fresh_startup_micros: u64,
    pub restart_startup_micros: u64,
    pub mutations: Vec<LatencySample>,
    pub reads: Vec<LatencySample>,
    pub shared_device: SharedDeviceEvidence,
    pub fresh_resources: ResourceSummary,
    pub restart_resources: ResourceSummary,
    pub final_databases: Vec<DatabaseEvidence>,
    pub kms: KmsSnapshot,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LatencySample {
    pub database_ordinal: usize,
    pub operation: &'static str,
    pub sequence: usize,
    pub micros: u64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SharedDeviceEvidence {
    pub observer_database_ordinal: usize,
    pub commit_completed_before: u64,
    pub commit_completed_after: u64,
    pub commit_admitted_before: u64,
    pub commit_admitted_after: u64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseEvidence {
    pub ordinal: usize,
    pub marker_digest: String,
    pub wal_head: u64,
    pub storage_head: u64,
    pub state_head: u64,
    pub retained_memory_limit: u64,
    pub commit_admitted_total: u64,
    pub commit_completed_total: u64,
}

#[derive(Debug)]
struct MetricsSnapshot {
    raw: Value,
    wal_head: u64,
    storage_head: u64,
    state_head: u64,
    retained_memory_limit: u64,
    commit_admitted_total: u64,
    commit_completed_total: u64,
}

pub async fn run(runtime: &RuntimePlan) -> Result<RunOutcome, String> {
    let request_deadline = Duration::from_secs(runtime.plan.request_deadline_seconds);
    let client = Client::builder()
        .no_proxy()
        .connect_timeout(Duration::from_secs(2))
        .timeout(request_deadline)
        .pool_max_idle_per_host(2)
        .build()
        .map_err(|error| format!("build scale HTTP client: {error}"))?;
    let mut counts = Vec::with_capacity(runtime.plan.cases.len());
    let mut total_cases = 0_usize;
    let mut total_mutations = 0_u64;
    let mut total_reads = 0_u64;
    for shape in &runtime.plan.cases {
        let mut cases = Vec::with_capacity(shape.cases);
        for case_index in 0..shape.cases {
            let case_root = runtime
                .root
                .join("runtime")
                .join(format!("n{:02}-case-{case_index:02}", shape.databases));
            let outcome =
                run_case(runtime, &client, &case_root, shape.databases, case_index).await?;
            total_cases = total_cases
                .checked_add(1)
                .ok_or_else(|| "case count overflows".to_owned())?;
            total_mutations = total_mutations
                .checked_add(
                    u64::try_from(outcome.mutations.len())
                        .map_err(|_| "mutation count overflows")?,
                )
                .ok_or_else(|| "total mutation count overflows".to_owned())?;
            total_reads = total_reads
                .checked_add(
                    u64::try_from(outcome.reads.len()).map_err(|_| "read count overflows")?,
                )
                .ok_or_else(|| "total read count overflows".to_owned())?;
            cases.push(outcome);
        }
        let fresh = cases
            .iter()
            .map(|case| case.fresh_startup_micros)
            .collect::<Vec<_>>();
        let restart = cases
            .iter()
            .map(|case| case.restart_startup_micros)
            .collect::<Vec<_>>();
        let mutations = cases
            .iter()
            .flat_map(|case| case.mutations.iter().map(|sample| sample.micros))
            .collect::<Vec<_>>();
        let reads = cases
            .iter()
            .flat_map(|case| case.reads.iter().map(|sample| sample.micros))
            .collect::<Vec<_>>();
        let mutation_latency = distribution(&mutations)?;
        let read_latency = distribution(&reads)?;
        let p99_limit = runtime.plan.request_p99_limit_millis.saturating_mul(1_000);
        if mutation_latency.p99_micros > p99_limit || read_latency.p99_micros > p99_limit {
            return Err("multi-database request P99 exceeded the frozen limit".into());
        }
        counts.push(CountOutcome {
            databases: shape.databases,
            fresh_startup: distribution(&fresh)?,
            restart_startup: distribution(&restart)?,
            mutation_latency,
            read_latency,
            cases,
        });
    }
    Ok(RunOutcome {
        passed: true,
        counts,
        total_cases,
        total_mutations,
        total_reads,
    })
}

async fn run_case(
    runtime: &RuntimePlan,
    client: &Client,
    case_root: &std::path::Path,
    databases: usize,
    case_index: usize,
) -> Result<CaseOutcome, String> {
    let fixture = CaseFixture::create(case_root, databases)?;
    let startup_deadline = Duration::from_secs(runtime.plan.startup_deadline_seconds);
    let shutdown_deadline = Duration::from_secs(runtime.plan.shutdown_deadline_seconds);
    let sample_interval = Duration::from_millis(runtime.plan.sample_interval_millis);
    let case_id_digest = evidence_digest(
        "case-id",
        format!("{}\0{databases}\0{case_index}", runtime.source_tree).as_bytes(),
    );

    let fresh_started = Instant::now();
    let mut daemon = fixture.start_daemon(runtime, "fresh")?;
    let fresh_monitor = ResourceMonitor::start(daemon.pid()?, sample_interval)?;
    wait_ready(client, &mut daemon, &fixture.databases, startup_deadline).await?;
    let fresh_startup_micros = duration_micros(fresh_started.elapsed())?;
    verify_cross_database_authorization(client, &fixture.databases).await?;

    let prefix = runtime
        .plan
        .mutations_per_database
        .checked_sub(1)
        .ok_or_else(|| "mutation plan must contain a shared-device probe".to_owned())?;
    let mut mutations =
        concurrent_mutations(client, &fixture.databases, 0, prefix, "mutation").await?;
    let observer = fixture
        .databases
        .get(1)
        .ok_or_else(|| "shared-device probe requires two databases".to_owned())?;
    let before = fetch_metrics(client, observer).await?;
    let probe = write_memory(
        client,
        fixture
            .databases
            .first()
            .ok_or_else(|| "case has no databases".to_owned())?,
        prefix,
        "mutation",
    )
    .await?;
    mutations.push(probe);
    let after = fetch_metrics(client, observer).await?;
    if after.commit_completed_total <= before.commit_completed_total
        || after.commit_admitted_total <= before.commit_admitted_total
    {
        return Err(
            "a mutation on one listener was not visible in another listener's shared device counters"
                .into(),
        );
    }
    let shared_device = SharedDeviceEvidence {
        observer_database_ordinal: observer.ordinal,
        commit_completed_before: before.commit_completed_total,
        commit_completed_after: after.commit_completed_total,
        commit_admitted_before: before.commit_admitted_total,
        commit_admitted_after: after.commit_admitted_total,
    };
    mutations.extend(
        concurrent_mutations(
            client,
            fixture
                .databases
                .get(1..)
                .ok_or_else(|| "database suffix is missing".to_owned())?,
            prefix,
            1,
            "mutation",
        )
        .await?,
    );
    mutations.sort_by_key(|sample| (sample.database_ordinal, sample.sequence));

    let expected_head = u64::try_from(runtime.plan.mutations_per_database)
        .map_err(|_| "expected commit head overflows")?;
    let before_crash = collect_metrics(
        client,
        &fixture.databases,
        expected_head,
        runtime.plan.per_database_retained_memory_bytes,
    )
    .await?;
    validate_shared_commit_snapshot(&before_crash)?;
    let mut reads = concurrent_reads(
        client,
        &fixture.databases,
        runtime.plan.reads_per_database,
        runtime.plan.mutations_per_database,
        "read",
    )
    .await?;
    let fresh_resources = fresh_monitor.finish_before_stop(&runtime.plan.resources, databases)?;
    daemon.force_stop(shutdown_deadline)?;

    let restart_started = Instant::now();
    let mut recovered = fixture.start_daemon(runtime, "restart")?;
    let restart_monitor = ResourceMonitor::start(recovered.pid()?, sample_interval)?;
    wait_ready(client, &mut recovered, &fixture.databases, startup_deadline).await?;
    let restart_startup_micros = duration_micros(restart_started.elapsed())?;
    let recovered_metrics = collect_metrics(
        client,
        &fixture.databases,
        expected_head,
        runtime.plan.per_database_retained_memory_bytes,
    )
    .await?;
    validate_shared_commit_snapshot(&recovered_metrics)?;
    reads.extend(
        concurrent_reads(
            client,
            &fixture.databases,
            1,
            runtime.plan.mutations_per_database,
            "recovery_read",
        )
        .await?,
    );
    let post_recovery = concurrent_mutations(
        client,
        &fixture.databases,
        runtime.plan.mutations_per_database,
        1,
        "post_recovery_mutation",
    )
    .await?;
    mutations.extend(post_recovery);
    mutations.sort_by_key(|sample| (sample.database_ordinal, sample.sequence));
    reads.sort_by_key(|sample| (sample.database_ordinal, sample.operation, sample.sequence));
    let final_head = expected_head
        .checked_add(1)
        .ok_or_else(|| "final commit head overflows".to_owned())?;
    let final_metrics = collect_metrics(
        client,
        &fixture.databases,
        final_head,
        runtime.plan.per_database_retained_memory_bytes,
    )
    .await?;
    validate_shared_commit_snapshot(&final_metrics)?;
    let final_databases = final_metrics
        .into_iter()
        .zip(&fixture.databases)
        .map(|(metrics, database)| DatabaseEvidence {
            ordinal: database.ordinal,
            marker_digest: evidence_digest("database-marker", database.marker.as_bytes()),
            wal_head: metrics.wal_head,
            storage_head: metrics.storage_head,
            state_head: metrics.state_head,
            retained_memory_limit: metrics.retained_memory_limit,
            commit_admitted_total: metrics.commit_admitted_total,
            commit_completed_total: metrics.commit_completed_total,
        })
        .collect();
    let restart_resources =
        restart_monitor.finish_before_stop(&runtime.plan.resources, databases)?;
    recovered.graceful_stop(shutdown_deadline)?;
    let kms = fixture.kms_snapshot()?;
    if kms.generated < u64::try_from(databases).map_err(|_| "database count overflows")?
        || kms.decrypted < u64::try_from(databases).map_err(|_| "database count overflows")?
        || kms.contexts.len() < databases
    {
        return Err("KMS activity did not cover every database and recovery".into());
    }
    fixture.assert_logs_redacted()?;
    Ok(CaseOutcome {
        case_id_digest,
        databases,
        fresh_startup_micros,
        restart_startup_micros,
        mutations,
        reads,
        shared_device,
        fresh_resources,
        restart_resources,
        final_databases,
        kms,
    })
}

async fn wait_ready(
    client: &Client,
    daemon: &mut super::fixture::Daemon,
    databases: &[DatabaseEndpoint],
    deadline: Duration,
) -> Result<(), String> {
    let end = Instant::now() + deadline;
    loop {
        daemon.check_running()?;
        let mut all_ready = true;
        for database in databases {
            let url = format!("http://{}/health/ready", database.address);
            match client
                .get(url)
                .header("x-cognivium-protocol-version", PROTOCOL_VERSION)
                .send()
                .await
            {
                Ok(response) if response.status().is_success() => {}
                _ => {
                    all_ready = false;
                    break;
                }
            }
        }
        if all_ready {
            return Ok(());
        }
        if Instant::now() >= end {
            return Err("not every multi-database listener became ready".into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn verify_cross_database_authorization(
    client: &Client,
    databases: &[DatabaseEndpoint],
) -> Result<(), String> {
    for (index, database) in databases.iter().enumerate() {
        let foreign = &databases[(index + 1) % databases.len()];
        let response = client
            .post(format!("http://{}/v1/memories", foreign.address))
            .bearer_auth(&database.token)
            .header("x-cognivium-protocol-version", PROTOCOL_VERSION)
            .header("idempotency-key", "cross-database-denial")
            .header("content-type", "application/json")
            .body("{")
            .send()
            .await
            .map_err(|error| format!("send cross-database authorization probe: {error}"))?;
        if response.status() != StatusCode::UNAUTHORIZED
            && response.status() != StatusCode::FORBIDDEN
        {
            return Err("foreign database credential was not rejected before body parsing".into());
        }
    }
    Ok(())
}

async fn concurrent_mutations(
    client: &Client,
    databases: &[DatabaseEndpoint],
    start: usize,
    count: usize,
    operation: &'static str,
) -> Result<Vec<LatencySample>, String> {
    let end = start
        .checked_add(count)
        .ok_or_else(|| "mutation range overflows".to_owned())?;
    let mut tasks = JoinSet::new();
    for database in databases {
        let database = database.clone();
        let client = client.clone();
        tasks.spawn(async move {
            let mut samples = Vec::with_capacity(count);
            for sequence in start..end {
                samples.push(write_memory(&client, &database, sequence, operation).await?);
            }
            Ok::<_, String>(samples)
        });
    }
    let mut samples = Vec::with_capacity(databases.len().saturating_mul(count));
    while let Some(result) = tasks.join_next().await {
        samples.extend(result.map_err(|error| format!("mutation worker failed: {error}"))??);
    }
    Ok(samples)
}

async fn write_memory(
    client: &Client,
    database: &DatabaseEndpoint,
    sequence: usize,
    operation: &'static str,
) -> Result<LatencySample, String> {
    let id = memory_id(sequence);
    let started = Instant::now();
    let response = client
        .post(format!("http://{}/v1/memories", database.address))
        .bearer_auth(&database.token)
        .header("x-cognivium-protocol-version", PROTOCOL_VERSION)
        .header("idempotency-key", format!("multi-scale-{sequence:03}"))
        .json(&serde_json::json!({
            "id": id,
            "kind": "episodic",
            "agent_id": AGENT_ID,
            "content": {
                "marker": database.marker,
                "database_ordinal": database.ordinal,
                "sequence": sequence
            },
            "text": format!("{} sequence {sequence}", database.marker),
            "source_digest": format!("sha256:multi-scale-{sequence:03}")
        }))
        .send()
        .await
        .map_err(|error| format!("send database mutation: {error}"))?;
    let status = response.status();
    if status != StatusCode::CREATED {
        return Err(format!("database mutation returned status {status}"));
    }
    let body: Value = response
        .json()
        .await
        .map_err(|error| format!("decode database mutation response: {error}"))?;
    let expected_commit = u64::try_from(sequence)
        .map_err(|_| "mutation sequence overflows")?
        .checked_add(1)
        .ok_or_else(|| "mutation commit overflows".to_owned())?;
    if body.get("version").and_then(Value::as_u64) != Some(1)
        || body.get("commit_seq").and_then(Value::as_u64) != Some(expected_commit)
        || body.get("idempotent_replay").and_then(Value::as_bool) != Some(false)
    {
        return Err("database mutation response violated version/head semantics".into());
    }
    Ok(LatencySample {
        database_ordinal: database.ordinal,
        operation,
        sequence,
        micros: duration_micros(started.elapsed())?,
    })
}

async fn concurrent_reads(
    client: &Client,
    databases: &[DatabaseEndpoint],
    count: usize,
    expected_records: usize,
    operation: &'static str,
) -> Result<Vec<LatencySample>, String> {
    let mut tasks = JoinSet::new();
    for database in databases {
        let database = database.clone();
        let client = client.clone();
        tasks.spawn(async move {
            let mut samples = Vec::with_capacity(count);
            for sequence in 0..count {
                let started = Instant::now();
                let response = client
                    .get(format!(
                        "http://{}/v1/memories?agent_id={AGENT_ID}",
                        database.address
                    ))
                    .bearer_auth(&database.token)
                    .header("x-cognivium-protocol-version", PROTOCOL_VERSION)
                    .send()
                    .await
                    .map_err(|error| format!("send database read: {error}"))?;
                let status = response.status();
                if status != StatusCode::OK {
                    return Err(format!("database read returned status {status}"));
                }
                let records: Value = response
                    .json()
                    .await
                    .map_err(|error| format!("decode database read response: {error}"))?;
                verify_records(&records, &database, expected_records)?;
                samples.push(LatencySample {
                    database_ordinal: database.ordinal,
                    operation,
                    sequence,
                    micros: duration_micros(started.elapsed())?,
                });
            }
            Ok::<_, String>(samples)
        });
    }
    let mut samples = Vec::with_capacity(databases.len().saturating_mul(count));
    while let Some(result) = tasks.join_next().await {
        samples.extend(result.map_err(|error| format!("read worker failed: {error}"))??);
    }
    Ok(samples)
}

fn verify_records(
    value: &Value,
    database: &DatabaseEndpoint,
    expected_records: usize,
) -> Result<(), String> {
    let records = value
        .as_array()
        .ok_or_else(|| "memory list response is not an array".to_owned())?;
    if records.len() != expected_records {
        return Err("memory list response has an unexpected record count".into());
    }
    let mut by_id = BTreeMap::new();
    for record in records {
        let id = record
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| "memory list record ID is missing".to_owned())?;
        if by_id.insert(id, record).is_some() {
            return Err("memory list response contains a duplicate ID".into());
        }
    }
    for sequence in 0..expected_records {
        let id = memory_id(sequence);
        let record = by_id
            .get(id.as_str())
            .ok_or_else(|| "memory list response is missing an expected ID".to_owned())?;
        if record.pointer("/content/marker").and_then(Value::as_str)
            != Some(database.marker.as_str())
            || record.get("version").and_then(Value::as_u64) != Some(1)
        {
            return Err("memory list response crossed a database marker or version".into());
        }
    }
    Ok(())
}

fn memory_id(sequence: usize) -> String {
    if sequence < 10_000 {
        format!("shared-memory-{sequence:04}")
    } else {
        format!("shared-memory-{sequence}")
    }
}

async fn collect_metrics(
    client: &Client,
    databases: &[DatabaseEndpoint],
    expected_head: u64,
    expected_retained_memory: u64,
) -> Result<Vec<MetricsSnapshot>, String> {
    let mut snapshots = Vec::with_capacity(databases.len());
    for database in databases {
        let metrics = fetch_metrics(client, database).await?;
        validate_metrics(&metrics, expected_head, expected_retained_memory)?;
        snapshots.push(metrics);
    }
    Ok(snapshots)
}

async fn fetch_metrics(
    client: &Client,
    database: &DatabaseEndpoint,
) -> Result<MetricsSnapshot, String> {
    let response = client
        .get(format!("http://{}/metrics", database.address))
        .bearer_auth(&database.token)
        .header("x-cognivium-protocol-version", PROTOCOL_VERSION)
        .send()
        .await
        .map_err(|error| format!("send database metrics request: {error}"))?;
    let status = response.status();
    if status != StatusCode::OK {
        return Err(format!("database metrics returned status {status}"));
    }
    let raw: Value = response
        .json()
        .await
        .map_err(|error| format!("decode database metrics response: {error}"))?;
    Ok(MetricsSnapshot {
        wal_head: unsigned(&raw, "/wal_head")?,
        storage_head: unsigned(&raw, "/storage_head")?,
        state_head: unsigned(&raw, "/state_head")?,
        retained_memory_limit: unsigned(&raw, "/retained_memory/limit")?,
        commit_admitted_total: unsigned(&raw, "/device_io/classes/commit_recovery/admitted_total")?,
        commit_completed_total: unsigned(
            &raw,
            "/device_io/classes/commit_recovery/completed_total",
        )?,
        raw,
    })
}

fn validate_metrics(
    metrics: &MetricsSnapshot,
    expected_head: u64,
    expected_retained_memory: u64,
) -> Result<(), String> {
    if metrics.raw.get("ready").and_then(Value::as_bool) != Some(true)
        || metrics.wal_head != expected_head
        || metrics.storage_head != expected_head
        || metrics.state_head != expected_head
        || metrics.retained_memory_limit != expected_retained_memory
    {
        return Err("database metrics violated ready/head/retained-memory invariants".into());
    }
    for path in [
        "/transaction_memory/used",
        "/query_result_memory/used",
        "/query_wire_memory/used",
        "/device_io/inflight_operations",
        "/device_io/inflight_bytes",
        "/device_io/capacity/reserved_bytes",
    ] {
        if unsigned(&metrics.raw, path)? != 0 {
            return Err("database metrics retained transient memory or device admission".into());
        }
    }
    let classes = metrics
        .raw
        .pointer("/device_io/classes")
        .and_then(Value::as_object)
        .ok_or_else(|| "device I/O classes are missing".to_owned())?;
    for class in classes.values() {
        for field in [
            "queued",
            "inflight_operations",
            "inflight_bytes",
            "failed_total",
            "cancelled_total",
            "timed_out_total",
            "queue_rejected_total",
            "oversized_rejected_total",
        ] {
            if class.get(field).and_then(Value::as_u64) != Some(0) {
                return Err("device I/O class has a nonzero terminal failure or live owner".into());
            }
        }
    }
    Ok(())
}

fn validate_shared_commit_snapshot(metrics: &[MetricsSnapshot]) -> Result<(), String> {
    let first = metrics
        .first()
        .ok_or_else(|| "shared device snapshot is empty".to_owned())?;
    for value in metrics.get(1..).unwrap_or_default() {
        if value.commit_admitted_total != first.commit_admitted_total
            || value.commit_completed_total != first.commit_completed_total
        {
            return Err("database listeners did not expose one shared commit I/O counter".into());
        }
        for path in [
            "/device_io/max_inflight_operations",
            "/device_io/max_inflight_bytes",
            "/device_io/max_request_bytes",
            "/device_io/max_queued_operations",
            "/device_io/deadline_slack_millis",
        ] {
            if value.raw.pointer(path) != first.raw.pointer(path) {
                return Err("database listeners exposed inconsistent shared device policy".into());
            }
        }
    }
    Ok(())
}

fn unsigned(value: &Value, pointer: &str) -> Result<u64, String> {
    value
        .pointer(pointer)
        .and_then(Value::as_u64)
        .ok_or_else(|| "metrics response is missing a required unsigned field".to_owned())
}

fn duration_micros(duration: Duration) -> Result<u64, String> {
    u64::try_from(duration.as_micros()).map_err(|_| "duration overflows microseconds".into())
}
