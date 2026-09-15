#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use clap::Parser;
use cogniviumdb::model::{
    EvidenceInput, ObservationInput, ObservationQuarantineReapRequest, TypedValue,
};
use cogniviumdb::{Database, DatabaseConfig, ObservationQuarantineConfig};
use serde::Serialize;

#[derive(Debug, Parser)]
#[command(about = "Persistent-media observation quarantine TTL benchmark")]
struct Args {
    #[arg(long)]
    root: PathBuf,
    #[arg(long)]
    report: PathBuf,
    #[arg(long, default_value_t = 3_000)]
    observations: usize,
    #[arg(long, default_value_t = 100)]
    page_items: usize,
    #[arg(long, default_value_t = 30)]
    samples: usize,
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
struct ProcessIo {
    read_bytes: u64,
    write_bytes: u64,
}

#[derive(Debug, Serialize)]
struct Sample {
    ordinal: usize,
    elapsed_micros: u64,
    scanned: usize,
    reaped: usize,
    concurrent_skips: usize,
    authority_validation_bytes: usize,
    source_calls: u64,
    source_requested_bytes: u64,
    source_completed_bytes: u64,
    backend_calls: Option<u64>,
    backend_bytes: Option<u64>,
}

#[derive(Debug, Serialize)]
struct Percentiles {
    p50_micros: u64,
    p95_micros: u64,
    p99_micros: u64,
}

#[derive(Debug, Serialize)]
struct Report {
    format_version: u32,
    source_revision: String,
    architecture: String,
    evidence_class: &'static str,
    root: PathBuf,
    filesystem: String,
    mount: String,
    block_devices: String,
    observations: usize,
    page_items: usize,
    requested_samples: usize,
    ingest_elapsed_millis: u64,
    process_io_before: ProcessIo,
    process_io_after: ProcessIo,
    process_read_bytes_delta: u64,
    process_write_bytes_delta: u64,
    latency: Percentiles,
    samples: Vec<Sample>,
    limitations: Vec<&'static str>,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    validate(&args)?;
    let root = args.root.canonicalize()?;
    let filesystem = command_output("findmnt", &["-n", "-o", "FSTYPE", "-T"], &root)?;
    if matches!(filesystem.trim(), "tmpfs" | "ramfs") {
        return Err("benchmark root must not be tmpfs or ramfs".into());
    }
    let mount = command_output("findmnt", &["-J", "-T"], &root)?;
    let block_devices = command_output_without_path(
        "lsblk",
        &["-J", "-b", "-o", "NAME,TYPE,SIZE,ROTA,MODEL,MOUNTPOINTS"],
    )?;
    let work = root.join(format!(
        ".cognivium-observation-ttl-bench-{}",
        std::process::id()
    ));
    if work.exists() {
        return Err("benchmark work directory already exists".into());
    }
    std::fs::create_dir(&work)?;
    let result = run(&args, &root, &work, filesystem, mount, block_devices);
    let cleanup = std::fs::remove_dir_all(&work);
    if let Err(error) = cleanup {
        eprintln!("warning: failed to remove benchmark work directory: {error}");
    }
    result
}

fn run(
    args: &Args,
    root: &Path,
    work: &Path,
    filesystem: String,
    mount: String,
    block_devices: String,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut config = DatabaseConfig::new(work);
    config.observation_quarantine = ObservationQuarantineConfig {
        review_ttl: Some(Duration::from_secs(1)),
        rejected_ttl: Some(Duration::from_secs(1)),
    };
    let before = process_io()?;
    let database = Database::open(config)?;
    let ingest_started = Instant::now();
    for ordinal in 0..args.observations {
        database.ingest(
            "benchmark",
            &format!("observation-{ordinal:012}"),
            observation(ordinal),
        )?;
    }
    let ingest_elapsed_millis = millis(ingest_started.elapsed());
    std::thread::sleep(Duration::from_millis(1_100));
    let cutoff = cogniviumdb::engine::now_millis();
    let mut after = None;
    let mut samples = Vec::with_capacity(args.samples);
    for ordinal in 0..args.samples {
        let started = Instant::now();
        let response = database.reap_expired_observations(
            "benchmark",
            &ObservationQuarantineReapRequest {
                cutoff: Some(cutoff),
                after,
                max_items: args.page_items,
                max_schedule_materialized_bytes: 8 * 1024 * 1024,
                max_authority_validation_bytes: 32 * 1024 * 1024,
                deadline_ms: 60_000,
            },
        )?;
        samples.push(Sample {
            ordinal,
            elapsed_micros: micros(started.elapsed()),
            scanned: response.scanned,
            reaped: response.reaped,
            concurrent_skips: response.concurrent_skips,
            authority_validation_bytes: response.authority_validation_bytes,
            source_calls: response.read.operation.source_calls,
            source_requested_bytes: response.read.operation.source_requested_bytes,
            source_completed_bytes: response.read.operation.source_completed_bytes,
            backend_calls: response
                .read
                .operation
                .backend
                .map(|receipt| receipt.backend_calls),
            backend_bytes: response.read.operation.backend.map(|receipt| receipt.bytes),
        });
        after = response.next_after;
        if after.is_none() {
            break;
        }
    }
    database.verify()?;
    let after_io = process_io()?;
    let latency = percentiles(samples.iter().map(|sample| sample.elapsed_micros).collect());
    let report = Report {
        format_version: 1,
        source_revision: command_output_without_path("git", &["rev-parse", "HEAD"])?
            .trim()
            .into(),
        architecture: std::env::consts::ARCH.into(),
        evidence_class: "persistent-filesystem-warm-mixed-write; not physical-HDD proof",
        root: root.into(),
        filesystem: filesystem.trim().into(),
        mount,
        block_devices,
        observations: args.observations,
        page_items: args.page_items,
        requested_samples: args.samples,
        ingest_elapsed_millis,
        process_io_before: before,
        process_io_after: after_io,
        process_read_bytes_delta: after_io.read_bytes.saturating_sub(before.read_bytes),
        process_write_bytes_delta: after_io.write_bytes.saturating_sub(before.write_bytes),
        latency,
        samples,
        limitations: vec![
            "The filesystem may use page cache; this run does not force cold reads.",
            "Block topology is recorded, but leaf-device deltas require an exclusive host run.",
            "Each sample includes durable expiration commits, not selector-only CPU time.",
        ],
    };
    let encoded = serde_json::to_vec_pretty(&report)?;
    std::fs::write(&args.report, encoded)?;
    println!("{}", serde_json::to_string(&report.latency)?);
    Ok(())
}

fn validate(args: &Args) -> Result<(), Box<dyn std::error::Error>> {
    if args.root.starts_with("/tmp")
        || args.root.starts_with("/dev/shm")
        || !(1..=1_000_000).contains(&args.observations)
        || !(1..=1_000).contains(&args.page_items)
        || !(30..=10_000).contains(&args.samples)
        || args.observations < args.page_items.saturating_mul(args.samples)
        || args.report.starts_with("/tmp")
        || args.report.starts_with("/dev/shm")
    {
        return Err("benchmark paths or dimensions violate persistent-test gates".into());
    }
    Ok(())
}

fn observation(ordinal: usize) -> ObservationInput {
    ObservationInput {
        subject: format!("entity:{ordinal}"),
        predicate: "candidate_state".into(),
        object: TypedValue::Integer(i64::try_from(ordinal).unwrap_or(i64::MAX)),
        valid_from: 0,
        valid_to: None,
        confidence: 0.7,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: format!("urn:benchmark:{ordinal}"),
            content_hash: format!("sha256:{ordinal:064x}"),
            locator: format!("row:{ordinal}"),
            trust: 0.9,
        },
        text: "persistent observation quarantine benchmark".into(),
        embedding: Vec::new(),
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

fn percentiles(mut values: Vec<u64>) -> Percentiles {
    values.sort_unstable();
    Percentiles {
        p50_micros: percentile(&values, 50),
        p95_micros: percentile(&values, 95),
        p99_micros: percentile(&values, 99),
    }
}

fn percentile(values: &[u64], percentile: usize) -> u64 {
    let index = values
        .len()
        .saturating_mul(percentile)
        .saturating_add(99)
        .checked_div(100)
        .unwrap_or(0)
        .saturating_sub(1)
        .min(values.len().saturating_sub(1));
    values.get(index).copied().unwrap_or(0)
}

fn process_io() -> Result<ProcessIo, Box<dyn std::error::Error>> {
    let text = std::fs::read_to_string("/proc/self/io")?;
    let mut io = ProcessIo::default();
    for line in text.lines() {
        let mut fields = line.split_ascii_whitespace();
        match (fields.next(), fields.next()) {
            (Some("read_bytes:"), Some(value)) => io.read_bytes = value.parse()?,
            (Some("write_bytes:"), Some(value)) => io.write_bytes = value.parse()?,
            _ => {}
        }
    }
    Ok(io)
}

fn command_output(
    program: &str,
    arguments: &[&str],
    path: &Path,
) -> Result<String, Box<dyn std::error::Error>> {
    let mut command = Command::new(program);
    command.args(arguments).arg(path);
    output(command)
}

fn command_output_without_path(
    program: &str,
    arguments: &[&str],
) -> Result<String, Box<dyn std::error::Error>> {
    let mut command = Command::new(program);
    command.args(arguments);
    output(command)
}

fn output(mut command: Command) -> Result<String, Box<dyn std::error::Error>> {
    let output = command.output()?;
    if !output.status.success() {
        return Err(format!("diagnostic command failed: {:?}", command).into());
    }
    Ok(String::from_utf8(output.stdout)?)
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}
