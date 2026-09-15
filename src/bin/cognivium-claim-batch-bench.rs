use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use cogniviumdb::model::{
    ClaimBatchTransitionItem, ClaimBatchTransitionRequest, ClaimStatus, EvidenceInput,
    ObservationInput, TypedValue,
};
use cogniviumdb::{Database, DatabaseConfig};
use serde::Serialize;

const MAX_SAMPLES: usize = 100;
const MAX_CLAIMS: usize = 64;

#[derive(Debug, Parser)]
struct Args {
    #[arg(long)]
    root: PathBuf,
    #[arg(long)]
    output: PathBuf,
    #[arg(long, default_value_t = 30)]
    samples: usize,
    #[arg(long, default_value_t = 16)]
    claims: usize,
}

#[derive(Debug, Clone, Copy)]
enum Strategy {
    Single,
    Batch,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Report {
    schema_version: u16,
    generated_at_unix_ms: u128,
    architecture: &'static str,
    operating_system: &'static str,
    root: PathBuf,
    samples: usize,
    claims_per_sample: usize,
    timing_semantics: &'static str,
    single_expected_commits: usize,
    batch_expected_commits: usize,
    pairs: Vec<Pair>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Pair {
    ordinal: usize,
    first_strategy: &'static str,
    single: Sample,
    batch: Sample,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Sample {
    wall_nanos: u128,
    process_cpu_ticks: u64,
    durable_commits: usize,
    database_growth_bytes: u64,
    wal_growth_bytes: u64,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    validate_args(&args)?;
    std::fs::create_dir(&args.root)?;
    let mut pairs = Vec::with_capacity(args.samples);
    for ordinal in 0..args.samples {
        let single_path = args.root.join(format!("sample-{ordinal:03}-single"));
        let batch_path = args.root.join(format!("sample-{ordinal:03}-batch"));
        let (single, batch, first_strategy) = if ordinal % 2 == 0 {
            (
                run_case(&single_path, args.claims, Strategy::Single)?,
                run_case(&batch_path, args.claims, Strategy::Batch)?,
                "single",
            )
        } else {
            let batch = run_case(&batch_path, args.claims, Strategy::Batch)?;
            let single = run_case(&single_path, args.claims, Strategy::Single)?;
            (single, batch, "batch")
        };
        std::fs::remove_dir_all(&single_path)?;
        std::fs::remove_dir_all(&batch_path)?;
        pairs.push(Pair {
            ordinal,
            first_strategy,
            single,
            batch,
        });
    }
    let report = Report {
        schema_version: 1,
        generated_at_unix_ms: SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
        architecture: std::env::consts::ARCH,
        operating_system: std::env::consts::OS,
        root: args.root.clone(),
        samples: args.samples,
        claims_per_sample: args.claims,
        timing_semantics: "paired alternating-order durable writes; ingestion excluded; process CPU is raw /proc/self/stat user+system ticks",
        single_expected_commits: args.claims,
        batch_expected_commits: 1,
        pairs,
    };
    if let Some(parent) = args.output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(&args.output, serde_json::to_vec_pretty(&report)?)?;
    std::fs::remove_dir(&args.root)?;
    println!("claim batch benchmark: {}", args.output.display());
    Ok(())
}

fn validate_args(args: &Args) -> Result<(), Box<dyn std::error::Error>> {
    if args.samples < 2 || args.samples > MAX_SAMPLES || args.claims < 2 || args.claims > MAX_CLAIMS
    {
        return Err(format!(
            "samples must be within 2..={MAX_SAMPLES}; claims must be within 2..={MAX_CLAIMS}"
        )
        .into());
    }
    if args.root.starts_with("/tmp") || args.output.starts_with("/tmp") {
        return Err("benchmark root and report must not use /tmp".into());
    }
    if args.root.exists() || args.output.exists() {
        return Err("benchmark root and output must not already exist".into());
    }
    if args.output.starts_with(&args.root) {
        return Err("benchmark report must be outside the disposable benchmark root".into());
    }
    if args.root.parent().is_none_or(|parent| !parent.is_dir()) {
        return Err("benchmark root parent must already exist".into());
    }
    Ok(())
}

fn run_case(
    path: &Path,
    claims: usize,
    strategy: Strategy,
) -> Result<Sample, Box<dyn std::error::Error>> {
    let db = Database::open(DatabaseConfig::new(path))?;
    let mut transitions = Vec::with_capacity(claims);
    for ordinal in 0..claims {
        let response = db.ingest(
            "benchmark",
            &format!("create-{ordinal}"),
            observation(ordinal),
        )?;
        transitions.push(ClaimBatchTransitionItem {
            claim_id: response.claim_ids[0].clone(),
            expected_system_from: response.commit_seq,
        });
    }
    let database_before = directory_bytes(path)?;
    let wal_before = directory_bytes(&path.join("wal"))?;
    let cpu_before = process_cpu_ticks()?;
    let started = Instant::now();
    match strategy {
        Strategy::Single => {
            for (ordinal, transition) in transitions.iter().enumerate() {
                db.transition_claim(
                    "benchmark",
                    &transition.claim_id,
                    &format!("reject-{ordinal}"),
                    &cogniviumdb::model::ClaimTransitionRequest {
                        expected_system_from: transition.expected_system_from,
                        new_status: ClaimStatus::Rejected,
                        superseded_by: None,
                        actor: "benchmark".into(),
                        reason: "causal single transition".into(),
                    },
                )?;
            }
        }
        Strategy::Batch => {
            db.transition_claims_batch(
                "benchmark",
                "reject-batch",
                &ClaimBatchTransitionRequest {
                    items: transitions,
                    new_status: ClaimStatus::Rejected,
                    actor: "benchmark".into(),
                    reason: "causal batch transition".into(),
                },
            )?;
        }
    }
    let wall_nanos = started.elapsed().as_nanos();
    let process_cpu_ticks = process_cpu_ticks()?.saturating_sub(cpu_before);
    let metrics = db.metrics()?;
    let durable_commits = match strategy {
        Strategy::Single => claims,
        Strategy::Batch => 1,
    };
    if metrics.commit_seq != u64::try_from(claims + durable_commits)?
        || !db
            .current_claims("benchmark", 0, None, claims + 1)?
            .is_empty()
    {
        return Err("benchmark result failed the final-state oracle".into());
    }
    Ok(Sample {
        wall_nanos,
        process_cpu_ticks,
        durable_commits,
        database_growth_bytes: directory_bytes(path)?.saturating_sub(database_before),
        wal_growth_bytes: directory_bytes(&path.join("wal"))?.saturating_sub(wal_before),
    })
}

fn observation(ordinal: usize) -> ObservationInput {
    ObservationInput {
        subject: format!("entity:{ordinal}"),
        predicate: "state".into(),
        object: TypedValue::String("online".into()),
        valid_from: 0,
        valid_to: None,
        confidence: 0.99,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: format!("urn:claim-batch-bench:{ordinal}"),
            content_hash: format!("sha256:claim-batch-bench-{ordinal}"),
            locator: "line:1".into(),
            trust: 0.99,
        },
        text: format!("claim batch benchmark {ordinal}"),
        embedding: vec![1.0, 0.0],
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

fn directory_bytes(path: &Path) -> std::io::Result<u64> {
    let mut bytes = 0_u64;
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        let metadata = entry.metadata()?;
        bytes = bytes.saturating_add(if metadata.is_dir() {
            directory_bytes(&entry.path())?
        } else {
            metadata.len()
        });
    }
    Ok(bytes)
}

fn process_cpu_ticks() -> Result<u64, Box<dyn std::error::Error>> {
    let stat = std::fs::read_to_string("/proc/self/stat")?;
    let fields = stat
        .get(stat.rfind(')').ok_or("process stat command is malformed")? + 1..)
        .ok_or("process stat suffix is missing")?
        .split_whitespace()
        .collect::<Vec<_>>();
    let user = fields
        .get(11)
        .ok_or("process user ticks are missing")?
        .parse::<u64>()?;
    let system = fields
        .get(12)
        .ok_or("process system ticks are missing")?
        .parse::<u64>()?;
    Ok(user.saturating_add(system))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn process_cpu_reader_and_argument_bounds_are_stable() {
        assert!(process_cpu_ticks().is_ok());
        let args = Args {
            root: "/tmp/forbidden-benchmark".into(),
            output: "/tmp/forbidden-report.json".into(),
            samples: 30,
            claims: 16,
        };
        assert!(validate_args(&args).is_err());
    }
}
