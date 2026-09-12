use std::hint::black_box;
use std::path::PathBuf;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use cogniviumdb::api::{Action, ApiKeys, AuthorizationProvider, RequestSecurityContext};
use serde::Serialize;

#[derive(Debug, Parser)]
#[command(name = "cognivium-authorization-bench")]
struct Args {
    #[arg(long)]
    output: PathBuf,
    #[arg(long, default_value_t = 30)]
    samples: usize,
    #[arg(long, default_value_t = 500)]
    iterations: usize,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Report {
    schema_version: u32,
    generated_at_unix_ms: u128,
    architecture: &'static str,
    operating_system: &'static str,
    samples_per_case: usize,
    iterations_per_sample: usize,
    timing_unit: &'static str,
    timing_semantics: &'static str,
    cases: Vec<Case>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Case {
    entries: usize,
    position: &'static str,
    expected_authorized: bool,
    raw_mean_ns_per_operation: Vec<f64>,
    mean_ns: f64,
    p50_ns: f64,
    p95_ns: f64,
    p99_ns: f64,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    if args.samples < 2 || args.iterations == 0 {
        return Err("samples must be at least 2 and iterations must be non-zero".into());
    }
    let context = RequestSecurityContext {
        action: Action::QueryExecute,
        purpose: Some("rag".into()),
        workspace: Some("prod".into()),
        resource_domain: Action::QueryExecute.resource_domain(),
    };
    let mut cases = Vec::new();
    for entries in [1_usize, 64, 1_024] {
        let specification = specification(entries);
        let keys = ApiKeys::parse(&specification)?;
        drop(specification);
        for (position, credential, expected_authorized) in credentials(entries) {
            let mut raw = Vec::with_capacity(args.samples);
            for _ in 0..args.samples {
                let started = Instant::now();
                for _ in 0..args.iterations {
                    let result = keys.authorize(
                        black_box(credential.as_bytes()),
                        black_box(&context),
                        black_box(1_800_000_000_000),
                    );
                    if expected_authorized {
                        black_box(result.map_err(|denial| {
                            std::io::Error::other(format!(
                                "expected authorization, received {:?}",
                                denial.reason
                            ))
                        })?);
                    } else if result.is_ok() {
                        return Err("miss credential unexpectedly authorized".into());
                    }
                }
                raw.push(started.elapsed().as_nanos() as f64 / args.iterations as f64);
            }
            let mut sorted = raw.clone();
            sorted.sort_by(f64::total_cmp);
            cases.push(Case {
                entries,
                position,
                expected_authorized,
                mean_ns: raw.iter().sum::<f64>() / raw.len() as f64,
                p50_ns: percentile(&sorted, 0.50),
                p95_ns: percentile(&sorted, 0.95),
                p99_ns: percentile(&sorted, 0.99),
                raw_mean_ns_per_operation: raw,
            });
        }
    }
    let report = Report {
        schema_version: 1,
        generated_at_unix_ms: SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
        architecture: std::env::consts::ARCH,
        operating_system: std::env::consts::OS,
        samples_per_case: args.samples,
        iterations_per_sample: args.iterations,
        timing_unit: "nanoseconds",
        timing_semantics: "each raw value is one batch mean; CPU-only, not an HDD result",
        cases,
    };
    if let Some(parent) = args.output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(&args.output, serde_json::to_vec_pretty(&report)?)?;
    println!("authorization benchmark: {}", args.output.display());
    Ok(())
}

fn specification(entries: usize) -> String {
    (0..entries)
        .map(|index| {
            format!(
                "token-{index:04}=tenant-a|subject=subject-{index:04}|roles=reader|allow=query.execute|purposes=rag|workspaces=prod|resources=query|policy_generation=9"
            )
        })
        .collect::<Vec<_>>()
        .join(",")
}

fn credentials(entries: usize) -> [(&'static str, String, bool); 4] {
    [
        ("first", "token-0000".into(), true),
        ("middle", format!("token-{:04}", entries / 2), true),
        ("last", format!("token-{:04}", entries - 1), true),
        ("miss", "token-miss".into(), false),
    ]
}

fn percentile(sorted: &[f64], quantile: f64) -> f64 {
    let index = ((sorted.len() - 1) as f64 * quantile).ceil() as usize;
    sorted[index]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn benchmark_configuration_covers_first_middle_last_and_miss() {
        let keys = ApiKeys::parse(&specification(64)).unwrap();
        let context = RequestSecurityContext {
            action: Action::QueryExecute,
            purpose: Some("rag".into()),
            workspace: Some("prod".into()),
            resource_domain: "query",
        };
        for (_, credential, expected) in credentials(64) {
            assert_eq!(
                keys.authorize(credential.as_bytes(), &context, 1_800_000_000_000)
                    .is_ok(),
                expected
            );
        }
    }
}
