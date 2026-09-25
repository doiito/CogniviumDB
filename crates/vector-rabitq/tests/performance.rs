use std::cmp::Ordering;
use std::env;
use std::fs;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use cognivium_common::{Deadline, ResourceBudget};
use cognivium_index_api::quantization::{VectorQuantizationSpec, VectorQuantizer};
use cognivium_index_api::{VectorMetric, VectorMetricSpec, exact_vector_distance};
use cognivium_vector_rabitq::{PortableRaBitQ1, PortableRaBitQ4, PortableRaBitQ7};
use serde::Serialize;

#[derive(Debug, Serialize)]
struct Report {
    schema: &'static str,
    architecture: &'static str,
    profile: &'static str,
    documents: usize,
    dimension: usize,
    rounds: usize,
    raw_fp32_payload_bytes: u64,
    exact_scan: Timing,
    cases: Vec<Case>,
    limitations: Vec<&'static str>,
}

#[derive(Debug, Serialize)]
struct Case {
    quantizer: String,
    artifact_bytes: u64,
    artifact_to_raw_ratio: f64,
    resident_bytes: u64,
    build: Timing,
    full_scan: Timing,
    mean_recall_at_10: f64,
    mean_absolute_distance_error: f64,
    artifact_blake3: String,
}

#[derive(Debug, Serialize)]
struct Timing {
    p50_micros: f64,
    p95_micros: f64,
    p99_micros: f64,
}

#[test]
#[ignore = "opt-in production-profile Extended RaBitQ quality and CPU evidence"]
fn persistent_extended_rabitq_profile() {
    let report_path = PathBuf::from(
        env::var("COGNIVIUM_RABITQ_PERF_REPORT")
            .expect("COGNIVIUM_RABITQ_PERF_REPORT must name a persistent report path"),
    );
    assert!(
        !report_path.starts_with("/tmp"),
        "performance evidence must not be written to tmpfs"
    );
    let documents = env_usize("COGNIVIUM_RABITQ_PERF_DOCUMENTS", 512);
    let dimension = env_usize("COGNIVIUM_RABITQ_PERF_DIMENSION", 128);
    let rounds = env_usize("COGNIVIUM_RABITQ_PERF_ROUNDS", 30);
    assert!(documents >= 100 && dimension >= 64 && rounds >= 30);
    let vectors = corpus(documents, dimension);
    let queries = (0..8)
        .map(|index| vectors[(index * documents / 8).min(documents - 1)].clone())
        .collect::<Vec<_>>();
    let spec = VectorQuantizationSpec {
        dimension: dimension as u32,
        metric: VectorMetric::Cosine,
        build_seed: 0x5eed,
    };
    let exact_distances = queries
        .iter()
        .map(|query| {
            vectors
                .iter()
                .map(|vector| {
                    exact_vector_distance(
                        VectorMetricSpec::canonical(VectorMetric::Cosine),
                        query,
                        vector,
                    )
                    .unwrap() as f32
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let exact_scan = measure(rounds, || {
        let checksum = vectors
            .iter()
            .map(|vector| {
                exact_vector_distance(
                    VectorMetricSpec::canonical(VectorMetric::Cosine),
                    &queries[0],
                    vector,
                )
                .unwrap()
            })
            .sum::<f64>();
        std::hint::black_box(checksum);
    });

    let mut cases = Vec::new();
    for quantizer in [
        Box::new(PortableRaBitQ1::new()) as Box<dyn VectorQuantizer>,
        Box::new(PortableRaBitQ4::new()),
        Box::new(PortableRaBitQ7::new()),
    ] {
        let build = measure(rounds, || {
            std::hint::black_box(quantizer.build(spec, &vectors).unwrap());
        });
        let artifact = quantizer.build(spec, &vectors).unwrap();
        let set = quantizer.open(spec, &artifact).unwrap();
        let prepared = set
            .prepare_query(
                &queries[0],
                &mut ResourceBudget::new(documents, 0, Deadline::after(Duration::from_secs(60))),
            )
            .unwrap();
        let full_scan = measure(rounds, || {
            let mut budget =
                ResourceBudget::new(documents, 0, Deadline::after(Duration::from_secs(60)));
            let checksum = (0..documents)
                .map(|index| {
                    f64::from(
                        set.estimate(&prepared, index as u64, &mut budget)
                            .unwrap()
                            .estimate,
                    )
                })
                .sum::<f64>();
            std::hint::black_box(checksum);
        });
        let (recall, error) = quality(set.as_ref(), &queries, &exact_distances, documents);
        let raw = (documents as u64) * (dimension as u64) * 4;
        cases.push(Case {
            quantizer: quantizer.identity().provider_id.as_str().to_owned(),
            artifact_bytes: artifact.len() as u64,
            artifact_to_raw_ratio: artifact.len() as f64 / raw as f64,
            resident_bytes: set.resident_memory_bytes().unwrap(),
            build,
            full_scan,
            mean_recall_at_10: recall,
            mean_absolute_distance_error: error,
            artifact_blake3: blake3::hash(&artifact).to_hex().to_string(),
        });
    }
    let report = Report {
        schema: "cognivium.rabitq-extended.performance.v1",
        architecture: env::consts::ARCH,
        profile: "production",
        documents,
        dimension,
        rounds,
        raw_fp32_payload_bytes: (documents as u64) * (dimension as u64) * 4,
        exact_scan,
        cases,
        limitations: vec![
            "synthetic deterministic vectors are not a domain quality corpus",
            "in-memory CPU profile does not certify physical HDD or cold-cache behavior",
            "one native architecture does not close the x86-64 and ARM64 release gate",
            "portable scalar results do not claim SIMD acceleration",
        ],
    };
    let bytes = serde_json::to_vec_pretty(&report).unwrap();
    if let Some(parent) = report_path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(report_path, bytes).unwrap();
}

fn quality(
    set: &dyn cognivium_index_api::quantization::QuantizedVectorSet,
    queries: &[Vec<f32>],
    exact: &[Vec<f32>],
    documents: usize,
) -> (f64, f64) {
    let mut recall = 0.0_f64;
    let mut absolute_error = 0.0_f64;
    let mut estimates = 0_usize;
    for (query, exact) in queries.iter().zip(exact) {
        let prepared = set
            .prepare_query(
                query,
                &mut ResourceBudget::new(documents, 0, Deadline::after(Duration::from_secs(60))),
            )
            .unwrap();
        let mut budget =
            ResourceBudget::new(documents, 0, Deadline::after(Duration::from_secs(60)));
        let approximate = (0..documents)
            .map(|index| {
                let estimate = set
                    .estimate(&prepared, index as u64, &mut budget)
                    .unwrap()
                    .estimate;
                absolute_error += f64::from((estimate - exact[index]).abs());
                estimates += 1;
                (index, estimate)
            })
            .collect::<Vec<_>>();
        let exact_top = top_10(exact.iter().copied().enumerate());
        let approximate_top = top_10(approximate.into_iter());
        recall += exact_top
            .iter()
            .filter(|index| approximate_top.contains(index))
            .count() as f64
            / exact_top.len() as f64;
    }
    (
        recall / queries.len() as f64,
        absolute_error / estimates as f64,
    )
}

fn top_10(values: impl Iterator<Item = (usize, f32)>) -> Vec<usize> {
    let mut values = values.collect::<Vec<_>>();
    values.sort_by(|left, right| {
        left.1
            .partial_cmp(&right.1)
            .unwrap_or(Ordering::Equal)
            .then_with(|| left.0.cmp(&right.0))
    });
    values.into_iter().take(10).map(|value| value.0).collect()
}

fn measure(rounds: usize, mut operation: impl FnMut()) -> Timing {
    operation();
    let mut samples = Vec::with_capacity(rounds);
    for _ in 0..rounds {
        let start = Instant::now();
        operation();
        samples.push(start.elapsed().as_secs_f64() * 1_000_000.0);
    }
    samples.sort_by(f64::total_cmp);
    Timing {
        p50_micros: percentile(&samples, 0.50),
        p95_micros: percentile(&samples, 0.95),
        p99_micros: percentile(&samples, 0.99),
    }
}

fn percentile(samples: &[f64], quantile: f64) -> f64 {
    samples[((samples.len() - 1) as f64 * quantile).ceil() as usize]
}

fn corpus(documents: usize, dimension: usize) -> Vec<Vec<f32>> {
    (0..documents)
        .map(|document| {
            (0..dimension)
                .map(|coordinate| {
                    let value = ((document + 3) * (coordinate + 11)) as f32;
                    (value * 0.000_71).sin() + (value * 0.000_13).cos() * 0.25
                })
                .collect()
        })
        .collect()
}

fn env_usize(name: &str, default: usize) -> usize {
    env::var(name)
        .ok()
        .map(|value| value.parse().expect("performance size must be an integer"))
        .unwrap_or(default)
}
