use std::cmp::Ordering;
use std::env;
use std::fs;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use cognivium_common::{Deadline, ResourceBudget};
use cognivium_index_api::quantization::{VectorQuantizationSpec, VectorQuantizer};
use cognivium_index_api::{VectorMetric, VectorMetricSpec, exact_vector_distance};
use cognivium_vector_quantized::{PortableBf16, PortableFp16, PortableSq8};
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
    artifact_blake3: String,
}

#[derive(Debug, Serialize)]
struct Timing {
    p50_micros: f64,
    p95_micros: f64,
    p99_micros: f64,
}

#[test]
#[ignore = "opt-in production-profile CPU and artifact-size evidence"]
fn persistent_scalar_quantizer_profile() {
    let report_path = PathBuf::from(
        env::var("COGNIVIUM_QUANTIZED_PERF_REPORT")
            .expect("COGNIVIUM_QUANTIZED_PERF_REPORT must name a persistent report path"),
    );
    assert!(
        !report_path.starts_with("/tmp"),
        "performance evidence must not be written to tmpfs"
    );
    let documents = env_usize("COGNIVIUM_QUANTIZED_PERF_DOCUMENTS", 4_096);
    let dimension = env_usize("COGNIVIUM_QUANTIZED_PERF_DIMENSION", 128);
    let rounds = env_usize("COGNIVIUM_QUANTIZED_PERF_ROUNDS", 30);
    assert!(documents >= 100 && dimension >= 64 && rounds >= 30);
    let vectors = corpus(documents, dimension);
    let queries = (0..8)
        .map(|index| vectors[(index * documents / 8).min(documents - 1)].clone())
        .collect::<Vec<_>>();
    let spec = VectorQuantizationSpec {
        dimension: dimension as u32,
        metric: VectorMetric::Cosine,
        curvature_bits: 1.0_f64.to_bits(),
        build_seed: 0x5eed,
    };

    let exact_scan = measure(rounds, || {
        let mut checksum = 0.0_f64;
        for vector in &vectors {
            checksum += exact_vector_distance(
                VectorMetricSpec::canonical(VectorMetric::Cosine),
                &queries[0],
                vector,
            )
            .unwrap();
        }
        std::hint::black_box(checksum);
    });

    let mut cases = Vec::new();
    for quantizer in [
        Box::new(PortableFp16::new()) as Box<dyn VectorQuantizer>,
        Box::new(PortableBf16::new()),
        Box::new(PortableSq8::new()),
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
            let mut checksum = 0.0_f64;
            for index in 0..documents {
                checksum += f64::from(
                    set.estimate(&prepared, index as u64, &mut budget)
                        .unwrap()
                        .estimate,
                );
            }
            std::hint::black_box(checksum);
        });
        let recall = mean_recall_at_10(quantizer.as_ref(), set.as_ref(), spec, &vectors, &queries);
        let raw = (documents as u64) * (dimension as u64) * 4;
        cases.push(Case {
            quantizer: quantizer.identity().provider_id.as_str().to_owned(),
            artifact_bytes: artifact.len() as u64,
            artifact_to_raw_ratio: artifact.len() as f64 / raw as f64,
            resident_bytes: set.resident_memory_bytes().unwrap(),
            build,
            full_scan,
            mean_recall_at_10: recall,
            artifact_blake3: blake3::hash(&artifact).to_hex().to_string(),
        });
    }
    let report = Report {
        schema: "cognivium.vector-quantized.performance.v1",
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
        ],
    };
    let bytes = serde_json::to_vec_pretty(&report).unwrap();
    if let Some(parent) = report_path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(report_path, bytes).unwrap();
}

fn mean_recall_at_10(
    quantizer: &dyn VectorQuantizer,
    set: &dyn cognivium_index_api::quantization::QuantizedVectorSet,
    spec: VectorQuantizationSpec,
    vectors: &[Vec<f32>],
    queries: &[Vec<f32>],
) -> f64 {
    let mut total = 0.0;
    for query in queries {
        let exact = top_10((0..vectors.len()).map(|index| {
            (
                index,
                exact_vector_distance(
                    VectorMetricSpec::canonical(spec.metric),
                    query,
                    &vectors[index],
                )
                .unwrap() as f32,
            )
        }));
        let prepared = set
            .prepare_query(
                query,
                &mut ResourceBudget::new(
                    vectors.len(),
                    0,
                    Deadline::after(Duration::from_secs(60)),
                ),
            )
            .unwrap();
        let mut budget =
            ResourceBudget::new(vectors.len(), 0, Deadline::after(Duration::from_secs(60)));
        let approximate = top_10((0..vectors.len()).map(|index| {
            (
                index,
                set.estimate(&prepared, index as u64, &mut budget)
                    .unwrap()
                    .estimate,
            )
        }));
        let overlap = exact
            .iter()
            .filter(|index| approximate.contains(index))
            .count();
        total += overlap as f64 / exact.len() as f64;
    }
    std::hint::black_box(quantizer.identity());
    total / queries.len() as f64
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
