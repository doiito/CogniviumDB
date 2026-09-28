use std::cmp::Ordering;
use std::env;
use std::fs;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use cognivium_common::{Deadline, ResourceBudget};
use cognivium_index_api::quantization::{VectorQuantizationSpec, VectorQuantizer};
use cognivium_index_api::{VectorMetric, VectorMetricSpec, exact_vector_distance};
use cognivium_vector_rabitq::{
    PortableRaBitQ1, PortableRaBitQ4, PortableRaBitQ7, RaBitQKernelPolicy,
};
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
    kernel_comparisons: Vec<KernelComparison>,
    limitations: Vec<&'static str>,
}

#[derive(Debug, Serialize)]
struct Case {
    quantizer: String,
    query_kernel: &'static str,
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

#[derive(Debug, Serialize)]
struct KernelComparison {
    bits: u8,
    automatic_kernel: &'static str,
    portable_scan: Timing,
    automatic_scan: Timing,
    p50_speedup: f64,
    p95_speedup: f64,
    result_checksum_bits: String,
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
        curvature_bits: 1.0_f64.to_bits(),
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
    for (query_kernel, quantizer) in [
        (
            "portable",
            Box::new(PortableRaBitQ1::new()) as Box<dyn VectorQuantizer>,
        ),
        (
            "portable",
            Box::new(PortableRaBitQ4::with_kernel_policy(
                RaBitQKernelPolicy::Portable,
            )) as Box<dyn VectorQuantizer>,
        ),
        (
            RaBitQKernelPolicy::Auto.selected_kernel_name(),
            Box::new(PortableRaBitQ4::with_kernel_policy(
                RaBitQKernelPolicy::Auto,
            )),
        ),
        (
            "portable",
            Box::new(PortableRaBitQ7::with_kernel_policy(
                RaBitQKernelPolicy::Portable,
            )),
        ),
        (
            RaBitQKernelPolicy::Auto.selected_kernel_name(),
            Box::new(PortableRaBitQ7::with_kernel_policy(
                RaBitQKernelPolicy::Auto,
            )),
        ),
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
            query_kernel,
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
    let kernel_comparisons = kernel_comparisons(spec, &vectors, &queries[0], rounds);
    let report = Report {
        schema: "cognivium.rabitq-query-kernel.performance.v2",
        architecture: env::consts::ARCH,
        profile: "production",
        documents,
        dimension,
        rounds,
        raw_fp32_payload_bytes: (documents as u64) * (dimension as u64) * 4,
        exact_scan,
        cases,
        kernel_comparisons,
        limitations: vec![
            "synthetic deterministic vectors are not a domain quality corpus",
            "in-memory CPU profile does not certify physical HDD or cold-cache behavior",
            "one native architecture does not close the x86-64 and ARM64 release gate",
            "the selected auto backend does not certify unavailable instruction sets",
        ],
    };
    let bytes = serde_json::to_vec_pretty(&report).unwrap();
    if let Some(parent) = report_path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(report_path, bytes).unwrap();
}

fn kernel_comparisons(
    spec: VectorQuantizationSpec,
    vectors: &[Vec<f32>],
    query: &[f32],
    rounds: usize,
) -> Vec<KernelComparison> {
    let mut comparisons = Vec::new();
    for bits in [4, 7] {
        let (portable, automatic): (Box<dyn VectorQuantizer>, Box<dyn VectorQuantizer>) = match bits
        {
            4 => (
                Box::new(PortableRaBitQ4::with_kernel_policy(
                    RaBitQKernelPolicy::Portable,
                )),
                Box::new(PortableRaBitQ4::with_kernel_policy(
                    RaBitQKernelPolicy::Auto,
                )),
            ),
            7 => (
                Box::new(PortableRaBitQ7::with_kernel_policy(
                    RaBitQKernelPolicy::Portable,
                )),
                Box::new(PortableRaBitQ7::with_kernel_policy(
                    RaBitQKernelPolicy::Auto,
                )),
            ),
            _ => unreachable!("fixed comparison bit width"),
        };
        let artifact = portable.build(spec, vectors).unwrap();
        let portable = portable.open(spec, &artifact).unwrap();
        let automatic = automatic.open(spec, &artifact).unwrap();
        let portable_query = portable
            .prepare_query(
                query,
                &mut ResourceBudget::new(
                    vectors.len(),
                    0,
                    Deadline::after(Duration::from_secs(60)),
                ),
            )
            .unwrap();
        let automatic_query = automatic
            .prepare_query(
                query,
                &mut ResourceBudget::new(
                    vectors.len(),
                    0,
                    Deadline::after(Duration::from_secs(60)),
                ),
            )
            .unwrap();
        let (portable_scan, automatic_scan, checksum) = measure_pair(
            rounds,
            || scan_checksum(portable.as_ref(), &portable_query, vectors.len()),
            || scan_checksum(automatic.as_ref(), &automatic_query, vectors.len()),
        );
        comparisons.push(KernelComparison {
            bits,
            automatic_kernel: RaBitQKernelPolicy::Auto.selected_kernel_name(),
            p50_speedup: portable_scan.p50_micros / automatic_scan.p50_micros,
            p95_speedup: portable_scan.p95_micros / automatic_scan.p95_micros,
            portable_scan,
            automatic_scan,
            result_checksum_bits: format!("{checksum:016x}"),
        });
    }
    comparisons
}

fn scan_checksum(
    set: &dyn cognivium_index_api::quantization::QuantizedVectorSet,
    query: &cognivium_index_api::quantization::PreparedQuantizedQuery,
    documents: usize,
) -> u64 {
    let mut budget = ResourceBudget::new(documents, 0, Deadline::after(Duration::from_secs(60)));
    let checksum = (0..documents)
        .map(|index| {
            f64::from(
                set.estimate(query, index as u64, &mut budget)
                    .unwrap()
                    .estimate,
            )
        })
        .sum::<f64>();
    std::hint::black_box(checksum.to_bits())
}

fn measure_pair(
    rounds: usize,
    mut portable: impl FnMut() -> u64,
    mut automatic: impl FnMut() -> u64,
) -> (Timing, Timing, u64) {
    assert_eq!(portable(), automatic());
    let mut portable_samples = Vec::with_capacity(rounds);
    let mut automatic_samples = Vec::with_capacity(rounds);
    let mut expected = None;
    for round in 0..rounds {
        let mut run = |operation: &mut dyn FnMut() -> u64, samples: &mut Vec<f64>| {
            let start = Instant::now();
            let checksum = operation();
            samples.push(start.elapsed().as_secs_f64() * 1_000_000.0);
            if let Some(expected) = expected {
                assert_eq!(checksum, expected, "paired kernel result changed");
            } else {
                expected = Some(checksum);
            }
        };
        if round.is_multiple_of(2) {
            run(&mut portable, &mut portable_samples);
            run(&mut automatic, &mut automatic_samples);
        } else {
            run(&mut automatic, &mut automatic_samples);
            run(&mut portable, &mut portable_samples);
        }
    }
    portable_samples.sort_by(f64::total_cmp);
    automatic_samples.sort_by(f64::total_cmp);
    (
        timing(&portable_samples),
        timing(&automatic_samples),
        expected.expect("positive rounds have a checksum"),
    )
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
    timing(&samples)
}

fn timing(samples: &[f64]) -> Timing {
    Timing {
        p50_micros: percentile(samples, 0.50),
        p95_micros: percentile(samples, 0.95),
        p99_micros: percentile(samples, 0.99),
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
