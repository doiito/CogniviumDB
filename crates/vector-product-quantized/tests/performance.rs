use std::cmp::Ordering;
use std::env;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use cognivium_common::{Deadline, ResourceBudget, Result};
use cognivium_index_api::quantization::{VectorQuantizationInput, VectorQuantizationSpec};
use cognivium_index_api::segmented_quantization::{
    ReplayableVectorSource, SegmentedVectorQuantizationModel, SegmentedVectorQuantizer,
};
use cognivium_index_api::{VectorMetric, VectorMetricSpec, exact_vector_distance};
use cognivium_vector_product_quantized::{SegmentedBinary, SegmentedOpq8D12B48, SegmentedPq8D12};
use serde::Serialize;

#[derive(Debug, Clone)]
struct Vectors(Vec<Vec<f32>>);

impl ReplayableVectorSource for Vectors {
    fn shape(&self) -> VectorQuantizationInput {
        VectorQuantizationInput {
            vector_count: self.0.len() as u64,
            vector_elements: self.0.iter().map(|vector| vector.len() as u64).sum(),
        }
    }

    fn visit(&mut self, visitor: &mut dyn FnMut(u64, &[f32]) -> Result<()>) -> Result<()> {
        for (ordinal, vector) in self.0.iter().enumerate() {
            visitor(ordinal as u64, vector)?;
        }
        Ok(())
    }
}

#[derive(Debug, Serialize)]
struct Report {
    schema: &'static str,
    source_revision: String,
    architecture: &'static str,
    operating_system: &'static str,
    profile: &'static str,
    filesystem_type: String,
    documents: usize,
    dimension: usize,
    scan_rounds: usize,
    raw_fp32_authority_bytes: u64,
    exact_scan: Timing,
    cases: Vec<Case>,
    limitations: Vec<&'static str>,
}

#[derive(Debug, Serialize)]
struct Case {
    provider: String,
    model_bytes: u64,
    code_bytes: u64,
    model_and_codes_to_raw_ratio: f64,
    complete_with_fp32_to_raw_ratio: f64,
    model_resident_bytes: u64,
    declared_train_peak_bytes: u64,
    declared_open_peak_bytes: u64,
    train_wall_millis: f64,
    encode_wall_millis: f64,
    quantized_scan: Timing,
    quantized_to_exact_p50_ratio: f64,
    mean_recall_at_10: f64,
    mean_absolute_distance_error: f64,
    durable_write_millis: f64,
    sequential_read_millis: f64,
    persisted_blake3: String,
}

#[derive(Debug, Clone, Copy, Serialize)]
struct Timing {
    p50_micros: f64,
    p95_micros: f64,
    p99_micros: f64,
}

#[test]
#[ignore = "opt-in persistent product-quantization quality, CPU, and I/O evidence"]
fn persistent_product_quantization_profile() {
    let report_path = PathBuf::from(
        env::var("COGNIVIUM_PRODUCT_QUANTIZED_PERF_REPORT")
            .expect("COGNIVIUM_PRODUCT_QUANTIZED_PERF_REPORT must name a persistent path"),
    );
    let report_parent = report_path
        .parent()
        .expect("report path must have a parent");
    fs::create_dir_all(report_parent).unwrap();
    let report_parent = fs::canonicalize(report_parent).unwrap();
    assert_persistent(&report_parent);
    let filesystem_type = filesystem_type(&report_parent).unwrap_or_else(|| "unknown".into());
    assert!(!matches!(filesystem_type.as_str(), "tmpfs" | "ramfs"));

    let documents = env_usize("COGNIVIUM_PRODUCT_QUANTIZED_PERF_DOCUMENTS", 4_096);
    let dimension = env_usize("COGNIVIUM_PRODUCT_QUANTIZED_PERF_DIMENSION", 96);
    let scan_rounds = env_usize("COGNIVIUM_PRODUCT_QUANTIZED_PERF_ROUNDS", 30);
    assert!(documents >= 100 && dimension >= 64 && scan_rounds >= 30);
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
    let exact_distances = exact_distances(&vectors, &queries);
    let exact_scan = measure(scan_rounds, || {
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
    let raw_bytes = (documents as u64) * (dimension as u64) * 4;
    let workspace =
        report_parent.join(format!(".product-quantized-profile-{}", std::process::id()));
    fs::create_dir(&workspace).unwrap();

    let providers: [Box<dyn SegmentedVectorQuantizer>; 3] = [
        Box::new(SegmentedPq8D12::new()),
        Box::new(SegmentedOpq8D12B48::new()),
        Box::new(SegmentedBinary::new()),
    ];
    let mut cases = Vec::new();
    for provider in providers {
        cases.push(profile_case(
            provider.as_ref(),
            spec,
            &vectors,
            &queries,
            &exact_distances,
            scan_rounds,
            exact_scan,
            raw_bytes,
            &workspace,
        ));
    }

    let report = Report {
        schema: "cognivium.vector-product-quantized.performance.v1",
        source_revision: env::var("COGNIVIUM_BENCH_REVISION").unwrap_or_else(|_| "unbound".into()),
        architecture: env::consts::ARCH,
        operating_system: env::consts::OS,
        profile: "production",
        filesystem_type,
        documents,
        dimension,
        scan_rounds,
        raw_fp32_authority_bytes: raw_bytes,
        exact_scan,
        cases,
        limitations: vec![
            "deterministic synthetic vectors are not a frozen domain quality corpus",
            "the persistent path can be a virtual block device and does not certify physical HDD or NVMe",
            "single-process warm-cache scans do not certify cold-cache or concurrent rebuild behavior",
            "one native architecture does not close the x86-64 and ARM64 release gate",
            "candidate codes do not replace the FP32 authority used for final reranking",
        ],
    };
    write_durable(&report_path, &serde_json::to_vec_pretty(&report).unwrap());
    fs::remove_dir_all(workspace).unwrap();
}

#[allow(clippy::too_many_arguments)]
fn profile_case(
    provider: &dyn SegmentedVectorQuantizer,
    spec: VectorQuantizationSpec,
    vectors: &[Vec<f32>],
    queries: &[Vec<f32>],
    exact_distances: &[Vec<f32>],
    rounds: usize,
    exact_scan: Timing,
    raw_bytes: u64,
    workspace: &Path,
) -> Case {
    let input = Vectors(vectors.to_vec());
    let train_memory = provider.train_memory(spec, input.shape()).unwrap();
    let started = Instant::now();
    let model_artifact = provider.train_model(spec, &mut input.clone()).unwrap();
    let train_wall_millis = started.elapsed().as_secs_f64() * 1_000.0;
    let open_memory = provider.open_model_memory(spec, &model_artifact).unwrap();
    let model = provider.open_model(spec, &model_artifact).unwrap();
    assert!(train_memory.peak_bytes >= model_artifact.len() as u64);
    assert!(open_memory.peak_bytes >= model.resident_memory_bytes().unwrap());

    let started = Instant::now();
    let codes = encode_all(model.as_ref(), vectors);
    let encode_wall_millis = started.elapsed().as_secs_f64() * 1_000.0;
    let code_bytes = codes.len() as u64;
    let prepared = model
        .prepare_query(
            &queries[0],
            &mut ResourceBudget::new(0, 0, Deadline::after(Duration::from_secs(60))),
        )
        .unwrap();
    let fixed = model.fixed_width_codes().unwrap();
    let record_bytes = fixed.code_shape().unwrap().code_bytes_per_vector as usize;
    let quantized_scan = measure(rounds, || {
        let mut budget =
            ResourceBudget::new(vectors.len(), 0, Deadline::after(Duration::from_secs(60)));
        let checksum = codes
            .chunks_exact(record_bytes)
            .map(|code| {
                f64::from(
                    fixed
                        .estimate_code(&prepared, code, &mut budget)
                        .unwrap()
                        .estimate,
                )
            })
            .sum::<f64>();
        std::hint::black_box(checksum);
    });
    let (recall, mean_error) = quality(model.as_ref(), &codes, vectors, queries, exact_distances);

    let mut persisted = Vec::with_capacity(model_artifact.len() + codes.len());
    persisted.extend_from_slice(&model_artifact);
    persisted.extend_from_slice(&codes);
    let path = workspace.join(format!("{}.bin", provider.identity().provider_id.as_str()));
    let started = Instant::now();
    write_durable(&path, &persisted);
    let durable_write_millis = started.elapsed().as_secs_f64() * 1_000.0;
    let started = Instant::now();
    let mut reopened = Vec::new();
    File::open(&path)
        .unwrap()
        .read_to_end(&mut reopened)
        .unwrap();
    let sequential_read_millis = started.elapsed().as_secs_f64() * 1_000.0;
    assert_eq!(persisted, reopened);

    let compressed_bytes = model_artifact.len() as u64 + code_bytes;
    Case {
        provider: provider.identity().provider_id.as_str().to_owned(),
        model_bytes: model_artifact.len() as u64,
        code_bytes,
        model_and_codes_to_raw_ratio: compressed_bytes as f64 / raw_bytes as f64,
        complete_with_fp32_to_raw_ratio: (raw_bytes + compressed_bytes) as f64 / raw_bytes as f64,
        model_resident_bytes: model.resident_memory_bytes().unwrap(),
        declared_train_peak_bytes: train_memory.peak_bytes,
        declared_open_peak_bytes: open_memory.peak_bytes,
        train_wall_millis,
        encode_wall_millis,
        quantized_scan,
        quantized_to_exact_p50_ratio: quantized_scan.p50_micros / exact_scan.p50_micros,
        mean_recall_at_10: recall,
        mean_absolute_distance_error: mean_error,
        durable_write_millis,
        sequential_read_millis,
        persisted_blake3: blake3::hash(&persisted).to_hex().to_string(),
    }
}

fn encode_all(model: &dyn SegmentedVectorQuantizationModel, vectors: &[Vec<f32>]) -> Vec<u8> {
    let fixed = model.fixed_width_codes().unwrap();
    let record_bytes = fixed.code_shape().unwrap().code_bytes_per_vector as usize;
    let mut output = vec![0_u8; record_bytes * vectors.len()];
    for (vector, code) in vectors.iter().zip(output.chunks_exact_mut(record_bytes)) {
        fixed.encode_code(vector, code).unwrap();
    }
    output
}

fn quality(
    model: &dyn SegmentedVectorQuantizationModel,
    codes: &[u8],
    vectors: &[Vec<f32>],
    queries: &[Vec<f32>],
    exact_distances: &[Vec<f32>],
) -> (f64, f64) {
    let fixed = model.fixed_width_codes().unwrap();
    let record_bytes = fixed.code_shape().unwrap().code_bytes_per_vector as usize;
    let mut recall = 0.0;
    let mut absolute_error = 0.0;
    for (query_index, query) in queries.iter().enumerate() {
        let prepared = model
            .prepare_query(
                query,
                &mut ResourceBudget::new(0, 0, Deadline::after(Duration::from_secs(60))),
            )
            .unwrap();
        let mut budget =
            ResourceBudget::new(vectors.len(), 0, Deadline::after(Duration::from_secs(60)));
        let approximate = codes
            .chunks_exact(record_bytes)
            .map(|code| {
                fixed
                    .estimate_code(&prepared, code, &mut budget)
                    .unwrap()
                    .estimate
            })
            .collect::<Vec<_>>();
        let exact_top = top_10(&exact_distances[query_index]);
        let approximate_top = top_10(&approximate);
        recall += exact_top
            .iter()
            .filter(|ordinal| approximate_top.contains(ordinal))
            .count() as f64
            / exact_top.len() as f64;
        absolute_error += exact_distances[query_index]
            .iter()
            .zip(&approximate)
            .map(|(exact, approximate)| f64::from((exact - approximate).abs()))
            .sum::<f64>();
    }
    (
        recall / queries.len() as f64,
        absolute_error / (queries.len() * vectors.len()) as f64,
    )
}

fn exact_distances(vectors: &[Vec<f32>], queries: &[Vec<f32>]) -> Vec<Vec<f32>> {
    queries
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
                .collect()
        })
        .collect()
}

fn top_10(values: &[f32]) -> Vec<usize> {
    let mut ordinals = (0..values.len()).collect::<Vec<_>>();
    ordinals.sort_by(|left, right| {
        values[*left]
            .partial_cmp(&values[*right])
            .unwrap_or(Ordering::Equal)
            .then_with(|| left.cmp(right))
    });
    ordinals.truncate(10);
    ordinals
}

fn measure(rounds: usize, mut operation: impl FnMut()) -> Timing {
    operation();
    let mut samples = Vec::with_capacity(rounds);
    for _ in 0..rounds {
        let started = Instant::now();
        operation();
        samples.push(started.elapsed().as_secs_f64() * 1_000_000.0);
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

fn write_durable(path: &Path, bytes: &[u8]) {
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)
        .unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
    File::open(path.parent().unwrap())
        .unwrap()
        .sync_all()
        .unwrap();
}

fn assert_persistent(path: &Path) {
    assert!(!path.starts_with("/tmp") && !path.starts_with("/dev/shm"));
}

fn filesystem_type(path: &Path) -> Option<String> {
    let mounts = fs::read_to_string("/proc/mounts").ok()?;
    mounts
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let _device = fields.next()?;
            let mount = Path::new(fields.next()?);
            let filesystem = fields.next()?;
            path.starts_with(mount)
                .then_some((mount.as_os_str().len(), filesystem.to_owned()))
        })
        .max_by_key(|(length, _)| *length)
        .map(|(_, filesystem)| filesystem)
}

fn env_usize(name: &str, default: usize) -> usize {
    env::var(name)
        .ok()
        .map(|value| {
            value
                .parse()
                .expect("performance size must be a positive integer")
        })
        .unwrap_or(default)
}
