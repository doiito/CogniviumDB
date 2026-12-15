//! Preregistered C measurements; identical source in the exact-main worktree.
use super::*;
use cognivium_common::SharedMemoryBudget;
use serde_json::{Value, json};
use std::hint::black_box;
use std::path::{Path, PathBuf};
use std::time::Instant;

mod fixtures;
mod observation;
use fixtures::{Case, Fixture, ProbeSource, cases, prepare};
use observation::measure;

const SAMPLES: usize = 30;
const QUERY_COUNT: usize = 512;
const LATENCIES: usize = 8192;
const LIFETIME_QUERIES: usize = 4096;

fn open_iterations(groups: usize) -> usize {
    match groups {
        0 => 16384,
        1 => 8192,
        4 => 2048,
        128 => 64,
        8192 => 1,
        _ => unreachable!(),
    }
}
fn lookup_iterations(groups: usize) -> usize {
    match groups {
        0 | 1 => 8_388_608,
        4 | 128 => 1_048_576,
        8192 => 262_144,
        _ => unreachable!(),
    }
}
fn point_iterations(groups: usize) -> usize {
    if groups == 0 { 1_048_576 } else { 65536 }
}
fn scan_iterations(groups: usize) -> usize {
    match groups {
        0 => 16384,
        1 => 8192,
        4 => 2048,
        128 => 32,
        8192 => 1,
        _ => unreachable!(),
    }
}
fn life_iterations(groups: usize) -> usize {
    match groups {
        0 => 128,
        1 | 4 => 8,
        128 => 4,
        8192 => 1,
        _ => unreachable!(),
    }
}

fn pool(limits: &ColumnarLimits) -> (SharedMemoryBudget, RowGroupCachePool) {
    let parent = SharedMemoryBudget::new(1024 * 1024 * 1024);
    let pool = RowGroupCachePool::from_limits_with_memory(limits, parent.clone()).unwrap();
    (parent, pool)
}

fn fingerprint(row: &PhysicalRow) -> u64 {
    row.commit_seq
        .0
        .wrapping_mul(257)
        .wrapping_add(row.resource_id.as_str().len() as u64)
        .wrapping_add(row.payload.len() as u64)
        .wrapping_add(row.payload.first().copied().unwrap_or(0) as u64)
}

struct Queries {
    ids: Vec<ResourceId>,
    expected: Vec<Option<usize>>,
    cycle_digest: u64,
}
fn queries(fixture: &Fixture, sample: usize) -> Queries {
    let mut state = (sample as u64 + 864).wrapping_mul(0x9e3779b97f4a7c15);
    let mut ids = Vec::with_capacity(QUERY_COUNT);
    let mut expected = Vec::with_capacity(QUERY_COUNT);
    let mut cycle_digest = 0u64;
    for index in 0..QUERY_COUNT {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        if fixture.values.is_empty() {
            ids.push(ResourceId::parse("missing").unwrap());
            expected.push(None);
        } else {
            let selected = state as usize % fixture.values.len();
            let row = &fixture.values[selected];
            if index.is_multiple_of(2) {
                ids.push(row.resource_id.clone());
                expected.push(Some(selected));
                cycle_digest = cycle_digest.wrapping_add(fingerprint(row));
            } else {
                ids.push(ResourceId::parse(format!("{}~", row.resource_id.as_str())).unwrap());
                expected.push(None);
            }
        }
    }
    Queries {
        ids,
        expected,
        cycle_digest,
    }
}

fn oracle(reader: &SegmentReader, fixture: &Fixture, queries: &Queries) {
    assert_eq!(reader.row_count(), fixture.values.len());
    for (id, expected) in queries.ids.iter().zip(&queries.expected) {
        let row = reader.visible(id, CommitSeq(u64::MAX)).unwrap();
        assert_eq!(row.as_ref(), expected.map(|n| &fixture.values[n]));
    }
}

fn point_bulk(reader: &SegmentReader, queries: &Queries, iterations: usize) -> u64 {
    let mut digest = 0u64;
    for index in 0..iterations {
        if let Some(row) = reader
            .visible(
                black_box(&queries.ids[index % QUERY_COUNT]),
                CommitSeq(u64::MAX),
            )
            .unwrap()
        {
            digest = digest.wrapping_add(fingerprint(black_box(&row)));
        }
    }
    digest
}

fn expected_digest(queries: &Queries, iterations: usize) -> u64 {
    assert!(iterations.is_multiple_of(QUERY_COUNT));
    queries
        .cycle_digest
        .wrapping_mul((iterations / QUERY_COUNT) as u64)
}

fn emit(
    case: Case,
    backend: &str,
    sample: usize,
    phase: &str,
    metrics: Value,
    digest: u64,
    extra: Value,
) {
    println!(
        "COMBINED_SAMPLE {}",
        json!({"case":case.id(),"major":case.major,"minor":case.minor,
        "mode":case.mode,"groups":case.groups,"backend":backend,"sample":sample,"phase":phase,
        "metrics":metrics,"digest":digest,"extra":extra,"physical_hdd_claim":false})
    );
}

fn run_case(root: &Path, case: Case, file: bool, sample: usize) {
    let fixture = Fixture::load(root, case, file);
    let backend = if file { "file-warm" } else { "memory-resident" };
    let queries = queries(&fixture, sample);

    let (parent, cache) = pool(&fixture.limits);
    let count = open_iterations(case.groups);
    let mut readers = Vec::with_capacity(count);
    let (_, metrics) = measure(&fixture.source, &parent, count, || {
        for _ in 0..count {
            let reader = fixture.open(cache.clone());
            assert_eq!(black_box(reader.row_count()), case.groups);
            readers.push(reader);
        }
    });
    emit(
        case,
        backend,
        sample,
        "open",
        metrics,
        (count * case.groups) as u64,
        json!({"readers_retained_until_after_clock":true,"input_digest":fixture.expected.digest}),
    );
    drop(readers);
    drop(cache);
    assert_eq!(parent.usage().used, 0);

    let (parent, cache) = pool(&fixture.limits);
    let reader = fixture.open(cache);
    oracle(&reader, &fixture, &queries);
    let count = lookup_iterations(case.groups);
    let (digest, metrics) = measure(&fixture.source, &parent, count, || {
        let mut digest = 0u64;
        for index in 0..count {
            digest +=
                black_box(reader.candidate_groups(black_box(&queries.ids[index % QUERY_COUNT])))
                    .len() as u64;
        }
        digest
    });
    assert_eq!(
        digest,
        if case.groups == 0 {
            0
        } else {
            count as u64 / 2
        }
    );
    emit(case, backend, sample, "lookup", metrics, digest, json!({}));
    drop(reader);
    assert_eq!(parent.usage().used, 0);

    let (parent, cache) = pool(&fixture.limits);
    let reader = fixture.open(cache);
    oracle(&reader, &fixture, &queries);
    let count = point_iterations(case.groups);
    let (digest, metrics) = measure(&fixture.source, &parent, count, || {
        point_bulk(&reader, &queries, count)
    });
    assert_eq!(digest, expected_digest(&queries, count));
    emit(
        case,
        backend,
        sample,
        "point",
        metrics,
        digest,
        json!({"warmup_points":QUERY_COUNT}),
    );
    drop(reader);
    assert_eq!(parent.usage().used, 0);

    let (parent, cache) = pool(&fixture.limits);
    let reader = fixture.open(cache);
    oracle(&reader, &fixture, &queries);
    let mut latencies = Vec::with_capacity(LATENCIES);
    let (digest, metrics) = measure(&fixture.source, &parent, LATENCIES, || {
        let mut digest = 0u64;
        for index in 0..LATENCIES {
            let start = Instant::now();
            let result = reader
                .visible(
                    black_box(&queries.ids[index % QUERY_COUNT]),
                    CommitSeq(u64::MAX),
                )
                .unwrap();
            latencies.push(start.elapsed().as_nanos() as u64);
            if let Some(row) = result {
                digest = digest.wrapping_add(fingerprint(black_box(&row)));
            }
        }
        digest
    });
    assert_eq!(digest, expected_digest(&queries, LATENCIES));
    latencies.sort_unstable();
    emit(
        case,
        backend,
        sample,
        "point-latency",
        metrics,
        digest,
        json!({"p95_ns":latencies[(LATENCIES*95).div_ceil(100)-1],"p99_ns":latencies[(LATENCIES*99).div_ceil(100)-1],"individual_requests":true}),
    );
    drop(reader);
    assert_eq!(parent.usage().used, 0);

    let (parent, cache) = pool(&fixture.limits);
    let reader = fixture.open(cache);
    let expected = fixture
        .values
        .iter()
        .fold(0u64, |n, r| n.wrapping_add(fingerprint(r)));
    let count = scan_iterations(case.groups);
    let (digest, metrics) = measure(&fixture.source, &parent, count, || {
        let mut digest = 0u64;
        for _ in 0..count {
            for row in reader.all_rows().unwrap() {
                digest = digest.wrapping_add(fingerprint(black_box(&row)));
            }
        }
        digest
    });
    assert_eq!(digest, expected.wrapping_mul(count as u64));
    emit(case, backend, sample, "scan", metrics, digest, json!({}));
    drop(reader);
    assert_eq!(parent.usage().used, 0);

    let (parent, cache) = pool(&fixture.limits);
    let count = life_iterations(case.groups);
    let (digest, metrics) = measure(&fixture.source, &parent, count, || {
        let mut digest = 0u64;
        for _ in 0..count {
            let reader = fixture.open(cache.clone());
            digest = digest.wrapping_add(point_bulk(&reader, &queries, LIFETIME_QUERIES));
            drop(reader);
        }
        digest
    });
    assert_eq!(
        digest,
        expected_digest(&queries, LIFETIME_QUERIES).wrapping_mul(count as u64)
    );
    emit(
        case,
        backend,
        sample,
        "lifecycle",
        metrics,
        digest,
        json!({"points_per_open":LIFETIME_QUERIES}),
    );
    drop(cache);
    assert_eq!(parent.usage().used, 0);
}

fn profile_open(root: &Path) {
    let requested = std::env::var("COGNIVIUM_COMBINED_CASE").unwrap();
    let case = cases().into_iter().find(|c| c.id() == requested).unwrap();
    let backend = std::env::var("COGNIVIUM_COMBINED_BACKEND").unwrap();
    assert!(backend == "file-warm" || backend == "memory-resident");
    let fixture = Fixture::load(root, case, backend == "file-warm");
    let (parent, cache) = pool(&fixture.limits);
    let count = open_iterations(case.groups);
    let mut readers = Vec::with_capacity(count);
    let (_, metrics) = measure(&fixture.source, &parent, count, || {
        for _ in 0..count {
            let reader = fixture.open(cache.clone());
            assert_eq!(black_box(reader.row_count()), case.groups);
            readers.push(reader);
        }
    });
    println!(
        "COMBINED_PROFILE {}",
        json!({"case":case.id(),"backend":backend,"metrics":metrics,
        "input_digest":fixture.expected.digest,"diagnostic_not_adoption":true,
        "readers_retained_until_after_clock":true,"physical_hdd_claim":false})
    );
    drop(readers);
    drop(cache);
    assert_eq!(parent.usage().used, 0);
}

fn profile_point(root: &Path) {
    let requested = std::env::var("COGNIVIUM_COMBINED_CASE").unwrap();
    let case = cases().into_iter().find(|c| c.id() == requested).unwrap();
    let backend = std::env::var("COGNIVIUM_COMBINED_BACKEND").unwrap();
    assert!(backend == "file-warm" || backend == "memory-resident");
    let fixture = Fixture::load(root, case, backend == "file-warm");
    let queries = queries(&fixture, 0);
    let (parent, cache) = pool(&fixture.limits);
    let reader = fixture.open(cache);
    oracle(&reader, &fixture, &queries);
    let before_cache = reader.decoded_groups.usage().unwrap();
    let count = point_iterations(case.groups);
    let (digest, metrics) = measure(&fixture.source, &parent, count, || {
        point_bulk(&reader, &queries, count)
    });
    assert_eq!(digest, expected_digest(&queries, count));
    let after_cache = reader.decoded_groups.usage().unwrap();
    drop(reader);
    assert_eq!(parent.usage().used, 0);
    println!(
        "COMBINED_POINT_PROFILE {}",
        json!({"case":case.id(),"backend":backend,"metrics":metrics,"result_digest":digest,
        "input_digest":fixture.expected.digest,"warmup_points":QUERY_COUNT,
        "cache_before":before_cache,"cache_after":after_cache,"parent_end_used":0,
        "diagnostic_not_adoption":true,"physical_hdd_claim":false})
    );
}

#[test]
#[ignore = "ADR0864 fixed30 paired, independently selected long-batch samples"]
fn combined_performance() {
    let root =
        PathBuf::from(std::env::var("COGNIVIUM_COMBINED_DATA").expect("persistent data directory"));
    match std::env::var("COGNIVIUM_COMBINED_MODE").unwrap().as_str() {
        "prepare" => prepare(&root),
        "profile-open" => profile_open(&root),
        "profile-point" => profile_point(&root),
        "validate" => {
            observation::validate_cpu();
            for case in cases() {
                for file in [false, true] {
                    let fixture = Fixture::load(&root, case, file);
                    let (_, cache) = pool(&fixture.limits);
                    let reader = fixture.open(cache);
                    assert_eq!(reader.all_rows().unwrap(), fixture.values);
                    oracle(&reader, &fixture, &queries(&fixture, 0));
                }
            }
            println!(
                "COMBINED_VALIDATED {}",
                json!({"cases":17,"backends":2,"samples_required":SAMPLES})
            );
        }
        "sample" => {
            let sample: usize = std::env::var("COGNIVIUM_COMBINED_SAMPLE")
                .unwrap()
                .parse()
                .unwrap();
            assert!(sample < SAMPLES);
            observation::assert_cpu15();
            for case in cases() {
                for file in [false, true] {
                    run_case(&root, case, file, sample);
                }
            }
        }
        mode => panic!("unknown combined benchmark mode: {mode}"),
    }
}
