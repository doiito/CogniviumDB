use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use clap::Parser;
use cognivium_common::{Deadline, ResourceBudget};
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, ArtifactStore, DeltaOperation, FormatVersion,
    GraphEdgeDelta, Index, IndexDelta, IndexDescriptor, IndexProvider, IndexQuery, QueryCapability,
    descriptor_digest,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_graph::GraphIndexProvider;
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};
use serde::Serialize;

#[derive(Debug, Parser)]
struct Arguments {
    #[arg(long)]
    data_dir: PathBuf,
    #[arg(long, default_value_t = 100_000)]
    records: usize,
    #[arg(long, default_value_t = 100)]
    query_iterations: usize,
    #[arg(long, default_value_t = 10)]
    oracle_iterations: usize,
}

#[derive(Debug, Serialize)]
struct Latency {
    p50_micros: u64,
    p95_micros: u64,
    p99_micros: u64,
}

#[derive(Debug, Serialize)]
struct Report {
    records: usize,
    vertices: usize,
    build_micros: u64,
    artifact_bytes: u64,
    reopen_micros: u64,
    indexed_two_hop: Latency,
    full_adjacency_oracle: Latency,
    result_candidates: usize,
    adjacency_visits: u64,
    delta_apply_micros: u64,
    delta_candidates: usize,
}

fn main() {
    let arguments = Arguments::parse();
    if arguments.records < 10
        || arguments.records > 1_000_000
        || arguments.query_iterations == 0
        || arguments.oracle_iterations == 0
    {
        eprintln!("records must be 10..=1000000 and iterations must be positive");
        std::process::exit(2);
    }
    match run(&arguments) {
        Ok(report) => println!("{}", serde_json::to_string_pretty(&report).unwrap()),
        Err(error) => {
            eprintln!("graph benchmark failed: {error}");
            std::process::exit(1);
        }
    }
}

fn run(arguments: &Arguments) -> Result<Report, Box<dyn std::error::Error>> {
    let provider = GraphIndexProvider::new(ProviderId::parse("builtin.graph.csr-csc")?);
    let config = b"{}";
    let descriptor = IndexDescriptor {
        id: IndexId::parse("claim-graph")?,
        provider: provider.provider_id(),
        domain: Domain::Claim,
        capabilities: provider.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(2),
        config_digest: provider.validate(config)?,
    };
    assert!(
        descriptor
            .capabilities
            .queries
            .contains(&QueryCapability::GraphExpand)
    );
    let deltas = (0..arguments.records)
        .map(|ordinal| edge_delta(1, ordinal))
        .collect::<Vec<_>>();
    let seed_ordinal = arguments.records / 2;
    let seed = ResourceId::parse(edge_id(seed_ordinal))?;
    let expected = authority_expand(&deltas, seed.as_str(), 2, 10);

    let started = Instant::now();
    let mut builder = provider.create(descriptor.clone(), config)?;
    builder.ingest(&deltas)?;
    let output = builder.finish()?;
    let build_micros = micros(started.elapsed());
    let store = LocalArtifactStore::open(&arguments.data_dir)?;
    let key = ArtifactKey {
        index_id: descriptor.id.clone(),
        generation: descriptor.generation,
    };
    let manifest = store.publish(
        ArtifactManifestSeed {
            format: descriptor.format,
            key: key.clone(),
            provider: descriptor.provider.clone(),
            descriptor_digest: descriptor_digest(&descriptor)?,
            config_digest: descriptor.config_digest.clone(),
            watermark: output.index.watermark(),
        },
        output.artifact_files,
    )?;
    let artifact_bytes = manifest.body.total_bytes;
    let started = Instant::now();
    let artifact = store.open(&key, &manifest.manifest_digest)?;
    let index = provider.open(descriptor, config, artifact)?;
    index.verify()?;
    let reopen_micros = micros(started.elapsed());

    let mut indexed_latencies = Vec::with_capacity(arguments.query_iterations);
    let mut adjacency_visits = 0;
    let mut result_candidates = 0;
    for _ in 0..arguments.query_iterations {
        let started = Instant::now();
        let result = search(index.as_ref(), &seed, CommitSeq(1))?;
        indexed_latencies.push(micros(started.elapsed()));
        let actual = result
            .ids
            .iter()
            .map(|id| id.as_str().to_owned())
            .collect::<BTreeSet<_>>();
        if actual != expected {
            return Err("indexed graph result differs from authority oracle".into());
        }
        result_candidates = actual.len();
        adjacency_visits = result
            .filter_provenance
            .filters
            .iter()
            .find_map(|value| value.strip_prefix("adjacency_visits:"))
            .and_then(|value| value.parse().ok())
            .ok_or("graph provider did not report adjacency visits")?;
    }

    let mut oracle_latencies = Vec::with_capacity(arguments.oracle_iterations);
    for _ in 0..arguments.oracle_iterations {
        let started = Instant::now();
        let actual = authority_expand(&deltas, seed.as_str(), 2, 10);
        oracle_latencies.push(micros(started.elapsed()));
        if actual != expected {
            return Err("authority graph oracle is unstable".into());
        }
    }

    let delta = graph_delta(
        2,
        "edge-delta",
        &format!("vertex-{seed_ordinal}"),
        "vertex-delta",
    );
    let started = Instant::now();
    index.apply(std::slice::from_ref(&delta))?;
    let delta_apply_micros = micros(started.elapsed());
    index.verify()?;
    let mut with_delta = deltas;
    with_delta.push(delta);
    let expected_delta = authority_expand(&with_delta, seed.as_str(), 2, 10);
    let delta_result = search(index.as_ref(), &seed, CommitSeq(2))?;
    let actual_delta = delta_result
        .ids
        .iter()
        .map(|id| id.as_str().to_owned())
        .collect::<BTreeSet<_>>();
    if actual_delta != expected_delta {
        return Err("base plus delta graph result differs from authority oracle".into());
    }

    Ok(Report {
        records: arguments.records,
        vertices: arguments.records.saturating_add(1),
        build_micros,
        artifact_bytes,
        reopen_micros,
        indexed_two_hop: latency(indexed_latencies),
        full_adjacency_oracle: latency(oracle_latencies),
        result_candidates,
        adjacency_visits,
        delta_apply_micros,
        delta_candidates: actual_delta.len(),
    })
}

fn search(
    index: &dyn Index,
    seed: &ResourceId,
    snapshot: CommitSeq,
) -> Result<cognivium_types::CandidateSet, Box<dyn std::error::Error>> {
    let mut budget = ResourceBudget::new(
        10,
        64 * 1024 * 1024,
        Deadline::after(Duration::from_secs(5)),
    );
    Ok(index.search(
        &IndexQuery::GraphExpand {
            tenant: TenantId::parse("tenant-bench")?,
            seeds: vec![seed.clone()],
            relationship_types: BTreeSet::new(),
            max_hops: 2,
            limit: 10,
            valid_at: 1,
            snapshot,
        },
        &mut budget,
    )?)
}

fn edge_delta(sequence: u64, ordinal: usize) -> IndexDelta {
    graph_delta(
        sequence,
        &edge_id(ordinal),
        &format!("vertex-{ordinal}"),
        &format!("vertex-{}", ordinal + 1),
    )
}

fn graph_delta(sequence: u64, id: &str, source: &str, destination: &str) -> IndexDelta {
    IndexDelta {
        commit_seq: CommitSeq(sequence),
        tenant: TenantId::parse("tenant-bench").unwrap(),
        resource_id: ResourceId::parse(id).unwrap(),
        operation: DeltaOperation::Upsert,
        fields: BTreeMap::new(),
        ordered_fields: BTreeMap::new(),
        text: None,
        vector: None,
        prior_vector_presence: None,
        links: Vec::new(),
        graph: Some(GraphEdgeDelta {
            source: ResourceId::parse(source).unwrap(),
            destination: Some(ResourceId::parse(destination).unwrap()),
            relationship_type: "chain".into(),
            valid_from: 0,
            valid_to: None,
        }),
    }
}

fn edge_id(ordinal: usize) -> String {
    format!("edge-{ordinal:08}")
}

fn authority_expand(
    deltas: &[IndexDelta],
    seed: &str,
    max_hops: u8,
    limit: usize,
) -> BTreeSet<String> {
    let documents = deltas
        .iter()
        .filter_map(|delta| {
            delta.graph.as_ref().map(|graph| {
                (
                    delta.resource_id.as_str(),
                    (
                        graph.source.as_str(),
                        graph.destination.as_ref().map(ResourceId::as_str),
                    ),
                )
            })
        })
        .collect::<BTreeMap<_, _>>();
    let mut adjacency = BTreeMap::<&str, BTreeSet<&str>>::new();
    for (edge, (source, destination)) in &documents {
        adjacency.entry(source).or_default().insert(edge);
        if let Some(destination) = destination {
            adjacency.entry(destination).or_default().insert(edge);
        }
    }
    let mut visited = BTreeSet::from([seed]);
    let mut frontier = VecDeque::from([(seed, 0_u8)]);
    let mut ranked = Vec::new();
    while let Some((edge, hop)) = frontier.pop_front() {
        if hop >= max_hops || ranked.len() >= limit {
            continue;
        }
        let Some((source, destination)) = documents.get(edge) else {
            continue;
        };
        let mut next = BTreeSet::new();
        for endpoint in std::iter::once(*source).chain(*destination) {
            for neighbor in adjacency.get(endpoint).into_iter().flatten() {
                if !visited.contains(neighbor) {
                    next.insert(*neighbor);
                }
            }
        }
        for neighbor in next {
            if ranked.len() >= limit {
                break;
            }
            visited.insert(neighbor);
            ranked.push(neighbor.to_owned());
            frontier.push_back((neighbor, hop + 1));
        }
    }
    ranked.into_iter().collect()
}

fn latency(mut samples: Vec<u64>) -> Latency {
    samples.sort_unstable();
    Latency {
        p50_micros: percentile(&samples, 50),
        p95_micros: percentile(&samples, 95),
        p99_micros: percentile(&samples, 99),
    }
}

fn percentile(samples: &[u64], percentile: usize) -> u64 {
    let index = samples.len().saturating_mul(percentile).saturating_add(99) / 100;
    samples[index.saturating_sub(1).min(samples.len() - 1)]
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}
