use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget};
use cognivium_graph_analytics_api::{
    AnalyticsOutput, AnalyticsRequest, CentralityKind, CentralityMode, CommunityConfig,
    GraphAnalyticsKernel, GraphProjection, GraphVertex, PageRankConfig,
    PersonalizedPageRankRequest, SeedWeight, SimilarityMetric, SimilarityPair, SimilarityRequest,
};
use cognivium_types::{ResourceId, TenantId};

use crate::NativeGraphAnalytics;

fn graph(vertex_count: usize, edges: &[(u32, u32)]) -> GraphProjection {
    let vertices = (0..vertex_count)
        .map(|ordinal| GraphVertex {
            tenant: TenantId::parse("tenant-a").unwrap(),
            id: ResourceId::parse(format!("node:{ordinal:04}")).unwrap(),
        })
        .collect::<Vec<_>>();
    let mut outgoing = vec![Vec::new(); vertex_count];
    let mut incoming = vec![Vec::new(); vertex_count];
    for (source, destination) in edges {
        outgoing[*source as usize].push(*destination);
        incoming[*destination as usize].push(*source);
    }
    for values in outgoing.iter_mut().chain(&mut incoming) {
        values.sort_unstable();
    }
    let (outgoing_offsets, outgoing_neighbors) = flatten(outgoing);
    let (incoming_offsets, incoming_neighbors) = flatten(incoming);
    GraphProjection {
        vertices,
        outgoing_offsets,
        outgoing_neighbors,
        incoming_offsets,
        incoming_neighbors,
    }
}

fn flatten(values: Vec<Vec<u32>>) -> (Vec<u64>, Vec<u32>) {
    let mut offsets = Vec::with_capacity(values.len() + 1);
    let mut flat = Vec::new();
    offsets.push(0);
    for value in values {
        flat.extend(value);
        offsets.push(flat.len() as u64);
    }
    (offsets, flat)
}

fn budget(count: usize) -> ResourceBudget {
    ResourceBudget::new(count, 0, Deadline::after(Duration::from_secs(2)))
}

fn execute(graph: &GraphProjection, request: AnalyticsRequest) -> AnalyticsOutput {
    NativeGraphAnalytics::new()
        .execute(graph, &request, &mut budget(10_000))
        .unwrap()
        .output
}

#[test]
fn pagerank_conserves_mass_and_orders_cycle_equally() {
    let graph = graph(3, &[(0, 1), (1, 2), (2, 0)]);
    let AnalyticsOutput::Scores(scores) = execute(
        &graph,
        AnalyticsRequest::PageRank(PageRankConfig::default()),
    ) else {
        panic!("wrong output");
    };
    assert!((scores.iter().map(|score| score.value).sum::<f64>() - 1.0).abs() < 1.0e-12);
    assert!(
        scores
            .windows(2)
            .all(|pair| (pair[0].value - pair[1].value).abs() < 1.0e-12)
    );
}

#[test]
fn personalized_rank_biases_the_seed_and_handles_dangling_mass() {
    let graph = graph(3, &[(0, 1)]);
    let AnalyticsOutput::Scores(scores) = execute(
        &graph,
        AnalyticsRequest::PersonalizedPageRank(PersonalizedPageRankRequest {
            config: PageRankConfig::default(),
            seeds: vec![SeedWeight {
                ordinal: 0,
                weight: 1.0,
            }],
        }),
    ) else {
        panic!("wrong output");
    };
    assert!(scores[0].value > scores[2].value);
    assert!((scores.iter().map(|score| score.value).sum::<f64>() - 1.0).abs() < 1.0e-9);
}

#[test]
fn wcc_uses_stable_minimum_vertex_roots() {
    let graph = graph(5, &[(1, 0), (1, 2), (4, 3)]);
    let AnalyticsOutput::Memberships(values) =
        execute(&graph, AnalyticsRequest::WeaklyConnectedComponents)
    else {
        panic!("wrong output");
    };
    let labels = values
        .iter()
        .map(|value| value.community)
        .collect::<Vec<_>>();
    assert_eq!(labels, vec![0, 0, 0, 3, 3]);
}

#[test]
fn community_algorithms_find_two_dense_groups() {
    let graph = graph(6, &[(0, 1), (1, 2), (2, 0), (3, 4), (4, 5), (5, 3), (2, 3)]);
    for request in [
        AnalyticsRequest::Louvain(CommunityConfig::default()),
        AnalyticsRequest::Leiden(CommunityConfig::default()),
    ] {
        let AnalyticsOutput::Memberships(values) = execute(&graph, request) else {
            panic!("wrong output");
        };
        assert_eq!(values[0].community, values[1].community);
        assert_eq!(values[1].community, values[2].community);
        assert_eq!(values[3].community, values[4].community);
        assert_eq!(values[4].community, values[5].community);
        assert_ne!(values[0].community, values[3].community);
    }
}

#[test]
fn degree_closeness_and_brandes_match_path_oracle() {
    let graph = graph(3, &[(0, 1), (1, 2)]);
    let AnalyticsOutput::Scores(degree) = execute(
        &graph,
        AnalyticsRequest::Centrality {
            kind: CentralityKind::TotalDegree,
            mode: CentralityMode::Exact,
        },
    ) else {
        panic!("wrong output");
    };
    assert_eq!(
        degree.iter().map(|value| value.value).collect::<Vec<_>>(),
        vec![1.0, 2.0, 1.0]
    );
    let AnalyticsOutput::Scores(closeness) = execute(
        &graph,
        AnalyticsRequest::Centrality {
            kind: CentralityKind::HarmonicCloseness,
            mode: CentralityMode::Exact,
        },
    ) else {
        panic!("wrong output");
    };
    assert!((closeness[0].value - 0.75).abs() < 1.0e-12);
    let AnalyticsOutput::Scores(betweenness) = execute(
        &graph,
        AnalyticsRequest::Centrality {
            kind: CentralityKind::Betweenness,
            mode: CentralityMode::Exact,
        },
    ) else {
        panic!("wrong output");
    };
    assert_eq!(betweenness[1].value, 1.0);
}

#[test]
fn set_similarity_matches_hand_calculation() {
    let graph = graph(4, &[(0, 2), (0, 3), (1, 2)]);
    let AnalyticsOutput::Similarities(values) = execute(
        &graph,
        AnalyticsRequest::Similarity(SimilarityRequest {
            metric: SimilarityMetric::Jaccard,
            pairs: vec![SimilarityPair { left: 0, right: 1 }],
        }),
    ) else {
        panic!("wrong output");
    };
    assert!((values[0] - 0.5).abs() < 1.0e-12);
}

#[test]
fn request_and_deadline_limits_fail_closed() {
    let graph = graph(2, &[(0, 1)]);
    let kernel = NativeGraphAnalytics::new();
    assert!(
        kernel
            .validate(&AnalyticsRequest::PageRank(PageRankConfig {
                damping: 1.0,
                ..PageRankConfig::default()
            }))
            .is_err()
    );
    let mut expired = ResourceBudget::new(2, 0, Deadline::after(Duration::ZERO));
    let error = kernel
        .execute(
            &graph,
            &AnalyticsRequest::WeaklyConnectedComponents,
            &mut expired,
        )
        .unwrap_err();
    assert_eq!(error.code, "DEADLINE_EXCEEDED");
}
