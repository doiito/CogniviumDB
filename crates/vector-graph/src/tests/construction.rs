use super::*;
use cognivium_index_api::VectorNormalization;
use std::time::Instant;

fn data(n: usize, dimension: usize, tenants: usize) -> Vec<VectorPoint> {
    let mut state = 17_u64;
    (0..n)
        .map(|i| {
            let vector = (0..dimension)
                .map(|k| {
                    state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                    if i % 5 == 0 {
                        // Many exact ties, including at the truncation boundary.
                        f32::from(k == 0)
                    } else {
                        ((state >> 48) as i32 - 32768) as f32 / 32768.
                    }
                })
                .collect();
            VectorPoint {
                tenant: TenantId::parse(format!("t-{}", i % tenants)).unwrap(),
                resource_id: ResourceId::parse(format!("point-{}", i / tenants)).unwrap(),
                vector,
            }
        })
        .collect()
}

fn check(spec: VectorBuildSpec, mut points: Vec<VectorPoint>) {
    let bytes = algorithm().build(&spec, &points).unwrap();
    let mut graph = codec::decode(&bytes).unwrap();
    for i in 0..graph.nodes.len() {
        for layer in 0..=graph.nodes[i].level {
            let old = select_neighbors(&spec, &graph.nodes, i, layer).unwrap();
            assert_eq!(
                graph.nodes[i].neighbors[usize::from(layer)],
                old,
                "{spec:?} node {i} layer {layer}"
            );
            graph.nodes[i].neighbors[usize::from(layer)] = old;
        }
    }
    assert_eq!(codec::encode(&graph).unwrap(), bytes);
    points.reverse();
    assert_eq!(bytes, algorithm().build(&spec, &points).unwrap());
}

#[test]
fn deterministic_neighbors_match_exhaustive_per_node_selection() {
    for metric in [
        VectorMetric::Cosine,
        VectorMetric::L2,
        VectorMetric::L2Squared,
        VectorMetric::InnerProduct,
    ] {
        for (n, tenants, k, layers) in [
            (0, 1, 2, 1),
            (1, 1, 2, 1),
            (2, 1, 2, 4),
            (4, 1, 2, 4),
            (55, 4, 3, 32),
            (103, 1, 16, 12),
            (68, 2, 256, 3),
            (33, 33, 4, 4),
        ] {
            let spec = VectorBuildSpec {
                dimension: 7,
                max_neighbors: k,
                max_layers: layers,
                build_seed: n as u64,
                ..spec(metric)
            };
            check(spec, data(n, 7, tenants));
        }
    }
    check(
        VectorBuildSpec {
            normalization: VectorNormalization::OnWriteAndQuery,
            ..spec(VectorMetric::Cosine)
        },
        data(77, 2, 3),
    );
}

#[test]
fn curved_domains_match_directional_reference() {
    for metric in [VectorMetric::Poincare, VectorMetric::Lorentz] {
        let mut points = data(61, 2, 2);
        for (i, point) in points.iter_mut().enumerate() {
            let t = (i % 13) as f32 / 32.;
            point.vector = if metric == VectorMetric::Poincare {
                vec![t, 0.]
            } else {
                vec![t.cosh(), t.sinh()]
            };
        }
        check(spec(metric), points);
    }
}

#[test]
fn ring_only_still_validates_unselected_pairs_and_entry_identity() {
    let s = VectorBuildSpec {
        max_neighbors: 2,
        max_layers: 1,
        ..spec(VectorMetric::L2)
    };
    let mut points = data(4, 2, 1);
    // The invalid pair lies across the ring. Both self-distances are valid.
    points[0].vector = vec![1.0e19, 0.];
    points[2].vector = vec![-1.0e19, 0.];
    assert_eq!(
        algorithm().build(&s, &points).unwrap_err().code,
        "INVALID_VECTOR"
    );
    let bytes = algorithm().build(&s, &data(4, 2, 1)).unwrap();
    let mut graph = codec::decode(&bytes).unwrap();
    *graph.entries.values_mut().next().unwrap() = 1;
    assert_eq!(graph.verify().unwrap_err().code, "VECTOR_INDEX_CORRUPT");
}

#[test]
#[ignore = "explicit optimized build latency and deterministic artifact comparison"]
fn cosine_build_profile() {
    for (n, dim, tenants) in [(2048, 64, 1), (2048, 64, 64), (512, 1024, 1)] {
        let points = data(n, dim, tenants);
        let s = VectorBuildSpec {
            dimension: dim as u32,
            max_neighbors: 16,
            max_layers: 12,
            ..spec(VectorMetric::Cosine)
        };
        let mut elapsed = Vec::new();
        let mut digest = None;
        for _ in 0..5 {
            let start = Instant::now();
            let bytes = algorithm().build(&s, &points).unwrap();
            elapsed.push(start.elapsed().as_micros());
            let actual = Digest::blake3(&bytes).value;
            assert_eq!(digest.get_or_insert_with(|| actual.clone()), &actual);
        }
        let mut sorted = elapsed.clone();
        sorted.sort_unstable();
        println!(
            "graph n={n} dim={dim} tenants={tenants} digest={} times_us={elapsed:?} median_us={}",
            digest.unwrap(),
            sorted[2]
        );
    }
}
