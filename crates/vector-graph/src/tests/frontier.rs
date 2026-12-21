//! Original traversal for behavior and performance comparisons only.
use super::*;
use cognivium_index_api::CandidateEligibility;
use std::time::Instant;

impl Graph {
    fn reference_walk(
        &self,
        tenant: &TenantId,
        query: &[f32],
        max_visits: u32,
        limit: u32,
        eligibility: Option<&mut dyn cognivium_index_api::CandidateEligibility>,
        budget: &mut cognivium_common::ResourceBudget,
    ) -> Result<Vec<ResourceId>> {
        let query = prepare_query(&self.spec, query)?;
        if max_visits == 0 || limit == 0 {
            return Err(StableError::new(
                "INVALID_VECTOR_QUERY",
                "positive max_visits and limit are required",
            ));
        }
        let Some(entry) = self.entries.get(tenant) else {
            return Ok(Vec::new());
        };
        let mut current = usize::try_from(*entry).map_err(|_| corrupt())?;
        let mut visits = 1_u32;
        budget.consume_candidates(1)?;
        let mut current_distance = self.distance(&query, current)?;
        let top_layer = self.nodes[current].level;
        for layer in (1..=top_layer).rev() {
            loop {
                let mut best = (current, current_distance);
                for neighbor in &self.nodes[current].neighbors[usize::from(layer)] {
                    if visits >= max_visits {
                        break;
                    }
                    visits += 1;
                    budget.consume_candidates(1)?;
                    let neighbor = usize::try_from(*neighbor).map_err(|_| corrupt())?;
                    let distance = self.distance(&query, neighbor)?;
                    if distance < best.1
                        || (distance == best.1
                            && self.nodes[neighbor].resource_id < self.nodes[best.0].resource_id)
                    {
                        best = (neighbor, distance);
                    }
                }
                if best.0 == current || visits >= max_visits {
                    break;
                }
                current = best.0;
                current_distance = best.1;
            }
            if visits >= max_visits {
                break;
            }
        }

        let mut seen = BTreeSet::from([current]);
        let mut expanded = BTreeSet::new();
        let mut frontier = vec![(current, current_distance)];
        let mut ranked = vec![(current, current_distance)];
        while visits < max_visits {
            frontier.sort_by(|left, right| {
                right.1.total_cmp(&left.1).then_with(|| {
                    self.nodes[right.0]
                        .resource_id
                        .cmp(&self.nodes[left.0].resource_id)
                })
            });
            let Some((candidate, _)) = frontier.pop() else {
                break;
            };
            if !expanded.insert(candidate) {
                continue;
            }
            for neighbor in &self.nodes[candidate].neighbors[0] {
                if visits >= max_visits {
                    break;
                }
                let neighbor = usize::try_from(*neighbor).map_err(|_| corrupt())?;
                if seen.insert(neighbor) {
                    visits += 1;
                    budget.consume_candidates(1)?;
                    let distance = self.distance(&query, neighbor)?;
                    frontier.push((neighbor, distance));
                    ranked.push((neighbor, distance));
                }
            }
        }
        ranked.sort_by(|left, right| {
            left.1.total_cmp(&right.1).then_with(|| {
                self.nodes[left.0]
                    .resource_id
                    .cmp(&self.nodes[right.0].resource_id)
            })
        });
        ranked.dedup_by_key(|value| value.0);
        if let Some(filter) = eligibility {
            let mut kept = Vec::with_capacity(ranked.len().min(limit as usize));
            let ordered = ranked.into_iter().map(|row| {
                Ok((
                    std::borrow::Cow::Borrowed(&self.nodes[row.0].resource_id),
                    row,
                ))
            });
            cognivium_index_api::visit_filtered(
                tenant,
                ordered,
                limit as usize,
                filter,
                budget,
                |_, row, accepted, _| {
                    if accepted {
                        kept.push(row);
                    }
                    Ok(())
                },
            )?;
            ranked = kept;
        } else {
            ranked.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
        }
        Ok(ranked
            .into_iter()
            .map(|(index, _)| self.nodes[index].resource_id.clone())
            .collect())
    }
}

fn graph(metric: VectorMetric, count: usize, width: usize, seed: u64) -> Graph {
    let mut cfg = spec(metric);
    cfg.dimension = width as u32;
    cfg.max_neighbors = 16;
    cfg.build_seed = seed;
    let points = (0..count)
        .map(|i| {
            let key = i - i % 3;
            VectorPoint {
                tenant: TenantId::parse("a").unwrap(),
                resource_id: ResourceId::parse(format!("claim-{i:06}")).unwrap(),
                vector: (0..width)
                    .map(|j| 1. + ((key * 1237 + j * 7919 + j * key * 137) % 1999) as f32 / 97.)
                    .collect(),
            }
        })
        .collect::<Vec<_>>();
    codec::decode(&algorithm().build(&cfg, &points).unwrap()).unwrap()
}

#[derive(Default)]
struct Gate {
    seen: Vec<ResourceId>,
    fail_at: Option<usize>,
}
impl CandidateEligibility for Gate {
    fn allows(
        &mut self,
        tenant: &TenantId,
        id: &ResourceId,
        budget: &mut ResourceBudget,
    ) -> Result<bool> {
        assert_eq!(tenant.as_str(), "a");
        self.seen.push(id.clone());
        budget.consume_candidates(1)?;
        if self.fail_at == Some(self.seen.len()) {
            return Err(StableError::new("LATE", "filter failure"));
        }
        Ok(self.seen.len().is_multiple_of(5))
    }
}

fn compare(graph: &Graph, query: &[f32], visits: u32, limit: u32, filtered: bool) {
    let tenant = TenantId::parse("a").unwrap();
    for work in [visits.saturating_sub(1) as usize, 10000] {
        let mut old = ResourceBudget::new(work, 0, Deadline::after(Duration::from_secs(5)));
        let mut new = old.clone();
        let mut a = Gate::default();
        let mut b = Gate::default();
        let expected = graph.reference_walk(
            &tenant,
            query,
            visits,
            limit,
            if filtered { Some(&mut a) } else { None },
            &mut old,
        );
        let actual = graph.search_eligible(
            &tenant,
            query,
            visits,
            limit,
            if filtered { Some(&mut b) } else { None },
            &mut new,
        );
        assert_eq!(actual.map_err(|e| e.code), expected.map_err(|e| e.code));
        assert_eq!(new.remaining_candidates(), old.remaining_candidates());
        assert_eq!(a.seen, b.seen);
    }
}

#[test]
fn traversal_matches_sorting_with_limits_repeated_vectors_and_nonsequential_ids() {
    for (metric, seed) in [
        (VectorMetric::Cosine, 42),
        (VectorMetric::L2, 7),
        (VectorMetric::InnerProduct, 17),
    ] {
        let mut graph = graph(metric, 97, 8, seed);
        // Opened artifacts need not have IDs ordered like node ordinals.
        for (i, node) in graph.nodes.iter_mut().enumerate() {
            node.resource_id = ResourceId::parse(format!("id-{:03}", (i * 41) % 97)).unwrap();
        }
        graph.entries = entries(&graph.nodes).unwrap();
        graph.lookup = lookup(&graph.nodes).unwrap();
        graph.verify().unwrap();
        let q = vec![2.; 8];
        for visits in [0, 1, 2, 7, 17, 38, 63, 90, 160, 500] {
            for limit in [0, 1, 3, 16, 40, 98] {
                for filter in [true, false] {
                    compare(&graph, &q, visits, limit, filter);
                }
            }
        }
        let mut b = budget();
        assert!(
            graph
                .search(&TenantId::parse("absent").unwrap(), &q, 500, 10, &mut b)
                .unwrap()
                .is_empty()
        );
        assert_eq!(b.remaining_candidates(), 10000);
    }
}

#[test]
fn filtering_after_candidate_prefix_still_observes_late_failure() {
    let graph = graph(VectorMetric::L2, 60, 4, 7);
    let tenant = TenantId::parse("a").unwrap();
    let mut filter = Gate {
        fail_at: Some(19),
        ..Gate::default()
    };
    let err = graph
        .search_filtered(&tenant, &[1.; 4], 500, 4, &mut filter, &mut budget())
        .unwrap_err();
    assert_eq!(err.code, "LATE");
    assert_eq!(filter.seen.len(), 19);
}

#[test]
#[ignore = "release-only frontier timing comparison"]
fn release_frontier_timings() {
    assert!(!std::hint::black_box(cfg!(debug_assertions)));
    let start = Instant::now();
    let graph = graph(VectorMetric::Cosine, 4096, 64, 7);
    let build_us = start.elapsed().as_micros();
    let tenant = TenantId::parse("a").unwrap();
    for filtered in [false, true] {
        let mut timing: [Vec<u128>; 2] = Default::default();
        let mut digest = Digest::blake3(b"");
        for i in 0..13 {
            let q = (0..64)
                .map(|j| 1. + ((i * 31 + j * 13) % 37) as f32)
                .collect::<Vec<_>>();
            let mut reference = None;
            for slot in 0..2 {
                let variant = (i + slot) % 2;
                let mut b = budget();
                let mut gate = Gate::default();
                let filter = filtered.then_some(&mut gate as &mut dyn CandidateEligibility);
                let start = Instant::now();
                let hits = if variant == 0 {
                    graph.reference_walk(&tenant, &q, 4096, 256, filter, &mut b)
                } else {
                    graph.search_eligible(&tenant, &q, 4096, 256, filter, &mut b)
                }
                .unwrap();
                if i > 0 {
                    timing[variant].push(start.elapsed().as_nanos());
                }
                assert_eq!(hits.len(), 256);
                let result = (hits, gate.seen, b.remaining_candidates());
                if let Some(expected) = &reference {
                    assert_eq!(expected, &result);
                } else {
                    let mut bytes = digest.value.as_bytes().to_vec();
                    for id in &result.0 {
                        bytes.extend_from_slice(id.as_str().as_bytes());
                    }
                    digest = Digest::blake3(&bytes);
                    reference = Some(result);
                }
            }
        }
        eprintln!(
            "FRONTIER filtered={filtered} build_us={build_us} digest={} ns={timing:?}",
            digest.value
        );
    }
}
