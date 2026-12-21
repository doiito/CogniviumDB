use super::*;

fn stratified() -> DeterministicLayeredGraph {
    DeterministicLayeredGraph::stratified().unwrap()
}

fn fixture(offset: usize, stride: usize) -> Vec<VectorPoint> {
    (0..512)
        .map(|i| {
            let bucket = (i * stride + 512 - offset) % 512;
            VectorPoint {
                tenant: TenantId::parse("tenant-a").unwrap(),
                resource_id: ResourceId::parse(format!("doc-{i:04}")).unwrap(),
                vector: if bucket < 64 {
                    vec![0., 1.]
                } else {
                    vec![1., 0.]
                },
            }
        })
        .collect()
}

#[test]
fn rare_group_reaches_exact_top_ten_under_original_visit_limit() {
    let mut cfg = spec(VectorMetric::Cosine);
    cfg.max_layers = 1;
    cfg.max_neighbors = 8;
    let mut totals = [0, 0];
    for (offset, stride) in [(136, 1), (215, 1), (355, 1), (215, 37)] {
        let points = fixture(offset, stride);
        let expected = points
            .iter()
            .filter(|p| p.vector[1] == 1.)
            .take(10)
            .map(|p| p.resource_id.clone())
            .collect::<Vec<_>>();
        let bytes = algorithm().build(&cfg, &points).unwrap();
        let mut matches = [0, 0];
        for (i, search) in [algorithm(), stratified()].iter().enumerate() {
            let graph = search.open(&cfg, &bytes).unwrap();
            let mut budget = budget();
            let got = graph
                .search(&points[0].tenant, &[0., 1.], 128, 10, &mut budget)
                .unwrap();
            assert_eq!(budget.remaining_candidates(), 10000 - 128);
            matches[i] = got.iter().filter(|id| expected.contains(id)).count();
            totals[i] += matches[i];
            if i == 1 {
                assert_eq!(got, expected);
            }
        }
        eprintln!("offset={offset} stride={stride} overlap={matches:?}");
    }
    assert!(totals[0] < 40);
    assert_eq!(totals[1], 40);
}

#[test]
fn shared_bytes_seed_within_tenant_and_charge_each_point_once() {
    let mut cfg = spec(VectorMetric::L2);
    cfg.max_neighbors = 8;
    let docs = (0..67)
        .flat_map(|i| {
            ["a", "b", "c"].map(move |name| VectorPoint {
                tenant: TenantId::parse(name).unwrap(),
                resource_id: ResourceId::parse(format!("{name}-{i:03}")).unwrap(),
                vector: vec![i as f32, 1.],
            })
        })
        .collect::<Vec<_>>();
    let bytes = stratified().build(&cfg, &docs).unwrap();
    assert_eq!(algorithm().build(&cfg, &docs).unwrap(), bytes);
    let graph = stratified().open(&cfg, &bytes).unwrap();
    let b = TenantId::parse("b").unwrap();
    let q = [40.0, 1.0];
    for visits in [1, 15, 16, 17, 32, 63, 67, 4096, u32::MAX] {
        let mut funds = budget();
        let got = graph.search(&b, &q, visits, 100, &mut funds).unwrap();
        let count = visits.min(67) as usize;
        assert_eq!(got.len(), count);
        assert_eq!(funds.remaining_candidates(), 10000 - count);
        assert!(got.iter().all(|id| id.as_str().starts_with("b-")));
        assert_eq!(got.iter().collect::<BTreeSet<_>>().len(), count);
        if count == 67 {
            let mut exact = (0_i32..67).collect::<Vec<_>>();
            exact.sort_by_key(|i| ((i - 40).abs(), *i));
            assert_eq!(
                got,
                exact
                    .iter()
                    .map(|i| ResourceId::parse(format!("b-{i:03}")).unwrap())
                    .collect::<Vec<_>>()
            );
        }
    }
    let mut few = ResourceBudget::new(2, 0, Deadline::after(Duration::from_secs(5)));
    assert!(
        graph
            .search(&TenantId::parse("z").unwrap(), &q, 64, 1, &mut few)
            .unwrap()
            .is_empty()
    );
    assert_eq!(few.remaining_candidates(), 2);
    assert_eq!(
        graph.search(&b, &q, 64, 1, &mut few).unwrap_err().code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(few.remaining_candidates(), 0);
}

#[test]
fn stratified_requires_tenant_order_even_for_valid_disconnected_tenants() {
    let cfg = spec(VectorMetric::L2);
    let docs = vec![points()[0].clone(), points()[1].clone()];
    let mut graph = codec::decode(&algorithm().build(&cfg, &docs).unwrap()).unwrap();
    graph.nodes.reverse();
    let bytes = codec::encode(&graph).unwrap();
    algorithm().open(&cfg, &bytes).unwrap().verify().unwrap();
    assert_eq!(
        stratified().open(&cfg, &bytes).err().unwrap().code,
        "VECTOR_INDEX_CORRUPT"
    );
}

struct OnlyLast {
    fail: bool,
}
impl cognivium_index_api::CandidateEligibility for OnlyLast {
    fn allows(
        &mut self,
        tenant: &TenantId,
        id: &ResourceId,
        budget: &mut ResourceBudget,
    ) -> Result<bool> {
        assert_eq!(tenant.as_str(), "tenant-b");
        budget.consume_candidates(1)?;
        if id.as_str() == "point-19" && self.fail {
            return Err(StableError::new("BUSINESS", "failed at final candidate"));
        }
        Ok(id.as_str() == "point-19")
    }
}

#[test]
fn filtered_search_charges_denials_and_propagates_late_errors_before_top_k() {
    let cfg = spec(VectorMetric::L2);
    let graph = stratified()
        .open(&cfg, &algorithm().build(&cfg, &points()).unwrap())
        .unwrap();
    for fail in [false, true] {
        let mut funds = budget();
        let result = graph.search_filtered(
            &TenantId::parse("tenant-b").unwrap(),
            &[0., 1.],
            20,
            1,
            &mut OnlyLast { fail },
            &mut funds,
        );
        if fail {
            assert_eq!(result.unwrap_err().code, "BUSINESS");
        } else {
            assert_eq!(result.unwrap()[0].as_str(), "point-19");
        }
        assert_eq!(funds.remaining_candidates(), 10000 - 40);
    }
}
