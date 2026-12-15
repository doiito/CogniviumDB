use std::time::Duration;

use cognivium_common::Deadline;
use cognivium_types::CommitSeq;

use super::*;

fn edge(tenant: &str, id: &str, from: &str, to: Option<&str>) -> (EdgeKey, EdgeDocument) {
    let vertex = |id: &str| VertexKey {
        tenant: tenant.to_owned(),
        id: id.to_owned(),
    };
    (
        EdgeKey {
            tenant: tenant.to_owned(),
            id: id.to_owned(),
        },
        EdgeDocument {
            source: vertex(from),
            destination: to.map(vertex),
            relationship_type: "link".into(),
            valid_from: 0,
            valid_to: None,
            source_commit: CommitSeq(1),
        },
    )
}

fn budget(candidates: usize, bytes: u64) -> ResourceBudget {
    ResourceBudget::new(candidates, bytes, Deadline::after(Duration::from_secs(1)))
}

fn fixture() -> (BaseData, OverlayData) {
    let mut records = BTreeMap::from([
        edge("t", "seed", "a", Some("b")),
        edge("t", "parallel", "a", Some("b")),
        edge("t", "reverse", "c", Some("a")),
        edge("t", "loop", "c", Some("c")),
        edge("t", "deleted", "a", Some("c")),
        edge("t", "moved", "a", Some("x")),
        edge("t", "chain", "c", Some("d")),
        edge("t", "last", "e", None),
        edge("u", "foreign", "a", Some("b")),
        edge("u", "seed", "a", Some("b")),
    ]);
    for (id, doc) in &mut records {
        match id.id.as_str() {
            "reverse" => doc.valid_to = Some(10),
            "chain" => doc.valid_from = 5,
            "parallel" => doc.relationship_type = "parallel".into(),
            _ => {}
        }
    }
    let mut overlay = OverlayData::empty(CommitSeq(2), records.len() as u64);
    overlay.replace(edge("t", "deleted", "a", None).0, None);
    let (key, doc) = edge("t", "moved", "d", Some("e"));
    overlay.replace(key, Some(doc));
    let (key, doc) = edge("t", "added", "b", None);
    overlay.replace(key, Some(doc));
    (BaseData::build(records).unwrap(), overlay)
}

// Deliberately scan all current documents, independent of either adjacency index.
fn oracle(
    base: &BaseData,
    overlay: &OverlayData,
    query: &TraversalRequest<'_>,
) -> Vec<(String, u32)> {
    let mut docs = base.documents.clone();
    for (key, value) in &overlay.changes {
        if let Some(doc) = value {
            docs.insert(key.clone(), doc.clone());
        } else {
            docs.remove(key);
        }
    }
    docs.retain(|key, doc| key.tenant == query.tenant && doc.visible_at(query.valid_at));
    let mut current: BTreeSet<_> = docs
        .keys()
        .filter(|key| query.seeds.iter().any(|s| s.as_str() == key.id))
        .collect();
    let mut seen = current.clone();
    let mut result = Vec::new();
    for hop in 1..=query.max_hops {
        let mut next = BTreeSet::new();
        for (key, doc) in &docs {
            if seen.contains(key)
                || (!query.relationship_types.is_empty()
                    && !query.relationship_types.contains(&doc.relationship_type))
            {
                continue;
            }
            let touches = current.iter().any(|prior| {
                docs[*prior]
                    .endpoints()
                    .any(|a| doc.endpoints().any(|b| a == b))
            });
            if touches {
                next.insert(key);
                result.push((key.id.clone(), (1.0 / f32::from(hop)).to_bits()));
            }
        }
        seen.extend(next.iter().copied());
        current = next;
    }
    result.truncate(query.limit);
    result
}

#[test]
fn ordered_hops_match_document_scan_for_overlay_direction_time_and_caps() {
    let (base, overlay) = fixture();
    let seeds = ["seed", "seed", "deleted", "missing"].map(|id| ResourceId::parse(id).unwrap());
    let mut cases = 0;
    for types in [BTreeSet::new(), BTreeSet::from(["link".into()])] {
        for valid_at in [-1, 0, 5, 9, 10] {
            for max_hops in [0, 1, 2, 3, 4, 5] {
                for limit in [0, 1, 3, 16] {
                    let query = TraversalRequest {
                        tenant: "t",
                        seeds: &seeds,
                        relationship_types: &types,
                        max_hops,
                        limit,
                        valid_at,
                    };
                    let expected = oracle(&base, &overlay, &query);
                    let actual = traverse(
                        &base,
                        &overlay,
                        &GraphConfig::default(),
                        query,
                        &mut budget(limit, 1 << 20),
                    )
                    .unwrap();
                    assert_eq!(
                        actual
                            .ranked
                            .iter()
                            .map(|(id, score)| (id.as_str().to_owned(), score.to_bits()))
                            .collect::<Vec<_>>(),
                        expected
                    );
                    cases += 1;
                }
            }
        }
    }
    assert_eq!(cases, 240);
    eprintln!("E3 oracle_cases={cases}");
}

#[test]
fn seeds_reference_the_winning_records_and_ignore_hidden_base_entries() {
    let (base, overlay) = fixture();
    let seeds = ["seed", "added", "moved", "deleted", "missing", "moved"]
        .map(|id| ResourceId::parse(id).unwrap());
    let frontier = seed_frontier(
        &base,
        &overlay,
        &TraversalRequest {
            tenant: "t",
            seeds: &seeds,
            relationship_types: &BTreeSet::new(),
            max_hops: 2,
            limit: 8,
            valid_at: 0,
        },
    );
    assert_eq!(frontier.len(), 3);
    for (key, doc) in frontier {
        let (stored, resolved) = if key.id == "seed" {
            base.documents.get_key_value(key).unwrap()
        } else {
            let (id, change) = overlay.changes.get_key_value(key).unwrap();
            (id, change.as_ref().unwrap())
        };
        assert!(std::ptr::eq(key, stored));
        assert!(std::ptr::eq(doc, resolved));
    }
}

#[test]
fn long_self_loops_preserve_duplicate_visits_top_k_and_exact_io() {
    let tenant = "t".repeat(128);
    let mut docs = BTreeMap::new();
    let (seed, doc) = edge(&tenant, "seed", "hub", Some("hub"));
    docs.insert(seed.clone(), doc);
    for i in 0..1024 {
        let (key, doc) = edge(&tenant, &format!("{i:0512}"), "hub", Some("hub"));
        docs.insert(key, doc);
    }
    let base = BaseData::build(docs).unwrap();
    let overlay = OverlayData::empty(CommitSeq(1), 1025);
    let seeds = [ResourceId::parse("seed").unwrap()];
    let types = BTreeSet::new();
    let query = || TraversalRequest {
        tenant: &tenant,
        seeds: &seeds,
        relationship_types: &types,
        max_hops: 1,
        limit: 7,
        valid_at: 0,
    };
    let mut selected = Frontier::new();
    let visited = BTreeSet::from([&seed]);
    let mut copied = 0usize;
    let hub = &base.documents[&seed].source;
    for ordinal in base
        .topology
        .outgoing(hub)
        .iter()
        .chain(base.topology.incoming(hub))
    {
        let key = &base.topology.edge(*ordinal).unwrap().id;
        if key != &seed {
            // Prior insertion cloned both strings before duplicate and limit checks.
            let owned = key.clone();
            assert_ne!(owned.id.as_ptr(), key.id.as_ptr());
            copied += owned.tenant.len() + owned.id.len();
        }
        offer(
            key,
            base.documents.get(key),
            &visited,
            &mut selected,
            &[],
            7,
            7,
            false,
            &types,
            0,
        )
        .unwrap();
    }
    assert_eq!(selected.len(), 7);
    for (&key, &doc) in &selected {
        assert!(std::ptr::eq(
            &base.topology.edge_by_id(key).unwrap().id,
            key
        ));
        assert!(std::ptr::eq(&base.documents[key], doc));
    }
    let bytes = 32 + 2 * 1025 * 4;
    let mut exact = budget(7, bytes);
    let report = traverse(
        &base,
        &overlay,
        &GraphConfig::default(),
        query(),
        &mut exact,
    )
    .unwrap();
    assert_eq!(report.adjacency_visits, 2051);
    assert_eq!(report.reached_hops, 1);
    assert_eq!(report.ranked.len(), 7);
    assert_eq!(report.ranked[6].0.as_str(), format!("{:0512}", 6));
    assert_eq!(exact.remaining_io_bytes(), 0);
    assert_eq!(exact.remaining_candidates(), 7);
    let mut short = budget(7, bytes - 1);
    let err = traverse(
        &base,
        &overlay,
        &GraphConfig::default(),
        query(),
        &mut short,
    )
    .unwrap_err();
    assert_eq!(err.message, "I/O budget exceeded");
    assert_eq!(short.remaining_io_bytes(), 11);
    assert_eq!(copied, 1_310_720);
    let owned = size_of::<EdgeKey>();
    let borrowed = size_of::<(&EdgeKey, &EdgeDocument)>();
    assert!(borrowed < owned);
    eprintln!(
        "E3 old_insertion_bytes={copied} owned_key_bytes={owned} borrowed_entry_bytes={borrowed} visits={} charged_bytes={bytes}",
        report.adjacency_visits
    );
}

#[test]
fn exhausted_candidates_fail_before_the_next_io_flush_and_expired_requests_fail_first() {
    let (base, overlay) = fixture();
    let types = BTreeSet::new();
    let seeds = [ResourceId::parse("seed").unwrap()];
    let query = || TraversalRequest {
        tenant: "t",
        seeds: &seeds,
        relationship_types: &types,
        max_hops: 2,
        limit: 4,
        valid_at: 7,
    };
    let mut none = budget(0, 0);
    let err = traverse(&base, &overlay, &GraphConfig::default(), query(), &mut none).unwrap_err();
    assert_eq!(err.message, "candidate budget exceeded");
    let mut expired = ResourceBudget::new(0, 0, Deadline::after(Duration::ZERO));
    assert_eq!(
        traverse(
            &base,
            &overlay,
            &GraphConfig::default(),
            query(),
            &mut expired
        )
        .unwrap_err()
        .code,
        "DEADLINE_EXCEEDED"
    );
}
