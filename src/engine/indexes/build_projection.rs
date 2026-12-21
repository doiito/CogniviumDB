//! Build inputs are selected by both logical identity and the concrete provider.
use super::*;

pub(super) fn claim_deltas(state: &State, descriptor: &IndexDescriptor) -> Result<Vec<IndexDelta>> {
    let fields = match (descriptor.id.as_str(), descriptor.provider.as_str()) {
        ("claim-fulltext", "builtin.bm25") => Payload::Text,
        ("claim-vector", "builtin.ann") => Payload::Vector,
        _ => Payload::All,
    };
    state
        .knowledge
        .claims
        .values()
        .filter(|claim| matches!(claim.status, ClaimStatus::Verified | ClaimStatus::Contested))
        .map(|claim| fields.project(claim, state.commit_seq))
        .collect()
}

#[derive(Clone, Copy)]
enum Payload {
    All,
    Text,
    Vector,
}

impl Payload {
    fn project(self, claim: &Claim, seq: u64) -> Result<IndexDelta> {
        if matches!(self, Self::All) {
            return claim_index_delta(claim, seq, DeltaOperation::Upsert);
        }
        let tenant = TenantId::parse(&claim.tenant_id).map_err(index_error)?;
        let resource_id = ResourceId::parse(&claim.id).map_err(index_error)?;
        // Preserve validation performed by the general graph projection even
        // when this builder never stores links or graph data.
        ResourceId::parse(&claim.subject).map_err(index_error)?;
        if let Some(id) = claim.object.resource_id() {
            ResourceId::parse(id).map_err(index_error)?;
        }
        Ok(IndexDelta {
            commit_seq: CommitSeq(seq),
            tenant,
            resource_id,
            operation: DeltaOperation::Upsert,
            fields: BTreeMap::new(),
            ordered_fields: BTreeMap::new(),
            text: matches!(self, Self::Text)
                .then(|| sparse_generation::claim_search_text(claim))
                .transpose()?,
            vector: (matches!(self, Self::Vector) && !claim.embedding.is_empty())
                .then(|| claim.embedding.clone()),
            prior_vector_presence: None,
            links: Vec::new(),
            graph: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_index_api::memory::index_deltas_memory_bytes;

    fn fixture() -> State {
        let mut state = State {
            commit_seq: 20,
            ..Default::default()
        };
        for i in 0..12 {
            let id = format!("row-{i:02}");
            let claim = Claim {
                id: id.clone(),
                tenant_id: format!("tenant-{}", i % 2),
                subject: format!("subject:{i}"),
                predicate: "描述".into(),
                object: match i % 3 {
                    0 => TypedValue::Resource(format!("asset-{i}")),
                    1 => TypedValue::Json(serde_json::json!({"值":i})),
                    _ => TypedValue::String("中文".into()),
                },
                status: match i % 4 {
                    0 => ClaimStatus::Proposed,
                    1 => ClaimStatus::Contested,
                    _ => ClaimStatus::Verified,
                },
                valid_from: 0,
                valid_to: None,
                system_from: i + 1,
                system_to: None,
                evidence_ids: Vec::new(),
                confidence: 1.0,
                text: format!("检索词-{id}"),
                embedding: if i == 1 {
                    Vec::new()
                } else {
                    vec![0.125 + i as f32; 1024]
                },
                observation_id: format!("observation:{i}"),
                attributes: BTreeMap::new(),
                superseded_by: None,
            };
            state.knowledge.claims.insert(id, claim);
        }
        state
    }

    fn descriptor(db: &Database, name: &str, provider: &str, config: &[u8]) -> IndexDescriptor {
        let provider = ProviderId::parse(provider).unwrap();
        let registered = db.index_registry.provider(&provider).unwrap();
        IndexDescriptor {
            id: IndexId::parse(name).unwrap(),
            provider,
            domain: Domain::Claim,
            capabilities: registered.capabilities(),
            format: FormatVersion { major: 1, minor: 0 },
            generation: Generation(1),
            config_digest: registered.validate(config).unwrap(),
        }
    }

    fn compare(name: &str, id: &str, config: &[u8]) {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
        let desc = descriptor(&db, name, id, config);
        let provider = db.index_registry.provider(&desc.provider).unwrap();
        let state = fixture();
        let full = state
            .knowledge
            .claims
            .values()
            .filter(|c| matches!(c.status, ClaimStatus::Verified | ClaimStatus::Contested))
            .map(|c| claim_index_delta(c, state.commit_seq, DeltaOperation::Upsert).unwrap())
            .collect::<Vec<_>>();
        let narrow = claim_deltas(&state, &desc).unwrap();
        assert_eq!(narrow.len(), 9);
        let build = |rows: &[IndexDelta]| {
            let mut builder = provider.create(desc.clone(), config).unwrap();
            builder.ingest(rows).unwrap();
            let output = builder.finish().unwrap();
            output.index.verify().unwrap();
            assert!(!output.artifact_files.is_empty());
            (output.index.watermark(), output.artifact_files)
        };
        assert_eq!(build(&full), build(&narrow));
        let before = index_deltas_memory_bytes(&full).unwrap();
        let after = index_deltas_memory_bytes(&narrow).unwrap();
        eprintln!(
            "projection {id} rows={} owned={before}->{after}",
            full.len()
        );
        assert!(after < before);
        for (a, b) in full.iter().zip(&narrow) {
            assert_eq!(
                (&a.tenant, &a.resource_id, a.commit_seq, a.operation),
                (&b.tenant, &b.resource_id, b.commit_seq, b.operation)
            );
            assert!(
                b.fields.is_empty()
                    && b.ordered_fields.is_empty()
                    && b.links.is_empty()
                    && b.graph.is_none()
            );
            if id == "builtin.bm25" {
                assert_eq!(a.text, b.text);
                assert!(b.vector.is_none());
            } else {
                assert_eq!(a.vector, b.vector);
                assert!(b.text.is_none());
            }
        }
        assert!(claim_deltas(&State::default(), &desc).unwrap().is_empty());
        for destination in [false, true] {
            let mut state = fixture();
            let row = state.knowledge.claims.get_mut("row-03").unwrap();
            if destination {
                row.object = TypedValue::Resource(String::new())
            } else {
                row.subject.clear()
            }
            assert!(claim_deltas(&state, &desc).is_err());
        }
    }

    #[test]
    fn bm25_omits_vectors_preserving_exact_artifacts() {
        compare("claim-fulltext", "builtin.bm25", b"{}");
    }

    #[test]
    fn ann_omits_text_preserving_exact_artifacts() {
        compare("claim-vector", "builtin.ann", br#"{"dimension":1024}"#);
    }

    #[test]
    fn fallback_projection_keeps_all_payloads() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
        let desc = descriptor(&db, "claim-current", "builtin.memory.hybrid", b"{}");
        let state = fixture();
        let items = claim_deltas(&state, &desc).unwrap();
        assert_eq!(items.len(), 9);
        assert!(
            items
                .iter()
                .all(|row| row.graph.is_some() && row.text.is_some() && !row.fields.is_empty())
        );
        assert_eq!(items.iter().filter(|r| r.vector.is_some()).count(), 8);
    }
}
