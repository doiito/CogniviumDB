//! Actual providers: eligibility must precede every candidate truncation.
use cogniviumdb::model::{EvidenceInput, IndexBuildRequest, ObservationInput, TypedValue};
use cogniviumdb::{
    CandidateBudget, CandidateEligibility, CandidateFilterError, CandidateId, CandidateTenant,
    Database, DatabaseConfig, FrozenClaimIndex, FrozenClaimQuery,
};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};

struct Filter {
    allowed: Option<String>,
    calls: usize,
    failure: bool,
    io: u64,
}
impl CandidateEligibility for Filter {
    fn allows(
        &mut self,
        tenant: &CandidateTenant,
        id: &CandidateId,
        budget: &mut CandidateBudget,
    ) -> Result<bool, CandidateFilterError> {
        assert_eq!(
            tenant.as_str(),
            "tenant-a",
            "foreign tenant reached the filter"
        );
        self.calls += 1;
        budget.consume_candidates(1)?;
        budget.consume_io(self.io)?;
        if self.failure {
            return Err(CandidateFilterError::new("FILTER_READ_FAILED", "fixture"));
        }
        Ok(self
            .allowed
            .as_ref()
            .is_none_or(|value| value == id.as_str()))
    }
}
impl Filter {
    fn only(id: &str) -> Self {
        Self {
            allowed: Some(id.into()),
            calls: 0,
            failure: false,
            io: 0,
        }
    }
}

fn fixture(
    provider: &str,
) -> (
    tempfile::TempDir,
    Arc<Database>,
    FrozenClaimIndex,
    FrozenClaimQuery,
) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut config = DatabaseConfig::new(root);
    config.auto_promote_confidence = 0.0;
    config.min_source_trust = 0.0;
    let db = Arc::new(Database::open(config).unwrap());
    for index in 0..32 {
        let angle = index as f32 * 0.08;
        for tenant in ["tenant-a", "tenant-b"] {
            db.ingest(
                tenant,
                &format!("fixture-{index}"),
                ObservationInput {
                    subject: format!("urn:doc:{index}"),
                    predicate: "urn:contains".into(),
                    object: TypedValue::String(index.to_string()),
                    valid_from: 0,
                    valid_to: None,
                    confidence: 1.0,
                    evidence: EvidenceInput {
                        artifact_id: None,
                        artifact_uri: "fixture://source".into(),
                        content_hash: format!("hash-{index}"),
                        locator: "page=1".into(),
                        trust: 1.0,
                    },
                    text: format!("eligibility137 {}", "ranking ".repeat(index + 1)),
                    embedding: vec![angle.cos(), angle.sin()],
                    context_hash: None,
                    attributes: BTreeMap::new(),
                },
            )
            .unwrap();
        }
    }
    let vector = provider == "builtin.ann";
    let index = if vector {
        "claim-vector"
    } else {
        "claim-fulltext"
    };
    let build = db
        .build_index_generation(
            "system",
            "eligibility-build",
            &IndexBuildRequest {
                index_id: index.into(),
                provider: provider.into(),
                config: if vector {
                    json!({"dimension":2})
                } else {
                    json!({})
                },
            },
        )
        .unwrap();
    let frozen = db
        .frozen_claim_index("tenant-a", index, build.version)
        .unwrap();
    let query = FrozenClaimQuery {
        terms: if vector {
            vec![]
        } else {
            vec!["eligibility137".into()]
        },
        vector: if vector { vec![1.0, 0.0] } else { vec![] },
        limit: 32,
        valid_time: 0,
        max_index_work: 1_000_000,
        max_index_io_bytes: 64 * 1024 * 1024,
        deadline_ms: 1000,
    };
    (dir, db, frozen, query)
}

fn low_rank_eligible(provider: &str) {
    let (_dir, _db, reader, mut query) = fixture(provider);
    let baseline = reader.search(&query).unwrap();
    assert_eq!(baseline.claims.len(), 32);
    let last = baseline.channel.scores.last().unwrap();
    let wanted = last.id.as_str().to_owned();
    let expected_score = last.score.to_bits();
    query.limit = 1;
    let original = reader.search(&query).unwrap();
    assert_ne!(original.channel.scores[0].id.as_str(), wanted);
    let mut filter = Filter::only(&wanted);
    let filtered = reader.search_filtered(&query, &mut filter).unwrap();
    assert_eq!(filtered.channel.scores.len(), 1);
    assert_eq!(filtered.channel.scores[0].id.as_str(), wanted);
    assert_eq!(
        filtered.channel.scores[0].score.to_bits(),
        expected_score,
        "filter must preserve the original corpus statistics and metric"
    );
    assert!(
        filter.calls > 1,
        "eligibility was only applied after truncation"
    );
    assert_eq!(filtered.claims[0].as_ref().unwrap().id, wanted);
    assert!(filtered.tenant_identity_checked);
}

#[test]
fn bm25_eligible_low_rank_survives_top_one() {
    low_rank_eligible("builtin.bm25");
}
#[test]
fn paged_bm25_eligible_low_rank_survives_top_one() {
    low_rank_eligible("builtin.bm25.paged");
}
#[test]
fn ann_eligible_low_rank_survives_navigation_and_rerank_top_one() {
    low_rank_eligible("builtin.ann");
}

#[test]
fn allow_all_preserves_every_native_score_and_reject_all_returns_empty() {
    for provider in ["builtin.bm25", "builtin.bm25.paged", "builtin.ann"] {
        let (_dir, _db, reader, query) = fixture(provider);
        let original = reader.search(&query).unwrap();
        let mut filter = Filter::only("absent");
        filter.allowed = None;
        let all = reader.search_filtered(&query, &mut filter).unwrap();
        let signature = |response: &cogniviumdb::FrozenClaimResponse| {
            response
                .channel
                .scores
                .iter()
                .map(|row| (row.id.as_str().to_owned(), row.score.to_bits()))
                .collect::<Vec<_>>()
        };
        assert_eq!(signature(&all), signature(&original));
        let none = reader
            .search_filtered(&query, &mut Filter::only("absent"))
            .unwrap();
        assert!(none.claims.is_empty());
        assert!(none.channel.scores.is_empty());
        assert!(!none.channel.at_candidate_limit);
    }
}

#[test]
fn eligibility_read_failure_never_turns_into_a_complete_empty_page() {
    for provider in ["builtin.bm25", "builtin.bm25.paged", "builtin.ann"] {
        let (_dir, _db, reader, query) = fixture(provider);
        let mut filter = Filter::only("absent");
        filter.failure = true;
        let error = reader.search_filtered(&query, &mut filter).unwrap_err();
        assert!(error.to_string().contains("FILTER_READ_FAILED"), "{error}");
    }
}

#[test]
fn eligibility_uses_the_original_shared_io_allowance() {
    for provider in ["builtin.bm25", "builtin.bm25.paged", "builtin.ann"] {
        let (_dir, _db, reader, query) = fixture(provider);
        let mut filter = Filter::only("absent");
        filter.io = query.max_index_io_bytes + 1;
        let error = reader.search_filtered(&query, &mut filter).unwrap_err();
        assert!(error.to_string().contains("BUDGET_EXCEEDED"), "{error}");
        assert_eq!(filter.calls, 1);
    }
}
