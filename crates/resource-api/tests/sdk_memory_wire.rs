//! A single response corpus shared by Rust, Python and TypeScript.
use cognivium_resource_api::{
    ManagedWriteResponse, MemoryConsolidationRecord, MemoryFeedbackAdjudicationSearchResponse,
    MemoryFeedbackAdjudicationState, MemoryFeedbackRecord, MemoryFeedbackSearchResponse,
    MemoryRecord, MemorySearchResponse, MemoryTtlReapResponse,
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;

fn round_trip<T: DeserializeOwned + Serialize>(value: &Value) {
    let parsed: T =
        serde_json::from_value(value.clone()).expect("SDK fixture must match Rust wire");
    assert_eq!(serde_json::to_value(parsed).unwrap(), *value);
}

#[test]
fn sdk_memory_response_corpus_matches_current_rust_serialization() {
    let corpus: Value = serde_json::from_str(include_str!(
        "../../../sdk/contract/v1-memory-responses.json"
    ))
    .unwrap();
    assert_eq!(corpus.as_object().unwrap().len(), 14);
    round_trip::<ManagedWriteResponse>(&corpus["managed_write"]);
    round_trip::<Vec<MemoryRecord>>(&corpus["memories"]);
    round_trip::<MemoryRecord>(&corpus["tombstone"]);
    for key in ["search", "search_minimal"] {
        round_trip::<MemorySearchResponse>(&corpus[key]);
    }
    for key in ["ttl", "ttl_minimal"] {
        round_trip::<MemoryTtlReapResponse>(&corpus[key]);
    }
    round_trip::<Vec<MemoryFeedbackRecord>>(&corpus["feedbacks"]);
    for key in ["feedback_search", "feedback_search_minimal"] {
        round_trip::<MemoryFeedbackSearchResponse>(&corpus[key]);
    }
    round_trip::<MemoryFeedbackAdjudicationState>(&corpus["feedback_adjudication_state"]);
    for key in [
        "feedback_adjudication_search",
        "feedback_adjudication_search_minimal",
    ] {
        round_trip::<MemoryFeedbackAdjudicationSearchResponse>(&corpus[key]);
    }
    round_trip::<Vec<MemoryConsolidationRecord>>(&corpus["consolidations"]);
}
