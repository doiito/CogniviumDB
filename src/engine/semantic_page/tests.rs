use std::time::Duration;

use serde::Serialize;

use super::*;

#[derive(Clone, Debug, Serialize)]
struct Row {
    id: u64,
    visible: bool,
    payload: String,
}

fn row(id: u64, visible: bool) -> Row {
    Row {
        id,
        visible,
        payload: format!("row-{id}"),
    }
}

fn limits(limit: usize, maximum_examined: usize) -> PageLimits {
    PageLimits {
        limit,
        maximum_examined,
        maximum_output_bytes: 2 * 1024,
    }
}

fn deadline() -> Deadline {
    Deadline::after(Duration::from_secs(1))
}

#[test]
fn sparse_pages_advance_with_frozen_upper_and_owned_rows() {
    let signer = SemanticPageSigner::default();
    let memory = SharedMemoryBudget::new(MAX_SEMANTIC_PAGE_MEMORY_BYTES * 2);
    let scope = [7_u8; 32];
    let mut rows = vec![
        row(0, false),
        row(1, false),
        row(2, true),
        row(3, false),
        row(4, true),
    ];
    let first = build_page(
        &rows,
        PageKind::Derived,
        "tenant-a",
        "document-a",
        &scope,
        11,
        0,
        5,
        0,
        limits(1, 2),
        deadline(),
        &memory,
        &signer,
        |value| value.visible,
        |_| Ok(128),
    )
    .unwrap();
    assert!(first.rows.is_empty());
    assert_eq!(first.examined, 2);
    let token = first.continuation.as_deref().unwrap();
    let position = signer
        .decode(token, "tenant-a", "document-a", &scope)
        .unwrap();
    assert_eq!(position.next, 2);
    assert_eq!(position.upper, 5);
    let page = SemanticDerivedPage::new(
        first.rows,
        first.snapshot,
        first.examined,
        first.continuation,
        first.owner,
    );
    assert!(page.memory_bytes() > 0);
    assert_eq!(page.rows().len(), 0);
    assert_eq!(page.snapshot_seq(), 11);
    assert_eq!(page.examined(), 2);
    assert!(page.continuation().is_some());
    assert_eq!(
        serde_json::to_value(&page).unwrap()["rows"],
        serde_json::json!([])
    );
    assert_eq!(memory.usage().used, page.memory_bytes());
    drop(page);
    assert_eq!(memory.usage().used, 0);

    rows.push(row(5, true));
    let second = build_page(
        &rows,
        PageKind::Derived,
        "tenant-a",
        "document-a",
        &scope,
        position.snapshot,
        0,
        position.upper,
        position.next,
        limits(1, 2),
        deadline(),
        &memory,
        &signer,
        |value| value.visible,
        |_| Ok(128),
    )
    .unwrap();
    assert_eq!(second.rows.len(), 1);
    assert_eq!(second.rows[0].id, 2);
    assert_eq!(second.examined, 1);
    let position = signer
        .decode(
            second.continuation.as_deref().unwrap(),
            "tenant-a",
            "document-a",
            &scope,
        )
        .unwrap();
    assert_eq!(position.next, 3);
    assert_eq!(position.upper, 5);
    drop(second);
    assert_eq!(memory.usage().used, 0);

    let third = build_page(
        &rows,
        PageKind::Derived,
        "tenant-a",
        "document-a",
        &scope,
        position.snapshot,
        0,
        position.upper,
        position.next,
        limits(1, 2),
        deadline(),
        &memory,
        &signer,
        |value| value.visible,
        |_| Ok(128),
    )
    .unwrap();
    assert_eq!(third.rows.len(), 1);
    assert_eq!(third.rows[0].id, 4);
    assert!(third.continuation.is_none());
    drop(third);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn projection_page_serializes_frozen_generation_and_refunds_owner() {
    let signer = SemanticPageSigner::default();
    let memory = SharedMemoryBudget::new(MAX_SEMANTIC_PAGE_MEMORY_BYTES);
    let rows = vec![row(1, true), row(2, true)];
    let built = build_page(
        &rows,
        PageKind::Projection,
        "tenant-a",
        "people",
        &[3_u8; 32],
        19,
        4,
        rows.len(),
        0,
        limits(2, 2),
        deadline(),
        &memory,
        &signer,
        |value| value.visible,
        |_| Ok(128),
    )
    .unwrap();
    let page = ProjectionRowsPage::new(
        built.rows,
        built.snapshot,
        built.generation,
        built.examined,
        built.continuation,
        built.owner,
    );
    assert_eq!(page.rows().len(), 2);
    assert_eq!(page.snapshot_seq(), 19);
    assert_eq!(page.generation(), 4);
    assert_eq!(page.examined(), 2);
    assert!(page.continuation().is_none());
    let value = serde_json::to_value(&page).unwrap();
    assert_eq!(value["snapshot_seq"], 19);
    assert_eq!(value["generation"], 4);
    assert_eq!(value["examined"], 2);
    assert!(page.memory_bytes() > 0);
    assert_eq!(memory.usage().used, page.memory_bytes());
    drop(page);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn continuation_binds_every_read_dimension_and_process_epoch() {
    let signer = SemanticPageSigner::default();
    let position = TokenPosition {
        kind: PageKind::Projection,
        snapshot: 22,
        generation: 3,
        upper: 100,
        next: 9,
        limit: 4,
        maximum_examined: 17,
        maximum_output_bytes: 4096,
    };
    let token = signer
        .encode(position, "tenant-a", "people", &[5_u8; 32])
        .unwrap();
    assert_eq!(token.len(), ENCODED_BYTES);
    assert!(!token.contains('='));
    assert_eq!(
        signer
            .decode(&token, "tenant-a", "people", &[5_u8; 32])
            .unwrap(),
        position
    );
    for (limits, selector) in [
        (
            PageLimits {
                limit: 5,
                maximum_examined: 17,
                maximum_output_bytes: 4096,
            },
            Some(3),
        ),
        (
            PageLimits {
                limit: 4,
                maximum_examined: 18,
                maximum_output_bytes: 4096,
            },
            Some(3),
        ),
        (
            PageLimits {
                limit: 4,
                maximum_examined: 17,
                maximum_output_bytes: 8192,
            },
            Some(3),
        ),
        (limits(4, 17), Some(4)),
    ] {
        assert!(matches!(
            validate_position(Some(position), PageKind::Projection, limits, selector),
            Err(Error::CodedConflict { ref code, .. }) if code == "SEMANTIC_PAGE_CURSOR"
        ));
    }
    for (tenant, resource, scope) in [
        ("tenant-b", "people", [5_u8; 32]),
        ("tenant-a", "other", [5_u8; 32]),
        ("tenant-a", "people", [6_u8; 32]),
    ] {
        assert!(matches!(
            signer.decode(&token, tenant, resource, &scope),
            Err(Error::CodedConflict { ref code, .. }) if code == "SEMANTIC_PAGE_CURSOR"
        ));
    }
    assert!(matches!(
        SemanticPageSigner::default().decode(&token, "tenant-a", "people", &[5_u8; 32]),
        Err(Error::CodedConflict { ref code, .. }) if code == "SEMANTIC_PAGE_CURSOR"
    ));
    let mut modified = token.into_bytes();
    modified[10] = if modified[10] == b'A' { b'B' } else { b'A' };
    assert!(matches!(
        signer.decode(
            std::str::from_utf8(&modified).unwrap(),
            "tenant-a",
            "people",
            &[5_u8; 32]
        ),
        Err(Error::CodedConflict { ref code, .. }) if code == "SEMANTIC_PAGE_CURSOR"
    ));
}

#[test]
fn limits_output_memory_and_deadline_fail_closed_without_residue() {
    SemanticDerivedPageRequest::default().validate().unwrap();
    ProjectionRowsPageRequest::default().validate().unwrap();
    for value in [
        serde_json::json!({"limit":0}),
        serde_json::json!({"limit":65}),
        serde_json::json!({"maximum_examined":0}),
        serde_json::json!({"maximum_examined":MAX_SEMANTIC_PAGE_EXAMINED + 1}),
        serde_json::json!({"maximum_output_bytes":2047}),
        serde_json::json!({"deadline_ms":30001}),
        serde_json::json!({"continuation":""}),
    ] {
        assert!(
            serde_json::from_value::<SemanticDerivedPageRequest>(value)
                .unwrap()
                .validate()
                .is_err()
        );
    }
    assert!(serde_json::from_str::<SemanticDerivedPageRequest>("{\"unknown\":1}").is_err());

    let signer = SemanticPageSigner::default();
    let large = vec![Row {
        id: 1,
        visible: true,
        payload: "x".repeat(3_000),
    }];
    let memory = SharedMemoryBudget::new(MAX_SEMANTIC_PAGE_MEMORY_BYTES);
    assert!(matches!(
        build_page(
            &large,
            PageKind::Derived,
            "tenant-a",
            "document-a",
            &[1_u8; 32],
            1,
            0,
            1,
            0,
            limits(1, 1),
            deadline(),
            &memory,
            &signer,
            |value| value.visible,
            |_| Ok(3_128),
        ),
        Err(Error::InvalidInput(ref message))
            if message == "maximum_output_bytes cannot fit the next semantic row"
    ));
    assert_eq!(memory.usage().used, 0);
    assert!(matches!(
        build_page(
            &[row(1, true)],
            PageKind::Derived,
            "tenant-a",
            "document-a",
            &[1_u8; 32],
            1,
            0,
            1,
            0,
            limits(1, 1),
            Deadline::after(Duration::ZERO),
            &memory,
            &signer,
            |value| value.visible,
            |_| Ok(128),
        ),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(memory.usage().used, 0);

    let calibration = SharedMemoryBudget::new(MAX_SEMANTIC_PAGE_MEMORY_BYTES);
    let built = build_page(
        &[row(1, true)],
        PageKind::Derived,
        "tenant-a",
        "document-a",
        &[1_u8; 32],
        1,
        0,
        1,
        0,
        limits(1, 1),
        deadline(),
        &calibration,
        &signer,
        |value| value.visible,
        |_| Ok(128),
    )
    .unwrap();
    let required = built.owner.bytes();
    drop(built);
    let short = SharedMemoryBudget::new(required - 1);
    assert!(matches!(
        build_page(
            &[row(1, true)],
            PageKind::Derived,
            "tenant-a",
            "document-a",
            &[1_u8; 32],
            1,
            0,
            1,
            0,
            limits(1, 1),
            deadline(),
            &short,
            &signer,
            |value| value.visible,
            |_| Ok(128),
        ),
        Err(Error::Backpressure { ref code, .. }) if code == "SEMANTIC_PAGE_MEMORY"
    ));
    assert_eq!(short.usage().used, 0);
}

#[test]
fn projection_visibility_is_bitemporal_at_the_frozen_snapshot() {
    let open = TypedProjectionRecord {
        tenant_id: "tenant-a".into(),
        semantic_document_id: "doc".into(),
        semantic_document_version: 1,
        projection_set_id: "people".into(),
        projection_generation: 2,
        row: cognivium_semantic::ProjectedRow {
            row_id: "row".into(),
            canonical_node_id: "urn:row".into(),
            rule_id: "rule".into(),
            target_kind: "entity".into(),
            fields: BTreeMap::new(),
            canonical_dataset_digest: Digest::blake3(b"dataset"),
            ontology_digest: None,
            projection_digest: Digest::blake3(b"projection"),
        },
        system_from: 5,
        system_to: Some(12),
    };
    assert!(visible_projection_row(&open, "tenant-a", "people", 2, 11));
    assert!(!visible_projection_row(&open, "tenant-a", "people", 2, 12));
    assert!(!visible_projection_row(&open, "tenant-a", "people", 1, 11));
}
