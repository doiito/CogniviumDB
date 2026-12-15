use std::mem::size_of;

use cognivium_common::{Digest, stream_io::DigestWriter};

use super::*;

const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const TREE_ENTRY_UPPER_BYTES: usize = 512;
const HASH_ENTRY_UPPER_BYTES: usize = 512;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SemanticDocumentStatePlan {
    pub document_id: String,
    pub version: u64,
    pub commit_seq: u64,
    pub derived_count: usize,
    pub binding_digest: Digest,
    pub history_bytes: usize,
    pub current_bytes: usize,
}

impl SemanticDocumentStatePlan {
    pub fn total_bytes(&self) -> Result<usize> {
        add(
            self.history_bytes,
            self.current_bytes,
            "semantic document State memory overflows",
        )
    }
}

pub(super) fn plan(
    tenant: &str,
    document: &SemanticDocumentRecord,
    derived: &[DerivedSemanticRecord],
    commit_seq: u64,
) -> Result<SemanticDocumentStatePlan> {
    let binding_digest = binding_digest(tenant, document, derived, commit_seq)?;
    let history_document = document_clone_bytes(document)?;
    let derived_bytes = derived.iter().try_fold(
        vector_bytes::<DerivedSemanticRecord>(derived.len())?,
        |total, record| {
            add(
                total,
                derived_record_clone_bytes(record)?,
                "semantic derived State memory overflows",
            )
        },
    )?;
    let history_bytes = add(
        add(
            history_document,
            derived_bytes,
            "semantic history State memory overflows",
        )?,
        owner_slot_bytes()?,
        "semantic history State memory overflows",
    )?;
    let current_bytes = add(
        document_bytes(document, true)?,
        owner_slot_bytes()?,
        "semantic current State memory overflows",
    )?;
    Ok(SemanticDocumentStatePlan {
        document_id: document.id.clone(),
        version: document.version,
        commit_seq,
        derived_count: derived.len(),
        binding_digest,
        history_bytes,
        current_bytes,
    })
}

fn binding_digest(
    tenant: &str,
    document: &SemanticDocumentRecord,
    derived: &[DerivedSemanticRecord],
    commit_seq: u64,
) -> Result<Digest> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(&mut writer, &(tenant, document, derived, commit_seq))?;
    Ok(Digest::from_blake3_bytes(writer.finish().0))
}

pub(super) fn document_clone_bytes(document: &SemanticDocumentRecord) -> Result<usize> {
    document_bytes(document, false)
}

fn document_bytes(document: &SemanticDocumentRecord, current: bool) -> Result<usize> {
    let mut bytes = allocation_bytes(mul(
        size_of::<SemanticDocumentRecord>(),
        2,
        "semantic document State record overflows",
    )?)?;
    for value in [
        Some(&document.id),
        Some(&document.tenant_id),
        Some(&document.context_hash),
        document.ontology_id.as_ref(),
        document.ontology_digest.as_ref(),
        document.projection_set_id.as_ref(),
        document.projection_digest.as_ref(),
        document.projection_error_code.as_ref(),
    ]
    .into_iter()
    .flatten()
    {
        bytes = add(
            bytes,
            owned_string_bytes(value.len())?,
            "semantic document State strings overflow",
        )?;
    }
    bytes = add(
        bytes,
        cognivium_semantic::json_value_cloned_retained_bytes(&document.source_document)
            .map_err(semantic_error)?,
        "semantic document source State memory overflows",
    )?;
    bytes = add(
        bytes,
        cognivium_semantic::processed_document_cloned_retained_bytes(&document.processed)
            .map_err(semantic_error)?,
        "semantic processed State memory overflows",
    )?;
    bytes = add(
        bytes,
        shape_generations_bytes(&document.shape_generations)?,
        "semantic shape generation State memory overflows",
    )?;
    if current {
        bytes = add(
            bytes,
            add(
                HASH_ENTRY_UPPER_BYTES,
                owned_string_bytes(document.id.len())?,
                "semantic current map entry overflows",
            )?,
            "semantic current map memory overflows",
        )?;
    }
    Ok(bytes)
}

fn shape_generations_bytes(values: &BTreeMap<String, u64>) -> Result<usize> {
    values
        .iter()
        .try_fold(ALLOCATION_OVERHEAD_BYTES, |total, (key, _)| {
            add(
                total,
                add(
                    TREE_ENTRY_UPPER_BYTES,
                    owned_string_bytes(key.len())?,
                    "semantic shape generation entry overflows",
                )?,
                "semantic shape generation map overflows",
            )
        })
}

pub(super) fn derived_record_clone_bytes(record: &DerivedSemanticRecord) -> Result<usize> {
    let mut bytes = allocation_bytes(mul(
        size_of::<DerivedSemanticRecord>(),
        2,
        "semantic derived State record overflows",
    )?)?;
    for value in [
        &record.tenant_id,
        &record.semantic_document_id,
        &record.ontology_id,
    ] {
        bytes = add(
            bytes,
            owned_string_bytes(value.len())?,
            "semantic derived State strings overflow",
        )?;
    }
    add(
        bytes,
        cognivium_semantic::derived_statement_cloned_retained_bytes(&record.statement)
            .map_err(semantic_error)?,
        "semantic derived statement State memory overflows",
    )
}

fn owner_slot_bytes() -> Result<usize> {
    allocation_bytes(mul(
        size_of::<cognivium_common::MemoryReservation>(),
        2,
        "semantic State owner slot overflows",
    )?)
}

fn vector_bytes<T>(len: usize) -> Result<usize> {
    allocation_bytes(mul(
        mul(
            len,
            size_of::<T>(),
            "semantic State vector memory overflows",
        )?,
        2,
        "semantic State vector memory overflows",
    )?)
}

fn owned_string_bytes(len: usize) -> Result<usize> {
    allocation_bytes(mul(len, 2, "semantic State string memory overflows")?)
}

fn allocation_bytes(bytes: usize) -> Result<usize> {
    if bytes == 0 {
        Ok(0)
    } else {
        add(
            bytes,
            ALLOCATION_OVERHEAD_BYTES,
            "semantic State allocation memory overflows",
        )
    }
}

fn add(left: usize, right: usize, message: &str) -> Result<usize> {
    left.checked_add(right)
        .ok_or_else(|| Error::InvalidInput(message.into()))
}

fn mul(left: usize, right: usize, message: &str) -> Result<usize> {
    left.checked_mul(right)
        .ok_or_else(|| Error::InvalidInput(message.into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> (SemanticDocumentRecord, Vec<DerivedSemanticRecord>) {
        let node = serde_json::json!({
            "@id": "urn:employee:1",
            "@type": ["urn:type:Employee"],
            "urn:name": [{"@value": "Ada"}]
        });
        let document = SemanticDocumentRecord {
            id: "employee-1".into(),
            tenant_id: "tenant-a".into(),
            source_document: node.clone(),
            context_hash: "context-hash".into(),
            context_generation: 1,
            processed: cognivium_semantic::ProcessedDocument {
                profile: cognivium_semantic::SEMANTIC_PROFILE.into(),
                context_digest: Digest::blake3(b"context"),
                expanded: node.clone(),
                flattened: vec![node],
                canonical_json: "canonical".into(),
                dataset_digest: Digest::blake3(b"dataset"),
            },
            shape_generations: BTreeMap::from([("people".into(), 1)]),
            ontology_id: Some("people".into()),
            ontology_generation: Some(1),
            ontology_digest: Some("ontology-digest".into()),
            projection_set_id: Some("people-view".into()),
            projection_generation: Some(1),
            projection_digest: Some("projection-digest".into()),
            projection_status: SemanticProjectionStatus::Succeeded,
            projection_error_code: None,
            version: 1,
            system_from: 7,
            system_to: None,
            deleted: false,
        };
        let derived = vec![DerivedSemanticRecord {
            tenant_id: "tenant-a".into(),
            semantic_document_id: "employee-1".into(),
            semantic_document_version: 1,
            ontology_id: "people".into(),
            ontology_generation: 1,
            statement: cognivium_semantic::DerivedStatement {
                statement_id: "statement-1".into(),
                subject: "urn:employee:1".into(),
                predicate: "@type".into(),
                object: serde_json::json!("urn:type:Person"),
                rule: "subclass".into(),
                premises: vec!["premise-1".into()],
                ontology_digest: Digest::blake3(b"ontology"),
            },
            system_from: 7,
            system_to: None,
        }];
        (document, derived)
    }

    #[test]
    fn plan_is_serialization_stable_and_binds_full_durable_content() {
        let (document, derived) = fixture();
        let expected = plan("tenant-a", &document, &derived, 7).unwrap();
        assert!(expected.history_bytes > 0);
        assert!(expected.current_bytes > 0);
        assert_eq!(
            expected.total_bytes().unwrap(),
            expected.history_bytes + expected.current_bytes
        );

        let document: SemanticDocumentRecord =
            serde_json::from_slice(&serde_json::to_vec(&document).unwrap()).unwrap();
        let derived: Vec<DerivedSemanticRecord> =
            serde_json::from_slice(&serde_json::to_vec(&derived).unwrap()).unwrap();
        assert_eq!(plan("tenant-a", &document, &derived, 7).unwrap(), expected);

        assert_ne!(
            plan("tenant-b", &document, &derived, 7)
                .unwrap()
                .binding_digest,
            expected.binding_digest
        );
        let mut changed_document = document.clone();
        changed_document.version = 2;
        assert_ne!(
            plan("tenant-a", &changed_document, &derived, 7)
                .unwrap()
                .binding_digest,
            expected.binding_digest
        );
        let mut changed_derived = derived.clone();
        changed_derived[0].statement.object = serde_json::json!("urn:type:Leader");
        assert_ne!(
            plan("tenant-a", &document, &changed_derived, 7)
                .unwrap()
                .binding_digest,
            expected.binding_digest
        );
        assert_ne!(
            plan("tenant-a", &document, &derived, 8)
                .unwrap()
                .binding_digest,
            expected.binding_digest
        );
    }
}
