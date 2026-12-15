//! Sparse, WAL-derived query audit locators; no resident audit index.
use super::*;
use cognivium_storage_api::IdRangePageRequest;
use serde::{Deserialize, Serialize};

pub(super) const TYPE_URL: &str = "cognivium.query-audit.locator.v1";
const MAXIMUM_LOCATOR_BYTES: usize = 1024;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(in crate::engine) struct Locator {
    pub(in crate::engine) format_version: u16,
    pub(in crate::engine) tenant_id: String,
    pub(in crate::engine) commit_seq: u64,
    pub(in crate::engine) execution_id: String,
    pub(in crate::engine) page_ordinal: u32,
}

pub(in crate::engine) struct LocatorPage {
    pub(in crate::engine) entries: Vec<Locator>,
    pub(in crate::engine) next_after_seq: Option<u64>,
    pub(in crate::engine) materialized_bytes: usize,
}

fn tenant_digest(tenant: &str) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.query-audit.tenant.v1\0");
    hasher.update(&(tenant.len() as u64).to_le_bytes());
    hasher.update(tenant.as_bytes());
    hasher.finalize().to_hex().to_string()
}

pub(super) fn sequence_key(tenant: &str, seq: u64) -> Result<ResourceId> {
    ResourceId::parse(format!(
        "system:query-audit:1:{}:{seq:020}",
        tenant_digest(tenant)
    ))
    .map_err(|_| corrupt_message("Query audit sequence key is invalid"))
}

pub(super) fn dedup_key(tenant: &str, execution_id: &str, ordinal: u32) -> Result<ResourceId> {
    ResourceId::parse(format!(
        "system:query-audit-dedup:1:{}:{execution_id}:{ordinal:010}",
        tenant_digest(tenant)
    ))
    .map_err(|_| corrupt_message("Query audit deduplication key is invalid"))
}

fn decode(row: &cognivium_storage_api::SnapshotRow, expected_key: &ResourceId) -> Result<Locator> {
    if row.payload.len() > MAXIMUM_LOCATOR_BYTES
        || row.resource_id != *expected_key
        || row.type_url != TYPE_URL
        || row.schema_version != 1
    {
        return Err(corrupt_message(
            "Query audit locator physical envelope differs",
        ));
    }
    let locator: Locator = serde_json::from_slice(&row.payload)
        .map_err(|_| corrupt_message("Query audit locator JSON is invalid"))?;
    if locator.format_version != 1
        || locator.commit_seq == 0
        || row.commit_seq.0 != locator.commit_seq
        || locator.execution_id.len() != 32
        || !locator
            .execution_id
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(corrupt_message("Query audit locator content differs"));
    }
    Ok(locator)
}

pub(super) fn read_dedup(
    reader: &dyn SnapshotReader,
    tenant: &str,
    execution_id: &str,
    ordinal: u32,
    deadline: Option<Deadline>,
) -> Result<Option<(Locator, usize)>> {
    let key = dedup_key(tenant, execution_id, ordinal)?;
    let row = reader
        .get_row_with_payload_limit(
            &key,
            MAXIMUM_LOCATOR_BYTES,
            PointBatchOptions {
                deadline,
                observer: None,
            },
        )
        .map_err(storage_error)?;
    let Some(row) = row else { return Ok(None) };
    let locator = decode(&row, &key)?;
    if locator.tenant_id != tenant
        || locator.execution_id != execution_id
        || locator.page_ordinal != ordinal
    {
        return Err(corrupt_message(
            "Query audit deduplication locator differs from key",
        ));
    }
    Ok(Some((locator, row.payload.len())))
}

pub(super) fn read_page(
    snapshot: &LocalAuthoritySnapshot,
    tenant: &str,
    after_seq: u64,
    through_seq: u64,
    max_rows: usize,
    max_bytes: usize,
    deadline: Deadline,
) -> Result<LocatorPage> {
    if snapshot.requested != snapshot.observed_head
        || after_seq >= through_seq
        || through_seq > snapshot.observed_head
    {
        return Err(Error::InvalidInput(
            "Query audit directory requires a fixed current head and nonempty range".into(),
        ));
    }
    let lower_seq = after_seq
        .checked_add(1)
        .ok_or_else(|| Error::InvalidInput("Query audit cursor exhausted".into()))?;
    let upper_seq = through_seq
        .checked_add(1)
        .ok_or_else(|| Error::InvalidInput("Query audit range exhausted".into()))?;
    let scanned = snapshot
        .objects
        .scan_id_range_page(&IdRangePageRequest {
            lower_inclusive: sequence_key(tenant, lower_seq)?,
            upper_exclusive: sequence_key(tenant, upper_seq)?,
            after: None,
            max_rows,
            max_materialized_bytes: max_bytes,
            deadline: Some(deadline),
            observer: None,
        })
        .map_err(storage_error)?;
    let mut entries = Vec::new();
    entries
        .try_reserve_exact(scanned.rows.len())
        .map_err(|_| Error::Backpressure {
            code: "QUERY_AUDIT_READ_MEMORY".into(),
            message: "Query audit locator allocation failed".into(),
        })?;
    let mut materialized_bytes = 0usize;
    let mut previous = after_seq;
    for row in scanned.rows {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let locator: Locator = serde_json::from_slice(&row.payload)
            .map_err(|_| corrupt_message("Query audit directory JSON is invalid"))?;
        let expected = sequence_key(tenant, locator.commit_seq)?;
        let locator = decode(&row, &expected)?;
        if locator.tenant_id != tenant
            || locator.commit_seq <= previous
            || locator.commit_seq > through_seq
        {
            return Err(corrupt_message(
                "Query audit directory escaped its tenant or sequence range",
            ));
        }
        let (dedup, dedup_bytes) = read_dedup(
            snapshot.objects.as_ref(),
            tenant,
            &locator.execution_id,
            locator.page_ordinal,
            Some(deadline),
        )?
        .ok_or_else(|| corrupt_message("Query audit directory lacks its deduplication row"))?;
        if dedup != locator {
            return Err(corrupt_message(
                "Query audit directory and deduplication row differ",
            ));
        }
        materialized_bytes = materialized_bytes
            .checked_add(row.payload.len())
            .and_then(|value| value.checked_add(dedup_bytes))
            .filter(|value| *value <= max_bytes)
            .ok_or_else(|| Error::Backpressure {
                code: "QUERY_AUDIT_READ_BYTES".into(),
                message: "Query audit locator materialization exceeds request bound".into(),
            })?;
        previous = locator.commit_seq;
        entries.push(locator);
    }
    let next_after_seq = if scanned.next_after.is_some() {
        Some(
            entries
                .last()
                .ok_or_else(|| corrupt_message("Query audit directory cursor has no row"))?
                .commit_seq,
        )
    } else {
        None
    };
    Ok(LocatorPage {
        entries,
        next_after_seq,
        materialized_bytes,
    })
}

pub(super) fn append(
    record: &IntegrationRecord,
    page: &QueryAuditPage,
    authority: &dyn AuthorityReadSnapshot,
    mutations: &mut Vec<Mutation>,
) -> Result<()> {
    super::super::query_audit::validate_envelope(record, page)?;
    if authority.query_audit_duplicate(&record.tenant_id, &page.execution_id, page.page_ordinal)? {
        return Err(corrupt_message(
            "Query audit page repeats a durable execution ordinal",
        ));
    }
    let locator = Locator {
        format_version: 1,
        tenant_id: record.tenant_id.clone(),
        commit_seq: record.commit_seq,
        execution_id: page.execution_id.clone(),
        page_ordinal: page.page_ordinal,
    };
    let payload = serde_json::to_vec(&locator)?;
    if payload.len() > MAXIMUM_LOCATOR_BYTES {
        return Err(corrupt_message("Query audit locator exceeds its bound"));
    }
    let keys = [
        sequence_key(&record.tenant_id, record.commit_seq)?,
        dedup_key(&record.tenant_id, &page.execution_id, page.page_ordinal)?,
    ];
    mutations
        .try_reserve_exact(keys.len())
        .map_err(|_| Error::Backpressure {
            code: "QUERY_AUDIT_INDEX_MEMORY".into(),
            message: "Query audit index allocation failed".into(),
        })?;
    for key in keys {
        mutations.push(Mutation {
            resource_id: key,
            type_url: TYPE_URL.into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: payload.clone(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_common::Result as StableResult;
    use cognivium_storage_api::{
        IdRangePage, SnapshotBatchVisitor, SnapshotRow, StorageReadReceipt,
    };

    struct Rows {
        sequence: SnapshotRow,
        dedup: Option<SnapshotRow>,
    }
    impl SnapshotReader for Rows {
        fn get_row(&self, _: &ResourceId) -> StableResult<Option<SnapshotRow>> {
            panic!("unbounded Query audit point fallback is forbidden")
        }
        fn get_row_with_payload_limit(
            &self,
            id: &ResourceId,
            maximum: usize,
            _: PointBatchOptions,
        ) -> StableResult<Option<SnapshotRow>> {
            Ok(self
                .dedup
                .as_ref()
                .filter(|row| row.resource_id == *id && row.payload.len() <= maximum)
                .cloned())
        }
        fn scan_type_batches(
            &self,
            _: &str,
            _: usize,
            _: &mut SnapshotBatchVisitor<'_>,
        ) -> StableResult<()> {
            panic!("unbounded Query audit scan fallback is forbidden")
        }
        fn scan_id_range_page(&self, _: &IdRangePageRequest) -> StableResult<IdRangePage> {
            Ok(IdRangePage {
                rows: vec![self.sequence.clone()],
                next_after: None,
                read: StorageReadReceipt::default(),
            })
        }
    }

    #[test]
    fn directory_rejects_missing_or_cross_bound_dedup_rows() {
        let tenant = "tenant-a";
        let execution = "0123456789abcdef0123456789abcdef";
        let locator = Locator {
            format_version: 1,
            tenant_id: tenant.into(),
            commit_seq: 11,
            execution_id: execution.into(),
            page_ordinal: 0,
        };
        let payload = serde_json::to_vec(&locator).unwrap();
        let sequence = SnapshotRow {
            resource_id: sequence_key(tenant, 11).unwrap(),
            commit_seq: CommitSeq(11),
            type_url: TYPE_URL.into(),
            schema_version: 1,
            payload: payload.clone(),
        };
        let dedup = SnapshotRow {
            resource_id: dedup_key(tenant, execution, 0).unwrap(),
            ..sequence.clone()
        };
        let root = tempfile::tempdir().unwrap();
        let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
        let mut snapshot = LocalAuthoritySnapshot::capture(&db.storage, 0, 0).unwrap();
        snapshot.requested = 11;
        snapshot.observed_head = 11;
        snapshot.objects = Box::new(Rows {
            sequence: sequence.clone(),
            dedup: Some(dedup.clone()),
        });
        let deadline = Deadline::after(Duration::from_secs(30));
        let page = read_page(&snapshot, tenant, 0, 11, 1, 4096, deadline).unwrap();
        assert_eq!(page.entries, vec![locator.clone()]);
        assert!(page.materialized_bytes >= payload.len() * 2);
        snapshot.objects = Box::new(Rows {
            sequence: sequence.clone(),
            dedup: None,
        });
        assert!(matches!(
            read_page(&snapshot, tenant, 0, 11, 1, 4096, deadline),
            Err(Error::Corruption { .. })
        ));
        let mut foreign = locator.clone();
        foreign.tenant_id = "tenant-b".into();
        snapshot.objects = Box::new(Rows {
            sequence: SnapshotRow {
                payload: serde_json::to_vec(&foreign).unwrap(),
                ..sequence.clone()
            },
            dedup: Some(dedup.clone()),
        });
        assert!(matches!(
            read_page(&snapshot, tenant, 0, 11, 1, 4096, deadline),
            Err(Error::Corruption { .. })
        ));
        snapshot.objects = Box::new(Rows {
            sequence,
            dedup: Some(SnapshotRow {
                commit_seq: CommitSeq(10),
                ..dedup
            }),
        });
        assert!(matches!(
            read_page(&snapshot, tenant, 0, 11, 1, 4096, deadline),
            Err(Error::Corruption { .. })
        ));
    }
}
