use super::*;

pub(in crate::engine) struct ReviewDirectoryPage {
    rows: GovernedIdRangePage,
    entries: Vec<Entry>,
    scope: Arc<Retained<Scope>>,
    _frame: MemoryReservation,
}
struct Entry {
    stamp: format::Stamp,
    id_len: usize,
}
pub(in crate::engine) struct ReviewLocator<'a> {
    pub id: &'a str,
    pub status: ObservationStatus,
    pub created_at: i64,
    pub commit_seq: u64,
}
impl std::fmt::Debug for ReviewDirectoryPage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReviewDirectoryPage([REDACTED])")
    }
}
impl std::fmt::Debug for ReviewLocator<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReviewLocator([REDACTED])")
    }
}
impl ReviewDirectoryPage {
    pub(in crate::engine) fn rows(&self) -> impl ExactSizeIterator<Item = ReviewLocator<'_>> {
        self.rows
            .rows()
            .iter()
            .zip(&self.entries)
            .map(|(row, entry)| ReviewLocator {
                id: std::str::from_utf8(
                    &row.payload[format::HEADER_BYTES..format::HEADER_BYTES + entry.id_len],
                )
                .expect("validated immutable locator ID"),
                status: match entry.stamp.status {
                    format::Status::Committed => ObservationStatus::Committed,
                    format::Status::ReviewRequired => ObservationStatus::ReviewRequired,
                    format::Status::Rejected => ObservationStatus::Rejected,
                    format::Status::Expired => ObservationStatus::Expired,
                },
                created_at: entry.stamp.created_at,
                commit_seq: entry.stamp.commit_seq,
            })
    }
    pub(in crate::engine) fn processed_ids(&self) -> usize {
        self.rows.processed_ids()
    }
    pub(in crate::engine) fn read(&self) -> StorageReadReceipt {
        self.rows.read()
    }
    pub(in crate::engine) fn snapshot(&self) -> u64 {
        self.scope.head
    }
}
pub(super) fn frame_bytes(rows: usize) -> Result<usize> {
    rows.checked_mul(size_of::<Entry>())
        .and_then(|bytes| bytes.checked_add(size_of::<ReviewDirectoryPage>() + 128))
        .ok_or_else(plan_error)
}
pub(super) fn validate(
    rows: GovernedIdRangePage,
    scope: Arc<Retained<Scope>>,
    previous: &mut Option<format::Key>,
    frame: MemoryReservation,
) -> Result<ReviewDirectoryPage> {
    if rows.rows().len() > scope.max_rows
        || rows.processed_ids() == 0
        || rows.processed_ids() > scope.max_ids
        || rows.rows().len() > rows.processed_ids()
    {
        return Err(corrupt_message(
            "review directory page progress exceeds its request",
        ));
    }
    let mut entries = Vec::new();
    entries
        .try_reserve_exact(scope.max_rows)
        .map_err(|_| memory_error())?;
    let mut bytes = 0usize;
    for row in rows.rows() {
        check(&scope.work)?;
        bytes = bytes
            .checked_add(size_of::<SnapshotRow>())
            .and_then(|n| n.checked_add(row.resource_id.as_str().len()))
            .and_then(|n| n.checked_add(row.type_url.len()))
            .and_then(|n| n.checked_add(row.payload.len()))
            .filter(|n| *n <= scope.max_bytes)
            .ok_or_else(plan_error)?;
        let decoded = format::decode(
            format::Row {
                key: row.resource_id.as_str(),
                type_url: &row.type_url,
                schema_version: row.schema_version,
                commit_seq: row.commit_seq.0,
                payload: &row.payload,
            },
            format::DecodeScope {
                tenant: scope.tenant_digest,
                head: scope.head,
                maximum_payload_bytes: scope.max_payload,
            },
            |id| identity::key_digest(&scope.tenant, ObjectKind::Observation, id).ok(),
        )
        .map_err(|_| corrupt_message("review directory locator is invalid"))?;
        scope
            .range
            .validate_after(row.resource_id.as_str())
            .map_err(|_| corrupt_message("review directory locator is outside its range"))?;
        let key = format::Key::for_entry(
            decoded.stamp.bindings,
            decoded.stamp.status,
            decoded.stamp.created_at,
        );
        if previous.as_ref().is_some_and(|prior| prior >= &key) {
            return Err(corrupt_message(
                "review directory locator order is not strictly increasing",
            ));
        }
        *previous = Some(key);
        entries.push(Entry {
            stamp: decoded.stamp,
            id_len: decoded.id.len(),
        });
    }
    check(&scope.work)?;
    Ok(ReviewDirectoryPage {
        rows,
        entries,
        scope,
        _frame: frame,
    })
}
