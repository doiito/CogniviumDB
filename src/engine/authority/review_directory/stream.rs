//! Owned metadata stream. Business authorization belongs to the original Witness.
use super::*;
use cognivium_common::read_observer::ReadOperationObserver;
use cognivium_common::{Retained, SharedResourceBudget, StableError};
use cognivium_storage_api::{
    GovernedIdRangeCursor, GovernedIdRangePage, GovernedIdRangeRequest, SnapshotRow,
    StorageReadReceipt,
};
mod page;
mod proof;
pub(in crate::engine) use page::ReviewDirectoryPage;

pub(in crate::engine) struct ReviewDirectoryRequest<'a> {
    pub tenant: &'a str,
    pub status: ObservationStatus,
    pub first_created_at: i64,
    pub last_created_at: i64,
    pub after: Option<&'a str>,
    pub max_rows: usize,
    pub max_scanned_ids: usize,
    pub max_materialized_bytes: usize,
    pub max_row_payload_bytes: usize,
    pub work: &'a SharedResourceBudget,
    pub memory: &'a SharedMemoryBudget,
    pub observer: Option<ReadOperationObserver>,
}

struct Scope {
    tenant: String,
    tenant_digest: [u8; 32],
    range: format::range::KeyRange,
    head: u64,
    max_rows: usize,
    max_ids: usize,
    max_bytes: usize,
    max_payload: usize,
    work: SharedResourceBudget,
    memory: SharedMemoryBudget,
}
struct State {
    source: Box<dyn GovernedIdRangeCursor>,
    scope: Arc<Retained<Scope>>,
    previous: Option<format::Key>,
    _frame: MemoryReservation,
}
pub(in crate::engine) struct ReviewDirectoryCursor {
    state: Option<State>,
    finished: bool,
}
impl std::fmt::Debug for ReviewDirectoryCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReviewDirectoryCursor([REDACTED])")
    }
}

pub(in crate::engine::authority) fn open(
    snapshot: &dyn SnapshotReader,
    head: u64,
    captured_head: u64,
    request: &ReviewDirectoryRequest<'_>,
) -> Result<ReviewDirectoryCursor> {
    if head != captured_head {
        return Err(Error::InvalidInput(
            "review directory requires a captured current head".into(),
        ));
    }
    if request.tenant.is_empty()
        || request.max_rows == 0
        || request.max_rows > 64
        || request.max_scanned_ids == 0
        || request.max_scanned_ids > 4096
        || request.max_materialized_bytes == 0
        || request.max_row_payload_bytes == 0
        || !request.work.shares_parent_memory(request.memory)
    {
        return Err(Error::InvalidInput(
            "review directory bounds or accounts are invalid".into(),
        ));
    }
    check(request.work)?;
    let digest = tenant_digest(request.tenant);
    let range = format::range::KeyRange::new(
        digest,
        status(request.status),
        request.first_created_at,
        request.last_created_at,
    )
    .map_err(|_| Error::InvalidInput("review directory time range is invalid".into()))?;
    if let Some(after) = request.after {
        range
            .validate_after(after)
            .map_err(|_| Error::InvalidInput("review directory cursor is invalid".into()))?;
    }
    let frame = request
        .memory
        .reserve(size_of::<ReviewDirectoryCursor>() + 128)
        .map_err(work_error)?;
    let scope = Arc::new(
        Retained::try_new(request.memory, request.tenant.len(), || {
            let mut tenant = String::new();
            tenant
                .try_reserve_exact(request.tenant.len())
                .map_err(|_| {
                    StableError::new(
                        "MEMORY_BUDGET_EXCEEDED",
                        "review directory tenant allocation failed",
                    )
                })?;
            tenant.push_str(request.tenant);
            Ok(Scope {
                tenant,
                tenant_digest: digest,
                range,
                head,
                max_rows: request.max_rows,
                max_ids: request.max_scanned_ids,
                max_bytes: request.max_materialized_bytes,
                max_payload: request.max_row_payload_bytes,
                work: request.work.clone(),
                memory: request.memory.clone(),
            })
        })
        .map_err(work_error)?,
    );
    proof::verify(snapshot, head, request)?;
    // Admit the temporary key Strings before cloning them into the provider.
    let _keys = request
        .memory
        .reserve(3 * format::KEY_BYTES + 256)
        .map_err(work_error)?;
    let source = snapshot
        .open_governed_id_range(&GovernedIdRangeRequest {
            lower_inclusive: ResourceId::parse(range.lower_inclusive()).map_err(storage_error)?,
            upper_exclusive: ResourceId::parse(range.upper_exclusive()).map_err(storage_error)?,
            after: request
                .after
                .map(ResourceId::parse)
                .transpose()
                .map_err(storage_error)?,
            max_rows: request.max_rows,
            max_scanned_ids: request.max_scanned_ids,
            max_materialized_bytes: request.max_materialized_bytes,
            max_row_payload_bytes: Some(request.max_row_payload_bytes),
            work: request.work.clone(),
            memory: request.memory.clone(),
            observer: request.observer.clone(),
        })
        .map_err(read_error)?;
    check(request.work)?;
    // An authenticated after key has fixed size and can be retained without a String.
    let previous = request.after.map(format::Key::from_validated_range_key);
    Ok(ReviewDirectoryCursor {
        state: Some(State {
            source,
            scope,
            previous,
            _frame: frame,
        }),
        finished: false,
    })
}

impl ReviewDirectoryCursor {
    pub(in crate::engine) fn next_page(&mut self) -> Result<Option<ReviewDirectoryPage>> {
        if self.finished {
            return Ok(None);
        }
        let mut state = self
            .state
            .take()
            .ok_or_else(|| Error::Conflict("review directory cursor is fenced".into()))?;
        check(&state.scope.work)?;
        let frame = state
            .scope
            .memory
            .reserve(page::frame_bytes(state.scope.max_rows)?)
            .map_err(work_error)?;
        let Some(rows) = state.source.next_page().map_err(read_error)? else {
            check(&state.scope.work)?;
            self.finished = true;
            return Ok(None);
        };
        let page = page::validate(rows, state.scope.clone(), &mut state.previous, frame)?;
        check(&state.scope.work)?;
        self.state = Some(state);
        Ok(Some(page))
    }
}
fn check(work: &SharedResourceBudget) -> Result<()> {
    work.with_budget(|budget| budget.check_deadline())
        .map_err(work_error)
}
fn work_error(error: StableError) -> Error {
    if error.code.contains("DEADLINE") {
        Error::DeadlineExceeded
    } else {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    }
}
fn read_error(error: StableError) -> Error {
    if error.code == "INVALID_RANGE_PAGE" {
        Error::InvalidInput("review directory storage bounds are invalid".into())
    } else if error.code.contains("DEADLINE")
        || error.code == "STORAGE_LIMIT"
        || error.code.starts_with("RESOURCE_BUDGET_")
        || error.code == "MEMORY_BUDGET_EXCEEDED"
    {
        work_error(error)
    } else {
        super::super::read::authority_read_error(error)
    }
}

#[cfg(test)]
mod tests;
