use std::mem::size_of;
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget, StableError};
use serde::Serialize;

use super::*;

pub(in crate::engine) mod token;
use token::{ENCODED_BYTES, SemanticPageSigner, TokenPosition, token_error};

const MAX_SEMANTIC_PAGE_MEMORY_BYTES: usize = 64 * 1024 * 1024;
const PAGE_OWNER_POLICY_BYTES: usize = 256;
const INPUT_SCRATCH_POLICY_BYTES: usize = 4 * 1024;
const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const CONTAINER_SLOT_MULTIPLIER: usize = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum PageKind {
    Derived = 1,
    Projection = 2,
}

impl PageKind {
    pub(super) const fn from_byte(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::Derived),
            2 => Some(Self::Projection),
            _ => None,
        }
    }
}

/// Trusted embedded identity used only to bind derived semantic continuations.
#[derive(Clone, Copy)]
pub struct SemanticReadScope {
    digest: [u8; 32],
}

impl std::fmt::Debug for SemanticReadScope {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SemanticReadScope { identity: redacted }")
    }
}

impl SemanticReadScope {
    pub fn new(subject: &str, policy_generation: u64, context_digest: [u8; 32]) -> Result<Self> {
        if subject.is_empty() || subject.len() > 128 || policy_generation == 0 {
            return Err(Error::InvalidInput(
                "semantic read identity is invalid".into(),
            ));
        }
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-semantic-read-principal-v1\0");
        hasher.update(&(subject.len() as u64).to_be_bytes());
        hasher.update(subject.as_bytes());
        hasher.update(&policy_generation.to_be_bytes());
        hasher.update(&context_digest);
        Ok(Self {
            digest: *hasher.finalize().as_bytes(),
        })
    }
}

#[derive(Clone, Copy)]
struct PageLimits {
    limit: usize,
    maximum_examined: usize,
    maximum_output_bytes: usize,
}

impl From<&SemanticDerivedPageRequest> for PageLimits {
    fn from(request: &SemanticDerivedPageRequest) -> Self {
        Self {
            limit: request.limit,
            maximum_examined: request.maximum_examined,
            maximum_output_bytes: request.maximum_output_bytes,
        }
    }
}

impl From<&ProjectionRowsPageRequest> for PageLimits {
    fn from(request: &ProjectionRowsPageRequest) -> Self {
        Self {
            limit: request.limit,
            maximum_examined: request.maximum_examined,
            maximum_output_bytes: request.maximum_output_bytes,
        }
    }
}

struct BuiltPage<T> {
    rows: Vec<T>,
    snapshot: u64,
    generation: u64,
    examined: usize,
    continuation: Option<String>,
    owner: cognivium_common::MemoryReservation,
}

impl Database {
    pub(crate) fn reserve_semantic_page_input(
        &self,
        bytes: usize,
    ) -> Result<cognivium_common::MemoryReservation> {
        self.resource_governor
            .retained_memory()
            .reserve(bytes)
            .map_err(page_memory_error)
    }

    pub fn semantic_derived_page(
        &self,
        tenant: &str,
        id: &str,
        scope: &SemanticReadScope,
        request: &SemanticDerivedPageRequest,
    ) -> Result<SemanticDerivedPage<DerivedSemanticRecord>> {
        let deadline = request_deadline(request.deadline_ms)?;
        self.semantic_derived_page_with_deadline(tenant, id, scope, request, deadline)
    }

    pub fn projection_rows_page(
        &self,
        tenant: &str,
        projection_set_id: &str,
        scope: &SchemaReadScope,
        request: &ProjectionRowsPageRequest,
    ) -> Result<ProjectionRowsPage<TypedProjectionRecord>> {
        let deadline = request_deadline(request.deadline_ms)?;
        self.projection_rows_page_with_deadline(tenant, projection_set_id, scope, request, deadline)
    }
}
pub(in crate::engine) trait SemanticStateSource {
    fn page_memory(&self) -> &SharedMemoryBudget;
    fn with_semantic_state<T>(
        &self,
        deadline: Deadline,
        read: impl FnOnce(&State) -> Result<T>,
    ) -> Result<T>;
}

pub(in crate::engine) trait SemanticPageSource: SemanticStateSource {
    fn page_signer(&self) -> &SemanticPageSigner;

    fn semantic_derived_page_with_deadline(
        &self,
        tenant: &str,
        id: &str,
        scope: &SemanticReadScope,
        request: &SemanticDerivedPageRequest,
        deadline: Deadline,
    ) -> Result<SemanticDerivedPage<DerivedSemanticRecord>> {
        request.validate()?;
        validate_identity(tenant, id)?;
        let memory = self.page_memory().child(MAX_SEMANTIC_PAGE_MEMORY_BYTES);
        let _scratch = reserve_input_scratch(&memory, tenant, id, request.continuation.as_deref())?;
        let position = request
            .continuation
            .as_deref()
            .map(|value| self.page_signer().decode(value, tenant, id, &scope.digest))
            .transpose()?;
        validate_position(
            position,
            PageKind::Derived,
            PageLimits::from(request),
            request.snapshot_seq,
        )?;
        check_deadline(deadline)?;
        self.with_semantic_state(deadline, |state| {
            let (snapshot, upper, next) = if let Some(position) = position {
                if position.snapshot > state.commit_seq
                    || position.upper > state.semantic.derived_semantics.len()
                {
                    return Err(token_error());
                }
                (position.snapshot, position.upper, position.next)
            } else {
                let snapshot = request.snapshot_seq.unwrap_or(state.commit_seq);
                if snapshot > state.commit_seq {
                    return Err(Error::InvalidInput(
                        "snapshot is newer than durable head".into(),
                    ));
                }
                if !document_visible(state, tenant, id, snapshot, deadline)? {
                    return Err(Error::NotFound);
                }
                (snapshot, state.semantic.derived_semantics.len(), 0)
            };
            let built = build_page(
                &state.semantic.derived_semantics,
                PageKind::Derived,
                tenant,
                id,
                &scope.digest,
                snapshot,
                0,
                upper,
                next,
                PageLimits::from(request),
                deadline,
                &memory,
                self.page_signer(),
                |record| visible_derived(record, tenant, id, snapshot),
                semantic_state_memory::derived_record_clone_bytes,
            )?;
            Ok(SemanticDerivedPage::new(
                built.rows,
                built.snapshot,
                built.examined,
                built.continuation,
                built.owner,
            ))
        })
    }

    fn projection_rows_page_with_deadline(
        &self,
        tenant: &str,
        projection_set_id: &str,
        scope: &SchemaReadScope,
        request: &ProjectionRowsPageRequest,
        deadline: Deadline,
    ) -> Result<ProjectionRowsPage<TypedProjectionRecord>> {
        request.validate()?;
        validate_identity(tenant, projection_set_id)?;
        let memory = self.page_memory().child(MAX_SEMANTIC_PAGE_MEMORY_BYTES);
        let _scratch = reserve_input_scratch(
            &memory,
            tenant,
            projection_set_id,
            request.continuation.as_deref(),
        )?;
        let position = request
            .continuation
            .as_deref()
            .map(|value| {
                self.page_signer()
                    .decode(value, tenant, projection_set_id, scope.digest())
            })
            .transpose()?;
        validate_position(
            position,
            PageKind::Projection,
            PageLimits::from(request),
            request.generation,
        )?;
        check_deadline(deadline)?;
        self.with_semantic_state(deadline, |state| {
            let (snapshot, generation, upper, next) = if let Some(position) = position {
                if position.snapshot > state.commit_seq
                    || position.upper > state.semantic.projection_rows.len()
                {
                    return Err(token_error());
                }
                (
                    position.snapshot,
                    position.generation,
                    position.upper,
                    position.next,
                )
            } else {
                let generation = request
                    .generation
                    .or_else(|| {
                        state
                            .semantic
                            .active_projection_sets
                            .get(&(tenant.to_owned(), projection_set_id.to_owned()))
                            .copied()
                    })
                    .ok_or(Error::NotFound)?;
                (
                    state.commit_seq,
                    generation,
                    state.semantic.projection_rows.len(),
                    0,
                )
            };
            if !state.semantic.projection_sets.contains_key(&(
                tenant.to_owned(),
                projection_set_id.to_owned(),
                generation,
            )) {
                return Err(Error::NotFound);
            }
            let built = build_page(
                &state.semantic.projection_rows,
                PageKind::Projection,
                tenant,
                projection_set_id,
                scope.digest(),
                snapshot,
                generation,
                upper,
                next,
                PageLimits::from(request),
                deadline,
                &memory,
                self.page_signer(),
                |record| {
                    visible_projection_row(record, tenant, projection_set_id, generation, snapshot)
                },
                semantic_projection_build::typed_projection_record_clone_bytes,
            )?;
            Ok(ProjectionRowsPage::new(
                built.rows,
                built.snapshot,
                built.generation,
                built.examined,
                built.continuation,
                built.owner,
            ))
        })
    }
}

impl SemanticPageSource for Database {
    fn page_signer(&self) -> &SemanticPageSigner {
        &self.semantic_page_signer
    }
}

impl SemanticStateSource for Database {
    fn page_memory(&self) -> &SharedMemoryBudget {
        self.resource_governor.retained_memory()
    }

    fn with_semantic_state<T>(
        &self,
        deadline: Deadline,
        read: impl FnOnce(&State) -> Result<T>,
    ) -> Result<T> {
        let state = self.state.read().map_err(lock_error)?;
        check_deadline(deadline)?;
        read(&state)
    }
}

#[allow(clippy::too_many_arguments)]
fn build_page<T: Clone + Serialize>(
    records: &[T],
    kind: PageKind,
    tenant: &str,
    resource: &str,
    scope: &[u8; 32],
    snapshot: u64,
    generation: u64,
    upper: usize,
    next: usize,
    limits: PageLimits,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
    signer: &SemanticPageSigner,
    visible: impl Fn(&T) -> bool,
    clone_bytes: impl Fn(&T) -> Result<usize>,
) -> Result<BuiltPage<T>> {
    if next > upper || upper > records.len() {
        return Err(token_error());
    }
    let mut selected = [usize::MAX; MAX_SEMANTIC_PAGE_ROWS];
    let mut count = 0_usize;
    let mut examined = 0_usize;
    let mut row_wire_bytes = 0_usize;
    let mut row_clone_bytes = 0_usize;
    let mut cursor = next;
    let mut work = ResourceBudget::new(limits.maximum_examined, 0, deadline);
    while cursor < upper && count < limits.limit && examined < limits.maximum_examined {
        work.consume_candidates(1).map_err(work_error)?;
        let index = cursor;
        cursor += 1;
        examined += 1;
        let record = records.get(index).ok_or_else(page_contract_error)?;
        if !visible(record) {
            if envelope_bytes(
                kind,
                row_wire_bytes,
                count,
                snapshot,
                generation,
                examined,
                (cursor < upper).then_some(ENCODED_BYTES),
            )? > limits.maximum_output_bytes
            {
                cursor = index;
                examined -= 1;
                if count == 0 {
                    return Err(Error::InvalidInput(
                        "maximum_output_bytes cannot fit the semantic page envelope".into(),
                    ));
                }
                break;
            }
            continue;
        }
        let record_wire_bytes = crate::wire_json::encoded_len(record)?;
        let next_wire_bytes = row_wire_bytes
            .checked_add(record_wire_bytes)
            .ok_or_else(page_memory_size_error)?;
        let continuation = (cursor < upper).then_some(ENCODED_BYTES);
        if envelope_bytes(
            kind,
            next_wire_bytes,
            count + 1,
            snapshot,
            generation,
            examined,
            continuation,
        )? > limits.maximum_output_bytes
        {
            cursor = index;
            examined -= 1;
            if count == 0 {
                return Err(Error::InvalidInput(
                    "maximum_output_bytes cannot fit the next semantic row".into(),
                ));
            }
            break;
        }
        row_clone_bytes = row_clone_bytes
            .checked_add(clone_bytes(record).map_err(|_| page_memory_size_error())?)
            .ok_or_else(page_memory_size_error)?;
        if row_clone_bytes > MAX_SEMANTIC_PAGE_MEMORY_BYTES {
            return Err(page_limit_error());
        }
        selected[count] = index;
        row_wire_bytes = next_wire_bytes;
        count += 1;
    }
    check_deadline(deadline)?;
    let continuation_bytes = (cursor < upper).then_some(ENCODED_BYTES);
    if envelope_bytes(
        kind,
        row_wire_bytes,
        count,
        snapshot,
        generation,
        examined,
        continuation_bytes,
    )? > limits.maximum_output_bytes
    {
        return Err(page_contract_message(
            "semantic page envelope exceeded its admitted output bound",
        ));
    }
    let response_bytes = response_memory_bytes::<T>(count, row_clone_bytes, continuation_bytes)?;
    if response_bytes > MAX_SEMANTIC_PAGE_MEMORY_BYTES {
        return Err(page_limit_error());
    }
    let owner = memory.reserve(response_bytes).map_err(page_memory_error)?;
    let mut rows = Vec::new();
    rows.try_reserve_exact(count)
        .map_err(|_| page_allocation_error())?;
    if container_retained_bytes::<T>(rows.capacity())? > container_upper_bytes::<T>(count)? {
        return Err(page_contract_message(
            "semantic page row capacity exceeded its admitted upper bound",
        ));
    }
    for index in selected.into_iter().take(count) {
        check_deadline(deadline)?;
        let record = records.get(index).ok_or_else(page_contract_error)?;
        if !visible(record) {
            return Err(page_contract_message(
                "semantic page visibility changed while rows were cloned",
            ));
        }
        rows.push(record.clone());
    }
    if rows.len() != count {
        return Err(page_contract_message(
            "semantic page row count changed while rows were cloned",
        ));
    }
    let continuation = if cursor < upper {
        Some(signer.encode(
            TokenPosition {
                kind,
                snapshot,
                generation,
                upper,
                next: cursor,
                limit: limits.limit,
                maximum_examined: limits.maximum_examined,
                maximum_output_bytes: limits.maximum_output_bytes,
            },
            tenant,
            resource,
            scope,
        )?)
    } else {
        None
    };
    if continuation.as_ref().map(String::len) != continuation_bytes {
        return Err(page_contract_message(
            "semantic page continuation length changed",
        ));
    }
    check_deadline(deadline)?;
    Ok(BuiltPage {
        rows,
        snapshot,
        generation,
        examined,
        continuation,
        owner,
    })
}

fn document_visible(
    state: &State,
    tenant: &str,
    id: &str,
    snapshot: u64,
    deadline: Deadline,
) -> Result<bool> {
    for record in &state.semantic.semantic_document_versions {
        check_deadline(deadline)?;
        if record.tenant_id == tenant
            && record.id == id
            && record.system_from <= snapshot
            && record.system_to.is_none_or(|end| snapshot < end)
            && !record.deleted
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn visible_derived(record: &DerivedSemanticRecord, tenant: &str, id: &str, snapshot: u64) -> bool {
    record.tenant_id == tenant
        && record.semantic_document_id == id
        && record.system_from <= snapshot
        && record.system_to.is_none_or(|end| snapshot < end)
}

fn visible_projection_row(
    record: &TypedProjectionRecord,
    tenant: &str,
    projection_set_id: &str,
    generation: u64,
    snapshot: u64,
) -> bool {
    record.tenant_id == tenant
        && record.projection_set_id == projection_set_id
        && record.projection_generation == generation
        && record.system_from <= snapshot
        && record.system_to.is_none_or(|end| snapshot < end)
}

fn validate_position(
    position: Option<TokenPosition>,
    kind: PageKind,
    limits: PageLimits,
    selector: Option<u64>,
) -> Result<()> {
    if position.is_some_and(|position| {
        position.kind != kind
            || position.limit != limits.limit
            || position.maximum_examined != limits.maximum_examined
            || position.maximum_output_bytes != limits.maximum_output_bytes
            || selector.is_some_and(|value| {
                value
                    != if kind == PageKind::Derived {
                        position.snapshot
                    } else {
                        position.generation
                    }
            })
    }) {
        return Err(token_error());
    }
    Ok(())
}

fn validate_identity(tenant: &str, resource: &str) -> Result<()> {
    if tenant.is_empty() || tenant.len() > 1024 || resource.is_empty() || resource.len() > 1024 {
        return Err(Error::InvalidInput(
            "semantic page tenant or resource identity is invalid".into(),
        ));
    }
    Ok(())
}

fn request_deadline(deadline_ms: u64) -> Result<Deadline> {
    if !(1..=30_000).contains(&deadline_ms) {
        return Err(Error::InvalidInput(
            "semantic page deadline is invalid".into(),
        ));
    }
    Ok(Deadline::after(Duration::from_millis(deadline_ms)))
}

fn reserve_input_scratch(
    memory: &SharedMemoryBudget,
    tenant: &str,
    resource: &str,
    continuation: Option<&str>,
) -> Result<cognivium_common::MemoryReservation> {
    let bytes = tenant
        .len()
        .checked_add(resource.len())
        .and_then(|bytes| bytes.checked_mul(8))
        .and_then(|bytes| bytes.checked_add(continuation.map_or(0, str::len).checked_mul(2)?))
        .and_then(|bytes| bytes.checked_add(INPUT_SCRATCH_POLICY_BYTES))
        .ok_or_else(page_memory_size_error)?;
    memory.reserve(bytes).map_err(page_memory_error)
}

fn envelope_bytes(
    kind: PageKind,
    row_bytes: usize,
    rows: usize,
    snapshot: u64,
    generation: u64,
    examined: usize,
    continuation_bytes: Option<usize>,
) -> Result<usize> {
    let separators = rows.saturating_sub(1);
    let mut bytes = b"{\"rows\":["
        .len()
        .checked_add(row_bytes)
        .and_then(|bytes| bytes.checked_add(separators))
        .and_then(|bytes| bytes.checked_add(b"],\"snapshot_seq\":".len()))
        .and_then(|bytes| bytes.checked_add(decimal_bytes(snapshot)))
        .ok_or_else(page_memory_size_error)?;
    if kind == PageKind::Projection {
        bytes = bytes
            .checked_add(b",\"generation\":".len())
            .and_then(|bytes| bytes.checked_add(decimal_bytes(generation)))
            .ok_or_else(page_memory_size_error)?;
    }
    bytes
        .checked_add(b",\"examined\":".len())
        .and_then(|bytes| bytes.checked_add(decimal_bytes(examined as u64)))
        .and_then(|bytes| bytes.checked_add(b",\"continuation\":".len()))
        .and_then(|bytes| {
            bytes.checked_add(continuation_bytes.map_or(4, |length| length.saturating_add(2)))
        })
        .and_then(|bytes| bytes.checked_add(1))
        .ok_or_else(page_memory_size_error)
}

fn decimal_bytes(value: u64) -> usize {
    if value == 0 {
        1
    } else {
        usize::try_from(value.ilog10()).unwrap_or(usize::MAX) + 1
    }
}

fn response_memory_bytes<T>(
    rows: usize,
    clone_bytes: usize,
    continuation_bytes: Option<usize>,
) -> Result<usize> {
    let continuation = continuation_bytes.map_or(Ok(0), |length| {
        length
            .checked_mul(2)
            .ok_or_else(page_memory_size_error)
            .and_then(allocation_bytes)
    })?;
    clone_bytes
        .checked_add(container_upper_bytes::<T>(rows)?)
        .and_then(|bytes| bytes.checked_add(continuation))
        .and_then(|bytes| bytes.checked_add(PAGE_OWNER_POLICY_BYTES))
        .ok_or_else(page_memory_size_error)
}

fn container_upper_bytes<T>(count: usize) -> Result<usize> {
    count
        .checked_mul(size_of::<T>())
        .and_then(|bytes| bytes.checked_mul(CONTAINER_SLOT_MULTIPLIER))
        .ok_or_else(page_memory_size_error)
        .and_then(allocation_bytes)
}

fn container_retained_bytes<T>(capacity: usize) -> Result<usize> {
    capacity
        .checked_mul(size_of::<T>())
        .ok_or_else(page_memory_size_error)
        .and_then(allocation_bytes)
}

fn allocation_bytes(bytes: usize) -> Result<usize> {
    if bytes == 0 {
        Ok(0)
    } else {
        bytes
            .checked_add(ALLOCATION_OVERHEAD_BYTES)
            .ok_or_else(page_memory_size_error)
    }
}

fn check_deadline(deadline: Deadline) -> Result<()> {
    deadline.check().map_err(|_| Error::DeadlineExceeded)
}

fn work_error(error: StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else {
        Error::Backpressure {
            code: "SEMANTIC_PAGE_WORK".into(),
            message: error.message,
        }
    }
}

pub(in crate::engine) fn page_memory_error(error: StableError) -> Error {
    Error::Backpressure {
        code: "SEMANTIC_PAGE_MEMORY".into(),
        message: error.message,
    }
}

fn page_memory_size_error() -> Error {
    Error::Backpressure {
        code: "SEMANTIC_PAGE_MEMORY".into(),
        message: "semantic page memory size exceeds address space".into(),
    }
}

fn page_allocation_error() -> Error {
    Error::Backpressure {
        code: "SEMANTIC_PAGE_MEMORY".into(),
        message: "semantic page allocation failed".into(),
    }
}

fn page_limit_error() -> Error {
    Error::Backpressure {
        code: "SEMANTIC_PAGE_MEMORY".into(),
        message: "semantic page exceeds the 64 MiB operation limit".into(),
    }
}

fn page_contract_error() -> Error {
    page_contract_message("semantic page source index changed during one State read snapshot")
}

fn page_contract_message(reason: &str) -> Error {
    Error::Corruption {
        offset: 0,
        reason: reason.into(),
    }
}

#[cfg(test)]
mod tests;
