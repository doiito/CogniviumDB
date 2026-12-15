use std::mem::size_of;
use std::ops::Bound::{Excluded, Included};
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget, StableError};
use serde::Serialize;

use super::semantic_page::SemanticStateSource;
use super::*;

pub(in crate::engine) mod token;
use token::SchemaPageSigner;
use token::{TokenPosition, token_error};

const MAX_SCHEMA_PAGE_MEMORY_BYTES: usize = 64 * 1024 * 1024;
const PAGE_OWNER_POLICY_BYTES: usize = 256;
const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const CONTAINER_SLOT_MULTIPLIER: usize = 2;
// Covers allocator slack and the fixed tuple/PageKey shells used to construct
// BTree range bounds. Variable tenant and continuation storage is charged
// separately below.
const RANGE_SCRATCH_POLICY_BYTES: usize = 4 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum SchemaKind {
    Context = 1,
    ShapeSet = 2,
    Ontology = 3,
    ProjectionSet = 4,
}

impl SchemaKind {
    pub(super) const fn from_byte(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::Context),
            2 => Some(Self::ShapeSet),
            3 => Some(Self::Ontology),
            4 => Some(Self::ProjectionSet),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct PageKey {
    pub(super) id: String,
    pub(super) generation: u64,
}

impl PageKey {
    fn context(content_hash: &str) -> Self {
        Self {
            id: content_hash.to_owned(),
            generation: 0,
        }
    }

    fn generation(id: &str, generation: u64) -> Self {
        Self {
            id: id.to_owned(),
            generation,
        }
    }
}

/// Trusted embedded identity used only to bind opaque schema continuations.
#[derive(Clone, Copy)]
pub struct SchemaReadScope {
    digest: [u8; 32],
}

impl std::fmt::Debug for SchemaReadScope {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SchemaReadScope { identity: redacted }")
    }
}

impl SchemaReadScope {
    pub fn new(subject: &str, policy_generation: u64, context_digest: [u8; 32]) -> Result<Self> {
        if subject.is_empty() || subject.len() > 128 || policy_generation == 0 {
            return Err(Error::InvalidInput(
                "schema read identity is invalid".into(),
            ));
        }
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-schema-read-principal-v1\0");
        hasher.update(&(subject.len() as u64).to_be_bytes());
        hasher.update(subject.as_bytes());
        hasher.update(&policy_generation.to_be_bytes());
        hasher.update(&context_digest);
        Ok(Self {
            digest: *hasher.finalize().as_bytes(),
        })
    }

    pub(super) const fn digest(&self) -> &[u8; 32] {
        &self.digest
    }
}

impl Database {
    pub(crate) fn reserve_schema_page_input(
        &self,
        bytes: usize,
    ) -> Result<cognivium_common::MemoryReservation> {
        self.resource_governor
            .retained_memory()
            .reserve(bytes)
            .map_err(page_memory_error)
    }

    pub fn context_page(
        &self,
        tenant: &str,
        scope: &SchemaReadScope,
        request: &SchemaPageRequest,
    ) -> Result<SchemaPage<ContextRecord>> {
        let deadline = request_deadline(request)?;
        self.context_page_with_deadline(tenant, scope, request, deadline)
    }

    pub fn shape_set_page(
        &self,
        tenant: &str,
        scope: &SchemaReadScope,
        request: &SchemaPageRequest,
    ) -> Result<SchemaPage<ShapeSetRecord>> {
        let deadline = request_deadline(request)?;
        self.shape_set_page_with_deadline(tenant, scope, request, deadline)
    }

    pub fn ontology_page(
        &self,
        tenant: &str,
        scope: &SchemaReadScope,
        request: &SchemaPageRequest,
    ) -> Result<SchemaPage<OntologyRecord>> {
        let deadline = request_deadline(request)?;
        self.ontology_page_with_deadline(tenant, scope, request, deadline)
    }

    pub fn projection_set_page(
        &self,
        tenant: &str,
        scope: &SchemaReadScope,
        request: &SchemaPageRequest,
    ) -> Result<SchemaPage<ProjectionSetRecord>> {
        let deadline = request_deadline(request)?;
        self.projection_set_page_with_deadline(tenant, scope, request, deadline)
    }
}

impl SchemaPageSource for Database {
    fn schema_signer(&self) -> &SchemaPageSigner {
        &self.schema_page_signer
    }
}

pub(in crate::engine) trait SchemaPageSource: SemanticStateSource {
    fn schema_signer(&self) -> &SchemaPageSigner;

    fn context_page_with_deadline(
        &self,
        tenant: &str,
        scope: &SchemaReadScope,
        request: &SchemaPageRequest,
        deadline: Deadline,
    ) -> Result<SchemaPage<ContextRecord>> {
        request.validate()?;
        validate_tenant(tenant)?;
        let memory = self.page_memory().child(MAX_SCHEMA_PAGE_MEMORY_BYTES);
        let _scratch = reserve_range_scratch(&memory, tenant, request)?;
        let position = decode_position(
            self.schema_signer(),
            SchemaKind::Context,
            tenant,
            scope,
            request,
            &memory,
        )?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        self.with_semantic_state(deadline, |state| {
            let revision = state.semantic.schema_catalog_revision();
            validate_snapshot(position.as_ref(), SchemaKind::Context, request, revision)?;
            let contexts = &state.semantic.contexts;
            if let Some(position) = position {
                let after = (tenant.to_owned(), position.after.id.clone());
                let upper = (tenant.to_owned(), position.upper.id.clone());
                if !contexts.contains_key(&after) || !contexts.contains_key(&upper) {
                    return Err(token_error());
                }
                build_page(
                    contexts.range((Excluded(after), Included(upper))),
                    position.upper,
                    revision,
                    SchemaKind::Context,
                    tenant,
                    scope,
                    request,
                    deadline,
                    &memory,
                    self.schema_signer(),
                    |key| PageKey::context(&key.1),
                    context_registration_memory::context_record_clone_bytes,
                )
            } else {
                let lower = (tenant.to_owned(), String::new());
                let tenant_end = (tenant_successor(tenant)?, String::new());
                let Some((upper, _)) = contexts
                    .range((Included(lower.clone()), Excluded(tenant_end.clone())))
                    .next_back()
                else {
                    return empty_page(revision, request.maximum_output_bytes, &memory);
                };
                let upper = PageKey::context(&upper.1);
                build_page(
                    contexts.range((Included(lower), Excluded(tenant_end))),
                    upper,
                    revision,
                    SchemaKind::Context,
                    tenant,
                    scope,
                    request,
                    deadline,
                    &memory,
                    self.schema_signer(),
                    |key| PageKey::context(&key.1),
                    context_registration_memory::context_record_clone_bytes,
                )
            }
        })
    }

    fn shape_set_page_with_deadline(
        &self,
        tenant: &str,
        scope: &SchemaReadScope,
        request: &SchemaPageRequest,
        deadline: Deadline,
    ) -> Result<SchemaPage<ShapeSetRecord>> {
        self.generation_page_with_deadline(
            SchemaKind::ShapeSet,
            tenant,
            scope,
            request,
            deadline,
            |state| &state.semantic.shape_sets,
            shape_set_registration_memory::shape_set_record_clone_bytes,
        )
    }

    fn ontology_page_with_deadline(
        &self,
        tenant: &str,
        scope: &SchemaReadScope,
        request: &SchemaPageRequest,
        deadline: Deadline,
    ) -> Result<SchemaPage<OntologyRecord>> {
        self.generation_page_with_deadline(
            SchemaKind::Ontology,
            tenant,
            scope,
            request,
            deadline,
            |state| &state.semantic.ontologies,
            ontology_registration_memory::ontology_record_clone_bytes,
        )
    }

    fn projection_set_page_with_deadline(
        &self,
        tenant: &str,
        scope: &SchemaReadScope,
        request: &SchemaPageRequest,
        deadline: Deadline,
    ) -> Result<SchemaPage<ProjectionSetRecord>> {
        self.generation_page_with_deadline(
            SchemaKind::ProjectionSet,
            tenant,
            scope,
            request,
            deadline,
            |state| &state.semantic.projection_sets,
            projection_set_registration_memory::projection_set_record_clone_bytes,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn generation_page_with_deadline<T: Clone + Serialize>(
        &self,
        kind: SchemaKind,
        tenant: &str,
        scope: &SchemaReadScope,
        request: &SchemaPageRequest,
        deadline: Deadline,
        catalog: impl for<'state> Fn(&'state State) -> &'state BTreeMap<(String, String, u64), T>,
        clone_bytes: impl Fn(&T) -> Result<usize>,
    ) -> Result<SchemaPage<T>> {
        request.validate()?;
        validate_tenant(tenant)?;
        let memory = self.page_memory().child(MAX_SCHEMA_PAGE_MEMORY_BYTES);
        let _scratch = reserve_range_scratch(&memory, tenant, request)?;
        let position =
            decode_position(self.schema_signer(), kind, tenant, scope, request, &memory)?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        self.with_semantic_state(deadline, |state| {
            let revision = state.semantic.schema_catalog_revision();
            validate_snapshot(position.as_ref(), kind, request, revision)?;
            let catalog = catalog(state);
            if let Some(position) = position {
                let after = (
                    tenant.to_owned(),
                    position.after.id.clone(),
                    position.after.generation,
                );
                let upper = (
                    tenant.to_owned(),
                    position.upper.id.clone(),
                    position.upper.generation,
                );
                if !catalog.contains_key(&after) || !catalog.contains_key(&upper) {
                    return Err(token_error());
                }
                build_page(
                    catalog.range((Excluded(after), Included(upper))),
                    position.upper,
                    revision,
                    kind,
                    tenant,
                    scope,
                    request,
                    deadline,
                    &memory,
                    self.schema_signer(),
                    |key| PageKey::generation(&key.1, key.2),
                    clone_bytes,
                )
            } else {
                let lower = (tenant.to_owned(), String::new(), 0);
                let tenant_end = (tenant_successor(tenant)?, String::new(), 0);
                let Some((upper, _)) = catalog
                    .range((Included(lower.clone()), Excluded(tenant_end.clone())))
                    .next_back()
                else {
                    return empty_page(revision, request.maximum_output_bytes, &memory);
                };
                let upper = PageKey::generation(&upper.1, upper.2);
                build_page(
                    catalog.range((Included(lower), Excluded(tenant_end))),
                    upper,
                    revision,
                    kind,
                    tenant,
                    scope,
                    request,
                    deadline,
                    &memory,
                    self.schema_signer(),
                    |key| PageKey::generation(&key.1, key.2),
                    clone_bytes,
                )
            }
        })
    }
}

fn decode_position(
    signer: &SchemaPageSigner,
    kind: SchemaKind,
    tenant: &str,
    scope: &SchemaReadScope,
    request: &SchemaPageRequest,
    memory: &SharedMemoryBudget,
) -> Result<Option<TokenPosition>> {
    request
        .continuation
        .as_deref()
        .map(|token| signer.decode(token, tenant, &scope.digest, memory))
        .transpose()
        .and_then(|position| {
            if position.as_ref().is_some_and(|position| {
                position.kind != kind
                    || position.limit != request.limit
                    || position.maximum_output_bytes != request.maximum_output_bytes
            }) {
                Err(token_error())
            } else {
                Ok(position)
            }
        })
}

#[allow(clippy::too_many_arguments)]
fn build_page<'a, K: Ord + 'a, T: Clone + Serialize + 'a, I, F, C>(
    entries: I,
    upper: PageKey,
    revision: u64,
    kind: SchemaKind,
    tenant: &str,
    scope: &SchemaReadScope,
    request: &SchemaPageRequest,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
    signer: &SchemaPageSigner,
    key_of: F,
    clone_bytes: C,
) -> Result<SchemaPage<T>>
where
    I: Iterator<Item = (&'a K, &'a T)> + Clone,
    F: Fn(&K) -> PageKey,
    C: Fn(&T) -> Result<usize>,
{
    let mut work = ResourceBudget::new(request.limit, 0, deadline);
    let mut count = 0_usize;
    let mut examined = 0_usize;
    let mut row_wire_bytes = 0_usize;
    let mut row_clone_bytes = 0_usize;
    let mut last = None;
    for (key, record) in entries.clone().take(request.limit) {
        work.consume_candidates(1).map_err(work_error)?;
        examined += 1;
        let key = key_of(key);
        if key > upper || last.as_ref().is_some_and(|previous| &key <= previous) {
            return Err(page_contract_error(
                "schema page range is not strictly ordered",
            ));
        }
        let record_wire_bytes = crate::wire_json::encoded_len(record)?;
        let next_wire_bytes = row_wire_bytes
            .checked_add(record_wire_bytes)
            .ok_or_else(page_memory_size_error)?;
        let token_bytes = (key < upper)
            .then(|| SchemaPageSigner::encoded_len(&upper, &key))
            .transpose()?;
        let output_upper = envelope_upper_bytes(
            next_wire_bytes,
            count + 1,
            revision,
            request.limit,
            token_bytes,
        )?;
        if output_upper > request.maximum_output_bytes {
            if count == 0 {
                return Err(Error::InvalidInput(
                    "maximum_output_bytes cannot fit the next schema record".into(),
                ));
            }
            break;
        }
        row_clone_bytes = row_clone_bytes
            .checked_add(clone_bytes(record)?)
            .ok_or_else(page_memory_size_error)?;
        row_wire_bytes = next_wire_bytes;
        count += 1;
        last = Some(key);
    }
    deadline.check().map_err(|_| Error::DeadlineExceeded)?;
    let continuation_bytes = last
        .as_ref()
        .filter(|after| **after < upper)
        .map(|after| SchemaPageSigner::encoded_len(&upper, after))
        .transpose()?;
    let response_bytes = response_memory_bytes::<T>(count, row_clone_bytes, continuation_bytes)?;
    if response_bytes > MAX_SCHEMA_PAGE_MEMORY_BYTES {
        return Err(page_limit_error());
    }
    let owner = memory.reserve(response_bytes).map_err(page_memory_error)?;
    let mut rows = Vec::new();
    rows.try_reserve_exact(count)
        .map_err(|_| page_allocation_error())?;
    if container_retained_bytes::<T>(rows.capacity())? > container_upper_bytes::<T>(count)? {
        return Err(page_contract_error(
            "schema page row capacity exceeded its admitted upper bound",
        ));
    }
    let mut cloned_last = None;
    for (key, record) in entries.take(count) {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let key = key_of(key);
        if cloned_last
            .as_ref()
            .is_some_and(|previous| &key <= previous)
        {
            return Err(page_contract_error(
                "schema page range changed while rows were cloned",
            ));
        }
        rows.push(record.clone());
        cloned_last = Some(key);
    }
    if rows.len() != count || cloned_last != last {
        return Err(page_contract_error(
            "schema page changed while rows were cloned",
        ));
    }
    let continuation = last
        .filter(|after| *after < upper)
        .map(|after| {
            signer.encode(
                &TokenPosition {
                    kind,
                    revision,
                    limit: request.limit,
                    maximum_output_bytes: request.maximum_output_bytes,
                    upper,
                    after,
                },
                tenant,
                &scope.digest,
                memory,
            )
        })
        .transpose()?;
    if continuation.as_ref().map(String::len) != continuation_bytes {
        return Err(page_contract_error(
            "schema page continuation length changed",
        ));
    }
    deadline.check().map_err(|_| Error::DeadlineExceeded)?;
    Ok(SchemaPage::new(
        rows,
        revision,
        examined,
        continuation,
        owner,
    ))
}

fn empty_page<T>(
    revision: u64,
    maximum_output_bytes: usize,
    memory: &SharedMemoryBudget,
) -> Result<SchemaPage<T>> {
    if envelope_upper_bytes(0, 0, revision, 0, None)? > maximum_output_bytes {
        return Err(Error::InvalidInput(
            "maximum_output_bytes cannot fit the schema page envelope".into(),
        ));
    }
    Ok(SchemaPage::new(
        Vec::new(),
        revision,
        0,
        None,
        memory.reserve(0).map_err(page_memory_error)?,
    ))
}

fn validate_snapshot(
    position: Option<&TokenPosition>,
    kind: SchemaKind,
    request: &SchemaPageRequest,
    revision: u64,
) -> Result<()> {
    if position.is_some_and(|position| {
        position.kind != kind
            || position.revision != revision
            || position.limit != request.limit
            || position.maximum_output_bytes != request.maximum_output_bytes
    }) {
        return Err(token_error());
    }
    Ok(())
}

fn request_deadline(request: &SchemaPageRequest) -> Result<Deadline> {
    request.validate()?;
    Ok(Deadline::after(Duration::from_millis(request.deadline_ms)))
}

fn validate_tenant(tenant: &str) -> Result<()> {
    if tenant.is_empty() || tenant.len() > 1024 {
        return Err(Error::InvalidInput(
            "schema page tenant must contain 1..1024 bytes".into(),
        ));
    }
    Ok(())
}

fn tenant_successor(tenant: &str) -> Result<String> {
    let mut successor = String::new();
    successor
        .try_reserve_exact(tenant.len() + 1)
        .map_err(|_| page_allocation_error())?;
    successor.push_str(tenant);
    successor.push('\0');
    Ok(successor)
}

fn reserve_range_scratch(
    memory: &SharedMemoryBudget,
    tenant: &str,
    request: &SchemaPageRequest,
) -> Result<cognivium_common::MemoryReservation> {
    let token = request.continuation.as_ref().map_or(0, String::len);
    let bytes = tenant
        .len()
        .checked_mul(8)
        .and_then(|bytes| bytes.checked_add(token.checked_mul(4)?))
        .and_then(|bytes| bytes.checked_add(RANGE_SCRATCH_POLICY_BYTES))
        .ok_or_else(page_memory_size_error)?;
    memory.reserve(bytes).map_err(page_memory_error)
}

fn envelope_upper_bytes(
    row_bytes: usize,
    rows: usize,
    revision: u64,
    maximum_examined: usize,
    continuation_bytes: Option<usize>,
) -> Result<usize> {
    let separators = rows.saturating_sub(1);
    b"{\"rows\":["
        .len()
        .checked_add(row_bytes)
        .and_then(|bytes| bytes.checked_add(separators))
        .and_then(|bytes| bytes.checked_add(b"],\"revision\":".len()))
        .and_then(|bytes| bytes.checked_add(decimal_bytes(revision)))
        .and_then(|bytes| bytes.checked_add(b",\"examined\":".len()))
        .and_then(|bytes| bytes.checked_add(decimal_bytes(maximum_examined as u64)))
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
    let bytes = count
        .checked_mul(size_of::<T>())
        .and_then(|bytes| bytes.checked_mul(CONTAINER_SLOT_MULTIPLIER))
        .ok_or_else(page_memory_size_error)?;
    allocation_bytes(bytes)
}

fn container_retained_bytes<T>(capacity: usize) -> Result<usize> {
    let bytes = capacity
        .checked_mul(size_of::<T>())
        .ok_or_else(page_memory_size_error)?;
    allocation_bytes(bytes)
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

fn work_error(error: StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else {
        Error::Backpressure {
            code: "SCHEMA_PAGE_WORK".into(),
            message: error.message,
        }
    }
}

pub(super) fn page_memory_error(error: StableError) -> Error {
    Error::Backpressure {
        code: "SCHEMA_PAGE_MEMORY".into(),
        message: error.message,
    }
}

fn page_memory_size_error() -> Error {
    Error::Backpressure {
        code: "SCHEMA_PAGE_MEMORY".into(),
        message: "schema page memory size exceeds address space".into(),
    }
}

fn page_allocation_error() -> Error {
    Error::Backpressure {
        code: "SCHEMA_PAGE_MEMORY".into(),
        message: "schema page allocation failed".into(),
    }
}

fn page_limit_error() -> Error {
    Error::Backpressure {
        code: "SCHEMA_PAGE_MEMORY".into(),
        message: "schema page exceeds the 64 MiB operation limit".into(),
    }
}

fn page_contract_error(reason: &str) -> Error {
    Error::Corruption {
        offset: 0,
        reason: reason.into(),
    }
}

#[cfg(test)]
mod tests;
