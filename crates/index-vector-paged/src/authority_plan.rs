//! Canonical logical-page accounting for the deduplicated authority run.
//!
//! Format 1.3 uses this shape only to bind the external merge result and the
//! downstream partitioned pipeline; it has no dependency on retired files.

use cognivium_common::{Result, StableError};

use crate::config::{MAX_STRING_BYTES, PagedVectorConfig};
use crate::model::DocumentKey;

const PAGE_FENCE_PREFIX_BYTES: usize = 160;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct AuthorityPlan {
    pub(crate) record_count: u64,
    pub(crate) tenant_count: u64,
    pub(crate) page_count: u64,
    pub(crate) payload_bytes: u64,
    pub(crate) page_header_bytes: u64,
}

#[derive(Debug)]
pub(crate) struct AuthorityPlanAccumulator {
    config: PagedVectorConfig,
    plan: AuthorityPlan,
    current_tenant: Option<String>,
    page_payload_bytes: usize,
    first_resource: Option<String>,
    last_resource: Option<String>,
    previous: Option<DocumentKey>,
}

impl AuthorityPlanAccumulator {
    pub(crate) fn new(config: &PagedVectorConfig) -> Self {
        Self {
            config: config.clone(),
            plan: AuthorityPlan::default(),
            current_tenant: None,
            page_payload_bytes: 0,
            first_resource: None,
            last_resource: None,
            previous: None,
        }
    }

    pub(crate) fn push(&mut self, key: &DocumentKey) -> Result<()> {
        validate_order(key, self.previous.as_ref())?;
        let record_bytes = encoded_record_bytes(&self.config, key)?;
        self.plan.payload_bytes = self
            .plan
            .payload_bytes
            .checked_add(record_bytes as u64)
            .ok_or_else(|| limit("authority payload byte count overflows"))?;
        self.plan.record_count = self
            .plan
            .record_count
            .checked_add(1)
            .ok_or_else(|| limit("authority record count overflows"))?;
        if self.current_tenant.as_deref() != Some(key.tenant.as_str()) {
            self.finish_page()?;
            self.plan.tenant_count = self
                .plan
                .tenant_count
                .checked_add(1)
                .ok_or_else(|| limit("authority tenant count overflows"))?;
            self.current_tenant = Some(key.tenant.clone());
        }
        if self.page_payload_bytes != 0
            && self
                .page_payload_bytes
                .checked_add(record_bytes)
                .is_none_or(|bytes| bytes > self.config.data_page_bytes)
        {
            self.finish_page()?;
        }
        self.first_resource.get_or_insert_with(|| key.id.clone());
        self.last_resource = Some(key.id.clone());
        self.page_payload_bytes = self
            .page_payload_bytes
            .checked_add(record_bytes)
            .ok_or_else(|| limit("authority page payload overflows"))?;
        self.previous = Some(key.clone());
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<AuthorityPlan> {
        self.finish_page()?;
        if self.plan.record_count > self.config.max_documents
            || self.plan.tenant_count > self.config.max_tenants
            || self.plan.page_count > self.config.max_pages
        {
            return Err(limit("authority shape exceeds configured limits"));
        }
        Ok(self.plan)
    }

    fn finish_page(&mut self) -> Result<()> {
        if self.page_payload_bytes == 0 {
            return Ok(());
        }
        let first = self
            .first_resource
            .as_deref()
            .ok_or_else(|| corrupt("non-empty authority page has no first key"))?;
        let last = self
            .last_resource
            .as_deref()
            .ok_or_else(|| corrupt("non-empty authority page has no last key"))?;
        self.plan.page_count = self
            .plan
            .page_count
            .checked_add(1)
            .ok_or_else(|| limit("authority page count overflows"))?;
        self.plan.page_header_bytes = self
            .plan
            .page_header_bytes
            .checked_add(page_header_bytes(first, last)? as u64)
            .ok_or_else(|| limit("authority page header byte count overflows"))?;
        self.page_payload_bytes = 0;
        self.first_resource = None;
        self.last_resource = None;
        Ok(())
    }
}

fn encoded_record_bytes(config: &PagedVectorConfig, key: &DocumentKey) -> Result<usize> {
    if key.id.is_empty() || key.id.len() > MAX_STRING_BYTES {
        return Err(limit("resource ID exceeds the authority limit"));
    }
    usize::try_from(config.dimension)
        .ok()
        .and_then(|dimension| dimension.checked_mul(4))
        .and_then(|bytes| bytes.checked_add(2 + key.id.len() + 8))
        .ok_or_else(|| limit("authority record byte count overflows"))
}

fn validate_order(key: &DocumentKey, previous: Option<&DocumentKey>) -> Result<()> {
    if key.tenant_digest != *blake3::hash(key.tenant.as_bytes()).as_bytes()
        || previous.is_some_and(|previous| previous >= key)
    {
        return Err(corrupt(
            "authority records are not canonical and strictly ordered",
        ));
    }
    Ok(())
}

fn page_header_bytes(first: &str, last: &str) -> Result<usize> {
    if first.is_empty()
        || last.is_empty()
        || first.len() > MAX_STRING_BYTES
        || last.len() > MAX_STRING_BYTES
    {
        return Err(limit("authority page fence exceeds the string limit"));
    }
    PAGE_FENCE_PREFIX_BYTES
        .checked_add(first.len())
        .and_then(|bytes| bytes.checked_add(last.len()))
        .ok_or_else(|| limit("authority page header bytes overflow"))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_EXTERNAL_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_LIMIT", message)
}
