use std::mem::size_of;

use cognivium_common::{
    Deadline, Digest, MemoryReservation, Result, SharedMemoryBudget, StableError,
};
use cognivium_replication_api::{
    LineageId, MAX_REPLICATION_PAGE_BYTES, MAX_REPLICATION_PAGES, REPLICATION_FORMAT_VERSION,
    ReplicationBatch, ReplicationPage, SourceId,
};

use crate::{
    error,
    format::{append_raw_record, raw_page_descriptor, raw_record_length},
    publication::StagedPackage,
    store::LocalPackageStore,
};

const MIN_TARGET_PAGE_BYTES: u32 = 16 * 1024;
const MAX_TARGET_PAGE_BYTES: u32 = 4 * 1024 * 1024;
const MANIFEST_ENVELOPE_UPPER_BYTES: u64 = 4096;
// A page entry currently serializes well below this bound even at maximum
// integer widths. Keep a 2x-class envelope so format additions fail admission
// before they can consume uncharged manifest memory.
const MANIFEST_PAGE_UPPER_BYTES: u64 = 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawExportPlan {
    pub lineage_id: LineageId,
    pub source_id: SourceId,
    pub term: u64,
    pub seed_digest: Digest,
    pub first_commit_seq: u64,
    pub last_commit_seq: u64,
    pub previous_package_digest: Digest,
    pub target_page_bytes: u32,
    pub maximum_pages: usize,
    pub maximum_payload_bytes: u64,
}

impl RawExportPlan {
    pub fn record_count(&self) -> Result<u64> {
        self.last_commit_seq
            .checked_sub(self.first_commit_seq)
            .and_then(|value| value.checked_add(1))
            .filter(|_| self.first_commit_seq != 0 && self.last_commit_seq != u64::MAX)
            .ok_or_else(|| plan_error("replication export commit range is invalid"))
    }

    pub fn memory_upper_bound(&self, maximum_manifest_bytes: u64) -> Result<usize> {
        let page_buffer = self
            .maximum_payload_bytes
            .min(u64::from(MAX_REPLICATION_PAGE_BYTES));
        let page_directory = (self.maximum_pages as u64)
            .checked_mul(size_of::<ReplicationPage>() as u64)
            .ok_or_else(|| plan_error("replication export page memory overflows"))?;
        let total = page_buffer
            .checked_add(page_directory)
            .and_then(|value| value.checked_add(maximum_manifest_bytes))
            .ok_or_else(|| plan_error("replication export memory bound overflows"))?;
        usize::try_from(total)
            .map_err(|_| plan_error("replication export memory exceeds the address space"))
    }

    fn validate(&self, store: &LocalPackageStore) -> Result<()> {
        let records = self.record_count()?;
        validate_digest(&self.seed_digest, "seed")?;
        validate_digest(&self.previous_package_digest, "previous package")?;
        if self.term == 0
            || !(MIN_TARGET_PAGE_BYTES..=MAX_TARGET_PAGE_BYTES).contains(&self.target_page_bytes)
            || self.maximum_pages == 0
            || self.maximum_pages > MAX_REPLICATION_PAGES
            || self.maximum_payload_bytes == 0
            || self.maximum_payload_bytes > store.config.max_export_payload_bytes
        {
            return Err(plan_error("replication export limits are invalid"));
        }
        let minimum_payload = records
            .checked_mul(16)
            .ok_or_else(|| plan_error("replication export minimum payload overflows"))?;
        if minimum_payload > self.maximum_payload_bytes {
            return Err(plan_error(
                "replication export payload bound cannot contain its record headers",
            ));
        }
        let manifest_upper = (self.maximum_pages as u64)
            .checked_mul(MANIFEST_PAGE_UPPER_BYTES)
            .and_then(|value| value.checked_add(MANIFEST_ENVELOPE_UPPER_BYTES))
            .ok_or_else(|| plan_error("replication export manifest bound overflows"))?;
        if manifest_upper > store.config.max_manifest_bytes {
            return Err(plan_error(
                "replication export page count exceeds the manifest hard limit",
            ));
        }
        self.memory_upper_bound(store.config.max_manifest_bytes)?;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawExportReceipt {
    first_commit_seq: u64,
    last_commit_seq: u64,
    record_count: u64,
}

impl RawExportReceipt {
    pub fn new(first_commit_seq: u64, last_commit_seq: u64, record_count: u64) -> Result<Self> {
        let expected = last_commit_seq
            .checked_sub(first_commit_seq)
            .and_then(|value| value.checked_add(1))
            .filter(|_| first_commit_seq != 0)
            .ok_or_else(|| export_error("REPLICATION_EXPORT_COVERAGE", "invalid range receipt"))?;
        if record_count != expected {
            return Err(export_error(
                "REPLICATION_EXPORT_COVERAGE",
                "range receipt record count disagrees",
            ));
        }
        Ok(Self {
            first_commit_seq,
            last_commit_seq,
            record_count,
        })
    }
}

#[derive(Debug)]
pub struct RawPackageExporter {
    plan: RawExportPlan,
    stage: StagedPackage,
    pages: Vec<ReplicationPage>,
    page: Vec<u8>,
    page_first: Option<u64>,
    page_last: Option<u64>,
    next_commit_seq: u64,
    record_count: u64,
    deadline: Deadline,
    poisoned: bool,
    _memory: MemoryReservation,
}

impl LocalPackageStore {
    pub fn begin_raw_export(
        &self,
        plan: RawExportPlan,
        memory: &SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<RawPackageExporter> {
        deadline.check()?;
        plan.validate(self)?;
        let memory_bytes = plan.memory_upper_bound(self.config.max_manifest_bytes)?;
        let reservation = memory.reserve(memory_bytes)?;
        let mut pages = Vec::new();
        pages
            .try_reserve_exact(plan.maximum_pages)
            .map_err(|_| allocation_error("replication page directory allocation failed"))?;
        let initial_page_bytes =
            usize::try_from(u64::from(plan.target_page_bytes).min(plan.maximum_payload_bytes))
                .map_err(|_| plan_error("replication page target exceeds the address space"))?;
        let mut page = Vec::new();
        page.try_reserve_exact(initial_page_bytes)
            .map_err(|_| allocation_error("replication page buffer allocation failed"))?;
        let stage = StagedPackage::create(
            self.clone(),
            plan.maximum_payload_bytes,
            self.config.max_manifest_bytes,
        )?;
        let next_commit_seq = plan.first_commit_seq;
        Ok(RawPackageExporter {
            plan,
            stage,
            pages,
            page,
            page_first: None,
            page_last: None,
            next_commit_seq,
            record_count: 0,
            deadline,
            poisoned: false,
            _memory: reservation,
        })
    }
}

impl RawPackageExporter {
    pub fn push(&mut self, commit_seq: u64, payload: &[u8]) -> Result<()> {
        if self.poisoned {
            return Err(export_error(
                "REPLICATION_EXPORT_POISONED",
                "replication exporter previously failed",
            ));
        }
        let result = self.push_inner(commit_seq, payload);
        if result.is_err() {
            self.poisoned = true;
        }
        result
    }

    pub fn accepted_records(&self) -> u64 {
        self.record_count
    }

    pub fn finish(mut self, receipt: RawExportReceipt) -> Result<ReplicationBatch> {
        self.deadline.check()?;
        if self.poisoned {
            return Err(export_error(
                "REPLICATION_EXPORT_POISONED",
                "replication exporter cannot finish after a failure",
            ));
        }
        if receipt.first_commit_seq != self.plan.first_commit_seq
            || receipt.last_commit_seq != self.plan.last_commit_seq
            || receipt.record_count != self.record_count
            || self.next_commit_seq
                != self
                    .plan
                    .last_commit_seq
                    .checked_add(1)
                    .ok_or_else(|| plan_error("replication export sequence overflows"))?
        {
            return Err(export_error(
                "REPLICATION_EXPORT_COVERAGE",
                "range receipt does not prove all requested records",
            ));
        }
        self.flush_page()?;
        let payload_bytes = self.stage.written_bytes();
        let payload_digest = self.stage.payload_digest();
        let mut batch = ReplicationBatch {
            format_version: REPLICATION_FORMAT_VERSION,
            lineage_id: self.plan.lineage_id.clone(),
            source_id: self.plan.source_id.clone(),
            term: self.plan.term,
            seed_digest: self.plan.seed_digest.clone(),
            first_commit_seq: self.plan.first_commit_seq,
            last_commit_seq: self.plan.last_commit_seq,
            record_count: self.record_count,
            previous_package_digest: self.plan.previous_package_digest.clone(),
            payload_bytes,
            payload_digest,
            pages: std::mem::take(&mut self.pages),
            package_digest: Digest::blake3(b"replication-package-pending"),
        };
        batch.package_digest = batch.canonical_digest();
        batch.validate()?;
        self.stage.publish(&batch)?;
        Ok(batch)
    }

    fn push_inner(&mut self, commit_seq: u64, payload: &[u8]) -> Result<()> {
        self.deadline.check()?;
        if commit_seq != self.next_commit_seq || commit_seq > self.plan.last_commit_seq {
            return Err(export_error(
                "REPLICATION_EXPORT_SEQUENCE",
                "replication export records are not the requested contiguous range",
            ));
        }
        let frame_bytes = raw_record_length(payload.len())?;
        let target = self.plan.target_page_bytes as usize;
        if !self.page.is_empty()
            && self
                .page
                .len()
                .checked_add(frame_bytes)
                .is_none_or(|length| length > target)
        {
            self.flush_page()?;
        }
        append_raw_record(&mut self.page, commit_seq, payload)?;
        self.page_first.get_or_insert(commit_seq);
        self.page_last = Some(commit_seq);
        self.record_count = self
            .record_count
            .checked_add(1)
            .ok_or_else(|| plan_error("replication export record count overflows"))?;
        self.next_commit_seq = commit_seq
            .checked_add(1)
            .ok_or_else(|| plan_error("replication export sequence overflows"))?;
        if self.page.len() >= target {
            self.flush_page()?;
        }
        Ok(())
    }

    fn flush_page(&mut self) -> Result<()> {
        if self.page.is_empty() {
            return Ok(());
        }
        if self.pages.len() >= self.plan.maximum_pages {
            return Err(export_error(
                "REPLICATION_EXPORT_PAGE_LIMIT",
                "replication export exceeds its admitted page count",
            ));
        }
        let ordinal = u32::try_from(self.pages.len())
            .map_err(|_| plan_error("replication page ordinal overflows"))?;
        let descriptor = raw_page_descriptor(
            ordinal,
            self.stage.written_bytes(),
            self.page_first
                .ok_or_else(|| plan_error("replication page has no first record"))?,
            self.page_last
                .ok_or_else(|| plan_error("replication page has no last record"))?,
            &self.page,
        )?;
        self.stage.write(&self.page)?;
        self.pages.push(descriptor);
        self.page.clear();
        self.page_first = None;
        self.page_last = None;
        Ok(())
    }
}

fn validate_digest(digest: &Digest, name: &str) -> Result<()> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        Err(plan_error(format!(
            "replication export {name} digest is invalid"
        )))
    } else {
        Ok(())
    }
}

fn plan_error(message: impl Into<String>) -> StableError {
    error("REPLICATION_EXPORT_PLAN", message)
}

fn export_error(code: &str, message: &str) -> StableError {
    error(code, message)
}

fn allocation_error(message: &str) -> StableError {
    StableError {
        code: "MEMORY_ALLOCATION_FAILED".into(),
        message: message.into(),
        retryable: true,
    }
}
