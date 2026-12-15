use std::mem::size_of;

use cognivium_common::{
    Deadline, Digest, MemoryReservation, Result, SharedMemoryBudget, StableError,
};
use cognivium_page_codec::{
    CompressionProbeKey, PageCodecEncoderPool, PageCodecKey, PageCodecRuntime,
};
use cognivium_replication_api::{
    LineageId, MAX_REPLICATION_PAGE_BYTES, MAX_REPLICATION_PAGES, REPLICATION_FORMAT_VERSION,
    ReplicationBatch, ReplicationCodec, ReplicationPage, SourceId,
};

use crate::{
    codec::codec_key,
    error,
    export_sink::{PackageExportSink, PackageExportSinkFactory, PackageExportSinkLimits},
    format::{append_raw_record, encoded_page_descriptor, raw_record_length},
    store::LocalPackageStore,
};

const MIN_TARGET_PAGE_BYTES: u32 = 16 * 1024;
const MAX_TARGET_PAGE_BYTES: u32 = MAX_REPLICATION_PAGE_BYTES;
const MANIFEST_ENVELOPE_UPPER_BYTES: u64 = 4096;
// A page entry currently serializes well below this bound even at maximum
// integer widths. Keep a 2x-class envelope so format additions fail admission
// before they can consume uncharged manifest memory.
const MANIFEST_PAGE_UPPER_BYTES: u64 = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicationExportEncoding {
    pub codec: ReplicationCodec,
    pub compression_probe: CompressionProbeKey,
    pub minimum_savings_basis_points: u16,
}

impl Default for ReplicationExportEncoding {
    fn default() -> Self {
        Self::raw()
    }
}

impl ReplicationExportEncoding {
    pub const fn raw() -> Self {
        Self {
            codec: ReplicationCodec::Raw,
            compression_probe: CompressionProbeKey::sampled_correlation(),
            minimum_savings_basis_points: 0,
        }
    }

    pub const fn adaptive_lz4_fast() -> Self {
        Self::adaptive(ReplicationCodec::AdaptiveLz4Fast)
    }

    pub const fn adaptive_zstd_level1() -> Self {
        Self::adaptive(ReplicationCodec::AdaptiveZstdLevel1)
    }

    const fn adaptive(codec: ReplicationCodec) -> Self {
        Self {
            codec,
            compression_probe: CompressionProbeKey::sampled_correlation(),
            minimum_savings_basis_points: 500,
        }
    }

    fn validate(self, runtime: &PageCodecRuntime) -> Result<Self> {
        if self.minimum_savings_basis_points >= 10_000 {
            return Err(plan_error(
                "replication compression minimum savings must be below 100 percent",
            ));
        }
        if self.codec != ReplicationCodec::Raw {
            runtime
                .registry()
                .require(codec_key(self.codec))
                .map_err(|value| plan_error(value.to_string()))?;
            runtime
                .compression_probes()
                .require(self.compression_probe)
                .map_err(|value| plan_error(value.to_string()))?;
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReplicationExportCodecStats {
    pub compression_attempts: u64,
    pub compressed_pages: u64,
    pub raw_pages: u64,
    pub decoded_bytes: u64,
    pub encoded_bytes: u64,
}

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
        self.memory_upper_bound_with_encoding(
            maximum_manifest_bytes,
            ReplicationExportEncoding::raw(),
            &PageCodecRuntime::isolated_with_builtins(),
        )
    }

    /// Logical exporter memory for one encoding; physical sink owners add
    /// their independently bounded staging workspace to this value.
    pub fn memory_upper_bound_for_encoding(
        &self,
        maximum_manifest_bytes: u64,
        encoding: ReplicationExportEncoding,
    ) -> Result<usize> {
        self.memory_upper_bound_with_encoding(
            maximum_manifest_bytes,
            encoding,
            &PageCodecRuntime::isolated_with_builtins(),
        )
    }

    pub fn memory_upper_bound_with_encoding(
        &self,
        maximum_manifest_bytes: u64,
        encoding: ReplicationExportEncoding,
        runtime: &PageCodecRuntime,
    ) -> Result<usize> {
        let page_buffer = self
            .maximum_payload_bytes
            .min(u64::from(MAX_REPLICATION_PAGE_BYTES));
        let page_directory = (self.maximum_pages as u64)
            .checked_mul(size_of::<ReplicationPage>() as u64)
            .ok_or_else(|| plan_error("replication export page memory overflows"))?;
        let codec_memory = if encoding.codec == ReplicationCodec::Raw {
            0
        } else {
            let page_bytes = usize::try_from(page_buffer)
                .map_err(|_| plan_error("replication page exceeds the address space"))?;
            let codec = runtime
                .registry()
                .require(codec_key(encoding.codec))
                .map_err(|value| plan_error(value.to_string()))?;
            let output = codec.maximum_encoded_bytes(page_bytes)?;
            let session = codec.encoder_session_memory_bound(page_bytes)?;
            u64::try_from(
                output
                    .checked_add(session)
                    .ok_or_else(|| plan_error("replication encoder memory bound overflows"))?,
            )
            .map_err(|_| plan_error("replication encoder memory exceeds wire width"))?
        };
        let total = page_buffer
            .checked_add(page_directory)
            .and_then(|value| value.checked_add(maximum_manifest_bytes))
            .and_then(|value| value.checked_add(codec_memory))
            .ok_or_else(|| plan_error("replication export memory bound overflows"))?;
        usize::try_from(total)
            .map_err(|_| plan_error("replication export memory exceeds the address space"))
    }

    fn validate(&self, limits: PackageExportSinkLimits) -> Result<()> {
        let records = self.record_count()?;
        validate_digest(&self.seed_digest, "seed")?;
        validate_digest(&self.previous_package_digest, "previous package")?;
        if self.term == 0
            || !(MIN_TARGET_PAGE_BYTES..=MAX_TARGET_PAGE_BYTES).contains(&self.target_page_bytes)
            || self.maximum_pages == 0
            || self.maximum_pages > MAX_REPLICATION_PAGES
            || self.maximum_payload_bytes == 0
            || self.maximum_payload_bytes > limits.maximum_payload_bytes()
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
        if manifest_upper > limits.maximum_manifest_bytes() {
            return Err(plan_error(
                "replication export page count exceeds the manifest hard limit",
            ));
        }
        self.memory_upper_bound(limits.maximum_manifest_bytes())?;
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
    sink: Option<Box<dyn PackageExportSink>>,
    pages: Vec<ReplicationPage>,
    page: Vec<u8>,
    payload_hasher: blake3::Hasher,
    payload_bytes: u64,
    page_first: Option<u64>,
    page_last: Option<u64>,
    next_commit_seq: u64,
    record_count: u64,
    deadline: Deadline,
    poisoned: bool,
    encoding: ReplicationExportEncoding,
    encoders: Option<PageCodecEncoderPool>,
    codec_stats: ReplicationExportCodecStats,
    _memory: MemoryReservation,
}

impl LocalPackageStore {
    pub fn begin_raw_export(
        &self,
        plan: RawExportPlan,
        memory: &SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<RawPackageExporter> {
        self.begin_export(plan, ReplicationExportEncoding::raw(), memory, deadline)
    }

    pub fn begin_export(
        &self,
        plan: RawExportPlan,
        encoding: ReplicationExportEncoding,
        memory: &SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<RawPackageExporter> {
        RawPackageExporter::begin_with_sink_factory(plan, encoding, self, memory, deadline)
    }
}

impl RawPackageExporter {
    /// Starts a logical package export backed by an admitted physical sink.
    ///
    /// The factory is called only after deadline, logical limits, codec,
    /// parent-memory admission and all common fallible allocations succeed.
    pub fn begin_with_sink_factory(
        plan: RawExportPlan,
        encoding: ReplicationExportEncoding,
        factory: &dyn PackageExportSinkFactory,
        memory: &SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<Self> {
        deadline.check()?;
        let limits = factory.limits();
        plan.validate(limits)?;
        let codec_runtime = PageCodecRuntime::isolated_with_builtins();
        let encoding = encoding.validate(&codec_runtime)?;
        let memory_bytes = plan.memory_upper_bound_with_encoding(
            limits.maximum_manifest_bytes(),
            encoding,
            &codec_runtime,
        )?;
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
        let next_commit_seq = plan.first_commit_seq;
        let encoders = if encoding.codec == ReplicationCodec::Raw {
            None
        } else {
            let page_bytes = usize::try_from(
                plan.maximum_payload_bytes
                    .min(u64::from(MAX_REPLICATION_PAGE_BYTES)),
            )
            .map_err(|_| plan_error("replication page exceeds the address space"))?;
            let codec = codec_runtime
                .registry()
                .require(codec_key(encoding.codec))?;
            let session_bytes = codec.encoder_session_memory_bound(page_bytes)?;
            let local_runtime =
                PageCodecRuntime::with_builtins(SharedMemoryBudget::new(session_bytes.max(1)))?;
            let mut encoders = PageCodecEncoderPool::with_runtime(local_runtime);
            encoders.prepare(codec_key(encoding.codec), page_bytes)?;
            Some(encoders)
        };
        let sink = factory.begin_export_sink(&plan)?;
        Ok(RawPackageExporter {
            plan,
            sink: Some(sink),
            pages,
            page,
            payload_hasher: blake3::Hasher::new(),
            payload_bytes: 0,
            page_first: None,
            page_last: None,
            next_commit_seq,
            record_count: 0,
            deadline,
            poisoned: false,
            encoding,
            encoders,
            codec_stats: ReplicationExportCodecStats::default(),
            _memory: reservation,
        })
    }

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

    pub const fn codec_stats(&self) -> ReplicationExportCodecStats {
        self.codec_stats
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
        let payload_bytes = self.payload_bytes;
        let payload_digest =
            Digest::from_blake3_bytes(*self.payload_hasher.clone().finalize().as_bytes());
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
        self.sink
            .take()
            .ok_or_else(|| corrupt_exporter("replication export sink is unavailable"))?
            .publish(&batch)?;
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
        let (compressed, compression_attempted) = self.encode_current_page()?;
        let (encoded, codec) = match compressed.as_deref() {
            Some(encoded) => (encoded, self.encoding.codec),
            None => (self.page.as_slice(), ReplicationCodec::Raw),
        };
        let descriptor = encoded_page_descriptor(
            ordinal,
            self.payload_bytes,
            self.page_first
                .ok_or_else(|| plan_error("replication page has no first record"))?,
            self.page_last
                .ok_or_else(|| plan_error("replication page has no last record"))?,
            encoded,
            &self.page,
            codec,
        )?;
        let next_payload_bytes = self
            .payload_bytes
            .checked_add(encoded.len() as u64)
            .filter(|next| *next <= self.plan.maximum_payload_bytes)
            .ok_or_else(|| {
                export_error(
                    "REPLICATION_PAYLOAD_LIMIT",
                    "replication payload exceeds its admitted export bound",
                )
            })?;
        self.sink
            .as_mut()
            .ok_or_else(|| corrupt_exporter("replication export sink is unavailable"))?
            .write_page(&descriptor, encoded)?;
        self.payload_hasher.update(encoded);
        self.payload_bytes = next_payload_bytes;
        if compression_attempted {
            self.codec_stats.compression_attempts =
                self.codec_stats.compression_attempts.saturating_add(1);
        }
        self.codec_stats.decoded_bytes = self
            .codec_stats
            .decoded_bytes
            .checked_add(self.page.len() as u64)
            .ok_or_else(|| plan_error("replication decoded codec statistics overflow"))?;
        self.codec_stats.encoded_bytes = self
            .codec_stats
            .encoded_bytes
            .checked_add(encoded.len() as u64)
            .ok_or_else(|| plan_error("replication encoded codec statistics overflow"))?;
        if codec == ReplicationCodec::Raw {
            self.codec_stats.raw_pages = self.codec_stats.raw_pages.saturating_add(1);
        } else {
            self.codec_stats.compressed_pages = self.codec_stats.compressed_pages.saturating_add(1);
        }
        self.pages.push(descriptor);
        self.page.clear();
        self.page_first = None;
        self.page_last = None;
        Ok(())
    }

    fn encode_current_page(&mut self) -> Result<(Option<Vec<u8>>, bool)> {
        if self.encoding.codec == ReplicationCodec::Raw {
            return Ok((None, false));
        }
        let encoders = self
            .encoders
            .as_mut()
            .ok_or_else(|| plan_error("replication encoder was not prepared"))?;
        let probe = encoders
            .runtime()
            .compression_probe(self.encoding.compression_probe)
            .ok_or_else(|| plan_error("replication compression probe is unavailable"))?;
        if !probe.should_attempt(&self.page) {
            return Ok((None, false));
        }
        let key: PageCodecKey = codec_key(self.encoding.codec);
        let bound = encoders
            .runtime()
            .registry()
            .require(key)?
            .maximum_encoded_bytes(self.page.len())?;
        let encoded = encoders.encode(key, &self.page, self.page.len(), bound)?;
        let retained_basis_points = encoded
            .len()
            .checked_mul(10_000)
            .map(|value| value.div_ceil(self.page.len()))
            .unwrap_or(usize::MAX);
        let maximum_retained =
            10_000usize - usize::from(self.encoding.minimum_savings_basis_points);
        if encoded.len() >= self.page.len() || retained_basis_points > maximum_retained {
            return Ok((None, true));
        }
        Ok((Some(encoded), true))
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

fn corrupt_exporter(message: &str) -> StableError {
    export_error("REPLICATION_EXPORT_STATE", message)
}

#[cfg(test)]
mod target_page_tests {
    use super::*;
    use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

    #[test]
    fn target_page_limit_matches_the_replication_format_limit() {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = LocalPackageStore::open(
            directory.path(),
            DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
            crate::LocalReplicationConfig::default(),
        )
        .unwrap();
        let mut plan = RawExportPlan {
            lineage_id: LineageId::parse("maximum-page-lineage").unwrap(),
            source_id: SourceId::parse("maximum-page-source").unwrap(),
            term: 1,
            seed_digest: Digest::blake3(b"maximum-page-seed"),
            first_commit_seq: 1,
            last_commit_seq: 2,
            previous_package_digest: Digest::blake3(b"maximum-page-previous"),
            target_page_bytes: MAX_REPLICATION_PAGE_BYTES,
            maximum_pages: 2,
            maximum_payload_bytes: u64::from(MAX_REPLICATION_PAGE_BYTES) * 2,
        };
        assert!(plan.validate(store.limits()).is_ok());
        plan.target_page_bytes = MAX_REPLICATION_PAGE_BYTES + 1;
        assert!(plan.validate(store.limits()).is_err());
    }
}
