use std::{
    io::{self, Write},
    path::{Path, PathBuf},
};

use cognivium_common::stream_io::BorrowedBufWriter;
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_wal::{
    OpenMode, RecoveredFrame, SegmentedWal, WalConfig, WalHealth, WalRecoveryMemory,
    WalRetentionAnchor, WalRetentionPublication,
};

use crate::error::{Error, Result};
use crate::model::DurableRecord;

mod streaming;
#[cfg(test)]
mod tests;
pub use streaming::{
    visit_record_range, visit_record_range_with_governor,
    visit_record_range_with_governor_and_context, visit_record_range_with_resources_and_context,
    visit_records, visit_records_with_governor, visit_records_with_governor_and_context,
    visit_records_with_resources_and_context,
};

#[derive(Debug)]
pub struct Wal {
    inner: SegmentedWal,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct WalSnapshot {
    pub publication: cognivium_common::publication::RecoveryStatus,
    pub head: u64,
    pub current_segment_id: u64,
    pub current_bytes: u64,
    pub sealed_segments: usize,
    pub manifest_format_version: u16,
    pub current_frame_version: u16,
    pub legacy_sealed_segments: usize,
    pub retention_anchor: Option<WalRetentionAnchor>,
    pub capacity: cognivium_wal::WalCapacitySnapshot,
    pub namespace: cognivium_wal::WalNamespaceSnapshot,
    pub recovery_memory: cognivium_wal::WalRecoveryMemorySnapshot,
    pub config: WalConfig,
}

impl Wal {
    pub fn open(database_dir: &Path) -> Result<(Self, Vec<DurableRecord>)> {
        Self::open_with_config(database_dir, WalConfig::default(), OpenMode::OpenOrCreate)
    }

    pub fn open_with_config(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
    ) -> Result<(Self, Vec<DurableRecord>)> {
        Self::decode(SegmentedWal::open_with_config(database_dir, config, mode).map_err(map_error)?)
    }

    pub fn open_with_config_and_governor(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        device_io: DeviceIoGovernor,
    ) -> Result<(Self, Vec<DurableRecord>)> {
        Self::decode(
            SegmentedWal::open_with_governor(database_dir, config, mode, device_io)
                .map_err(map_error)?,
        )
    }

    pub fn open_with_config_and_resources(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        device_io: DeviceIoGovernor,
        recovery_memory: WalRecoveryMemory,
    ) -> Result<(Self, Vec<DurableRecord>)> {
        Self::decode(
            SegmentedWal::open_with_resources(
                database_dir,
                config,
                mode,
                device_io,
                recovery_memory,
            )
            .map_err(map_error)?,
        )
    }

    #[cfg(feature = "fault-injection")]
    pub fn open_with_faults(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        controller: cognivium_wal::FaultController,
    ) -> Result<(Self, Vec<DurableRecord>)> {
        Self::decode(
            SegmentedWal::open_with_faults(database_dir, config, mode, controller)
                .map_err(map_error)?,
        )
    }

    #[cfg(feature = "fault-injection")]
    pub fn open_with_faults_and_governor(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        controller: cognivium_wal::FaultController,
        device_io: DeviceIoGovernor,
    ) -> Result<(Self, Vec<DurableRecord>)> {
        Self::decode(
            SegmentedWal::open_with_faults_and_governor(
                database_dir,
                config,
                mode,
                controller,
                device_io,
            )
            .map_err(map_error)?,
        )
    }

    #[cfg(feature = "fault-injection")]
    pub fn open_with_faults_and_resources(
        database_dir: &Path,
        config: WalConfig,
        mode: OpenMode,
        controller: cognivium_wal::FaultController,
        device_io: DeviceIoGovernor,
        recovery_memory: WalRecoveryMemory,
    ) -> Result<(Self, Vec<DurableRecord>)> {
        Self::decode(
            SegmentedWal::open_with_faults_and_resources(
                database_dir,
                config,
                mode,
                controller,
                device_io,
                recovery_memory,
            )
            .map_err(map_error)?,
        )
    }

    fn decode(
        (mut inner, frames): (SegmentedWal, Vec<RecoveredFrame>),
    ) -> Result<(Self, Vec<DurableRecord>)> {
        let first = inner
            .retention_anchor()
            .map_or(1, |anchor| anchor.commit_seq + 1);
        let records = decode_records(frames, first)?;
        let recovered_head = records
            .last()
            .map_or_else(|| inner.head(), DurableRecord::commit_seq);
        inner
            .set_recovered_head(recovered_head)
            .map_err(map_error)?;
        Ok((Self { inner }, records))
    }

    pub fn append(&mut self, record: &DurableRecord) -> Result<()> {
        self.health().ensure_healthy().map_err(map_error)?;
        ensure_supported_format(record)?;
        let payload = serde_json::to_vec(record)?;
        self.inner
            .append(record.commit_seq(), &payload)
            .map_err(map_error)
    }

    /// Offline replication only: validate that `payload` is the exact
    /// canonical encoding of one durable record before appending those same
    /// bytes. Normal mutations must continue through the Engine commit path.
    #[cfg(test)]
    pub(crate) fn append_canonical_payload(
        &mut self,
        commit_seq: u64,
        payload: &[u8],
        canonical_buffer: &mut [u8],
    ) -> Result<()> {
        self.health().ensure_healthy().map_err(map_error)?;
        validate_canonical_payload(
            commit_seq,
            payload,
            canonical_buffer,
            self.recovery_memory(),
        )?;
        self.inner.append(commit_seq, payload).map_err(map_error)
    }

    /// Same byte-for-byte validation as `append_canonical_payload`, with
    /// durability deferred to one explicit final `sync`. Only isolated staging
    /// namespaces may call this path.
    pub(crate) fn append_canonical_payload_deferred(
        &mut self,
        commit_seq: u64,
        payload: &[u8],
        canonical_buffer: &mut [u8],
    ) -> Result<()> {
        self.health().ensure_healthy().map_err(map_error)?;
        validate_canonical_payload(
            commit_seq,
            payload,
            canonical_buffer,
            self.recovery_memory(),
        )?;
        self.inner
            .append_offline_deferred(commit_seq, payload)
            .map_err(map_error)
    }

    pub fn sync(&self) -> Result<()> {
        self.inner.sync().map_err(map_error)
    }

    pub fn health(&self) -> WalHealth {
        self.inner.health()
    }

    pub fn device_io(&self) -> &DeviceIoGovernor {
        self.inner.device_io()
    }

    pub fn recovery_memory(&self) -> &WalRecoveryMemory {
        self.inner.recovery_memory()
    }

    pub(crate) fn durable_head(&self) -> u64 {
        self.inner.head()
    }
    pub fn snapshot(&self) -> WalSnapshot {
        WalSnapshot {
            publication: self.health().status(),
            head: self.inner.head(),
            current_segment_id: self.inner.manifest().current_segment_id,
            current_bytes: self.inner.valid_len(),
            sealed_segments: self.inner.manifest().sealed.len(),
            manifest_format_version: self.inner.manifest().format_version,
            current_frame_version: self.inner.manifest().current_frame_version,
            legacy_sealed_segments: self
                .inner
                .manifest()
                .sealed
                .iter()
                .filter(|segment| segment.frame_version == 1)
                .count(),
            retention_anchor: self.inner.retention_anchor().cloned(),
            capacity: self.inner.capacity_snapshot(),
            namespace: self.inner.namespace_snapshot(),
            recovery_memory: self.inner.recovery_memory_snapshot(),
            config: self.inner.config().clone(),
        }
    }

    pub fn advance_retention(
        &mut self,
        anchor: WalRetentionAnchor,
    ) -> Result<WalRetentionPublication> {
        self.inner.advance_retention(anchor).map_err(map_error)
    }

    pub fn reconcile_unreferenced_segments(&self) -> Result<cognivium_wal::WalReclaimReport> {
        self.inner
            .reconcile_unreferenced_segments()
            .map_err(map_error)
    }

    #[cfg(feature = "fault-injection")]
    pub fn fault_controller(&self) -> cognivium_wal::FaultController {
        self.inner.fault_controller()
    }

    pub fn backup_files(&self) -> Result<Vec<PathBuf>> {
        self.health().ensure_healthy().map_err(map_error)?;
        let current = self.inner.current_path();
        let directory = current.parent().expect("WAL path has parent");
        let mut files = vec![directory.join("MANIFEST.json")];
        files.extend(
            self.inner
                .manifest()
                .sealed
                .iter()
                .map(|segment| directory.join(format!("WAL-{:06}.log", segment.id))),
        );
        files.push(current);
        Ok(files)
    }
}

pub(super) fn validate_record_size(record: &DurableRecord) -> Result<usize> {
    ensure_supported_format(record)?;
    let mut counter = CountingWriter::default();
    serde_json::to_writer(&mut counter, record)?;
    require_frame_payload_size(counter.bytes)?;
    Ok(counter.bytes)
}

pub(super) fn validate_integration_record_size(
    record: &crate::model::IntegrationRecord,
) -> Result<usize> {
    if !record.supported_format_pair() {
        return Err(Error::IncompatibleFormat(format!(
            "durable record version {}",
            record.format_version
        )));
    }
    let mut counter = CountingWriter::default();
    serde_json::to_writer(&mut counter, record)?;
    require_frame_payload_size(counter.bytes)?;
    Ok(counter.bytes)
}

pub(super) fn validate_management_record_size(
    record: &crate::model::ManagementRecord,
) -> Result<usize> {
    if !record.supported_format_pair() {
        return Err(Error::IncompatibleFormat(format!(
            "durable management record version {}",
            record.format_version
        )));
    }
    let mut counter = CountingWriter::default();
    serde_json::to_writer(&mut counter, record)?;
    require_frame_payload_size(counter.bytes)?;
    Ok(counter.bytes)
}

fn ensure_supported_format(record: &DurableRecord) -> Result<()> {
    if !record.supported_format_pair() {
        return Err(Error::IncompatibleFormat(format!(
            "durable record version {}",
            record.format_version()
        )));
    }
    Ok(())
}

fn require_frame_payload_size(bytes: usize) -> Result<()> {
    if bytes > cognivium_wal::MAX_FRAME_PAYLOAD_BYTES {
        Err(Error::InvalidInput(format!(
            "durable record exceeds WAL frame payload limit: encoded={bytes}, limit={}",
            cognivium_wal::MAX_FRAME_PAYLOAD_BYTES
        )))
    } else {
        Ok(())
    }
}

#[derive(Debug, Default)]
struct CountingWriter {
    bytes: usize,
}

impl Write for CountingWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(buffer.len())
            .ok_or_else(|| io::Error::other("durable record byte count overflow"))?;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(crate) fn validate_canonical_payload(
    commit_seq: u64,
    payload: &[u8],
    canonical_buffer: &mut [u8],
    memory: &WalRecoveryMemory,
) -> Result<()> {
    if canonical_buffer.is_empty() {
        return Err(Error::InvalidInput(
            "canonical WAL comparison buffer must be nonempty".into(),
        ));
    }
    let record =
        crate::security_wire::decode_with(payload, |bytes| memory.reserve_adapter_decode(bytes))?;
    if record.commit_seq() != commit_seq || !record.supported_format_pair() {
        return Err(Error::Corruption {
            offset: 0,
            reason: "replication durable record sequence or format differs".into(),
        });
    }
    let comparator = CanonicalComparator::new(payload);
    let mut writer = BorrowedBufWriter::new(comparator, canonical_buffer).map_err(Error::Io)?;
    serde_json::to_writer(&mut writer, &record).map_err(|error| Error::Corruption {
        offset: 0,
        reason: format!("replication durable record is not canonical: {error}"),
    })?;
    let comparator = writer.finish().map_err(|error| Error::Corruption {
        offset: 0,
        reason: format!("replication durable record comparison failed: {error}"),
    })?;
    comparator.finish()
}

#[derive(Debug)]
struct CanonicalComparator<'a> {
    expected: &'a [u8],
    offset: usize,
}

impl<'a> CanonicalComparator<'a> {
    fn new(expected: &'a [u8]) -> Self {
        Self {
            expected,
            offset: 0,
        }
    }

    fn finish(self) -> Result<()> {
        if self.offset == self.expected.len() {
            Ok(())
        } else {
            Err(Error::Corruption {
                offset: 0,
                reason: "replication durable record canonical bytes are truncated".into(),
            })
        }
    }
}

impl Write for CanonicalComparator<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let end = self
            .offset
            .checked_add(bytes.len())
            .filter(|end| *end <= self.expected.len())
            .ok_or_else(|| io::Error::other("canonical bytes exceed package record"))?;
        if self.expected[self.offset..end] != *bytes {
            return Err(io::Error::other(
                "canonical bytes differ from package record",
            ));
        }
        self.offset = end;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub fn verify_database(database_dir: &Path) -> Result<Vec<DurableRecord>> {
    verify_with_config(database_dir, &WalConfig::default())
}

pub fn verify_with_config(database_dir: &Path, config: &WalConfig) -> Result<Vec<DurableRecord>> {
    let inspection = cognivium_wal::inspect(database_dir, config).map_err(map_error)?;
    let first = inspection
        .manifest
        .retention_anchor
        .as_ref()
        .map_or(1, |anchor| anchor.commit_seq + 1);
    decode_records(inspection.frames, first)
}

fn decode_records(frames: Vec<RecoveredFrame>, first: u64) -> Result<Vec<DurableRecord>> {
    frames
        .into_iter()
        .enumerate()
        .map(|(ordinal, frame)| decode_frame(frame, first.checked_add(ordinal as u64)))
        .collect()
}

pub(crate) fn decode_frame(
    mut frame: RecoveredFrame,
    expected: Option<u64>,
) -> Result<DurableRecord> {
    let header_owner = frame
        .take_decoder_memory(crate::security_wire::HEADER_OWNER_BYTES)
        .map_err(map_error)?;
    let (plan, owner) = crate::security_wire::prepare_decode(&frame.payload, header_owner)?;
    let record = plan.decode(&frame.payload, Some(owner))?;
    if Some(frame.commit_seq) != expected || record.commit_seq() != frame.commit_seq {
        return Err(Error::Corruption {
            offset: frame.offset,
            reason: format!(
                "segment {} durable record sequence differs from physical frame ordinal",
                frame.segment_id
            ),
        });
    }
    Ok(record)
}

pub(crate) fn map_error(error: cognivium_common::StableError) -> Error {
    if matches!(
        error.code.as_str(),
        "WAL_RECOVERY_REQUIRED" | "WAL_LEGACY_TAIL_AMBIGUOUS"
    ) {
        Error::RecoveryRequired {
            code: error.code,
            message: error.message,
        }
    } else if error.retryable {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else if error.code == "INCOMPATIBLE_FORMAT" {
        Error::IncompatibleFormat(error.message)
    } else if error.code == "FRAME_TOO_LARGE" || error.code == "INVALID_CONFIG" {
        Error::InvalidInput(error.message)
    } else {
        Error::Corruption {
            offset: 0,
            reason: format!("{}: {}", error.code, error.message),
        }
    }
}
