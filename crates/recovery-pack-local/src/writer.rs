use crate::{
    PackCompression, PackDescriptor, PublishedPack, RecoveryPackCodecUsage, RecoveryPackConfig,
    RecoveryPackResources,
    capacity::{CapacityWriter, reserve_namespace},
    files,
    format::{self, FileHeader, PageHeader},
    model::{FaultPoint, Hooks},
};
use cognivium_common::{Digest, Result, StableError, checksum, stream_io::DigestingWriter};
use cognivium_page_codec::{PageCodecEncoderPool, PageCodecKey};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext,
    stream_io::{GovernedWriter, metadata_operation, metadata_result_operation},
};
use std::{
    fs::{self, OpenOptions},
    io::{BufWriter, Write},
    path::Path,
};

pub fn publish(
    directory: &Path,
    config: &RecoveryPackConfig,
    last_commit_seq: u64,
    producer: impl FnOnce(&mut dyn FnMut(u64, &[u8]) -> Result<()>) -> Result<()>,
) -> Result<PublishedPack> {
    publish_with_governor(
        directory,
        config,
        last_commit_seq,
        &crate::default_governor()?,
        IoContext::maintenance(),
        producer,
    )
}

pub fn publish_with_governor(
    directory: &Path,
    config: &RecoveryPackConfig,
    last_commit_seq: u64,
    governor: &DeviceIoGovernor,
    context: IoContext,
    producer: impl FnOnce(&mut dyn FnMut(u64, &[u8]) -> Result<()>) -> Result<()>,
) -> Result<PublishedPack> {
    let codecs = crate::default_codec_runtime();
    publish_with_resources(
        directory,
        config,
        last_commit_seq,
        RecoveryPackResources::new(governor, context, &codecs),
        producer,
    )
}

pub fn publish_with_resources(
    directory: &Path,
    config: &RecoveryPackConfig,
    last_commit_seq: u64,
    resources: RecoveryPackResources<'_>,
    producer: impl FnOnce(&mut dyn FnMut(u64, &[u8]) -> Result<()>) -> Result<()>,
) -> Result<PublishedPack> {
    publish_inner(
        directory,
        config,
        last_commit_seq,
        producer,
        Hooks::default(),
        resources,
    )
}

#[cfg(any(test, feature = "fault-injection"))]
pub fn publish_with_faults(
    directory: &Path,
    config: &RecoveryPackConfig,
    last_commit_seq: u64,
    producer: impl FnOnce(&mut dyn FnMut(u64, &[u8]) -> Result<()>) -> Result<()>,
    controller: crate::FaultController,
) -> Result<PublishedPack> {
    publish_with_faults_and_governor(
        directory,
        config,
        last_commit_seq,
        producer,
        controller,
        &crate::default_governor()?,
        IoContext::maintenance(),
    )
}

#[cfg(any(test, feature = "fault-injection"))]
pub fn publish_with_faults_and_governor(
    directory: &Path,
    config: &RecoveryPackConfig,
    last_commit_seq: u64,
    producer: impl FnOnce(&mut dyn FnMut(u64, &[u8]) -> Result<()>) -> Result<()>,
    controller: crate::FaultController,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<PublishedPack> {
    let codecs = crate::default_codec_runtime();
    publish_with_faults_and_resources(
        directory,
        config,
        last_commit_seq,
        producer,
        controller,
        RecoveryPackResources::new(governor, context, &codecs),
    )
}

#[cfg(any(test, feature = "fault-injection"))]
pub fn publish_with_faults_and_resources(
    directory: &Path,
    config: &RecoveryPackConfig,
    last_commit_seq: u64,
    producer: impl FnOnce(&mut dyn FnMut(u64, &[u8]) -> Result<()>) -> Result<()>,
    controller: crate::FaultController,
    resources: RecoveryPackResources<'_>,
) -> Result<PublishedPack> {
    publish_inner(
        directory,
        config,
        last_commit_seq,
        producer,
        Hooks { controller },
        resources,
    )
}

fn publish_inner(
    directory: &Path,
    config: &RecoveryPackConfig,
    last_commit_seq: u64,
    producer: impl FnOnce(&mut dyn FnMut(u64, &[u8]) -> Result<()>) -> Result<()>,
    hooks: Hooks,
    resources: RecoveryPackResources<'_>,
) -> Result<PublishedPack> {
    config.validate()?;
    if last_commit_seq > config.max_records {
        return Err(format::limit("recovery pack record count exceeds capacity"));
    }
    let mut encoders = PageCodecEncoderPool::with_runtime(resources.page_codecs.clone());
    if let Some((_, key)) = compression_codec(config.compression) {
        resources
            .page_codecs
            .compression_probes()
            .require(config.compression_probe)
            .map_err(compression_probe_error)?;
        encoders
            .prepare(key, maximum_decoded(config))
            .map_err(codec_error)?;
    }
    let parent = directory
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    crate::namespace::ensure_directory(
        parent,
        resources.device_io,
        resources.context,
        resources.namespace_counters,
    )?;
    let namespace_capacity = reserve_namespace(
        parent,
        config.capacity_emergency_reserve_bytes,
        resources.device_io,
        resources.context,
        resources.capacity_counters,
    )?;
    let (inventory, created) = files::prepare(
        directory,
        config,
        resources.device_io,
        resources.context,
        resources.namespace_counters,
    )?;
    if created {
        hooks.hit(FaultPoint::DirectoryCreated)?;
    }
    let file_name = files::pack_name(inventory.next_id);
    let final_path = directory.join(&file_name);
    let temporary = directory.join(files::temporary_name(inventory.next_id));
    let mut file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&temporary)
        .map_err(format::io_error)?;
    hooks.hit(FaultPoint::TemporaryCreated)?;
    let governed = GovernedWriter::new(&mut file, resources.device_io.clone(), resources.context);
    let capacity = CapacityWriter::new(
        governed,
        directory,
        resources.device_io,
        resources.context,
        config.capacity_emergency_reserve_bytes,
        namespace_capacity.allocation_unit_bytes(),
        resources.capacity_counters,
    );
    let mut digesting = DigestingWriter::new(BufWriter::with_capacity(64 * 1024, capacity));
    let file_header = format::file_header(FileHeader {
        page_target: config.page_decoded_bytes as u32,
        first_seq: u64::from(last_commit_seq > 0),
        last_seq: last_commit_seq,
        records: last_commit_seq,
    });
    digesting
        .write_all(&file_header)
        .map_err(format::io_error)?;
    hooks.hit(FaultPoint::FileHeaderWritten)?;
    let mut writer = BodyWriter::new(config, &mut digesting, &hooks, encoders)?;
    producer(&mut |seq, payload| writer.push(seq, payload))?;
    writer.finish(last_commit_seq)?;
    let summary = writer.summary;
    hooks.hit(FaultPoint::BeforeFlush)?;
    digesting.flush().map_err(format::io_error)?;
    hooks.hit(FaultPoint::Flushed)?;
    let (buffered, digest, bytes) = digesting.finish();
    drop(buffered);
    if bytes > config.max_file_bytes {
        return Err(format::limit("recovery pack exceeds file byte capacity"));
    }
    hooks.hit(FaultPoint::BeforeFileSync)?;
    metadata_operation(resources.device_io, resources.context, || file.sync_all())
        .map_err(format::governed_io_error)?;
    hooks.hit(FaultPoint::FileSynced)?;
    hooks.hit(FaultPoint::BeforeLink)?;
    metadata_result_operation(resources.device_io, resources.context, || {
        fs::hard_link(&temporary, &final_path).map_err(|error| {
            if error.kind() == std::io::ErrorKind::AlreadyExists {
                StableError::new(
                    "RECOVERY_PACK_CONFLICT",
                    "immutable recovery pack already exists",
                )
            } else {
                format::io_error(error)
            }
        })
    })?;
    hooks.hit(FaultPoint::Linked)?;
    metadata_operation(resources.device_io, resources.context, || {
        fs::remove_file(&temporary)
    })
    .map_err(format::governed_io_error)?;
    hooks.hit(FaultPoint::TemporaryRemoved)?;
    hooks.hit(FaultPoint::BeforeDirectorySync)?;
    files::sync_directory(
        directory,
        resources.device_io,
        resources.context,
        resources.namespace_counters,
    )?;
    hooks.hit(FaultPoint::DirectorySynced)?;
    drop(namespace_capacity);
    Ok(PublishedPack {
        path: final_path,
        descriptor: PackDescriptor {
            format_version: format::FORMAT_VERSION,
            file_name,
            bytes,
            digest: Digest::from_blake3_bytes(digest),
            first_commit_seq: u64::from(last_commit_seq > 0),
            last_commit_seq,
            record_count: last_commit_seq,
            page_decoded_bytes: config.page_decoded_bytes,
            page_count: summary.pages,
            raw_pages: summary.raw_pages,
            compressed_pages: summary.compressed_pages,
            compression: config.compression,
        },
        codec_usage: summary.codec_usage,
    })
}

#[derive(Debug, Default, Clone, Copy)]
struct Summary {
    pages: u64,
    raw_pages: u64,
    compressed_pages: u64,
    codec_usage: RecoveryPackCodecUsage,
}

struct BodyWriter<'a, W> {
    config: &'a RecoveryPackConfig,
    output: &'a mut W,
    hooks: &'a Hooks,
    decoded: Vec<u8>,
    first_seq: u64,
    records: u32,
    next_seq: u64,
    encoders: PageCodecEncoderPool,
    summary: Summary,
    written: u64,
}

impl<'a, W: Write> BodyWriter<'a, W> {
    fn new(
        config: &'a RecoveryPackConfig,
        output: &'a mut W,
        hooks: &'a Hooks,
        encoders: PageCodecEncoderPool,
    ) -> Result<Self> {
        let mut decoded = Vec::new();
        decoded
            .try_reserve_exact(config.page_decoded_bytes)
            .map_err(|_| format::limit("recovery page allocation failed"))?;
        Ok(Self {
            config,
            output,
            hooks,
            decoded,
            first_seq: 0,
            records: 0,
            next_seq: 1,
            encoders,
            summary: Summary::default(),
            written: format::FILE_HEADER_BYTES as u64,
        })
    }

    fn push(&mut self, seq: u64, payload: &[u8]) -> Result<()> {
        if seq != self.next_seq {
            return Err(format::corrupt(
                "recovery pack input sequence is not contiguous",
            ));
        }
        if payload.len() > self.config.max_record_bytes {
            return Err(format::limit("recovery record exceeds byte capacity"));
        }
        let frame = format::RECORD_HEADER_BYTES
            .checked_add(payload.len())
            .ok_or_else(|| format::limit("record frame size overflow"))?;
        if !self.decoded.is_empty()
            && self
                .decoded
                .len()
                .checked_add(frame)
                .is_none_or(|size| size > self.config.page_decoded_bytes)
        {
            self.flush_page()?;
        }
        if self.decoded.is_empty() {
            self.first_seq = seq;
            if frame > self.decoded.capacity() {
                self.decoded
                    .try_reserve_exact(frame - self.decoded.capacity())
                    .map_err(|_| format::limit("dedicated recovery page allocation failed"))?;
            }
        }
        format::push_record(&mut self.decoded, seq, payload)?;
        self.summary.codec_usage.record_crc_calls =
            self.summary.codec_usage.record_crc_calls.saturating_add(1);
        self.summary.codec_usage.record_crc_bytes = self
            .summary
            .codec_usage
            .record_crc_bytes
            .saturating_add(to_u64(payload.len()));
        self.records = self
            .records
            .checked_add(1)
            .ok_or_else(|| format::limit("page record count overflow"))?;
        self.next_seq = self
            .next_seq
            .checked_add(1)
            .ok_or_else(|| format::limit("commit sequence exhausted"))?;
        if self.decoded.len() >= self.config.page_decoded_bytes {
            self.flush_page()?;
        }
        Ok(())
    }

    fn finish(&mut self, expected_last: u64) -> Result<()> {
        self.flush_page()?;
        let actual_last = self.next_seq - 1;
        if actual_last != expected_last {
            return Err(format::corrupt(
                "producer did not supply declared recovery range",
            ));
        }
        Ok(())
    }

    fn flush_page(&mut self) -> Result<()> {
        if self.decoded.is_empty() {
            return Ok(());
        }
        let decoded_crc32 = checksum::hash(&self.decoded);
        let (codec, encoded) =
            if let Some((format_codec, key)) = compression_codec(self.config.compression) {
                self.summary.codec_usage.compression_probe_calls = self
                    .summary
                    .codec_usage
                    .compression_probe_calls
                    .saturating_add(1);
                self.summary.codec_usage.compression_probe_input_bytes = self
                    .summary
                    .codec_usage
                    .compression_probe_input_bytes
                    .saturating_add(to_u64(self.decoded.len()));
                let should_attempt = self
                    .encoders
                    .runtime()
                    .compression_probes()
                    .require(self.config.compression_probe)
                    .map_err(compression_probe_error)?
                    .should_attempt(&self.decoded);
                if should_attempt {
                    self.summary.codec_usage.compression_attempts = self
                        .summary
                        .codec_usage
                        .compression_attempts
                        .saturating_add(1);
                    let maximum_decoded = maximum_decoded(self.config);
                    let before = self.encoders.usage();
                    let compressed = self
                        .encoders
                        .encode(
                            key,
                            &self.decoded,
                            maximum_decoded,
                            maximum_decoded.saturating_mul(2),
                        )
                        .map_err(codec_error);
                    self.summary
                        .codec_usage
                        .codec
                        .saturating_merge(self.encoders.usage().saturating_difference(before));
                    let compressed = compressed?;
                    if compressed
                        .len()
                        .checked_add(self.config.min_compression_savings_bytes)
                        .is_some_and(|size| size <= self.decoded.len())
                        && self.decoded.len()
                            <= compressed
                                .len()
                                .saturating_mul(self.config.max_expansion_ratio)
                                .max(self.config.page_decoded_bytes)
                    {
                        self.summary.codec_usage.compression_accepted_pages = self
                            .summary
                            .codec_usage
                            .compression_accepted_pages
                            .saturating_add(1);
                        (format_codec, compressed)
                    } else {
                        self.summary.codec_usage.compression_fallback_pages = self
                            .summary
                            .codec_usage
                            .compression_fallback_pages
                            .saturating_add(1);
                        (format::CODEC_RAW, self.decoded.clone())
                    }
                } else {
                    self.summary
                        .codec_usage
                        .compression_prescreen_rejected_pages = self
                        .summary
                        .codec_usage
                        .compression_prescreen_rejected_pages
                        .saturating_add(1);
                    (format::CODEC_RAW, self.decoded.clone())
                }
            } else {
                (format::CODEC_RAW, self.decoded.clone())
            };
        let encoded_len =
            u32::try_from(encoded.len()).map_err(|_| format::limit("encoded page exceeds u32"))?;
        let decoded_len = u32::try_from(self.decoded.len())
            .map_err(|_| format::limit("decoded page exceeds u32"))?;
        let last_seq = self.next_seq - 1;
        self.summary.codec_usage.encoded_crc_calls =
            self.summary.codec_usage.encoded_crc_calls.saturating_add(1);
        self.summary.codec_usage.encoded_crc_bytes = self
            .summary
            .codec_usage
            .encoded_crc_bytes
            .saturating_add(to_u64(encoded.len()));
        let encoded_crc32 = if codec == format::CODEC_RAW {
            decoded_crc32
        } else {
            self.summary.codec_usage.decoded_crc_calls =
                self.summary.codec_usage.decoded_crc_calls.saturating_add(1);
            self.summary.codec_usage.decoded_crc_bytes = self
                .summary
                .codec_usage
                .decoded_crc_bytes
                .saturating_add(to_u64(self.decoded.len()));
            checksum::hash(&encoded)
        };
        let header = format::page_header(PageHeader {
            codec,
            encoded_bytes: encoded_len,
            decoded_bytes: decoded_len,
            records: self.records,
            first_seq: self.first_seq,
            last_seq,
            encoded_crc32,
            decoded_crc32,
        });
        let addition = (header.len() as u64)
            .checked_add(encoded.len() as u64)
            .ok_or_else(|| format::limit("file byte count overflow"))?;
        self.written = self
            .written
            .checked_add(addition)
            .ok_or_else(|| format::limit("file byte count overflow"))?;
        if self.written > self.config.max_file_bytes {
            return Err(format::limit("recovery pack exceeds file byte capacity"));
        }
        self.output.write_all(&header).map_err(format::io_error)?;
        self.hooks.hit(FaultPoint::PageHeaderWritten)?;
        self.output.write_all(&encoded).map_err(format::io_error)?;
        self.hooks.hit(FaultPoint::PagePayloadWritten)?;
        self.summary.pages += 1;
        if codec == format::CODEC_RAW {
            self.summary.raw_pages += 1;
            self.summary.codec_usage.raw_pages =
                self.summary.codec_usage.raw_pages.saturating_add(1);
        } else {
            self.summary.compressed_pages += 1;
            self.summary.codec_usage.compressed_pages =
                self.summary.codec_usage.compressed_pages.saturating_add(1);
        }
        debug_assert!(self.summary.codec_usage.invariants_hold());
        self.decoded.clear();
        self.records = 0;
        Ok(())
    }
}

fn maximum_decoded(config: &RecoveryPackConfig) -> usize {
    config
        .max_record_bytes
        .saturating_add(format::RECORD_HEADER_BYTES)
        .max(config.page_decoded_bytes)
}

fn compression_codec(compression: PackCompression) -> Option<(u16, PageCodecKey)> {
    match compression {
        PackCompression::Raw => None,
        PackCompression::AdaptiveZstdLevel1 => {
            Some((format::CODEC_ZSTD_LEVEL1, PageCodecKey::zstd_level1()))
        }
        PackCompression::AdaptiveLz4Fast => {
            Some((format::CODEC_LZ4_FAST, PageCodecKey::lz4_fast()))
        }
    }
}

fn codec_error(error: StableError) -> StableError {
    if error.code == "PAGE_CODEC_MEMORY_LIMIT" {
        StableError {
            code: "RECOVERY_PACK_CODEC_MEMORY".into(),
            message: error.message,
            retryable: error.retryable,
        }
    } else {
        StableError::new("RECOVERY_PACK_CODEC", error.to_string())
    }
}

fn compression_probe_error(error: StableError) -> StableError {
    StableError::new("RECOVERY_PACK_COMPRESSION_PROBE", error.message)
}

fn to_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}
