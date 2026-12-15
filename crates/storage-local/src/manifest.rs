mod coverage;
mod model;
mod verify;
pub(crate) use coverage::{CoverageMap, coverage_map, uniform_coverage};

use std::io::Cursor;
use std::path::Path;
use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError};
use cognivium_resource_governor::{DeviceIoGovernor, current_io_context};
use cognivium_storage_columnar::{
    ByteSource, ColumnCodecRegistry, ExpectedSegmentIntegrity, PhysicalRow, RowGroupCachePool,
    RowOperation, SegmentReader, SortedSegmentEncoder,
};
use cognivium_storage_delta::{ExpectedRunIntegrity, ImmutableRun, RunEncodeStats};
use cognivium_types::{CommitSeq, ResourceId};

use crate::config::LocalStorageConfig;
use crate::metadata_io;

pub(crate) use model::{
    BaseBinding, CURRENT_FORMAT_VERSION, FileBinding, FileFormat, FileRole, Manifest, RunBinding,
    TYPED_PROJECTION_CONTRACT_VERSION, TypedProjectionBinding,
};
use model::{LegacyManifest, LegacySegment, ManifestV3};
pub(crate) use verify::validate_structure;

const LEGACY_MAGIC: &str = "COGNIVIUM-BASE-1";

#[derive(Debug)]
pub(crate) struct OpenedManifest {
    pub manifest: Manifest,
    pub bases: Vec<SegmentReader>,
    pub runs: Vec<ImmutableRun>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TypedProjectionEligibility {
    Eligible,
    Unavailable,
}

pub(crate) fn typed_projection_eligibility(
    binding: &FileBinding,
    runtime_digest: Option<[u8; 32]>,
) -> TypedProjectionEligibility {
    let supported_file = matches!(
        binding.file_format,
        FileFormat::ColumnarV2 | FileFormat::DeltaRunV1
    );
    let Some((proof, runtime)) = binding.typed_projection.as_ref().zip(runtime_digest) else {
        return TypedProjectionEligibility::Unavailable;
    };
    if !supported_file
        || proof.contract_version != TYPED_PROJECTION_CONTRACT_VERSION
        || proof.registry_digest.algorithm != "blake3"
    {
        return TypedProjectionEligibility::Unavailable;
    }
    let Some(expected) = decode_digest(&proof.registry_digest.value) else {
        return TypedProjectionEligibility::Unavailable;
    };
    let different = expected
        .iter()
        .zip(runtime)
        .fold(0_u8, |difference, (left, right)| {
            difference | (left ^ right)
        });
    if different == 0 {
        TypedProjectionEligibility::Eligible
    } else {
        TypedProjectionEligibility::Unavailable
    }
}

fn decode_digest(value: &str) -> Option<[u8; 32]> {
    if value.len() != 64 {
        return None;
    }
    let mut output = [0_u8; 32];
    for (index, pair) in value.as_bytes().as_chunks::<2>().0.iter().enumerate() {
        output[index] = decode_hex(pair[0])?.checked_mul(16)? | decode_hex(pair[1])?;
    }
    Some(output)
}

const fn decode_hex(value: u8) -> Option<u8> {
    match value {
        b'0'..=b'9' => Some(value - b'0'),
        b'a'..=b'f' => Some(value - b'a' + 10),
        _ => None,
    }
}

pub(crate) fn open(
    directory: &Path,
    config: &LocalStorageConfig,
    cache: &RowGroupCachePool,
    codecs: &Arc<ColumnCodecRegistry>,
    governor: &DeviceIoGovernor,
) -> Result<Option<OpenedManifest>> {
    let manifest_path = directory.join("MANIFEST.json");
    let context = current_io_context();
    if metadata_io::optional_symlink_metadata(&manifest_path, governor, context)?.is_none() {
        return Ok(None);
    }
    verify::require_regular_file(&manifest_path, governor, context)?;
    let metadata = metadata_io::metadata(&manifest_path, governor, context)?;
    if usize::try_from(metadata.len())
        .ok()
        .is_none_or(|bytes| bytes == 0 || bytes > config.max_manifest_bytes)
    {
        return Err(limit("storage manifest exceeds configured byte limit"));
    }
    let bytes = read_manifest_bytes(&manifest_path, metadata.len(), governor)?;
    let value: serde_json::Value = serde_json::from_slice(&bytes).map_err(json_error)?;
    let version = value
        .get("format_version")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| corrupt("storage manifest has no format version"))?;
    match version {
        1 | 2 => open_legacy_manifest(directory, &bytes, config, cache, codecs, governor),
        3 => open_v3(directory, &bytes, config, cache, codecs, governor),
        version if (4..=u64::from(CURRENT_FORMAT_VERSION)).contains(&version) => {
            open_v4(directory, &bytes, config, cache, codecs, governor)
        }
        _ => Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "unsupported storage manifest",
        )),
    }
    .map(Some)
}

fn open_legacy_manifest(
    directory: &Path,
    bytes: &[u8],
    config: &LocalStorageConfig,
    cache: &RowGroupCachePool,
    codecs: &Arc<ColumnCodecRegistry>,
    governor: &DeviceIoGovernor,
) -> Result<OpenedManifest> {
    let legacy: LegacyManifest = serde_json::from_slice(bytes).map_err(json_error)?;
    if !matches!(legacy.format_version, 1 | 2) || legacy.generation == 0 {
        return Err(corrupt("legacy storage manifest header is invalid"));
    }
    let provisional = FileBinding {
        file_id: format!("legacy-{:020}", legacy.generation),
        name: legacy.segment,
        role: FileRole::Base,
        file_format: if legacy.format_version == 1 {
            FileFormat::LegacyJsonV1
        } else {
            FileFormat::ColumnarV2
        },
        bytes: legacy.bytes,
        digest: legacy.digest,
        crc32: legacy.crc32,
        row_count: legacy.row_count,
        min_commit: CommitSeq(0),
        max_commit: CommitSeq(0),
        typed_projection: None,
    };
    let reader = if legacy.format_version == 1 {
        let segment = verify::read_bound_file(directory, &provisional, config, governor)?;
        open_legacy_segment(&segment, legacy.commit_seq, config, cache, codecs)?
    } else {
        let source = verify::open_bound_source(directory, &provisional, config, governor)?;
        let reader = SegmentReader::open_source_region_with_cache_and_codecs(
            source,
            0..provisional.bytes,
            config.columnar.clone(),
            cache.clone(),
            codecs.clone(),
        )
        .map_err(format_error)?;
        verify::verify_source_integrity(&provisional, reader.file_digest(), reader.file_crc32())?;
        reader
    };
    if legacy.format_version == 2 && legacy.row_count != reader.row_count() as u64 {
        return Err(corrupt("legacy v2 row count does not match its segment"));
    }
    if reader.row_count() > 0 && reader.max_commit() > legacy.commit_seq {
        return Err(corrupt(
            "legacy base contains rows newer than its watermark",
        ));
    }
    let file = binding_from_reader(
        provisional.file_id,
        provisional.name,
        provisional.file_format,
        provisional.bytes,
        provisional.digest,
        provisional.crc32,
        &reader,
    )?;
    let base = base_binding_from_file(file, &reader)?;
    Ok(OpenedManifest {
        manifest: Manifest {
            format_version: 4,
            generation: legacy.generation,
            base_watermark: legacy.commit_seq,
            durable_delta_watermark: legacy.commit_seq,
            bases: vec![base],
            runs: Vec::new(),
            range_watermarks: None,
        },
        bases: vec![reader],
        runs: Vec::new(),
    })
}

fn open_v3(
    directory: &Path,
    bytes: &[u8],
    config: &LocalStorageConfig,
    cache: &RowGroupCachePool,
    codecs: &Arc<ColumnCodecRegistry>,
    governor: &DeviceIoGovernor,
) -> Result<OpenedManifest> {
    let legacy: ManifestV3 = serde_json::from_slice(bytes).map_err(json_error)?;
    verify::validate_v3_structure(&legacy, config)?;
    let opened_base = legacy
        .base
        .as_ref()
        .map(|binding| {
            open_base(
                directory,
                binding,
                legacy.base_watermark,
                config,
                cache,
                codecs,
                governor,
            )
        })
        .transpose()?;
    let bases = legacy
        .base
        .into_iter()
        .zip(opened_base.iter())
        .map(|(binding, reader)| base_binding_from_file(binding, reader))
        .collect::<Result<Vec<_>>>()?;
    let manifest = Manifest {
        format_version: 4,
        generation: legacy.generation,
        base_watermark: legacy.base_watermark,
        durable_delta_watermark: legacy.durable_delta_watermark,
        bases,
        runs: legacy.runs,
        range_watermarks: None,
    };
    verify::validate_structure(&manifest, config)?;
    let runs = manifest
        .runs
        .iter()
        .map(|binding| open_run(directory, binding, config, cache, codecs, governor))
        .collect::<Result<Vec<_>>>()?;
    Ok(OpenedManifest {
        manifest,
        bases: opened_base.into_iter().collect(),
        runs,
    })
}

fn open_v4(
    directory: &Path,
    bytes: &[u8],
    config: &LocalStorageConfig,
    cache: &RowGroupCachePool,
    codecs: &Arc<ColumnCodecRegistry>,
    governor: &DeviceIoGovernor,
) -> Result<OpenedManifest> {
    let manifest: Manifest = serde_json::from_slice(bytes).map_err(json_error)?;
    verify::validate_structure(&manifest, config)?;
    let coverage = coverage_map(&manifest, config)?;
    let bases = manifest
        .bases
        .iter()
        .map(|binding| {
            let reader = open_base(
                directory,
                &binding.file,
                if binding.file.file_format == FileFormat::LegacyJsonV1 {
                    manifest.base_watermark
                } else {
                    coverage.maximum()
                },
                config,
                cache,
                codecs,
                governor,
            )?;
            validate_base_range(&reader, binding)?;
            Ok(reader)
        })
        .collect::<Result<Vec<_>>>()?;
    let runs = manifest
        .runs
        .iter()
        .map(|binding| open_run(directory, binding, config, cache, codecs, governor))
        .collect::<Result<Vec<_>>>()?;
    Ok(OpenedManifest {
        manifest,
        bases,
        runs,
    })
}

fn open_base(
    directory: &Path,
    binding: &FileBinding,
    watermark: CommitSeq,
    config: &LocalStorageConfig,
    cache: &RowGroupCachePool,
    codecs: &Arc<ColumnCodecRegistry>,
    governor: &DeviceIoGovernor,
) -> Result<SegmentReader> {
    let file_codecs = codecs_for_binding(binding, codecs);
    let reader = match binding.file_format {
        FileFormat::LegacyJsonV1 => {
            let bytes = verify::read_bound_file(directory, binding, config, governor)?;
            open_legacy_segment(&bytes, watermark, config, cache, &file_codecs)?
        }
        FileFormat::ColumnarV2 => {
            let source = verify::open_bound_source(directory, binding, config, governor)?;
            open_columnar_base_source(source, binding, config, cache, file_codecs)?
        }
        FileFormat::DeltaRunV1 => return Err(corrupt("base binding references a delta run")),
    };
    validate_reader_binding(&reader, binding)?;
    if reader.row_count() > 0 && reader.max_commit() > watermark {
        return Err(corrupt("base rows exceed the base watermark"));
    }
    Ok(reader)
}

fn open_columnar_base_source(
    source: Arc<dyn ByteSource>,
    binding: &FileBinding,
    config: &LocalStorageConfig,
    cache: &RowGroupCachePool,
    codecs: Arc<ColumnCodecRegistry>,
) -> Result<SegmentReader> {
    let reader = SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
        source,
        0..binding.bytes,
        config.columnar.clone(),
        cache.clone(),
        codecs,
        ExpectedSegmentIntegrity {
            digest: binding.digest.clone(),
            crc32: binding.crc32,
            row_count: usize::try_from(binding.row_count)
                .map_err(|_| limit("base row count exceeds address space"))?,
        },
    )
    .map_err(format_error)?;
    verify::verify_source_integrity(binding, reader.file_digest(), reader.file_crc32())?;
    Ok(reader)
}

pub(crate) fn open_encrypted_base_source(
    source: Arc<dyn ByteSource>,
    binding: &BaseBinding,
    watermark: CommitSeq,
    config: &LocalStorageConfig,
    cache: &RowGroupCachePool,
    codecs: &Arc<ColumnCodecRegistry>,
) -> Result<SegmentReader> {
    if binding.file.file_format != FileFormat::ColumnarV2 {
        return Err(corrupt("encrypted base binding is not columnar"));
    }
    let reader = open_columnar_base_source(
        source,
        &binding.file,
        config,
        cache,
        codecs_for_binding(&binding.file, codecs),
    )?;
    validate_reader_binding(&reader, &binding.file)?;
    if reader.row_count() > 0 && reader.max_commit() > watermark {
        return Err(corrupt("base rows exceed the base watermark"));
    }
    validate_base_range(&reader, binding)?;
    Ok(reader)
}

fn open_run(
    directory: &Path,
    binding: &RunBinding,
    config: &LocalStorageConfig,
    cache: &RowGroupCachePool,
    codecs: &Arc<ColumnCodecRegistry>,
    governor: &DeviceIoGovernor,
) -> Result<ImmutableRun> {
    let file_codecs = codecs_for_binding(&binding.file, codecs);
    let source = verify::open_bound_source(directory, &binding.file, config, governor)?;
    open_run_source(source, binding, config, cache, file_codecs)
}

fn open_run_source(
    source: Arc<dyn ByteSource>,
    binding: &RunBinding,
    config: &LocalStorageConfig,
    cache: &RowGroupCachePool,
    codecs: Arc<ColumnCodecRegistry>,
) -> Result<ImmutableRun> {
    let run = ImmutableRun::open_source_region_with_cache_and_codecs_manifest_bound(
        source,
        0..binding.file.bytes,
        config.columnar.clone(),
        cache.clone(),
        codecs,
        ExpectedRunIntegrity {
            digest: binding.file.digest.clone(),
            crc32: binding.file.crc32,
            row_count: usize::try_from(binding.file.row_count)
                .map_err(|_| limit("run row count exceeds address space"))?,
        },
    )
    .map_err(format_error)?;
    verify::verify_source_integrity(&binding.file, run.file_digest(), run.file_crc32())?;
    if run.level() != binding.level
        || run.coverage_start() != binding.coverage_start
        || run.coverage_end() != binding.coverage_end
        || run.row_count() as u64 != binding.file.row_count
        || run.min_commit() != binding.file.min_commit
        || run.max_commit() != binding.file.max_commit
    {
        return Err(corrupt("delta run does not match its manifest binding"));
    }
    Ok(run)
}

pub(crate) fn open_encrypted_run_source(
    source: Arc<dyn ByteSource>,
    binding: &RunBinding,
    config: &LocalStorageConfig,
    cache: &RowGroupCachePool,
    codecs: &Arc<ColumnCodecRegistry>,
) -> Result<ImmutableRun> {
    open_run_source(
        source,
        binding,
        config,
        cache,
        codecs_for_binding(&binding.file, codecs),
    )
}

fn open_legacy_segment(
    bytes: &[u8],
    watermark: CommitSeq,
    config: &LocalStorageConfig,
    cache: &RowGroupCachePool,
    codecs: &Arc<ColumnCodecRegistry>,
) -> Result<SegmentReader> {
    let segment: LegacySegment = serde_json::from_slice(bytes).map_err(json_error)?;
    if segment.magic != LEGACY_MAGIC || segment.commit_seq != watermark {
        return Err(corrupt("legacy checkpoint header does not match manifest"));
    }
    let mut rows = Vec::new();
    for (id, versions) in segment.versions {
        for version in versions {
            if version.commit_seq > watermark {
                return Err(corrupt("legacy checkpoint contains a future row"));
            }
            let operation = match version.operation {
                cognivium_storage_api::MutationOperation::Put => RowOperation::Put,
                cognivium_storage_api::MutationOperation::Delete => RowOperation::Delete,
            };
            rows.push(PhysicalRow {
                resource_id: id.clone(),
                commit_seq: version.commit_seq,
                type_url: version.type_url,
                schema_version: version.schema_version,
                operation,
                payload: if operation == RowOperation::Delete {
                    Vec::new()
                } else {
                    version.payload
                },
            });
        }
    }
    rows.sort_by(|left, right| {
        (&left.resource_id, left.commit_seq).cmp(&(&right.resource_id, right.commit_seq))
    });
    let mut encoder = SortedSegmentEncoder::with_sink_at_and_codecs_and_memory(
        Cursor::new(Vec::new()),
        0,
        config.columnar.clone(),
        codecs.clone(),
        cache.encode_memory_pool(),
    )?;
    for row in rows {
        encoder.push(row)?;
    }
    let (encoded, _) = encoder.finish()?;
    let length = encoded.len() as u64;
    let source: Arc<dyn cognivium_storage_columnar::ByteSource> = Arc::new(
        cognivium_storage_columnar::MemoryByteSource::from_vec(encoded),
    );
    SegmentReader::open_source_region_with_cache_and_codecs(
        source,
        0..length,
        config.columnar.clone(),
        cache.clone(),
        codecs.clone(),
    )
}

pub(crate) fn bind_base(
    file_id: String,
    name: String,
    encoded_bytes: usize,
    digest: Digest,
    crc32: u32,
    reader: &SegmentReader,
    codecs: &ColumnCodecRegistry,
) -> Result<BaseBinding> {
    let mut file = binding_from_reader(
        file_id,
        name,
        FileFormat::ColumnarV2,
        to_u64(encoded_bytes)?,
        digest,
        crc32,
        reader,
    )?;
    file.typed_projection = typed_projection_binding(codecs);
    base_binding_from_file(file, reader)
}

pub(crate) fn bind_run(
    file_id: String,
    name: String,
    encoded_bytes: usize,
    digest: Digest,
    crc32: u32,
    run: &ImmutableRun,
    codecs: &ColumnCodecRegistry,
) -> Result<RunBinding> {
    Ok(RunBinding {
        file: FileBinding {
            file_id,
            name,
            role: FileRole::DeltaRun,
            file_format: FileFormat::DeltaRunV1,
            bytes: to_u64(encoded_bytes)?,
            digest,
            crc32,
            row_count: to_u64(run.row_count())?,
            min_commit: run.min_commit(),
            max_commit: run.max_commit(),
            typed_projection: typed_projection_binding(codecs),
        },
        level: run.level(),
        coverage_start: run.coverage_start(),
        coverage_end: run.coverage_end(),
    })
}

/// Binds encoder output before the encrypted reader is available. The v7
/// publisher must still reopen and verify every claimed logical field.
#[derive(Debug)]
pub(crate) struct EncodedBaseMetadata {
    pub min_resource_id: Option<ResourceId>,
    pub max_resource_id: Option<ResourceId>,
    pub min_commit: CommitSeq,
    pub max_commit: CommitSeq,
}

pub(crate) fn bind_encoded_base(
    file_id: String,
    name: String,
    stats: &cognivium_storage_columnar::SegmentEncodeStats,
    metadata: EncodedBaseMetadata,
    codecs: &ColumnCodecRegistry,
) -> Result<BaseBinding> {
    Ok(BaseBinding {
        file: FileBinding {
            file_id,
            name,
            role: FileRole::Base,
            file_format: FileFormat::ColumnarV2,
            bytes: to_u64(stats.encoded_bytes)?,
            digest: stats.digest.clone(),
            crc32: stats.crc32,
            row_count: to_u64(stats.rows)?,
            min_commit: metadata.min_commit,
            max_commit: metadata.max_commit,
            typed_projection: typed_projection_binding(codecs),
        },
        min_resource_id: metadata.min_resource_id,
        max_resource_id: metadata.max_resource_id,
    })
}

/// Encoder metadata that the authenticated publisher independently verifies.
pub(crate) struct EncodedRunMetadata {
    pub min_commit: CommitSeq,
    pub max_commit: CommitSeq,
    pub coverage_start: CommitSeq,
    pub coverage_end: CommitSeq,
    pub level: u8,
}

pub(crate) fn bind_encoded_run(
    file_id: String,
    name: String,
    stats: &RunEncodeStats,
    metadata: EncodedRunMetadata,
    codecs: &ColumnCodecRegistry,
) -> Result<RunBinding> {
    Ok(RunBinding {
        file: FileBinding {
            file_id,
            name,
            role: FileRole::DeltaRun,
            file_format: FileFormat::DeltaRunV1,
            bytes: to_u64(stats.encoded_bytes)?,
            digest: stats.digest.clone(),
            crc32: stats.crc32,
            row_count: to_u64(stats.rows)?,
            min_commit: metadata.min_commit,
            max_commit: metadata.max_commit,
            typed_projection: typed_projection_binding(codecs),
        },
        level: metadata.level,
        coverage_start: metadata.coverage_start,
        coverage_end: metadata.coverage_end,
    })
}

fn binding_from_reader(
    file_id: String,
    name: String,
    file_format: FileFormat,
    bytes: u64,
    digest: Digest,
    crc32: u32,
    reader: &SegmentReader,
) -> Result<FileBinding> {
    Ok(FileBinding {
        file_id,
        name,
        role: FileRole::Base,
        file_format,
        bytes,
        digest,
        crc32,
        row_count: to_u64(reader.row_count())?,
        min_commit: reader.min_commit(),
        max_commit: reader.max_commit(),
        typed_projection: None,
    })
}

pub(crate) fn upgrade_for_publish(manifest: &mut Manifest) {
    if manifest.range_watermarks.is_none() {
        manifest.range_watermarks =
            uniform_coverage(CURRENT_FORMAT_VERSION, manifest.base_watermark);
    }
    manifest.format_version = CURRENT_FORMAT_VERSION;
}

fn typed_projection_binding(codecs: &ColumnCodecRegistry) -> Option<TypedProjectionBinding> {
    let registry = codecs.typed_projections();
    (!registry.is_empty()).then(|| TypedProjectionBinding {
        contract_version: TYPED_PROJECTION_CONTRACT_VERSION,
        registry_digest: Digest::from_blake3_bytes(registry.digest()),
    })
}

fn codecs_for_binding(
    binding: &FileBinding,
    codecs: &Arc<ColumnCodecRegistry>,
) -> Arc<ColumnCodecRegistry> {
    let registry = codecs.typed_projections();
    let runtime_digest = (!registry.is_empty()).then(|| registry.digest());
    if typed_projection_eligibility(binding, runtime_digest) == TypedProjectionEligibility::Eligible
    {
        codecs.clone()
    } else {
        Arc::new(codecs.without_typed_projections())
    }
}

fn base_binding_from_file(file: FileBinding, reader: &SegmentReader) -> Result<BaseBinding> {
    let (min_resource_id, max_resource_id) = match reader.resource_range() {
        Some((min, max)) => (
            Some(ResourceId::parse(min).map_err(|_| corrupt("base minimum ID is invalid"))?),
            Some(ResourceId::parse(max).map_err(|_| corrupt("base maximum ID is invalid"))?),
        ),
        None => (None, None),
    };
    Ok(BaseBinding {
        file,
        min_resource_id,
        max_resource_id,
    })
}

fn validate_base_range(reader: &SegmentReader, binding: &BaseBinding) -> Result<()> {
    let actual = reader.resource_range();
    let expected = binding
        .min_resource_id
        .as_ref()
        .zip(binding.max_resource_id.as_ref())
        .map(|(min, max)| (min.as_str(), max.as_str()));
    if actual != expected {
        return Err(corrupt("base segment range does not match its binding"));
    }
    Ok(())
}

fn validate_reader_binding(reader: &SegmentReader, binding: &FileBinding) -> Result<()> {
    if reader.row_count() as u64 != binding.row_count
        || reader.min_commit() != binding.min_commit
        || reader.max_commit() != binding.max_commit
    {
        return Err(corrupt("base segment does not match its manifest binding"));
    }
    Ok(())
}

pub(crate) fn encode(manifest: &Manifest, config: &LocalStorageConfig) -> Result<Vec<u8>> {
    verify::validate_structure(manifest, config)?;
    let bytes = serde_json::to_vec_pretty(manifest).map_err(json_error)?;
    if bytes.len() > config.max_manifest_bytes {
        return Err(limit("encoded storage manifest exceeds configured limit"));
    }
    Ok(bytes)
}

pub(crate) fn active_files(
    directory: &Path,
    config: &LocalStorageConfig,
    cache: &RowGroupCachePool,
    codecs: &Arc<ColumnCodecRegistry>,
    governor: &DeviceIoGovernor,
) -> Result<crate::BackupFiles> {
    let Some(opened) = open(directory, config, cache, codecs, governor)? else {
        return Ok(crate::BackupFiles::default());
    };
    let view = crate::read_view::FileReadView::new(
        opened.manifest,
        opened.bases.into_iter().map(std::sync::Arc::new).collect(),
        opened.runs.into_iter().map(std::sync::Arc::new).collect(),
        config,
    )?;
    let files = verify::active_paths(directory, &view.manifest);
    let mut integrity = std::collections::BTreeMap::new();
    for binding in view
        .manifest
        .bases
        .iter()
        .map(|base| &base.file)
        .chain(view.manifest.runs.iter().map(|run| &run.file))
    {
        integrity.insert(
            directory.join(&binding.name),
            cognivium_common::stream_io::FileIntegrity {
                bytes: binding.bytes,
                digest: binding.digest.clone(),
            },
        );
    }
    let path = directory.join("MANIFEST.json");
    let context = current_io_context();
    let file = metadata_io::open_read(&path, governor, context)?;
    let bytes = metadata_io::file_metadata(&file, governor, context)?.len();
    if bytes > config.max_manifest_bytes as u64 {
        return Err(limit("backup manifest byte limit"));
    }
    let manifest = read_manifest_bytes(&path, bytes, governor)?;
    let digest = Digest::blake3(&manifest);
    integrity.insert(
        path,
        cognivium_common::stream_io::FileIntegrity { bytes, digest },
    );
    Ok(crate::BackupFiles {
        files,
        integrity,
        _encrypted_control: None,
    })
}

fn read_manifest_bytes(path: &Path, bytes: u64, governor: &DeviceIoGovernor) -> Result<Vec<u8>> {
    let length = usize::try_from(bytes).map_err(|_| limit("storage manifest byte limit"))?;
    let context = current_io_context();
    let mut file = metadata_io::open_read(path, governor, context)?;
    let mut output = vec![0u8; length];
    cognivium_resource_governor::stream_io::read_exact(&mut file, &mut output, governor, context)?;
    if metadata_io::file_metadata(&file, governor, context)?.len() != bytes {
        return Err(corrupt("storage manifest length changed while reading"));
    }
    Ok(output)
}

fn to_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| limit("storage count exceeds u64"))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("STORAGE_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("STORAGE_LIMIT", message)
}

fn json_error(error: serde_json::Error) -> StableError {
    StableError::new("SERIALIZATION_ERROR", error.to_string())
}

fn format_error(error: StableError) -> StableError {
    match error.code.as_str() {
        "INCOMPATIBLE_FORMAT" | "IO_ERROR" => error,
        "COLUMNAR_LIMIT" | "COLUMNAR_CACHE_LIMIT" | "DELTA_RUN_LIMIT" => {
            StableError::new("STORAGE_LIMIT", error.message)
        }
        _ => StableError::new("STORAGE_CORRUPT", error.message),
    }
}
