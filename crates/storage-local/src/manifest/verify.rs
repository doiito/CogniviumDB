use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use cognivium_storage_columnar::{ByteSource, read_source_bytes};
use cognivium_types::CommitSeq;

use crate::config::LocalStorageConfig;
use crate::file_source;

use super::model::{
    CURRENT_FORMAT_VERSION, FileBinding, FileFormat, FileRole, Manifest, ManifestV3, RunBinding,
    TYPED_PROJECTION_CONTRACT_VERSION,
};

pub(crate) fn validate_structure(manifest: &Manifest, config: &LocalStorageConfig) -> Result<()> {
    if !(4..=CURRENT_FORMAT_VERSION).contains(&manifest.format_version)
        || manifest.generation == 0
        || manifest.durable_delta_watermark < manifest.base_watermark
        || manifest.bases.len() > config.max_base_segments
        || manifest.runs.len() > config.max_active_runs
    {
        return Err(corrupt(
            "storage manifest header, base count or run count is invalid",
        ));
    }
    let coverage = super::coverage_map(manifest, config)?;
    let mut names = BTreeSet::new();
    let mut ids = BTreeSet::new();
    let mut base_rows = 0usize;
    let mut base_bytes = 0usize;
    let mut previous_max = None;
    for base in &manifest.bases {
        validate_binding(&base.file)?;
        validate_typed_projection_binding(&base.file, manifest.format_version)?;
        base_rows = base_rows
            .checked_add(to_usize(base.file.row_count)?)
            .ok_or_else(|| limit("active base row count overflow"))?;
        base_bytes = base_bytes
            .checked_add(to_usize(base.file.bytes)?)
            .ok_or_else(|| limit("active base byte count overflow"))?;
        let range_is_empty = base.min_resource_id.is_none() && base.max_resource_id.is_none();
        let range_is_valid = base
            .min_resource_id
            .as_ref()
            .zip(base.max_resource_id.as_ref())
            .is_some_and(|(min, max)| min <= max);
        if base.file.role != FileRole::Base
            || !matches!(
                base.file.file_format,
                FileFormat::LegacyJsonV1 | FileFormat::ColumnarV2
            )
            || base.file.row_count > 0 && base.file.max_commit > coverage.maximum()
            || base.file.row_count == 0 && !range_is_empty
            || base.file.row_count > 0 && !range_is_valid
            || to_usize(base.file.row_count)? > config.max_base_segment_rows
            || to_usize(base.file.bytes)? > config.max_base_segment_bytes
            || !names.insert(base.file.name.as_str())
            || !ids.insert(base.file.file_id.as_str())
        {
            return Err(corrupt("storage base binding is inconsistent"));
        }
        if let Some((min, max)) = base
            .min_resource_id
            .as_ref()
            .zip(base.max_resource_id.as_ref())
        {
            if previous_max.is_some_and(|previous: &cognivium_types::ResourceId| previous >= min) {
                return Err(corrupt("storage base ranges overlap or are out of order"));
            }
            previous_max = Some(max);
        } else if manifest.bases.len() != 1 {
            return Err(corrupt("an empty compatibility base must be the only base"));
        }
    }
    if base_rows > config.max_active_base_rows || base_bytes > config.max_active_base_bytes {
        return Err(limit("active base rows or bytes exceed configured limit"));
    }
    validate_runs(
        manifest.format_version,
        manifest.base_watermark,
        manifest.durable_delta_watermark,
        &manifest.runs,
        &mut names,
        &mut ids,
        config,
    )
}

pub(crate) fn validate_v3_structure(
    manifest: &ManifestV3,
    config: &LocalStorageConfig,
) -> Result<()> {
    if manifest.format_version != 3
        || manifest.generation == 0
        || manifest.durable_delta_watermark < manifest.base_watermark
        || manifest.runs.len() > config.max_active_runs
    {
        return Err(corrupt(
            "storage v3 manifest header or run count is invalid",
        ));
    }
    let mut names = BTreeSet::new();
    let mut ids = BTreeSet::new();
    match &manifest.base {
        Some(base) => {
            validate_binding(base)?;
            validate_typed_projection_binding(base, 3)?;
            if base.role != FileRole::Base
                || !matches!(
                    base.file_format,
                    FileFormat::LegacyJsonV1 | FileFormat::ColumnarV2
                )
                || base.row_count > 0 && base.max_commit > manifest.base_watermark
                || to_usize(base.row_count)? > config.max_active_base_rows
                || to_usize(base.bytes)? > config.max_active_base_bytes
            {
                return Err(corrupt("storage v3 base binding is inconsistent"));
            }
            names.insert(base.name.as_str());
            ids.insert(base.file_id.as_str());
        }
        None if manifest.base_watermark != CommitSeq(0) => {
            return Err(corrupt("non-zero v3 base watermark requires a base file"));
        }
        None => {}
    }
    validate_runs(
        3,
        manifest.base_watermark,
        manifest.durable_delta_watermark,
        &manifest.runs,
        &mut names,
        &mut ids,
        config,
    )
}

fn validate_runs<'a>(
    manifest_version: u16,
    base_watermark: CommitSeq,
    durable_delta_watermark: CommitSeq,
    runs: &'a [RunBinding],
    names: &mut BTreeSet<&'a str>,
    ids: &mut BTreeSet<&'a str>,
    config: &LocalStorageConfig,
) -> Result<()> {
    let mut expected_start = base_watermark.0.checked_add(1).map(CommitSeq);
    let mut run_bytes = 0usize;
    for run in runs {
        validate_binding(&run.file)?;
        validate_typed_projection_binding(&run.file, manifest_version)?;
        run_bytes = run_bytes
            .checked_add(to_usize(run.file.bytes)?)
            .ok_or_else(|| limit("active run byte count overflow"))?;
        if run.file.role != FileRole::DeltaRun
            || run.file.file_format != FileFormat::DeltaRunV1
            || run.level > config.max_run_level
            || Some(run.coverage_start) != expected_start
            || run.coverage_start > run.coverage_end
            || run.file.row_count > 0
                && (run.file.min_commit < run.coverage_start
                    || run.file.max_commit > run.coverage_end)
            || !names.insert(&run.file.name)
            || !ids.insert(&run.file.file_id)
        {
            return Err(corrupt("storage run binding or coverage is inconsistent"));
        }
        expected_start = run.coverage_end.0.checked_add(1).map(CommitSeq);
    }
    if run_bytes > config.max_active_run_bytes {
        return Err(limit("active run bytes exceed configured limit"));
    }
    if runs.is_empty() {
        if durable_delta_watermark != base_watermark {
            return Err(corrupt("delta watermark requires a run coverage"));
        }
    } else if runs.last().map(|run| run.coverage_end) != Some(durable_delta_watermark) {
        return Err(corrupt("run coverage does not reach the durable watermark"));
    }
    Ok(())
}

pub(crate) fn validate_binding(binding: &FileBinding) -> Result<()> {
    validate_name(&binding.name)?;
    if binding.file_id.is_empty()
        || binding.file_id.len() > 64
        || binding.bytes == 0
        || binding.row_count == 0
            && (binding.min_commit != CommitSeq(0) || binding.max_commit != CommitSeq(0))
        || binding.row_count > 0 && binding.min_commit > binding.max_commit
    {
        return Err(corrupt("storage file binding metadata is invalid"));
    }
    Ok(())
}

fn validate_typed_projection_binding(binding: &FileBinding, manifest_version: u16) -> Result<()> {
    let Some(typed) = &binding.typed_projection else {
        return Ok(());
    };
    if manifest_version != CURRENT_FORMAT_VERSION
        || !matches!(
            binding.file_format,
            FileFormat::ColumnarV2 | FileFormat::DeltaRunV1
        )
        || typed.contract_version != TYPED_PROJECTION_CONTRACT_VERSION
        || !is_canonical_blake3(&typed.registry_digest)
    {
        return Err(corrupt(
            "storage typed projection binding is invalid for this Manifest",
        ));
    }
    Ok(())
}

fn is_canonical_blake3(digest: &cognivium_common::Digest) -> bool {
    digest.algorithm == "blake3"
        && digest.value.len() == 64
        && digest
            .value
            .bytes()
            .all(|value| value.is_ascii_digit() || (b'a'..=b'f').contains(&value))
}

pub(crate) fn read_bound_file(
    directory: &Path,
    binding: &FileBinding,
    config: &LocalStorageConfig,
    governor: &DeviceIoGovernor,
) -> Result<Vec<u8>> {
    validate_binding(binding)?;
    let path = directory.join(&binding.name);
    let maximum = maximum_file_bytes(binding, config)?;
    let source = file_source::open_verified_with_governor(
        &path,
        binding.bytes,
        &binding.digest,
        binding.crc32,
        maximum,
        governor,
    )?;
    let length = to_usize(source.len())?;
    Ok(read_source_bytes(source.as_ref(), 0, length)?.to_vec())
}

pub(crate) fn open_bound_source(
    directory: &Path,
    binding: &FileBinding,
    config: &LocalStorageConfig,
    governor: &DeviceIoGovernor,
) -> Result<Arc<dyn ByteSource>> {
    validate_binding(binding)?;
    let path = directory.join(&binding.name);
    file_source::open_bounded_with_governor(
        &path,
        binding.bytes,
        maximum_file_bytes(binding, config)?,
        governor,
    )
}

pub(crate) fn verify_source_integrity(
    binding: &FileBinding,
    digest: &cognivium_common::Digest,
    crc32: u32,
) -> Result<()> {
    if digest != &binding.digest || crc32 != binding.crc32 {
        return Err(corrupt("storage file checksum does not match manifest"));
    }
    Ok(())
}

fn maximum_file_bytes(binding: &FileBinding, config: &LocalStorageConfig) -> Result<usize> {
    let maximum = match binding.role {
        FileRole::Base => config.columnar.max_segment_bytes,
        FileRole::DeltaRun => config
            .columnar
            .max_segment_bytes
            .checked_add(1_024)
            .ok_or_else(|| limit("run file limit overflow"))?,
    };
    Ok(maximum)
}

pub(crate) fn active_paths(directory: &Path, manifest: &Manifest) -> Vec<PathBuf> {
    let mut paths = vec![directory.join("MANIFEST.json")];
    paths.extend(
        manifest
            .bases
            .iter()
            .map(|base| directory.join(&base.file.name)),
    );
    paths.extend(
        manifest
            .runs
            .iter()
            .map(|run| directory.join(&run.file.name)),
    );
    paths
}

pub(crate) fn validate_name(name: &str) -> Result<()> {
    let path = Path::new(name);
    if name.is_empty()
        || path.components().count() != 1
        || path.file_name().and_then(|value| value.to_str()) != Some(name)
    {
        return Err(corrupt("storage manifest contains an unsafe file name"));
    }
    Ok(())
}

pub(crate) fn require_regular_file(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    let metadata = crate::metadata_io::symlink_metadata(path, governor, context)?;
    if !metadata.file_type().is_file() {
        return Err(corrupt("storage manifest references a non-regular file"));
    }
    Ok(())
}

fn to_usize(value: u64) -> Result<usize> {
    usize::try_from(value).map_err(|_| limit("storage byte count exceeds address space"))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("STORAGE_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("STORAGE_LIMIT", message)
}
