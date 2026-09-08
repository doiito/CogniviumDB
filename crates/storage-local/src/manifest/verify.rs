use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use cognivium_common::{Result, StableError};
use cognivium_types::CommitSeq;

use crate::config::LocalStorageConfig;

use super::model::{FileBinding, FileFormat, FileRole, Manifest};

pub(crate) fn validate_structure(manifest: &Manifest, config: &LocalStorageConfig) -> Result<()> {
    if manifest.format_version != 3
        || manifest.generation == 0
        || manifest.durable_delta_watermark < manifest.base_watermark
        || manifest.runs.len() > config.max_active_runs
    {
        return Err(corrupt("storage manifest header or run count is invalid"));
    }
    match &manifest.base {
        Some(base) => {
            validate_binding(base)?;
            if base.role != FileRole::Base
                || !matches!(
                    base.file_format,
                    FileFormat::LegacyJsonV1 | FileFormat::ColumnarV2
                )
                || base.row_count > 0 && base.max_commit > manifest.base_watermark
            {
                return Err(corrupt("storage base binding is inconsistent"));
            }
        }
        None if manifest.base_watermark != CommitSeq(0) => {
            return Err(corrupt("non-zero base watermark requires a base file"));
        }
        None => {}
    }

    let mut names = BTreeSet::new();
    let mut ids = BTreeSet::new();
    if let Some(base) = &manifest.base {
        names.insert(base.name.as_str());
        ids.insert(base.file_id.as_str());
    }
    let mut expected_start = manifest.base_watermark.0.checked_add(1).map(CommitSeq);
    let mut run_bytes = 0usize;
    for run in &manifest.runs {
        validate_binding(&run.file)?;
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
    if manifest.runs.is_empty() {
        if manifest.durable_delta_watermark != manifest.base_watermark {
            return Err(corrupt("delta watermark requires a run coverage"));
        }
    } else if manifest.runs.last().map(|run| run.coverage_end)
        != Some(manifest.durable_delta_watermark)
    {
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

pub(crate) fn read_bound_file(
    directory: &Path,
    binding: &FileBinding,
    config: &LocalStorageConfig,
) -> Result<Vec<u8>> {
    validate_binding(binding)?;
    let path = directory.join(&binding.name);
    require_regular_file(&path)?;
    let metadata = fs::metadata(&path).map_err(io_error)?;
    let maximum = match binding.role {
        FileRole::Base => config.columnar.max_segment_bytes,
        FileRole::DeltaRun => config
            .columnar
            .max_segment_bytes
            .checked_add(1_024)
            .ok_or_else(|| limit("run file limit overflow"))?,
    };
    if metadata.len() != binding.bytes || to_usize(metadata.len())? > maximum {
        return Err(corrupt("storage file size does not match manifest"));
    }
    let bytes = fs::read(path).map_err(io_error)?;
    if cognivium_common::Digest::blake3(&bytes) != binding.digest
        || crc32fast::hash(&bytes) != binding.crc32
    {
        return Err(corrupt("storage file checksum does not match manifest"));
    }
    Ok(bytes)
}

pub(crate) fn active_paths(directory: &Path, manifest: &Manifest) -> Vec<PathBuf> {
    let mut paths = vec![directory.join("MANIFEST.json")];
    if let Some(base) = &manifest.base {
        paths.push(directory.join(&base.name));
    }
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

pub(crate) fn require_regular_file(path: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(io_error)?;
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

pub(crate) fn io_error(error: std::io::Error) -> StableError {
    StableError::new("IO_ERROR", error.to_string())
}
