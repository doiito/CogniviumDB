use crate::{
    WalConfig, WalManifest,
    faults::{FaultPoint, Hooks},
    files,
    frame::FrameVersion,
    model::{corrupt, limit},
};
use cognivium_common::{
    Result, StableError,
    publication::{IoAttempt, PublicationPhase},
};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext,
    stream_io::{metadata_operation, write_all},
};
use std::{fs::File, path::Path};

pub(crate) fn validate(manifest: &WalManifest, config: &WalConfig) -> Result<()> {
    if !matches!(manifest.format_version, 1..=3) {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "unsupported WAL Manifest version",
        ));
    }
    if (manifest.format_version == 1 && manifest.current_frame_version != 1)
        || (manifest.format_version >= 2 && manifest.current_frame_version != 2)
    {
        return Err(corrupt("WAL Manifest/current frame version mismatch"));
    }
    if manifest.generation == 0 {
        return Err(corrupt("zero WAL generation"));
    }
    if manifest.sealed.len() > config.max_sealed_segments {
        return Err(limit("sealed WAL count exceeds capacity"));
    }
    let mut previous_id = 0;
    let anchor = validate_anchor(manifest)?;
    let mut next_seq = anchor
        .checked_add(1)
        .ok_or_else(|| corrupt("WAL retention anchor sequence exhausted"))?;
    let mut previous_digest = None;
    let mut durable_head = anchor;
    for segment in &manifest.sealed {
        let version = FrameVersion::from_number(segment.frame_version)?;
        if manifest.format_version == 1 && version != FrameVersion::Legacy {
            return Err(corrupt("legacy WAL Manifest cannot contain v2 frames"));
        }
        if manifest.format_version == 3 && version != FrameVersion::Checksummed {
            return Err(corrupt(
                "anchored WAL Manifest cannot contain legacy frames",
            ));
        }
        if segment.id <= previous_id
            || segment.first_commit_seq != next_seq
            || segment.last_commit_seq < next_seq
            || segment.bytes < (version.header_len() + crate::frame::MARKER.len()) as u64
            || segment.previous_digest.as_ref() != previous_digest
            || segment.digest.algorithm != "blake3"
            || segment.digest.value.len() != 64
            || !segment
                .digest
                .value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(corrupt(
                "invalid WAL segment identity, coverage or digest chain",
            ));
        }
        next_seq = segment
            .last_commit_seq
            .checked_add(1)
            .ok_or_else(|| corrupt("WAL coverage overflow"))?;
        durable_head = segment.last_commit_seq;
        previous_id = segment.id;
        previous_digest = Some(&segment.digest);
    }
    if manifest.current_segment_id <= previous_id
        || manifest.current_first_commit_seq != next_seq
        || manifest.durable_head != durable_head
    {
        return Err(corrupt("WAL active segment or durable coverage mismatch"));
    }
    Ok(())
}

fn validate_anchor(manifest: &WalManifest) -> Result<u64> {
    let Some(anchor) = &manifest.retention_anchor else {
        if manifest.format_version == 3 {
            return Err(corrupt("WAL Manifest v3 lacks a retention anchor"));
        }
        return Ok(0);
    };
    if manifest.format_version != 3 {
        return Err(corrupt("WAL retention anchor is invalid"));
    }
    validate_anchor_fields(anchor)?;
    Ok(anchor.commit_seq)
}

/// Shared structural contract for plaintext v3 and authenticated v4 manifests.
pub(crate) fn validate_anchor_fields(anchor: &crate::WalRetentionAnchor) -> Result<()> {
    if anchor.commit_seq == 0
        || anchor.first_commit_seq != 1
        || anchor.last_commit_seq != anchor.commit_seq
        || anchor.record_count != anchor.commit_seq
        || anchor.provider.is_empty()
        || anchor.provider.len() > 64
        || !anchor
            .provider
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        || !valid_artifact_path(&anchor.artifact_path)
        || anchor.artifact_format_version == 0
        || anchor.artifact_bytes == 0
        || anchor.artifact_digest.algorithm != "blake3"
        || anchor.artifact_digest.value.len() != 64
        || !anchor
            .artifact_digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        || !anchor.provider_descriptor.is_object()
    {
        return Err(corrupt("WAL retention anchor is invalid"));
    }
    Ok(())
}

fn valid_artifact_path(path: &str) -> bool {
    !path.is_empty()
        && path.len() <= 1024
        && !path.starts_with('/')
        && !path.ends_with('/')
        && !path.contains('\\')
        && !path.bytes().any(|byte| byte.is_ascii_control())
        && path
            .split('/')
            .enumerate()
            .all(|(index, part)| index < 16 && !part.is_empty() && !matches!(part, "." | ".."))
}

pub(crate) fn encode(manifest: &WalManifest, config: &WalConfig) -> Result<Vec<u8>> {
    validate(manifest, config)?;
    let bytes = serde_json::to_vec_pretty(manifest)
        .map_err(|error| StableError::new("MANIFEST_INVALID", error.to_string()))?;
    if bytes.len() > config.max_manifest_bytes {
        return Err(limit("encoded WAL Manifest exceeds capacity"));
    }
    Ok(bytes)
}

pub(crate) fn read(
    directory: &Path,
    config: &WalConfig,
    governor: &DeviceIoGovernor,
    context: IoContext,
    namespace: &crate::namespace::WalNamespaceCounters,
) -> Result<(WalManifest, File)> {
    let opened = crate::namespace::verified_open(
        &directory.join(files::MANIFEST_NAME),
        false,
        governor,
        context,
        namespace,
    )?;
    let mut file = opened.file;
    let bytes = files::read_bounded(
        &mut file,
        opened.bytes,
        config.max_manifest_bytes,
        governor,
        context,
    )?;
    let manifest: WalManifest = serde_json::from_slice(&bytes)
        .map_err(|error| StableError::new("MANIFEST_INVALID", error.to_string()))?;
    validate(&manifest, config)?;
    Ok((manifest, file))
}

pub(crate) fn publish(
    directory: &Path,
    bytes: &[u8],
    attempt: &mut IoAttempt<'_>,
    hooks: &Hooks,
    governor: &DeviceIoGovernor,
    context: IoContext,
    namespace: &crate::namespace::WalNamespaceCounters,
) -> Result<()> {
    attempt.at(PublicationPhase::FileCreate);
    let temporary = files::temporary_path(directory);
    let mut file =
        crate::namespace::create_new_file(&temporary, false, true, governor, context, namespace)?;
    hooks.hit(FaultPoint::ManifestCreated)?;
    write_all(&mut file, bytes, governor, context)?;
    hooks.hit(FaultPoint::ManifestWritten)?;
    attempt.at(PublicationPhase::FileSync);
    metadata_operation(governor, context, || file.sync_all())?;
    hooks.hit(FaultPoint::ManifestFileSynced)?;
    attempt.at(PublicationPhase::PointerReplace);
    hooks.hit(FaultPoint::BeforeReplace)?;
    crate::namespace::replace(
        &temporary,
        &directory.join(files::MANIFEST_NAME),
        governor,
        context,
        namespace,
    )?;
    attempt.at(PublicationPhase::DirectorySync);
    hooks.hit(FaultPoint::ManifestReplaced)?;
    crate::namespace::sync_directory(directory, governor, context, namespace)?;
    attempt.at(PublicationPhase::MemoryInstall);
    hooks.hit(FaultPoint::ManifestDirectorySynced)?;
    Ok(())
}
