use std::io;

use cognivium_common::{Digest, ResourceBudget, Result, StableError};

use crate::{ArtifactByteSource, ArtifactRangeSnapshot};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ArtifactScrubReport {
    pub checked_files: u32,
    pub checked_bytes: u64,
}

/// Re-reads and hashes every file in a verified range snapshot. Providers
/// remain responsible for reserving `buffer_bytes` and semantic decoding.
pub fn scrub_range_artifact(
    artifact: &ArtifactRangeSnapshot,
    budget: &mut ResourceBudget,
    buffer_bytes: usize,
) -> Result<ArtifactScrubReport> {
    if buffer_bytes == 0 {
        return Err(corrupt("artifact scrub buffer must be non-zero"));
    }
    if artifact.files.len() != artifact.manifest.body.files.len() {
        return Err(corrupt("artifact and manifest file sets disagree"));
    }
    let body = serde_json::to_vec(&artifact.manifest.body)
        .map_err(|error| corrupt(format!("manifest body is invalid: {error}")))?;
    if Digest::blake3(&body) != artifact.manifest.manifest_digest {
        return Err(corrupt("manifest digest is invalid"));
    }

    let mut checked_bytes = 0_u64;
    for (name, file) in &artifact.files {
        let manifest_file = artifact
            .manifest
            .body
            .files
            .get(name)
            .ok_or_else(|| corrupt("artifact file is absent from its manifest"))?;
        if manifest_file != &file.metadata || file.source.len() != file.metadata.bytes {
            return Err(corrupt("artifact file metadata is inconsistent"));
        }
        let (digest, bytes) = hash_source(file.source.as_ref(), budget, buffer_bytes)?;
        if digest != file.metadata.digest {
            return Err(corrupt("artifact file digest is invalid"));
        }
        checked_bytes = checked_bytes
            .checked_add(bytes)
            .ok_or_else(|| corrupt("artifact checked byte count overflows"))?;
    }
    let declared_bytes = artifact
        .manifest
        .body
        .files
        .values()
        .try_fold(0_u64, |total, file| {
            total
                .checked_add(file.bytes)
                .ok_or_else(|| corrupt("manifest total bytes overflow"))
        })?;
    if artifact.manifest.body.total_bytes != declared_bytes || checked_bytes != declared_bytes {
        return Err(corrupt("artifact total byte count is invalid"));
    }
    Ok(ArtifactScrubReport {
        checked_files: u32::try_from(artifact.files.len())
            .map_err(|_| corrupt("artifact file count exceeds u32"))?,
        checked_bytes,
    })
}

fn hash_source(
    source: &dyn ArtifactByteSource,
    budget: &mut ResourceBudget,
    buffer_bytes: usize,
) -> Result<(Digest, u64)> {
    let capacity = usize::try_from(source.len().min(buffer_bytes as u64))
        .map_err(|_| corrupt("artifact hash buffer exceeds address space"))?;
    let mut buffer = Vec::new();
    buffer
        .try_reserve_exact(capacity)
        .map_err(|_| memory("artifact hash buffer allocation failed"))?;
    buffer.resize(capacity, 0);
    let mut offset = 0_u64;
    let mut hasher = blake3::Hasher::new();
    while offset < source.len() {
        let bytes = usize::try_from((source.len() - offset).min(buffer_bytes as u64))
            .map_err(|_| corrupt("artifact hash span exceeds address space"))?;
        budget.consume_io(bytes as u64)?;
        source
            .read_exact_at(offset, &mut buffer[..bytes])
            .map_err(map_io)?;
        hasher.update(&buffer[..bytes]);
        offset = offset
            .checked_add(bytes as u64)
            .ok_or_else(|| corrupt("artifact hash offset overflows"))?;
    }
    Ok((
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes()),
        offset,
    ))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("ARTIFACT_SCRUB_CORRUPT", message)
}

fn map_io(error: io::Error) -> StableError {
    StableError::new("ARTIFACT_RANGE_IO", error.to_string())
}

fn memory(message: impl Into<String>) -> StableError {
    StableError {
        code: "ARTIFACT_SCRUB_MEMORY".into(),
        message: message.into(),
        retryable: true,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use cognivium_common::Deadline;
    use cognivium_types::{CommitSeq, Generation, IndexId, ProviderId};

    use super::*;
    use crate::{
        ArtifactFile, ArtifactKey, ArtifactManifest, ArtifactManifestBody, ArtifactManifestSeed,
        ArtifactRangeFile, FormatVersion, IndexWatermark,
    };

    #[derive(Debug)]
    struct MemorySource {
        bytes: Vec<u8>,
        calls: AtomicU64,
    }

    impl ArtifactByteSource for MemorySource {
        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let start = offset as usize;
            let end = start.saturating_add(output.len());
            output.copy_from_slice(
                self.bytes
                    .get(start..end)
                    .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?,
            );
            Ok(())
        }
    }

    fn snapshot(source: Arc<MemorySource>, digest: Digest) -> ArtifactRangeSnapshot {
        let metadata = ArtifactFile {
            bytes: source.len(),
            digest,
        };
        let seed = ArtifactManifestSeed {
            format: FormatVersion { major: 1, minor: 0 },
            key: ArtifactKey {
                index_id: IndexId::parse("test-index").unwrap(),
                generation: Generation(1),
            },
            provider: ProviderId::parse("test.provider").unwrap(),
            descriptor_digest: Digest::blake3(b"descriptor"),
            config_digest: Digest::blake3(b"config"),
            watermark: IndexWatermark {
                base_seq: CommitSeq(1),
                delta_seq: CommitSeq(1),
                schema_generation: Generation(1),
                policy_generation: Generation(1),
            },
        };
        let body = ArtifactManifestBody {
            seed,
            files: BTreeMap::from([("data.bin".to_owned(), metadata.clone())]),
            total_bytes: metadata.bytes,
        };
        let manifest = ArtifactManifest {
            manifest_digest: Digest::blake3(&serde_json::to_vec(&body).unwrap()),
            body,
        };
        ArtifactRangeSnapshot::new(
            manifest,
            BTreeMap::from([(
                "data.bin".to_owned(),
                ArtifactRangeFile::new(metadata, source),
            )]),
        )
    }

    fn budget(bytes: u64) -> ResourceBudget {
        ResourceBudget::new(1, bytes, Deadline::after(Duration::from_secs(1)))
    }

    #[test]
    fn hashes_every_byte_in_bounded_forward_chunks() {
        let source = Arc::new(MemorySource {
            bytes: (0..23).collect(),
            calls: AtomicU64::new(0),
        });
        let artifact = snapshot(source.clone(), Digest::blake3(&source.bytes));
        let report = scrub_range_artifact(&artifact, &mut budget(23), 7).unwrap();
        assert_eq!(report.checked_files, 1);
        assert_eq!(report.checked_bytes, 23);
        assert_eq!(source.calls.load(Ordering::Relaxed), 4);
    }

    #[test]
    fn budget_and_digest_fail_closed() {
        let source = Arc::new(MemorySource {
            bytes: vec![7; 23],
            calls: AtomicU64::new(0),
        });
        let artifact = snapshot(source.clone(), Digest::blake3(b"wrong"));
        let error = scrub_range_artifact(&artifact, &mut budget(6), 7).unwrap_err();
        assert_eq!(error.code, "BUDGET_EXCEEDED");
        assert_eq!(source.calls.load(Ordering::Relaxed), 0);
        let error = scrub_range_artifact(&artifact, &mut budget(23), 7).unwrap_err();
        assert_eq!(error.code, "ARTIFACT_SCRUB_CORRUPT");
    }
}
