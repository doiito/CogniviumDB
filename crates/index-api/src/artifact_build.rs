use std::fmt::Debug;
use std::io::{Read, Seek, Write};
use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError};

use crate::{ArtifactByteSource, ArtifactFile};

const COPY_BUFFER_BYTES: usize = 64 * 1024;

/// A single, bounded, sequential artifact file serialization pass.
pub trait ArtifactFileEmitter: Debug {
    fn maximum_bytes(&self) -> u64;
    fn emit(&mut self, output: &mut dyn Write) -> Result<()>;
}

/// Store-owned private staging file with bounded random access. Providers
/// never receive a filesystem path and cannot escape the workspace namespace.
pub trait ArtifactReadWriteSeek: Read + Write + Seek + Debug {}

impl<T: Read + Write + Seek + Debug> ArtifactReadWriteSeek for T {}

/// A single consume-once serialization pass that requires header/back-link
/// rewrites and final readback before the scratch artifact becomes visible to
/// the remainder of the build.
pub trait ArtifactSeekableFileEmitter: Debug {
    fn maximum_bytes(&self) -> u64;

    /// Maximum distance from the then-current logical EOF to the earliest
    /// byte outside the first 64 KiB touched by a non-append write. This also
    /// covers a write that begins in the first 64 KiB and crosses its end.
    ///
    /// `Some(0)` means all rewrites are confined to the first 64 KiB. Stores
    /// with immutable encrypted staging use this declaration to reserve a
    /// bounded in-memory rewrite tail before accepting the emitter. The
    /// default is deliberately unknown so such stores fail closed, while
    /// fully mutable plaintext workspaces remain compatible.
    fn maximum_rewrite_lag_bytes(&self) -> Option<u64> {
        None
    }

    fn emit(&mut self, output: &mut dyn ArtifactReadWriteSeek) -> Result<()>;
}

/// Consume-once, bounded copy from an already verified range source into a
/// sequential final artifact. The source digest is recomputed while copying;
/// provider-specific semantic verification remains the caller's duty.
#[derive(Debug)]
pub struct VerifiedArtifactCopyEmitter {
    source: Arc<dyn ArtifactByteSource>,
    expected: ArtifactFile,
    consumed: bool,
}

impl VerifiedArtifactCopyEmitter {
    pub fn new(source: Arc<dyn ArtifactByteSource>, expected: ArtifactFile) -> Result<Self> {
        validate_blake3(&expected.digest)?;
        if source.len() != expected.bytes {
            return Err(contract(
                "artifact copy source length disagrees with expected metadata",
            ));
        }
        Ok(Self {
            source,
            expected,
            consumed: false,
        })
    }
}

impl ArtifactFileEmitter for VerifiedArtifactCopyEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.expected.bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.consumed {
            return Err(contract("artifact copy emitter cannot be consumed twice"));
        }
        self.consumed = true;
        let mut buffer = vec![0_u8; COPY_BUFFER_BYTES];
        let mut offset = 0_u64;
        let mut hasher = blake3::Hasher::new();
        while offset < self.expected.bytes {
            let remaining = self.expected.bytes - offset;
            let count = usize::try_from(remaining.min(COPY_BUFFER_BYTES as u64))
                .map_err(|_| contract("artifact copy range exceeds usize"))?;
            self.source
                .read_exact_at(offset, &mut buffer[..count])
                .map_err(|error| StableError::new("ARTIFACT_SOURCE_IO", error.to_string()))?;
            hasher.update(&buffer[..count]);
            output
                .write_all(&buffer[..count])
                .map_err(|error| StableError::new("ARTIFACT_STREAM_IO", error.to_string()))?;
            offset = offset
                .checked_add(count as u64)
                .ok_or_else(|| contract("artifact copy offset overflows"))?;
        }
        let digest = Digest::from_blake3_bytes(*hasher.finalize().as_bytes());
        if digest != self.expected.digest {
            return Err(StableError::new(
                "ARTIFACT_SOURCE_CORRUPT",
                "artifact copy source digest changed after verification",
            ));
        }
        Ok(())
    }
}

fn validate_blake3(digest: &Digest) -> Result<()> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(contract("artifact copy requires a canonical BLAKE3 digest"));
    }
    Ok(())
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("ARTIFACT_BUILD_CONTRACT", message)
}

/// Store-owned publication target. Providers never receive final paths.
pub trait ArtifactBuildSink {
    fn write_file(
        &mut self,
        name: &str,
        emitter: &mut dyn ArtifactFileEmitter,
    ) -> Result<ArtifactFile>;
}

/// A consume-once producer for one immutable artifact generation.
pub trait ArtifactSetProducer: Debug + Send {
    fn file_count(&self) -> usize;
    fn maximum_total_bytes(&self) -> u64;

    /// Memory owned only by the producer, excluding data shared with the
    /// returned index handle and scratch already included in build peak.
    fn additional_owned_memory_bytes(&self) -> u64 {
        0
    }

    fn produce(self: Box<Self>, sink: &mut dyn ArtifactBuildSink) -> Result<()>;
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[derive(Debug)]
    struct BytesSource {
        bytes: Vec<u8>,
        reads: Arc<AtomicUsize>,
    }

    impl ArtifactByteSource for BytesSource {
        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            let start = usize::try_from(offset)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset"))?;
            let end = start
                .checked_add(output.len())
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range"))?;
            let source = self
                .bytes
                .get(start..end)
                .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range"))?;
            output.copy_from_slice(source);
            Ok(())
        }
    }

    #[test]
    fn verified_copy_is_chunked_byte_exact_and_consume_once() {
        let bytes = (0..COPY_BUFFER_BYTES * 2 + 7)
            .map(|index| index as u8)
            .collect::<Vec<_>>();
        let metadata = ArtifactFile {
            bytes: bytes.len() as u64,
            digest: Digest::blake3(&bytes),
        };
        let reads = Arc::new(AtomicUsize::new(0));
        let mut emitter = VerifiedArtifactCopyEmitter::new(
            Arc::new(BytesSource {
                bytes: bytes.clone(),
                reads: reads.clone(),
            }),
            metadata.clone(),
        )
        .unwrap();
        assert_eq!(emitter.maximum_bytes(), metadata.bytes);
        let mut output = Vec::new();
        emitter.emit(&mut output).unwrap();
        assert_eq!(output, bytes);
        assert_eq!(reads.load(Ordering::Relaxed), 3);
        assert_eq!(
            emitter.emit(&mut Vec::new()).unwrap_err().code,
            "ARTIFACT_BUILD_CONTRACT"
        );
    }

    #[test]
    fn verified_copy_rejects_length_digest_and_digest_encoding_mismatch() {
        let source: Arc<dyn ArtifactByteSource> = Arc::new(BytesSource {
            bytes: b"bytes".to_vec(),
            reads: Arc::new(AtomicUsize::new(0)),
        });
        let wrong_length = ArtifactFile {
            bytes: 4,
            digest: Digest::blake3(b"byte"),
        };
        assert_eq!(
            VerifiedArtifactCopyEmitter::new(source.clone(), wrong_length)
                .unwrap_err()
                .code,
            "ARTIFACT_BUILD_CONTRACT"
        );
        let malformed = ArtifactFile {
            bytes: 5,
            digest: Digest {
                algorithm: "blake3".into(),
                value: "A".repeat(64),
            },
        };
        assert_eq!(
            VerifiedArtifactCopyEmitter::new(source.clone(), malformed)
                .unwrap_err()
                .code,
            "ARTIFACT_BUILD_CONTRACT"
        );
        let mut changed = VerifiedArtifactCopyEmitter::new(
            source,
            ArtifactFile {
                bytes: 5,
                digest: Digest::blake3(b"other"),
            },
        )
        .unwrap();
        assert_eq!(
            changed.emit(&mut Vec::new()).unwrap_err().code,
            "ARTIFACT_SOURCE_CORRUPT"
        );
    }

    #[test]
    fn verified_copy_propagates_source_io_and_still_becomes_consumed() {
        #[derive(Debug)]
        struct FailedSource;

        impl ArtifactByteSource for FailedSource {
            fn len(&self) -> u64 {
                5
            }

            fn read_exact_at(&self, _: u64, _: &mut [u8]) -> io::Result<()> {
                Err(io::Error::new(io::ErrorKind::UnexpectedEof, "injected"))
            }
        }

        let mut emitter = VerifiedArtifactCopyEmitter::new(
            Arc::new(FailedSource),
            ArtifactFile {
                bytes: 5,
                digest: Digest::blake3(b"bytes"),
            },
        )
        .unwrap();
        assert_eq!(
            emitter.emit(&mut Vec::new()).unwrap_err().code,
            "ARTIFACT_SOURCE_IO"
        );
        assert_eq!(
            emitter.emit(&mut Vec::new()).unwrap_err().code,
            "ARTIFACT_BUILD_CONTRACT"
        );
    }
}
