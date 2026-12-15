//! Multi-frame AEAD transport for an authenticated WAL v4 manifest payload.
//!
//! The physical owner must obtain an independently expected `ObjectIdentity`
//! before KMS unwrap, validate the root marker, reserve disk capacity, and
//! publish this whole file atomically. This codec does not make a manifest
//! pathname trustworthy on its own.

use std::{
    fmt,
    io::{ErrorKind, Read, Write},
};

use cognivium_common::{MemoryReservation, Result, StableError};
use cognivium_envelope_crypto::{
    CryptoError, MAX_FRAME_PLAINTEXT_BYTES, MAX_HEADER_BYTES, ObjectKind, Opener,
    SEALED_FRAME_OVERHEAD_BYTES, Sealer,
};
use zeroize::{Zeroize, Zeroizing};

use crate::{
    WalRecoveryMemory,
    model::{corrupt, io_error, limit},
};

const HEADER_MAGIC: [u8; 8] = *b"CGVWM004";
const TRAILER_MAGIC: [u8; 8] = *b"CGVWMT04";
const FORMAT_VERSION: u16 = 4;
const HEADER_PLAINTEXT_BYTES: usize = 32;
const TRAILER_PLAINTEXT_BYTES: usize = 64;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ManifestStreamPlan {
    pub payload_bytes: usize,
    pub data_frames: u32,
    pub encoded_bytes: usize,
}

impl ManifestStreamPlan {
    pub(crate) fn new(
        payload_bytes: usize,
        envelope_header_bytes: usize,
        limit_bytes: usize,
    ) -> Result<Self> {
        if payload_bytes == 0
            || payload_bytes > limit_bytes
            || envelope_header_bytes > MAX_HEADER_BYTES
        {
            return Err(limit("encrypted WAL manifest exceeds byte budget"));
        }
        let data_frames = payload_bytes
            .checked_add(MAX_FRAME_PLAINTEXT_BYTES - 1)
            .and_then(|bytes| bytes.checked_div(MAX_FRAME_PLAINTEXT_BYTES))
            .and_then(|frames| u32::try_from(frames).ok())
            .ok_or_else(|| limit("encrypted WAL manifest frame count overflow"))?;
        if data_frames == u32::MAX {
            return Err(limit("encrypted WAL manifest nonce space exhausted"));
        }
        let encoded_bytes = envelope_header_bytes
            .checked_add(HEADER_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES)
            .and_then(|bytes| bytes.checked_add(payload_bytes))
            .and_then(|bytes| {
                (data_frames as usize)
                    .checked_mul(SEALED_FRAME_OVERHEAD_BYTES)
                    .and_then(|overhead| bytes.checked_add(overhead))
            })
            .and_then(|bytes| {
                bytes.checked_add(TRAILER_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES)
            })
            .ok_or_else(|| limit("encrypted WAL manifest byte count overflow"))?;
        if encoded_bytes > limit_bytes {
            return Err(limit("encrypted WAL manifest exceeds byte budget"));
        }
        Ok(Self {
            payload_bytes,
            data_frames,
            encoded_bytes,
        })
    }

    fn header(self) -> [u8; HEADER_PLAINTEXT_BYTES] {
        let mut bytes = [0_u8; HEADER_PLAINTEXT_BYTES];
        bytes[..8].copy_from_slice(&HEADER_MAGIC);
        bytes[8..10].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
        bytes[16..24].copy_from_slice(&(self.payload_bytes as u64).to_le_bytes());
        bytes[24..28].copy_from_slice(&self.data_frames.to_le_bytes());
        bytes
    }

    fn trailer(self, digest: [u8; 32]) -> [u8; TRAILER_PLAINTEXT_BYTES] {
        let mut bytes = [0_u8; TRAILER_PLAINTEXT_BYTES];
        bytes[..8].copy_from_slice(&TRAILER_MAGIC);
        bytes[8..16].copy_from_slice(&(self.payload_bytes as u64).to_le_bytes());
        bytes[16..20].copy_from_slice(&self.data_frames.to_le_bytes());
        bytes[20..52].copy_from_slice(&digest);
        bytes
    }
}

fn seal_error(error: CryptoError) -> StableError {
    match error {
        CryptoError::AllocationFailed => StableError::new(
            "MEMORY_ALLOCATION_FAILED",
            "encrypted WAL manifest frame allocation failed",
        ),
        _ => StableError::new(
            "WAL_ENCRYPTION_ERROR",
            "encrypted WAL manifest sealing failed",
        ),
    }
}

fn open_error(error: CryptoError) -> StableError {
    match error {
        CryptoError::AllocationFailed => StableError::new(
            "MEMORY_ALLOCATION_FAILED",
            "encrypted WAL manifest frame allocation failed",
        ),
        _ => corrupt("encrypted WAL manifest authentication failed"),
    }
}

fn read_exact(reader: &mut impl Read, bytes: &mut [u8]) -> Result<()> {
    reader.read_exact(bytes).map_err(|error| {
        if error.kind() == ErrorKind::UnexpectedEof {
            corrupt("encrypted WAL manifest is incomplete")
        } else {
            io_error(error)
        }
    })
}

/// Seal a complete manifest payload through a caller-governed writer. Any
/// partial write makes the consumed sealer unusable for another publication.
pub(crate) fn seal_to(
    mut sealer: Sealer,
    payload: &[u8],
    maximum_file_bytes: usize,
    writer: &mut impl Write,
) -> Result<ManifestStreamPlan> {
    if sealer.next_frame_index() != 0 || sealer.header().identity().kind != ObjectKind::Control {
        return Err(limit(
            "encrypted WAL manifest sealer identity or ordinal is invalid",
        ));
    }
    let header = sealer.header().encoded();
    let plan = ManifestStreamPlan::new(payload.len(), header.len(), maximum_file_bytes)?;
    writer.write_all(header).map_err(io_error)?;
    let frame = sealer.seal_next(&plan.header()).map_err(seal_error)?;
    writer.write_all(&frame).map_err(io_error)?;
    let mut hasher = blake3::Hasher::new();
    for chunk in payload.chunks(MAX_FRAME_PLAINTEXT_BYTES) {
        hasher.update(chunk);
        let frame = sealer.seal_next(chunk).map_err(seal_error)?;
        writer.write_all(&frame).map_err(io_error)?;
    }
    let trailer = plan.trailer(*hasher.finalize().as_bytes());
    let frame = sealer.seal_next(&trailer).map_err(seal_error)?;
    writer.write_all(&frame).map_err(io_error)?;
    Ok(plan)
}

/// Decrypted bytes remain charged to the WAL recovery memory owner until the
/// caller finishes strict manifest parsing and drops this value.
pub(crate) struct VerifiedManifestPayload {
    pub bytes: Vec<u8>,
    pub _memory: MemoryReservation,
}

impl fmt::Debug for VerifiedManifestPayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VerifiedManifestPayload")
            .field("bytes", &self.bytes.len())
            .finish_non_exhaustive()
    }
}

/// The caller has already built `opener` using an independently expected root,
/// object ID, generation and key ID. No payload is returned until every frame,
/// trailer and exact EOF have passed authentication.
pub(crate) fn open_from(
    opener: &Opener,
    reader: &mut impl Read,
    observed_file_bytes: usize,
    maximum_file_bytes: usize,
    memory: &WalRecoveryMemory,
) -> Result<VerifiedManifestPayload> {
    if observed_file_bytes > maximum_file_bytes {
        return Err(limit("encrypted WAL manifest exceeds byte budget"));
    }
    if opener.header().identity().kind != ObjectKind::Control {
        return Err(corrupt("encrypted WAL manifest object kind differs"));
    }
    let expected_header = opener.header().encoded();
    if expected_header.len() > MAX_HEADER_BYTES || expected_header.len() > observed_file_bytes {
        return Err(corrupt("encrypted WAL manifest envelope header is invalid"));
    }
    let mut header = [0_u8; MAX_HEADER_BYTES];
    read_exact(reader, &mut header[..expected_header.len()])?;
    if &header[..expected_header.len()] != expected_header {
        return Err(corrupt("encrypted WAL manifest envelope header differs"));
    }
    let mut first_frame = [0_u8; HEADER_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES];
    read_exact(reader, &mut first_frame)?;
    let mut first = opener.open_frame(0, &first_frame).map_err(open_error)?;
    if first.len() != HEADER_PLAINTEXT_BYTES {
        first.zeroize();
        return Err(corrupt("encrypted WAL manifest frame plan is invalid"));
    }
    let payload_bytes = u64::from_le_bytes(first[16..24].try_into().expect("fixed slice"));
    let data_frames = u32::from_le_bytes(first[24..28].try_into().expect("fixed slice"));
    let plan = ManifestStreamPlan::new(
        usize::try_from(payload_bytes)
            .map_err(|_| limit("encrypted WAL manifest length overflows"))?,
        expected_header.len(),
        maximum_file_bytes,
    )?;
    let valid = first.as_slice() == plan.header().as_slice()
        && data_frames == plan.data_frames
        && plan.encoded_bytes == observed_file_bytes;
    first.zeroize();
    if !valid {
        return Err(corrupt(
            "encrypted WAL manifest frame plan or file length differs",
        ));
    }
    let payload_memory = memory.reserve_frame(plan.payload_bytes)?;
    let largest_chunk = plan.payload_bytes.min(MAX_FRAME_PLAINTEXT_BYTES);
    let scratch_bytes = largest_chunk + SEALED_FRAME_OVERHEAD_BYTES;
    let _temporary_memory = memory.reserve_adapter_decode(
        scratch_bytes
            .checked_mul(2)
            .and_then(|bytes| {
                bytes.checked_add(TRAILER_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES)
            })
            .ok_or_else(|| limit("encrypted WAL manifest recovery memory overflows"))?,
    )?;
    let mut scratch = Zeroizing::new(Vec::new());
    scratch
        .try_reserve_exact(scratch_bytes)
        .map_err(|_| memory.allocation_failed())?;
    scratch.resize(scratch_bytes, 0);
    let mut payload = Zeroizing::new(Vec::new());
    payload
        .try_reserve_exact(plan.payload_bytes)
        .map_err(|_| memory.allocation_failed())?;
    let mut hasher = blake3::Hasher::new();
    for ordinal in 0..plan.data_frames {
        let remaining = plan.payload_bytes - payload.len();
        let chunk_bytes = remaining.min(MAX_FRAME_PLAINTEXT_BYTES);
        let frame_bytes = chunk_bytes + SEALED_FRAME_OVERHEAD_BYTES;
        read_exact(reader, &mut scratch[..frame_bytes])?;
        let mut opened = opener
            .open_frame(ordinal + 1, &scratch[..frame_bytes])
            .map_err(open_error)?;
        if opened.len() != chunk_bytes {
            opened.zeroize();
            return Err(corrupt("encrypted WAL manifest chunk length differs"));
        }
        hasher.update(&opened);
        payload.extend_from_slice(&opened);
        opened.zeroize();
    }
    let mut trailer_frame = [0_u8; TRAILER_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES];
    read_exact(reader, &mut trailer_frame)?;
    let mut trailer = opener
        .open_frame(plan.data_frames + 1, &trailer_frame)
        .map_err(open_error)?;
    let trailer_valid =
        trailer.as_slice() == plan.trailer(*hasher.finalize().as_bytes()).as_slice();
    trailer.zeroize();
    let mut extra = [0_u8; 1];
    if !trailer_valid || reader.read(&mut extra).map_err(io_error)? != 0 {
        return Err(corrupt("encrypted WAL manifest trailer or EOF differs"));
    }
    Ok(VerifiedManifestPayload {
        bytes: std::mem::take(&mut *payload),
        _memory: payload_memory,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{WalConfig, encrypted_manifest::EncryptedManifest};
    use cognivium_envelope_crypto::{Header, ObjectIdentity, ObjectKind};

    fn identity() -> ObjectIdentity {
        ObjectIdentity {
            database_id: [1; 16],
            security_domain: [2; 16],
            object_id: [3; 16],
            generation: 7,
            kind: ObjectKind::Control,
        }
    }

    fn sealer() -> Sealer {
        Sealer::new(identity(), "kms-key", b"wrapped", Zeroizing::new([7; 32])).unwrap()
    }

    fn opener(sealer: &Sealer) -> Opener {
        let header = Header::decode_for(sealer.header().encoded(), identity()).unwrap();
        Opener::new(header, Zeroizing::new([7; 32])).unwrap()
    }

    #[test]
    fn roundtrip_large_payload_only_after_complete_trailer() {
        let sealer = sealer();
        let opener = opener(&sealer);
        let payload = vec![17_u8; MAX_FRAME_PLAINTEXT_BYTES + 1];
        let mut file = Vec::new();
        let plan = seal_to(sealer, &payload, 2 * MAX_FRAME_PLAINTEXT_BYTES, &mut file).unwrap();
        assert_eq!(plan.data_frames, 2);
        assert_eq!(file.len(), plan.encoded_bytes);
        let memory = WalRecoveryMemory::standalone(8 * MAX_FRAME_PLAINTEXT_BYTES);
        let verified = open_from(
            &opener,
            &mut file.as_slice(),
            file.len(),
            file.len(),
            &memory,
        )
        .unwrap();
        assert_eq!(verified.bytes, payload);
        assert!(memory.snapshot().memory.used > 0);
        drop(verified);
        assert_eq!(memory.snapshot().memory.used, 0);
    }

    #[test]
    fn missing_trailer_or_changed_header_never_returns_payload() {
        let sealer = sealer();
        let opener = opener(&sealer);
        let first_data_frame =
            sealer.header().encoded().len() + HEADER_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES;
        let mut file = Vec::new();
        seal_to(sealer, b"manifest", 4096, &mut file).unwrap();
        let memory = WalRecoveryMemory::standalone(8 * MAX_FRAME_PLAINTEXT_BYTES);
        let mut truncated = file.clone();
        truncated.pop();
        assert!(
            open_from(
                &opener,
                &mut truncated.as_slice(),
                truncated.len(),
                4096,
                &memory
            )
            .is_err()
        );
        assert_eq!(memory.snapshot().memory.used, 0);
        let mut changed = file.clone();
        changed[0] ^= 1;
        assert!(
            open_from(
                &opener,
                &mut changed.as_slice(),
                changed.len(),
                4096,
                &memory
            )
            .is_err()
        );
        changed = file.clone();
        changed[first_data_frame + SEALED_FRAME_OVERHEAD_BYTES] ^= 1;
        assert!(
            open_from(
                &opener,
                &mut changed.as_slice(),
                changed.len(),
                4096,
                &memory
            )
            .is_err()
        );
        file.push(0);
        assert!(open_from(&opener, &mut file.as_slice(), file.len(), 4096, &memory).is_err());
        assert_eq!(memory.snapshot().memory.used, 0);
    }

    #[test]
    fn exact_wire_budget_rejects_before_write_or_kms_use() {
        let sealer = sealer();
        let header_bytes = sealer.header().encoded().len();
        let plan = ManifestStreamPlan::new(1, header_bytes, 4096).unwrap();
        assert!(ManifestStreamPlan::new(1, header_bytes, plan.encoded_bytes - 1).is_err());
        let mut file = Vec::new();
        assert!(seal_to(sealer, b"x", plan.encoded_bytes - 1, &mut file).is_err());
        assert!(file.is_empty());
        assert!(
            ManifestStreamPlan::new(
                64 * MAX_FRAME_PLAINTEXT_BYTES,
                header_bytes,
                64 * MAX_FRAME_PLAINTEXT_BYTES
            )
            .is_err()
        );
        let mut wrong = identity();
        wrong.kind = ObjectKind::Wal;
        let wal = Sealer::new(wrong, "kms-key", b"wrapped", Zeroizing::new([7; 32])).unwrap();
        assert!(seal_to(wal, b"x", 4096, &mut file).is_err());
        assert!(file.is_empty());
    }

    #[test]
    fn authenticated_stream_feeds_strict_manifest_model() {
        let config = WalConfig::default();
        let payload = serde_json::to_vec(&serde_json::json!({
            "format_version": 4,
            "generation": 1,
            "database_id": vec![1_u8; 16],
            "security_domain": vec![2_u8; 16],
            "sealed": [],
            "unresolved_commits": [],
            "settlement": null,
            "current": {
                "id": 1,
                "generation": 1,
                "object_id": vec![3_u8; 16],
                "key_id": "kms-key",
                "first_commit_seq": 1,
                "header_digest": {"algorithm":"blake3", "value":"00".repeat(32)},
                "witness_header_digest": {"algorithm":"blake3", "value":"11".repeat(32)}
            },
            "durable_head": 0,
            "retention_anchor": null
        }))
        .unwrap();
        let sealer = sealer();
        let opener = opener(&sealer);
        let mut file = Vec::new();
        seal_to(sealer, &payload, config.max_manifest_bytes, &mut file).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        let verified = open_from(
            &opener,
            &mut file.as_slice(),
            file.len(),
            config.max_manifest_bytes,
            &memory,
        )
        .unwrap();
        let manifest =
            EncryptedManifest::decode_plaintext(&verified.bytes, &config, [1; 16], [2; 16])
                .unwrap();
        assert_eq!(manifest.current.id, 1);
        drop(verified);
        assert_eq!(memory.snapshot().memory.used, 0);
    }
}
