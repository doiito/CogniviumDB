//! Checked shape of a future encrypted WAL record. The current v1/v2 writer
//! does not use this format and must not advertise encrypted durability yet.
//!
//! One existing WAL payload may be 64 MiB. The encrypted segment will split
//! it into at most 64 data AEAD frames plus a final authenticated trailer.
//! The trailer repeats the public record shape and includes the whole-payload
//! digest. Recovery must withhold the record until every chunk and trailer
//! authenticate, and the owner must reserve the exact encoded bytes first.

use std::{
    fmt,
    io::{ErrorKind, Read, Write},
};

use cognivium_common::{MemoryReservation, Result, StableError};
use cognivium_envelope_crypto::{
    CryptoError, MAX_FRAME_PLAINTEXT_BYTES, MAX_HEADER_BYTES, Opener, SEALED_FRAME_OVERHEAD_BYTES,
    Sealer,
};
use zeroize::{Zeroize, Zeroizing};

use crate::{
    WalRecoveryMemory,
    frame::MAX_FRAME_BYTES,
    model::{corrupt, io_error, limit},
};

const MAGIC: [u8; 8] = *b"CGVWR001";
const TRAILER_MAGIC: [u8; 8] = *b"CGVWT001";
pub(crate) const HEADER_BYTES: usize = 32;
pub(crate) const TRAILER_PLAINTEXT_BYTES: usize = 64;

/// Exact bounded shape before any ciphertext allocation or I/O.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RecordPlan {
    pub payload_bytes: u64,
    pub data_frames: u32,
    pub first_frame_index: u32,
    pub trailer_frame_index: u32,
    pub encoded_bytes: u64,
}

impl RecordPlan {
    pub(crate) fn new(payload_bytes: u64, first_frame_index: u64) -> Result<Self> {
        if payload_bytes > MAX_FRAME_BYTES {
            return Err(limit("encrypted WAL payload exceeds original 64 MiB limit"));
        }
        let chunk_bytes = MAX_FRAME_PLAINTEXT_BYTES as u64;
        let data_frames = payload_bytes
            .checked_add(chunk_bytes - 1)
            .and_then(|bytes| bytes.checked_div(chunk_bytes))
            .and_then(|frames| u32::try_from(frames).ok())
            .ok_or_else(|| limit("encrypted WAL chunk count overflow"))?;
        let first_frame_index = u32::try_from(first_frame_index)
            .map_err(|_| limit("encrypted WAL nonce space exhausted"))?;
        let trailer_frame_index = first_frame_index
            .checked_add(data_frames)
            .ok_or_else(|| limit("encrypted WAL nonce space exhausted"))?;
        let encoded_bytes = (HEADER_BYTES as u64)
            .checked_add(payload_bytes)
            .and_then(|bytes| {
                bytes.checked_add(u64::from(data_frames) * SEALED_FRAME_OVERHEAD_BYTES as u64)
            })
            .and_then(|bytes| {
                bytes.checked_add((TRAILER_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES) as u64)
            })
            .ok_or_else(|| limit("encrypted WAL byte count overflow"))?;
        Ok(Self {
            payload_bytes,
            data_frames,
            first_frame_index,
            trailer_frame_index,
            encoded_bytes,
        })
    }

    /// The final frame authenticates the record's commit boundary.
    pub(crate) fn frame_count(self) -> u32 {
        self.data_frames + 1
    }

    /// Exact plaintext length of one data frame, before its AEAD tag.
    pub(crate) fn data_frame_bytes(self, ordinal: u32) -> Result<usize> {
        if ordinal >= self.data_frames {
            return Err(limit("encrypted WAL chunk ordinal outside record"));
        }
        let start = u64::from(ordinal) * MAX_FRAME_PLAINTEXT_BYTES as u64;
        let remaining = self.payload_bytes - start;
        usize::try_from(remaining.min(MAX_FRAME_PLAINTEXT_BYTES as u64))
            .map_err(|_| limit("encrypted WAL chunk length overflow"))
    }
}

/// Public record shape. It is not trusted until the AEAD trailer repeats it.
pub(crate) fn encode_header(commit_seq: u64, plan: RecordPlan) -> Result<[u8; HEADER_BYTES]> {
    if commit_seq == 0 {
        return Err(limit("encrypted WAL commit sequence is zero"));
    }
    let mut bytes = [0; HEADER_BYTES];
    bytes[..8].copy_from_slice(&MAGIC);
    bytes[8..16].copy_from_slice(&commit_seq.to_le_bytes());
    bytes[16..24].copy_from_slice(&plan.payload_bytes.to_le_bytes());
    bytes[24..28].copy_from_slice(&plan.data_frames.to_le_bytes());
    bytes[28..32].copy_from_slice(&plan.first_frame_index.to_le_bytes());
    Ok(bytes)
}

/// Recompute the plan from untrusted lengths before any allocation.
pub(crate) fn decode_header(
    bytes: &[u8],
    expected_commit_seq: u64,
    expected_first_frame_index: u32,
) -> Result<RecordPlan> {
    if bytes.len() != HEADER_BYTES || bytes[..8] != MAGIC {
        return Err(corrupt("invalid encrypted WAL record header"));
    }
    let commit_seq = u64::from_le_bytes(bytes[8..16].try_into().expect("fixed slice"));
    let payload_bytes = u64::from_le_bytes(bytes[16..24].try_into().expect("fixed slice"));
    let data_frames = u32::from_le_bytes(bytes[24..28].try_into().expect("fixed slice"));
    let first_index = u32::from_le_bytes(bytes[28..32].try_into().expect("fixed slice"));
    if commit_seq == 0
        || commit_seq != expected_commit_seq
        || first_index != expected_first_frame_index
    {
        return Err(corrupt(
            "encrypted WAL record sequence or nonce position differs",
        ));
    }
    let plan = RecordPlan::new(payload_bytes, u64::from(first_index))
        .map_err(|_| corrupt("encrypted WAL record exceeds bounds"))?;
    if plan.data_frames != data_frames {
        return Err(corrupt("encrypted WAL record chunk count differs"));
    }
    Ok(plan)
}

/// Plaintext of the mandatory final AEAD frame. The caller authenticates this
/// frame before checking the digest and publishing any recovered record.
pub(crate) fn encode_trailer(
    commit_seq: u64,
    plan: RecordPlan,
    payload_digest: [u8; 32],
) -> [u8; TRAILER_PLAINTEXT_BYTES] {
    let mut bytes = [0; TRAILER_PLAINTEXT_BYTES];
    bytes[..8].copy_from_slice(&TRAILER_MAGIC);
    bytes[8..16].copy_from_slice(&commit_seq.to_le_bytes());
    bytes[16..24].copy_from_slice(&plan.payload_bytes.to_le_bytes());
    bytes[24..28].copy_from_slice(&plan.data_frames.to_le_bytes());
    bytes[28..32].copy_from_slice(&plan.first_frame_index.to_le_bytes());
    bytes[32..64].copy_from_slice(&payload_digest);
    bytes
}

pub(crate) fn verify_trailer(
    bytes: &[u8],
    commit_seq: u64,
    plan: RecordPlan,
    payload_digest: [u8; 32],
) -> Result<()> {
    if bytes != encode_trailer(commit_seq, plan, payload_digest) {
        return Err(corrupt("encrypted WAL record trailer differs"));
    }
    Ok(())
}

/// An authenticated complete record and its live recovery-memory reservation.
/// Dropping the record releases the returned payload charge.
pub(crate) struct VerifiedRecord {
    pub payload: Vec<u8>,
    pub plan: RecordPlan,
    pub next_frame_index: u64,
    pub _memory: MemoryReservation,
}

impl fmt::Debug for VerifiedRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VerifiedRecord")
            .field("payload_bytes", &self.payload.len())
            .field("plan", &self.plan)
            .finish_non_exhaustive()
    }
}

fn cipher_write_error(error: CryptoError) -> StableError {
    match error {
        CryptoError::AllocationFailed => StableError::new(
            "MEMORY_ALLOCATION_FAILED",
            "encrypted WAL frame allocation failed",
        ),
        _ => StableError::new("WAL_ENCRYPTION_ERROR", "encrypted WAL frame sealing failed"),
    }
}

fn cipher_read_error(error: CryptoError) -> StableError {
    match error {
        CryptoError::AllocationFailed => StableError::new(
            "MEMORY_ALLOCATION_FAILED",
            "encrypted WAL frame allocation failed",
        ),
        _ => corrupt("encrypted WAL frame authentication or shape failed"),
    }
}

fn read_exact_frame(reader: &mut impl Read, bytes: &mut [u8]) -> Result<()> {
    reader.read_exact(bytes).map_err(|error| {
        if error.kind() == ErrorKind::UnexpectedEof {
            StableError::new(
                "WAL_ENCRYPTED_INCOMPLETE_RECORD",
                "incomplete encrypted WAL record; owner must verify durable head before tail repair",
            )
        } else {
            io_error(error)
        }
    })
}

/// Write exactly one record through a caller-supplied governed writer. The
/// caller must reserve `plan.encoded_bytes` and fence every partial I/O error.
/// Ownership of the sealer is consumed on failure, so a failed record cannot
/// be followed by another record under the same nonce sequence.
pub(crate) fn seal_record_to(
    mut sealer: Sealer,
    commit_seq: u64,
    payload: &[u8],
    plan: RecordPlan,
    writer: &mut impl Write,
) -> Result<Sealer> {
    let actual = RecordPlan::new(payload.len() as u64, sealer.next_frame_index())?;
    if actual != plan {
        return Err(limit(
            "encrypted WAL capacity plan differs from payload or nonce",
        ));
    }
    let header = encode_header(commit_seq, plan)?;
    writer.write_all(&header).map_err(io_error)?;
    let mut hasher = blake3::Hasher::new();
    for chunk in payload.chunks(MAX_FRAME_PLAINTEXT_BYTES) {
        hasher.update(chunk);
        let frame = sealer.seal_next(chunk).map_err(cipher_write_error)?;
        if frame.len() != chunk.len() + SEALED_FRAME_OVERHEAD_BYTES {
            return Err(corrupt("encrypted WAL frame length differs from admission"));
        }
        writer.write_all(&frame).map_err(io_error)?;
    }
    let trailer = encode_trailer(commit_seq, plan, *hasher.finalize().as_bytes());
    let frame = sealer.seal_next(&trailer).map_err(cipher_write_error)?;
    if frame.len() != TRAILER_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES {
        return Err(corrupt(
            "encrypted WAL trailer length differs from admission",
        ));
    }
    writer.write_all(&frame).map_err(io_error)?;
    Ok(sealer)
}

/// Recover a complete record without publishing any plaintext until the
/// mandatory final AEAD frame and whole-record digest have been verified.
/// The caller still owns segment-level EOF/head and tail-repair decisions.
pub(crate) fn open_record_from(
    opener: &Opener,
    expected_commit_seq: u64,
    expected_first_frame_index: u32,
    reader: &mut impl Read,
    memory: &WalRecoveryMemory,
) -> Result<VerifiedRecord> {
    let mut header = [0; HEADER_BYTES];
    read_exact_frame(reader, &mut header)?;
    let plan = decode_header(&header, expected_commit_seq, expected_first_frame_index)?;
    let payload_bytes = usize::try_from(plan.payload_bytes)
        .map_err(|_| limit("encrypted WAL payload exceeds address space"))?;
    let payload_memory = memory.reserve_frame(payload_bytes)?;
    let max_chunk = payload_bytes.min(MAX_FRAME_PLAINTEXT_BYTES);
    let scratch_bytes = (max_chunk + SEALED_FRAME_OVERHEAD_BYTES)
        .max(TRAILER_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES);
    let temporary_bytes = scratch_bytes
        .checked_add(max_chunk + SEALED_FRAME_OVERHEAD_BYTES)
        .and_then(|bytes| bytes.checked_add(MAX_HEADER_BYTES + 8))
        .and_then(|bytes| bytes.checked_add(2 * std::mem::size_of::<Vec<u8>>()))
        .ok_or_else(|| limit("encrypted WAL temporary memory overflow"))?;
    let _temporary_memory = memory.reserve_adapter_decode(temporary_bytes)?;
    let mut scratch = Zeroizing::new(Vec::new());
    scratch
        .try_reserve_exact(scratch_bytes)
        .map_err(|_| memory.allocation_failed())?;
    scratch.resize(scratch_bytes, 0);
    let mut payload = Zeroizing::new(Vec::new());
    payload
        .try_reserve_exact(payload_bytes)
        .map_err(|_| memory.allocation_failed())?;
    let mut hasher = blake3::Hasher::new();
    for ordinal in 0..plan.data_frames {
        let chunk_bytes = plan.data_frame_bytes(ordinal)?;
        let frame_bytes = chunk_bytes + SEALED_FRAME_OVERHEAD_BYTES;
        read_exact_frame(reader, &mut scratch[..frame_bytes])?;
        let frame_index = plan.first_frame_index + ordinal;
        let mut opened = opener
            .open_frame(frame_index, &scratch[..frame_bytes])
            .map_err(cipher_read_error)?;
        if opened.len() != chunk_bytes {
            opened.zeroize();
            return Err(corrupt("encrypted WAL chunk length differs"));
        }
        hasher.update(&opened);
        payload.extend_from_slice(&opened);
        opened.zeroize();
    }
    let trailer_bytes = TRAILER_PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES;
    read_exact_frame(reader, &mut scratch[..trailer_bytes])?;
    let mut trailer = opener
        .open_frame(plan.trailer_frame_index, &scratch[..trailer_bytes])
        .map_err(cipher_read_error)?;
    let verified = verify_trailer(
        &trailer,
        expected_commit_seq,
        plan,
        *hasher.finalize().as_bytes(),
    );
    trailer.zeroize();
    verified?;
    if payload.len() != payload_bytes {
        return Err(corrupt("encrypted WAL payload length differs"));
    }
    Ok(VerifiedRecord {
        payload: std::mem::take(&mut *payload),
        plan,
        next_frame_index: u64::from(plan.trailer_frame_index) + 1,
        _memory: payload_memory,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_envelope_crypto::{Header, ObjectIdentity, ObjectKind};
    use std::io::Cursor;

    fn identity() -> ObjectIdentity {
        ObjectIdentity {
            database_id: [1; 16],
            security_domain: [2; 16],
            object_id: [3; 16],
            generation: 1,
            kind: ObjectKind::Wal,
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
    fn full_legacy_payload_splits_without_lowering_the_64_mib_contract() {
        let plan = RecordPlan::new(MAX_FRAME_BYTES, 0).unwrap();
        assert_eq!(plan.data_frames, 64);
        assert_eq!(plan.frame_count(), 65);
        assert_eq!(
            plan.data_frame_bytes(63).unwrap(),
            MAX_FRAME_PLAINTEXT_BYTES
        );
        assert_eq!(plan.encoded_bytes, MAX_FRAME_BYTES + 32 + 64 * 24 + 88);
        assert_eq!(
            RecordPlan::new(MAX_FRAME_BYTES + 1, 0).unwrap_err().code,
            "WAL_BACKPRESSURE"
        );
    }

    #[test]
    fn empty_and_boundary_payloads_reserve_a_mandatory_trailer() {
        let empty = RecordPlan::new(0, 7).unwrap();
        assert_eq!(empty.data_frames, 0);
        assert_eq!(empty.frame_count(), 1);
        assert_eq!(empty.trailer_frame_index, 7);
        assert_eq!(empty.encoded_bytes, 32 + 88);
        let two = RecordPlan::new(MAX_FRAME_PLAINTEXT_BYTES as u64 + 1, 8).unwrap();
        assert_eq!(two.data_frames, 2);
        assert_eq!(two.data_frame_bytes(0).unwrap(), MAX_FRAME_PLAINTEXT_BYTES);
        assert_eq!(two.data_frame_bytes(1).unwrap(), 1);
        assert!(two.data_frame_bytes(2).is_err());
    }

    #[test]
    fn header_reparse_rejects_shape_and_position_drift() {
        let plan = RecordPlan::new(123, 9).unwrap();
        let mut encoded = encode_header(4, plan).unwrap();
        assert_eq!(decode_header(&encoded, 4, 9).unwrap(), plan);
        assert!(decode_header(&encoded, 5, 9).is_err());
        assert!(decode_header(&encoded, 4, 10).is_err());
        encoded[24] ^= 1;
        assert!(decode_header(&encoded, 4, 9).is_err());
        encoded = encode_header(4, plan).unwrap();
        encoded[16..24].copy_from_slice(&(MAX_FRAME_BYTES + 1).to_le_bytes());
        assert!(decode_header(&encoded, 4, 9).is_err());
    }

    #[test]
    fn nonce_space_accounts_for_trailer_before_io() {
        let ok = RecordPlan::new(0, u64::from(u32::MAX)).unwrap();
        assert_eq!(ok.trailer_frame_index, u32::MAX);
        assert!(RecordPlan::new(1, u64::from(u32::MAX)).is_err());
        assert!(RecordPlan::new(0, u64::from(u32::MAX) + 1).is_err());
    }

    #[test]
    fn trailer_binds_record_shape_and_whole_payload_digest() {
        let plan = RecordPlan::new(3, 15).unwrap();
        let digest = *blake3::hash(b"abc").as_bytes();
        let trailer = encode_trailer(12, plan, digest);
        verify_trailer(&trailer, 12, plan, digest).unwrap();
        assert!(verify_trailer(&trailer, 13, plan, digest).is_err());
        assert!(verify_trailer(&trailer, 12, plan, *blake3::hash(b"abd").as_bytes()).is_err());
    }

    #[test]
    fn streamed_chunks_and_two_records_reopen_only_after_trailer() {
        let sealer = sealer();
        let opener = opener(&sealer);
        let payload = vec![17; MAX_FRAME_PLAINTEXT_BYTES + 1];
        let first_plan = RecordPlan::new(payload.len() as u64, 0).unwrap();
        let mut bytes = Vec::new();
        let sealer = seal_record_to(sealer, 10, &payload, first_plan, &mut bytes).unwrap();
        assert_eq!(bytes.len() as u64, first_plan.encoded_bytes);
        let second_plan = RecordPlan::new(0, sealer.next_frame_index()).unwrap();
        let _sealer = seal_record_to(sealer, 11, b"", second_plan, &mut bytes).unwrap();
        let memory = WalRecoveryMemory::standalone(128 * 1024 * 1024);
        let mut cursor = Cursor::new(bytes);
        let first = open_record_from(&opener, 10, 0, &mut cursor, &memory).unwrap();
        assert_eq!(first.payload, payload);
        assert_eq!(first.plan, first_plan);
        let second = open_record_from(
            &opener,
            11,
            u32::try_from(first.next_frame_index).unwrap(),
            &mut cursor,
            &memory,
        )
        .unwrap();
        assert!(second.payload.is_empty());
        assert_eq!(second.plan, second_plan);
        assert_eq!(cursor.position(), cursor.get_ref().len() as u64);
        assert!(memory.snapshot().memory.used > 0);
        drop(first);
        drop(second);
        assert_eq!(memory.snapshot().memory.used, 0);
    }

    #[test]
    fn missing_or_tampered_trailer_never_returns_a_record_or_leaks_budget() {
        let sealer = sealer();
        let opener = opener(&sealer);
        let plan = RecordPlan::new(3, 0).unwrap();
        let mut bytes = Vec::new();
        seal_record_to(sealer, 1, b"abc", plan, &mut bytes).unwrap();
        let memory = WalRecoveryMemory::standalone(128 * 1024 * 1024);
        let truncated = &bytes[..bytes.len() - 1];
        assert_eq!(
            open_record_from(&opener, 1, 0, &mut Cursor::new(truncated), &memory)
                .unwrap_err()
                .code,
            "WAL_ENCRYPTED_INCOMPLETE_RECORD"
        );
        assert_eq!(memory.snapshot().memory.used, 0);
        *bytes.last_mut().unwrap() ^= 1;
        assert!(open_record_from(&opener, 1, 0, &mut Cursor::new(bytes), &memory).is_err());
        assert_eq!(memory.snapshot().memory.used, 0);
    }

    #[test]
    fn unadmitted_plan_rejects_before_any_output() {
        let sealer = sealer();
        let wrong = RecordPlan::new(4, 0).unwrap();
        let mut bytes = Vec::new();
        assert!(seal_record_to(sealer, 1, b"abc", wrong, &mut bytes).is_err());
        assert!(bytes.is_empty());
    }

    #[test]
    fn recovery_rejects_memory_before_ciphertext_read() {
        let sealer = sealer();
        let opener = opener(&sealer);
        let payload = vec![1; MAX_FRAME_PLAINTEXT_BYTES + 1];
        let plan = RecordPlan::new(payload.len() as u64, 0).unwrap();
        let mut bytes = Vec::new();
        seal_record_to(sealer, 1, &payload, plan, &mut bytes).unwrap();
        let memory = WalRecoveryMemory::standalone(MAX_FRAME_PLAINTEXT_BYTES);
        let mut cursor = Cursor::new(bytes);
        assert_eq!(
            open_record_from(&opener, 1, 0, &mut cursor, &memory)
                .unwrap_err()
                .code,
            "MEMORY_BUDGET_EXCEEDED"
        );
        assert_eq!(cursor.position(), HEADER_BYTES as u64);
        assert_eq!(memory.snapshot().memory.used, 0);
    }

    #[test]
    fn partial_writer_failure_leaves_no_recoverable_record() {
        struct FailAfter {
            bytes: Vec<u8>,
            remaining: usize,
        }

        impl Write for FailAfter {
            fn write(&mut self, source: &[u8]) -> std::io::Result<usize> {
                if self.remaining == 0 {
                    return Err(std::io::Error::other("injected write failure"));
                }
                let count = source.len().min(self.remaining);
                self.bytes.extend_from_slice(&source[..count]);
                self.remaining -= count;
                Ok(count)
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let sealer = sealer();
        let opener = opener(&sealer);
        let plan = RecordPlan::new(3, 0).unwrap();
        let mut writer = FailAfter {
            bytes: Vec::new(),
            remaining: HEADER_BYTES + 5,
        };
        assert!(seal_record_to(sealer, 1, b"abc", plan, &mut writer).is_err());
        let memory = WalRecoveryMemory::standalone(128 * 1024 * 1024);
        assert_eq!(
            open_record_from(&opener, 1, 0, &mut Cursor::new(writer.bytes), &memory)
                .unwrap_err()
                .code,
            "WAL_ENCRYPTED_INCOMPLETE_RECORD"
        );
        assert_eq!(memory.snapshot().memory.used, 0);
    }

    #[test]
    fn verified_record_debug_redacts_plaintext() {
        let sealer = sealer();
        let opener = opener(&sealer);
        let plan = RecordPlan::new(14, 0).unwrap();
        let mut bytes = Vec::new();
        seal_record_to(sealer, 1, b"private-marker", plan, &mut bytes).unwrap();
        let memory = WalRecoveryMemory::standalone(128 * 1024 * 1024);
        let record = open_record_from(&opener, 1, 0, &mut Cursor::new(bytes), &memory).unwrap();
        assert_eq!(record.payload, b"private-marker");
        assert!(!format!("{record:?}").contains("private-marker"));
    }
}
