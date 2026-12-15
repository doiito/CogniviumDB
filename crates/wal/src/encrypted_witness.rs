//! Authenticated per-segment commit witness frames. The physical owner must
//! sync WAL data before its next witness frame and sync the witness before ack.

use cognivium_common::{Result, StableError};
use cognivium_envelope_crypto::{
    CryptoError, ObjectIdentity, ObjectKind, Opener, SEALED_FRAME_OVERHEAD_BYTES, Sealer,
};

use crate::model::{corrupt, limit};

const ROLE: &[u8] = b"cogniviumdb-wal-current-witness-v1";
const MAGIC: [u8; 8] = *b"CGVWIT04";
const VERSION: u16 = 4;
const PLAINTEXT_BYTES: usize = 112;
pub(crate) const FRAME_BYTES: usize = PLAINTEXT_BYTES + SEALED_FRAME_OVERHEAD_BYTES;

/// Distinct Control identity derived only from authenticated deployment and
/// manifest fields. It cannot be selected by a witness file header.
pub(crate) fn witness_identity(
    database_id: [u8; 16],
    security_domain: [u8; 16],
    segment_object_id: [u8; 16],
    generation: u64,
) -> Result<ObjectIdentity> {
    if database_id == [0; 16] || segment_object_id == [0; 16] || generation == 0 {
        return Err(corrupt("encrypted WAL witness identity is invalid"));
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(ROLE);
    hasher.update(&database_id);
    hasher.update(&security_domain);
    hasher.update(&segment_object_id);
    hasher.update(&generation.to_le_bytes());
    let mut object_id = [0_u8; 16];
    object_id.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
    object_id[0] |= 0x80;
    Ok(ObjectIdentity {
        database_id,
        security_domain,
        object_id,
        generation,
        kind: ObjectKind::Control,
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct WitnessRecord {
    pub segment_id: u64,
    pub generation: u64,
    pub segment_object_id: [u8; 16],
    pub first_commit_seq: u64,
    pub commit_seq: u64,
    pub file_bytes: u64,
    pub frame_count: u64,
    pub file_digest: [u8; 32],
}

impl WitnessRecord {
    fn validate(self) -> Result<()> {
        if self.segment_id == 0
            || self.generation == 0
            || self.segment_object_id == [0; 16]
            || self.first_commit_seq == 0
            || self
                .commit_seq
                .checked_add(1)
                .is_none_or(|next| next < self.first_commit_seq)
            || self.file_bytes == 0
            || self.frame_count == 0
            || self.file_digest == [0; 32]
        {
            return Err(corrupt("encrypted WAL witness fields are invalid"));
        }
        Ok(())
    }

    fn ordinal(self) -> Result<u64> {
        self.commit_seq
            .checked_sub(self.first_commit_seq - 1)
            .ok_or_else(|| corrupt("encrypted WAL witness commit ordinal is invalid"))
    }

    pub(crate) fn validate_initial(self) -> Result<()> {
        self.validate()?;
        if self.ordinal()? != 0 || self.frame_count != 1 {
            return Err(corrupt("encrypted WAL initial witness differs"));
        }
        Ok(())
    }

    pub(crate) fn validate_next(self, previous: Self) -> Result<()> {
        self.validate()?;
        if self.segment_id != previous.segment_id
            || self.generation != previous.generation
            || self.segment_object_id != previous.segment_object_id
            || self.first_commit_seq != previous.first_commit_seq
            || previous.commit_seq.checked_add(1) != Some(self.commit_seq)
            || self.file_bytes <= previous.file_bytes
            || self.frame_count <= previous.frame_count
            || self.ordinal()? > u64::from(u32::MAX)
        {
            return Err(corrupt("encrypted WAL witness sequence differs"));
        }
        Ok(())
    }

    fn encode(self) -> Result<[u8; PLAINTEXT_BYTES]> {
        self.validate()?;
        let mut bytes = [0_u8; PLAINTEXT_BYTES];
        bytes[..8].copy_from_slice(&MAGIC);
        bytes[8..10].copy_from_slice(&VERSION.to_le_bytes());
        bytes[16..24].copy_from_slice(&self.segment_id.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.generation.to_le_bytes());
        bytes[32..48].copy_from_slice(&self.segment_object_id);
        bytes[48..56].copy_from_slice(&self.first_commit_seq.to_le_bytes());
        bytes[56..64].copy_from_slice(&self.commit_seq.to_le_bytes());
        bytes[64..72].copy_from_slice(&self.file_bytes.to_le_bytes());
        bytes[72..80].copy_from_slice(&self.frame_count.to_le_bytes());
        bytes[80..112].copy_from_slice(&self.file_digest);
        Ok(bytes)
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != PLAINTEXT_BYTES
            || bytes[..8] != MAGIC
            || bytes[8..10] != VERSION.to_le_bytes()
            || bytes[10..16] != [0; 6]
        {
            return Err(corrupt("encrypted WAL witness frame format is invalid"));
        }
        let mut segment_object_id = [0_u8; 16];
        segment_object_id.copy_from_slice(&bytes[32..48]);
        let mut file_digest = [0_u8; 32];
        file_digest.copy_from_slice(&bytes[80..112]);
        let read_u64 = |offset: usize| -> u64 {
            u64::from_le_bytes(bytes[offset..offset + 8].try_into().expect("fixed frame"))
        };
        let record = Self {
            segment_id: read_u64(16),
            generation: read_u64(24),
            segment_object_id,
            first_commit_seq: read_u64(48),
            commit_seq: read_u64(56),
            file_bytes: read_u64(64),
            frame_count: read_u64(72),
            file_digest,
        };
        record.validate()?;
        Ok(record)
    }
}

fn crypto_error(error: CryptoError) -> StableError {
    match error {
        CryptoError::AllocationFailed => StableError::new(
            "MEMORY_ALLOCATION_FAILED",
            "encrypted WAL witness frame allocation failed",
        ),
        _ => corrupt("encrypted WAL witness frame authentication failed"),
    }
}

fn identity_matches(identity: ObjectIdentity, record: WitnessRecord) -> bool {
    witness_identity(
        identity.database_id,
        identity.security_domain,
        record.segment_object_id,
        record.generation,
    )
    .is_ok_and(|expected| expected == identity)
}

pub(crate) fn seal_initial(
    mut sealer: Sealer,
    initial: WitnessRecord,
) -> Result<(Sealer, Vec<u8>)> {
    initial.validate_initial()?;
    if sealer.next_frame_index() != 0 || !identity_matches(sealer.header().identity(), initial) {
        return Err(corrupt("encrypted WAL witness sealer identity differs"));
    }
    let frame = sealer.seal_next(&initial.encode()?).map_err(crypto_error)?;
    if frame.len() != FRAME_BYTES || sealer.next_frame_index() != 1 {
        return Err(limit("encrypted WAL witness frame length differs"));
    }
    Ok((sealer, frame))
}

pub(crate) fn seal_next(
    sealer: &mut Sealer,
    previous: WitnessRecord,
    next: WitnessRecord,
) -> Result<Vec<u8>> {
    next.validate_next(previous)?;
    if sealer.next_frame_index() != next.ordinal()?
        || !identity_matches(sealer.header().identity(), next)
    {
        return Err(corrupt("encrypted WAL witness nonce ordinal differs"));
    }
    let frame = sealer.seal_next(&next.encode()?).map_err(crypto_error)?;
    if frame.len() != FRAME_BYTES {
        return Err(limit("encrypted WAL witness frame length differs"));
    }
    Ok(frame)
}

pub(crate) fn open_initial(opener: &Opener, expected: WitnessRecord, frame: &[u8]) -> Result<()> {
    expected.validate_initial()?;
    if open_initial_for(
        opener,
        expected.segment_id,
        expected.generation,
        expected.segment_object_id,
        expected.first_commit_seq,
        frame,
    )? != expected
    {
        return Err(corrupt("encrypted WAL initial witness differs"));
    }
    Ok(())
}

pub(crate) fn open_initial_for(
    opener: &Opener,
    segment_id: u64,
    generation: u64,
    segment_object_id: [u8; 16],
    first_commit_seq: u64,
    frame: &[u8],
) -> Result<WitnessRecord> {
    if frame.len() != FRAME_BYTES {
        return Err(corrupt("encrypted WAL witness frame length differs"));
    }
    let plaintext = opener.open_frame(0, frame).map_err(crypto_error)?;
    let record = WitnessRecord::decode(&plaintext)?;
    record.validate_initial()?;
    if !identity_matches(opener.header().identity(), record)
        || record.segment_id != segment_id
        || record.generation != generation
        || record.segment_object_id != segment_object_id
        || record.first_commit_seq != first_commit_seq
    {
        return Err(corrupt("encrypted WAL initial witness differs"));
    }
    Ok(record)
}

pub(crate) fn open_next(
    opener: &Opener,
    previous: WitnessRecord,
    frame: &[u8],
) -> Result<WitnessRecord> {
    if frame.len() != FRAME_BYTES || !identity_matches(opener.header().identity(), previous) {
        return Err(corrupt("encrypted WAL witness frame length differs"));
    }
    let ordinal = previous
        .ordinal()?
        .checked_add(1)
        .ok_or_else(|| limit("encrypted WAL witness nonce exhausted"))?;
    let index =
        u32::try_from(ordinal).map_err(|_| limit("encrypted WAL witness nonce exhausted"))?;
    let plaintext = opener.open_frame(index, frame).map_err(crypto_error)?;
    let next = WitnessRecord::decode(&plaintext)?;
    next.validate_next(previous)?;
    Ok(next)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_envelope_crypto::Header;
    use zeroize::Zeroizing;

    fn initial() -> WitnessRecord {
        WitnessRecord {
            segment_id: 7,
            generation: 9,
            segment_object_id: [3; 16],
            first_commit_seq: 12,
            commit_seq: 11,
            file_bytes: 200,
            frame_count: 1,
            file_digest: [4; 32],
        }
    }

    fn sealer() -> Sealer {
        let identity = witness_identity([1; 16], [2; 16], [3; 16], 9).unwrap();
        Sealer::new(identity, "kms-key", b"wrapped", Zeroizing::new([7; 32])).unwrap()
    }

    fn opener(sealer: &Sealer) -> Opener {
        let identity = witness_identity([1; 16], [2; 16], [3; 16], 9).unwrap();
        let header = Header::decode_for(sealer.header().encoded(), identity).unwrap();
        Opener::new(header, Zeroizing::new([7; 32])).unwrap()
    }

    #[test]
    fn distinct_trusted_roots_and_segment_objects_derive_distinct_witnesses() {
        let expected = witness_identity([1; 16], [2; 16], [3; 16], 9).unwrap();
        assert_eq!(expected.kind, ObjectKind::Control);
        for different in [
            witness_identity([4; 16], [2; 16], [3; 16], 9).unwrap(),
            witness_identity([1; 16], [5; 16], [3; 16], 9).unwrap(),
            witness_identity([1; 16], [2; 16], [6; 16], 9).unwrap(),
            witness_identity([1; 16], [2; 16], [3; 16], 10).unwrap(),
        ] {
            assert_ne!(different, expected);
        }
        assert!(witness_identity([0; 16], [2; 16], [3; 16], 9).is_err());
        assert!(witness_identity([1; 16], [2; 16], [0; 16], 9).is_err());
    }

    #[test]
    fn initial_and_sequential_frames_authenticate_exact_heads() {
        let sealer = sealer();
        let opener = opener(&sealer);
        let (mut sealer, frame0) = seal_initial(sealer, initial()).unwrap();
        open_initial(&opener, initial(), &frame0).unwrap();
        assert_eq!(sealer.next_frame_index(), 1);
        let mut first = initial();
        first.commit_seq = 12;
        first.file_bytes = 320;
        first.frame_count = 3;
        first.file_digest = [8; 32];
        let frame1 = seal_next(&mut sealer, initial(), first).unwrap();
        assert_eq!(open_next(&opener, initial(), &frame1).unwrap(), first);
        let mut second = first;
        second.commit_seq = 13;
        second.file_bytes = 500;
        second.frame_count = 5;
        second.file_digest = [9; 32];
        let frame2 = seal_next(&mut sealer, first, second).unwrap();
        assert_eq!(open_next(&opener, first, &frame2).unwrap(), second);
        assert!(open_next(&opener, initial(), &frame2).is_err());
        assert!(open_next(&opener, first, &frame1).is_err());
        assert!(open_initial(&opener, first, &frame0).is_err());
        let mut tampered = frame2.clone();
        *tampered.last_mut().unwrap() ^= 1;
        assert!(open_next(&opener, first, &tampered).is_err());
        assert!(open_next(&opener, first, &frame2[..frame2.len() - 1]).is_err());
    }

    #[test]
    fn invalid_coverage_and_wrong_owner_reject_before_nonce_use() {
        let first_sealer = sealer();
        let mut wrong = initial();
        wrong.commit_seq = 12;
        assert!(seal_initial(first_sealer, wrong).is_err());
        let sealer = sealer();
        let (mut sealer, _) = seal_initial(sealer, initial()).unwrap();
        let mut next = initial();
        next.commit_seq = 12;
        next.file_bytes = 320;
        next.frame_count = 3;
        next.file_digest = [8; 32];
        for invalid in [
            WitnessRecord {
                commit_seq: 13,
                ..next
            },
            WitnessRecord {
                file_bytes: 199,
                ..next
            },
            WitnessRecord {
                frame_count: 1,
                ..next
            },
            WitnessRecord {
                segment_object_id: [6; 16],
                ..next
            },
        ] {
            assert!(seal_next(&mut sealer, initial(), invalid).is_err());
            assert_eq!(sealer.next_frame_index(), 1);
        }
        let mut foreign = witness_identity([1; 16], [2; 16], [6; 16], 9).unwrap();
        foreign.kind = ObjectKind::Wal;
        let foreign_sealer =
            Sealer::new(foreign, "kms-key", b"wrapped", Zeroizing::new([7; 32])).unwrap();
        assert!(seal_initial(foreign_sealer, initial()).is_err());
        assert_eq!(
            seal_next(&mut sealer, initial(), next).unwrap().len(),
            FRAME_BYTES
        );
    }
}
