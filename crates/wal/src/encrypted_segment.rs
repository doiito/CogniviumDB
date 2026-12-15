//! Authenticated first frame of a future WAL v4 segment.
//!
//! The envelope header binds the database, security domain, random object ID,
//! generation and KMS key. The first frame additionally binds the numeric WAL
//! segment ID and commit coverage that the manifest expects. The physical
//! owner must durably publish both before appending any record.

use cognivium_common::{Result, StableError};
use cognivium_envelope_crypto::{
    CryptoError, ObjectKind, Opener, SEALED_FRAME_OVERHEAD_BYTES, Sealer,
};

use crate::model::{corrupt, limit};

const MAGIC: [u8; 8] = *b"CGVWS004";
const FORMAT_VERSION: u16 = 4;
const PRELUDE_BYTES: usize = 40;
pub(crate) const SEALED_PRELUDE_BYTES: usize = PRELUDE_BYTES + SEALED_FRAME_OVERHEAD_BYTES;

/// Independently expected segment identity from the authenticated v4 manifest.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SegmentPrelude {
    pub segment_id: u64,
    pub generation: u64,
    pub first_commit_seq: u64,
}

impl SegmentPrelude {
    fn encode(self) -> Result<[u8; PRELUDE_BYTES]> {
        if self.segment_id == 0 || self.generation == 0 || self.first_commit_seq == 0 {
            return Err(limit("encrypted WAL segment identity is zero"));
        }
        let mut bytes = [0_u8; PRELUDE_BYTES];
        bytes[..8].copy_from_slice(&MAGIC);
        bytes[8..10].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
        bytes[16..24].copy_from_slice(&self.segment_id.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.generation.to_le_bytes());
        bytes[32..40].copy_from_slice(&self.first_commit_seq.to_le_bytes());
        Ok(bytes)
    }
}

/// Consume nonce ordinal zero. Failure consumes the sealer, so the caller
/// cannot append under a possibly used nonce after a partial publication.
pub(crate) fn seal_prelude(
    mut sealer: Sealer,
    expected: SegmentPrelude,
) -> Result<(Sealer, Vec<u8>)> {
    let encoded = expected.encode()?;
    if sealer.next_frame_index() != 0
        || sealer.header().identity().kind != ObjectKind::Wal
        || sealer.header().identity().generation != expected.generation
    {
        return Err(limit(
            "encrypted WAL prelude is not first frame of its generation",
        ));
    }
    let frame = sealer.seal_next(&encoded).map_err(|error| match error {
        CryptoError::AllocationFailed => StableError::new(
            "MEMORY_ALLOCATION_FAILED",
            "encrypted WAL prelude allocation failed",
        ),
        _ => StableError::new(
            "WAL_ENCRYPTION_ERROR",
            "encrypted WAL prelude sealing failed",
        ),
    })?;
    if frame.len() != SEALED_PRELUDE_BYTES || sealer.next_frame_index() != 1 {
        return Err(corrupt(
            "encrypted WAL prelude frame length or ordinal differs",
        ));
    }
    Ok((sealer, frame))
}

/// Authenticate exact frame zero before trusting any record or exposing a
/// recovered payload. The opener was created from an independently expected
/// object identity and key ID, not the on-disk envelope header alone.
pub(crate) fn open_prelude(opener: &Opener, expected: SegmentPrelude, frame: &[u8]) -> Result<()> {
    let encoded = expected
        .encode()
        .map_err(|_| corrupt("encrypted WAL prelude expectation is invalid"))?;
    if frame.len() != SEALED_PRELUDE_BYTES {
        return Err(corrupt("encrypted WAL prelude frame length differs"));
    }
    let plaintext = opener.open_frame(0, frame).map_err(|error| match error {
        CryptoError::AllocationFailed => StableError::new(
            "MEMORY_ALLOCATION_FAILED",
            "encrypted WAL prelude allocation failed",
        ),
        _ => corrupt("encrypted WAL prelude authentication failed"),
    })?;
    if plaintext.as_slice() != encoded.as_slice() {
        return Err(corrupt("encrypted WAL prelude identity differs"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_envelope_crypto::{Header, ObjectIdentity, ObjectKind};
    use zeroize::Zeroizing;

    fn identity() -> ObjectIdentity {
        ObjectIdentity {
            database_id: [1; 16],
            security_domain: [2; 16],
            object_id: [3; 16],
            generation: 9,
            kind: ObjectKind::Wal,
        }
    }

    fn prelude() -> SegmentPrelude {
        SegmentPrelude {
            segment_id: 7,
            generation: 9,
            first_commit_seq: 12,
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
    fn authenticated_first_frame_consumes_ordinal_zero() {
        let sealer = sealer();
        let opener = opener(&sealer);
        let (sealer, frame) = seal_prelude(sealer, prelude()).unwrap();
        assert_eq!(frame.len(), SEALED_PRELUDE_BYTES);
        assert_eq!(sealer.next_frame_index(), 1);
        open_prelude(&opener, prelude(), &frame).unwrap();
        assert!(seal_prelude(sealer, prelude()).is_err());
    }

    #[test]
    fn swapped_or_tampered_segment_identity_is_rejected() {
        let sealer = sealer();
        let opener = opener(&sealer);
        let (_, mut frame) = seal_prelude(sealer, prelude()).unwrap();
        let original = frame.clone();
        for wrong in [
            SegmentPrelude {
                segment_id: 8,
                ..prelude()
            },
            SegmentPrelude {
                generation: 10,
                ..prelude()
            },
            SegmentPrelude {
                first_commit_seq: 13,
                ..prelude()
            },
        ] {
            assert!(open_prelude(&opener, wrong, &frame).is_err());
        }
        *frame.last_mut().unwrap() ^= 1;
        assert!(open_prelude(&opener, prelude(), &frame).is_err());
        assert!(open_prelude(&opener, prelude(), &frame[..frame.len() - 1]).is_err());
        frame = original;
        frame[0] = 1;
        assert!(open_prelude(&opener, prelude(), &frame).is_err());
    }

    #[test]
    fn invalid_shape_and_wrong_owner_reject_before_sealing() {
        assert!(
            seal_prelude(
                sealer(),
                SegmentPrelude {
                    segment_id: 0,
                    ..prelude()
                }
            )
            .is_err()
        );
        assert!(
            seal_prelude(
                sealer(),
                SegmentPrelude {
                    generation: 0,
                    ..prelude()
                }
            )
            .is_err()
        );
        assert!(
            seal_prelude(
                sealer(),
                SegmentPrelude {
                    first_commit_seq: 0,
                    ..prelude()
                }
            )
            .is_err()
        );
        assert!(
            seal_prelude(
                sealer(),
                SegmentPrelude {
                    generation: 8,
                    ..prelude()
                }
            )
            .is_err()
        );
        let mut wrong = identity();
        wrong.kind = ObjectKind::Storage;
        let storage = Sealer::new(wrong, "kms-key", b"wrapped", Zeroizing::new([7; 32])).unwrap();
        assert!(seal_prelude(storage, prelude()).is_err());
    }
}
