//! Independent wire corruption and coverage contracts.
use super::*;
use crate::metadata_tail::wire;

fn envelope(bytes: &[u8]) -> (wire::Header, wire::Footer) {
    let header = wire::header(&bytes[..64], bytes.len(), &limits()).unwrap();
    let footer = wire::footer(&bytes[bytes.len() - 128..], bytes.len(), &header).unwrap();
    wire::metadata_header(
        &bytes[header.metadata_offset..header.metadata_offset + 32],
        &header,
        &footer,
    )
    .unwrap();
    (header, footer)
}

fn crc(bytes: &mut [u8], at: usize) {
    let value = cognivium_common::checksum::hash(&bytes[..at]);
    bytes[at..at + 4].copy_from_slice(&value.to_le_bytes());
}

fn footer_crc(bytes: &mut [u8]) {
    let mut value = cognivium_common::checksum::Hasher::new();
    value.update(&bytes[..120]);
    value.update(&bytes[124..]);
    bytes[120..124].copy_from_slice(&value.finalize().to_le_bytes());
}

#[test]
fn native_tail_wire_decodes_empty_and_canonical_records_in_nonzero_regions() {
    for count in [0, 1, 7, 33] {
        for typed in [false, true] {
            let (bytes, stats, _) = encode(rows(count, 513), limits(), typed, 17);
            let bytes = &bytes[17..];
            let (header, footer) = envelope(bytes);
            assert_eq!(header.rows, count);
            assert_eq!(footer.metadata_bytes as u64, stats.metadata.metadata_bytes);
            assert_eq!(
                footer.metadata_root,
                wire::canonical_digest_bytes(&stats.metadata.root).unwrap()
            );
            let mut cursor = wire::RecordCoverage::new(&header, &footer).unwrap();
            let mut at = header.metadata_offset + 32;
            for _ in 0..header.groups {
                let record = wire::record(&bytes[at..at + 64], &header, &limits()).unwrap();
                cursor.accept(&record).unwrap();
                assert_eq!(
                    &bytes[at + 64..at + 64 + record.prefix_bytes],
                    &bytes[record.data_offset..record.data_offset + record.prefix_bytes]
                );
                at += record.record_bytes;
            }
            cursor.finish(&header).unwrap();
            assert_eq!(at, bytes.len() - 128);
        }
    }
}

#[test]
fn native_tail_wire_refuses_unknown_and_noncanonical_envelope_fields_with_valid_crc() {
    let (bytes, _, _) = encode(rows(7, 513), limits(), false, 0);
    let (header, footer) = envelope(&bytes);
    for (offset, value) in [(0, 0), (8, 5), (10, 1), (12, 3), (60, 1)] {
        let mut changed = bytes[..64].to_vec();
        changed[offset] = value;
        crc(&mut changed, 56);
        assert!(
            wire::header(&changed, bytes.len(), &limits()).is_err(),
            "header offset {offset}"
        );
    }
    for (offset, value) in [(24, u64::MAX), (32, u64::MAX), (48, 63), (48, u64::MAX)] {
        let mut changed = bytes[..64].to_vec();
        changed[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
        crc(&mut changed, 56);
        assert!(wire::header(&changed, bytes.len(), &limits()).is_err());
    }
    let original_footer = &bytes[bytes.len() - 128..];
    for offset in [0, 8, 16, 24, 96, 119, 124, 127] {
        let mut changed = original_footer.to_vec();
        changed[offset] ^= 1;
        footer_crc(&mut changed);
        assert!(
            wire::footer(&changed, bytes.len(), &header).is_err(),
            "footer offset {offset}"
        );
    }
    let original_metadata = &bytes[header.metadata_offset..header.metadata_offset + 32];
    for offset in [0, 8, 10, 12, 16, 24] {
        let mut changed = original_metadata.to_vec();
        changed[offset] ^= 1;
        crc(&mut changed, 28);
        assert!(
            wire::metadata_header(&changed, &header, &footer).is_err(),
            "metadata offset {offset}"
        );
    }
    for (at, decoder) in [(56, 0), (120, 1), (28, 2)] {
        let mut changed = match decoder {
            0 => bytes[..64].to_vec(),
            1 => original_footer.to_vec(),
            _ => original_metadata.to_vec(),
        };
        changed[at] ^= 1;
        let rejected = match decoder {
            0 => wire::header(&changed, bytes.len(), &limits()).is_err(),
            1 => wire::footer(&changed, bytes.len(), &header).is_err(),
            _ => wire::metadata_header(&changed, &header, &footer).is_err(),
        };
        assert!(rejected);
    }
}

#[test]
fn native_tail_wire_refuses_invalid_record_fragments_and_overflow_before_allocation() {
    let (bytes, _, _) = encode(rows(7, 513), limits(), true, 0);
    let (header, _) = envelope(&bytes);
    let at = header.metadata_offset + 32;
    let original = &bytes[at..at + 64];
    for (offset, value) in [
        (0, 63u64),
        (0, u64::MAX),
        (8, 119),
        (8, u64::MAX),
        (16, u64::MAX),
        (40, u64::MAX),
        (48, u64::MAX),
        (56, 0),
        (56, u64::MAX),
    ] {
        let mut changed = original.to_vec();
        changed[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
        assert!(
            wire::record(&changed, &header, &limits()).is_err(),
            "record offset {offset}"
        );
    }
    for (offset, value) in [
        (24, 0u32),
        (24, u32::MAX),
        (32, 63),
        (32, u32::MAX),
        (36, 2),
    ] {
        let mut changed = original.to_vec();
        changed[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
        assert!(wire::record(&changed, &header, &limits()).is_err());
    }
}

#[test]
fn native_tail_wire_requires_exact_data_row_and_metadata_coverage() {
    let (bytes, _, _) = encode(rows(7, 513), limits(), false, 0);
    let (header, footer) = envelope(&bytes);
    let first = header.metadata_offset + 32;
    let record = wire::record(&bytes[first..first + 64], &header, &limits()).unwrap();
    for changed in [
        wire::Record {
            data_offset: record.data_offset + 1,
            ..record
        },
        wire::Record {
            first_row: record.first_row + 1,
            ..record
        },
        wire::Record {
            record_bytes: footer.metadata_bytes,
            ..record
        },
    ] {
        assert!(
            wire::RecordCoverage::new(&header, &footer)
                .unwrap()
                .accept(&changed)
                .is_err()
        );
    }
    assert!(
        wire::RecordCoverage::new(&header, &footer)
            .unwrap()
            .finish(&header)
            .is_err()
    );
    let mut coverage = wire::RecordCoverage::new(&header, &footer).unwrap();
    coverage.accept(&record).unwrap();
    assert!(coverage.accept(&record).is_err());
    assert!(coverage.finish(&header).is_err());
    let longer = wire::Footer {
        metadata_bytes: footer.metadata_bytes + 1,
        ..footer
    };
    let mut coverage = wire::RecordCoverage::new(&header, &longer).unwrap();
    let mut at = first;
    for _ in 0..header.groups {
        let record = wire::record(&bytes[at..at + 64], &header, &limits()).unwrap();
        coverage.accept(&record).unwrap();
        at += record.record_bytes;
    }
    assert!(coverage.finish(&header).is_err());
}

#[test]
fn native_tail_wire_refuses_truncated_fields_and_noncanonical_digest_proofs() {
    let (bytes, _, _) = encode(rows(7, 513), limits(), false, 0);
    let (header, footer) = envelope(&bytes);
    for length in 0..64 {
        assert!(wire::header(&bytes[..length], bytes.len(), &limits()).is_err());
        let at = header.metadata_offset + 32;
        assert!(wire::record(&bytes[at..at + length], &header, &limits()).is_err());
    }
    for length in 0..128 {
        assert!(wire::footer(&bytes[bytes.len() - 128..][..length], bytes.len(), &header).is_err());
    }
    for length in 0..32 {
        assert!(
            wire::metadata_header(&bytes[header.metadata_offset..][..length], &header, &footer)
                .is_err()
        );
    }
    let known = [0xa5; 32];
    let digest = Digest::from_blake3_bytes(known);
    assert_eq!(wire::canonical_digest_bytes(&digest).unwrap(), known);
    for changed in [
        Digest {
            algorithm: "sha256".into(),
            ..digest.clone()
        },
        Digest {
            value: digest.value.to_uppercase(),
            ..digest.clone()
        },
        Digest {
            value: "g".repeat(64),
            ..digest.clone()
        },
        Digest {
            value: "é".repeat(32),
            ..digest.clone()
        },
        Digest {
            value: "0".repeat(63),
            ..digest.clone()
        },
    ] {
        assert!(wire::canonical_digest_bytes(&changed).is_err());
    }
}
