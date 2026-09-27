use cognivium_page_codec::{
    PageCodecDecoderPool, PageCodecEncoderPool, PageCodecKey, PageCodecRuntime,
};

use super::*;

const PAGE_OFFSET: u64 = 8_192;
const FIRST_ORDINAL: u64 = 37;

fn fp32_identity() -> PartitionDataPageIdentity {
    PartitionDataPageIdentity {
        representation: PartitionDataRepresentation::Fp32Authority,
        dimension: 4,
        representation_bytes: 16,
        partition_count: 8,
        maximum_decoded_payload_bytes: 64 * 1024,
        maximum_page_bytes: 80 * 1024,
        maximum_expansion_ratio: 512,
    }
}

fn quantized_identity(representation_bytes: u32) -> PartitionDataPageIdentity {
    PartitionDataPageIdentity {
        representation: PartitionDataRepresentation::QuantizedCandidate,
        dimension: 384,
        representation_bytes,
        partition_count: 8,
        maximum_decoded_payload_bytes: 64 * 1024,
        maximum_page_bytes: 80 * 1024,
        maximum_expansion_ratio: 512,
    }
}

fn position() -> PartitionDataPagePosition {
    PartitionDataPagePosition {
        page_offset: PAGE_OFFSET,
        first_record_ordinal: FIRST_ORDINAL,
    }
}

fn key(sequence: u8, resource: &str) -> PartitionDataKey {
    let mut locality = [0_u8; LocalityKey::BYTES];
    locality[0] = sequence;
    locality[15] = sequence.wrapping_mul(17);
    PartitionDataKey::new(
        TenantId::parse("tenant-北").unwrap(),
        3,
        LocalityKey(locality),
        ResourceId::parse(resource).unwrap(),
    )
}

fn fp32_records() -> Vec<PartitionDataRecord> {
    [
        (1, "resource-a", [0.0, -0.0, 1.5, -2.25]),
        (2, "resource-中", [3.25, 4.5, -5.75, 6.0]),
        (3, "resource-z", [f32::MIN_POSITIVE, f32::MAX, -1.0, 2.0]),
    ]
    .into_iter()
    .enumerate()
    .map(|(ordinal, (sequence, id, vector))| {
        PartitionDataRecord::from_fp32(
            key(sequence, id),
            CommitSeq(100 + ordinal as u64),
            &vector,
            fp32_identity(),
        )
        .unwrap()
    })
    .collect()
}

fn quantized_records(count: u8, representation_bytes: usize) -> Vec<PartitionDataRecord> {
    (0..count)
        .map(|sequence| PartitionDataRecord {
            key: key(sequence, &format!("resource-{sequence:03}")),
            source_commit: CommitSeq(1_000 + u64::from(sequence)),
            representation: vec![sequence % 2; representation_bytes],
        })
        .collect()
}

fn pools() -> (PageCodecEncoderPool, PageCodecDecoderPool) {
    let runtime = PageCodecRuntime::isolated_with_builtins();
    (
        PageCodecEncoderPool::with_runtime(runtime.clone()),
        PageCodecDecoderPool::with_runtime(runtime),
    )
}

fn roundtrip(
    records: &[PartitionDataRecord],
    identity: PartitionDataPageIdentity,
    codec: PageCodecKey,
) -> (Vec<u8>, PartitionDataDecodedPage) {
    let (mut encoders, mut decoders) = pools();
    let (page, encoded_summary) =
        encode_partition_data_page(records, identity, position(), codec, &mut encoders).unwrap();
    let decoded = decode_partition_data_page(&page, identity, position(), &mut decoders).unwrap();
    assert_eq!(decoded.records, records);
    assert_eq!(decoded.summary, encoded_summary);
    assert_eq!(decoded.summary.page_bytes as usize, page.len());
    assert_eq!(
        decoded.summary.next_page_offset,
        PAGE_OFFSET + page.len() as u64
    );
    (page, decoded)
}

fn repair_header_crc(page: &mut [u8]) {
    let header_bytes = u32::from_le_bytes(page[12..16].try_into().unwrap()) as usize;
    page[88..92].fill(0);
    let crc = cognivium_common::checksum::hash(&page[..header_bytes]);
    page[88..92].copy_from_slice(&crc.to_le_bytes());
}

#[test]
fn raw_fp32_page_roundtrips_exact_bits_and_positions() {
    let records = fp32_records();
    let (_, decoded) = roundtrip(&records, fp32_identity(), PageCodecKey::raw());
    assert_eq!(decoded.summary.codec, PageCodecKey::raw());
    assert_eq!(decoded.summary.first_record_ordinal, FIRST_ORDINAL);
    for (actual, expected) in decoded.records.iter().zip(records.iter()) {
        let actual = actual.fp32_vector(fp32_identity()).unwrap();
        let expected = expected.fp32_vector(fp32_identity()).unwrap();
        assert_eq!(
            actual
                .iter()
                .map(|value| value.to_bits())
                .collect::<Vec<_>>(),
            expected
                .iter()
                .map(|value| value.to_bits())
                .collect::<Vec<_>>()
        );
    }
}

#[test]
fn built_in_codecs_roundtrip_compressible_quantized_pages() {
    let identity = quantized_identity(512);
    let records = quantized_records(96, identity.representation_bytes as usize);
    for codec in [PageCodecKey::lz4_fast(), PageCodecKey::zstd_level1()] {
        let (_, decoded) = roundtrip(&records, identity, codec);
        assert_eq!(decoded.summary.codec, codec);
        assert!(decoded.summary.encoded_payload_bytes < decoded.summary.decoded_payload_bytes);
    }
}

#[test]
fn non_beneficial_compression_has_canonical_raw_fallback() {
    let identity = quantized_identity(64);
    let mut locality = [0_u8; LocalityKey::BYTES];
    for (index, byte) in locality.iter_mut().enumerate() {
        *byte = (index as u8).wrapping_mul(73).wrapping_add(41);
    }
    let records = vec![PartitionDataRecord {
        key: PartitionDataKey::new(
            TenantId::parse("tenant-random").unwrap(),
            3,
            LocalityKey(locality),
            ResourceId::parse("p7qJv9Wm2Xa8Ls4Df6Gh1Kz5").unwrap(),
        ),
        source_commit: CommitSeq(0x9f37_4ac2_018d_ee51),
        representation: (0_u8..64)
            .map(|value| value.wrapping_mul(149).wrapping_add(83))
            .collect(),
    }];
    let (_, decoded) = roundtrip(&records, identity, PageCodecKey::lz4_fast());
    assert_eq!(decoded.summary.codec, PageCodecKey::raw());
    assert_eq!(
        decoded.summary.encoded_payload_bytes,
        decoded.summary.decoded_payload_bytes
    );
}

#[test]
fn every_raw_page_bit_position_is_covered_by_integrity_checks() {
    let records = fp32_records();
    let (page, _) = roundtrip(&records, fp32_identity(), PageCodecKey::raw());
    for index in 0..page.len() {
        for bit in 0..8 {
            let mut corrupt_page = page.clone();
            corrupt_page[index] ^= 1 << bit;
            let (_, mut decoders) = pools();
            assert!(
                decode_partition_data_page(
                    &corrupt_page,
                    fp32_identity(),
                    position(),
                    &mut decoders
                )
                .is_err(),
                "byte {index}, bit {bit} escaped integrity validation"
            );
        }
    }
}

#[test]
fn decoder_rejects_wrong_identity_position_and_framing() {
    let records = fp32_records();
    let (page, _) = roundtrip(&records, fp32_identity(), PageCodecKey::raw());
    let mut wrong_identity = fp32_identity();
    wrong_identity.dimension = 3;
    wrong_identity.representation_bytes = 12;
    for (candidate, identity, expected) in [
        (&page[..page.len() - 1], fp32_identity(), position()),
        (
            &[page.as_slice(), &[0]].concat(),
            fp32_identity(),
            position(),
        ),
        (page.as_slice(), wrong_identity, position()),
        (
            page.as_slice(),
            fp32_identity(),
            PartitionDataPagePosition {
                page_offset: PAGE_OFFSET + 1,
                first_record_ordinal: FIRST_ORDINAL,
            },
        ),
        (
            page.as_slice(),
            fp32_identity(),
            PartitionDataPagePosition {
                page_offset: PAGE_OFFSET,
                first_record_ordinal: FIRST_ORDINAL + 1,
            },
        ),
    ] {
        let (_, mut decoders) = pools();
        assert!(decode_partition_data_page(candidate, identity, expected, &mut decoders).is_err());
    }
}

#[test]
fn forged_record_count_is_rejected_before_payload_allocation() {
    let records = fp32_records();
    let (mut page, _) = roundtrip(&records, fp32_identity(), PageCodecKey::raw());
    page[40..44].copy_from_slice(&u32::MAX.to_le_bytes());
    repair_header_crc(&mut page);
    let (_, mut decoders) = pools();
    let error =
        decode_partition_data_page(&page, fp32_identity(), position(), &mut decoders).unwrap_err();
    assert_eq!(error.code, "PAGED_VECTOR_PARTITION_DATA_CORRUPT");
}

#[test]
fn decoded_checksum_and_payload_fence_are_independent_integrity_layers() {
    let records = fp32_records();
    let (page, _) = roundtrip(&records, fp32_identity(), PageCodecKey::raw());
    let header_bytes = u32::from_le_bytes(page[12..16].try_into().unwrap()) as usize;

    let mut forged_payload = page.clone();
    forged_payload[header_bytes + 20] ^= 0x80;
    let encoded_crc = cognivium_common::checksum::hash(&forged_payload[header_bytes..]);
    forged_payload[84..88].copy_from_slice(&encoded_crc.to_le_bytes());
    repair_header_crc(&mut forged_payload);
    let (_, mut decoders) = pools();
    assert!(
        decode_partition_data_page(&forged_payload, fp32_identity(), position(), &mut decoders)
            .is_err()
    );

    let mut forged_fence = page;
    let tenant_bytes = u32::from_le_bytes(forged_fence[44..48].try_into().unwrap()) as usize;
    forged_fence[PARTITION_DATA_PAGE_FIXED_HEADER_BYTES + tenant_bytes] ^= 1;
    repair_header_crc(&mut forged_fence);
    let (_, mut decoders) = pools();
    assert!(
        decode_partition_data_page(&forged_fence, fp32_identity(), position(), &mut decoders)
            .is_err()
    );
}

#[test]
fn encoder_rejects_invalid_records_and_boundaries() {
    let identity = fp32_identity();
    let records = fp32_records();
    let (mut encoders, _) = pools();
    assert!(
        encode_partition_data_page(
            &[],
            identity,
            position(),
            PageCodecKey::raw(),
            &mut encoders
        )
        .is_err()
    );

    let mut duplicate = records.clone();
    duplicate[1].key = duplicate[0].key.clone();
    assert!(
        encode_partition_data_page(
            &duplicate,
            identity,
            position(),
            PageCodecKey::raw(),
            &mut encoders
        )
        .is_err()
    );

    let mut cross_tenant = records.clone();
    cross_tenant[1].key.tenant = TenantId::parse("other").unwrap();
    assert!(
        encode_partition_data_page(
            &cross_tenant,
            identity,
            position(),
            PageCodecKey::raw(),
            &mut encoders
        )
        .is_err()
    );

    let mut cross_partition = records.clone();
    cross_partition[1].key.partition_ordinal = 4;
    assert!(
        encode_partition_data_page(
            &cross_partition,
            identity,
            position(),
            PageCodecKey::raw(),
            &mut encoders
        )
        .is_err()
    );

    let mut wrong_width = records.clone();
    wrong_width[0].representation.pop();
    assert!(
        encode_partition_data_page(
            &wrong_width,
            identity,
            position(),
            PageCodecKey::raw(),
            &mut encoders
        )
        .is_err()
    );

    let mut non_finite = records.clone();
    non_finite[0].representation[..4].copy_from_slice(&f32::NAN.to_bits().to_le_bytes());
    assert!(
        encode_partition_data_page(
            &non_finite,
            identity,
            position(),
            PageCodecKey::raw(),
            &mut encoders
        )
        .is_err()
    );
}

#[test]
fn identity_and_fp32_constructor_enforce_bounds() {
    let mut identity = fp32_identity();
    identity.maximum_expansion_ratio = 0;
    assert!(identity.validate().is_err());
    identity = fp32_identity();
    identity.maximum_expansion_ratio = 4_097;
    assert!(identity.validate().is_err());
    identity = fp32_identity();
    identity.representation_bytes -= 4;
    assert!(identity.validate().is_err());
    assert!(
        PartitionDataRecord::from_fp32(
            key(1, "bad"),
            CommitSeq(1),
            &[0.0, 1.0, f32::INFINITY, 3.0],
            fp32_identity()
        )
        .is_err()
    );
}

#[test]
fn page_wire_has_a_cross_architecture_golden_digest() {
    let records = fp32_records();
    let (page, _) = roundtrip(&records, fp32_identity(), PageCodecKey::raw());
    assert_eq!(
        blake3::hash(&page).to_hex().as_str(),
        "0d83a3925fd36c47d18a6cfe2dd0c4833bbd8aa9f92aa77c1b22698cccf330a0"
    );
}
