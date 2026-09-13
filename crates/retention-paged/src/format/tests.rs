use super::*;
use std::sync::Arc;

use cognivium_page_codec::{
    PageCodecDecoderPool, PageCodecEncoderPool, PageCodecKey, PageCodecRegistry,
};

fn schedule(tenant: &str, deadline: i64, artifact: &str) -> RetentionKey {
    RetentionKey::Schedule {
        tenant: tenant.into(),
        retention_until: deadline,
        artifact_id: artifact.into(),
    }
}

fn relation(table: RetentionTable, tenant: &str, owner: &str, id: &str) -> RetentionKey {
    match table {
        RetentionTable::Schedule => schedule(tenant, 1, id),
        RetentionTable::Chunk => RetentionKey::Chunk {
            tenant: tenant.into(),
            artifact_id: owner.into(),
            chunk_id: id.into(),
        },
        RetentionTable::Evidence => RetentionKey::Evidence {
            tenant: tenant.into(),
            artifact_id: owner.into(),
            evidence_id: id.into(),
        },
        RetentionTable::Claim => RetentionKey::Claim {
            tenant: tenant.into(),
            evidence_id: owner.into(),
            claim_id: id.into(),
        },
    }
}

#[test]
fn ordered_key_golden_bytes_preserve_prefix_nul_time_and_table_round_trip() {
    let key = schedule("t", 5, "a");
    assert_eq!(hex(&key.encode().unwrap()), "7400008000000000000005610000");
    assert_eq!(
        RetentionKey::decode(RetentionTable::Schedule, &key.encode().unwrap()).unwrap(),
        key
    );

    let ordered = [
        schedule("a", 1, "a"),
        schedule("a\0", 1, "a"),
        schedule("aa", 1, "a"),
        schedule("b", 1, "a"),
    ];
    let encoded: Vec<_> = ordered
        .iter()
        .map(RetentionKey::encode)
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(encoded.windows(2).all(|pair| pair[0] < pair[1]));

    let deadlines = [1, 2, i64::MAX];
    let encoded: Vec<_> = deadlines
        .into_iter()
        .map(|value| schedule("tenant", value, "artifact").encode().unwrap())
        .collect();
    assert!(encoded.windows(2).all(|pair| pair[0] < pair[1]));

    for table in [
        RetentionTable::Chunk,
        RetentionTable::Evidence,
        RetentionTable::Claim,
    ] {
        let key = relation(table, "tenant", "owner", "id");
        assert_eq!(
            RetentionKey::decode(table, &key.encode().unwrap()).unwrap(),
            key
        );
    }
}

#[test]
fn key_decoder_rejects_noncanonical_truncated_trailing_and_wrong_table_bytes() {
    for bytes in [vec![], vec![b'a'], vec![b'a', 0, 1], vec![b'a', 0, 0, 0]] {
        assert!(RetentionKey::decode(RetentionTable::Chunk, &bytes).is_err());
    }
    let schedule = schedule("t", 1, "a").encode().unwrap();
    assert!(RetentionKey::decode(RetentionTable::Chunk, &schedule).is_err());
    assert!(RetentionTable::decode(0).is_err());
}

#[test]
fn every_record_value_has_canonical_big_endian_golden_bytes_and_round_trips() {
    let records = [
        RetentionRecord::Schedule {
            key: schedule("t", 5, "a"),
            value: ScheduleValue {
                artifact_version: 1,
                artifact_system_from: 2,
                retention_class: "c".into(),
                legal_hold: true,
            },
        },
        RetentionRecord::Chunk {
            key: relation(RetentionTable::Chunk, "t", "a", "c"),
            value: ChunkValue {
                chunk_version: 3,
                chunk_system_from: 4,
            },
        },
        RetentionRecord::Evidence {
            key: relation(RetentionTable::Evidence, "t", "a", "e"),
            value: EvidenceValue {
                artifact_version: 1,
                artifact_system_from: 2,
                evidence_system_from: 5,
            },
        },
        RetentionRecord::Claim {
            key: relation(RetentionTable::Claim, "t", "e", "c"),
            value: ClaimValue {
                claim_system_from: 6,
                eligible_for_expiry: true,
            },
        },
    ];
    assert_eq!(
        hex(&records[0].encode_value().unwrap()),
        "000100000000000000010000000000000002000000016301"
    );
    for record in records {
        let key = record.encode_key().unwrap();
        let value = record.encode_value().unwrap();
        assert_eq!(
            RetentionRecord::decode(record.table(), &key, &value).unwrap(),
            record
        );
    }
}

#[test]
fn record_decoder_rejects_zero_versions_noncanonical_boolean_and_trailing_bytes() {
    let key = relation(RetentionTable::Claim, "t", "e", "c")
        .encode()
        .unwrap();
    let invalid = RetentionRecord::Claim {
        key: relation(RetentionTable::Claim, "t", "e", "c"),
        value: ClaimValue {
            claim_system_from: 0,
            eligible_for_expiry: true,
        },
    };
    assert!(invalid.encode_value().is_err());

    let mut value = vec![0, 1];
    value.extend_from_slice(&1_u64.to_be_bytes());
    value.push(2);
    assert!(RetentionRecord::decode(RetentionTable::Claim, &key, &value).is_err());
    value.pop();
    value.push(1);
    value.push(0);
    assert!(RetentionRecord::decode(RetentionTable::Claim, &key, &value).is_err());
}

#[test]
fn pages_round_trip_all_builtin_codecs_with_canonical_digest() {
    let records = claim_records();
    for codec in [
        PageCodecKey::raw(),
        PageCodecKey::lz4_fast(),
        PageCodecKey::zstd_level1(),
    ] {
        let registry = Arc::new(PageCodecRegistry::with_builtins());
        let mut encoders = PageCodecEncoderPool::new(registry.clone());
        let page = encode_page(
            RetentionTable::Claim,
            7,
            &records,
            codec,
            PageLimits::default(),
            &mut encoders,
        )
        .unwrap();
        let mut decoders = PageCodecDecoderPool::new(registry);
        let decoded = decode_page(
            &page,
            RetentionTable::Claim,
            7,
            PageLimits::default(),
            &mut decoders,
        )
        .unwrap();
        assert_eq!(decoded.records, records);
        assert_eq!(decoded.codec, codec);
        if codec == PageCodecKey::raw() {
            assert_eq!(
                blake3::hash(&page).to_hex().to_string(),
                "b0fd5a3a21be8bbed70de5d28b7d80ec65084303e27a1a0330f07d2809871abd"
            );
        }
    }
}

#[test]
fn page_integrity_layers_and_limits_fail_closed() {
    let registry = Arc::new(PageCodecRegistry::with_builtins());
    let mut encoders = PageCodecEncoderPool::new(registry.clone());
    let page = encode_page(
        RetentionTable::Claim,
        1,
        &claim_records(),
        PageCodecKey::raw(),
        PageLimits::default(),
        &mut encoders,
    )
    .unwrap();
    for offset in [8_usize, 70, 100, page.len() - 40, page.len() - 1] {
        let mut damaged = page.clone();
        damaged[offset] ^= 1;
        let mut decoders = PageCodecDecoderPool::new(registry.clone());
        assert!(
            decode_page(
                &damaged,
                RetentionTable::Claim,
                1,
                PageLimits::default(),
                &mut decoders,
            )
            .is_err()
        );
    }
    let mut decoders = PageCodecDecoderPool::new(registry.clone());
    assert!(
        decode_page(
            &page,
            RetentionTable::Evidence,
            1,
            PageLimits::default(),
            &mut decoders,
        )
        .is_err()
    );
    assert!(
        encode_page(
            RetentionTable::Claim,
            1,
            &claim_records(),
            PageCodecKey::raw(),
            PageLimits {
                maximum_records: 1,
                ..PageLimits::default()
            },
            &mut encoders,
        )
        .is_err()
    );
    let mut reversed = claim_records();
    reversed.reverse();
    assert!(
        encode_page(
            RetentionTable::Claim,
            1,
            &reversed,
            PageCodecKey::raw(),
            PageLimits::default(),
            &mut encoders,
        )
        .is_err()
    );
}

fn claim_records() -> Vec<RetentionRecord> {
    ["claim-a", "claim-b"]
        .into_iter()
        .enumerate()
        .map(|(index, claim)| RetentionRecord::Claim {
            key: relation(RetentionTable::Claim, "tenant", "evidence", claim),
            value: ClaimValue {
                claim_system_from: index as u64 + 1,
                eligible_for_expiry: true,
            },
        })
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
