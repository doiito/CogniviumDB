use super::*;

fn records() -> [RetentionRecord; 4] {
    [
        RetentionRecord::Schedule {
            key: RetentionKey::Schedule {
                tenant: "t".into(),
                retention_until: 5,
                artifact_id: "a".into(),
            },
            value: ScheduleValue {
                artifact_version: 1,
                artifact_system_from: 2,
                retention_class: "c".into(),
                legal_hold: true,
            },
        },
        RetentionRecord::Chunk {
            key: RetentionKey::Chunk {
                tenant: "t".into(),
                artifact_id: "a".into(),
                chunk_id: "c".into(),
            },
            value: ChunkValue {
                chunk_version: 3,
                chunk_system_from: 4,
            },
        },
        RetentionRecord::Evidence {
            key: RetentionKey::Evidence {
                tenant: "t".into(),
                artifact_id: "a".into(),
                evidence_id: "e".into(),
            },
            value: EvidenceValue {
                artifact_version: 1,
                artifact_system_from: 2,
                evidence_system_from: 5,
            },
        },
        RetentionRecord::Claim {
            key: RetentionKey::Claim {
                tenant: "t".into(),
                evidence_id: "e".into(),
                claim_id: "c".into(),
            },
            value: ClaimValue {
                claim_system_from: 6,
                eligible_for_expiry: true,
            },
        },
    ]
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|value| format!("{value:02x}")).collect()
}

#[test]
fn shared_reader_debug_reports_only_lengths_and_position_not_payload() {
    let payload = b"SENSITIVE_RETENTION_CONTENT";
    let mut reader = wire::Reader::new(payload);
    for position in [0, 5] {
        let debug = format!("{reader:?}");
        assert!(debug.contains(&format!("length: {}", payload.len())));
        assert!(debug.contains(&format!("position: {position}")));
        assert!(!debug.contains("SENSITIVE"));
        assert!(!debug.contains("bytes"));
        assert!(!debug.contains(&format!("{payload:?}")));
        reader.take(5).unwrap();
    }
}

#[test]
fn four_table_identity_golden_bytes_do_not_depend_on_a_page_algorithm() {
    let expected = [
        (
            "7400008000000000000005610000",
            "000100000000000000010000000000000002000000016301",
        ),
        ("740000610000630000", "000100000000000000030000000000000004"),
        (
            "740000610000650000",
            "0001000000000000000100000000000000020000000000000005",
        ),
        ("740000650000630000", "0001000000000000000601"),
    ];
    for (record, (expected_key, expected_value)) in records().into_iter().zip(expected) {
        let key = record.encode_key().unwrap();
        let value = record.encode_value().unwrap();
        assert_eq!(hex(&key), expected_key);
        assert_eq!(hex(&value), expected_value);
        assert_eq!(
            RetentionRecord::decode(record.table(), &key, &value).unwrap(),
            record
        );
        assert_eq!(
            RetentionTable::decode(record.table() as u8).unwrap(),
            record.table()
        );
    }
}

#[test]
fn every_truncated_key_and_value_and_any_trailing_byte_is_rejected() {
    for record in records() {
        let key = record.encode_key().unwrap();
        let value = record.encode_value().unwrap();
        for cut in 0..key.len() {
            assert!(RetentionRecord::decode(record.table(), &key[..cut], &value).is_err());
        }
        for cut in 0..value.len() {
            assert!(RetentionRecord::decode(record.table(), &key, &value[..cut]).is_err());
        }
        for byte in 0..=u8::MAX {
            let mut trailing_key = key.clone();
            trailing_key.push(byte);
            let error = RetentionRecord::decode(record.table(), &trailing_key, &value).unwrap_err();
            assert_eq!(error.code, "PAGED_RETENTION_CORRUPT");
            let mut trailing_value = value.clone();
            trailing_value.push(byte);
            assert!(RetentionRecord::decode(record.table(), &key, &trailing_value).is_err());
        }
    }
}

#[test]
fn unicode_nul_extremes_and_prefixes_use_one_canonical_order() {
    let tenants = ["a", "a\0", "aa", "b", "租户", "租户\0"];
    let mut previous: Option<Vec<u8>> = None;
    for tenant in tenants {
        for deadline in [1, 2, i64::MAX] {
            let key = RetentionKey::Schedule {
                tenant: tenant.into(),
                retention_until: deadline,
                artifact_id: "文\0件".into(),
            };
            let encoded = key.encode().unwrap();
            assert!(previous.as_ref().is_none_or(|old| old < &encoded));
            assert!(encoded.starts_with(&encode_tenant_prefix(tenant).unwrap()));
            assert!(
                encoded.starts_with(&encode_schedule_deadline_prefix(tenant, deadline).unwrap())
            );
            assert_eq!(
                RetentionKey::decode(RetentionTable::Schedule, &encoded).unwrap(),
                key
            );
            previous = Some(encoded);
        }
    }
    let key = RetentionKey::Claim {
        tenant: "租户\0".into(),
        evidence_id: "文\0件".into(),
        claim_id: "声明".into(),
    };
    assert!(
        key.encode()
            .unwrap()
            .starts_with(&encode_relationship_prefix("租户\0", "文\0件").unwrap())
    );
    assert!(encode_schedule_deadline_prefix("t", 0).is_err());
    assert!(encode_schedule_deadline_prefix("t", -1).is_err());
}

#[test]
fn string_limits_apply_to_utf8_bytes_and_zero_escaping() {
    for tenant in [
        "\0".repeat(MAX_STRING_BYTES),
        "界".repeat(MAX_STRING_BYTES / 3),
    ] {
        let key = RetentionKey::Chunk {
            tenant,
            artifact_id: "a".repeat(MAX_STRING_BYTES),
            chunk_id: "c".repeat(MAX_STRING_BYTES),
        };
        let encoded = key.encode().unwrap();
        assert!(encoded.len() <= MAX_KEY_BYTES);
        assert_eq!(
            RetentionKey::decode(RetentionTable::Chunk, &encoded).unwrap(),
            key
        );
    }
    for tenant in [
        String::new(),
        "t".repeat(MAX_STRING_BYTES + 1),
        "界".repeat(MAX_STRING_BYTES / 3 + 1),
    ] {
        let key = RetentionKey::Chunk {
            tenant,
            artifact_id: "a".into(),
            chunk_id: "c".into(),
        };
        assert!(key.encode().is_err());
    }
    for invalid in [vec![0xff, 0, 0], vec![b't', 0, 1], vec![b't', 0, 0xff]] {
        assert!(RetentionKey::decode(RetentionTable::Schedule, &invalid).is_err());
    }
}

#[test]
fn value_limits_versions_booleans_and_table_identity_remain_strict() {
    let mut schedule = records()[0].clone();
    if let RetentionRecord::Schedule { value, .. } = &mut schedule {
        value.artifact_version = u64::MAX;
        value.artifact_system_from = u64::MAX;
        value.retention_class = "\0".repeat(MAX_STRING_BYTES);
        value.legal_hold = false;
    }
    let encoded = schedule.encode_value().unwrap();
    assert_eq!(
        RetentionRecord::decode(schedule.table(), &schedule.encode_key().unwrap(), &encoded)
            .unwrap(),
        schedule
    );
    if let RetentionRecord::Schedule { value, .. } = &mut schedule {
        value.retention_class.push('x');
    }
    assert!(schedule.encode_value().is_err());
    for record in records() {
        let key = record.encode_key().unwrap();
        let mut value = record.encode_value().unwrap();
        value[1] = 2;
        assert!(RetentionRecord::decode(record.table(), &key, &value).is_err());
        let mut value = record.encode_value().unwrap();
        value[2..10].fill(0);
        assert!(RetentionRecord::decode(record.table(), &key, &value).is_err());
        if matches!(
            record.table(),
            RetentionTable::Schedule | RetentionTable::Claim
        ) {
            for boolean in 2..=u8::MAX {
                let mut value = record.encode_value().unwrap();
                *value.last_mut().unwrap() = boolean;
                assert!(RetentionRecord::decode(record.table(), &key, &value).is_err());
            }
        }
        let mismatched = RetentionRecord::Schedule {
            key: RetentionKey::Chunk {
                tenant: "t".into(),
                artifact_id: "a".into(),
                chunk_id: "c".into(),
            },
            value: ScheduleValue {
                artifact_version: 1,
                artifact_system_from: 1,
                retention_class: "c".into(),
                legal_hold: false,
            },
        };
        assert!(mismatched.encode_key().is_err());
        assert!(mismatched.encode_value().is_err());
    }
}
