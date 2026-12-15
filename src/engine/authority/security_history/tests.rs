use super::*;
fn fixture() -> SecurityHistoryLink {
    let first = advance_security_chain(
        None,
        "tenant-a",
        SecurityChainStep {
            commit_seq: 3,
            policy_digest: [1; 32],
            labels_root: [2; 32],
            record_fingerprint: [3; 32],
        },
    )
    .unwrap();
    let next = advance_security_chain(
        Some(first),
        "tenant-a",
        SecurityChainStep {
            commit_seq: 7,
            policy_digest: [4; 32],
            labels_root: [2; 32],
            record_fingerprint: [5; 32],
        },
    )
    .unwrap();
    SecurityHistoryLink::new("tenant-a", Some(first), next, [4; 32], [5; 32]).unwrap()
}
fn row(link: SecurityHistoryLink) -> SnapshotRow {
    let m = codec::mutation(link);
    SnapshotRow {
        resource_id: m.resource_id,
        commit_seq: CommitSeq(link.current.commit_seq),
        type_url: m.type_url,
        schema_version: m.schema_version,
        payload: m.payload,
    }
}
#[test]
fn fixed_link_golden_binds_current_chain_and_row_without_treating_crc_as_permission() {
    let link = fixture();
    let actual = codec::bytes(link);
    let mut golden = Vec::new();
    golden.extend_from_slice(b"CGSLK001");
    golden.extend_from_slice(&1_u16.to_le_bytes());
    golden.push(1);
    golden.extend_from_slice(&[0; 5]);
    golden.extend_from_slice(&codec::tenant_key("tenant-a"));
    for state in [link.current, link.previous.unwrap()] {
        golden.extend_from_slice(&state.generation.to_le_bytes());
        golden.extend_from_slice(&state.commit_seq.to_le_bytes());
        golden.extend_from_slice(&state.digest);
        golden.extend_from_slice(&state.labels_root);
    }
    golden.extend_from_slice(&[4; 32]);
    golden.extend_from_slice(&[5; 32]);
    let crc = cognivium_common::checksum::hash(&golden);
    golden.extend_from_slice(&crc.to_le_bytes());
    assert_eq!(golden.len(), 276);
    assert_eq!(actual.as_slice(), golden);
    assert_eq!(
        codec::decode_row(&row(link), "tenant-a", 2, 7).unwrap(),
        link
    );
    assert!(codec::decode_row(&row(link), "tenant-b", 2, 7).is_err());
    assert!(codec::decode_row(&row(link), "tenant-a", 1, 7).is_err());
    assert!(codec::decode_row(&row(link), "tenant-a", 2, 6).is_err());
    for index in [0, 8, 10, 11, 16, 48, 56, 64, 96, 128, 144, 208, 240, 272] {
        let mut row = row(link);
        row.payload[index] ^= 1;
        if index != 272 {
            let crc = cognivium_common::checksum::hash(&row.payload[..272]);
            row.payload[272..].copy_from_slice(&crc.to_le_bytes());
        }
        assert!(
            codec::decode_row(&row, "tenant-a", 2, 7).is_err(),
            "index {index}"
        );
    }
    // The predecessor's commit/root are hints until its actual record is
    // authenticated by the complete proof; standalone CRC is not that proof.
    let mut hint = link;
    hint.previous.as_mut().unwrap().commit_seq = 1;
    assert_ne!(
        codec::decode_row(&row(hint), "tenant-a", 2, 7).unwrap(),
        link
    );
}

#[test]
fn header_only_business_history_is_parent_owned_without_decoding_large_domain_values() {
    let memory = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
    let raw=serde_json::to_vec(&serde_json::json!({"format_version":1,"operation":{"type":"upsert_resource","resource":{"attributes":{"large":"x".repeat(512*1024)}}}})).unwrap();
    assert!(
        crate::security_wire::visit_security_history_if_present(
            &raw,
            memory
                .reserve(crate::security_wire::HEADER_OWNER_BYTES)
                .unwrap(),
            |_| -> Result<()> { panic!("business body was decoded") }
        )
        .unwrap()
        .is_none()
    );
    assert_eq!(memory.usage().used, 0);
    assert!(backfill::shape(u64::MAX).is_err());
}

#[test]
fn bad_backfill_sources_foreign_catalog_and_exhausted_budgets_publish_no_manifest_or_coverage() {
    fn database(path: &Path, tenant: &str) -> Database {
        let db = Database::open(test_config::bounded_database_fixture(path)).unwrap();
        let actor = ObjectPolicyPrincipal::bootstrap(
            tenant,
            "admin",
            7,
            [0x51; 32],
            ObjectPolicyRequestScope {
                agent: None,
                purpose: None,
                workspace: None,
            },
        )
        .unwrap();
        for generation in 1..=2 {
            let document=serde_json::json!({"format":"cognivium.object-policy.v1","tenant":tenant,"generation":generation,
                "rules":[{"id":"manage","effect":"allow","actions":["security.policy.manage"],"selector":{"subjects":["admin"],"kinds":["security_policy"]},"fields":{"all":true,"names":[]}}]}).to_string();
            db.publish_object_policy(
                &actor,
                &format!("p{generation}"),
                &ObjectPolicyPublishRequest {
                    document,
                    expected_generation: (generation != 1).then_some(generation - 1),
                    deadline_ms: 30_000,
                },
            )
            .unwrap();
        }
        db.checkpoint().unwrap();
        db
    }
    let root = tempfile::tempdir().unwrap();
    let db = database(&root.path().join("a"), "tenant-a");
    let other = database(&root.path().join("b"), "tenant-b");
    let catalog = db.state.read().unwrap().object_policies.clone();
    let foreign = other.state.read().unwrap().object_policies.clone();
    let snapshot = LocalAuthoritySnapshot::capture(&db.storage, 2, 2).unwrap();
    let expected = snapshot.projection_source().unwrap().digest();
    let before = snapshot
        .objects
        .get_row(&codec::coverage_key())
        .unwrap()
        .unwrap();
    let manifest = db.config.data_dir.join("base/MANIFEST.json");
    let manifest_before = fs::read(&manifest).unwrap();
    for mode in 0..5 {
        let mut source = expected;
        if mode == 0 {
            source[0] ^= 1;
        }
        let zero = SharedMemoryBudget::new(0);
        let memory = if mode == 2 {
            &zero
        } else {
            db.resource_governor.retained_memory()
        };
        let mut work = ResourceBudget::new(
            4096,
            if mode == 3 { 175 } else { 64 * 1024 * 1024 },
            Deadline::after(if mode == 4 {
                Duration::ZERO
            } else {
                Duration::from_secs(30)
            }),
        );
        let result = backfill::rebuild(
            &db.storage,
            if mode == 1 { &foreign } else { &catalog },
            db.projection_migration.as_ref().unwrap(),
            memory,
            source,
            &mut work,
            true,
        );
        match mode {
            0 | 1 => assert!(matches!(result, Err(Error::Corruption { .. }))),
            2 | 3 => assert!(matches!(result, Err(Error::Backpressure { .. }))),
            _ => assert!(matches!(result, Err(Error::DeadlineExceeded))),
        }
        assert_eq!(fs::read(&manifest).unwrap(), manifest_before);
        let after = LocalAuthoritySnapshot::capture(&db.storage, 2, 2).unwrap();
        assert_eq!(
            after
                .objects
                .get_row(&codec::coverage_key())
                .unwrap()
                .unwrap(),
            before
        );
    }
    assert_eq!(db.state.read().unwrap().commit_seq, 2);
}
