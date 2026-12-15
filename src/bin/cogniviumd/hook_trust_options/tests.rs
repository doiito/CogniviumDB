use super::*;
use crate::hook_trust_operations::{GenesisSelection, HookTrustOperation, execute};
use crate::hook_trust_options::{HookTrustOptions, MAX_FILE_BYTES, ParsedHookTrust, decode};
use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use clap::Parser;
use cognivium_hook_ir::{
    HOOK_TRUST_STAGES, HookTrustSnapshotV2, MAX_TRUST_ROOTS, TrustHead, TrustLineage,
    TrustTransitionDocument, hook_catalog_digest,
};
use cogniviumdb::model::HookTrustTransitionChange;
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::json;
use std::{fs, os::unix::fs::PermissionsExt, path::Path};

fn private(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

fn document(public_key: &[u8]) -> String {
    json!({
        "format":"cognivium.hook-trust.v1",
        "roots":[{"tenant":"tenant-a","key_id":"key-1","public_key_base64":STANDARD_NO_PAD.encode(public_key)}]
    }).to_string()
}

fn v2_document(previous_key: &[u8], next_key: &[u8]) -> serde_json::Value {
    json!({
        "format":"cognivium.hook-trust.v2",
        "roots":[
            {"tenant":"tenant-a","key_id":"old-key","public_key_base64":STANDARD_NO_PAD.encode(previous_key)},
            {"tenant":"tenant-a","key_id":"new-key","public_key_base64":STANDARD_NO_PAD.encode(next_key)}
        ],
        "lineages":[{
            "tenant":"tenant-a",
            "genesis_key_id":"old-key",
            "accepted_heads":[
                {"generation":0,"active_key_id":"old-key"},
                {"generation":1,"transition_digest_base64":STANDARD_NO_PAD.encode([9; 32]),"active_key_id":"new-key"}
            ]
        }]
    })
}

#[test]
fn private_file_roots_reach_every_database_config_and_verify_signatures() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("hook-trust.json");
    let key = Ed25519KeyPair::from_seed_unchecked(&[83; 32]).unwrap();
    private(&path, document(key.public_key().as_ref()).as_bytes());
    let cli = crate::Cli::try_parse_from([
        "cogniviumd",
        "verify",
        "--data-dir",
        "unused",
        "--hook-trust-file",
        path.to_str().unwrap(),
    ])
    .unwrap();
    let crate::Command::Verify { data_dir, storage } = cli.command else {
        panic!("wrong command")
    };
    let config = crate::database_config(data_dir, &storage).unwrap();
    let bytes = br#"{"format":"cognivium-hook-ir.v1","tenant":"tenant-a","key_id":"key-1","generation":1,"stage":"resource_write","expires_at_unix_ms":1000,"failure":"reject","clauses":[],"action":{"kind":"reject"}}"#;
    let mut signed = b"cognivium-hook-ir-v1\0".to_vec();
    signed.extend_from_slice(bytes);
    let signature = key.sign(&signed);
    config
        .hook_trust_roots
        .verify_rule(
            bytes,
            signature.as_ref(),
            "tenant-a",
            "key-1",
            cognivium_hook_ir::Stage::ResourceWrite,
            1,
        )
        .unwrap();
    let without =
        crate::Cli::try_parse_from(["cogniviumd", "verify", "--data-dir", "unused"]).unwrap();
    let crate::Command::Verify { data_dir, storage } = without.command else {
        panic!("wrong command")
    };
    let config = crate::database_config(data_dir, &storage).unwrap();
    assert!(
        config
            .hook_trust_roots
            .verify_rule(
                bytes,
                signature.as_ref(),
                "tenant-a",
                "key-1",
                cognivium_hook_ir::Stage::ResourceWrite,
                1,
            )
            .is_err()
    );
}

#[test]
fn invalid_private_root_sources_fail_closed_without_echoing_contents() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("hook-trust.json");
    let key = Ed25519KeyPair::from_seed_unchecked(&[83; 32]).unwrap();
    let good = document(key.public_key().as_ref());
    for invalid_text in [
        r#"{"format":"wrong","roots":[]}"#.to_owned(),
        r#"{"format":"cognivium.hook-trust.v1","roots":[],"secret":"sensitive-marker"}"#.to_owned(),
        good.replace("key-1", "key-1\u{0000}"),
        good.replace(&STANDARD_NO_PAD.encode(key.public_key().as_ref()), "sensitive-marker"),
        good.replace("tenant-a", "tenant a"),
        good.replace(
            &STANDARD_NO_PAD.encode(key.public_key().as_ref()),
            &STANDARD_NO_PAD.encode([0_u8; 32]),
        ),
        json!({"format":"cognivium.hook-trust.v1","roots":vec![json!({
            "tenant":"tenant-a","key_id":"key-1","public_key_base64":STANDARD_NO_PAD.encode(key.public_key().as_ref())
        }); MAX_TRUST_ROOTS + 1]}).to_string(),
        json!({"format":"cognivium.hook-trust.v1","roots":[
            {"tenant":"tenant-a","key_id":"key-1","public_key_base64":STANDARD_NO_PAD.encode(key.public_key().as_ref())},
            {"tenant":"tenant-a","key_id":"key-1","public_key_base64":STANDARD_NO_PAD.encode(key.public_key().as_ref())}
        ]}).to_string(),
    ] {
        assert_eq!(decode(&invalid_text).unwrap_err().code, "HOOK_TRUST_FILE");
        assert!(!format!("{:?}", decode(&invalid_text)).contains("sensitive-marker"));
    }
    private(&path, good.as_bytes());
    let options = HookTrustOptions {
        hook_trust_file: Some(path.clone()),
    };
    options.load().unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(options.load().unwrap_err().code, "HOOK_TRUST_FILE");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    let link = root.path().join("hook-link.json");
    std::os::unix::fs::symlink(&path, &link).unwrap();
    assert_eq!(
        HookTrustOptions {
            hook_trust_file: Some(link)
        }
        .load()
        .unwrap_err()
        .code,
        "HOOK_TRUST_FILE"
    );
    assert_eq!(
        HookTrustOptions {
            hook_trust_file: Some(PathBuf::from("relative"))
        }
        .load()
        .unwrap_err()
        .code,
        "HOOK_TRUST_FILE"
    );
    private(&path, &vec![b'x'; MAX_FILE_BYTES as usize + 1]);
    assert_eq!(options.load().unwrap_err().code, "HOOK_TRUST_FILE");
    fs::remove_file(&path).unwrap();
    assert_eq!(options.load().unwrap_err().code, "HOOK_TRUST_FILE");
}

#[test]
fn strict_v2_snapshot_reaches_the_rotation_aware_runtime_config() {
    let previous = Ed25519KeyPair::from_seed_unchecked(&[71; 32]).unwrap();
    let next = Ed25519KeyPair::from_seed_unchecked(&[72; 32]).unwrap();
    let text = v2_document(previous.public_key().as_ref(), next.public_key().as_ref()).to_string();
    let parsed = decode(&text).unwrap();
    let ParsedHookTrust::V2(snapshot) = &parsed else {
        panic!("v2 document decoded as legacy roots")
    };
    assert_eq!(snapshot.lineage_count(), 1);
    let lineage = snapshot.lineage("tenant-a").unwrap();
    assert_eq!(lineage.genesis_key_id(), "old-key");
    assert_eq!(lineage.accepted_heads().len(), 2);
    assert_eq!(lineage.accepted_heads()[1].generation(), 1);
    assert_eq!(lineage.accepted_heads()[1].active_key_id(), "new-key");
    let mut direct_config = cogniviumdb::engine::DatabaseConfig::new("unused");
    parsed.apply_to(&mut direct_config);
    assert!(direct_config.hook_trust_roots.is_empty());
    assert_eq!(direct_config.hook_trust_snapshot, Some(snapshot.clone()));

    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("hook-trust-v2.json");
    private(&path, text.as_bytes());
    let cli = crate::Cli::try_parse_from([
        "cogniviumd",
        "verify",
        "--data-dir",
        "unused",
        "--hook-trust-file",
        path.to_str().unwrap(),
    ])
    .unwrap();
    let crate::Command::Verify { data_dir, storage } = cli.command else {
        panic!("wrong command")
    };
    let config = crate::database_config(data_dir, &storage).unwrap();
    assert!(config.hook_trust_roots.is_empty());
    assert_eq!(config.hook_trust_snapshot, Some(snapshot.clone()));
}

#[test]
fn v2_rejects_lineage_root_digest_and_schema_ambiguity() {
    let previous = Ed25519KeyPair::from_seed_unchecked(&[73; 32]).unwrap();
    let next = Ed25519KeyPair::from_seed_unchecked(&[74; 32]).unwrap();
    let previous_public = previous.public_key().as_ref();
    let next_public = next.public_key().as_ref();
    let valid = v2_document(previous_public, next_public);
    let roots = valid["roots"].clone();
    let lineage = valid["lineages"][0].clone();
    let genesis = lineage["accepted_heads"][0].clone();
    let planned = lineage["accepted_heads"][1].clone();
    let alias_roots = json!([
        {"tenant":"tenant-a","key_id":"old-key","public_key_base64":STANDARD_NO_PAD.encode(previous_public)},
        {"tenant":"tenant-a","key_id":"new-key","public_key_base64":STANDARD_NO_PAD.encode(previous_public)}
    ]);
    let invalid_documents = [
        json!({"format":"cognivium.hook-trust.v1","roots":roots,"lineages":[lineage.clone()]}),
        json!({"format":"cognivium.hook-trust.v2","roots":roots,"lineages":[lineage.clone()],"unexpected":true}),
        json!({"format":"cognivium.hook-trust.v2","roots":roots,"lineages":[]}),
        json!({"format":"cognivium.hook-trust.v2","roots":roots,"lineages":[lineage.clone(),lineage.clone()]}),
        json!({"format":"cognivium.hook-trust.v2","roots":roots,"lineages":[{"tenant":"tenant-b","genesis_key_id":"old-key","accepted_heads":[genesis.clone()]}]}),
        json!({"format":"cognivium.hook-trust.v2","roots":roots,"lineages":[{"tenant":"tenant-a","genesis_key_id":"old-key","accepted_heads":[{"generation":0,"transition_digest_base64":STANDARD_NO_PAD.encode([1;32]),"active_key_id":"old-key"}]}]}),
        json!({"format":"cognivium.hook-trust.v2","roots":roots,"lineages":[{"tenant":"tenant-a","genesis_key_id":"old-key","accepted_heads":[{"generation":1,"active_key_id":"new-key"}]}]}),
        json!({"format":"cognivium.hook-trust.v2","roots":roots,"lineages":[{"tenant":"tenant-a","genesis_key_id":"old-key","accepted_heads":[genesis.clone(),{"generation":1,"transition_digest_base64":STANDARD_NO_PAD.encode([0;32]),"active_key_id":"new-key"}]}]}),
        json!({"format":"cognivium.hook-trust.v2","roots":roots,"lineages":[{"tenant":"tenant-a","genesis_key_id":"old-key","accepted_heads":[genesis.clone(),planned.clone(),{"generation":2,"transition_digest_base64":STANDARD_NO_PAD.encode([8;32]),"active_key_id":"old-key"}]}]}),
        json!({"format":"cognivium.hook-trust.v2","roots":alias_roots,"lineages":[lineage]}),
    ];
    for document in invalid_documents {
        let result = decode(&document.to_string());
        assert_eq!(result.unwrap_err().code, "HOOK_TRUST_FILE");
    }
}

#[test]
fn offline_migrate_prepare_and_harden_publish_only_verified_snapshots() {
    let root = tempfile::tempdir().unwrap();
    let current_path = root.path().join("hook-trust.json");
    let candidate_path = root.path().join("candidate.json");
    let transition_path = root.path().join("transition.json");
    let old = Ed25519KeyPair::from_seed_unchecked(&[121; 32]).unwrap();
    let next = Ed25519KeyPair::from_seed_unchecked(&[122; 32]).unwrap();
    let legacy = document(old.public_key().as_ref());
    private(&current_path, legacy.as_bytes());
    let options = HookTrustOptions {
        hook_trust_file: Some(current_path.clone()),
    };

    let migration = execute(
        &options,
        HookTrustOperation::Migrate {
            genesis: vec!["tenant-a=key-1".parse::<GenesisSelection>().unwrap()],
        },
        |candidate| {
            let snapshot = candidate.snapshot().unwrap();
            assert_eq!(
                snapshot.lineage("tenant-a").unwrap().accepted_heads().len(),
                1
            );
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(&migration).unwrap()["operation"],
        "migrate"
    );
    let migrated = decode(std::str::from_utf8(&fs::read(&current_path).unwrap()).unwrap()).unwrap();
    let roots = migrated.snapshot().unwrap().roots().clone();

    let roots = cognivium_hook_ir::TrustedKeys::from_operator_roots(
        roots
            .operator_roots()
            .map(
                |(tenant, key_id, public_key)| cognivium_hook_ir::TrustedKey {
                    tenant: tenant.to_owned(),
                    key_id: key_id.to_owned(),
                    public_key: *public_key,
                },
            )
            .chain([cognivium_hook_ir::TrustedKey {
                tenant: "tenant-a".into(),
                key_id: "key-2".into(),
                public_key: next.public_key().as_ref().try_into().unwrap(),
            }]),
    )
    .unwrap();
    let catalog_digest = hook_catalog_digest("tenant-a", HOOK_TRUST_STAGES.map(|_| None)).unwrap();
    let document = TrustTransitionDocument {
        format: "cognivium.hook-trust-transition.v1".into(),
        tenant: "tenant-a".into(),
        generation: 1,
        expected_previous_generation: 0,
        expected_previous_digest: None,
        previous_key_id: "key-1".into(),
        next_key_id: "key-2".into(),
        next_public_key_digest: roots.public_key_digest("tenant-a", "key-2").unwrap(),
        catalog_digest,
    };
    let exact = serde_json::to_string(&document).unwrap();
    let mut signed = b"cognivium-hook-trust-transition-v1\0".to_vec();
    signed.extend_from_slice(exact.as_bytes());
    let previous_signature = old.sign(&signed);
    let next_signature = next.sign(&signed);
    let next_head = roots
        .verify_trust_transition(
            exact.as_bytes(),
            previous_signature.as_ref(),
            next_signature.as_ref(),
            "tenant-a",
            &TrustHead::genesis("key-1"),
            catalog_digest,
        )
        .unwrap()
        .next_head();
    let candidate = HookTrustSnapshotV2::new(
        roots.clone(),
        [TrustLineage::new(
            "tenant-a",
            "key-1",
            vec![TrustHead::genesis("key-1"), next_head],
            &roots,
        )
        .unwrap()],
    )
    .unwrap();
    private(
        &candidate_path,
        &crate::hook_trust_options::encode_v2(&candidate).unwrap(),
    );
    private(
        &transition_path,
        &serde_json::to_vec(&HookTrustTransitionChange {
            document: exact,
            previous_signature_base64: STANDARD_NO_PAD.encode(previous_signature.as_ref()),
            next_signature_base64: STANDARD_NO_PAD.encode(next_signature.as_ref()),
        })
        .unwrap(),
    );
    let prepared = execute(
        &options,
        HookTrustOperation::Prepare {
            candidate_file: candidate_path,
            transition_file: transition_path,
        },
        |candidate| {
            assert_eq!(
                candidate
                    .snapshot()
                    .unwrap()
                    .lineage("tenant-a")
                    .unwrap()
                    .accepted_heads()
                    .len(),
                2
            );
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(&prepared).unwrap()["operation"],
        "prepare"
    );

    let hardened = execute(
        &options,
        HookTrustOperation::Harden {
            tenant: "tenant-a".into(),
        },
        |candidate| {
            let heads = candidate
                .snapshot()
                .unwrap()
                .lineage("tenant-a")
                .unwrap()
                .accepted_heads();
            assert_eq!(heads.len(), 1);
            assert_eq!(heads[0].active_key_id(), "key-2");
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(&hardened).unwrap()["operation"],
        "harden"
    );
    let installed = decode(std::str::from_utf8(&fs::read(current_path).unwrap()).unwrap()).unwrap();
    assert_eq!(
        installed
            .snapshot()
            .unwrap()
            .lineage("tenant-a")
            .unwrap()
            .accepted_heads()[0]
            .active_key_id(),
        "key-2"
    );
}
