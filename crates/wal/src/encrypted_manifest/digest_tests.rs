use super::*;

fn short_manifest() -> EncryptedManifest {
    let root = SegmentIdentity {
        id: 1,
        generation: 1,
        object_id: [1; 16],
        key_id: "manifest-benchmark".into(),
        first_commit_seq: 1,
        header_digest: Digest32::blake3([0xab; 32]),
        witness_header_digest: Digest32::blake3([0x9e; 32]),
    };
    EncryptedManifest {
        format_version: 4,
        generation: 1,
        database_id: [1; 16],
        security_domain: [2; 16],
        sealed: Vec::new(),
        unresolved_commits: Vec::new(),
        settlement: None,
        current: root,
        durable_head: 0,
        retention_anchor: None,
        retention_generation: None,
    }
}

#[test]
fn v4_digest_wire_and_settlement_identity_are_stable() {
    let config = WalConfig::default();
    let model = short_manifest();
    let encode = |m: &EncryptedManifest| m.encode_plaintext(&config, [1; 16], [2; 16]).unwrap();
    let decode =
        |s: &str| EncryptedManifest::decode_plaintext(s.as_bytes(), &config, [1; 16], [2; 16]);
    let canonical = String::from_utf8(encode(&model)).unwrap();
    let hex = "ab".repeat(32);
    let wire = format!(r#"{{"algorithm":"blake3","value":"{hex}"}}"#);
    assert!(canonical.contains(&wire));
    let escaped = format!(
        r#"{{"value":"\u0061{}","algorithm":"blak\u00653"}}"#,
        &hex[1..]
    );
    assert_eq!(
        encode(&decode(&canonical.replace(&wire, &escaped)).unwrap()),
        canonical.as_bytes()
    );
    for invalid in [
        wire.replace("blake3", "sha256"),
        wire.replace(&hex, &hex.to_uppercase()),
        wire.replace(&hex, &hex[1..]),
        wire.replace(&hex, &"g0".repeat(32)),
        wire.replace("}", r#","other":1}"#),
        wire.replace("}", r#","value":"duplicate"}"#),
    ] {
        assert!(decode(&canonical.replace(&wire, &invalid)).is_err());
    }
    let future = canonical
        .replace(r#""format_version":4"#, r#""format_version":5"#)
        .replace("blake3", "future-hash");
    assert_eq!(decode(&future).unwrap_err().code, "INCOMPATIBLE_FORMAT");
    for previous in [None, Some([0x9e; 32])] {
        let checkpoint = SettlementCheckpoint {
            covered_range_count: 7,
            covered_head: 11,
            record_count: 9,
            replay_digest: model.current.header_digest,
            predecessor: previous.map(Digest32::blake3),
        };
        let mut expected = blake3::Hasher::new();
        expected.update(b"cognivium.encrypted.wal.settlement.v1\0");
        for n in [7u64, 11, 9] {
            expected.update(&n.to_le_bytes());
        }
        expected.update(hex.as_bytes());
        expected.update(&[u8::from(previous.is_some())]);
        if previous.is_some() {
            expected.update("9e".repeat(32).as_bytes());
        }
        assert!(
            checkpoint
                .identity_digest()
                .matches_blake3(*expected.finalize().as_bytes())
        );
    }
}

fn long_manifest() -> EncryptedManifest {
    let mut model = short_manifest();
    for id in 1..=258u64 {
        let digest = Digest32::blake3(*blake3::hash(&id.to_le_bytes()).as_bytes());
        model.sealed.push(SealedSegment {
            identity: model.current.clone(),
            last_commit_seq: id,
            bytes: 1024,
            frame_count: 2,
            previous_digest: model.sealed.last().map(|s| s.digest),
            digest,
        });
        model.current.id = id + 1;
        model.current.generation = id + 1;
        model.current.first_commit_seq = id + 1;
        model.current.object_id[..8].copy_from_slice(&(id + 1).to_le_bytes());
        model.durable_head = id;
        model.generation = id + 1;
    }
    model
}

#[test]
fn long_manifest_tight_and_default_budgets_match_canonical_bytes() {
    let model = long_manifest();
    let canonical = serde_json::to_vec(&model).unwrap();
    let config = WalConfig {
        max_manifest_bytes: canonical.len(),
        ..WalConfig::default()
    };
    let bytes = model.encode_plaintext(&config, [1; 16], [2; 16]).unwrap();
    assert_eq!(bytes, canonical);
    assert!(bytes.capacity() <= config.max_manifest_bytes);
    assert_eq!(
        model
            .encode_plaintext(&WalConfig::default(), [1; 16], [2; 16])
            .unwrap(),
        canonical
    );
}

#[test]
#[ignore = "local 258-segment manifest CPU comparison"]
fn measure_long_manifest_digest_work() {
    use std::{hint::black_box, time::Instant};
    let model = long_manifest();
    let config = WalConfig::default();
    let encoded = model.encode_plaintext(&config, [1; 16], [2; 16]).unwrap();
    assert_eq!(encoded.len(), 168_211);
    assert_eq!(
        blake3::hash(&encoded).to_hex().as_str(),
        "f776a306fc42f63975b881132377ea840d502eaa00a08d96b25a99a60eec3f64"
    );
    eprintln!(
        "manifest bytes={} hash={}",
        encoded.len(),
        blake3::hash(&encoded)
    );
    fn measure(name: &str, mut task: impl FnMut()) {
        let mut samples = [0u128; 7];
        for sample in &mut samples {
            let started = Instant::now();
            for _ in 0..8 {
                task();
            }
            *sample = started.elapsed().as_nanos() / 8;
        }
        samples.sort_unstable();
        eprintln!("{name} median_ns={}", samples[3]);
    }
    measure("validate", || {
        black_box(&model)
            .validate(&config, [1; 16], [2; 16])
            .unwrap()
    });
    measure("clone", || {
        black_box(black_box(&model).clone());
    });
    measure("read_digests", || {
        for s in black_box(&model.sealed) {
            for d in [
                Some(&s.identity.header_digest),
                Some(&s.identity.witness_header_digest),
                Some(&s.digest),
                s.previous_digest.as_ref(),
            ]
            .into_iter()
            .flatten()
            {
                black_box(d.blake3_bytes());
            }
        }
    });
    measure("encode", || {
        black_box(
            black_box(&model)
                .encode_plaintext(&config, [1; 16], [2; 16])
                .unwrap(),
        );
    });
    measure("prior_model_digest", || {
        let model = black_box(&model);
        model.validate(&config, [1; 16], [2; 16]).unwrap();
        let canonical = serde_json::to_vec(model).unwrap();
        assert!(canonical.len() <= config.max_manifest_bytes);
        black_box(blake3::hash(&canonical));
    });
    measure("decode", || {
        black_box(
            EncryptedManifest::decode_plaintext(black_box(&encoded), &config, [1; 16], [2; 16])
                .unwrap(),
        );
    });
}
