use super::*;

#[test]
fn canonical_body_matches_independent_bytewise_bit_oracle() {
    // Frozen algorithm-1/version-1 constants, independent of production helpers.
    let salts = [
        0xf699e99d976f8c49u64,
        0xbf44a678cc58c9ed,
        0x4bc7e7c5d1f06681,
        0xf027bc1168548c3f,
        0x83adba4a8c0cb51f,
        0x0d8e689c295ca7bb,
        0x1dca111d4f8b39c1,
        0x95540d8153c580bb,
    ];
    let keys = (0..512)
        .map(|n| format!("oracle:完整:{n}"))
        .collect::<Vec<_>>();
    let bytes = BlockedBloom12
        .build(&mut keys.iter().map(|s| s.as_bytes()), 512, 4096)
        .unwrap();
    let mut expected = vec![0u8; 12 * 64]; // ceil(512 keys * 12 bits / 512).
    for key in keys {
        let input = [
            b"cognivium-membership-full-key-v1\0".as_slice(),
            key.as_bytes(),
        ]
        .concat();
        let digest = blake3::hash(&input);
        assert_eq!(
            Fingerprint::for_key(key.as_bytes()).to_le_bytes(),
            digest.as_bytes()[..16]
        );
        let low = u64::from_le_bytes(digest.as_bytes()[..8].try_into().unwrap());
        let high = u64::from_le_bytes(digest.as_bytes()[8..16].try_into().unwrap());
        let block = ((u128::from(low) * 12) / (1u128 << 64)) as usize;
        for (lane, salt) in salts.iter().enumerate() {
            let bit =
                ((u128::from(high) * u128::from(*salt)) % (1u128 << 64) / (1u128 << 58)) as usize;
            expected[block * 64 + lane * 8 + bit / 8] |= 1 << (bit % 8);
        }
    }
    assert_eq!(&bytes[HEADER_BYTES..], expected);
}

#[test]
fn present_keys_determinism_and_absent_distribution_use_set_oracle() {
    for count in [0usize, 1, 7, 41, 1000, 10_000] {
        let keys = (0..count)
            .map(|n| format!("tenant-{}:键:{n:08}", n % 11))
            .collect::<Vec<_>>();
        let build = || {
            BlockedBloom12
                .build(
                    &mut keys.iter().map(|key| key.as_bytes()),
                    count,
                    MAX_ENCODED_BYTES,
                )
                .unwrap()
        };
        let bytes = build();
        assert_eq!(bytes, build());
        assert_eq!(bytes.len(), BlockedBloom12.encoded_len(count).unwrap());
        let registry = FilterRegistry::with_builtins();
        let filter = registry.view(&bytes).unwrap().unwrap();
        for key in &keys {
            assert!(
                filter
                    .may_contain(Fingerprint::for_key(key.as_bytes()))
                    .unwrap()
            );
        }
        let false_positives = (0..50_000)
            .filter(|n| {
                filter
                    .may_contain(Fingerprint::for_key(format!("absent:{n}").as_bytes()))
                    .unwrap()
            })
            .count();
        // Independent absent namespace; this is a distribution regression bound,
        // not a claim about adversarial strings or a universal FPR guarantee.
        assert!(
            false_positives < 1000,
            "keys={count}, FP={false_positives}/50000"
        );
        if count == 0 {
            assert_eq!(false_positives, 0);
        }
    }
}

#[test]
fn duplicates_long_binary_and_zero_fingerprints_never_panic_or_lose_keys() {
    let keys = [
        Vec::new(),
        vec![0; 4096],
        vec![255; 4096],
        b"same".to_vec(),
        b"same".to_vec(),
    ];
    let bytes = BlockedBloom12
        .build(&mut keys.iter().map(Vec::as_slice), keys.len(), 1024)
        .unwrap();
    for key in &keys {
        assert!(
            BlockedBloom12
                .contains(&bytes, Fingerprint::for_key(key))
                .unwrap()
        );
    }
    for key in [
        Fingerprint { low: 0, high: 0 },
        Fingerprint {
            low: u64::MAX,
            high: u64::MAX,
        },
    ] {
        BlockedBloom12.contains(&bytes, key).unwrap();
    }
    assert!(BlockedBloom12.encoded_len(usize::MAX).is_err());
    assert!(
        BlockedBloom12
            .build(&mut std::iter::empty(), 0, 95)
            .is_err()
    );
    assert!(
        BlockedBloom12
            .build(&mut [b"a".as_slice()].into_iter(), 0, 1024)
            .is_err()
    );
    assert!(
        BlockedBloom12
            .build(&mut std::iter::empty(), 1, 1024)
            .is_err()
    );
}

#[test]
fn envelopes_and_known_algorithms_fail_closed_but_unknown_is_not_absence() {
    let bytes = BlockedBloom12
        .build(&mut [b"present".as_slice()].into_iter(), 1, 1024)
        .unwrap();
    let registry = FilterRegistry::with_builtins();
    for end in 0..bytes.len() {
        assert!(registry.view(&bytes[..end]).is_err());
    }
    for offset in [0, 14, 24, 28] {
        let mut bad = bytes.clone();
        bad[offset] ^= 1;
        assert!(registry.view(&bad).is_err());
    }
    for offset in [8, 10, 12] {
        let mut unknown = bytes.clone();
        unknown[offset..offset + 2].copy_from_slice(&42u16.to_le_bytes());
        assert!(registry.view(&unknown).unwrap().is_none());
    }
    let mut impossible = bytes.clone();
    impossible[16..24].copy_from_slice(&u64::MAX.to_le_bytes());
    assert!(registry.view(&impossible).is_err());
}

#[derive(Debug)]
struct AlwaysMaybe {
    id: u16,
    calls: Arc<std::sync::atomic::AtomicUsize>,
}
impl FilterAlgorithm for AlwaysMaybe {
    fn id(&self) -> u16 {
        self.id
    }
    fn version(&self) -> u16 {
        7
    }
    fn encoded_len(&self, _: usize) -> Result<usize> {
        Ok(HEADER_BYTES)
    }
    fn build(
        &self,
        keys: &mut dyn Iterator<Item = &[u8]>,
        count: usize,
        maximum: usize,
    ) -> Result<Vec<u8>> {
        assert_eq!(keys.count(), count);
        Envelope {
            algorithm_id: self.id,
            algorithm_version: 7,
            hash_id: HASH_BLAKE3_128,
            key_count: count as u64,
            body_bytes: 0,
        }
        .allocate(maximum)
    }
    fn validate(&self, bytes: &[u8]) -> Result<()> {
        Envelope::parse(bytes).map(|_| ())
    }
    fn contains(&self, _: &[u8], _: Fingerprint) -> Result<bool> {
        self.calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(true)
    }
}

#[test]
fn custom_registry_really_dispatches_and_rejects_duplicate_or_zero_ids() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let algorithm = Arc::new(AlwaysMaybe {
        id: 42,
        calls: calls.clone(),
    });
    let mut registry = FilterRegistry::with_builtins();
    registry.register(algorithm.clone()).unwrap();
    assert!(registry.register(algorithm.clone()).is_err());
    assert!(
        registry
            .register(Arc::new(AlwaysMaybe {
                id: 0,
                calls: calls.clone()
            }))
            .is_err()
    );
    let bytes = algorithm
        .build(&mut [b"a".as_slice()].into_iter(), 1, 32)
        .unwrap();
    assert!(
        registry
            .view(&bytes)
            .unwrap()
            .unwrap()
            .may_contain(Fingerprint::for_key(b"a"))
            .unwrap()
    );
    assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 1);
}
