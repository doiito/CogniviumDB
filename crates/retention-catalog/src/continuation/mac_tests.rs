use super::*;

#[test]
fn authentication_uses_domain_separated_big_endian_fixed_fields_and_redacts_key() {
    let signer = CursorSigner {
        epoch: [2; 16],
        key: [7; 32],
    };
    let mut position = RetentionCatalogContinuation {
        version: 1,
        catalog_epoch: [2; 16],
        revision: 0x0102030405060708,
        after_generation: 0x1112131415161718,
        state: None,
        authentication: [255; 32],
    };
    for (state, tag) in [
        (None, 0),
        (Some(RetentionLifecycleState::Building), 1),
        (Some(RetentionLifecycleState::Ready), 2),
        (Some(RetentionLifecycleState::Active), 3),
        (Some(RetentionLifecycleState::Retired), 4),
        (Some(RetentionLifecycleState::Reclaimed), 5),
        (Some(RetentionLifecycleState::Failed), 6),
    ] {
        position.state = state;
        let mut canonical = b"cognivium-retention-catalog-cursor-v1\0".to_vec();
        canonical.extend([0, 1]);
        canonical.extend([2; 16]);
        canonical.extend([1, 2, 3, 4, 5, 6, 7, 8]);
        canonical.extend([17, 18, 19, 20, 21, 22, 23, 24]);
        canonical.push(tag);
        assert_eq!(
            signer.authenticate(&position),
            blake3::keyed_hash(&[7; 32], &canonical)
        );
    }
    assert_eq!(std::mem::size_of::<CursorSigner>(), 48);
    assert_eq!(format!("{signer:?}"), "CursorSigner { secrets: redacted }");
}
