//! Provider-neutral KMS boundary. This does not contain or select credentials;
//! an authenticated deployment adapter supplies them outside the data format.
use std::fmt;

use zeroize::Zeroizing;

use super::{
    CryptoError, Header, KMS_CONTEXT_BYTES, MAX_WRAPPED_KEY_BYTES, ObjectIdentity, Opener, Sealer,
    valid_key_id,
};

/// Sanitized external provider outcomes. Adapters must keep service messages,
/// plaintext keys, ciphertext blobs, and credentials out of logs and errors.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyProviderError {
    Unavailable,
    AccessDenied,
    InvalidResponse,
}

impl fmt::Display for KeyProviderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "key provider: {self:?}")
    }
}

impl std::error::Error for KeyProviderError {}

/// A fresh 256-bit data key and its opaque external-KMS wrapping. This value
/// has no Clone or derived Debug, and its plaintext bytes are zeroized on drop.
pub struct GeneratedDataKey {
    key_id: String,
    wrapped_key: Vec<u8>,
    plaintext: Zeroizing<[u8; 32]>,
}

impl fmt::Debug for GeneratedDataKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GeneratedDataKey").finish_non_exhaustive()
    }
}

impl GeneratedDataKey {
    /// The provider must return the canonical key ID actually used, not an
    /// unverified alias copied from the request.
    pub fn new(
        key_id: String,
        wrapped_key: Vec<u8>,
        plaintext: Zeroizing<[u8; 32]>,
    ) -> Result<Self, KeyProviderError> {
        if !valid_key_id(key_id.as_bytes())
            || wrapped_key.is_empty()
            || wrapped_key.len() > MAX_WRAPPED_KEY_BYTES
        {
            return Err(KeyProviderError::InvalidResponse);
        }
        Ok(Self {
            key_id,
            wrapped_key,
            plaintext,
        })
    }
}

/// External authenticated KMS/HSM adapter. The exact 65 context bytes must be
/// bound on both GenerateDataKey and Decrypt; the adapter may encode them as a
/// single stable base64/hex encryption-context field for its transport.
pub trait KeyProvider: Send + Sync {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<GeneratedDataKey, KeyProviderError>;

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        wrapped_key: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<Zeroizing<[u8; 32]>, KeyProviderError>;
}

/// Key errors never embed untrusted provider text or key material.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyError {
    InvalidExpectedIdentity,
    InvalidExpectedKeyId,
    KeyIdMismatch,
    Provider(KeyProviderError),
    Crypto(CryptoError),
}

impl fmt::Display for KeyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "encrypted object key: {self:?}")
    }
}

impl std::error::Error for KeyError {}

fn validate_expectation(identity: ObjectIdentity, key_id: &str) -> Result<(), KeyError> {
    if !identity.valid() {
        return Err(KeyError::InvalidExpectedIdentity);
    }
    if !valid_key_id(key_id.as_bytes()) {
        return Err(KeyError::InvalidExpectedKeyId);
    }
    Ok(())
}

/// Request a fresh object DEK. WAL must never call this again for the same
/// segment/object ID after an interrupted or recovered append.
pub fn new_sealer_for(
    provider: &dyn KeyProvider,
    expected_key_id: &str,
    identity: ObjectIdentity,
) -> Result<Sealer, KeyError> {
    validate_expectation(identity, expected_key_id)?;
    let generated = provider
        .generate_data_key(expected_key_id, &identity.kms_context())
        .map_err(KeyError::Provider)?;
    if generated.key_id != expected_key_id {
        return Err(KeyError::KeyIdMismatch);
    }
    Sealer::new(
        identity,
        &generated.key_id,
        &generated.wrapped_key,
        generated.plaintext,
    )
    .map_err(KeyError::Crypto)
}

/// Mint a fresh immutable object writer and a readback capability for the same
/// new DEK. Seekable encoders authenticate previously sealed staging frames;
/// snapshot-style Control and Backup replacements authenticate each fresh
/// staging instance; Scratch and append-only replication owners authenticate
/// bounded readback without another KMS request. This does not reconstruct a
/// sealer from disk and must never be used for WAL recovery.
pub fn new_immutable_staging_pair_for(
    provider: &dyn KeyProvider,
    expected_key_id: &str,
    identity: ObjectIdentity,
) -> Result<(Sealer, Opener), KeyError> {
    validate_expectation(identity, expected_key_id)?;
    if !matches!(
        identity.kind,
        super::ObjectKind::Storage
            | super::ObjectKind::Delta
            | super::ObjectKind::Index
            | super::ObjectKind::Backup
            | super::ObjectKind::RecoveryPack
            | super::ObjectKind::Scratch
            | super::ObjectKind::Control
            | super::ObjectKind::Replication
    ) {
        return Err(KeyError::InvalidExpectedIdentity);
    }
    let generated = provider
        .generate_data_key(expected_key_id, &identity.kms_context())
        .map_err(KeyError::Provider)?;
    if generated.key_id != expected_key_id {
        return Err(KeyError::KeyIdMismatch);
    }
    let staging_key = Zeroizing::new(*generated.plaintext);
    let sealer = Sealer::new(
        identity,
        &generated.key_id,
        &generated.wrapped_key,
        staging_key,
    )
    .map_err(KeyError::Crypto)?;
    let header =
        Header::decode_for(sealer.header().encoded(), identity).map_err(KeyError::Crypto)?;
    let opener = Opener::new(header, generated.plaintext).map_err(KeyError::Crypto)?;
    Ok((sealer, opener))
}

/// Check an independently expected identity and key ID before KMS decrypts
/// anything. The caller must obtain both expectations outside the object.
pub fn new_opener_for(
    provider: &dyn KeyProvider,
    expected_key_id: &str,
    expected_identity: ObjectIdentity,
    untrusted_header: &[u8],
) -> Result<Opener, KeyError> {
    validate_expectation(expected_identity, expected_key_id)?;
    let header =
        Header::decode_for(untrusted_header, expected_identity).map_err(KeyError::Crypto)?;
    if header.key_id() != expected_key_id {
        return Err(KeyError::KeyIdMismatch);
    }
    let plaintext = provider
        .decrypt_data_key(
            expected_key_id,
            header.wrapped_key(),
            &expected_identity.kms_context(),
        )
        .map_err(KeyError::Provider)?;
    Opener::new(header, plaintext).map_err(KeyError::Crypto)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::ObjectKind;

    const KEY_ID: &str = "arn:aws:kms:local:key/k1";

    fn identity() -> ObjectIdentity {
        ObjectIdentity {
            database_id: [1; 16],
            security_domain: [2; 16],
            object_id: [3; 16],
            generation: 7,
            kind: ObjectKind::Wal,
        }
    }

    struct StubProvider {
        returned_key_id: &'static str,
        generate_calls: AtomicUsize,
        decrypt_calls: AtomicUsize,
    }

    impl StubProvider {
        fn new(returned_key_id: &'static str) -> Self {
            Self {
                returned_key_id,
                generate_calls: AtomicUsize::new(0),
                decrypt_calls: AtomicUsize::new(0),
            }
        }
    }

    impl KeyProvider for StubProvider {
        fn generate_data_key(
            &self,
            expected_key_id: &str,
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> Result<GeneratedDataKey, KeyProviderError> {
            self.generate_calls.fetch_add(1, Ordering::Relaxed);
            assert_eq!(expected_key_id, KEY_ID);
            assert_eq!(context, &identity().kms_context());
            GeneratedDataKey::new(
                self.returned_key_id.into(),
                b"opaque-wrapped-key".to_vec(),
                Zeroizing::new([19; 32]),
            )
        }

        fn decrypt_data_key(
            &self,
            expected_key_id: &str,
            wrapped_key: &[u8],
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> Result<Zeroizing<[u8; 32]>, KeyProviderError> {
            self.decrypt_calls.fetch_add(1, Ordering::Relaxed);
            assert_eq!(expected_key_id, KEY_ID);
            assert_eq!(context, &identity().kms_context());
            if wrapped_key != b"opaque-wrapped-key" {
                return Err(KeyProviderError::AccessDenied);
            }
            Ok(Zeroizing::new([19; 32]))
        }
    }

    #[test]
    fn provider_context_roundtrip_and_pre_kms_rejections() {
        let provider = StubProvider::new(KEY_ID);
        let mut sealer = new_sealer_for(&provider, KEY_ID, identity()).unwrap();
        let header = sealer.header().encoded().to_vec();
        let frame = sealer.seal_next(b"durable").unwrap();
        let opener = new_opener_for(&provider, KEY_ID, identity(), &header).unwrap();
        assert_eq!(opener.open_frame(0, &frame).unwrap(), b"durable");
        assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 1);
        assert_eq!(provider.decrypt_calls.load(Ordering::Relaxed), 1);

        let mut wrong_database = identity();
        wrong_database.database_id = [9; 16];
        assert_eq!(
            new_opener_for(&provider, KEY_ID, wrong_database, &header).unwrap_err(),
            KeyError::Crypto(CryptoError::ObjectMismatch)
        );
        assert_eq!(
            new_opener_for(&provider, "arn:aws:kms:local:key/k2", identity(), &header).unwrap_err(),
            KeyError::KeyIdMismatch
        );
        assert_eq!(provider.decrypt_calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn wrong_provider_key_and_invalid_responses_fail_closed() {
        let provider = StubProvider::new("arn:aws:kms:local:key/other");
        assert_eq!(
            new_sealer_for(&provider, KEY_ID, identity()).unwrap_err(),
            KeyError::KeyIdMismatch
        );
        assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 1);
        assert_eq!(provider.decrypt_calls.load(Ordering::Relaxed), 0);
        assert_eq!(
            GeneratedDataKey::new("".into(), vec![1], Zeroizing::new([7; 32])).unwrap_err(),
            KeyProviderError::InvalidResponse
        );
        assert_eq!(
            GeneratedDataKey::new(KEY_ID.into(), vec![], Zeroizing::new([7; 32])).unwrap_err(),
            KeyProviderError::InvalidResponse
        );
        assert!(
            GeneratedDataKey::new(
                KEY_ID.into(),
                vec![7; MAX_WRAPPED_KEY_BYTES],
                Zeroizing::new([7; 32]),
            )
            .is_ok()
        );
        assert_eq!(
            GeneratedDataKey::new(
                KEY_ID.into(),
                vec![7; MAX_WRAPPED_KEY_BYTES + 1],
                Zeroizing::new([7; 32]),
            )
            .unwrap_err(),
            KeyProviderError::InvalidResponse
        );
        assert_eq!(
            new_sealer_for(
                &provider,
                KEY_ID,
                ObjectIdentity {
                    database_id: [0; 16],
                    ..identity()
                }
            )
            .unwrap_err(),
            KeyError::InvalidExpectedIdentity
        );
        assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn immutable_staging_pair_accepts_only_immutable_owners_and_reads_without_kms_decrypt() {
        struct StorageProvider {
            calls: AtomicUsize,
            returned_key: &'static str,
            expected_identity: ObjectIdentity,
        }

        impl KeyProvider for StorageProvider {
            fn generate_data_key(
                &self,
                expected_key_id: &str,
                context: &[u8; KMS_CONTEXT_BYTES],
            ) -> Result<GeneratedDataKey, KeyProviderError> {
                self.calls.fetch_add(1, Ordering::Relaxed);
                assert_eq!(expected_key_id, KEY_ID);
                assert_eq!(context, &self.expected_identity.kms_context());
                GeneratedDataKey::new(
                    self.returned_key.into(),
                    b"storage-wrapped".to_vec(),
                    Zeroizing::new([23; 32]),
                )
            }

            fn decrypt_data_key(
                &self,
                _: &str,
                _: &[u8],
                _: &[u8; KMS_CONTEXT_BYTES],
            ) -> Result<Zeroizing<[u8; 32]>, KeyProviderError> {
                panic!("staging readback must use the one generated DEK");
            }
        }

        fn storage_identity() -> ObjectIdentity {
            ObjectIdentity {
                kind: ObjectKind::Storage,
                ..identity()
            }
        }

        let provider = StorageProvider {
            calls: AtomicUsize::new(0),
            returned_key: KEY_ID,
            expected_identity: storage_identity(),
        };
        assert_eq!(
            new_immutable_staging_pair_for(&provider, KEY_ID, identity()).unwrap_err(),
            KeyError::InvalidExpectedIdentity
        );
        assert_eq!(provider.calls.load(Ordering::Relaxed), 0);
        let (mut sealer, opener) =
            new_immutable_staging_pair_for(&provider, KEY_ID, storage_identity()).unwrap();
        let frame = sealer.seal_next(b"staging-readback").unwrap();
        assert_eq!(opener.open_frame(0, &frame).unwrap(), b"staging-readback");
        assert_eq!(provider.calls.load(Ordering::Relaxed), 1);

        let recovery_identity = ObjectIdentity {
            kind: ObjectKind::RecoveryPack,
            ..identity()
        };
        let recovery_provider = StorageProvider {
            calls: AtomicUsize::new(0),
            returned_key: KEY_ID,
            expected_identity: recovery_identity,
        };
        let (mut sealer, opener) =
            new_immutable_staging_pair_for(&recovery_provider, KEY_ID, recovery_identity).unwrap();
        let frame = sealer.seal_next(b"recovery-pack-readback").unwrap();
        assert_eq!(
            opener.open_frame(0, &frame).unwrap(),
            b"recovery-pack-readback"
        );
        assert_eq!(recovery_provider.calls.load(Ordering::Relaxed), 1);

        let index_identity = ObjectIdentity {
            kind: ObjectKind::Index,
            ..identity()
        };
        let index_provider = StorageProvider {
            calls: AtomicUsize::new(0),
            returned_key: KEY_ID,
            expected_identity: index_identity,
        };
        let (mut sealer, opener) =
            new_immutable_staging_pair_for(&index_provider, KEY_ID, index_identity).unwrap();
        let frame = sealer.seal_next(b"index-readback").unwrap();
        assert_eq!(opener.open_frame(0, &frame).unwrap(), b"index-readback");
        assert_eq!(index_provider.calls.load(Ordering::Relaxed), 1);

        let replication_identity = ObjectIdentity {
            kind: ObjectKind::Replication,
            ..identity()
        };
        let replication_provider = StorageProvider {
            calls: AtomicUsize::new(0),
            returned_key: KEY_ID,
            expected_identity: replication_identity,
        };
        let (mut sealer, opener) =
            new_immutable_staging_pair_for(&replication_provider, KEY_ID, replication_identity)
                .unwrap();
        let frame = sealer.seal_next(b"replication-readback").unwrap();
        assert_eq!(
            opener.open_frame(0, &frame).unwrap(),
            b"replication-readback"
        );
        assert_eq!(replication_provider.calls.load(Ordering::Relaxed), 1);

        for (kind, plaintext) in [
            (ObjectKind::Control, b"control-snapshot".as_slice()),
            (ObjectKind::Backup, b"backup-anchor".as_slice()),
            (ObjectKind::Scratch, b"scratch-run".as_slice()),
        ] {
            let snapshot_identity = ObjectIdentity { kind, ..identity() };
            let snapshot_provider = StorageProvider {
                calls: AtomicUsize::new(0),
                returned_key: KEY_ID,
                expected_identity: snapshot_identity,
            };
            let (mut sealer, opener) =
                new_immutable_staging_pair_for(&snapshot_provider, KEY_ID, snapshot_identity)
                    .unwrap();
            let frame = sealer.seal_next(plaintext).unwrap();
            assert_eq!(opener.open_frame(0, &frame).unwrap(), plaintext);
            assert_eq!(snapshot_provider.calls.load(Ordering::Relaxed), 1);
        }

        let wrong = StorageProvider {
            calls: AtomicUsize::new(0),
            returned_key: "arn:aws:kms:local:key/other",
            expected_identity: storage_identity(),
        };
        assert_eq!(
            new_immutable_staging_pair_for(&wrong, KEY_ID, storage_identity()).unwrap_err(),
            KeyError::KeyIdMismatch
        );
        assert_eq!(wrong.calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn diagnostics_redact_generated_and_provider_keys() {
        let key = GeneratedDataKey::new(
            KEY_ID.into(),
            b"wrapped-secret-marker".to_vec(),
            Zeroizing::new([19; 32]),
        )
        .unwrap();
        let debug = format!("{key:?}");
        assert!(!debug.contains(KEY_ID));
        assert!(!debug.contains("wrapped-secret-marker"));
        assert!(
            !format!("{}", KeyError::Provider(KeyProviderError::AccessDenied)).contains(KEY_ID)
        );
    }
}
