//! Authenticated parent binding for a future encrypted recovery-pack owner.
//! The descriptor is data until checked against an independently trusted root
//! and WAL retention epoch; no ciphertext header grants authority.

use cognivium_common::{Digest, Result};
use cognivium_envelope_crypto::{MAX_KEY_ID_BYTES, ObjectIdentity, ObjectKind};
use cognivium_envelope_immutable::{CHUNK_BYTES, ImmutableBinding, maximum_physical_bytes};
use serde::{Deserialize, Serialize};

use crate::{PackDescriptor, RecoveryPackConfig, files, format, reader};

pub const ENCRYPTED_PACK_DESCRIPTOR_VERSION: u16 = 2;
// One active key plus the database profile's bounded sixteen historical keys.
const MAX_ALLOWED_KEYS: usize = 17;

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EncryptedPackDescriptor {
    pub format_version: u16,
    pub file_name: String,
    pub logical: PackDescriptor,
    pub database_id: [u8; 16],
    pub security_domain: [u8; 16],
    pub object_id: [u8; 16],
    pub generation: u64,
    pub key_id: String,
    pub logical_bytes: u64,
    pub logical_digest: [u8; 32],
    pub physical_bytes: u64,
    pub physical_digest: [u8; 32],
    pub header_digest: [u8; 32],
    pub terminal_digest: [u8; 32],
    pub data_frames: u32,
}

/// The database identity and retention epoch come from deployment policy and
/// the authenticated WAL anchor, independently of this descriptor and file.
#[derive(Debug, Clone, Copy)]
pub struct EncryptedPackReadExpectation<'a> {
    pub database_id: [u8; 16],
    pub security_domain: [u8; 16],
    pub generation: u64,
    pub allowed_key_ids: &'a [&'a str],
}

#[derive(Debug, Clone, Copy)]
pub struct ValidatedEncryptedPack<'a> {
    pub file_name: &'a str,
    pub key_id: &'a str,
    pub identity: ObjectIdentity,
    pub binding: ImmutableBinding,
}

impl EncryptedPackDescriptor {
    /// Only call this after an authenticated parent supplied the descriptor.
    /// A standalone JSON file beside the pack is not an authoritative parent.
    pub fn validate<'a>(
        &'a self,
        config: &RecoveryPackConfig,
        expected: EncryptedPackReadExpectation<'_>,
    ) -> Result<ValidatedEncryptedPack<'a>> {
        config.validate()?;
        reader::validate_descriptor(&self.logical, config)?;
        let logical_name = self
            .file_name
            .strip_suffix(".enc")
            .ok_or_else(|| format::corrupt("encrypted recovery pack name is invalid"))?;
        if self.format_version != ENCRYPTED_PACK_DESCRIPTOR_VERSION
            || files::parse_pack_name(logical_name).is_none()
            || self.logical.file_name != logical_name
            || self.database_id != expected.database_id
            || self.security_domain != expected.security_domain
            || self.object_id == [0; 16]
            || self.generation == 0
            || self.generation != expected.generation
            || expected.database_id == [0; 16]
            || !valid_key_id(&self.key_id)
            || expected.allowed_key_ids.is_empty()
            || expected.allowed_key_ids.len() > MAX_ALLOWED_KEYS
            || expected
                .allowed_key_ids
                .iter()
                .any(|candidate| !valid_key_id(candidate))
            || expected
                .allowed_key_ids
                .iter()
                .enumerate()
                .any(|(index, candidate)| expected.allowed_key_ids[..index].contains(candidate))
            || !expected.allowed_key_ids.contains(&self.key_id.as_str())
            || self.logical_bytes != self.logical.bytes
            || self.logical.digest != Digest::from_blake3_bytes(self.logical_digest)
            || self.physical_bytes <= self.logical_bytes
            || self.data_frames != expected_frames(self.logical_bytes)?
        {
            return Err(format::corrupt(
                "encrypted recovery pack descriptor differs from trusted expectation",
            ));
        }
        let maximum = maximum_physical_bytes(self.logical_bytes)
            .map_err(|_| format::limit("encrypted recovery pack physical limit overflow"))?;
        if self.physical_bytes > maximum {
            return Err(format::limit(
                "encrypted recovery pack exceeds physical byte capacity",
            ));
        }
        Ok(ValidatedEncryptedPack {
            file_name: &self.file_name,
            key_id: &self.key_id,
            identity: ObjectIdentity {
                database_id: expected.database_id,
                security_domain: expected.security_domain,
                object_id: self.object_id,
                generation: self.generation,
                kind: ObjectKind::RecoveryPack,
            },
            binding: ImmutableBinding {
                logical_bytes: self.logical_bytes,
                logical_digest: self.logical_digest,
                physical_bytes: self.physical_bytes,
                physical_digest: self.physical_digest,
                header_digest: self.header_digest,
                terminal_digest: self.terminal_digest,
                data_frames: self.data_frames,
            },
        })
    }
}

pub(crate) fn valid_key_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_KEY_ID_BYTES
        && value.bytes().all(|byte| byte.is_ascii_graphic())
}

fn expected_frames(logical_bytes: u64) -> Result<u32> {
    let body = logical_bytes
        .saturating_sub(CHUNK_BYTES as u64)
        .div_ceil(CHUNK_BYTES as u64);
    u32::try_from(body + 1)
        .map_err(|_| format::limit("encrypted recovery pack frame count exceeds u32"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Cursor, Write};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use cognivium_common::SharedMemoryBudget;
    use cognivium_envelope_crypto::{
        GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError,
    };
    use cognivium_envelope_immutable::EncryptedSink;
    use zeroize::Zeroizing;

    const KEY_ID: &str = "arn:aws:kms:local:key/recovery-pack-test";
    const DATABASE_ID: [u8; 16] = [1; 16];
    const SECURITY_DOMAIN: [u8; 16] = [2; 16];

    struct Provider {
        calls: AtomicUsize,
        identity: ObjectIdentity,
    }

    impl KeyProvider for Provider {
        fn generate_data_key(
            &self,
            key_id: &str,
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
            assert_eq!(key_id, KEY_ID);
            assert_eq!(context, &self.identity.kms_context());
            self.calls.fetch_add(1, Ordering::Relaxed);
            GeneratedDataKey::new(KEY_ID.into(), vec![7; 32], Zeroizing::new([9; 32]))
        }

        fn decrypt_data_key(
            &self,
            _: &str,
            _: &[u8],
            _: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
            panic!("writer may only use the generated recovery-pack DEK")
        }
    }

    fn fixture() -> (EncryptedPackDescriptor, RecoveryPackConfig, Provider) {
        let config = RecoveryPackConfig::default();
        let object_id = [3; 16];
        let identity = ObjectIdentity {
            database_id: DATABASE_ID,
            security_domain: SECURITY_DOMAIN,
            object_id,
            generation: 7,
            kind: ObjectKind::RecoveryPack,
        };
        let provider = Provider {
            calls: AtomicUsize::new(0),
            identity,
        };
        let plaintext = [19u8; 128];
        let mut sink = EncryptedSink::new(
            Cursor::new(Vec::new()),
            &provider,
            KEY_ID,
            identity,
            config.max_file_bytes,
            &SharedMemoryBudget::new(2 * 1024 * 1024),
        )
        .unwrap();
        sink.write_all(&plaintext).unwrap();
        let (_, binding) = sink.finish().unwrap();
        let logical = PackDescriptor {
            format_version: format::FORMAT_VERSION,
            file_name: files::pack_name(1),
            bytes: binding.logical_bytes,
            digest: Digest::from_blake3_bytes(binding.logical_digest),
            first_commit_seq: 1,
            last_commit_seq: 1,
            record_count: 1,
            page_decoded_bytes: config.page_decoded_bytes,
            page_count: 1,
            raw_pages: 1,
            compressed_pages: 0,
            compression: crate::PackCompression::Raw,
        };
        let descriptor = EncryptedPackDescriptor {
            format_version: ENCRYPTED_PACK_DESCRIPTOR_VERSION,
            file_name: format!("{}.enc", logical.file_name),
            logical,
            database_id: DATABASE_ID,
            security_domain: SECURITY_DOMAIN,
            object_id,
            generation: 7,
            key_id: KEY_ID.into(),
            logical_bytes: binding.logical_bytes,
            logical_digest: binding.logical_digest,
            physical_bytes: binding.physical_bytes,
            physical_digest: binding.physical_digest,
            header_digest: binding.header_digest,
            terminal_digest: binding.terminal_digest,
            data_frames: binding.data_frames,
        };
        (descriptor, config, provider)
    }

    fn expected<'a>(keys: &'a [&'a str]) -> EncryptedPackReadExpectation<'a> {
        EncryptedPackReadExpectation {
            database_id: DATABASE_ID,
            security_domain: SECURITY_DOMAIN,
            generation: 7,
            allowed_key_ids: keys,
        }
    }

    #[test]
    fn real_immutable_binding_yields_only_expected_recovery_identity() {
        let (descriptor, config, provider) = fixture();
        let validated = descriptor.validate(&config, expected(&[KEY_ID])).unwrap();
        assert_eq!(validated.file_name, descriptor.file_name);
        assert_eq!(validated.key_id, KEY_ID);
        assert_eq!(validated.identity, provider.identity);
        assert_eq!(validated.binding.logical_bytes, descriptor.logical.bytes);
        assert_eq!(
            validated.binding.physical_digest,
            descriptor.physical_digest
        );
        assert_eq!(provider.calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn rejects_untrusted_identity_policy_and_conflicting_bindings() {
        let (descriptor, config, _) = fixture();
        let mut changed = descriptor.clone();
        changed.database_id = [4; 16];
        assert!(changed.validate(&config, expected(&[KEY_ID])).is_err());
        changed = descriptor.clone();
        changed.security_domain = [4; 16];
        assert!(changed.validate(&config, expected(&[KEY_ID])).is_err());
        changed = descriptor.clone();
        changed.generation += 1;
        assert!(changed.validate(&config, expected(&[KEY_ID])).is_err());
        changed = descriptor.clone();
        changed.object_id = [0; 16];
        assert!(changed.validate(&config, expected(&[KEY_ID])).is_err());
        changed = descriptor.clone();
        changed.key_id = "arn:aws:kms:local:key/unapproved".into();
        assert!(changed.validate(&config, expected(&[KEY_ID])).is_err());
        assert!(descriptor.validate(&config, expected(&[])).is_err());
        assert!(
            descriptor
                .validate(&config, expected(&[KEY_ID, KEY_ID]))
                .is_err()
        );

        changed = descriptor.clone();
        changed.file_name = "PACK-00000000000000000001.cvpack".into();
        assert!(changed.validate(&config, expected(&[KEY_ID])).is_err());
        changed = descriptor.clone();
        changed.logical.file_name = files::pack_name(2);
        assert!(changed.validate(&config, expected(&[KEY_ID])).is_err());
        changed = descriptor.clone();
        changed.logical_bytes += 1;
        assert!(changed.validate(&config, expected(&[KEY_ID])).is_err());
        changed = descriptor.clone();
        changed.logical_digest[0] ^= 1;
        assert!(changed.validate(&config, expected(&[KEY_ID])).is_err());
        changed = descriptor.clone();
        changed.data_frames += 1;
        assert!(changed.validate(&config, expected(&[KEY_ID])).is_err());
        changed = descriptor.clone();
        changed.physical_bytes = maximum_physical_bytes(changed.logical_bytes).unwrap() + 1;
        assert!(changed.validate(&config, expected(&[KEY_ID])).is_err());
        changed = descriptor.clone();
        changed.format_version += 1;
        assert!(changed.validate(&config, expected(&[KEY_ID])).is_err());

        let mut json = serde_json::to_value(&descriptor).unwrap();
        json["unexpected"] = serde_json::json!(true);
        assert!(serde_json::from_value::<EncryptedPackDescriptor>(json).is_err());
    }

    #[test]
    fn accepts_active_plus_sixteen_historical_keys_but_rejects_more() {
        let (descriptor, config, _) = fixture();
        let mut keys = Vec::with_capacity(MAX_ALLOWED_KEYS + 1);
        keys.push(KEY_ID.to_owned());
        keys.extend((0..16).map(|ordinal| format!("historical-key-{ordinal}")));
        let key_refs = keys.iter().map(String::as_str).collect::<Vec<_>>();
        assert_eq!(key_refs.len(), MAX_ALLOWED_KEYS);
        descriptor.validate(&config, expected(&key_refs)).unwrap();

        drop(key_refs);
        keys.push("historical-key-over-limit".into());
        let key_refs = keys.iter().map(String::as_str).collect::<Vec<_>>();
        assert!(descriptor.validate(&config, expected(&key_refs)).is_err());
    }
}
