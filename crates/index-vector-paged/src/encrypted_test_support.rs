use std::sync::Arc;

use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError,
};
use cognivium_index_artifact_local::{
    ArtifactLoadMemory, EncryptedArtifactRootConfig, EncryptedLocalArtifactStore,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};
use zeroize::Zeroizing;

pub(crate) const KEY_ID: &str = "arn:aws:kms:local:key/paged-vector-test";

#[derive(Debug, Default)]
pub(crate) struct TestKeyProvider;

impl KeyProvider for TestKeyProvider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        if expected_key_id != KEY_ID {
            return Err(KeyProviderError::AccessDenied);
        }
        GeneratedDataKey::new(KEY_ID.into(), context.to_vec(), Zeroizing::new([61; 32]))
    }

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        wrapped_key: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        if expected_key_id != KEY_ID || wrapped_key != context {
            return Err(KeyProviderError::AccessDenied);
        }
        Ok(Zeroizing::new([61; 32]))
    }
}

pub(crate) fn store(root: &std::path::Path) -> EncryptedLocalArtifactStore {
    EncryptedLocalArtifactStore::open_writable_with_resources(
        root,
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        ArtifactLoadMemory::isolated(128 * 1024 * 1024),
        cognivium_common::SharedMemoryBudget::new(32 * 1024 * 1024),
        Arc::new(TestKeyProvider),
        EncryptedArtifactRootConfig {
            database_id: [71; 16],
            security_domain: [72; 16],
            active_key_id: KEY_ID.into(),
            historical_key_ids: Vec::new(),
        },
    )
    .unwrap()
}
