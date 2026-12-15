use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError, ObjectKind,
};
use cognivium_external_sort::ScratchEncryption;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use zeroize::Zeroizing;
pub(crate) const KEY: &str = "retention-test-key";

#[derive(Default)]
pub(crate) struct Keys {
    pub(crate) generation: u64,
    pub(crate) generates: AtomicUsize,
    pub(crate) decrypts: AtomicUsize,
    pub(crate) deny: AtomicBool,
    pub(crate) panic: AtomicBool,
    pub(crate) allow_index: bool,
    pub(crate) deny_index: bool,
    pub(crate) panic_index: bool,
    pub(crate) index_generates: AtomicUsize,
    pub(crate) scratch_generates: AtomicUsize,
    pub(crate) audit: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl KeyProvider for Keys {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        self.generates.fetch_add(1, Ordering::Relaxed);
        assert_eq!(key, KEY);
        assert_eq!(&context[8..24], &[1; 16]);
        assert_eq!(&context[24..40], &[2; 16]);
        assert_eq!(&context[56..64], &self.generation.to_le_bytes());
        let index = context[64] == ObjectKind::Index as u8;
        if index {
            assert!(self.allow_index);
            self.index_generates.fetch_add(1, Ordering::Relaxed);
        } else {
            assert_eq!(context[64], ObjectKind::Scratch as u8);
            self.scratch_generates.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(audit) = &self.audit {
            audit();
        }
        assert!(!self.panic.load(Ordering::Relaxed), "test KMS unwind");
        assert!(!(index && self.panic_index), "test Index KMS unwind");
        if self.deny.load(Ordering::Relaxed) || (index && self.deny_index) {
            return Err(KeyProviderError::AccessDenied);
        }
        GeneratedDataKey::new(
            key.into(),
            context.to_vec(),
            Zeroizing::new(*blake3::hash(context).as_bytes()),
        )
    }

    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.decrypts.fetch_add(1, Ordering::Relaxed);
        assert_eq!(key, KEY);
        assert_eq!(wrapped, context);
        if let Some(audit) = &self.audit {
            audit();
        }
        Ok(Zeroizing::new(*blake3::hash(context).as_bytes()))
    }
}

pub(crate) fn protection(keys: Arc<Keys>, generation: u64) -> ScratchEncryption {
    ScratchEncryption::new(keys, KEY, [1; 16], [2; 16], generation).unwrap()
}
