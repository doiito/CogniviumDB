use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use cognivium_common::{SharedMemoryBudget, StableError};
use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError, ObjectIdentity, ObjectKind,
    SEALED_FRAME_OVERHEAD_BYTES,
};
use zeroize::Zeroizing;

use super::super::{
    EncryptedFrameReadScope, FrameReadScopePolicy, maximum_frame_scope_memory_bytes,
};
use crate::{CHUNK_BYTES, EncryptedReader, EncryptedSink, PhysicalReadAt};

const KEY: &str = "frame-scope-test-key";
pub const MARKER: &[u8] = b"frame-scope-plaintext-must-not-be-in-debug";

fn identity() -> ObjectIdentity {
    ObjectIdentity {
        database_id: [11; 16],
        security_domain: [12; 16],
        object_id: [13; 16],
        generation: 42,
        kind: ObjectKind::Storage,
    }
}

#[derive(Debug, Default)]
pub struct Provider {
    pub decrypted: AtomicUsize,
}

impl KeyProvider for Provider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<GeneratedDataKey, KeyProviderError> {
        assert_eq!(key, KEY);
        assert_eq!(context, &identity().kms_context());
        GeneratedDataKey::new(
            KEY.into(),
            b"wrapped-frame-scope-key".to_vec(),
            Zeroizing::new([37; 32]),
        )
    }
    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        assert_eq!(key, KEY);
        assert_eq!(wrapped, b"wrapped-frame-scope-key");
        assert_eq!(context, &identity().kms_context());
        self.decrypted.fetch_add(1, Ordering::Relaxed);
        Ok(Zeroizing::new([37; 32]))
    }
}

#[derive(Debug)]
pub struct Probe {
    pub file: File,
    pub reads: Mutex<Vec<(u64, usize)>>,
    pub fail_call: AtomicUsize,
}
impl Probe {
    pub fn calls(&self) -> usize {
        self.reads.lock().unwrap().len()
    }
}
impl PhysicalReadAt for Probe {
    fn physical_len(&self) -> io::Result<u64> {
        self.file.physical_len()
    }
    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let call = {
            let mut reads = self.reads.lock().unwrap();
            reads.push((offset, output.len()));
            reads.len()
        };
        if self.fail_call.load(Ordering::Relaxed) == call {
            return Err(io::Error::other(StableError::new(
                "IO_ADMISSION_TIMEOUT",
                "injected original physical source refusal",
            )));
        }
        PhysicalReadAt::read_exact_at(&self.file, offset, output)
    }
}

#[derive(Debug)]
pub struct Fixture {
    pub root: SharedMemoryBudget,
    pub source: Arc<Probe>,
    pub reader: EncryptedReader<Arc<Probe>>,
    pub provider: Provider,
    pub plain: Vec<u8>,
    prefix_offset: u64,
}

impl Fixture {
    pub fn new(length: usize) -> Self {
        let plain: Vec<_> = MARKER.iter().copied().cycle().take(length).collect();
        let root = SharedMemoryBudget::new(4 * 1024 * 1024);
        let crypto = root.child(2 * 1024 * 1024);
        let provider = Provider::default();
        let mut writer = EncryptedSink::new(
            tempfile::tempfile().unwrap(),
            &provider,
            KEY,
            identity(),
            length as u64,
            &crypto,
        )
        .unwrap();
        writer.write_all(&plain).unwrap();
        let (file, binding) = writer.finish().unwrap();
        let prefix_offset = binding.physical_bytes
            - (8 + 8 + 4 + 32 + SEALED_FRAME_OVERHEAD_BYTES) as u64
            - (length.min(CHUNK_BYTES) + SEALED_FRAME_OVERHEAD_BYTES) as u64;
        let source = Arc::new(Probe {
            file,
            reads: Mutex::new(Vec::new()),
            fail_call: AtomicUsize::new(0),
        });
        let reader = EncryptedReader::open(
            source.clone(),
            &provider,
            KEY,
            identity(),
            binding,
            length as u64,
            &crypto,
        )
        .unwrap();
        source.reads.lock().unwrap().clear();
        Self {
            root,
            source,
            reader,
            provider,
            plain,
            prefix_offset,
        }
    }

    pub fn quote(&self, policy: FrameReadScopePolicy, owner_bytes: usize) -> usize {
        maximum_frame_scope_memory_bytes(self.reader.len(), policy, owner_bytes).unwrap()
    }

    pub fn scope<'a>(
        &'a self,
        policy: FrameReadScopePolicy,
        owner_bytes: usize,
        memory: &SharedMemoryBudget,
    ) -> EncryptedFrameReadScope<'a, Arc<Probe>> {
        self.reader
            .frame_read_scope(
                policy,
                owner_bytes,
                memory.reserve(self.quote(policy, owner_bytes)).unwrap(),
            )
            .unwrap()
    }

    pub fn change_prefix_byte(&self) -> u8 {
        let mut file = self.source.file.try_clone().unwrap();
        file.seek(SeekFrom::Start(self.prefix_offset + 17)).unwrap();
        let mut saved = [0];
        file.read_exact(&mut saved).unwrap();
        self.restore_prefix_byte(saved[0] ^ 1);
        saved[0]
    }

    pub fn restore_prefix_byte(&self, value: u8) {
        let mut file = self.source.file.try_clone().unwrap();
        file.seek(SeekFrom::Start(self.prefix_offset + 17)).unwrap();
        file.write_all(&[value]).unwrap();
    }
}
