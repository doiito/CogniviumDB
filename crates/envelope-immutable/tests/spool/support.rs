use std::io::{self, Cursor, Read, Seek, SeekFrom, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use cognivium_common::SharedMemoryBudget;
use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError, ObjectIdentity, ObjectKind,
};
use zeroize::Zeroizing;

pub const KEY_ID: &str = "metadata-spool-test-key";
pub const MARKER: &[u8] = b"metadata-spool-plaintext-stays-off-disk";

pub fn identity() -> ObjectIdentity {
    ObjectIdentity {
        database_id: [11; 16],
        security_domain: [12; 16],
        object_id: [13; 16],
        generation: 42,
        kind: ObjectKind::Scratch,
    }
}

#[derive(Default)]
pub struct Provider {
    pub generated: AtomicUsize,
    pub decrypted: AtomicUsize,
    pub failure: AtomicUsize,
}

impl KeyProvider for Provider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<GeneratedDataKey, KeyProviderError> {
        assert_eq!(expected_key_id, KEY_ID);
        assert_eq!(context, &identity().kms_context());
        self.generated.fetch_add(1, Ordering::Relaxed);
        match self.failure.load(Ordering::Relaxed) {
            1 => Err(KeyProviderError::Unavailable),
            2 => Err(KeyProviderError::AccessDenied),
            _ => GeneratedDataKey::new(
                KEY_ID.into(),
                b"wrapped-metadata-spool-key".to_vec(),
                Zeroizing::new([37; 32]),
            ),
        }
    }

    fn decrypt_data_key(
        &self,
        _: &str,
        _: &[u8],
        _: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.decrypted.fetch_add(1, Ordering::Relaxed);
        Err(KeyProviderError::InvalidResponse)
    }
}

pub fn payload(length: usize) -> Vec<u8> {
    MARKER.iter().copied().cycle().take(length).collect()
}

pub struct Signals {
    pub reads: AtomicUsize,
    pub writes: AtomicUsize,
    pub seeks: AtomicUsize,
    pub drops: AtomicUsize,
    pub read_failure: AtomicBool,
    pub seek_failure: AtomicBool,
    pub writable_bytes: AtomicUsize,
    pub memory_during_drop: AtomicUsize,
    memory: SharedMemoryBudget,
}

impl Signals {
    pub fn new(memory: &SharedMemoryBudget) -> Arc<Self> {
        Arc::new(Self {
            reads: AtomicUsize::new(0),
            writes: AtomicUsize::new(0),
            seeks: AtomicUsize::new(0),
            drops: AtomicUsize::new(0),
            read_failure: AtomicBool::new(false),
            seek_failure: AtomicBool::new(false),
            writable_bytes: AtomicUsize::new(usize::MAX),
            memory_during_drop: AtomicUsize::new(0),
            memory: memory.clone(),
        })
    }

    pub fn operations(&self) -> usize {
        self.reads.load(Ordering::Relaxed)
            + self.writes.load(Ordering::Relaxed)
            + self.seeks.load(Ordering::Relaxed)
    }
}

pub struct ProbeFile {
    file: Cursor<Vec<u8>>,
    signals: Arc<Signals>,
}

impl ProbeFile {
    pub fn new(signals: &Arc<Signals>) -> Self {
        Self {
            file: Cursor::new(Vec::new()),
            signals: signals.clone(),
        }
    }
}

impl Read for ProbeFile {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.signals.reads.fetch_add(1, Ordering::Relaxed);
        if self.signals.read_failure.load(Ordering::Relaxed) {
            return Err(io::Error::other("injected spool read failure"));
        }
        self.file.read(bytes)
    }
}

impl Write for ProbeFile {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.signals.writes.fetch_add(1, Ordering::Relaxed);
        let allowed = self.signals.writable_bytes.load(Ordering::Relaxed);
        if allowed == 0 {
            return Err(io::Error::other("injected spool short write"));
        }
        let length = bytes.len().min(allowed);
        let written = self.file.write(&bytes[..length])?;
        if allowed != usize::MAX {
            self.signals
                .writable_bytes
                .fetch_sub(written, Ordering::Relaxed);
        }
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl Seek for ProbeFile {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.signals.seeks.fetch_add(1, Ordering::Relaxed);
        if self.signals.seek_failure.load(Ordering::Relaxed) {
            return Err(io::Error::other("injected spool seek failure"));
        }
        self.file.seek(position)
    }
}

impl Drop for ProbeFile {
    fn drop(&mut self) {
        self.signals.drops.fetch_add(1, Ordering::Relaxed);
        self.signals
            .memory_during_drop
            .store(self.signals.memory.usage().used, Ordering::Relaxed);
    }
}
