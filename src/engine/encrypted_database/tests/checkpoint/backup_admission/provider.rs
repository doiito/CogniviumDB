use super::*;
use std::sync::Weak;

#[derive(Default)]
pub(super) struct ParallelProvider {
    pub(super) inner: Provider,
    pub(super) armed: AtomicBool,
    pub(super) panic_next: AtomicBool,
    pauses: AtomicUsize,
    gate: Mutex<([bool; 2], [bool; 2])>,
    changed: Condvar,
}

impl ParallelProvider {
    pub(super) fn wait(&self, slot: usize) -> bool {
        let (state, _) = self
            .changed
            .wait_timeout_while(
                self.gate.lock().unwrap(),
                Duration::from_secs(10),
                |state| !state.0[slot],
            )
            .unwrap();
        state.0[slot]
    }

    pub(super) fn release(&self, slot: usize) {
        let mut state = self.gate.lock().unwrap();
        assert!(state.0[slot]);
        state.1[slot] = true;
        self.changed.notify_all();
    }

    pub(super) fn release_all(&self) {
        self.armed.store(false, Ordering::Release);
        self.gate
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .1 = [true; 2];
        self.changed.notify_all();
    }
}

impl KeyProvider for ParallelProvider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        self.inner.generate_data_key(key, context)
    }

    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        if context[KMS_CONTEXT_BYTES - 1] == ObjectKind::Control as u8 {
            if self.panic_next.swap(false, Ordering::AcqRel) {
                panic!("expected actual backup Control provider unwind");
            }
            if self.armed.load(Ordering::Acquire) {
                let slot = self.pauses.fetch_add(1, Ordering::AcqRel);
                if slot < 2 {
                    let mut state = self.gate.lock().unwrap();
                    state.0[slot] = true;
                    self.changed.notify_all();
                    while !state.1[slot] {
                        state = self.changed.wait(state).unwrap();
                    }
                }
            }
        }
        self.inner.decrypt_data_key(key, wrapped, context)
    }
}

pub(super) struct Release(pub(super) Arc<ParallelProvider>);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.release_all();
    }
}

type ProbeOutcome = (
    Result<EncryptedCheckpointDisposition>,
    Result<EncryptedCheckpointDisposition>,
);

pub(super) struct ReentryProbe {
    pub(super) source: Weak<EncryptedDatabase>,
    pub(super) other: Weak<EncryptedDatabase>,
    pub(super) cancel: Arc<AtomicBool>,
    pub(super) result: mpsc::Sender<ProbeOutcome>,
}

#[derive(Default)]
pub(super) struct ReentryProvider {
    inner: Provider,
    pub(super) probe: Mutex<Option<ReentryProbe>>,
}

impl KeyProvider for ReentryProvider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        self.inner.generate_data_key(key, context)
    }

    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        if context[KMS_CONTEXT_BYTES - 1] == ObjectKind::Control as u8 {
            let probe = self.probe.lock().unwrap().take();
            if let Some(probe) = probe {
                let options = || EncryptedCheckpointOptions {
                    mode: EncryptedCheckpointMode::Advance,
                    deadline: Deadline::unbounded(),
                };
                let source = probe
                    .source
                    .upgrade()
                    .ok_or(KeyProviderError::AccessDenied)?;
                let other = probe
                    .other
                    .upgrade()
                    .ok_or(KeyProviderError::AccessDenied)?;
                let same = source
                    .checkpoint(options(), &probe.cancel)
                    .map(|report| report.disposition);
                let independent = other
                    .checkpoint(options(), &probe.cancel)
                    .map(|report| report.disposition);
                probe.result.send((same, independent)).unwrap();
            }
        }
        self.inner.decrypt_data_key(key, wrapped, context)
    }
}

pub(super) struct CancelOnDrop(pub(super) Arc<AtomicBool>);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}
