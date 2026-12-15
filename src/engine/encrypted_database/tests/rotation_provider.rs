//! Shared deterministic provider controls; original Resource matrix is unchanged.
use super::claim_transition_hook_tests::Provider;
use crate::engine::test_tempdir as tempfile;
use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError, ObjectKind,
};
use std::{
    sync::{
        Condvar, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use zeroize::Zeroizing;

/// Keep the actual failed input while normal fixture teardown still cleans up.
pub(super) struct RetainedFailureRoot(Option<tempfile::TempDir>);

impl RetainedFailureRoot {
    pub(super) fn new(root: tempfile::TempDir) -> Self {
        Self(Some(root))
    }

    pub(super) fn path(&self) -> &std::path::Path {
        self.0
            .as_ref()
            .expect("rotation fixture still owns its root")
            .path()
    }
}

impl Drop for RetainedFailureRoot {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(root) = self.0.take()
        {
            eprintln!("rotation retained_failure_root={:?}", root.keep());
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Call {
    Generate,
    Decrypt,
}
#[derive(Default)]
struct Gate {
    entered: bool,
    released: bool,
}
#[derive(Default)]
pub(super) struct RotationProvider {
    inner: Provider,
    pub(super) generates: AtomicUsize,
    pub(super) decrypts: AtomicUsize,
    gate_generate: AtomicUsize,
    gate_decrypt: AtomicUsize,
    gate_delta: AtomicBool,
    pub(super) deny_generate: AtomicUsize,
    pub(super) panic_generate: AtomicUsize,
    pub(super) deny_decrypt: AtomicUsize,
    pub(super) forbid_after_decrypt: AtomicUsize,
    pub(super) forbidden: AtomicBool,
    gate: Mutex<Gate>,
    changed: Condvar,
}
impl RotationProvider {
    pub(super) fn arm_delta(&self) {
        self.gate_delta.store(true, Ordering::SeqCst);
    }
    pub(super) fn arm(&self, call: Call, offset: usize) {
        let (counter, target) = match call {
            Call::Generate => (&self.generates, &self.gate_generate),
            Call::Decrypt => (&self.decrypts, &self.gate_decrypt),
        };
        target.store(counter.load(Ordering::SeqCst) + offset, Ordering::SeqCst);
    }
    fn pause(&self) {
        let mut gate = self.gate.lock().unwrap();
        gate.entered = true;
        self.changed.notify_all();
        while !gate.released {
            gate = self.changed.wait(gate).unwrap();
        }
    }
    pub(super) fn wait(&self) -> bool {
        let (gate, timeout) = self
            .changed
            .wait_timeout_while(self.gate.lock().unwrap(), Duration::from_secs(10), |g| {
                !g.entered
            })
            .unwrap();
        !timeout.timed_out() || gate.entered
    }
    pub(super) fn release(&self) {
        let mut gate = self.gate.lock().unwrap();
        gate.released = true;
        self.changed.notify_all();
    }
}
impl KeyProvider for RotationProvider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        assert!(
            !self.forbidden.load(Ordering::SeqCst),
            "provider generate after final Resource authentication"
        );
        let n = self.generates.fetch_add(1, Ordering::SeqCst) + 1;
        assert_ne!(
            self.panic_generate.load(Ordering::SeqCst),
            n,
            "test provider unwind"
        );
        if self.gate_generate.load(Ordering::SeqCst) == n {
            self.pause();
        }
        if context[KMS_CONTEXT_BYTES - 1] == ObjectKind::Delta as u8
            && self.gate_delta.swap(false, Ordering::SeqCst)
        {
            self.pause();
        }
        if self.deny_generate.load(Ordering::SeqCst) == n {
            return Err(KeyProviderError::Unavailable);
        }
        self.inner.generate_data_key(key, context)
    }
    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        assert!(
            !self.forbidden.load(Ordering::SeqCst),
            "provider decrypt after final Resource authentication"
        );
        let n = self.decrypts.fetch_add(1, Ordering::SeqCst) + 1;
        if self.gate_decrypt.load(Ordering::SeqCst) == n {
            self.pause();
        }
        if self.deny_decrypt.load(Ordering::SeqCst) == n {
            return Err(KeyProviderError::AccessDenied);
        }
        let result = self.inner.decrypt_data_key(key, wrapped, context);
        if self.forbid_after_decrypt.load(Ordering::SeqCst) == n {
            self.forbidden.store(true, Ordering::SeqCst);
        }
        result
    }
}
