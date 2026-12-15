#[derive(Default)]
struct GenerateGateState {
    entered: bool,
    released: bool,
}

struct RetainedControlConsumerRoot(Option<tempfile::TempDir>);
impl std::ops::Deref for RetainedControlConsumerRoot {
    type Target = tempfile::TempDir;
    fn deref(&self) -> &Self::Target {
        self.0.as_ref().unwrap()
    }
}
impl Drop for RetainedControlConsumerRoot {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "retained_control_consumer_failure_root={}",
                self.0.take().unwrap().keep().display()
            );
        }
    }
}

#[derive(Default)]
struct GatedProvider {
    generates: AtomicUsize,
    decrypts: AtomicUsize,
    gate_at: AtomicUsize,
    decrypt_gate_at: AtomicUsize,
    fail_at: AtomicUsize,
    deny_decrypt_at: AtomicUsize,
    forbid_calls: std::sync::atomic::AtomicBool,
    gate: std::sync::Mutex<GenerateGateState>,
    changed: std::sync::Condvar,
}

impl GatedProvider {
    fn arm_next(&self) {
        let mut state = self.gate.lock().unwrap();
        state.entered = false;
        state.released = false;
        self.gate_at
            .store(self.generates.load(Ordering::SeqCst) + 1, Ordering::SeqCst);
    }

    fn arm_next_decrypt(&self) {
        let mut state = self.gate.lock().unwrap();
        state.entered = false;
        state.released = false;
        self.decrypt_gate_at
            .store(self.decrypts.load(Ordering::SeqCst) + 1, Ordering::SeqCst);
    }

    fn wait_until_entered(&self) {
        let state = self.gate.lock().unwrap();
        let (state, timeout) = self
            .changed
            .wait_timeout_while(state, std::time::Duration::from_secs(10), |state| {
                !state.entered
            })
            .unwrap();
        assert!(!timeout.timed_out() && state.entered);
    }

    fn release(&self) {
        let mut state = self.gate.lock().unwrap();
        state.released = true;
        self.changed.notify_all();
    }

    fn fail_generate_offset(&self, offset: usize) {
        self.fail_at.store(
            self.generates.load(Ordering::SeqCst) + offset,
            Ordering::SeqCst,
        );
    }
}

impl KeyProvider for GatedProvider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        _context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        assert!(
            !self.forbid_calls.load(Ordering::SeqCst),
            "KMS generate called in local publication"
        );
        if expected_key_id != KEY {
            return Err(KeyProviderError::AccessDenied);
        }
        let ordinal = self.generates.fetch_add(1, Ordering::SeqCst) + 1;
        if self.fail_at.load(Ordering::SeqCst) == ordinal {
            return Err(KeyProviderError::Unavailable);
        }
        if self.gate_at.load(Ordering::SeqCst) == ordinal {
            let mut state = self.gate.lock().unwrap();
            state.entered = true;
            self.changed.notify_all();
            while !state.released {
                state = self.changed.wait(state).unwrap();
            }
        }
        let mut key = [0_u8; 32];
        getrandom::fill(&mut key).map_err(|_| KeyProviderError::Unavailable)?;
        GeneratedDataKey::new(KEY.to_owned(), key.to_vec(), Zeroizing::new(key))
    }

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        wrapped_key: &[u8],
        _context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        assert!(
            !self.forbid_calls.load(Ordering::SeqCst),
            "KMS decrypt called in local publication"
        );
        let ordinal = self.decrypts.fetch_add(1, Ordering::SeqCst) + 1;
        if self.deny_decrypt_at.load(Ordering::SeqCst) == ordinal {
            return Err(KeyProviderError::AccessDenied);
        }
        if expected_key_id != KEY || wrapped_key.len() != 32 {
            return Err(KeyProviderError::AccessDenied);
        }
        if self.decrypt_gate_at.load(Ordering::SeqCst) == ordinal {
            let mut state = self.gate.lock().unwrap();
            state.entered = true;
            self.changed.notify_all();
            while !state.released {
                state = self.changed.wait(state).unwrap();
            }
        }
        let mut key = [0_u8; 32];
        key.copy_from_slice(wrapped_key);
        Ok(Zeroizing::new(key))
    }
}
