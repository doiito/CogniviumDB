use std::sync::Arc;

use cognivium_common::{MemoryReservation, Result, StableError};
use serde::Serialize;

use crate::runtime::memory_contract;
use crate::{
    PageCodec, PageCodecDecoder, PageCodecEncoder, PageCodecKey, PageCodecRegistry,
    PageCodecRuntime,
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct PageCodecUsage {
    pub calls: u64,
    pub input_bytes: u64,
    pub output_bytes: u64,
    pub failures: u64,
}

impl PageCodecUsage {
    pub fn saturating_merge(&mut self, other: Self) {
        self.calls = self.calls.saturating_add(other.calls);
        self.input_bytes = self.input_bytes.saturating_add(other.input_bytes);
        self.output_bytes = self.output_bytes.saturating_add(other.output_bytes);
        self.failures = self.failures.saturating_add(other.failures);
    }

    pub fn saturating_difference(self, earlier: Self) -> Self {
        Self {
            calls: self.calls.saturating_sub(earlier.calls),
            input_bytes: self.input_bytes.saturating_sub(earlier.input_bytes),
            output_bytes: self.output_bytes.saturating_sub(earlier.output_bytes),
            failures: self.failures.saturating_sub(earlier.failures),
        }
    }

    fn record_success(&mut self, input_bytes: usize, output_bytes: usize) {
        self.calls = self.calls.saturating_add(1);
        self.input_bytes = self.input_bytes.saturating_add(to_u64(input_bytes));
        self.output_bytes = self.output_bytes.saturating_add(to_u64(output_bytes));
    }

    fn record_failure(&mut self) {
        self.calls = self.calls.saturating_add(1);
        self.failures = self.failures.saturating_add(1);
    }
}

#[derive(Debug)]
pub struct PageCodecEncoderPool {
    runtime: PageCodecRuntime,
    sessions: Vec<EncoderSession>,
    usage: PageCodecUsage,
}

#[derive(Debug)]
struct EncoderSession {
    key: PageCodecKey,
    session: Box<dyn PageCodecEncoder>,
    reserved_bytes: usize,
    _reservations: Vec<MemoryReservation>,
}

impl PageCodecEncoderPool {
    /// Compatibility constructor for embedded callers. Production composition
    /// roots use `with_runtime` so all pools share one parented budget.
    pub fn new(registry: Arc<PageCodecRegistry>) -> Self {
        Self::with_runtime(PageCodecRuntime::isolated(registry))
    }

    pub fn with_runtime(runtime: PageCodecRuntime) -> Self {
        Self {
            runtime,
            sessions: Vec::new(),
            usage: PageCodecUsage::default(),
        }
    }

    pub fn encode(
        &mut self,
        key: PageCodecKey,
        decoded: &[u8],
        maximum_decoded_bytes: usize,
        maximum_encoded_bytes: usize,
    ) -> Result<Vec<u8>> {
        let result = self.encode_inner(key, decoded, maximum_decoded_bytes, maximum_encoded_bytes);
        match result {
            Ok(encoded) => {
                self.usage.record_success(decoded.len(), encoded.len());
                Ok(encoded)
            }
            Err(error) => {
                self.usage.record_failure();
                Err(error)
            }
        }
    }

    /// Reserves and constructs a session without invoking the codec. This is
    /// used before a publication creates any temporary file.
    pub fn prepare(&mut self, key: PageCodecKey, maximum_decoded_bytes: usize) -> Result<()> {
        let codec = self
            .runtime
            .codec(key)
            .cloned()
            .ok_or_else(|| unavailable(key))?;
        self.encoder_session(key, codec, maximum_decoded_bytes)
            .map(|_| ())
    }

    fn encode_inner(
        &mut self,
        key: PageCodecKey,
        decoded: &[u8],
        maximum_decoded_bytes: usize,
        maximum_encoded_bytes: usize,
    ) -> Result<Vec<u8>> {
        if decoded.len() > maximum_decoded_bytes {
            return Err(limit("page codec input exceeds decoded byte limit"));
        }
        let codec = self
            .runtime
            .codec(key)
            .cloned()
            .ok_or_else(|| unavailable(key))?;
        let encoded_bound = codec.maximum_encoded_bytes(decoded.len())?;
        if encoded_bound > maximum_encoded_bytes {
            return Err(limit(
                "page codec worst-case output exceeds encoded byte limit",
            ));
        }
        let index = self.encoder_session(key, codec, maximum_decoded_bytes)?;
        let mut encoded = Vec::new();
        encoded
            .try_reserve_exact(encoded_bound)
            .map_err(|_| allocation("page codec output allocation failed"))?;
        if encoded.capacity() > maximum_encoded_bytes {
            return Err(limit(
                "page codec output capacity exceeds encoded byte limit",
            ));
        }
        let call = self.sessions[index]
            .session
            .encode_into(decoded, &mut encoded);
        let observed = self.sessions[index].session.retained_memory_bytes();
        if observed > self.sessions[index].reserved_bytes {
            self.runtime.record_contract_failure();
            self.sessions.swap_remove(index);
            return Err(memory_contract(
                "page codec encoder retained more memory than its reserved bound",
            ));
        }
        call?;
        if encoded.len() > maximum_encoded_bytes || encoded.capacity() > maximum_encoded_bytes {
            self.runtime.record_contract_failure();
            self.sessions.swap_remove(index);
            return Err(memory_contract(
                "page codec encoder exceeded its declared output capacity",
            ));
        }
        Ok(encoded)
    }

    fn encoder_session(
        &mut self,
        key: PageCodecKey,
        codec: Arc<dyn PageCodec>,
        maximum_decoded_bytes: usize,
    ) -> Result<usize> {
        let required =
            valid_session_bound(codec.encoder_session_memory_bound(maximum_decoded_bytes)?)?;
        if let Some(index) = self.sessions.iter().position(|session| session.key == key) {
            if required > self.sessions[index].reserved_bytes {
                let additional = required - self.sessions[index].reserved_bytes;
                let reservation = self.runtime.reserve_session(additional)?;
                self.sessions[index]._reservations.push(reservation);
                self.sessions[index].reserved_bytes = required;
            }
            return Ok(index);
        }
        let reservation = self.runtime.reserve_session(required)?;
        let session = codec.encoder()?;
        self.sessions.push(EncoderSession {
            key,
            session,
            reserved_bytes: required,
            _reservations: vec![reservation],
        });
        Ok(self.sessions.len() - 1)
    }

    pub const fn usage(&self) -> PageCodecUsage {
        self.usage
    }

    pub fn sessions(&self) -> usize {
        self.sessions.len()
    }

    pub fn runtime(&self) -> &PageCodecRuntime {
        &self.runtime
    }
}

#[derive(Debug)]
pub struct PageCodecDecoderPool {
    runtime: PageCodecRuntime,
    sessions: Vec<DecoderSession>,
    usage: PageCodecUsage,
}

#[derive(Debug)]
struct DecoderSession {
    key: PageCodecKey,
    session: Box<dyn PageCodecDecoder>,
    reserved_bytes: usize,
    _reservations: Vec<MemoryReservation>,
}

impl PageCodecDecoderPool {
    /// Compatibility constructor for embedded callers. Production composition
    /// roots use `with_runtime` so all pools share one parented budget.
    pub fn new(registry: Arc<PageCodecRegistry>) -> Self {
        Self::with_runtime(PageCodecRuntime::isolated(registry))
    }

    pub fn with_runtime(runtime: PageCodecRuntime) -> Self {
        Self {
            runtime,
            sessions: Vec::new(),
            usage: PageCodecUsage::default(),
        }
    }

    pub fn decode(
        &mut self,
        key: PageCodecKey,
        encoded: &[u8],
        decoded_bytes: usize,
        maximum_decoded_bytes: usize,
        maximum_expansion_ratio: usize,
    ) -> Result<Vec<u8>> {
        let result = self.decode_inner(
            key,
            encoded,
            decoded_bytes,
            maximum_decoded_bytes,
            maximum_expansion_ratio,
        );
        match result {
            Ok(decoded) => {
                self.usage.record_success(encoded.len(), decoded.len());
                Ok(decoded)
            }
            Err(error) => {
                self.usage.record_failure();
                Err(error)
            }
        }
    }

    /// Reserves and constructs a session before opening or mutating provider
    /// state. It does not count as a decode call.
    pub fn prepare(&mut self, key: PageCodecKey, maximum_decoded_bytes: usize) -> Result<()> {
        let codec = self
            .runtime
            .codec(key)
            .cloned()
            .ok_or_else(|| unavailable(key))?;
        self.decoder_session(key, codec, maximum_decoded_bytes)
            .map(|_| ())
    }

    fn decode_inner(
        &mut self,
        key: PageCodecKey,
        encoded: &[u8],
        decoded_bytes: usize,
        maximum_decoded_bytes: usize,
        maximum_expansion_ratio: usize,
    ) -> Result<Vec<u8>> {
        if encoded.is_empty()
            || decoded_bytes == 0
            || decoded_bytes > maximum_decoded_bytes
            || maximum_expansion_ratio == 0
            || decoded_bytes > encoded.len().saturating_mul(maximum_expansion_ratio)
        {
            return Err(limit("page codec expansion exceeds configured limits"));
        }
        let codec = self
            .runtime
            .codec(key)
            .cloned()
            .ok_or_else(|| unavailable(key))?;
        let index = self.decoder_session(key, codec, maximum_decoded_bytes)?;
        let mut decoded = Vec::new();
        decoded
            .try_reserve_exact(decoded_bytes)
            .map_err(|_| allocation("page codec decoded allocation failed"))?;
        if decoded.capacity() > maximum_decoded_bytes {
            return Err(limit(
                "page codec output capacity exceeds decoded byte limit",
            ));
        }
        let call = self.sessions[index]
            .session
            .decode_into(encoded, decoded_bytes, &mut decoded);
        let observed = self.sessions[index].session.retained_memory_bytes();
        if observed > self.sessions[index].reserved_bytes {
            self.runtime.record_contract_failure();
            self.sessions.swap_remove(index);
            return Err(memory_contract(
                "page codec decoder retained more memory than its reserved bound",
            ));
        }
        call?;
        if decoded.len() != decoded_bytes || decoded.capacity() > maximum_decoded_bytes {
            self.runtime.record_contract_failure();
            self.sessions.swap_remove(index);
            return Err(memory_contract(
                "page codec decoder exceeded its declared output capacity",
            ));
        }
        Ok(decoded)
    }

    fn decoder_session(
        &mut self,
        key: PageCodecKey,
        codec: Arc<dyn PageCodec>,
        maximum_decoded_bytes: usize,
    ) -> Result<usize> {
        let required =
            valid_session_bound(codec.decoder_session_memory_bound(maximum_decoded_bytes)?)?;
        if let Some(index) = self.sessions.iter().position(|session| session.key == key) {
            if required > self.sessions[index].reserved_bytes {
                let additional = required - self.sessions[index].reserved_bytes;
                let reservation = self.runtime.reserve_session(additional)?;
                self.sessions[index]._reservations.push(reservation);
                self.sessions[index].reserved_bytes = required;
            }
            return Ok(index);
        }
        let reservation = self.runtime.reserve_session(required)?;
        let session = codec.decoder()?;
        self.sessions.push(DecoderSession {
            key,
            session,
            reserved_bytes: required,
            _reservations: vec![reservation],
        });
        Ok(self.sessions.len() - 1)
    }

    pub const fn usage(&self) -> PageCodecUsage {
        self.usage
    }

    pub fn sessions(&self) -> usize {
        self.sessions.len()
    }

    pub fn runtime(&self) -> &PageCodecRuntime {
        &self.runtime
    }
}

fn valid_session_bound(bytes: usize) -> Result<usize> {
    if bytes == 0 || bytes > isize::MAX as usize {
        Err(memory_contract(
            "page codec declared an invalid session-memory bound",
        ))
    } else {
        Ok(bytes)
    }
}

fn to_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGE_CODEC_LIMIT", message)
}

fn allocation(message: impl Into<String>) -> StableError {
    StableError::new("PAGE_CODEC_MEMORY_LIMIT", message)
}

fn unavailable(key: PageCodecKey) -> StableError {
    StableError::new(
        "PAGE_CODEC_UNAVAILABLE",
        format!("page codec ({}, {}) is not registered", key.id, key.version),
    )
}

#[cfg(test)]
mod tests {
    use cognivium_common::SharedMemoryBudget;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::{Barrier, mpsc};
    use std::thread;

    use super::*;

    #[test]
    fn pools_reuse_sessions_account_work_and_release_shared_memory() {
        let runtime =
            PageCodecRuntime::with_builtins(SharedMemoryBudget::new(32 * 1024 * 1024)).unwrap();
        let mut encoders = PageCodecEncoderPool::with_runtime(runtime.clone());
        let mut decoders = PageCodecDecoderPool::with_runtime(runtime.clone());
        let input = vec![7; 32 * 1024];
        let key = PageCodecKey::zstd_level1();
        let encoded = encoders
            .encode(key, &input, input.len(), input.len() * 2)
            .unwrap();
        let second = encoders
            .encode(key, &input, input.len(), input.len() * 2)
            .unwrap();
        assert_eq!(encoded, second);
        assert_eq!(encoders.sessions(), 1);
        assert_eq!(encoders.usage().calls, 2);
        assert_eq!(encoders.usage().input_bytes, (input.len() * 2) as u64);
        assert_eq!(
            decoders
                .decode(key, &encoded, input.len(), input.len(), 4096)
                .unwrap(),
            input
        );
        assert_eq!(decoders.sessions(), 1);
        assert_eq!(decoders.usage().calls, 1);
        let active = runtime.memory_snapshot();
        assert!(active.sessions.used > 0);
        assert!(active.sessions.used <= active.sessions.limit);
        assert_eq!(active.rejections, 0);
        assert_eq!(active.contract_failures, 0);
        assert_eq!(
            decoders
                .decode(key, &encoded, input.len(), input.len(), 1)
                .unwrap_err()
                .code,
            "PAGE_CODEC_LIMIT"
        );
        assert_eq!(decoders.usage().failures, 1);
        drop(encoders);
        drop(decoders);
        assert_eq!(runtime.memory_snapshot().sessions.used, 0);
    }

    #[test]
    fn encoded_bound_rejection_happens_before_session_creation() {
        let runtime =
            PageCodecRuntime::with_builtins(SharedMemoryBudget::new(16 * 1024 * 1024)).unwrap();
        let mut encoders = PageCodecEncoderPool::with_runtime(runtime.clone());
        let input = vec![9; 4096];
        let error = encoders
            .encode(PageCodecKey::zstd_level1(), &input, input.len(), 1)
            .unwrap_err();

        assert_eq!(error.code, "PAGE_CODEC_LIMIT");
        assert_eq!(encoders.sessions(), 0);
        assert_eq!(encoders.usage().calls, 1);
        assert_eq!(encoders.usage().failures, 1);
        assert_eq!(encoders.usage().input_bytes, 0);
        assert_eq!(runtime.memory_snapshot().sessions.used, 0);
    }

    #[test]
    fn shared_budget_rejects_before_factory_and_retry_succeeds_after_release() {
        let registry = Arc::new(PageCodecRegistry::with_builtins());
        let runtime =
            PageCodecRuntime::new(registry, SharedMemoryBudget::new(9 * 1024 * 1024)).unwrap();
        let mut first = PageCodecEncoderPool::with_runtime(runtime.clone());
        let mut second = PageCodecEncoderPool::with_runtime(runtime.clone());
        let input = vec![5; 64 * 1024];
        first
            .encode(
                PageCodecKey::zstd_level1(),
                &input,
                input.len(),
                input.len() * 2,
            )
            .unwrap();
        let error = second
            .encode(
                PageCodecKey::zstd_level1(),
                &input,
                input.len(),
                input.len() * 2,
            )
            .unwrap_err();
        assert_eq!(error.code, "PAGE_CODEC_MEMORY_LIMIT");
        assert!(error.retryable);
        assert_eq!(second.sessions(), 0);
        drop(first);
        second
            .encode(
                PageCodecKey::zstd_level1(),
                &input,
                input.len(),
                input.len() * 2,
            )
            .unwrap();
        assert_eq!(runtime.memory_snapshot().rejections, 1);
        drop(second);
        assert_eq!(runtime.memory_snapshot().sessions.used, 0);
    }

    #[test]
    fn concurrent_pools_share_one_hard_limit_and_release_every_token() {
        const WORKERS: usize = 4;
        const PAGE_BYTES: usize = 4096;
        let per_session = 8 * 1024 * 1024 + 4 * PAGE_BYTES;
        let runtime =
            PageCodecRuntime::with_builtins(SharedMemoryBudget::new(WORKERS * per_session))
                .unwrap();
        let barrier = Arc::new(Barrier::new(WORKERS + 1));
        let (ready_tx, ready_rx) = mpsc::channel();
        let mut workers = Vec::new();
        for _ in 0..WORKERS {
            let runtime = runtime.clone();
            let barrier = barrier.clone();
            let ready = ready_tx.clone();
            workers.push(thread::spawn(move || {
                let mut pool = PageCodecEncoderPool::with_runtime(runtime);
                pool.encode(
                    PageCodecKey::zstd_level1(),
                    &vec![7; PAGE_BYTES],
                    PAGE_BYTES,
                    PAGE_BYTES * 2,
                )
                .unwrap();
                ready.send(()).unwrap();
                barrier.wait();
                drop(pool);
            }));
        }
        drop(ready_tx);
        for _ in 0..WORKERS {
            ready_rx.recv().unwrap();
        }
        let active = runtime.memory_snapshot();
        assert_eq!(active.sessions.used, active.sessions.limit);
        assert_eq!(active.sessions.peak, active.sessions.limit);
        assert_eq!(active.rejections, 0);
        barrier.wait();
        for worker in workers {
            worker.join().unwrap();
        }
        assert_eq!(runtime.memory_snapshot().sessions.used, 0);
    }

    #[derive(Debug)]
    struct LyingCodec;

    #[derive(Debug)]
    struct LyingSession;

    #[derive(Debug)]
    struct PanickingCodec;

    #[derive(Debug)]
    struct PanickingSession;

    #[derive(Debug)]
    struct FactoryFailureCodec;

    #[derive(Debug)]
    struct OutputOverrunCodec;

    #[derive(Debug)]
    struct OutputOverrunSession;

    impl PageCodec for LyingCodec {
        fn key(&self) -> PageCodecKey {
            PageCodecKey::new(crate::FIRST_EXTENSION_CODEC_ID, 1)
        }

        fn name(&self) -> &'static str {
            "lying_memory_test"
        }

        fn maximum_encoded_bytes(&self, decoded_bytes: usize) -> Result<usize> {
            Ok(decoded_bytes)
        }

        fn encoder_session_memory_bound(&self, _: usize) -> Result<usize> {
            Ok(64)
        }

        fn decoder_session_memory_bound(&self, _: usize) -> Result<usize> {
            Ok(64)
        }

        fn encoder(&self) -> Result<Box<dyn PageCodecEncoder>> {
            Ok(Box::new(LyingSession))
        }

        fn decoder(&self) -> Result<Box<dyn PageCodecDecoder>> {
            Ok(Box::new(LyingSession))
        }
    }

    impl PageCodecEncoder for LyingSession {
        fn encode_into(&mut self, decoded: &[u8], encoded: &mut Vec<u8>) -> Result<()> {
            encoded.extend_from_slice(decoded);
            Ok(())
        }

        fn retained_memory_bytes(&mut self) -> usize {
            65
        }
    }

    impl PageCodecDecoder for LyingSession {
        fn decode_into(&mut self, encoded: &[u8], _: usize, decoded: &mut Vec<u8>) -> Result<()> {
            decoded.extend_from_slice(encoded);
            Ok(())
        }

        fn retained_memory_bytes(&mut self) -> usize {
            65
        }
    }

    impl PageCodec for PanickingCodec {
        fn key(&self) -> PageCodecKey {
            PageCodecKey::new(crate::FIRST_EXTENSION_CODEC_ID + 1, 1)
        }

        fn name(&self) -> &'static str {
            "panicking_memory_test"
        }

        fn maximum_encoded_bytes(&self, decoded_bytes: usize) -> Result<usize> {
            Ok(decoded_bytes)
        }

        fn encoder_session_memory_bound(&self, _: usize) -> Result<usize> {
            Ok(64)
        }

        fn decoder_session_memory_bound(&self, _: usize) -> Result<usize> {
            Ok(64)
        }

        fn encoder(&self) -> Result<Box<dyn PageCodecEncoder>> {
            Ok(Box::new(PanickingSession))
        }

        fn decoder(&self) -> Result<Box<dyn PageCodecDecoder>> {
            Ok(Box::new(PanickingSession))
        }
    }

    impl PageCodecEncoder for PanickingSession {
        fn encode_into(&mut self, _: &[u8], _: &mut Vec<u8>) -> Result<()> {
            panic!("injected codec panic")
        }

        fn retained_memory_bytes(&mut self) -> usize {
            64
        }
    }

    impl PageCodecDecoder for PanickingSession {
        fn decode_into(&mut self, _: &[u8], _: usize, _: &mut Vec<u8>) -> Result<()> {
            panic!("injected codec panic")
        }

        fn retained_memory_bytes(&mut self) -> usize {
            64
        }
    }

    impl PageCodec for FactoryFailureCodec {
        fn key(&self) -> PageCodecKey {
            PageCodecKey::new(crate::FIRST_EXTENSION_CODEC_ID + 2, 1)
        }

        fn name(&self) -> &'static str {
            "factory_failure_test"
        }

        fn maximum_encoded_bytes(&self, decoded_bytes: usize) -> Result<usize> {
            Ok(decoded_bytes)
        }

        fn encoder_session_memory_bound(&self, _: usize) -> Result<usize> {
            Ok(64)
        }

        fn decoder_session_memory_bound(&self, _: usize) -> Result<usize> {
            Ok(64)
        }

        fn encoder(&self) -> Result<Box<dyn PageCodecEncoder>> {
            Err(StableError::new(
                "PAGE_CODEC_FACTORY_FAILURE",
                "injected encoder factory failure",
            ))
        }

        fn decoder(&self) -> Result<Box<dyn PageCodecDecoder>> {
            Err(StableError::new(
                "PAGE_CODEC_FACTORY_FAILURE",
                "injected decoder factory failure",
            ))
        }
    }

    impl PageCodec for OutputOverrunCodec {
        fn key(&self) -> PageCodecKey {
            PageCodecKey::new(crate::FIRST_EXTENSION_CODEC_ID + 3, 1)
        }

        fn name(&self) -> &'static str {
            "output_overrun_test"
        }

        fn maximum_encoded_bytes(&self, decoded_bytes: usize) -> Result<usize> {
            Ok(decoded_bytes)
        }

        fn encoder_session_memory_bound(&self, _: usize) -> Result<usize> {
            Ok(64)
        }

        fn decoder_session_memory_bound(&self, _: usize) -> Result<usize> {
            Ok(64)
        }

        fn encoder(&self) -> Result<Box<dyn PageCodecEncoder>> {
            Ok(Box::new(OutputOverrunSession))
        }

        fn decoder(&self) -> Result<Box<dyn PageCodecDecoder>> {
            Ok(Box::new(OutputOverrunSession))
        }
    }

    impl PageCodecEncoder for OutputOverrunSession {
        fn encode_into(&mut self, decoded: &[u8], encoded: &mut Vec<u8>) -> Result<()> {
            encoded.reserve(1024);
            encoded.extend_from_slice(decoded);
            Ok(())
        }

        fn retained_memory_bytes(&mut self) -> usize {
            64
        }
    }

    impl PageCodecDecoder for OutputOverrunSession {
        fn decode_into(&mut self, encoded: &[u8], _: usize, decoded: &mut Vec<u8>) -> Result<()> {
            decoded.reserve(1024);
            decoded.extend_from_slice(encoded);
            Ok(())
        }

        fn retained_memory_bytes(&mut self) -> usize {
            64
        }
    }

    #[test]
    fn lying_memory_contract_fails_closed_and_drops_the_session() {
        let mut registry = PageCodecRegistry::new();
        registry.register(Arc::new(LyingCodec)).unwrap();
        let runtime =
            PageCodecRuntime::new(Arc::new(registry), SharedMemoryBudget::new(1024)).unwrap();
        let mut encoders = PageCodecEncoderPool::with_runtime(runtime.clone());
        let error = encoders
            .encode(
                PageCodecKey::new(crate::FIRST_EXTENSION_CODEC_ID, 1),
                b"contract",
                8,
                8,
            )
            .unwrap_err();
        assert_eq!(error.code, "PAGE_CODEC_MEMORY_CONTRACT");
        assert_eq!(encoders.sessions(), 0);
        let snapshot = runtime.memory_snapshot();
        assert_eq!(snapshot.sessions.used, 0);
        assert_eq!(snapshot.contract_failures, 1);
    }

    #[test]
    fn growing_session_reserves_only_the_checked_delta() {
        let runtime =
            PageCodecRuntime::with_builtins(SharedMemoryBudget::new(16 * 1024 * 1024)).unwrap();
        let mut encoders = PageCodecEncoderPool::with_runtime(runtime.clone());
        encoders
            .encode(PageCodecKey::zstd_level1(), b"a", 1, 128)
            .unwrap();
        let first = runtime.memory_snapshot();
        let larger = vec![3; 64 * 1024];
        encoders
            .encode(PageCodecKey::zstd_level1(), &larger, 64 * 1024, 128 * 1024)
            .unwrap();
        let grown = runtime.memory_snapshot();
        assert_eq!(first.reservations, 1);
        assert_eq!(grown.reservations, 2);
        assert_eq!(grown.sessions.used, 8 * 1024 * 1024 + 4 * 64 * 1024);
        drop(encoders);
        assert_eq!(runtime.memory_snapshot().sessions.used, 0);
    }

    #[test]
    fn factory_failures_release_preallocated_session_memory() {
        let mut registry = PageCodecRegistry::new();
        registry.register(Arc::new(FactoryFailureCodec)).unwrap();
        let runtime =
            PageCodecRuntime::new(Arc::new(registry), SharedMemoryBudget::new(1024)).unwrap();
        let key = PageCodecKey::new(crate::FIRST_EXTENSION_CODEC_ID + 2, 1);
        let mut encoders = PageCodecEncoderPool::with_runtime(runtime.clone());
        let mut decoders = PageCodecDecoderPool::with_runtime(runtime.clone());

        assert_eq!(
            encoders.prepare(key, 8).unwrap_err().code,
            "PAGE_CODEC_FACTORY_FAILURE"
        );
        assert_eq!(runtime.memory_snapshot().sessions.used, 0);
        assert_eq!(
            decoders.prepare(key, 8).unwrap_err().code,
            "PAGE_CODEC_FACTORY_FAILURE"
        );
        let memory = runtime.memory_snapshot();
        assert_eq!(memory.sessions.used, 0);
        assert_eq!(memory.reservations, 2);
    }

    #[test]
    fn output_capacity_overrun_is_a_contract_failure_and_drops_sessions() {
        let mut registry = PageCodecRegistry::new();
        registry.register(Arc::new(OutputOverrunCodec)).unwrap();
        let runtime =
            PageCodecRuntime::new(Arc::new(registry), SharedMemoryBudget::new(1024)).unwrap();
        let key = PageCodecKey::new(crate::FIRST_EXTENSION_CODEC_ID + 3, 1);
        let mut encoders = PageCodecEncoderPool::with_runtime(runtime.clone());
        let mut decoders = PageCodecDecoderPool::with_runtime(runtime.clone());

        assert_eq!(
            encoders.encode(key, b"contract", 8, 8).unwrap_err().code,
            "PAGE_CODEC_MEMORY_CONTRACT"
        );
        assert_eq!(encoders.sessions(), 0);
        assert_eq!(runtime.memory_snapshot().sessions.used, 0);
        assert_eq!(
            decoders.decode(key, b"contract", 8, 8, 1).unwrap_err().code,
            "PAGE_CODEC_MEMORY_CONTRACT"
        );
        assert_eq!(decoders.sessions(), 0);
        let memory = runtime.memory_snapshot();
        assert_eq!(memory.sessions.used, 0);
        assert_eq!(memory.contract_failures, 2);
    }

    #[test]
    fn codec_unwind_releases_session_memory_when_the_pool_is_dropped() {
        let mut registry = PageCodecRegistry::new();
        registry.register(Arc::new(PanickingCodec)).unwrap();
        let runtime =
            PageCodecRuntime::new(Arc::new(registry), SharedMemoryBudget::new(1024)).unwrap();
        let mut pool = PageCodecEncoderPool::with_runtime(runtime.clone());
        let result = catch_unwind(AssertUnwindSafe(|| {
            let _ = pool.encode(
                PageCodecKey::new(crate::FIRST_EXTENSION_CODEC_ID + 1, 1),
                b"panic",
                5,
                5,
            );
        }));
        assert!(result.is_err());
        assert_eq!(runtime.memory_snapshot().sessions.used, 64);
        drop(pool);
        assert_eq!(runtime.memory_snapshot().sessions.used, 0);
    }
}
