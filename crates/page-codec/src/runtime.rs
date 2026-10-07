use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{MemoryReservation, MemoryUsage, Result, SharedMemoryBudget, StableError};
use serde::Serialize;

use crate::{
    CompressionProbe, CompressionProbeKey, CompressionProbeRegistry, PageCodec, PageCodecKey,
    PageCodecRegistry,
};

pub const DEFAULT_ISOLATED_SESSION_MEMORY_BYTES: usize = 512 * 1024 * 1024;

#[derive(Debug)]
struct MemoryCounters {
    budget: SharedMemoryBudget,
    reservations: AtomicU64,
    reserved_bytes: AtomicU64,
    rejections: AtomicU64,
    contract_failures: AtomicU64,
}

#[derive(Debug, Clone)]
pub struct PageCodecRuntime {
    registry: Arc<PageCodecRegistry>,
    probes: Arc<CompressionProbeRegistry>,
    memory: Arc<MemoryCounters>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct PageCodecMemorySnapshot {
    pub sessions: MemoryUsage,
    pub reservations: u64,
    pub reserved_bytes: u64,
    pub rejections: u64,
    pub contract_failures: u64,
}

impl PageCodecRuntime {
    pub fn new(
        registry: Arc<PageCodecRegistry>,
        session_memory: SharedMemoryBudget,
    ) -> Result<Self> {
        Self::new_with_probes(
            registry,
            Arc::new(CompressionProbeRegistry::with_builtins()),
            session_memory,
        )
    }

    pub fn new_with_probes(
        registry: Arc<PageCodecRegistry>,
        probes: Arc<CompressionProbeRegistry>,
        session_memory: SharedMemoryBudget,
    ) -> Result<Self> {
        if session_memory.usage().limit == 0 {
            return Err(memory_limit(
                "page codec session-memory limit must be non-zero",
                false,
            ));
        }
        Ok(Self {
            registry,
            probes,
            memory: Arc::new(MemoryCounters {
                budget: session_memory,
                reservations: AtomicU64::new(0),
                reserved_bytes: AtomicU64::new(0),
                rejections: AtomicU64::new(0),
                contract_failures: AtomicU64::new(0),
            }),
        })
    }

    pub fn with_builtins(session_memory: SharedMemoryBudget) -> Result<Self> {
        Self::new(Arc::new(PageCodecRegistry::with_builtins()), session_memory)
    }

    pub fn isolated(registry: Arc<PageCodecRegistry>) -> Self {
        Self::new(
            registry,
            SharedMemoryBudget::new(DEFAULT_ISOLATED_SESSION_MEMORY_BYTES),
        )
        .expect("fixed isolated page-codec memory policy is valid")
    }

    pub fn isolated_with_builtins() -> Self {
        Self::isolated(Arc::new(PageCodecRegistry::with_builtins()))
    }

    pub fn registry(&self) -> &PageCodecRegistry {
        &self.registry
    }

    pub fn codec(&self, key: PageCodecKey) -> Option<&Arc<dyn PageCodec>> {
        self.registry.codec(key)
    }

    pub fn compression_probes(&self) -> &CompressionProbeRegistry {
        &self.probes
    }

    pub fn compression_probe(
        &self,
        key: CompressionProbeKey,
    ) -> Option<&Arc<dyn CompressionProbe>> {
        self.probes.probe(key)
    }

    /// Returns whether codec-session reservations are charged to `budget`.
    ///
    /// Build and query kernels use this to reject split accounting, where the
    /// caller appears to provide one hard memory cap but codec work is charged
    /// to an unrelated budget.
    pub fn shares_session_memory(&self, budget: &SharedMemoryBudget) -> bool {
        self.memory.budget.shares_account(budget)
    }

    /// Session reservations debit the aggregate parent while retaining their
    /// own smaller cap and session-only accounting. Siblings are not parents.
    pub fn session_memory_charges_to(&self, parent: &SharedMemoryBudget) -> bool {
        self.memory.budget.charges_to(parent)
    }

    pub fn register(&mut self, codec: Arc<dyn PageCodec>) -> Result<()> {
        Arc::get_mut(&mut self.registry)
            .ok_or_else(|| {
                StableError::new(
                    "PAGE_CODEC_RUNTIME_SHARED",
                    "page codec registration must finish before sharing the runtime",
                )
            })?
            .register(codec)
    }

    pub fn register_compression_probe(&mut self, probe: Arc<dyn CompressionProbe>) -> Result<()> {
        Arc::get_mut(&mut self.probes)
            .ok_or_else(|| {
                StableError::new(
                    "PAGE_CODEC_RUNTIME_SHARED",
                    "compression probe registration must finish before sharing the runtime",
                )
            })?
            .register(probe)
    }

    pub fn memory_snapshot(&self) -> PageCodecMemorySnapshot {
        PageCodecMemorySnapshot {
            sessions: self.memory.budget.usage(),
            reservations: self.memory.reservations.load(Ordering::Relaxed),
            reserved_bytes: self.memory.reserved_bytes.load(Ordering::Relaxed),
            rejections: self.memory.rejections.load(Ordering::Relaxed),
            contract_failures: self.memory.contract_failures.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn reserve_session(&self, bytes: usize) -> Result<MemoryReservation> {
        if bytes == 0 || bytes > isize::MAX as usize {
            saturating_add(&self.memory.rejections, 1);
            return Err(memory_limit(
                "page codec session-memory reservation is invalid",
                false,
            ));
        }
        match self.memory.budget.reserve(bytes) {
            Ok(reservation) => {
                saturating_add(&self.memory.reservations, 1);
                saturating_add(&self.memory.reserved_bytes, to_u64(bytes));
                Ok(reservation)
            }
            Err(error) => {
                saturating_add(&self.memory.rejections, 1);
                Err(memory_limit(error.message, error.retryable))
            }
        }
    }

    pub(crate) fn record_contract_failure(&self) {
        saturating_add(&self.memory.contract_failures, 1);
    }
}

fn memory_limit(message: impl Into<String>, retryable: bool) -> StableError {
    StableError {
        code: "PAGE_CODEC_MEMORY_LIMIT".into(),
        message: message.into(),
        retryable,
    }
}

pub(crate) fn memory_contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGE_CODEC_MEMORY_CONTRACT", message)
}

fn to_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

fn saturating_add(counter: &AtomicU64, value: u64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(value))
    });
}

#[cfg(test)]
mod tests {
    use crate::builtins::RawCodec;
    use crate::{CompressionProbe, CompressionProbeKey, FIRST_EXTENSION_PROBE_ID};

    use super::*;

    #[derive(Debug)]
    struct TestProbe;

    impl CompressionProbe for TestProbe {
        fn key(&self) -> CompressionProbeKey {
            CompressionProbeKey::new(FIRST_EXTENSION_PROBE_ID, 1)
        }

        fn name(&self) -> &'static str {
            "runtime_test_probe"
        }

        fn should_attempt(&self, _: &[u8]) -> bool {
            true
        }
    }

    #[test]
    fn sessions_keep_their_cap_and_metrics_while_charging_aggregate_parent_once() {
        let root = SharedMemoryBudget::new(128);
        let sessions = root.child(64);
        let runtime = PageCodecRuntime::with_builtins(sessions.clone()).unwrap();
        assert!(runtime.session_memory_charges_to(&root));
        assert!(runtime.shares_session_memory(&sessions));
        assert!(!runtime.shares_session_memory(&root));
        assert!(!runtime.session_memory_charges_to(&root.child(64)));
        assert!(!runtime.session_memory_charges_to(&SharedMemoryBudget::new(128)));
        let retained = root.reserve(32).unwrap();
        assert_eq!(runtime.memory_snapshot().sessions.used, 0);
        let session = runtime.reserve_session(64).unwrap();
        assert_eq!(root.usage().used, 96);
        assert_eq!(runtime.memory_snapshot().sessions.used, 64);
        assert!(runtime.reserve_session(1).is_err());
        assert_eq!(root.usage().used, 96);
        drop(session);
        assert_eq!(runtime.memory_snapshot().sessions.used, 0);
        assert_eq!(root.usage().used, 32);
        let competing = root.reserve(64).unwrap();
        assert!(runtime.reserve_session(64).is_err());
        assert_eq!(root.usage().used, 96);
        assert_eq!(runtime.memory_snapshot().sessions.used, 0);
        drop(competing);
        drop(retained);
        assert_eq!(root.usage().used, 0);
    }

    #[test]
    fn runtime_rejects_zero_budget_and_registration_after_sharing() {
        assert_eq!(
            PageCodecRuntime::with_builtins(SharedMemoryBudget::new(0))
                .unwrap_err()
                .code,
            "PAGE_CODEC_MEMORY_LIMIT"
        );
        let mut runtime = PageCodecRuntime::isolated_with_builtins();
        let shared = runtime.clone();
        assert_eq!(
            runtime.register(Arc::new(RawCodec)).unwrap_err().code,
            "PAGE_CODEC_RUNTIME_SHARED"
        );
        assert_eq!(
            runtime
                .register_compression_probe(Arc::new(TestProbe))
                .unwrap_err()
                .code,
            "PAGE_CODEC_RUNTIME_SHARED"
        );
        assert_eq!(shared.registry().len(), 3);
        assert_eq!(shared.compression_probes().len(), 1);
    }
}
