use super::*;
use cognivium_common::MemoryReservation;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

#[derive(Debug)]
pub(crate) struct WorkspaceResources {
    pub(crate) limits: EncryptedWorkspaceResourceLimits,
    pub(crate) manifest_bytes: usize,
    deadline: Deadline,
    payload_limit: u64,
    payload: AtomicU64,
    readers: AtomicUsize,
    reads: AtomicUsize,
    fenced: AtomicBool,
    load: ArtifactLoadMemory,
    _memory: MemoryReservation,
}

impl WorkspaceResources {
    pub(super) fn new(
        limits: EncryptedWorkspaceResourceLimits,
        quote: EncryptedWorkspaceResourceQuote,
        deadline: Deadline,
        load: ArtifactLoadMemory,
        memory: MemoryReservation,
    ) -> Arc<Self> {
        Arc::new(Self {
            limits,
            manifest_bytes: quote.manifest_bytes,
            deadline,
            payload_limit: quote.payload_bytes,
            payload: AtomicU64::new(0),
            readers: AtomicUsize::new(0),
            reads: AtomicUsize::new(0),
            fenced: AtomicBool::new(false),
            load,
            _memory: memory,
        })
    }
    pub(crate) fn check(&self) -> Result<()> {
        self.deadline.check()?;
        if self.fenced.load(Ordering::Acquire) {
            return Err(resource_error());
        }
        Ok(())
    }
    pub(crate) fn payload_limit(&self) -> u64 {
        self.payload_limit
    }
    pub(crate) fn deadline(&self) -> Deadline {
        self.deadline
    }
    pub(crate) fn require_reader_capacity(&self, count: usize) -> Result<()> {
        self.check()?;
        if count
            > self
                .limits
                .maximum_live_readers
                .saturating_sub(self.readers.load(Ordering::Acquire))
        {
            return Err(resource_error());
        }
        Ok(())
    }
    pub(crate) fn acquire_reader(
        self: &Arc<Self>,
        allocation: Option<Arc<Allocation>>,
    ) -> Result<ReadLease> {
        self.require_reader_capacity(1)?;
        self.readers
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < self.limits.maximum_live_readers).then_some(n + 1)
            })
            .map_err(|_| resource_error())?;
        let memory = match self.load.budget().reserve(reader_memory_bytes()) {
            Ok(memory) => memory,
            Err(e) => {
                self.readers.fetch_sub(1, Ordering::AcqRel);
                return Err(e);
            }
        };
        Ok(ReadLease {
            resources: self.clone(),
            _allocation: allocation,
            _memory: Some(memory),
        })
    }
    pub(crate) fn allocate(self: &Arc<Self>, maximum: u64) -> Result<Arc<Allocation>> {
        self.check()?;
        self.payload
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                n.checked_add(maximum)
                    .filter(|total| *total <= self.payload_limit)
            })
            .map_err(|_| resource_error())?;
        let memory = match self.load.budget().reserve(allocation_memory_bytes()) {
            Ok(memory) => memory,
            Err(e) => {
                self.payload.fetch_sub(maximum, Ordering::AcqRel);
                return Err(e);
            }
        };
        Ok(Arc::new(Allocation {
            resources: self.clone(),
            bytes: AtomicU64::new(maximum),
            _memory: Some(memory),
        }))
    }
    pub(crate) fn emission(self: &Arc<Self>) -> EmissionFence {
        EmissionFence {
            resources: self.clone(),
            completed: false,
        }
    }
}

#[derive(Debug)]
pub(crate) struct Allocation {
    resources: Arc<WorkspaceResources>,
    bytes: AtomicU64,
    _memory: Option<MemoryReservation>,
}
impl Allocation {
    pub(crate) fn shrink(&self, bytes: u64) -> Result<()> {
        let before = self.bytes.load(Ordering::Acquire);
        if bytes > before {
            return Err(resource_error());
        }
        self.bytes.store(bytes, Ordering::Release);
        self.resources
            .payload
            .fetch_sub(before - bytes, Ordering::AcqRel);
        Ok(())
    }
}
impl Drop for Allocation {
    fn drop(&mut self) {
        self._memory.take();
        self.resources
            .payload
            .fetch_sub(self.bytes.load(Ordering::Acquire), Ordering::AcqRel);
    }
}

#[derive(Debug)]
pub(crate) struct ReadLease {
    resources: Arc<WorkspaceResources>,
    _allocation: Option<Arc<Allocation>>,
    _memory: Option<MemoryReservation>,
}
impl ReadLease {
    pub(crate) fn read(&self) -> std::io::Result<ActiveRead<'_>> {
        // The completed provider uses its current query scope; only this memory
        // concurrency limit survives the original bounded open deadline.
        self.resources
            .reads
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < self.resources.limits.maximum_live_readers).then_some(n + 1)
            })
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::WouldBlock, resource_error()))?;
        Ok(ActiveRead(&self.resources.reads))
    }
}
impl Drop for ReadLease {
    fn drop(&mut self) {
        self._allocation.take();
        self._memory.take();
        self.resources.readers.fetch_sub(1, Ordering::AcqRel);
    }
}
pub(crate) struct ActiveRead<'a>(&'a AtomicUsize);
impl Drop for ActiveRead<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

pub(crate) struct EmissionFence {
    resources: Arc<WorkspaceResources>,
    pub(crate) completed: bool,
}
impl Drop for EmissionFence {
    fn drop(&mut self) {
        if !self.completed {
            self.resources.fenced.store(true, Ordering::Release);
        }
    }
}

pub(super) fn reader_memory_bytes() -> usize {
    std::mem::size_of::<ReadLease>()
        + std::mem::size_of::<EncryptedArtifactByteSource>()
        + std::mem::size_of::<crate::file_source::GovernedArtifactSource>()
        + 6 * std::mem::size_of::<usize>()
        + 512
}
pub(super) fn allocation_memory_bytes() -> usize {
    std::mem::size_of::<Allocation>() + 2 * std::mem::size_of::<usize>()
}
fn resource_error() -> StableError {
    error(
        "ARTIFACT_WORKSPACE_RESOURCE_LIMIT",
        "bound encrypted workspace resource limit reached",
    )
}
