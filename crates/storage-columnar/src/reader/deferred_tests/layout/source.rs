//! Only the opening window is budgeted here; data and mappings are fixtures.
use super::mapping::Plan;
use super::*;
use cognivium_common::{MemoryReservation, SharedMemoryBudget};

struct OpenWindow {
    bytes: Vec<u8>,
    range: std::ops::Range<u64>,
    _memory: MemoryReservation,
}

pub(super) struct TransposedSource {
    pub physical: Arc<CountingSource>,
    pub plan: Plan,
    window: Mutex<Option<OpenWindow>>,
}

impl std::fmt::Debug for TransposedSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExperimentalTransposedSource")
            .field("plan", &self.plan)
            .finish_non_exhaustive()
    }
}

impl TransposedSource {
    pub fn new(
        bytes: &[u8],
        plan: Plan,
        window_bytes: usize,
        parent: &SharedMemoryBudget,
    ) -> Result<Self> {
        if window_bytes == 0 {
            return Err(StableError::new("EXPERIMENT_WINDOW", "window is empty"));
        }
        let reservation = parent.reserve(window_bytes)?;
        let mut window = Vec::new();
        window
            .try_reserve_exact(window_bytes)
            .map_err(|_| StableError::new("EXPERIMENT_WINDOW", "window allocation failed"))?;
        if window.capacity() != window_bytes {
            return Err(StableError::new(
                "EXPERIMENT_WINDOW",
                "window capacity differs from its prepaid size",
            ));
        }
        window.resize(window_bytes, 0);
        let physical = Arc::new(CountingSource::new(plan.transpose(bytes)));
        Ok(Self {
            physical,
            plan,
            window: Mutex::new(Some(OpenWindow {
                bytes: window,
                range: 0..0,
                _memory: reservation,
            })),
        })
    }

    pub fn retire_open_window(&self) {
        self.window.lock().unwrap().take();
    }

    fn metadata_read(&self, mut offset: u64, mut output: &mut [u8]) -> std::io::Result<()> {
        let mut state = self
            .window
            .lock()
            .map_err(|_| Error::other("window poisoned"))?;
        let Some(window) = state.as_mut() else {
            return self.physical.read_exact_at(offset, output);
        };
        let quantum = window.bytes.len() as u64;
        while !output.is_empty() {
            if !window.range.contains(&offset) {
                let relative = offset - self.plan.metadata_start;
                let start = self.plan.metadata_start + relative / quantum * quantum;
                let length = quantum.min(self.plan.length - start) as usize;
                self.physical
                    .read_exact_at(start, &mut window.bytes[..length])?;
                window.range = start..start + length as u64;
            }
            let start = (offset - window.range.start) as usize;
            let count = output.len().min((window.range.end - offset) as usize);
            output[..count].copy_from_slice(&window.bytes[start..start + count]);
            offset += count as u64;
            output = &mut output[count..];
        }
        Ok(())
    }
}

impl ByteSource for TransposedSource {
    fn len(&self) -> u64 {
        self.plan.length
    }

    fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()> {
        self.plan.visit(offset, buffer.len(), |piece| {
            let start = (piece.logical - offset) as usize;
            let output = &mut buffer[start..start + piece.length];
            if piece.metadata {
                self.metadata_read(piece.physical, output)
            } else {
                self.physical.read_exact_at(piece.physical, output)
            }
        })
    }

    fn usage(&self) -> ByteSourceUsage {
        self.physical.usage()
    }
}
