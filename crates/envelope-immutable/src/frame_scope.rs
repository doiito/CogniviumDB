//! Bounded plaintext reuse within one operation on an immutable reader.
use std::fmt;
use std::io;
use std::sync::Mutex;

use cognivium_common::MemoryReservation;
use zeroize::Zeroizing;

use crate::{CHUNK_BYTES, EncryptedReader, PhysicalReadAt, limit};

/// Maximum retained frames for one temporary operation; never a reader cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameReadScopePolicy {
    SingleFrame,
    TwoFrames,
}

impl FrameReadScopePolicy {
    const fn frames(self) -> usize {
        match self {
            Self::SingleFrame => 1,
            Self::TwoFrames => 2,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Plan {
    capacity: usize,
    frames: usize,
    charge: usize,
}

impl Plan {
    fn new(
        logical_bytes: u64,
        policy: FrameReadScopePolicy,
        owner_bytes: usize,
    ) -> io::Result<Self> {
        let capacity = logical_bytes.min(CHUNK_BYTES as u64) as usize;
        let frames = logical_bytes
            .div_ceil(CHUNK_BYTES as u64)
            .min(policy.frames() as u64) as usize;
        let charge = capacity
            .checked_mul(frames)
            .and_then(|bytes| bytes.checked_add(owner_bytes))
            .ok_or_else(limit)?;
        Ok(Self {
            capacity,
            frames,
            charge,
        })
    }
}

/// Quote all frame buffers plus caller-owned heap storage for the scope view.
/// Stack owners may quote zero owner bytes. Boxed adapters must include their
/// actual container size and use their original read-memory admission domain.
pub fn maximum_frame_scope_memory_bytes(
    logical_bytes: u64,
    policy: FrameReadScopePolicy,
    owner_bytes: usize,
) -> io::Result<usize> {
    Ok(Plan::new(logical_bytes, policy, owner_bytes)?.charge)
}

struct Slot {
    base: Option<u64>,
    valid: usize,
    bytes: Zeroizing<Vec<u8>>,
}

impl Slot {
    fn empty() -> Self {
        Self {
            base: None,
            valid: 0,
            bytes: Zeroizing::new(Vec::new()),
        }
    }

    fn invalidate(&mut self) {
        self.bytes.fill(0);
        self.base = None;
        self.valid = 0;
    }
}

struct State {
    slots: [Slot; 2],
    last_used: usize,
}

impl State {
    fn invalidate(&mut self) {
        for slot in &mut self.slots {
            slot.invalidate();
        }
    }
}

/// An operation-local view of one immutable reader, with admitted frame reuse.
///
/// Every miss uses the original reader and authenticates a complete logical
/// frame. Hits may reuse that verified plaintext only during this scope. Drop
/// the scope before returning a long-lived reader or starting a new operation.
/// The original EncryptedReader continues to authenticate each request.
pub struct EncryptedFrameReadScope<'a, R: PhysicalReadAt> {
    // Drop buffers before refunding the original reservation.
    state: Mutex<State>,
    reader: &'a EncryptedReader<R>,
    plan: Plan,
    policy: FrameReadScopePolicy,
    _memory: MemoryReservation,
}

impl<R: PhysicalReadAt> fmt::Debug for EncryptedFrameReadScope<'_, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptedFrameReadScope")
            .field("logical_bytes", &self.reader.len())
            .field("policy", &self.policy)
            .field("allocated_frames", &self.plan.frames)
            .field("frame_capacity", &self.plan.capacity)
            .finish_non_exhaustive()
    }
}

impl<R: PhysicalReadAt> EncryptedReader<R> {
    /// Borrow an operation-local view after the caller admits its exact quote.
    /// No source reads or KMS operations occur during construction. Admission
    /// failure must not be hidden by choosing a smaller policy or a new parent.
    pub fn frame_read_scope(
        &self,
        policy: FrameReadScopePolicy,
        owner_bytes: usize,
        memory: MemoryReservation,
    ) -> io::Result<EncryptedFrameReadScope<'_, R>> {
        let plan = Plan::new(self.len(), policy, owner_bytes)?;
        if memory.bytes() < plan.charge {
            return Err(limit());
        }
        let mut slots = [Slot::empty(), Slot::empty()];
        for slot in &mut slots[..plan.frames] {
            slot.bytes
                .try_reserve_exact(plan.capacity)
                .map_err(|_| io::Error::other("encrypted read scope allocation failed"))?;
            if slot.bytes.capacity() != plan.capacity {
                return Err(io::Error::other(
                    "encrypted read scope capacity differs from admission",
                ));
            }
            slot.bytes.resize(plan.capacity, 0);
        }
        Ok(EncryptedFrameReadScope {
            state: Mutex::new(State {
                slots,
                last_used: 0,
            }),
            reader: self,
            plan,
            policy,
            _memory: memory,
        })
    }
}

impl<R: PhysicalReadAt> EncryptedFrameReadScope<'_, R> {
    pub fn len(&self) -> u64 {
        self.reader.len()
    }

    pub fn is_empty(&self) -> bool {
        self.reader.is_empty()
    }

    /// Returns only complete output; any failure zeroes the entire caller buffer.
    pub fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let result = self.read_inner(offset, output);
        if result.is_err() {
            output.fill(0);
        }
        result
    }

    fn read_inner(&self, offset: u64, mut output: &mut [u8]) -> io::Result<()> {
        let length = u64::try_from(output.len()).map_err(|_| limit())?;
        if offset
            .checked_add(length)
            .is_none_or(|end| end > self.reader.len())
        {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "encrypted read scope exceeds logical length",
            ));
        }
        if output.is_empty() {
            return Ok(());
        }
        let mut state = match self.state.lock() {
            Ok(state) => state,
            Err(poisoned) => {
                poisoned.into_inner().invalidate();
                return Err(io::Error::other("encrypted read scope lock is poisoned"));
            }
        };
        let mut position = offset;
        while !output.is_empty() {
            let base = position / CHUNK_BYTES as u64 * CHUNK_BYTES as u64;
            let length = (self.reader.len() - base).min(CHUNK_BYTES as u64) as usize;
            let cached = state.slots[..self.plan.frames]
                .iter()
                .position(|slot| slot.base == Some(base));
            let index = if let Some(index) = cached {
                index
            } else {
                let index = state.slots[..self.plan.frames]
                    .iter()
                    .position(|slot| slot.base.is_none())
                    .unwrap_or_else(|| {
                        if self.plan.frames == 1 {
                            0
                        } else {
                            1 - state.last_used
                        }
                    });
                let result = {
                    let slot = &mut state.slots[index];
                    slot.invalidate();
                    self.reader.read_exact_at(base, &mut slot.bytes[..length])
                };
                if let Err(error) = result {
                    state.invalidate();
                    return Err(error);
                }
                state.slots[index].base = Some(base);
                state.slots[index].valid = length;
                index
            };
            state.last_used = index;
            let slot = &state.slots[index];
            let begin = (position - base) as usize;
            let count = output.len().min(slot.valid - begin);
            output[..count].copy_from_slice(&slot.bytes[begin..begin + count]);
            output = &mut output[count..];
            position += count as u64;
        }
        Ok(())
    }
}

#[cfg(all(test, unix))]
mod tests;
