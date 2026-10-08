//! Fixed-size, caller-owned diagnostic marks; no I/O or resource policy.
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CaptureError {
    Full,
    NonMonotonic,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PhaseMark<S: Copy> {
    pub label: &'static str,
    /// Includes all previous observation overhead, never subtracted from work.
    pub elapsed: Duration,
    pub capture_elapsed: Duration,
    pub snapshot: S,
}

#[derive(Debug)]
pub struct PhaseTimeline<S: Copy, const N: usize> {
    origin: Instant,
    entries: [Option<PhaseMark<S>>; N],
    len: usize,
}

impl<S: Copy, const N: usize> Default for PhaseTimeline<S, N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S: Copy, const N: usize> PhaseTimeline<S, N> {
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
            entries: [None; N],
            len: 0,
        }
    }

    pub fn marks(&self) -> impl Iterator<Item = &PhaseMark<S>> {
        self.entries[..self.len].iter().flatten()
    }

    pub fn capture(
        &mut self,
        label: &'static str,
        snapshot: impl FnOnce() -> S,
    ) -> Result<(), CaptureError> {
        self.capture_with(label, snapshot, Instant::now)
    }

    fn capture_with(
        &mut self,
        label: &'static str,
        snapshot: impl FnOnce() -> S,
        mut clock: impl FnMut() -> Instant,
    ) -> Result<(), CaptureError> {
        if self.len == N {
            return Err(CaptureError::Full);
        }
        let start = clock();
        let since_origin = start
            .checked_duration_since(self.origin)
            .ok_or(CaptureError::NonMonotonic)?;
        let last = self
            .len
            .checked_sub(1)
            .and_then(|index| self.entries[index]);
        if last.is_some_and(|last| since_origin < last.elapsed) {
            return Err(CaptureError::NonMonotonic);
        }
        let snapshot = snapshot();
        let end = clock();
        let capture_elapsed = end
            .checked_duration_since(start)
            .ok_or(CaptureError::NonMonotonic)?;
        let elapsed = end
            .checked_duration_since(self.origin)
            .ok_or(CaptureError::NonMonotonic)?;
        self.entries[self.len] = Some(PhaseMark {
            label,
            elapsed,
            capture_elapsed,
            snapshot,
        });
        self.len += 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
