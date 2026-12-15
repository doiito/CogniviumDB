#![forbid(unsafe_code)]

pub mod cache;
pub mod catalog_scan;
pub mod checksum;
pub mod closed_ranges;
pub mod database_format;
pub mod io_errors;
pub mod ordinal_proof;
pub mod positioned_io;
pub mod publication;
pub mod range_watermark;
pub mod read_observer;
pub mod stream_io;

mod memory;
mod shared_budget;
pub use memory::{MemoryReservation, MemoryUsage, Retained, SharedMemoryBudget};
pub use shared_budget::{ResourceBudgetSnapshot, SharedResourceBudget};
mod exclusive;
pub use exclusive::{ExclusiveGate, ExclusivePermit};

use std::fmt;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, Error, Serialize, Deserialize, PartialEq, Eq)]
#[error("{code}: {message}")]
pub struct StableError {
    pub code: String,
    pub message: String,
    pub retryable: bool,
}

impl StableError {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            retryable: false,
        }
    }
}

pub type Result<T> = std::result::Result<T, StableError>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Deadline {
    expires_at: Option<Instant>,
}

impl PartialOrd for Deadline {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Deadline {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match (self.expires_at, other.expires_at) {
            (Some(left), Some(right)) => left.cmp(&right),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        }
    }
}

impl fmt::Debug for Deadline {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Deadline")
            .field("remaining", &self.expires_at.map(|_| self.remaining()))
            .finish()
    }
}

impl Deadline {
    /// Preserve an already captured monotonic endpoint without renewing it.
    pub const fn at(expires_at: Instant) -> Self {
        Self {
            expires_at: Some(expires_at),
        }
    }

    pub fn after(duration: Duration) -> Self {
        Self {
            expires_at: Some(Instant::now() + duration),
        }
    }

    /// Creates a deadline which never expires.
    ///
    /// This is for synchronous lifecycle work without a caller deadline. It
    /// must not be substituted for a request or background-job deadline.
    pub const fn unbounded() -> Self {
        Self { expires_at: None }
    }

    pub fn remaining(self) -> Duration {
        self.expires_at.map_or(Duration::MAX, |expires_at| {
            expires_at.saturating_duration_since(Instant::now())
        })
    }

    /// Returns whether this deadline is no later than `earliest + slack`.
    ///
    /// This compares monotonic instants directly, so scheduler decisions do not
    /// drift while iterating over a set of deadlines.
    /// Two unbounded deadlines share the same upper endpoint; an unbounded
    /// deadline is never within a finite window, even with maximum slack.
    pub fn expires_within(self, earliest: Self, slack: Duration) -> bool {
        match (self.expires_at, earliest.expires_at) {
            (Some(expires_at), Some(earliest)) => {
                expires_at.saturating_duration_since(earliest) <= slack
            }
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => true,
        }
    }

    pub fn check(self) -> Result<()> {
        if self.expires_at.is_some() && self.remaining().is_zero() {
            Err(StableError::new(
                "DEADLINE_EXCEEDED",
                "request deadline exceeded",
            ))
        } else {
            Ok(())
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Digest {
    pub algorithm: String,
    pub value: String,
}

impl Digest {
    /// Opt-in strict fields for configuration contracts; ordinary wire users
    /// retain the existing Deserialize implementation.
    pub fn deserialize_strict<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Fields {
            algorithm: String,
            value: String,
        }
        let fields = Fields::deserialize(deserializer)?;
        Ok(Self {
            algorithm: fields.algorithm,
            value: fields.value,
        })
    }

    pub fn blake3(bytes: &[u8]) -> Self {
        Self {
            algorithm: "blake3".into(),
            value: blake3::hash(bytes).to_hex().to_string(),
        }
    }

    pub fn from_blake3_bytes(bytes: [u8; 32]) -> Self {
        Self {
            algorithm: "blake3".into(),
            value: bytes.iter().map(|byte| format!("{byte:02x}")).collect(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ResourceBudget {
    remaining_candidates: usize,
    remaining_io_bytes: u64,
    deadline: Deadline,
}

impl ResourceBudget {
    pub fn new(candidates: usize, io_bytes: u64, deadline: Deadline) -> Self {
        Self {
            remaining_candidates: candidates,
            remaining_io_bytes: io_bytes,
            deadline,
        }
    }

    pub fn consume_candidates(&mut self, count: usize) -> Result<()> {
        self.deadline.check()?;
        self.remaining_candidates = self
            .remaining_candidates
            .checked_sub(count)
            .ok_or_else(|| StableError::new("BUDGET_EXCEEDED", "candidate budget exceeded"))?;
        Ok(())
    }

    /// Returns the candidate allowance without reserving or consuming it.
    pub const fn remaining_candidates(&self) -> usize {
        self.remaining_candidates
    }

    /// Checks a necessary work allowance without reserving or consuming it.
    /// Actual work must still be charged; success is not an admission lease.
    pub fn ensure_candidates(&self, count: usize) -> Result<()> {
        self.deadline.check()?;
        if count > self.remaining_candidates {
            return Err(StableError::new(
                "BUDGET_EXCEEDED",
                "candidate budget exceeded",
            ));
        }
        Ok(())
    }

    /// Checks the shared absolute deadline without consuming either budget.
    pub fn check_deadline(&self) -> Result<()> {
        self.deadline.check()
    }

    /// Returns the shared absolute deadline without extending its window.
    /// Resource adapters use this to bound blocking admission on the same
    /// deadline as the work that follows.
    pub const fn deadline(&self) -> Deadline {
        self.deadline
    }

    /// Applies an additional ceiling without renewing an existing deadline or
    /// replenishing work/I/O. Useful when a public request further tightens a
    /// cumulative caller budget.
    pub fn tighten_deadline(&mut self, ceiling: Deadline) {
        self.deadline = self.deadline.min(ceiling);
    }

    pub fn consume_io(&mut self, bytes: u64) -> Result<()> {
        self.deadline.check()?;
        self.remaining_io_bytes = self
            .remaining_io_bytes
            .checked_sub(bytes)
            .ok_or_else(|| StableError::new("BUDGET_EXCEEDED", "I/O budget exceeded"))?;
        Ok(())
    }

    /// Checks that a complete I/O plan fits without consuming it. Callers use
    /// this before the first operation, then charge actual reads individually.
    pub fn ensure_io(&self, bytes: u64) -> Result<()> {
        self.deadline.check()?;
        if bytes > self.remaining_io_bytes {
            return Err(StableError::new("BUDGET_EXCEEDED", "I/O budget exceeded"));
        }
        Ok(())
    }

    pub const fn remaining_io_bytes(&self) -> u64 {
        self.remaining_io_bytes
    }
}

pub struct Sensitive<T>(T);

impl<T> Sensitive<T> {
    pub fn new(value: T) -> Self {
        Self(value)
    }

    pub fn expose(&self) -> &T {
        &self.0
    }
}

impl<T> fmt::Debug for Sensitive<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Sensitive([REDACTED])")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn digest_is_typed_and_sensitive_debug_is_redacted() {
        assert_eq!(Digest::blake3(b"x").algorithm, "blake3");
        assert_eq!(
            format!("{:?}", Sensitive::new("secret")),
            "Sensitive([REDACTED])"
        );
    }

    #[test]
    fn budget_fails_closed() {
        let mut budget = ResourceBudget::new(1, 10, Deadline::after(Duration::from_secs(1)));
        assert_eq!(budget.remaining_candidates(), 1);
        budget.check_deadline().unwrap();
        assert_eq!(budget.remaining_candidates(), 1);
        budget.consume_candidates(1).unwrap();
        assert_eq!(budget.remaining_candidates(), 0);
        assert!(budget.consume_candidates(1).is_err());
        assert_eq!(budget.remaining_io_bytes(), 10);
        budget.ensure_io(10).unwrap();
        assert_eq!(budget.remaining_io_bytes(), 10);
        assert_eq!(budget.ensure_io(11).unwrap_err().code, "BUDGET_EXCEEDED");
        assert_eq!(budget.remaining_io_bytes(), 10);
        budget.consume_io(7).unwrap();
        assert_eq!(budget.remaining_io_bytes(), 3);
    }

    #[test]
    fn candidate_preflight_is_non_consuming_checked_and_deadline_bound() {
        let mut budget = ResourceBudget::new(7, 13, Deadline::unbounded());
        for count in [0, 1, 7] {
            budget.ensure_candidates(count).unwrap();
            assert_eq!(budget.remaining_candidates(), 7);
            assert_eq!(budget.remaining_io_bytes(), 13);
        }
        for count in [8, usize::MAX] {
            assert_eq!(
                budget.ensure_candidates(count).unwrap_err().code,
                "BUDGET_EXCEEDED"
            );
            assert_eq!(budget.remaining_candidates(), 7);
        }
        budget.consume_candidates(7).unwrap();
        budget.ensure_candidates(0).unwrap();
        assert_eq!(
            budget.ensure_candidates(1).unwrap_err().code,
            "BUDGET_EXCEEDED"
        );
        let maximum = ResourceBudget::new(usize::MAX, 0, Deadline::unbounded());
        maximum.ensure_candidates(usize::MAX).unwrap();
        let expired = ResourceBudget::new(7, 13, Deadline::after(Duration::ZERO));
        assert_eq!(
            expired.ensure_candidates(0).unwrap_err().code,
            "DEADLINE_EXCEEDED"
        );
        assert_eq!(expired.remaining_candidates(), 7);
    }

    #[test]
    fn budget_deadline_tightening_never_renews_or_replenishes() {
        let earlier = Deadline::after(Duration::ZERO);
        let later = Deadline::after(Duration::from_secs(1));
        let mut budget = ResourceBudget::new(3, 4, later);
        budget.tighten_deadline(earlier);
        budget.tighten_deadline(Deadline::unbounded());
        budget.tighten_deadline(later);
        assert_eq!(budget.deadline(), earlier);
        assert_eq!(budget.remaining_candidates(), 3);
        assert_eq!(budget.remaining_io_bytes(), 4);
        assert!(budget.check_deadline().is_err());
    }

    #[test]
    fn deadline_windows_compare_stable_monotonic_instants() {
        let origin = Instant::now();
        let at = |duration| Deadline {
            expires_at: Some(origin + duration),
        };
        let earliest = at(Duration::from_secs(1));
        let nearby = at(Duration::from_millis(1_004));
        let later = at(Duration::from_millis(1_020));
        assert!(earliest < nearby);
        assert!(nearby.expires_within(earliest, Duration::from_millis(5)));
        assert!(!later.expires_within(earliest, Duration::from_millis(5)));
    }

    #[test]
    fn deadline_windows_are_reflexive_including_unbounded() {
        for deadline in [Deadline::after(Duration::ZERO), Deadline::unbounded()] {
            for slack in [Duration::ZERO, Duration::from_millis(5), Duration::MAX] {
                assert!(deadline.expires_within(deadline, slack));
            }
        }
    }

    #[test]
    fn unbounded_deadline_never_expires_and_sorts_last() {
        let finite = Deadline::after(Duration::ZERO);
        let unbounded = Deadline::unbounded();
        assert!(unbounded.check().is_ok());
        assert_eq!(unbounded.remaining(), Duration::MAX);
        assert!(finite.expires_within(unbounded, Duration::ZERO));
        assert!(!unbounded.expires_within(finite, Duration::MAX));
        assert!(unbounded > finite);
    }
}
