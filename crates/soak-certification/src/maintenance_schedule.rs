//! Pure, bounded planning for an ordinary rotation with a dependent analytics cadence.
//! Product identifiers and execution remain outside the certification control plane.

use cognivium_common::Result;

use crate::error::{invalid, limit};

const MAXIMUM_SLOTS: u8 = 64;
const COMMITS_PER_LIFECYCLE: u64 = 3;

/// Validated dependency layout; the ordinary source rotation must precede analytics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexMaintenanceLayout {
    slots: u8,
    source: u8,
    analytics: u8,
}

/// How the periodic analytics operation obtains its fresh generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnalyticsMaintenance {
    NotDue,
    Separate { slot: u8 },
    ReuseRotation { slot: u8 },
}

/// Immutable decisions for one zero-based window, in ordinary/bootstrap/analytics order.
/// Construction is private so action sharing and commit accounting cannot disagree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexMaintenanceSchedule {
    ordinary: Option<u8>,
    bootstrap: Option<u8>,
    analytics: AnalyticsMaintenance,
}

impl IndexMaintenanceLayout {
    pub fn new(slots: u8, source: u8, analytics: u8) -> Result<Self> {
        if slots == 0 || slots > MAXIMUM_SLOTS || source >= analytics || analytics >= slots {
            return Err(invalid(
                "index maintenance layout is outside its dependency bounds",
            ));
        }
        Ok(Self {
            slots,
            source,
            analytics,
        })
    }

    /// O(1), allocation-free on success. A zero analytics period disables only periodic refresh.
    pub fn schedule(
        self,
        sequence: u64,
        index_period: u32,
        analytics_period: u32,
    ) -> Result<IndexMaintenanceSchedule> {
        if index_period == 0 {
            return Err(invalid("index maintenance period must be nonzero"));
        }
        let ordinal = sequence
            .checked_add(1)
            .ok_or_else(|| limit("index maintenance sequence overflows"))?;
        let period = u64::from(index_period);
        let ordinary = if ordinal.is_multiple_of(period) {
            Some(((ordinal / period - 1) % u64::from(self.slots)) as u8)
        } else {
            None
        };
        let due = analytics_period != 0 && ordinal.is_multiple_of(u64::from(analytics_period));
        let first_source = period
            .checked_mul(u64::from(self.source) + 1)
            .ok_or_else(|| limit("first source maintenance ordinal overflows"))?;
        let bootstrap = (due && ordinal == u64::from(analytics_period) && ordinal < first_source)
            .then_some(self.source);
        let analytics = if !due {
            AnalyticsMaintenance::NotDue
        } else if ordinary == Some(self.analytics) {
            AnalyticsMaintenance::ReuseRotation {
                slot: self.analytics,
            }
        } else {
            AnalyticsMaintenance::Separate {
                slot: self.analytics,
            }
        };
        Ok(IndexMaintenanceSchedule {
            ordinary,
            bootstrap,
            analytics,
        })
    }
}

impl IndexMaintenanceSchedule {
    pub const fn ordinary_slot(self) -> Option<u8> {
        self.ordinary
    }

    pub const fn bootstrap_slot(self) -> Option<u8> {
        self.bootstrap
    }

    pub const fn analytics(self) -> AnalyticsMaintenance {
        self.analytics
    }

    /// Additional lifecycles, excluding the ordinary rotation and its shared analytics work.
    pub const fn additional_lifecycles(self) -> u8 {
        let bootstrap = if self.bootstrap.is_some() { 1 } else { 0 };
        let analytics = if matches!(self.analytics, AnalyticsMaintenance::Separate { .. }) {
            1
        } else {
            0
        };
        bootstrap + analytics
    }

    pub fn commit_count(self) -> u64 {
        let ordinary = u64::from(self.ordinary.is_some());
        (ordinary + u64::from(self.additional_lifecycles())) * COMMITS_PER_LIFECYCLE
    }

    /// Maintenance-only head increment; the product planner separately accounts for business writes.
    pub fn head_after(self, before: u64) -> Result<u64> {
        before
            .checked_add(self.commit_count())
            .ok_or_else(|| limit("index maintenance database head overflows"))
    }
}

#[cfg(test)]
#[path = "maintenance_schedule_tests.rs"]
mod tests;
