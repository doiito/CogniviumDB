//! Counts of valid intervals at a bounded grid of instants, all at one
//! system snapshot. Neither binding nor planning calls the database.

use std::fmt::Debug;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::{DataFusionError, Result, exhausted};
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, PartialOrd, Ord)]
pub enum VisibilityDomain {
    Claims,
    Resources,
}

/// The host supplies only authorized, system-visible versions for this snapshot.
/// Stream their validity intervals once and check cancellation between pages.
pub trait VisibilitySource: Debug + Send + Sync {
    fn visit(&self, domain: VisibilityDomain, sink: &mut IntervalSink) -> Result<()>;
    fn visit_cardinality(&self, domain: VisibilityDomain, sink: &mut IntervalSink) -> Result<()> {
        self.visit(domain, sink)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, PartialOrd, Ord)]
pub(super) struct Grid {
    pub(super) domain: VisibilityDomain,
    start: i64,
    step: i64,
    pub(super) points: usize,
}

impl Grid {
    pub(super) fn point(domain: VisibilityDomain, start: i64) -> Self {
        Self {
            domain,
            start,
            step: 1,
            points: 1,
        }
    }
    pub(super) fn new(domain: VisibilityDomain, start: i64, stop: i64, step: i64) -> Result<Self> {
        if start >= stop || step <= 0 {
            return Err(DataFusionError::Plan("invalid visibility interval".into()));
        }
        let points = 1 + (i128::from(stop) - i128::from(start) - 1) / i128::from(step);
        if points > 10_000 {
            return Err(exhausted("SQL visibility points"));
        }
        Ok(Self {
            domain,
            start,
            step,
            points: points as usize,
        })
    }

    fn lower_bound(self, time: i64) -> usize {
        if time <= self.start {
            return 0;
        }
        let delta = i128::from(time) - i128::from(self.start);
        (1 + (delta - 1) / i128::from(self.step)).min(self.points as i128) as usize
    }
}

pub(super) fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("valid_time_ms", DataType::Int64, false),
        Field::new("visible_count", DataType::Int64, false),
    ]))
}

/// Difference array for one execution. A missing bound means unbounded.
pub struct IntervalSink {
    grid: Grid,
    changes: Vec<i64>,
    cancelled: Arc<AtomicBool>,
}

impl Debug for IntervalSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IntervalSink")
            .field("points", &self.grid.points)
            .finish_non_exhaustive()
    }
}

impl IntervalSink {
    pub(super) fn new(grid: Grid, cancelled: Arc<AtomicBool>) -> Self {
        Self {
            grid,
            changes: vec![0; grid.points + 1],
            cancelled,
        }
    }

    /// Exact result on the first grid point for a native COUNT.
    pub fn first_count(&self) -> Result<i64> {
        self.check_cancelled()?;
        self.changes
            .first()
            .copied()
            .filter(|v| *v >= 0)
            .ok_or_else(overflow)
    }

    pub fn check_cancelled(&self) -> Result<()> {
        if self.cancelled.load(Ordering::Acquire) {
            return Err(exhausted("SQL visibility cancelled"));
        }
        Ok(())
    }

    pub fn add(&mut self, start: Option<i64>, end: Option<i64>) -> Result<()> {
        let from = start.map_or(0, |t| self.grid.lower_bound(t));
        let until = end.map_or(self.grid.points, |t| self.grid.lower_bound(t));
        if from < until {
            self.changes[from] = self.changes[from].checked_add(1).ok_or_else(overflow)?;
            self.changes[until] = self.changes[until].checked_sub(1).ok_or_else(overflow)?;
        }
        Ok(())
    }

    /// Add an exact series from a snapshot summary to this difference array.
    pub fn add_counts(&mut self, mut count: impl FnMut(i64) -> Option<i64>) -> Result<()> {
        let mut previous = 0;
        for i in 0..self.grid.points {
            if i % 128 == 0 {
                self.check_cancelled()?;
            }
            let timestamp = i128::from(self.grid.start) + i as i128 * i128::from(self.grid.step);
            let current = count(i64::try_from(timestamp).map_err(|_| overflow())?)
                .filter(|v| *v >= 0)
                .ok_or_else(overflow)?;
            let delta = current.checked_sub(previous).ok_or_else(overflow)?;
            self.changes[i] = self.changes[i].checked_add(delta).ok_or_else(overflow)?;
            previous = current;
        }
        Ok(())
    }

    pub(super) fn finish(mut self) -> Result<RecordBatch> {
        self.check_cancelled()?;
        let mut count = 0i64;
        let mut times = Vec::with_capacity(self.grid.points);
        self.changes.truncate(self.grid.points);
        for (i, delta) in self.changes.iter_mut().enumerate() {
            count = count
                .checked_add(*delta)
                .filter(|&n| n >= 0)
                .ok_or_else(overflow)?;
            *delta = count;
            let timestamp = i128::from(self.grid.start) + i as i128 * i128::from(self.grid.step);
            times.push(i64::try_from(timestamp).map_err(|_| overflow())?);
        }
        Ok(RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(times)),
                Arc::new(Int64Array::from(self.changes)),
            ],
        )?)
    }
}

fn overflow() -> DataFusionError {
    exhausted("SQL visibility count overflow")
}

#[cfg(test)]
#[path = "temporal_tests.rs"]
mod tests;
