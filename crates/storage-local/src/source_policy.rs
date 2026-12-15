//! Pure range accounting and bounded plan selection, separate from file I/O.
use crate::LocalStorageConfig;
mod spatial;
pub(crate) use spatial::{projected_freeze_peak_scoped, summarize_scoped};
#[cfg(test)]
mod tests;
use cognivium_common::{Result, StableError, closed_ranges::peak_overlap};
use cognivium_storage_delta::ImmutableRun;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct SourceSummary {
    pub peak: usize,
    pub nonempty_runs: usize,
}

#[derive(Debug, Clone, Copy, Default, serde::Serialize, PartialEq, Eq)]
pub struct RangeSourceMetrics {
    pub peak: usize,
    pub nonempty_runs: usize,
    pub soft_limit: usize,
    pub hard_limit: usize,
    pub coalesces: u64,
    pub coalesce_input_bytes: u64,
    pub coalesce_output_bytes: u64,
    pub coalesce_elapsed_micros: u64,
    pub plan_candidates: u64,
    pub plan_budget_exhaustions: u64,
    pub freeze_rejections: u64,
}

#[derive(Debug, Default)]
pub(crate) struct SourcePolicyCounters {
    pub coalesces: AtomicU64,
    pub coalesce_input_bytes: AtomicU64,
    pub coalesce_output_bytes: AtomicU64,
    pub coalesce_elapsed_micros: AtomicU64,
    pub plan_candidates: AtomicU64,
    pub plan_budget_exhaustions: AtomicU64,
    pub freeze_rejections: AtomicU64,
}
impl SourcePolicyCounters {
    pub fn snapshot(
        &self,
        summary: SourceSummary,
        config: &LocalStorageConfig,
    ) -> RangeSourceMetrics {
        RangeSourceMetrics {
            peak: summary.peak,
            nonempty_runs: summary.nonempty_runs,
            soft_limit: config.range_source_soft_limit,
            hard_limit: config.range_source_hard_limit,
            coalesces: self.coalesces.load(Ordering::Relaxed),
            coalesce_input_bytes: self.coalesce_input_bytes.load(Ordering::Relaxed),
            coalesce_output_bytes: self.coalesce_output_bytes.load(Ordering::Relaxed),
            coalesce_elapsed_micros: self.coalesce_elapsed_micros.load(Ordering::Relaxed),
            plan_candidates: self.plan_candidates.load(Ordering::Relaxed),
            plan_budget_exhaustions: self.plan_budget_exhaustions.load(Ordering::Relaxed),
            freeze_rejections: self.freeze_rejections.load(Ordering::Relaxed),
        }
    }
}

pub(crate) fn summarize(runs: &[Arc<ImmutableRun>]) -> Result<SourceSummary> {
    let result = peak_overlap(
        runs.iter().filter_map(|run| run.reader().resource_range()),
        runs.len(),
    )?;
    Ok(SourceSummary {
        peak: result.peak,
        nonempty_runs: result.ranges,
    })
}

pub(crate) fn projected_freeze_peak(
    runs: &[Arc<ImmutableRun>],
    pending: Option<(&str, &str)>,
) -> Result<usize> {
    Ok(peak_overlap(
        runs.iter()
            .filter_map(|run| run.reader().resource_range())
            .chain(pending),
        runs.len()
            .checked_add(1)
            .ok_or_else(|| backpressure("source count overflow"))?,
    )?
    .peak)
}

pub(crate) fn enforce(summary: SourceSummary, config: &LocalStorageConfig) -> Result<()> {
    if summary.peak > config.range_source_hard_limit {
        return Err(backpressure(format!(
            "persistent range sources {} exceed configured hard limit {}; explicitly raise limits for backup/checkpoint before tightening",
            summary.peak, config.range_source_hard_limit
        )));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MergeKind {
    Promote(u8),
    Coalesce,
}

#[derive(Clone, Copy)]
enum CoalesceMode {
    SourcePressure,
    HardLimitBelowTop,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MergePlan {
    pub start: usize,
    pub end: usize,
    pub kind: MergeKind,
}

#[derive(Debug, Default)]
pub(crate) struct PlanSearch {
    pub plan: Option<MergePlan>,
    pub candidates: usize,
    pub exhausted: bool,
}

fn merged_peak(runs: &[Arc<ImmutableRun>], start: usize, end: usize) -> Result<usize> {
    let mut hull: Option<(&str, &str)> = None;
    for (min, max) in runs[start..end]
        .iter()
        .filter_map(|run| run.reader().resource_range())
    {
        hull = Some(hull.map_or((min, max), |(a, b)| (a.min(min), b.max(max))));
    }
    Ok(peak_overlap(
        runs[..start]
            .iter()
            .chain(&runs[end..])
            .filter_map(|run| run.reader().resource_range())
            .chain(hull),
        runs.len(),
    )?
    .peak)
}

fn input_bytes(runs: &[Arc<ImmutableRun>], config: &LocalStorageConfig) -> Option<usize> {
    let total = runs
        .iter()
        .try_fold((0usize, 0usize), |(bytes, rows), run| {
            Some((
                bytes.checked_add(run.encoded_len())?,
                rows.checked_add(run.row_count())?,
            ))
        });
    total
        .filter(|(bytes, rows)| {
            *bytes <= config.max_compaction_bytes && *rows <= config.columnar.max_rows
        })
        .map(|(bytes, _)| bytes)
}

pub(crate) fn select(
    runs: &[Arc<ImmutableRun>],
    summary: SourceSummary,
    config: &LocalStorageConfig,
) -> Result<PlanSearch> {
    select_impl(runs, summary, config, None)
}

pub(crate) fn select_scoped(
    runs: &[Arc<ImmutableRun>],
    summary: SourceSummary,
    config: &LocalStorageConfig,
    coverage: &crate::manifest::CoverageMap,
) -> Result<PlanSearch> {
    if spatial::uniform_anchor(runs, coverage) {
        return select(runs, summary, config);
    }
    select_impl(runs, summary, config, Some(coverage))
}

fn select_impl(
    runs: &[Arc<ImmutableRun>],
    summary: SourceSummary,
    config: &LocalStorageConfig,
    coverage: Option<&crate::manifest::CoverageMap>,
) -> Result<PlanSearch> {
    let mut search = PlanSearch::default();
    if runs.len() < 2 {
        return Ok(search);
    }
    let source_pressure = summary.peak > config.range_source_soft_limit;
    let l0_pressure = runs.iter().filter(|run| run.level() == 0).count() >= config.l0_hard_runs;
    let run_pressure = runs.len() >= config.max_active_runs;
    if source_pressure {
        select_coalescing(
            runs,
            summary,
            config,
            coverage,
            l0_pressure,
            CoalesceMode::SourcePressure,
            &mut search,
        )?;
        if search.plan.is_some() || search.exhausted {
            return Ok(search);
        }
    }
    let width = config.compaction_fan_in;
    if runs.len() < width {
        return Ok(search);
    }
    for start in 0..=runs.len() - width {
        if search.candidates == config.max_compaction_plan_candidates {
            search.exhausted = true;
            return Ok(search);
        }
        search.candidates += 1;
        let end = start + width;
        let level = runs[start].level();
        if level >= config.max_run_level
            || runs[start..end].iter().any(|run| run.level() != level)
            || (l0_pressure && level != 0)
            || input_bytes(&runs[start..end], config).is_none()
        {
            continue;
        }
        if projected_merge_peak(runs, start, end, coverage)? <= config.range_source_hard_limit {
            search.plan = Some(MergePlan {
                start,
                end,
                kind: MergeKind::Promote(level + 1),
            });
            return Ok(search);
        }
    }
    // Keep ordinary promotion priority. A hard slot limit alone must still
    // permit a bounded cross-level merge when no promotion can release it.
    if !source_pressure && (run_pressure || l0_pressure) {
        select_coalescing(
            runs,
            summary,
            config,
            coverage,
            l0_pressure,
            CoalesceMode::HardLimitBelowTop,
            &mut search,
        )?;
    }
    Ok(search)
}

fn select_coalescing(
    runs: &[Arc<ImmutableRun>],
    summary: SourceSummary,
    config: &LocalStorageConfig,
    coverage: Option<&crate::manifest::CoverageMap>,
    l0_pressure: bool,
    mode: CoalesceMode,
    search: &mut PlanSearch,
) -> Result<()> {
    let mut best: Option<((usize, usize, usize, usize), MergePlan)> = None;
    for width in 2..=config.compaction_fan_in.min(runs.len()) {
        for start in 0..=runs.len() - width {
            if search.candidates == config.max_compaction_plan_candidates {
                search.plan = best.map(|(_, plan)| plan);
                search.exhausted = best.is_none();
                return Ok(());
            }
            search.candidates += 1;
            let end = start + width;
            let inputs = &runs[start..end];
            // Preserve the configured top-level stop: lower-level runs must
            // not grow a top-level run through the hard-slot fallback either.
            if matches!(mode, CoalesceMode::HardLimitBelowTop)
                && inputs.iter().any(|run| run.level() >= config.max_run_level)
            {
                continue;
            }
            let Some(bytes) = input_bytes(inputs, config) else {
                continue;
            };
            if l0_pressure {
                let removed = inputs.iter().filter(|run| run.level() == 0).count();
                // Coalescing retains the highest input level. All-L0 inputs
                // replace their selected L0s with one; mixed inputs add none.
                let output_l0 = usize::from(removed == inputs.len());
                if removed <= output_l0 {
                    continue;
                }
            }
            let peak = projected_merge_peak(runs, start, end, coverage)?;
            if peak > summary.peak || peak > config.range_source_hard_limit {
                continue;
            }
            let plan = MergePlan {
                start,
                end,
                kind: MergeKind::Coalesce,
            };
            let score = (
                peak.saturating_sub(config.range_source_soft_limit),
                bytes,
                width,
                start,
            );
            if best.as_ref().is_none_or(|(previous, _)| score < *previous) {
                best = Some((score, plan));
            }
        }
    }
    search.plan = best.map(|(_, plan)| plan);
    Ok(())
}

pub(crate) fn projected_merge_peak(
    runs: &[Arc<ImmutableRun>],
    start: usize,
    end: usize,
    coverage: Option<&crate::manifest::CoverageMap>,
) -> Result<usize> {
    match coverage {
        Some(coverage) => spatial::merged_peak_scoped(runs, start, end, coverage),
        None => merged_peak(runs, start, end),
    }
}

pub(crate) fn backpressure(message: impl Into<String>) -> StableError {
    StableError {
        code: "STORAGE_BACKPRESSURE".into(),
        message: message.into(),
        retryable: true,
    }
}
