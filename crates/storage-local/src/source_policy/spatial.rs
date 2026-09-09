//! One bounded sweep per partition, never a copied partition × source key table.
use super::*;
use crate::manifest::CoverageMap;
use cognivium_types::CommitSeq;

#[derive(Clone, Copy)]
struct Source<'a> {
    min: &'a str,
    max: &'a str,
    through: Option<CommitSeq>,
}

pub(super) fn uniform_anchor(runs: &[Arc<ImmutableRun>], coverage: &CoverageMap) -> bool {
    runs.first()
        .is_none_or(|run| run.coverage_start() > coverage.maximum())
}

fn sources(runs: &[Arc<ImmutableRun>]) -> Vec<Source<'_>> {
    runs.iter()
        .filter_map(|run| {
            run.reader().resource_range().map(|(min, max)| Source {
                min,
                max,
                through: Some(run.coverage_end()),
            })
        })
        .collect()
}

fn peak(sources: &[Source<'_>], coverage: &CoverageMap) -> Result<usize> {
    let mut peak = 0;
    for band in coverage.bands() {
        let intervals = sources.iter().filter_map(|source| {
            if source.through.is_some_and(|seq| seq <= band.watermark)
                || band
                    .start
                    .as_ref()
                    .is_some_and(|start| source.max < start.as_str())
                || band
                    .end
                    .as_ref()
                    .is_some_and(|end| source.min >= end.as_str())
            {
                return None;
            }
            let min = band
                .start
                .as_ref()
                .map_or(source.min, |start| source.min.max(start.as_str()));
            let max = band
                .end
                .as_ref()
                .map_or(source.max, |end| source.max.min(end.as_str()));
            // No admitted start equals the partition's exclusive upper bound.
            // Closing a clipped end cannot add a new peak there: all affected
            // intervals already overlap at their greatest start below it.
            Some((min, max))
        });
        peak = peak.max(peak_overlap(intervals, sources.len())?.peak);
    }
    Ok(peak)
}

pub(crate) fn summarize_scoped(
    runs: &[Arc<ImmutableRun>],
    coverage: &CoverageMap,
) -> Result<SourceSummary> {
    if uniform_anchor(runs, coverage) {
        return summarize(runs);
    }
    let sources = sources(runs);
    Ok(SourceSummary {
        peak: peak(&sources, coverage)?,
        nonempty_runs: sources.len(),
    })
}

pub(crate) fn projected_freeze_peak_scoped(
    runs: &[Arc<ImmutableRun>],
    pending: Option<(&str, &str)>,
    coverage: &CoverageMap,
) -> Result<usize> {
    if uniform_anchor(runs, coverage) {
        return projected_freeze_peak(runs, pending);
    }
    let mut sources = sources(runs);
    if let Some((min, max)) = pending {
        sources.push(Source {
            min,
            max,
            through: None,
        });
    }
    peak(&sources, coverage)
}

pub(super) fn merged_peak_scoped(
    runs: &[Arc<ImmutableRun>],
    start: usize,
    end: usize,
    coverage: &CoverageMap,
) -> Result<usize> {
    let mut sources = sources(&runs[..start]);
    sources.extend(self::sources(&runs[end..]));
    let hull = runs[start..end]
        .iter()
        .filter_map(|run| run.reader().resource_range())
        .fold(None, |hull: Option<(&str, &str)>, (min, max)| {
            Some(hull.map_or((min, max), |(a, b)| (a.min(min), b.max(max))))
        });
    if let Some((min, max)) = hull {
        sources.push(Source {
            min,
            max,
            through: Some(runs[end - 1].coverage_end()),
        });
    }
    peak(&sources, coverage)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_common::range_watermark::KeyRange;
    use cognivium_types::ResourceId;

    #[test]
    fn partition_sweep_matches_independent_point_oracle_at_every_boundary() {
        let keys: Vec<_> = (0..24).map(|n| format!("k-{n:02}")).collect();
        let mut seed = 0x6486_0052_u64;
        let mut random = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed as usize
        };
        for _ in 0..2048 {
            let mut coverage = CoverageMap::uniform(CommitSeq(0), 64).unwrap();
            for step in 1..=8 {
                let a = random() % 23;
                let b = a + 1 + random() % (23 - a);
                let range = KeyRange::new(
                    Some(ResourceId::parse(&keys[a]).unwrap()),
                    Some(ResourceId::parse(&keys[b]).unwrap()),
                )
                .unwrap();
                coverage = coverage.advance(&range, CommitSeq(step)).unwrap();
            }
            let sources: Vec<_> = (0..16)
                .map(|_| {
                    let a = random() % 24;
                    let b = a + random() % (24 - a);
                    Source {
                        min: &keys[a],
                        max: &keys[b],
                        through: match random() % 12 {
                            0 => None,
                            seq => Some(CommitSeq(seq as u64)),
                        },
                    }
                })
                .collect();
            // All extrema and partition cuts are in this set. Extra interior
            // keys verify that exclusive partition ends are not closed twice.
            let expected = keys
                .iter()
                .flat_map(|key| [key.clone(), format!("{key}x")])
                .map(|key| {
                    let watermark = coverage.watermark(&ResourceId::parse(&key).unwrap());
                    sources
                        .iter()
                        .filter(|source| {
                            source.min <= key.as_str()
                                && key.as_str() <= source.max
                                && source.through.is_none_or(|seq| seq > watermark)
                        })
                        .count()
                })
                .max()
                .unwrap();
            assert_eq!(peak(&sources, &coverage).unwrap(), expected);
        }
    }
}
