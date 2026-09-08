use std::collections::BTreeMap;

use cognivium_common::{Result, StableError};
use cognivium_ordered_statistics::{PreparedUpdate, WeightedIndex, WeightedIndexError};
use serde::{Deserialize, Serialize};

use super::{StatisticsDomain, ValidTimeInterval};

type EndpointKey = (StatisticsDomain, i64);

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub(super) struct TemporalStatistics {
    starts: BTreeMap<StatisticsDomain, WeightedIndex<i64>>,
    ends: BTreeMap<StatisticsDomain, WeightedIndex<i64>>,
}

#[derive(Debug, Default)]
pub(super) struct TemporalDelta {
    starts: BTreeMap<EndpointKey, i64>,
    ends: BTreeMap<EndpointKey, i64>,
}

#[derive(Debug, Default)]
pub(super) struct PreparedTemporalDelta {
    starts: BTreeMap<StatisticsDomain, PreparedUpdate<i64>>,
    ends: BTreeMap<StatisticsDomain, PreparedUpdate<i64>>,
}

impl TemporalStatistics {
    pub(super) fn frequency(
        &self,
        domain: StatisticsDomain,
        valid_at: i64,
        expected_rows: u64,
    ) -> Option<u64> {
        if expected_rows == 0 {
            return Some(0);
        }
        let starts = self.starts.get(&domain)?;
        let ends_total = self
            .ends
            .get(&domain)
            .map_or(0, WeightedIndex::total_weight);
        if starts.total_weight() != expected_rows || ends_total > expected_rows {
            return None;
        }
        let started = starts.prefix_weight(&valid_at, true);
        let ended = self
            .ends
            .get(&domain)
            .map_or(0, |ends| ends.prefix_weight(&valid_at, true));
        started
            .checked_sub(ended)
            .filter(|visible| *visible <= expected_rows)
    }

    #[cfg(test)]
    pub(super) fn clear_starts(&mut self, domain: StatisticsDomain) {
        self.starts.remove(&domain);
    }
}

impl TemporalDelta {
    pub(super) fn between(
        domain: StatisticsDomain,
        before: Option<&ValidTimeInterval>,
        after: Option<&ValidTimeInterval>,
    ) -> Result<Self> {
        let mut delta = Self::default();
        if let Some(interval) = before {
            validate_interval(interval)?;
            add_endpoint(&mut delta.starts, (domain, interval.start), -1)?;
            if let Some(end) = interval.end {
                add_endpoint(&mut delta.ends, (domain, end), -1)?;
            }
        }
        if let Some(interval) = after {
            validate_interval(interval)?;
            add_endpoint(&mut delta.starts, (domain, interval.start), 1)?;
            if let Some(end) = interval.end {
                add_endpoint(&mut delta.ends, (domain, end), 1)?;
            }
        }
        Ok(delta)
    }

    pub(super) fn prepare(
        &self,
        current: Option<&TemporalStatistics>,
    ) -> Result<PreparedTemporalDelta> {
        Ok(PreparedTemporalDelta {
            starts: prepare_side(current.map(|value| &value.starts), &self.starts)?,
            ends: prepare_side(current.map(|value| &value.ends), &self.ends)?,
        })
    }
}

impl PreparedTemporalDelta {
    pub(super) fn commit(self, current: &mut TemporalStatistics) {
        commit_side(&mut current.starts, self.starts);
        commit_side(&mut current.ends, self.ends);
    }
}

fn validate_interval(interval: &ValidTimeInterval) -> Result<()> {
    if interval.end.is_some_and(|end| end <= interval.start) {
        return Err(error(
            "INVALID_STATISTICS_INTERVAL",
            "statistics valid-time interval must be increasing",
        ));
    }
    Ok(())
}

fn add_endpoint(
    changes: &mut BTreeMap<EndpointKey, i64>,
    key: EndpointKey,
    delta: i64,
) -> Result<()> {
    let next = changes
        .get(&key)
        .copied()
        .unwrap_or_default()
        .checked_add(delta)
        .ok_or_else(|| {
            error(
                "STATISTICS_OVERFLOW",
                "statistics temporal delta overflowed",
            )
        })?;
    if next == 0 {
        changes.remove(&key);
    } else {
        changes.insert(key, next);
    }
    Ok(())
}

fn prepare_side(
    current: Option<&BTreeMap<StatisticsDomain, WeightedIndex<i64>>>,
    changes: &BTreeMap<EndpointKey, i64>,
) -> Result<BTreeMap<StatisticsDomain, PreparedUpdate<i64>>> {
    let mut grouped = BTreeMap::<StatisticsDomain, Vec<(i64, i64)>>::new();
    for ((domain, endpoint), delta) in changes {
        grouped
            .entry(*domain)
            .or_default()
            .push((*endpoint, *delta));
    }
    grouped
        .into_iter()
        .map(|(domain, deltas)| {
            let prepared = match current.and_then(|values| values.get(&domain)) {
                Some(index) => index.prepare(deltas),
                None => WeightedIndex::new().prepare(deltas),
            }
            .map_err(index_error)?;
            Ok((domain, prepared))
        })
        .collect()
}

fn commit_side(
    current: &mut BTreeMap<StatisticsDomain, WeightedIndex<i64>>,
    prepared: BTreeMap<StatisticsDomain, PreparedUpdate<i64>>,
) {
    for (domain, update) in prepared {
        let empty = {
            let index = current.entry(domain).or_default();
            index
                .commit_prepared(update)
                .expect("temporal preflight and commit are serialized");
            index.is_empty()
        };
        if empty {
            current.remove(&domain);
        }
    }
}

fn index_error(source: WeightedIndexError) -> StableError {
    let code = match source {
        WeightedIndexError::WeightUnderflow => "STATISTICS_UNDERFLOW",
        WeightedIndexError::DeltaOverflow | WeightedIndexError::WeightOverflow => {
            "STATISTICS_OVERFLOW"
        }
        _ => "STATISTICS_CORRUPTION",
    };
    StableError::new(code, source.to_string())
}

fn error(code: &'static str, message: &'static str) -> StableError {
    StableError::new(code, message)
}
