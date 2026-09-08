use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;

use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_interval::IntervalIndex;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ValidInterval {
    pub(crate) start: i64,
    pub(crate) end: Option<i64>,
}

impl ValidInterval {
    pub(crate) fn parse(fields: &BTreeMap<String, String>) -> Result<Self> {
        let start = fields
            .get("valid_from")
            .ok_or_else(|| {
                StableError::new(
                    "INVALID_INDEX_DELTA",
                    "resource scalar delta is missing valid_from",
                )
            })?
            .parse::<i64>()
            .map_err(|_| {
                StableError::new(
                    "INVALID_INDEX_DELTA",
                    "resource scalar delta valid_from is not a signed 64-bit integer",
                )
            })?;
        let end = fields
            .get("valid_to")
            .map(|value| {
                value.parse::<i64>().map_err(|_| {
                    StableError::new(
                        "INVALID_INDEX_DELTA",
                        "resource scalar delta valid_to is not a signed 64-bit integer",
                    )
                })
            })
            .transpose()?;
        if end.is_some_and(|value| value <= start) {
            return Err(StableError::new(
                "INVALID_INDEX_DELTA",
                "resource scalar delta valid_to must be greater than valid_from",
            ));
        }
        Ok(Self { start, end })
    }
}

#[derive(Debug, Default)]
pub(crate) struct TemporalPostings {
    tenants: BTreeMap<String, IntervalIndex<String>>,
}

impl TemporalPostings {
    pub(crate) fn insert(&mut self, tenant: &str, id: &str, interval: ValidInterval) {
        self.tenants
            .entry(tenant.to_owned())
            .or_default()
            .insert(interval.start, interval.end, id.to_owned())
            .expect("valid intervals were checked before scalar index mutation");
    }

    pub(crate) fn remove(&mut self, tenant: &str, id: &str, interval: ValidInterval) {
        let remove_tenant = self.tenants.get_mut(tenant).is_some_and(|index| {
            index.remove(interval.start, &id.to_owned());
            index.is_empty()
        });
        if remove_tenant {
            self.tenants.remove(tenant);
        }
    }

    pub(crate) fn contains(&self, tenant: &str, id: &str, interval: ValidInterval) -> bool {
        self.tenants
            .get(tenant)
            .is_some_and(|index| index.contains(interval.start, interval.end, &id.to_owned()))
    }

    /// Collects stable IDs while bounding memory and broad-result work by the
    /// caller's remaining candidate allowance.
    pub(crate) fn candidates(
        &self,
        tenant: &str,
        valid_at: i64,
        limit: usize,
        budget: &ResourceBudget,
    ) -> Result<Vec<String>> {
        budget.check_deadline()?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let Some(index) = self.tenants.get(tenant) else {
            return Ok(Vec::new());
        };
        let remaining = budget.remaining_candidates();
        let fail_on_overflow = limit > remaining;
        let mut selected = BTreeSet::new();
        let mut visits = 0_usize;
        let outcome = index.visit_point(valid_at, |id| {
            visits = visits.saturating_add(1);
            if visits % 256 == 0 {
                if let Err(error) = budget.check_deadline() {
                    return ControlFlow::Break(error);
                }
            }
            if !selected.insert(id.clone()) {
                return ControlFlow::Continue(());
            }
            if fail_on_overflow && selected.len() > remaining {
                return ControlFlow::Break(StableError::new(
                    "BUDGET_EXCEEDED",
                    "candidate budget exceeded",
                ));
            }
            if !fail_on_overflow && selected.len() > limit {
                selected.pop_last();
            }
            ControlFlow::Continue(())
        });
        if let ControlFlow::Break(error) = outcome {
            return Err(error);
        }
        budget.check_deadline()?;
        Ok(selected.into_iter().collect())
    }

    pub(crate) fn entries(&self) -> Vec<(String, i64, Option<i64>, String)> {
        self.tenants
            .iter()
            .flat_map(|(tenant, index)| {
                index
                    .entries()
                    .into_iter()
                    .map(|(start, end, id)| (tenant.clone(), start, end, id.clone()))
            })
            .collect()
    }

    pub(crate) fn estimated_bytes(&self) -> usize {
        self.tenants
            .iter()
            .map(|(tenant, index)| {
                tenant.len()
                    + index
                        .entries()
                        .into_iter()
                        .map(|(_, _, id)| id.len() + size_of::<i64>() * 2)
                        .sum::<usize>()
            })
            .sum()
    }

    pub(crate) fn verify(&self) -> Result<()> {
        if self.tenants.values().any(IntervalIndex::is_empty) {
            return Err(StableError::new(
                "INDEX_CORRUPT",
                "scalar temporal index contains an empty tenant tree",
            ));
        }
        for index in self.tenants.values() {
            index.verify().map_err(|error| {
                StableError::new(
                    "INDEX_CORRUPT",
                    format!("scalar temporal tree is invalid: {error}"),
                )
            })?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cognivium_common::Deadline;

    use super::*;

    #[test]
    fn parsing_is_strict_and_half_open() {
        assert_eq!(
            ValidInterval::parse(&BTreeMap::from([
                ("valid_from".into(), "-1".into()),
                ("valid_to".into(), "2".into()),
            ]))
            .unwrap(),
            ValidInterval {
                start: -1,
                end: Some(2)
            }
        );
        for fields in [
            BTreeMap::new(),
            BTreeMap::from([("valid_from".into(), "invalid".into())]),
            BTreeMap::from([
                ("valid_from".into(), "1".into()),
                ("valid_to".into(), "1".into()),
            ]),
        ] {
            assert_eq!(
                ValidInterval::parse(&fields).unwrap_err().code,
                "INVALID_INDEX_DELTA"
            );
        }
    }

    #[test]
    fn candidate_collection_is_stable_tenant_scoped_and_budgeted() {
        let mut postings = TemporalPostings::default();
        for id in ["z", "a", "m"] {
            postings.insert(
                "tenant-a",
                id,
                ValidInterval {
                    start: 0,
                    end: None,
                },
            );
        }
        postings.insert(
            "tenant-b",
            "foreign",
            ValidInterval {
                start: 0,
                end: None,
            },
        );
        let generous = ResourceBudget::new(10, 10, Deadline::after(Duration::from_secs(1)));
        assert_eq!(
            postings.candidates("tenant-a", 0, 2, &generous).unwrap(),
            vec!["a", "m"]
        );
        let narrow = ResourceBudget::new(1, 10, Deadline::after(Duration::from_secs(1)));
        assert_eq!(
            postings
                .candidates("tenant-a", 0, 10, &narrow)
                .unwrap_err()
                .code,
            "BUDGET_EXCEEDED"
        );
        assert_eq!(narrow.remaining_candidates(), 1);
        let expired = ResourceBudget::new(10, 10, Deadline::after(Duration::ZERO));
        assert_eq!(
            postings
                .candidates("tenant-a", 0, 10, &expired)
                .unwrap_err()
                .code,
            "DEADLINE_EXCEEDED"
        );
        postings.verify().unwrap();
    }
}
