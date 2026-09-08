use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use cognivium_common::{ResourceBudget, Result};
use cognivium_index_api::{OrderedScalar, lexical_prefix_upper_bound};

use crate::OrderedFieldKey;
use crate::candidate_collector::StableIdCollector;

pub(crate) fn candidates(
    index: &BTreeMap<OrderedFieldKey, BTreeMap<OrderedScalar, BTreeSet<String>>>,
    tenant: &str,
    field: &str,
    prefix: &str,
    limit: usize,
    budget: &ResourceBudget,
) -> Result<Vec<String>> {
    let mut collector = StableIdCollector::new(limit, budget)?;
    if !collector.accepts_candidates() {
        return Ok(Vec::new());
    }
    let Some(postings) = index.get(&(tenant.to_owned(), field.to_owned())) else {
        return collector.finish(budget);
    };
    let lower = OrderedScalar::String(prefix.to_owned());
    let upper = lexical_prefix_upper_bound(prefix).map(OrderedScalar::String);
    let upper_bound = upper.as_ref().map_or(Bound::Unbounded, Bound::Excluded);
    for (_, ids) in postings.range((Bound::Included(&lower), upper_bound)) {
        for id in ids {
            if let std::ops::ControlFlow::Break(error) = collector.offer(id, budget) {
                return Err(error);
            }
        }
    }
    collector.finish(budget)
}
