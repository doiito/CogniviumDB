use super::*;
use crate::engine::query::result_memory::{
    GovernedRows, ProjectionUpperBound, QueryResultMemory, QueryResultSession,
};

pub(super) struct ResultCollector {
    mode: Mode,
}

enum Mode {
    Count {
        count: usize,
        memory: QueryResultSession,
    },
    LogicalTop {
        capacity: usize,
        rows: GovernedRows,
    },
    Ordered {
        maximum: usize,
        rows: GovernedRows,
    },
}

impl ResultCollector {
    pub(super) fn new(
        query: &BoundQuery,
        max_sort_rows: usize,
        result_memory: &QueryResultMemory,
    ) -> Result<Self> {
        let mode = if query.aggregate_count {
            Mode::Count {
                count: 0,
                memory: result_memory.begin()?,
            }
        } else if query.order_by.is_empty() {
            let capacity = query
                .skip
                .checked_add(query.limit)
                .ok_or_else(query_budget_exceeded)?;
            let rows = GovernedRows::new(result_memory, capacity)?;
            Mode::LogicalTop { capacity, rows }
        } else {
            let rows = GovernedRows::new(result_memory, max_sort_rows)?;
            Mode::Ordered {
                maximum: max_sort_rows,
                rows,
            }
        };
        Ok(Self { mode })
    }

    pub(super) fn push<T: serde::Serialize>(
        &mut self,
        id: &str,
        query: &BoundQuery,
        source: &T,
        project: impl FnOnce() -> serde_json::Result<serde_json::Value>,
    ) -> Result<()> {
        match &mut self.mode {
            Mode::Count { count, .. } => {
                *count = count.checked_add(1).ok_or_else(query_budget_exceeded)?;
                Ok(())
            }
            Mode::LogicalTop { capacity, rows } => {
                if *capacity == 0 {
                    return Ok(());
                }
                match rows.binary_search(id) {
                    Ok(_) => Err(Error::Corruption {
                        offset: 0,
                        reason: "typed authority scan produced a duplicate logical identity".into(),
                    }),
                    Err(index) if rows.len() < *capacity => {
                        let upper = ProjectionUpperBound::for_source(id, query, source)?;
                        rows.insert(index, id, upper, project)
                    }
                    Err(index) if index < rows.len() => {
                        let upper = ProjectionUpperBound::for_source(id, query, source)?;
                        rows.replace_last(index, id, upper, project)
                    }
                    Err(_) => Ok(()),
                }
            }
            Mode::Ordered { maximum, rows } => {
                if rows.len() == *maximum {
                    return Err(query_budget_exceeded());
                }
                let upper = ProjectionUpperBound::for_source(id, query, source)?;
                rows.push(id, upper, project)
            }
        }
    }

    pub(super) fn into_rows(self) -> (Vec<(String, serde_json::Value)>, QueryResultSession) {
        match self.mode {
            Mode::Count { count, memory } => (
                vec![("count".into(), serde_json::json!({ "count": count }))],
                memory,
            ),
            Mode::LogicalTop { rows, .. } | Mode::Ordered { rows, .. } => rows.into_parts(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    fn query(aggregate_count: bool, ordered: bool) -> BoundQuery {
        BoundQuery {
            explain: ExplainMode::Execute,
            primary_alias: "c".into(),
            entity: EntityKind::Claim,
            relationship: None,
            valid_time: 0,
            snapshot: 0,
            predicates: Vec::new(),
            projections: vec!["id".into()],
            return_entity: false,
            output: if aggregate_count {
                vec![BoundProjection::Count]
            } else {
                vec![BoundProjection::Field {
                    alias: "c".into(),
                    field: "id".into(),
                }]
            },
            aggregate_count,
            order_by: if ordered {
                vec![cognivium_query::BoundSortKey {
                    alias: "c".into(),
                    field: "id".into(),
                    direction: cognivium_query::SortDirection::Ascending,
                }]
            } else {
                Vec::new()
            },
            skip: 0,
            limit: 3,
        }
    }

    fn memory() -> QueryResultMemory {
        QueryResultMemory::new(cognivium_common::SharedMemoryBudget::new(1024 * 1024))
    }

    fn projection(id: &str) -> serde_json::Result<serde_json::Value> {
        Ok(serde_json::json!({"id": id}))
    }

    #[test]
    fn logical_top_is_global_and_does_not_project_discarded_rows() {
        let query = query(false, false);
        let memory = memory();
        let mut collector = ResultCollector::new(&query, 3, &memory).unwrap();
        let projected = Cell::new(0);
        for id in ["z", "a", "m", "zz", "x", "b"] {
            collector
                .push(id, &query, &id, || {
                    projected.set(projected.get() + 1);
                    projection(id)
                })
                .unwrap();
        }
        assert_eq!(projected.get(), 5, "the discarded row is not projected");
        assert_eq!(
            collector
                .into_rows()
                .0
                .into_iter()
                .map(|row| row.0)
                .collect::<Vec<_>>(),
            ["a", "b", "m"]
        );
    }

    #[test]
    fn count_does_not_materialize_projection_and_saturates() {
        let query = query(true, false);
        let memory = memory();
        let mut collector = ResultCollector::new(&query, 1, &memory).unwrap();
        let Mode::Count { count, .. } = &mut collector.mode else {
            panic!("count query selected a row collector")
        };
        *count = usize::MAX - 1;
        collector
            .push("ignored", &query, &"ignored", || {
                panic!("count must not project")
            })
            .unwrap();
        let error = collector
            .push("overflow", &query, &"overflow", || {
                panic!("count must not project")
            })
            .unwrap_err();
        assert!(matches!(error, Error::InvalidInput(_)));
    }

    #[test]
    fn ordered_collection_enforces_the_row_budget_before_projection() {
        let query = query(false, true);
        let memory = memory();
        let mut collector = ResultCollector::new(&query, 1, &memory).unwrap();
        collector
            .push("a", &query, &"a", || projection("a"))
            .unwrap();
        let error = collector
            .push("b", &query, &"b", || {
                panic!("over-budget row must not be projected")
            })
            .unwrap_err();
        assert!(matches!(error, Error::InvalidInput(_)));
    }
}
