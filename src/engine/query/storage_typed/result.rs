use super::*;

const RESERVATION_CHUNK_ROWS: usize = 256;

pub(super) struct ResultCollector {
    mode: Mode,
}

enum Mode {
    Count(usize),
    LogicalTop {
        capacity: usize,
        rows: Vec<(String, serde_json::Value)>,
    },
    Ordered {
        maximum: usize,
        rows: Vec<(String, serde_json::Value)>,
    },
}

impl ResultCollector {
    pub(super) fn new(query: &BoundQuery, max_sort_rows: usize) -> Result<Self> {
        let mode = if query.aggregate_count {
            Mode::Count(0)
        } else if query.order_by.is_empty() {
            let capacity = query
                .skip
                .checked_add(query.limit)
                .ok_or_else(query_budget_exceeded)?;
            let mut rows = Vec::new();
            reserve_next_chunk(&mut rows, capacity)?;
            Mode::LogicalTop { capacity, rows }
        } else {
            let mut rows = Vec::new();
            reserve_next_chunk(&mut rows, max_sort_rows)?;
            Mode::Ordered {
                maximum: max_sort_rows,
                rows,
            }
        };
        Ok(Self { mode })
    }

    pub(super) fn push(
        &mut self,
        id: &str,
        project: impl FnOnce() -> serde_json::Result<serde_json::Value>,
    ) -> Result<()> {
        match &mut self.mode {
            Mode::Count(count) => {
                *count = count.checked_add(1).ok_or_else(query_budget_exceeded)?;
                Ok(())
            }
            Mode::LogicalTop { capacity, rows } => {
                if *capacity == 0 {
                    return Ok(());
                }
                match rows.binary_search_by(|entry| entry.0.as_str().cmp(id)) {
                    Ok(_) => Err(Error::Corruption {
                        offset: 0,
                        reason: "typed authority scan produced a duplicate logical identity".into(),
                    }),
                    Err(index) if rows.len() < *capacity => {
                        reserve_next_chunk(rows, *capacity)?;
                        rows.insert(
                            index,
                            (id.to_owned(), project().map_err(Error::Serialization)?),
                        );
                        Ok(())
                    }
                    Err(index) if index < rows.len() => {
                        rows.pop();
                        rows.insert(
                            index,
                            (id.to_owned(), project().map_err(Error::Serialization)?),
                        );
                        Ok(())
                    }
                    Err(_) => Ok(()),
                }
            }
            Mode::Ordered { maximum, rows } => {
                if rows.len() == *maximum {
                    return Err(query_budget_exceeded());
                }
                reserve_next_chunk(rows, *maximum)?;
                rows.push((id.to_owned(), project().map_err(Error::Serialization)?));
                Ok(())
            }
        }
    }

    pub(super) fn into_rows(self) -> Vec<(String, serde_json::Value)> {
        match self.mode {
            Mode::Count(count) => vec![("count".into(), serde_json::json!({ "count": count }))],
            Mode::LogicalTop { rows, .. } | Mode::Ordered { rows, .. } => rows,
        }
    }
}

fn reserve_next_chunk(rows: &mut Vec<(String, serde_json::Value)>, maximum: usize) -> Result<()> {
    if rows.len() < rows.capacity() || rows.len() == maximum {
        return Ok(());
    }
    let additional = maximum
        .saturating_sub(rows.len())
        .min(RESERVATION_CHUNK_ROWS);
    rows.try_reserve_exact(additional)
        .map_err(|_| query_budget_exceeded())
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    fn projection(id: &str) -> serde_json::Result<serde_json::Value> {
        Ok(serde_json::json!({"id": id}))
    }

    #[test]
    fn logical_top_is_global_and_does_not_project_discarded_rows() {
        let mut collector = ResultCollector {
            mode: Mode::LogicalTop {
                capacity: 3,
                rows: Vec::new(),
            },
        };
        let projected = Cell::new(0);
        for id in ["z", "a", "m", "zz", "x", "b"] {
            collector
                .push(id, || {
                    projected.set(projected.get() + 1);
                    projection(id)
                })
                .unwrap();
        }
        assert_eq!(projected.get(), 5, "the discarded row is not projected");
        assert_eq!(
            collector
                .into_rows()
                .into_iter()
                .map(|row| row.0)
                .collect::<Vec<_>>(),
            ["a", "b", "m"]
        );
    }

    #[test]
    fn count_does_not_materialize_projection_and_saturates() {
        let mut collector = ResultCollector {
            mode: Mode::Count(usize::MAX - 1),
        };
        collector
            .push("ignored", || panic!("count must not project"))
            .unwrap();
        let error = collector
            .push("overflow", || panic!("count must not project"))
            .unwrap_err();
        assert!(matches!(error, Error::InvalidInput(_)));
    }

    #[test]
    fn ordered_collection_enforces_the_row_budget_before_projection() {
        let mut collector = ResultCollector {
            mode: Mode::Ordered {
                maximum: 1,
                rows: Vec::new(),
            },
        };
        collector.push("a", || projection("a")).unwrap();
        let error = collector
            .push("b", || panic!("over-budget row must not be projected"))
            .unwrap_err();
        assert!(matches!(error, Error::InvalidInput(_)));
    }
}
