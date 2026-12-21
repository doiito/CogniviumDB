//! Bounded primary keys. Only callers with a pinned authority opt into
//! KeyConstraint statistics. Every predicate is still a residual.
use super::*;

impl BoundQuery {
    pub fn authority_keys(&self) -> Option<Vec<&str>> {
        if self.relationship.is_some() || self.entity == EntityKind::Evidence {
            return None;
        }
        self.predicates
            .iter()
            .filter(|p| p.alias == self.primary_alias && p.field == "id")
            .filter_map(|p| {
                let mut keys = match p.operator {
                    PredicateOperator::Equal => vec![p.value.as_str()?],
                    PredicateOperator::In => {
                        let values = p.value.as_array()?;
                        if values.len() > 256 {
                            return None;
                        }
                        values
                            .iter()
                            .map(Value::as_str)
                            .collect::<Option<Vec<_>>>()?
                    }
                    _ => return None,
                };
                if keys
                    .iter()
                    .any(|id| id.len() > 4096 || id.trim().is_empty())
                {
                    return None;
                }
                keys.sort_unstable();
                keys.dedup();
                Some(keys)
            })
            .min_by_key(Vec::len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chooses_shortest_exact_set_without_synthesizing_keys_from_other_shapes() {
        let bind = |cypher| compile(cypher, &BTreeMap::new(), 12, 7, 10).unwrap().0;
        let q = bind("MATCH (c:Claim) WHERE c.id IN ['文','b','b'] RETURN c.id");
        assert_eq!(q.authority_keys().unwrap(), ["b", "文"]);
        let q = bind("MATCH (r:Resource) WHERE r.id IN ['b','a'] AND r.id = 'b' RETURN r.id");
        assert_eq!(q.authority_keys().unwrap(), ["b"]);
        assert_eq!(
            bind("MATCH (c:Claim) WHERE c.id IN [] RETURN c.id").authority_keys(),
            Some(vec![])
        );
        for sql in [
            "MATCH (r:Resource) WHERE r.id STARTS WITH 'a' RETURN r.id",
            "MATCH (c:Claim) WHERE c.subject = 'b' RETURN c.id",
            "MATCH (c:Claim)-[:OBJECT]->(r:Resource) WHERE c.id = 'a' RETURN r.id",
        ] {
            assert!(bind(sql).authority_keys().is_none());
        }
    }
}
