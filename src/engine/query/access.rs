use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AccessFailure {
    PlanInvalid,
    Unavailable,
    Failed,
    CandidateContract,
    Deadline,
}

impl AccessFailure {
    pub(super) const fn degradation_code(self) -> &'static str {
        match self {
            Self::PlanInvalid => "INDEX_PLAN_INVALID",
            Self::Unavailable => "INDEX_ACCESS_UNAVAILABLE",
            Self::Failed => "INDEX_ACCESS_FAILED",
            Self::CandidateContract => "INDEX_CANDIDATE_CONTRACT",
            Self::Deadline => "INDEX_DEADLINE_EXCEEDED",
        }
    }
}

pub(super) struct CandidateFetch {
    pub(super) ids: cognivium_types::IdSet,
    pub(super) rows_by_path: Vec<usize>,
    pub(super) operator: PhysicalOperator,
}

pub(super) struct AccessSession<'a> {
    index: &'a dyn Index,
    expected_domain: Domain,
    query: &'a BoundQuery,
    tenant: &'a TenantId,
    budget: &'a mut ResourceBudget,
    max_candidates: usize,
}

impl<'a> AccessSession<'a> {
    pub(super) fn new(
        index: &'a dyn Index,
        expected_domain: Domain,
        query: &'a BoundQuery,
        tenant: &'a TenantId,
        budget: &'a mut ResourceBudget,
        max_candidates: usize,
    ) -> Self {
        Self {
            index,
            expected_domain,
            query,
            tenant,
            budget,
            max_candidates,
        }
    }

    pub(super) fn fetch_selected(
        &mut self,
        expected_entity: EntityKind,
        expected_alias: &str,
        accesses: &[cognivium_query::SelectedAccessPath],
    ) -> std::result::Result<CandidateFetch, AccessFailure> {
        if accesses.is_empty() || accesses.len() > 3 {
            return Err(AccessFailure::PlanInvalid);
        }
        let mut intersection: Option<cognivium_types::IdSet> = None;
        let mut rows_by_path = Vec::with_capacity(accesses.len());
        let mut single_operator = None;
        for access in accesses {
            if access.entity != expected_entity || access.alias != expected_alias {
                return Err(AccessFailure::PlanInvalid);
            }
            let (candidates, operator) = if access.method == AccessMethod::MembershipLookup {
                (
                    self.fetch_membership(access)?,
                    PhysicalOperator::MembershipIndexLookup,
                )
            } else {
                let (query, capability, operator) =
                    index_query_for_access(access, self.query, self.tenant.clone())
                        .ok_or(AccessFailure::PlanInvalid)?;
                (self.search(capability, &query)?, operator)
            };
            rows_by_path.push(candidates.len());
            intersection = Some(match intersection {
                Some(current) => current.intersection(&candidates),
                None => candidates,
            });
            single_operator = Some(operator);
        }
        Ok(CandidateFetch {
            ids: intersection.unwrap_or_default(),
            rows_by_path,
            operator: if accesses.len() == 1 {
                single_operator.ok_or(AccessFailure::PlanInvalid)?
            } else {
                PhysicalOperator::CandidateIntersect
            },
        })
    }

    fn fetch_membership(
        &mut self,
        access: &cognivium_query::SelectedAccessPath,
    ) -> std::result::Result<cognivium_types::IdSet, AccessFailure> {
        let AccessConstraint::Predicate { ordinal } = access.constraint else {
            return Err(AccessFailure::PlanInvalid);
        };
        let predicate = predicate_at(self.query, ordinal)
            .filter(|predicate| predicate.alias == access.alias)
            .ok_or(AccessFailure::PlanInvalid)?;
        let keys = membership_keys(access.entity, predicate).ok_or(AccessFailure::PlanInvalid)?;
        if self.index.watermark().delta_seq.0 != self.query.snapshot {
            return Err(AccessFailure::Unavailable);
        }
        let mut union = cognivium_types::IdSet::default();
        for key in keys {
            let posting = self.fetch_exact(&predicate.field, &key)?;
            for id in posting.iter() {
                union.insert(id.clone());
                if union.len() > self.max_candidates {
                    return Err(AccessFailure::CandidateContract);
                }
            }
        }
        self.budget
            .check_deadline()
            .map_err(|_| AccessFailure::Deadline)?;
        if self.index.watermark().delta_seq.0 != self.query.snapshot {
            return Err(AccessFailure::Unavailable);
        }
        Ok(union)
    }

    pub(super) fn fetch_exact(
        &mut self,
        field: &str,
        value: &str,
    ) -> std::result::Result<cognivium_types::IdSet, AccessFailure> {
        self.search(
            QueryCapability::Exact,
            &IndexQuery::Exact {
                tenant: self.tenant.clone(),
                field: field.to_owned(),
                value: value.to_owned(),
                snapshot: CommitSeq(self.query.snapshot),
            },
        )
    }

    fn search(
        &mut self,
        capability: QueryCapability,
        query: &IndexQuery,
    ) -> std::result::Result<cognivium_types::IdSet, AccessFailure> {
        if self.index.descriptor().domain != self.expected_domain
            || !self
                .index
                .descriptor()
                .capabilities
                .queries
                .contains(&capability)
            || self.index.watermark().delta_seq.0 < self.query.snapshot
        {
            return Err(AccessFailure::Unavailable);
        }
        let candidates = self.index.search(query, self.budget).map_err(|error| {
            if error.code == "DEADLINE_EXCEEDED" {
                AccessFailure::Deadline
            } else {
                AccessFailure::Failed
            }
        })?;
        if candidates.validate().is_err()
            || candidates.domain != self.expected_domain
            || candidates.snapshot != CommitSeq(self.query.snapshot)
            || candidates.ids.len() > self.max_candidates
            || self.index.watermark().delta_seq.0 < self.query.snapshot
        {
            return Err(AccessFailure::CandidateContract);
        }
        Ok(candidates.ids)
    }
}
