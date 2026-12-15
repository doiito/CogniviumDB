#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use cognivium_common::{Digest, Result, StableError};
use serde::{Deserialize, Serialize};
use serde_json::Value;

mod authorization;
mod membership;
pub use authorization::{
    MAX_QUERY_AUTHORIZATION_FIELDS, QUERY_AUTHORIZATION_PROFILE, QueryAuthorizationPlan,
    QueryAuthorizationTarget, QueryRelationshipAuthorization, QueryRelationshipDirection,
};

#[cfg(test)]
mod authorization_tests;

const MAX_QUERY_BYTES: usize = 65_536;
const MAX_TOKENS: usize = 2_048;
pub const MAX_QUERY_ROWS: usize = 10_000;
pub const MAX_QUERY_SKIP: usize = 1_000_000;
const MAX_TRUSTED_ID_PREFIX_BYTES: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExplainMode {
    Execute,
    Explain,
    Analyze,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntityKind {
    Claim,
    Resource,
    Evidence,
}

/// Stable scalar/wire representation for a field in the governed Claim
/// query surface. JSON fields retain their canonical JSON representation and
/// do not acquire an artificial ordering.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimQueryFieldType {
    Utf8,
    Float64,
    Int64,
    UInt64,
    Json,
}

/// Fixed fields emitted by the durable `Claim` model. Dynamic
/// `attr.<name>` fields are validated separately.
pub const CLAIM_QUERY_FIELDS: [&str; 17] = [
    "id",
    "tenant_id",
    "subject",
    "predicate",
    "object",
    "status",
    "valid_from",
    "valid_to",
    "system_from",
    "system_to",
    "evidence_ids",
    "confidence",
    "text",
    "embedding",
    "observation_id",
    "attributes",
    "superseded_by",
];

/// Returns the governed query type for a fixed or bounded dynamic Claim field.
pub fn claim_query_field_type(field: &str) -> Option<ClaimQueryFieldType> {
    Some(match field {
        "id" | "tenant_id" | "subject" | "predicate" | "status" | "text" | "observation_id"
        | "superseded_by" => ClaimQueryFieldType::Utf8,
        "confidence" => ClaimQueryFieldType::Float64,
        "valid_from" | "valid_to" => ClaimQueryFieldType::Int64,
        "system_from" | "system_to" => ClaimQueryFieldType::UInt64,
        "object" | "evidence_ids" | "embedding" | "attributes" => ClaimQueryFieldType::Json,
        value
            if value
                .strip_prefix("attr.")
                .is_some_and(|name| !name.is_empty() && name.len() <= 256) =>
        {
            ClaimQueryFieldType::Json
        }
        _ => return None,
    })
}

#[derive(Debug, Clone, PartialEq)]
pub enum Expression {
    Parameter(String),
    Literal(Value),
    List(Vec<Expression>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Predicate {
    pub alias: String,
    pub field: String,
    pub operator: PredicateOperator,
    pub value: Expression,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PredicateOperator {
    Equal,
    LessThan,
    LessThanOrEqual,
    GreaterThan,
    GreaterThanOrEqual,
    StartsWith,
    In,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Projection {
    Entity(String),
    Field { alias: String, field: String },
    Count,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SortDirection {
    Ascending,
    Descending,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SortKey {
    pub alias: String,
    pub field: String,
    pub direction: SortDirection,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RelationshipKind {
    Subject,
    Object,
    EvidencedBy,
    Related,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RelationshipPattern {
    pub kind: RelationshipKind,
    pub alias: String,
    pub entity: EntityKind,
    pub min_hops: u8,
    pub max_hops: u8,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryAst {
    pub explain: ExplainMode,
    pub alias: String,
    pub entity: EntityKind,
    pub relationship: Option<RelationshipPattern>,
    pub valid_time: Option<Expression>,
    pub system_time: Option<Expression>,
    pub predicates: Vec<Predicate>,
    pub projections: Vec<Projection>,
    pub order_by: Vec<SortKey>,
    pub skip: Option<Expression>,
    pub limit: Option<Expression>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BoundPredicate {
    pub alias: String,
    pub field: String,
    pub operator: PredicateOperator,
    pub value: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BoundProjection {
    Entity { alias: String },
    Field { alias: String, field: String },
    Count,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BoundRelationship {
    pub kind: RelationshipKind,
    pub alias: String,
    pub entity: EntityKind,
    pub min_hops: u8,
    pub max_hops: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoundSortKey {
    pub alias: String,
    pub field: String,
    pub direction: SortDirection,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BoundQuery {
    pub explain: ExplainMode,
    pub primary_alias: String,
    pub entity: EntityKind,
    pub relationship: Option<BoundRelationship>,
    pub valid_time: i64,
    pub snapshot: u64,
    pub predicates: Vec<BoundPredicate>,
    pub projections: Vec<String>,
    pub return_entity: bool,
    pub output: Vec<BoundProjection>,
    pub aggregate_count: bool,
    pub order_by: Vec<BoundSortKey>,
    pub skip: usize,
    pub limit: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogicalOperator {
    TenantFilter,
    ClaimCurrentScan,
    ResourceScan,
    TemporalAsOf,
    PolicyFilter,
    PredicateFilter,
    RelationshipExpand,
    NestedLoopJoin,
    EvidenceJoin,
    PathExpand,
    Aggregate,
    Project,
    Sort,
    Skip,
    Limit,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogicalPlan {
    pub operators: Vec<LogicalOperator>,
    pub digest: Digest,
}

pub const BUILTIN_PLANNER_PROFILE: &str = "cognivium-cost-v1";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StatisticsSource {
    IncrementalCatalog,
    AuthorityScan,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryStatistics {
    pub snapshot: u64,
    pub fresh: bool,
    pub source: StatisticsSource,
    pub claim_rows: u64,
    pub resource_rows: u64,
    pub evidence_rows: u64,
    pub left_filtered_rows: u64,
    pub right_filtered_rows: u64,
    pub average_degree_milli: u64,
    pub index_watermark: u64,
    pub access_paths: Vec<AccessPathCandidate>,
    pub relationship_seeks: Vec<RelationshipSeekCandidate>,
}

pub trait StatisticsProvider: Send + Sync {
    fn statistics(&self, query: &BoundQuery) -> Result<QueryStatistics>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccessMethod {
    ExactLookup,
    RangeLookup,
    PrefixLookup,
    TemporalLookup,
    MembershipLookup,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AccessConstraint {
    Predicate {
        ordinal: u32,
    },
    Range {
        field: String,
        lower_ordinal: Option<u32>,
        upper_ordinal: Option<u32>,
    },
    ValidTime,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccessPathCandidate {
    pub method: AccessMethod,
    pub entity: EntityKind,
    pub alias: String,
    pub constraint: AccessConstraint,
    pub estimated_rows: u64,
    pub estimated_cost: u64,
    pub watermark: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectedAccessPath {
    pub method: AccessMethod,
    pub entity: EntityKind,
    pub alias: String,
    pub constraint: AccessConstraint,
    pub estimated_rows: u64,
    pub estimated_cost: u64,
    pub watermark: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RelationshipAccessStrategy {
    ClaimDriven,
    ResourceDriven,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelationshipSeekCandidate {
    pub strategy: RelationshipAccessStrategy,
    pub relationship: RelationshipKind,
    pub source_entity: EntityKind,
    pub source_alias: String,
    pub target_entity: EntityKind,
    pub target_alias: String,
    pub method: AccessMethod,
    pub estimated_lookups: u64,
    pub estimated_rows: u64,
    pub estimated_cost: u64,
    pub watermark: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectedRelationshipSeek {
    pub strategy: RelationshipAccessStrategy,
    pub relationship: RelationshipKind,
    pub source_entity: EntityKind,
    pub source_alias: String,
    pub target_entity: EntityKind,
    pub target_alias: String,
    pub method: AccessMethod,
    pub estimated_lookups: u64,
    pub estimated_rows: u64,
    pub estimated_cost: u64,
    pub watermark: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelationshipAccessPlan {
    pub strategy: RelationshipAccessStrategy,
    pub driver_paths: Vec<SelectedAccessPath>,
    pub seek: SelectedRelationshipSeek,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PhysicalOperator {
    AuthorityClaimScan,
    AuthorityResourceScan,
    ExactIndexLookup,
    RangeIndexLookup,
    PrefixIndexLookup,
    TemporalIndexLookup,
    CandidateIntersect,
    RelationshipEndpointLookup,
    ClaimThenIdentityLookup,
    ResourceThenClaimAdjacency,
    EvidenceReferenceLookup,
    BoundedAdjacencyBfs,
    StreamingCount,
    StableTopWindow,
    StablePagination,
    MembershipIndexLookup,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PhysicalPlan {
    pub planner_profile: String,
    pub operators: Vec<PhysicalOperator>,
    pub estimated_rows: u64,
    pub estimated_cost: u64,
    pub statistics_snapshot: u64,
    pub statistics_stale: bool,
    pub statistics_source: StatisticsSource,
    pub access_paths: Vec<SelectedAccessPath>,
    pub relationship_access: Option<RelationshipAccessPlan>,
    pub digest: Digest,
}

pub trait PhysicalPlanner: Send + Sync {
    fn plan(
        &self,
        query: &BoundQuery,
        logical: &LogicalPlan,
        statistics: &QueryStatistics,
    ) -> Result<PhysicalPlan>;
}

#[derive(Debug, Default, Clone, Copy)]
pub struct BuiltinCostPlanner;

impl PhysicalPlanner for BuiltinCostPlanner {
    fn plan(
        &self,
        query: &BoundQuery,
        logical: &LogicalPlan,
        statistics: &QueryStatistics,
    ) -> Result<PhysicalPlan> {
        let stale = !statistics.fresh || statistics.snapshot != query.snapshot;
        let mut operators = Vec::new();
        let estimated_rows = if query.relationship.is_some() {
            statistics
                .left_filtered_rows
                .min(statistics.right_filtered_rows)
        } else {
            statistics.left_filtered_rows
        };
        let mut access_paths = Vec::new();
        let mut relationship_access = None;
        let base_cost = match query.relationship.as_ref().map(|value| value.kind) {
            None => {
                let authority_operator = match query.entity {
                    EntityKind::Claim => PhysicalOperator::AuthorityClaimScan,
                    EntityKind::Resource => PhysicalOperator::AuthorityResourceScan,
                    EntityKind::Evidence => {
                        return Err(error(
                            "INVALID_PHYSICAL_PLAN",
                            "Evidence cannot be independently scanned",
                        ));
                    }
                };
                let authority_rows = match query.entity {
                    EntityKind::Claim => statistics.claim_rows,
                    EntityKind::Resource => statistics.resource_rows,
                    EntityKind::Evidence => 0,
                };
                let authority_cost = authority_rows.saturating_mul(AUTHORITY_ROW_COST);
                if let Some(selected) = (!stale)
                    .then(|| {
                        select_access_paths(
                            query,
                            statistics,
                            query.entity,
                            &query.primary_alias,
                            authority_rows,
                        )
                    })
                    .flatten()
                    .filter(|choice| choice.estimated_cost < authority_cost)
                {
                    operators.push(if selected.paths.len() == 1 {
                        access_operator(selected.paths[0].method)
                    } else {
                        PhysicalOperator::CandidateIntersect
                    });
                    access_paths = selected.paths;
                    selected.estimated_cost
                } else {
                    operators.push(authority_operator);
                    authority_cost
                }
            }
            Some(RelationshipKind::Subject | RelationshipKind::Object) => {
                let selected = select_relationship_access(query, statistics, stale)?;
                operators.push(relationship_strategy_operator(selected.strategy));
                if let Some(access) = selected.access {
                    if !access.driver_paths.is_empty() {
                        operators.push(if access.driver_paths.len() == 1 {
                            access_operator(access.driver_paths[0].method)
                        } else {
                            PhysicalOperator::CandidateIntersect
                        });
                    }
                    operators.push(PhysicalOperator::RelationshipEndpointLookup);
                    relationship_access = Some(access);
                }
                selected.estimated_cost
            }
            Some(RelationshipKind::EvidencedBy) => {
                operators.push(PhysicalOperator::EvidenceReferenceLookup);
                checked_cost(statistics.claim_rows, statistics.evidence_rows, 2)?
            }
            Some(RelationshipKind::Related) => {
                operators.push(PhysicalOperator::BoundedAdjacencyBfs);
                checked_cost(
                    statistics.claim_rows,
                    statistics.left_filtered_rows,
                    statistics.average_degree_milli.max(1).div_ceil(1_000),
                )?
            }
        };
        if query.aggregate_count {
            operators.push(PhysicalOperator::StreamingCount);
        }
        if query.order_by.is_empty() {
            operators.push(PhysicalOperator::StablePagination);
        } else {
            operators.push(PhysicalOperator::StableTopWindow);
        }
        let estimated_cost = base_cost
            .checked_add(query.skip as u64)
            .and_then(|value| value.checked_add(query.limit as u64))
            .ok_or_else(|| error("COST_OVERFLOW", "physical cost overflowed"))?;
        let estimated_rows = quantize_cardinality(estimated_rows);
        let estimated_cost = quantize_cardinality(estimated_cost);
        let bytes = serde_json::to_vec(&(
            &logical.digest,
            BUILTIN_PLANNER_PROFILE,
            &operators,
            estimated_rows,
            estimated_cost,
            statistics.snapshot,
            stale,
            statistics.source,
            &access_paths,
            &relationship_access,
            quantize_cardinality(statistics.claim_rows),
            quantize_cardinality(statistics.resource_rows),
            quantize_cardinality(statistics.evidence_rows),
            statistics.index_watermark,
        ))
        .map_err(|_| error("PLAN_SERIALIZATION", "physical plan serialization failed"))?;
        Ok(PhysicalPlan {
            planner_profile: BUILTIN_PLANNER_PROFILE.into(),
            operators,
            estimated_rows,
            estimated_cost,
            statistics_snapshot: statistics.snapshot,
            statistics_stale: stale,
            statistics_source: statistics.source,
            access_paths,
            relationship_access,
            digest: Digest::blake3(&bytes),
        })
    }
}

const AUTHORITY_ROW_COST: u64 = 4;
const INTERSECTION_INPUT_DIVISOR: u64 = 16;
const INTERSECTION_FIXED_COST: u64 = 8;
const MAX_COMPOSABLE_ACCESS_PATHS: usize = 3;
const MAX_ACCESS_CANDIDATES: usize = 16;

struct AccessChoice {
    paths: Vec<SelectedAccessPath>,
    estimated_cost: u64,
}

fn select_access_paths(
    query: &BoundQuery,
    statistics: &QueryStatistics,
    entity: EntityKind,
    alias: &str,
    authority_rows: u64,
) -> Option<AccessChoice> {
    let mut candidates: Vec<_> = statistics
        .access_paths
        .iter()
        .filter(|candidate| access_candidate_matches(query, candidate, entity, alias))
        .collect();
    candidates.sort_by_key(|candidate| {
        (
            &candidate.constraint,
            candidate.estimated_cost,
            candidate.estimated_rows,
            candidate.method,
            candidate.alias.as_str(),
            std::cmp::Reverse(candidate.watermark),
        )
    });
    candidates.dedup_by(|left, right| left.constraint == right.constraint);
    candidates.sort_by_key(|candidate| {
        (
            candidate.method,
            &candidate.constraint,
            candidate.alias.as_str(),
            candidate.estimated_rows,
            candidate.estimated_cost,
            candidate.watermark,
        )
    });
    candidates.truncate(MAX_ACCESS_CANDIDATES);

    let mut combinations = Vec::new();
    for first in 0..candidates.len() {
        combinations.push(vec![candidates[first]]);
        for second in first + 1..candidates.len() {
            combinations.push(vec![candidates[first], candidates[second]]);
            for third in second + 1..candidates.len() {
                combinations.push(vec![
                    candidates[first],
                    candidates[second],
                    candidates[third],
                ]);
            }
        }
    }
    combinations
        .into_iter()
        .filter(|paths| paths.len() <= MAX_COMPOSABLE_ACCESS_PATHS)
        .map(|paths| {
            let estimated_rows = estimate_intersection_rows(&paths, authority_rows);
            let lookup_cost = paths
                .iter()
                .fold(0_u64, |cost, path| cost.saturating_add(path.estimated_cost));
            let intersection_cost = if paths.len() == 1 {
                0
            } else {
                paths
                    .iter()
                    .fold(0_u64, |rows, path| rows.saturating_add(path.estimated_rows))
                    .div_ceil(INTERSECTION_INPUT_DIVISOR)
                    .saturating_add(INTERSECTION_FIXED_COST)
            };
            let estimated_cost = lookup_cost
                .saturating_add(intersection_cost)
                .saturating_add(estimated_rows.saturating_mul(AUTHORITY_ROW_COST));
            AccessChoice {
                paths: paths
                    .into_iter()
                    .map(|path| SelectedAccessPath {
                        method: path.method,
                        entity: path.entity,
                        alias: path.alias.clone(),
                        constraint: path.constraint.clone(),
                        estimated_rows: quantize_cardinality(path.estimated_rows),
                        estimated_cost: quantize_cardinality(path.estimated_cost),
                        watermark: path.watermark,
                    })
                    .collect(),
                estimated_cost,
            }
        })
        .min_by_key(|choice| {
            (
                choice.estimated_cost,
                choice.paths.len(),
                choice
                    .paths
                    .iter()
                    .map(|path| (path.method, path.constraint.clone()))
                    .collect::<Vec<_>>(),
            )
        })
}

fn access_candidate_matches(
    query: &BoundQuery,
    candidate: &AccessPathCandidate,
    entity: EntityKind,
    alias: &str,
) -> bool {
    if candidate.entity != entity
        || candidate.alias != alias
        || candidate.watermark < query.snapshot
    {
        return false;
    }
    match &candidate.constraint {
        AccessConstraint::Predicate { ordinal } => usize::try_from(*ordinal)
            .ok()
            .and_then(|ordinal| query.predicates.get(ordinal))
            .is_some_and(|predicate| {
                predicate.alias == candidate.alias
                    && access_method_matches(candidate.method, predicate.operator, &predicate.value)
            }),
        AccessConstraint::Range {
            field,
            lower_ordinal,
            upper_ordinal,
        } => {
            candidate.method == AccessMethod::RangeLookup
                && (lower_ordinal.is_some() || upper_ordinal.is_some())
                && range_bound_predicate(query, &candidate.alias, field, *lower_ordinal, true)
                    .zip(range_bound_predicate(
                        query,
                        &candidate.alias,
                        field,
                        *upper_ordinal,
                        false,
                    ))
                    .is_some_and(|(lower, upper)| match (lower, upper) {
                        (Some(lower), Some(upper)) => ordered_value_type(lower)
                            .zip(ordered_value_type(upper))
                            .is_some_and(|(left, right)| left == right),
                        (Some(value), None) | (None, Some(value)) => {
                            ordered_value_type(value).is_some()
                        }
                        (None, None) => false,
                    })
        }
        AccessConstraint::ValidTime => {
            candidate.method == AccessMethod::TemporalLookup
                && candidate.entity == EntityKind::Resource
        }
    }
}

fn range_bound_predicate<'a>(
    query: &'a BoundQuery,
    alias: &str,
    field: &str,
    ordinal: Option<u32>,
    lower: bool,
) -> Option<Option<&'a Value>> {
    let Some(ordinal) = ordinal else {
        return Some(None);
    };
    let predicate = usize::try_from(ordinal)
        .ok()
        .and_then(|ordinal| query.predicates.get(ordinal))?;
    let direction_matches = if lower {
        matches!(
            predicate.operator,
            PredicateOperator::GreaterThan | PredicateOperator::GreaterThanOrEqual
        )
    } else {
        matches!(
            predicate.operator,
            PredicateOperator::LessThan | PredicateOperator::LessThanOrEqual
        )
    };
    (predicate.alias == alias && predicate.field == field && direction_matches)
        .then_some(Some(&predicate.value))
}

fn ordered_value_type(value: &Value) -> Option<bool> {
    if value.is_number() {
        Some(true)
    } else if value.is_string() {
        Some(false)
    } else {
        None
    }
}

struct RelationshipChoice {
    strategy: RelationshipAccessStrategy,
    access: Option<RelationshipAccessPlan>,
    estimated_cost: u64,
}

fn select_relationship_access(
    query: &BoundQuery,
    statistics: &QueryStatistics,
    stale: bool,
) -> Result<RelationshipChoice> {
    let relationship = query.relationship.as_ref().ok_or_else(|| {
        error(
            "INVALID_PHYSICAL_PLAN",
            "relationship access requires a bound relationship",
        )
    })?;
    let authority_scan_cost = statistics
        .claim_rows
        .checked_add(statistics.resource_rows)
        .and_then(|rows| rows.checked_mul(AUTHORITY_ROW_COST))
        .ok_or_else(|| error("COST_OVERFLOW", "relationship scan cost overflowed"))?;
    let claim_authority_cost = checked_cost(
        authority_scan_cost,
        statistics.left_filtered_rows,
        RELATIONSHIP_PROBE_COST,
    )?;
    let resource_authority_cost = checked_cost(
        authority_scan_cost,
        statistics.right_filtered_rows,
        statistics
            .average_degree_milli
            .max(1)
            .div_ceil(1_000)
            .saturating_mul(RELATIONSHIP_PROBE_COST),
    )?;
    if stale {
        return Ok(RelationshipChoice {
            strategy: RelationshipAccessStrategy::ClaimDriven,
            access: None,
            estimated_cost: claim_authority_cost,
        });
    }
    let mut best = if claim_authority_cost <= resource_authority_cost {
        RelationshipChoice {
            strategy: RelationshipAccessStrategy::ClaimDriven,
            access: None,
            estimated_cost: claim_authority_cost,
        }
    } else {
        RelationshipChoice {
            strategy: RelationshipAccessStrategy::ResourceDriven,
            access: None,
            estimated_cost: resource_authority_cost,
        }
    };
    let mut seeks: Vec<_> = statistics
        .relationship_seeks
        .iter()
        .filter(|candidate| relationship_seek_matches(query, relationship, candidate))
        .collect();
    seeks.sort_by_key(|seek| {
        (
            seek.strategy,
            seek.source_entity,
            seek.source_alias.as_str(),
            seek.target_entity,
            seek.target_alias.as_str(),
            seek.relationship,
            seek.method,
            seek.estimated_cost,
            seek.estimated_rows,
            std::cmp::Reverse(seek.watermark),
        )
    });
    for seek in seeks {
        let (driver_rows, driver_filtered_rows) = match seek.strategy {
            RelationshipAccessStrategy::ClaimDriven => {
                (statistics.claim_rows, statistics.left_filtered_rows)
            }
            RelationshipAccessStrategy::ResourceDriven => {
                (statistics.resource_rows, statistics.right_filtered_rows)
            }
        };
        let authority_driver_cost = driver_rows.saturating_mul(AUTHORITY_ROW_COST);
        let driver = select_access_paths(
            query,
            statistics,
            seek.source_entity,
            &seek.source_alias,
            driver_rows,
        )
        .filter(|choice| choice.estimated_cost < authority_driver_cost);
        let driver_cost = driver
            .as_ref()
            .map_or(authority_driver_cost, |choice| choice.estimated_cost);
        let estimated_cost = driver_cost
            .checked_add(seek.estimated_cost)
            .and_then(|cost| {
                cost.checked_add(
                    driver_filtered_rows
                        .min(seek.estimated_rows)
                        .saturating_mul(RELATIONSHIP_PROBE_COST),
                )
            })
            .ok_or_else(|| error("COST_OVERFLOW", "relationship seek cost overflowed"))?;
        let access = RelationshipAccessPlan {
            strategy: seek.strategy,
            driver_paths: driver.map_or_else(Vec::new, |choice| choice.paths),
            seek: SelectedRelationshipSeek {
                strategy: seek.strategy,
                relationship: seek.relationship,
                source_entity: seek.source_entity,
                source_alias: seek.source_alias.clone(),
                target_entity: seek.target_entity,
                target_alias: seek.target_alias.clone(),
                method: seek.method,
                estimated_lookups: quantize_cardinality(seek.estimated_lookups),
                estimated_rows: quantize_cardinality(seek.estimated_rows),
                estimated_cost: quantize_cardinality(seek.estimated_cost),
                watermark: seek.watermark,
            },
        };
        if estimated_cost < best.estimated_cost {
            best = RelationshipChoice {
                strategy: seek.strategy,
                access: Some(access),
                estimated_cost,
            };
        }
    }
    Ok(best)
}

fn relationship_seek_matches(
    query: &BoundQuery,
    relationship: &BoundRelationship,
    candidate: &RelationshipSeekCandidate,
) -> bool {
    if candidate.watermark < query.snapshot
        || candidate.relationship != relationship.kind
        || candidate.method != AccessMethod::ExactLookup
    {
        return false;
    }
    match candidate.strategy {
        RelationshipAccessStrategy::ClaimDriven => {
            candidate.source_entity == query.entity
                && candidate.source_alias == query.primary_alias
                && candidate.target_entity == relationship.entity
                && candidate.target_alias == relationship.alias
        }
        RelationshipAccessStrategy::ResourceDriven => {
            candidate.source_entity == relationship.entity
                && candidate.source_alias == relationship.alias
                && candidate.target_entity == query.entity
                && candidate.target_alias == query.primary_alias
        }
    }
}

const RELATIONSHIP_PROBE_COST: u64 = 3;

const fn relationship_strategy_operator(strategy: RelationshipAccessStrategy) -> PhysicalOperator {
    match strategy {
        RelationshipAccessStrategy::ClaimDriven => PhysicalOperator::ClaimThenIdentityLookup,
        RelationshipAccessStrategy::ResourceDriven => PhysicalOperator::ResourceThenClaimAdjacency,
    }
}

fn estimate_intersection_rows(paths: &[&AccessPathCandidate], authority_rows: u64) -> u64 {
    if paths.is_empty() || authority_rows == 0 {
        return 0;
    }
    let mut estimate = authority_rows as u128;
    for path in paths {
        estimate = estimate
            .saturating_mul(path.estimated_rows as u128)
            .div_ceil(authority_rows as u128);
    }
    let minimum = paths
        .iter()
        .map(|path| path.estimated_rows)
        .min()
        .unwrap_or_default();
    u64::try_from(estimate).unwrap_or(u64::MAX).min(minimum)
}

fn access_method_matches(method: AccessMethod, operator: PredicateOperator, value: &Value) -> bool {
    match method {
        AccessMethod::ExactLookup => operator == PredicateOperator::Equal,
        AccessMethod::MembershipLookup => operator == PredicateOperator::In && value.is_array(),
        AccessMethod::RangeLookup => {
            (value.is_string() || value.is_number())
                && matches!(
                    operator,
                    PredicateOperator::LessThan
                        | PredicateOperator::LessThanOrEqual
                        | PredicateOperator::GreaterThan
                        | PredicateOperator::GreaterThanOrEqual
                )
        }
        AccessMethod::PrefixLookup => {
            operator == PredicateOperator::StartsWith && value.is_string()
        }
        AccessMethod::TemporalLookup => false,
    }
}

const fn access_operator(method: AccessMethod) -> PhysicalOperator {
    match method {
        AccessMethod::ExactLookup => PhysicalOperator::ExactIndexLookup,
        AccessMethod::MembershipLookup => PhysicalOperator::MembershipIndexLookup,
        AccessMethod::RangeLookup => PhysicalOperator::RangeIndexLookup,
        AccessMethod::PrefixLookup => PhysicalOperator::PrefixIndexLookup,
        AccessMethod::TemporalLookup => PhysicalOperator::TemporalIndexLookup,
    }
}

fn checked_cost(base: u64, rows: u64, per_row: u64) -> Result<u64> {
    rows.checked_mul(per_row)
        .and_then(|value| value.checked_add(base))
        .ok_or_else(|| error("COST_OVERFLOW", "physical cost overflowed"))
}

pub const fn quantize_cardinality(value: u64) -> u64 {
    if value == 0 {
        0
    } else {
        value.saturating_add(15) / 16 * 16
    }
}

pub fn compile(
    query: &str,
    parameters: &BTreeMap<String, Value>,
    durable_head: u64,
    default_valid_time: i64,
    max_rows: usize,
) -> Result<(BoundQuery, LogicalPlan)> {
    let ast = Parser::new(lex(query)?)?.parse()?;
    let bound = bind(ast, parameters, durable_head, default_valid_time, max_rows)?;
    let plan = plan(&bound)?;
    Ok((bound, plan))
}

/// Compile a previously valid request under an additional trusted row cap.
/// The caller's LIMIT is validated against its original budget first; the
/// extra cap can only reduce the bound result limit before planning.
pub fn compile_with_row_cap(
    query: &str,
    parameters: &BTreeMap<String, Value>,
    durable_head: u64,
    default_valid_time: i64,
    max_rows: usize,
    trusted_cap: usize,
) -> Result<(BoundQuery, LogicalPlan)> {
    compile_with_row_cap_and_primary_id_prefix(
        query,
        parameters,
        durable_head,
        default_valid_time,
        max_rows,
        trusted_cap,
        None,
    )
}

/// Conjoin an operator-verified predicate before authorization and planning.
/// This is an internal trust-boundary API; the prefix must not come from a
/// client request. The original LIMIT is validated before the trusted cap.
pub fn compile_with_row_cap_and_primary_id_prefix(
    query: &str,
    parameters: &BTreeMap<String, Value>,
    durable_head: u64,
    default_valid_time: i64,
    max_rows: usize,
    trusted_cap: usize,
    primary_id_prefix: Option<&str>,
) -> Result<(BoundQuery, LogicalPlan)> {
    if trusted_cap == 0 || trusted_cap > max_rows {
        return Err(error("INVALID_BUDGET", "trusted row cap is invalid"));
    }
    let ast = Parser::new(lex(query)?)?.parse()?;
    let mut bound = bind(ast, parameters, durable_head, default_valid_time, max_rows)?;
    bound.limit = bound.limit.min(trusted_cap);
    if let Some(prefix) = primary_id_prefix {
        if prefix.is_empty()
            || prefix.len() > MAX_TRUSTED_ID_PREFIX_BYTES
            || prefix.trim() != prefix
            || prefix.chars().any(char::is_control)
        {
            return Err(error(
                "INVALID_HOOK_PREDICATE",
                "trusted ID prefix is invalid",
            ));
        }
        validate_field(bound.entity, "id")?;
        bound.predicates.push(BoundPredicate {
            alias: bound.primary_alias.clone(),
            field: "id".into(),
            operator: PredicateOperator::StartsWith,
            value: Value::String(prefix.to_owned()),
        });
    }
    let plan = plan(&bound)?;
    Ok((bound, plan))
}

fn bind(
    ast: QueryAst,
    parameters: &BTreeMap<String, Value>,
    durable_head: u64,
    default_valid_time: i64,
    max_rows: usize,
) -> Result<BoundQuery> {
    if max_rows == 0 || max_rows > MAX_QUERY_ROWS {
        return Err(error("INVALID_BUDGET", "max_rows must be within 1..10000"));
    }
    let snapshot = ast
        .system_time
        .as_ref()
        .map(|value| unsigned(value, parameters, "system time"))
        .transpose()?
        .unwrap_or(durable_head);
    if snapshot > durable_head {
        return Err(error(
            "FUTURE_SNAPSHOT",
            "system time is newer than durable head",
        ));
    }
    let valid_time = ast
        .valid_time
        .as_ref()
        .map(|value| signed(value, parameters, "valid time"))
        .transpose()?
        .unwrap_or(default_valid_time);
    let requested_limit = ast
        .limit
        .as_ref()
        .map(|value| unsigned(value, parameters, "limit"))
        .transpose()?
        .unwrap_or(100.min(max_rows as u64));
    let requested_limit = usize::try_from(requested_limit)
        .map_err(|_| error("INVALID_LIMIT", "limit exceeds platform range"))?;
    if requested_limit == 0 || requested_limit > max_rows || requested_limit > MAX_QUERY_ROWS {
        return Err(error(
            "INVALID_LIMIT",
            "limit must be within the QueryContext row budget",
        ));
    }
    let skip = ast
        .skip
        .as_ref()
        .map(|value| unsigned(value, parameters, "skip"))
        .transpose()?
        .unwrap_or(0);
    let skip =
        usize::try_from(skip).map_err(|_| error("INVALID_SKIP", "skip exceeds platform range"))?;
    if skip > MAX_QUERY_SKIP {
        return Err(error("INVALID_SKIP", "skip must be within 0..1000000"));
    }
    skip.checked_add(requested_limit)
        .ok_or_else(|| error("INVALID_PAGINATION", "skip plus limit overflowed"))?;
    let mut predicates = Vec::with_capacity(ast.predicates.len());
    let mut membership = membership::MembershipBudget::default();
    for predicate in &ast.predicates {
        let entity = entity_for_alias(&ast, &predicate.alias)?;
        validate_field(entity, &predicate.field)?;
        predicates.push(BoundPredicate {
            alias: predicate.alias.clone(),
            field: predicate.field.clone(),
            operator: predicate.operator,
            value: if predicate.operator == PredicateOperator::In {
                membership.bind(entity, &predicate.field, &predicate.value, parameters)?
            } else {
                let value = resolve(&predicate.value, parameters)?;
                validate_predicate_value(entity, &predicate.field, predicate.operator, value)?;
                value.clone()
            },
        });
    }
    let mut projections = Vec::new();
    let mut return_entity = false;
    let mut output = Vec::new();
    let mut aggregate_count = false;
    for projection in &ast.projections {
        match projection {
            Projection::Entity(alias) => {
                entity_for_alias(&ast, alias)?;
                if ast.relationship.is_none() && alias == &ast.alias {
                    return_entity = true;
                }
                output.push(BoundProjection::Entity {
                    alias: alias.clone(),
                });
            }
            Projection::Field { alias, field } => {
                validate_field(entity_for_alias(&ast, alias)?, field)?;
                if ast.relationship.is_none() && alias == &ast.alias {
                    projections.push(field.clone());
                }
                output.push(BoundProjection::Field {
                    alias: alias.clone(),
                    field: field.clone(),
                });
            }
            Projection::Count => {
                aggregate_count = true;
                output.push(BoundProjection::Count);
            }
        }
    }
    if aggregate_count && output.len() != 1 {
        return Err(error(
            "UNSUPPORTED_AGGREGATION",
            "COUNT cannot be mixed with non-aggregate projections",
        ));
    }
    if aggregate_count && !ast.order_by.is_empty() {
        return Err(error(
            "UNSUPPORTED_AGGREGATION",
            "COUNT cannot be combined with ORDER BY",
        ));
    }
    let mut order_by = Vec::with_capacity(ast.order_by.len());
    for sort in &ast.order_by {
        let entity = entity_for_alias(&ast, &sort.alias)?;
        validate_field(entity, &sort.field)?;
        if entity == EntityKind::Claim
            && claim_query_field_type(&sort.field) == Some(ClaimQueryFieldType::Json)
        {
            return Err(error(
                "INVALID_ORDER_BY",
                "Claim JSON fields do not define an ordering",
            ));
        }
        if !output.iter().any(|projection| {
            matches!(projection, BoundProjection::Field { alias, field } if alias == &sort.alias && field == &sort.field)
        }) {
            return Err(error(
                "INVALID_ORDER_BY",
                "ORDER BY field must be present in RETURN",
            ));
        }
        order_by.push(BoundSortKey {
            alias: sort.alias.clone(),
            field: sort.field.clone(),
            direction: sort.direction,
        });
    }
    if ast.relationship.is_none() && return_entity && !projections.is_empty() {
        return Err(error(
            "UNSUPPORTED_QUERY",
            "entity and field projections cannot be mixed in this query version",
        ));
    }
    Ok(BoundQuery {
        explain: ast.explain,
        primary_alias: ast.alias,
        entity: ast.entity,
        relationship: ast.relationship.map(|value| BoundRelationship {
            kind: value.kind,
            alias: value.alias,
            entity: value.entity,
            min_hops: value.min_hops,
            max_hops: value.max_hops,
        }),
        valid_time,
        snapshot,
        predicates,
        projections,
        return_entity,
        output,
        aggregate_count,
        order_by,
        skip,
        limit: requested_limit,
    })
}

fn plan(query: &BoundQuery) -> Result<LogicalPlan> {
    let authorization = query.authorization_plan()?;
    let scan = match query.entity {
        EntityKind::Claim => LogicalOperator::ClaimCurrentScan,
        EntityKind::Resource => LogicalOperator::ResourceScan,
        EntityKind::Evidence => {
            return Err(error(
                "UNSUPPORTED_QUERY",
                "Evidence can only be accessed through EVIDENCED_BY",
            ));
        }
    };
    let mut operators = vec![
        LogicalOperator::TenantFilter,
        scan,
        LogicalOperator::TemporalAsOf,
        LogicalOperator::PolicyFilter,
    ];
    if !query.predicates.is_empty() {
        operators.push(LogicalOperator::PredicateFilter);
    }
    if query
        .relationship
        .as_ref()
        .is_some_and(|relationship| relationship.kind == RelationshipKind::EvidencedBy)
    {
        operators.push(LogicalOperator::EvidenceJoin);
    } else if query
        .relationship
        .as_ref()
        .is_some_and(|relationship| relationship.kind == RelationshipKind::Related)
    {
        operators.push(LogicalOperator::PathExpand);
    } else if query.relationship.is_some() {
        operators.push(LogicalOperator::RelationshipExpand);
        operators.push(LogicalOperator::NestedLoopJoin);
    }
    if query.aggregate_count {
        operators.push(LogicalOperator::Aggregate);
    }
    operators.push(LogicalOperator::Project);
    if !query.order_by.is_empty() {
        operators.push(LogicalOperator::Sort);
    }
    if query.skip > 0 {
        operators.push(LogicalOperator::Skip);
    }
    operators.push(LogicalOperator::Limit);
    let bytes = serde_json::to_vec(&(
        query.entity,
        &query.primary_alias,
        &query.relationship,
        query.valid_time,
        query.snapshot,
        &query.predicates,
        &query.projections,
        query.return_entity,
        &query.output,
        query.aggregate_count,
        &query.order_by,
        query.skip,
        query.limit,
        authorization.digest(),
        &operators,
    ))
    .map_err(|_| error("PLAN_SERIALIZATION", "logical plan serialization failed"))?;
    Ok(LogicalPlan {
        operators,
        digest: Digest::blake3(&bytes),
    })
}

fn entity_for_alias(ast: &QueryAst, alias: &str) -> Result<EntityKind> {
    if alias == ast.alias {
        return Ok(ast.entity);
    }
    ast.relationship
        .as_ref()
        .filter(|relationship| relationship.alias == alias)
        .map(|relationship| relationship.entity)
        .ok_or_else(|| error("UNKNOWN_ALIAS", "field alias is not declared by MATCH"))
}

fn validate_field(entity: EntityKind, field: &str) -> Result<()> {
    let valid = match entity {
        EntityKind::Claim => claim_query_field_type(field).is_some(),
        EntityKind::Resource => {
            matches!(
                field,
                "id" | "kind" | "version" | "system_from" | "system_to" | "deleted"
            ) || field
                .strip_prefix("attr.")
                .is_some_and(|name| !name.is_empty() && name.len() <= 256)
        }
        EntityKind::Evidence => matches!(
            field,
            "id" | "artifact_id"
                | "artifact_version"
                | "artifact_system_from"
                | "artifact_uri"
                | "content_hash"
                | "locator"
                | "trust"
                | "commit_seq"
        ),
    };
    if valid {
        Ok(())
    } else {
        Err(error(
            "UNKNOWN_FIELD",
            "field is not available for this label",
        ))
    }
}

fn resolve<'a>(
    expression: &'a Expression,
    parameters: &'a BTreeMap<String, Value>,
) -> Result<&'a Value> {
    match expression {
        Expression::Literal(value) => Ok(value),
        Expression::List(_) => Err(error("PARAMETER_TYPE", "expected a scalar expression")),
        Expression::Parameter(name) => parameters.get(name).ok_or_else(|| {
            error(
                "MISSING_PARAMETER",
                format!("parameter ${name} is required"),
            )
        }),
    }
}

fn validate_predicate_value(
    entity: EntityKind,
    field: &str,
    operator: PredicateOperator,
    value: &Value,
) -> Result<()> {
    if entity == EntityKind::Claim {
        let field_type = claim_query_field_type(field)
            .ok_or_else(|| error("UNKNOWN_FIELD", "Claim query field is unavailable"))?;
        let equal_null = operator == PredicateOperator::Equal && value.is_null();
        let compatible = equal_null
            || match (field_type, operator) {
                (ClaimQueryFieldType::Utf8, PredicateOperator::Equal)
                | (ClaimQueryFieldType::Utf8, PredicateOperator::StartsWith)
                | (ClaimQueryFieldType::Utf8, PredicateOperator::LessThan)
                | (ClaimQueryFieldType::Utf8, PredicateOperator::LessThanOrEqual)
                | (ClaimQueryFieldType::Utf8, PredicateOperator::GreaterThan)
                | (ClaimQueryFieldType::Utf8, PredicateOperator::GreaterThanOrEqual) => {
                    value.is_string()
                }
                (ClaimQueryFieldType::Float64, PredicateOperator::Equal)
                | (ClaimQueryFieldType::Float64, PredicateOperator::LessThan)
                | (ClaimQueryFieldType::Float64, PredicateOperator::LessThanOrEqual)
                | (ClaimQueryFieldType::Float64, PredicateOperator::GreaterThan)
                | (ClaimQueryFieldType::Float64, PredicateOperator::GreaterThanOrEqual) => {
                    value.as_f64().is_some()
                }
                (ClaimQueryFieldType::Int64, PredicateOperator::Equal)
                | (ClaimQueryFieldType::Int64, PredicateOperator::LessThan)
                | (ClaimQueryFieldType::Int64, PredicateOperator::LessThanOrEqual)
                | (ClaimQueryFieldType::Int64, PredicateOperator::GreaterThan)
                | (ClaimQueryFieldType::Int64, PredicateOperator::GreaterThanOrEqual) => {
                    value.as_i64().is_some()
                }
                (ClaimQueryFieldType::UInt64, PredicateOperator::Equal)
                | (ClaimQueryFieldType::UInt64, PredicateOperator::LessThan)
                | (ClaimQueryFieldType::UInt64, PredicateOperator::LessThanOrEqual)
                | (ClaimQueryFieldType::UInt64, PredicateOperator::GreaterThan)
                | (ClaimQueryFieldType::UInt64, PredicateOperator::GreaterThanOrEqual) => {
                    value.as_u64().is_some()
                }
                (ClaimQueryFieldType::Json, PredicateOperator::Equal) => true,
                _ => false,
            };
        if !compatible {
            return Err(error(
                "PARAMETER_TYPE",
                "Claim predicate value or operator is incompatible with its field",
            ));
        }
        return Ok(());
    }
    let valid = match operator {
        PredicateOperator::Equal => true,
        PredicateOperator::In => false,
        PredicateOperator::StartsWith => value.is_string(),
        PredicateOperator::LessThan
        | PredicateOperator::LessThanOrEqual
        | PredicateOperator::GreaterThan
        | PredicateOperator::GreaterThanOrEqual => value.is_string() || value.is_number(),
    };
    if valid {
        Ok(())
    } else {
        Err(error(
            "PARAMETER_TYPE",
            "predicate value is incompatible with its operator",
        ))
    }
}

fn unsigned(
    expression: &Expression,
    parameters: &BTreeMap<String, Value>,
    label: &str,
) -> Result<u64> {
    resolve(expression, parameters)?.as_u64().ok_or_else(|| {
        error(
            "PARAMETER_TYPE",
            format!("{label} must be an unsigned integer"),
        )
    })
}

fn signed(
    expression: &Expression,
    parameters: &BTreeMap<String, Value>,
    label: &str,
) -> Result<i64> {
    resolve(expression, parameters)?
        .as_i64()
        .ok_or_else(|| error("PARAMETER_TYPE", format!("{label} must be an integer")))
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Word(String),
    Parameter(String),
    String(String),
    Integer(u64),
    LeftParen,
    RightParen,
    LeftBracket,
    RightBracket,
    Colon,
    Dot,
    Comma,
    Equal,
    LessThan,
    LessThanOrEqual,
    GreaterThan,
    GreaterThanOrEqual,
    Minus,
    ArrowRight,
    Star,
    Semicolon,
}

fn lex(input: &str) -> Result<Vec<Token>> {
    if input.is_empty() || input.len() > MAX_QUERY_BYTES {
        return Err(error(
            "INVALID_QUERY",
            "query length is outside the supported range",
        ));
    }
    let chars: Vec<char> = input.chars().collect();
    let mut tokens = Vec::new();
    let mut cursor = 0;
    while cursor < chars.len() {
        let value = chars[cursor];
        if value.is_whitespace() {
            cursor += 1;
            continue;
        }
        if tokens.len() >= MAX_TOKENS {
            return Err(error("QUERY_TOO_COMPLEX", "query token budget exceeded"));
        }
        let token = match value {
            '(' => Token::LeftParen,
            ')' => Token::RightParen,
            '[' => Token::LeftBracket,
            ']' => Token::RightBracket,
            ':' => Token::Colon,
            '.' => Token::Dot,
            ',' => Token::Comma,
            '=' => Token::Equal,
            '<' if chars.get(cursor + 1) == Some(&'=') => {
                cursor += 1;
                Token::LessThanOrEqual
            }
            '<' => Token::LessThan,
            '>' if chars.get(cursor + 1) == Some(&'=') => {
                cursor += 1;
                Token::GreaterThanOrEqual
            }
            '>' => Token::GreaterThan,
            '*' => Token::Star,
            '-' if chars.get(cursor + 1) == Some(&'>') => {
                cursor += 1;
                Token::ArrowRight
            }
            '-' => Token::Minus,
            ';' => Token::Semicolon,
            '$' => {
                cursor += 1;
                let name = take_identifier(&chars, &mut cursor);
                if name.is_empty() {
                    return Err(error("INVALID_QUERY", "parameter name is missing"));
                }
                tokens.push(Token::Parameter(name));
                continue;
            }
            '\'' => {
                cursor += 1;
                let mut text = String::new();
                let mut closed = false;
                while cursor < chars.len() {
                    match chars[cursor] {
                        '\\' if cursor + 1 < chars.len() => {
                            cursor += 1;
                            text.push(chars[cursor]);
                        }
                        '\'' => {
                            closed = true;
                            cursor += 1;
                            break;
                        }
                        character => text.push(character),
                    }
                    cursor += 1;
                }
                if !closed {
                    return Err(error("INVALID_QUERY", "unterminated string literal"));
                }
                tokens.push(Token::String(text));
                continue;
            }
            character if character.is_ascii_digit() => {
                let start = cursor;
                while cursor < chars.len() && chars[cursor].is_ascii_digit() {
                    cursor += 1;
                }
                let number: String = chars[start..cursor].iter().collect();
                let parsed = number
                    .parse()
                    .map_err(|_| error("INVALID_QUERY", "integer literal is too large"))?;
                tokens.push(Token::Integer(parsed));
                continue;
            }
            character if identifier_start(character) => {
                tokens.push(Token::Word(take_identifier(&chars, &mut cursor)));
                continue;
            }
            _ => {
                return Err(error(
                    "INVALID_QUERY",
                    "query contains an unsupported token",
                ));
            }
        };
        tokens.push(token);
        cursor += 1;
    }
    Ok(tokens)
}

fn take_identifier(chars: &[char], cursor: &mut usize) -> String {
    let start = *cursor;
    while *cursor < chars.len() && identifier_continue(chars[*cursor]) {
        *cursor += 1;
    }
    chars[start..*cursor].iter().collect()
}

fn identifier_start(value: char) -> bool {
    value.is_ascii_alphabetic() || value == '_'
}

fn identifier_continue(value: char) -> bool {
    value.is_ascii_alphanumeric() || value == '_'
}

#[derive(Debug)]
struct Parser {
    tokens: Vec<Token>,
    cursor: usize,
}

impl Parser {
    fn new(tokens: Vec<Token>) -> Result<Self> {
        if tokens.is_empty() {
            return Err(error("INVALID_QUERY", "query is empty"));
        }
        Ok(Self { tokens, cursor: 0 })
    }

    fn parse(mut self) -> Result<QueryAst> {
        let explain = if self.consume_word("EXPLAIN") {
            if self.consume_word("ANALYZE") {
                ExplainMode::Analyze
            } else {
                ExplainMode::Explain
            }
        } else {
            ExplainMode::Execute
        };
        self.expect_word("MATCH")?;
        self.expect(Token::LeftParen)?;
        let alias = self.word("node alias")?;
        self.expect(Token::Colon)?;
        let entity = match self.word("node label")?.to_ascii_lowercase().as_str() {
            "claim" => EntityKind::Claim,
            "resource" => EntityKind::Resource,
            _ => {
                return Err(error(
                    "UNKNOWN_LABEL",
                    "only Claim and Resource are supported",
                ));
            }
        };
        self.expect(Token::RightParen)?;
        let relationship = if self.consume(Token::Minus) {
            if entity != EntityKind::Claim {
                return Err(error(
                    "INVALID_RELATIONSHIP",
                    "relationship traversal must start from Claim",
                ));
            }
            self.expect(Token::LeftBracket)?;
            self.expect(Token::Colon)?;
            let kind = match self
                .word("relationship type")?
                .to_ascii_lowercase()
                .as_str()
            {
                "subject" => RelationshipKind::Subject,
                "object" => RelationshipKind::Object,
                "evidenced_by" => RelationshipKind::EvidencedBy,
                "related" => RelationshipKind::Related,
                _ => {
                    return Err(error(
                        "UNKNOWN_RELATIONSHIP",
                        "only SUBJECT, OBJECT, EVIDENCED_BY and RELATED relationships are supported",
                    ));
                }
            };
            let (min_hops, max_hops) = if kind == RelationshipKind::Related {
                self.expect(Token::Star)?;
                let min_hops = self.integer("minimum hop count")?;
                self.expect(Token::Dot)?;
                self.expect(Token::Dot)?;
                let max_hops = self.integer("maximum hop count")?;
                if min_hops != 1 || !(1..=8).contains(&max_hops) {
                    return Err(error(
                        "INVALID_PATH_BOUNDS",
                        "RELATED requires bounds *1..N where N is within 1..8",
                    ));
                }
                (min_hops as u8, max_hops as u8)
            } else {
                (1, 1)
            };
            self.expect(Token::RightBracket)?;
            self.expect(Token::ArrowRight)?;
            self.expect(Token::LeftParen)?;
            let related_alias = self.word("related node alias")?;
            if related_alias == alias {
                return Err(error("DUPLICATE_ALIAS", "MATCH aliases must be distinct"));
            }
            self.expect(Token::Colon)?;
            let related_label = self.word("related node label")?.to_ascii_lowercase();
            let related_entity = match (kind, related_label.as_str()) {
                (RelationshipKind::Subject | RelationshipKind::Object, "resource") => {
                    EntityKind::Resource
                }
                (RelationshipKind::EvidencedBy, "evidence") => EntityKind::Evidence,
                (RelationshipKind::Related, "claim") => EntityKind::Claim,
                _ => {
                    return Err(error(
                        "INVALID_RELATIONSHIP",
                        "relationship endpoint label is incompatible with its type",
                    ));
                }
            };
            self.expect(Token::RightParen)?;
            Some(RelationshipPattern {
                kind,
                alias: related_alias,
                entity: related_entity,
                min_hops,
                max_hops,
            })
        } else {
            None
        };
        let valid_time = if self.consume_word("FOR") {
            self.expect_word("VALID")?;
            self.expect_word("TIME")?;
            self.expect_word("AS")?;
            self.expect_word("OF")?;
            Some(self.expression()?)
        } else {
            None
        };
        let system_time = if self.consume_word("AS") {
            self.expect_word("OF")?;
            self.expect_word("SYSTEM")?;
            self.expect_word("TIME")?;
            Some(self.expression()?)
        } else {
            None
        };
        let mut predicates = Vec::new();
        if self.consume_word("WHERE") {
            loop {
                let (owner, field) = self.field()?;
                let operator = if self.consume(Token::Equal) {
                    PredicateOperator::Equal
                } else if self.consume(Token::LessThan) {
                    PredicateOperator::LessThan
                } else if self.consume(Token::LessThanOrEqual) {
                    PredicateOperator::LessThanOrEqual
                } else if self.consume(Token::GreaterThan) {
                    PredicateOperator::GreaterThan
                } else if self.consume(Token::GreaterThanOrEqual) {
                    PredicateOperator::GreaterThanOrEqual
                } else if self.consume_word("IN") {
                    PredicateOperator::In
                } else if self.consume_word("STARTS") {
                    self.expect_word("WITH")?;
                    PredicateOperator::StartsWith
                } else {
                    return Err(error("INVALID_QUERY", "predicate operator is missing"));
                };
                predicates.push(Predicate {
                    alias: owner,
                    field,
                    operator,
                    value: if operator == PredicateOperator::In {
                        self.membership_expression()?
                    } else {
                        self.expression()?
                    },
                });
                if !self.consume_word("AND") {
                    break;
                }
            }
        }
        self.expect_word("RETURN")?;
        let mut projections = Vec::new();
        loop {
            if self.consume_word("COUNT") {
                self.expect(Token::LeftParen)?;
                self.expect(Token::Star)?;
                self.expect(Token::RightParen)?;
                projections.push(Projection::Count);
            } else {
                let owner = self.word("projection alias")?;
                if self.consume(Token::Dot) {
                    projections.push(Projection::Field {
                        alias: owner,
                        field: self.field_tail()?,
                    });
                } else {
                    projections.push(Projection::Entity(owner));
                }
            }
            if !self.consume(Token::Comma) {
                break;
            }
        }
        let mut order_by = Vec::new();
        if self.consume_word("ORDER") {
            self.expect_word("BY")?;
            loop {
                let (owner, field) = self.field()?;
                let direction = if self.consume_word("DESC") {
                    SortDirection::Descending
                } else {
                    self.consume_word("ASC");
                    SortDirection::Ascending
                };
                order_by.push(SortKey {
                    alias: owner,
                    field,
                    direction,
                });
                if !self.consume(Token::Comma) {
                    break;
                }
            }
        }
        let skip = if self.consume_word("SKIP") {
            Some(self.expression()?)
        } else {
            None
        };
        let limit = if self.consume_word("LIMIT") {
            Some(self.expression()?)
        } else {
            None
        };
        self.consume(Token::Semicolon);
        if self.cursor != self.tokens.len() {
            return Err(error(
                "UNSUPPORTED_QUERY",
                "query contains an unsupported or trailing clause",
            ));
        }
        Ok(QueryAst {
            explain,
            alias,
            entity,
            relationship,
            valid_time,
            system_time,
            predicates,
            projections,
            order_by,
            skip,
            limit,
        })
    }

    fn field(&mut self) -> Result<(String, String)> {
        let alias = self.word("field alias")?;
        self.expect(Token::Dot)?;
        Ok((alias, self.field_tail()?))
    }

    fn field_tail(&mut self) -> Result<String> {
        let mut field = self.word("field name")?;
        if self.consume(Token::Dot) {
            field.push('.');
            field.push_str(&self.word("attribute name")?);
        }
        Ok(field)
    }

    fn expression(&mut self) -> Result<Expression> {
        match self.next() {
            Some(Token::Parameter(value)) => Ok(Expression::Parameter(value)),
            Some(Token::String(value)) => Ok(Expression::Literal(Value::String(value))),
            Some(Token::Integer(value)) => Ok(Expression::Literal(Value::from(value))),
            _ => Err(error("INVALID_QUERY", "expected literal or parameter")),
        }
    }

    fn word(&mut self, label: &str) -> Result<String> {
        match self.next() {
            Some(Token::Word(value)) => Ok(value),
            _ => Err(error("INVALID_QUERY", format!("expected {label}"))),
        }
    }

    fn integer(&mut self, label: &str) -> Result<u64> {
        match self.next() {
            Some(Token::Integer(value)) => Ok(value),
            _ => Err(error("INVALID_QUERY", format!("expected {label}"))),
        }
    }

    fn expect_word(&mut self, expected: &str) -> Result<()> {
        if self.consume_word(expected) {
            Ok(())
        } else {
            Err(error("INVALID_QUERY", format!("expected {expected}")))
        }
    }

    fn consume_word(&mut self, expected: &str) -> bool {
        if matches!(self.peek(), Some(Token::Word(value)) if value.eq_ignore_ascii_case(expected)) {
            self.cursor += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, expected: Token) -> Result<()> {
        if self.consume(expected) {
            Ok(())
        } else {
            Err(error("INVALID_QUERY", "required query token is missing"))
        }
    }

    fn consume(&mut self, expected: Token) -> bool {
        if self.peek() == Some(&expected) {
            self.cursor += 1;
            true
        } else {
            false
        }
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.cursor)
    }

    fn next(&mut self) -> Option<Token> {
        let value = self.tokens.get(self.cursor).cloned();
        self.cursor += usize::from(value.is_some());
        value
    }
}

fn error(code: impl Into<String>, message: impl Into<String>) -> StableError {
    StableError::new(code, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trusted_row_cap_shrinks_a_valid_limit_before_planning() {
        let text = "MATCH (r:Resource) RETURN r.id LIMIT 5";
        let (baseline, original_plan) = compile(text, &BTreeMap::new(), 7, 1, 5).unwrap();
        let (capped, capped_plan) =
            compile_with_row_cap(text, &BTreeMap::new(), 7, 1, 5, 2).unwrap();
        assert_eq!((baseline.limit, capped.limit), (5, 2));
        assert_ne!(original_plan.digest, capped_plan.digest);
        assert!(compile_with_row_cap(text, &BTreeMap::new(), 7, 1, 5, 0).is_err());
        assert!(compile_with_row_cap(text, &BTreeMap::new(), 7, 1, 5, 6).is_err());
        assert!(compile_with_row_cap(text, &BTreeMap::new(), 7, 1, 4, 2).is_err());
    }

    #[test]
    fn trusted_primary_id_prefix_enters_authorization_and_plan_before_execution() {
        for text in [
            "MATCH (r:Resource) RETURN r.id LIMIT 5",
            "MATCH (c:Claim) RETURN COUNT(*) LIMIT 5",
            "MATCH (c:Claim)-[:OBJECT]->(r:Resource) RETURN c.id, r.id LIMIT 5",
        ] {
            let (baseline, original) =
                compile_with_row_cap(text, &BTreeMap::new(), 7, 1, 5, 3).unwrap();
            let (rewritten, plan) = compile_with_row_cap_and_primary_id_prefix(
                text,
                &BTreeMap::new(),
                7,
                1,
                5,
                3,
                Some("approved:"),
            )
            .unwrap();
            assert_eq!(rewritten.limit, 3);
            assert_eq!(rewritten.predicates.len(), baseline.predicates.len() + 1);
            assert_eq!(
                rewritten.predicates.last().unwrap().alias,
                rewritten.primary_alias
            );
            assert_eq!(rewritten.predicates.last().unwrap().field, "id");
            assert_eq!(
                rewritten.predicates.last().unwrap().operator,
                PredicateOperator::StartsWith
            );
            assert_eq!(
                rewritten.predicates.last().unwrap().value,
                Value::String("approved:".into())
            );
            assert_ne!(plan.digest, original.digest);
            let authorization = rewritten.authorization_plan().unwrap();
            let primary = authorization
                .targets()
                .iter()
                .find(|target| target.alias() == rewritten.primary_alias)
                .unwrap();
            assert!(primary.fields().iter().any(|field| field == "id"));
            if rewritten.aggregate_count {
                assert!(
                    !baseline.authorization_plan().unwrap().targets()[0]
                        .fields()
                        .iter()
                        .any(|field| field == "id")
                );
            }
        }
        let text = "MATCH (r:Resource) RETURN r.id LIMIT 5";
        for prefix in ["", " invalid", "invalid ", "bad\nvalue", &"x".repeat(129)] {
            assert!(
                compile_with_row_cap_and_primary_id_prefix(
                    text,
                    &BTreeMap::new(),
                    7,
                    1,
                    5,
                    3,
                    Some(prefix)
                )
                .is_err()
            );
        }
        assert!(
            compile_with_row_cap_and_primary_id_prefix(
                text,
                &BTreeMap::new(),
                7,
                1,
                4,
                3,
                Some("approved:")
            )
            .is_err()
        );
    }

    #[test]
    fn compiles_parameterized_bitemporal_claim_query() {
        let parameters = BTreeMap::from([
            ("valid".into(), Value::from(10)),
            ("snapshot".into(), Value::from(7)),
            ("status".into(), Value::from("verified")),
            ("rows".into(), Value::from(25)),
        ]);
        let (query, plan) = compile(
            "EXPLAIN ANALYZE MATCH (c:Claim) FOR VALID TIME AS OF $valid AS OF SYSTEM TIME $snapshot WHERE c.status = $status RETURN c.id, c.subject LIMIT $rows;",
            &parameters,
            9,
            0,
            100,
        )
        .unwrap();
        assert_eq!(query.explain, ExplainMode::Analyze);
        assert_eq!(query.snapshot, 7);
        assert_eq!(query.valid_time, 10);
        assert_eq!(query.limit, 25);
        assert_eq!(plan.operators[0], LogicalOperator::TenantFilter);
        assert!(plan.operators.contains(&LogicalOperator::PolicyFilter));
    }

    #[test]
    fn rejects_unknown_fields_missing_parameters_and_future_snapshots() {
        assert!(
            compile(
                "MATCH (c:Claim) WHERE c.secret = 'x' RETURN c",
                &BTreeMap::new(),
                1,
                0,
                10
            )
            .is_err()
        );
        assert!(
            compile(
                "MATCH (r:Resource) RETURN r LIMIT $missing",
                &BTreeMap::new(),
                1,
                0,
                10
            )
            .is_err()
        );
        assert!(
            compile(
                "MATCH (r:Resource) AS OF SYSTEM TIME 2 RETURN r",
                &BTreeMap::new(),
                1,
                0,
                10
            )
            .is_err()
        );
    }

    #[test]
    fn rejects_writes_relationships_and_alias_bypass() {
        assert!(
            compile(
                "MATCH (c:Claim)-[:ABOUT]->(e:Resource) RETURN c",
                &BTreeMap::new(),
                1,
                0,
                10
            )
            .is_err()
        );
        assert!(
            compile(
                "MATCH (c:Claim) DELETE c RETURN c",
                &BTreeMap::new(),
                1,
                0,
                10
            )
            .is_err()
        );
        assert!(
            compile(
                "MATCH (c:Claim) WHERE other.status = 'verified' RETURN c",
                &BTreeMap::new(),
                1,
                0,
                10
            )
            .is_err()
        );
    }

    #[test]
    fn compiles_typed_relationship_filters_projections_and_count() {
        let (query, plan) = compile(
            "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) WHERE c.status = 'verified' AND r.kind = 'entity' RETURN c.id, r.id LIMIT 20",
            &BTreeMap::new(),
            7,
            10,
            100,
        )
        .unwrap();
        assert_eq!(query.primary_alias, "c");
        assert_eq!(query.predicates.len(), 2);
        assert_eq!(query.output.len(), 2);
        assert_eq!(query.relationship.unwrap().kind, RelationshipKind::Subject);
        assert!(
            plan.operators
                .contains(&LogicalOperator::RelationshipExpand)
        );
        assert!(plan.operators.contains(&LogicalOperator::NestedLoopJoin));

        let (count, count_plan) = compile(
            "MATCH (c:Claim)-[:OBJECT]->(r:Resource) RETURN COUNT(*) LIMIT 1",
            &BTreeMap::new(),
            7,
            10,
            100,
        )
        .unwrap();
        assert!(count.aggregate_count);
        assert!(count_plan.operators.contains(&LogicalOperator::Aggregate));

        let (evidence, evidence_plan) = compile(
            "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) WHERE e.trust = 1 RETURN c.id, e.locator LIMIT 5",
            &BTreeMap::new(),
            7,
            10,
            100,
        )
        .unwrap();
        assert_eq!(
            evidence.relationship.unwrap().kind,
            RelationshipKind::EvidencedBy
        );
        assert!(
            evidence_plan
                .operators
                .contains(&LogicalOperator::EvidenceJoin)
        );

        let (path, path_plan) = compile(
            "MATCH (c:Claim)-[:RELATED*1..3]->(n:Claim) RETURN c.id, n.id LIMIT 5",
            &BTreeMap::new(),
            7,
            10,
            100,
        )
        .unwrap();
        let path = path.relationship.unwrap();
        assert_eq!(path.kind, RelationshipKind::Related);
        assert_eq!((path.min_hops, path.max_hops), (1, 3));
        assert!(path_plan.operators.contains(&LogicalOperator::PathExpand));
    }

    #[test]
    fn rejects_invalid_relationship_shapes_aliases_and_mixed_aggregation() {
        for query in [
            "MATCH (r:Resource)-[:SUBJECT]->(x:Resource) RETURN r",
            "MATCH (c:Claim)-[:SUBJECT]->(x:Claim) RETURN c",
            "MATCH (c:Claim)-[:EVIDENCED_BY]->(x:Resource) RETURN c",
            "MATCH (c:Claim)-[:SUBJECT]->(x:Evidence) RETURN c",
            "MATCH (c:Claim)-[:RELATED]->(x:Claim) RETURN c",
            "MATCH (c:Claim)-[:RELATED*1..9]->(x:Claim) RETURN c",
            "MATCH (c:Claim)-[:RELATED*2..3]->(x:Claim) RETURN c",
            "MATCH (c:Claim)-[:SUBJECT]->(c:Resource) RETURN c",
            "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN missing.id",
            "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN COUNT(*), r.id",
        ] {
            assert!(
                compile(query, &BTreeMap::new(), 1, 0, 10).is_err(),
                "{query}"
            );
        }
    }

    #[test]
    fn plan_digest_is_stable_and_config_sensitive() {
        let (_, first) = compile(
            "MATCH (r:Resource) RETURN r LIMIT 5",
            &BTreeMap::new(),
            1,
            0,
            10,
        )
        .unwrap();
        let (_, second) = compile(
            "match (r:Resource) return r limit 5",
            &BTreeMap::new(),
            1,
            0,
            10,
        )
        .unwrap();
        let (_, third) = compile(
            "MATCH (r:Resource) RETURN r LIMIT 6",
            &BTreeMap::new(),
            1,
            0,
            10,
        )
        .unwrap();
        assert_eq!(first.digest, second.digest);
        assert_ne!(first.digest, third.digest);
    }

    #[test]
    fn binds_projected_multi_key_order_and_parameterized_skip() {
        let parameters = BTreeMap::from([("offset".into(), Value::from(2))]);
        let (query, plan) = compile(
            "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN c.subject, r.id ORDER BY r.id DESC, c.subject ASC SKIP $offset LIMIT 5",
            &parameters,
            9,
            1,
            10,
        )
        .unwrap();
        assert_eq!(query.skip, 2);
        assert_eq!(query.order_by.len(), 2);
        assert_eq!(query.order_by[0].direction, SortDirection::Descending);
        assert!(plan.operators.contains(&LogicalOperator::Sort));
        assert!(plan.operators.contains(&LogicalOperator::Skip));
    }

    #[test]
    fn binds_typed_comparison_and_prefix_predicates() {
        let parameters = BTreeMap::from([
            ("prefix".into(), Value::String("prod-".into())),
            ("lower".into(), Value::from(10)),
            ("upper".into(), Value::from(20)),
        ]);
        let (query, first_plan) = compile(
            "MATCH (r:Resource) WHERE r.attr.name STARTS WITH $prefix AND r.attr.rank >= $lower AND r.attr.rank < $upper RETURN r.id LIMIT 10",
            &parameters,
            7,
            0,
            10,
        )
        .unwrap();
        assert_eq!(query.predicates[0].operator, PredicateOperator::StartsWith);
        assert_eq!(
            query.predicates[1].operator,
            PredicateOperator::GreaterThanOrEqual
        );
        assert_eq!(query.predicates[2].operator, PredicateOperator::LessThan);

        let (_, second_plan) = compile(
            "MATCH (r:Resource) WHERE r.attr.name STARTS WITH $prefix AND r.attr.rank > $lower AND r.attr.rank <= $upper RETURN r.id LIMIT 10",
            &parameters,
            7,
            0,
            10,
        )
        .unwrap();
        assert_ne!(first_plan.digest, second_plan.digest);

        assert!(
            compile(
                "MATCH (r:Resource) WHERE r.attr.name STARTS WITH $prefix RETURN r.id",
                &BTreeMap::from([("prefix".into(), Value::from(1))]),
                7,
                0,
                10,
            )
            .is_err()
        );
        assert!(
            compile(
                "MATCH (r:Resource) WHERE r.attr.rank > $value RETURN r.id",
                &BTreeMap::from([("value".into(), Value::Bool(true))]),
                7,
                0,
                10,
            )
            .is_err()
        );
    }

    #[test]
    fn complete_claim_schema_binds_exact_fields_and_types() {
        let projection = CLAIM_QUERY_FIELDS
            .iter()
            .map(|field| format!("c.{field}"))
            .collect::<Vec<_>>()
            .join(", ");
        let (query, _) = compile(
            &format!("MATCH (c:Claim) RETURN {projection} LIMIT 1"),
            &BTreeMap::new(),
            7,
            1,
            1,
        )
        .unwrap();
        assert_eq!(
            query.projections,
            CLAIM_QUERY_FIELDS.map(str::to_owned).to_vec()
        );
        let authorization = query.authorization_plan().unwrap();
        let target = authorization
            .targets()
            .iter()
            .find(|target| target.alias() == "c")
            .unwrap();
        let mut expected = CLAIM_QUERY_FIELDS.map(str::to_owned).to_vec();
        expected.sort();
        assert_eq!(target.fields(), expected);

        let parameters = BTreeMap::from([
            ("text".into(), serde_json::json!("prefix")),
            ("valid".into(), serde_json::json!(-10)),
            ("system".into(), serde_json::json!(9)),
            ("vector".into(), serde_json::json!([0.25, 0.75])),
            ("attribute".into(), serde_json::json!({"level":2})),
            ("none".into(), Value::Null),
        ]);
        let (typed, _) = compile(
            "MATCH (c:Claim) WHERE c.text STARTS WITH $text AND c.valid_from >= $valid AND c.system_from <= $system AND c.embedding = $vector AND c.attr.risk = $attribute AND c.superseded_by = $none RETURN c.id, c.attr.risk LIMIT 1",
            &parameters,
            7,
            1,
            1,
        )
        .unwrap();
        let target = typed.authorization_plan().unwrap();
        let fields = target.targets()[0].fields();
        for field in [
            "attr.risk",
            "embedding",
            "id",
            "superseded_by",
            "system_from",
            "text",
            "valid_from",
        ] {
            assert!(fields.iter().any(|value| value == field), "{field}");
        }

        for (cypher, parameter) in [
            (
                "MATCH (c:Claim) WHERE c.text = $value RETURN c.id",
                serde_json::json!(1),
            ),
            (
                "MATCH (c:Claim) WHERE c.valid_from >= $value RETURN c.id",
                serde_json::json!(1.5),
            ),
            (
                "MATCH (c:Claim) WHERE c.system_from >= $value RETURN c.id",
                serde_json::json!(-1),
            ),
            (
                "MATCH (c:Claim) WHERE c.embedding > $value RETURN c.id",
                serde_json::json!([0.25]),
            ),
            (
                "MATCH (c:Claim) WHERE c.attr.risk STARTS WITH $value RETURN c.id",
                serde_json::json!("high"),
            ),
        ] {
            assert!(matches!(
                compile(
                    cypher,
                    &BTreeMap::from([("value".into(), parameter)]),
                    7,
                    1,
                    1,
                ),
                Err(error) if error.code == "PARAMETER_TYPE"
            ));
        }
        assert!(matches!(
            compile(
                "MATCH (c:Claim) RETURN c.embedding ORDER BY c.embedding LIMIT 1",
                &BTreeMap::new(),
                7,
                1,
                1,
            ),
            Err(error) if error.code == "INVALID_ORDER_BY"
        ));
    }

    #[test]
    fn rejects_unprojected_entity_and_aggregate_ordering_or_excessive_skip() {
        for query in [
            "MATCH (c:Claim) RETURN c.id ORDER BY c.subject",
            "MATCH (c:Claim) RETURN c ORDER BY c.id",
            "MATCH (c:Claim) RETURN COUNT(*) ORDER BY c.id",
            "MATCH (c:Claim) RETURN c.id SKIP 1000001",
            "MATCH (c:Claim) RETURN c.id ORDER BY missing.id",
        ] {
            assert!(
                compile(query, &BTreeMap::new(), 1, 0, 10).is_err(),
                "{query}"
            );
        }
    }

    #[test]
    fn cost_planner_is_stable_quantized_and_changes_resource_join_order() {
        let (query, logical) = compile(
            "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN c.id, r.id LIMIT 5",
            &BTreeMap::new(),
            9,
            1,
            10,
        )
        .unwrap();
        let claim_selective = QueryStatistics {
            snapshot: 9,
            fresh: true,
            source: StatisticsSource::IncrementalCatalog,
            claim_rows: 1_000,
            resource_rows: 1_000,
            evidence_rows: 0,
            left_filtered_rows: 1,
            right_filtered_rows: 900,
            average_degree_milli: 2_000,
            index_watermark: 9,
            access_paths: Vec::new(),
            relationship_seeks: Vec::new(),
        };
        let first = BuiltinCostPlanner
            .plan(&query, &logical, &claim_selective)
            .unwrap();
        assert_eq!(first.estimated_rows, 16);
        assert_eq!(
            first.operators[0],
            PhysicalOperator::ClaimThenIdentityLookup
        );
        assert_eq!(
            first,
            BuiltinCostPlanner
                .plan(&query, &logical, &claim_selective)
                .unwrap()
        );

        let resource_selective = QueryStatistics {
            left_filtered_rows: 900,
            right_filtered_rows: 1,
            average_degree_milli: 1_000,
            ..claim_selective.clone()
        };
        let second = BuiltinCostPlanner
            .plan(&query, &logical, &resource_selective)
            .unwrap();
        assert_eq!(
            second.operators[0],
            PhysicalOperator::ResourceThenClaimAdjacency
        );
        assert_ne!(first.digest, second.digest);

        let stale = QueryStatistics {
            fresh: false,
            ..resource_selective
        };
        let fallback = BuiltinCostPlanner.plan(&query, &logical, &stale).unwrap();
        assert!(fallback.statistics_stale);
        assert_eq!(
            fallback.operators[0],
            PhysicalOperator::ClaimThenIdentityLookup
        );
    }

    #[test]
    fn cost_planner_selects_stable_relationship_driver_and_endpoint_seek() {
        let (query, logical) = compile(
            "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) WHERE c.subject = 'entity:one' RETURN c.id, r.id LIMIT 5",
            &BTreeMap::new(),
            9,
            1,
            10,
        )
        .unwrap();
        let claim_driver = AccessPathCandidate {
            method: AccessMethod::ExactLookup,
            entity: EntityKind::Claim,
            alias: "c".into(),
            constraint: AccessConstraint::Predicate { ordinal: 0 },
            estimated_rows: 1,
            estimated_cost: 2,
            watermark: 9,
        };
        let claim_seek = RelationshipSeekCandidate {
            strategy: RelationshipAccessStrategy::ClaimDriven,
            relationship: RelationshipKind::Subject,
            source_entity: EntityKind::Claim,
            source_alias: "c".into(),
            target_entity: EntityKind::Resource,
            target_alias: "r".into(),
            method: AccessMethod::ExactLookup,
            estimated_lookups: 2,
            estimated_rows: 1,
            estimated_cost: 6,
            watermark: 9,
        };
        let resource_seek = RelationshipSeekCandidate {
            strategy: RelationshipAccessStrategy::ResourceDriven,
            relationship: RelationshipKind::Subject,
            source_entity: EntityKind::Resource,
            source_alias: "r".into(),
            target_entity: EntityKind::Claim,
            target_alias: "c".into(),
            method: AccessMethod::ExactLookup,
            estimated_lookups: 1_800,
            estimated_rows: 900,
            estimated_cost: 5_400,
            watermark: 9,
        };
        let statistics = QueryStatistics {
            snapshot: 9,
            fresh: true,
            source: StatisticsSource::IncrementalCatalog,
            claim_rows: 1_000,
            resource_rows: 1_000,
            evidence_rows: 0,
            left_filtered_rows: 1,
            right_filtered_rows: 900,
            average_degree_milli: 2_000,
            index_watermark: 9,
            access_paths: vec![claim_driver],
            relationship_seeks: vec![resource_seek.clone(), claim_seek.clone()],
        };

        let selected = BuiltinCostPlanner
            .plan(&query, &logical, &statistics)
            .unwrap();
        let access = selected.relationship_access.as_ref().unwrap();
        assert_eq!(access.strategy, RelationshipAccessStrategy::ClaimDriven);
        assert_eq!(access.driver_paths.len(), 1);
        assert_eq!(access.seek.relationship, RelationshipKind::Subject);
        assert_eq!(
            selected.operators,
            vec![
                PhysicalOperator::ClaimThenIdentityLookup,
                PhysicalOperator::ExactIndexLookup,
                PhysicalOperator::RelationshipEndpointLookup,
                PhysicalOperator::StablePagination,
            ]
        );

        let reversed = QueryStatistics {
            relationship_seeks: vec![claim_seek.clone(), resource_seek],
            ..statistics.clone()
        };
        assert_eq!(
            selected,
            BuiltinCostPlanner
                .plan(&query, &logical, &reversed)
                .unwrap()
        );

        let small_driver = QueryStatistics {
            claim_rows: 1,
            resource_rows: 100,
            right_filtered_rows: 1,
            relationship_seeks: vec![claim_seek.clone()],
            ..statistics.clone()
        };
        let small_selected = BuiltinCostPlanner
            .plan(&query, &logical, &small_driver)
            .unwrap();
        let small_access = small_selected.relationship_access.as_ref().unwrap();
        assert_eq!(
            small_access.strategy,
            RelationshipAccessStrategy::ClaimDriven
        );
        assert!(small_access.driver_paths.is_empty());
        assert_eq!(
            small_selected.operators,
            vec![
                PhysicalOperator::ClaimThenIdentityLookup,
                PhysicalOperator::RelationshipEndpointLookup,
                PhysicalOperator::StablePagination,
            ]
        );

        let stale = QueryStatistics {
            fresh: false,
            ..statistics
        };
        assert!(
            BuiltinCostPlanner
                .plan(&query, &logical, &stale)
                .unwrap()
                .relationship_access
                .is_none()
        );
    }

    #[test]
    fn cost_planner_estimates_single_entity_rows_without_a_synthetic_join_side() {
        let (query, logical) = compile(
            "MATCH (c:Claim) RETURN c.id LIMIT 5",
            &BTreeMap::new(),
            9,
            1,
            10,
        )
        .unwrap();
        let statistics = QueryStatistics {
            snapshot: 9,
            fresh: true,
            source: StatisticsSource::IncrementalCatalog,
            claim_rows: 1_000,
            resource_rows: 0,
            evidence_rows: 0,
            left_filtered_rows: 33,
            right_filtered_rows: 0,
            average_degree_milli: 0,
            index_watermark: 9,
            access_paths: Vec::new(),
            relationship_seeks: Vec::new(),
        };

        let plan = BuiltinCostPlanner
            .plan(&query, &logical, &statistics)
            .unwrap();

        assert_eq!(plan.estimated_rows, 48);
        assert_eq!(plan.estimated_cost % 16, 0);
        assert_eq!(plan.operators[0], PhysicalOperator::AuthorityClaimScan);
    }

    #[test]
    fn cost_planner_selects_only_fresh_compatible_and_cheaper_access_paths() {
        let (query, logical) = compile(
            "MATCH (r:Resource) WHERE r.attr.state = $state RETURN r.id LIMIT 5",
            &BTreeMap::from([("state".into(), Value::String("active".into()))]),
            9,
            1,
            10,
        )
        .unwrap();
        let candidate = AccessPathCandidate {
            method: AccessMethod::ExactLookup,
            entity: EntityKind::Resource,
            alias: "r".into(),
            constraint: AccessConstraint::Predicate { ordinal: 0 },
            estimated_rows: 3,
            estimated_cost: 11,
            watermark: 9,
        };
        let statistics = QueryStatistics {
            snapshot: 9,
            fresh: true,
            source: StatisticsSource::IncrementalCatalog,
            claim_rows: 0,
            resource_rows: 1_000,
            evidence_rows: 0,
            left_filtered_rows: 3,
            right_filtered_rows: 0,
            average_degree_milli: 0,
            index_watermark: 9,
            access_paths: vec![candidate.clone()],
            relationship_seeks: Vec::new(),
        };

        let indexed = BuiltinCostPlanner
            .plan(&query, &logical, &statistics)
            .unwrap();
        assert_eq!(indexed.operators[0], PhysicalOperator::ExactIndexLookup);
        assert_eq!(
            indexed.access_paths[0].constraint,
            AccessConstraint::Predicate { ordinal: 0 }
        );

        let duplicate = QueryStatistics {
            access_paths: vec![
                AccessPathCandidate {
                    estimated_cost: 400,
                    ..candidate.clone()
                },
                candidate.clone(),
            ],
            ..statistics.clone()
        };
        let deduplicated = BuiltinCostPlanner
            .plan(&query, &logical, &duplicate)
            .unwrap();
        assert_eq!(deduplicated.access_paths.len(), 1);
        assert_eq!(deduplicated.access_paths[0].estimated_cost, 16);

        let stale = QueryStatistics {
            access_paths: vec![AccessPathCandidate {
                watermark: 8,
                ..candidate.clone()
            }],
            ..statistics.clone()
        };
        assert_eq!(
            BuiltinCostPlanner
                .plan(&query, &logical, &stale)
                .unwrap()
                .operators[0],
            PhysicalOperator::AuthorityResourceScan
        );

        let expensive = QueryStatistics {
            access_paths: vec![AccessPathCandidate {
                estimated_cost: 4_000,
                ..candidate
            }],
            ..statistics
        };
        assert_eq!(
            BuiltinCostPlanner
                .plan(&query, &logical, &expensive)
                .unwrap()
                .operators[0],
            PhysicalOperator::AuthorityResourceScan
        );
    }

    #[test]
    fn cost_planner_matches_range_and_prefix_methods_to_typed_predicates() {
        for (cypher, method, expected) in [
            (
                "MATCH (r:Resource) WHERE r.attr.name >= 'm' RETURN r.id LIMIT 5",
                AccessMethod::RangeLookup,
                PhysicalOperator::RangeIndexLookup,
            ),
            (
                "MATCH (r:Resource) WHERE r.attr.name STARTS WITH 'pre' RETURN r.id LIMIT 5",
                AccessMethod::PrefixLookup,
                PhysicalOperator::PrefixIndexLookup,
            ),
        ] {
            let (query, logical) = compile(cypher, &BTreeMap::new(), 9, 1, 10).unwrap();
            let statistics = QueryStatistics {
                snapshot: 9,
                fresh: true,
                source: StatisticsSource::IncrementalCatalog,
                claim_rows: 0,
                resource_rows: 1_000,
                evidence_rows: 0,
                left_filtered_rows: 3,
                right_filtered_rows: 0,
                average_degree_milli: 0,
                index_watermark: 9,
                access_paths: vec![AccessPathCandidate {
                    method,
                    entity: EntityKind::Resource,
                    alias: "r".into(),
                    constraint: AccessConstraint::Predicate { ordinal: 0 },
                    estimated_rows: 3,
                    estimated_cost: 4,
                    watermark: 9,
                }],
                relationship_seeks: Vec::new(),
            };

            let plan = BuiltinCostPlanner
                .plan(&query, &logical, &statistics)
                .unwrap();
            assert_eq!(plan.operators[0], expected);
        }

        let (numeric_query, numeric_logical) = compile(
            "MATCH (r:Resource) WHERE r.attr.rank >= 7 RETURN r.id LIMIT 5",
            &BTreeMap::new(),
            9,
            1,
            10,
        )
        .unwrap();
        let compatible = QueryStatistics {
            snapshot: 9,
            fresh: true,
            source: StatisticsSource::IncrementalCatalog,
            claim_rows: 0,
            resource_rows: 1_000,
            evidence_rows: 0,
            left_filtered_rows: 3,
            right_filtered_rows: 0,
            average_degree_milli: 0,
            index_watermark: 9,
            access_paths: vec![AccessPathCandidate {
                method: AccessMethod::RangeLookup,
                entity: EntityKind::Resource,
                alias: "r".into(),
                constraint: AccessConstraint::Predicate { ordinal: 0 },
                estimated_rows: 3,
                estimated_cost: 4,
                watermark: 9,
            }],
            relationship_seeks: Vec::new(),
        };
        assert_eq!(
            BuiltinCostPlanner
                .plan(&numeric_query, &numeric_logical, &compatible)
                .unwrap()
                .operators[0],
            PhysicalOperator::RangeIndexLookup
        );
    }

    #[test]
    fn cost_planner_validates_bounded_range_constraints_fail_closed() {
        let (query, logical) = compile(
            "MATCH (r:Resource) WHERE r.attr.rank >= 7 AND r.attr.rank < 10 RETURN r.id LIMIT 5",
            &BTreeMap::new(),
            9,
            1,
            10,
        )
        .unwrap();
        let candidate = AccessPathCandidate {
            method: AccessMethod::RangeLookup,
            entity: EntityKind::Resource,
            alias: "r".into(),
            constraint: AccessConstraint::Range {
                field: "attr.rank".into(),
                lower_ordinal: Some(0),
                upper_ordinal: Some(1),
            },
            estimated_rows: 3,
            estimated_cost: 2,
            watermark: 9,
        };
        let statistics = QueryStatistics {
            snapshot: 9,
            fresh: true,
            source: StatisticsSource::IncrementalCatalog,
            claim_rows: 0,
            resource_rows: 1_000,
            evidence_rows: 0,
            left_filtered_rows: 3,
            right_filtered_rows: 0,
            average_degree_milli: 0,
            index_watermark: 9,
            access_paths: vec![candidate.clone()],
            relationship_seeks: Vec::new(),
        };
        let plan = BuiltinCostPlanner
            .plan(&query, &logical, &statistics)
            .unwrap();
        assert_eq!(plan.operators[0], PhysicalOperator::RangeIndexLookup);
        assert_eq!(plan.access_paths[0].constraint, candidate.constraint);

        for malformed in [
            AccessConstraint::Range {
                field: "attr.other".into(),
                lower_ordinal: Some(0),
                upper_ordinal: Some(1),
            },
            AccessConstraint::Range {
                field: "attr.rank".into(),
                lower_ordinal: Some(1),
                upper_ordinal: Some(0),
            },
            AccessConstraint::Range {
                field: "attr.rank".into(),
                lower_ordinal: None,
                upper_ordinal: None,
            },
            AccessConstraint::Range {
                field: "attr.rank".into(),
                lower_ordinal: Some(99),
                upper_ordinal: Some(1),
            },
        ] {
            let malformed_statistics = QueryStatistics {
                access_paths: vec![AccessPathCandidate {
                    constraint: malformed,
                    ..candidate.clone()
                }],
                ..statistics.clone()
            };
            assert_eq!(
                BuiltinCostPlanner
                    .plan(&query, &logical, &malformed_statistics)
                    .unwrap()
                    .operators[0],
                PhysicalOperator::AuthorityResourceScan
            );
        }

        let (mixed_query, mixed_logical) = compile(
            "MATCH (r:Resource) WHERE r.attr.rank >= 7 AND r.attr.rank < 'z' RETURN r.id LIMIT 5",
            &BTreeMap::new(),
            9,
            1,
            10,
        )
        .unwrap();
        assert_eq!(
            BuiltinCostPlanner
                .plan(&mixed_query, &mixed_logical, &statistics)
                .unwrap()
                .operators[0],
            PhysicalOperator::AuthorityResourceScan
        );
    }
}
