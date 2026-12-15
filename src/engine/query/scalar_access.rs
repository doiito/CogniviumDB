use super::*;

#[derive(Debug, Clone)]
pub(super) struct ScalarAccessSpec {
    pub(super) method: AccessMethod,
    pub(super) entity: EntityKind,
    pub(super) alias: String,
    pub(super) constraint: AccessConstraint,
    pub(super) watermark: u64,
    pub(super) membership_keys: Option<BTreeSet<String>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ScalarType {
    Number,
    String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RangeGroupKey {
    entity: EntityKind,
    alias: String,
    field: String,
    scalar_type: ScalarType,
}

#[derive(Debug, Clone)]
struct BoundChoice {
    ordinal: u32,
    value: OrderedScalar,
    inclusive: bool,
}

#[derive(Debug, Clone)]
struct RangeGroup {
    watermark: u64,
    lower: Option<BoundChoice>,
    upper: Option<BoundChoice>,
}

pub(super) fn scalar_access_specs(
    query: &BoundQuery,
    capabilities: QueryAccessCapabilities,
) -> Vec<ScalarAccessSpec> {
    let mut specs = Vec::new();
    let mut ranges = BTreeMap::<RangeGroupKey, RangeGroup>::new();
    for (ordinal, predicate) in query.predicates.iter().enumerate() {
        let Some(entity) = predicate_entity(query, predicate) else {
            continue;
        };
        let membership_keys = membership_keys(entity, predicate);
        let access = if membership_keys.is_some() {
            match entity {
                EntityKind::Claim => capabilities.claim_exact,
                EntityKind::Resource => capabilities.resource_exact,
                EntityKind::Evidence => None,
            }
            .map(|watermark| (AccessMethod::MembershipLookup, watermark))
        } else {
            predicate_access_method(entity, predicate, capabilities)
        };
        let Some((method, watermark)) = access else {
            continue;
        };
        let Ok(ordinal) = u32::try_from(ordinal) else {
            continue;
        };
        if method != AccessMethod::RangeLookup {
            specs.push(ScalarAccessSpec {
                method,
                entity,
                alias: predicate.alias.clone(),
                constraint: AccessConstraint::Predicate { ordinal },
                watermark,
                membership_keys,
            });
            continue;
        }
        insert_range(&mut ranges, entity, predicate, ordinal, watermark);
    }
    for (key, group) in ranges {
        let Some(constraint) = range_constraint(&key, &group) else {
            continue;
        };
        specs.push(ScalarAccessSpec {
            method: AccessMethod::RangeLookup,
            entity: key.entity,
            alias: key.alias,
            constraint,
            watermark: group.watermark,
            membership_keys: None,
        });
    }
    specs.sort_by(|left, right| {
        (
            left.method,
            left.entity,
            left.alias.as_str(),
            &left.constraint,
            left.watermark,
        )
            .cmp(&(
                right.method,
                right.entity,
                right.alias.as_str(),
                &right.constraint,
                right.watermark,
            ))
    });
    specs
}

pub(super) fn normalized_range_constraints(
    query: &BoundQuery,
    entity: EntityKind,
    alias: &str,
) -> Vec<AccessConstraint> {
    let mut ranges = BTreeMap::<RangeGroupKey, RangeGroup>::new();
    for (ordinal, predicate) in query.predicates.iter().enumerate() {
        if predicate.alias != alias
            || predicate_entity(query, predicate) != Some(entity)
            || !is_ordered_range_predicate(predicate)
        {
            continue;
        }
        let Ok(ordinal) = u32::try_from(ordinal) else {
            continue;
        };
        insert_range(&mut ranges, entity, predicate, ordinal, u64::MAX);
    }
    ranges
        .into_iter()
        .filter_map(|(key, group)| range_constraint(&key, &group))
        .collect()
}

pub(super) fn is_ordered_range_predicate(predicate: &BoundPredicate) -> bool {
    matches!(
        predicate.operator,
        PredicateOperator::LessThan
            | PredicateOperator::LessThanOrEqual
            | PredicateOperator::GreaterThan
            | PredicateOperator::GreaterThanOrEqual
    ) && (predicate.value.is_number() || predicate.value.is_string())
}

fn insert_range(
    ranges: &mut BTreeMap<RangeGroupKey, RangeGroup>,
    entity: EntityKind,
    predicate: &BoundPredicate,
    ordinal: u32,
    watermark: u64,
) {
    let Some(value) = OrderedScalar::from_json(&predicate.value).ok().flatten() else {
        return;
    };
    let scalar_type = match value {
        OrderedScalar::Number(_) => ScalarType::Number,
        OrderedScalar::String(_) => ScalarType::String,
    };
    let key = RangeGroupKey {
        entity,
        alias: predicate.alias.clone(),
        field: predicate.field.clone(),
        scalar_type,
    };
    let group = ranges.entry(key).or_insert(RangeGroup {
        watermark,
        lower: None,
        upper: None,
    });
    group.watermark = group.watermark.min(watermark);
    let choice = BoundChoice {
        ordinal,
        value,
        inclusive: matches!(
            predicate.operator,
            PredicateOperator::GreaterThanOrEqual | PredicateOperator::LessThanOrEqual
        ),
    };
    match predicate.operator {
        PredicateOperator::GreaterThan | PredicateOperator::GreaterThanOrEqual => {
            choose_stricter_lower(&mut group.lower, choice);
        }
        PredicateOperator::LessThan | PredicateOperator::LessThanOrEqual => {
            choose_stricter_upper(&mut group.upper, choice);
        }
        PredicateOperator::Equal | PredicateOperator::StartsWith | PredicateOperator::In => {}
    }
}

fn range_constraint(key: &RangeGroupKey, group: &RangeGroup) -> Option<AccessConstraint> {
    match (&group.lower, &group.upper) {
        (Some(lower), Some(upper)) => Some(AccessConstraint::Range {
            field: key.field.clone(),
            lower_ordinal: Some(lower.ordinal),
            upper_ordinal: Some(upper.ordinal),
        }),
        (Some(lower), None) => Some(AccessConstraint::Predicate {
            ordinal: lower.ordinal,
        }),
        (None, Some(upper)) => Some(AccessConstraint::Predicate {
            ordinal: upper.ordinal,
        }),
        (None, None) => None,
    }
}

pub(super) fn access_constraint_predicates<'a>(
    query: &'a BoundQuery,
    constraint: &AccessConstraint,
) -> Option<Vec<&'a BoundPredicate>> {
    let at = |ordinal: u32| {
        usize::try_from(ordinal)
            .ok()
            .and_then(|ordinal| query.predicates.get(ordinal))
    };
    match constraint {
        AccessConstraint::Predicate { ordinal } => at(*ordinal).map(|value| vec![value]),
        AccessConstraint::Range {
            lower_ordinal,
            upper_ordinal,
            ..
        } => {
            let mut predicates = Vec::with_capacity(2);
            if let Some(lower) = lower_ordinal {
                predicates.push(at(*lower)?);
            }
            if let Some(upper) = upper_ordinal {
                predicates.push(at(*upper)?);
            }
            (!predicates.is_empty()).then_some(predicates)
        }
        AccessConstraint::ValidTime => None,
    }
}

pub(super) fn predicate_access_method(
    entity: EntityKind,
    predicate: &BoundPredicate,
    capabilities: QueryAccessCapabilities,
) -> Option<(AccessMethod, u64)> {
    match entity {
        EntityKind::Claim
            if predicate.operator == PredicateOperator::Equal
                && matches!(predicate.field.as_str(), "subject" | "predicate" | "status")
                && predicate.value.is_string() =>
        {
            capabilities
                .claim_exact
                .map(|watermark| (AccessMethod::ExactLookup, watermark))
        }
        EntityKind::Resource if resource_scalar_field(&predicate.field) => {
            match predicate.operator {
                PredicateOperator::Equal if query_scalar_key(predicate).is_some() => capabilities
                    .resource_exact
                    .map(|watermark| (AccessMethod::ExactLookup, watermark)),
                PredicateOperator::StartsWith if predicate.value.is_string() => capabilities
                    .resource_prefix
                    .map(|watermark| (AccessMethod::PrefixLookup, watermark)),
                PredicateOperator::LessThan
                | PredicateOperator::LessThanOrEqual
                | PredicateOperator::GreaterThan
                | PredicateOperator::GreaterThanOrEqual
                    if predicate.value.is_string() =>
                {
                    capabilities
                        .resource_range
                        .map(|watermark| (AccessMethod::RangeLookup, watermark))
                }
                PredicateOperator::LessThan
                | PredicateOperator::LessThanOrEqual
                | PredicateOperator::GreaterThan
                | PredicateOperator::GreaterThanOrEqual
                    if predicate.value.is_number() =>
                {
                    capabilities
                        .resource_numeric_range
                        .map(|watermark| (AccessMethod::RangeLookup, watermark))
                }
                _ => None,
            }
        }
        EntityKind::Claim | EntityKind::Resource | EntityKind::Evidence => None,
    }
}

pub(super) fn is_float_zero(value: &serde_json::Value) -> bool {
    value.is_f64() && value.as_f64() == Some(0.0)
}

pub(super) fn membership_keys(
    entity: EntityKind,
    predicate: &BoundPredicate,
) -> Option<BTreeSet<String>> {
    if predicate.operator != PredicateOperator::In {
        return None;
    }
    let members = predicate.value.as_array()?;
    match entity {
        EntityKind::Resource if resource_scalar_field(&predicate.field) => {}
        EntityKind::Claim
            if matches!(predicate.field.as_str(), "subject" | "predicate" | "status")
                && members.iter().all(serde_json::Value::is_string) => {}
        _ => return None,
    }
    let mut keys = BTreeSet::new();
    for member in members {
        // JSON float equality identifies the two signed zeros, the textual postings do not.
        if is_float_zero(member) {
            keys.insert("-0.0".into());
            keys.insert("0.0".into());
        } else {
            keys.insert(scalar_value(member)?);
        }
    }
    Some(keys)
}

pub(super) fn membership_posting_rows(
    statistics: &StatisticsCatalog,
    tenant: &str,
    domain: StatisticsDomain,
    field: &str,
    keys: &BTreeSet<String>,
) -> u64 {
    keys.iter().fold(0_u64, |rows, key| {
        let string = statistics_value(&serde_json::Value::String(key.clone()));
        let mut count = statistics.frequency(tenant, domain, field, &string);
        // Numeric and boolean JSON tokens can share the same posting with a string.
        if matches!(key.as_bytes().first(), Some(b'0'..=b'9' | b'-'))
            || matches!(key.as_str(), "true" | "false")
        {
            count = count.saturating_add(statistics.frequency(tenant, domain, field, key));
        }
        rows.saturating_add(count)
    })
}

pub(super) fn resource_scalar_field(field: &str) -> bool {
    matches!(field, "id" | "kind")
        || field
            .strip_prefix("attr.")
            .is_some_and(|name| !name.is_empty())
}

fn choose_stricter_lower(current: &mut Option<BoundChoice>, candidate: BoundChoice) {
    if current.as_ref().is_none_or(|existing| {
        candidate.value > existing.value
            || candidate.value == existing.value
                && ((!candidate.inclusive && existing.inclusive)
                    || candidate.inclusive == existing.inclusive
                        && candidate.ordinal < existing.ordinal)
    }) {
        *current = Some(candidate);
    }
}

fn choose_stricter_upper(current: &mut Option<BoundChoice>, candidate: BoundChoice) {
    if current.as_ref().is_none_or(|existing| {
        candidate.value < existing.value
            || candidate.value == existing.value
                && ((!candidate.inclusive && existing.inclusive)
                    || candidate.inclusive == existing.inclusive
                        && candidate.ordinal < existing.ordinal)
    }) {
        *current = Some(candidate);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn query(cypher: &str) -> BoundQuery {
        cognivium_query::compile(cypher, &BTreeMap::new(), 9, 1, 100)
            .unwrap()
            .0
    }

    fn capabilities() -> QueryAccessCapabilities {
        QueryAccessCapabilities {
            claim_exact: Some(9),
            resource_exact: Some(9),
            resource_range: Some(9),
            resource_numeric_range: Some(9),
            resource_prefix: Some(9),
            resource_temporal: Some(9),
            claim_relationship_seek: Some(9),
            resource_relationship_seek: Some(9),
        }
    }

    #[test]
    fn range_groups_choose_strictest_stable_bounds_and_keep_types_separate() {
        let query = query(
            "MATCH (r:Resource) WHERE r.attr.rank >= 1 AND r.attr.rank > 2 AND r.attr.rank >= 2 AND r.attr.rank <= 10 AND r.attr.rank < 10 AND r.attr.rank < 'z' RETURN r.id LIMIT 10",
        );
        let specs = scalar_access_specs(&query, capabilities());
        let constraints: Vec<_> = specs
            .iter()
            .filter(|spec| spec.method == AccessMethod::RangeLookup)
            .map(|spec| spec.constraint.clone())
            .collect();
        assert_eq!(
            constraints,
            vec![
                AccessConstraint::Predicate { ordinal: 5 },
                AccessConstraint::Range {
                    field: "attr.rank".into(),
                    lower_ordinal: Some(1),
                    upper_ordinal: Some(4),
                },
            ]
        );
    }

    #[test]
    fn different_fields_remain_independent_and_missing_capability_emits_no_ranges() {
        let query = query(
            "MATCH (r:Resource) WHERE r.attr.first > 'a' AND r.attr.first < 'z' AND r.attr.second >= 1 RETURN r.id LIMIT 10",
        );
        let specs = scalar_access_specs(&query, capabilities());
        assert_eq!(
            specs
                .iter()
                .filter(|spec| spec.method == AccessMethod::RangeLookup)
                .count(),
            2
        );
        let mut unavailable = capabilities();
        unavailable.resource_range = None;
        unavailable.resource_numeric_range = None;
        assert!(scalar_access_specs(&query, unavailable).is_empty());
    }
}
