//! Immutable native filters. Bind once, evaluate during governed Claim decode.
use super::*;
use serde_json::Value;

pub use cognivium_query::PredicateOperator as HybridPredicateOperator;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HybridAttributePredicate {
    /// Literal attribute name, without the query-language "attr." prefix.
    pub key: String,
    pub operator: HybridPredicateOperator,
    pub value: Value,
}

impl std::fmt::Debug for HybridAttributePredicate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HybridAttributePredicate")
            .field("operator", &self.operator)
            .finish_non_exhaustive()
    }
}

/// All predicates must hold on a Claim that is visible at the requested time.
/// An empty list checks visibility alone. This does not grant authorization.
pub struct HybridClaimFilter {
    predicates: Vec<BoundPredicate>,
    work: usize,
}

impl HybridClaimFilter {
    pub fn new(conditions: &[HybridAttributePredicate]) -> Result<Self> {
        use HybridPredicateOperator::*;
        if conditions.len() > 16 {
            return Err(invalid());
        }
        let mut bytes = 65536usize;
        let mut remaining = 256usize;
        let mut work = 1; // visibility
        for term in conditions {
            let key = &term.key;
            if key.is_empty()
                || key.len() > 256
                || key.chars().any(char::is_control)
                || key.starts_with("cognivium.bge_m3.")
            {
                return Err(invalid());
            }
            bytes = bytes.checked_sub(key.len()).ok_or_else(invalid)?;
            let v = &term.value;
            let values = match term.operator {
                In => {
                    let entries = v.as_array().ok_or_else(invalid)?;
                    remaining = remaining.checked_sub(entries.len()).ok_or_else(invalid)?;
                    entries.as_slice()
                }
                Equal => std::slice::from_ref(v),
                StartsWith if v.is_string() => std::slice::from_ref(v),
                LessThan | LessThanOrEqual | GreaterThan | GreaterThanOrEqual
                    if v.is_string() || v.is_number() =>
                {
                    std::slice::from_ref(v)
                }
                _ => return Err(invalid()),
            };
            work += values.len().max(1);
            for value in values {
                if value.is_object() || value.is_array() {
                    return Err(invalid());
                }
                if let Some(s) = value.as_str() {
                    bytes = bytes.checked_sub(s.len()).ok_or_else(invalid)?;
                }
            }
        }
        let predicates = conditions
            .iter()
            .map(|p| BoundPredicate {
                alias: String::new(),
                field: p.key.clone(),
                operator: p.operator,
                value: p.value.clone(),
            })
            .collect();
        Ok(Self { predicates, work })
    }

    fn matches(&self, claim: &Claim) -> bool {
        self.predicates.iter().all(|predicate| {
            query::predicate_matches(claim.attributes.get(&predicate.field), predicate)
        })
    }
}

impl std::fmt::Debug for HybridClaimFilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HybridClaimFilter")
            .field("predicate_count", &self.predicates.len())
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Default)]
pub(super) enum Gate<'a> {
    #[default]
    None,
    Visible(&'a HybridClaimFilter, u64, TimestampMillis),
    Prepared(&'a PreparedHybridFilter<'a>),
}

impl Gate<'_> {
    pub(super) fn authority_work(self) -> usize {
        match self {
            Self::Visible(filter, ..) => filter.work,
            _ => 0,
        }
    }

    pub(super) fn matches(self, claim: &Claim) -> bool {
        match self {
            Self::Visible(filter, snapshot, time) => {
                claim.visible_at(snapshot, time) && filter.matches(claim)
            }
            _ => true,
        }
    }
}

#[derive(Default)]
pub(super) struct Filters<'a, 'b> {
    pub(super) gate: Gate<'a>,
    pub(super) business: Option<&'b mut dyn CandidateEligibility>,
}
