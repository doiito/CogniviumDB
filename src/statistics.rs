use std::collections::{BTreeMap, BTreeSet};

#[cfg(test)]
use cognivium_common::Digest;
use cognivium_common::{Result, StableError};
use cognivium_scalar::OrderedNumber;
use serde::{Deserialize, Serialize};

mod scalar;
mod temporal;

use scalar::{PreparedScalarDelta, ScalarDelta, ScalarStatistics};
use temporal::{PreparedTemporalDelta, TemporalDelta, TemporalStatistics};

pub const STATISTICS_SCHEMA_VERSION: u16 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StatisticsDomain {
    Claim,
    Resource,
    Evidence,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct StatisticsDocument {
    pub fields: BTreeMap<String, String>,
    pub identities: BTreeSet<String>,
    pub valid_time: Option<ValidTimeInterval>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidTimeInterval {
    pub start: i64,
    pub end: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct TenantStatistics {
    rows: BTreeMap<StatisticsDomain, u64>,
    frequencies: BTreeMap<(StatisticsDomain, String, String), u64>,
    identity_degrees: BTreeMap<String, u64>,
    #[serde(default)]
    identity_degree_total: Option<u64>,
    #[serde(default)]
    temporal: TemporalStatistics,
    #[serde(default)]
    scalar: ScalarStatistics,
}

impl Default for TenantStatistics {
    fn default() -> Self {
        Self {
            rows: BTreeMap::new(),
            frequencies: BTreeMap::new(),
            identity_degrees: BTreeMap::new(),
            identity_degree_total: Some(0),
            temporal: TemporalStatistics::default(),
            scalar: ScalarStatistics::default(),
        }
    }
}

type FrequencyKey = (StatisticsDomain, String, String);

#[derive(Debug, Default)]
struct StatisticsDelta {
    domain: Option<StatisticsDomain>,
    row: i8,
    frequencies: BTreeMap<FrequencyKey, i8>,
    identity_degrees: BTreeMap<String, i8>,
    required_row: bool,
    required_frequencies: BTreeSet<FrequencyKey>,
    required_identities: BTreeSet<String>,
    temporal: TemporalDelta,
    scalar: ScalarDelta,
}

#[derive(Debug, Default)]
struct PreparedStatisticsDelta {
    row: Option<(StatisticsDomain, u64)>,
    frequencies: BTreeMap<FrequencyKey, u64>,
    identity_degrees: BTreeMap<String, u64>,
    identity_degree_total: Option<u64>,
    temporal: PreparedTemporalDelta,
    scalar: PreparedScalarDelta,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatisticsCatalog {
    schema_version: u16,
    watermark: u64,
    tenants: BTreeMap<String, TenantStatistics>,
}

impl Default for StatisticsCatalog {
    fn default() -> Self {
        Self {
            schema_version: STATISTICS_SCHEMA_VERSION,
            watermark: 0,
            tenants: BTreeMap::new(),
        }
    }
}

impl StatisticsCatalog {
    pub const fn watermark(&self) -> u64 {
        self.watermark
    }

    pub fn advance(&mut self, watermark: u64) -> Result<()> {
        if watermark != self.watermark.saturating_add(1) {
            return Err(error(
                "STATISTICS_WATERMARK_GAP",
                "statistics watermark must advance by exactly one commit",
            ));
        }
        self.watermark = watermark;
        Ok(())
    }

    pub fn replace(
        &mut self,
        tenant: &str,
        domain: StatisticsDomain,
        before: Option<&StatisticsDocument>,
        after: Option<&StatisticsDocument>,
    ) -> Result<()> {
        if tenant.is_empty() {
            return Err(error(
                "INVALID_STATISTICS_TENANT",
                "statistics tenant must not be empty",
            ));
        }
        let delta = StatisticsDelta::between(domain, before, after)?;
        let prepared = delta.prepare(self.tenants.get(tenant))?;
        prepared.commit(self.tenants.entry(tenant.to_owned()).or_default());
        Ok(())
    }

    pub fn rows(&self, tenant: &str, domain: StatisticsDomain) -> u64 {
        self.tenants
            .get(tenant)
            .and_then(|values| values.rows.get(&domain))
            .copied()
            .unwrap_or_default()
    }

    /// Visit distinct JSON values from the current resource field catalog.
    /// Callers bound the work and abandon the optimization on incomplete proof.
    #[cfg(feature = "sql")]
    pub(crate) fn resource_values_match(
        &self,
        tenant: &str,
        field: &str,
        mut accepts: impl FnMut(&str) -> bool,
    ) -> bool {
        let Some(stats) = self.tenants.get(tenant) else {
            return false;
        };
        let domain = StatisticsDomain::Resource;
        stats
            .frequencies
            .range((domain, field.to_owned(), String::new())..)
            .take_while(|((d, f, _), _)| *d == domain && f == field)
            .all(|((_, _, value), _)| accepts(value))
    }

    pub fn frequency(
        &self,
        tenant: &str,
        domain: StatisticsDomain,
        field: &str,
        value: &str,
    ) -> u64 {
        self.tenants
            .get(tenant)
            .and_then(|values| {
                values
                    .frequencies
                    .get(&(domain, field.to_owned(), value.to_owned()))
            })
            .copied()
            .unwrap_or_default()
    }

    pub fn estimate_conjunction<'a>(
        &self,
        tenant: &str,
        domain: StatisticsDomain,
        predicates: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> u64 {
        predicates
            .into_iter()
            .map(|(field, value)| self.frequency(tenant, domain, field, value))
            .min()
            .unwrap_or_else(|| self.rows(tenant, domain))
    }

    pub fn string_prefix_frequency(
        &self,
        tenant: &str,
        domain: StatisticsDomain,
        field: &str,
        prefix: &str,
    ) -> u64 {
        if let Some(estimate) = self
            .tenants
            .get(tenant)
            .and_then(|values| values.scalar.string_prefix_frequency(domain, field, prefix))
        {
            return estimate;
        }
        self.string_frequencies(tenant, domain, field)
            .filter(|(value, _)| value.starts_with(prefix))
            .map(|(_, count)| count)
            .sum()
    }

    pub fn string_range_frequency(
        &self,
        tenant: &str,
        domain: StatisticsDomain,
        field: &str,
        lower: Option<(&str, bool)>,
        upper: Option<(&str, bool)>,
    ) -> u64 {
        if let Some(estimate) = self.tenants.get(tenant).and_then(|values| {
            values
                .scalar
                .string_range_frequency(domain, field, lower, upper)
        }) {
            return estimate;
        }
        self.string_frequencies(tenant, domain, field)
            .filter(|(value, _)| {
                lower.is_none_or(|(bound, inclusive)| {
                    if inclusive {
                        value.as_str() >= bound
                    } else {
                        value.as_str() > bound
                    }
                }) && upper.is_none_or(|(bound, inclusive)| {
                    if inclusive {
                        value.as_str() <= bound
                    } else {
                        value.as_str() < bound
                    }
                })
            })
            .map(|(_, count)| count)
            .sum()
    }

    pub fn number_range_frequency(
        &self,
        tenant: &str,
        domain: StatisticsDomain,
        field: &str,
        lower: Option<(&OrderedNumber, bool)>,
        upper: Option<(&OrderedNumber, bool)>,
    ) -> u64 {
        if let Some(estimate) = self.tenants.get(tenant).and_then(|values| {
            values
                .scalar
                .number_range_frequency(domain, field, lower, upper)
        }) {
            return estimate;
        }
        self.legacy_number_frequencies(tenant, domain, field)
            .filter(|(value, _)| {
                lower.is_none_or(|(bound, inclusive)| {
                    if inclusive {
                        value >= bound
                    } else {
                        value > bound
                    }
                }) && upper.is_none_or(|(bound, inclusive)| {
                    if inclusive {
                        value <= bound
                    } else {
                        value < bound
                    }
                })
            })
            .map(|(_, count)| count)
            .sum()
    }

    pub fn temporal_frequency(&self, tenant: &str, domain: StatisticsDomain, valid_at: i64) -> u64 {
        let rows = self.rows(tenant, domain);
        if let Some(estimate) = self
            .tenants
            .get(tenant)
            .and_then(|values| values.temporal.frequency(domain, valid_at, rows))
        {
            return estimate;
        }
        self.legacy_temporal_frequency(tenant, domain, valid_at)
    }

    fn legacy_temporal_frequency(
        &self,
        tenant: &str,
        domain: StatisticsDomain,
        valid_at: i64,
    ) -> u64 {
        let starts_after = self
            .i64_frequencies(tenant, domain, "valid_from")
            .filter(|(value, _)| *value > valid_at)
            .map(|(_, count)| count)
            .sum::<u64>();
        let ended = self
            .i64_frequencies(tenant, domain, "valid_to")
            .filter(|(value, _)| *value <= valid_at)
            .map(|(_, count)| count)
            .sum::<u64>();
        self.rows(tenant, domain)
            .saturating_sub(starts_after)
            .saturating_sub(ended)
    }

    pub fn average_claim_degree_milli(&self, tenant: &str) -> u64 {
        let Some(values) = self.tenants.get(tenant) else {
            return 0;
        };
        if values.identity_degrees.is_empty() {
            return 0;
        }
        values
            .identity_degree_total
            .unwrap_or_else(|| {
                values
                    .identity_degrees
                    .values()
                    .fold(0_u64, |total, count| total.saturating_add(*count))
            })
            .saturating_mul(1_000)
            .checked_div(values.identity_degrees.len() as u64)
            .unwrap_or_default()
    }

    fn encoded_frequencies<'a>(
        &'a self,
        tenant: &'a str,
        domain: StatisticsDomain,
        field: &'a str,
    ) -> impl Iterator<Item = (&'a str, u64)> + 'a {
        let lower = (domain, field.to_owned(), String::new());
        self.tenants
            .get(tenant)
            .into_iter()
            .flat_map(move |values| {
                values
                    .frequencies
                    .range(lower.clone()..)
                    .take_while(move |((entry_domain, entry_field, _), _)| {
                        *entry_domain == domain && entry_field == field
                    })
                    .map(|((_, _, encoded), count)| (encoded.as_str(), *count))
            })
    }

    fn string_frequencies<'a>(
        &'a self,
        tenant: &'a str,
        domain: StatisticsDomain,
        field: &'a str,
    ) -> impl Iterator<Item = (String, u64)> + 'a {
        self.encoded_frequencies(tenant, domain, field)
            .filter_map(|(encoded, count)| {
                serde_json::from_str::<String>(encoded)
                    .ok()
                    .map(|value| (value, count))
            })
    }

    fn i64_frequencies<'a>(
        &'a self,
        tenant: &'a str,
        domain: StatisticsDomain,
        field: &'a str,
    ) -> impl Iterator<Item = (i64, u64)> + 'a {
        self.encoded_frequencies(tenant, domain, field)
            .filter_map(|(encoded, count)| {
                serde_json::from_str::<i64>(encoded)
                    .ok()
                    .map(|value| (value, count))
            })
    }

    fn legacy_number_frequencies<'a>(
        &'a self,
        tenant: &'a str,
        domain: StatisticsDomain,
        field: &'a str,
    ) -> impl Iterator<Item = (OrderedNumber, u64)> + 'a {
        self.encoded_frequencies(tenant, domain, field)
            .filter_map(|(encoded, count)| {
                serde_json::from_str::<serde_json::Number>(encoded)
                    .ok()
                    .and_then(|value| OrderedNumber::from_json(&value).ok())
                    .map(|value| (value, count))
            })
    }

    #[cfg(test)]
    pub fn digest(&self) -> Result<Digest> {
        let tenants: Vec<_> = self
            .tenants
            .iter()
            .map(|(tenant, values)| {
                (
                    tenant,
                    values.rows.iter().collect::<Vec<_>>(),
                    values.frequencies.iter().collect::<Vec<_>>(),
                    values.identity_degrees.iter().collect::<Vec<_>>(),
                    &values.temporal,
                    &values.scalar,
                )
            })
            .collect();
        serde_json::to_vec(&(self.schema_version, self.watermark, tenants))
            .map(|bytes| Digest::blake3(&bytes))
            .map_err(|_| {
                error(
                    "STATISTICS_SERIALIZATION",
                    "statistics serialization failed",
                )
            })
    }
}

impl StatisticsDelta {
    fn between(
        domain: StatisticsDomain,
        before: Option<&StatisticsDocument>,
        after: Option<&StatisticsDocument>,
    ) -> Result<Self> {
        let before_interval = statistics_interval(domain, before)?;
        let after_interval = statistics_interval(domain, after)?;
        let mut delta = Self {
            domain: Some(domain),
            temporal: TemporalDelta::between(domain, before_interval, after_interval)?,
            scalar: ScalarDelta::between(
                domain,
                before.map(|document| &document.fields),
                after.map(|document| &document.fields),
            )?,
            ..Self::default()
        };
        if let Some(before) = before {
            delta.required_row = true;
            delta.row -= 1;
            for (field, value) in &before.fields {
                let key = (domain, field.clone(), value.clone());
                delta.required_frequencies.insert(key.clone());
                add_signed_delta(&mut delta.frequencies, key, -1);
            }
            if domain == StatisticsDomain::Claim {
                for identity in &before.identities {
                    delta.required_identities.insert(identity.clone());
                    add_signed_delta(&mut delta.identity_degrees, identity.clone(), -1);
                }
            }
        }
        if let Some(after) = after {
            delta.row += 1;
            for (field, value) in &after.fields {
                add_signed_delta(
                    &mut delta.frequencies,
                    (domain, field.clone(), value.clone()),
                    1,
                );
            }
            if domain == StatisticsDomain::Claim {
                for identity in &after.identities {
                    add_signed_delta(&mut delta.identity_degrees, identity.clone(), 1);
                }
            }
        }
        Ok(delta)
    }

    fn prepare(&self, current: Option<&TenantStatistics>) -> Result<PreparedStatisticsDelta> {
        let domain = self.domain.ok_or_else(|| {
            error(
                "INVALID_STATISTICS_DELTA",
                "statistics delta domain is missing",
            )
        })?;
        let current_row = current
            .and_then(|values| values.rows.get(&domain))
            .copied()
            .unwrap_or_default();
        if self.required_row && current_row == 0 {
            return Err(error("STATISTICS_UNDERFLOW", "statistics row is missing"));
        }
        for key in &self.required_frequencies {
            if current
                .and_then(|values| values.frequencies.get(key))
                .copied()
                .unwrap_or_default()
                == 0
            {
                return Err(error(
                    "STATISTICS_UNDERFLOW",
                    "statistics frequency is missing",
                ));
            }
        }
        for identity in &self.required_identities {
            if current
                .and_then(|values| values.identity_degrees.get(identity))
                .copied()
                .unwrap_or_default()
                == 0
            {
                return Err(error(
                    "STATISTICS_UNDERFLOW",
                    "statistics identity is missing",
                ));
            }
        }

        let row = (self.row != 0)
            .then(|| checked_counter_delta(current_row, self.row).map(|value| (domain, value)))
            .transpose()?;
        let frequencies = self
            .frequencies
            .iter()
            .map(|(key, change)| {
                let current = current
                    .and_then(|values| values.frequencies.get(key))
                    .copied()
                    .unwrap_or_default();
                checked_counter_delta(current, *change).map(|value| (key.clone(), value))
            })
            .collect::<Result<_>>()?;
        let identity_degrees: BTreeMap<String, u64> = self
            .identity_degrees
            .iter()
            .map(|(identity, change)| {
                let current = current
                    .and_then(|values| values.identity_degrees.get(identity))
                    .copied()
                    .unwrap_or_default();
                checked_counter_delta(current, *change).map(|value| (identity.clone(), value))
            })
            .collect::<Result<_>>()?;
        let identity_degree_total = (!identity_degrees.is_empty())
            .then(|| prepare_identity_total(current, &identity_degrees))
            .transpose()?;
        let temporal = self
            .temporal
            .prepare(current.map(|values| &values.temporal))?;
        let scalar = self.scalar.prepare(
            current.map(|values| &values.scalar),
            current.map(|values| &values.frequencies),
        )?;
        Ok(PreparedStatisticsDelta {
            row,
            frequencies,
            identity_degrees,
            identity_degree_total,
            temporal,
            scalar,
        })
    }
}

impl PreparedStatisticsDelta {
    fn commit(self, values: &mut TenantStatistics) {
        if let Some((domain, count)) = self.row {
            values.rows.insert(domain, count);
        }
        for (key, count) in self.frequencies {
            if count == 0 {
                values.frequencies.remove(&key);
            } else {
                values.frequencies.insert(key, count);
            }
        }
        for (identity, count) in self.identity_degrees {
            if count == 0 {
                values.identity_degrees.remove(&identity);
            } else {
                values.identity_degrees.insert(identity, count);
            }
        }
        if let Some(total) = self.identity_degree_total {
            values.identity_degree_total = Some(total);
        }
        self.temporal.commit(&mut values.temporal);
        self.scalar.commit(&mut values.scalar);
    }
}

fn statistics_interval(
    domain: StatisticsDomain,
    document: Option<&StatisticsDocument>,
) -> Result<Option<&ValidTimeInterval>> {
    let Some(document) = document else {
        return Ok(None);
    };
    match (domain, document.valid_time.as_ref()) {
        (StatisticsDomain::Claim | StatisticsDomain::Resource, Some(interval)) => {
            Ok(Some(interval))
        }
        (StatisticsDomain::Evidence, None) => Ok(None),
        (StatisticsDomain::Claim | StatisticsDomain::Resource, None) => Err(error(
            "INVALID_STATISTICS_INTERVAL",
            "temporal statistics document is missing valid time",
        )),
        (StatisticsDomain::Evidence, Some(_)) => Err(error(
            "INVALID_STATISTICS_INTERVAL",
            "evidence statistics must not have valid time",
        )),
    }
}

fn prepare_identity_total(
    current: Option<&TenantStatistics>,
    updated: &BTreeMap<String, u64>,
) -> Result<u64> {
    let current_total = current.map_or(0, |values| {
        values.identity_degree_total.unwrap_or_else(|| {
            values
                .identity_degrees
                .values()
                .fold(0_u64, |total, count| total.saturating_add(*count))
        })
    });
    let replaced_total = updated.keys().try_fold(0_u64, |total, identity| {
        total
            .checked_add(
                current
                    .and_then(|values| values.identity_degrees.get(identity))
                    .copied()
                    .unwrap_or_default(),
            )
            .ok_or_else(|| error("STATISTICS_OVERFLOW", "statistics counter overflowed"))
    })?;
    let updated_total = updated.values().try_fold(0_u64, |total, count| {
        total
            .checked_add(*count)
            .ok_or_else(|| error("STATISTICS_OVERFLOW", "statistics counter overflowed"))
    })?;
    let retained = current_total.checked_sub(replaced_total).ok_or_else(|| {
        error(
            "STATISTICS_UNDERFLOW",
            "statistics identity total underflowed",
        )
    })?;
    retained
        .checked_add(updated_total)
        .ok_or_else(|| error("STATISTICS_OVERFLOW", "statistics counter overflowed"))
}

fn add_signed_delta<Key: Ord>(changes: &mut BTreeMap<Key, i8>, key: Key, change: i8) {
    let updated = changes.get(&key).copied().unwrap_or_default() + change;
    if updated == 0 {
        changes.remove(&key);
    } else {
        changes.insert(key, updated);
    }
}

fn checked_counter_delta(current: u64, change: i8) -> Result<u64> {
    match change {
        -1 => current
            .checked_sub(1)
            .ok_or_else(|| error("STATISTICS_UNDERFLOW", "statistics counter underflowed")),
        0 => Ok(current),
        1 => current
            .checked_add(1)
            .ok_or_else(|| error("STATISTICS_OVERFLOW", "statistics counter overflowed")),
        _ => Err(error(
            "INVALID_STATISTICS_DELTA",
            "statistics delta is outside the supported range",
        )),
    }
}

fn error(code: &'static str, message: &'static str) -> StableError {
    StableError::new(code, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn document(state: &str, identities: &[&str]) -> StatisticsDocument {
        StatisticsDocument {
            fields: BTreeMap::from([
                ("state".into(), format!("\"{state}\"")),
                ("enabled".into(), "true".into()),
            ]),
            identities: identities.iter().map(|value| (*value).into()).collect(),
            valid_time: Some(ValidTimeInterval {
                start: i64::MIN,
                end: None,
            }),
        }
    }

    #[test]
    fn replace_delete_tenant_frequency_degree_and_digest_are_deterministic() {
        let mut catalog = StatisticsCatalog::default();
        let ready = document("ready", &["entity:a", "entity:b"]);
        let stopped = document("stopped", &["entity:a"]);
        catalog
            .replace("tenant-a", StatisticsDomain::Claim, None, Some(&ready))
            .unwrap();
        catalog.advance(1).unwrap();
        catalog
            .replace(
                "tenant-a",
                StatisticsDomain::Claim,
                Some(&ready),
                Some(&stopped),
            )
            .unwrap();
        catalog.advance(2).unwrap();

        assert_eq!(catalog.rows("tenant-a", StatisticsDomain::Claim), 1);
        assert_eq!(
            catalog.frequency("tenant-a", StatisticsDomain::Claim, "state", "\"stopped\""),
            1
        );
        assert_eq!(catalog.average_claim_degree_milli("tenant-a"), 1_000);
        assert_eq!(
            catalog
                .tenants
                .get("tenant-a")
                .unwrap()
                .identity_degree_total,
            Some(1)
        );
        assert_eq!(catalog.rows("tenant-b", StatisticsDomain::Claim), 0);
        assert_eq!(catalog.digest().unwrap(), catalog.clone().digest().unwrap());

        catalog
            .tenants
            .get_mut("tenant-a")
            .unwrap()
            .identity_degree_total = None;
        assert_eq!(catalog.average_claim_degree_milli("tenant-a"), 1_000);

        catalog
            .replace("tenant-a", StatisticsDomain::Claim, Some(&stopped), None)
            .unwrap();
        catalog.advance(3).unwrap();
        assert_eq!(catalog.rows("tenant-a", StatisticsDomain::Claim), 0);
        assert_eq!(catalog.average_claim_degree_milli("tenant-a"), 0);
        assert_eq!(
            catalog
                .tenants
                .get("tenant-a")
                .unwrap()
                .identity_degree_total,
            Some(0)
        );
    }

    #[test]
    fn invalid_watermarks_and_underflow_fail_closed() {
        let mut catalog = StatisticsCatalog::default();
        assert!(catalog.advance(2).is_err());
        let before = catalog.digest().unwrap();
        assert!(
            catalog
                .replace(
                    "tenant-a",
                    StatisticsDomain::Resource,
                    Some(&document("missing", &[])),
                    None,
                )
                .is_err()
        );
        assert_eq!(catalog.digest().unwrap(), before);

        let missing = document("missing", &["entity:missing"]);
        assert!(
            catalog
                .replace(
                    "tenant-a",
                    StatisticsDomain::Claim,
                    Some(&missing),
                    Some(&missing),
                )
                .is_err()
        );
        assert_eq!(catalog.digest().unwrap(), before);
    }

    #[test]
    fn identical_replacement_is_a_digest_preserving_atomic_noop() {
        let mut catalog = StatisticsCatalog::default();
        let ready = document("ready", &["entity:a", "entity:b"]);
        catalog
            .replace("tenant-a", StatisticsDomain::Claim, None, Some(&ready))
            .unwrap();
        let before = catalog.digest().unwrap();

        catalog
            .replace(
                "tenant-a",
                StatisticsDomain::Claim,
                Some(&ready),
                Some(&ready),
            )
            .unwrap();

        assert_eq!(catalog.digest().unwrap(), before);
        assert_eq!(catalog.rows("tenant-a", StatisticsDomain::Claim), 1);
        assert_eq!(catalog.average_claim_degree_milli("tenant-a"), 1_000);
    }

    #[test]
    fn overflow_preflight_does_not_partially_commit_other_counters() {
        let mut catalog = StatisticsCatalog::default();
        catalog.tenants.insert(
            "tenant-a".into(),
            TenantStatistics {
                frequencies: BTreeMap::from([(
                    (
                        StatisticsDomain::Resource,
                        "state".into(),
                        "\"ready\"".into(),
                    ),
                    u64::MAX,
                )]),
                ..TenantStatistics::default()
            },
        );
        let before = catalog.digest().unwrap();

        assert!(
            catalog
                .replace(
                    "tenant-a",
                    StatisticsDomain::Resource,
                    None,
                    Some(&document("ready", &[])),
                )
                .is_err()
        );
        assert_eq!(catalog.digest().unwrap(), before);
        assert_eq!(catalog.rows("tenant-a", StatisticsDomain::Resource), 0);
    }

    #[test]
    fn legacy_statistics_without_degree_total_use_rebuildable_fallback() {
        let legacy: TenantStatistics = serde_json::from_value(serde_json::json!({
            "rows": {},
            "frequencies": {},
            "identity_degrees": {"entity:legacy": 2}
        }))
        .unwrap();
        assert_eq!(legacy.identity_degree_total, None);

        let mut catalog = StatisticsCatalog::default();
        catalog.tenants.insert("tenant-legacy".into(), legacy);
        assert_eq!(catalog.average_claim_degree_milli("tenant-legacy"), 2_000);
    }

    #[test]
    fn string_prefix_and_range_frequencies_are_typed_and_tenant_scoped() {
        let mut catalog = StatisticsCatalog::default();
        for value in ["alpha", "alpine", "beta", "zeta"] {
            let document = StatisticsDocument {
                fields: BTreeMap::from([
                    ("name".into(), serde_json::to_string(value).unwrap()),
                    ("numeric".into(), "7".into()),
                ]),
                identities: BTreeSet::new(),
                valid_time: Some(ValidTimeInterval {
                    start: i64::MIN,
                    end: None,
                }),
            };
            catalog
                .replace(
                    "tenant-a",
                    StatisticsDomain::Resource,
                    None,
                    Some(&document),
                )
                .unwrap();
        }
        let other_tenant = StatisticsDocument {
            fields: BTreeMap::from([("name".into(), "\"alpha\"".into())]),
            identities: BTreeSet::new(),
            valid_time: Some(ValidTimeInterval {
                start: i64::MIN,
                end: None,
            }),
        };
        catalog
            .replace(
                "tenant-b",
                StatisticsDomain::Resource,
                None,
                Some(&other_tenant),
            )
            .unwrap();

        assert_eq!(
            catalog.string_prefix_frequency("tenant-a", StatisticsDomain::Resource, "name", "alp"),
            2
        );
        assert_eq!(
            catalog.string_range_frequency(
                "tenant-a",
                StatisticsDomain::Resource,
                "name",
                Some(("alpha", false)),
                Some(("zeta", false)),
            ),
            2
        );
        assert_eq!(
            catalog.string_range_frequency(
                "tenant-a",
                StatisticsDomain::Resource,
                "name",
                Some(("alpha", true)),
                Some(("zeta", true)),
            ),
            4
        );
        assert_eq!(
            catalog.string_prefix_frequency("tenant-a", StatisticsDomain::Resource, "numeric", "7"),
            0
        );
        assert_eq!(
            catalog.string_prefix_frequency("tenant-b", StatisticsDomain::Resource, "name", "alp"),
            1
        );
        for values in catalog.tenants.values() {
            values.scalar.verify_against(&values.frequencies).unwrap();
        }
    }

    #[test]
    fn numeric_range_frequencies_are_exact_and_exclude_string_values() {
        let mut catalog = StatisticsCatalog::default();
        for encoded in [
            "-10",
            "-1.5",
            "0",
            "2",
            "10",
            "9007199254740992",
            "9007199254740993",
            "\"10\"",
        ] {
            catalog
                .replace(
                    "tenant-a",
                    StatisticsDomain::Resource,
                    None,
                    Some(&StatisticsDocument {
                        fields: BTreeMap::from([("ordinal".into(), encoded.into())]),
                        identities: BTreeSet::new(),
                        valid_time: Some(ValidTimeInterval {
                            start: i64::MIN,
                            end: None,
                        }),
                    }),
                )
                .unwrap();
        }
        catalog
            .replace(
                "tenant-b",
                StatisticsDomain::Resource,
                None,
                Some(&StatisticsDocument {
                    fields: BTreeMap::from([("ordinal".into(), "2".into())]),
                    identities: BTreeSet::new(),
                    valid_time: Some(ValidTimeInterval {
                        start: i64::MIN,
                        end: None,
                    }),
                }),
            )
            .unwrap();

        let lower = OrderedNumber::parse("-1.5").unwrap();
        let upper = OrderedNumber::parse("10").unwrap();
        assert_eq!(
            catalog.number_range_frequency(
                "tenant-a",
                StatisticsDomain::Resource,
                "ordinal",
                Some((&lower, false)),
                Some((&upper, true)),
            ),
            3
        );
        let safe_boundary = OrderedNumber::parse("9007199254740992").unwrap();
        let past_boundary = OrderedNumber::parse("9007199254740993").unwrap();
        assert_eq!(
            catalog.number_range_frequency(
                "tenant-a",
                StatisticsDomain::Resource,
                "ordinal",
                Some((&safe_boundary, false)),
                Some((&past_boundary, true)),
            ),
            1
        );
        assert_eq!(
            catalog.number_range_frequency(
                "tenant-b",
                StatisticsDomain::Resource,
                "ordinal",
                Some((&lower, false)),
                Some((&upper, true)),
            ),
            1
        );
        for values in catalog.tenants.values() {
            values.scalar.verify_against(&values.frequencies).unwrap();
        }
    }

    #[test]
    fn typed_scalar_legacy_fallback_lazy_rebuild_and_invalid_json_are_atomic() {
        let mut catalog = StatisticsCatalog::default();
        let first = StatisticsDocument {
            fields: BTreeMap::from([
                ("ordinal".into(), "1".into()),
                ("name".into(), serde_json::to_string("\u{d7ff}one").unwrap()),
            ]),
            identities: BTreeSet::new(),
            valid_time: Some(ValidTimeInterval {
                start: i64::MIN,
                end: None,
            }),
        };
        let equivalent_number = StatisticsDocument {
            fields: BTreeMap::from([
                ("ordinal".into(), "1.0".into()),
                ("name".into(), serde_json::to_string("\u{d7ff}two").unwrap()),
            ]),
            ..first.clone()
        };
        catalog
            .replace("tenant-a", StatisticsDomain::Resource, None, Some(&first))
            .unwrap();
        catalog
            .replace(
                "tenant-a",
                StatisticsDomain::Resource,
                None,
                Some(&equivalent_number),
            )
            .unwrap();
        let one = OrderedNumber::parse("1").unwrap();
        assert_eq!(
            catalog.number_range_frequency(
                "tenant-a",
                StatisticsDomain::Resource,
                "ordinal",
                Some((&one, true)),
                Some((&one, true)),
            ),
            2
        );
        assert_eq!(
            catalog.string_prefix_frequency(
                "tenant-a",
                StatisticsDomain::Resource,
                "name",
                "\u{d7ff}"
            ),
            2
        );
        assert_eq!(
            catalog.string_prefix_frequency("tenant-a", StatisticsDomain::Resource, "name", ""),
            2
        );

        let values = catalog.tenants.get_mut("tenant-a").unwrap();
        values
            .scalar
            .clear_coverage(StatisticsDomain::Resource, "ordinal");
        assert_eq!(
            catalog.number_range_frequency(
                "tenant-a",
                StatisticsDomain::Resource,
                "ordinal",
                Some((&one, true)),
                Some((&one, true)),
            ),
            2
        );

        let updated = StatisticsDocument {
            fields: BTreeMap::from([
                ("ordinal".into(), "3".into()),
                ("name".into(), serde_json::to_string("\u{d7ff}one").unwrap()),
            ]),
            ..first.clone()
        };
        catalog
            .replace(
                "tenant-a",
                StatisticsDomain::Resource,
                Some(&first),
                Some(&updated),
            )
            .unwrap();
        let three = OrderedNumber::parse("3").unwrap();
        assert_eq!(
            catalog.number_range_frequency(
                "tenant-a",
                StatisticsDomain::Resource,
                "ordinal",
                Some((&one, true)),
                Some((&three, true)),
            ),
            2
        );
        let values = catalog.tenants.get("tenant-a").unwrap();
        values.scalar.verify_against(&values.frequencies).unwrap();

        let invalid = StatisticsDocument {
            fields: BTreeMap::from([("broken".into(), "not-json".into())]),
            ..first
        };
        let before = catalog.digest().unwrap();
        assert_eq!(
            catalog
                .replace("tenant-a", StatisticsDomain::Resource, None, Some(&invalid),)
                .unwrap_err()
                .code,
            "INVALID_STATISTICS_SCALAR"
        );
        assert_eq!(catalog.digest().unwrap(), before);
    }

    #[test]
    fn temporal_frequency_uses_half_open_intervals() {
        let mut catalog = StatisticsCatalog::default();
        for (start, end) in [(i64::MIN, None), (0, Some(10)), (20, Some(30))] {
            let mut fields = BTreeMap::from([("valid_from".into(), start.to_string())]);
            if let Some(end) = end {
                fields.insert("valid_to".into(), end.to_string());
            }
            catalog
                .replace(
                    "tenant-a",
                    StatisticsDomain::Resource,
                    None,
                    Some(&StatisticsDocument {
                        fields,
                        identities: BTreeSet::new(),
                        valid_time: Some(ValidTimeInterval { start, end }),
                    }),
                )
                .unwrap();
        }

        assert_eq!(
            catalog.temporal_frequency("tenant-a", StatisticsDomain::Resource, 5),
            2
        );
        assert_eq!(
            catalog.temporal_frequency("tenant-a", StatisticsDomain::Resource, 10),
            1
        );
        assert_eq!(
            catalog.temporal_frequency("tenant-a", StatisticsDomain::Resource, 25),
            2
        );
        assert_eq!(
            catalog.temporal_frequency("tenant-b", StatisticsDomain::Resource, 5),
            0
        );
    }

    #[test]
    fn temporal_aggregate_matches_frequency_oracle_across_boundaries_and_fallback() {
        let mut catalog = StatisticsCatalog::default();
        for start in -1_024_i64..1_024 {
            let end = start.checked_add(2);
            let document = StatisticsDocument {
                fields: BTreeMap::from([
                    ("valid_from".into(), start.to_string()),
                    (
                        "valid_to".into(),
                        end.expect("bounded test endpoint").to_string(),
                    ),
                ]),
                identities: BTreeSet::new(),
                valid_time: Some(ValidTimeInterval { start, end }),
            };
            catalog
                .replace(
                    "tenant-a",
                    StatisticsDomain::Resource,
                    None,
                    Some(&document),
                )
                .unwrap();
        }
        let maximum = StatisticsDocument {
            fields: BTreeMap::from([("valid_from".into(), i64::MAX.to_string())]),
            identities: BTreeSet::new(),
            valid_time: Some(ValidTimeInterval {
                start: i64::MAX,
                end: None,
            }),
        };
        catalog
            .replace("tenant-a", StatisticsDomain::Resource, None, Some(&maximum))
            .unwrap();

        for valid_at in [i64::MIN, -1_024, -1, 0, 1, 1_023, 1_025, i64::MAX] {
            assert_eq!(
                catalog.temporal_frequency("tenant-a", StatisticsDomain::Resource, valid_at,),
                catalog
                    .legacy_temporal_frequency("tenant-a", StatisticsDomain::Resource, valid_at,)
            );
        }
        assert_eq!(
            catalog.temporal_frequency("tenant-a", StatisticsDomain::Resource, 0),
            2
        );
        assert_eq!(
            catalog.temporal_frequency("tenant-a", StatisticsDomain::Resource, i64::MAX),
            1
        );

        catalog
            .tenants
            .get_mut("tenant-a")
            .unwrap()
            .temporal
            .clear_starts(StatisticsDomain::Resource);
        assert_eq!(
            catalog.temporal_frequency("tenant-a", StatisticsDomain::Resource, 0),
            2
        );
    }

    #[test]
    fn temporal_replace_delete_and_invalid_intervals_are_atomic() {
        let mut catalog = StatisticsCatalog::default();
        let first = StatisticsDocument {
            fields: BTreeMap::from([
                ("valid_from".into(), "-10".into()),
                ("valid_to".into(), "10".into()),
            ]),
            identities: BTreeSet::new(),
            valid_time: Some(ValidTimeInterval {
                start: -10,
                end: Some(10),
            }),
        };
        let second = StatisticsDocument {
            fields: BTreeMap::from([
                ("valid_from".into(), "20".into()),
                ("valid_to".into(), "30".into()),
            ]),
            identities: BTreeSet::new(),
            valid_time: Some(ValidTimeInterval {
                start: 20,
                end: Some(30),
            }),
        };
        catalog
            .replace("tenant-a", StatisticsDomain::Claim, None, Some(&first))
            .unwrap();
        catalog
            .replace(
                "tenant-a",
                StatisticsDomain::Claim,
                Some(&first),
                Some(&second),
            )
            .unwrap();
        assert_eq!(
            catalog.temporal_frequency("tenant-a", StatisticsDomain::Claim, 0),
            0
        );
        assert_eq!(
            catalog.temporal_frequency("tenant-a", StatisticsDomain::Claim, 20),
            1
        );
        catalog
            .replace("tenant-a", StatisticsDomain::Claim, Some(&second), None)
            .unwrap();
        assert_eq!(catalog.rows("tenant-a", StatisticsDomain::Claim), 0);

        let invalid = StatisticsDocument {
            fields: BTreeMap::new(),
            identities: BTreeSet::new(),
            valid_time: Some(ValidTimeInterval {
                start: 10,
                end: Some(10),
            }),
        };
        let missing = StatisticsDocument {
            fields: BTreeMap::new(),
            identities: BTreeSet::new(),
            valid_time: None,
        };
        let before = catalog.digest().unwrap();
        assert!(
            catalog
                .replace("tenant-a", StatisticsDomain::Resource, None, Some(&invalid),)
                .is_err()
        );
        assert!(
            catalog
                .replace("tenant-a", StatisticsDomain::Resource, None, Some(&missing),)
                .is_err()
        );
        assert!(
            catalog
                .replace("tenant-a", StatisticsDomain::Evidence, None, Some(&invalid),)
                .is_err()
        );
        assert_eq!(catalog.digest().unwrap(), before);
    }
}
