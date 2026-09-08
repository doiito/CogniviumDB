use std::collections::{BTreeMap, BTreeSet};

#[cfg(test)]
use cognivium_common::Digest;
use cognivium_common::{Result, StableError};
use serde::{Deserialize, Serialize};

pub const STATISTICS_SCHEMA_VERSION: u16 = 1;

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
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
struct TenantStatistics {
    rows: BTreeMap<StatisticsDomain, u64>,
    frequencies: BTreeMap<(StatisticsDomain, String, String), u64>,
    identity_degrees: BTreeMap<String, u64>,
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
        let mut values = self.tenants.get(tenant).cloned().unwrap_or_default();
        if let Some(before) = before {
            decrement(values.rows.entry(domain).or_default())?;
            for (field, value) in &before.fields {
                decrement_frequency(&mut values, domain, field, value)?;
            }
            if domain == StatisticsDomain::Claim {
                for identity in &before.identities {
                    decrement_identity(&mut values, identity)?;
                }
            }
        }
        if let Some(after) = after {
            increment(values.rows.entry(domain).or_default())?;
            for (field, value) in &after.fields {
                increment_frequency(&mut values, domain, field, value)?;
            }
            if domain == StatisticsDomain::Claim {
                for identity in &after.identities {
                    increment_identity(&mut values, identity)?;
                }
            }
        }
        self.tenants.insert(tenant.to_owned(), values);
        Ok(())
    }

    pub fn rows(&self, tenant: &str, domain: StatisticsDomain) -> u64 {
        self.tenants
            .get(tenant)
            .and_then(|values| values.rows.get(&domain))
            .copied()
            .unwrap_or_default()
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

    pub fn temporal_frequency(&self, tenant: &str, domain: StatisticsDomain, valid_at: i64) -> u64 {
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
            .identity_degrees
            .values()
            .copied()
            .sum::<u64>()
            .saturating_mul(1_000)
            .checked_div(values.identity_degrees.len() as u64)
            .unwrap_or_default()
    }

    fn string_frequencies<'a>(
        &'a self,
        tenant: &'a str,
        domain: StatisticsDomain,
        field: &'a str,
    ) -> impl Iterator<Item = (String, u64)> + 'a {
        self.tenants
            .get(tenant)
            .into_iter()
            .flat_map(move |values| values.frequencies.iter())
            .filter(move |((entry_domain, entry_field, _), _)| {
                *entry_domain == domain && entry_field == field
            })
            .filter_map(|((_, _, encoded), count)| {
                serde_json::from_str::<String>(encoded)
                    .ok()
                    .map(|value| (value, *count))
            })
    }

    fn i64_frequencies<'a>(
        &'a self,
        tenant: &'a str,
        domain: StatisticsDomain,
        field: &'a str,
    ) -> impl Iterator<Item = (i64, u64)> + 'a {
        self.tenants
            .get(tenant)
            .into_iter()
            .flat_map(move |values| values.frequencies.iter())
            .filter(move |((entry_domain, entry_field, _), _)| {
                *entry_domain == domain && entry_field == field
            })
            .filter_map(|((_, _, encoded), count)| {
                serde_json::from_str::<i64>(encoded)
                    .ok()
                    .map(|value| (value, *count))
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

fn increment(value: &mut u64) -> Result<()> {
    *value = value
        .checked_add(1)
        .ok_or_else(|| error("STATISTICS_OVERFLOW", "statistics counter overflowed"))?;
    Ok(())
}

fn decrement(value: &mut u64) -> Result<()> {
    *value = value
        .checked_sub(1)
        .ok_or_else(|| error("STATISTICS_UNDERFLOW", "statistics counter underflowed"))?;
    Ok(())
}

fn increment_frequency(
    values: &mut TenantStatistics,
    domain: StatisticsDomain,
    field: &str,
    value: &str,
) -> Result<()> {
    increment(
        values
            .frequencies
            .entry((domain, field.to_owned(), value.to_owned()))
            .or_default(),
    )
}

fn decrement_frequency(
    values: &mut TenantStatistics,
    domain: StatisticsDomain,
    field: &str,
    value: &str,
) -> Result<()> {
    let key = (domain, field.to_owned(), value.to_owned());
    let count = values
        .frequencies
        .get_mut(&key)
        .ok_or_else(|| error("STATISTICS_UNDERFLOW", "statistics frequency is missing"))?;
    decrement(count)?;
    if *count == 0 {
        values.frequencies.remove(&key);
    }
    Ok(())
}

fn increment_identity(values: &mut TenantStatistics, identity: &str) -> Result<()> {
    increment(
        values
            .identity_degrees
            .entry(identity.to_owned())
            .or_default(),
    )
}

fn decrement_identity(values: &mut TenantStatistics, identity: &str) -> Result<()> {
    let count = values
        .identity_degrees
        .get_mut(identity)
        .ok_or_else(|| error("STATISTICS_UNDERFLOW", "statistics identity is missing"))?;
    decrement(count)?;
    if *count == 0 {
        values.identity_degrees.remove(identity);
    }
    Ok(())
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
        assert_eq!(catalog.rows("tenant-b", StatisticsDomain::Claim), 0);
        assert_eq!(catalog.digest().unwrap(), catalog.clone().digest().unwrap());

        catalog
            .replace("tenant-a", StatisticsDomain::Claim, Some(&stopped), None)
            .unwrap();
        catalog.advance(3).unwrap();
        assert_eq!(catalog.rows("tenant-a", StatisticsDomain::Claim), 0);
        assert_eq!(catalog.average_claim_degree_milli("tenant-a"), 0);
    }

    #[test]
    fn invalid_watermarks_and_underflow_fail_closed() {
        let mut catalog = StatisticsCatalog::default();
        assert!(catalog.advance(2).is_err());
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
}
