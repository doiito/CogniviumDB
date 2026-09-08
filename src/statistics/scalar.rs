use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use cognivium_common::{Result, StableError};
use cognivium_ordered_statistics::{PreparedUpdate, WeightedIndex, WeightedIndexError};
use cognivium_scalar::{OrderedNumber, OrderedScalar};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::StatisticsDomain;

type FieldKey = (StatisticsDomain, String);
type FrequencyKey = (StatisticsDomain, String, String);
type ScalarKey = (StatisticsDomain, String, OrderedScalar);

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct ScalarStatistics {
    numbers: BTreeMap<FieldKey, WeightedIndex<OrderedNumber>>,
    strings: BTreeMap<FieldKey, WeightedIndex<String>>,
    covered_fields: BTreeSet<FieldKey>,
}

#[derive(Serialize, Deserialize)]
struct ScalarStatisticsData {
    #[serde(default)]
    numbers: Vec<(StatisticsDomain, String, WeightedIndex<OrderedNumber>)>,
    #[serde(default)]
    strings: Vec<(StatisticsDomain, String, WeightedIndex<String>)>,
    #[serde(default)]
    covered_fields: Vec<(StatisticsDomain, String)>,
}

#[derive(Serialize)]
struct ScalarStatisticsRefData<'a> {
    numbers: Vec<(StatisticsDomain, &'a str, &'a WeightedIndex<OrderedNumber>)>,
    strings: Vec<(StatisticsDomain, &'a str, &'a WeightedIndex<String>)>,
    covered_fields: Vec<(StatisticsDomain, &'a str)>,
}

impl Serialize for ScalarStatistics {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        ScalarStatisticsRefData {
            numbers: self
                .numbers
                .iter()
                .map(|((domain, field), index)| (*domain, field.as_str(), index))
                .collect(),
            strings: self
                .strings
                .iter()
                .map(|((domain, field), index)| (*domain, field.as_str(), index))
                .collect(),
            covered_fields: self
                .covered_fields
                .iter()
                .map(|(domain, field)| (*domain, field.as_str()))
                .collect(),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for ScalarStatistics {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let encoded = ScalarStatisticsData::deserialize(deserializer)?;
        let covered_fields: BTreeSet<_> = encoded.covered_fields.iter().cloned().collect();
        if covered_fields.len() != encoded.covered_fields.len() {
            return Err(serde::de::Error::custom(
                "typed scalar coverage contains duplicate fields",
            ));
        }
        let mut numbers = BTreeMap::new();
        for (domain, field, index) in encoded.numbers {
            if index.is_empty()
                || !covered_fields.contains(&(domain, field.clone()))
                || numbers.insert((domain, field), index).is_some()
            {
                return Err(serde::de::Error::custom(
                    "typed scalar number tree has invalid field metadata",
                ));
            }
        }
        let mut strings = BTreeMap::new();
        for (domain, field, index) in encoded.strings {
            if index.is_empty()
                || !covered_fields.contains(&(domain, field.clone()))
                || strings.insert((domain, field), index).is_some()
            {
                return Err(serde::de::Error::custom(
                    "typed scalar string tree has invalid field metadata",
                ));
            }
        }
        Ok(Self {
            numbers,
            strings,
            covered_fields,
        })
    }
}

#[derive(Debug, Default)]
pub(super) struct ScalarDelta {
    changes: BTreeMap<ScalarKey, i64>,
}

#[derive(Debug, Default)]
pub(super) struct PreparedScalarDelta {
    numbers: BTreeMap<FieldKey, PreparedField<OrderedNumber>>,
    strings: BTreeMap<FieldKey, PreparedField<String>>,
    newly_covered: BTreeSet<FieldKey>,
}

#[derive(Debug)]
enum PreparedField<K> {
    Update(PreparedUpdate<K>),
    Rebuild(WeightedIndex<K>),
}

impl ScalarStatistics {
    pub(super) fn number_range_frequency(
        &self,
        domain: StatisticsDomain,
        field: &str,
        lower: Option<(&OrderedNumber, bool)>,
        upper: Option<(&OrderedNumber, bool)>,
    ) -> Option<u64> {
        let key = (domain, field.to_owned());
        if !self.covered_fields.contains(&key) {
            return None;
        }
        Some(self.numbers.get(&key).map_or(0, |index| {
            index.range_weight(lower_bound(lower), upper_bound(upper))
        }))
    }

    pub(super) fn string_range_frequency(
        &self,
        domain: StatisticsDomain,
        field: &str,
        lower: Option<(&str, bool)>,
        upper: Option<(&str, bool)>,
    ) -> Option<u64> {
        let key = (domain, field.to_owned());
        if !self.covered_fields.contains(&key) {
            return None;
        }
        let lower = lower.map(|(value, inclusive)| (value.to_owned(), inclusive));
        let upper = upper.map(|(value, inclusive)| (value.to_owned(), inclusive));
        Some(self.strings.get(&key).map_or(0, |index| {
            index.range_weight(
                lower_bound(lower.as_ref().map(|(value, flag)| (value, *flag))),
                upper_bound(upper.as_ref().map(|(value, flag)| (value, *flag))),
            )
        }))
    }

    pub(super) fn string_prefix_frequency(
        &self,
        domain: StatisticsDomain,
        field: &str,
        prefix: &str,
    ) -> Option<u64> {
        let key = (domain, field.to_owned());
        if !self.covered_fields.contains(&key) {
            return None;
        }
        let lower = prefix.to_owned();
        let upper = prefix_successor(prefix);
        Some(self.strings.get(&key).map_or(0, |index| {
            index.range_weight(
                Bound::Included(&lower),
                upper.as_ref().map_or(Bound::Unbounded, Bound::Excluded),
            )
        }))
    }

    #[cfg(test)]
    pub(super) fn verify_against(&self, frequencies: &BTreeMap<FrequencyKey, u64>) -> Result<()> {
        if self
            .numbers
            .keys()
            .chain(self.strings.keys())
            .any(|key| !self.covered_fields.contains(key))
        {
            return Err(error(
                "STATISTICS_CORRUPTION",
                "typed scalar tree is not marked as covered",
            ));
        }
        for index in self.numbers.values() {
            index.verify().map_err(index_error)?;
        }
        for index in self.strings.values() {
            index.verify().map_err(index_error)?;
        }
        for field in &self.covered_fields {
            let (expected_numbers, expected_strings) = rebuild_field(frequencies, field)?;
            if self.numbers.get(field) != non_empty(&expected_numbers)
                || self.strings.get(field) != non_empty(&expected_strings)
            {
                return Err(error(
                    "STATISTICS_CORRUPTION",
                    "typed scalar tree disagrees with canonical frequencies",
                ));
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn clear_coverage(&mut self, domain: StatisticsDomain, field: &str) {
        let key = (domain, field.to_owned());
        self.covered_fields.remove(&key);
        self.numbers.remove(&key);
        self.strings.remove(&key);
    }
}

impl ScalarDelta {
    pub(super) fn between(
        domain: StatisticsDomain,
        before: Option<&BTreeMap<String, String>>,
        after: Option<&BTreeMap<String, String>>,
    ) -> Result<Self> {
        let mut delta = Self::default();
        if let Some(fields) = before {
            add_fields(&mut delta.changes, domain, fields, -1)?;
        }
        if let Some(fields) = after {
            add_fields(&mut delta.changes, domain, fields, 1)?;
        }
        Ok(delta)
    }

    pub(super) fn prepare(
        &self,
        current: Option<&ScalarStatistics>,
        frequencies: Option<&BTreeMap<FrequencyKey, u64>>,
    ) -> Result<PreparedScalarDelta> {
        let mut number_changes = BTreeMap::<FieldKey, Vec<(OrderedNumber, i64)>>::new();
        let mut string_changes = BTreeMap::<FieldKey, Vec<(String, i64)>>::new();
        let mut affected = BTreeSet::new();
        for ((domain, field, scalar), change) in &self.changes {
            let key = (*domain, field.clone());
            affected.insert(key.clone());
            match scalar {
                OrderedScalar::Number(value) => number_changes
                    .entry(key)
                    .or_default()
                    .push((value.clone(), *change)),
                OrderedScalar::String(value) => string_changes
                    .entry(key)
                    .or_default()
                    .push((value.clone(), *change)),
            }
        }

        let empty_frequencies = BTreeMap::new();
        let frequencies = frequencies.unwrap_or(&empty_frequencies);
        let mut prepared = PreparedScalarDelta::default();
        for field in affected {
            let is_covered = current.is_some_and(|value| value.covered_fields.contains(&field));
            if is_covered {
                if let Some(changes) = number_changes.remove(&field) {
                    let update = match current.and_then(|value| value.numbers.get(&field)) {
                        Some(index) => index.prepare(changes),
                        None => WeightedIndex::new().prepare(changes),
                    }
                    .map_err(index_error)?;
                    prepared
                        .numbers
                        .insert(field.clone(), PreparedField::Update(update));
                }
                if let Some(changes) = string_changes.remove(&field) {
                    let update = match current.and_then(|value| value.strings.get(&field)) {
                        Some(index) => index.prepare(changes),
                        None => WeightedIndex::new().prepare(changes),
                    }
                    .map_err(index_error)?;
                    prepared
                        .strings
                        .insert(field, PreparedField::Update(update));
                }
                continue;
            }

            let (mut numbers, mut strings) = rebuild_field(frequencies, &field)?;
            if let Some(changes) = number_changes.remove(&field) {
                numbers.apply(changes).map_err(index_error)?;
            }
            if let Some(changes) = string_changes.remove(&field) {
                strings.apply(changes).map_err(index_error)?;
            }
            prepared
                .numbers
                .insert(field.clone(), PreparedField::Rebuild(numbers));
            prepared
                .strings
                .insert(field.clone(), PreparedField::Rebuild(strings));
            prepared.newly_covered.insert(field);
        }
        Ok(prepared)
    }
}

impl PreparedScalarDelta {
    pub(super) fn commit(self, current: &mut ScalarStatistics) {
        commit_fields(&mut current.numbers, self.numbers);
        commit_fields(&mut current.strings, self.strings);
        current.covered_fields.extend(self.newly_covered);
    }
}

fn add_fields(
    changes: &mut BTreeMap<ScalarKey, i64>,
    domain: StatisticsDomain,
    fields: &BTreeMap<String, String>,
    delta: i64,
) -> Result<()> {
    for (field, encoded) in fields {
        let value = serde_json::from_str(encoded).map_err(|_| {
            error(
                "INVALID_STATISTICS_SCALAR",
                "statistics field is not canonical JSON",
            )
        })?;
        let Some(scalar) = OrderedScalar::from_json(&value)? else {
            continue;
        };
        let key = (domain, field.clone(), scalar);
        let next = changes
            .get(&key)
            .copied()
            .unwrap_or_default()
            .checked_add(delta)
            .ok_or_else(|| {
                error(
                    "STATISTICS_OVERFLOW",
                    "typed scalar statistics delta overflowed",
                )
            })?;
        if next == 0 {
            changes.remove(&key);
        } else {
            changes.insert(key, next);
        }
    }
    Ok(())
}

fn rebuild_field(
    frequencies: &BTreeMap<FrequencyKey, u64>,
    field: &FieldKey,
) -> Result<(WeightedIndex<OrderedNumber>, WeightedIndex<String>)> {
    let mut number_entries = BTreeMap::<OrderedNumber, u64>::new();
    let mut string_entries = BTreeMap::<String, u64>::new();
    let lower = (field.0, field.1.clone(), String::new());
    for ((domain, entry_field, encoded), count) in frequencies.range(lower..) {
        if *domain != field.0 || entry_field != &field.1 {
            break;
        }
        let Ok(value) = serde_json::from_str(encoded) else {
            continue;
        };
        match OrderedScalar::from_json(&value)? {
            Some(OrderedScalar::Number(value)) => {
                add_weight(&mut number_entries, value, *count)?;
            }
            Some(OrderedScalar::String(value)) => {
                add_weight(&mut string_entries, value, *count)?;
            }
            None => {}
        }
    }
    let numbers = WeightedIndex::from_entries(number_entries).map_err(index_error)?;
    let strings = WeightedIndex::from_entries(string_entries).map_err(index_error)?;
    Ok((numbers, strings))
}

fn add_weight<K: Ord>(weights: &mut BTreeMap<K, u64>, key: K, count: u64) -> Result<()> {
    let updated = weights
        .get(&key)
        .copied()
        .unwrap_or_default()
        .checked_add(count)
        .ok_or_else(|| {
            error(
                "STATISTICS_OVERFLOW",
                "typed scalar aggregate weight overflowed",
            )
        })?;
    if updated == 0 {
        return Err(error(
            "STATISTICS_CORRUPTION",
            "canonical statistics contains a zero frequency",
        ));
    }
    weights.insert(key, updated);
    Ok(())
}

fn commit_fields<K: Ord + Clone>(
    current: &mut BTreeMap<FieldKey, WeightedIndex<K>>,
    prepared: BTreeMap<FieldKey, PreparedField<K>>,
) {
    for (field, update) in prepared {
        let empty = match update {
            PreparedField::Update(update) => {
                let index = current.entry(field.clone()).or_default();
                index
                    .commit_prepared(update)
                    .expect("scalar statistics prepare and commit are serialized");
                index.is_empty()
            }
            PreparedField::Rebuild(index) => {
                let empty = index.is_empty();
                if !empty {
                    current.insert(field.clone(), index);
                }
                empty
            }
        };
        if empty {
            current.remove(&field);
        }
    }
}

fn lower_bound<T>(bound: Option<(&T, bool)>) -> Bound<&T> {
    bound.map_or(Bound::Unbounded, |(value, inclusive)| {
        if inclusive {
            Bound::Included(value)
        } else {
            Bound::Excluded(value)
        }
    })
}

fn upper_bound<T>(bound: Option<(&T, bool)>) -> Bound<&T> {
    bound.map_or(Bound::Unbounded, |(value, inclusive)| {
        if inclusive {
            Bound::Included(value)
        } else {
            Bound::Excluded(value)
        }
    })
}

fn prefix_successor(prefix: &str) -> Option<String> {
    let mut characters: Vec<char> = prefix.chars().collect();
    while let Some(last) = characters.pop() {
        let code = u32::from(last);
        let next = if code < 0xD7FF {
            char::from_u32(code + 1)
        } else if code == 0xD7FF {
            char::from_u32(0xE000)
        } else if code < 0x10FFFF {
            char::from_u32(code + 1)
        } else {
            None
        };
        if let Some(next) = next {
            characters.push(next);
            return Some(characters.into_iter().collect());
        }
    }
    None
}

#[cfg(test)]
fn non_empty<K: Ord>(index: &WeightedIndex<K>) -> Option<&WeightedIndex<K>> {
    (!index.is_empty()).then_some(index)
}

fn index_error(source: WeightedIndexError) -> StableError {
    let code = match source {
        WeightedIndexError::WeightUnderflow => "STATISTICS_UNDERFLOW",
        WeightedIndexError::DeltaOverflow | WeightedIndexError::WeightOverflow => {
            "STATISTICS_OVERFLOW"
        }
        _ => "STATISTICS_CORRUPTION",
    };
    StableError::new(code, source.to_string())
}

fn error(code: &'static str, message: &'static str) -> StableError {
    StableError::new(code, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unicode_prefix_successor_is_exact() {
        assert_eq!(prefix_successor(""), None);
        assert_eq!(prefix_successor("abc"), Some("abd".into()));
        assert_eq!(prefix_successor("a\u{10ffff}"), Some("b".into()));
        assert_eq!(prefix_successor("\u{d7ff}"), Some("\u{e000}".into()));
        assert_eq!(prefix_successor("\u{10ffff}"), None);
    }

    #[test]
    fn logical_serde_revalidates_coverage_and_tree_metadata() {
        let fields = BTreeMap::from([
            ("name".into(), serde_json::to_string("alpha").unwrap()),
            ("ordinal".into(), "7".into()),
        ]);
        let delta = ScalarDelta::between(StatisticsDomain::Resource, None, Some(&fields)).unwrap();
        let prepared = delta.prepare(None, None).unwrap();
        let mut statistics = ScalarStatistics::default();
        prepared.commit(&mut statistics);
        let encoded = serde_json::to_vec(&statistics).unwrap();
        let decoded: ScalarStatistics = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded, statistics);

        let mut missing_coverage = serde_json::to_value(&statistics).unwrap();
        missing_coverage["covered_fields"] = serde_json::json!([]);
        assert!(serde_json::from_value::<ScalarStatistics>(missing_coverage).is_err());

        let mut duplicate_coverage = serde_json::to_value(&statistics).unwrap();
        let coverage = duplicate_coverage["covered_fields"].as_array_mut().unwrap();
        coverage.push(coverage[0].clone());
        assert!(serde_json::from_value::<ScalarStatistics>(duplicate_coverage).is_err());
    }
}
