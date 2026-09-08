#![forbid(unsafe_code)]

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt::{Display, Formatter};
use std::ops::Bound;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

type Link<K> = Option<Box<Node<K>>>;

#[derive(Debug, Clone)]
struct Node<K> {
    key: K,
    weight: u64,
    subtree_weight: u64,
    subtree_keys: usize,
    height: u16,
    left: Link<K>,
    right: Link<K>,
}

impl<K> Node<K> {
    fn leaf(key: K, weight: u64) -> Self {
        debug_assert!(weight > 0);
        Self {
            key,
            weight,
            subtree_weight: weight,
            subtree_keys: 1,
            height: 1,
            left: None,
            right: None,
        }
    }
}

/// A deterministic weighted ordered map with logarithmic prefix and range sums.
///
/// All mutations are normalized and checked before the first node is changed.
/// Zero-weight keys are removed, so `len` is the number of distinct live keys.
#[derive(Debug, Clone)]
pub struct WeightedIndex<K> {
    root: Link<K>,
}

impl<K> Default for WeightedIndex<K> {
    fn default() -> Self {
        Self { root: None }
    }
}

#[derive(Debug, Clone)]
pub struct PreparedUpdate<K> {
    entries: Vec<(K, u64, u64)>,
    original_total: u64,
    expected_total: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WeightedIndexError {
    DeltaOverflow,
    WeightUnderflow,
    WeightOverflow,
    InvalidSerializedWeight,
    DuplicateSerializedKey,
    StalePreparedUpdate,
    InvalidTree(&'static str),
}

impl Display for WeightedIndexError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        let message = match self {
            Self::DeltaOverflow => "weighted delta overflowed",
            Self::WeightUnderflow => "weighted key underflowed",
            Self::WeightOverflow => "weighted aggregate overflowed",
            Self::InvalidSerializedWeight => "serialized weight must be non-zero",
            Self::DuplicateSerializedKey => "serialized weighted key is duplicated",
            Self::StalePreparedUpdate => "weighted prepared update no longer matches the index",
            Self::InvalidTree(reason) => reason,
        };
        formatter.write_str(message)
    }
}

impl Error for WeightedIndexError {}

impl<K: Ord> WeightedIndex<K> {
    pub const fn new() -> Self {
        Self { root: None }
    }

    pub fn is_empty(&self) -> bool {
        self.root.is_none()
    }

    pub fn len(&self) -> usize {
        key_count(&self.root)
    }

    pub fn total_weight(&self) -> u64 {
        subtree_weight(&self.root)
    }

    /// Builds a tree from logical non-zero weights without narrowing `u64`
    /// weights through the signed incremental-delta representation.
    pub fn from_entries<I>(entries: I) -> Result<Self, WeightedIndexError>
    where
        I: IntoIterator<Item = (K, u64)>,
    {
        let mut ordered = BTreeMap::new();
        let mut total = 0_u64;
        for (key, weight) in entries {
            if weight == 0 {
                return Err(WeightedIndexError::InvalidSerializedWeight);
            }
            if ordered.insert(key, weight).is_some() {
                return Err(WeightedIndexError::DuplicateSerializedKey);
            }
            total = total
                .checked_add(weight)
                .ok_or(WeightedIndexError::WeightOverflow)?;
        }
        let mut index = Self::new();
        for (key, weight) in ordered {
            index.root = set_weight(index.root.take(), key, weight);
        }
        debug_assert_eq!(index.total_weight(), total);
        index.verify()?;
        Ok(index)
    }

    pub fn weight(&self, key: &K) -> u64 {
        let mut current = self.root.as_deref();
        while let Some(node) = current {
            match key.cmp(&node.key) {
                Ordering::Less => current = node.left.as_deref(),
                Ordering::Greater => current = node.right.as_deref(),
                Ordering::Equal => return node.weight,
            }
        }
        0
    }

    pub fn min_key(&self) -> Option<&K> {
        let mut current = self.root.as_deref()?;
        while let Some(left) = current.left.as_deref() {
            current = left;
        }
        Some(&current.key)
    }

    pub fn max_key(&self) -> Option<&K> {
        let mut current = self.root.as_deref()?;
        while let Some(right) = current.right.as_deref() {
            current = right;
        }
        Some(&current.key)
    }

    pub fn prefix_weight(&self, key: &K, inclusive: bool) -> u64 {
        let mut total = 0_u64;
        let mut current = self.root.as_deref();
        while let Some(node) = current {
            match key.cmp(&node.key) {
                Ordering::Less => current = node.left.as_deref(),
                Ordering::Equal => {
                    total = total.saturating_add(subtree_weight(&node.left));
                    if inclusive {
                        total = total.saturating_add(node.weight);
                    }
                    return total;
                }
                Ordering::Greater => {
                    total = total
                        .saturating_add(subtree_weight(&node.left))
                        .saturating_add(node.weight);
                    current = node.right.as_deref();
                }
            }
        }
        total
    }

    pub fn range_weight(&self, lower: Bound<&K>, upper: Bound<&K>) -> u64 {
        let below_lower = match lower {
            Bound::Included(key) => self.prefix_weight(key, false),
            Bound::Excluded(key) => self.prefix_weight(key, true),
            Bound::Unbounded => 0,
        };
        let through_upper = match upper {
            Bound::Included(key) => self.prefix_weight(key, true),
            Bound::Excluded(key) => self.prefix_weight(key, false),
            Bound::Unbounded => self.total_weight(),
        };
        through_upper.saturating_sub(below_lower)
    }

    pub fn entries(&self) -> Vec<(&K, u64)> {
        let mut entries = Vec::with_capacity(self.len());
        collect_entries(&self.root, &mut entries);
        entries
    }

    pub fn verify(&self) -> Result<(), WeightedIndexError> {
        verify_node(&self.root, None, None).map(|_| ())
    }
}

impl<K: Ord + Clone> WeightedIndex<K> {
    /// Normalizes and validates signed changes without mutating the tree.
    pub fn prepare<I>(&self, deltas: I) -> Result<PreparedUpdate<K>, WeightedIndexError>
    where
        I: IntoIterator<Item = (K, i64)>,
    {
        let mut normalized = BTreeMap::<K, i64>::new();
        for (key, delta) in deltas {
            if delta == 0 {
                continue;
            }
            let next = normalized
                .get(&key)
                .copied()
                .unwrap_or_default()
                .checked_add(delta)
                .ok_or(WeightedIndexError::DeltaOverflow)?;
            if next == 0 {
                normalized.remove(&key);
            } else {
                normalized.insert(key, next);
            }
        }
        if normalized.is_empty() {
            return Ok(PreparedUpdate {
                entries: Vec::new(),
                original_total: self.total_weight(),
                expected_total: self.total_weight(),
            });
        }

        let mut prepared = Vec::with_capacity(normalized.len());
        let mut removed = 0_u64;
        let mut added = 0_u64;
        for (key, delta) in normalized {
            let current = self.weight(&key);
            let updated = if delta < 0 {
                let magnitude = delta.unsigned_abs();
                removed = removed
                    .checked_add(magnitude)
                    .ok_or(WeightedIndexError::WeightOverflow)?;
                current
                    .checked_sub(magnitude)
                    .ok_or(WeightedIndexError::WeightUnderflow)?
            } else {
                let magnitude = delta as u64;
                added = added
                    .checked_add(magnitude)
                    .ok_or(WeightedIndexError::WeightOverflow)?;
                current
                    .checked_add(magnitude)
                    .ok_or(WeightedIndexError::WeightOverflow)?
            };
            prepared.push((key, current, updated));
        }
        let original_total = self.total_weight();
        let expected_total = original_total
            .checked_sub(removed)
            .ok_or(WeightedIndexError::WeightUnderflow)?
            .checked_add(added)
            .ok_or(WeightedIndexError::WeightOverflow)?;

        Ok(PreparedUpdate {
            entries: prepared,
            original_total,
            expected_total,
        })
    }

    /// Commits a prepared update only if none of its observed keys changed.
    /// Staleness is detected before the first node mutation.
    pub fn commit_prepared(
        &mut self,
        prepared: PreparedUpdate<K>,
    ) -> Result<(), WeightedIndexError> {
        if self.total_weight() != prepared.original_total
            || prepared
                .entries
                .iter()
                .any(|(key, current, _)| self.weight(key) != *current)
        {
            return Err(WeightedIndexError::StalePreparedUpdate);
        }
        for (key, current, updated) in &prepared.entries {
            if updated < current {
                self.root = set_weight(self.root.take(), key.clone(), *updated);
            }
        }
        for (key, current, updated) in prepared.entries {
            if updated > current {
                self.root = set_weight(self.root.take(), key, updated);
            }
        }
        debug_assert_eq!(self.total_weight(), prepared.expected_total);
        debug_assert!(self.verify().is_ok());
        Ok(())
    }

    /// Applies signed changes atomically. Duplicate keys are combined before
    /// preflight; failure leaves the complete tree unchanged.
    pub fn apply<I>(&mut self, deltas: I) -> Result<(), WeightedIndexError>
    where
        I: IntoIterator<Item = (K, i64)>,
    {
        let prepared = self.prepare(deltas)?;
        self.commit_prepared(prepared)
    }
}

impl<K: Ord + PartialEq> PartialEq for WeightedIndex<K> {
    fn eq(&self, other: &Self) -> bool {
        self.entries() == other.entries()
    }
}

impl<K: Ord + Eq> Eq for WeightedIndex<K> {}

impl<K: Ord + Serialize> Serialize for WeightedIndex<K> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.entries().serialize(serializer)
    }
}

impl<'de, K> Deserialize<'de> for WeightedIndex<K>
where
    K: Ord + Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::from_entries(Vec::<(K, u64)>::deserialize(deserializer)?)
            .map_err(serde::de::Error::custom)
    }
}

fn height<K>(node: &Link<K>) -> u16 {
    node.as_ref().map_or(0, |node| node.height)
}

fn subtree_weight<K>(node: &Link<K>) -> u64 {
    node.as_ref().map_or(0, |node| node.subtree_weight)
}

fn key_count<K>(node: &Link<K>) -> usize {
    node.as_ref().map_or(0, |node| node.subtree_keys)
}

fn refresh<K>(node: &mut Node<K>) {
    node.height = 1 + height(&node.left).max(height(&node.right));
    node.subtree_keys = 1 + key_count(&node.left) + key_count(&node.right);
    node.subtree_weight = subtree_weight(&node.left)
        .checked_add(node.weight)
        .and_then(|total| total.checked_add(subtree_weight(&node.right)))
        .expect("preflight guarantees weighted subtree sums");
}

fn balance_factor<K>(node: &Node<K>) -> i32 {
    i32::from(height(&node.left)) - i32::from(height(&node.right))
}

fn rotate_left<K>(mut root: Box<Node<K>>) -> Box<Node<K>> {
    let mut pivot = root
        .right
        .take()
        .expect("positive right balance requires a right child");
    root.right = pivot.left.take();
    refresh(&mut root);
    pivot.left = Some(root);
    refresh(&mut pivot);
    pivot
}

fn rotate_right<K>(mut root: Box<Node<K>>) -> Box<Node<K>> {
    let mut pivot = root
        .left
        .take()
        .expect("positive left balance requires a left child");
    root.left = pivot.right.take();
    refresh(&mut root);
    pivot.right = Some(root);
    refresh(&mut pivot);
    pivot
}

fn rebalance<K>(mut node: Box<Node<K>>) -> Box<Node<K>> {
    refresh(&mut node);
    let balance = balance_factor(&node);
    if balance > 1 {
        if node.left.as_deref().map_or(0, balance_factor) < 0 {
            node.left = node.left.take().map(rotate_left);
        }
        return rotate_right(node);
    }
    if balance < -1 {
        if node.right.as_deref().map_or(0, balance_factor) > 0 {
            node.right = node.right.take().map(rotate_right);
        }
        return rotate_left(node);
    }
    node
}

fn set_weight<K: Ord>(root: Link<K>, key: K, weight: u64) -> Link<K> {
    let Some(mut node) = root else {
        return (weight > 0).then(|| Box::new(Node::leaf(key, weight)));
    };
    match key.cmp(&node.key) {
        Ordering::Less => node.left = set_weight(node.left.take(), key, weight),
        Ordering::Greater => node.right = set_weight(node.right.take(), key, weight),
        Ordering::Equal if weight > 0 => {
            node.weight = weight;
            return Some(rebalance(node));
        }
        Ordering::Equal => {
            return match (node.left.take(), node.right.take()) {
                (None, right) => right,
                (left, None) => left,
                (left, Some(right)) => {
                    let (new_right, mut successor) = take_min(right);
                    successor.left = left;
                    successor.right = new_right;
                    Some(rebalance(successor))
                }
            };
        }
    }
    Some(rebalance(node))
}

fn take_min<K>(mut node: Box<Node<K>>) -> (Link<K>, Box<Node<K>>) {
    let Some(left) = node.left.take() else {
        let right = node.right.take();
        return (right, node);
    };
    let (new_left, minimum) = take_min(left);
    node.left = new_left;
    (Some(rebalance(node)), minimum)
}

fn collect_entries<'a, K>(node: &'a Link<K>, entries: &mut Vec<(&'a K, u64)>) {
    let Some(node) = node else {
        return;
    };
    collect_entries(&node.left, entries);
    entries.push((&node.key, node.weight));
    collect_entries(&node.right, entries);
}

fn verify_node<'a, K: Ord>(
    node: &'a Link<K>,
    lower: Option<&'a K>,
    upper: Option<&'a K>,
) -> Result<(u16, u64, usize), WeightedIndexError> {
    let Some(node) = node else {
        return Ok((0, 0, 0));
    };
    if node.weight == 0 {
        return Err(WeightedIndexError::InvalidTree(
            "weighted tree contains a zero-weight node",
        ));
    }
    if lower.is_some_and(|bound| node.key <= *bound)
        || upper.is_some_and(|bound| node.key >= *bound)
    {
        return Err(WeightedIndexError::InvalidTree(
            "weighted tree key order is invalid",
        ));
    }
    let (left_height, left_weight, left_keys) = verify_node(&node.left, lower, Some(&node.key))?;
    let (right_height, right_weight, right_keys) =
        verify_node(&node.right, Some(&node.key), upper)?;
    if i32::from(left_height).abs_diff(i32::from(right_height)) > 1 {
        return Err(WeightedIndexError::InvalidTree(
            "weighted tree balance factor is invalid",
        ));
    }
    let expected_height = 1 + left_height.max(right_height);
    if node.height != expected_height {
        return Err(WeightedIndexError::InvalidTree(
            "weighted tree height is invalid",
        ));
    }
    let expected_weight = left_weight
        .checked_add(node.weight)
        .and_then(|total| total.checked_add(right_weight))
        .ok_or(WeightedIndexError::WeightOverflow)?;
    if node.subtree_weight != expected_weight {
        return Err(WeightedIndexError::InvalidTree(
            "weighted tree subtree weight is invalid",
        ));
    }
    let expected_keys = 1 + left_keys + right_keys;
    if node.subtree_keys != expected_keys {
        return Err(WeightedIndexError::InvalidTree(
            "weighted tree subtree key count is invalid",
        ));
    }
    Ok((expected_height, expected_weight, expected_keys))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_range_and_signed_boundaries_match_exact_weights() {
        let mut index = WeightedIndex::new();
        index
            .apply([(i64::MIN, 1), (-1, 2), (0, 3), (7, 4), (i64::MAX, 5)])
            .unwrap();
        assert_eq!(index.total_weight(), 15);
        assert_eq!(index.len(), 5);
        assert_eq!(index.min_key(), Some(&i64::MIN));
        assert_eq!(index.max_key(), Some(&i64::MAX));
        assert_eq!(index.prefix_weight(&i64::MIN, false), 0);
        assert_eq!(index.prefix_weight(&i64::MIN, true), 1);
        assert_eq!(index.prefix_weight(&0, false), 3);
        assert_eq!(index.prefix_weight(&0, true), 6);
        assert_eq!(index.prefix_weight(&i64::MAX, true), 15);
        assert_eq!(
            index.range_weight(Bound::Included(&-1), Bound::Excluded(&7)),
            5
        );
        assert_eq!(
            index.range_weight(Bound::Excluded(&7), Bound::Included(&-1)),
            0
        );
        index.verify().unwrap();
    }

    #[test]
    fn batch_normalization_removal_and_failures_are_atomic() {
        let mut index = WeightedIndex::new();
        index
            .apply([("a".to_owned(), 2), ("b".to_owned(), 3)])
            .unwrap();
        index
            .apply([
                ("a".to_owned(), -1),
                ("a".to_owned(), 2),
                ("b".to_owned(), -3),
            ])
            .unwrap();
        assert_eq!(index.entries(), vec![(&"a".to_owned(), 3)]);
        let before = serde_json::to_vec(&index).unwrap();
        assert_eq!(
            index.apply([("missing".to_owned(), -1)]),
            Err(WeightedIndexError::WeightUnderflow)
        );
        assert_eq!(serde_json::to_vec(&index).unwrap(), before);

        let mut maximum: WeightedIndex<String> =
            serde_json::from_str(&format!("[[\"maximum\",{}]]", u64::MAX)).unwrap();
        let maximum_before = serde_json::to_vec(&maximum).unwrap();
        assert_eq!(
            maximum.apply([("maximum".to_owned(), 1)]),
            Err(WeightedIndexError::WeightOverflow)
        );
        assert_eq!(serde_json::to_vec(&maximum).unwrap(), maximum_before);

        let prepared = index.prepare([("a".to_owned(), 1)]).unwrap();
        index.apply([("other".to_owned(), 1)]).unwrap();
        let stale_before = serde_json::to_vec(&index).unwrap();
        assert_eq!(
            index.commit_prepared(prepared),
            Err(WeightedIndexError::StalePreparedUpdate)
        );
        assert_eq!(serde_json::to_vec(&index).unwrap(), stale_before);
    }

    #[test]
    fn logical_serialization_is_stable_across_insertion_order_and_round_trip() {
        let mut ascending = WeightedIndex::new();
        let mut descending = WeightedIndex::new();
        for key in 0_i64..1_000 {
            ascending.apply([(key, key % 7 + 1)]).unwrap();
        }
        for key in (0_i64..1_000).rev() {
            descending.apply([(key, key % 7 + 1)]).unwrap();
        }
        assert_eq!(ascending, descending);
        let encoded = serde_json::to_vec(&ascending).unwrap();
        assert_eq!(encoded, serde_json::to_vec(&descending).unwrap());
        let decoded: WeightedIndex<i64> = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded, ascending);
        decoded.verify().unwrap();

        assert!(serde_json::from_str::<WeightedIndex<i64>>("[[1,0]]").is_err());
        assert!(serde_json::from_str::<WeightedIndex<i64>>("[[1,1],[1,2]]").is_err());
    }

    #[test]
    fn direct_logical_build_preserves_full_unsigned_weights() {
        let index = WeightedIndex::from_entries([("maximum", u64::MAX)]).unwrap();
        assert_eq!(index.total_weight(), u64::MAX);
        assert_eq!(index.weight(&"maximum"), u64::MAX);
        assert_eq!(
            WeightedIndex::from_entries([("duplicate", 1), ("duplicate", 2)]),
            Err(WeightedIndexError::DuplicateSerializedKey)
        );
        assert_eq!(
            WeightedIndex::from_entries([("zero", 0)]),
            Err(WeightedIndexError::InvalidSerializedWeight)
        );
    }

    #[test]
    fn mixed_updates_match_btree_oracle() {
        let mut index = WeightedIndex::new();
        let mut oracle = BTreeMap::<i64, u64>::new();
        let mut seed = 0x6a09_e667_f3bc_c909_u64;
        for iteration in 0..5_000_u64 {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let key = ((seed >> 16) % 401) as i64 - 200;
            let current = oracle.get(&key).copied().unwrap_or_default();
            let delta = if current > 0 && iteration % 3 == 0 {
                -1
            } else {
                1
            };
            index.apply([(key, delta)]).unwrap();
            if delta < 0 && current == 1 {
                oracle.remove(&key);
            } else {
                oracle.insert(key, current.saturating_add_signed(delta));
            }
            if iteration % 37 == 0 {
                index.verify().unwrap();
                assert_eq!(index.len(), oracle.len());
                assert_eq!(index.total_weight(), oracle.values().copied().sum::<u64>());
                for boundary in [-201, -100, 0, 100, 201] {
                    let expected = oracle
                        .range(..=boundary)
                        .map(|(_, weight)| *weight)
                        .sum::<u64>();
                    assert_eq!(index.prefix_weight(&boundary, true), expected);
                }
            }
        }
        index.verify().unwrap();
    }
}
