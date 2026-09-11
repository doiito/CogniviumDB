#![forbid(unsafe_code)]

use std::cmp::Ordering;
use std::error::Error;
use std::fmt::{Display, Formatter};
use std::ops::ControlFlow;

type Link<V> = Option<Box<Node<V>>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum UpperEnd {
    Finite(i64),
    Infinity,
}

impl UpperEnd {
    const fn from_end(end: Option<i64>) -> Self {
        match end {
            Some(value) => Self::Finite(value),
            None => Self::Infinity,
        }
    }

    const fn reaches(self, point: i64) -> bool {
        match self {
            Self::Finite(end) => point < end,
            Self::Infinity => true,
        }
    }
}

#[derive(Debug, Clone)]
struct Node<V> {
    start: i64,
    end: Option<i64>,
    value: V,
    max_end: UpperEnd,
    subtree_len: usize,
    height: u16,
    left: Link<V>,
    right: Link<V>,
}

impl<V> Node<V> {
    fn leaf(start: i64, end: Option<i64>, value: V) -> Self {
        Self {
            start,
            end,
            value,
            max_end: UpperEnd::from_end(end),
            subtree_len: 1,
            height: 1,
            left: None,
            right: None,
        }
    }
}

/// A safe, deterministic AVL interval index for half-open intervals.
///
/// Keys are ordered by `(start, value)`. A missing end represents positive
/// infinity. Point visits use the maximum end cached in each subtree to prune
/// intervals that cannot contain the requested point.
#[derive(Debug, Clone)]
pub struct IntervalIndex<V> {
    root: Link<V>,
}

impl<V> Default for IntervalIndex<V> {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntervalError {
    InvalidInterval,
    InvalidTree(&'static str),
}

impl Display for IntervalError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidInterval => formatter.write_str("interval end must be greater than start"),
            Self::InvalidTree(reason) => formatter.write_str(reason),
        }
    }
}

impl Error for IntervalError {}

impl<V> IntervalIndex<V> {
    pub const fn new() -> Self {
        Self { root: None }
    }

    pub fn is_empty(&self) -> bool {
        self.root.is_none()
    }

    pub fn len(&self) -> usize {
        subtree_len(&self.root)
    }
}

impl<V: Ord> IntervalIndex<V> {
    /// Inserts an interval, returning the previous end for the same key.
    ///
    /// `Ok(None)` means the key was new. `Ok(Some(previous_end))` means it was
    /// replaced; the nested option preserves an infinite previous end.
    pub fn insert(
        &mut self,
        start: i64,
        end: Option<i64>,
        value: V,
    ) -> Result<Option<Option<i64>>, IntervalError> {
        validate_interval(start, end)?;
        let mut previous = None;
        self.root = Some(insert_node(
            self.root.take(),
            start,
            end,
            value,
            &mut previous,
        ));
        Ok(previous)
    }

    pub fn remove(&mut self, start: i64, value: &V) -> bool {
        let mut removed = false;
        self.root = remove_node(self.root.take(), start, value, &mut removed);
        removed
    }

    pub fn contains(&self, start: i64, end: Option<i64>, value: &V) -> bool {
        let mut current = self.root.as_deref();
        while let Some(node) = current {
            match compare_key(start, value, node.start, &node.value) {
                Ordering::Less => current = node.left.as_deref(),
                Ordering::Greater => current = node.right.as_deref(),
                Ordering::Equal => return node.end == end,
            }
        }
        false
    }

    /// Visits every interval containing `point` until the visitor breaks.
    pub fn visit_point<B, F>(&self, point: i64, mut visitor: F) -> ControlFlow<B>
    where
        F: FnMut(&V) -> ControlFlow<B>,
    {
        visit_node(&self.root, point, &mut visitor)
    }

    pub fn entries(&self) -> Vec<(i64, Option<i64>, &V)> {
        let mut result = Vec::with_capacity(self.len());
        collect_entries(&self.root, &mut result);
        result
    }

    /// Visits the canonical in-order representation without allocating a
    /// temporary entry vector. Intended for verification and memory ledgers.
    pub fn visit_all(&self, mut visitor: impl FnMut(i64, Option<i64>, &V)) {
        visit_all_nodes(&self.root, &mut visitor);
    }

    pub fn verify(&self) -> Result<(), IntervalError> {
        let entries = self.entries();
        for pair in entries.windows(2) {
            let (left_start, _, left_value) = pair[0];
            let (right_start, _, right_value) = pair[1];
            if compare_key(left_start, left_value, right_start, right_value) != Ordering::Less {
                return Err(IntervalError::InvalidTree(
                    "interval keys are not strictly ordered",
                ));
            }
        }
        verify_node(&self.root).map(|_| ())
    }
}

fn validate_interval(start: i64, end: Option<i64>) -> Result<(), IntervalError> {
    if end.is_some_and(|value| value <= start) {
        Err(IntervalError::InvalidInterval)
    } else {
        Ok(())
    }
}

fn compare_key<V: Ord>(left_start: i64, left: &V, right_start: i64, right: &V) -> Ordering {
    left_start.cmp(&right_start).then_with(|| left.cmp(right))
}

fn height<V>(link: &Link<V>) -> u16 {
    link.as_ref().map_or(0, |node| node.height)
}

fn subtree_len<V>(link: &Link<V>) -> usize {
    link.as_ref().map_or(0, |node| node.subtree_len)
}

fn max_end<V>(link: &Link<V>) -> Option<UpperEnd> {
    link.as_ref().map(|node| node.max_end)
}

fn refresh<V>(node: &mut Node<V>) {
    node.height = 1 + height(&node.left).max(height(&node.right));
    node.subtree_len = 1 + subtree_len(&node.left) + subtree_len(&node.right);
    node.max_end = [
        Some(UpperEnd::from_end(node.end)),
        max_end(&node.left),
        max_end(&node.right),
    ]
    .into_iter()
    .flatten()
    .max()
    .expect("a node always contributes an end");
}

fn balance_factor<V>(node: &Node<V>) -> i32 {
    i32::from(height(&node.left)) - i32::from(height(&node.right))
}

fn rotate_left<V>(mut root: Box<Node<V>>) -> Box<Node<V>> {
    let mut pivot = root
        .right
        .take()
        .expect("left rotation requires right child");
    root.right = pivot.left.take();
    refresh(&mut root);
    pivot.left = Some(root);
    refresh(&mut pivot);
    pivot
}

fn rotate_right<V>(mut root: Box<Node<V>>) -> Box<Node<V>> {
    let mut pivot = root
        .left
        .take()
        .expect("right rotation requires left child");
    root.left = pivot.right.take();
    refresh(&mut root);
    pivot.right = Some(root);
    refresh(&mut pivot);
    pivot
}

fn balance<V>(mut node: Box<Node<V>>) -> Box<Node<V>> {
    refresh(&mut node);
    let factor = balance_factor(&node);
    if factor > 1 {
        if node
            .left
            .as_deref()
            .is_some_and(|left| balance_factor(left) < 0)
        {
            node.left = node.left.take().map(rotate_left);
        }
        return rotate_right(node);
    }
    if factor < -1 {
        if node
            .right
            .as_deref()
            .is_some_and(|right| balance_factor(right) > 0)
        {
            node.right = node.right.take().map(rotate_right);
        }
        return rotate_left(node);
    }
    node
}

fn insert_node<V: Ord>(
    link: Link<V>,
    start: i64,
    end: Option<i64>,
    value: V,
    previous: &mut Option<Option<i64>>,
) -> Box<Node<V>> {
    let Some(mut node) = link else {
        return Box::new(Node::leaf(start, end, value));
    };
    match compare_key(start, &value, node.start, &node.value) {
        Ordering::Less => {
            node.left = Some(insert_node(node.left.take(), start, end, value, previous));
        }
        Ordering::Greater => {
            node.right = Some(insert_node(node.right.take(), start, end, value, previous));
        }
        Ordering::Equal => {
            *previous = Some(node.end);
            node.end = end;
        }
    }
    balance(node)
}

fn remove_node<V: Ord>(link: Link<V>, start: i64, value: &V, removed: &mut bool) -> Link<V> {
    let mut node = link?;
    match compare_key(start, value, node.start, &node.value) {
        Ordering::Less => node.left = remove_node(node.left.take(), start, value, removed),
        Ordering::Greater => node.right = remove_node(node.right.take(), start, value, removed),
        Ordering::Equal => {
            *removed = true;
            return match (node.left.take(), node.right.take()) {
                (None, right) => right,
                (left, None) => left,
                (left, Some(right)) => {
                    let (new_right, mut successor) = take_min(right);
                    successor.left = left;
                    successor.right = new_right;
                    Some(balance(successor))
                }
            };
        }
    }
    Some(balance(node))
}

fn take_min<V>(mut node: Box<Node<V>>) -> (Link<V>, Box<Node<V>>) {
    let Some(left) = node.left.take() else {
        let right = node.right.take();
        return (right, node);
    };
    let (new_left, minimum) = take_min(left);
    node.left = new_left;
    (Some(balance(node)), minimum)
}

fn visit_node<V: Ord, B, F>(link: &Link<V>, point: i64, visitor: &mut F) -> ControlFlow<B>
where
    F: FnMut(&V) -> ControlFlow<B>,
{
    let Some(node) = link.as_deref() else {
        return ControlFlow::Continue(());
    };
    if !node.max_end.reaches(point) {
        return ControlFlow::Continue(());
    }
    visit_node(&node.left, point, visitor)?;
    if node.start > point {
        return ControlFlow::Continue(());
    }
    if UpperEnd::from_end(node.end).reaches(point) {
        visitor(&node.value)?;
    }
    visit_node(&node.right, point, visitor)
}

fn visit_all_nodes<V>(link: &Link<V>, visitor: &mut impl FnMut(i64, Option<i64>, &V)) {
    let Some(node) = link.as_deref() else {
        return;
    };
    visit_all_nodes(&node.left, visitor);
    visitor(node.start, node.end, &node.value);
    visit_all_nodes(&node.right, visitor);
}

fn collect_entries<'a, V>(link: &'a Link<V>, output: &mut Vec<(i64, Option<i64>, &'a V)>) {
    if let Some(node) = link {
        collect_entries(&node.left, output);
        output.push((node.start, node.end, &node.value));
        collect_entries(&node.right, output);
    }
}

fn verify_node<V>(link: &Link<V>) -> Result<(u16, usize, Option<UpperEnd>), IntervalError> {
    let Some(node) = link else {
        return Ok((0, 0, None));
    };
    validate_interval(node.start, node.end)?;
    let (left_height, left_len, left_max) = verify_node(&node.left)?;
    let (right_height, right_len, right_max) = verify_node(&node.right)?;
    if (i32::from(left_height) - i32::from(right_height)).abs() > 1 {
        return Err(IntervalError::InvalidTree("interval tree is not balanced"));
    }
    let expected_height = 1 + left_height.max(right_height);
    if node.height != expected_height {
        return Err(IntervalError::InvalidTree(
            "interval height is inconsistent",
        ));
    }
    let expected_len = 1 + left_len + right_len;
    if node.subtree_len != expected_len {
        return Err(IntervalError::InvalidTree(
            "interval subtree length is inconsistent",
        ));
    }
    let expected_max = [Some(UpperEnd::from_end(node.end)), left_max, right_max]
        .into_iter()
        .flatten()
        .max();
    if Some(node.max_end) != expected_max {
        return Err(IntervalError::InvalidTree(
            "interval maximum end is inconsistent",
        ));
    }
    Ok((expected_height, expected_len, expected_max))
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::*;

    fn matches(index: &IntervalIndex<String>, point: i64) -> BTreeSet<String> {
        let mut values = BTreeSet::new();
        assert!(
            index
                .visit_point(point, |value| {
                    values.insert(value.clone());
                    ControlFlow::<()>::Continue(())
                })
                .is_continue()
        );
        values
    }

    #[test]
    fn half_open_overlap_infinity_and_extremes_are_exact() {
        let mut index = IntervalIndex::new();
        index.insert(i64::MIN, Some(-10), "old".into()).unwrap();
        index.insert(-10, Some(10), "middle".into()).unwrap();
        index.insert(0, Some(20), "overlap".into()).unwrap();
        index.insert(10, None, "future".into()).unwrap();
        index.insert(10, Some(i64::MAX), "bounded".into()).unwrap();
        assert_eq!(matches(&index, i64::MIN), BTreeSet::from(["old".into()]));
        assert_eq!(matches(&index, -10), BTreeSet::from(["middle".into()]));
        assert_eq!(
            matches(&index, 10),
            BTreeSet::from(["bounded".into(), "future".into(), "overlap".into()])
        );
        assert_eq!(matches(&index, i64::MAX), BTreeSet::from(["future".into()]));
        index.verify().unwrap();
    }

    #[test]
    fn replacement_removal_and_invalid_insert_preserve_structure() {
        let mut index = IntervalIndex::new();
        for number in 0_i64..128 {
            index
                .insert(number, Some(number + 20), format!("id-{number:03}"))
                .unwrap();
        }
        let before = index.entries().len();
        assert_eq!(
            index.insert(64, None, "id-064".into()).unwrap(),
            Some(Some(84))
        );
        assert_eq!(index.len(), before);
        assert!(index.contains(64, None, &"id-064".into()));
        assert!(index.remove(64, &"id-064".into()));
        assert!(!index.remove(64, &"id-064".into()));
        let entries_before_error: Vec<_> = index
            .entries()
            .into_iter()
            .map(|(start, end, value)| (start, end, value.clone()))
            .collect();
        assert_eq!(
            index.insert(10, Some(10), "invalid".into()),
            Err(IntervalError::InvalidInterval)
        );
        assert_eq!(
            entries_before_error,
            index
                .entries()
                .into_iter()
                .map(|(start, end, value)| (start, end, value.clone()))
                .collect::<Vec<_>>()
        );
        index.verify().unwrap();
    }

    #[test]
    fn visitor_can_stop_without_mutating_the_tree() {
        let mut index = IntervalIndex::new();
        for number in 0..100 {
            index.insert(0, None, format!("id-{number:03}")).unwrap();
        }
        let mut visits = 0;
        let result = index.visit_point(0, |_| {
            visits += 1;
            if visits == 7 {
                ControlFlow::Break("enough")
            } else {
                ControlFlow::Continue(())
            }
        });
        assert_eq!(result, ControlFlow::Break("enough"));
        assert_eq!(visits, 7);
        assert_eq!(index.len(), 100);
        index.verify().unwrap();
    }

    #[test]
    fn randomized_mutations_match_a_brute_force_oracle() {
        let mut index = IntervalIndex::new();
        let mut oracle = BTreeMap::<(i64, String), Option<i64>>::new();
        let mut state = 0x4d59_5df4_d0f3_3173_u64;
        for step in 0..5_000_u64 {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            let start = (state % 401) as i64 - 200;
            let id = format!("id-{:03}", (state >> 16) % 150);
            if state & 3 == 0 {
                assert_eq!(
                    index.remove(start, &id),
                    oracle.remove(&(start, id)).is_some()
                );
            } else {
                let end = if state & 31 == 0 {
                    None
                } else {
                    Some(start + 1 + ((state >> 32) % 80) as i64)
                };
                let expected = oracle.insert((start, id.clone()), end);
                assert_eq!(
                    index.insert(start, end, id).unwrap(),
                    expected.map(Some).unwrap_or(None)
                );
            }
            if step % 31 == 0 {
                index.verify().unwrap();
                for point in [-250, -200, -17, 0, 39, 200, 250] {
                    let expected = oracle
                        .iter()
                        .filter(|((start, _), end)| {
                            *start <= point && end.is_none_or(|value| point < value)
                        })
                        .map(|((_, id), _)| id.clone())
                        .collect();
                    assert_eq!(matches(&index, point), expected);
                }
            }
        }
        index.verify().unwrap();
    }
}
