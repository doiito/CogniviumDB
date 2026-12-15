//! Budgeted immutable AVL map. Root clones do not clone keys, values or nodes.
#![forbid(unsafe_code)]

use std::cmp::Ordering;
use std::sync::Arc;

use cognivium_common::{Result, Retained, SharedMemoryBudget};

type Link<K, V> = Option<Arc<Retained<Node<K, V>>>>;
pub type SharedEntry<K, V> = Arc<Retained<Entry<K, V>>>;

#[derive(Debug)]
pub struct Entry<K, V> {
    pub key: K,
    pub value: V,
}

#[derive(Debug)]
struct Node<K, V> {
    entry: SharedEntry<K, V>,
    left: Link<K, V>,
    right: Link<K, V>,
    height: usize,
    count: usize,
}

#[derive(Debug)]
pub struct PersistentMap<K, V> {
    root: Link<K, V>,
    budget: SharedMemoryBudget,
}

impl<K, V> Clone for PersistentMap<K, V> {
    fn clone(&self) -> Self {
        Self {
            root: self.root.clone(),
            budget: self.budget.clone(),
        }
    }
}

fn height<K, V>(link: &Link<K, V>) -> usize {
    link.as_ref().map_or(0, |n| n.height)
}
fn count<K, V>(link: &Link<K, V>) -> usize {
    link.as_ref().map_or(0, |n| n.count)
}

impl<K: Ord, V> PersistentMap<K, V> {
    pub fn new(budget: SharedMemoryBudget) -> Self {
        Self { root: None, budget }
    }
    pub fn len(&self) -> usize {
        count(&self.root)
    }
    pub fn is_empty(&self) -> bool {
        self.root.is_none()
    }
    pub fn clear(&mut self) {
        self.root = None;
    }
    pub fn budget(&self) -> &SharedMemoryBudget {
        &self.budget
    }

    /// Borrow the lowest entry without a cursor allocation or root clone.
    pub fn first(&self) -> Option<&Entry<K, V>> {
        let mut node = self.root.as_ref()?;
        while let Some(next) = node.left.as_ref() {
            node = next;
        }
        Some(&node.entry)
    }

    /// Borrow the highest entry without constructing a synthetic maximum key.
    pub fn last(&self) -> Option<&Entry<K, V>> {
        let mut node = self.root.as_ref()?;
        while let Some(next) = node.right.as_ref() {
            node = next;
        }
        Some(&node.entry)
    }

    pub fn get(&self, key: &K) -> Option<&V> {
        self.floor(key)
            .filter(|entry| &entry.key == key)
            .map(|entry| &entry.value)
    }

    pub fn floor(&self, key: &K) -> Option<&Entry<K, V>> {
        self.floor_with(|stored| key.cmp(stored))
    }

    fn floor_with(&self, compare: impl Fn(&K) -> Ordering) -> Option<&Entry<K, V>> {
        let mut current = self.root.as_ref();
        let mut candidate = None;
        while let Some(node) = current {
            match compare(&node.entry.key) {
                Ordering::Less => current = node.left.as_ref(),
                Ordering::Equal => return Some(&node.entry),
                Ordering::Greater => {
                    candidate = Some(&**node.entry);
                    current = node.right.as_ref();
                }
            }
        }
        candidate
    }

    /// Reserves the entry before invoking build; an error leaves this root intact.
    pub fn try_insert_with(
        &mut self,
        key: K,
        heap_bytes: usize,
        build: impl FnOnce() -> V,
    ) -> Result<()> {
        let entry = Arc::new(Retained::new(&self.budget, heap_bytes, || Entry {
            key,
            value: build(),
        })?);
        let root = insert(&self.budget, &self.root, entry)?;
        self.root = root;
        Ok(())
    }

    pub fn try_remove(&mut self, key: &K) -> Result<bool> {
        if self.get(key).is_none() {
            return Ok(false);
        }
        let root = remove(&self.budget, &self.root, key)?;
        self.root = root;
        Ok(true)
    }

    pub fn cursor(&self) -> Cursor<K, V> {
        let mut cursor = Cursor {
            stack: Vec::with_capacity(height(&self.root)),
        };
        cursor.descend(self.root.clone());
        cursor
    }

    /// Returns an owned cursor positioned at the first entry whose key is not
    /// less than `start`. Construction visits one root-to-leaf path and pins
    /// only the immutable nodes needed by the cursor.
    pub fn lower_bound_cursor(&self, start: &K) -> Cursor<K, V> {
        let mut stack = Vec::with_capacity(height(&self.root));
        let mut current = self.root.clone();
        while let Some(node) = current {
            if node.entry.key < *start {
                current = node.right.clone();
            } else {
                current = node.left.clone();
                stack.push(node);
            }
        }
        Cursor { stack }
    }
}

impl<A: Ord, B: Ord, V> PersistentMap<(A, B), V> {
    /// Greatest key at or below the borrowed pair in lexicographic order.
    /// The predecessor may have a different first component.
    pub fn floor_pair(&self, first: &A, second: &B) -> Option<&Entry<(A, B), V>> {
        self.floor_with(|(a, b)| (first, second).cmp(&(a, b)))
    }
}

fn node<K, V>(
    budget: &SharedMemoryBudget,
    entry: SharedEntry<K, V>,
    left: Link<K, V>,
    right: Link<K, V>,
) -> Result<Link<K, V>> {
    let height = height(&left).max(height(&right)) + 1;
    let count = count(&left) + count(&right) + 1;
    Ok(Some(Arc::new(Retained::new(budget, 0, || Node {
        entry,
        left,
        right,
        height,
        count,
    })?)))
}

fn balance<K, V>(
    budget: &SharedMemoryBudget,
    entry: SharedEntry<K, V>,
    left: Link<K, V>,
    right: Link<K, V>,
) -> Result<Link<K, V>> {
    if height(&left) > height(&right) + 1 {
        let l = left.as_ref().expect("left-heavy AVL node");
        if height(&l.left) >= height(&l.right) {
            let r = node(budget, entry, l.right.clone(), right)?;
            return node(budget, l.entry.clone(), l.left.clone(), r);
        }
        let middle = l.right.as_ref().expect("left-right AVL rotation");
        let l2 = node(budget, l.entry.clone(), l.left.clone(), middle.left.clone())?;
        let r2 = node(budget, entry, middle.right.clone(), right)?;
        return node(budget, middle.entry.clone(), l2, r2);
    }
    if height(&right) > height(&left) + 1 {
        let r = right.as_ref().expect("right-heavy AVL node");
        if height(&r.right) >= height(&r.left) {
            let l = node(budget, entry, left, r.left.clone())?;
            return node(budget, r.entry.clone(), l, r.right.clone());
        }
        let middle = r.left.as_ref().expect("right-left AVL rotation");
        let l2 = node(budget, entry, left, middle.left.clone())?;
        let r2 = node(
            budget,
            r.entry.clone(),
            middle.right.clone(),
            r.right.clone(),
        )?;
        return node(budget, middle.entry.clone(), l2, r2);
    }
    node(budget, entry, left, right)
}

fn insert<K: Ord, V>(
    budget: &SharedMemoryBudget,
    root: &Link<K, V>,
    entry: SharedEntry<K, V>,
) -> Result<Link<K, V>> {
    let Some(n) = root else {
        return node(budget, entry, None, None);
    };
    match entry.key.cmp(&n.entry.key) {
        Ordering::Equal => node(budget, entry, n.left.clone(), n.right.clone()),
        Ordering::Less => balance(
            budget,
            n.entry.clone(),
            insert(budget, &n.left, entry)?,
            n.right.clone(),
        ),
        Ordering::Greater => balance(
            budget,
            n.entry.clone(),
            n.left.clone(),
            insert(budget, &n.right, entry)?,
        ),
    }
}

fn remove<K: Ord, V>(
    budget: &SharedMemoryBudget,
    root: &Link<K, V>,
    key: &K,
) -> Result<Link<K, V>> {
    let Some(n) = root else {
        return Ok(None);
    };
    match key.cmp(&n.entry.key) {
        Ordering::Less => balance(
            budget,
            n.entry.clone(),
            remove(budget, &n.left, key)?,
            n.right.clone(),
        ),
        Ordering::Greater => balance(
            budget,
            n.entry.clone(),
            n.left.clone(),
            remove(budget, &n.right, key)?,
        ),
        Ordering::Equal => match (&n.left, &n.right) {
            (None, _) => Ok(n.right.clone()),
            (_, None) => Ok(n.left.clone()),
            (Some(_), Some(right)) => {
                let mut successor = right;
                while let Some(left) = &successor.left {
                    successor = left;
                }
                balance(
                    budget,
                    successor.entry.clone(),
                    n.left.clone(),
                    remove(budget, &n.right, &successor.entry.key)?,
                )
            }
        },
    }
}

/// An owned cursor pins only shared tree nodes, never a copied row collection.
#[derive(Debug)]
pub struct Cursor<K, V> {
    stack: Vec<Arc<Retained<Node<K, V>>>>,
}

impl<K, V> Cursor<K, V> {
    fn descend(&mut self, mut link: Link<K, V>) {
        while let Some(node) = link {
            link = node.left.clone();
            self.stack.push(node);
        }
    }
}

impl<K, V> Iterator for Cursor<K, V> {
    type Item = SharedEntry<K, V>;
    fn next(&mut self) -> Option<Self::Item> {
        let node = self.stack.pop()?;
        self.descend(node.right.clone());
        Some(node.entry.clone())
    }
}

#[cfg(test)]
mod tests;
