//! A Claim contributes at most two distinct identities. Each posting is
//! strictly increasing because the query appends ordinals in traversal order.
use super::{Claim, Result, query_budget_exceeded};

mod governed;

pub(super) fn identities(claim: &Claim) -> [Option<&str>; 2] {
    let subject = claim.subject.as_str();
    match claim.object.resource_id() {
        Some(id) if !id.is_empty() && id < subject => [Some(id), Some(subject)],
        Some(id) if !id.is_empty() && id > subject => [Some(subject), Some(id)],
        _ => [Some(subject), None],
    }
}

#[derive(Clone, Copy)]
pub(super) struct Neighbors<'a> {
    current: usize,
    left: &'a [usize],
    right: &'a [usize],
}

impl<'a> Neighbors<'a> {
    pub(super) fn new(current: usize, [left, right]: [Option<&'a [usize]>; 2]) -> Self {
        Self {
            current,
            left: left.unwrap_or_default(),
            right: right.unwrap_or_default(),
        }
    }

    /// Charge every raw posting, including self and shared identities, before
    /// any output. The union only changes the amount of temporary storage.
    pub(super) fn charge(&self, expanded: &mut usize, limit: usize) -> Result<()> {
        *expanded = expanded
            .checked_add(self.left.len())
            .and_then(|n| n.checked_add(self.right.len()))
            .filter(|&n| n <= limit)
            .ok_or_else(query_budget_exceeded)?;
        Ok(())
    }
}

impl Iterator for Neighbors<'_> {
    type Item = usize;

    fn next(&mut self) -> Option<usize> {
        loop {
            let item = match (self.left.first(), self.right.first()) {
                (Some(&x), Some(&y)) => x.min(y),
                (Some(&x), None) | (None, Some(&x)) => x,
                (None, None) => return None,
            };
            if self.left.first() == Some(&item) {
                self.left = &self.left[1..];
            }
            if self.right.first() == Some(&item) {
                self.right = &self.right[1..];
            }
            if item != self.current {
                return Some(item);
            }
        }
    }
}

#[cfg(test)]
mod tests;
