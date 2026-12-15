use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::ffi::{OsStr, OsString};

use crate::protected_directory::DirectoryIdentity;

#[derive(Debug)]
pub(super) struct Candidate {
    pub(super) age: u64,
    pub(super) name: OsString,
    pub(super) identity: DirectoryIdentity,
}

impl PartialEq for Candidate {
    fn eq(&self, other: &Self) -> bool {
        self.age == other.age && self.name == other.name
    }
}
impl Eq for Candidate {}
impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> Ordering {
        self.age
            .cmp(&other.age)
            .then_with(|| self.name.cmp(&other.name))
    }
}

pub(super) fn consider(
    heap: &mut BinaryHeap<Candidate>,
    limit: usize,
    age: u64,
    name: &OsStr,
    identity: DirectoryIdentity,
) {
    if heap.len() == limit
        && heap.peek().is_some_and(|worst| {
            age.cmp(&worst.age).then_with(|| name.cmp(&worst.name)) != Ordering::Less
        })
    {
        return;
    }
    let candidate = Candidate {
        age,
        name: name.to_owned(),
        identity,
    };
    if heap.len() < limit {
        heap.push(candidate);
    } else {
        *heap.peek_mut().expect("full nonempty heap") = candidate;
    }
}
