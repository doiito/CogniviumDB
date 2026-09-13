use cognivium_types::CommitSeq;

use crate::format::{RetentionKey, RetentionRecord};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetentionDeltaMutation {
    Put(RetentionRecord),
    Delete(RetentionKey),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionDeltaBatch {
    pub expected_previous: CommitSeq,
    pub commit_seq: CommitSeq,
    pub mutations: Vec<RetentionDeltaMutation>,
}

impl RetentionDeltaBatch {
    pub fn empty(expected_previous: CommitSeq, commit_seq: CommitSeq) -> Self {
        Self {
            expected_previous,
            commit_seq,
            mutations: Vec::new(),
        }
    }
}
