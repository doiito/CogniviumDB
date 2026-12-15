//! Complete physical-history reconciliation shared by plaintext and encrypted owners.
use std::cmp::Ordering;

use cognivium_common::{Deadline, Result, StableError};
use cognivium_storage_api::{HistoryMutation, MutationBatch};
use cognivium_storage_columnar::PhysicalRow;
use cognivium_storage_delta::PhysicalMergeCursor;
use cognivium_types::CommitSeq;

use crate::{LocalStorage, corrupt};

#[derive(Clone, Copy)]
pub(crate) struct Reconciliation<'a> {
    key_prefix: &'a str,
    type_url: &'a str,
}

impl<'a> Reconciliation<'a> {
    pub(crate) fn new(key_prefix: &'a str, type_url: &'a str) -> Result<Self> {
        if key_prefix.is_empty() || type_url.is_empty() {
            return Err(StableError::new(
                "INVALID_HISTORY_SCOPE",
                "history reconciliation requires a nonempty key prefix and type",
            ));
        }
        Ok(Self {
            key_prefix,
            type_url,
        })
    }

    fn matches_key(self, id: &str) -> bool {
        id.starts_with(self.key_prefix)
    }

    fn matches_type(self, type_url: &str) -> bool {
        type_url == self.type_url
    }
}

pub(crate) fn merge_history<'a>(
    storage: &'a LocalStorage,
    mut existing: PhysicalMergeCursor,
    mut history: impl Iterator<Item = Result<HistoryMutation>> + 'a,
    expected_head: CommitSeq,
    deadline: Option<Deadline>,
    reconciliation: Option<Reconciliation<'a>>,
) -> Result<impl Iterator<Item = Result<PhysicalRow>> + 'a> {
    let mut previous = None;
    let mut next_history = move || -> Result<Option<PhysicalRow>> {
        let Some(item) = history.next() else {
            return Ok(None);
        };
        let item = item?;
        let key = (item.mutation.resource_id.clone(), item.commit_seq);
        if item.commit_seq.0 == 0
            || item.commit_seq > expected_head
            || previous.as_ref().is_some_and(|previous| previous >= &key)
        {
            return Err(StableError::new(
                "INVALID_HISTORY_ORDER",
                "history must be strictly key/commit sorted within 1..=head",
            ));
        }
        if let Some(scope) = reconciliation
            && scope.matches_key(item.mutation.resource_id.as_str())
                != scope.matches_type(&item.mutation.type_url)
        {
            return Err(corrupt(
                "reconstructed history has an invalid projection binding",
            ));
        }
        let batch = MutationBatch {
            mutations: vec![item.mutation],
        };
        storage.validate_batch(&batch)?;
        let mutation = batch.mutations.into_iter().next().expect("one mutation");
        previous = Some(key);
        Ok(Some(PhysicalRow {
            resource_id: mutation.resource_id,
            commit_seq: item.commit_seq,
            type_url: mutation.type_url,
            schema_version: mutation.schema_version,
            operation: crate::to_row_operation(mutation.operation),
            payload: mutation.payload,
        }))
    };
    let mut old = existing.next_row()?;
    let mut added = next_history()?;
    let merged = std::iter::from_fn(move || {
        if let Some(deadline) = deadline
            && let Err(error) = deadline.check()
        {
            return Some(Err(error));
        }
        let order = match (&old, &added) {
            (Some(old), Some(added)) => {
                (&old.resource_id, old.commit_seq).cmp(&(&added.resource_id, added.commit_seq))
            }
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => return None,
        };
        Some((|| {
            let result = match order {
                Ordering::Less => {
                    let result = old.take().expect("old row exists");
                    if let Some(scope) = reconciliation
                        && (scope.matches_key(result.resource_id.as_str())
                            || scope.matches_type(&result.type_url))
                    {
                        return Err(corrupt(
                            "existing projection history has no reconstructed version",
                        ));
                    }
                    old = existing.next_row()?;
                    result
                }
                Ordering::Greater => {
                    let result = added.take().expect("added row exists");
                    added = next_history()?;
                    result
                }
                Ordering::Equal => {
                    if old != added {
                        return Err(corrupt(
                            "history augmentation conflicts with an existing version",
                        ));
                    }
                    let result = old.take().expect("equal rows exist");
                    old = existing.next_row()?;
                    added = next_history()?;
                    result
                }
            };
            Ok(result)
        })())
    });
    Ok(merged)
}
