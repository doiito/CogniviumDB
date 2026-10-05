//! Derived membership for watermark advancement; historical records remain authoritative.
use std::collections::{BTreeMap, BTreeSet};

use cognivium_common::{Deadline, Result, StableError};
use cognivium_index_api::ConsistencyCapability;
use cognivium_types::{CommitSeq, Generation, IndexId};

use super::{GenerationRecord, LifecycleState};

pub(super) type GenerationKey = (IndexId, Generation);

#[derive(Debug, Clone, Copy)]
pub(super) enum Selection {
    All,
    Replayable,
    Single(ConsistencyCapability),
}

impl Selection {
    fn includes(self, consistency: ConsistencyCapability) -> bool {
        match self {
            Self::All => true,
            Self::Replayable => matches!(
                consistency,
                ConsistencyCapability::Synchronous | ConsistencyCapability::DeltaAware
            ),
            Self::Single(expected) => consistency == expected,
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct LiveGenerations {
    synchronous: BTreeSet<GenerationKey>,
    delta_aware: BTreeSet<GenerationKey>,
    eventual: BTreeSet<GenerationKey>,
}

impl LiveGenerations {
    fn members(
        &self,
        selection: Selection,
    ) -> impl Iterator<Item = (ConsistencyCapability, &GenerationKey)> {
        [
            (ConsistencyCapability::Synchronous, &self.synchronous),
            (ConsistencyCapability::DeltaAware, &self.delta_aware),
            (ConsistencyCapability::EventuallyConsistent, &self.eventual),
        ]
        .into_iter()
        .filter(move |(consistency, _)| selection.includes(*consistency))
        .flat_map(|(consistency, keys)| keys.iter().map(move |key| (consistency, key)))
    }

    fn bucket_mut(&mut self, consistency: ConsistencyCapability) -> &mut BTreeSet<GenerationKey> {
        match consistency {
            ConsistencyCapability::Synchronous => &mut self.synchronous,
            ConsistencyCapability::DeltaAware => &mut self.delta_aware,
            ConsistencyCapability::EventuallyConsistent => &mut self.eventual,
        }
    }

    pub(super) fn insert(
        &mut self,
        key: GenerationKey,
        consistency: ConsistencyCapability,
    ) -> Result<()> {
        self.require_membership(&key, None)?;
        self.bucket_mut(consistency).insert(key);
        Ok(())
    }

    pub(super) fn require_membership(
        &self,
        key: &GenerationKey,
        expected: Option<ConsistencyCapability>,
    ) -> Result<()> {
        let actual = [
            (
                ConsistencyCapability::Synchronous,
                self.synchronous.contains(key),
            ),
            (
                ConsistencyCapability::DeltaAware,
                self.delta_aware.contains(key),
            ),
            (
                ConsistencyCapability::EventuallyConsistent,
                self.eventual.contains(key),
            ),
        ];
        if actual
            .into_iter()
            .any(|(consistency, present)| present != (expected == Some(consistency)))
        {
            return Err(corrupt(
                "generation membership differs from its lifecycle or consistency",
            ));
        }
        Ok(())
    }

    /// Caller has prevalidated membership under the same exclusive catalog lock.
    pub(super) fn remove(&mut self, key: &GenerationKey, consistency: ConsistencyCapability) {
        let removed = self.bucket_mut(consistency).remove(key);
        debug_assert!(removed);
    }

    pub(super) fn advance(
        &self,
        entries: &mut BTreeMap<GenerationKey, GenerationRecord>,
        delta_seq: CommitSeq,
        selection: Selection,
    ) -> Result<()> {
        // Preflight every selected member before mutating any bucket's authority records.
        for (consistency, key) in self.members(selection) {
            let record = entries
                .get(key)
                .ok_or_else(|| corrupt("live generation has no authority record"))?;
            if !eligible(record.state)
                || record.descriptor.capabilities.consistency != consistency
                || record.descriptor.id != key.0
                || record.descriptor.generation != key.1
            {
                return Err(corrupt("live generation contradicts its authority record"));
            }
            if delta_seq < record.watermark.delta_seq {
                return Err(StableError::new(
                    "WATERMARK_REGRESSION",
                    "catalog watermark moved backwards",
                ));
            }
        }
        for (_, key) in self.members(selection) {
            // The entries cannot change between preflight and this pass: the caller holds one
            // write guard and this method has exclusive access to the authority map.
            entries
                .get_mut(key)
                .expect("prevalidated live generation")
                .watermark
                .delta_seq = delta_seq;
        }
        Ok(())
    }

    /// Explicit full audit, never called by the per-commit advancement path.
    pub(super) fn verify(
        &self,
        entries: &BTreeMap<GenerationKey, GenerationRecord>,
        deadline: Option<Deadline>,
    ) -> Result<()> {
        check_deadline(deadline)?;
        for (key, record) in entries {
            check_deadline(deadline)?;
            if record.descriptor.id != key.0 || record.descriptor.generation != key.1 {
                return Err(corrupt(
                    "authority key differs from the generation descriptor",
                ));
            }
            self.require_membership(
                key,
                eligible(record.state).then_some(record.descriptor.capabilities.consistency),
            )?;
        }
        for (_, key) in self.members(Selection::All) {
            check_deadline(deadline)?;
            if !entries.contains_key(key) {
                return Err(corrupt("live generation has no authority record"));
            }
        }
        check_deadline(deadline)
    }

    #[cfg(test)]
    pub(super) fn snapshot(&self) -> Vec<(ConsistencyCapability, GenerationKey)> {
        self.members(Selection::All)
            .map(|(consistency, key)| (consistency, key.clone()))
            .collect()
    }
}

pub(super) const fn eligible(state: LifecycleState) -> bool {
    matches!(
        state,
        LifecycleState::Ready | LifecycleState::Active | LifecycleState::Retired
    )
}

fn corrupt(message: &str) -> StableError {
    StableError::new("CATALOG_FRONTIER_CORRUPT", message)
}

pub(super) fn check_deadline(deadline: Option<Deadline>) -> Result<()> {
    deadline.map(Deadline::check).transpose().map(|_| ())
}
