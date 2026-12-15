//! Complete authenticated record stream for private Engine recovery.
//! The caller owns the root lock and discards visitor state on any error.

use super::*;
use cognivium_common::{Deadline, StableError};
use cognivium_wal::{
    EncryptedWalReadOnly, EncryptedWalRetentionPlan, EncryptedWalRetentionPlanMode, RecoveredFrame,
};

/// Owned, lock-independent history source captured with one WAL retention
/// plan. It never observes the live WAL when producing a candidate pack.
pub(in crate::engine) struct EncryptedCheckpointHistory {
    plan: EncryptedWalRetentionPlan,
    predecessor_anchor: Option<WalRetentionAnchor>,
    predecessor_epoch: Option<u64>,
    predecessor_owner: Option<std::sync::Arc<super::owned::PackVersion>>,
}

#[derive(Clone, Copy)]
pub(in crate::engine) struct EncryptedCheckpointHistoryRead<'a> {
    database_dir: &'a Path,
    config: &'a RecoveryPackConfig,
    resources: RecoveryPackResources<'a>,
    read: EncryptedPackReadContext<'a>,
}

impl<'a> EncryptedCheckpointHistoryRead<'a> {
    pub(in crate::engine) const fn new(
        database_dir: &'a Path,
        config: &'a RecoveryPackConfig,
        resources: RecoveryPackResources<'a>,
        read: EncryptedPackReadContext<'a>,
    ) -> Self {
        Self {
            database_dir,
            config,
            resources,
            read,
        }
    }
}

impl EncryptedCheckpointHistory {
    pub(in crate::engine) fn new(
        plan: EncryptedWalRetentionPlan,
        predecessor_anchor: Option<WalRetentionAnchor>,
        predecessor_epoch: Option<u64>,
    ) -> Result<Self> {
        plan.validate_predecessor_snapshot(predecessor_anchor.as_ref(), predecessor_epoch)
            .map_err(crate::wal::map_error)?;
        let predecessor_head = predecessor_anchor
            .as_ref()
            .map_or(0, |anchor| anchor.commit_seq);
        let mode_matches = match plan.mode() {
            EncryptedWalRetentionPlanMode::Advance => predecessor_head < plan.frozen_head(),
            EncryptedWalRetentionPlanMode::Refresh => predecessor_head == plan.frozen_head(),
        };
        if !mode_matches {
            return Err(corrupt_message(
                "encrypted checkpoint predecessor differs from plan mode",
            ));
        }
        Ok(Self {
            plan,
            predecessor_anchor,
            predecessor_epoch,
            predecessor_owner: None,
        })
    }

    pub(in crate::engine) fn with_owner(
        mut self,
        owner: Option<std::sync::Arc<super::owned::PackVersion>>,
    ) -> Result<Self> {
        match (&owner, &self.predecessor_anchor, self.predecessor_epoch) {
            (None, None, None) => {}
            (Some(owner), Some(anchor), Some(epoch)) => owner.require_binding(anchor, epoch)?,
            _ => {
                return Err(corrupt_message(
                    "checkpoint predecessor owner is missing or foreign",
                ));
            }
        }
        self.predecessor_owner = owner;
        Ok(self)
    }

    pub(in crate::engine) const fn head(&self) -> u64 {
        self.plan.frozen_head()
    }

    #[cfg(test)]
    pub(in crate::engine) fn predecessor_owner_for_test(
        &self,
    ) -> Option<std::sync::Arc<super::owned::PackVersion>> {
        self.predecessor_owner.clone()
    }

    pub(in crate::engine) const fn retention_epoch(&self) -> u64 {
        self.plan.retention_epoch()
    }

    pub(in crate::engine) fn plan(&self) -> &EncryptedWalRetentionPlan {
        &self.plan
    }

    /// Reauthenticate the predecessor pack and then the exact plan-owned WAL
    /// prefix. Callback state is provisional until the whole method succeeds.
    pub(in crate::engine) fn visit_authenticated_records(
        &self,
        database_dir: &Path,
        config: &RecoveryPackConfig,
        resources: RecoveryPackResources<'_>,
        read: EncryptedPackReadContext<'_>,
        visitor: impl FnMut(u64, &[u8]) -> Result<()>,
    ) -> Result<u64> {
        let read = EncryptedCheckpointHistoryRead::new(database_dir, config, resources, read);
        self.visit_authenticated_records_until(Deadline::unbounded(), read, &mut || Ok(()), visitor)
    }

    pub(in crate::engine) fn visit_authenticated_records_until(
        &self,
        deadline: Deadline,
        source: EncryptedCheckpointHistoryRead<'_>,
        check: &mut impl FnMut() -> Result<()>,
        mut visitor: impl FnMut(u64, &[u8]) -> Result<()>,
    ) -> Result<u64> {
        check()?;
        self.plan
            .validate_candidate_context(
                source.read.expected.database_id,
                source.read.expected.security_domain,
                source.read.expected.generation,
            )
            .map_err(crate::wal::map_error)?;
        let mut next_seq = 1_u64;
        if let Some(anchor) = &self.predecessor_anchor {
            let epoch = self.predecessor_epoch.ok_or_else(|| {
                corrupt_message("encrypted checkpoint predecessor lacks retention epoch")
            })?;
            let old_expected = EncryptedPackReadExpectation {
                generation: epoch,
                ..source.read.expected
            };
            let legacy_descriptor = if self.predecessor_owner.is_none() {
                Some(descriptor_from_anchor(anchor, source.config, old_expected)?)
            } else {
                None
            };
            let descriptor = self
                .predecessor_owner
                .as_ref()
                .map(|o| o.descriptor())
                .or(legacy_descriptor.as_ref())
                .expect("predecessor descriptor");
            let mut callback_error = None;
            let read = EncryptedPackReadContext {
                expected: old_expected,
                ..source.read
            };
            let mut visit = |seq, payload: &[u8]| {
                let result = check().and_then(|()| {
                    observe(seq, payload, &mut next_seq, &mut visitor)?;
                    check()
                });
                match result {
                    Ok(()) => Ok(()),
                    Err(error) => {
                        callback_error = Some(error);
                        Err(visitor_aborted())
                    }
                }
            };
            let inspection = if let Some(owner) = &self.predecessor_owner {
                owner.require_binding(anchor, epoch)?;
                owner.source().visit_with_resources(
                    descriptor,
                    source.config,
                    source.resources,
                    read,
                    &mut visit,
                )
            } else {
                cognivium_recovery_pack_local::visit_encrypted_with_resources(
                    &directory(source.database_dir),
                    descriptor,
                    source.config,
                    source.resources,
                    read,
                    &mut visit,
                )
            };
            if let Some(error) = callback_error {
                return Err(error);
            }
            let inspection = inspection.map_err(provider_error)?;
            if inspection.descriptor != descriptor.logical
                || next_seq
                    != anchor
                        .commit_seq
                        .checked_add(1)
                        .ok_or_else(sequence_exhausted)?
            {
                return Err(corrupt_message(
                    "encrypted checkpoint pack does not cover its predecessor",
                ));
            }
        } else if self.predecessor_epoch.is_some() {
            return Err(corrupt_message(
                "encrypted checkpoint epoch exists without predecessor anchor",
            ));
        }

        let mut callback_error = None;
        check()?;
        let head = self
            .plan
            .visit_authenticated_records_until(deadline, |frame| {
                let result = check().and_then(|()| {
                    observe(
                        frame.commit_seq,
                        &frame.payload,
                        &mut next_seq,
                        &mut visitor,
                    )?;
                    check()
                });
                match result {
                    Ok(()) => Ok(()),
                    Err(error) => {
                        callback_error = Some(error);
                        Err(visitor_aborted())
                    }
                }
            });
        if let Some(error) = callback_error {
            return Err(error);
        }
        let head = head.map_err(crate::wal::map_error)?;
        check()?;
        if head != self.plan.frozen_head() || head.checked_add(1) != Some(next_seq) {
            return Err(corrupt_message(
                "encrypted checkpoint history does not cover frozen head",
            ));
        }
        Ok(head)
    }
}

fn visitor_aborted() -> StableError {
    StableError::new(
        "ENCRYPTED_HISTORY_VISITOR",
        "encrypted recovery history visitor aborted",
    )
}

fn sequence_exhausted() -> Error {
    corrupt_message("encrypted checkpoint history sequence exhausted")
}

/// Physical history that reauthenticates the selected WAL on every visit.
/// The caller separately owns a stable source or target namespace.
pub(in crate::engine) trait EncryptedWalHistory {
    fn head(&self) -> u64;
    fn retention_anchor(&self) -> Option<&WalRetentionAnchor>;
    fn retention_anchor_epoch(&self) -> Option<u64>;
    fn visit_authenticated_records(
        &self,
        visitor: &mut dyn FnMut(RecoveredFrame) -> cognivium_common::Result<()>,
    ) -> cognivium_common::Result<u64>;
}

impl EncryptedWalHistory for EncryptedWalRuntime {
    fn head(&self) -> u64 {
        EncryptedWalRuntime::head(self)
    }

    fn retention_anchor(&self) -> Option<&WalRetentionAnchor> {
        EncryptedWalRuntime::retention_anchor(self)
    }

    fn retention_anchor_epoch(&self) -> Option<u64> {
        EncryptedWalRuntime::retention_anchor_epoch(self)
    }

    fn visit_authenticated_records(
        &self,
        visitor: &mut dyn FnMut(RecoveredFrame) -> cognivium_common::Result<()>,
    ) -> cognivium_common::Result<u64> {
        EncryptedWalRuntime::visit_authenticated_records(self, visitor)
    }
}

impl EncryptedWalHistory for EncryptedWalReadOnly {
    fn head(&self) -> u64 {
        EncryptedWalReadOnly::head(self)
    }

    fn retention_anchor(&self) -> Option<&WalRetentionAnchor> {
        EncryptedWalReadOnly::retention_anchor(self)
    }

    fn retention_anchor_epoch(&self) -> Option<u64> {
        EncryptedWalReadOnly::retention_anchor_epoch(self)
    }

    fn visit_authenticated_records(
        &self,
        visitor: &mut dyn FnMut(RecoveredFrame) -> cognivium_common::Result<()>,
    ) -> cognivium_common::Result<u64> {
        EncryptedWalReadOnly::visit_authenticated_records(self, visitor)
    }
}

pub(in crate::engine) fn visit_authenticated_history(
    wal: &dyn EncryptedWalHistory,
    database_dir: &Path,
    config: &RecoveryPackConfig,
    resources: RecoveryPackResources<'_>,
    read: EncryptedPackReadContext<'_>,
    visitor: impl FnMut(u64, &[u8]) -> Result<()>,
) -> Result<u64> {
    visit_authenticated_history_using(wal, database_dir, config, resources, read, None, visitor)
}

pub(in crate::engine) fn visit_authenticated_history_using(
    wal: &dyn EncryptedWalHistory,
    database_dir: &Path,
    config: &RecoveryPackConfig,
    resources: RecoveryPackResources<'_>,
    read: EncryptedPackReadContext<'_>,
    pack_history: Option<super::owned::PackHistory<'_>>,
    mut visitor: impl FnMut(u64, &[u8]) -> Result<()>,
) -> Result<u64> {
    let mut next_seq = 1_u64;
    if let Some(anchor) = wal.retention_anchor() {
        let epoch = wal.retention_anchor_epoch().ok_or_else(|| {
            corrupt_message("authenticated WAL retention anchor lacks retention epoch")
        })?;
        if read.expected.generation != epoch {
            return Err(corrupt_message(
                "encrypted recovery pack read epoch differs from WAL anchor",
            ));
        }
        let mut callback_error = None;
        let mut visit =
            |seq, payload: &[u8]| match observe(seq, payload, &mut next_seq, &mut visitor) {
                Ok(()) => Ok(()),
                Err(error) => {
                    callback_error = Some(error);
                    Err(StableError::new(
                        "ENCRYPTED_HISTORY_VISITOR",
                        "encrypted recovery history visitor aborted",
                    ))
                }
            };
        let inspection = if let Some(history) = pack_history {
            history.visit(anchor, database_dir, config, resources, read, &mut visit)
        } else {
            let descriptor = descriptor_from_anchor(anchor, config, read.expected)?;
            cognivium_recovery_pack_local::visit_encrypted_with_resources(
                &directory(database_dir),
                &descriptor,
                config,
                resources,
                read,
                &mut visit,
            )
            .map_err(provider_error)
        };
        if let Some(error) = callback_error {
            return Err(error);
        }
        let inspection = inspection?;
        if inspection.descriptor.first_commit_seq != anchor.first_commit_seq
            || inspection.descriptor.last_commit_seq != anchor.last_commit_seq
            || inspection.descriptor.record_count != anchor.record_count
            || next_seq
                != anchor.commit_seq.checked_add(1).ok_or_else(|| {
                    corrupt_message("encrypted recovery history sequence exhausted")
                })?
        {
            return Err(corrupt_message(
                "encrypted recovery pack does not cover its authenticated anchor",
            ));
        }
    }
    let mut callback_error = None;
    let head = wal.visit_authenticated_records(&mut |frame| match observe(
        frame.commit_seq,
        &frame.payload,
        &mut next_seq,
        &mut visitor,
    ) {
        Ok(()) => Ok(()),
        Err(error) => {
            callback_error = Some(error);
            Err(StableError::new(
                "ENCRYPTED_HISTORY_VISITOR",
                "encrypted recovery history visitor aborted",
            ))
        }
    });
    if let Some(error) = callback_error {
        return Err(error);
    }
    let head = head.map_err(crate::wal::map_error)?;
    if head != wal.head() || head.checked_add(1) != Some(next_seq) {
        return Err(corrupt_message(
            "encrypted recovery history does not cover authenticated WAL head",
        ));
    }
    Ok(head)
}

pub(in crate::engine) fn observe(
    seq: u64,
    payload: &[u8],
    next_seq: &mut u64,
    visitor: &mut impl FnMut(u64, &[u8]) -> Result<()>,
) -> Result<()> {
    if seq != *next_seq {
        return Err(corrupt_message(
            "encrypted recovery history contains a sequence gap",
        ));
    }
    visitor(seq, payload)?;
    *next_seq = next_seq
        .checked_add(1)
        .ok_or_else(|| corrupt_message("encrypted recovery history sequence exhausted"))?;
    Ok(())
}
