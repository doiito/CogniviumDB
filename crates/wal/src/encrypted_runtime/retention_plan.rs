//! Opaque fixed-prefix retention planning for the encrypted WAL owner.

use std::{fmt, path::PathBuf, sync::Arc};

use cognivium_common::{Deadline, Result, StableError};
use cognivium_resource_governor::IoContext;

use super::{EncryptedWalResources, EncryptedWalRuntime, OwnedEncryptedRoot};
use crate::{
    EncryptedReclaimReport, RecoveredFrame, WalRetentionAnchor,
    deadline_io::WalIo,
    encrypted_manifest::{EncryptedManifest, SealedSegment, SegmentIdentity},
    encrypted_manifest_files::{
        EncryptedManifestFiles, PreparedManifestPublication, same_sequence_refresh,
    },
    encrypted_segment_files::{
        EncryptedSegmentFiles, PlannedRetentionTransition, PreparedCurrentSegment,
    },
    faults::Hooks,
    model::{corrupt, limit},
    namespace::{self, WalNamespaceCounters},
};

mod fingerprint;
use fingerprint::{
    history as history_fingerprint, identity as identity_fingerprint,
    predecessor as predecessor_fingerprint, prefix as prefix_fingerprint,
};
pub(super) use fingerprint::{
    history as shared_history_fingerprint, manifest_model as manifest_model_fingerprint,
};

/// Whether a frozen WAL head advances logical history coverage or refreshes
/// the physical recovery pack already covering the same commit sequence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EncryptedWalRetentionPlanMode {
    Advance,
    Refresh,
}

/// Opaque owner-bound authorization to build a recovery pack for one sealed
/// WAL prefix. It is intentionally not `Clone`; Debug exposes no root,
/// segment, path, object, key, or digest identity.
pub struct EncryptedWalRetentionPlan {
    owner_nonce: [u8; 16],
    database_id: [u8; 16],
    security_domain: [u8; 16],
    frozen_head: u64,
    retention_epoch: u64,
    mode: EncryptedWalRetentionPlanMode,
    predecessor_epoch: Option<u64>,
    predecessor_fingerprint: [u8; 32],
    history_fingerprint: [u8; 32],
    prefix_fingerprint: [u8; 32],
    prefix_len: usize,
    boundary_identity_fingerprint: [u8; 32],
    source: FrozenPrefixSource,
}

/// One exact parent-bound retention-publication attempt captured without I/O.
/// It is intentionally not `Clone`; callers retain the independent plan and
/// candidate proof while this attempt is prepared or discarded.
pub struct EncryptedWalRetentionPublicationRequest {
    frozen_head: u64,
    retention_epoch: u64,
    mode: EncryptedWalRetentionPlanMode,
    candidate_fingerprint: [u8; 32],
    parent_generation: u64,
    parent_manifest_head: u64,
    runtime_head: u64,
    manifest_fingerprint: [u8; 32],
    current_fingerprint: [u8; 32],
    retired: Vec<RetiredSegment>,
    source: RetentionPublicationSource,
}

impl fmt::Debug for EncryptedWalRetentionPublicationRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedWalRetentionPublicationRequest")
            .field("frozen_head", &self.frozen_head)
            .field("mode", &self.mode)
            .field("stage", &"captured")
            .finish_non_exhaustive()
    }
}

/// Four single-use active-key sealers bound to one retention parent attempt.
/// Publishing or discarding this value never consumes the caller's plan or
/// candidate proof capability.
pub struct PreparedEncryptedWalRetentionPublication {
    request: EncryptedWalRetentionPublicationRequest,
    current: PreparedCurrentSegment,
    manifest: PreparedManifestPublication,
}

/// Exact physical WAL retirement authority minted only after its retention
/// anchor is durably published. It owns every trusted input needed for a
/// lock-independent, retryable cleanup and cannot be cloned or constructed by
/// a caller. Debug output intentionally exposes only low-cardinality state.
pub struct EncryptedWalRetirement {
    publication_generation: u64,
    publication_head: u64,
    retention_epoch: u64,
    frozen_head: u64,
    anchor_fingerprint: [u8; 32],
    successor_id: u64,
    retired: Vec<RetiredSegment>,
    source: RetentionPublicationSource,
    history_pins: Option<Arc<super::history_lease::HistoryPins>>,
}

impl fmt::Debug for EncryptedWalRetirement {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedWalRetirement")
            .field("objects", &self.retired.len())
            .field("stage", &"published")
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for PreparedEncryptedWalRetentionPublication {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PreparedEncryptedWalRetentionPublication")
            .field("frozen_head", &self.request.frozen_head)
            .field("mode", &self.request.mode)
            .field("stage", &"prepared")
            .finish_non_exhaustive()
    }
}

struct RetentionPublicationSource {
    database_dir: PathBuf,
    resources: EncryptedWalResources,
    hooks: Hooks,
}

#[derive(Debug, Eq, PartialEq)]
enum RetiredSegment {
    Sealed(SealedSegment),
    EmptyCurrent(SegmentIdentity),
}

impl RetiredSegment {
    const fn id(&self) -> u64 {
        match self {
            Self::Sealed(segment) => segment.identity.id,
            Self::EmptyCurrent(identity) => identity.id,
        }
    }
}

impl fmt::Debug for EncryptedWalRetentionPlan {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedWalRetentionPlan")
            .field("frozen_head", &self.frozen_head)
            .field("retention_epoch", &self.retention_epoch)
            .field("mode", &self.mode)
            .finish_non_exhaustive()
    }
}

impl EncryptedWalRetentionPlan {
    pub const fn frozen_head(&self) -> u64 {
        self.frozen_head
    }

    pub const fn retention_epoch(&self) -> u64 {
        self.retention_epoch
    }

    pub const fn mode(&self) -> EncryptedWalRetentionPlanMode {
        self.mode
    }

    /// Verify that an Engine-owned predecessor snapshot was captured with
    /// this plan. No path, key, object, or digest identity is exposed.
    pub fn validate_predecessor_snapshot(
        &self,
        anchor: Option<&WalRetentionAnchor>,
        epoch: Option<u64>,
    ) -> Result<()> {
        if predecessor_fingerprint(anchor, epoch)? != self.predecessor_fingerprint {
            return Err(retention_plan_stale());
        }
        Ok(())
    }

    /// Verify the non-secret candidate identity supplied by an Engine
    /// adapter before it opens predecessor history or publishes a pack.
    pub fn validate_candidate_context(
        &self,
        database_id: [u8; 16],
        security_domain: [u8; 16],
        retention_epoch: u64,
    ) -> Result<()> {
        if database_id != self.database_id
            || security_domain != self.security_domain
            || retention_epoch != self.retention_epoch
        {
            return Err(retention_plan_stale());
        }
        Ok(())
    }

    /// Reauthenticate and stream only the sealed WAL records after the prior
    /// anchor through this plan's frozen head. Live current and later sealed
    /// suffix objects are never opened. Callback state is provisional until
    /// the complete method succeeds.
    pub fn visit_authenticated_records(
        &self,
        visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<u64> {
        self.source
            .visit_authenticated_records(self.frozen_head, None, visitor)
    }

    /// Deadline-aware sibling of [`Self::visit_authenticated_records`]. The
    /// callback is invoked only for records authenticated before the same
    /// absolute endpoint expires.
    pub fn visit_authenticated_records_until(
        &self,
        deadline: Deadline,
        visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<u64> {
        self.source
            .visit_authenticated_records(self.frozen_head, Some(deadline), visitor)
    }
}

impl EncryptedWalRetentionPublicationRequest {
    /// Consume the parent-bound request without retaining any borrow of the
    /// live runtime. Namespace admission and all four KMS generate calls occur
    /// here; no publication file is created.
    pub fn prepare(self) -> Result<PreparedEncryptedWalRetentionPublication> {
        self.prepare_with_deadline(None)
    }

    /// Deadline-aware sibling of [`Self::prepare`].
    pub fn prepare_until(
        self,
        deadline: Deadline,
    ) -> Result<PreparedEncryptedWalRetentionPublication> {
        self.prepare_with_deadline(Some(deadline))
    }

    fn prepare_with_deadline(
        self,
        deadline: Option<Deadline>,
    ) -> Result<PreparedEncryptedWalRetentionPublication> {
        let (current, manifest) = {
            let source = &self.source;
            let io = WalIo::with_optional_deadline(
                &source.resources.governor,
                IoContext::commit_recovery(),
                deadline,
            );
            io.check()?;
            let history = source.resources.root.historical_refs()?;
            let root = source.resources.root.borrowed(&history);
            match deadline {
                Some(deadline) => root.validate_disk_until(
                    &source.database_dir,
                    &source.resources.governor,
                    deadline,
                )?,
                None => root.validate_disk(&source.database_dir, &source.resources.governor)?,
            }
            let directory = source.database_dir.join("wal");
            let (manifests, on_disk) = EncryptedManifestFiles::reopen_with_deadline(
                &directory,
                &source.resources.config,
                &source.resources.governor,
                &source.resources.memory,
                source.resources.provider.as_ref(),
                root,
                deadline,
            )?;
            if on_disk.generation != self.parent_generation
                || on_disk.durable_head != self.parent_manifest_head
                || manifest_model_fingerprint(&on_disk)? != self.manifest_fingerprint
            {
                return Err(retention_plan_stale());
            }
            let segments = EncryptedSegmentFiles::new_with_deadline(
                &directory,
                &source.resources.config,
                &source.resources.governor,
                &source.resources.memory,
                source.resources.provider.as_ref(),
                root,
                deadline,
            )?;
            let next_generation = self
                .parent_generation
                .checked_add(1)
                .ok_or_else(|| limit("encrypted WAL manifest generation exhausted"))?;
            let first_commit_seq = self
                .runtime_head
                .checked_add(1)
                .ok_or_else(|| limit("encrypted WAL commit sequence exhausted"))?;
            let current = segments.prepare_next_current(next_generation, first_commit_seq)?;
            let manifest = manifests.prepare_next_publication(&on_disk, current.object_id())?;
            io.check()?;
            (current, manifest)
        };
        Ok(PreparedEncryptedWalRetentionPublication {
            request: self,
            current,
            manifest,
        })
    }
}

impl EncryptedWalRetirement {
    /// Reauthenticate the latest published owner state and reclaim only the
    /// exact pairs removed by the publication that minted this capability.
    /// Missing files are idempotent success after an earlier partial attempt;
    /// every remaining file is authenticated before namespace mutation.
    pub fn reclaim(&self) -> Result<EncryptedReclaimReport> {
        self.reclaim_with_deadline(None)
    }

    /// Deadline-aware sibling of [`Self::reclaim`]. The capability remains
    /// reusable after an expiry, including after a partial deletion pass.
    pub fn reclaim_until(&self, deadline: Deadline) -> Result<EncryptedReclaimReport> {
        self.reclaim_with_deadline(Some(deadline))
    }

    fn reclaim_with_deadline(&self, deadline: Option<Deadline>) -> Result<EncryptedReclaimReport> {
        if let Some(pins) = &self.history_pins {
            pins.check()?;
        }
        let source = &self.source;
        let io = WalIo::with_optional_deadline(
            &source.resources.governor,
            IoContext::maintenance(),
            deadline,
        );
        io.check()?;
        let history = source.resources.root.historical_refs()?;
        let root = source.resources.root.borrowed(&history);
        match deadline {
            Some(deadline) => root.validate_disk_until(
                &source.database_dir,
                &source.resources.governor,
                deadline,
            )?,
            None => root.validate_disk(&source.database_dir, &source.resources.governor)?,
        }
        let directory = source.database_dir.join("wal");
        let (_, latest) = EncryptedManifestFiles::reopen_with_deadline(
            &directory,
            &source.resources.config,
            &source.resources.governor,
            &source.resources.memory,
            source.resources.provider.as_ref(),
            root,
            deadline,
        )?;
        self.validate_latest(&latest)?;
        let latest_fingerprint = manifest_model_fingerprint(&latest)?;
        let segments = EncryptedSegmentFiles::new_with_deadline(
            &directory,
            &source.resources.config,
            &source.resources.governor,
            &source.resources.memory,
            source.resources.provider.as_ref(),
            root,
            deadline,
        )?;
        segments.visit_recovered_writable(&latest, &mut |_| Ok(()))?;
        for retired in &self.retired {
            match retired {
                RetiredSegment::Sealed(segment) => {
                    segments.verify_retired_sealed(segment)?;
                }
                RetiredSegment::EmptyCurrent(identity) => {
                    segments.verify_retired_empty(identity)?;
                }
            }
        }

        // A concurrent append does not alter the manifest. A concurrent
        // rotation is safe by monotonic identity, but is reported as a stale
        // validation attempt so no deletion follows a mixed live scan.
        let (_, rechecked) = EncryptedManifestFiles::reopen_with_deadline(
            &directory,
            &source.resources.config,
            &source.resources.governor,
            &source.resources.memory,
            source.resources.provider.as_ref(),
            root,
            deadline,
        )?;
        self.validate_latest(&rechecked)?;
        if manifest_model_fingerprint(&rechecked)? != latest_fingerprint {
            return Err(retirement_stale());
        }

        let counters = WalNamespaceCounters::default();
        namespace::encrypted_reclaim_exact_io(
            &directory,
            self.retired.len(),
            self.retired.last().map(RetiredSegment::id),
            |id| {
                self.retired
                    .binary_search_by_key(&id, RetiredSegment::id)
                    .is_ok()
            },
            |id| {
                self.history_pins
                    .as_ref()
                    .is_some_and(|pins| pins.contains(id))
            },
            self.successor_id,
            &source.resources.config,
            io,
            &counters,
            &source.hooks,
        )
    }

    fn validate_latest(&self, manifest: &EncryptedManifest) -> Result<()> {
        let anchor = manifest
            .retention_anchor
            .as_ref()
            .ok_or_else(retirement_stale)?;
        let epoch = manifest.retention_generation.ok_or_else(retirement_stale)?;
        if manifest.generation < self.publication_generation
            || manifest.durable_head < self.publication_head
            || epoch < self.retention_epoch
            || anchor.commit_seq < self.frozen_head
            || manifest.current.id < self.successor_id
            || (epoch == self.retention_epoch
                && predecessor_fingerprint(Some(anchor), Some(epoch))? != self.anchor_fingerprint)
            || self.retired.iter().any(|retired| {
                let id = retired.id();
                id == manifest.current.id
                    || manifest
                        .sealed
                        .binary_search_by_key(&id, |segment| segment.identity.id)
                        .is_ok()
            })
        {
            return Err(retirement_stale());
        }
        Ok(())
    }
}

impl EncryptedWalRuntime {
    /// Capture an already sealed immutable prefix without performing KMS or
    /// filesystem I/O. A non-empty current segment must first be frozen by the
    /// prepared-key rotation protocol; this method fails without reserving an
    /// epoch when that boundary is absent.
    pub fn prepare_retention_plan_at_sealed_head(
        &mut self,
        mode: EncryptedWalRetentionPlanMode,
    ) -> Result<EncryptedWalRetentionPlan> {
        self.require_active()?;
        if self.head == 0 {
            return Err(StableError::new(
                "WAL_RETENTION_EMPTY",
                "encrypted WAL has no history to retain",
            ));
        }
        if self.manifest.durable_head != self.head
            || self.manifest.current.first_commit_seq != self.head.checked_add(1).unwrap_or(0)
        {
            return Err(StableError::new(
                "WAL_RETENTION_ROTATION_REQUIRED",
                "encrypted WAL current segment must be frozen before retention planning",
            ));
        }
        require_settled_retention(&self.manifest)?;
        let predecessor_seq = self
            .manifest
            .retention_anchor
            .as_ref()
            .map_or(0, |anchor| anchor.commit_seq);
        let valid_mode = match mode {
            EncryptedWalRetentionPlanMode::Advance => {
                predecessor_seq < self.head
                    && self
                        .manifest
                        .sealed
                        .last()
                        .is_some_and(|sealed| sealed.last_commit_seq == self.head)
            }
            EncryptedWalRetentionPlanMode::Refresh => {
                predecessor_seq == self.head && self.manifest.sealed.is_empty()
            }
        };
        if !valid_mode {
            return Err(StableError::new(
                "WAL_RETENTION_PLAN_MODE_INVALID",
                "encrypted WAL retention plan mode differs from the sealed history",
            ));
        }
        let history_fingerprint = history_fingerprint(&self.manifest)?;
        let predecessor_fingerprint = predecessor_fingerprint(
            self.manifest.retention_anchor.as_ref(),
            self.manifest.retention_generation,
        )?;
        let prefix_fingerprint = prefix_fingerprint(&self.manifest.sealed)?;
        let boundary_identity_fingerprint = identity_fingerprint(&self.manifest.current)?;
        let source = FrozenPrefixSource::capture(self)?;
        let retention_epoch = self.next_retention_epoch()?;
        self.reserved_retention_epoch = retention_epoch;
        Ok(EncryptedWalRetentionPlan {
            owner_nonce: self.owner_nonce,
            database_id: self.resources.root.database_id,
            security_domain: self.resources.root.security_domain,
            frozen_head: self.head,
            retention_epoch,
            mode,
            predecessor_epoch: self.manifest.retention_generation,
            predecessor_fingerprint,
            history_fingerprint,
            prefix_fingerprint,
            prefix_len: self.manifest.sealed.len(),
            boundary_identity_fingerprint,
            source,
        })
    }

    /// Revalidate a plan after lock-free pack construction. Foreground appends
    /// and rotations may extend the suffix, but they may not replace the
    /// frozen prefix, its predecessor anchor, or its first suffix identity.
    pub fn validate_retention_plan(&self, plan: &EncryptedWalRetentionPlan) -> Result<()> {
        self.require_active()?;
        let root = &self.resources.root;
        let prefix_matches = self.manifest.sealed.len() >= plan.prefix_len
            && prefix_fingerprint(&self.manifest.sealed[..plan.prefix_len])?
                == plan.prefix_fingerprint;
        let boundary = self
            .manifest
            .sealed
            .get(plan.prefix_len)
            .map_or(&self.manifest.current, |sealed| &sealed.identity);
        let mode_matches = match plan.mode {
            EncryptedWalRetentionPlanMode::Advance => {
                self.manifest
                    .retention_anchor
                    .as_ref()
                    .map_or(0, |anchor| anchor.commit_seq)
                    < plan.frozen_head
            }
            EncryptedWalRetentionPlanMode::Refresh => self
                .manifest
                .retention_anchor
                .as_ref()
                .is_some_and(|anchor| anchor.commit_seq == plan.frozen_head),
        };
        if plan.owner_nonce != self.owner_nonce
            || plan.database_id != root.database_id
            || plan.security_domain != root.security_domain
            || plan.retention_epoch != self.reserved_retention_epoch
            || plan.predecessor_epoch != self.manifest.retention_generation
            || self.head < plan.frozen_head
            || !mode_matches
            || !prefix_matches
            || history_fingerprint(&self.manifest)? != plan.history_fingerprint
            || identity_fingerprint(boundary)? != plan.boundary_identity_fingerprint
        {
            return Err(retention_plan_stale());
        }
        Ok(())
    }

    /// Phase C1: bind one prepared attempt to a borrowed, independently
    /// verified plan and candidate. This performs no filesystem, namespace,
    /// random, or KMS operation; failed attempts do not consume the proof.
    pub fn capture_retention_publication(
        &self,
        plan: &EncryptedWalRetentionPlan,
        anchor: &WalRetentionAnchor,
    ) -> Result<EncryptedWalRetentionPublicationRequest> {
        self.validate_retention_publication_inputs(plan, anchor)?;
        let current_fingerprint = self
            .current
            .as_ref()
            .expect("checked active")
            .publication_fingerprint();
        let retired = capture_retired_segments(&self.manifest, plan.prefix_len, self.head)?;
        Ok(EncryptedWalRetentionPublicationRequest {
            frozen_head: plan.frozen_head,
            retention_epoch: plan.retention_epoch,
            mode: plan.mode,
            candidate_fingerprint: predecessor_fingerprint(
                Some(anchor),
                Some(plan.retention_epoch),
            )?,
            parent_generation: self.manifest.generation,
            parent_manifest_head: self.manifest.durable_head,
            runtime_head: self.head,
            manifest_fingerprint: manifest_model_fingerprint(&self.manifest)?,
            current_fingerprint,
            retired,
            source: RetentionPublicationSource {
                database_dir: try_clone_path(&plan.source.database_dir)?,
                resources: try_clone_resources(&plan.source.resources)?,
                hooks: self.hooks.clone(),
            },
        })
    }

    /// Phase C3: exact parent CAS followed by the already-verified planned
    /// retention transition. All stale paths retain the live current writer
    /// and leave the caller's proof capability reusable.
    pub fn publish_prepared_retention(
        &mut self,
        plan: &EncryptedWalRetentionPlan,
        anchor: &WalRetentionAnchor,
        prepared: PreparedEncryptedWalRetentionPublication,
    ) -> Result<()> {
        let _retirement =
            self.publish_prepared_retention_with_retirement(plan, anchor, prepared)?;
        Ok(())
    }

    /// Phase C3 owner handoff: publish the exact planned transition and mint
    /// its already-allocated retirement authority without post-publication
    /// allocation or I/O.
    pub fn publish_prepared_retention_with_retirement(
        &mut self,
        plan: &EncryptedWalRetentionPlan,
        anchor: &WalRetentionAnchor,
        prepared: PreparedEncryptedWalRetentionPublication,
    ) -> Result<EncryptedWalRetirement> {
        self.publish_prepared_retention_with_retirement_deadline(plan, anchor, prepared, None)
    }

    /// Deadline-aware C3 owner handoff. Expiry before taking the live current
    /// is retryable and leaves the runtime active; later expiry is fenced by
    /// the same recovery-required transition as any physical publish failure.
    pub fn publish_prepared_retention_with_retirement_until(
        &mut self,
        plan: &EncryptedWalRetentionPlan,
        anchor: &WalRetentionAnchor,
        prepared: PreparedEncryptedWalRetentionPublication,
        deadline: Deadline,
    ) -> Result<EncryptedWalRetirement> {
        self.publish_prepared_retention_with_retirement_deadline(
            plan,
            anchor,
            prepared,
            Some(deadline),
        )
    }

    fn publish_prepared_retention_with_retirement_deadline(
        &mut self,
        plan: &EncryptedWalRetentionPlan,
        anchor: &WalRetentionAnchor,
        prepared: PreparedEncryptedWalRetentionPublication,
        deadline: Option<Deadline>,
    ) -> Result<EncryptedWalRetirement> {
        WalIo::with_optional_deadline(
            &self.resources.governor,
            IoContext::commit_recovery(),
            deadline,
        )
        .check()?;
        let PreparedEncryptedWalRetentionPublication {
            request,
            mut current,
            mut manifest,
        } = prepared;
        self.validate_retention_publication_inputs(plan, anchor)?;
        let request_matches = request.frozen_head == plan.frozen_head
            && request.retention_epoch == plan.retention_epoch
            && request.mode == plan.mode
            && request.candidate_fingerprint
                == predecessor_fingerprint(Some(anchor), Some(plan.retention_epoch))?;
        let exact_parent = request_matches
            && self.manifest.generation == request.parent_generation
            && self.manifest.durable_head == request.parent_manifest_head
            && self.head == request.runtime_head
            && manifest_model_fingerprint(&self.manifest)? == request.manifest_fingerprint
            && self
                .current
                .as_ref()
                .expect("checked active")
                .publication_fingerprint()
                == request.current_fingerprint;
        if !exact_parent {
            return Err(retention_plan_stale());
        }
        validate_retired_parent(&request.retired, &self.manifest, plan.prefix_len, self.head)?;

        let history = self.resources.root.historical_refs()?;
        let root = self.resources.root.borrowed(&history);
        match deadline {
            Some(deadline) => {
                root.validate_disk_until(&self.database_dir, &self.resources.governor, deadline)?
            }
            None => root.validate_disk(&self.database_dir, &self.resources.governor)?,
        }
        let directory = self.database_dir.join("wal");
        let (mut manifests, on_disk) = EncryptedManifestFiles::reopen_with_deadline(
            &directory,
            &self.resources.config,
            &self.resources.governor,
            &self.resources.memory,
            self.resources.provider.as_ref(),
            root,
            deadline,
        )?;
        if manifest_model_fingerprint(&on_disk)? != request.manifest_fingerprint {
            return Err(retention_plan_stale());
        }
        let segments = EncryptedSegmentFiles::new_with_deadline(
            &directory,
            &self.resources.config,
            &self.resources.governor,
            &self.resources.memory,
            self.resources.provider.as_ref(),
            root,
            deadline,
        )?;
        let expected_generation = request
            .parent_generation
            .checked_add(1)
            .ok_or_else(|| limit("encrypted WAL manifest generation exhausted"))?;
        let expected_first_seq = request
            .runtime_head
            .checked_add(1)
            .ok_or_else(|| limit("encrypted WAL commit sequence exhausted"))?;
        let seed = current.seed();
        if seed.generation != expected_generation
            || seed.first_commit_seq != expected_first_seq
            || request
                .retired
                .last()
                .is_some_and(|retired| retired.id() >= seed.id)
            || !segments.admit_prepared_current(&mut current)?
            || !manifests.admit_prepared_next_publication(
                &mut manifest,
                &on_disk,
                current.object_id(),
            )?
        {
            return Err(retention_plan_stale());
        }

        WalIo::with_optional_deadline(
            &self.resources.governor,
            IoContext::commit_recovery(),
            deadline,
        )
        .check()?;

        let transition = PlannedRetentionTransition::new(
            anchor.clone(),
            plan.retention_epoch,
            plan.frozen_head,
            plan.prefix_len,
        );
        let live_current = self.current.take().ok_or_else(super::runtime_failed)?;
        let result = segments.rotate_current_prepared(
            live_current,
            &self.manifest,
            &mut manifests,
            super::ReplacementTransition::PlannedRetention(transition),
            (current, manifest),
            &self.hooks,
        );
        match result {
            Ok((replacement, next)) => {
                if next.durable_head != self.head {
                    self.failed = true;
                    return Err(corrupt("encrypted WAL rotation head differs"));
                }
                self.manifest = next;
                self.current = Some(replacement);
                Ok(EncryptedWalRetirement {
                    publication_generation: self.manifest.generation,
                    publication_head: self.manifest.durable_head,
                    retention_epoch: plan.retention_epoch,
                    frozen_head: plan.frozen_head,
                    anchor_fingerprint: request.candidate_fingerprint,
                    successor_id: self.manifest.current.id,
                    retired: request.retired,
                    source: request.source,
                    // A snapshot can be captured after request.prepare().
                    // Bind the live registry at publication, not preparation.
                    history_pins: self.history_pins.clone(),
                })
            }
            Err(error) => {
                self.failed = true;
                self.current = None;
                Err(error)
            }
        }
    }

    fn validate_retention_publication_inputs(
        &self,
        plan: &EncryptedWalRetentionPlan,
        anchor: &WalRetentionAnchor,
    ) -> Result<()> {
        self.validate_retention_plan(plan)?;
        crate::manifest::validate_anchor_fields(anchor)?;
        if anchor.commit_seq != plan.frozen_head {
            return Err(corrupt(
                "encrypted WAL planned anchor differs from frozen head",
            ));
        }
        let mode_matches = match plan.mode {
            EncryptedWalRetentionPlanMode::Advance => self
                .manifest
                .retention_anchor
                .as_ref()
                .is_none_or(|previous| previous.commit_seq < anchor.commit_seq),
            EncryptedWalRetentionPlanMode::Refresh => self
                .manifest
                .retention_anchor
                .as_ref()
                .is_some_and(|previous| same_sequence_refresh(previous, anchor)),
        };
        if !mode_matches {
            return Err(corrupt(
                "encrypted WAL planned anchor differs from retention mode",
            ));
        }
        Ok(())
    }

    /// Internal transition substrate. Engine must not call this synchronous
    /// KMS path while holding its transaction mutex; a later prepared-key API
    /// will wrap the same plan-bound state transition.
    pub(crate) fn publish_retention_plan(
        &mut self,
        plan: EncryptedWalRetentionPlan,
        anchor: WalRetentionAnchor,
    ) -> Result<()> {
        self.validate_retention_publication_inputs(&plan, &anchor)?;
        let retired = capture_retired_segments(&self.manifest, plan.prefix_len, self.head)?;
        validate_retired_parent(&retired, &self.manifest, plan.prefix_len, self.head)?;
        let transition = PlannedRetentionTransition::new(
            anchor,
            plan.retention_epoch,
            plan.frozen_head,
            plan.prefix_len,
        );
        self.rotate_transition(super::ReplacementTransition::PlannedRetention(transition))
    }
}

fn capture_retired_segments(
    manifest: &EncryptedManifest,
    prefix_len: usize,
    runtime_head: u64,
) -> Result<Vec<RetiredSegment>> {
    let next_commit_seq = runtime_head
        .checked_add(1)
        .ok_or_else(|| limit("encrypted WAL commit sequence exhausted"))?;
    if prefix_len > manifest.sealed.len() || manifest.current.first_commit_seq > next_commit_seq {
        return Err(corrupt(
            "encrypted WAL retirement parent coverage is invalid",
        ));
    }
    let retire_empty_current = manifest.current.first_commit_seq == next_commit_seq;
    let count = prefix_len
        .checked_add(usize::from(retire_empty_current))
        .ok_or_else(|| limit("encrypted WAL retirement set size exhausted"))?;
    let mut retired = Vec::new();
    retired
        .try_reserve_exact(count)
        .map_err(|_| allocation_failed())?;
    for segment in &manifest.sealed[..prefix_len] {
        retired.push(RetiredSegment::Sealed(segment.try_clone()?));
    }
    if retire_empty_current {
        retired.push(RetiredSegment::EmptyCurrent(manifest.current.try_clone()?));
    }
    Ok(retired)
}

fn validate_retired_parent(
    retired: &[RetiredSegment],
    manifest: &EncryptedManifest,
    prefix_len: usize,
    runtime_head: u64,
) -> Result<()> {
    if prefix_len > manifest.sealed.len() {
        return Err(retention_plan_stale());
    }
    let next_commit_seq = runtime_head
        .checked_add(1)
        .ok_or_else(|| limit("encrypted WAL commit sequence exhausted"))?;
    let expected = prefix_len
        .checked_add(usize::from(
            manifest.current.first_commit_seq == next_commit_seq,
        ))
        .ok_or_else(|| limit("encrypted WAL retirement set size exhausted"))?;
    let prefix_matches = match retired.get(..prefix_len) {
        Some(captured) => captured
                .iter()
                .zip(&manifest.sealed[..prefix_len])
                .all(|(captured, parent)| {
                    matches!(captured, RetiredSegment::Sealed(segment) if segment == parent)
                }),
        None => false,
    };
    let current_matches = retired.get(prefix_len).is_none_or(|captured| {
        matches!(captured, RetiredSegment::EmptyCurrent(identity) if identity == &manifest.current)
    });
    if retired.len() != expected
        || !prefix_matches
        || !current_matches
        || retired.windows(2).any(|pair| pair[0].id() >= pair[1].id())
    {
        return Err(retention_plan_stale());
    }
    Ok(())
}

struct FrozenPrefixSource {
    database_dir: PathBuf,
    resources: EncryptedWalResources,
    predecessor_head: u64,
    sealed: Vec<SealedSegment>,
}

impl FrozenPrefixSource {
    fn capture(runtime: &EncryptedWalRuntime) -> Result<Self> {
        let mut sealed = Vec::new();
        sealed
            .try_reserve_exact(runtime.manifest.sealed.len())
            .map_err(|_| allocation_failed())?;
        for segment in &runtime.manifest.sealed {
            sealed.push(segment.try_clone()?);
        }
        Ok(Self {
            database_dir: try_clone_path(&runtime.database_dir)?,
            resources: try_clone_resources(&runtime.resources)?,
            predecessor_head: runtime
                .manifest
                .retention_anchor
                .as_ref()
                .map_or(0, |anchor| anchor.commit_seq),
            sealed,
        })
    }

    fn visit_authenticated_records(
        &self,
        frozen_head: u64,
        deadline: Option<Deadline>,
        mut visitor: impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<u64> {
        let io = WalIo::with_optional_deadline(
            &self.resources.governor,
            IoContext::commit_recovery(),
            deadline,
        );
        io.check()?;
        let history = self.resources.root.historical_refs()?;
        let root = self.resources.root.borrowed(&history);
        match deadline {
            Some(deadline) => {
                root.validate_disk_until(&self.database_dir, &self.resources.governor, deadline)?
            }
            None => root.validate_disk(&self.database_dir, &self.resources.governor)?,
        }
        let segments = EncryptedSegmentFiles::new_with_deadline(
            &self.database_dir.join("wal"),
            &self.resources.config,
            &self.resources.governor,
            &self.resources.memory,
            self.resources.provider.as_ref(),
            root,
            deadline,
        )?;
        let head =
            segments.visit_sealed_prefix(self.predecessor_head, &self.sealed, &mut visitor)?;
        io.check()?;
        if head != frozen_head {
            return Err(corrupt(
                "encrypted WAL frozen prefix does not reach planned head",
            ));
        }
        Ok(head)
    }
}

pub(super) fn try_clone_resources(
    resources: &EncryptedWalResources,
) -> Result<EncryptedWalResources> {
    Ok(EncryptedWalResources {
        config: resources.config.clone(),
        governor: resources.governor.clone(),
        memory: resources.memory.clone(),
        provider: Arc::clone(&resources.provider),
        root: try_clone_root(&resources.root)?,
    })
}

fn try_clone_root(root: &OwnedEncryptedRoot) -> Result<OwnedEncryptedRoot> {
    let mut historical_key_ids = Vec::new();
    historical_key_ids
        .try_reserve_exact(root.historical_key_ids.len())
        .map_err(|_| allocation_failed())?;
    for key_id in &root.historical_key_ids {
        historical_key_ids.push(try_clone_string(key_id)?);
    }
    Ok(OwnedEncryptedRoot {
        database_id: root.database_id,
        security_domain: root.security_domain,
        key_id: try_clone_string(&root.key_id)?,
        historical_key_ids,
    })
}

pub(super) fn try_clone_path(source: &std::path::Path) -> Result<PathBuf> {
    let mut cloned = PathBuf::new();
    cloned
        .as_mut_os_string()
        .try_reserve_exact(source.as_os_str().len())
        .map_err(|_| allocation_failed())?;
    cloned.push(source);
    Ok(cloned)
}

fn try_clone_string(value: &str) -> Result<String> {
    let mut cloned = String::new();
    cloned
        .try_reserve_exact(value.len())
        .map_err(|_| allocation_failed())?;
    cloned.push_str(value);
    Ok(cloned)
}

fn allocation_failed() -> StableError {
    StableError::new(
        "MEMORY_ALLOCATION_FAILED",
        "encrypted WAL retention plan allocation failed",
    )
}

pub(super) fn new_owner_nonce() -> Result<[u8; 16]> {
    let mut nonce = [0_u8; 16];
    getrandom::fill(&mut nonce).map_err(|_| {
        StableError::new(
            "WAL_ENCRYPTION_ERROR",
            "encrypted WAL owner identity unavailable",
        )
    })?;
    if nonce == [0; 16] {
        return Err(corrupt("encrypted WAL owner identity is zero"));
    }
    Ok(nonce)
}

pub(super) fn require_settled_retention(manifest: &EncryptedManifest) -> Result<()> {
    let unresolved_count = u64::try_from(manifest.unresolved_commits.len())
        .map_err(|_| limit("encrypted WAL unresolved range count exhausted"))?;
    if unresolved_count != 0
        && manifest
            .settlement
            .as_ref()
            .is_none_or(|proof| proof.covered_range_count != unresolved_count)
    {
        return Err(corrupt(
            "encrypted WAL retention lacks settled unresolved evidence",
        ));
    }
    Ok(())
}

fn retention_plan_stale() -> StableError {
    let mut error = StableError::new(
        "ENCRYPTION_RETENTION_PLAN_STALE",
        "encrypted WAL retention plan no longer matches its owner",
    );
    error.retryable = true;
    error
}

fn retirement_stale() -> StableError {
    let mut error = StableError::new(
        "ENCRYPTION_RETIREMENT_STALE",
        "encrypted WAL retirement no longer matches the published owner",
    );
    error.retryable = true;
    error
}
