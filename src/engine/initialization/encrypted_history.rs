//! One authenticated record source for every private encrypted recovery pass.

use std::path::Path;

use cognivium_common::{SharedMemoryBudget, StableError};
use cognivium_envelope_crypto::KeyProvider;
use cognivium_page_codec::PageCodecRuntime;
use cognivium_recovery_pack_local::{
    EncryptedPackDescriptor, EncryptedPackReadContext, EncryptedPackReadExpectation, ReclaimReport,
    RecoveryPackConfig, RecoveryPackResources,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use cognivium_wal::{EncryptedWalReadOnly, EncryptedWalRuntime, EncryptedWalUnresolvedCommitRange};

use super::{DatabaseLock, encrypted_bootstrap::EncryptedBootstrapRoot};
use crate::{
    engine::{
        Error, Result,
        recovery_pack::{self, encrypted_anchor},
    },
    model::DurableRecord,
    wal,
};

pub(super) trait EncryptedRecordSource {
    fn head(&self) -> u64;
    fn unresolved_commits(&self) -> &[EncryptedWalUnresolvedCommitRange];
    fn visit_decoded(&self, visitor: impl FnMut(DurableRecord) -> Result<()>) -> Result<u64>;
}

pub(super) struct EncryptedHistoryReadContext<'a> {
    pub database_dir: &'a Path,
    pub pack_config: &'a RecoveryPackConfig,
    pub governor: &'a DeviceIoGovernor,
    pub page_codecs: &'a PageCodecRuntime,
    pub provider: &'a dyn KeyProvider,
    pub root: &'a EncryptedBootstrapRoot,
    pub memory: &'a SharedMemoryBudget,
}

/// Target-only history reader. Its WAL and pack visits never mutate the
/// namespace, and there is no reclaim or publication capability here.
pub(super) struct EncryptedReadOnlyHistorySource<'a> {
    pub wal: &'a EncryptedWalReadOnly,
    pub read: EncryptedHistoryReadContext<'a>,
}

/// Only the locked bootstrap creates this value. Each visit independently
/// authenticates the complete pack and WAL before its result may be adopted.
pub(super) struct EncryptedHistorySource<'a> {
    pub wal: &'a EncryptedWalRuntime,
    pub database_dir: &'a Path,
    pub pack_config: &'a RecoveryPackConfig,
    pub governor: &'a DeviceIoGovernor,
    pub page_codecs: &'a PageCodecRuntime,
    pub provider: &'a dyn KeyProvider,
    pub root: &'a EncryptedBootstrapRoot,
    pub memory: &'a SharedMemoryBudget,
    pub root_lock: &'a DatabaseLock,
    pub pack_owners: Option<encrypted_anchor::owned::PackHistory<'a>>,
}

/// The root lock and an immutable WAL owner remain borrowed from full history
/// authentication through the namespace mutation pass.
pub(super) struct VerifiedEncryptedHistory<'a, 'b> {
    source: &'a EncryptedHistorySource<'b>,
    head: u64,
}

impl EncryptedHistorySource<'_> {
    pub(super) fn authenticate_for_reclaim(&self) -> Result<VerifiedEncryptedHistory<'_, '_>> {
        let head = self.visit_decoded(|_| Ok(()))?;
        Ok(VerifiedEncryptedHistory { source: self, head })
    }
}

impl VerifiedEncryptedHistory<'_, '_> {
    pub(super) fn active_descriptor(&self) -> Result<Option<EncryptedPackDescriptor>> {
        if self.source.wal.head() != self.head {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted WAL head changed after pack authentication".into(),
            });
        }
        let allowed = self.source.allowed_keys();
        self.source
            .wal
            .retention_anchor()
            .map(|anchor| {
                let epoch =
                    self.source
                        .wal
                        .retention_anchor_epoch()
                        .ok_or_else(|| Error::Corruption {
                            offset: 0,
                            reason: "encrypted WAL anchor lacks retention epoch".into(),
                        })?;
                encrypted_anchor::descriptor_from_anchor(
                    anchor,
                    self.source.pack_config,
                    self.source.expectation(&allowed, epoch),
                )
            })
            .transpose()
    }

    /// Private bootstrap has no encrypted backup/read lease yet. A future
    /// public owner must hold its backup exclusion lease through this call.
    pub(super) fn reconcile_unreferenced_packs(&self) -> Result<ReclaimReport> {
        let active = self
            .active_descriptor()?
            .map(|descriptor| descriptor.file_name);
        cognivium_recovery_pack_local::reconcile_encrypted_with_governor(
            &encrypted_anchor::directory(self.source.database_dir),
            active.as_deref(),
            self.source.pack_config,
            self.source.governor,
            IoContext::maintenance(),
        )
        .map_err(recovery_pack::provider_error)
    }
}

impl EncryptedHistorySource<'_> {
    fn read_context(&self) -> EncryptedHistoryReadContext<'_> {
        EncryptedHistoryReadContext {
            database_dir: self.database_dir,
            pack_config: self.pack_config,
            governor: self.governor,
            page_codecs: self.page_codecs,
            provider: self.provider,
            root: self.root,
            memory: self.memory,
        }
    }

    fn allowed_keys(&self) -> Vec<&str> {
        let mut allowed = Vec::with_capacity(self.root.historical_key_ids.len() + 1);
        allowed.push(self.root.active_key_id.as_str());
        allowed.extend(self.root.historical_key_ids.iter().map(String::as_str));
        allowed
    }

    fn expectation<'a>(
        &self,
        allowed: &'a [&'a str],
        generation: u64,
    ) -> EncryptedPackReadExpectation<'a> {
        EncryptedPackReadExpectation {
            database_id: self.root.database_id,
            security_domain: self.root.security_domain,
            generation,
            allowed_key_ids: allowed,
        }
    }
}

impl EncryptedRecordSource for EncryptedHistorySource<'_> {
    fn head(&self) -> u64 {
        self.wal.head()
    }

    fn unresolved_commits(&self) -> &[EncryptedWalUnresolvedCommitRange] {
        self.wal.unresolved_commits()
    }

    fn visit_decoded(&self, visitor: impl FnMut(DurableRecord) -> Result<()>) -> Result<u64> {
        self.read_context()
            .visit_decoded_using(self.wal, self.pack_owners, visitor)
    }
}

impl EncryptedRecordSource for EncryptedReadOnlyHistorySource<'_> {
    fn head(&self) -> u64 {
        self.wal.head()
    }

    fn unresolved_commits(&self) -> &[EncryptedWalUnresolvedCommitRange] {
        self.wal.unresolved_commits()
    }

    fn visit_decoded(&self, visitor: impl FnMut(DurableRecord) -> Result<()>) -> Result<u64> {
        self.read.visit_decoded(self.wal, visitor)
    }
}

impl EncryptedHistoryReadContext<'_> {
    fn visit_decoded(
        &self,
        wal: &dyn encrypted_anchor::EncryptedWalHistory,
        visitor: impl FnMut(DurableRecord) -> Result<()>,
    ) -> Result<u64> {
        self.visit_decoded_using(wal, None, visitor)
    }

    fn visit_decoded_using(
        &self,
        wal: &dyn encrypted_anchor::EncryptedWalHistory,
        pack_owners: Option<encrypted_anchor::owned::PackHistory<'_>>,
        mut visitor: impl FnMut(DurableRecord) -> Result<()>,
    ) -> Result<u64> {
        let format = super::encrypted_root::checked_format(
            self.database_dir,
            self.root.database_id,
            self.governor,
            IoContext::commit_recovery(),
        )?;
        let mut allowed = Vec::with_capacity(self.root.historical_key_ids.len() + 1);
        allowed.push(self.root.active_key_id.as_str());
        allowed.extend(self.root.historical_key_ids.iter().map(String::as_str));
        encrypted_anchor::history::visit_authenticated_history_using(
            wal,
            self.database_dir,
            self.pack_config,
            RecoveryPackResources::new(
                self.governor,
                IoContext::commit_recovery(),
                self.page_codecs,
            ),
            EncryptedPackReadContext {
                provider: self.provider,
                expected: EncryptedPackReadExpectation {
                    database_id: self.root.database_id,
                    security_domain: self.root.security_domain,
                    generation: wal.retention_anchor_epoch().unwrap_or(0),
                    allowed_key_ids: &allowed,
                },
                memory: self.memory,
            },
            pack_owners,
            |seq, payload| {
                let record = decode_record(seq, payload, self.memory)?;
                format.require_record(&record)?;
                visitor(record)
            },
        )
    }
}

/// Existing direct consumers remain valid for unretained WAL, but may never
/// silently rebuild incomplete business state after a retention anchor.
impl EncryptedRecordSource for EncryptedWalRuntime {
    fn head(&self) -> u64 {
        EncryptedWalRuntime::head(self)
    }

    fn unresolved_commits(&self) -> &[EncryptedWalUnresolvedCommitRange] {
        EncryptedWalRuntime::unresolved_commits(self)
    }

    fn visit_decoded(&self, mut visitor: impl FnMut(DurableRecord) -> Result<()>) -> Result<u64> {
        if self.retention_anchor().is_some() {
            return Err(Error::RecoveryRequired {
                code: "ENCRYPTED_HISTORY_ANCHOR_REQUIRED".into(),
                message: "encrypted recovery requires its authenticated pack prefix".into(),
            });
        }
        let mut semantic_error = None;
        let scan = self.visit_authenticated_records(|frame| {
            let seq = frame.commit_seq;
            match wal::decode_frame(frame, Some(seq)).and_then(|record| {
                super::encrypted_root::require_legacy_record(&record)?;
                visitor(record)
            }) {
                Ok(()) => Ok(()),
                Err(error) => {
                    semantic_error = Some(error);
                    Err(StableError::new(
                        "ENCRYPTED_SEMANTIC_REPLAY_ABORT",
                        "encrypted WAL semantic replay aborted",
                    ))
                }
            }
        });
        if let Some(error) = semantic_error {
            return Err(error);
        }
        scan.map_err(wal::map_error)
    }
}

/// Shared semantic frame contract for live, target and captured history.
pub(super) fn decode_record(
    seq: u64,
    payload: &[u8],
    memory: &SharedMemoryBudget,
) -> Result<DurableRecord> {
    let record: DurableRecord =
        crate::security_wire::decode_with(payload, |bytes| memory.reserve(bytes))?;
    if record.commit_seq() != seq || !record.supported_format_pair() {
        return Err(Error::Corruption {
            offset: 0,
            reason: "encrypted history record differs from physical sequence or format".into(),
        });
    }
    Ok(record)
}
