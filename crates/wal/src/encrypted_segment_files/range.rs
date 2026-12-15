use cognivium_common::{Result, StableError};

use crate::{
    RecoveredFrame, WalCommitRange,
    encrypted_manifest::EncryptedManifest,
    model::{corrupt, limit},
};

use super::{EncryptedSegmentFiles, WitnessTailMode, sealed_matches_scan};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct EncryptedRangeVisitSummary {
    pub first_commit_seq: u64,
    pub last_commit_seq: u64,
    pub record_count: u64,
    pub selected_segments: usize,
    pub scanned_records: u64,
}

impl EncryptedSegmentFiles<'_> {
    /// Reauthenticate only manifest-selected segments intersecting one exact
    /// post-retention range. Callback state remains provisional until exact
    /// coverage and every selected segment have passed their full checks.
    pub(crate) fn visit_range(
        &self,
        manifest: &EncryptedManifest,
        expected_head: u64,
        range: WalCommitRange,
        visitor: &mut impl FnMut(RecoveredFrame) -> Result<()>,
    ) -> Result<EncryptedRangeVisitSummary> {
        manifest.validate(
            self.config,
            self.root.database_id,
            self.root.security_domain,
        )?;
        let retained_through = manifest
            .retention_anchor
            .as_ref()
            .map_or(0, |anchor| anchor.commit_seq);
        if range.first() <= retained_through {
            return Err(StableError::new(
                "REPLICA_RESEED_REQUIRED",
                "requested encrypted WAL range has already been retained",
            ));
        }
        if range.last() > expected_head {
            return Err(StableError::new(
                "REPLICATION_RANGE_AHEAD",
                "requested encrypted WAL range extends beyond the frozen head",
            ));
        }

        let mut delivered = 0_u64;
        let mut selected_segments = 0_usize;
        let mut scanned_records = 0_u64;
        let mut observe = |frame: RecoveredFrame| {
            let result = (|| {
                scanned_records = scanned_records.checked_add(1).ok_or_else(|| {
                    StableError::new(
                        "WAL_RANGE_COVERAGE",
                        "encrypted WAL scanned record count overflows",
                    )
                })?;
                if frame.commit_seq < range.first() || frame.commit_seq > range.last() {
                    return Ok(());
                }
                let expected = range.first().checked_add(delivered).ok_or_else(|| {
                    StableError::new(
                        "WAL_RANGE_COVERAGE",
                        "encrypted WAL range sequence overflows",
                    )
                })?;
                if frame.commit_seq != expected {
                    return Err(StableError::new(
                        "WAL_RANGE_COVERAGE",
                        "encrypted WAL selected range is not contiguous",
                    ));
                }
                visitor(frame)?;
                delivered = delivered.checked_add(1).ok_or_else(|| {
                    StableError::new(
                        "WAL_RANGE_COVERAGE",
                        "encrypted WAL delivered record count overflows",
                    )
                })?;
                Ok(())
            })();
            self.memory.delivered();
            result
        };

        let first_selected = manifest
            .sealed
            .partition_point(|sealed| sealed.last_commit_seq < range.first());
        let after_selected = manifest
            .sealed
            .partition_point(|sealed| sealed.identity.first_commit_seq <= range.last());
        for sealed in &manifest.sealed[first_selected..after_selected] {
            let recovered = self.scan_segment_with(&sealed.identity, None, &mut observe)?;
            if !sealed_matches_scan(sealed, &recovered) {
                return Err(corrupt(
                    "encrypted WAL selected sealed segment differs from manifest",
                ));
            }
            selected_segments = selected_segments
                .checked_add(1)
                .ok_or_else(|| limit("encrypted WAL selected segment count overflows"))?;
        }

        if manifest.current.first_commit_seq <= range.last()
            && expected_head >= range.first()
            && expected_head >= manifest.current.first_commit_seq
        {
            let witness = self
                .observe_witness(&manifest.current, WitnessTailMode::Strict)?
                .chain;
            let current = self.scan_segment_with(&manifest.current, Some(witness), &mut observe)?;
            if current.next_commit_seq.checked_sub(1) != Some(expected_head) {
                return Err(corrupt(
                    "encrypted WAL selected current segment differs from frozen head",
                ));
            }
            selected_segments = selected_segments
                .checked_add(1)
                .ok_or_else(|| limit("encrypted WAL selected segment count overflows"))?;
        }

        if delivered != range.record_count() {
            return Err(StableError::new(
                "WAL_RANGE_COVERAGE",
                "encrypted WAL scan did not deliver the exact requested range",
            ));
        }
        Ok(EncryptedRangeVisitSummary {
            first_commit_seq: range.first(),
            last_commit_seq: range.last(),
            record_count: delivered,
            selected_segments,
            scanned_records,
        })
    }
}
