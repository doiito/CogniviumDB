use super::*;
use cognivium_index_api::{ArtifactQuarantineSweep, ArtifactSweepReport};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) struct PurgeCredit {
    pub purged: u64,
    pub purged_bytes: u64,
    pub deferred_busy: u64,
    pub physical_pending: u64,
}

#[derive(Debug, Default)]
pub(in crate::engine) struct Coordinator {
    pub(super) owner: Option<Box<dyn ArtifactQuarantineSweep + 'static>>,
    credited: Option<ArtifactSweepProgress>,
    pub(super) next_cycle: Option<Instant>,
}

impl Coordinator {
    pub(in crate::engine) fn is_cooling_down(&self) -> bool {
        self.next_cycle.is_some_and(|next| Instant::now() < next)
    }

    // Also called after mutex poison recovery, before further filesystem I/O.
    fn credit(&mut self) -> Result<PurgeCredit> {
        let Some(owner) = &self.owner else {
            return Ok(PurgeCredit::default());
        };
        let current = owner.progress();
        let previous = self.credited.map_or(
            ArtifactSweepReport {
                scanned: 0,
                purged: 0,
                purged_bytes: 0,
            },
            |previous| previous.report,
        );
        let busy_before = self.credited.map_or(0, |previous| previous.deferred_busy);
        let purged = current.report.purged.checked_sub(previous.purged);
        let bytes = current
            .report
            .purged_bytes
            .checked_sub(previous.purged_bytes);
        let busy = current.deferred_busy.checked_sub(busy_before);
        let (Some(purged), Some(bytes), Some(busy)) = (purged, bytes, busy) else {
            return Err(Error::InvalidInput(
                "background purge cumulative receipt regressed".into(),
            ));
        };
        self.credited = Some(current);
        Ok(PurgeCredit {
            purged: u64::from(purged),
            purged_bytes: bytes,
            deferred_busy: u64::from(busy),
            physical_pending: 0,
        })
    }

    pub(super) fn advance(
        &mut self,
        store: &LocalArtifactStore,
        config: ArtifactPurgeConfig,
        metrics: &Metrics,
        deadline: Deadline,
    ) -> Result<Option<ArtifactSweepProgress>> {
        self.advance_with(
            config,
            deadline,
            |cutoff, batch_limit, budget| {
                store.begin_background_quarantine_sweep(cutoff, batch_limit, budget)
            },
            index_error,
            |credit| record_plaintext_credit(metrics, credit),
        )
    }

    pub(in crate::engine) fn advance_with(
        &mut self,
        config: ArtifactPurgeConfig,
        deadline: Deadline,
        begin: impl FnOnce(
            u64,
            u32,
            &mut ResourceBudget,
        )
            -> cognivium_common::Result<Box<dyn ArtifactQuarantineSweep + 'static>>,
        map_error: impl Fn(cognivium_common::StableError) -> Error,
        mut record_credit: impl FnMut(PurgeCredit),
    ) -> Result<Option<ArtifactSweepProgress>> {
        if !config.enabled {
            return Ok(None);
        }
        record_credit(self.credit()?);
        if self.is_cooling_down() {
            return Ok(None);
        }
        let mut budget = ResourceBudget::new(config.window_candidates, 0, deadline);
        if self.owner.is_none() {
            // Wall-clock selects eligibility once per cycle; retry/backoff uses
            // monotonic time. New windows never recompute this frozen cutoff.
            let cutoff = u64::try_from(now_millis())
                .unwrap_or(0)
                .saturating_sub(config.grace_seconds * 1000);
            match begin(cutoff, config.batch_limit, &mut budget) {
                Ok(owner) => {
                    self.owner = Some(owner);
                    self.credited = None;
                }
                Err(error) => {
                    record_credit(self.retry(config));
                    return Err(map_error(error));
                }
            }
        }
        let result = self
            .owner
            .as_mut()
            .expect("created purge owner")
            .advance(&mut budget);
        record_credit(self.credit()?);
        match result {
            Ok(progress) => {
                if progress.complete {
                    // Every retained allocation drops, not just the root FD.
                    self.owner = None;
                    self.next_cycle =
                        Some(Instant::now() + Duration::from_millis(config.cycle_interval_millis));
                }
                Ok(Some(progress))
            }
            Err(error) => {
                record_credit(self.retry(config));
                Err(map_error(error))
            }
        }
    }

    fn retry(&mut self, config: ArtifactPurgeConfig) -> PurgeCredit {
        self.next_cycle =
            Some(Instant::now() + Duration::from_millis(config.cycle_interval_millis));
        PurgeCredit {
            physical_pending: 1,
            ..PurgeCredit::default()
        }
    }
}

fn record_plaintext_credit(metrics: &Metrics, credit: PurgeCredit) {
    metrics
        .index_quarantine_purged
        .fetch_add(credit.purged, Ordering::Relaxed);
    metrics
        .index_quarantine_purged_bytes
        .fetch_add(credit.purged_bytes, Ordering::Relaxed);
    metrics.index_artifact_physical_pending.fetch_add(
        credit.deferred_busy.saturating_add(credit.physical_pending),
        Ordering::Relaxed,
    );
}
