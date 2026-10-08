use super::*;
use cognivium_index_api::{ArtifactQuarantineSweep, ArtifactSweepReport};

#[derive(Debug, Default)]
pub(in crate::engine) struct Coordinator {
    pub(super) owner: Option<Box<dyn ArtifactQuarantineSweep + 'static>>,
    credited: Option<ArtifactSweepProgress>,
    pub(super) next_cycle: Option<Instant>,
}

impl Coordinator {
    // Also called after mutex poison recovery, before further filesystem I/O.
    fn credit(&mut self, metrics: &Metrics) -> Result<()> {
        let Some(owner) = &self.owner else {
            return Ok(());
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
        metrics
            .index_quarantine_purged
            .fetch_add(u64::from(purged), Ordering::Relaxed);
        metrics
            .index_quarantine_purged_bytes
            .fetch_add(bytes, Ordering::Relaxed);
        metrics
            .index_artifact_physical_pending
            .fetch_add(u64::from(busy), Ordering::Relaxed);
        self.credited = Some(current);
        Ok(())
    }

    pub(super) fn advance(
        &mut self,
        store: &LocalArtifactStore,
        config: ArtifactPurgeConfig,
        metrics: &Metrics,
        deadline: Deadline,
    ) -> Result<Option<ArtifactSweepProgress>> {
        if !config.enabled {
            return Ok(None);
        }
        self.credit(metrics)?;
        if self.next_cycle.is_some_and(|next| Instant::now() < next) {
            return Ok(None);
        }
        let mut budget = ResourceBudget::new(config.window_candidates, 0, deadline);
        if self.owner.is_none() {
            // Wall-clock selects eligibility once per cycle; retry/backoff uses
            // monotonic time. New windows never recompute this frozen cutoff.
            let cutoff = u64::try_from(now_millis())
                .unwrap_or(0)
                .saturating_sub(config.grace_seconds * 1000);
            match store.begin_background_quarantine_sweep(cutoff, config.batch_limit, &mut budget) {
                Ok(owner) => {
                    self.owner = Some(owner);
                    self.credited = None;
                }
                Err(error) => {
                    self.retry(config, metrics);
                    return Err(index_error(error));
                }
            }
        }
        let result = self
            .owner
            .as_mut()
            .expect("created purge owner")
            .advance(&mut budget);
        self.credit(metrics)?;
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
                self.retry(config, metrics);
                Err(index_error(error))
            }
        }
    }

    fn retry(&mut self, config: ArtifactPurgeConfig, metrics: &Metrics) {
        self.next_cycle =
            Some(Instant::now() + Duration::from_millis(config.cycle_interval_millis));
        metrics
            .index_artifact_physical_pending
            .fetch_add(1, Ordering::Relaxed);
    }
}
