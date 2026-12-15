//! Original threshold maintenance after the encrypted typed commit leaves Engine.
use super::*;
use crate::transaction;

impl LocalStorage {
    /// Complete bounded original threshold maintenance. Failures keep
    /// the already committed logical result and original sticky-fence policy.
    pub fn finish_encrypted_commit_maintenance(&self) -> Result<()> {
        if !self.encrypted {
            return Err(StableError::new(
                "STORAGE_ENCRYPTION_REQUIRED",
                "encrypted maintenance requires its original owner",
            ));
        }
        let attempt = (|| {
            self.require_writable()?;
            // Retire pre-existing debt at most once per commit. New compaction
            // inputs first become candidates on the next ordinary commit.
            let retirement = self
                .encrypted_physical
                .as_ref()
                .ok_or_else(incomplete)?
                .retired_pending();
            let (due, pressure) = {
                let state = self.read_state()?;
                let due = state.head > state.file_view.manifest.durable_delta_watermark
                    && (state.delta.len() >= self.config.freeze_rows
                        || state.delta.logical_bytes() >= self.config.freeze_bytes);
                let pressure = due && self.encrypted_freeze_pressure(&state)?;
                (due, pressure)
            };
            // One eligible merge may free the original hard source/L0 slot
            // before a freeze. This is never an unbounded maintenance loop.
            if pressure {
                self.compact_encrypted_captured(None)?;
            }
            if due {
                self.freeze_encrypted_automatic()?;
            }
            let merge_due = {
                let state = self.read_state()?;
                state.file_view.runs.len() >= self.config.compaction_fan_in
                    || state.file_view.range_sources.peak > self.config.range_source_soft_limit
            };
            if merge_due {
                self.compact_encrypted_captured(None)?;
            }
            if retirement? != 0 {
                self.reclaim_encrypted_after_commit()?;
            }
            Ok(())
        })();
        if let Err(error) = attempt {
            self.record_maintenance_error(&error)?;
        }
        Ok(())
    }

    /// Inspect only the original ticket's parent before any provider or output.
    pub(crate) fn encrypted_freeze_requires_compaction(
        &self,
        head: CommitSeq,
        parent: &Arc<crate::read_view::FileReadView>,
    ) -> Result<bool> {
        let state = self.read_state()?;
        if state.head != head || !Arc::ptr_eq(&state.file_view, parent) {
            return Err(transaction::pressure_stale());
        }
        if state.head == state.file_view.manifest.durable_delta_watermark {
            return Ok(false);
        }
        self.encrypted_freeze_pressure(&state)
    }

    fn encrypted_freeze_pressure(&self, state: &crate::State) -> Result<bool> {
        let rows = state.delta.snapshot();
        let range = rows
            .resource_range()
            .map(|(start, end)| (start.as_str(), end.as_str()));
        Ok(crate::source_policy::projected_freeze_peak_scoped(
            &state.file_view.runs,
            range,
            &state.file_view.coverage,
        )? > self.config.range_source_hard_limit
            || state.file_view.runs.len() >= self.config.max_active_runs
            || state
                .file_view
                .runs
                .iter()
                .filter(|run| run.level() == 0)
                .count()
                >= self.config.l0_hard_runs)
    }

    fn freeze_encrypted_automatic(&self) -> Result<bool> {
        self.freeze_encrypted_captured(None)
            .map(|view| view.is_some())
    }

    /// One forced original-prefix freeze for a pressure continuation. The
    /// authenticated output view is the only permitted physical-parent move.
    pub(crate) fn freeze_encrypted_captured(
        &self,
        expected: Option<(CommitSeq, &Arc<crate::read_view::FileReadView>)>,
    ) -> Result<Option<Arc<crate::read_view::FileReadView>>> {
        let _context = cognivium_resource_governor::IoContext::maintenance().enter()?;
        let mut runtime = self.lock_encrypted_runtime()?;
        let (view, start, end, rows) = {
            let _maintenance = self.lock_maintenance()?;
            let state = self.read_state()?;
            if expected.is_some_and(|(head, view)| {
                state.head != head || !Arc::ptr_eq(&state.file_view, view)
            }) {
                return Err(transaction::pressure_stale());
            }
            if state.head == state.file_view.manifest.durable_delta_watermark {
                return Ok(None);
            }
            let start = state
                .file_view
                .manifest
                .durable_delta_watermark
                .0
                .checked_add(1)
                .map(CommitSeq)
                .ok_or_else(|| limit("encrypted Delta coverage exhausted"))?;
            let rows = state.delta.snapshot();
            let range = rows
                .resource_range()
                .map(|(start, end)| (start.as_str(), end.as_str()));
            let peak = crate::source_policy::projected_freeze_peak_scoped(
                &state.file_view.runs,
                range,
                &state.file_view.coverage,
            )?;
            if peak > self.config.range_source_hard_limit {
                self.source_policy
                    .freeze_rejections
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return Err(crate::source_policy::backpressure(
                    "freezing the committed memtable would exceed the persistent range source hard limit",
                ));
            }
            (state.file_view.clone(), start, state.head, rows)
        };
        if runtime.manifest.logical != view.manifest {
            return Err(corrupt(
                "encrypted Storage physical and logical views differ",
            ));
        }
        let publication = runtime.with_owner(self, |owner, physical| {
            let (prepared, mut publication) = owner.prepare_fenced_delta_freeze(
                physical,
                start,
                end,
                rows.cursor()
                    .filter(|row| row.commit_seq <= end)
                    .map(|row| (**row).clone()),
                &self.publication_fence,
            )?;
            self.publication_hooks
                .hit(FaultPoint::EncryptedRunPrepared)?;
            // All actual Delta decrypts and both Control key generations finish
            // before writer exclusion or State installation begins.
            let control = owner.prepare_control_publication_with_outputs(
                Some(physical),
                &prepared.manifest,
                None,
                prepared.prepared_data_outputs(),
            )?;
            let admission = self.lock_maintenance();
            let _maintenance = match admission {
                Ok(guard) => guard,
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "STORAGE_WRITE_PENDING" | "STORAGE_MAINTENANCE_BUSY"
                    ) =>
                {
                    // No Control pointer has changed. Close only our new view,
                    // then prove and remove our unreferenced immutable outside
                    // Engine. An uncertain cleanup leaves this attempt fenced.
                    drop(control);
                    owner.discard_prepared_delta(&prepared, || {
                        self.publication_hooks
                            .hit(FaultPoint::EncryptedRunDiscarded)
                    })?;
                    publication.complete();
                    return Err(error);
                }
                Err(error) => return Err(error),
            };
            let _permit = self
                .prepared_gate
                .try_acquire()
                .ok_or_else(transaction::pending)?;
            let (mut tail, head, freezes_total) = {
                let state = self.read_state()?;
                if state.file_view.manifest != view.manifest || state.head < end {
                    return Err(corrupt(
                        "encrypted freeze lost its captured physical parent",
                    ));
                }
                (
                    state.delta.clone(),
                    state.head,
                    state
                        .freezes_total
                        .checked_add(1)
                        .ok_or_else(|| limit("encrypted freeze counter overflow"))?,
                )
            };
            // Reserve/build from the original Delta lineage outside State. All
            // newer committed rows survive the captured prefix's publication.
            tail.remove_through(end)?;
            let file_view = control.file_view();
            publication.at(PublicationPhase::PointerReplace);
            owner.publish_prepared_control(control, &|_| Ok(()))?;
            self.publication_hooks.hit(FaultPoint::BeforeInstall)?;
            let mut state = self
                .state
                .write()
                .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?;
            if state.head != head || state.file_view.manifest != view.manifest {
                return Err(corrupt("encrypted freeze handoff lost writer exclusion"));
            }
            state.file_view = file_view.clone();
            state.delta = tail;
            state.freezes_total = freezes_total;
            state.last_error_code = None;
            publication.at(PublicationPhase::MemoryInstall);
            self.publication_hooks.hit(FaultPoint::Installed)?;
            publication.complete();
            Ok(prepared.into_publication(file_view))
        })?;
        runtime.invalidate_backup(publication.manifest);
        Ok(Some(publication.file_view))
    }
}
