//! Keep the actual original record, original work and physical claims alive.
use super::*;
use crate::engine::encrypted_index_commit::PreparedIndexReclamationCommit;

struct NativeCompetitor {
    response: ManagedWriteResponse,
    old_trace: String,
    pressure: MemoryReservation,
    // This pays for both retained responses and the bounded record copy.
    _metadata: MemoryReservation,
}

impl EncryptedDatabaseRuntime {
    fn test_commit_reclamation_competitor<'a>(
        &'a self,
        inner: MutexGuard<'a, Inner>,
        original: &PreparedIndexReclamationCommit<'_, '_, Arc<capture::OriginalPlan>>,
        empty_winner: bool,
    ) -> Result<(MutexGuard<'a, Inner>, NativeCompetitor)> {
        let (competing, metadata, old_trace) =
            inner.coordinator.test_prepare_competing_reclamation(
                &*inner.replayed.wal.access()?,
                &inner.replayed.storage,
                &inner.replayed.state,
                original,
                empty_winner,
            )?;
        let (mut inner, competing) = match self.resume_index_plan(inner, competing)? {
            ControlFlow::Continue(value) => value,
            ControlFlow::Break(_) => {
                return Err(Error::Conflict(
                    "native competitor must commit fresh".into(),
                ));
            }
        };
        let memory = inner.transaction_memory.clone();
        let Inner {
            coordinator,
            replayed,
            active,
            ..
        } = &mut *inner;
        let response = coordinator.commit_index_reclamation_ticket(
            &mut *replayed.wal.access()?,
            &replayed.storage,
            &mut replayed.state,
            active,
            &memory,
            competing,
            ReclamationFault::None,
        )?;
        assert!(!response.idempotent_replay && response.trace_id != old_trace);
        let usage = memory.usage();
        let pressure = memory
            .reserve(usage.limit - usage.used)
            .map_err(index_error)?;
        assert_eq!(memory.usage().used, usage.limit);
        Ok((
            inner,
            NativeCompetitor {
                response,
                old_trace,
                pressure,
                _metadata: metadata,
            },
        ))
    }

    pub(super) fn test_replay_original_reclamation_ticket<'a>(
        &'a self,
        inner: MutexGuard<'a, Inner>,
        original: PreparedIndexReclamationCommit<'_, '_, Arc<capture::OriginalPlan>>,
        work: ResourceBudget,
        id: &str,
        mode: ReclamationFault,
    ) -> Result<Replayed> {
        assert!(original.original_deadline().is_none());
        let store = original.original_reclamation_plan().store.clone();
        let claims = original.original_reclamation_claims();
        let original = original.detach_storage(&inner.replayed.storage)?;
        let (mut inner, competitor) = self.test_commit_reclamation_competitor(
            inner,
            &original,
            mode == ReclamationFault::ReplayOriginalTicketEmptyWinner,
        )?;
        let memory = inner.transaction_memory.clone();
        let limit = memory.usage().limit;
        if mode == ReclamationFault::ReplayOriginalTicketExpired {
            drop(inner);
            let observed = std::time::Instant::now();
            while work.deadline().check().is_ok() && observed.elapsed() < Duration::from_secs(35) {
                std::thread::sleep(Duration::from_millis(10));
            }
            assert!(
                work.deadline().check().is_err(),
                "original endpoint was not reached"
            );
            inner = self.lock()?;
        }
        // This foreign identity never funds any actual metadata.
        let foreign = SharedMemoryBudget::new(limit);
        let Inner {
            coordinator,
            replayed,
            active,
            ..
        } = &mut *inner;
        let response = coordinator.commit_index_reclamation_ticket(
            &mut *replayed.wal.access()?,
            &replayed.storage,
            &mut replayed.state,
            active,
            &foreign,
            original,
            ReclamationFault::None,
        )?;
        assert!(response.idempotent_replay);
        assert_eq!(
            (&response.id, response.commit_seq, &response.trace_id),
            (
                &competitor.response.id,
                competitor.response.commit_seq,
                &competitor.response.trace_id
            )
        );
        eprintln!(
            "reclaim original-ticket actual_cached_commit={} original_work_remaining_candidates={} original_work_expired={}",
            response.commit_seq,
            work.remaining_candidates(),
            work.deadline().check().is_err()
        );
        let replayed = capture_held_replay(&inner, id, response, work, &store, claims)?;
        drop(inner);
        drop(competitor);
        Ok(replayed)
    }

    pub(super) fn test_replay_reclamation_in_wal_window<'a>(
        &'a self,
        inner: MutexGuard<'a, Inner>,
        original: PreparedIndexReclamationCommit<'_, '_, Arc<capture::OriginalPlan>>,
        work: ResourceBudget,
        id: &str,
    ) -> Result<Replayed> {
        assert!(original.original_deadline().is_none());
        let store = original.original_reclamation_plan().store.clone();
        let claims = original.original_reclamation_claims();
        let mut competitor = None;
        let resumed = self.resume_index_plan_with_external_probe(
            inner,
            original,
            |original, authenticated| {
                assert!(authenticated, "original WAL proof must really be ready");
                let (inner, committed) =
                    self.test_commit_reclamation_competitor(self.lock()?, original, false)?;
                drop(inner);
                competitor = Some(committed);
                Ok(())
            },
        )?;
        let ControlFlow::Break(response) = resumed else {
            return Err(Error::Conflict(
                "actual WAL window must observe its competing cached record".into(),
            ));
        };
        let mut competitor = competitor.expect("actual original external window must be reached");
        let inner = self.lock()?;
        let memory = &inner.transaction_memory;
        let usage = memory.usage();
        // The common replay consumed the original ticket. Keep this capture
        // under the same full original account after its ticket fees return.
        competitor
            .pressure
            .grow(usage.limit - usage.used)
            .map_err(index_error)?;
        assert_eq!(memory.usage().used, usage.limit);
        assert!(response.idempotent_replay);
        assert_eq!(
            (&response.id, response.commit_seq, &response.trace_id),
            (
                &competitor.response.id,
                competitor.response.commit_seq,
                &competitor.response.trace_id
            )
        );
        assert_ne!(response.trace_id, competitor.old_trace);
        eprintln!(
            "reclaim actual-WAL-window cached_commit={} original_candidates={} original_expired={}",
            response.commit_seq,
            work.remaining_candidates(),
            work.deadline().check().is_err()
        );
        let replayed = capture_held_replay(&inner, id, response, work, &store, claims)?;
        drop(inner);
        drop(competitor);
        Ok(replayed)
    }
}
