//! Volatile maintenance tasks are scoped to a durable active generation.
use super::*;

impl PendingRebuild {
    pub(super) fn observed(
        generation: Generation,
        trigger_seq: u64,
        epoch: u64,
        reason_code: String,
    ) -> Self {
        Self {
            generation,
            epoch,
            trigger_seq,
            reason_code,
            attempts: 0,
            status: IndexHealthStatus::RebuildPending,
            next_retry_at: 0,
        }
    }

    pub(super) fn observe(&mut self, observed: &Self) {
        if self.generation != observed.generation || self.trigger_seq != observed.trigger_seq {
            *self = observed.clone();
            return;
        }
        // Catalog commits can re-report the same stale watermark. Once
        // attempted, only the scheduler owns its failure and retry state.
        if self.attempts == 0 && self.status == IndexHealthStatus::RebuildPending {
            self.reason_code.clone_from(&observed.reason_code);
        }
    }

    pub(super) fn is_current_attempt(&self, ticket: &Self) -> bool {
        self.generation == ticket.generation
            && self.epoch == ticket.epoch
            && self.trigger_seq == ticket.trigger_seq
            && self.attempts == ticket.attempts
            && self.status == IndexHealthStatus::Rebuilding
    }
}

impl Database {
    /// Caller retains the existing commit gate through durable activation, installation
    /// and queue reconciliation. Fallback installation deliberately does not call this.
    pub(super) fn complete_index_activation(
        &self,
        index_id: &IndexId,
        index: Arc<dyn MutableIndex>,
        commit_seq: u64,
    ) -> Result<()> {
        let state = self.state.read().map_err(lock_error)?;
        let active = state
            .catalog
            .index_catalog
            .active(index_id)
            .map_err(index_error)?
            .ok_or_else(|| {
                Error::Conflict("activated index has no durable catalog entry".into())
            })?;
        if state.commit_seq != commit_seq
            || &active.descriptor != index.descriptor()
            || index.watermark().delta_seq.0 != commit_seq
        {
            return Err(Error::Conflict(
                "activated runtime differs from its durable frontier".into(),
            ));
        }
        let stale = index.stale_since();
        if stale.is_some_and(|trigger| trigger.0 > commit_seq) {
            return Err(Error::Conflict(
                "activated stale trigger exceeds the durable frontier".into(),
            ));
        }
        let generation = index.descriptor().generation;
        self.set_active_index(index_id, index)?;
        let mut queue = self.rebuild_queue.lock().map_err(lock_error)?;
        if let Some(trigger) = stale {
            queue.insert(
                index_id.clone(),
                PendingRebuild::observed(
                    generation,
                    trigger.0,
                    commit_seq,
                    format!("GRAPH_ANALYTICS_STALE_AT_{}", trigger.0),
                ),
            );
        } else {
            queue.remove(index_id);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_observation_refreshes_only_an_unattempted_reason() {
        let mut pending = PendingRebuild::observed(Generation(2), 4, 4, "initial".into());
        pending.observe(&PendingRebuild::observed(
            Generation(2),
            4,
            5,
            "stale".into(),
        ));
        assert_eq!(pending.reason_code, "stale");
        assert_eq!(pending.epoch, 4);
        assert_eq!(pending.next_retry_at, 0);
        assert_eq!(pending.attempts, 0);
    }

    #[test]
    fn repeated_stale_observation_preserves_retry_deadline_and_failure() {
        let mut pending = PendingRebuild::observed(Generation(2), 4, 4, "stale".into());
        pending.attempts = 3;
        pending.next_retry_at = 9_000;
        pending.reason_code = "CAPACITY".into();
        for epoch in 5..105 {
            pending.observe(&PendingRebuild::observed(
                Generation(2),
                4,
                epoch,
                "stale".into(),
            ));
        }
        assert_eq!(pending.next_retry_at, 9_000);
        assert_eq!(pending.status, IndexHealthStatus::RebuildPending);
        assert_eq!(pending.attempts, 3);
        assert_eq!(pending.epoch, 4);
        assert_eq!(pending.reason_code, "CAPACITY");
    }

    #[test]
    fn only_new_work_reopens_a_blocked_rebuild() {
        let mut pending = PendingRebuild::observed(Generation(2), 4, 4, "invalid".into());
        pending.status = IndexHealthStatus::Blocked;
        pending.attempts = 1;
        pending.observe(&PendingRebuild::observed(
            Generation(2),
            4,
            7,
            "stale".into(),
        ));
        assert_eq!(pending.status, IndexHealthStatus::Blocked);
        assert_eq!(pending.reason_code, "invalid");
        for observation in [
            PendingRebuild::observed(Generation(3), 4, 8, "new generation".into()),
            PendingRebuild::observed(Generation(2), 5, 8, "new trigger".into()),
        ] {
            let mut next = pending.clone();
            next.observe(&observation);
            assert_eq!(next.epoch, 8);
            assert_eq!(next.attempts, 0);
            assert_eq!(next.status, IndexHealthStatus::RebuildPending);
            assert_eq!(next.reason_code, observation.reason_code);
        }
    }

    #[test]
    fn observed_generation_and_attempt_bind_task_completion() {
        let mut pending = PendingRebuild::observed(Generation(2), 4, 4, "stale".into());
        pending.status = IndexHealthStatus::Rebuilding;
        pending.attempts = 1;
        let ticket = pending.clone();
        pending.observe(&PendingRebuild::observed(
            Generation(2),
            4,
            4,
            "stale".into(),
        ));
        assert!(pending.is_current_attempt(&ticket));
        assert_eq!(pending.status, IndexHealthStatus::Rebuilding);
        for drift in 0..5 {
            let mut changed = pending.clone();
            match drift {
                0 => changed.generation = Generation(3),
                1 => changed.trigger_seq = 5,
                2 => changed.attempts = 2,
                3 => changed.epoch = 8, // same generation/trigger after a durable rollback
                _ => changed.status = IndexHealthStatus::RebuildPending,
            }
            assert!(!changed.is_current_attempt(&ticket));
        }
        for observation in [
            PendingRebuild::observed(Generation(3), 4, 8, "new generation".into()),
            PendingRebuild::observed(Generation(2), 5, 5, "new trigger".into()),
        ] {
            let mut changed = pending.clone();
            changed.observe(&observation);
            assert!(!changed.is_current_attempt(&ticket));
            assert_eq!(changed.attempts, 0);
            assert_eq!(changed.status, IndexHealthStatus::RebuildPending);
        }
    }
}
