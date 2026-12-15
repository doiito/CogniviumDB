use super::*;

impl ActiveRetentionRuntime {
    /// Caller holds the database commit guard and shared expensive permit.
    /// Takes only an observed-prefix certificate, never a raw/open candidate.
    pub(in crate::engine) fn install_refreshed(
        &self,
        certified: &mut Option<
            crate::engine::retention_runtime::candidate::CertifiedRetentionRefresh,
        >,
    ) -> Result<RetiredRetentionHandle> {
        let candidate = &certified
            .as_ref()
            .ok_or_else(|| {
                Error::Conflict("retention refresh certificate was already consumed".into())
            })?
            .candidate;
        let mut state = self.write()?;
        if state.commit.is_some()
            || state.fenced_code.is_some()
            || state.opening.is_some()
            || state.installed.as_ref().is_some_and(|old| {
                old.catalog_record != candidate.catalog_record
                    || old.durable_head > candidate.durable_head
                    || old.provider.watermark().delta_seq != old.durable_head
            })
        {
            return Err(Error::CodedConflict {
                code: "RETENTION_CATCH_UP_INSTALL".into(),
                message: "retention refresh cannot replace the expected healthy runtime".into(),
            });
        }
        let old = state.installed.replace(InstalledRetention::from_candidate(
            certified
                .take()
                .expect("validated refresh certificate")
                .candidate,
        ));
        state.last_error_code = None;
        state.abandoned_open = false;
        drop(state);
        Ok(RetiredRetentionHandle { _installed: old })
    }
}
