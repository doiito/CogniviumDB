//! Local prepared rotation and the original durable append uncertainty boundary.

use super::*;

/// Root-bound Retention uses exactly the existing prepared append boundary.
#[cfg(unix)]
pub(in crate::engine) fn append_root_bound_payload(
    wal: &mut EncryptedWalRuntime,
    payload: &[u8],
    ready: Option<Box<cognivium_wal::AuthenticatedEncryptedWalFreeze>>,
    deadline: Deadline,
) -> Result<()> {
    append_original(
        wal,
        payload,
        WalAppend::Local {
            ready,
            deadline: Some(deadline),
        },
    )?;
    Ok(())
}

pub(super) enum WalAppend {
    Automatic,
    Local {
        ready: Option<Box<cognivium_wal::AuthenticatedEncryptedWalFreeze>>,
        deadline: Option<Deadline>,
    },
    Persisted(u64),
    Consumed,
}

impl EncryptedCommitCoordinator {
    pub(super) fn append_wal(
        &mut self,
        wal_owner: &mut EncryptedWalRuntime,
        payload: &[u8],
        mode: WalAppend,
    ) -> Result<u64> {
        let result = append_original(wal_owner, payload, mode);
        self.record_external_wal_error(result)
    }

    pub(in crate::engine) fn record_external_wal_error<T>(
        &mut self,
        result: Result<T>,
    ) -> Result<T> {
        result.map_err(|error| match error {
            Error::RecoveryRequired { code, message } => self.fence(&code, message),
            error => error,
        })
    }
}

impl<C, D, O> PreparedCommit<C, D, O> {
    /// Private mechanics shared by explicitly supported typed contracts. The
    /// original admitted Storage permit and move-only append mode are required.
    pub(super) fn persist_wal_admission(
        &mut self,
        wal: &mut EncryptedWalRuntime,
        refusal: &'static str,
    ) -> Result<()> {
        if !matches!(self.admission.storage, PreparedStorage::Admitted(_))
            || !matches!(self.admission.wal_append, WalAppend::Local { .. })
        {
            return Err(Error::Conflict(refusal.into()));
        }
        if let Some(delta) = &self.admission.retention_delta {
            delta.require_prepared()?;
        }
        let mode = std::mem::replace(&mut self.admission.wal_append, WalAppend::Consumed);
        let seq = append_original(wal, &self.admission.payload, mode)?;
        if seq != self.admission.commit_seq {
            return Err(Error::RecoveryRequired {
                code: "ENCRYPTED_COMMIT_WAL_SEQUENCE".into(),
                message: "encrypted WAL returned a different commit sequence".into(),
            });
        }
        self.admission.wal_append = WalAppend::Persisted(seq);
        if let Some(delta) = &mut self.admission.retention_delta {
            delta.mark_durable(&self.record)?;
        }
        Ok(())
    }
}

/// Same physical order and uncertainty classification, independent of Engine.
pub(super) fn append_original(
    wal_owner: &mut EncryptedWalRuntime,
    payload: &[u8],
    mode: WalAppend,
) -> Result<u64> {
    let original_head = wal_owner.head();
    let append_result = match mode {
        WalAppend::Persisted(seq) => return Ok(seq),
        WalAppend::Consumed => {
            return Err(recovery(
                "ENCRYPTED_COMMIT_WAL_APPEND",
                "original WAL append has already been consumed".into(),
            ));
        }
        WalAppend::Automatic => wal_owner.append(payload),
        WalAppend::Local { ready, deadline } => {
            if let Some(deadline) = deadline {
                deadline.check().map_err(|_| Error::DeadlineExceeded)?;
            }
            let result = if let Some(ready) = ready {
                match wal_owner.rotate_for_authenticated_append(*ready, payload, deadline) {
                    Ok(admitted) => admitted.append(),
                    Err(error) => {
                        if wal_owner.is_fenced() {
                            return Err(recovery(
                                "ENCRYPTED_COMMIT_WAL_ROTATION",
                                format!(
                                    "encrypted WAL rotation requires recovery: {}: {}",
                                    error.code, error.message
                                ),
                            ));
                        }
                        return Err(crate::wal::map_error(error));
                    }
                }
            } else if let Some(deadline) = deadline {
                wal_owner.append_without_rotation_until(payload, deadline)
            } else {
                wal_owner.append_without_rotation(payload)
            };
            match result {
                Err(error) if error.code == "DEADLINE_EXCEEDED" && !wal_owner.is_fenced() => {
                    return Err(Error::DeadlineExceeded);
                }
                Err(error) if error.code == "WAL_ROTATION_REQUIRED" => {
                    return Err(Error::Backpressure {
                        code: error.code,
                        message: error.message,
                    });
                }
                result => result,
            }
        }
    };
    append_result.map_err(|error| {
        // Capacity and device-queue refusals precede sealer use when the writer is healthy.
        if matches!(
            error.code.as_str(),
            "DEVICE_CAPACITY" | "IO_ADMISSION_TIMEOUT"
        ) && !wal_owner.is_fenced()
            && wal_owner.head() == original_head
        {
            return crate::wal::map_error(error);
        }
        recovery(
            "ENCRYPTED_COMMIT_WAL_APPEND",
            format!(
                "encrypted WAL append is uncertain: {}: {}",
                error.code, error.message
            ),
        )
    })
}

fn recovery(code: &str, message: String) -> Error {
    Error::RecoveryRequired {
        code: code.into(),
        message,
    }
}
