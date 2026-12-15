use cognivium_common::{
    Digest, Result, StableError,
    publication::{RecoveryFence, RecoveryStatus},
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentDescriptor {
    pub id: u64,
    #[serde(default = "legacy_version")]
    pub frame_version: u16,
    pub first_commit_seq: u64,
    pub last_commit_seq: u64,
    pub bytes: u64,
    pub digest: Digest,
    pub previous_digest: Option<Digest>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalManifest {
    pub format_version: u16,
    pub generation: u64,
    pub sealed: Vec<SegmentDescriptor>,
    pub current_segment_id: u64,
    #[serde(default = "legacy_version")]
    pub current_frame_version: u16,
    pub current_first_commit_seq: u64,
    pub durable_head: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_anchor: Option<WalRetentionAnchor>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WalRetentionAnchor {
    pub commit_seq: u64,
    pub provider: String,
    pub artifact_path: String,
    pub artifact_format_version: u16,
    pub artifact_bytes: u64,
    pub artifact_digest: Digest,
    pub first_commit_seq: u64,
    pub last_commit_seq: u64,
    pub record_count: u64,
    pub provider_descriptor: serde_json::Value,
}

const fn legacy_version() -> u16 {
    1
}

impl WalManifest {
    pub(crate) fn empty() -> Self {
        Self {
            format_version: 2,
            generation: 1,
            sealed: Vec::new(),
            current_segment_id: 1,
            current_frame_version: 2,
            current_first_commit_seq: 1,
            durable_head: 0,
            retention_anchor: None,
        }
    }
}

#[derive(Debug)]
pub struct RecoveredFrame {
    pub segment_id: u64,
    pub format_version: u16,
    pub commit_seq: u64,
    pub offset: u64,
    pub payload: Vec<u8>,
    pub(crate) _memory: Option<cognivium_common::MemoryReservation>,
}

impl RecoveredFrame {
    /// Extend and split this frame's actual recovery account before an adapter
    /// allocates a decoded representation. The new owner preserves all ancestors.
    pub fn take_decoder_memory(
        &mut self,
        bytes: usize,
    ) -> cognivium_common::Result<cognivium_common::MemoryReservation> {
        let memory = self._memory.as_mut().ok_or_else(|| {
            cognivium_common::StableError::new(
                "WAL_MEMORY_OWNER_REQUIRED",
                "decoded frame requires its recovery memory owner",
            )
        })?;
        memory.grow(bytes)?;
        memory.split_off(bytes)
    }
}

#[derive(Debug)]
pub struct WalInspection {
    pub manifest: WalManifest,
    pub frames: Vec<RecoveredFrame>,
    pub recovered_head: u64,
    pub valid_current_bytes: u64,
    pub observed_current_bytes: u64,
    pub namespace: crate::WalNamespaceSnapshot,
    pub recovery_memory: crate::WalRecoveryMemorySnapshot,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalRetentionPublication {
    pub anchor: WalRetentionAnchor,
    pub retired_segments: Vec<std::path::PathBuf>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct WalReclaimReport {
    pub deleted_segments: u64,
    pub deleted_temporaries: u64,
    pub deleted_bytes: u64,
    pub pending_segments: u64,
    pub pending_temporaries: u64,
    pub directory_sync_pending: bool,
    pub last_error_code: Option<String>,
}

/// Lock-independent, read-only view of this writer's sticky health.
#[derive(Debug, Clone, Default)]
pub struct WalHealth {
    pub(crate) fence: Arc<RecoveryFence>,
}

impl WalHealth {
    pub fn is_healthy(&self) -> bool {
        self.fence.is_healthy()
    }
    pub fn status(&self) -> RecoveryStatus {
        self.fence.status()
    }
    pub fn ensure_healthy(&self) -> Result<()> {
        if self.is_healthy() {
            Ok(())
        } else {
            Err(recovery_required(
                "WAL I/O outcome requires repair and reopen",
            ))
        }
    }
    pub(crate) fn map_error(&self, error: StableError) -> StableError {
        if self.is_healthy() {
            error
        } else {
            recovery_required(error.message)
        }
    }
}

pub(crate) fn recovery_required(message: impl Into<String>) -> StableError {
    StableError::new("WAL_RECOVERY_REQUIRED", message)
}
pub(crate) fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("WAL_CORRUPT", message)
}
pub(crate) fn read_only_tail(message: impl Into<String>) -> StableError {
    StableError::new("WAL_READ_ONLY_TAIL", message)
}
pub(crate) fn limit(message: impl Into<String>) -> StableError {
    StableError {
        code: "WAL_BACKPRESSURE".into(),
        message: message.into(),
        retryable: true,
    }
}
pub(crate) fn io_error(error: std::io::Error) -> StableError {
    if let Some(stable) = error
        .get_ref()
        .and_then(|source| source.downcast_ref::<StableError>())
    {
        return stable.clone();
    }
    StableError::new("IO_ERROR", error.to_string())
}
