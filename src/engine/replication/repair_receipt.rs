use cognivium_common::Digest;
use cognivium_replication_local::{
    GenerationRepairSemanticReceipt, GenerationRepairWorkspaceProgress,
};
use serde::Serialize;

use super::repair_resource::ManagedReplicaRepairResourceReceipt;
use super::*;

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum ManagedReplicaRepairReceipt {
    AlreadyCurrent {
        head: u64,
        generation_name: String,
        generation_digest: Digest,
        receiver_state_digest: Digest,
        resources: Box<ManagedReplicaRepairResourceReceipt>,
    },
    Published(Box<ManagedReplicaRepairPublishedReceipt>),
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ManagedReplicaRepairPublishedReceipt {
    pub previous_head: u64,
    pub installed_head: u64,
    pub previous_generation_name: String,
    pub installed_generation_name: String,
    pub basis_generation_digest: Digest,
    pub source_generation_digest: Digest,
    pub source_receiver_state_digest: Digest,
    pub planning_session_digest: Digest,
    pub logical_plan_digest: Digest,
    pub execution_digest: Digest,
    pub resumed_workspace: bool,
    pub progress_before: GenerationRepairWorkspaceProgress,
    pub progress_after_execution: GenerationRepairWorkspaceProgress,
    pub execution_steps: u64,
    pub file_steps: u64,
    pub range_steps: u64,
    pub step_payload_bytes: u64,
    pub planned_candidate_files: u64,
    pub planned_patch_files: u64,
    pub planned_source_sidecar_bytes: u64,
    pub planned_compared_nodes: u64,
    pub planned_ranges: u64,
    pub planned_differing_leaves: u64,
    pub admitted_resident_bytes: usize,
    pub admitted_capacity_bytes: u64,
    pub device_read_upper_bound: u64,
    pub device_write_upper_bound: u64,
    pub semantic_receipt: GenerationRepairSemanticReceipt,
    pub publication_journal_digest: Digest,
    pub publication_journal_sequence: u64,
    pub publication_audit_digest: Digest,
    pub publication_audit_sequence: u64,
    pub resources: ManagedReplicaRepairResourceReceipt,
}

#[derive(Default)]
pub(super) struct RepairStepCounters {
    pub(super) steps: u64,
    pub(super) files: u64,
    pub(super) ranges: u64,
    pub(super) payload_bytes: u64,
}

impl RepairStepCounters {
    pub(super) fn record_file(&mut self, bytes: u64) -> Result<()> {
        self.steps = checked_increment(self.steps, "repair execution step")?;
        self.files = checked_increment(self.files, "repair file step")?;
        self.payload_bytes = checked_add(self.payload_bytes, bytes, "repair step payload")?;
        Ok(())
    }

    pub(super) fn record_range(&mut self, bytes: u64) -> Result<()> {
        self.steps = checked_increment(self.steps, "repair execution step")?;
        self.ranges = checked_increment(self.ranges, "repair range step")?;
        self.payload_bytes = checked_add(self.payload_bytes, bytes, "repair step payload")?;
        Ok(())
    }
}

fn checked_increment(value: u64, label: &str) -> Result<u64> {
    checked_add(value, 1, label)
}

fn checked_add(left: u64, right: u64, label: &str) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| Error::InvalidInput(format!("{label} overflows")))
}
