use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use cognivium_common::Result;

use crate::authority_progress::AuthorityProgress;
use crate::error::{corrupt, io, limit};
use crate::{SoakPlan, WorkloadPlan};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DirectoryStamp {
    pub(crate) device: u64,
    pub(crate) inode: u64,
    pub(crate) length: u64,
    pub(crate) modified_seconds: u64,
    pub(crate) modified_nanoseconds: u64,
    pub(crate) changed_seconds: u64,
    pub(crate) changed_nanoseconds: u64,
}

impl DirectoryStamp {
    pub(crate) fn capture(path: &Path, context: &str) -> Result<Self> {
        let metadata = fs::symlink_metadata(path).map_err(|error| io(context, error))?;
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return Err(corrupt(format!("{context} is not a real directory")));
        }
        let modified_seconds = u64::try_from(metadata.mtime())
            .map_err(|_| corrupt(format!("{context} has a pre-epoch modification time")))?;
        let modified_nanoseconds = u64::try_from(metadata.mtime_nsec())
            .map_err(|_| corrupt(format!("{context} modification nanoseconds are invalid")))?;
        let changed_seconds = u64::try_from(metadata.ctime())
            .map_err(|_| corrupt(format!("{context} has a pre-epoch change time")))?;
        let changed_nanoseconds = u64::try_from(metadata.ctime_nsec())
            .map_err(|_| corrupt(format!("{context} change nanoseconds are invalid")))?;
        let value = Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            length: metadata.len(),
            modified_seconds,
            modified_nanoseconds,
            changed_seconds,
            changed_nanoseconds,
        };
        value.validate()?;
        Ok(value)
    }

    pub(crate) fn validate(self) -> Result<()> {
        if self.device == 0
            || self.inode == 0
            || self.modified_nanoseconds >= 1_000_000_000
            || self.changed_nanoseconds >= 1_000_000_000
        {
            return Err(corrupt("soak authority directory stamp is noncanonical"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AuthorityState {
    pub(crate) run_id: [u8; 16],
    pub(crate) plan_digest: [u8; 32],
    pub(crate) workload_digest: [u8; 32],
    pub(crate) generation: u64,
    pub(crate) previous_state_digest: [u8; 32],
    pub(crate) progress: AuthorityProgress,
    pub(crate) events_stamp: DirectoryStamp,
    pub(crate) diagnostics_stamp: DirectoryStamp,
}

impl AuthorityState {
    pub(crate) fn new(
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        generation: u64,
        previous_state_digest: [u8; 32],
        progress: AuthorityProgress,
        events_stamp: DirectoryStamp,
        diagnostics_stamp: DirectoryStamp,
    ) -> Result<Self> {
        let value = Self {
            run_id: plan.run_id,
            plan_digest: plan.digest()?,
            workload_digest: workload.digest()?,
            generation,
            previous_state_digest,
            progress,
            events_stamp,
            diagnostics_stamp,
        };
        value.validate(plan, workload)?;
        Ok(value)
    }

    pub(crate) fn validate(&self, plan: &SoakPlan, workload: &WorkloadPlan) -> Result<()> {
        if self.run_id != plan.run_id
            || self.plan_digest != plan.digest()?
            || self.workload_digest != workload.digest()?
            || (self.generation == 0) != (self.previous_state_digest == [0; 32])
        {
            return Err(corrupt("soak authority state binding is invalid"));
        }
        self.progress.validate(plan)?;
        self.events_stamp.validate()?;
        self.diagnostics_stamp.validate()?;
        Ok(())
    }

    pub(crate) fn successor(
        &self,
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        previous_state_digest: [u8; 32],
        progress: AuthorityProgress,
        events_stamp: DirectoryStamp,
        diagnostics_stamp: DirectoryStamp,
    ) -> Result<Self> {
        let generation = self
            .generation
            .checked_add(1)
            .ok_or_else(|| limit("soak authority state generation overflows"))?;
        Self::new(
            plan,
            workload,
            generation,
            previous_state_digest,
            progress,
            events_stamp,
            diagnostics_stamp,
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct VerifiedAuthorityState {
    pub(crate) state: AuthorityState,
    pub(crate) digest: [u8; 32],
}
