//! Content-sync facts for private Control; directory responsibility is pending.
use std::fs::Metadata;
use std::path::Path;
use std::sync::Arc;

use cognivium_common::SharedMemoryBudget;
use cognivium_envelope_crypto::ObjectIdentity;

use crate::encrypted_manifest::files::AdmittedControlPair;
use crate::physical_metrics::PhysicalMetrics;
use crate::publisher::FileSyncReceipt;

#[derive(Debug)]
pub(crate) struct PreparedDataOutput {
    synced: FileSyncReceipt,
    origin: Arc<PhysicalMetrics>,
    account: SharedMemoryBudget,
    identity: ObjectIdentity,
    digest: [u8; 32],
    path: [u8; 32],
    control_pair: Option<AdmittedControlPair>,
}

// Existing paid metadata envelopes provide 4096 B per file/copy. These proofs
// have no separately allocated buffers; history's Vec slots fit that envelope.
const _: () = assert!(std::mem::size_of::<PreparedDataOutput>() <= 512);

impl PreparedDataOutput {
    pub(super) fn new(
        synced: FileSyncReceipt,
        origin: Arc<PhysicalMetrics>,
        account: SharedMemoryBudget,
        identity: ObjectIdentity,
        digest: [u8; 32],
        path: &Path,
    ) -> Self {
        Self {
            synced,
            origin,
            account,
            identity,
            digest,
            path: path_digest(path),
            control_pair: None,
        }
    }

    pub(super) fn with_control_pair(mut self, admitted: Option<AdmittedControlPair>) -> Self {
        self.control_pair = admitted;
        self
    }

    pub(crate) fn control_pair_admitted(&self) -> bool {
        self.control_pair.is_some()
    }

    pub(crate) fn matches(
        &self,
        origin: &Arc<PhysicalMetrics>,
        account: &SharedMemoryBudget,
        path: &Path,
        identity: ObjectIdentity,
        digest: [u8; 32],
        metadata: &Metadata,
    ) -> bool {
        Arc::ptr_eq(&self.origin, origin)
            && self.account.shares_account(account)
            && self.identity == identity
            && self.digest == digest
            && self.path == path_digest(path)
            && self.synced.matches(metadata)
    }
}

fn path_digest(path: &Path) -> [u8; 32] {
    *blake3::hash(path.as_os_str().as_encoded_bytes()).as_bytes()
}

#[derive(Clone, Copy, Default)]
pub(crate) struct PreparedDataOutputs<'a> {
    start: usize,
    outputs: &'a [PreparedDataOutput],
}

impl<'a> PreparedDataOutputs<'a> {
    pub(crate) fn new(start: usize, outputs: &'a [PreparedDataOutput]) -> Self {
        Self { start, outputs }
    }

    pub(crate) fn single(index: usize, output: &'a PreparedDataOutput) -> Self {
        Self::new(index, std::slice::from_ref(output))
    }

    pub(crate) fn get(self, index: usize) -> Option<&'a PreparedDataOutput> {
        self.outputs.get(index.checked_sub(self.start)?)
    }
}

#[cfg(test)]
mod tests;
