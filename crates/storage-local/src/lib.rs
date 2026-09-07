#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::RwLock;

use cognivium_common::{Digest, Result, StableError};
use cognivium_storage_api::{
    Checkpoint, CommitReceipt, MutationBatch, MutationOperation, PreparedWrite, SnapshotReader,
    StorageEngine,
};
use cognivium_types::{CommitSeq, ResourceId};
use serde::{Deserialize, Serialize};

const MAGIC: &str = "COGNIVIUM-BASE-1";
const MAX_PAYLOAD: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Version {
    commit_seq: CommitSeq,
    type_url: String,
    schema_version: u32,
    operation: MutationOperation,
    payload: Vec<u8>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct State {
    head: CommitSeq,
    versions: BTreeMap<ResourceId, Vec<Version>>,
}

#[derive(Debug, Serialize, Deserialize)]
struct Segment {
    magic: String,
    commit_seq: CommitSeq,
    versions: BTreeMap<ResourceId, Vec<Version>>,
}

#[derive(Debug, Serialize, Deserialize)]
struct Manifest {
    format_version: u16,
    generation: u64,
    commit_seq: CommitSeq,
    segment: String,
    bytes: u64,
    digest: Digest,
    crc32: u32,
}

#[derive(Debug)]
pub struct LocalStorage {
    directory: PathBuf,
    state: RwLock<State>,
    generation: RwLock<u64>,
}

impl LocalStorage {
    pub fn open(database_dir: &Path) -> Result<Self> {
        let directory = database_dir.join("base");
        fs::create_dir_all(&directory).map_err(io_error)?;
        let manifest_path = directory.join("MANIFEST.json");
        let (state, generation) = if manifest_path.exists() {
            let manifest: Manifest =
                serde_json::from_slice(&fs::read(&manifest_path).map_err(io_error)?)
                    .map_err(json_error)?;
            if manifest.format_version != 1 {
                return Err(StableError::new(
                    "INCOMPATIBLE_FORMAT",
                    "unsupported storage manifest",
                ));
            }
            let bytes = fs::read(directory.join(&manifest.segment)).map_err(io_error)?;
            if bytes.len() as u64 != manifest.bytes
                || Digest::blake3(&bytes) != manifest.digest
                || crc32fast::hash(&bytes) != manifest.crc32
            {
                return Err(StableError::new(
                    "STORAGE_CORRUPT",
                    "checkpoint size or checksum mismatch",
                ));
            }
            let segment: Segment = serde_json::from_slice(&bytes).map_err(json_error)?;
            if segment.magic != MAGIC || segment.commit_seq != manifest.commit_seq {
                return Err(StableError::new(
                    "STORAGE_CORRUPT",
                    "checkpoint header does not match manifest",
                ));
            }
            (
                State {
                    head: segment.commit_seq,
                    versions: segment.versions,
                },
                manifest.generation,
            )
        } else {
            (State::default(), 0)
        };
        Ok(Self {
            directory,
            state: RwLock::new(state),
            generation: RwLock::new(generation),
        })
    }

    pub fn head(&self) -> Result<CommitSeq> {
        Ok(self.read_state()?.head)
    }

    pub fn backup_files(&self) -> Result<Vec<PathBuf>> {
        let manifest_path = self.directory.join("MANIFEST.json");
        if !manifest_path.exists() {
            return Ok(Vec::new());
        }
        let manifest: Manifest =
            serde_json::from_slice(&fs::read(&manifest_path).map_err(io_error)?)
                .map_err(json_error)?;
        Ok(vec![manifest_path, self.directory.join(manifest.segment)])
    }

    fn read_state(&self) -> Result<std::sync::RwLockReadGuard<'_, State>> {
        self.state
            .read()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage read lock poisoned"))
    }
}

#[derive(Debug, Clone)]
struct Prepared {
    batch: MutationBatch,
}

impl PreparedWrite for Prepared {
    fn mutation_count(&self) -> usize {
        self.batch.mutations.len()
    }

    fn mutations(&self) -> &MutationBatch {
        &self.batch
    }
}

#[derive(Debug)]
struct LocalSnapshot {
    seq: CommitSeq,
    versions: BTreeMap<ResourceId, Vec<Version>>,
}

impl SnapshotReader for LocalSnapshot {
    fn get(&self, id: &ResourceId) -> Result<Option<Vec<u8>>> {
        Ok(self.versions.get(id).and_then(|versions| {
            versions
                .iter()
                .rev()
                .find(|version| version.commit_seq <= self.seq)
                .and_then(|version| {
                    (version.operation == MutationOperation::Put).then(|| version.payload.clone())
                })
        }))
    }

    fn scan_type(&self, type_url: &str) -> Result<Vec<(ResourceId, Vec<u8>)>> {
        Ok(self
            .versions
            .iter()
            .filter_map(|(id, versions)| {
                versions
                    .iter()
                    .rev()
                    .find(|version| version.commit_seq <= self.seq)
                    .filter(|version| {
                        version.operation == MutationOperation::Put && version.type_url == type_url
                    })
                    .map(|version| (id.clone(), version.payload.clone()))
            })
            .collect())
    }
}

impl StorageEngine for LocalStorage {
    fn snapshot(&self, seq: CommitSeq) -> Result<Box<dyn SnapshotReader>> {
        let state = self.read_state()?;
        if seq > state.head {
            return Err(StableError::new(
                "SNAPSHOT_TOO_NEW",
                "snapshot is newer than storage head",
            ));
        }
        Ok(Box::new(LocalSnapshot {
            seq,
            versions: state.versions.clone(),
        }))
    }

    fn prepare(&self, batch: &MutationBatch) -> Result<Box<dyn PreparedWrite>> {
        for mutation in &batch.mutations {
            if mutation.type_url.trim().is_empty()
                || mutation.schema_version == 0
                || mutation.payload.len() > MAX_PAYLOAD
            {
                return Err(StableError::new(
                    "INVALID_MUTATION",
                    "mutation type, schema version or payload is invalid",
                ));
            }
        }
        Ok(Box::new(Prepared {
            batch: batch.clone(),
        }))
    }

    fn publish(&self, write: Box<dyn PreparedWrite>, receipt: CommitReceipt) -> Result<()> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?;
        if receipt.commit_seq != CommitSeq(state.head.0 + 1) {
            return Err(StableError::new(
                "COMMIT_SEQUENCE_GAP",
                "storage publish sequence is not contiguous",
            ));
        }
        for mutation in &write.mutations().mutations {
            state
                .versions
                .entry(mutation.resource_id.clone())
                .or_default()
                .push(Version {
                    commit_seq: receipt.commit_seq,
                    type_url: mutation.type_url.clone(),
                    schema_version: mutation.schema_version,
                    operation: mutation.operation,
                    payload: mutation.payload.clone(),
                });
        }
        state.head = receipt.commit_seq;
        Ok(())
    }

    fn checkpoint(&self, target: CommitSeq) -> Result<Checkpoint> {
        let state = self.read_state()?;
        if target > state.head {
            return Err(StableError::new(
                "SNAPSHOT_TOO_NEW",
                "checkpoint target is newer than storage head",
            ));
        }
        let versions = state
            .versions
            .iter()
            .filter_map(|(id, versions)| {
                let retained: Vec<_> = versions
                    .iter()
                    .filter(|version| version.commit_seq <= target)
                    .cloned()
                    .collect();
                (!retained.is_empty()).then(|| (id.clone(), retained))
            })
            .collect();
        drop(state);
        let mut generation = self
            .generation
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "generation lock poisoned"))?;
        *generation += 1;
        let segment = Segment {
            magic: MAGIC.into(),
            commit_seq: target,
            versions,
        };
        let bytes = serde_json::to_vec(&segment).map_err(json_error)?;
        let digest = Digest::blake3(&bytes);
        let name = format!("CHECKPOINT-{:06}.segment", *generation);
        publish_file(&self.directory, &name, &bytes)?;
        let manifest = Manifest {
            format_version: 1,
            generation: *generation,
            commit_seq: target,
            segment: name,
            bytes: bytes.len() as u64,
            digest: digest.clone(),
            crc32: crc32fast::hash(&bytes),
        };
        let manifest_bytes = serde_json::to_vec_pretty(&manifest).map_err(json_error)?;
        publish_file(&self.directory, "MANIFEST.json", &manifest_bytes)?;
        Ok(Checkpoint {
            commit_seq: target,
            manifest_digest: digest,
        })
    }
}

fn publish_file(directory: &Path, name: &str, bytes: &[u8]) -> Result<()> {
    let final_path = directory.join(name);
    let temporary = directory.join(format!("{name}.tmp"));
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temporary)
        .map_err(io_error)?;
    file.write_all(bytes).map_err(io_error)?;
    file.sync_all().map_err(io_error)?;
    fs::rename(temporary, final_path).map_err(io_error)?;
    OpenOptions::new()
        .read(true)
        .open(directory)
        .map_err(io_error)?
        .sync_all()
        .map_err(io_error)
}

fn io_error(error: std::io::Error) -> StableError {
    StableError::new("IO_ERROR", error.to_string())
}

fn json_error(error: serde_json::Error) -> StableError {
    StableError::new("SERIALIZATION_ERROR", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_storage_api::{Mutation, MutationBatch};

    #[test]
    fn contract_preserves_snapshots_delete_and_checkpoint_reopen() {
        let directory = tempfile::tempdir().unwrap();
        let storage = LocalStorage::open(directory.path()).unwrap();
        let id = ResourceId::parse("resource-1").unwrap();
        for (seq, operation, payload) in [
            (1, MutationOperation::Put, b"v1".to_vec()),
            (2, MutationOperation::Put, b"v2".to_vec()),
            (3, MutationOperation::Delete, Vec::new()),
        ] {
            let batch = MutationBatch {
                mutations: vec![Mutation {
                    resource_id: id.clone(),
                    type_url: "cognivium.test".into(),
                    schema_version: 1,
                    operation,
                    payload,
                }],
            };
            let prepared = storage.prepare(&batch).unwrap();
            storage
                .publish(
                    prepared,
                    CommitReceipt {
                        commit_seq: CommitSeq(seq),
                        durable_lsn: seq,
                    },
                )
                .unwrap();
        }
        assert_eq!(
            storage.snapshot(CommitSeq(1)).unwrap().get(&id).unwrap(),
            Some(b"v1".to_vec())
        );
        assert_eq!(
            storage.snapshot(CommitSeq(2)).unwrap().get(&id).unwrap(),
            Some(b"v2".to_vec())
        );
        assert_eq!(
            storage.snapshot(CommitSeq(3)).unwrap().get(&id).unwrap(),
            None
        );
        storage.checkpoint(CommitSeq(3)).unwrap();
        drop(storage);
        let reopened = LocalStorage::open(directory.path()).unwrap();
        assert_eq!(reopened.head().unwrap(), CommitSeq(3));
        assert_eq!(
            reopened.snapshot(CommitSeq(1)).unwrap().get(&id).unwrap(),
            Some(b"v1".to_vec())
        );
    }
}
