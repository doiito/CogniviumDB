use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use cognivium_client::{QueryAuditReadEntry, QueryAuditReadPage, QueryAuditReadRequest};
use cognivium_file_lock::{FileLockMode, OwnedFileLock};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::ArchiveError;

const VERSION: u16 = 1;
const MAX_META_BYTES: u64 = 1024;
const MAX_HEAD_BYTES: u64 = 1024;
const MAX_BATCH_BYTES: u64 = 32 * 1024 * 1024;
const CHAIN_DOMAIN: &[u8] = b"cognivium.query-audit.archive-chain.v1\0";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ArchiveMeta {
    version: u16,
    source: String,
    tenant: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveHead {
    pub version: u16,
    pub archive_seq: u64,
    pub digest: [u8; 32],
    pub last_source_seq: u64,
}

impl Default for ArchiveHead {
    fn default() -> Self {
        Self {
            version: VERSION,
            archive_seq: 0,
            digest: [0; 32],
            last_source_seq: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BatchPayload {
    pub version: u16,
    pub source: String,
    pub tenant: String,
    pub archive_seq: u64,
    pub after_seq: u64,
    pub through_seq: u64,
    pub last_source_seq: u64,
    pub entries: Vec<QueryAuditReadEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveBatch {
    pub previous_digest: [u8; 32],
    pub payload: BatchPayload,
    pub digest: [u8; 32],
}

#[derive(Debug)]
pub struct VerifiedArchiveBatch {
    pub batch: ArchiveBatch,
    pub bytes: Vec<u8>,
}

#[derive(Debug)]
pub struct ArchiveStore {
    root: PathBuf,
    source: String,
    tenant: String,
    _lock: OwnedFileLock,
    head: ArchiveHead,
    poisoned: bool,
}

impl ArchiveStore {
    pub fn open(root: impl AsRef<Path>, source: &str, tenant: &str) -> Result<Self, ArchiveError> {
        if !valid_identity(source) || !valid_identity(tenant) {
            return Err(ArchiveError::Invalid(
                "archive source or tenant identity is invalid",
            ));
        }
        let root = root.as_ref().to_path_buf();
        match DirBuilder::new().mode(0o700).create(&root) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
        private_directory(&root)?;
        let lock_path = root.join("LOCK");
        let lock_file = match OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&lock_path)
        {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                private_file(&lock_path, MAX_META_BYTES)?;
                OpenOptions::new().read(true).write(true).open(&lock_path)?
            }
            Err(error) => return Err(error.into()),
        };
        private_file(&lock_path, MAX_META_BYTES)?;
        let lock = OwnedFileLock::try_acquire(lock_file, FileLockMode::Exclusive)
            .map_err(|_| ArchiveError::Invalid("archive directory is locked"))?;
        for scratch in ["META.pending", "PENDING", "HEAD.pending"] {
            clear_scratch(&root, scratch)?;
        }
        let meta_path = root.join("META.json");
        if !meta_path.exists() {
            let meta = ArchiveMeta {
                version: VERSION,
                source: source.into(),
                tenant: tenant.into(),
            };
            let bytes = serde_json::to_vec(&meta)?;
            publish_immutable(&root, "META.pending", &meta_path, &bytes)?;
        }
        let meta: ArchiveMeta = read_json(&meta_path, MAX_META_BYTES)?;
        if meta.version != VERSION || meta.source != source || meta.tenant != tenant {
            return Err(ArchiveError::Invalid("archive directory identity differs"));
        }
        let head_path = root.join("HEAD.json");
        let head: ArchiveHead = if head_path.exists() {
            read_json(&head_path, MAX_HEAD_BYTES)?
        } else {
            ArchiveHead::default()
        };
        let mut store = Self {
            root,
            source: source.into(),
            tenant: tenant.into(),
            _lock: lock,
            head,
            poisoned: false,
        };
        store.verify_head()?;
        store.reconcile_one_published_batch()?;
        Ok(store)
    }

    pub fn tenant(&self) -> &str {
        &self.tenant
    }

    pub fn source(&self) -> &str {
        &self.source
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn last_source_seq(&self) -> u64 {
        self.head.last_source_seq
    }

    pub fn head(&self) -> &ArchiveHead {
        &self.head
    }

    /// Reads exact committed bytes and verifies the immediate predecessor.
    pub fn read_verified_batch(&self, seq: u64) -> Result<VerifiedArchiveBatch, ArchiveError> {
        if seq == 0 || seq > self.head.archive_seq {
            return Err(ArchiveError::Invalid("archive batch is not committed"));
        }
        let bytes = read_bounded_bytes(&self.root.join(batch_name(seq)), MAX_BATCH_BYTES)?;
        let batch: ArchiveBatch = serde_json::from_slice(&bytes)?;
        self.verify_batch(&batch, seq)?;
        let (previous_digest, previous_source_seq) = if seq == 1 {
            ([0; 32], 0)
        } else {
            let previous = self.read_batch(seq - 1)?;
            self.verify_batch(&previous, seq - 1)?;
            (previous.digest, previous.payload.last_source_seq)
        };
        if batch.previous_digest != previous_digest
            || batch.payload.after_seq != previous_source_seq
            || seq == self.head.archive_seq
                && (batch.digest != self.head.digest
                    || batch.payload.last_source_seq != self.head.last_source_seq)
        {
            return Err(ArchiveError::Invalid(
                "archive batch predecessor or head differs",
            ));
        }
        Ok(VerifiedArchiveBatch { batch, bytes })
    }

    pub fn append(
        &mut self,
        request: &QueryAuditReadRequest,
        page: &QueryAuditReadPage,
    ) -> Result<(), ArchiveError> {
        if self.poisoned {
            return Err(ArchiveError::Invalid(
                "archive must be reopened after a failed append",
            ));
        }
        if page.entries.is_empty() || request.after_seq != self.head.last_source_seq {
            return Err(ArchiveError::Invalid(
                "archive page does not follow its durable cursor",
            ));
        }
        page.validate(request, &self.tenant)?;
        let archive_seq = self
            .head
            .archive_seq
            .checked_add(1)
            .ok_or(ArchiveError::Invalid("archive sequence overflow"))?;
        let last_source_seq = page
            .entries
            .last()
            .ok_or(ArchiveError::Invalid("archive page is empty"))?
            .audit
            .commit_seq;
        let payload = BatchPayload {
            version: VERSION,
            source: self.source.clone(),
            tenant: self.tenant.clone(),
            archive_seq,
            after_seq: request.after_seq,
            through_seq: page.through_seq,
            last_source_seq,
            entries: page.entries.clone(),
        };
        let digest = chain_digest(self.head.digest, &payload)?;
        let batch = ArchiveBatch {
            previous_digest: self.head.digest,
            payload,
            digest,
        };
        let bytes = serde_json::to_vec(&batch)?;
        if bytes.len() as u64 > MAX_BATCH_BYTES {
            return Err(ArchiveError::Invalid(
                "archive batch exceeds its byte bound",
            ));
        }
        self.poisoned = true;
        let path = self.root.join(batch_name(archive_seq));
        publish_immutable(&self.root, "PENDING", &path, &bytes)?;
        let next = ArchiveHead {
            version: VERSION,
            archive_seq,
            digest,
            last_source_seq,
        };
        persist_head(&self.root, &next)?;
        self.head = next;
        self.poisoned = false;
        Ok(())
    }

    fn verify_head(&self) -> Result<(), ArchiveError> {
        if self.head.version != VERSION {
            return Err(ArchiveError::Invalid("archive head version differs"));
        }
        if self.head.archive_seq == 0 {
            if self.head.digest != [0; 32] || self.head.last_source_seq != 0 {
                return Err(ArchiveError::Invalid("initial archive head differs"));
            }
            return Ok(());
        }
        let batch = self.read_batch(self.head.archive_seq)?;
        self.verify_batch(&batch, self.head.archive_seq)?;
        if batch.digest != self.head.digest
            || batch.payload.last_source_seq != self.head.last_source_seq
        {
            return Err(ArchiveError::Invalid("archive head and last batch differ"));
        }
        Ok(())
    }

    fn reconcile_one_published_batch(&mut self) -> Result<(), ArchiveError> {
        let next_seq = self
            .head
            .archive_seq
            .checked_add(1)
            .ok_or(ArchiveError::Invalid("archive sequence overflow"))?;
        if !self.root.join(batch_name(next_seq)).exists() {
            return Ok(());
        }
        let batch = self.read_batch(next_seq)?;
        self.verify_batch(&batch, next_seq)?;
        if batch.previous_digest != self.head.digest
            || batch.payload.after_seq != self.head.last_source_seq
        {
            return Err(ArchiveError::Invalid(
                "pending archive batch has a different predecessor",
            ));
        }
        let next = ArchiveHead {
            version: VERSION,
            archive_seq: next_seq,
            digest: batch.digest,
            last_source_seq: batch.payload.last_source_seq,
        };
        persist_head(&self.root, &next)?;
        self.head = next;
        if next_seq
            .checked_add(1)
            .is_some_and(|seq| self.root.join(batch_name(seq)).exists())
        {
            return Err(ArchiveError::Invalid(
                "multiple uncheckpointed archive batches exist",
            ));
        }
        Ok(())
    }

    fn read_batch(&self, seq: u64) -> Result<ArchiveBatch, ArchiveError> {
        read_json(&self.root.join(batch_name(seq)), MAX_BATCH_BYTES)
    }

    fn verify_batch(&self, batch: &ArchiveBatch, seq: u64) -> Result<(), ArchiveError> {
        let payload = &batch.payload;
        if payload.version != VERSION
            || payload.archive_seq != seq
            || payload.source != self.source
            || payload.tenant != self.tenant
            || payload.entries.is_empty()
            || payload.last_source_seq
                != payload
                    .entries
                    .last()
                    .ok_or(ArchiveError::Invalid("archive batch is empty"))?
                    .audit
                    .commit_seq
            || chain_digest(batch.previous_digest, payload)? != batch.digest
        {
            return Err(ArchiveError::Invalid("archive batch integrity differs"));
        }
        let request = QueryAuditReadRequest {
            through_seq: Some(payload.through_seq),
            after_seq: payload.after_seq,
            max_rows: 256,
            max_materialized_bytes: 16 * 1024 * 1024,
            deadline_ms: 30_000,
        };
        QueryAuditReadPage {
            through_seq: payload.through_seq,
            entries: payload.entries.clone(),
            next_after_seq: Some(payload.last_source_seq),
        }
        .validate(&request, &self.tenant)?;
        Ok(())
    }
}

fn valid_identity(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value.trim() == value
        && !value.bytes().any(|byte| byte.is_ascii_control())
}

fn batch_name(seq: u64) -> String {
    format!("batch-{seq:020}.json")
}

fn chain_digest(previous: [u8; 32], payload: &BatchPayload) -> Result<[u8; 32], ArchiveError> {
    let bytes = serde_json::to_vec(payload)?;
    if bytes.len() as u64 > MAX_BATCH_BYTES {
        return Err(ArchiveError::Invalid(
            "archive payload exceeds its byte bound",
        ));
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(CHAIN_DOMAIN);
    hasher.update(&previous);
    hasher.update(&(bytes.len() as u64).to_le_bytes());
    hasher.update(&bytes);
    Ok(*hasher.finalize().as_bytes())
}

fn private_directory(path: &Path) -> Result<(), ArchiveError> {
    let meta = fs::symlink_metadata(path)?;
    if !meta.file_type().is_dir()
        || meta.mode() & 0o077 != 0
        || meta.uid() != rustix::process::geteuid().as_raw()
    {
        return Err(ArchiveError::Invalid("archive directory is not private"));
    }
    Ok(())
}

fn private_file(path: &Path, maximum: u64) -> Result<(), ArchiveError> {
    let meta = fs::symlink_metadata(path)?;
    if !meta.file_type().is_file()
        || meta.mode() & 0o077 != 0
        || meta.uid() != rustix::process::geteuid().as_raw()
        || meta.nlink() != 1
        || meta.len() > maximum
    {
        return Err(ArchiveError::Invalid(
            "archive file is not private or bounded",
        ));
    }
    Ok(())
}

fn read_json<T: DeserializeOwned>(path: &Path, maximum: u64) -> Result<T, ArchiveError> {
    Ok(serde_json::from_slice(&read_bounded_bytes(path, maximum)?)?)
}

fn read_bounded_bytes(path: &Path, maximum: u64) -> Result<Vec<u8>, ArchiveError> {
    private_file(path, maximum)?;
    let mut file = File::open(path)?;
    let mut bytes = Vec::new();
    Read::by_ref(&mut file)
        .take(maximum + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > maximum {
        return Err(ArchiveError::Invalid("archive file exceeds its byte bound"));
    }
    Ok(bytes)
}

fn clear_scratch(root: &Path, name: &str) -> Result<(), ArchiveError> {
    let path = root.join(name);
    match fs::symlink_metadata(&path) {
        Ok(meta) => {
            if !meta.file_type().is_file()
                || meta.mode() & 0o077 != 0
                || meta.uid() != rustix::process::geteuid().as_raw()
                || meta.nlink() > 2
            {
                return Err(ArchiveError::Invalid("archive scratch file is unsafe"));
            }
            fs::remove_file(&path)?;
            File::open(root)?.sync_all()?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

fn publish_immutable(
    root: &Path,
    scratch_name: &str,
    final_path: &Path,
    bytes: &[u8],
) -> Result<(), ArchiveError> {
    let scratch = root.join(scratch_name);
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&scratch)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::hard_link(&scratch, final_path)?;
    File::open(root)?.sync_all()?;
    fs::remove_file(&scratch)?;
    File::open(root)?.sync_all()?;
    Ok(())
}

fn persist_head(root: &Path, head: &ArchiveHead) -> Result<(), ArchiveError> {
    let scratch = root.join("HEAD.pending");
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&scratch)?;
    file.write_all(&serde_json::to_vec(head)?)?;
    file.sync_all()?;
    fs::rename(&scratch, root.join("HEAD.json"))?;
    File::open(root)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_client::{
        Client, ClientConfig, QueryAuditEvent, QueryAuditPage, QueryAuditPublication,
        QueryAuditRuleStamp, Transport, TransportFuture, TransportRequest, TransportResponse,
    };
    use std::os::unix::fs::PermissionsExt;
    use std::sync::{Arc, Mutex};

    #[derive(Debug)]
    struct ReplyQueue(Mutex<Vec<(String, QueryAuditReadPage)>>);

    impl Transport for ReplyQueue {
        fn execute(&self, request: TransportRequest) -> TransportFuture<'_> {
            let (expected_query, page) = self.0.lock().unwrap().remove(0);
            assert!(
                request.url.contains(&expected_query),
                "unexpected archive cursor"
            );
            Box::pin(async move {
                Ok(TransportResponse::new(
                    200,
                    [
                        ("x-cognivium-protocol-version".into(), "1".into()),
                        ("content-type".into(), "application/json".into()),
                    ],
                    serde_json::to_vec(&page).unwrap(),
                ))
            })
        }
    }

    fn make_page(after: u64) -> (QueryAuditReadRequest, QueryAuditReadPage) {
        let seq = after + 1;
        let execution_id = format!("{seq:032x}");
        (
            QueryAuditReadRequest {
                through_seq: Some(seq),
                after_seq: after,
                max_rows: 2,
                max_materialized_bytes: 65_536,
                deadline_ms: 30_000,
            },
            QueryAuditReadPage {
                through_seq: seq,
                entries: vec![QueryAuditReadEntry {
                    audit: QueryAuditEvent {
                        id: format!("query-audit:{execution_id}:0"),
                        tenant_id: "tenant-a".into(),
                        action: "query_page_prepared".into(),
                        subject: "reader".into(),
                        object_ids: vec![],
                        outcome: "committed".into(),
                        timestamp: 100,
                        commit_seq: seq,
                        hook: None,
                    },
                    page: QueryAuditPage {
                        execution_id,
                        page_ordinal: 0,
                        identity_digest: [1; 32],
                        rule_stamp: QueryAuditRuleStamp {
                            generation: 1,
                            digest: [2; 32],
                        },
                        authorization_digest: [3; 32],
                        plan_digest: [4; 32],
                        snapshot_seq: after,
                        request_digest: [5; 32],
                        publication: QueryAuditPublication::Atomic,
                        row_count: 1,
                        result_digest: [6; 32],
                    },
                }],
                next_after_seq: Some(seq),
            },
        )
    }

    #[test]
    fn append_reopen_and_reject_identity_or_repeated_cursor() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let mut store = ArchiveStore::open(&root, "source-a", "tenant-a").unwrap();
        let (request, page) = make_page(0);
        store.append(&request, &page).unwrap();
        assert_eq!(store.last_source_seq(), 1);
        assert!(store.append(&request, &page).is_err());
        assert!(ArchiveStore::open(&root, "source-a", "tenant-a").is_err());
        drop(store);
        assert!(ArchiveStore::open(&root, "source-b", "tenant-a").is_err());
        assert!(ArchiveStore::open(&root, "source-a", "tenant-b").is_err());
        let mut reopened = ArchiveStore::open(&root, "source-a", "tenant-a").unwrap();
        assert_eq!(reopened.last_source_seq(), 1);
        let (next_request, next_page) = make_page(1);
        reopened.append(&next_request, &next_page).unwrap();
        assert_eq!(reopened.head().archive_seq, 2);
    }

    #[test]
    fn delivery_reads_exact_bytes_and_rejects_corrupt_predecessor() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let mut store = ArchiveStore::open(&root, "source-a", "tenant-a").unwrap();
        for after in [0, 1] {
            let (request, page) = make_page(after);
            store.append(&request, &page).unwrap();
        }
        assert!(store.read_verified_batch(0).is_err());
        assert!(store.read_verified_batch(3).is_err());
        let verified = store.read_verified_batch(2).unwrap();
        assert_eq!(verified.batch.payload.after_seq, 1);
        assert_eq!(verified.bytes, fs::read(root.join(batch_name(2))).unwrap());
        let first_path = root.join(batch_name(1));
        let mut first: ArchiveBatch = read_json(&first_path, MAX_BATCH_BYTES).unwrap();
        first.payload.entries[0].audit.subject = "forged".into();
        fs::write(first_path, serde_json::to_vec(&first).unwrap()).unwrap();
        assert!(store.read_verified_batch(2).is_err());
    }

    #[test]
    fn recover_published_batch_before_cursor_update() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let store = ArchiveStore::open(&root, "source-a", "tenant-a").unwrap();
        let (request, page) = make_page(0);
        let payload = BatchPayload {
            version: VERSION,
            source: "source-a".into(),
            tenant: "tenant-a".into(),
            archive_seq: 1,
            after_seq: request.after_seq,
            through_seq: page.through_seq,
            last_source_seq: 1,
            entries: page.entries,
        };
        let batch = ArchiveBatch {
            previous_digest: [0; 32],
            digest: chain_digest([0; 32], &payload).unwrap(),
            payload,
        };
        publish_immutable(
            &root,
            "PENDING",
            &root.join(batch_name(1)),
            &serde_json::to_vec(&batch).unwrap(),
        )
        .unwrap();
        drop(store);
        let recovered = ArchiveStore::open(&root, "source-a", "tenant-a").unwrap();
        assert_eq!(recovered.head().archive_seq, 1);
        assert_eq!(recovered.last_source_seq(), 1);
    }

    #[test]
    fn reject_tamper_and_unsafe_filesystem_state() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let mut store = ArchiveStore::open(&root, "source-a", "tenant-a").unwrap();
        let (request, page) = make_page(0);
        store.append(&request, &page).unwrap();
        drop(store);
        let batch_path = root.join(batch_name(1));
        let mut batch: ArchiveBatch = read_json(&batch_path, MAX_BATCH_BYTES).unwrap();
        batch.payload.entries[0].audit.subject = "forged".into();
        fs::write(&batch_path, serde_json::to_vec(&batch).unwrap()).unwrap();
        assert!(ArchiveStore::open(&root, "source-a", "tenant-a").is_err());
        fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(ArchiveStore::open(&root, "source-a", "tenant-a").is_err());
    }

    #[test]
    fn reject_foreign_tenant_page_without_creating_batch() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let mut store = ArchiveStore::open(&root, "source-a", "tenant-a").unwrap();
        let (request, mut page) = make_page(0);
        page.entries[0].audit.tenant_id = "tenant-b".into();
        assert!(store.append(&request, &page).is_err());
        assert!(!root.join(batch_name(1)).exists());
    }

    #[tokio::test]
    async fn export_fixed_head_then_resume_from_durable_cursor() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let mut store = ArchiveStore::open(&root, "source-a", "tenant-a").unwrap();
        let (_, first) = make_page(0);
        let empty = QueryAuditReadPage {
            through_seq: 1,
            entries: vec![],
            next_after_seq: None,
        };
        let replies = Arc::new(ReplyQueue(Mutex::new(vec![
            ("after_seq=0".into(), first),
            ("after_seq=1".into(), empty.clone()),
        ])));
        let config = ClientConfig::builder("https://db.example", "auditor-secret")
            .build()
            .unwrap();
        let client = Client::with_transport(config.clone(), replies.clone()).unwrap();
        let limits = crate::ExportLimits {
            max_pages: 2,
            max_rows: 2,
            max_materialized_bytes: 65_536,
            deadline_ms: 30_000,
        };
        let report = crate::export_once(&client, &mut store, limits)
            .await
            .unwrap();
        assert_eq!(
            (report.batches, report.entries, report.last_source_seq),
            (1, 1, 1)
        );
        assert!(!report.has_more);
        assert!(replies.0.lock().unwrap().is_empty());
        drop(store);
        let mut reopened = ArchiveStore::open(&root, "source-a", "tenant-a").unwrap();
        let replies = Arc::new(ReplyQueue(Mutex::new(vec![("after_seq=1".into(), empty)])));
        let client = Client::with_transport(config, replies.clone()).unwrap();
        let report = crate::export_once(&client, &mut reopened, limits)
            .await
            .unwrap();
        assert_eq!((report.batches, report.last_source_seq), (0, 1));
        assert!(replies.0.lock().unwrap().is_empty());
    }
}
