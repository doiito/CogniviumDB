use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use cognivium_audit_archive::ArchiveStore;
use ring::digest::{SHA256, digest};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::s3::object_key;
use crate::{DeliveryError, S3Policy, S3Receipt};

const MAX_META_BYTES: u64 = 2048;
const MAX_HEAD_BYTES: u64 = 1024;
const MAX_RECEIPT_BYTES: u64 = 4096;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LedgerMeta {
    version: u16,
    source: String,
    tenant: String,
    policy: S3Policy,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LedgerHead {
    archive_seq: u64,
    receipt_digest: [u8; 32],
}

#[derive(Debug)]
pub struct S3Ledger<'a> {
    archive: &'a ArchiveStore,
    root: PathBuf,
    policy: S3Policy,
    head: LedgerHead,
    poisoned: bool,
}

impl<'a> S3Ledger<'a> {
    pub fn open(archive: &'a ArchiveStore, policy: &S3Policy) -> Result<Self, DeliveryError> {
        policy.validate()?;
        let root = archive.root().join("s3-delivery");
        match DirBuilder::new().mode(0o700).create(&root) {
            Ok(()) => File::open(archive.root())?.sync_all()?,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
        private_directory(&root)?;
        for scratch in ["META.pending", "HEAD.pending", "RECEIPT.pending"] {
            clear_scratch(&root, scratch)?;
        }
        let meta_path = root.join("META.json");
        if !meta_path.exists() {
            let meta = LedgerMeta {
                version: 1,
                source: archive.source().into(),
                tenant: archive.tenant().into(),
                policy: policy.clone(),
            };
            publish(
                &root,
                "META.pending",
                &meta_path,
                &serde_json::to_vec(&meta)?,
            )?;
        }
        let meta: LedgerMeta = read_json(&meta_path, MAX_META_BYTES)?;
        if meta.version != 1
            || meta.source != archive.source()
            || meta.tenant != archive.tenant()
            || meta.policy != *policy
        {
            return Err(DeliveryError::Invalid("delivery ledger identity differs"));
        }
        let head_path = root.join("HEAD.json");
        let head = if head_path.exists() {
            read_json(&head_path, MAX_HEAD_BYTES)?
        } else {
            LedgerHead::default()
        };
        let mut ledger = Self {
            archive,
            root,
            policy: policy.clone(),
            head,
            poisoned: false,
        };
        ledger.verify_head()?;
        ledger.reconcile_one()?;
        Ok(ledger)
    }

    pub fn cursor(&self) -> u64 {
        self.head.archive_seq
    }

    pub fn archive(&self) -> &ArchiveStore {
        self.archive
    }

    pub fn policy(&self) -> &S3Policy {
        &self.policy
    }

    pub fn next_seq(&self) -> Option<u64> {
        self.head
            .archive_seq
            .checked_add(1)
            .filter(|seq| *seq <= self.archive.head().archive_seq)
    }

    pub fn last_receipt(&self) -> Result<Option<S3Receipt>, DeliveryError> {
        if self.head.archive_seq == 0 {
            Ok(None)
        } else {
            Ok(Some(self.read_receipt(self.head.archive_seq)?))
        }
    }

    pub(crate) fn append(&mut self, receipt: &S3Receipt) -> Result<(), DeliveryError> {
        if self.poisoned {
            return Err(DeliveryError::Invalid(
                "delivery ledger must be reopened after failure",
            ));
        }
        if self.next_seq() != Some(receipt.archive_seq) {
            return Err(DeliveryError::Invalid(
                "receipt does not follow delivery cursor",
            ));
        }
        self.verify_receipt(receipt)?;
        let bytes = serde_json::to_vec(receipt)?;
        if bytes.len() as u64 > MAX_RECEIPT_BYTES {
            return Err(DeliveryError::Invalid("receipt exceeds byte bound"));
        }
        self.poisoned = true;
        publish(
            &self.root,
            "RECEIPT.pending",
            &receipt_path(&self.root, receipt.archive_seq),
            &bytes,
        )?;
        let next = LedgerHead {
            archive_seq: receipt.archive_seq,
            receipt_digest: *blake3::hash(&bytes).as_bytes(),
        };
        persist_head(&self.root, &next)?;
        self.head = next;
        self.poisoned = false;
        Ok(())
    }

    fn verify_head(&self) -> Result<(), DeliveryError> {
        if self.head.archive_seq == 0 {
            if self.head.receipt_digest != [0; 32] {
                return Err(DeliveryError::Invalid("initial delivery head differs"));
            }
            return Ok(());
        }
        let receipt = self.read_receipt(self.head.archive_seq)?;
        self.verify_receipt(&receipt)?;
        if self.receipt_digest(self.head.archive_seq)? != self.head.receipt_digest {
            return Err(DeliveryError::Invalid("delivery head digest differs"));
        }
        Ok(())
    }

    fn reconcile_one(&mut self) -> Result<(), DeliveryError> {
        let next_seq = self
            .head
            .archive_seq
            .checked_add(1)
            .ok_or(DeliveryError::Invalid("delivery sequence overflow"))?;
        if !receipt_path(&self.root, next_seq).exists() {
            return Ok(());
        }
        let receipt = self.read_receipt(next_seq)?;
        self.verify_receipt(&receipt)?;
        let next = LedgerHead {
            archive_seq: next_seq,
            receipt_digest: self.receipt_digest(next_seq)?,
        };
        persist_head(&self.root, &next)?;
        self.head = next;
        if next_seq
            .checked_add(1)
            .is_some_and(|seq| receipt_path(&self.root, seq).exists())
        {
            return Err(DeliveryError::Invalid(
                "multiple uncheckpointed receipts exist",
            ));
        }
        Ok(())
    }

    fn verify_receipt(&self, receipt: &S3Receipt) -> Result<(), DeliveryError> {
        if receipt.version != 1
            || receipt.archive_seq == 0
            || receipt.archive_seq > self.archive.head().archive_seq
            || receipt.bucket != self.policy.bucket
            || receipt.kms_key_arn != self.policy.kms_key_arn
            || receipt.version_id.is_empty()
            || receipt.version_id == "null"
            || receipt.retain_until_epoch <= 0
        {
            return Err(DeliveryError::Invalid("receipt identity differs"));
        }
        let batch = self.archive.read_verified_batch(receipt.archive_seq)?;
        let hash = digest(&SHA256, &batch.bytes);
        if receipt.archive_digest != batch.batch.digest
            || receipt.content_sha256.as_slice() != hash.as_ref()
            || receipt.key
                != object_key(
                    &self.policy.prefix,
                    self.archive.source(),
                    self.archive.tenant(),
                    &batch,
                )
        {
            return Err(DeliveryError::Invalid("receipt batch binding differs"));
        }
        Ok(())
    }

    fn read_receipt(&self, seq: u64) -> Result<S3Receipt, DeliveryError> {
        read_json(&receipt_path(&self.root, seq), MAX_RECEIPT_BYTES)
    }

    fn receipt_digest(&self, seq: u64) -> Result<[u8; 32], DeliveryError> {
        Ok(*blake3::hash(&read_bytes(
            &receipt_path(&self.root, seq),
            MAX_RECEIPT_BYTES,
        )?)
        .as_bytes())
    }
}

fn receipt_path(root: &Path, seq: u64) -> PathBuf {
    root.join(format!("receipt-{seq:020}.json"))
}

fn private_directory(path: &Path) -> Result<(), DeliveryError> {
    let meta = fs::symlink_metadata(path)?;
    if !meta.file_type().is_dir()
        || meta.mode() & 0o077 != 0
        || meta.uid() != rustix::process::geteuid().as_raw()
    {
        return Err(DeliveryError::Invalid("delivery directory is not private"));
    }
    Ok(())
}

fn read_bytes(path: &Path, maximum: u64) -> Result<Vec<u8>, DeliveryError> {
    let meta = fs::symlink_metadata(path)?;
    if !meta.file_type().is_file()
        || meta.mode() & 0o077 != 0
        || meta.uid() != rustix::process::geteuid().as_raw()
        || meta.nlink() != 1
        || meta.len() > maximum
    {
        return Err(DeliveryError::Invalid(
            "delivery file is not private or bounded",
        ));
    }
    let mut file = File::open(path)?;
    let mut bytes = Vec::new();
    Read::by_ref(&mut file)
        .take(maximum + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > maximum {
        return Err(DeliveryError::Invalid("delivery file exceeds byte bound"));
    }
    Ok(bytes)
}

fn read_json<T: DeserializeOwned>(path: &Path, maximum: u64) -> Result<T, DeliveryError> {
    Ok(serde_json::from_slice(&read_bytes(path, maximum)?)?)
}

fn clear_scratch(root: &Path, name: &str) -> Result<(), DeliveryError> {
    let path = root.join(name);
    match fs::symlink_metadata(&path) {
        Ok(meta) => {
            if !meta.file_type().is_file()
                || meta.mode() & 0o077 != 0
                || meta.uid() != rustix::process::geteuid().as_raw()
                || meta.nlink() > 2
            {
                return Err(DeliveryError::Invalid("delivery scratch is unsafe"));
            }
            fs::remove_file(path)?;
            File::open(root)?.sync_all()?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

fn publish(
    root: &Path,
    scratch_name: &str,
    target: &Path,
    bytes: &[u8],
) -> Result<(), DeliveryError> {
    let scratch = root.join(scratch_name);
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&scratch)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::hard_link(&scratch, target)?;
    File::open(root)?.sync_all()?;
    fs::remove_file(scratch)?;
    File::open(root)?.sync_all()?;
    Ok(())
}

fn persist_head(root: &Path, head: &LedgerHead) -> Result<(), DeliveryError> {
    let scratch = root.join("HEAD.pending");
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&scratch)?;
    file.write_all(&serde_json::to_vec(head)?)?;
    file.sync_all()?;
    fs::rename(scratch, root.join("HEAD.json"))?;
    File::open(root)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::thread;
    use std::time::{Duration, Instant};

    use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
    use cognivium_client::{
        QueryAuditEvent, QueryAuditPage, QueryAuditPublication, QueryAuditReadEntry,
        QueryAuditReadPage, QueryAuditReadRequest, QueryAuditRuleStamp,
    };

    fn policy() -> S3Policy {
        S3Policy {
            bucket: "audit-archive".into(),
            expected_owner: "123456789012".into(),
            kms_key_arn: "arn:aws:kms:us-east-1:123456789012:key/example".into(),
            prefix: "prod/audit".into(),
            retain_days: 365,
        }
    }

    fn archive(root: &Path) -> ArchiveStore {
        let mut archive = ArchiveStore::open(root, "source-a", "tenant-a").unwrap();
        let execution_id = "0123456789abcdef0123456789abcdef";
        archive
            .append(
                &QueryAuditReadRequest {
                    through_seq: Some(1),
                    after_seq: 0,
                    max_rows: 1,
                    max_materialized_bytes: 65_536,
                    deadline_ms: 30_000,
                },
                &QueryAuditReadPage {
                    through_seq: 1,
                    entries: vec![QueryAuditReadEntry {
                        audit: QueryAuditEvent {
                            id: format!("query-audit:{execution_id}:0"),
                            tenant_id: "tenant-a".into(),
                            action: "query_page_prepared".into(),
                            subject: "reader".into(),
                            object_ids: vec![],
                            outcome: "committed".into(),
                            timestamp: 100,
                            commit_seq: 1,
                            hook: None,
                        },
                        page: QueryAuditPage {
                            execution_id: execution_id.into(),
                            page_ordinal: 0,
                            identity_digest: [1; 32],
                            rule_stamp: QueryAuditRuleStamp {
                                generation: 1,
                                digest: [2; 32],
                            },
                            authorization_digest: [3; 32],
                            plan_digest: [4; 32],
                            snapshot_seq: 0,
                            request_digest: [5; 32],
                            publication: QueryAuditPublication::Atomic,
                            row_count: 1,
                            result_digest: [6; 32],
                        },
                    }],
                    next_after_seq: Some(1),
                },
            )
            .unwrap();
        archive
    }

    fn receipt(archive: &ArchiveStore, policy: &S3Policy) -> S3Receipt {
        let batch = archive.read_verified_batch(1).unwrap();
        let hash = digest(&SHA256, &batch.bytes);
        let mut sha256 = [0; 32];
        sha256.copy_from_slice(hash.as_ref());
        S3Receipt {
            version: 1,
            archive_seq: 1,
            archive_digest: batch.batch.digest,
            content_sha256: sha256,
            bucket: policy.bucket.clone(),
            key: object_key(&policy.prefix, archive.source(), archive.tenant(), &batch),
            version_id: "v1".into(),
            kms_key_arn: policy.kms_key_arn.clone(),
            retain_until_epoch: 2_000_000_000,
        }
    }

    fn inventory_response(key: &str, version: Option<&str>, delete_marker: bool) -> String {
        let entry = match (version, delete_marker) {
            (Some(version), false) => format!(
                "<Version><Key>{key}</Key><VersionId>{version}</VersionId><IsLatest>true</IsLatest></Version>"
            ),
            (Some(version), true) => format!(
                "<DeleteMarker><Key>{key}</Key><VersionId>{version}</VersionId><IsLatest>true</IsLatest></DeleteMarker>"
            ),
            (None, false) => String::new(),
            (None, true) => unreachable!(),
        };
        let body = format!(
            "<ListVersionsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>audit-archive</Name><Prefix>{key}</Prefix><MaxKeys>2</MaxKeys><IsTruncated>false</IsTruncated>{entry}</ListVersionsResult>"
        );
        format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/xml\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    #[test]
    fn receipt_checkpoint_reopen_identity_and_tamper() {
        let temp = tempfile::tempdir().unwrap();
        let archive = archive(&temp.path().join("archive"));
        let policy = policy();
        let record = receipt(&archive, &policy);
        let mut ledger = S3Ledger::open(&archive, &policy).unwrap();
        ledger.append(&record).unwrap();
        assert_eq!(ledger.cursor(), 1);
        assert!(ledger.append(&record).is_err());
        drop(ledger);
        let ledger = S3Ledger::open(&archive, &policy).unwrap();
        assert_eq!(ledger.last_receipt().unwrap().unwrap().version_id, "v1");
        let mut other = policy.clone();
        other.expected_owner = "000000000000".into();
        assert!(S3Ledger::open(&archive, &other).is_err());
        drop(ledger);
        fs::write(receipt_path(&archive.root().join("s3-delivery"), 1), b"{}").unwrap();
        assert!(S3Ledger::open(&archive, &policy).is_err());
    }

    #[test]
    fn recover_published_receipt_before_head() {
        let temp = tempfile::tempdir().unwrap();
        let archive = archive(&temp.path().join("archive"));
        let policy = policy();
        let ledger = S3Ledger::open(&archive, &policy).unwrap();
        let root = archive.root().join("s3-delivery");
        let record = receipt(&archive, &policy);
        publish(
            &root,
            "RECEIPT.pending",
            &receipt_path(&root, 1),
            &serde_json::to_vec(&record).unwrap(),
        )
        .unwrap();
        drop(ledger);
        let recovered = S3Ledger::open(&archive, &policy).unwrap();
        assert_eq!(recovered.cursor(), 1);
    }

    #[tokio::test]
    async fn sdk_puts_locked_version_reads_back_and_resumes_without_reput() {
        let temp = tempfile::tempdir().unwrap();
        let archive = archive(&temp.path().join("archive"));
        let policy = policy();
        let mut ledger = S3Ledger::open(&archive, &policy).unwrap();
        let batch = archive.read_verified_batch(1).unwrap();
        let key = object_key(&policy.prefix, archive.source(), archive.tenant(), &batch);
        let bytes = batch.bytes;
        let checksum = base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            digest(&SHA256, &bytes).as_ref(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let kms = policy.kms_key_arn.clone();
        let server = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(30);
            for step in 0..8 {
                let mut stream = loop {
                    match listener.accept() {
                        Ok((stream, _)) => break stream,
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            assert!(Instant::now() < deadline, "S3 client did not connect");
                            thread::sleep(Duration::from_millis(10));
                        }
                        Err(error) => panic!("S3 listener failed: {error}"),
                    }
                };
                stream
                    .set_read_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                let mut request = Vec::new();
                let mut buffer = [0; 8192];
                while !request.windows(4).any(|slice| slice == b"\r\n\r\n") {
                    let count = stream.read(&mut buffer).unwrap();
                    assert!(count > 0 && request.len() < 16 * 1024);
                    request.extend_from_slice(&buffer[..count]);
                }
                let header_end = request
                    .windows(4)
                    .position(|slice| slice == b"\r\n\r\n")
                    .unwrap()
                    + 4;
                let headers = String::from_utf8(request[..header_end].to_vec())
                    .unwrap()
                    .to_ascii_lowercase();
                if !matches!(step, 0 | 2 | 5) {
                    assert!(headers.contains("/audit-archive/prod/audit/"));
                }
                let response = match step {
                    0 => {
                        assert!(headers.starts_with("get ") && headers.contains("versions"));
                        assert!(headers.contains("x-amz-expected-bucket-owner: 123456789012"));
                        inventory_response(&key, None, false)
                    }
                    1 => {
                        assert!(headers.starts_with("put "));
                        assert!(headers.contains("if-none-match: *"));
                        assert!(headers.contains("x-amz-object-lock-mode: compliance"));
                        assert!(headers.contains("x-amz-object-lock-retain-until-date:"));
                        assert!(headers.contains("x-amz-sdk-checksum-algorithm: sha256"));
                        assert!(headers.contains("x-amz-checksum-sha256:"));
                        assert!(headers.contains("x-amz-expected-bucket-owner: 123456789012"));
                        assert!(headers.contains("x-amz-server-side-encryption: aws:kms"));
                        let length: usize = headers
                            .lines()
                            .find_map(|line| line.strip_prefix("content-length: "))
                            .unwrap()
                            .trim()
                            .parse()
                            .unwrap();
                        let mut body = request[header_end..].to_vec();
                        while body.len() < length {
                            let count = stream.read(&mut buffer).unwrap();
                            assert!(count > 0);
                            body.extend_from_slice(&buffer[..count]);
                        }
                        assert_eq!(body, bytes);
                        "HTTP/1.1 200 OK\r\nx-amz-version-id: v1\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".to_owned()
                    }
                    2 | 5 => {
                        assert!(headers.starts_with("get ") && headers.contains("versions"));
                        inventory_response(&key, Some("v1"), false)
                    }
                    3 | 6 => {
                        assert!(headers.starts_with("head "));
                        assert!(headers.contains("versionid=v1"));
                        format!(
                            "HTTP/1.1 200 OK\r\nx-amz-version-id: v1\r\nx-amz-object-lock-mode: COMPLIANCE\r\nx-amz-object-lock-retain-until-date: 2035-01-01T00:00:00Z\r\nx-amz-server-side-encryption: aws:kms\r\nx-amz-server-side-encryption-aws-kms-key-id: {kms}\r\nx-amz-checksum-sha256: {checksum}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                            bytes.len()
                        )
                    }
                    4 | 7 => {
                        assert!(headers.starts_with("get "));
                        assert!(headers.contains("versionid=v1"));
                        format!(
                            "HTTP/1.1 200 OK\r\nx-amz-version-id: v1\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                            bytes.len()
                        )
                    }
                    _ => unreachable!(),
                };
                stream.write_all(response.as_bytes()).unwrap();
                if matches!(step, 4 | 7) {
                    stream.write_all(&bytes).unwrap();
                }
            }
        });
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new(
                "test-access",
                "test-secret",
                None,
                None,
                "test",
            ))
            .endpoint_url(format!("http://{address}"))
            .force_path_style(true)
            .build();
        let policy_for_reopen = policy.clone();
        let delivery =
            crate::S3Delivery::new(aws_sdk_s3::Client::from_conf(config), policy).unwrap();
        let first = delivery.deliver_pending(&mut ledger, 1).await.unwrap();
        assert_eq!((first.delivered, first.through_archive_seq), (1, 1));
        drop(ledger);
        let mut ledger = S3Ledger::open(&archive, &policy_for_reopen).unwrap();
        let second = delivery.deliver_pending(&mut ledger, 1).await.unwrap();
        assert_eq!((second.delivered, second.through_archive_seq), (0, 1));
        server.join().unwrap();
    }

    #[tokio::test]
    async fn existing_governance_version_never_advances_delivery_cursor() {
        let temp = tempfile::tempdir().unwrap();
        let archive = archive(&temp.path().join("archive"));
        let policy = policy();
        let mut ledger = S3Ledger::open(&archive, &policy).unwrap();
        let batch = archive.read_verified_batch(1).unwrap();
        let key = object_key(&policy.prefix, archive.source(), archive.tenant(), &batch);
        let bytes = batch.bytes;
        let checksum = base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            digest(&SHA256, &bytes).as_ref(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let kms = policy.kms_key_arn.clone();
        let server = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(15);
            for step in 0..3 {
                let mut stream = loop {
                    match listener.accept() {
                        Ok((stream, _)) => break stream,
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            assert!(Instant::now() < deadline);
                            thread::sleep(Duration::from_millis(10));
                        }
                        Err(error) => panic!("S3 listener failed: {error}"),
                    }
                };
                let mut request = [0; 4096];
                let count = stream.read(&mut request).unwrap();
                assert!(count > 0);
                let response = if step < 2 {
                    assert!(request[..count].starts_with(b"GET "));
                    inventory_response(&key, Some("v1"), false)
                } else {
                    assert!(request[..count].starts_with(b"HEAD "));
                    format!(
                        "HTTP/1.1 200 OK\r\nx-amz-version-id: v1\r\nx-amz-object-lock-mode: GOVERNANCE\r\nx-amz-object-lock-retain-until-date: 2035-01-01T00:00:00Z\r\nx-amz-server-side-encryption: aws:kms\r\nx-amz-server-side-encryption-aws-kms-key-id: {kms}\r\nx-amz-checksum-sha256: {checksum}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                        bytes.len()
                    )
                };
                stream.write_all(response.as_bytes()).unwrap();
            }
        });
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new(
                "test-access",
                "test-secret",
                None,
                None,
                "test",
            ))
            .endpoint_url(format!("http://{address}"))
            .force_path_style(true)
            .build();
        let delivery =
            crate::S3Delivery::new(aws_sdk_s3::Client::from_conf(config), policy).unwrap();
        assert!(delivery.deliver_pending(&mut ledger, 1).await.is_err());
        assert_eq!(ledger.cursor(), 0);
        server.join().unwrap();
    }

    #[tokio::test]
    async fn delete_marker_over_locked_version_never_triggers_reput() {
        let temp = tempfile::tempdir().unwrap();
        let archive = archive(&temp.path().join("archive"));
        let policy = policy();
        let batch = archive.read_verified_batch(1).unwrap();
        let key = object_key(&policy.prefix, archive.source(), archive.tenant(), &batch);
        let mut ledger = S3Ledger::open(&archive, &policy).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let server = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline);
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(error) => panic!("S3 listener failed: {error}"),
                }
            };
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let mut request = [0; 8192];
            let count = stream.read(&mut request).unwrap();
            let headers = String::from_utf8(request[..count].to_vec())
                .unwrap()
                .to_ascii_lowercase();
            assert!(headers.starts_with("get ") && headers.contains("versions"));
            assert!(headers.contains("x-amz-expected-bucket-owner: 123456789012"));
            stream
                .write_all(inventory_response(&key, Some("marker-v2"), true).as_bytes())
                .unwrap();
            done_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            assert!(
                listener.accept().is_err(),
                "delivery tried to write over marker"
            );
        });
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new(
                "test-access",
                "test-secret",
                None,
                None,
                "test",
            ))
            .endpoint_url(format!("http://{address}"))
            .force_path_style(true)
            .build();
        let delivery =
            crate::S3Delivery::new(aws_sdk_s3::Client::from_conf(config), policy).unwrap();
        assert!(matches!(
            delivery.deliver_pending(&mut ledger, 1).await,
            Err(DeliveryError::Remote(
                "object version inventory is incomplete or marked deleted"
            ))
        ));
        assert_eq!(ledger.cursor(), 0);
        done_tx.send(()).unwrap();
        server.join().unwrap();
    }
}
