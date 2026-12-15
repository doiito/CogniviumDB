use std::time::{SystemTime, UNIX_EPOCH};

use aws_sdk_s3::Client;
use aws_sdk_s3::operation::list_object_versions::ListObjectVersionsOutput;
use aws_sdk_s3::primitives::{ByteStream, DateTime};
use aws_sdk_s3::types::{ChecksumAlgorithm, ChecksumMode, ObjectLockMode, ServerSideEncryption};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use cognivium_audit_archive::{ArchiveStore, VerifiedArchiveBatch};
use ring::digest::{SHA256, digest};
use serde::{Deserialize, Serialize};

use crate::{DeliveryError, S3Ledger};

const MAX_BATCH_BYTES: usize = 32 * 1024 * 1024;
const SECONDS_PER_DAY: u64 = 86_400;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3Policy {
    pub bucket: String,
    pub expected_owner: String,
    pub kms_key_arn: String,
    pub prefix: String,
    pub retain_days: u32,
}

impl S3Policy {
    pub fn validate(&self) -> Result<(), DeliveryError> {
        if self.bucket.len() < 3
            || self.bucket.len() > 63
            || !self.bucket.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'.')
            })
            || self.expected_owner.len() != 12
            || !self
                .expected_owner
                .bytes()
                .all(|byte| byte.is_ascii_digit())
            || !(1..=36_500).contains(&self.retain_days)
            || kms_key_region(&self.kms_key_arn, &self.expected_owner).is_none()
            || self.prefix.is_empty()
            || self.prefix.len() > 128
            || self.prefix.starts_with('/')
            || self.prefix.ends_with('/')
            || self
                .prefix
                .split('/')
                .any(|segment| segment.is_empty() || matches!(segment, "." | ".."))
            || !self
                .prefix
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'-' | b'_'))
        {
            return Err(DeliveryError::Invalid(
                "bucket, owner, KMS key, prefix or retention differs",
            ));
        }
        Ok(())
    }
}

fn kms_key_region<'a>(arn: &'a str, expected_owner: &str) -> Option<&'a str> {
    if arn.len() > 256 {
        return None;
    }
    let mut parts = arn.split(':');
    let (Some("arn"), Some(partition), Some("kms"), Some(region), Some(owner), Some(resource)) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return None;
    };
    let key_id = resource.strip_prefix("key/")?;
    if parts.next().is_some()
        || partition.is_empty()
        || !partition
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        || region.is_empty()
        || !region
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        || owner != expected_owner
        || key_id.is_empty()
        || !key_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    {
        return None;
    }
    Some(region)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3Receipt {
    pub version: u16,
    pub archive_seq: u64,
    pub archive_digest: [u8; 32],
    pub content_sha256: [u8; 32],
    pub bucket: String,
    pub key: String,
    pub version_id: String,
    pub kms_key_arn: String,
    pub retain_until_epoch: i64,
}

#[derive(Debug, Serialize)]
pub struct DeliveryReport {
    pub delivered: usize,
    pub through_archive_seq: u64,
    pub has_more: bool,
}

#[derive(Debug)]
pub struct S3Delivery {
    client: Client,
    policy: S3Policy,
}

impl S3Delivery {
    pub fn new(client: Client, policy: S3Policy) -> Result<Self, DeliveryError> {
        policy.validate()?;
        let client_region = client
            .config()
            .region()
            .ok_or(DeliveryError::Invalid("S3 client region is missing"))?;
        if kms_key_region(&policy.kms_key_arn, &policy.expected_owner)
            != Some(client_region.as_ref())
        {
            return Err(DeliveryError::Invalid("S3 and KMS regions differ"));
        }
        Ok(Self { client, policy })
    }

    pub async fn deliver_pending(
        &self,
        ledger: &mut S3Ledger<'_>,
        max_batches: usize,
    ) -> Result<DeliveryReport, DeliveryError> {
        if max_batches == 0 || max_batches > 1024 {
            return Err(DeliveryError::Invalid(
                "delivery batch limit exceeds 1..=1024",
            ));
        }
        if ledger.policy() != &self.policy {
            return Err(DeliveryError::Invalid(
                "delivery policy differs from durable ledger",
            ));
        }
        if let Some(receipt) = ledger.last_receipt()? {
            self.verify_receipt(ledger.archive(), &receipt).await?;
        }
        let mut delivered = 0;
        while delivered < max_batches {
            let Some(seq) = ledger.next_seq() else { break };
            let receipt = self.deliver_batch(ledger.archive(), seq).await?;
            ledger.append(&receipt)?;
            delivered += 1;
        }
        Ok(DeliveryReport {
            delivered,
            through_archive_seq: ledger.cursor(),
            has_more: ledger.next_seq().is_some(),
        })
    }

    pub async fn verify_receipt(
        &self,
        archive: &ArchiveStore,
        receipt: &S3Receipt,
    ) -> Result<(), DeliveryError> {
        if receipt.version != 1
            || receipt.bucket != self.policy.bucket
            || receipt.kms_key_arn != self.policy.kms_key_arn
            || receipt.version_id.is_empty()
            || receipt.version_id == "null"
        {
            return Err(DeliveryError::Invalid("receipt target differs"));
        }
        let batch = archive.read_verified_batch(receipt.archive_seq)?;
        let hash = digest(&SHA256, &batch.bytes);
        if receipt.archive_digest != batch.batch.digest
            || receipt.content_sha256.as_slice() != hash.as_ref()
            || receipt.key
                != object_key(
                    &self.policy.prefix,
                    archive.source(),
                    archive.tenant(),
                    &batch,
                )
        {
            return Err(DeliveryError::Invalid("receipt batch differs"));
        }
        if self.exact_version_inventory(&receipt.key).await?.as_deref()
            != Some(receipt.version_id.as_str())
        {
            return Err(DeliveryError::Remote(
                "receipt is not the sole current version",
            ));
        }
        let checksum = STANDARD.encode(receipt.content_sha256);
        self.verify_version(
            &receipt.key,
            &receipt.version_id,
            &batch.bytes,
            &checksum,
            receipt.retain_until_epoch,
        )
        .await?;
        Ok(())
    }

    async fn deliver_batch(
        &self,
        archive: &ArchiveStore,
        seq: u64,
    ) -> Result<S3Receipt, DeliveryError> {
        let verified = archive.read_verified_batch(seq)?;
        let key = object_key(
            &self.policy.prefix,
            archive.source(),
            archive.tenant(),
            &verified,
        );
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| DeliveryError::Invalid("system time precedes Unix epoch"))?
            .as_secs();
        let retain_until = now
            .checked_add(u64::from(self.policy.retain_days) * SECONDS_PER_DAY)
            .and_then(|seconds| i64::try_from(seconds).ok())
            .ok_or(DeliveryError::Invalid("retention timestamp overflow"))?;
        let hash = digest(&SHA256, &verified.bytes);
        let mut sha256 = [0; 32];
        sha256.copy_from_slice(hash.as_ref());
        let checksum = STANDARD.encode(sha256);

        let version_id =
            match self.exact_version_inventory(&key).await? {
                Some(version) => version,
                None => {
                    let uploaded = self
                        .client
                        .put_object()
                        .bucket(&self.policy.bucket)
                        .key(&key)
                        .expected_bucket_owner(&self.policy.expected_owner)
                        .if_none_match("*")
                        .checksum_algorithm(ChecksumAlgorithm::Sha256)
                        .checksum_sha256(&checksum)
                        .object_lock_mode(ObjectLockMode::Compliance)
                        .object_lock_retain_until_date(DateTime::from_secs(retain_until))
                        .server_side_encryption(ServerSideEncryption::AwsKms)
                        .ssekms_key_id(&self.policy.kms_key_arn)
                        .body(ByteStream::from(verified.bytes.clone()))
                        .send()
                        .await;
                    match uploaded {
                        Ok(output) => required_version(output.version_id())?,
                        Err(_) => self.exact_version_inventory(&key).await?.ok_or(
                            DeliveryError::Remote("upload failed and object is unavailable"),
                        )?,
                    }
                }
            };
        if self.exact_version_inventory(&key).await?.as_deref() != Some(version_id.as_str()) {
            return Err(DeliveryError::Remote(
                "object is not the sole current version",
            ));
        }
        let observed_retention = self
            .verify_version(&key, &version_id, &verified.bytes, &checksum, retain_until)
            .await?;
        Ok(S3Receipt {
            version: 1,
            archive_seq: seq,
            archive_digest: verified.batch.digest,
            content_sha256: sha256,
            bucket: self.policy.bucket.clone(),
            key,
            version_id,
            kms_key_arn: self.policy.kms_key_arn.clone(),
            retain_until_epoch: observed_retention,
        })
    }

    async fn exact_version_inventory(&self, key: &str) -> Result<Option<String>, DeliveryError> {
        let listed = self
            .client
            .list_object_versions()
            .bucket(&self.policy.bucket)
            .prefix(key)
            .max_keys(2)
            .expected_bucket_owner(&self.policy.expected_owner)
            .send()
            .await
            .map_err(|_| DeliveryError::Remote("object version inventory failed"))?;
        sole_current_version(&listed, key)
    }

    async fn head(
        &self,
        key: &str,
        version_id: &str,
    ) -> Result<aws_sdk_s3::operation::head_object::HeadObjectOutput, DeliveryError> {
        self.client
            .head_object()
            .bucket(&self.policy.bucket)
            .key(key)
            .expected_bucket_owner(&self.policy.expected_owner)
            .checksum_mode(ChecksumMode::Enabled)
            .version_id(version_id)
            .send()
            .await
            .map_err(|_| DeliveryError::Remote("version lookup failed"))
    }

    async fn verify_version(
        &self,
        key: &str,
        version_id: &str,
        expected: &[u8],
        checksum: &str,
        minimum_retention: i64,
    ) -> Result<i64, DeliveryError> {
        let head = self.head(key, version_id).await?;
        let retention = head.object_lock_retain_until_date().map(DateTime::secs);
        if head.version_id() != Some(version_id)
            || head.object_lock_mode() != Some(&ObjectLockMode::Compliance)
            || retention.is_none_or(|date| date < minimum_retention)
            || head.ssekms_key_id() != Some(self.policy.kms_key_arn.as_str())
            || head.content_length() != Some(expected.len() as i64)
            || head.checksum_sha256() != Some(checksum)
        {
            return Err(DeliveryError::Remote(
                "version retention, KMS or checksum differs",
            ));
        }
        let object = self
            .client
            .get_object()
            .bucket(&self.policy.bucket)
            .key(key)
            .version_id(version_id)
            .expected_bucket_owner(&self.policy.expected_owner)
            .send()
            .await
            .map_err(|_| DeliveryError::Remote("version readback failed"))?;
        if object.version_id() != Some(version_id)
            || object.content_length() != Some(expected.len() as i64)
        {
            return Err(DeliveryError::Remote("readback version or length differs"));
        }
        let mut body = object.body;
        let mut received = Vec::with_capacity(expected.len());
        while let Some(chunk) = body.next().await {
            let chunk = chunk.map_err(|_| DeliveryError::Remote("readback stream failed"))?;
            if received
                .len()
                .checked_add(chunk.len())
                .is_none_or(|len| len > MAX_BATCH_BYTES)
            {
                return Err(DeliveryError::Remote("readback exceeds archive byte bound"));
            }
            received.extend_from_slice(&chunk);
        }
        if received != expected {
            return Err(DeliveryError::Remote("readback bytes differ"));
        }
        retention.ok_or(DeliveryError::Remote("version retention is missing"))
    }
}

fn sole_current_version(
    listed: &ListObjectVersionsOutput,
    key: &str,
) -> Result<Option<String>, DeliveryError> {
    if listed.is_truncated() != Some(false)
        || listed
            .versions()
            .iter()
            .any(|version| version.key().is_none())
        || listed
            .delete_markers()
            .iter()
            .any(|marker| marker.key().is_none() || marker.key() == Some(key))
    {
        return Err(DeliveryError::Remote(
            "object version inventory is incomplete or marked deleted",
        ));
    }
    let mut exact = listed
        .versions()
        .iter()
        .filter(|version| version.key() == Some(key));
    let Some(version) = exact.next() else {
        return Ok(None);
    };
    if exact.next().is_some() || version.is_latest() != Some(true) {
        return Err(DeliveryError::Remote(
            "object has multiple or stale versions",
        ));
    }
    Ok(Some(required_version(version.version_id())?))
}

fn required_version(version: Option<&str>) -> Result<String, DeliveryError> {
    version
        .filter(|value| !value.is_empty() && *value != "null")
        .map(str::to_owned)
        .ok_or(DeliveryError::Remote("object has no version ID"))
}

pub(crate) fn object_key(
    prefix: &str,
    source: &str,
    tenant: &str,
    batch: &VerifiedArchiveBatch,
) -> String {
    let source_hash = blake3::derive_key("cognivium.audit-archive.s3-source.v1", source.as_bytes());
    let tenant_hash = blake3::derive_key("cognivium.audit-archive.s3-tenant.v1", tenant.as_bytes());
    format!(
        "{prefix}/s-{}/t-{}/batch-{:020}-{}.json",
        hex_bytes(&source_hash),
        hex_bytes(&tenant_hash),
        batch.batch.payload.archive_seq,
        hex_bytes(&batch.batch.digest)
    )
}

fn hex_bytes(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(char::from(HEX[(byte >> 4) as usize]));
        out.push(char::from(HEX[(byte & 15) as usize]));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
    use aws_sdk_s3::types::{DeleteMarkerEntry, ObjectVersion};

    #[test]
    fn exact_version_inventory_rejects_markers_duplicates_and_truncation() {
        let key = "prod/audit/batch.json";
        let version = |id: &str, latest| {
            ObjectVersion::builder()
                .key(key)
                .version_id(id)
                .is_latest(latest)
                .build()
        };
        let empty = ListObjectVersionsOutput::builder()
            .is_truncated(false)
            .build();
        assert_eq!(sole_current_version(&empty, key).unwrap(), None);
        let one = ListObjectVersionsOutput::builder()
            .is_truncated(false)
            .versions(version("v1", true))
            .build();
        assert_eq!(sole_current_version(&one, key).unwrap(), Some("v1".into()));
        let duplicate = ListObjectVersionsOutput::builder()
            .is_truncated(false)
            .versions(version("v2", true))
            .versions(version("v1", false))
            .build();
        assert!(sole_current_version(&duplicate, key).is_err());
        let marked = ListObjectVersionsOutput::builder()
            .is_truncated(false)
            .versions(version("v1", false))
            .delete_markers(
                DeleteMarkerEntry::builder()
                    .key(key)
                    .version_id("marker-v2")
                    .is_latest(true)
                    .build(),
            )
            .build();
        assert!(sole_current_version(&marked, key).is_err());
        let truncated = ListObjectVersionsOutput::builder()
            .is_truncated(true)
            .versions(version("v1", true))
            .build();
        assert!(sole_current_version(&truncated, key).is_err());
        let stale = ListObjectVersionsOutput::builder()
            .is_truncated(false)
            .versions(version("v1", false))
            .build();
        assert!(sole_current_version(&stale, key).is_err());
    }

    #[test]
    fn policy_rejects_unsafe_destination_and_retention() {
        let valid = S3Policy {
            bucket: "audit-archive".into(),
            expected_owner: "123456789012".into(),
            kms_key_arn: "arn:aws:kms:us-east-1:123456789012:key/example".into(),
            prefix: "prod/audit".into(),
            retain_days: 365,
        };
        valid.validate().unwrap();
        let mut invalid = valid.clone();
        invalid.expected_owner = "other".into();
        assert!(invalid.validate().is_err());
        invalid = valid.clone();
        invalid.kms_key_arn = "arn:aws:kms:us-east-1:000000000000:key/other".into();
        assert!(invalid.validate().is_err());
        for arn in [
            "arn:aws:kms:us-east-1:000000000000:key/x:123456789012:key/y",
            "arn:aws:kms:us-east-1:123456789012:alias/audit",
            "arn:aws:kms:us-east-1:123456789012:key/",
            "arn:aws:kms::123456789012:key/example",
            "arn:aws:kms:us-east-1:123456789012:key/x:extra",
            "arn:aws:kms:us-east-1:123456789012:key/x\n",
        ] {
            invalid = valid.clone();
            invalid.kms_key_arn = arn.into();
            assert!(invalid.validate().is_err(), "accepted {arn:?}");
        }
        invalid = valid.clone();
        invalid.kms_key_arn = "arn:aws-cn:kms:cn-north-1:123456789012:key/mrk-abc123".into();
        invalid.validate().unwrap();
        invalid = valid.clone();
        invalid.prefix = "../other".into();
        assert!(invalid.validate().is_err());
        invalid = valid.clone();
        invalid.retain_days = 0;
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn delivery_rejects_kms_region_mismatch_before_network() {
        let policy = S3Policy {
            bucket: "audit-archive".into(),
            expected_owner: "123456789012".into(),
            kms_key_arn: "arn:aws:kms:us-east-1:123456789012:key/example".into(),
            prefix: "prod/audit".into(),
            retain_days: 365,
        };
        let client = |region| {
            let config = aws_sdk_s3::Config::builder()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new(region))
                .credentials_provider(Credentials::new("access", "secret", None, None, "test"))
                .build();
            Client::from_conf(config)
        };
        assert!(S3Delivery::new(client("us-east-1"), policy.clone()).is_ok());
        assert!(matches!(
            S3Delivery::new(client("us-west-2"), policy),
            Err(DeliveryError::Invalid("S3 and KMS regions differ"))
        ));
    }
}
