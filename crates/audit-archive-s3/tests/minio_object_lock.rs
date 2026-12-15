//! Opt-in real S3-compatible service semantics check. This does not certify
//! AWS account ownership, external KMS or the application delivery ledger.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::{ByteStream, DateTime};
use aws_sdk_s3::types::{ChecksumAlgorithm, ChecksumMode, ObjectLockMode, ServerSideEncryption};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use ring::digest::{SHA256, digest};

#[tokio::test]
#[ignore = "requires a disposable Object Lock service and explicit endpoint/credentials"]
async fn real_service_preserves_compliance_version() {
    let endpoint = std::env::var("COGNIVIUM_TEST_S3_ENDPOINT").unwrap();
    let access = std::env::var("COGNIVIUM_TEST_S3_ACCESS_KEY").unwrap();
    let secret = std::env::var("COGNIVIUM_TEST_S3_SECRET_KEY").unwrap();
    let kms_key = std::env::var("COGNIVIUM_TEST_S3_KMS_KEY").unwrap();
    assert!(endpoint.starts_with("http://127.0.0.1:"));
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .credentials_provider(Credentials::new(access, secret, None, None, "test"))
        .endpoint_url(endpoint)
        .force_path_style(true)
        .build();
    let client = aws_sdk_s3::Client::from_conf(config);
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let bucket = format!(
        "cognivium-audit-lock-{}-{}",
        std::process::id(),
        now.as_micros()
    );
    client
        .create_bucket()
        .bucket(&bucket)
        .object_lock_enabled_for_bucket(true)
        .send()
        .await
        .unwrap();
    let lock = client
        .get_object_lock_configuration()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();
    assert_eq!(
        lock.object_lock_configuration()
            .and_then(|value| value.object_lock_enabled()),
        Some(&aws_sdk_s3::types::ObjectLockEnabled::Enabled)
    );
    let body = b"cognivium-audit-object-lock-service-probe";
    let checksum = STANDARD.encode(digest(&SHA256, body).as_ref());
    let retain_until = now
        .checked_add(Duration::from_secs(86_400))
        .unwrap()
        .as_secs();
    let output = client
        .put_object()
        .bucket(&bucket)
        .key("probe/batch-1.json")
        .if_none_match("*")
        .checksum_algorithm(ChecksumAlgorithm::Sha256)
        .checksum_sha256(&checksum)
        .object_lock_mode(ObjectLockMode::Compliance)
        .object_lock_retain_until_date(DateTime::from_secs(i64::try_from(retain_until).unwrap()))
        .server_side_encryption(ServerSideEncryption::AwsKms)
        .ssekms_key_id(&kms_key)
        .body(ByteStream::from_static(body))
        .send()
        .await
        .unwrap();
    let version = output.version_id().unwrap();
    assert!(!version.is_empty() && version != "null");
    let head = client
        .head_object()
        .bucket(&bucket)
        .key("probe/batch-1.json")
        .version_id(version)
        .checksum_mode(ChecksumMode::Enabled)
        .send()
        .await
        .unwrap();
    assert_eq!(head.version_id(), Some(version));
    assert_eq!(head.object_lock_mode(), Some(&ObjectLockMode::Compliance));
    assert!(
        head.object_lock_retain_until_date()
            .is_some_and(|date| date.secs() >= i64::try_from(retain_until).unwrap())
    );
    let minio_key_identity = format!("arn:aws:kms:{kms_key}");
    assert_eq!(head.ssekms_key_id(), Some(minio_key_identity.as_str()));
    assert_eq!(head.checksum_sha256(), Some(checksum.as_str()));
    let read = client
        .get_object()
        .bucket(&bucket)
        .key("probe/batch-1.json")
        .version_id(version)
        .send()
        .await
        .unwrap();
    assert_eq!(read.version_id(), Some(version));
    assert_eq!(
        read.body.collect().await.unwrap().into_bytes().as_ref(),
        body
    );
    let denied = client
        .delete_object()
        .bucket(&bucket)
        .key("probe/batch-1.json")
        .version_id(version)
        .send()
        .await
        .unwrap_err();
    let service = denied.as_service_error().expect("S3 service refusal");
    assert_eq!(service.code(), Some("InvalidRequest"));
    assert!(
        service
            .message()
            .is_some_and(|message| message.contains("WORM protected"))
    );
}
