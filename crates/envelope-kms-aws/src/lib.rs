//! AWS KMS adapter for the provider-neutral object key boundary.
//!
//! A single bounded worker owns the SDK runtime. Database owners can call the
//! synchronous `KeyProvider` contract without nesting Tokio runtimes or doing
//! one KMS network request for each encrypted page. The caller supplies an
//! authenticated SDK client and a canonical key ARN; credentials are never
//! stored in database configuration or on disk by this package.

use std::fmt;
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::thread::JoinHandle;
use std::time::Duration;

use aws_sdk_kms::Client;
use aws_sdk_kms::error::ProvideErrorMetadata;
use aws_sdk_kms::operation::decrypt::DecryptOutput;
use aws_sdk_kms::operation::decrypt::builders::DecryptFluentBuilder;
use aws_sdk_kms::operation::generate_data_key::GenerateDataKeyOutput;
use aws_sdk_kms::operation::generate_data_key::builders::GenerateDataKeyFluentBuilder;
use aws_sdk_kms::primitives::Blob;
use aws_sdk_kms::types::{DataKeySpec, EncryptionAlgorithmSpec};
use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError, MAX_WRAPPED_KEY_BYTES,
};
use zeroize::Zeroizing;

const CONTEXT_FIELD: &str = "cogniviumdb.context.v1";
const MIN_TIMEOUT: Duration = Duration::from_millis(100);
const MAX_TIMEOUT: Duration = Duration::from_secs(30);

type GenerateReply = mpsc::Sender<Result<GeneratedDataKey, KeyProviderError>>;
type DecryptReply = mpsc::Sender<Result<Zeroizing<[u8; 32]>, KeyProviderError>>;

enum Request {
    Generate {
        key_id: String,
        context: [u8; KMS_CONTEXT_BYTES],
        reply: GenerateReply,
    },
    Decrypt {
        key_id: String,
        wrapped_key: Vec<u8>,
        context: [u8; KMS_CONTEXT_BYTES],
        reply: DecryptReply,
    },
}

/// One AWS SDK client, one bounded KMS worker, and one active network request.
/// The SDK client must be built from deployment-owned credentials and TLS.
pub struct AwsKmsKeyProvider {
    sender: Option<SyncSender<Request>>,
    worker: Option<JoinHandle<()>>,
    timeout: Duration,
    region: String,
}

impl fmt::Debug for AwsKmsKeyProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsKmsKeyProvider").finish_non_exhaustive()
    }
}

impl AwsKmsKeyProvider {
    /// The timeout bounds one SDK call and the synchronous wait. At most one
    /// extra queued call can wait behind it; full queues fail closed.
    pub fn new(client: Client, timeout: Duration) -> Result<Self, KeyProviderError> {
        if !(MIN_TIMEOUT..=MAX_TIMEOUT).contains(&timeout) {
            return Err(KeyProviderError::InvalidResponse);
        }
        let region = client
            .config()
            .region()
            .ok_or(KeyProviderError::InvalidResponse)?
            .as_ref()
            .to_owned();
        let (sender, receiver) = mpsc::sync_channel(1);
        let (ready_sender, ready_receiver) = mpsc::sync_channel(1);
        let worker = std::thread::Builder::new()
            .name("cognivium-kms-aws".into())
            .spawn(move || {
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => {
                        let _ = ready_sender.send(Ok(()));
                        runtime
                    }
                    Err(_) => {
                        let _ = ready_sender.send(Err(KeyProviderError::Unavailable));
                        return;
                    }
                };
                serve(receiver, client, runtime, timeout);
            })
            .map_err(|_| KeyProviderError::Unavailable)?;
        ready_receiver
            .recv_timeout(timeout)
            .map_err(|_| KeyProviderError::Unavailable)??;
        Ok(Self {
            sender: Some(sender),
            worker: Some(worker),
            timeout,
            region,
        })
    }

    fn send(&self, request: Request) -> Result<(), KeyProviderError> {
        self.sender
            .as_ref()
            .ok_or(KeyProviderError::Unavailable)?
            .try_send(request)
            .map_err(|_| KeyProviderError::Unavailable)
    }

    fn valid_key(&self, key_id: &str) -> bool {
        key_arn_region(key_id) == Some(self.region.as_str())
    }

    /// Validates one canonical key ARN against the client's fixed region
    /// without issuing a network request.
    pub fn validate_key_arn(&self, key_id: &str) -> Result<(), KeyProviderError> {
        if self.valid_key(key_id) {
            Ok(())
        } else {
            Err(KeyProviderError::AccessDenied)
        }
    }
}

impl Drop for AwsKmsKeyProvider {
    fn drop(&mut self) {
        self.sender.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

impl KeyProvider for AwsKmsKeyProvider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<GeneratedDataKey, KeyProviderError> {
        if !self.valid_key(expected_key_id) {
            return Err(KeyProviderError::AccessDenied);
        }
        let (reply, result) = mpsc::channel();
        self.send(Request::Generate {
            key_id: expected_key_id.to_owned(),
            context: *context,
            reply,
        })?;
        result
            .recv_timeout(self.timeout)
            .map_err(|_| KeyProviderError::Unavailable)?
    }

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        wrapped_key: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        if !self.valid_key(expected_key_id)
            || wrapped_key.is_empty()
            || wrapped_key.len() > MAX_WRAPPED_KEY_BYTES
        {
            return Err(KeyProviderError::AccessDenied);
        }
        let (reply, result) = mpsc::channel();
        self.send(Request::Decrypt {
            key_id: expected_key_id.to_owned(),
            wrapped_key: wrapped_key.to_vec(),
            context: *context,
            reply,
        })?;
        result
            .recv_timeout(self.timeout)
            .map_err(|_| KeyProviderError::Unavailable)?
    }
}

fn serve(
    receiver: Receiver<Request>,
    client: Client,
    runtime: tokio::runtime::Runtime,
    timeout: Duration,
) {
    for request in receiver {
        match request {
            Request::Generate {
                key_id,
                context,
                reply,
            } => {
                let result = runtime.block_on(async {
                    tokio::time::timeout(timeout, generate(&client, &key_id, &context))
                        .await
                        .unwrap_or(Err(KeyProviderError::Unavailable))
                });
                let _ = reply.send(result);
            }
            Request::Decrypt {
                key_id,
                wrapped_key,
                context,
                reply,
            } => {
                let result = runtime.block_on(async {
                    tokio::time::timeout(timeout, decrypt(&client, &key_id, wrapped_key, &context))
                        .await
                        .unwrap_or(Err(KeyProviderError::Unavailable))
                });
                let _ = reply.send(result);
            }
        }
    }
}

async fn generate(
    client: &Client,
    key_id: &str,
    context: &[u8; KMS_CONTEXT_BYTES],
) -> Result<GeneratedDataKey, KeyProviderError> {
    let output = generate_request(client, key_id, context)
        .send()
        .await
        .map_err(|error| classify_error(error.as_service_error().and_then(|value| value.code())))?;
    parse_generated(output, key_id)
}

async fn decrypt(
    client: &Client,
    key_id: &str,
    wrapped_key: Vec<u8>,
    context: &[u8; KMS_CONTEXT_BYTES],
) -> Result<Zeroizing<[u8; 32]>, KeyProviderError> {
    let output = decrypt_request(client, key_id, wrapped_key, context)
        .send()
        .await
        .map_err(|error| classify_error(error.as_service_error().and_then(|value| value.code())))?;
    parse_decrypted(output, key_id)
}

fn generate_request(
    client: &Client,
    key_id: &str,
    context: &[u8; KMS_CONTEXT_BYTES],
) -> GenerateDataKeyFluentBuilder {
    client
        .generate_data_key()
        .key_id(key_id)
        .key_spec(DataKeySpec::Aes256)
        .encryption_context(CONTEXT_FIELD, context_hex(context))
}

fn decrypt_request(
    client: &Client,
    key_id: &str,
    wrapped_key: Vec<u8>,
    context: &[u8; KMS_CONTEXT_BYTES],
) -> DecryptFluentBuilder {
    client
        .decrypt()
        .key_id(key_id)
        .ciphertext_blob(Blob::new(wrapped_key))
        .encryption_context(CONTEXT_FIELD, context_hex(context))
}

fn parse_generated(
    mut output: GenerateDataKeyOutput,
    expected_key_id: &str,
) -> Result<GeneratedDataKey, KeyProviderError> {
    // Take ownership before validating any other field, so even a rejected
    // response clears the SDK-owned plaintext buffer on this path.
    let plaintext = output
        .plaintext
        .take()
        .map(|blob| Zeroizing::new(blob.into_inner()));
    if output.key_id() != Some(expected_key_id) || output.ciphertext_for_recipient.is_some() {
        return Err(KeyProviderError::InvalidResponse);
    }
    let wrapped = output
        .ciphertext_blob
        .take()
        .ok_or(KeyProviderError::InvalidResponse)?
        .into_inner();
    let plaintext = plaintext.ok_or(KeyProviderError::InvalidResponse)?;
    if plaintext.len() != 32 {
        return Err(KeyProviderError::InvalidResponse);
    }
    let mut data_key = Zeroizing::new([0_u8; 32]);
    data_key.copy_from_slice(&plaintext);
    GeneratedDataKey::new(expected_key_id.to_owned(), wrapped, data_key)
}

fn parse_decrypted(
    mut output: DecryptOutput,
    expected_key_id: &str,
) -> Result<Zeroizing<[u8; 32]>, KeyProviderError> {
    let plaintext = output
        .plaintext
        .take()
        .map(|blob| Zeroizing::new(blob.into_inner()));
    if output.key_id() != Some(expected_key_id)
        || output.encryption_algorithm() != Some(&EncryptionAlgorithmSpec::SymmetricDefault)
        || output.ciphertext_for_recipient.is_some()
    {
        return Err(KeyProviderError::InvalidResponse);
    }
    let plaintext = plaintext.ok_or(KeyProviderError::InvalidResponse)?;
    if plaintext.len() != 32 {
        return Err(KeyProviderError::InvalidResponse);
    }
    let mut data_key = Zeroizing::new([0_u8; 32]);
    data_key.copy_from_slice(&plaintext);
    Ok(data_key)
}

fn classify_error(code: Option<&str>) -> KeyProviderError {
    match code {
        Some(
            "AccessDeniedException"
            | "DisabledException"
            | "IncorrectKeyException"
            | "InvalidCiphertextException"
            | "NotFoundException",
        ) => KeyProviderError::AccessDenied,
        _ => KeyProviderError::Unavailable,
    }
}

fn context_hex(bytes: &[u8; KMS_CONTEXT_BYTES]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(KMS_CONTEXT_BYTES * 2);
    for byte in bytes {
        encoded.push(HEX[usize::from(byte >> 4)] as char);
        encoded.push(HEX[usize::from(byte & 0xf)] as char);
    }
    encoded
}

fn key_arn_region(arn: &str) -> Option<&str> {
    let mut parts = arn.split(':');
    let (Some("arn"), Some(partition), Some("kms"), Some(region), Some(account), Some(resource)) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return None;
    };
    let key = resource.strip_prefix("key/")?;
    if parts.next().is_some()
        || !partition
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        || partition.is_empty()
        || region.is_empty()
        || !region
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        || account.len() != 12
        || !account.bytes().all(|byte| byte.is_ascii_digit())
        || key.is_empty()
        || !key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    {
        return None;
    }
    Some(region)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_kms::config::{BehaviorVersion, Credentials, Region};
    use base64::{Engine, engine::general_purpose::STANDARD};
    use cognivium_envelope_crypto::{ObjectIdentity, ObjectKind, new_opener_for, new_sealer_for};
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::time::Instant;

    const KEY: &str = "arn:aws:kms:us-east-1:123456789012:key/abc-123";

    #[test]
    fn context_and_key_arn_are_canonical() {
        let mut context = [0; KMS_CONTEXT_BYTES];
        context[0] = 0xab;
        context[64] = 0xcd;
        let encoded = context_hex(&context);
        assert_eq!(encoded.len(), KMS_CONTEXT_BYTES * 2);
        assert!(encoded.starts_with("ab00"));
        assert!(encoded.ends_with("00cd"));
        assert_eq!(key_arn_region(KEY), Some("us-east-1"));
        for invalid in [
            "alias/db",
            "arn:aws:kms:us-east-1:123456789012:alias/db",
            "arn:aws:kms:us-east-1:000:key/abc",
            "arn:aws:kms:us-east-1:123456789012:key/abc:other",
        ] {
            assert_eq!(key_arn_region(invalid), None);
        }
    }

    #[test]
    fn both_sdk_requests_bind_exact_key_and_context() {
        let config = aws_sdk_kms::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("test", "test", None, None, "test"))
            .build();
        let client = Client::from_conf(config);
        let context = [0xa5; KMS_CONTEXT_BYTES];
        let expected = context_hex(&context);
        let generated = generate_request(&client, KEY, &context);
        assert_eq!(generated.get_key_id().as_deref(), Some(KEY));
        assert_eq!(generated.get_key_spec(), &Some(DataKeySpec::Aes256));
        assert_eq!(
            generated
                .get_encryption_context()
                .as_ref()
                .and_then(|entries| entries.get(CONTEXT_FIELD)),
            Some(&expected)
        );
        let decrypted = decrypt_request(&client, KEY, vec![7; 32], &context);
        assert_eq!(decrypted.get_key_id().as_deref(), Some(KEY));
        assert_eq!(
            decrypted
                .get_ciphertext_blob()
                .as_ref()
                .map(|blob| blob.as_ref()),
            Some([7; 32].as_slice())
        );
        assert_eq!(
            decrypted
                .get_encryption_context()
                .as_ref()
                .and_then(|entries| entries.get(CONTEXT_FIELD)),
            Some(&expected)
        );
    }

    #[test]
    fn sdk_responses_require_exact_key_and_256_bit_plaintext() {
        let generated = || {
            GenerateDataKeyOutput::builder()
                .key_id(KEY)
                .ciphertext_blob(Blob::new(vec![7; 32]))
                .plaintext(Blob::new(vec![19; 32]))
                .build()
        };
        assert!(parse_generated(generated(), KEY).is_ok());
        assert!(matches!(
            parse_generated(generated(), "arn:aws:kms:us-east-1:123456789012:key/other"),
            Err(KeyProviderError::InvalidResponse)
        ));
        let short = GenerateDataKeyOutput::builder()
            .key_id(KEY)
            .ciphertext_blob(Blob::new(vec![7; 32]))
            .plaintext(Blob::new(vec![19; 31]))
            .build();
        assert!(matches!(
            parse_generated(short, KEY),
            Err(KeyProviderError::InvalidResponse)
        ));

        let decrypted = || {
            DecryptOutput::builder()
                .key_id(KEY)
                .encryption_algorithm(EncryptionAlgorithmSpec::SymmetricDefault)
                .plaintext(Blob::new(vec![19; 32]))
                .build()
        };
        assert!(parse_decrypted(decrypted(), KEY).is_ok());
        assert!(matches!(
            parse_decrypted(decrypted(), "arn:aws:kms:us-east-1:123456789012:key/other"),
            Err(KeyProviderError::InvalidResponse)
        ));
    }

    #[test]
    fn provider_error_classes_do_not_include_service_messages() {
        assert_eq!(
            classify_error(Some("AccessDeniedException")),
            KeyProviderError::AccessDenied
        );
        assert_eq!(
            classify_error(Some("ThrottlingException")),
            KeyProviderError::Unavailable
        );
        assert_eq!(classify_error(None), KeyProviderError::Unavailable);
    }

    #[test]
    fn invalid_region_and_timeout_reject_before_network() {
        let client = local_client("http://127.0.0.1:1".into());
        assert_eq!(
            AwsKmsKeyProvider::new(client.clone(), Duration::ZERO).unwrap_err(),
            KeyProviderError::InvalidResponse
        );
        let provider = AwsKmsKeyProvider::new(client, Duration::from_secs(1)).unwrap();
        assert!(provider.validate_key_arn(KEY).is_ok());
        let other_region = "arn:aws:kms:eu-west-1:123456789012:key/abc-123";
        assert_eq!(
            provider.validate_key_arn(other_region),
            Err(KeyProviderError::AccessDenied)
        );
        assert_eq!(
            new_sealer_for(&provider, other_region, object_identity()).unwrap_err(),
            cognivium_envelope_crypto::KeyError::Provider(KeyProviderError::AccessDenied)
        );
    }

    fn object_identity() -> ObjectIdentity {
        ObjectIdentity {
            database_id: [1; 16],
            security_domain: [2; 16],
            object_id: [3; 16],
            generation: 7,
            kind: ObjectKind::Wal,
        }
    }

    fn accept_bounded(listener: &TcpListener) -> TcpStream {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    stream
                        .set_read_timeout(Some(Duration::from_secs(10)))
                        .unwrap();
                    stream
                        .set_write_timeout(Some(Duration::from_secs(10)))
                        .unwrap();
                    return stream;
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline, "KMS request not received");
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(error) => panic!("KMS listener: {error}"),
            }
        }
    }

    fn read_request(stream: &mut TcpStream) -> (String, serde_json::Value) {
        let mut bytes = Vec::new();
        let mut block = [0_u8; 4096];
        let (head_end, body_len) = loop {
            let count = stream.read(&mut block).unwrap();
            assert!(count > 0 && bytes.len() + count <= 16 * 1024);
            bytes.extend_from_slice(&block[..count]);
            if let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
                let end = end + 4;
                let head = std::str::from_utf8(&bytes[..end]).unwrap();
                let length = head
                    .lines()
                    .find_map(|line| {
                        line.to_ascii_lowercase()
                            .strip_prefix("content-length: ")
                            .and_then(|value| value.trim().parse::<usize>().ok())
                    })
                    .unwrap();
                break (end, length);
            }
        };
        while bytes.len() < head_end + body_len {
            let count = stream.read(&mut block).unwrap();
            assert!(count > 0 && bytes.len() + count <= 16 * 1024);
            bytes.extend_from_slice(&block[..count]);
        }
        let head = std::str::from_utf8(&bytes[..head_end]).unwrap().to_owned();
        let body = serde_json::from_slice(&bytes[head_end..head_end + body_len]).unwrap();
        (head, body)
    }

    fn respond(stream: &mut TcpStream, status: &str, body: &str) {
        let head = format!(
            "HTTP/1.1 {status}\r\ncontent-type: application/x-amz-json-1.1\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(head.as_bytes()).unwrap();
        stream.write_all(body.as_bytes()).unwrap();
        stream.flush().unwrap();
    }

    fn local_client(endpoint: String) -> Client {
        let config = aws_sdk_kms::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("test", "test", None, None, "test"))
            .endpoint_url(endpoint)
            .build();
        Client::from_conf(config)
    }

    #[test]
    fn signed_worker_roundtrip_binds_exact_aws_context_and_key() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let expected_context = context_hex(&object_identity().kms_context());
        let server = std::thread::spawn(move || {
            for target in ["TrentService.GenerateDataKey", "TrentService.Decrypt"] {
                let mut stream = accept_bounded(&listener);
                let (head, body) = read_request(&mut stream);
                let lower = head.to_ascii_lowercase();
                assert!(lower.contains(&format!("x-amz-target: {}", target.to_ascii_lowercase())));
                assert!(lower.contains("authorization: aws4-hmac-sha256"));
                assert_eq!(body["KeyId"], KEY);
                assert_eq!(body["EncryptionContext"][CONTEXT_FIELD], expected_context);
                if target.ends_with("GenerateDataKey") {
                    assert_eq!(body["KeySpec"], "AES_256");
                    let response = serde_json::json!({
                        "KeyId": KEY,
                        "CiphertextBlob": STANDARD.encode([7; 32]),
                        "Plaintext": STANDARD.encode([19; 32]),
                    });
                    respond(&mut stream, "200 OK", &response.to_string());
                } else {
                    assert_eq!(body["CiphertextBlob"], STANDARD.encode([7; 32]));
                    let response = serde_json::json!({
                        "KeyId": KEY,
                        "EncryptionAlgorithm": "SYMMETRIC_DEFAULT",
                        "Plaintext": STANDARD.encode([19; 32]),
                    });
                    respond(&mut stream, "200 OK", &response.to_string());
                }
            }
        });
        let provider =
            AwsKmsKeyProvider::new(local_client(endpoint), Duration::from_secs(10)).unwrap();
        let mut sealer = new_sealer_for(&provider, KEY, object_identity()).unwrap();
        let header = sealer.header().encoded().to_vec();
        let frame = sealer.seal_next(b"durable").unwrap();
        let opener = new_opener_for(&provider, KEY, object_identity(), &header).unwrap();
        assert_eq!(opener.open_frame(0, &frame).unwrap(), b"durable");
        drop(provider);
        server.join().unwrap();
    }

    #[test]
    fn signed_worker_maps_kms_deny_without_leaking_service_text() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let mut stream = accept_bounded(&listener);
            let (_, request) = read_request(&mut stream);
            assert_eq!(request["KeyId"], KEY);
            respond(
                &mut stream,
                "400 Bad Request",
                r#"{"__type":"AccessDeniedException","message":"private-service-detail"}"#,
            );
        });
        let provider =
            AwsKmsKeyProvider::new(local_client(endpoint), Duration::from_secs(10)).unwrap();
        let error = new_sealer_for(&provider, KEY, object_identity()).unwrap_err();
        assert_eq!(
            error,
            cognivium_envelope_crypto::KeyError::Provider(KeyProviderError::AccessDenied)
        );
        assert!(!format!("{error:?} {error}").contains("private-service-detail"));
        drop(provider);
        server.join().unwrap();
    }
}
