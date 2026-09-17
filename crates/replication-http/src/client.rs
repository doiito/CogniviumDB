use std::fmt;

use cognivium_common::Digest;
use cognivium_replication_api::{
    LineageId, ReplicationBatch, ReplicationCodec, ReplicationPage, SourceId,
};
use reqwest::header::{ACCEPT, AUTHORIZATION, CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE, ETAG};
use reqwest::{Response, StatusCode, Url};
use serde::Deserialize;

use crate::config::ReplicationHttpConfig;
use crate::error::{ErrorEnvelope, ServerFailure, TransportFailure};
use crate::headers::{exact, required, required_u32, required_u64};
use crate::{PROTOCOL_VERSION, PROTOCOL_VERSION_HEADER, ReplicationHttpError};

const JSON_CONTENT_TYPE: &str = "application/json";
const MANIFEST_CONTENT_TYPE: &str = "application/vnd.cognivium.replication-manifest+json";
const PAGE_CONTENT_TYPE: &str = "application/vnd.cognivium.replication-page";
const PACKAGE_DIGEST: &str = "x-cognivium-package-digest";
const SOURCE_TERM: &str = "x-cognivium-source-term";
const PAGE_ORDINAL: &str = "x-cognivium-page-ordinal";
const PAGE_ENCODED_BYTES: &str = "x-cognivium-page-encoded-bytes";
const PAGE_DECODED_BYTES: &str = "x-cognivium-page-decoded-bytes";
const PAGE_CODEC: &str = "x-cognivium-page-codec";
const PAGE_DECODED_CRC32: &str = "x-cognivium-page-decoded-crc32";
const MAX_ERROR_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RemoteSourceStatus {
    pub lineage_id: LineageId,
    pub source_id: SourceId,
    pub term: u64,
    pub seed_base_commit_seq: u64,
    pub seed_digest: Digest,
    pub exported_head: u64,
    pub last_package_digest: Digest,
    pub revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedReplicationPage {
    pub descriptor: ReplicationPage,
    pub bytes: Vec<u8>,
}

#[derive(Clone)]
pub struct ReplicationHttpClient {
    config: ReplicationHttpConfig,
    client: reqwest::Client,
}

impl fmt::Debug for ReplicationHttpClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReplicationHttpClient")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl ReplicationHttpClient {
    pub fn new(config: ReplicationHttpConfig) -> Result<Self, ReplicationHttpError> {
        let client = reqwest::Client::builder()
            .connect_timeout(config.connect_timeout)
            .timeout(config.request_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .https_only(config.base_url.scheme() == "https")
            .user_agent(&config.user_agent)
            .build()
            .map_err(map_transport_error)?;
        Ok(Self { config, client })
    }

    pub async fn source_status(&self) -> Result<RemoteSourceStatus, ReplicationHttpError> {
        let response = self
            .get("v1/replication/source/status", JSON_CONTENT_TYPE)?
            .send()
            .await
            .map_err(map_transport_error)?;
        let response = self.require_success(response).await?;
        validate_common(response.headers(), JSON_CONTENT_TYPE)?;
        let body = read_bounded(response, self.config.max_manifest_bytes).await?;
        let status: RemoteSourceStatus = serde_json::from_slice(&body).map_err(|error| {
            ReplicationHttpError::protocol(format!("invalid status JSON: {error}"))
        })?;
        validate_status(&status)?;
        Ok(status)
    }

    pub async fn next_batch(
        &self,
        after_commit_seq: u64,
    ) -> Result<Option<ReplicationBatch>, ReplicationHttpError> {
        if after_commit_seq == u64::MAX {
            return Err(ReplicationHttpError::protocol(
                "replication commit sequence is exhausted",
            ));
        }
        let mut url = self.url("v1/replication/packages/next")?;
        url.query_pairs_mut()
            .append_pair("after_commit_seq", &after_commit_seq.to_string());
        let response = self
            .request(url, MANIFEST_CONTENT_TYPE)
            .send()
            .await
            .map_err(map_transport_error)?;
        if response.status() == StatusCode::NO_CONTENT {
            validate_empty(response).await?;
            return Ok(None);
        }
        let response = self.require_success(response).await?;
        validate_common(response.headers(), MANIFEST_CONTENT_TYPE)?;
        let tagged_digest = required(response.headers(), PACKAGE_DIGEST)?.to_owned();
        let etag = required(response.headers(), ETAG.as_str())?.to_owned();
        let term = required_u64(response.headers(), SOURCE_TERM)?;
        let body = read_bounded(response, self.config.max_manifest_bytes).await?;
        let batch: ReplicationBatch = serde_json::from_slice(&body).map_err(|error| {
            ReplicationHttpError::protocol(format!("invalid replication manifest JSON: {error}"))
        })?;
        batch.validate().map_err(|error| {
            ReplicationHttpError::protocol(format!("invalid replication manifest: {error}"))
        })?;
        validate_digest_binding(&batch.package_digest, &tagged_digest, &etag)?;
        if term != batch.term || batch.first_commit_seq != after_commit_seq + 1 {
            return Err(ReplicationHttpError::protocol(
                "next manifest identity or commit continuity disagrees".to_owned(),
            ));
        }
        Ok(Some(batch))
    }

    pub async fn page(
        &self,
        batch: &ReplicationBatch,
        ordinal: u32,
    ) -> Result<EncodedReplicationPage, ReplicationHttpError> {
        batch.validate().map_err(|error| {
            ReplicationHttpError::protocol(format!("invalid requested manifest: {error}"))
        })?;
        let descriptor = batch
            .pages
            .get(ordinal as usize)
            .filter(|page| page.ordinal == ordinal)
            .cloned()
            .ok_or_else(|| {
                ReplicationHttpError::protocol("page ordinal is absent from manifest")
            })?;
        let path = format!(
            "v1/replication/packages/{}/pages/{ordinal}",
            batch.package_digest.value
        );
        let response = self
            .get(&path, PAGE_CONTENT_TYPE)?
            .send()
            .await
            .map_err(map_transport_error)?;
        let response = self.require_success(response).await?;
        validate_common(response.headers(), PAGE_CONTENT_TYPE)?;
        validate_page_headers(response.headers(), batch, &descriptor)?;
        let bytes = read_bounded(response, descriptor.encoded_bytes as usize).await?;
        if bytes.len() != descriptor.encoded_bytes as usize {
            return Err(ReplicationHttpError::protocol(
                "page body length disagrees with the manifest".to_owned(),
            ));
        }
        Ok(EncodedReplicationPage { descriptor, bytes })
    }

    fn get(
        &self,
        path: &str,
        accept: &'static str,
    ) -> Result<reqwest::RequestBuilder, ReplicationHttpError> {
        Ok(self.request(self.url(path)?, accept))
    }

    fn request(&self, url: Url, accept: &'static str) -> reqwest::RequestBuilder {
        self.client
            .get(url)
            .timeout(self.config.request_timeout)
            .header(
                AUTHORIZATION,
                format!("Bearer {}", self.config.bearer_token),
            )
            .header(PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION)
            .header(ACCEPT, accept)
    }

    fn url(&self, path: &str) -> Result<Url, ReplicationHttpError> {
        self.config.base_url.join(path).map_err(|error| {
            ReplicationHttpError::protocol(format!("invalid request path: {error}"))
        })
    }

    async fn require_success(&self, response: Response) -> Result<Response, ReplicationHttpError> {
        if response.status().is_success() {
            Ok(response)
        } else {
            Err(server_failure(response).await)
        }
    }
}

fn validate_common(
    headers: &reqwest::header::HeaderMap,
    content_type: &'static str,
) -> Result<(), ReplicationHttpError> {
    exact(headers, PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION)?;
    exact(headers, CONTENT_TYPE.as_str(), content_type)?;
    exact(headers, CACHE_CONTROL.as_str(), "no-store")?;
    let _ = required_u64(headers, CONTENT_LENGTH.as_str())?;
    Ok(())
}

async fn validate_empty(response: Response) -> Result<(), ReplicationHttpError> {
    exact(
        response.headers(),
        PROTOCOL_VERSION_HEADER,
        PROTOCOL_VERSION,
    )?;
    exact(response.headers(), CACHE_CONTROL.as_str(), "no-store")?;
    let mut lengths = response.headers().get_all(CONTENT_LENGTH).iter();
    if lengths.next().is_some_and(|length| length != "0") || lengths.next().is_some() {
        return Err(ReplicationHttpError::protocol(
            "204 response has an invalid content length",
        ));
    }
    let mut response = response;
    if response
        .chunk()
        .await
        .map_err(map_transport_error)?
        .is_some_and(|chunk| !chunk.is_empty())
    {
        return Err(ReplicationHttpError::protocol(
            "204 response body is not empty",
        ));
    }
    Ok(())
}

fn validate_status(status: &RemoteSourceStatus) -> Result<(), ReplicationHttpError> {
    LineageId::parse(status.lineage_id.as_str()).map_err(|error| {
        ReplicationHttpError::protocol(format!("invalid source lineage: {error}"))
    })?;
    SourceId::parse(status.source_id.as_str()).map_err(|error| {
        ReplicationHttpError::protocol(format!("invalid source identity: {error}"))
    })?;
    validate_digest(&status.seed_digest)?;
    validate_digest(&status.last_package_digest)?;
    if status.term == 0
        || status.revision == 0
        || status.seed_base_commit_seq > status.exported_head
        || (status.seed_base_commit_seq == status.exported_head
            && status.seed_digest != status.last_package_digest)
    {
        return Err(ReplicationHttpError::protocol(
            "source status counters are inconsistent",
        ));
    }
    Ok(())
}

fn validate_page_headers(
    headers: &reqwest::header::HeaderMap,
    batch: &ReplicationBatch,
    page: &ReplicationPage,
) -> Result<(), ReplicationHttpError> {
    let tagged = tagged_digest(&batch.package_digest)?;
    exact(headers, PACKAGE_DIGEST, &tagged)?;
    exact(headers, ETAG.as_str(), &format!("\"{tagged}\""))?;
    if required_u64(headers, SOURCE_TERM)? != batch.term
        || required_u32(headers, PAGE_ORDINAL)? != page.ordinal
        || required_u32(headers, PAGE_ENCODED_BYTES)? != page.encoded_bytes
        || required_u32(headers, PAGE_DECODED_BYTES)? != page.decoded_bytes
        || required_u32(headers, PAGE_DECODED_CRC32)? != page.decoded_crc32
        || required(headers, PAGE_CODEC)? != codec_name(page.codec)
        || required_u64(headers, CONTENT_LENGTH.as_str())? != u64::from(page.encoded_bytes)
    {
        return Err(ReplicationHttpError::protocol(
            "page response headers disagree with the manifest",
        ));
    }
    Ok(())
}

fn validate_digest_binding(
    digest: &Digest,
    tagged: &str,
    etag: &str,
) -> Result<(), ReplicationHttpError> {
    let expected = tagged_digest(digest)?;
    if tagged != expected || etag != format!("\"{expected}\"") {
        return Err(ReplicationHttpError::protocol(
            "manifest response digest headers disagree",
        ));
    }
    Ok(())
}

fn tagged_digest(digest: &Digest) -> Result<String, ReplicationHttpError> {
    validate_digest(digest)?;
    Ok(format!("{}:{}", digest.algorithm, digest.value))
}

fn validate_digest(digest: &Digest) -> Result<(), ReplicationHttpError> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        Err(ReplicationHttpError::protocol("invalid BLAKE3 digest"))
    } else {
        Ok(())
    }
}

async fn read_bounded(
    mut response: Response,
    limit: usize,
) -> Result<Vec<u8>, ReplicationHttpError> {
    let declared = required_u64(response.headers(), CONTENT_LENGTH.as_str())?;
    if declared > limit as u64 {
        return Err(ReplicationHttpError::ResponseTooLarge { limit });
    }
    let expected =
        usize::try_from(declared).map_err(|_| ReplicationHttpError::ResponseTooLarge { limit })?;
    let mut body = Vec::new();
    body.try_reserve_exact(expected)
        .map_err(|_| ReplicationHttpError::ResponseTooLarge { limit })?;
    while let Some(chunk) = response.chunk().await.map_err(map_transport_error)? {
        let next = body
            .len()
            .checked_add(chunk.len())
            .filter(|length| *length <= limit)
            .ok_or(ReplicationHttpError::ResponseTooLarge { limit })?;
        if next > expected {
            return Err(ReplicationHttpError::protocol(
                "response body exceeds its declared content length",
            ));
        }
        body.extend_from_slice(&chunk);
    }
    if body.len() != expected {
        return Err(ReplicationHttpError::protocol(
            "response body is shorter than its declared content length",
        ));
    }
    Ok(body)
}

async fn server_failure(response: Response) -> ReplicationHttpError {
    let status = response.status().as_u16();
    let fallback_retryable = matches!(status, 429 | 502 | 503 | 504);
    let body = read_error_bounded(response, MAX_ERROR_BYTES)
        .await
        .unwrap_or_default();
    let envelope = serde_json::from_slice::<ErrorEnvelope>(&body).ok();
    ReplicationHttpError::Server(Box::new(ServerFailure {
        status,
        code: envelope
            .as_ref()
            .map_or_else(|| "HTTP_ERROR".to_owned(), |value| value.code.clone()),
        retryable: envelope.as_ref().is_some_and(|value| value.retryable) || fallback_retryable,
        trace_id: envelope.map_or_else(String::new, |value| value.trace_id),
    }))
}

async fn read_error_bounded(
    mut response: Response,
    limit: usize,
) -> Result<Vec<u8>, ReplicationHttpError> {
    if response
        .content_length()
        .is_some_and(|length| length > limit as u64)
    {
        return Err(ReplicationHttpError::ResponseTooLarge { limit });
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(map_transport_error)? {
        let next = body
            .len()
            .checked_add(chunk.len())
            .filter(|length| *length <= limit)
            .ok_or(ReplicationHttpError::ResponseTooLarge { limit })?;
        body.try_reserve(next - body.len())
            .map_err(|_| ReplicationHttpError::ResponseTooLarge { limit })?;
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn map_transport_error(error: reqwest::Error) -> ReplicationHttpError {
    let kind = if error.is_timeout() {
        TransportFailure::Timeout
    } else if error.is_connect() {
        TransportFailure::Connect
    } else {
        TransportFailure::RequestOrResponse
    };
    ReplicationHttpError::Transport {
        kind,
        message: error.to_string(),
    }
}

const fn codec_name(codec: ReplicationCodec) -> &'static str {
    match codec {
        ReplicationCodec::Raw => "raw",
        ReplicationCodec::AdaptiveLz4Fast => "adaptive_lz4_fast",
        ReplicationCodec::AdaptiveZstdLevel1 => "adaptive_zstd_level1",
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::Router;
    use axum::body::Body;
    use axum::extract::State;
    use axum::http::header::{CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE, ETAG, LOCATION};
    use axum::http::{HeaderMap, HeaderValue, StatusCode};
    use axum::response::Response;
    use axum::routing::get;

    use super::*;

    #[derive(Debug)]
    struct Fixture {
        batch: ReplicationBatch,
        page: Vec<u8>,
    }

    fn fixture() -> Fixture {
        let page = b"canonical-page".to_vec();
        let mut batch = ReplicationBatch {
            format_version: cognivium_replication_api::REPLICATION_FORMAT_VERSION,
            lineage_id: LineageId::parse("lineage-http").unwrap(),
            source_id: SourceId::parse("source-http").unwrap(),
            term: 7,
            seed_digest: Digest::blake3(b"seed"),
            first_commit_seq: 1,
            last_commit_seq: 1,
            record_count: 1,
            previous_package_digest: Digest::blake3(b"previous"),
            payload_bytes: page.len() as u64,
            payload_digest: Digest::blake3(&page),
            pages: vec![ReplicationPage {
                ordinal: 0,
                first_commit_seq: 1,
                last_commit_seq: 1,
                encoded_offset: 0,
                encoded_bytes: page.len() as u32,
                decoded_bytes: page.len() as u32,
                codec: ReplicationCodec::Raw,
                decoded_crc32: 123_456,
            }],
            package_digest: Digest::blake3(b"placeholder"),
        };
        batch.package_digest = batch.canonical_digest();
        batch.validate().unwrap();
        Fixture { batch, page }
    }

    fn common_headers(response: &mut Response, content_type: &'static str, length: usize) {
        response.headers_mut().insert(
            PROTOCOL_VERSION_HEADER,
            HeaderValue::from_static(PROTOCOL_VERSION),
        );
        response
            .headers_mut()
            .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
        response
            .headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
        response.headers_mut().insert(
            CONTENT_LENGTH,
            HeaderValue::from_str(&length.to_string()).unwrap(),
        );
    }

    async fn status(State(fixture): State<Arc<Fixture>>, headers: HeaderMap) -> Response {
        assert_eq!(headers[PROTOCOL_VERSION_HEADER], PROTOCOL_VERSION);
        assert_eq!(headers["authorization"], "Bearer replica-secret");
        let body = serde_json::to_vec(&serde_json::json!({
            "lineage_id": fixture.batch.lineage_id,
            "source_id": fixture.batch.source_id,
            "term": fixture.batch.term,
            "seed_base_commit_seq": 0,
            "seed_digest": fixture.batch.seed_digest,
            "exported_head": fixture.batch.last_commit_seq,
            "last_package_digest": fixture.batch.package_digest,
            "revision": 2
        }))
        .unwrap();
        let mut response = Response::new(Body::from(body.clone()));
        common_headers(&mut response, JSON_CONTENT_TYPE, body.len());
        response
    }

    async fn manifest(State(fixture): State<Arc<Fixture>>) -> Response {
        let body = serde_json::to_vec(&fixture.batch).unwrap();
        let tagged = format!("blake3:{}", fixture.batch.package_digest.value);
        let mut response = Response::new(Body::from(body.clone()));
        common_headers(&mut response, MANIFEST_CONTENT_TYPE, body.len());
        response
            .headers_mut()
            .insert(PACKAGE_DIGEST, HeaderValue::from_str(&tagged).unwrap());
        response.headers_mut().insert(
            ETAG,
            HeaderValue::from_str(&format!("\"{tagged}\"")).unwrap(),
        );
        response.headers_mut().insert(
            SOURCE_TERM,
            HeaderValue::from_str(&fixture.batch.term.to_string()).unwrap(),
        );
        response
    }

    async fn page(State(fixture): State<Arc<Fixture>>) -> Response {
        let descriptor = &fixture.batch.pages[0];
        let tagged = format!("blake3:{}", fixture.batch.package_digest.value);
        let mut response = Response::new(Body::from(fixture.page.clone()));
        common_headers(&mut response, PAGE_CONTENT_TYPE, fixture.page.len());
        for (name, value) in [
            (PACKAGE_DIGEST, tagged.clone()),
            (SOURCE_TERM, fixture.batch.term.to_string()),
            (PAGE_ORDINAL, descriptor.ordinal.to_string()),
            (PAGE_ENCODED_BYTES, descriptor.encoded_bytes.to_string()),
            (PAGE_DECODED_BYTES, descriptor.decoded_bytes.to_string()),
            (PAGE_CODEC, codec_name(descriptor.codec).to_owned()),
            (PAGE_DECODED_CRC32, descriptor.decoded_crc32.to_string()),
        ] {
            response
                .headers_mut()
                .insert(name, HeaderValue::from_str(&value).unwrap());
        }
        response.headers_mut().insert(
            ETAG,
            HeaderValue::from_str(&format!("\"{tagged}\"")).unwrap(),
        );
        response
    }

    async fn no_content() -> Response {
        let mut response = Response::new(Body::empty());
        *response.status_mut() = StatusCode::NO_CONTENT;
        response.headers_mut().insert(
            PROTOCOL_VERSION_HEADER,
            HeaderValue::from_static(PROTOCOL_VERSION),
        );
        response
            .headers_mut()
            .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
        response
    }

    async fn duplicate_digest(State(fixture): State<Arc<Fixture>>) -> Response {
        let mut response = manifest(State(fixture.clone())).await;
        response.headers_mut().append(
            PACKAGE_DIGEST,
            HeaderValue::from_static(
                "blake3:0000000000000000000000000000000000000000000000000000000000000000",
            ),
        );
        response
    }

    async fn wrong_etag(State(fixture): State<Arc<Fixture>>) -> Response {
        let mut response = manifest(State(fixture)).await;
        response
            .headers_mut()
            .insert(ETAG, HeaderValue::from_static("\"blake3:wrong\""));
        response
    }

    async fn wrong_content_type(State(fixture): State<Arc<Fixture>>) -> Response {
        let mut response = manifest(State(fixture)).await;
        response
            .headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        response
    }

    async fn wrong_page_codec(State(fixture): State<Arc<Fixture>>) -> Response {
        let mut response = page(State(fixture)).await;
        response
            .headers_mut()
            .insert(PAGE_CODEC, HeaderValue::from_static("adaptive_zstd_level1"));
        response
    }

    async fn redirect() -> Response {
        let mut response = Response::new(Body::empty());
        *response.status_mut() = StatusCode::TEMPORARY_REDIRECT;
        response.headers_mut().insert(
            LOCATION,
            HeaderValue::from_static("https://attacker.invalid/"),
        );
        response
    }

    async fn spawn(router: Router) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        (format!("http://{address}"), task)
    }

    fn client(base_url: &str) -> ReplicationHttpClient {
        let config = ReplicationHttpConfig::builder(base_url, "replica-secret")
            .allow_insecure_loopback(true)
            .build()
            .unwrap();
        ReplicationHttpClient::new(config).unwrap()
    }

    #[tokio::test]
    async fn exact_status_manifest_page_and_empty_tail_are_accepted() {
        let fixture = Arc::new(fixture());
        let router = Router::new()
            .route("/v1/replication/source/status", get(status))
            .route("/v1/replication/packages/next", get(manifest))
            .route(
                "/v1/replication/packages/{digest}/pages/{ordinal}",
                get(page),
            )
            .with_state(fixture.clone());
        let (base_url, server) = spawn(router).await;
        let http_client = client(&base_url);
        let remote = http_client.source_status().await.unwrap();
        assert_eq!(remote.exported_head, 1);
        assert_eq!(remote.seed_digest, fixture.batch.seed_digest);
        let batch = http_client.next_batch(0).await.unwrap().unwrap();
        assert_eq!(batch, fixture.batch);
        let encoded = http_client.page(&batch, 0).await.unwrap();
        assert_eq!(encoded.bytes, fixture.page);
        server.abort();

        let router = Router::new().route("/v1/replication/packages/next", get(no_content));
        let (base_url, server) = spawn(router).await;
        assert!(client(&base_url).next_batch(1).await.unwrap().is_none());
        server.abort();
    }

    #[tokio::test]
    async fn duplicate_identity_headers_and_redirects_are_rejected() {
        let router = Router::new()
            .route("/v1/replication/packages/next", get(duplicate_digest))
            .with_state(Arc::new(fixture()));
        let (base_url, server) = spawn(router).await;
        assert!(matches!(
            client(&base_url).next_batch(0).await,
            Err(ReplicationHttpError::Protocol(_))
        ));
        server.abort();

        let router = Router::new()
            .route("/v1/replication/packages/next", get(wrong_etag))
            .with_state(Arc::new(fixture()));
        let (base_url, server) = spawn(router).await;
        assert!(matches!(
            client(&base_url).next_batch(0).await,
            Err(ReplicationHttpError::Protocol(_))
        ));
        server.abort();

        let router = Router::new()
            .route("/v1/replication/packages/next", get(wrong_content_type))
            .with_state(Arc::new(fixture()));
        let (base_url, server) = spawn(router).await;
        assert!(matches!(
            client(&base_url).next_batch(0).await,
            Err(ReplicationHttpError::Protocol(_))
        ));
        server.abort();

        let fixture = Arc::new(fixture());
        let batch = fixture.batch.clone();
        let router = Router::new()
            .route(
                "/v1/replication/packages/{digest}/pages/{ordinal}",
                get(wrong_page_codec),
            )
            .with_state(fixture);
        let (base_url, server) = spawn(router).await;
        assert!(matches!(
            client(&base_url).page(&batch, 0).await,
            Err(ReplicationHttpError::Protocol(_))
        ));
        server.abort();

        let router = Router::new().route("/v1/replication/packages/next", get(redirect));
        let (base_url, server) = spawn(router).await;
        let error = client(&base_url).next_batch(0).await.unwrap_err();
        assert!(
            matches!(error, ReplicationHttpError::Server(ref failure) if failure.status == 307)
        );
        server.abort();
    }

    #[test]
    fn client_debug_never_contains_the_bearer_secret() {
        let client = client("http://127.0.0.1:1");
        assert!(!format!("{client:?}").contains("replica-secret"));
    }
}
