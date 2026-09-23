use axum::body::Body;
use axum::extract::DefaultBodyLimit;
use axum::extract::{Path, Query, State};
use axum::http::header::{CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE, ETAG};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use cognivium_common::Digest;
use cognivium_replication_api::ReplicationCodec;
use serde::Deserialize;

mod repair_extent;
mod repair_manifest;

use super::authorization::ReplicationRead;
use super::{ApiError, AppState};
use crate::Error;

const MANIFEST_CONTENT_TYPE: &str = "application/vnd.cognivium.replication-manifest+json";
const PAGE_CONTENT_TYPE: &str = "application/vnd.cognivium.replication-page";
const PACKAGE_DIGEST: HeaderName = HeaderName::from_static("x-cognivium-package-digest");
const SOURCE_TERM: HeaderName = HeaderName::from_static("x-cognivium-source-term");
const PAGE_ORDINAL: HeaderName = HeaderName::from_static("x-cognivium-page-ordinal");
const PAGE_ENCODED_BYTES: HeaderName = HeaderName::from_static("x-cognivium-page-encoded-bytes");
const PAGE_DECODED_BYTES: HeaderName = HeaderName::from_static("x-cognivium-page-decoded-bytes");
const PAGE_CODEC: HeaderName = HeaderName::from_static("x-cognivium-page-codec");
const PAGE_DECODED_CRC32: HeaderName = HeaderName::from_static("x-cognivium-page-decoded-crc32");

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/replication/source/status", get(source_status))
        .route("/v1/replication/packages/next", get(next_package))
        .route(
            "/v1/replication/packages/{digest}/pages/{ordinal}",
            get(package_page),
        )
        .route(
            "/v1/replication/repair/generations/current",
            get(repair_manifest::current_manifest),
        )
        .route(
            "/v1/replication/repair/extents/current",
            post(repair_extent::current_extent).layer(DefaultBodyLimit::max(
                cognivium_replication_http::MAX_REPAIR_REQUEST_BYTES,
            )),
        )
}

async fn source_status(
    State(state): State<AppState>,
    auth: ReplicationRead,
) -> Result<Response, ApiError> {
    let _tenant = auth.tenant();
    let mut response = Json(state.db.replication_source_status()?).into_response();
    no_store(response.headers_mut());
    Ok(response)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct NextPackageQuery {
    after_commit_seq: u64,
}

async fn next_package(
    State(state): State<AppState>,
    auth: ReplicationRead,
    Query(query): Query<NextPackageQuery>,
) -> Result<Response, ApiError> {
    let _tenant = auth.tenant();
    let Some(transfer) = state
        .db
        .replication_next_package_transfer(query.after_commit_seq)?
    else {
        let mut response = StatusCode::NO_CONTENT.into_response();
        no_store(response.headers_mut());
        return Ok(response);
    };
    let content_length = transfer.bytes.len();
    let mut response = Response::new(Body::from(transfer.bytes));
    let headers = response.headers_mut();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static(MANIFEST_CONTENT_TYPE),
    );
    insert_usize(headers, CONTENT_LENGTH, content_length)?;
    insert_digest_headers(headers, &transfer.package_digest)?;
    insert_u64(headers, SOURCE_TERM, transfer.term)?;
    no_store(headers);
    Ok(response)
}

async fn package_page(
    State(state): State<AppState>,
    auth: ReplicationRead,
    Path((digest, ordinal)): Path<(String, u32)>,
) -> Result<Response, ApiError> {
    let _tenant = auth.tenant();
    let package_digest = parse_blake3_digest(digest)?;
    let transfer = state
        .db
        .replication_page_transfer(package_digest, ordinal)?;
    let mut response = Response::new(Body::from(transfer.bytes));
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(PAGE_CONTENT_TYPE));
    insert_u32(headers, CONTENT_LENGTH, transfer.encoded_bytes)?;
    insert_digest_headers(headers, &transfer.package_digest)?;
    insert_u64(headers, SOURCE_TERM, transfer.term)?;
    insert_u32(headers, PAGE_ORDINAL, transfer.ordinal)?;
    insert_u32(headers, PAGE_ENCODED_BYTES, transfer.encoded_bytes)?;
    insert_u32(headers, PAGE_DECODED_BYTES, transfer.decoded_bytes)?;
    headers.insert(
        PAGE_CODEC,
        HeaderValue::from_static(codec_name(transfer.codec)),
    );
    insert_u32(headers, PAGE_DECODED_CRC32, transfer.decoded_crc32)?;
    no_store(headers);
    Ok(response)
}

fn insert_digest_headers(headers: &mut HeaderMap, digest: &Digest) -> Result<(), ApiError> {
    let tagged = format!("{}:{}", digest.algorithm, digest.value);
    insert_header(headers, PACKAGE_DIGEST, &tagged)?;
    insert_header(headers, ETAG, &format!("\"{tagged}\""))
}

fn insert_u64(headers: &mut HeaderMap, name: HeaderName, value: u64) -> Result<(), ApiError> {
    insert_header(headers, name, &value.to_string())
}

fn insert_u32(headers: &mut HeaderMap, name: HeaderName, value: u32) -> Result<(), ApiError> {
    insert_header(headers, name, &value.to_string())
}

fn insert_usize(headers: &mut HeaderMap, name: HeaderName, value: usize) -> Result<(), ApiError> {
    insert_header(headers, name, &value.to_string())
}

fn insert_header(headers: &mut HeaderMap, name: HeaderName, value: &str) -> Result<(), ApiError> {
    let value = HeaderValue::from_str(value).map_err(|error| Error::Corruption {
        offset: 0,
        reason: format!("replication response header is invalid: {error}"),
    })?;
    headers.insert(name, value);
    Ok(())
}

fn no_store(headers: &mut HeaderMap) {
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
}

fn parse_blake3_digest(value: String) -> Result<Digest, ApiError> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        return Err(Error::InvalidInput("replication package digest is invalid".into()).into());
    }
    Ok(Digest {
        algorithm: "blake3".into(),
        value,
    })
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
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::Duration;

    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use cognivium_common::Deadline;
    use cognivium_replication_api::{LineageId, ReplicationBatch, SourceId};
    use tower::ServiceExt;

    use super::*;
    use crate::api::{ApiKeys, router};
    use crate::engine::{
        Database, DatabaseConfig, ReplicationExportEncoding, ReplicationExportRequest,
        ReplicationSourceEnableRequest,
    };
    use crate::model::{EvidenceInput, ObservationInput, TypedValue};

    fn persistent_directory() -> tempfile::TempDir {
        tempfile::tempdir_in(std::env::current_dir().expect("current directory"))
            .expect("persistent test directory")
    }

    fn observation() -> ObservationInput {
        ObservationInput {
            subject: "entity:source".into(),
            predicate: "related".into(),
            object: TypedValue::Resource("entity:target".into()),
            valid_from: 0,
            valid_to: None,
            confidence: 0.99,
            evidence: EvidenceInput {
                artifact_id: None,
                artifact_uri: "urn:replication:http".into(),
                content_hash: "sha256:replication-http".into(),
                locator: "row:1".into(),
                trust: 0.99,
            },
            text: "replication transfer".into(),
            embedding: vec![1.0, 0.0],
            context_hash: None,
            attributes: BTreeMap::new(),
        }
    }

    fn request(uri: &str, credential: &str) -> Request<Body> {
        Request::builder()
            .uri(uri)
            .header("authorization", format!("Bearer {credential}"))
            .body(Body::empty())
            .unwrap()
    }

    struct Fixture {
        _root: tempfile::TempDir,
        _backup_parent: tempfile::TempDir,
        app: Router,
        initial_head: u64,
        batch: ReplicationBatch,
        payload: Vec<u8>,
    }

    fn fixture() -> Fixture {
        let root = persistent_directory();
        let backup_parent = persistent_directory();
        let backup = backup_parent.path().join("http-replication-seed");
        let database = Database::open(DatabaseConfig::new(root.path())).unwrap();
        database.ingest("tenant-a", "seed", observation()).unwrap();
        database.backup(&backup).unwrap();
        let initial = database
            .enable_replication_source(ReplicationSourceEnableRequest {
                backup_directory: backup,
                lineage_id: LineageId::parse("http-lineage").unwrap(),
                source_id: SourceId::parse("http-source").unwrap(),
                term: 1,
            })
            .unwrap();
        database.ingest("tenant-a", "next", observation()).unwrap();
        let batch = database
            .export_replication_package(
                ReplicationExportRequest {
                    last_commit_seq: None,
                    target_page_bytes: 16 * 1024,
                    maximum_pages: 32,
                    maximum_payload_bytes: 1024 * 1024,
                    encoding: ReplicationExportEncoding::raw(),
                },
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap()
            .unwrap();
        let payload = std::fs::read(
            root.path()
                .join("replication/packages")
                .join(format!("p-{}", batch.package_digest.value))
                .join("PAYLOAD.bin"),
        )
        .unwrap();
        let app = router(
            Arc::new(database),
            ApiKeys::parse(concat!(
                "replica-key=tenant-a|roles=replica,",
                "explicit-key=tenant-a|allow=replication.read,",
                "legacy-key=tenant-a,reader-key=tenant-a|roles=reader,",
                "writer-key=tenant-a|roles=writer,operator-key=tenant-a|roles=operator"
            ))
            .unwrap(),
            1024 * 1024,
        );
        Fixture {
            _root: root,
            _backup_parent: backup_parent,
            app,
            initial_head: initial.exported_head,
            batch,
            payload,
        }
    }

    #[tokio::test]
    async fn replication_http_is_independently_authorized_before_path_parsing() {
        let fixture = fixture();
        let uri = "/v1/replication/packages/not-a-digest/pages/0";
        for credential in ["legacy-key", "reader-key", "writer-key", "operator-key"] {
            let response = fixture
                .app
                .clone()
                .oneshot(request(uri, credential))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
        }
        for credential in ["replica-key", "explicit-key"] {
            let response = fixture
                .app
                .clone()
                .oneshot(request(uri, credential))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        }
    }

    #[tokio::test]
    async fn repair_extent_authorizes_before_json_extraction() {
        let fixture = fixture();
        let manifest_uri = "/v1/replication/repair/generations/current";
        let denied_manifest = fixture
            .app
            .clone()
            .oneshot(request(manifest_uri, "reader-key"))
            .await
            .unwrap();
        assert_eq!(denied_manifest.status(), StatusCode::FORBIDDEN);
        let authorized_manifest = fixture
            .app
            .clone()
            .oneshot(request(manifest_uri, "replica-key"))
            .await
            .unwrap();
        assert!(authorized_manifest.status().is_client_error());
        assert_ne!(authorized_manifest.status(), StatusCode::FORBIDDEN);

        let uri = "/v1/replication/repair/extents/current";
        let denied = fixture
            .app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(uri)
                    .header("authorization", "Bearer reader-key")
                    .header("content-type", "application/json")
                    .body(Body::from(b"{not-json".as_slice()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);

        let authorized = fixture
            .app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(uri)
                    .header("authorization", "Bearer replica-key")
                    .header("content-type", "application/json")
                    .body(Body::from(b"{not-json".as_slice()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert!(authorized.status().is_client_error());
        assert_ne!(authorized.status(), StatusCode::FORBIDDEN);

        let oversized = fixture
            .app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(uri)
                    .header("authorization", "Bearer replica-key")
                    .header("content-type", "application/json")
                    .body(Body::from(vec![
                        b' ';
                        cognivium_replication_http::MAX_REPAIR_REQUEST_BYTES
                            + 1
                    ]))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(oversized.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn replication_http_serves_exact_next_manifest_page_and_no_content() {
        let fixture = fixture();
        let status = fixture
            .app
            .clone()
            .oneshot(request("/v1/replication/source/status", "replica-key"))
            .await
            .unwrap();
        assert_eq!(status.status(), StatusCode::OK);
        assert_eq!(status.headers()[CACHE_CONTROL], "no-store");
        let status_body = to_bytes(status.into_body(), 64 * 1024).await.unwrap();
        let status_json: serde_json::Value = serde_json::from_slice(&status_body).unwrap();
        assert_eq!(status_json["exported_head"], fixture.batch.last_commit_seq);

        let next_uri = format!(
            "/v1/replication/packages/next?after_commit_seq={}",
            fixture.initial_head
        );
        let response = fixture
            .app
            .clone()
            .oneshot(request(&next_uri, "replica-key"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
        assert_eq!(response.headers()[CONTENT_TYPE], MANIFEST_CONTENT_TYPE);
        assert_eq!(
            response.headers()[PACKAGE_DIGEST],
            format!("blake3:{}", fixture.batch.package_digest.value)
        );
        let manifest = to_bytes(response.into_body(), 16 * 1024 * 1024)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<ReplicationBatch>(&manifest).unwrap(),
            fixture.batch
        );

        let page_uri = format!(
            "/v1/replication/packages/{}/pages/0",
            fixture.batch.package_digest.value
        );
        let response = fixture
            .app
            .clone()
            .oneshot(request(&page_uri, "replica-key"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[CONTENT_TYPE], PAGE_CONTENT_TYPE);
        assert_eq!(response.headers()[PAGE_ORDINAL], "0");
        assert_eq!(response.headers()[PAGE_CODEC], "raw");
        let page = to_bytes(response.into_body(), 64 * 1024 * 1024)
            .await
            .unwrap();
        let descriptor = &fixture.batch.pages[0];
        let start = descriptor.encoded_offset as usize;
        let end = start + descriptor.encoded_bytes as usize;
        assert_eq!(page.as_ref(), &fixture.payload[start..end]);

        let no_content_uri = format!(
            "/v1/replication/packages/next?after_commit_seq={}",
            fixture.batch.last_commit_seq
        );
        let response = fixture
            .app
            .clone()
            .oneshot(request(&no_content_uri, "replica-key"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert_eq!(response.headers()[CACHE_CONTROL], "no-store");

        let unknown = "0".repeat(64);
        let response = fixture
            .app
            .oneshot(request(
                &format!("/v1/replication/packages/{unknown}/pages/0"),
                "replica-key",
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
}
