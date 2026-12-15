use super::cases::{Case, Kind};
use super::*;
use crate::api::{ApiKeys, encrypted_database_router, encrypted_knowledge_router};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
    response::Response,
};
use serde_json::{Value, to_value};
use std::sync::atomic::Ordering;
use tower::ServiceExt;

#[path = "result_reads.rs"]
mod result_reads;

#[path = "document_exports.rs"]
mod document_exports;

#[path = "document_reads.rs"]
mod document_reads;

#[path = "schema_reads.rs"]
mod schema_reads;

fn keys() -> ApiKeys {
    ApiKeys::parse("schema-key=tenant-a|allow=schema.manage,document-key=tenant-a|allow=semantic.write,reader-key=tenant-a|allow=schema.read,second-key=tenant-b|allow=schema.manage,governance-key=tenant-a|allow=knowledge.write,memory-key=tenant-a|allow=memory.write").unwrap()
}

fn route(case: &Case) -> (&'static str, Value, StatusCode) {
    use StatusCode as S;
    match case {
        Case::Context(r) => ("/v1/schema/contexts", to_value(r).unwrap(), S::CREATED),
        Case::ShapeRegister(r) => ("/v1/schema/shapes", to_value(r).unwrap(), S::CREATED),
        Case::ShapeActivate(r) => (
            "/v1/schema/shapes/rotation-shapes/activate",
            to_value(r).unwrap(),
            S::OK,
        ),
        Case::OntologyRegister(r) => ("/v1/schema/ontologies", to_value(r).unwrap(), S::CREATED),
        Case::OntologyActivate(r) => (
            "/v1/schema/ontologies/rotation-ontology/activate",
            to_value(r).unwrap(),
            S::OK,
        ),
        Case::ProjectionRegister(r) => ("/v1/schema/projections", to_value(r).unwrap(), S::CREATED),
        Case::ProjectionBuild(r) => (
            "/v1/schema/projections/rotation-projection/build",
            to_value(r).unwrap(),
            S::OK,
        ),
        Case::ProjectionActivate(r) => (
            "/v1/schema/projections/rotation-projection/activate",
            to_value(r).unwrap(),
            S::OK,
        ),
        Case::Document(r) => ("/v1/semantic/documents", to_value(r).unwrap(), S::CREATED),
    }
}

async fn get(router: &Router, path: &str, token: Option<&str>) -> Response {
    let mut req = Request::get(path);
    if let Some(token) = token {
        req = req.header("authorization", format!("Bearer {token}"));
    }
    router
        .clone()
        .oneshot(req.body(Body::empty()).unwrap())
        .await
        .unwrap()
}

async fn read(db: &EncryptedDatabase, router: &Router, path: &str, token: &str) -> Value {
    let r = get(router, path, Some(token)).await;
    assert_eq!(r.status(), StatusCode::OK, "{path}");
    assert_eq!(r.headers()["cache-control"], "private, no-store");
    assert_eq!(r.headers()["content-type"], "application/json");
    let size: usize = r.headers()["content-length"]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    let bytes = to_bytes(r.into_body(), 65536).await.unwrap();
    assert_eq!(size, bytes.len());
    let retained = bytes.clone();
    drop(bytes);
    assert!(db.metrics().unwrap().query_wire_memory.used > 0);
    let parsed = serde_json::from_slice(&retained).unwrap();
    drop(retained);
    assert_eq!(db.metrics().unwrap().query_wire_memory.used, 0);
    parsed
}

async fn code(response: Response, status: StatusCode) -> String {
    assert_eq!(response.status(), status);
    let bytes = to_bytes(response.into_body(), 65536).await.unwrap();
    let error: Value = serde_json::from_slice(&bytes).unwrap();
    error["code"].as_str().unwrap().to_owned()
}

async fn post(app: &Router, path: &str, token: &str, ids: &[&str], body: String) -> Response {
    let mut request = Request::post(path)
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {token}"));
    for id in ids {
        request = request.header("idempotency-key", *id);
    }
    app.clone()
        .oneshot(request.body(Body::from(body)).unwrap())
        .await
        .unwrap()
}

async fn receipt(db: &EncryptedDatabase, response: Response, expected: StatusCode) -> Value {
    if response.status() != expected {
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 65536).await.unwrap();
        panic!(
            "expected {expected}, received {status}: {}",
            String::from_utf8_lossy(&bytes)
        );
    }
    assert_eq!(response.headers()["cache-control"], "private, no-store");
    assert_eq!(response.headers()["content-type"], "application/json");
    let length: usize = response.headers()["content-length"]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(db.metrics().unwrap().query_wire_memory.used > 0);
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(bytes.len(), length);
    let value = serde_json::from_slice(&bytes).unwrap();
    drop(bytes);
    assert_eq!(db.metrics().unwrap().query_wire_memory.used, 0);
    value
}

#[tokio::test]
async fn encrypted_semantic_routes_commit_and_replay_after_authenticated_reopen() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        let f = fixture();
        let case = Case::setup(&f, kind);
        let (path, body, status) = route(&case);
        let document = matches!(case, Case::Document(_));
        let (token, wrong) = if document {
            ("document-key", "schema-key")
        } else {
            ("schema-key", "document-key")
        };
        let before = f.db.commit_seq().unwrap();
        let app = encrypted_database_router(f.db.clone(), keys(), 64 * 1024);
        assert_eq!(
            post(&app, path, wrong, &["one"], "{".into()).await.status(),
            StatusCode::FORBIDDEN,
            "{kind:?}"
        );
        let result = post(&app, path, token, &["one"], body.to_string()).await;
        let mut first = receipt(&f.db, result, status).await;
        assert_eq!(first["commit_seq"], before + 1, "{kind:?}");
        assert_eq!(first["idempotent_replay"], false);
        assert_head(&f.db, before + 1);
        drop(app);
        let f = matrix::reopen(f);
        let app = encrypted_database_router(f.db.clone(), keys(), 64 * 1024);
        f.provider.forbidden.store(true, Ordering::SeqCst);
        first["idempotent_replay"] = true.into();
        let replay = post(&app, path, token, &["one"], body.to_string()).await;
        assert_eq!(receipt(&f.db, replay, status).await, first, "{kind:?}");
        assert_head(&f.db, before + 1);
    }
}

#[tokio::test]
async fn encrypted_semantic_routes_enforce_profile_headers_limits_and_tenant_receipts() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let ctx = to_value(context()).unwrap().to_string();
    let path = "/v1/schema/contexts";
    let narrow = encrypted_knowledge_router(f.db.clone(), keys(), 4096);
    assert_eq!(
        post(&narrow, path, "schema-key", &["key"], ctx.clone())
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    let app = encrypted_database_router(f.db.clone(), keys(), 4096);
    let before = f.db.commit_seq().unwrap();
    for ids in [vec![], vec!["x", "y"]] {
        assert_eq!(
            post(&app, path, "schema-key", &ids, ctx.clone())
                .await
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(
        post(&app, path, "reader-key", &["key"], "{".into())
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        post(&app, path, "schema-key", &["key"], " ".repeat(4097))
            .await
            .status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
    assert_head(&f.db, before);
    for (i, token) in ["schema-key", "second-key"].into_iter().enumerate() {
        let res = post(&app, path, token, &["key"], ctx.clone()).await;
        let row = receipt(&f.db, res, StatusCode::CREATED).await;
        assert_eq!(row["commit_seq"], before + i as u64 + 1);
        assert_eq!(row["idempotent_replay"], false);
    }
    let (shapes, body, _) = route(&Case::setup(&f, Kind::ShapeRegister));
    assert_eq!(
        post(&app, shapes, "schema-key", &["key"], body.to_string())
            .await
            .status(),
        StatusCode::CONFLICT
    );
    assert_head(&f.db, before + 2);
}

struct Write<'a> {
    path: &'a str,
    key: &'a str,
    token: &'a str,
    body: Value,
    status: StatusCode,
}

impl Write<'_> {
    async fn send(&self, router: &Router, key: &str) -> Response {
        post(router, self.path, self.token, &[key], self.body.to_string()).await
    }
}

async fn verify_receipt_isolation(f: Fixture, first: Write<'_>, second: Write<'_>) {
    let before = f.db.commit_seq().unwrap();
    let app = encrypted_database_router(f.db.clone(), keys(), 64 * 1024);
    let mut receipts = Vec::new();
    for write in [&first, &second] {
        receipts.push(receipt(&f.db, write.send(&app, write.key).await, write.status).await);
    }
    drop(app);
    let f = matrix::reopen(f);
    let app = encrypted_database_router(f.db.clone(), keys(), 64 * 1024);
    f.provider.forbidden.store(true, Ordering::SeqCst);
    for ((write, foreign), mut original) in [(&first, second.key), (&second, first.key)]
        .into_iter()
        .zip(receipts)
    {
        assert_eq!(
            write.send(&app, foreign).await.status(),
            StatusCode::CONFLICT,
            "{}",
            write.path
        );
        original["idempotent_replay"] = true.into();
        assert_eq!(
            receipt(&f.db, write.send(&app, write.key).await, write.status).await,
            original
        );
        assert_head(&f.db, before + 2);
    }
}

#[tokio::test]
async fn schema_and_claim_governance_receipts_are_isolated_after_reopen() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let claim =
        f.db.ingest("tenant-a", "claim-source", crate::engine::tests::input())
            .unwrap();
    let path = format!("/v1/knowledge/claims/{}/transitions", claim.claim_ids[0]);
    let transition = ClaimTransitionRequest {
        expected_system_from: claim.commit_seq,
        new_status: ClaimStatus::Contested,
        superseded_by: None,
        actor: "operator".into(),
        reason: "verify governance history".into(),
    };
    verify_receipt_isolation(
        f,
        Write {
            path: &path,
            key: "claim-key",
            token: "governance-key",
            body: to_value(transition).unwrap(),
            status: StatusCode::OK,
        },
        Write {
            path: "/v1/schema/contexts",
            key: "schema-key",
            token: "schema-key",
            body: to_value(context()).unwrap(),
            status: StatusCode::CREATED,
        },
    )
    .await;
}

#[tokio::test]
async fn memory_and_document_receipts_are_isolated_for_the_same_id_after_reopen() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let (path, body, status) = route(&Case::setup(&f, Kind::Document));
    let mut memory = super::super::business_rotation_tests::memory();
    memory.id = Some(body["id"].as_str().unwrap().to_owned());
    verify_receipt_isolation(
        f,
        Write {
            path: "/v1/memories",
            key: "memory-key",
            token: "memory-key",
            body: to_value(memory).unwrap(),
            status: StatusCode::CREATED,
        },
        Write {
            path,
            key: "document-key",
            token: "document-key",
            body,
            status,
        },
    )
    .await;
}

#[test]
fn paused_semantic_kms_keeps_one_http_worker_available() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    use std::sync::mpsc;
    use std::time::Duration;
    let f = fixture();
    let before = f.db.commit_seq().unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let app = encrypted_database_router(f.db.clone(), keys(), 65536);
    let writer = app.clone();
    f.provider.arm(Call::Generate, 1);
    let task = runtime.spawn(async move {
        post(
            &writer,
            "/v1/schema/contexts",
            "schema-key",
            &["paused"],
            to_value(context()).unwrap().to_string(),
        )
        .await
        .status()
    });
    let entered = f.provider.wait();
    let (tx, rx) = mpsc::channel();
    let live = runtime.spawn(async move {
        let response = app
            .oneshot(Request::get("/health/live").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let _ = tx.send(response.status());
    });
    let status = rx.recv_timeout(Duration::from_secs(1));
    f.provider.release();
    let write_status = runtime.block_on(task).unwrap();
    runtime.block_on(live).unwrap();
    assert!(entered);
    assert_eq!(write_status, StatusCode::CREATED);
    assert_head(&f.db, before + 1);
    assert_eq!(status.unwrap(), StatusCode::OK);
}

#[test]
fn semantic_queue_keeps_the_original_request_deadline() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    use std::sync::mpsc;
    use std::time::Duration;
    let f = fixture();
    let before = f.db.commit_seq().unwrap();
    let calls = || {
        (
            f.provider.generates.load(Ordering::SeqCst),
            f.provider.decrypts.load(Ordering::SeqCst),
        )
    };
    let original_calls = calls();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let app = encrypted_database_router(f.db.clone(), keys(), 65536);
    let (entered, held) = mpsc::channel();
    let (release, resumed) = mpsc::channel();
    let blocker = runtime.spawn_blocking(move || {
        entered.send(()).unwrap();
        resumed.recv().unwrap();
    });
    held.recv_timeout(Duration::from_secs(5)).unwrap();
    let (observed, status) = mpsc::channel();
    let mut request = context();
    request.deadline_ms = 100;
    let task = runtime.spawn(async move {
        let result = post(
            &app,
            "/v1/schema/contexts",
            "schema-key",
            &["queued"],
            to_value(request).unwrap().to_string(),
        )
        .await
        .status();
        let _ = observed.send(result);
    });
    let while_queued = status.recv_timeout(Duration::from_secs(2));
    release.send(()).unwrap();
    runtime.block_on(blocker).unwrap();
    runtime.block_on(task).unwrap();
    assert_eq!(while_queued.unwrap(), StatusCode::REQUEST_TIMEOUT);
    assert_head(&f.db, before);
    assert_eq!(calls(), original_calls);
}

#[tokio::test]
async fn encrypted_semantic_input_pressure_refunds_and_preserves_retry() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let app = encrypted_database_router(f.db.clone(), keys(), 65536);
    let before = f.db.commit_seq().unwrap();
    let budget = f.db.resources.resource_governor.retained_memory();
    let initial = budget.usage();
    let ctx = to_value(context()).unwrap().to_string();
    // Enough for the extractor, insufficient for the actual JSON frame.
    let held = budget.reserve(initial.limit - initial.used - 8192).unwrap();
    let pressure = budget.usage().used;
    let denied = post(
        &app,
        "/v1/schema/contexts",
        "schema-key",
        &["limited"],
        ctx.clone(),
    )
    .await;
    assert_eq!(denied.status(), StatusCode::SERVICE_UNAVAILABLE);
    let bytes = to_bytes(denied.into_body(), 65536).await.unwrap();
    let error: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(error["code"], "SEMANTIC_HTTP_MEMORY");
    assert_eq!(budget.usage().used, pressure);
    drop(held);
    assert_eq!(budget.usage().used, initial.used);
    assert_head(&f.db, before);
    let ok = post(&app, "/v1/schema/contexts", "schema-key", &["limited"], ctx).await;
    assert_eq!(ok.status(), StatusCode::CREATED);
    drop(ok);
    assert_head(&f.db, before + 1);
}

#[test]
fn semantic_kms_observes_time_already_spent_in_the_http_queue() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    use std::{
        future::{Future, poll_fn},
        sync::mpsc,
        task::Poll,
        time::{Duration, Instant},
    };
    let f = fixture();
    let before = f.db.commit_seq().unwrap();
    let app = encrypted_database_router(f.db.clone(), keys(), 65536);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (occupied, entered) = mpsc::channel();
    let (resume, held) = mpsc::channel();
    let blocker = runtime.spawn_blocking(move || {
        occupied.send(()).unwrap();
        let _ = held.recv();
    });
    entered.recv_timeout(Duration::from_secs(5)).unwrap();
    let mut request = context();
    request.deadline_ms = 3000;
    let budget = Duration::from_millis(request.deadline_ms);
    let ctx = to_value(request).unwrap().to_string();
    let send = || {
        post(
            &app,
            "/v1/schema/contexts",
            "schema-key",
            &["split"],
            ctx.clone(),
        )
    };
    let mut write = Box::pin(send());
    let started = Instant::now();
    assert!(runtime.block_on(poll_fn(|cx| Poll::Ready(
        write.as_mut().poll(cx).is_pending()
    ))));
    f.provider.arm(Call::Generate, 1);
    let (response, entered_kms, dispatched, released) = std::thread::scope(|scope| {
        let gate = scope.spawn(|| {
            std::thread::sleep(Duration::from_millis(1700));
            let dispatched = Instant::now();
            resume.send(()).unwrap();
            let entered_kms = f.provider.wait();
            let release_at = started + budget + Duration::from_millis(200);
            std::thread::sleep(release_at.saturating_duration_since(Instant::now()));
            let released = Instant::now();
            f.provider.release();
            (entered_kms, dispatched, released)
        });
        let response = runtime.block_on(write);
        let (entered_kms, dispatched, released) = gate.join().unwrap();
        (response, entered_kms, dispatched, released)
    });
    runtime.block_on(async {
        blocker.await.unwrap();
        assert!(entered_kms);
        assert!(released - started > budget && released - dispatched < budget);
        assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
        let bytes = to_bytes(response.into_body(), 65536).await.unwrap();
        let error: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(error["code"], "DEADLINE_EXCEEDED");
        assert_head(&f.db, before);
        let row = receipt(&f.db, send().await, StatusCode::CREATED).await;
        assert_eq!(row["idempotent_replay"], false);
        assert_head(&f.db, before + 1);
    });
}

#[test]
fn cancelling_a_queued_semantic_write_releases_its_input_and_keeps_key_retryable() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    use std::{
        future::{Future, poll_fn},
        sync::mpsc,
        task::Poll,
        time::Duration,
    };
    let f = fixture();
    let app = encrypted_database_router(f.db.clone(), keys(), 65536);
    let before = f.db.commit_seq().unwrap();
    let budget = f.db.resources.resource_governor.retained_memory();
    let original = budget.usage().used;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (occupied, entered) = mpsc::channel();
    let (resume, held) = mpsc::channel();
    let blocker = runtime.spawn_blocking(move || {
        occupied.send(()).unwrap();
        let _ = held.recv();
    });
    entered.recv_timeout(Duration::from_secs(5)).unwrap();
    runtime.block_on(async {
        let ctx = to_value(context()).unwrap().to_string();
        let mut write = Box::pin(post(
            &app,
            "/v1/schema/contexts",
            "schema-key",
            &["cancel"],
            ctx.clone(),
        ));
        let pending = poll_fn(|cx| Poll::Ready(write.as_mut().poll(cx).is_pending())).await;
        let queued = budget.usage().used;
        drop(write);
        let cancelled = budget.usage().used;
        resume.send(()).unwrap();
        blocker.await.unwrap();
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        assert!(pending && queued > original && cancelled < queued);
        assert_eq!(budget.usage().used, original);
        assert_head(&f.db, before);
        let result = post(&app, "/v1/schema/contexts", "schema-key", &["cancel"], ctx).await;
        assert_eq!(result.status(), StatusCode::CREATED);
        drop(result);
        assert_head(&f.db, before + 1);
    });
}

#[test]
fn cancelling_an_executing_semantic_write_preserves_commit_and_replay() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let app = encrypted_database_router(f.db.clone(), keys(), 65536);
    let before = f.db.commit_seq().unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let ctx = to_value(context()).unwrap().to_string();
    let writer = app.clone();
    let body = ctx.clone();
    f.provider.arm(Call::Generate, 1);
    let caller = runtime.spawn(async move {
        post(
            &writer,
            "/v1/schema/contexts",
            "schema-key",
            &["running"],
            body,
        )
        .await
    });
    let entered = f.provider.wait();
    caller.abort();
    let (send, result) = std::sync::mpsc::channel();
    let observer = runtime.spawn(async move {
        let _ = send.send(caller.await.is_err_and(|error| error.is_cancelled()));
    });
    let cancelled = result.recv_timeout(std::time::Duration::from_secs(2));
    f.provider.release();
    runtime.block_on(observer).unwrap();
    runtime.block_on(runtime.spawn_blocking(|| ())).unwrap();
    assert!(entered && cancelled == Ok(true));
    assert_head(&f.db, before + 1);
    f.provider.forbidden.store(true, Ordering::SeqCst);
    runtime.block_on(async {
        let replay = post(&app, "/v1/schema/contexts", "schema-key", &["running"], ctx).await;
        let row = receipt(&f.db, replay, StatusCode::CREATED).await;
        assert_eq!(row["idempotent_replay"], true);
        assert_eq!(row["commit_seq"], before + 1);
    });
    assert_head(&f.db, before + 1);
}

#[tokio::test]
async fn chunked_semantic_input_consumes_its_original_deadline_and_refunds_memory() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    use axum::body::Bytes;
    use std::{
        pin::Pin,
        task::{Context, Poll},
        time::Duration,
    };
    struct Chunks(tokio::sync::mpsc::Receiver<Bytes>);
    impl futures_core::Stream for Chunks {
        type Item = Result<Bytes, std::io::Error>;
        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.0.poll_recv(cx).map(|item| item.map(Ok))
        }
    }
    let f = fixture();
    let before = f.db.commit_seq().unwrap();
    let budget = f.db.resources.resource_governor.retained_memory();
    let initial = budget.usage().used;
    let app = encrypted_database_router(f.db.clone(), keys(), 65536);
    let mut ctx = context();
    ctx.deadline_ms = 30;
    let json = to_value(ctx).unwrap().to_string();
    let (send, chunks) = tokio::sync::mpsc::channel(1);
    let request = Request::post("/v1/schema/contexts")
        .header("authorization", "Bearer schema-key")
        .header("content-type", "application/ld+json")
        .header("idempotency-key", "slow")
        .body(Body::from_stream(Chunks(chunks)))
        .unwrap();
    let reader = tokio::spawn(app.oneshot(request));
    send.send(Bytes::from_static(b"{")).await.unwrap();
    // Wait until the server has polled the first frame before delaying the tail.
    tokio::time::timeout(Duration::from_secs(2), async {
        while send.capacity() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    send.send(Bytes::copy_from_slice(&json.as_bytes()[1..]))
        .await
        .unwrap();
    drop(send);
    let response = reader.await.unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
    assert_eq!(budget.usage().used, initial);
    assert_head(&f.db, before);
}
