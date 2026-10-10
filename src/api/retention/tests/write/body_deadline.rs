use super::*;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

// The async block creates its timer on first poll, not before the router starts.
// This proves receipt of the actual body consumes the caller's time envelope.
struct DelayedBody {
    next: Pin<Box<dyn Future<Output = bytes::Bytes> + Send>>,
    finished: bool,
}

impl futures_core::Stream for DelayedBody {
    type Item = std::result::Result<bytes::Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.finished {
            return Poll::Ready(None);
        }
        match self.next.as_mut().poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(bytes) => {
                self.finished = true;
                Poll::Ready(Some(Ok(bytes)))
            }
        }
    }
}

pub(in crate::api::retention::tests) fn delayed_json(bytes: &'static [u8]) -> Body {
    Body::from_stream(DelayedBody {
        next: Box::pin(async move {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            bytes::Bytes::from_static(bytes)
        }),
        finished: false,
    })
}

#[tokio::test]
async fn slow_body_consumes_original_deadline_and_leaves_key_available() {
    let (_root, db) = fixture(0);
    let app = app(db.clone());
    let body =
        delayed_json(br#"{"provider":"retention.paged","options":{"version":1},"deadline_ms":1}"#);
    let response = app
        .clone()
        .oneshot(post(
            "/v1/retention/generations",
            "owner-key",
            "slow-retry",
            body,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
    assert_eq!(db.metrics().unwrap().commit_seq, 1);
    assert_eq!(
        db.retention_health("system", Deadline::unbounded())
            .unwrap()
            .total_generations,
        0
    );
    assert_eq!(memory(&db).usage().used, 0);
    assert_eq!(
        json(
            app.oneshot(post(
                "/v1/retention/generations",
                "owner-key",
                "slow-retry",
                REGISTER
            ))
            .await
            .unwrap()
        )
        .await["generation"],
        1
    );
}
