use std::{
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::{Arc, RwLock},
    task::{Context, Poll},
};

use axum::{
    Router,
    extract::Request,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use tower::Service;

type ResponseFuture = Pin<Box<dyn Future<Output = Result<Response, Infallible>> + Send>>;

/// A tiny critical-section router switch. Each call owns the cloned Router and
/// therefore its complete application state until the response future ends.
#[derive(Debug, Clone)]
pub struct HotRouter {
    active: Arc<RwLock<Router>>,
}

impl HotRouter {
    pub fn new(router: Router) -> Self {
        Self {
            active: Arc::new(RwLock::new(router)),
        }
    }

    pub fn swap(&self, router: Router) -> Result<(), &'static str> {
        let mut active = self
            .active
            .write()
            .map_err(|_| "hot router write lock is poisoned")?;
        *active = router;
        Ok(())
    }
}

impl Service<Request> for HotRouter {
    type Response = Response;
    type Error = Infallible;
    type Future = ResponseFuture;

    fn poll_ready(&mut self, _context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request) -> Self::Future {
        let router = match self.active.read() {
            Ok(active) => active.clone(),
            Err(_) => {
                return Box::pin(async {
                    Ok((
                        StatusCode::SERVICE_UNAVAILABLE,
                        "active route is unavailable",
                    )
                        .into_response())
                });
            }
        };
        Box::pin(async move { router.clone().call(request).await })
    }
}

#[cfg(test)]
mod tests {
    use axum::{Router, body::Body, http::Request, routing::get};
    use tower::ServiceExt;

    use super::*;

    #[tokio::test]
    async fn swaps_future_requests_without_mutating_existing_router_clones() {
        let old = Router::new().route("/", get(|| async { "old" }));
        let new = Router::new().route("/", get(|| async { "new" }));
        let hot = HotRouter::new(old);
        let old_lease = hot.active.read().unwrap().clone();
        hot.swap(new).unwrap();

        let old_response = old_lease
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let new_response = hot
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(
            axum::body::to_bytes(old_response.into_body(), 16)
                .await
                .unwrap(),
            "old"
        );
        assert_eq!(
            axum::body::to_bytes(new_response.into_body(), 16)
                .await
                .unwrap(),
            "new"
        );
    }
}
