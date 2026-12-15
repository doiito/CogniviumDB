//! The secured atomic query wire stays owned and witnessed through egress.
use super::*;
use bytes::Bytes;
use futures_core::Stream;
use std::{
    pin::Pin,
    task::{Context, Poll},
};

struct EgressOwner {
    db: Arc<Database>,
    readiness: Option<Arc<AtomicBool>>,
    wire: crate::engine::AuthorizedQueryWire,
}
impl EgressOwner {
    fn verify(&self) -> crate::Result<()> {
        check_readiness(self.readiness.as_ref())?;
        self.wire.verify(&self.db)?;
        check_readiness(self.readiness.as_ref())
    }
}

pub(super) fn check_readiness(gate: Option<&Arc<AtomicBool>>) -> crate::Result<()> {
    if gate.is_some_and(|gate| !gate.load(Ordering::Acquire)) {
        return Err(Error::Backpressure {
            code: "QUERY_READINESS_UNAVAILABLE".into(),
            message: "query source is unavailable".into(),
        });
    }
    Ok(())
}

struct FrameOwner(Arc<EgressOwner>);
impl AsRef<[u8]> for FrameOwner {
    fn as_ref(&self) -> &[u8] {
        self.0.wire.encoded()
    }
}

struct QueryBody {
    owner: Arc<EgressOwner>,
    pending: Option<Bytes>,
}
impl Stream for QueryBody {
    type Item = crate::Result<Bytes>;

    fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some(bytes) = this.pending.take() else {
            return Poll::Ready(None);
        };
        if let Err(error) = this.owner.verify() {
            drop(bytes);
            return Poll::Ready(Some(Err(error)));
        }
        this.owner
            .db
            .record_query_egress_handoff(bytes.len(), false);
        Poll::Ready(Some(Ok(bytes)))
    }
}

pub(super) fn response(
    db: Arc<Database>,
    wire: crate::engine::AuthorizedQueryWire,
    readiness: Option<Arc<AtomicBool>>,
) -> Result<Response, ApiError> {
    wire.verify(&db)?;
    let owner = Arc::new(EgressOwner {
        db,
        readiness,
        wire,
    });
    owner.verify()?;
    let bytes = Bytes::from_owner(FrameOwner(owner.clone()));
    let length = bytes.len();
    let mut response = Response::new(Body::from_stream(QueryBody {
        owner,
        pending: Some(bytes),
    }));
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response.headers_mut().insert(
        CONTENT_LENGTH,
        HeaderValue::from_str(&length.to_string()).map_err(|_| ApiError::new(Error::Forbidden))?,
    );
    Ok(response)
}
