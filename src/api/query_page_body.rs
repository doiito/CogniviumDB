//! Governed page egress retains and rechecks the original query witness.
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
    wire: crate::engine::AuthorizedQueryPageWire,
}

impl EgressOwner {
    fn verify(&self) -> crate::Result<()> {
        query_body::check_readiness(self.readiness.as_ref())?;
        self.wire.verify(&self.db)?;
        query_body::check_readiness(self.readiness.as_ref())
    }
}

struct FrameOwner(Arc<EgressOwner>);
impl AsRef<[u8]> for FrameOwner {
    fn as_ref(&self) -> &[u8] {
        self.0.wire.encoded()
    }
}

struct PageBody {
    owner: Arc<EgressOwner>,
    pending: Option<Bytes>,
}

impl Drop for PageBody {
    fn drop(&mut self) {
        if self.pending.is_some() {
            self.owner.wire.rollback(&self.owner.db);
        }
    }
}

impl Stream for PageBody {
    type Item = crate::Result<Bytes>;

    fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some(bytes) = this.pending.take() else {
            return Poll::Ready(None);
        };
        if let Err(error) = this.owner.verify() {
            this.owner.wire.rollback(&this.owner.db);
            drop(bytes);
            return Poll::Ready(Some(Err(error)));
        }
        this.owner
            .db
            .record_query_egress_handoff(bytes.len(), this.owner.wire.continuation().is_some());
        Poll::Ready(Some(Ok(bytes)))
    }
}

pub(super) fn response(
    db: Arc<Database>,
    wire: crate::engine::AuthorizedQueryPageWire,
    readiness: Option<Arc<AtomicBool>>,
) -> Result<Response, ApiError> {
    if let Err(error) = wire.verify(&db) {
        wire.rollback(&db);
        return Err(error.into());
    }
    let owner = Arc::new(EgressOwner {
        db,
        readiness,
        wire,
    });
    if let Err(error) = owner.verify() {
        owner.wire.rollback(&owner.db);
        return Err(error.into());
    }
    let bytes = Bytes::from_owner(FrameOwner(owner.clone()));
    let length = bytes.len();
    let mut response = Response::new(Body::from_stream(PageBody {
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
