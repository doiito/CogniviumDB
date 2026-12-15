//! Owned, bounded encoding retains the original data result and query ledger.
use super::*;
use crate::engine::query::AuthorizedQueryPageResponse;
use bytes::Bytes;

pub(crate) trait AuthorizedPointWire: Send + Sync + 'static {
    fn verify(&self, db: &Database) -> Result<()>;
    fn encoded(&self) -> &[u8];
}

pub(crate) struct AuthorizedObservationWire {
    bytes: Bytes,
    result: AuthorizedObservation,
}
impl AuthorizedPointWire for AuthorizedObservationWire {
    fn verify(&self, db: &Database) -> Result<()> {
        self.result.value(db).map(|_| ())
    }
    fn encoded(&self) -> &[u8] {
        &self.bytes
    }
}

pub(crate) struct AuthorizedQueryWire {
    bytes: Bytes,
    result: AuthorizedQueryResponse,
}
pub(crate) struct AuthorizedQueryPageWire {
    bytes: Bytes,
    result: AuthorizedQueryPageResponse,
}
impl AuthorizedQueryPageWire {
    pub(crate) fn verify(&self, db: &Database) -> Result<()> {
        self.result.value(db).map(|_| ())
    }
    pub(crate) fn encoded(&self) -> &[u8] {
        &self.bytes
    }
    pub(crate) fn rollback(&self, db: &Database) {
        self.result.rollback(db);
    }
    pub(crate) fn continuation(&self) -> Option<&str> {
        self.result.response.continuation.as_deref()
    }
}
impl AuthorizedQueryWire {
    pub(crate) fn verify(&self, db: &Database) -> Result<()> {
        self.result.value(db).map(|_| ())
    }
    pub(crate) fn encoded(&self) -> &[u8] {
        &self.bytes
    }
}

pub(crate) struct AuthorizedResourceWire {
    bytes: Bytes,
    result: AuthorizedResource,
}
impl AuthorizedResourceWire {
    pub(crate) fn verify(&self, db: &Database) -> Result<()> {
        self.result.value(db).map(|_| ())
    }
    // This internal borrow is used only by the checked body publisher's owner.
    pub(crate) fn encoded(&self) -> &[u8] {
        &self.bytes
    }
}
impl AuthorizedPointWire for AuthorizedResourceWire {
    fn verify(&self, db: &Database) -> Result<()> {
        AuthorizedResourceWire::verify(self, db)
    }
    fn encoded(&self) -> &[u8] {
        AuthorizedResourceWire::encoded(self)
    }
}
impl Database {
    pub(crate) fn encode_authorized_observation(
        &self,
        result: AuthorizedObservation,
    ) -> Result<AuthorizedObservationWire> {
        let witness = result.witness.clone();
        let bytes = scoped(&witness.io, || {
            witness.verify(self)?;
            let maximum = witness
                .maximum_payload_bytes
                .checked_mul(6)
                .and_then(|n| n.checked_add(4096))
                .ok_or_else(|| Error::InvalidInput("Observation wire bound overflow".into()))?;
            let bytes = crate::wire_json::encode_governed(
                &result.object,
                &witness.memory,
                maximum,
                witness.deadline,
            )?;
            #[cfg(test)]
            if let Some(hook) = OBSERVATION_ENCODE_HOOK.with(|slot| slot.borrow_mut().take()) {
                hook(self);
            }
            witness.verify(self)?;
            Ok(bytes)
        })?;
        Ok(AuthorizedObservationWire { bytes, result })
    }

    #[cfg(test)]
    pub(crate) fn set_observation_encode_hook(hook: Box<dyn FnOnce(&Database)>) {
        OBSERVATION_ENCODE_HOOK.with(|slot| *slot.borrow_mut() = Some(hook));
    }

    pub(crate) fn reserve_query_grpc_frame(
        &self,
        bytes: usize,
    ) -> Result<cognivium_common::MemoryReservation> {
        self.query_wire_memory.reserve_frame(bytes)
    }

    pub(crate) fn encode_authorized_query_page(
        &self,
        result: AuthorizedQueryPageResponse,
    ) -> Result<AuthorizedQueryPageWire> {
        let encoded = (|| {
            result.value(self)?;
            let bytes = self.encode_query_page_response(&result.response)?;
            result.value(self)?;
            Ok(bytes)
        })();
        match encoded {
            Ok(bytes) => Ok(AuthorizedQueryPageWire { bytes, result }),
            Err(error) => {
                result.rollback(self);
                Err(error)
            }
        }
    }

    pub(crate) fn encode_authorized_query(
        &self,
        result: AuthorizedQueryResponse,
    ) -> Result<AuthorizedQueryWire> {
        let witness = result.witness.clone();
        let bytes = scoped(&witness.io, || {
            witness.verify(self)?;
            let bytes = self.query_wire_memory.encode(&result.response)?;
            #[cfg(test)]
            run_query_encode_hook(self);
            witness.verify(self)?;
            Ok(bytes)
        })?;
        Ok(AuthorizedQueryWire { bytes, result })
    }

    pub(crate) fn encode_authorized_resource(
        &self,
        result: AuthorizedResource,
    ) -> Result<AuthorizedResourceWire> {
        let witness = result.witness.clone();
        let bytes = scoped(&witness.io, || {
            witness.verify(self)?;
            #[cfg(test)]
            run_before_encode_hook(self);
            let maximum = witness
                .maximum_payload_bytes
                .checked_mul(6)
                .and_then(|n| n.checked_add(4096))
                .ok_or_else(|| Error::InvalidInput("resource wire bound overflow".into()))?;
            let bytes = crate::wire_json::encode_governed(
                &result.object,
                &witness.memory,
                maximum,
                witness.deadline,
            )?;
            #[cfg(test)]
            run_encode_hook(self);
            witness.verify(self)?;
            Ok(bytes)
        })?;
        Ok(AuthorizedResourceWire { bytes, result })
    }

    #[cfg(test)]
    pub(crate) fn set_resource_encode_hook(hook: Box<dyn FnOnce(&Database)>) {
        ENCODE_HOOK.with(|slot| *slot.borrow_mut() = Some(hook));
    }
    #[cfg(test)]
    pub(crate) fn set_resource_before_encode_hook(hook: Box<dyn FnOnce(&Database)>) {
        BEFORE_ENCODE_HOOK.with(|slot| *slot.borrow_mut() = Some(hook));
    }
    #[cfg(test)]
    pub(crate) fn set_governed_query_encode_hook(hook: Box<dyn FnOnce(&Database)>) {
        QUERY_ENCODE_HOOK.with(|slot| *slot.borrow_mut() = Some(hook));
    }
}
#[cfg(test)]
type EncodeHook = Box<dyn FnOnce(&Database)>;
#[cfg(test)]
thread_local! {static OBSERVATION_ENCODE_HOOK:std::cell::RefCell<Option<EncodeHook>>=std::cell::RefCell::new(None);}
#[cfg(test)]
thread_local! {static ENCODE_HOOK:std::cell::RefCell<Option<EncodeHook>>=std::cell::RefCell::new(None);}
#[cfg(test)]
thread_local! {static BEFORE_ENCODE_HOOK:std::cell::RefCell<Option<EncodeHook>>=std::cell::RefCell::new(None);}
#[cfg(test)]
thread_local! {static QUERY_ENCODE_HOOK:std::cell::RefCell<Option<EncodeHook>>=std::cell::RefCell::new(None);}
#[cfg(test)]
fn run_before_encode_hook(db: &Database) {
    let hook = BEFORE_ENCODE_HOOK.with(|slot| slot.borrow_mut().take());
    if let Some(hook) = hook {
        hook(db);
    }
}
#[cfg(test)]
fn run_encode_hook(db: &Database) {
    let hook = ENCODE_HOOK.with(|slot| slot.borrow_mut().take());
    if let Some(hook) = hook {
        hook(db);
    }
}
#[cfg(test)]
fn run_query_encode_hook(db: &Database) {
    let hook = QUERY_ENCODE_HOOK.with(|slot| slot.borrow_mut().take());
    if let Some(hook) = hook {
        hook(db);
    }
}
