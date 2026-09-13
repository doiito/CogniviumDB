//! WAL-derived logical objects. Storage owns MVCC; this module owns domain
//! identity, normalized payloads and the API's observed history boundaries.
use super::*;
use cognivium_storage_api::{HistoryMutation, PreparedWrite, SnapshotReader};
use serde::{Deserialize, de::DeserializeOwned};

#[cfg(test)]
mod admission_tests;
#[cfg(test)]
mod bench;
mod migration;
mod read;
mod repository;
#[cfg(test)]
mod tests;
mod write;

pub(super) use migration::{migrate, needs_migration};
use read::LocalAuthoritySnapshot;
pub(super) use repository::{AuthorityReadSnapshot, AuthorityRepository};
pub(super) use write::append_projection;

fn coverage_key(head: u64) -> ResourceId {
    ResourceId::parse(format!("system:object-projection:1:coverage:{head:020}"))
        .expect("fixed-size internal coverage key")
}

fn json_corruption(error: serde_json::Error) -> Error {
    corrupt_message(format!("invalid authority JSON: {error}"))
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Coverage {
    version: u32,
    head: u64,
}

trait AuthorityObject: Serialize + DeserializeOwned + Clone {
    const DOMAIN: &'static str;
    const TYPE_URL: &'static str;
    fn id(&self) -> &str;
    fn tenant(&self) -> &str;
    fn system_from(&self) -> u64;
    fn system_to(&self) -> Option<u64>;
    fn set_system_to(&mut self, end: Option<u64>);
}

macro_rules! authority_object {
    ($object:ty, $domain:literal, $type_url:literal) => {
        impl AuthorityObject for $object {
            const DOMAIN: &'static str = $domain;
            const TYPE_URL: &'static str = $type_url;
            fn id(&self) -> &str {
                &self.id
            }
            fn tenant(&self) -> &str {
                &self.tenant_id
            }
            fn system_from(&self) -> u64 {
                self.system_from
            }
            fn system_to(&self) -> Option<u64> {
                self.system_to
            }
            fn set_system_to(&mut self, end: Option<u64>) {
                self.system_to = end;
            }
        }
    };
}
authority_object!(ResourceObject, "resource", "cognivium.object.resource.v1");
authority_object!(Claim, "claim", "cognivium.object.claim.v1");

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredObject<T> {
    version: u32,
    object: T,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Closure {
    version: u32,
    domain: String,
    tenant: String,
    id: String,
    system_from: u64,
    system_to: u64,
}

fn identity_digest(tenant: &str, id: &str) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.object.identity.v1\0");
    for field in [tenant, id] {
        hasher.update(&(field.len() as u64).to_le_bytes());
        hasher.update(field.as_bytes());
    }
    hasher.finalize().to_hex().to_string()
}

fn object_key<T: AuthorityObject>(tenant: &str, id: &str) -> ResourceId {
    ResourceId::parse(format!(
        "system:object:1:{}:{}",
        T::DOMAIN,
        identity_digest(tenant, id)
    ))
    .expect("fixed-size internal object key")
}

fn closure_key<T: AuthorityObject>(object: &T) -> ResourceId {
    ResourceId::parse(format!(
        "system:closed:1:{}:{}:{:020}",
        T::DOMAIN,
        identity_digest(object.tenant(), object.id()),
        object.system_from()
    ))
    .expect("fixed-size internal closure key")
}

fn put(key: ResourceId, type_url: &str, payload: Vec<u8>) -> Mutation {
    Mutation {
        resource_id: key,
        type_url: type_url.into(),
        schema_version: 1,
        operation: MutationOperation::Put,
        payload,
    }
}

fn object_mutation<T: AuthorityObject>(object: &T) -> Result<Mutation> {
    let mut normalized = object.clone();
    normalized.set_system_to(None);
    Ok(put(
        object_key::<T>(object.tenant(), object.id()),
        T::TYPE_URL,
        serde_json::to_vec(&StoredObject {
            version: 1,
            object: normalized,
        })?,
    ))
}

fn closure_mutation<T: AuthorityObject>(object: &T, end: u64) -> Result<Mutation> {
    if object.system_from() == 0 || end <= object.system_from() {
        return Err(corrupt_message("object closure has an invalid interval"));
    }
    Ok(put(
        closure_key(object),
        "cognivium.object.closure.v1",
        serde_json::to_vec(&Closure {
            version: 1,
            domain: T::DOMAIN.into(),
            tenant: object.tenant().into(),
            id: object.id().into(),
            system_from: object.system_from(),
            system_to: end,
        })?,
    ))
}

fn coverage_mutation(head: u64) -> Result<Mutation> {
    Ok(put(
        coverage_key(head),
        "cognivium.object.coverage.v1",
        serde_json::to_vec(&Coverage { version: 1, head })?,
    ))
}

impl Database {
    pub(super) fn prepare_storage_record(
        &self,
        record: &DurableRecord,
    ) -> Result<Box<dyn PreparedWrite>> {
        let state = self.state.read().map_err(lock_error)?;
        if self.storage.head().map_err(storage_error)?.0 != state.commit_seq {
            return Err(Error::Conflict(
                "authority storage requires recovery before another commit".into(),
            ));
        }
        let prepared = self
            .storage
            .prepare(&storage_record_batch(&state, record, true)?)
            .map_err(storage_error)?;
        if prepared.commit_seq().0 != record.commit_seq() {
            return Err(Error::Conflict(
                "prepared storage sequence does not match the durable record".into(),
            ));
        }
        Ok(prepared)
    }

    pub(super) fn publish_prepared_record(&self, prepared: Box<dyn PreparedWrite>, seq: u64) {
        if self
            .storage
            .publish(
                prepared,
                CommitReceipt {
                    commit_seq: CommitSeq(seq),
                    durable_lsn: seq,
                },
            )
            .is_err()
        {
            // The WAL is already durable. Recovery must replay this committed
            // transaction; strict authority reads reject the lagging storage.
            self.metrics.ready.store(false, Ordering::Release);
        }
    }
}
