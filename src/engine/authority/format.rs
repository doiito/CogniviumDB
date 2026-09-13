use super::*;
use serde::{Deserialize, de::DeserializeOwned};

pub(super) fn coverage_key(head: u64) -> ResourceId {
    ResourceId::parse(format!("system:object-projection:1:coverage:{head:020}"))
        .expect("fixed-size internal coverage key")
}

pub(super) fn json_corruption(error: serde_json::Error) -> Error {
    corrupt_message(format!("invalid authority JSON: {error}"))
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Coverage {
    pub(super) version: u32,
    pub(super) head: u64,
}

pub(super) trait AuthorityObject: Serialize + DeserializeOwned + Clone {
    const DOMAIN: &'static str;
    const TYPE_URL: &'static str;
    fn id(&self) -> &str;
    fn tenant(&self) -> &str;
    fn system_from(&self) -> u64;
    fn system_to(&self) -> Option<u64>;
    fn set_system_to(&mut self, end: Option<u64>);
}

macro_rules! interval_authority_object {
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
interval_authority_object!(ResourceObject, "resource", "cognivium.object.resource.v1");
interval_authority_object!(Claim, "claim", "cognivium.object.claim.v1");

macro_rules! commit_authority_object {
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
                self.commit_seq
            }
            fn system_to(&self) -> Option<u64> {
                None
            }
            fn set_system_to(&mut self, _end: Option<u64>) {}
        }
    };
}
commit_authority_object!(
    Observation,
    "observation",
    "cognivium.object.observation.v1"
);
commit_authority_object!(Evidence, "evidence", "cognivium.object.evidence.v1");

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredObject<T> {
    pub(super) version: u32,
    pub(super) object: T,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Closure {
    pub(super) version: u32,
    pub(super) domain: String,
    pub(super) tenant: String,
    pub(super) id: String,
    pub(super) system_from: u64,
    pub(super) system_to: u64,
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

pub(super) fn object_key<T: AuthorityObject>(tenant: &str, id: &str) -> ResourceId {
    ResourceId::parse(format!(
        "system:object:1:{}:{}",
        T::DOMAIN,
        identity_digest(tenant, id)
    ))
    .expect("fixed-size internal object key")
}

pub(super) fn closure_key<T: AuthorityObject>(object: &T) -> ResourceId {
    ResourceId::parse(format!(
        "system:closed:1:{}:{}:{:020}",
        T::DOMAIN,
        identity_digest(object.tenant(), object.id()),
        object.system_from()
    ))
    .expect("fixed-size internal closure key")
}

pub(super) fn put(key: ResourceId, type_url: &str, payload: Vec<u8>) -> Mutation {
    Mutation {
        resource_id: key,
        type_url: type_url.into(),
        schema_version: 1,
        operation: MutationOperation::Put,
        payload,
    }
}

pub(super) fn object_mutation<T: AuthorityObject>(object: &T) -> Result<Mutation> {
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

pub(super) fn closure_mutation<T: AuthorityObject>(object: &T, end: u64) -> Result<Mutation> {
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

pub(super) fn coverage_mutation(head: u64) -> Result<Mutation> {
    Ok(put(
        coverage_key(head),
        "cognivium.object.coverage.v1",
        serde_json::to_vec(&Coverage { version: 1, head })?,
    ))
}
