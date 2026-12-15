//! Bounded version preflight without constructing a Value tree. Serde may
//! use scratch for escaped member names; the caller's transient reservation
//! covers it. Every version subsequently receives its own strict JSON cap.
use super::Entry;
use crate::{
    FloorError, MAXIMUM_SOURCE_BYTES, MAXIMUM_TENANTS, SecurityStateFloor, valid_identity,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

#[derive(Deserialize)]
struct Header {
    schema_version: u32,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Manifest<E> {
    schema_version: u32,
    authority: String,
    catalog_generation: u64,
    floors: Vec<E>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct V1 {
    tenant: String,
    policy_generation: u64,
    #[serde(with = "digest_hex")]
    policy_digest: [u8; 32],
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct V2 {
    tenant: String,
    policy_generation: u64,
    #[serde(with = "digest_hex")]
    policy_digest: [u8; 32],
    security_generation: u64,
    #[serde(with = "digest_hex")]
    security_digest: [u8; 32],
}

trait WireFloor {
    fn tenant(&self) -> &str;
    fn valid(&self) -> bool;
    fn into_entry(self) -> Entry;
}

fn common(tenant: &str, generation: u64, digest: &[u8; 32]) -> bool {
    valid_identity(tenant) && generation != 0 && *digest != [0; 32]
}

impl WireFloor for V1 {
    fn tenant(&self) -> &str {
        &self.tenant
    }
    fn valid(&self) -> bool {
        common(&self.tenant, self.policy_generation, &self.policy_digest)
    }
    fn into_entry(self) -> Entry {
        Entry {
            tenant: self.tenant,
            policy_generation: self.policy_generation,
            policy_digest: self.policy_digest,
            security: None,
        }
    }
}
impl WireFloor for V2 {
    fn tenant(&self) -> &str {
        &self.tenant
    }
    fn valid(&self) -> bool {
        common(&self.tenant, self.policy_generation, &self.policy_digest)
            && self.security_generation != 0
            && self.security_digest != [0; 32]
    }
    fn into_entry(self) -> Entry {
        Entry {
            tenant: self.tenant,
            policy_generation: self.policy_generation,
            policy_digest: self.policy_digest,
            security: Some(SecurityStateFloor {
                generation: self.security_generation,
                digest: self.security_digest,
            }),
        }
    }
}

pub(super) struct Decoded {
    pub generation: u64,
    pub digest: [u8; 32],
    pub entries: Vec<Entry>,
}

pub(super) fn decode(bytes: &[u8], authority: &str) -> Result<Decoded, FloorError> {
    if bytes.is_empty() || bytes.len() > MAXIMUM_SOURCE_BYTES {
        return Err(FloorError::InvalidSource);
    }
    let header: Header = serde_json::from_slice(bytes).map_err(|_| FloorError::InvalidSource)?;
    let nodes = match header.schema_version {
        1 => 4 * MAXIMUM_TENANTS + 16,
        2 => 6 * MAXIMUM_TENANTS + 16,
        _ => return Err(FloorError::InvalidSource),
    };
    let value = cognivium_strict_json::parse_strict_json(bytes, MAXIMUM_SOURCE_BYTES, 4, nodes)
        .map_err(|_| FloorError::InvalidSource)?;
    match header.schema_version {
        1 => normalize::<V1>(value, 1, authority),
        2 => normalize::<V2>(value, 2, authority),
        _ => unreachable!(),
    }
}

fn normalize<E: WireFloor + Serialize + DeserializeOwned>(
    value: serde_json::Value,
    version: u32,
    authority: &str,
) -> Result<Decoded, FloorError> {
    let mut manifest: Manifest<E> =
        serde_json::from_value(value).map_err(|_| FloorError::InvalidSource)?;
    if manifest.schema_version != version
        || manifest.authority != authority
        || manifest.catalog_generation == 0
        || manifest.floors.is_empty()
        || manifest.floors.len() > MAXIMUM_TENANTS
        || manifest.floors.iter().any(|floor| !floor.valid())
    {
        return Err(FloorError::InvalidSource);
    }
    manifest
        .floors
        .sort_unstable_by(|a, b| a.tenant().cmp(b.tenant()));
    if manifest
        .floors
        .windows(2)
        .any(|w| w[0].tenant() == w[1].tenant())
    {
        return Err(FloorError::InvalidSource);
    }
    let canonical = serde_json::to_vec(&manifest).map_err(|_| FloorError::InvalidSource)?;
    Ok(Decoded {
        generation: manifest.catalog_generation,
        digest: *blake3::hash(&canonical).as_bytes(),
        entries: manifest
            .floors
            .into_iter()
            .map(WireFloor::into_entry)
            .collect(),
    })
}

mod digest_hex {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};
    pub fn serialize<S: Serializer>(digest: &[u8; 32], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(blake3::Hash::from_bytes(*digest).to_hex().as_str())
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<[u8; 32], D::Error> {
        let text = String::deserialize(deserializer)?;
        if text.len() != 64
            || !text
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(D::Error::custom("invalid policy digest"));
        }
        let hash =
            blake3::Hash::from_hex(&text).map_err(|_| D::Error::custom("invalid policy digest"))?;
        Ok(*hash.as_bytes())
    }
}
