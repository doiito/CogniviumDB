//! Bounded, model-independent preparation for atomic observation ingestion.
//!
//! These functions prepare identities only. They do not write a database or
//! commit data. Use Database::ingest_observations_batch for publication.
use std::collections::BTreeSet;
use std::io::Write;

use serde::{
    Serialize, Serializer,
    ser::{SerializeMap, SerializeSeq},
};
use serde_json::Value;

use crate::model::*;
use crate::{Deadline, Error, Result};

pub(crate) mod durable;
mod receipt;
#[cfg(test)]
mod tests;
pub(crate) use receipt::context_digest;
pub use receipt::{original_preview, validate_original_receipt};

const REQUEST_DOMAIN: &[u8] = b"cognivium.knowledge-batch.request.v1\0";
const PROJECTION_DOMAIN: &[u8] = b"cognivium.knowledge-batch.projections.v1\0";
const TRANSACTION_DOMAIN: &[u8] = b"cognivium.knowledge-batch.transaction.v1\0";
const MAX_JSON_DEPTH: usize = 64;
/// Independent limits. The original WAL and memory ceilings still apply.
pub const MAX_BATCH_ITEMS: usize = 1024;
pub const MAX_BATCH_RESOURCES: usize = 1024;

struct CanonicalValue<'a>(&'a Value);
impl Serialize for CanonicalValue<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self.0 {
            Value::Array(values) => {
                let mut output = serializer.serialize_seq(Some(values.len()))?;
                for value in values {
                    output.serialize_element(&CanonicalValue(value))?;
                }
                output.end()
            }
            Value::Object(values) => {
                let mut output = serializer.serialize_map(Some(values.len()))?;
                let mut keys = values.keys().collect::<Vec<_>>();
                keys.sort_unstable();
                for key in keys {
                    output.serialize_entry(key, &CanonicalValue(&values[key]))?;
                }
                output.end()
            }
            value => value.serialize(serializer),
        }
    }
}

struct CanonicalAttributes<'a>(&'a std::collections::BTreeMap<String, Value>);
impl Serialize for CanonicalAttributes<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut output = serializer.serialize_map(Some(self.0.len()))?;
        for (key, value) in self.0 {
            output.serialize_entry(key, &CanonicalValue(value))?;
        }
        output.end()
    }
}

struct CanonicalObject<'a>(&'a TypedValue);
impl Serialize for CanonicalObject<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        if let TypedValue::Json(value) = self.0 {
            let mut output = serializer.serialize_map(Some(2))?;
            output.serialize_entry("type", "json")?;
            output.serialize_entry("value", &CanonicalValue(value))?;
            output.end()
        } else {
            self.0.serialize(serializer)
        }
    }
}

#[derive(Serialize)]
struct CanonicalInput<'a> {
    subject: &'a str,
    predicate: &'a str,
    object: CanonicalObject<'a>,
    valid_from: i64,
    valid_to: Option<i64>,
    confidence: f32,
    evidence: &'a EvidenceInput,
    text: &'a str,
    embedding: &'a [f32],
    context_hash: &'a Option<String>,
    attributes: CanonicalAttributes<'a>,
}

impl<'a> From<&'a ObservationInput> for CanonicalInput<'a> {
    fn from(input: &'a ObservationInput) -> Self {
        Self {
            subject: &input.subject,
            predicate: &input.predicate,
            object: CanonicalObject(&input.object),
            valid_from: input.valid_from,
            valid_to: input.valid_to,
            confidence: input.confidence,
            evidence: &input.evidence,
            text: &input.text,
            embedding: &input.embedding,
            context_hash: &input.context_hash,
            attributes: CanonicalAttributes(&input.attributes),
        }
    }
}

#[derive(Serialize)]
struct CanonicalItem<'a> {
    idempotency_key: &'a str,
    input: CanonicalInput<'a>,
}

struct CanonicalItems<'a>(&'a [ObservationBatchItem]);
impl Serialize for CanonicalItems<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut output = serializer.serialize_seq(Some(self.0.len()))?;
        for item in self.0 {
            output.serialize_element(&CanonicalItem {
                idempotency_key: &item.idempotency_key,
                input: (&item.input).into(),
            })?;
        }
        output.end()
    }
}

#[derive(Serialize)]
struct CanonicalRequest<'a> {
    binding: CanonicalAttributes<'a>,
    disposition: ObservationBatchDisposition,
    actor: &'a str,
    reason: &'a str,
    items: CanonicalItems<'a>,
}

impl<'a> From<&'a ObservationBatchRequest> for CanonicalRequest<'a> {
    fn from(request: &'a ObservationBatchRequest) -> Self {
        Self {
            binding: CanonicalAttributes(&request.binding),
            disposition: request.disposition,
            actor: &request.actor,
            reason: &request.reason,
            items: CanonicalItems(&request.items),
        }
    }
}

#[derive(Serialize)]
struct CanonicalResource<'a> {
    idempotency_key: &'a str,
    id: &'a Option<String>,
    payload: &'a ResourcePayload,
    attributes: CanonicalAttributes<'a>,
    expected_version: Option<u64>,
}

struct CanonicalResources<'a>(&'a [ObservationBatchResource]);
impl Serialize for CanonicalResources<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut output = serializer.serialize_seq(Some(self.0.len()))?;
        for resource in self.0 {
            output.serialize_element(&CanonicalResource {
                idempotency_key: &resource.idempotency_key,
                id: &resource.request.id,
                payload: &resource.request.payload,
                attributes: CanonicalAttributes(&resource.request.attributes),
                expected_version: resource.request.expected_version,
            })?;
        }
        output.end()
    }
}

#[derive(Clone, Copy)]
enum WriteFailure {
    Limit,
    Deadline,
}
struct HashWriter {
    hash: blake3::Hasher,
    bytes: usize,
    limit: usize,
    deadline: Deadline,
    failure: Option<WriteFailure>,
}
impl Write for HashWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.deadline.check().is_err() {
            self.failure = Some(WriteFailure::Deadline);
            return Err(std::io::ErrorKind::TimedOut.into());
        }
        if bytes.len() > self.limit.saturating_sub(self.bytes) {
            self.failure = Some(WriteFailure::Limit);
            return Err(std::io::Error::other(
                "observation batch encoded byte limit",
            ));
        }
        self.hash.update(bytes);
        self.bytes += bytes.len();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn digest(
    domain: &[u8],
    value: &impl Serialize,
    limit: usize,
    deadline: Deadline,
) -> Result<String> {
    let mut hash = blake3::Hasher::new();
    hash.update(domain);
    let mut writer = HashWriter {
        hash,
        bytes: 0,
        limit,
        deadline,
        failure: None,
    };
    match serde_json::to_writer(&mut writer, value) {
        Ok(()) => {
            deadline.check().map_err(|_| Error::DeadlineExceeded)?;
            Ok(writer.hash.finalize().to_hex().to_string())
        }
        Err(error) => Err(match writer.failure {
            Some(WriteFailure::Deadline) => Error::DeadlineExceeded,
            Some(WriteFailure::Limit) => Error::InvalidInput(format!(
                "observation batch encoded byte limit exceeded: {limit}"
            )),
            None => Error::Serialization(error),
        }),
    }
}

fn identity(tenant: &str, key: &str) -> Result<()> {
    if tenant.len() > MAX_IDENTIFIER_BYTES
        || tenant.trim().is_empty()
        || key.is_empty()
        || key.len() > 512
    {
        return Err(Error::InvalidInput(
            "batch tenant/key is absent or exceeds its byte limit".into(),
        ));
    }
    Ok(())
}

enum Children<'a> {
    Array(std::slice::Iter<'a, Value>),
    Object(serde_json::map::Values<'a>),
}
impl<'a> Iterator for Children<'a> {
    type Item = &'a Value;
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Array(values) => values.next(),
            Self::Object(values) => values.next(),
        }
    }
}

fn json_shape(value: &Value, nodes: &mut usize, deadline: Deadline) -> Result<()> {
    let mut stack = Vec::new();
    let mut next = Some(value);
    while let Some(value) = next.take() {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        *nodes = nodes
            .checked_add(1)
            .ok_or_else(|| Error::InvalidInput("batch JSON node count overflow".into()))?;
        if *nodes > cognivium_wal::MAX_FRAME_PAYLOAD_BYTES {
            return Err(Error::InvalidInput(
                "batch JSON node count exceeds its byte-bound floor".into(),
            ));
        }
        match value {
            Value::Array(values) => stack.push(Children::Array(values.iter())),
            Value::Object(values) => stack.push(Children::Object(values.values())),
            _ => {}
        }
        if stack.len() > MAX_JSON_DEPTH {
            return Err(Error::InvalidInput(
                "batch JSON exceeds 64 container levels".into(),
            ));
        }
        while let Some(children) = stack.last_mut() {
            if let Some(value) = children.next() {
                next = Some(value);
                break;
            }
            stack.pop();
        }
    }
    Ok(())
}

/// Domain-separated identity of typed input and frozen application binding.
/// The deadline is operational and is not part of the replay identity.
pub fn request_digest(
    tenant: &str,
    key: &str,
    request: &ObservationBatchRequest,
    deadline: Deadline,
) -> Result<String> {
    identity(tenant, key)?;
    if request.items.len() > MAX_BATCH_ITEMS
        || request.binding.is_empty()
        || request.actor.len() > 1024
        || request.actor.trim().is_empty()
        || request.reason.len() > 4096
        || request.reason.trim().is_empty()
    {
        return Err(Error::InvalidInput(
            "batch binding, actor and reason are required and bounded".into(),
        ));
    }
    let mut nodes = 0;
    for value in request.binding.values() {
        json_shape(value, &mut nodes, deadline)?;
    }
    for item in &request.items {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        identity(tenant, &item.idempotency_key)?;
        input_shape(&item.input, &mut nodes, deadline)?;
    }
    // Bound the encoded input before canonical object-key sorting allocates
    // scratch. Canonicalization changes order, not encoded byte count.
    digest(
        REQUEST_DOMAIN,
        &(tenant, key, request),
        cognivium_wal::MAX_FRAME_PAYLOAD_BYTES,
        deadline,
    )?;
    let hash = digest(
        REQUEST_DOMAIN,
        &(tenant, key, CanonicalRequest::from(request)),
        cognivium_wal::MAX_FRAME_PAYLOAD_BYTES,
        deadline,
    )?;
    let mut keys = BTreeSet::new();
    for item in &request.items {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if !keys.insert(&item.idempotency_key) {
            return Err(Error::InvalidInput(
                "batch item idempotency key is duplicated".into(),
            ));
        }
    }
    Ok(hash)
}

fn input_shape(input: &ObservationInput, nodes: &mut usize, deadline: Deadline) -> Result<()> {
    if !input.confidence.is_finite()
        || !input.evidence.trust.is_finite()
        || input.embedding.iter().any(|value| !value.is_finite())
        || matches!(input.object, TypedValue::Float(value) if !value.is_finite())
    {
        return Err(Error::InvalidInput(
            "non-finite input cannot have a stable batch identity".into(),
        ));
    }
    if let TypedValue::Json(value) = &input.object {
        json_shape(value, nodes, deadline)?;
    }
    for value in input.attributes.values() {
        json_shape(value, nodes, deadline)?;
    }
    Ok(())
}

/// Identity of the exact ordered projection requests, including reuse keys.
pub fn projection_digest(
    resources: &[ObservationBatchResource],
    deadline: Deadline,
) -> Result<String> {
    let mut nodes = 0;
    if resources.len() > MAX_BATCH_RESOURCES {
        return Err(Error::InvalidInput(
            "batch Resource count exceeds limit".into(),
        ));
    }
    for resource in resources {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        identity("projection", &resource.idempotency_key)?;
        if resource
            .request
            .id
            .as_deref()
            .is_none_or(|id| id.trim().is_empty() || id.len() > MAX_IDENTIFIER_BYTES)
            || matches!(resource.request.expected_version, Some(0 | u64::MAX))
            || !matches!(&resource.request.payload, ResourcePayload::Resource { .. })
        {
            return Err(Error::InvalidInput("batch projections require a fixed Resource id and a valid optional expected version".into()));
        }
        for value in resource.request.attributes.values() {
            json_shape(value, &mut nodes, deadline)?;
        }
    }
    digest(
        PROJECTION_DOMAIN,
        &resources,
        cognivium_wal::MAX_FRAME_PAYLOAD_BYTES,
        deadline,
    )?;
    digest(
        PROJECTION_DOMAIN,
        &CanonicalResources(resources),
        cognivium_wal::MAX_FRAME_PAYLOAD_BYTES,
        deadline,
    )
}

/// Transaction identity binds input and generated projections; neither can be
/// changed independently under an already used batch key.
pub fn transaction_digest(request: &str, projections: &str) -> Result<String> {
    for value in [request, projections] {
        if value.len() != 64
            || !value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(Error::InvalidInput(
                "batch component digest must be canonical lowercase hexadecimal".into(),
            ));
        }
    }
    let mut hash = blake3::Hasher::new();
    hash.update(TRANSACTION_DOMAIN);
    hash.update(request.as_bytes());
    hash.update(projections.as_bytes());
    Ok(hash.finalize().to_hex().to_string())
}
