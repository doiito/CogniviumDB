//! Borrowed digest views of WAL contents. No duplicate request body is retained.
use super::*;

struct Items<'a> {
    records: &'a [TransactionRecord],
    canonical: bool,
}
struct Item<'a> {
    observation: &'a Observation,
    canonical: bool,
}
impl Serialize for Item<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry("idempotency_key", &self.observation.idempotency_key)?;
        if self.canonical {
            map.serialize_entry("input", &CanonicalInput::from(&self.observation.input))?;
        } else {
            map.serialize_entry("input", &self.observation.input)?;
        }
        map.end()
    }
}
impl Serialize for Items<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut output = serializer.serialize_seq(Some(self.records.len()))?;
        for record in self.records {
            output.serialize_element(&Item {
                observation: &record.observation,
                canonical: self.canonical,
            })?;
        }
        output.end()
    }
}
struct Request<'a> {
    publication: &'a ObservationBatchPublication,
    canonical: bool,
}
impl Serialize for Request<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let p = self.publication;
        let mut map = serializer.serialize_map(Some(5))?;
        if self.canonical {
            map.serialize_entry("binding", &CanonicalAttributes(&p.binding))?;
        } else {
            map.serialize_entry("binding", &p.binding)?;
        }
        map.serialize_entry("disposition", &p.receipt.disposition)?;
        map.serialize_entry("actor", &p.actor)?;
        map.serialize_entry("reason", &p.reason)?;
        map.serialize_entry(
            "items",
            &Items {
                records: &p.observations,
                canonical: self.canonical,
            },
        )?;
        map.end()
    }
}

pub(crate) fn request_digest(
    publication: &ObservationBatchPublication,
    deadline: Deadline,
) -> Result<String> {
    let p = publication;
    identity(&p.receipt.tenant_id, &p.receipt.batch_key)?;
    if p.binding.is_empty()
        || p.actor.trim().is_empty()
        || p.actor.len() > 1024
        || p.reason.trim().is_empty()
        || p.reason.len() > 4096
    {
        return Err(Error::InvalidInput(
            "batch governance is absent or oversized".into(),
        ));
    }
    let mut nodes = 0;
    for value in p.binding.values() {
        json_shape(value, &mut nodes, deadline)?;
    }
    for record in &p.observations {
        identity(&p.receipt.tenant_id, &record.observation.idempotency_key)?;
        input_shape(&record.observation.input, &mut nodes, deadline)?;
    }
    let payload = |canonical| {
        (
            &p.receipt.tenant_id,
            &p.receipt.batch_key,
            Request {
                publication: p,
                canonical,
            },
        )
    };
    digest(
        REQUEST_DOMAIN,
        &payload(false),
        cognivium_wal::MAX_FRAME_PAYLOAD_BYTES,
        deadline,
    )?;
    digest(
        REQUEST_DOMAIN,
        &payload(true),
        cognivium_wal::MAX_FRAME_PAYLOAD_BYTES,
        deadline,
    )
}

struct Resource<'a> {
    resource: &'a ObservationBatchProjection,
    canonical: bool,
}
impl Serialize for Resource<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let r = self.resource;
        let mut map = serializer.serialize_map(Some(5))?;
        map.serialize_entry("idempotency_key", &r.idempotency_key)?;
        map.serialize_entry("id", &r.object.id)?;
        map.serialize_entry("payload", &r.object.payload)?;
        if self.canonical {
            map.serialize_entry("attributes", &CanonicalAttributes(&r.object.attributes))?;
        } else {
            map.serialize_entry("attributes", &r.object.attributes)?;
        }
        map.serialize_entry("expected_version", &r.expected_version)?;
        map.end()
    }
}
struct Resources<'a> {
    resources: &'a [ObservationBatchProjection],
    canonical: bool,
}
impl Serialize for Resources<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut output = serializer.serialize_seq(Some(self.resources.len()))?;
        for resource in self.resources {
            output.serialize_element(&Resource {
                resource,
                canonical: self.canonical,
            })?;
        }
        output.end()
    }
}
pub(crate) fn projection_digest(
    resources: &[ObservationBatchProjection],
    deadline: Deadline,
) -> Result<String> {
    let mut nodes = 0;
    for r in resources {
        identity("projection", &r.idempotency_key)?;
        for value in r.object.attributes.values() {
            json_shape(value, &mut nodes, deadline)?;
        }
    }
    let payload = |canonical| Resources {
        resources,
        canonical,
    };
    digest(
        PROJECTION_DOMAIN,
        &payload(false),
        cognivium_wal::MAX_FRAME_PAYLOAD_BYTES,
        deadline,
    )?;
    digest(
        PROJECTION_DOMAIN,
        &payload(true),
        cognivium_wal::MAX_FRAME_PAYLOAD_BYTES,
        deadline,
    )
}
