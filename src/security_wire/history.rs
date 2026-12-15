//! History-only concrete policy decoding. The temporary owner remains live
//! through the visitor; legacy publications cannot escape without an owner.
use super::*;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PolicyOperation {
    #[serde(rename = "type")]
    kind: Kind,
    publication: Box<ObjectPolicyPublication>,
}
pub(crate) fn visit_security_history_if_present<T>(
    payload: &[u8],
    owner: MemoryReservation,
    visitor: impl FnOnce(&IntegrationRecord) -> Result<T>,
) -> Result<Option<T>> {
    let (plan, owner) = prepare_decode(payload, owner)?;
    if matches!(plan.format, Format::Legacy) {
        let header: Header = serde_json::from_slice(payload).map_err(|_| invalid())?;
        if header
            .operation
            .is_none_or(|tag| tag.kind.0 != "publish_object_policy")
        {
            return Ok(None);
        }
    }
    visit_security_history(payload, owner, visitor).map(Some)
}

pub(crate) fn visit_security_history<T>(
    payload: &[u8],
    owner: MemoryReservation,
    visitor: impl FnOnce(&IntegrationRecord) -> Result<T>,
) -> Result<T> {
    let (plan, mut owner) = prepare_decode(payload, owner)?;
    let record = if matches!(plan.format, Format::Legacy) {
        // Apply the existing concrete-policy decoder shape locally. This does
        // not change legacy WAL decoding or return unowned legacy records.
        let required = shape(Format::Linked, payload.len())?.ok_or_else(invalid)?;
        if required > owner.bytes() {
            owner
                .grow(required - owner.bytes())
                .map_err(crate::wal::map_error)?;
        }
        let mut wire: Envelope<PolicyOperation> =
            serde_json::from_slice(payload).map_err(|_| invalid())?;
        if wire.operation.kind.0 != "publish_object_policy"
            || !envelope_limits(&wire)
            || !policy_limits(&wire.operation.publication)
        {
            return Err(invalid());
        }
        wire.operation.publication.decode_owner = Some(Arc::new(owner));
        let DurableRecord::Integration(record) =
            wire.record(|op| IntegrationOperation::PublishObjectPolicy {
                publication: op.publication,
            })
        else {
            return Err(invalid());
        };
        let result = visitor(&record);
        // Explicit order: the entire decoded envelope dies before its owner.
        drop(record);
        return result;
    } else {
        plan.decode(payload, Some(owner))?
    };
    let DurableRecord::Integration(record) = record else {
        return Err(invalid());
    };
    visitor(&record)
}
