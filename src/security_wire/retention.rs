//! Concrete generation decoding with the caller's prepaid envelope lifetime.
use super::*;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Operation {
    #[serde(rename = "type")]
    kind: Kind,
    generation: RetentionGenerationRecord,
}

pub(super) fn decode(
    payload: &[u8],
    format: Format,
    owner: MemoryReservation,
) -> Result<DurableRecord> {
    let wire: Envelope<Operation> = serde_json::from_slice(payload).map_err(|_| invalid())?;
    let expected = match format {
        Format::EncryptedRetentionRegister => "register_retention_generation",
        Format::EncryptedRetentionPublish => "publish_retention_generation",
        _ => return Err(invalid()),
    };
    if wire.operation.kind.0 != expected || wire.format_version != ENCRYPTED_RETENTION_RECORD_FORMAT
    {
        return Err(invalid());
    }
    let mut record = wire.record(|op| match format {
        Format::EncryptedRetentionRegister => IntegrationOperation::RegisterRetentionGeneration {
            generation: op.generation,
        },
        Format::EncryptedRetentionPublish => IntegrationOperation::PublishRetentionGeneration {
            generation: op.generation,
        },
        _ => unreachable!("validated Retention decoding plan"),
    });
    if !record.supported_format_pair() {
        return Err(invalid());
    }
    let DurableRecord::Integration(inner) = &mut record else {
        unreachable!()
    };
    inner.decoded_memory = Some(Arc::new(owner));
    Ok(record)
}
