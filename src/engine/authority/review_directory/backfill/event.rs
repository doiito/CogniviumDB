use super::*;

const MAGIC: &[u8; 8] = b"CGORBE01";
const KEY_BYTES: usize = 40;
const HEADER_BYTES: usize = 48;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Quarantine {
    pub expires_at: i64,
    pub policy: u32,
}

#[derive(Clone, Copy)]
pub(super) enum Change {
    Write {
        created_at: i64,
        quarantine: Option<Quarantine>,
    },
    Expire {
        expected_seq: u64,
        expected: Quarantine,
    },
}

pub(super) struct Event<'a> {
    pub tenant: &'a str,
    pub id: &'a str,
    pub seq: u64,
    pub status: format::Status,
    pub change: Change,
}

impl Event<'_> {
    fn value_bytes(&self) -> Result<u32> {
        if self.seq == 0 || self.tenant.is_empty() || self.id.is_empty() {
            return Err(invalid_event());
        }
        let bytes = HEADER_BYTES
            .checked_add(self.tenant.len())
            .and_then(|n| n.checked_add(self.id.len()))
            .ok_or_else(plan_error)?;
        u32::try_from(bytes).map_err(|_| plan_error())
    }

    pub(super) fn encode(&self) -> Result<SortRecord> {
        let bytes = self.value_bytes()? as usize;
        let mut value = Vec::new();
        value.try_reserve_exact(bytes).map_err(|_| memory_error())?;
        let (kind, created_at, expected_seq, quarantine) = match self.change {
            Change::Write {
                created_at,
                quarantine,
            } => (0, created_at, 0, quarantine),
            Change::Expire {
                expected_seq,
                expected,
            } => (1, 0, expected_seq, Some(expected)),
        };
        value.extend_from_slice(MAGIC);
        value.extend_from_slice(&[kind, self.status as u8, u8::from(quarantine.is_some()), 0]);
        value.extend_from_slice(&created_at.to_le_bytes());
        value.extend_from_slice(&expected_seq.to_le_bytes());
        value.extend_from_slice(&quarantine.map_or(0, |q| q.expires_at).to_le_bytes());
        value.extend_from_slice(&quarantine.map_or(0, |q| q.policy).to_le_bytes());
        value.extend_from_slice(&(self.tenant.len() as u32).to_le_bytes());
        value.extend_from_slice(&(self.id.len() as u32).to_le_bytes());
        value.extend_from_slice(self.tenant.as_bytes());
        value.extend_from_slice(self.id.as_bytes());
        let mut key = Vec::new();
        key.try_reserve_exact(KEY_BYTES)
            .map_err(|_| memory_error())?;
        key.extend_from_slice(&bindings(self.tenant, self.id)?.identity);
        key.extend_from_slice(&self.seq.to_be_bytes());
        SortRecord::new(key, value).map_err(integration_corruption)
    }
}

pub(super) fn decode(record: &SortRecord) -> Result<(format::Bindings, Event<'_>)> {
    let key = record.key();
    let value = record.value();
    if key.len() != KEY_BYTES
        || value.len() < HEADER_BYTES
        || &value[..8] != MAGIC
        || value[11] != 0
    {
        return Err(invalid_event());
    }
    let seq = u64::from_be_bytes(key[32..].try_into().expect("fixed sequence"));
    let status = format::Status::decode(value[9]).map_err(|_| invalid_event())?;
    let created_at = i64::from_le_bytes(value[12..20].try_into().expect("fixed timestamp"));
    let expected_seq =
        u64::from_le_bytes(value[20..28].try_into().expect("fixed expected sequence"));
    let expires_at = i64::from_le_bytes(value[28..36].try_into().expect("fixed expiration"));
    let policy = u32::from_le_bytes(value[36..40].try_into().expect("fixed policy"));
    let quarantine = match value[10] {
        0 if expires_at == 0 && policy == 0 => None,
        1 if policy > 0 => Some(Quarantine { expires_at, policy }),
        _ => return Err(invalid_event()),
    };
    let change = match (value[8], quarantine) {
        (0, quarantine) if expected_seq == 0 => {
            if let Some(q) = quarantine
                && (q.expires_at <= created_at
                    || !matches!(
                        status,
                        format::Status::ReviewRequired | format::Status::Rejected
                    ))
            {
                return Err(invalid_event());
            }
            Change::Write {
                created_at,
                quarantine,
            }
        }
        (1, Some(expected))
            if created_at == 0
                && expected_seq != 0
                && expected_seq < seq
                && matches!(
                    status,
                    format::Status::ReviewRequired | format::Status::Rejected
                ) =>
        {
            Change::Expire {
                expected_seq,
                expected,
            }
        }
        _ => return Err(invalid_event()),
    };
    let tenant_bytes =
        u32::from_le_bytes(value[40..44].try_into().expect("fixed tenant length")) as usize;
    let id_bytes = u32::from_le_bytes(value[44..48].try_into().expect("fixed id length")) as usize;
    let boundary = HEADER_BYTES
        .checked_add(tenant_bytes)
        .ok_or_else(invalid_event)?;
    if seq == 0
        || tenant_bytes == 0
        || id_bytes == 0
        || boundary.checked_add(id_bytes) != Some(value.len())
    {
        return Err(invalid_event());
    }
    let tenant =
        std::str::from_utf8(&value[HEADER_BYTES..boundary]).map_err(|_| invalid_event())?;
    let id = std::str::from_utf8(&value[boundary..]).map_err(|_| invalid_event())?;
    let binding = bindings(tenant, id)?;
    if key[..32] != binding.identity {
        return Err(invalid_event());
    }
    Ok((
        binding,
        Event {
            tenant,
            id,
            seq,
            status,
            change,
        },
    ))
}

fn invalid_event() -> Error {
    corrupt_message("review directory backfill event is invalid")
}

pub(super) fn visit(
    record: &DurableRecord,
    mut emit: impl FnMut(Event<'_>) -> Result<()>,
) -> Result<()> {
    let seq = record.commit_seq();
    match record {
        DurableRecord::Knowledge(record) => {
            let observation = &record.observation;
            observation_quarantine::validate_observation_shape(observation)?;
            if observation.commit_seq != seq {
                return Err(invalid_event());
            }
            emit(Event {
                tenant: &observation.tenant_id,
                id: &observation.id,
                seq,
                status: status(observation.status),
                change: Change::Write {
                    created_at: observation.created_at,
                    quarantine: observation.quarantine.as_ref().map(|q| Quarantine {
                        expires_at: q.expires_at,
                        policy: q.policy_version,
                    }),
                },
            })
        }
        DurableRecord::Management(record) => match &record.operation {
            ManagementOperation::ExpireObservation {
                observation_id,
                expected_commit_seq,
                expected_status,
                expected_expires_at,
                expected_policy_version,
            } => {
                observation_quarantine::validate_expiration_envelope(record)?;
                emit(Event {
                    tenant: &record.tenant_id,
                    id: observation_id,
                    seq,
                    status: status(*expected_status),
                    change: Change::Expire {
                        expected_seq: *expected_commit_seq,
                        expected: Quarantine {
                            expires_at: *expected_expires_at,
                            policy: *expected_policy_version,
                        },
                    },
                })
            }
            ManagementOperation::ExpireObservationBatch {
                cutoff,
                transitions,
            } => {
                observation_quarantine::validate_batch_envelope(record)?;
                observation_quarantine::validate_batch_shape(*cutoff, transitions)?;
                for transition in transitions {
                    emit(Event {
                        tenant: &record.tenant_id,
                        id: &transition.observation_id,
                        seq,
                        status: status(transition.expected_status),
                        change: Change::Expire {
                            expected_seq: transition.expected_commit_seq,
                            expected: Quarantine {
                                expires_at: transition.expected_expires_at,
                                policy: transition.expected_policy_version,
                            },
                        },
                    })?;
                }
                Ok(())
            }
            _ => Ok(()),
        },
        DurableRecord::Integration(_) => Ok(()),
    }
}

#[derive(Default)]
pub(in crate::engine) struct ReviewDirectoryEventShape {
    records: u64,
    value_bytes: u64,
    maximum_value_bytes: u32,
}

impl ReviewDirectoryEventShape {
    pub(in crate::engine) fn observe(&mut self, record: &DurableRecord) -> Result<()> {
        visit(record, |event| {
            let bytes = event.value_bytes()?;
            self.records = self.records.checked_add(1).ok_or_else(plan_error)?;
            self.value_bytes = self
                .value_bytes
                .checked_add(u64::from(bytes))
                .ok_or_else(plan_error)?;
            self.maximum_value_bytes = self.maximum_value_bytes.max(bytes);
            Ok(())
        })
    }

    pub(super) fn source_shape(&self) -> Result<SourceShape> {
        Ok(SourceShape {
            records: self.records,
            key_bytes: self
                .records
                .checked_mul(KEY_BYTES as u64)
                .ok_or_else(plan_error)?,
            value_bytes: self.value_bytes,
            maximum_key_bytes: if self.records == 0 {
                0
            } else {
                KEY_BYTES as u32
            },
            maximum_value_bytes: self.maximum_value_bytes,
        })
    }
}

#[cfg(test)]
#[test]
fn narrow_sort_event_round_trips_opaque_utf8_identity_without_body() {
    use super::super::tests::{observation, record};

    let mut observation = observation(ObservationStatus::ReviewRequired, 7);
    observation.tenant_id = "租户\\fixture".into();
    observation.id = "审\n核".into();
    observation.input.text = "unused evidence body".repeat(1024);
    let record = record(observation);
    let mut shape = ReviewDirectoryEventShape::default();
    shape.observe(&record).unwrap();
    visit(&record, |event| {
        let encoded = event.encode()?;
        assert_eq!(
            encoded.value().len() as u64,
            shape.source_shape()?.value_bytes
        );
        assert!(encoded.value().len() < 100);
        let (_, restored) = decode(&encoded)?;
        assert_eq!(
            (restored.tenant, restored.id, restored.seq),
            (event.tenant, event.id, 7)
        );
        let (key, mut value) = encoded.into_parts();
        let last = value.len() - 1;
        value[last] ^= 1;
        let changed = SortRecord::new(key, value).unwrap();
        assert!(decode(&changed).is_err());
        Ok(())
    })
    .unwrap();
}
