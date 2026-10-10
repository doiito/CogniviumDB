//! Decode only the original terminal receipt, never unrelated business variants.
use super::*;
use crate::engine::{authority::AuthorityRepository, persistence::corrupt_message};
use cognivium_retention_control_api::{MAX_RETENTION_TERMINAL_GENERATIONS, RetentionTerminalKind};
use serde::{
    Deserialize,
    de::{SeqAccess, Visitor},
};
use serde_json::value::RawValue;
use std::{borrow::Cow, fmt};

pub(super) const MAX_REPLAY_BYTES: usize = 32 * 1024;

#[derive(Deserialize)]
struct Original<'a> {
    format_version: u16,
    commit_seq: u64,
    #[serde(borrow)]
    tenant_id: Cow<'a, str>,
    #[serde(borrow)]
    idempotency_key: Cow<'a, str>,
    #[serde(borrow)]
    request_digest: Cow<'a, str>,
    #[serde(borrow)]
    operation: &'a RawValue,
    #[serde(borrow)]
    audit: Audit<'a>,
}
#[derive(Deserialize)]
struct Audit<'a> {
    #[serde(borrow)]
    id: Cow<'a, str>,
    commit_seq: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Operation<'a> {
    #[serde(rename = "type", borrow)]
    kind: Cow<'a, str>,
    reclamation: Option<Batch>,
    discard: Option<Batch>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    generations: Generations,
    commit_seq: u64,
}
struct Generations(Vec<u64>);

impl<'de> Deserialize<'de> for Generations {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct Bounded;
        impl<'de> Visitor<'de> for Bounded {
            type Value = Generations;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("1..256 ordered nonzero generations")
            }
            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut sequence: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut values = Vec::new();
                values
                    .try_reserve_exact(MAX_RETENTION_TERMINAL_GENERATIONS)
                    .map_err(serde::de::Error::custom)?;
                while let Some(value) = sequence.next_element::<u64>()? {
                    if values.len() == MAX_RETENTION_TERMINAL_GENERATIONS
                        || value == 0
                        || values.last().is_some_and(|previous| *previous >= value)
                    {
                        return Err(serde::de::Error::custom("invalid original terminal set"));
                    }
                    values.push(value);
                }
                if values.is_empty() {
                    return Err(serde::de::Error::custom("empty original terminal set"));
                }
                Ok(Generations(values))
            }
        }
        deserializer.deserialize_seq(Bounded)
    }
}

pub(super) fn original_generations(
    db: &Database,
    key: &str,
    digest: &str,
    command: Command<'_>,
    transaction: &ManagedWriteResponse,
    work: &mut ResourceBudget,
) -> Result<Vec<u64>> {
    work.consume_candidates(1).map_err(runtime_error)?;
    let head = db.state.try_read().map_err(state_error)?.commit_seq;
    let snapshot = db.storage.capture_authority(head, head)?;
    let mut result = None;
    let deadline = work.deadline();
    snapshot.visit_durable_record_bytes(
        CommitSeq(transaction.commit_seq),
        MAX_REPLAY_BYTES,
        deadline,
        &mut |bytes| {
            if result.is_some() {
                return Err(invalid());
            }
            work.consume_io(bytes.len() as u64).map_err(runtime_error)?;
            result = Some(decode(bytes, key, digest, command, transaction)?);
            Ok(())
        },
    )?;
    result.ok_or_else(invalid)
}

fn decode(
    bytes: &[u8],
    key: &str,
    digest: &str,
    command: Command<'_>,
    transaction: &ManagedWriteResponse,
) -> Result<Vec<u64>> {
    if bytes.len() > MAX_REPLAY_BYTES {
        return Err(invalid());
    }
    let original: Original<'_> = serde_json::from_slice(bytes).map_err(|_| invalid())?;
    if original.format_version != 1
        || original.commit_seq != transaction.commit_seq
        || original.tenant_id != "system"
        || original.idempotency_key != key
        || original.request_digest != digest
        || original.audit.id != transaction.trace_id
        || original.audit.commit_seq != transaction.commit_seq
    {
        return Err(invalid());
    }
    let operation: Operation<'_> =
        serde_json::from_str(original.operation.get()).map_err(|_| invalid())?;
    let batch = match (
        command.kind,
        operation.kind.as_ref(),
        operation.reclamation,
        operation.discard,
    ) {
        (
            RetentionTerminalKind::ReclaimRetired,
            "reclaim_retention_generations",
            Some(batch),
            None,
        )
        | (
            RetentionTerminalKind::DiscardFailed,
            "discard_failed_retention_generations",
            None,
            Some(batch),
        ) => batch,
        _ => return Err(invalid()),
    };
    if batch.commit_seq != transaction.commit_seq
        || batch.generations.0 != command.generations
        || batch.generations.0.len() as u64 != transaction.version
    {
        return Err(invalid());
    }
    Ok(batch.generations.0)
}

fn invalid() -> Error {
    corrupt_message("original retention terminal operation or receipt differs")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn maximum_original_terminal_set_fits_predecode_bound_for_both_operations() {
        let ids: Vec<u64> = (u64::MAX - 255..=u64::MAX).collect();
        for kind in [
            RetentionTerminalKind::ReclaimRetired,
            RetentionTerminalKind::DiscardFailed,
        ] {
            let command = Command {
                kind,
                generations: &ids,
                revision: u64::MAX,
                minimum_age: 1,
                limits: Default::default(),
            };
            let transaction = ManagedWriteResponse {
                id: "unused-in-decoder".into(),
                version: 256,
                commit_seq: u64::MAX,
                trace_id: "trace".into(),
                idempotent_replay: true,
            };
            let operation = match kind {
                RetentionTerminalKind::ReclaimRetired => {
                    json!({"type":"reclaim_retention_generations","reclamation":{"generations":ids,"commit_seq":u64::MAX}})
                }
                RetentionTerminalKind::DiscardFailed => {
                    json!({"type":"discard_failed_retention_generations","discard":{"generations":ids,"commit_seq":u64::MAX}})
                }
            };
            let value = json!({"format_version":1,"commit_seq":u64::MAX,"tenant_id":"system","idempotency_key":"key","request_digest":"digest","audit":{"id":"trace","commit_seq":u64::MAX},"operation":operation});
            let bytes = serde_json::to_vec(&value).unwrap();
            assert!(bytes.len() < MAX_REPLAY_BYTES);
            assert_eq!(
                decode(&bytes, "key", "digest", command, &transaction).unwrap(),
                ids
            );
        }
    }

    #[test]
    fn projected_original_receipt_rejects_every_identity_and_unbounded_set() {
        let ids = [1, u64::MAX];
        let command = Command {
            kind: RetentionTerminalKind::ReclaimRetired,
            generations: &ids,
            revision: 1,
            minimum_age: 1,
            limits: Default::default(),
        };
        let transaction = ManagedWriteResponse {
            id: "retention-reclamation".into(),
            version: 2,
            commit_seq: 9,
            trace_id: "original-trace".into(),
            idempotent_replay: true,
        };
        let original = json!({"format_version":1,"commit_seq":9,"tenant_id":"system","idempotency_key":"escaped-\"key","request_digest":"digest","audit":{"id":"original-trace","commit_seq":9},"operation":{"type":"reclaim_retention_generations","reclamation":{"generations":ids,"commit_seq":9}},"ignored":{"deep":[1,2,3]}});
        let encode = |value: &serde_json::Value| serde_json::to_vec(value).unwrap();
        assert_eq!(
            decode(
                &encode(&original),
                "escaped-\"key",
                "digest",
                command,
                &transaction
            )
            .unwrap(),
            ids
        );
        for (field, value) in [
            ("format_version", json!(2)),
            ("commit_seq", json!(8)),
            ("tenant_id", json!("other")),
            ("idempotency_key", json!("other")),
            ("request_digest", json!("other")),
            ("audit", json!({"id":"other","commit_seq":9})),
            (
                "operation",
                json!({"type":"discard_failed_retention_generations","discard":{"generations":ids,"commit_seq":9}}),
            ),
        ] {
            let mut changed = original.clone();
            changed[field] = value;
            assert!(
                decode(
                    &encode(&changed),
                    "escaped-\"key",
                    "digest",
                    command,
                    &transaction
                )
                .is_err()
            );
        }
        for values in [
            vec![],
            vec![0],
            vec![1, 1],
            vec![2, 1],
            vec![1, 2],
            (1..=257).collect(),
        ] {
            let mut changed = original.clone();
            changed["operation"]["reclamation"]["generations"] = json!(values);
            assert!(
                decode(
                    &encode(&changed),
                    "escaped-\"key",
                    "digest",
                    command,
                    &transaction
                )
                .is_err()
            );
        }
        let mut oversized = encode(&original);
        oversized.resize(MAX_REPLAY_BYTES + 1, b' ');
        assert!(decode(&oversized, "escaped-\"key", "digest", command, &transaction).is_err());
    }
}
