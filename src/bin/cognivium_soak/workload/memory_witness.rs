use cognivium_soak_certification::WorkloadPlan;
use cogniviumdb::model::{MemoryKind, MemoryRecord, MemoryWriteRequest};

use super::planned_identity::PlannedIdentity;
use crate::error::{AppError, Result};
use crate::window_program::{MutationKind, WindowProgram};

/// Immutable query evidence, derived from the same plan as the write, never from query results.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MemoryWitness {
    pub tenant: String,
    pub id: String,
    pub token: String,
    pub agent_id: String,
    pub kind: MemoryKind,
    pub event_time: i64,
    pub commit_seq: u64,
    digest: String,
    sequence: u64,
    ordinal: u32,
}

impl MemoryWitness {
    pub(crate) fn from_window(
        workload: &WorkloadPlan,
        program: &WindowProgram,
        ordinal: u32,
    ) -> Result<Self> {
        if ordinal >= workload.memory_operations_per_window {
            return Err(AppError::invalid(
                "Memory witness ordinal exceeds the workload",
            ));
        }
        let sequence = program.execution_sequence();
        let mutation = program.mutation(MutationKind::MemoryDurable, sequence, ordinal)?;
        let identity = PlannedIdentity::new(mutation);
        let tenant = identity.tenant()?;
        Ok(Self {
            agent_id: format!("soak-agent-{tenant}"),
            tenant,
            id: identity.stable_id("memory-durable"),
            token: identity.token(),
            digest: identity.digest(),
            kind: durable_kind(sequence, ordinal, workload)?,
            event_time: logical_event_time(sequence, ordinal)?,
            commit_seq: mutation.expected_commit_seq,
            sequence,
            ordinal,
        })
    }

    pub(crate) fn event_end(&self) -> Result<i64> {
        self.event_time
            .checked_add(1)
            .ok_or_else(|| AppError::limit("Memory witness event range overflows"))
    }

    pub(crate) fn event_previous(&self) -> Result<i64> {
        self.event_time
            .checked_sub(1)
            .ok_or_else(|| AppError::limit("Memory witness lower range underflows"))
    }

    pub(crate) fn write_request(&self) -> MemoryWriteRequest {
        MemoryWriteRequest {
            id: Some(self.id.clone()),
            kind: self.kind,
            agent_id: self.agent_id.clone(),
            content: serde_json::json!({
                "identity": self.digest,
                "sequence": self.sequence,
                "ordinal": self.ordinal,
                "state": "durable"
            }),
            text: format!("{} 持久记忆 production durable memory", self.token),
            source_digest: Some(self.digest.clone()),
            provenance_ids: Vec::new(),
            event_time: Some(self.event_time),
            expires_at: None,
            expected_version: None,
        }
    }

    pub(crate) fn validate_record(&self, record: &MemoryRecord) -> Result<()> {
        let expected = self.write_request();
        if record.tenant_id != self.tenant
            || record.id != self.id
            || record.kind != expected.kind
            || record.agent_id != expected.agent_id
            || record.content != expected.content
            || record.text != expected.text
            || record.source_digest != expected.source_digest
            || record.provenance_ids != expected.provenance_ids
            || record.event_time != expected.event_time
            || record.expires_at.is_some()
            || record.version != 1
            || record.system_from != self.commit_seq
            || record.system_to.is_some()
            || record.deleted
            || record.derivation.is_some()
        {
            return Err(AppError::corrupt(
                "Memory result differs from its immutable planned witness",
            ));
        }
        Ok(())
    }
}

fn durable_kind(sequence: u64, ordinal: u32, workload: &WorkloadPlan) -> Result<MemoryKind> {
    let global = sequence
        .checked_mul(u64::from(workload.memory_operations_per_window))
        .and_then(|value| value.checked_add(u64::from(ordinal)))
        .ok_or_else(|| AppError::limit("memory kind rotation overflows"))?;
    Ok(match global % 3 {
        0 => MemoryKind::Episodic,
        1 => MemoryKind::Procedural,
        _ => MemoryKind::Reflective,
    })
}

fn logical_event_time(sequence: u64, ordinal: u32) -> Result<i64> {
    let value = sequence
        .checked_mul(1_000_000)
        .and_then(|value| value.checked_add(u64::from(ordinal)))
        .and_then(|value| value.checked_add(1))
        .ok_or_else(|| AppError::limit("memory event time overflows"))?;
    i64::try_from(value).map_err(|_| AppError::limit("memory event time exceeds i64"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::window_program::ProgramKind;
    use cognivium_soak_certification::WindowRequest;

    #[test]
    fn memory_witness_is_plan_bound_and_rejects_out_of_range() {
        let (plan, workload) = super::super::rotation_test_support::plan_and_workload();
        let request =
            WindowRequest::new(&plan, &workload, 0, 1, [0; 32], None, None, 1000).unwrap();
        let program = WindowProgram::build(
            ProgramKind::ProductionComplete,
            &plan,
            &workload,
            &request,
            0,
        )
        .unwrap();
        let first = MemoryWitness::from_window(&workload, &program, 0).unwrap();
        let second = MemoryWitness::from_window(&workload, &program, 1).unwrap();
        assert_eq!(first.commit_seq, 17);
        assert_eq!(second.commit_seq, 19);
        assert_eq!(first.event_time, 1);
        assert_eq!(first.event_end().unwrap(), 2);
        assert_eq!(first.event_previous().unwrap(), 0);
        assert_eq!(first.kind, MemoryKind::Episodic);
        assert_eq!(second.kind, MemoryKind::Procedural);
        assert_ne!(first.id, second.id);
        assert_eq!(
            first,
            MemoryWitness::from_window(&workload, &program, 0).unwrap()
        );
        assert!(
            MemoryWitness::from_window(&workload, &program, workload.memory_operations_per_window)
                .is_err()
        );
        assert!(durable_kind(u64::MAX, 0, &workload).is_err());
        assert!(logical_event_time(u64::MAX, 0).is_err());
        assert!(logical_event_time(i64::MAX as u64, 0).is_err());
        let mut overflow = first;
        overflow.event_time = i64::MAX;
        assert!(overflow.event_end().is_err());
        overflow.event_time = i64::MIN;
        assert!(overflow.event_previous().is_err());
    }
}
