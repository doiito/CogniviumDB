//! Physical shapes are computed by the adapter, not the authority producer.

use std::sync::Arc;

use cognivium_common::{Deadline, MemoryReservation, Result, SharedMemoryBudget, StableError};
use cognivium_retention_api::delta::retention_delta_preparation_bytes;
use cognivium_retention_api::source::RetentionGenerationSource;
use cognivium_retention_api::{RetentionAuthorityBinding, RetentionTable};

use super::{
    RetentionExternalGenerationSources, RetentionExternalRecordSink, RetentionExternalRecordSource,
    RetentionExternalTableSource, RetentionExternalTableSourceShape,
};

const PROFILE_METADATA_BYTES: usize = 8192;
const TABLES: [RetentionTable; 4] = [
    RetentionTable::Schedule,
    RetentionTable::Chunk,
    RetentionTable::Evidence,
    RetentionTable::Claim,
];

#[derive(Debug)]
pub struct ProfiledRetentionGenerationSources {
    pub authority: RetentionAuthorityBinding,
    pub tables: RetentionExternalGenerationSources,
}

struct ProfileOwner {
    source: Arc<dyn RetentionGenerationSource>,
    authority: RetentionAuthorityBinding,
    memory: SharedMemoryBudget,
    _reservation: MemoryReservation,
}

impl std::fmt::Debug for ProfileOwner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RetentionProfileOwner")
            .field("head", &self.authority.head)
            .finish_non_exhaustive()
    }
}

impl ProfileOwner {
    fn validate(&self) -> Result<()> {
        if self.source.authority() != &self.authority
            || !self.source.shares_parent_memory(&self.memory)
        {
            return Err(contract(
                "retention source identity or parent memory changed",
            ));
        }
        Ok(())
    }
}

#[derive(Debug)]
struct TableView {
    owner: Arc<ProfileOwner>,
    table: RetentionTable,
}

impl RetentionExternalRecordSource for TableView {
    fn scan(&self, deadline: Deadline, sink: &mut RetentionExternalRecordSink<'_>) -> Result<()> {
        deadline.check()?;
        self.owner.validate()?;
        self.owner
            .source
            .scan_table(self.table, deadline, &mut |record| {
                deadline.check()?;
                if record.table() != self.table
                    || record.latest_system_from() > self.owner.authority.head
                {
                    return Err(contract(
                        "retention source emitted a wrong-table or future record",
                    ));
                }
                sink(record)
            })?;
        deadline.check()?;
        self.owner.validate()
    }
}

pub fn profile_retention_generation_source(
    source: Arc<dyn RetentionGenerationSource>,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<ProfiledRetentionGenerationSources> {
    deadline.check()?;
    source.authority().validate()?;
    if !source.shares_parent_memory(memory) {
        return Err(contract("retention source uses a different parent memory"));
    }
    let reservation = memory.reserve(PROFILE_METADATA_BYTES)?;
    // Includes an owned record and simultaneous canonical key/value buffers.
    let working_bytes = retention_delta_preparation_bytes(1)?
        .checked_mul(2)
        .ok_or_else(|| contract("retention profile memory bound overflows"))?;
    let _working = memory.reserve(working_bytes)?;
    let owner = Arc::new(ProfileOwner {
        authority: source.authority().clone(),
        source,
        memory: memory.clone(),
        _reservation: reservation,
    });
    let mut shapes =
        TABLES.map(|table| RetentionExternalTableSourceShape::empty(table, owner.authority.head));
    owner.source.scan_all(deadline, &mut |record| {
        deadline.check()?;
        if record.latest_system_from() > owner.authority.head {
            return Err(contract("retention source emitted a future record"));
        }
        shapes[usize::from(record.table() as u8) - 1].observe(&record)?;
        Ok(true)
    })?;
    deadline.check()?;
    owner.validate()?;
    let make = |index: usize| {
        RetentionExternalTableSource::from_shape(
            shapes[index].validate()?,
            Arc::new(TableView {
                owner: owner.clone(),
                table: TABLES[index],
            }),
        )
    };
    Ok(ProfiledRetentionGenerationSources {
        authority: owner.authority.clone(),
        tables: RetentionExternalGenerationSources {
            schedule: make(0)?,
            chunk: make(1)?,
            evidence: make(2)?,
            claim: make(3)?,
        },
    })
}

fn contract(message: &'static str) -> StableError {
    StableError::new("PAGED_RETENTION_SOURCE_CONTRACT", message)
}
